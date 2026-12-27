//! Newest-first pages of a script above `--max-sh-creates` with a complete
//! spend history, read from the spend index, against the same pages with
//! the cap lifted and against the full join.

use super::*;
use rbitcoin_log::Level;
use rbitcoin_query::scripthash::{
    set_offset_walk_chunk, HistoryFilter, HistoryOrder, ScriptHashTxSummary,
};
use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, set_sh_spend_reader_page_budget,
    sh_spend_reader_max_entries, sh_spend_reader_page_budget, ShSpendBound,
    SH_SPEND_READER_MAX_GAP,
};
use rbitcoin_store::error::{ShSpendRefusal, StoreError as QueryError};

fn filter(after: Option<[u8; 32]>, k: usize) -> HistoryFilter {
    HistoryFilter {
        limit: Some(k),
        ..HistoryFilter::esplora_chain_page(after)
    }
}

/// A page as Esplora asks for it: the reader allowed, the cap in force.
/// The page budget is lifted: these scripts are far above the small cap.
fn reader_page(
    q: &Query,
    script: &[u8],
    after: Option<[u8; 32]>,
    k: usize,
) -> Result<Vec<ScriptHashTxSummary>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    q.scripthash_history_summary_filtered_in(&script_hash(script), &filter(after, k), &view)
        .map(|p| {
            assert!(!p.cursor_missing);
            p.rows
        })
}

/// The same page with the cap lifted: the create walk and spend slots.
fn joined_page(
    q: &Query,
    script: &[u8],
    after: Option<[u8; 32]>,
    k: usize,
) -> Vec<ScriptHashTxSummary> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _lift = lift_max_sh_creates();
    let p = q
        .scripthash_history_summary_filtered_in(&script_hash(script), &filter(after, k), &view)
        .unwrap();
    assert!(!p.cursor_missing);
    p.rows
}

/// The whole history newest first from the unpaged join.
fn joined_all(q: &Query, script: &[u8]) -> Vec<ScriptHashTxSummary> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _lift = lift_max_sh_creates();
    let all = HistoryFilter {
        order: HistoryOrder::NewestFirst,
        ..HistoryFilter::open()
    };
    q.scripthash_history_summary_filtered_in(&script_hash(script), &all, &view)
        .unwrap()
        .rows
}

/// Walk every page of `k` from the newest: each page equals the joined
/// page, and the pages together are the unpaged join. Returns the number
/// of pages.
fn assert_walk_is_join(q: &Query, script: &[u8], k: usize) -> usize {
    let mut after = None;
    let mut walked = Vec::new();
    let mut pages = 0;
    loop {
        let page = reader_page(q, script, after, k).expect("reader answers");
        assert_eq!(
            page,
            joined_page(q, script, after, k),
            "page after {after:?}"
        );
        pages += 1;
        let Some(last) = page.last() else {
            break;
        };
        after = Some(last.txid);
        walked.extend(page);
    }
    assert_eq!(walked, joined_all(q, script));
    pages
}

/// Pays A 30 times (above T), then: an output of A spent by a block a
/// disconnect took out and again in its replacement (a multi-spender
/// slot), one tx spending three outputs of A, three single spends, and a
/// last block paying A and spending that output in the same block. The
/// scan tracks A from that block, and the history is filled.
fn done_chain(q: &Query, g: &mut Gen) -> (Vec<[u8; 32]>, u32) {
    g.first(q);
    let a = g.pay_each(q, A, 30);
    g.spend(q, &[a[0]], 1);
    g.disconnect(q);
    g.spend(q, &[a[0], a[1]], 1);
    g.spend(q, &a[2..5], 3);
    g.spend(q, &a[5..8], 1);
    let cb = g.tx(&[], &[(10_000, C)]);
    let pay = g.tx(&[(cb.tx.txid, 0)], &[(1_000, A)]);
    let spend = g.tx(&[(pay.tx.txid, 0)], &[(900, C)]);
    g.block(q, &[cb, pay, spend]);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let l = q
        .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran")
        .live_from;
    let r = round(q);
    assert!(!r.stopped);
    assert!(history(q, A).unwrap().2, "history done");
    (a, l)
}

fn capped(r: Result<Vec<ScriptHashTxSummary>, QueryError>) -> bool {
    matches!(r, Err(QueryError::ShCreatesCap { .. }))
}

fn refused_as(r: Result<Vec<ScriptHashTxSummary>, QueryError>, why: ShSpendRefusal) -> bool {
    matches!(r, Err(QueryError::ShSpendUnavailable(w)) if w == why)
}

/// Every page, from the history (at or below `live_from`) through the
/// live list, equals the joined page, across a live spend a disconnect
/// took out and replaced, a live tx spending several outputs, and a create
/// paying and spending A in one live block. The reader logs its reads at
/// INFO; the lifted page logs no reader line.
#[test]
fn reader_pages_are_the_joined_pages_across_history_and_live() {
    let (_dir, q) = new_query("shsr-pages");
    let mut g = Gen::default();
    let (a, l) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    g.disconnect(&q);
    g.spend(&q, &[a[8], a[9]], 1);
    g.spend(&q, &a[10..13], 3);
    let cb = g.tx(&[], &[(10_000, C)]);
    let pay = g.tx(&[(cb.tx.txid, 0)], &[(1_000, A)]);
    let spend = g.tx(&[(pay.tx.txid, 0)], &[(900, C)]);
    g.block(&q, &[cb, pay, spend]);
    let (_, live_list) = live(&q, A).unwrap();
    assert_eq!(live_list, joined_spenders_above(&q, A, l));
    assert_eq!(
        live_list.len(),
        2 + 1 + 1,
        "a8 and a9 one each, a10..a12, the last block's"
    );
    assert_eq!(q.sh_spend.applied_height(), Some(q.tip_height().unwrap().0));

    let pages = assert_walk_is_join(&q, A, 3);
    let rows = joined_all(&q, A).len();
    // The walk ends on the empty page after the last row.
    assert_eq!(pages, rows.div_ceil(3) + 1);
    // A page that ends on the last block at or below `live_from`, and the
    // page after it: the boundary between the two lists.
    let first_at_l = joined_all(&q, A)
        .into_iter()
        .find(|r| r.height <= i64::from(l))
        .expect("history rows")
        .txid;
    for k in [1, 2, 25] {
        assert_eq!(
            reader_page(&q, A, Some(first_at_l), k).unwrap(),
            joined_page(&q, A, Some(first_at_l), k)
        );
        assert_walk_is_join(&q, A, k);
    }

    rbitcoin_log::capture_logs(true);
    let page = reader_page(&q, A, None, 25).unwrap();
    let reader_logs = rbitcoin_log::take_logs();
    let joined = joined_page(&q, A, None, 25);
    let join_logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(page, joined);
    let line = reader_logs
        .iter()
        .find(|l| l.1.contains("sh-spend-index: reader page"))
        .unwrap_or_else(|| panic!("{reader_logs:?}"));
    assert_eq!(line.0, Level::Debug);
    let (_, hist, _) = history(&q, A).unwrap();
    let want = format!(
        "query: sh-spend-index: reader page creates={} spenders={} rows={} reads=",
        30 + 1 + 1,
        hist.len() + live_list.len(),
        page.len()
    );
    assert!(line.1.starts_with(&want), "{}\nwant {want}", line.1);
    assert!(
        !join_logs.iter().any(|l| l.1.contains("reader page")),
        "the lifted page is the join: {join_logs:?}"
    );
}

/// Electrum does not take the reader: the same page without the Esplora
/// guard is refused by the cap. A script whose history is not done is
/// refused with the guard too.
#[test]
fn without_the_guard_or_a_done_history_the_cap_refuses() {
    let (_dir, q) = new_query("shsr-guard");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    g.pay_each(&q, D, 1);
    assert!(!history(&q, A).unwrap().2);
    assert!(
        refused_as(reader_page(&q, A, None, 3), ShSpendRefusal::Building),
        "history not done"
    );
    round(&q);
    assert!(history(&q, A).unwrap().2);
    assert_eq!(
        reader_page(&q, A, None, 3).unwrap(),
        joined_page(&q, A, None, 3)
    );
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let r = q
        .scripthash_history_summary_filtered_in(&script_hash(A), &filter(None, 3), &view)
        .map(|p| p.rows);
    assert!(capped(r), "no guard, no reader");
}

/// Blocks the scripthash view holds before their spends are applied to
/// the lists are read from the blocks, up to the gap limit; past it the
/// cap refuses until the lists catch up.
#[test]
fn view_ahead_of_the_lists_reads_the_gap_from_the_blocks() {
    let (_dir, q) = new_query("shsr-gap");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    let applied = q.sh_spend.applied_height().unwrap();
    g.no_apply = true;
    g.spend(&q, &[a[8], a[9]], 1);
    g.spend(&q, &[a[10]], 1);
    g.pay_each(&q, A, 2);
    assert_eq!(
        q.sh_spend.applied_height(),
        Some(applied),
        "nothing applied"
    );
    assert_eq!(
        q.pin_sh_chain_view().unwrap().unwrap().height.0,
        applied + 3,
        "the view holds the pending blocks"
    );
    assert_walk_is_join(&q, A, 2);
    for _ in 3..SH_SPEND_READER_MAX_GAP {
        g.spend(&q, &[], 1);
    }
    assert_eq!(
        q.pin_sh_chain_view().unwrap().unwrap().height.0,
        applied + SH_SPEND_READER_MAX_GAP
    );
    assert_walk_is_join(&q, A, 4);
    g.spend(&q, &[], 1);
    assert!(
        refused_as(reader_page(&q, A, None, 4), ShSpendRefusal::ViewAhead),
        "a gap above the limit"
    );
    q.apply_sh_pending().unwrap();
    assert_eq!(
        q.sh_spend.applied_height(),
        Some(applied + SH_SPEND_READER_MAX_GAP + 1)
    );
    assert_walk_is_join(&q, A, 4);
}

/// A disconnect after the history is done lowers the applied height with
/// the tip, takes a spend out of the history when its block is at or below
/// `live_from`, and the pages follow the join.
#[test]
fn disconnects_after_done_keep_pages_on_the_join() {
    let (_dir, q) = new_query("shsr-reorg");
    let mut g = Gen::default();
    let (a, l) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    let top = q.tip_height().unwrap().0;
    g.disconnect(&q);
    assert_eq!(q.sh_spend.applied_height(), Some(top - 1));
    assert_walk_is_join(&q, A, 3);
    while q.tip_height().unwrap().0 > l - 1 {
        g.disconnect(&q);
    }
    assert_eq!(q.sh_spend.applied_height(), Some(l - 1));
    assert_walk_is_join(&q, A, 3);
    g.spend(&q, &[a[20], a[21]], 2);
    g.spend(&q, &[a[22]], 1);
    assert_eq!(q.sh_spend.applied_height(), Some(l + 1));
    assert_walk_is_join(&q, A, 3);

    // A view a disconnect and a replacement block took out: the reader
    // answers `chain view moved` for it, though the replacement is applied
    // and its height has a header.
    let stale = q.pin_sh_chain_view().unwrap().unwrap();
    g.disconnect(&q);
    g.spend(&q, &[a[23]], 1);
    assert_eq!(q.sh_spend.applied_height(), Some(stale.height.0));
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    let creates = q.scripthash_create_count(&script_hash(A)).unwrap();
    assert!(matches!(
        q.sh_spend_reader_or_miss(&script_hash(A), creates, &stale, ShSpendBound::Pages),
        Err(QueryError::Stale("chain view moved"))
    ));
    let live_view = q.pin_sh_chain_view().unwrap().unwrap();
    assert!(q
        .sh_spend_reader_or_miss(&script_hash(A), creates, &live_view, ShSpendBound::Pages)
        .unwrap()
        .is_ok());
}

/// A start takes the applied block from disk, and pages after it follow
/// the join.
#[test]
fn a_start_takes_the_applied_height_from_disk() {
    let (dir, q) = new_query("shsr-start");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    let tip = q.tip_height().unwrap().0;
    drop(q);
    let on_disk = std::fs::read(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap();
    assert_eq!(on_disk[..4], tip.to_le_bytes());

    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.applied_height(), Some(tip));
    assert_walk_is_join(&q, A, 3);
    drop(q);

    // A file that names a block this store does not have says nothing of
    // what the lists hold: the index is built again.
    let path = dir.path().join(SH_SPEND_APPLIED_NAME);
    let unknown = [&(tip + 5).to_le_bytes()[..], &[7; 32]].concat();
    std::fs::write(&path, unknown).unwrap();
    let q = reopen(dir.path());
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(!keys.scan_done && keys.keys.is_empty(), "{keys:?}");
}

/// A as tracked with `creates` creates in one block and a complete
/// history, then `spends` live spending transactions of one input each.
fn tracked(q: &Query, g: &mut Gen, creates: u32, spends: usize) -> Vec<[u8; 32]> {
    g.first(q);
    let a = g.pay_each(q, A, creates);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(q).stopped);
    assert!(history(q, A).unwrap().2, "history done");
    if spends > 0 {
        g.spend(q, &a[..spends], 1);
    }
    a
}

/// A page as Esplora asks for it, with the reader's own page budget.
fn bounded_page(q: &Query, f: &HistoryFilter) -> Result<Vec<ScriptHashTxSummary>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    q.scripthash_history_summary_filtered_in(&script_hash(A), f, &view)
        .map(|p| p.rows)
}

/// The reader's page budget is what a join of `cap` creates reads at three
/// pages each; unpaged answers keep `cap * 3 * 10 / 13` entries. A page is served at exactly the pages it reads, counted
/// from before the spend lists are read, and refused one page below.
#[test]
fn the_reader_serves_within_its_page_budget_counting_the_lists() {
    assert_eq!(sh_spend_reader_page_budget(T), 30);
    assert_eq!(sh_spend_reader_page_budget(10_000), 30_000);
    assert_eq!(sh_spend_reader_page_budget(0), u64::MAX);
    assert_eq!(sh_spend_reader_max_entries(T), 23);
    assert_eq!(sh_spend_reader_max_entries(10_000), 23_076);
    assert_eq!(sh_spend_reader_max_entries(0), u64::MAX);
    let (_dir, q) = new_query("shsr-budget");
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    let f = filter(None, 3);
    let want = joined_page(&q, A, None, 3);
    let (page, pages) = {
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        reader_budget_pages(|| bounded_page(&q, &f))
    };
    assert_eq!(page.unwrap(), want);
    // The page's own `pages=` starts after the lists; the budget's count
    // starts before them, so it is larger.
    let line = {
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        rbitcoin_log::capture_logs(true);
        bounded_page(&q, &f).unwrap();
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        logs.into_iter()
            .map(|l| l.1)
            .find(|l| l.contains("reader page"))
            .expect("reader line")
    };
    let page_pages: u64 = line
        .split(" pages=")
        .nth(1)
        .and_then(|t| t.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .expect(&line);
    assert!(pages > page_pages, "the lists are counted: {line}");
    {
        let _at = set_sh_spend_reader_page_budget(pages);
        assert_eq!(bounded_page(&q, &f).unwrap(), want, "at {pages} pages");
    }
    let _below = set_sh_spend_reader_page_budget(pages - 1);
    assert!(
        refused_as(bounded_page(&q, &f), ShSpendRefusal::PageBudget),
        "one page below {pages}"
    );
}

/// A done script of `n` creates, `per_block` to a block, half spent before
/// the scan and half after.
fn large_script(q: &Query, g: &mut Gen, n: u32, per_block: u32) -> Vec<[u8; 32]> {
    g.first(q);
    let mut a = Vec::new();
    for _ in 0..n / per_block {
        a.extend(g.pay_each(q, A, per_block));
    }
    for c in a[..(n as usize) / 2].chunks(per_block as usize) {
        g.spend(q, c, 1);
    }
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(q).stopped);
    for c in a[(n as usize) / 2..].chunks(per_block as usize) {
        g.spend(q, c, 1);
    }
    a
}

/// A height-ascending page takes each output's spend slot from its
/// create's row at the output's own vout: A is paid at vout 1 of every
/// tx, next to an output of C at vout 0, and half of A's outputs are spent.
/// Every offset of the paged join, ascending, is the unpaged join's.
#[test]
fn an_ascending_page_reads_the_spend_slot_of_its_own_vout() {
    let (_dir, q) = new_query("shsr-asc-vout");
    let mut g = Gen::default();
    g.first(&q);
    let mut paid = Vec::new();
    for _ in 0..4 {
        let fund: Vec<(u64, &[u8])> = (0..30).map(|_| (10_000u64, C)).collect();
        let cb = g.tx(&[], &fund);
        let cb_id = cb.tx.txid;
        let mut txs = vec![cb];
        for i in 0..30 {
            txs.push(g.tx(&[(cb_id, i)], &[(8_000, C), (1_000, A)]));
        }
        paid.extend(txs[1..].iter().map(|t| t.tx.txid));
        g.block(&q, &txs);
    }
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(&q).stopped);
    for group in paid[..60].chunks(20) {
        let mut txs = vec![g.tx(&[], &[(50, C)])];
        for id in group {
            txs.push(g.tx(&[(*id, 1)], &[(900, C)]));
        }
        g.block(&q, &txs);
    }
    let mut all = joined_all(&q, A);
    all.reverse();
    assert_eq!(all.len(), 180, "120 creates and 60 spenders");
    for offset in (0..all.len()).step_by(7) {
        let want: Vec<_> = all.iter().skip(offset).take(10).cloned().collect();
        assert_eq!(
            offset_page(&q, offset, HistoryOrder::HeightAsc, 10, false),
            want,
            "offset {offset}"
        );
    }
}

/// The budget is on pages read, not on list length: 2000 creates and 2000
/// spenders spread 100 to a block are served in both orders under the
/// default budget of a cap of 200 (600 pages), far more entries than that
/// cap's creates.
#[test]
fn a_spread_script_is_served_under_the_default_budget_however_long_its_lists() {
    let (_dir, q) = new_query("shsr-budget-spread");
    let mut g = Gen::default();
    large_script(&q, &mut g, 800, 50);
    q.set_max_sh_creates(200);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        let f = HistoryFilter {
            order,
            ..filter(None, 25)
        };
        let want = {
            let _lift = lift_max_sh_creates();
            bounded_page(&q, &f).unwrap()
        };
        assert_eq!(want.len(), 25);
        let (page, pages) = reader_budget_pages(|| bounded_page(&q, &f));
        assert_eq!(page.unwrap(), want, "{order:?}");
        assert!(pages <= 600, "{order:?} read {pages} pages");
    }
}

/// With every entry at one height a page reads the lists of that height
/// but the inputs of its own rows only: 2000 creates in one block and 1000
/// spenders in each of two are served in both orders under the default
/// budget of a cap of 200 (600 pages), at every offset into a block.
#[test]
fn a_bunched_page_reads_the_inputs_of_its_rows_only() {
    let (_dir, q) = new_query("shsr-budget-bunched");
    let mut g = Gen::default();
    large_script(&q, &mut g, 800, 800);
    q.set_max_sh_creates(200);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        for offset in [0, 390, 400, 1_190] {
            let f = HistoryFilter {
                order,
                offset,
                ..filter(None, 25)
            };
            let want = {
                let _lift = lift_max_sh_creates();
                bounded_page(&q, &f).unwrap()
            };
            assert_eq!(want.len(), 25, "{order:?} at {offset}");
            let (page, pages) = reader_budget_pages(|| bounded_page(&q, &f));
            assert_eq!(page.unwrap(), want, "{order:?} at {offset}");
            assert!(pages <= 600, "{order:?} at {offset} read {pages} pages");
        }
    }
}

/// A page whose own rows' inputs read more than the budget stops partway:
/// 500 rows of one block are refused having read fewer pages than the
/// whole page reads with the budget lifted.
#[test]
fn a_page_over_the_budget_stops_before_it_reads_the_page() {
    let (_dir, q) = new_query("shsr-budget-stop");
    let mut g = Gen::default();
    large_script(&q, &mut g, 400, 400);
    q.set_max_sh_creates(80);
    let f = filter(None, 200);
    let full = {
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        let r0 = rbitcoin_store::read_count::now();
        assert_eq!(bounded_page(&q, &f).unwrap().len(), 200);
        rbitcoin_store::read_count::now().since(r0).pages
    };
    let r0 = rbitcoin_store::read_count::now();
    let r = bounded_page(&q, &f);
    let stopped = rbitcoin_store::read_count::now().since(r0).pages;
    assert!(refused_as(r, ShSpendRefusal::PageBudget));
    assert!(
        stopped > 240,
        "read past the budget before it stopped: {stopped}"
    );
    // The page's pages go to its spenders' inputs; it checks before each
    // spender's, so it stops long before the whole page.
    assert!(
        stopped < full / 2,
        "stopped at {stopped} pages, the whole page reads {full}"
    );
}

/// Above `--heavy-sh-creates` creates plus spenders the reader takes the
/// node's heavy turn; a turn held elsewhere refuses the page so the caller
/// waits. At the setting it reads without the turn.
#[test]
fn the_reader_takes_the_heavy_turn_above_heavy_sh_creates_counting_spenders() {
    let (_dir, q) = new_query("shsr-heavy");
    let mut g = Gen::default();
    tracked(&q, &mut g, 20, 3);
    let held = std::sync::Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    q.set_heavy_sh_creates(20);
    let r = bounded_page(&q, &filter(None, 3));
    assert!(
        matches!(r, Err(QueryError::Rejected("heavy turn busy"))),
        "20 creates and 3 spenders are above 20: {r:?}"
    );
    q.set_heavy_sh_creates(23);
    let _budget = set_sh_spend_reader_page_budget(u64::MAX);
    let page = bounded_page(&q, &filter(None, 3)).expect("light at 23");
    drop(held);
    assert_eq!(page, joined_page(&q, A, None, 3));
}

/// The spenders of the blocks above the applied height count for a page's
/// heavy turn as the listed ones do.
#[test]
fn the_reader_counts_the_gap_for_the_heavy_turn() {
    let (_dir, q) = new_query("shsr-heavy-gap");
    let mut g = Gen::default();
    let a = tracked(&q, &mut g, 20, 3);
    let applied = q.sh_spend.applied_height();
    g.no_apply = true;
    g.spend(&q, &a[10..12], 1);
    assert_eq!(q.sh_spend.applied_height(), applied, "nothing applied");
    let _held = std::sync::Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    let _budget = set_sh_spend_reader_page_budget(u64::MAX);
    q.set_heavy_sh_creates(24);
    let r = bounded_page(&q, &filter(None, 3));
    assert!(
        matches!(r, Err(QueryError::Rejected("heavy turn busy"))),
        "20 creates, 3 listed spenders and 2 in the gap are above 24: {r:?}"
    );
    q.set_heavy_sh_creates(25);
    bounded_page(&q, &filter(None, 3)).expect("light at 25");
}

/// Oldest-first pages from the reader equal the same pages with the cap
/// lifted, page after page from the oldest, and together are the unpaged
/// join reversed, across the history and the live list. Each page logs the
/// reader's line with `order=asc`.
#[test]
fn oldest_first_reader_pages_are_the_joined_pages_reversed() {
    let (_dir, q) = new_query("shsr-asc");
    let mut g = Gen::default();
    let (a, _l) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    g.spend(&q, &a[10..13], 3);
    let asc = |after: Option<[u8; 32]>, k: usize| HistoryFilter {
        limit: Some(k),
        after_txid: after,
        order: HistoryOrder::HeightAsc,
        ..HistoryFilter::open()
    };
    let mut want = joined_all(&q, A);
    want.reverse();
    for k in [1usize, 2, 3, 25] {
        let mut after = None;
        let mut walked = Vec::new();
        loop {
            let page = reader_page_with(&q, &asc(after, k)).expect("reader answers");
            let lifted = {
                let view = q.pin_sh_chain_view().unwrap().expect("sh view");
                let _lift = lift_max_sh_creates();
                q.scripthash_history_summary_filtered_in(&script_hash(A), &asc(after, k), &view)
                    .unwrap()
                    .rows
            };
            assert_eq!(page, lifted, "k={k} after {after:?}");
            let Some(last) = page.last() else {
                break;
            };
            after = Some(last.txid);
            walked.extend(page);
        }
        assert_eq!(walked, want, "k={k}");
    }
}

/// [`reader_page`] for any filter.
fn reader_page_with(q: &Query, f: &HistoryFilter) -> Result<Vec<ScriptHashTxSummary>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    rbitcoin_log::capture_logs(true);
    let r = q.scripthash_history_summary_filtered_in(&script_hash(A), f, &view);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter()
            .any(|l| l.1.contains("reader page") && l.1.contains(" order=asc ")),
        "{logs:?}"
    );
    r.map(|p| {
        assert!(!p.cursor_missing);
        p.rows
    })
}

/// Store pages one reader answer reads, for
/// `sh_spend_reader_page_budget`: a newest page, an oldest page and the
/// unpaged `/utxo`, on scripts with every entry at one height (bunched) and
/// spread over blocks of 100. Run with `--ignored --nocapture`.
#[test]
#[ignore]
fn measure_reader_pages_per_answer() {
    for (n, per_block) in [
        (2_000u32, 2_000u32),
        (8_000, 8_000),
        (32_000, 32_000),
        (2_000, 100),
        (8_000, 100),
        (32_000, 100),
    ] {
        let (_dir, q) = new_query("shsr-measure");
        let mut g = Gen::default();
        g.first(&q);
        let mut a = Vec::new();
        for _ in 0..n / per_block {
            a.extend(g.pay_each(&q, A, per_block));
        }
        for c in a[..(n as usize) / 2].chunks(per_block as usize) {
            g.spend(&q, c, 1);
        }
        q.set_sh_spend_index(true).unwrap();
        let stop = AtomicBool::new(false);
        q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
            .unwrap()
            .expect("scan ran");
        assert!(!round(&q).stopped);
        for c in a[(n as usize) / 2..].chunks(per_block as usize) {
            g.spend(&q, c, 1);
        }
        let view = q.pin_sh_chain_view().unwrap().expect("sh view");
        let sh = script_hash(A);
        let _allow = allow_sh_spend_reader();
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        let _entries = set_sh_spend_reader_max_entries(u64::MAX);
        let mut pages = Vec::new();
        for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
            let f = HistoryFilter {
                order,
                ..filter(None, 25)
            };
            let r0 = rbitcoin_store::read_count::now();
            let page = q
                .scripthash_history_summary_filtered_in(&sh, &f, &view)
                .unwrap();
            assert_eq!(page.rows.len(), 25);
            pages.push(rbitcoin_store::read_count::now().since(r0).pages);
        }
        let r0 = rbitcoin_store::read_count::now();
        let utxos = q.scripthash_listunspent_in(&sh, &view).unwrap();
        pages.push(rbitcoin_store::read_count::now().since(r0).pages);
        println!(
            "measure n={n} per_block={per_block} utxos={} desc_pages={} asc_pages={} utxo_pages={}",
            utxos.len(),
            pages[0],
            pages[1],
            pages[2]
        );
    }
}

/// The unpaged answers Esplora `/utxo` and the stats build: the unspent
/// outputs, the chain stats and the balance at one view.
type Unpaged = (
    Result<Vec<rbitcoin_query::ScriptHashUtxo>, QueryError>,
    Result<rbitcoin_query::ScriptHashChainStats, QueryError>,
    Result<rbitcoin_query::ScriptHashBalance, QueryError>,
);

fn unpaged(q: &Query, script: &[u8]) -> Unpaged {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let sh = script_hash(script);
    let mut slot = None;
    (
        q.scripthash_listunspent_in(&sh, &view),
        q.scripthash_chain_stats_in(&sh, &view),
        q.scripthash_balance_slot_in(&sh, &mut slot, &view),
    )
}

/// [`unpaged`] with the reader allowed, its entry bound and the page
/// budget of its gap lifted.
fn unpaged_reader(q: &Query, script: &[u8]) -> Unpaged {
    let _allow = allow_sh_spend_reader();
    let _bound = set_sh_spend_reader_max_entries(u64::MAX);
    let _gap = set_sh_spend_reader_page_budget(u64::MAX);
    unpaged(q, script)
}

/// [`unpaged`] with the cap lifted: the full join.
fn unpaged_joined(q: &Query, script: &[u8]) -> Unpaged {
    let _lift = lift_max_sh_creates();
    unpaged(q, script)
}

fn all_capped(u: &Unpaged) -> bool {
    let cap = |e: Option<&QueryError>| matches!(e, Some(QueryError::ShCreatesCap { .. }));
    cap(u.0.as_ref().err()) && cap(u.1.as_ref().err()) && cap(u.2.as_ref().err())
}

fn all_refused_as(u: &Unpaged, why: ShSpendRefusal) -> bool {
    let is =
        |e: Option<&QueryError>| matches!(e, Some(QueryError::ShSpendUnavailable(w)) if *w == why);
    is(u.0.as_ref().err()) && is(u.1.as_ref().err()) && is(u.2.as_ref().err())
}

/// One joined output: create, vout, spent, and each spender's fk, txid
/// and height.
type JoinedRow = (Fk, u32, bool, Vec<(Fk, [u8; 32], u32)>);

/// The unpaged join with spender identity, as rows.
fn history_join(q: &Query, script: &[u8]) -> Vec<JoinedRow> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    q.sh_join(&script_hash(script), ShJoinNeed::HISTORY, None, &view)
        .unwrap()
        .into_iter()
        .map(|r| {
            let spenders = r
                .spenders
                .iter()
                .map(|s| (s.fk, s.txid, s.height))
                .collect();
            (r.out.create_tx_fk, r.out.vout, r.spent, spenders)
        })
        .collect()
}

fn assert_unpaged_is_join(q: &Query, script: &[u8]) {
    let (u, s, b) = unpaged_reader(q, script);
    let (ju, js, jb) = unpaged_joined(q, script);
    assert_eq!(u.unwrap(), ju.unwrap(), "utxos");
    assert_eq!(s.unwrap(), js.unwrap(), "chain stats");
    assert_eq!(b.unwrap(), jb.unwrap(), "balance");
    let read = {
        let _allow = allow_sh_spend_reader();
        let _bound = set_sh_spend_reader_max_entries(u64::MAX);
        let _gap = set_sh_spend_reader_page_budget(u64::MAX);
        history_join(q, script)
    };
    let joined = {
        let _lift = lift_max_sh_creates();
        history_join(q, script)
    };
    assert_eq!(read, joined, "join with spender identity");
    assert!(read.iter().any(|r| !r.3.is_empty()), "some output is spent");
}

/// Above the cap, the unspent outputs, the chain stats and the balance of
/// a script with a complete spend history come from the reader and equal
/// the full join: across the history and the live list, a spend a
/// disconnect replaced, a tx spending several outputs, a create spent in
/// its own block, and blocks the view holds before the lists do. The
/// reader logs its reads at INFO.
#[test]
fn unpaged_joins_above_the_cap_answer_from_the_reader() {
    let (_dir, q) = new_query("shsr-unpaged");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    g.disconnect(&q);
    g.spend(&q, &[a[8], a[9]], 1);
    g.spend(&q, &a[10..13], 3);
    // A create paying A at outputs 1 and 2, and a spend of output 2 only.
    let cb = g.tx(&[], &[(10_000, C)]);
    let pay = g.tx(&[(cb.tx.txid, 0)], &[(500, C), (1_000, A), (700, A)]);
    let pay_id = pay.tx.txid;
    g.block(&q, &[cb, pay]);
    let spend = g.tx(&[(pay_id, 2)], &[(600, C)]);
    let cb = g.tx(&[], &[(10_000, C)]);
    g.block(&q, &[cb, spend]);
    assert_unpaged_is_join(&q, A);
    let (u, s, _) = unpaged_joined(&q, A);
    let (u, s) = (u.unwrap(), s.unwrap());
    assert_eq!(u.len(), 30 - 13 + 1, "the coins nobody spent and output 1");
    assert_eq!(
        s.spent_txo_count,
        13 + 1 + 1,
        "a0..a12, the self-spent create, output 2"
    );
    assert_eq!(
        s.funded_txo_count,
        30 + 1 + 2,
        "30 pays, the last block's create, two outputs"
    );

    rbitcoin_log::capture_logs(true);
    let (r, _, _) = unpaged_reader(&q, A);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(r.unwrap(), u);
    let line = logs
        .iter()
        .find(|l| l.1.contains("sh-spend-index: reader join"))
        .unwrap_or_else(|| panic!("{logs:?}"));
    assert_eq!(line.0, Level::Debug);
    assert!(
        line.1.starts_with(&format!(
            "query: sh-spend-index: reader join outs={} spenders=",
            33
        )),
        "{}",
        line.1
    );

    let applied = q.sh_spend.applied_height().unwrap();
    g.no_apply = true;
    g.spend(&q, &[a[13], a[14]], 1);
    g.pay_each(&q, A, 2);
    assert_eq!(
        q.sh_spend.applied_height(),
        Some(applied),
        "nothing applied"
    );
    assert_unpaged_is_join(&q, A);
    let (u, _, _) = unpaged_reader(&q, A);
    assert_eq!(
        u.unwrap().len(),
        30 - 15 + 1 + 2,
        "the gap's spend and pays count"
    );
}

/// Electrum does not take the reader: without the Esplora guard every
/// unpaged answer above the cap is refused. With the guard, a script whose
/// history is not done and a script above the reader's entry bound are
/// refused too.
#[test]
fn unpaged_joins_keep_the_cap_without_the_guard_a_done_history_or_room_in_the_bound() {
    let (_dir, q) = new_query("shsr-unpaged-cap");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 21);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!history(&q, A).unwrap().2);
    assert!(
        all_refused_as(&unpaged_reader(&q, A), ShSpendRefusal::Building),
        "history not done"
    );
    assert!(!round(&q).stopped);
    assert!(history(&q, A).unwrap().2);
    assert!(all_capped(&unpaged(&q, A)), "no guard, no reader");
    g.spend(&q, &a[..2], 1);
    let served = {
        let _allow = allow_sh_spend_reader();
        unpaged(&q, A)
    };
    assert_eq!(
        served.0.unwrap(),
        unpaged_joined(&q, A).0.unwrap(),
        "21 + 2 entries"
    );
    g.spend(&q, &a[2..3], 1);
    let refused = {
        let _allow = allow_sh_spend_reader();
        unpaged(&q, A)
    };
    assert!(
        all_refused_as(&refused, ShSpendRefusal::PageBudget),
        "21 + 3 entries"
    );
}

/// `--utxos-limit` refuses a list longer than the limit only for a script
/// above the cap, the one the reader answers.
#[test]
fn the_utxos_limit_refuses_only_above_the_cap() {
    let (_dir, q) = new_query("shsr-utxos-limit");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, T + 1);
    g.pay_each(&q, B, T);
    assert_eq!(q.utxos_limit(), rbitcoin_query::DEFAULT_UTXOS_LIMIT);
    q.set_utxos_limit(3);
    let (a, b) = (script_hash(A), script_hash(B));
    assert!(q.sh_utxos_limit(&a, 3).is_ok(), "at the limit");
    match q.sh_utxos_limit(&a, 4) {
        Err(e @ QueryError::TooManyUtxos { utxos: 4, limit: 3 }) => {
            assert_eq!(
                e.to_string(),
                "Too many unspent transaction outputs (>3). Contact support to raise limits."
            )
        }
        other => panic!("{other:?}"),
    }
    assert!(
        q.sh_utxos_limit(&b, 4).is_ok(),
        "B is at the cap, not above"
    );
    let _lift = lift_max_sh_creates();
    assert!(
        q.sh_utxos_limit(&a, 4).is_ok(),
        "a lifted cap reads every create"
    );
}

/// The page of `k` after `after` in `order`: from the reader as Esplora
/// asks for it (budget lifted) when `reader`, else with the cap lifted.
fn page_in(
    q: &Query,
    after: Option<[u8; 32]>,
    order: HistoryOrder,
    k: usize,
    reader: bool,
) -> rbitcoin_query::FilteredHistory<ScriptHashTxSummary> {
    page_of(q, A, after, order, k, reader)
}

/// [`page_in`] of `script`.
fn page_of(
    q: &Query,
    script: &[u8],
    after: Option<[u8; 32]>,
    order: HistoryOrder,
    k: usize,
    reader: bool,
) -> rbitcoin_query::FilteredHistory<ScriptHashTxSummary> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let f = HistoryFilter {
        limit: Some(k),
        after_txid: after,
        order,
        ..HistoryFilter::open()
    };
    let sh = script_hash(script);
    if reader {
        let _allow = allow_sh_spend_reader();
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        q.scripthash_history_summary_filtered_in(&sh, &f, &view)
            .unwrap()
    } else {
        let _lift = lift_max_sh_creates();
        q.scripthash_history_summary_filtered_in(&sh, &f, &view)
            .unwrap()
    }
}

/// From every cursor of A's history, and from none, in both orders: the
/// reader's page is the `k` rows right after the cursor in the whole
/// history, so a cursor inside a block continues with the next row of that
/// block. Without a cursor, at the middle one and at the last the lifted
/// page is the same.
fn assert_every_cursor_is_join(q: &Query, k: usize) {
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        let mut all = joined_all(q, A);
        if order == HistoryOrder::HeightAsc {
            all.reverse();
        }
        let cursors = std::iter::once(None).chain(all.iter().map(|r| Some(r.txid)));
        for (i, after) in cursors.enumerate() {
            let page = page_in(q, after, order, k, true);
            assert!(!page.cursor_missing, "{order:?} after {after:?}");
            let want: Vec<_> = all.iter().skip(i).take(k).cloned().collect();
            assert_eq!(page.rows, want, "{order:?} k={k} after row {i}");
            if [0, all.len() / 2, all.len()].contains(&i) {
                assert_eq!(
                    page.rows,
                    page_in(q, after, order, k, false).rows,
                    "{order:?} k={k} after row {i}: lifted"
                );
            }
        }
    }
}

/// A cursor on a tx in the middle of a block that pays A many times:
/// the next page starts with the row right after it, in both orders. The
/// rows of a block are in block order, which is not their txid order.
#[test]
fn a_cursor_inside_a_block_continues_right_after_it_in_both_orders() {
    let (_dir, q) = new_query("shsr-deep-tie");
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    g.pay_each(&q, A, 4);
    let all = joined_all(&q, A);
    assert!(all.windows(2).all(|w| w[0].chain_key() > w[1].chain_key()));
    assert!(all
        .windows(2)
        .any(|w| w[0].height == w[1].height && w[0].txid < w[1].txid));
    let h = all[0].height;
    let mid: Vec<usize> = (1..all.len() - 1)
        .filter(|&i| all[i - 1].height == all[i].height && all[i + 1].height == all[i].height)
        .collect();
    assert!(mid.len() > 10, "rows inside one block: {}", mid.len());
    for &i in &mid {
        let page = page_in(&q, Some(all[i].txid), HistoryOrder::NewestFirst, 3, true);
        assert_eq!(page.rows[0], all[i + 1], "newest first after row {i}");
        let page = page_in(&q, Some(all[i].txid), HistoryOrder::HeightAsc, 3, true);
        assert_eq!(page.rows[0], all[i - 1], "oldest first after row {i}");
    }
    assert!(all.iter().any(|r| r.height < h));
    assert_every_cursor_is_join(&q, 3);
    assert_every_offset_is_join(&q, 3);
}

/// The page of `k` after `offset` rows in `order` at `view`: from the
/// reader as Esplora asks for it (budget lifted) when `reader`, else with
/// the cap lifted, which answers from the join below the cap.
fn offset_page_at(
    q: &Query,
    view: &rbitcoin_query::ChainView,
    offset: usize,
    order: HistoryOrder,
    k: usize,
    reader: bool,
) -> Vec<ScriptHashTxSummary> {
    offset_page_of(q, A, view, offset, order, k, reader)
}

/// [`offset_page_at`] of `script`.
fn offset_page_of(
    q: &Query,
    script: &[u8],
    view: &rbitcoin_query::ChainView,
    offset: usize,
    order: HistoryOrder,
    k: usize,
    reader: bool,
) -> Vec<ScriptHashTxSummary> {
    let f = HistoryFilter {
        limit: Some(k),
        offset,
        order,
        ..HistoryFilter::open()
    };
    let sh = script_hash(script);
    let page = if reader {
        let _allow = allow_sh_spend_reader();
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        q.scripthash_history_summary_filtered_in(&sh, &f, view)
            .unwrap()
    } else {
        let _lift = lift_max_sh_creates();
        q.scripthash_history_summary_filtered_in(&sh, &f, view)
            .unwrap()
    };
    assert!(!page.cursor_missing);
    page.rows
}

/// [`offset_page_at`] at the tip.
fn offset_page(
    q: &Query,
    offset: usize,
    order: HistoryOrder,
    k: usize,
    reader: bool,
) -> Vec<ScriptHashTxSummary> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    offset_page_at(q, &view, offset, order, k, reader)
}

/// The `k` rows after `offset` in `order`, sliced from `newest`, the
/// whole history newest first ([`joined_all`]): the reference a reader
/// page is held to, one unpaged join for every offset of a test.
/// Both orders follow the position in the block at one height. The
/// paged join below the cap answers each offset with a join of its own;
/// [`assert_every_offset_is_join`] holds it to the same rows.
fn join_slice(
    newest: &[ScriptHashTxSummary],
    offset: usize,
    order: HistoryOrder,
    k: usize,
) -> Vec<ScriptHashTxSummary> {
    match order {
        HistoryOrder::NewestFirst => newest.iter().skip(offset).take(k).cloned().collect(),
        HistoryOrder::HeightAsc => {
            let mut asc = newest.to_vec();
            asc.sort_by_key(ScriptHashTxSummary::chain_key);
            asc.into_iter().skip(offset).take(k).collect()
        }
    }
}

/// Every offset of A's history up to past its end, in both orders: the
/// reader's page and the page of the join below the cap are both the `k`
/// rows after `offset` in the whole history.
fn assert_every_offset_is_join(q: &Query, k: usize) {
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        let mut all = joined_all(q, A);
        if order == HistoryOrder::HeightAsc {
            all.reverse();
        }
        for offset in 0..=all.len() + 1 {
            let want: Vec<_> = all.iter().skip(offset).take(k).cloned().collect();
            assert_eq!(
                offset_page(q, offset, order, k, true),
                want,
                "{order:?} k={k} offset={offset}: reader"
            );
            if [0, all.len() / 2, all.len()].contains(&offset) {
                assert_eq!(
                    offset_page(q, offset, order, k, false),
                    want,
                    "{order:?} k={k} offset={offset}: join below the cap"
                );
            }
        }
    }
}

/// What the offset walk counts on: every strong fk at or below the view in
/// A's create list pays A, every one in its spend lists (history and live)
/// spends an output that pays A, and those fks, each once, are the rows of
/// the whole history.
fn assert_lists_are_the_rows(q: &Query) {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let sh = script_hash(A);
    let strong = |fks: Vec<Fk>| -> Vec<Fk> {
        fks.into_iter()
            .filter(|f| q.confirmed_strong_in(*f, &view).unwrap())
            .collect()
    };
    let creates = strong(q.store.scripthash.create_fks(&sh).unwrap());
    let mut spenders = history(q, A).expect("tracked").1;
    spenders.extend(q.sh_spend_live(&sh).unwrap().expect("tracked").1);
    let spenders = strong(spenders);
    let pays = |fk: Fk| -> Vec<bool> {
        let outs = q.tx_output_run_class_a(fk).unwrap();
        outs.iter().map(|o| o.script == A).collect()
    };
    for fk in &creates {
        assert!(pays(*fk).contains(&true), "create {fk:?} pays A");
    }
    for fk in &spenders {
        let prevouts = q.tx_prevouts_for_fk(*fk).unwrap();
        assert!(
            prevouts
                .iter()
                .any(|(p, v)| !p.is_null() && pays(*p)[*v as usize]),
            "spender {fk:?} spends an output of A"
        );
    }
    let mut rows: Vec<Fk> = creates.into_iter().chain(spenders).collect();
    rows.sort_unstable_by_key(|f| f.0);
    rows.dedup();
    let mut want: Vec<Fk> = joined_all(q, A).iter().map(|r| r.tx_fk).collect();
    want.sort_unstable_by_key(|f| f.0);
    assert_eq!(
        rows, want,
        "the lists, each tx once, are the history's rows"
    );
}

/// Offsets across history and live list, a live spend a disconnect took
/// out, a tx spending several outputs, a create spent in its own block,
/// and a tx that spends an output of A and pays A, in both lists: every
/// offset gives the join's rows, and the lists the walk counts are
/// exactly the history's rows.
#[test]
fn every_offset_is_the_join_across_history_and_live() {
    let (_dir, q) = new_query("shsr-offset");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    g.disconnect(&q);
    g.spend(&q, &[a[8], a[9]], 1);
    g.spend(&q, &a[10..13], 3);
    let cb = g.tx(&[], &[(10_000, C)]);
    let change = g.tx(&[(a[13], 0)], &[(500, A)]);
    let change_fk = {
        let h = g.block(&q, &[cb, change]);
        q.block_tx_fks(Height(h)).unwrap()[1]
    };
    let sh = script_hash(A);
    assert!(q
        .store
        .scripthash
        .create_fks(&sh)
        .unwrap()
        .contains(&change_fk));
    assert!(q
        .sh_spend_live(&sh)
        .unwrap()
        .unwrap()
        .1
        .contains(&change_fk));
    assert_lists_are_the_rows(&q);
    for k in [1, 2, 5, 25] {
        assert_every_offset_is_join(&q, k);
    }
    // Lists read a few fks per call, as a list longer than one read is.
    for n in [1, 2, 3] {
        let _chunk = set_offset_walk_chunk(n);
        assert_every_offset_is_join(&q, 2);
    }
    // At a view two blocks below the tip (`?asof=`) the lists hold fks
    // above the view, which no row of that view counts.
    let old = q.pin_sh_chain_view().unwrap().expect("sh view");
    g.spend(&q, &a[14..16], 1);
    let cb = g.tx(&[], &[(10_000, C)]);
    let pay = g.tx(&[(a[16], 0)], &[(500, A), (500, A)]);
    g.block(&q, &[cb, pay]);
    let old = q
        .pin_sh_chain_view_at(&old.hash)
        .unwrap()
        .expect("old view");
    let all_old = {
        let _lift = lift_max_sh_creates();
        let f = HistoryFilter {
            order: HistoryOrder::NewestFirst,
            ..HistoryFilter::open()
        };
        q.scripthash_history_summary_filtered_in(&sh, &f, &old)
            .unwrap()
            .rows
    };
    assert!(all_old.len() + 2 <= joined_all(&q, A).len());
    for (order, rev) in [
        (HistoryOrder::NewestFirst, false),
        (HistoryOrder::HeightAsc, true),
    ] {
        let mut want_all = all_old.clone();
        if rev {
            want_all.reverse();
        }
        for offset in 0..=want_all.len() + 1 {
            let want: Vec<_> = want_all.iter().skip(offset).take(3).cloned().collect();
            assert_eq!(
                offset_page_at(&q, &old, offset, order, 3, true),
                want,
                "{order:?} offset={offset} at the older view"
            );
        }
    }
}

/// The offset walk reads its lists under the page's budget: with the
/// lists read one fk per call, a budget that holds the first page stops a
/// page far into the history oldest first, where the create list is
/// still read long after the spend lists ended, with the budget's refusal.
#[test]
fn the_offset_walk_stops_at_the_page_budget() {
    let (_dir, q) = new_query("shsr-offset-budget");
    let mut g = Gen::default();
    tracked(&q, &mut g, 40, 2);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let sh = script_hash(A);
    let _allow = allow_sh_spend_reader();
    let _chunk = set_offset_walk_chunk(1);
    let page = |offset: usize, budget: u64| {
        let _max = set_sh_spend_reader_page_budget(budget);
        let f = HistoryFilter {
            limit: Some(2),
            offset,
            order: HistoryOrder::HeightAsc,
            ..HistoryFilter::open()
        };
        q.scripthash_history_summary_filtered_in(&sh, &f, &view)
            .map(|p| p.rows)
    };
    let all = joined_all(&q, A);
    let deep = all.len() - 2;
    let r0 = rbitcoin_store::read_count::now();
    assert_eq!(page(1, u64::MAX).unwrap().len(), 2);
    let first = rbitcoin_store::read_count::now().since(r0).pages;
    assert_eq!(page(1, first).unwrap().len(), 2, "the first page fits");
    let r1 = rbitcoin_store::read_count::now();
    assert_eq!(page(deep, u64::MAX).unwrap().len(), 2);
    let walked = rbitcoin_store::read_count::now().since(r1).pages;
    assert!(
        walked > first,
        "the deep walk reads more: {walked} > {first}"
    );
    assert!(
        refused_as(page(deep, first), ShSpendRefusal::PageBudget),
        "the deep page stops at the budget"
    );
}

/// A tx paying A and spending two outputs of A, in a block of its own
/// with a coinbase. Returns the txs.
fn pay_and_spend(g: &mut Gen, coins: &[[u8; 32]]) -> Vec<TxApply> {
    let cb = g.tx(&[], &[(10_000, C), (10_000, C)]);
    let cb_id = cb.tx.txid;
    let pay1 = g.tx(&[(cb_id, 0)], &[(1_000, A)]);
    let pay2 = g.tx(&[(cb_id, 1)], &[(1_000, A), (1_000, A)]);
    let ins: Vec<([u8; 32], u32)> = coins.iter().map(|c| (*c, 0)).collect();
    let spend = g.tx(&ins, &[(900, C)]);
    vec![cb, pay1, pay2, spend]
}

/// A block X paying and spending A is taken out by a reorg to B, which
/// holds the same txs at new fks, and B in turn by X again, which keeps
/// its old fks, below the fks of the blocks after it. At each stage every
/// cursor, in both orders, gives the joined page.
#[test]
fn deep_cursors_follow_the_join_across_a_reorg_and_back() {
    let (_dir, q) = new_query("shsr-deep-reorg");
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    let a2 = g.pay_each(&q, A, 6);
    let x_txs = pay_and_spend(&mut g, &a2[..2]);
    let hx = g.block(&q, &x_txs);
    let x_hash = g.tip.unwrap().2;
    let x_fks = q.block_tx_fks(Height(hx)).unwrap();
    g.spend(&q, &[a2[2]], 1);
    for k in [1, 2, 5] {
        assert_every_cursor_is_join(&q, k);
        assert_every_offset_is_join(&q, k);
    }
    assert_lists_are_the_rows(&q);

    // B: the same txs at the same height, at new fks.
    g.disconnect(&q);
    g.disconnect(&q);
    assert_eq!(g.block(&q, &x_txs), hx);
    let b_hash = g.tip.unwrap().2;
    assert_ne!(b_hash, x_hash);
    let b_fks = q.block_tx_fks(Height(hx)).unwrap();
    assert!(
        b_fks.iter().all(|f| f.0 > x_fks[x_fks.len() - 1].0),
        "B takes new fks"
    );
    g.spend(&q, &[a2[3]], 1);
    for k in [1, 2, 5] {
        assert_every_cursor_is_join(&q, k);
        assert_every_offset_is_join(&q, k);
    }
    assert_lists_are_the_rows(&q);

    // X again, at its old fks, above B's.
    g.disconnect(&q);
    g.disconnect(&q);
    g.reconnect(&q, hx, x_hash);
    assert_eq!(
        q.block_tx_fks(Height(hx)).unwrap(),
        x_fks,
        "X keeps its fks"
    );
    g.pay_each(&q, A, 2);
    g.spend(&q, &[a2[4]], 1);
    // The list walks X's old fks, then the newer blocks' above B's.
    let creates = q.store.scripthash.create_fks(&script_hash(A)).unwrap();
    assert!(x_fks[1..3].iter().all(|f| creates.contains(f)));
    assert!(!b_fks.iter().any(|f| creates.contains(f)));
    assert!(creates.last().unwrap().0 > b_fks[b_fks.len() - 1].0);
    for k in [1, 2, 5] {
        assert_every_cursor_is_join(&q, k);
        assert_every_offset_is_join(&q, k);
    }
    assert_lists_are_the_rows(&q);
}

/// A damaged block X leaves the best chain with the block Y above it, X's
/// body is dropped and fetched again, and both connect: X has new fks, above
/// the ones Y kept. Y spends a coin of X, whose old row its input names.
/// Every cursor, in both orders, still gives the joined page, and the
/// unpaged reads give the join.
#[test]
fn deep_cursors_follow_the_join_over_a_block_stored_again() {
    let (_dir, q) = new_query("shsr-deep-stored-again");
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    let coins = g.pay_each(&q, A, 6);
    let (h, prev_fk, prev_hash) = g.tip.unwrap();
    let x_txs = pay_and_spend(&mut g, &coins[..2]);
    let hx = g.block(&q, &x_txs);
    let x = fixture_header(hx, g.nonce, prev_fk, Some(prev_hash), &x_txs);
    assert_eq!((hx, x.hash), (h + 1, g.tip.unwrap().2));
    let hy = g.spend(&q, &[coins[2], coins[3], x_txs[1].tx.txid], 1);
    let y_hash = g.tip.unwrap().2;
    let y_fks = q.block_tx_fks(Height(hy)).unwrap();

    g.disconnect(&q);
    g.disconnect(&q);
    assert!(q.clear_archived_body(&x.hash).unwrap());
    q.commit_class_a_only(&x, &x_txs).unwrap();
    g.reconnect(&q, hx, x.hash);
    g.reconnect(&q, hy, y_hash);
    assert_eq!(q.block_tx_fks(Height(hy)).unwrap(), y_fks);
    let x_fks = q.block_tx_fks(Height(hx)).unwrap();
    assert!(x_fks[0].0 > y_fks[y_fks.len() - 1].0, "X is above Y");
    for k in [1, 2, 5] {
        assert_every_cursor_is_join(&q, k);
    }
    assert_unpaged_is_join(&q, A);
    // A block on top, at fks above both.
    g.spend(&q, &[coins[4]], 1);
    for k in [1, 2, 5] {
        assert_every_cursor_is_join(&q, k);
    }
    assert_unpaged_is_join(&q, A);
    assert_lists_are_the_rows(&q);
}

/// Three blocks with `pays` payments to A, taken out; those in `again` are
/// stored again before all connect, so their fks are above the others'. With
/// many payments the list is longer than one read of the walk: it goes on
/// past the first rows of a page while other blocks of the three can still
/// hold newer (or older) ones.
fn pages_over_blocks_stored_again(name: &str, pays: [u32; 3], again: &[usize]) -> (TempDir, Query) {
    let (dir, q) = new_query(name);
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    let mut blocks = Vec::new();
    for n in pays {
        let (_, prev_fk, prev_hash) = g.tip.unwrap();
        let coinbase = g.tx(&[], &vec![(10_000, C); n as usize]);
        let mut txs = vec![coinbase];
        for i in 0..n {
            let coin = (txs[0].tx.txid, i);
            txs.push(g.tx(&[coin], &[(1_000, A)]));
        }
        let h = g.block(&q, &txs);
        blocks.push((
            fixture_header(h, g.nonce, prev_fk, Some(prev_hash), &txs),
            txs,
        ));
    }
    for _ in &blocks {
        g.disconnect(&q);
    }
    for &i in again {
        let (header, txs) = &blocks[i];
        assert!(q.clear_archived_body(&header.hash).unwrap());
        q.commit_class_a_only(header, txs).unwrap();
    }
    for (header, _) in &blocks {
        let h = g.tip.unwrap().0 + 1;
        g.reconnect(&q, h, header.hash);
    }
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        let mut all = joined_all(&q, A);
        if order == HistoryOrder::HeightAsc {
            all.reverse();
        }
        let ends = (1..all.len()).filter(|&i| all[i - 1].height != all[i].height);
        for i in std::iter::once(0).chain(ends.flat_map(|i| [i - 1, i, i + 1])) {
            let after = i.checked_sub(1).map(|i| all[i].txid);
            let want: Vec<_> = all.iter().skip(i).take(2).cloned().collect();
            for reader in [true, false] {
                let page = page_in(&q, after, order, 2, reader);
                assert_eq!(page.rows, want, "{order:?} after row {i} reader={reader}");
            }
        }
    }
    (dir, q)
}

#[test]
fn a_newest_page_reads_past_two_blocks_stored_again() {
    pages_over_blocks_stored_again("shsr-again-newest", [260, 3, 3], &[0, 1]);
}

#[test]
fn an_oldest_page_reads_on_to_a_block_stored_again() {
    let (_dir, q) = pages_over_blocks_stored_again("shsr-again-oldest", [3, 3, 260], &[0]);
    // A list read gives a whole store page, so here the walk reads by 256.
    let fks = q.store.scripthash.create_fks(&script_hash(A)).unwrap();
    let mut from = |lo: u64, n: usize| {
        let above = fks.iter().copied().filter(|f| f.0 >= lo);
        Ok(above.take(n).collect::<Vec<_>>())
    };
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let low = view.height.0 - 2;
    let window = q
        .oldest_create_window_by(&mut from, 0, 2, low, false, &view)
        .unwrap();
    assert_eq!(window.bound, Some(low));
    let heights: Vec<u32> = window.creates.iter().map(|(h, _)| *h).collect();
    assert_eq!(heights, [low; 3]);
}

/// The page's last row is not the last one the walk read: the rows of the
/// three blocks come in another order than their heights.
#[test]
fn a_page_of_blocks_stored_again_ends_at_its_height() {
    let (_dir, q) = pages_over_blocks_stored_again("shsr-again-one", [1, 2, 1], &[0]);
    assert_every_offset_is_join(&q, 2);
    let (_dir, q) = pages_over_blocks_stored_again("shsr-again-two", [1, 2, 1], &[0, 1]);
    assert_every_offset_is_join(&q, 2);
}

/// A cursor on a tx that only a block off the best chain holds is not the
/// script's history: no rows and `cursor_missing` (Esplora's 422), from
/// the reader and with the cap lifted, in both orders.
#[test]
fn a_cursor_off_the_best_chain_is_missing() {
    let (_dir, q) = new_query("shsr-deep-unconfirmed");
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    let gone = g.pay_each(&q, A, 2);
    g.disconnect(&q);
    g.pay_each(&q, A, 3);
    g.spend(&q, &[], 1);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        for reader in [true, false] {
            let page = page_in(&q, Some(gone[0]), order, 3, reader);
            assert!(page.cursor_missing, "{order:?} reader={reader}");
            assert!(page.rows.is_empty(), "{order:?} reader={reader}");
        }
    }
    assert_every_cursor_is_join(&q, 3);
}

/// Store pages of the reader page of 25 after `after` in `order`, budget
/// lifted, with the rows. The page loads no list whole.
fn page_pages(
    q: &Query,
    after: Option<[u8; 32]>,
    order: HistoryOrder,
) -> (Vec<ScriptHashTxSummary>, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    let loads = (
        q.sh_posting_loads.load(Relaxed),
        q.sh_spend_list_loads.load(Relaxed),
    );
    let r0 = rbitcoin_store::read_count::now();
    let page = page_in(q, after, order, 25, true);
    let pages = rbitcoin_store::read_count::now().since(r0).pages;
    assert!(!page.cursor_missing);
    assert_eq!(
        (
            q.sh_posting_loads.load(Relaxed),
            q.sh_spend_list_loads.load(Relaxed)
        ),
        loads,
        "{order:?} after {after:?}: create list and spend lists read by range"
    );
    (page.rows, pages)
}

/// Entries in A's create list and both spend lists.
fn list_entries(q: &Query) -> usize {
    q.store
        .scripthash
        .create_fks(&script_hash(A))
        .unwrap()
        .len()
        + history(q, A).expect("tracked").1.len()
        + live(q, A).expect("tracked").1.len()
}

/// A done script whose every block pays A once and spends the coin the
/// block before paid, `n` blocks, half before the scan and half after: every
/// page holds about as many creates as spenders, wherever it starts.
fn even_script(q: &Query, g: &mut Gen, n: u32) {
    g.first(q);
    let mut prev: Option<[u8; 32]> = None;
    let block = |q: &Query, g: &mut Gen, prev: &mut Option<[u8; 32]>| {
        let cb = g.tx(&[], &[(10_000, C)]);
        let pay = g.tx(&[(cb.tx.txid, 0)], &[(1_000, A)]);
        let mut txs = vec![cb];
        if let Some(p) = *prev {
            txs.push(g.tx(&[(p, 0)], &[(900, C)]));
        }
        *prev = Some(pay.tx.txid);
        txs.push(pay);
        g.block(q, &txs);
    };
    for _ in 0..n / 2 {
        block(q, g, &mut prev);
    }
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(q).stopped);
    for _ in n / 2..n {
        block(q, g, &mut prev);
    }
}

/// A deep page reads its lists from the cursor's bound and loads none
/// whole: in both orders a page two thirds of the way in reads about the
/// pages of the first page, on a script whose pages all hold creates and
/// spenders alike.
#[test]
fn a_deep_page_reads_about_the_pages_of_the_first_page() {
    let (_dir, q) = new_query("shsr-deep-pages");
    let mut g = Gen::default();
    even_script(&q, &mut g, 200);
    assert!(list_entries(&q) > 350);
    let all = joined_all(&q, A);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        let (rows, first) = page_pages(&q, None, order);
        assert_eq!(rows.len(), 25);
        let mut ordered = all.clone();
        if order == HistoryOrder::HeightAsc {
            ordered.reverse();
        }
        let at = ordered.len() * 2 / 3;
        let (rows, deep) = page_pages(&q, Some(ordered[at].txid), order);
        assert_eq!(rows, ordered[at + 1..at + 26], "{order:?}");
        assert!(
            deep <= first + first / 4,
            "{order:?}: deep {deep}, first {first}"
        );
    }
}

/// An offset into lists of several pages, 2000 creates and 2000 spenders,
/// gives the join's rows at the middle and at the far end, in both orders.
#[test]
fn an_offset_into_long_lists_is_the_join() {
    let (_dir, q) = new_query("shsr-offset-long");
    let mut g = Gen::default();
    large_script(&q, &mut g, 800, 50);
    q.set_max_sh_creates(200);
    let newest = joined_all(&q, A);
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        for offset in [newest.len() / 2, newest.len() - 30] {
            assert_eq!(
                offset_page(&q, offset, order, 25, true),
                join_slice(&newest, offset, order, 25),
                "{order:?} {offset}"
            );
        }
    }
}

/// A's page reader at the tip as Esplora takes it, and its view.
fn page_reader(
    q: &Query,
) -> (
    rbitcoin_query::sh_spend_reader::ShSpendReader,
    rbitcoin_query::ChainView,
) {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let sh = script_hash(A);
    let creates = q.scripthash_create_count(&sh).unwrap();
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    let bound = rbitcoin_query::sh_spend_reader::ShSpendBound::Pages;
    match q.sh_spend_reader_or_miss(&sh, creates, &view, bound) {
        Ok(Ok(reader)) => (reader, view),
        Ok(Err(miss)) => panic!("no reader: {miss:?}"),
        Err(e) => panic!("{e}"),
    }
}

/// A reader takes the applied height, a disconnect starts, the reader
/// reads the lists: as long as the reader's view is live the lists hold the
/// spenders of the block being taken out, so none of its coins reads as
/// unspent.
#[test]
fn an_undo_keeps_the_spenders_while_a_view_of_the_block_is_live() {
    let (_dir, q) = new_query("shsr-undo-live");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    let tip = g.spend(&q, &a[8..10], 1);
    let (reader, view) = page_reader(&q);
    let fks = q.block_tx_fks(Height(tip)).unwrap();
    let _groups = q.sh_spend_undo(Height(tip), &fks);
    assert_eq!(q.sh_spend.applied_height(), Some(tip - 1));
    assert!(view.still_live(&q).unwrap());
    let newest = q.sh_spend_spenders_before(&reader, u64::MAX, 2).unwrap();
    assert_eq!(newest[newest.len() - 2..], fks[1..], "the tip's spenders");
}

/// The spenders leave the lists after the tip shrink: a disconnect whose
/// shrink fails takes none out, and the applied block is already the one
/// below, so the block is applied again and adds nothing twice.
#[test]
fn a_failed_tip_shrink_leaves_the_spend_lists_whole() {
    let (dir, q) = new_query("shsr-undo-shrink");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    let tip = g.spend(&q, &a[8..10], 1);
    let before = live(&q, A).unwrap();
    q.flush_for_shutdown().unwrap();
    rbitcoin_store::io_handle::arm_fail_flush(q.store().confirmed.arr.file.io_handle(), 1);
    assert!(q.disconnect_tip().is_err(), "the tip shrink sync failed");
    assert_eq!(live(&q, A).unwrap(), before);
    let applied = std::fs::read(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap();
    assert_eq!(q.sh_spend.applied_height(), Some(tip - 1));
    let (_, below) = q.header_at_height(Height(tip - 1)).unwrap().unwrap();
    assert!(
        applied.windows(32).any(|w| w == below.hash),
        "the applied block on disk is the one below"
    );
}

/// Two scripts of one create list with their histories complete, each
/// paid and spent below and above its `live_from`, their creates mixed on
/// the list.
fn done_siblings(label: &str) -> (TempDir, Query, Gen) {
    use super::siblings::{shared_slot, P, Q};
    let (dir, q, mut g) = shared_slot(label);
    for _ in 0..2 {
        assert!(!round(&q).stopped);
    }
    for (script, n) in [(P, 2), (Q, 4), (P, 3), (Q, 1), (P, 1)] {
        let coins = g.pay_each(&q, script, n);
        g.spend(&q, &coins[..1], 1);
    }
    let keys = q.sh_spend.snapshot().unwrap();
    for script in [P, Q] {
        assert!(keys.history_done.contains(&script_hash(script)));
    }
    let (p, s) = (script_hash(P), script_hash(Q));
    assert!(q.sh_same_head_word(&p, &s).unwrap());
    (dir, q, g)
}

/// A script that shares its create list with another one is paged by its
/// own creates: every page from every cursor, in both orders, is the
/// join's, and so are its unpaged answers.
#[test]
fn a_shared_create_list_pages_each_script_by_its_own_creates() {
    use super::siblings::{P, Q};
    let (_dir, q, _g) = done_siblings("shsr-siblings");
    for script in [P, Q] {
        assert_unpaged_is_join(&q, script);
        for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
            let mut all = joined_all(&q, script);
            if order == HistoryOrder::HeightAsc {
                all.reverse();
            }
            let cursors = std::iter::once(None).chain(all.iter().map(|r| Some(r.txid)));
            for (i, after) in cursors.enumerate() {
                let page = page_of(&q, script, after, order, 3, true);
                assert!(!page.cursor_missing);
                let want: Vec<_> = all.iter().skip(i).take(3).cloned().collect();
                assert_eq!(page.rows, want, "{order:?} after row {i}");
            }
        }
    }
}

/// Offsets into a script that shares its create list count its own rows,
/// with one list read per walk and with many.
#[test]
fn a_shared_create_list_counts_each_scripts_own_rows() {
    use super::siblings::{P, Q};
    let (_dir, q, _g) = done_siblings("shsr-siblings-offset");
    let every_offset = |q: &Query| {
        let view = q.pin_sh_chain_view().unwrap().expect("sh view");
        for script in [P, Q] {
            let all = joined_all(q, script);
            for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
                for offset in 0..=all.len() + 1 {
                    assert_eq!(
                        offset_page_of(q, script, &view, offset, order, 2, true),
                        join_slice(&all, offset, order, 2),
                        "{order:?} offset {offset}"
                    );
                }
            }
        }
    };
    every_offset(&q);
    let _chunk = set_offset_walk_chunk(2);
    every_offset(&q);
}

/// The files of the spend table in `dir`, without the keys file and the
/// applied block.
fn spend_table_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            let rel = p.strip_prefix(dir).unwrap().to_str().unwrap().to_owned();
            if !rel.starts_with("scripthash_spend.")
                || rel == SH_SPEND_APPLIED_NAME
                || rel == SH_SPEND_KEYS_NAME
            {
                continue;
            }
            if p.is_dir() {
                dirs.push(p);
            } else {
                files.push(p);
            }
        }
    }
    files
}

/// A stop after the tip shrink of a disconnect and before the unlink of the
/// block's spends: the next start has the keys, the applied block and the
/// tip below the block, and the lists as they were with it.
fn stop_before_the_unlink(dir: &std::path::Path, q: Query, g: &mut Gen) -> Query {
    drop(q);
    let lists: Vec<_> = spend_table_files(dir)
        .into_iter()
        .map(|p| (std::fs::read(&p).unwrap(), p))
        .collect();
    assert!(!lists.is_empty());
    let q = reopen(dir);
    g.disconnect(&q);
    drop(q);
    for p in spend_table_files(dir) {
        std::fs::remove_file(p).unwrap();
    }
    for (bytes, p) in lists {
        std::fs::write(p, bytes).unwrap();
    }
    reopen(dir)
}

/// A's history and live list as they are, before the chain check.
fn raw_lists(q: &Query) -> (Vec<Fk>, Vec<Fk>) {
    (history(q, A).unwrap().1, live(q, A).unwrap().1)
}

/// Eight blocks that only pay C: what is below them is below the block the
/// kept sets are seeded at.
fn bury(q: &Query, g: &mut Gen) {
    for _ in 0..8 {
        let cb = g.tx(&[], &[(10_000, C)]);
        g.block(q, &[cb]);
    }
}

/// `check` on a chain whose lists hold the spends of a block X off the best
/// chain, left by [`stop_before_the_unlink`]: right after the start, with
/// the same txs in another block, with blocks above that one, with X itself
/// connected again, with blocks above it, and once X is taken out in full.
/// The coins X spends are buried below it. X's spends sit in the history
/// list when `in_history`, else in the live list.
fn across_a_stop_before_the_unlink(label: &str, in_history: bool, check: &dyn Fn(&Query, &str)) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..3], 1);
    bury(&q, &mut g);
    q.set_sh_spend_index(true).unwrap();
    let x_txs = pay_and_spend(&mut g, &a[3..5]);
    let complete = |q: &Query| {
        q.sh_spend_activate(Default::default(), &AtomicBool::new(false))
            .unwrap()
            .expect("scan ran");
        assert!(!round(q).stopped);
        assert!(history(q, A).unwrap().2, "history done");
    };
    if !in_history {
        complete(&q);
    }
    let hx = g.block(&q, &x_txs);
    if in_history {
        complete(&q);
    }
    let x_hash = g.tip.unwrap().2;
    let spender = q.block_tx_fks(Height(hx)).unwrap()[3];

    let q = stop_before_the_unlink(dir.path(), q, &mut g);
    assert_eq!(q.tip_height(), Some(Height(hx - 1)));
    assert_eq!(q.sh_spend.applied_height(), Some(hx - 1));
    let (h, l) = raw_lists(&q);
    let left = if in_history { &h } else { &l };
    assert!(left.contains(&spender), "X's spend is still listed");
    check(&q, "after the start");

    assert_eq!(g.block(&q, &x_txs), hx);
    let again = q.block_tx_fks(Height(hx)).unwrap()[3];
    assert!(again.0 > spender.0, "another block takes new fks");
    let (h, l) = raw_lists(&q);
    assert!(l.contains(&again));
    assert!(h.contains(&spender) || l.contains(&spender));
    assert!(l.windows(2).all(|w| w[0].0 < w[1].0), "{l:?}");
    check(&q, "same txs in another block");
    bury(&q, &mut g);
    check(&q, "blocks above the other block");

    for _ in 0..9 {
        g.disconnect(&q);
    }
    g.reconnect(&q, hx, x_hash);
    let (h, l) = raw_lists(&q);
    assert_eq!(h.contains(&spender), in_history);
    assert_eq!(l.iter().filter(|f| **f == spender).count(), 1);
    check(&q, "the same block again");

    g.spend(&q, &a[5..8], 1);
    bury(&q, &mut g);
    check(&q, "blocks above");

    for _ in 0..10 {
        g.disconnect(&q);
    }
    let (h, l) = raw_lists(&q);
    assert!(!h.contains(&spender) && !l.contains(&spender), "taken out");
    check(&q, "without the block");
}

/// The spends a stop leaves in the lists are of a block off the best chain,
/// which no answer takes: every page in both orders and every unpaged
/// answer is the join's. The spends count once when the block, or its txs in
/// another block, connect again.
#[test]
fn a_stop_before_the_unlink_changes_no_answer() {
    for (label, in_history) in [("shsr-stop-live", false), ("shsr-stop-history", true)] {
        across_a_stop_before_the_unlink(label, in_history, &|q, at| {
            rbitcoin_log::info!("{label}: {at}");
            assert_every_cursor_is_join(q, 2);
            // 100 is more than the script has rows.
            let whole = page_in(q, None, HistoryOrder::NewestFirst, 100, true);
            assert_eq!(whole.rows, joined_all(q, A));
            assert_unpaged_is_join(q, A);
        });
    }
}

/// The totals fold takes no spend a stop before the unlink left in the
/// lists, and takes one in both lists once.
#[test]
fn a_stop_before_the_unlink_changes_no_totals() {
    for (label, in_history) in [
        ("shsr-stop-fold-live", false),
        ("shsr-stop-fold-history", true),
    ] {
        across_a_stop_before_the_unlink(label, in_history, &|q, at| {
            let view = q.pin_sh_chain_view().unwrap().expect("sh view");
            let fold = q
                .sh_totals_fold(
                    &script_hash(A),
                    &view,
                    Default::default(),
                    &mut crate::sh_totals::Free(false),
                )
                .unwrap();
            assert_eq!(fold, Some(unpaged_joined(q, A).1.unwrap()), "{label}: {at}");
        });
    }
}

/// Every offset and the kept unspent set are the join's with the spends a
/// stop before the unlink left in the lists.
#[test]
fn a_stop_before_the_unlink_changes_no_offset_and_no_unspent_set() {
    for (label, in_history) in [
        ("shsr-stop-offset-live", false),
        ("shsr-stop-offset-history", true),
    ] {
        across_a_stop_before_the_unlink(label, in_history, &|q, at| {
            assert_every_offset_is_join(q, 5);
            q.set_sh_unspent(true, u64::MAX);
            q.sh_unspent.queue_seed(&script_hash(A));
            q.sh_unspent_seed_next(Default::default(), &mut crate::sh_totals::Free(false))
                .unwrap();
            let kept = {
                let _allow = allow_sh_spend_reader();
                let view = q.pin_sh_chain_view().unwrap().expect("sh view");
                q.sh_unspent_listunspent(&script_hash(A), &view).unwrap()
            };
            let joined = unpaged_joined(q, A).0.unwrap();
            assert_eq!(kept, Some(joined), "{label}: {at}");
        });
    }
}

/// A list of the spend index that does not read turns the index off, as a
/// failed write does, instead of failing every read of the script: the
/// read is refused as building, the next one gets the cap's refusal, and
/// the next start builds the index again.
#[test]
fn a_list_that_does_not_read_turns_the_index_off() {
    use std::io::{Seek, SeekFrom, Write};
    for paged in [true, false] {
        let (dir, q) = new_query("shsr-torn");
        let mut g = Gen::default();
        large_script(&q, &mut g, 60, 30);
        drop(q);
        let mut body = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join("scripthash_spend.ovf/body"))
            .unwrap();
        let len = body.metadata().unwrap().len() as usize;
        let header = rbitcoin_store::scripthash_layout::SH_PREFIX_PAGE;
        body.seek(SeekFrom::Start(header as u64)).unwrap();
        body.write_all(&vec![0xff; len - header]).unwrap();
        drop(body);
        let q = reopen(dir.path());
        let read = || {
            if paged {
                reader_page(&q, A, None, 3).map(|_| ())
            } else {
                unpaged_reader(&q, A).0.map(|_| ())
            }
        };
        let first = read();
        let refusal = QueryError::ShSpendUnavailable(ShSpendRefusal::Building).to_string();
        let cap = |e: &QueryError| matches!(e, QueryError::ShCreatesCap { .. });
        let e = first.unwrap_err();
        assert!(cap(&e) || e.to_string() == refusal, "{paged}: {e}");
        assert!(read().is_err_and(|e| cap(&e)), "{paged}");
        let status = q.sh_spend_status().unwrap();
        assert!(
            !status.ready && status.disabled_reason.is_some(),
            "{status:?}"
        );
    }
}
