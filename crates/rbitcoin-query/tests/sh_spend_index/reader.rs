//! Newest-first pages of a script above `--max-sh-creates` with a complete
//! spend history, read from the spend index, against the same pages with
//! the cap lifted and against the full join.

use super::*;
use rbitcoin_log::Level;
use rbitcoin_query::scripthash::{
    set_offset_walk_chunk, HistoryFilter, HistoryOrder, ScriptHashTxSummary,
};
use rbitcoin_query::sh_rows::ShRowsList;
use rbitcoin_query::sh_spend_index::{ShSpendScanAt, SH_SPEND_APPLIED_NAME, SH_SPEND_SCAN_NAME};
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, set_sh_spend_reader_page_budget,
    sh_spend_reader_max_entries, sh_spend_reader_page_budget, SH_SPEND_READER_MAX_GAP,
};
use rbitcoin_store::error::{ShSpendRefusal, StoreError as QueryError};
use rbitcoin_store::scripthash_range::ShPageHint;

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
/// INFO; the join logs its reads at DEBUG.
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
    assert_eq!(line.0, Level::Info);
    let (_, hist, _) = history(&q, A).unwrap();
    let want = format!(
        "sh-spend-index: reader page creates={} spenders={} rows={} reads=",
        30 + 1 + 1,
        hist.len() + live_list.len(),
        page.len()
    );
    assert!(line.1.starts_with(&want), "{}\nwant {want}", line.1);
    let joined_line = join_logs
        .iter()
        .find(|l| l.1.contains("sh-page: join page"))
        .unwrap_or_else(|| panic!("{join_logs:?}"));
    assert_eq!(joined_line.0, Level::Debug);
    let want = format!(
        "query: sh-page: join page creates={} rows={} reads=",
        30 + 1 + 1,
        joined.len()
    );
    assert!(joined_line.1.starts_with(&want), "{}", joined_line.1);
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
        q.sh_spend_reader(&script_hash(A), creates, &stale),
        Err(QueryError::Stale("chain view moved"))
    ));
    let live_view = q.pin_sh_chain_view().unwrap().unwrap();
    assert!(q
        .sh_spend_reader(&script_hash(A), creates, &live_view)
        .unwrap()
        .is_some());
}

/// A start takes the lower of the applied height on disk and the recovered
/// watermark, and pages after it follow the join.
#[test]
fn a_start_takes_the_applied_height_from_disk() {
    let (dir, q) = new_query("shsr-start");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    g.spend(&q, &[a[8]], 1);
    let tip = q.tip_height().unwrap().0;
    drop(q);
    let on_disk = std::fs::read(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap();
    assert_eq!(on_disk, tip.to_le_bytes());

    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.applied_height(), Some(tip));
    assert_walk_is_join(&q, A, 3);
    drop(q);

    // A file ahead of the recovered watermark (a flush of the spend table
    // whose watermark move did not land) counts only up to the watermark.
    let path = dir.path().join(SH_SPEND_APPLIED_NAME);
    std::fs::write(&path, (tip + 5).to_le_bytes()).unwrap();
    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.applied_height(), Some(tip));
    assert_walk_is_join(&q, A, 3);
}

/// A as tracked with `creates` creates in one block and a complete
/// history, then `spends` live spending transactions of one input each.
fn tracked(q: &Query, g: &mut Gen, creates: u32, spends: usize) {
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
    large_script(&q, &mut g, 2_000, 100);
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
    large_script(&q, &mut g, 2_000, 2_000);
    q.set_max_sh_creates(200);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        for offset in [0, 10, 990, 1_000, 2_990] {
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
    large_script(&q, &mut g, 2_000, 2_000);
    q.set_max_sh_creates(200);
    let f = filter(None, 500);
    let full = {
        let _max = set_sh_spend_reader_page_budget(u64::MAX);
        let r0 = rbitcoin_store::read_count::now();
        assert_eq!(bounded_page(&q, &f).unwrap().len(), 500);
        rbitcoin_store::read_count::now().since(r0).pages
    };
    let r0 = rbitcoin_store::read_count::now();
    let r = bounded_page(&q, &f);
    let stopped = rbitcoin_store::read_count::now().since(r0).pages;
    assert!(refused_as(r, ShSpendRefusal::PageBudget));
    assert!(
        stopped > 600,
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
    let page = bounded_page(&q, &filter(None, 3)).expect("light at 23");
    drop(held);
    assert_eq!(page, joined_page(&q, A, None, 3));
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

/// [`unpaged`] with the reader allowed, its entry bound lifted.
fn unpaged_reader(q: &Query, script: &[u8]) -> Unpaged {
    let _allow = allow_sh_spend_reader();
    let _bound = set_sh_spend_reader_max_entries(u64::MAX);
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
    assert_eq!(line.0, Level::Info);
    assert!(
        line.1.starts_with(&format!(
            "sh-spend-index: reader join outs={} spenders=",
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
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let f = HistoryFilter {
        limit: Some(k),
        after_txid: after,
        order,
        ..HistoryFilter::open()
    };
    let sh = script_hash(A);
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
/// reader's page is the lifted page and the `k` rows right after the
/// cursor in the whole history, so a cursor inside a block continues with
/// the next row of that block.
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
            assert_eq!(
                page.rows,
                page_in(q, after, order, k, false).rows,
                "{order:?} k={k} after row {i}: lifted"
            );
        }
    }
}

/// A cursor on a tx in the middle of a block that pays A many times:
/// the next page starts with the row right after it, in both orders. Rows
/// of one height are in txid order, so the reader reads the cursor's
/// whole block, not from the cursor's own fk.
#[test]
fn a_cursor_inside_a_block_continues_right_after_it_in_both_orders() {
    let (_dir, q) = new_query("shsr-deep-tie");
    let mut g = Gen::default();
    tracked(&q, &mut g, 21, 3);
    g.pay_each(&q, A, 4);
    let all = joined_all(&q, A);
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
    let f = HistoryFilter {
        limit: Some(k),
        offset,
        order,
        ..HistoryFilter::open()
    };
    let sh = script_hash(A);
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
/// `OldestFirst` is the exact reverse of `newest`; `HeightAsc` (Electrum)
/// breaks same-height ties by txid bytes, not by block position. The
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
        HistoryOrder::OldestFirst => newest.iter().rev().skip(offset).take(k).cloned().collect(),
        HistoryOrder::HeightAsc => {
            let mut asc = newest.to_vec();
            asc.sort_by(|a, b| a.height.cmp(&b.height).then_with(|| a.txid.cmp(&b.txid)));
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
            assert_eq!(
                offset_page(q, offset, order, k, false),
                want,
                "{order:?} k={k} offset={offset}: join below the cap"
            );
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
    let paid = q.sh_matched_outs(&sh, &creates).unwrap();
    for fk in &creates {
        assert!(
            paid.get(fk).is_some_and(|o| !o.is_empty()),
            "create {fk:?} pays A"
        );
    }
    for fk in &spenders {
        let prevouts = q.tx_prevouts_for_fk(*fk).unwrap();
        let parents: Vec<Fk> = prevouts
            .iter()
            .map(|(p, _)| *p)
            .filter(|p| !p.is_null())
            .collect();
        let outs = q.sh_matched_outs(&sh, &parents).unwrap();
        assert!(
            prevouts.iter().any(|(p, v)| outs
                .get(p)
                .is_some_and(|o| o.iter().any(|(vout, _)| vout == v))),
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
    even_script(&q, &mut g, 600);
    assert!(list_entries(&q) > 1_000);
    let all = joined_all(&q, A);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::OldestFirst] {
        let (rows, first) = page_pages(&q, None, order);
        assert_eq!(rows.len(), 25);
        let mut ordered = all.clone();
        if order == HistoryOrder::OldestFirst {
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

/// A keys file of a scan that named keys from their create lists
/// (`SHSPKEY2`), recorded as done, with a key above the threshold it left
/// untracked (C), its scan file and its file of unnamed keys. A start
/// removes both files and reads the scan as not done; A stays tracked
/// with its history and its pages keep being served from the index. The
/// scan then runs from the start, tracks C, and writes `SHSPKEY4` with the
/// sibling sweep pending, since A's history is complete.
#[test]
fn a_keys_file_of_an_earlier_scan_runs_the_scan_again_and_keeps_what_it_tracked() {
    let (dir, q) = new_query("shsr-keys-v2");
    let mut g = Gen::default();
    done_chain(&q, &mut g);
    let (a, c) = (script_hash(A), script_hash(C));
    let a_from = live(&q, A).unwrap().0;
    let pages = assert_walk_is_join(&q, A, 3);
    drop(q);

    let keys_path = dir.path().join(SH_SPEND_KEYS_NAME);
    let mut keys = ShSpendKeys::decode(&std::fs::read(&keys_path).unwrap()).unwrap();
    assert!(keys.scan_done && keys.keys.contains_key(&c));
    keys.keys.remove(&c);
    keys.history_done.remove(&c);
    // `SHSPKEY2` is `SHSPKEY4` without the 17 bytes of the sweep after the
    // 17-byte head.
    let v4 = keys.encode();
    let mut v2 = b"SHSPKEY2".to_vec();
    v2.extend_from_slice(&v4[8..17]);
    v2.extend_from_slice(&v4[34..]);
    std::fs::write(&keys_path, &v2).unwrap();
    let scan_path = dir.path().join(SH_SPEND_SCAN_NAME);
    std::fs::write(&scan_path, ShSpendScanAt::Overflow.encode(T)).unwrap();
    let unnamed = dir.path().join("scripthash_spend.unresolved");
    std::fs::write(&unnamed, "unreadable creates=40\n").unwrap();

    let q = reopen(dir.path());
    assert!(!scan_path.exists() && !unnamed.exists());
    let st = q.sh_spend_status().unwrap();
    assert!(!st.scan_done, "the scan runs again");
    let tracked = q.sh_spend.snapshot().unwrap();
    assert_eq!(tracked.keys.get(&a), Some(&a_from));
    assert!(tracked.history_done.contains(&a));
    assert!(!tracked.keys.contains_key(&c));
    assert_eq!(assert_walk_is_join(&q, A, 3), pages, "A served throughout");

    let stop = AtomicBool::new(false);
    let scan = q
        .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert_eq!(scan.added, 1, "C");
    assert!(live(&q, C).is_some());
    assert_eq!(live(&q, A).unwrap().0, a_from);
    assert!(q.sh_spend.snapshot().unwrap().history_done.contains(&a));
    assert!(q.sh_spend_status().unwrap().scan_done);
    drop(q);
    let on_disk = std::fs::read(&keys_path).unwrap();
    assert_eq!(&on_disk[..8], b"SHSPKEY4");
    let k = ShSpendKeys::decode(&on_disk).unwrap();
    assert!(k.scan_done);
    assert!(k.sibling_sweep.is_some());
}

/// Seed A's row checkpoints (and kept set) with the pacer free.
fn seed_rows(q: &Query) {
    q.sh_unspent.queue_seed(&script_hash(A));
    while q
        .sh_unspent_seed_next(Default::default(), &mut crate::sh_totals::Free(false))
        .unwrap()
        .is_some()
    {}
}

/// A block that only pays C.
fn quiet(q: &Query, g: &mut Gen) {
    let cb = g.tx(&[], &[(10_000, C)]);
    g.block(q, &[cb]);
}

/// With row checkpoints every few rows, an offset walk starts at the last
/// one at or before its row: each checkpoint counts the join's rows below
/// its height, none is above the block 6 below the tip though rows of A
/// are, and every offset in both orders is the join's. A reorg that replaces blocks below checkpoints, with other rows of A,
/// leaves every offset the join's before the seed moves them, and the
/// seed then keeps checkpoints of the new chain.
#[test]
fn row_checkpoints_start_the_offset_walk_near_its_row() {
    let (_dir, q) = new_query("shsr-rows");
    let mut g = Gen::default();
    let (a, _) = done_chain(&q, &mut g);
    g.spend(&q, &a[8..10], 1);
    g.spend(&q, &a[10..13], 3);
    for _ in 0..8 {
        quiet(&q, &mut g);
    }
    // Rows of A above the checkpoints' last height, which none counts.
    g.spend(&q, &a[20..23], 1);
    quiet(&q, &mut g);
    g.spend(&q, &a[23..26], 1);
    for _ in 0..3 {
        quiet(&q, &mut g);
    }
    q.set_sh_unspent(true, u64::MAX);
    q.sh_rows.set_every(3);
    let sh = script_hash(A);
    let rows_below = |q: &Query, h: u32| -> u64 {
        joined_all(q, A)
            .iter()
            .filter(|r| r.height < i64::from(h))
            .count() as u64
    };
    let check = |q: &Query| {
        let cps = q.sh_rows_checkpoints(&sh).expect("kept");
        assert!(cps.len() >= 4, "{cps:?}");
        let tip = q.tip_height().unwrap().0;
        for cp in cps.iter() {
            assert!(cp.height <= tip - 6, "{cp:?} at tip {tip}");
            assert_eq!(cp.rows_below, rows_below(q, cp.height), "{cp:?}");
        }
        for k in [1, 2, 5] {
            assert_every_offset_is_join(q, k);
        }
    };
    seed_rows(&q);
    check(&q);

    // Replace the blocks from the one spending a[8..10] up: other spends.
    for _ in 0..16 {
        g.disconnect(&q);
    }
    g.spend(&q, &a[8..11], 3);
    g.spend(&q, &a[11..14], 1);
    for _ in 0..8 {
        quiet(&q, &mut g);
    }
    for k in [1, 2, 5] {
        assert_every_offset_is_join(&q, k);
    }
    seed_rows(&q);
    check(&q);
}

/// A checkpoint file decodes only from its own whole bytes, with its
/// checkpoints ascending in height and rows, and keeps the pages each
/// checkpoint names.
#[test]
fn a_checkpoint_file_decodes_only_from_its_own_whole_bytes() {
    use rbitcoin_query::sh_rows::{sh_rows_decode, sh_rows_encode, ShRowsCheckpoint};
    let cp = |height: u32, rows_below: u64| ShRowsCheckpoint {
        height,
        rows_below,
        prev_hash: [height as u8; 32],
        ..Default::default()
    };
    let page = |n: u64| rbitcoin_store::scripthash_range::ShPageHint {
        extent_base: n,
        page: n + 1,
        first_fk: n + 2,
        last_fk: n + 3,
        n_fks: n as u16 + 4,
        body: n as u16 + 5,
        free_seq: n + 6,
    };
    let paged = ShRowsCheckpoint {
        pages: [Some(page(10)), None, Some(page(20))],
        ..cp(5, 9)
    };
    let cps = vec![cp(3, 4), paged, cp(9, 13)];
    let bytes = sh_rows_encode(&cps);
    assert_eq!(sh_rows_decode(&bytes), Some(cps.clone()));
    assert_eq!(sh_rows_decode(&sh_rows_encode(&[])), Some(Vec::new()));
    for i in 0..bytes.len() {
        let mut bad = bytes.clone();
        bad[i] ^= 1;
        assert_eq!(sh_rows_decode(&bad), None, "byte {i}");
    }
    assert_eq!(sh_rows_decode(&bytes[..bytes.len() - 1]), None);
    for unordered in [
        vec![cp(5, 9), cp(3, 4)],
        vec![cp(3, 4), cp(3, 9)],
        vec![cp(3, 9), cp(5, 9)],
    ] {
        assert_eq!(
            sh_rows_decode(&sh_rows_encode(&unordered)),
            None,
            "{unordered:?}"
        );
    }
}

/// A deep offset walks the lists from the checkpoint before its row, not
/// from an end: 2000 creates and 2000 spenders, 100 to a block, with a
/// checkpoint about every 200 rows, give the join's page 30 rows from the
/// far end in both orders. With checkpoints the walk takes the entries
/// from one checkpoint to the row, and newest first also those above the
/// last checkpoint (at most two spans of 200 rows and their block's
/// overhang); without, every entry before the row.
#[test]
fn row_checkpoints_shorten_the_walk_of_a_deep_offset() {
    let (_dir, q) = new_query("shsr-rows-pages");
    let mut g = Gen::default();
    large_script(&q, &mut g, 2_000, 100);
    for _ in 0..7 {
        quiet(&q, &mut g);
    }
    q.set_max_sh_creates(200);
    q.set_sh_unspent(true, u64::MAX);
    q.sh_rows.set_every(200);
    seed_rows(&q);
    let sh = script_hash(A);
    assert!(q.sh_rows_checkpoints(&sh).expect("kept").len() >= 15);
    let rows = joined_all(&q, A).len();
    for (order, offset) in [
        (HistoryOrder::HeightAsc, rows - 30),
        (HistoryOrder::NewestFirst, rows - 30),
    ] {
        // The list entries the offset walk took, from its log line.
        let read = |q: &Query| {
            rbitcoin_log::capture_logs(true);
            let page = offset_page(q, offset, order, 25, true);
            let logs = rbitcoin_log::take_logs();
            rbitcoin_log::capture_logs(false);
            let line = logs
                .into_iter()
                .map(|l| l.1)
                .find(|l| l.contains("reader offset"))
                .expect("offset line");
            let walked: u64 = line
                .split(" walked=")
                .nth(1)
                .and_then(|t| t.split_whitespace().next())
                .and_then(|n| n.parse().ok())
                .expect(&line);
            (page, walked)
        };
        let want = offset_page(&q, offset, order, 25, false);
        assert_eq!(want.len(), 25);
        let (page, near) = read(&q);
        assert_eq!(page, want, "{order:?}");
        let cps = q.sh_rows_checkpoints(&sh).expect("kept");
        q.drop_sh_rows(&sh);
        let (page, far) = read(&q);
        assert_eq!(page, want, "{order:?} without checkpoints");
        assert!(
            near <= 2 * 200 + 60 && far >= offset as u64,
            "{order:?}: from checkpoints {near} entries, from the end {far}"
        );
        seed_rows(&q);
        assert_eq!(q.sh_rows_checkpoints(&sh).expect("kept"), cps);
    }
}

/// A checkpoint names, of each list of a script, the last interior page
/// wholly below the first fk at its height, as a fresh search finds it;
/// and a deep offset page in both orders starts its list reads at those
/// pages, with the same rows as without checkpoints, where without them
/// no read starts at a named page. Each list alone carries its reads to
/// its pages: with only its pages kept, the page's reads still start at
/// one, and so does the seed's walk of the spend lists. 16000 creates
/// and 16000 spenders, 800 to a block, fill several pages per list.
#[test]
fn row_checkpoints_name_list_pages_and_reads_start_there() {
    use rbitcoin_store::scripthash_range::hinted_reads;
    let (_dir, q) = new_query("shsr-rows-hints");
    let mut g = Gen::default();
    large_script(&q, &mut g, 16_000, 800);
    for _ in 0..7 {
        quiet(&q, &mut g);
    }
    q.set_max_sh_creates(200);
    q.set_sh_unspent(true, u64::MAX);
    q.sh_rows.set_every(500);
    seed_rows(&q);
    let sh = script_hash(A);
    let cps = q.sh_rows_checkpoints(&sh).expect("kept");
    let mut named = [0usize; 3];
    for cp in cps.iter() {
        let fresh = q.sh_rows_fresh_pages(&sh, cp.height).unwrap();
        assert_eq!(cp.pages, fresh, "height {}", cp.height);
        for (k, p) in fresh.iter().enumerate() {
            named[k] += usize::from(p.is_some());
        }
    }
    assert!(named.iter().all(|n| *n >= 2), "pages named {named:?}");
    let newest = joined_all(&q, A);
    let rows = newest.len();
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        for offset in [rows / 2, rows - 30] {
            let want = join_slice(&newest, offset, order, 25);
            let r0 = hinted_reads();
            assert_eq!(
                offset_page(&q, offset, order, 25, true),
                want,
                "{order:?} {offset}"
            );
            let r1 = hinted_reads();
            assert!(
                r1.0 > r0.0,
                "{order:?} {offset}: no oldest-first read at a page"
            );
            if order == HistoryOrder::NewestFirst && offset == rows / 2 {
                assert!(r1.1 > r0.1, "{offset}: no newest-first read at a page");
            }
        }
    }
    for k in 0..3 {
        let only: Vec<_> = cps
            .iter()
            .map(|cp| {
                let mut cp = *cp;
                for (j, p) in cp.pages.iter_mut().enumerate() {
                    if j != k {
                        *p = None;
                    }
                }
                cp
            })
            .collect();
        q.set_sh_rows_checkpoints(&sh, only).unwrap();
        // Oldest first the rows are the creates, then the spenders the
        // backfill put in the history list, then the live list's: a row
        // inside list `k`'s span.
        let row = [rows / 4, rows * 11 / 16, rows * 15 / 16][k];
        for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
            let offset = match order {
                HistoryOrder::HeightAsc => row,
                _ => rows - 1 - row,
            };
            let want = join_slice(&newest, offset, order, 25);
            let r0 = hinted_reads();
            assert_eq!(offset_page(&q, offset, order, 25, true), want);
            let r1 = hinted_reads();
            assert!(
                r1.0 > r0.0,
                "list {k} {order:?}: no oldest-first read at a page"
            );
            if order == HistoryOrder::NewestFirst {
                assert!(r1.1 > r0.1, "list {k}: no newest-first read at a page");
            }
        }
    }
    // The seed moves the checkpoints on from the last one, reading the
    // spend lists from their pages too.
    for k in [1, 2] {
        let one: Vec<_> = cps
            .iter()
            .map(|cp| {
                let mut cp = *cp;
                for (j, p) in cp.pages.iter_mut().enumerate() {
                    if j != k {
                        *p = None;
                    }
                }
                cp
            })
            .collect();
        q.set_sh_rows_checkpoints(&sh, one).unwrap();
        quiet(&q, &mut g);
        let r0 = hinted_reads();
        seed_rows(&q);
        assert!(
            hinted_reads().0 > r0.0,
            "the seed read list {k} not from a page"
        );
    }
    q.drop_sh_rows(&sh);
    let r0 = hinted_reads();
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        let want = join_slice(&newest, rows / 2, order, 25);
        assert_eq!(offset_page(&q, rows / 2, order, 25, true), want);
    }
    assert_eq!(hinted_reads(), r0);
}

/// `sh_list_layout` names each list by its own key: a script whose outputs
/// are spent only after the scan has live spends and no spend history, and
/// the creates list holds every pay.
#[test]
fn list_layout_names_creates_history_and_live_by_their_own_lists() {
    use rbitcoin_store::scripthash_range::ShListKind;
    let (_dir, q) = new_query("shsr-list-layout");
    let mut g = Gen::default();
    g.first(&q);
    let sh = script_hash(A);
    let a = g.pay_each(&q, A, 300);
    assert_eq!(q.sh_list_layout(&sh).unwrap().spend, None, "index off");
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(&q).stopped);
    g.spend(&q, &a[..100], 1);
    let layout = q.sh_list_layout(&sh).unwrap();
    assert_ne!(layout.creates.kind, ShListKind::Absent);
    let (history, live) = layout.spend.expect("index on");
    assert_eq!(history.kind, ShListKind::Absent, "{layout:?}");
    assert_ne!(live.kind, ShListKind::Absent, "{layout:?}");
    assert_eq!(layout.max_tail_pages, 3 * u64::from(q.max_sh_creates()));
}

/// A's large script in [`reorg_below_the_history`] and
/// [`blocks_without_a_reorg_keep_the_free_counts`]: 40 pay blocks, then 20
/// spend blocks before the scan (the history list) and 20 after it (the
/// live list).
const STEADY_CREATES: u32 = 16_000;
const STEADY_PER_BLOCK: u32 = 400;

/// A's large script with row checkpoints, then a reorg that takes out the
/// quiet blocks, every live spend block and the last `back` history spend
/// blocks. With `same` the same blocks connect again; else the coins those
/// history blocks spent are spent again in new blocks, half as many to a
/// block, so every height above the fork holds other rows than before. Either way the
/// spends the history list held above the fork are now in the live list,
/// and the history pages they filled were freed.
fn reorg_below_the_history(q: &Query, g: &mut Gen, same: bool) {
    let a = large_script(q, g, STEADY_CREATES, STEADY_PER_BLOCK);
    for _ in 0..7 {
        quiet(q, g);
    }
    q.set_max_sh_creates(200);
    q.set_sh_unspent(true, u64::MAX);
    q.sh_rows.set_every(500);
    seed_rows(q);
    let sh = script_hash(A);
    let tip = q.tip_height().unwrap().0;
    let back = 16u32;
    // 7 quiet blocks, 20 live spend blocks, `back` history spend blocks.
    let fork = tip - 7 - 20 - back;
    assert!(
        q.sh_rows_checkpoints(&sh)
            .expect("kept")
            .iter()
            .any(|cp| cp.height > fork && cp.pages[1].is_some()),
        "a checkpoint above the fork names a history page"
    );
    let hashes: Vec<[u8; 32]> = (fork + 1..=tip)
        .map(|h| q.header_at_height(Height(h)).unwrap().unwrap().1.hash)
        .collect();
    for _ in fork + 1..=tip {
        g.disconnect(q);
    }
    if same {
        for (h, hash) in (fork + 1..=tip).zip(hashes) {
            g.reconnect(q, h, hash);
        }
    } else {
        let per_block = STEADY_PER_BLOCK as usize;
        let spent = &a[..STEADY_CREATES as usize / 2];
        for c in spent[spent.len() - per_block * back as usize..].chunks(per_block / 2) {
            g.spend(q, c, 1);
        }
        for _ in 0..7 {
            quiet(q, g);
        }
    }
}

/// Every offset of A, in both orders and spread over its rows, is the
/// unpaged join's rows at that offset when the reader starts its list
/// reads at checkpoint pages.
fn assert_offsets_with_checkpoints_are_join(q: &Query) {
    let newest = joined_all(q, A);
    let rows = newest.len();
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        for offset in (0..rows).step_by(rows / 23) {
            assert_eq!(
                offset_page(q, offset, order, 25, true),
                join_slice(&newest, offset, order, 25),
                "{order:?} {offset}"
            );
        }
    }
}

/// A reorg below the history whose blocks do not come back leaves
/// checkpoints above the fork off the best chain, with row counts the new
/// blocks do not have. Their pages, some of them history pages the reorg
/// freed, are not read from, and their row counts are not used: every
/// offset, past the reorged blocks too, is the join's. This pins the
/// best-chain check on a checkpoint's rows (`sh_rows_live`).
#[test]
fn checkpoints_off_the_best_chain_name_no_pages() {
    let (_dir, q) = new_query("shsr-rows-off-chain");
    let mut g = Gen::default();
    reorg_below_the_history(&q, &mut g, false);
    assert_offsets_with_checkpoints_are_join(&q);
}

/// A's checkpoints with each live page they name replaced by `hint`, so
/// every read of A's live list that starts at a checkpoint page is offered
/// `hint`.
fn name_live_page(q: &Query, hint: ShPageHint) {
    let sh = script_hash(A);
    let live = ShRowsList::Live as usize;
    let cps = q
        .sh_rows_checkpoints(&sh)
        .expect("kept")
        .iter()
        .map(|cp| {
            let mut cp = *cp;
            if cp.pages[live].is_some() {
                cp.pages[live] = Some(hint);
            }
            cp
        })
        .collect();
    q.set_sh_rows_checkpoints(&sh, cps).unwrap();
}

/// Newest-first pages that start at the newest row of each height in
/// `heights` are the join's.
fn assert_newest_pages_at_are_join(
    q: &Query,
    newest: &[ScriptHashTxSummary],
    heights: &[u32],
    label: &str,
) {
    for h in heights {
        let offset = newest
            .iter()
            .position(|r| r.height == i64::from(*h))
            .expect("A has rows at the height");
        assert_eq!(
            offset_page(q, offset, HistoryOrder::NewestFirst, 25, true),
            join_slice(newest, offset, HistoryOrder::NewestFirst, 25),
            "{label}: newest first from height {h}"
        );
    }
}

/// A reorg below the history whose blocks come back frees the live page
/// a checkpoint above the fork names, and A's rebuilt live list takes that
/// page again with later spends, under another extent base. A read does
/// not start at the freed page: a newest-first page whose bound lies
/// between the first fk the hint names and the first fk the page holds
/// would skip the spends in between. Each guard on a hint holds alone:
/// - the extent base and the fks, for the freed page named with the
///   body's free count as it is now (a body made afresh starts at a random
///   count, which can be any);
/// - the free count, for a hint from before the reorg that names a page of
///   C's spend history with A's live extent base and that page's own fks,
///   as when another list takes a freed page with the same first fk, last
///   fk and count.
#[test]
fn a_page_freed_by_a_reorg_is_not_read_from() {
    let (_dir, q) = new_query("shsr-rows-freed");
    let mut g = Gen::default();
    reorg_below_the_history(&q, &mut g, true);
    let sh = script_hash(A);
    let live = ShRowsList::Live as usize;
    let tip = q.tip_height().unwrap().0;
    let freed = q
        .sh_rows_checkpoints(&sh)
        .expect("kept")
        .iter()
        .rev()
        .find_map(|cp| cp.pages[live])
        .expect("a checkpoint names a live page");
    let now = (1..=tip)
        .filter_map(|h| q.sh_rows_fresh_pages(&sh, h).unwrap()[live])
        .find(|h| h.page == freed.page)
        .expect("A's live list took the freed page again");
    assert_ne!(now.free_seq, freed.free_seq, "the reorg freed pages");
    assert_ne!(
        now.extent_base, freed.extent_base,
        "the live list was rebuilt"
    );
    assert!(
        now.first_fk > freed.first_fk,
        "the page holds later spends: {freed:?} {now:?}"
    );
    // Heights whose newest-first page reads the live list below the first
    // fk of the height above, a bound between the two first fks.
    let skipped: Vec<u32> = (1..tip)
        .filter(|h| {
            let hi = q.tx_fk_at_height(Height(h + 1), 0).unwrap().0;
            hi > freed.first_fk && hi <= now.first_fk
        })
        .collect();
    assert!(
        !skipped.is_empty(),
        "a page bound lies between {freed:?} and {now:?}"
    );
    let newest = joined_all(&q, A);
    assert_offsets_with_checkpoints_are_join(&q);
    assert_newest_pages_at_are_join(&q, &newest, &skipped, "freed page");

    name_live_page(
        &q,
        ShPageHint {
            free_seq: now.free_seq,
            ..freed
        },
    );
    assert_newest_pages_at_are_join(&q, &newest, &skipped, "count as now");

    let c_page = q.sh_rows_fresh_pages(&script_hash(C), tip).unwrap()[ShRowsList::History as usize]
        .expect("C's spend history has a linked page");
    assert_eq!(c_page.body, now.body, "C's and A's lists share a body");
    name_live_page(
        &q,
        ShPageHint {
            extent_base: now.extent_base,
            free_seq: freed.free_seq,
            ..c_page
        },
    );
    assert_newest_pages_at_are_join(&q, &newest, &skipped, "page of C");
}

/// After a reorg below the history whose blocks do not come back, the
/// seed advances from the last checkpoint still on the best chain, not
/// from one above the fork whose row count the new blocks do not have:
/// every checkpoint it keeps is on the best chain, and every offset is the
/// join's. This pins the best-chain check in `sh_rows_advance`.
#[test]
fn the_seed_advances_from_a_checkpoint_on_the_best_chain() {
    let (_dir, q) = new_query("shsr-rows-advance");
    let mut g = Gen::default();
    reorg_below_the_history(&q, &mut g, false);
    let before = q.sh_rows_checkpoints(&script_hash(A)).expect("kept");
    seed_rows(&q);
    let after = q.sh_rows_checkpoints(&script_hash(A)).expect("kept");
    assert_ne!(after, before, "the seed advanced");
    for cp in after.iter() {
        let below = q.header_at_height(Height(cp.height - 1)).unwrap();
        assert_eq!(
            below.map(|(_, rec)| rec.hash),
            Some(cp.prev_hash),
            "checkpoint at {} is on the best chain",
            cp.height
        );
    }
    assert_offsets_with_checkpoints_are_join(&q);
}

/// Blocks with no reorg free no page: blocks that pay A, spend A's coins,
/// and grow B's lists from one create through a slab to an extent with
/// linked pages, then a seal of the overflow body, leave the free count of
/// every body as it was, so A's checkpoints still start its reads at their
/// pages.
#[test]
fn blocks_without_a_reorg_keep_the_free_counts() {
    let (_dir, q) = new_query("shsr-rows-steady");
    let mut g = Gen::default();
    let a = large_script(&q, &mut g, STEADY_CREATES, STEADY_PER_BLOCK);
    for _ in 0..7 {
        quiet(&q, &mut g);
    }
    q.set_max_sh_creates(200);
    q.set_sh_unspent(true, u64::MAX);
    q.sh_rows.set_every(500);
    seed_rows(&q);
    let counts = q.sh_free_counts();
    assert!(counts.len() >= 4, "both tables open: {counts:?}");
    let hinted = || {
        let (f, b) = rbitcoin_store::scripthash_range::hinted_reads();
        f + b
    };
    let h0 = hinted();
    assert_offsets_with_checkpoints_are_join(&q);
    assert!(hinted() > h0, "reads start at checkpoint pages");
    let mut b = Vec::new();
    for n in [1u32, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048] {
        b.extend(g.pay_each(&q, B, n));
        g.pay_each(&q, A, 200);
    }
    let half = STEADY_CREATES as usize / 2;
    for c in a[half..half + 5 * STEADY_PER_BLOCK as usize].chunks(STEADY_PER_BLOCK as usize) {
        g.spend(&q, c, 1);
    }
    for c in b.chunks(1_000) {
        g.spend(&q, c, 1);
    }
    let sh_b = script_hash(B);
    assert_eq!(
        q.sh_list_layout(&sh_b).unwrap().creates.kind,
        rbitcoin_store::scripthash_range::ShListKind::Extent,
        "B's creates grew to an extent"
    );
    q.store.scripthash.seal_ingest().unwrap();
    assert_eq!(q.sh_free_counts(), counts, "no body freed a page");
    let h1 = hinted();
    assert_offsets_with_checkpoints_are_join(&q);
    assert!(hinted() > h1, "reads still start at checkpoint pages");
}
