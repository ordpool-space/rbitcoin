//! Newest-first pages of a script above `--max-sh-creates` with a complete
//! spend history, read from the spend index, against the same pages with
//! the cap lifted and against the full join.

use super::*;
use rbitcoin_log::Level;
use rbitcoin_query::scripthash::{HistoryFilter, HistoryOrder, ScriptHashTxSummary};
use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, sh_spend_reader_max_entries,
    SH_SPEND_READER_MAX_GAP,
};
use rbitcoin_store::error::StoreError as QueryError;

fn filter(after: Option<[u8; 32]>, k: usize) -> HistoryFilter {
    HistoryFilter {
        limit: Some(k),
        ..HistoryFilter::esplora_chain_page(after)
    }
}

/// A page as Esplora asks for it: the reader allowed, the cap in force.
/// The entry bound is lifted: these scripts are far above the small cap.
fn reader_page(
    q: &Query,
    script: &[u8],
    after: Option<[u8; 32]>,
    k: usize,
) -> Result<Vec<ScriptHashTxSummary>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_max_entries(u64::MAX);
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
    assert!(capped(reader_page(&q, A, None, 3)), "history not done");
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
    assert!(capped(reader_page(&q, A, None, 4)), "a gap above the limit");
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

    // A view a disconnect and a replacement block took out: the reader does
    // not answer for it, though the replacement is applied and its height
    // has a header.
    let stale = q.pin_sh_chain_view().unwrap().unwrap();
    g.disconnect(&q);
    g.spend(&q, &[a[23]], 1);
    assert_eq!(q.sh_spend.applied_height(), Some(stale.height.0));
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_max_entries(u64::MAX);
    let creates = q.scripthash_create_count(&script_hash(A)).unwrap();
    assert!(q
        .sh_spend_reader(&script_hash(A), creates, &stale)
        .unwrap()
        .is_none());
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

/// A page as Esplora asks for it, with the reader's own entry bound.
fn bounded_page(q: &Query, f: &HistoryFilter) -> Result<Vec<ScriptHashTxSummary>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    q.scripthash_history_summary_filtered_in(&script_hash(A), f, &view)
        .map(|p| p.rows)
}

/// The reader serves a script with up to `cap * 3 * 10 / 13` creates plus
/// spenders, counting both; one entry more and the cap answers.
#[test]
fn the_reader_serves_up_to_its_entry_bound_counting_spenders() {
    assert_eq!(sh_spend_reader_max_entries(T), 23);
    assert_eq!(sh_spend_reader_max_entries(10_000), 23_076);
    assert_eq!(sh_spend_reader_max_entries(0), u64::MAX);
    for (spends, served) in [(2usize, true), (3, false)] {
        let (_dir, q) = new_query("shsr-bound");
        let mut g = Gen::default();
        tracked(&q, &mut g, 21, spends);
        rbitcoin_log::capture_logs(true);
        let r = bounded_page(&q, &filter(None, 3));
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        if served {
            assert_eq!(r.unwrap(), joined_page(&q, A, None, 3), "21 + 2 entries");
            assert!(logs.iter().any(|l| l.1.contains("reader page")), "{logs:?}");
        } else {
            assert!(capped(r), "21 + 3 entries");
        }
    }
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
    let _max = set_sh_spend_reader_max_entries(u64::MAX);
    rbitcoin_log::capture_logs(true);
    let r = q.scripthash_history_summary_filtered_in(&script_hash(A), f, &view);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter()
            .any(|l| l.1.contains("reader page") && l.1.ends_with("order=asc")),
        "{logs:?}"
    );
    r.map(|p| {
        assert!(!p.cursor_missing);
        p.rows
    })
}

/// Store pages a reader page reads per list entry, for
/// `SH_SPEND_READER_ENTRIES_PER_PAGE`. Run with `--ignored --nocapture`.
#[test]
#[ignore]
fn measure_reader_pages_per_entry() {
    for (n, per_block) in [
        (2_000u32, 2_000u32),
        (8_000, 8_000),
        (32_000, 32_000),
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
        let creates = q.scripthash_create_count(&sh).unwrap();
        let _allow = allow_sh_spend_reader();
        let _max = set_sh_spend_reader_max_entries(u64::MAX);
        let r0 = rbitcoin_store::read_count::now();
        let reader = q
            .sh_spend_reader(&sh, creates, &view)
            .unwrap()
            .expect("reader");
        let lists = rbitcoin_store::read_count::now().since(r0);
        let entries = reader.entries;
        drop(reader);
        let r1 = rbitcoin_store::read_count::now();
        let page = q
            .scripthash_history_summary_filtered_in(&sh, &filter(None, 25), &view)
            .unwrap();
        let all = rbitcoin_store::read_count::now().since(r1);
        println!(
            "measure n={n} per_block={per_block} entries={entries} rows={} list_pages={} list_bytes={} page_pages={} page_bytes={} page_reads={}",
            page.rows.len(),
            lists.pages,
            lists.bytes,
            all.pages,
            all.bytes,
            all.reads
        );
    }
}
