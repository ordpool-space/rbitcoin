//! Blocks that reach the scripthash watermark without the write-behind
//! still reach the live lists: the Class A tail backfill of a Direct start,
//! the rebuild of a degraded index, a run without the flag, and a start
//! with no applied-height file.

use super::*;
use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;

/// A tracked with a done history, then spends of A in live blocks.
fn tracked_chain(q: &Query, g: &mut Gen) -> Vec<[u8; 32]> {
    g.first(q);
    let a = g.pay_each(q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    // A new index tracks nothing yet, so its empty lists are complete.
    assert_eq!(q.sh_spend.applied_height(), q.sh_indexed_through_height());
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    round(q);
    g.spend(q, &a[..2], 1);
    assert_live_is_join(q, A);
    a
}

fn assert_caught_up(q: &Query) {
    let l = assert_live_is_join(q, A);
    assert!(
        live(q, A).unwrap().1.len() > 2,
        "spends above live_from {l} beyond the first block"
    );
    assert_eq!(q.sh_spend.applied_height(), q.sh_indexed_through_height());
    assert_eq!(
        q.sh_indexed_through_height(),
        Some(q.tip_height().unwrap().0)
    );
}

/// Blocks connected in Direct mode enqueue no scripthash job; the tail
/// backfill appends their creates and moves the watermark to the tip.
#[test]
fn direct_tail_backfill_reaches_the_live_lists() {
    let (_dir, q) = new_query("shsc-direct");
    let mut g = Gen::default();
    let a = tracked_chain(&q, &mut g);
    q.enter_direct_index_mode().unwrap();
    g.spend(&q, &a[2..4], 1);
    g.spend(&q, &a[4..7], 3);
    assert!(q.sh_indexed_through_height() < Some(q.tip_height().unwrap().0));
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();
    assert_caught_up(&q);
    g.spend(&q, &[a[7]], 1);
    assert_caught_up(&q);
}

/// Blocks connected while the scripthash index is degraded enqueue no job;
/// the rebuild collects their creates and moves the watermark to the tip.
#[test]
fn degraded_rebuild_reaches_the_live_lists() {
    let (_dir, q) = new_query("shsc-degraded");
    let mut g = Gen::default();
    let a = tracked_chain(&q, &mut g);
    q.mark_sh_degraded("test");
    g.spend(&q, &a[2..4], 1);
    g.spend(&q, &a[4..7], 3);
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    q.apply_sh_pending().unwrap();
    assert_caught_up(&q);
    g.spend(&q, &[a[7]], 1);
    assert_caught_up(&q);
}

/// A run without the flag connects blocks the lists never see. The next
/// start with the flag rebuilds the live lists through the watermark.
#[test]
fn a_run_without_the_flag_is_caught_up_at_the_next_start() {
    let (dir, q) = new_query("shsc-off-run");
    let mut g = Gen::default();
    let a = tracked_chain(&q, &mut g);
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    q.set_max_sh_creates(T);
    g.spend(&q, &a[2..4], 1);
    g.spend(&q, &a[4..7], 3);
    drop(q);

    rbitcoin_log::capture_logs(true);
    let q = reopen(dir.path());
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_caught_up(&q);
    let (l, _) = live(&q, A).unwrap();
    let tip = q.tip_height().unwrap().0;
    let line = logs
        .iter()
        .find(|(_, m)| m.contains("live lists rebuilt"))
        .unwrap_or_else(|| panic!("{logs:?}"));
    let want = format!(
        "sh-spend-index: live lists rebuilt applied_was={} through={tip} from={} blocks={} scripts=2",
        tip - 2,
        l + 1,
        tip - l
    );
    assert!(line.1.starts_with(&want), "{}\nwant {want}", line.1);
}

/// A store whose spend index has lists but no applied-height file (written
/// by a build without it) is rebuilt at the start, including a block the
/// lists missed.
#[test]
fn a_start_without_the_applied_file_rebuilds_the_live_lists() {
    let (dir, q) = new_query("shsc-no-file");
    let mut g = Gen::default();
    let a = tracked_chain(&q, &mut g);
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    q.set_max_sh_creates(T);
    g.spend(&q, &a[2..4], 1);
    drop(q);
    std::fs::remove_file(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap();

    let q = reopen(dir.path());
    assert_caught_up(&q);
    let on_disk = std::fs::read(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap_or_default();
    assert_eq!(on_disk, Vec::<u8>::new(), "written at the next flush");
    g.spend(&q, &a[4..6], 1);
    assert_caught_up(&q);
    let on_disk = std::fs::read(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap();
    assert_eq!(on_disk, q.tip_height().unwrap().0.to_le_bytes());
}

/// A start whose applied height matches the watermark rebuilds nothing.
#[test]
fn a_normal_start_rebuilds_nothing() {
    let (dir, q) = new_query("shsc-normal");
    let mut g = Gen::default();
    tracked_chain(&q, &mut g);
    drop(q);
    rbitcoin_log::capture_logs(true);
    let q = reopen(dir.path());
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        !logs.iter().any(|(_, m)| m.contains("live lists rebuilt")),
        "{logs:?}"
    );
    assert_caught_up_through_first_spends(&q);
}

fn assert_caught_up_through_first_spends(q: &Query) {
    assert_live_is_join(q, A);
    assert_eq!(live(q, A).unwrap().1.len(), 2);
    assert_eq!(q.sh_spend.applied_height(), q.sh_indexed_through_height());
}

/// A block applied while the applied height is unknown first rebuilds the
/// lists through the block below it.
#[test]
fn a_block_above_an_unknown_applied_height_catches_up_first() {
    let (_dir, q) = new_query("shsc-unknown");
    let mut g = Gen::default();
    let a = tracked_chain(&q, &mut g);
    q.sh_spend_note_recovered(None);
    assert_eq!(q.sh_spend.applied_height(), None);
    g.spend(&q, &a[2..4], 1);
    assert_caught_up(&q);
}

/// Lists that miss a block in the middle, with later blocks present, are
/// filled: the catch-up empties them before it applies the blocks again.
#[test]
fn a_hole_in_the_middle_is_filled() {
    let (_dir, q) = new_query("shsc-hole");
    let mut g = Gen::default();
    let a = tracked_chain(&q, &mut g);
    let hole = g.spend(&q, &a[2..4], 1);
    g.spend(&q, &a[4..6], 1);
    let fks = q.block_tx_fks(Height(hole)).unwrap();
    q.sh_spend_undo(Height(hole), &fks);
    let (_, list) = live(&q, A).unwrap();
    assert_eq!(list.len(), 2 + 2, "the hole's two spenders are out");
    q.sh_spend_note_recovered(None);
    q.sh_spend_catch_up();
    assert_caught_up(&q);
    assert_eq!(live(&q, A).unwrap().1.len(), 2 + 2 + 2);
}
