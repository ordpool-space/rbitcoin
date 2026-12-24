//! The state of the index across stops, reorgs, rebuilds of the scripthash
//! index and errors: what a start takes over, what it builds again, and
//! that no path leaves a list short while it reads as complete.

use super::*;
use std::sync::atomic::Ordering;

fn activate(q: &Query) {
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
}

/// History and live list of `script` together are the join's spenders.
fn assert_whole(q: &Query, script: &[u8]) {
    let (_, mut all, done) = history(q, script).expect("tracked");
    assert!(done, "history done");
    all.extend(live(q, script).unwrap().1);
    all.retain(|fk| {
        q.store()
            .is_confirmed_strong_at(*fk, Some(q.tip_height().unwrap().0))
            .unwrap()
    });
    all.sort_unstable_by_key(|f| f.0);
    all.dedup();
    let mut want = joined_spenders_above(q, script, 0);
    want.sort_unstable_by_key(|f| f.0);
    assert_eq!(all, want);
}

/// A start that finds the mark of an unfinished table write keeps nothing
/// of the index: the lists may miss entries that no later step adds.
#[test]
fn a_start_with_the_dirty_mark_builds_the_index_again() {
    let (dir, q) = new_query("shss-dirty");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..3], 1);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    assert_whole(&q, A);
    drop(q);
    let mark = ShFiles::SPENDS.dirty(dir.path());
    assert!(!mark.exists(), "a finished write takes its mark away");
    std::fs::write(&mark, [1]).unwrap();

    let q = reopen(dir.path());
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(!keys.scan_done && keys.keys.is_empty(), "{keys:?}");
    assert!(!mark.exists());
    activate(&q);
    round(&q);
    assert_whole(&q, A);
}

/// Blocks reach the scripthash watermark without the write-behind, and the
/// scan tracks a script before the lists have caught up with them: the
/// blocks stay missing until they are applied.
#[test]
fn tracking_does_not_hide_missing_blocks() {
    let (_dir, q) = new_query("shss-track");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..2], 1);
    assert_live_is_join(&q, A);
    q.enter_direct_index_mode().unwrap();
    g.spend(&q, &a[2..4], 1);
    g.spend(&q, &a[4..7], 1);
    q.set_sh_indexed_through_height(q.tip_height().map(|h| h.0));
    activate(&q);
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();
    g.spend(&q, &a[7..9], 1);
    assert_live_is_join(&q, A);
    assert_eq!(live(&q, A).unwrap().1.len(), 9);
}

/// A crossing block taken out by a reorg, then a stop before the block that
/// replaces it is applied: the start knows the script as live from below
/// the fork, so a spend in the replacement is in a list.
#[test]
fn a_reorg_before_a_stop_lowers_live_from_on_disk() {
    let (dir, q) = new_query("shss-reorg-stop");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let b = g.pay_each(&q, B, 8);
    let at_b = {
        g.pay_each(&q, B, 6);
        q.tip_height().unwrap().0
    };
    assert_eq!(live(&q, B).unwrap().0, at_b);
    activate(&q);
    round(&q);
    assert_whole(&q, B);
    g.disconnect(&q);
    drop(q);

    let q = reopen(dir.path());
    let fund: Vec<(u64, &[u8])> = (0..6).map(|_| (1_000u64, B)).collect();
    let cb = g.tx(&[], &fund);
    let spend = g.tx(&[(b[0], 0)], &[(900, C)]);
    g.block(&q, &[cb, spend]);
    assert_eq!(q.tip_height().unwrap().0, at_b);
    assert_whole(&q, B);
}

/// The first disconnect after an open writes the lower applied block, then
/// the keys file: with both writes failing, the one the index names as the
/// reason it is off came first.
#[test]
fn the_first_disconnect_after_an_open_writes_the_applied_block_first() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    use rbitcoin_store::file::tmp_sidecar_path;
    let (dir, q) = new_query("shss-open-order");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, B, 8);
    g.pay_each(&q, B, 6);
    let at = q.tip_height().unwrap().0;
    assert_eq!(live(&q, B).unwrap().0, at);
    activate(&q);
    round(&q);
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = reopen(dir.path());
    let applied = dir.path().join(SH_SPEND_APPLIED_NAME);
    assert_eq!(std::fs::read(&applied).unwrap(), applied_file(&q, at));
    // A directory under the name of its temp file fails a write.
    let blocked = [SH_SPEND_APPLIED_NAME, SH_SPEND_KEYS_NAME]
        .map(|name| tmp_sidecar_path(&dir.path().join(name)));
    for tmp in &blocked {
        std::fs::create_dir(tmp).unwrap();
    }
    g.disconnect(&q);
    let reason = q.sh_spend_status().unwrap().disabled_reason.unwrap();
    assert!(
        reason.contains(&blocked[0].display().to_string()),
        "{reason}"
    );
}

/// A reorg in a run without the flag, below the applied block: the start
/// takes the orphaned blocks out of the lists and applies the new ones.
#[test]
fn a_reorg_without_the_flag_is_undone_at_the_start() {
    let (dir, q) = new_query("shss-reorg-off");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    g.spend(&q, &a[..2], 1);
    g.spend(&q, &a[2..4], 1);
    drop(q);
    let q = without_the_flag(dir.path());
    g.disconnect(&q);
    g.disconnect(&q);
    g.disconnect(&q);
    let a2 = g.pay_each(&q, A, 20);
    g.spend(&q, &a2[..3], 1);
    drop(q);

    let q = reopen(dir.path());
    round(&q);
    assert_whole(&q, A);
    assert_eq!(assert_live_is_join(&q, A), 0);
    assert_eq!(live(&q, A).unwrap().1.len(), 3);
    assert_eq!(q.sh_spend.applied_height(), q.sh_indexed_through_height());
}

/// The index goes off under the lock its files are written under: a writer
/// that has read the keys cannot put the keys file back after the removal.
#[test]
fn turning_the_index_off_waits_for_the_writer_of_its_files() {
    let (dir, q) = new_query("shss-off-race");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    let keys = dir.path().join(SH_SPEND_KEYS_NAME);
    let started = AtomicBool::new(false);
    std::thread::scope(|s| {
        let writer = q.sh.appender.lock().unwrap();
        let off = s.spawn(|| {
            started.store(true, Ordering::SeqCst);
            q.sh_spend_scan_failed(&"test")
        });
        while !started.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        let until = std::time::Instant::now() + std::time::Duration::from_millis(200);
        while std::time::Instant::now() < until {
            assert!(keys.exists() && q.sh_spend_index_enabled());
            assert!(!off.is_finished());
            std::thread::yield_now();
        }
        drop(writer);
        off.join().unwrap();
    });
    assert!(!keys.exists());
    g.pay_each(&q, A, 1);
    assert!(!keys.exists(), "no later block writes it");
}

/// Reads of a script's lists while blocks append to them: each sees a whole
/// list, none an error.
#[test]
fn a_read_during_an_append_sees_a_whole_list() {
    let (_dir, q) = new_query("shss-read-append");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 60);
    let done = AtomicBool::new(false);
    let sh = script_hash(A);
    use std::sync::atomic::AtomicU64;
    let reads: Vec<AtomicU64> = (0..4).map(|_| AtomicU64::new(0)).collect();
    std::thread::scope(|s| {
        let readers: Vec<_> = reads
            .iter()
            .map(|read| {
                let (q, done) = (&q, &done);
                s.spawn(move || {
                    let mut last = 0;
                    while !done.load(Ordering::SeqCst) {
                        let n = q.sh_spend_live(&sh).unwrap().unwrap().1.len();
                        assert!(n >= last, "{n} after {last}");
                        last = n;
                        read.fetch_add(1, Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for coin in a.chunks(2) {
            if readers.iter().any(|r| r.is_finished()) {
                break;
            }
            g.spend(&q, coin, 1);
            // The next block waits until every reader has read since the one
            // before, so none can sleep through the appends.
            let seen: Vec<u64> = reads.iter().map(|r| r.load(Ordering::SeqCst)).collect();
            while !readers.iter().any(|r| r.is_finished())
                && reads
                    .iter()
                    .zip(&seen)
                    .any(|(r, seen)| r.load(Ordering::SeqCst) <= *seen)
            {
                std::thread::yield_now();
            }
        }
        done.store(true, Ordering::SeqCst);
        for r in readers {
            r.join().unwrap();
        }
    });
    assert_eq!(live(&q, A).unwrap().1.len(), 60);
}

/// A script that crosses the threshold in a block a run without the flag
/// connected is tracked once the index catches up, without a new payment.
#[test]
fn a_crossing_in_a_missed_block_is_tracked() {
    let (dir, q) = new_query("shss-missed-crossing");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    let b = g.pay_each(&q, B, 8);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    assert_eq!(live(&q, B), None);
    drop(q);
    let q = without_the_flag(dir.path());
    g.pay_each(&q, B, 6);
    g.spend(&q, &b[..2], 1);
    drop(q);

    let q = reopen(dir.path());
    round(&q);
    assert_whole(&q, B);
}

/// The scripthash index degrades between two checkpoints of the scan: the
/// scan says so instead of ending as if stopped, the index stays on, and
/// after the rebuild the next step finishes it.
#[test]
fn a_degrade_during_the_scan_does_not_end_it() {
    let (_dir, q) = new_query("shss-scan-degraded");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let scan = q.sh_spend_activate_with(ShSpendBackfillThrottle::default(), &stop, &mut || {
        q.mark_sh_degraded("test");
    });
    assert!(matches!(scan, Err(QueryError::Stale(_))), "{scan:?}");
    assert!(!q.sh_spend.snapshot().unwrap().scan_done);
    let throttle = ShSpendBackfillThrottle::default();
    assert_eq!(q.sh_spend_step(throttle, &stop), SH_SPEND_RETRY);
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    q.apply_sh_pending().unwrap();
    assert_eq!(q.sh_spend_step(throttle, &stop), SH_SPEND_BACKFILL_EVERY);
    assert!(q.sh_spend.snapshot().unwrap().scan_done);
    assert_whole(&q, A);
}

/// A pacer that runs `at` once its loop has slept twice: after the create
/// counts and the script's create list, in front of its read pass.
struct Once<F: FnMut()>(u32, Option<F>);

impl<F: FnMut()> ShSpendPacer for Once<F> {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {
        self.0 += 1;
        if self.0 == 2 {
            (self.1.take().unwrap())();
        }
    }
    fn cancelled(&self) -> bool {
        false
    }
}

/// The scripthash index degrades and is wiped during a history backfill:
/// the round stops, the spend index stays on, and no history is marked
/// complete from lists that were gone.
#[test]
fn a_degrade_during_the_backfill_keeps_the_index() {
    let (_dir, q) = new_query("shss-backfill-degraded");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..5], 1);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    q.mark_sh_degraded("before");
    assert!(round(&q).stopped, "nothing to read from");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    q.apply_sh_pending().unwrap();
    let r = q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle {
            read_kib_s: 0,
            pause: std::time::Duration::from_millis(1),
        },
        &mut Once(
            0,
            Some(|| {
                q.mark_sh_degraded("during");
                q.rebuild_sh_if_degraded(None).unwrap();
            }),
        ),
        Some(ShSpendHistoryPath::PerScript),
    );
    assert!(r.stopped && r.runs.is_empty(), "{r:?}");
    assert!(q.sh_spend_index_enabled(), "{:?}", q.sh_spend_info());
    q.apply_sh_pending().unwrap();
    assert!(!round(&q).stopped);
    assert_whole(&q, A);
}

/// A start with a lower `--max-sh-creates`: a script between it and the
/// threshold the index was built with is not tracked and never will be, so
/// it answers the cap, not that it is being built.
#[test]
fn a_script_below_the_threshold_answers_the_cap() {
    use rbitcoin_query::sh_spend_reader::allow_sh_spend_reader;
    let (_dir, q) = new_query("shss-lower-cap");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    g.pay_each(&q, B, 8);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    q.set_max_sh_creates(5);
    let _allow = allow_sh_spend_reader();
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    assert!(matches!(
        q.sh_spend_reader_or_refusal(&script_hash(B), 8, &view)
            .err(),
        Some(QueryError::ShCreatesCap { creates: 8, cap: 5 })
    ));
    assert!(q
        .sh_spend_reader_or_refusal(&script_hash(A), 30, &view)
        .is_ok());
}

/// A long gap is not closed by a start or a block connect. Reads wait and
/// the status is not ready, until the background step has closed it.
#[test]
fn a_long_gap_is_left_to_the_background() {
    let (dir, q) = new_query("shss-long-gap");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    assert!(q.sh_spend_status().unwrap().ready);
    let applied = q.sh_spend.applied_height();
    drop(q);
    let q = without_the_flag(dir.path());
    for coin in a.chunks(1).take(12) {
        g.spend(&q, coin, 1);
    }
    drop(q);

    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.applied_height(), applied);
    g.spend(&q, &a[12..13], 1);
    assert_eq!(q.sh_spend.applied_height(), applied);
    assert!(q.sh_spend_behind() && !q.sh_spend_status().unwrap().ready);
    assert!(!q.sh_spend_info().unwrap().synced);
    let stop = AtomicBool::new(false);
    q.sh_spend_step(ShSpendBackfillThrottle::default(), &stop);
    assert!(!q.sh_spend_behind() && q.sh_spend_status().unwrap().ready);
    assert!(q.sh_spend_info().unwrap().synced);
    assert_whole(&q, A);
    assert_eq!(live(&q, A).unwrap().1.len(), 13);
}

/// A start that can neither take over the files nor remove them returns
/// the error and leaves the index off, with the reason in the status, not
/// half open: a block connects, and a script the last run tracked gets the
/// cap's refusal.
#[test]
fn a_start_that_cannot_write_its_files_leaves_the_index_off() {
    use rbitcoin_query::sh_spend_index::{SH_SPEND_APPLIED_NAME, SH_SPEND_SCAN_NAME};
    let (dir, q) = new_query("shss-start-io");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    drop(q);
    std::fs::write(dir.path().join(SH_SPEND_APPLIED_NAME), b"no block").unwrap();
    let blocked = dir.path().join(SH_SPEND_SCAN_NAME);
    std::fs::create_dir(&blocked).unwrap();
    std::fs::write(blocked.join("blocker"), b"x").unwrap();

    let q = without_the_flag(dir.path());
    let e = q.set_sh_spend_index(true).unwrap_err().to_string();
    assert!(!q.sh_spend_index_enabled(), "off after: {e}");
    assert!(q.sh_spend.snapshot().is_none());
    let reason = q.sh_spend_status().expect("wanted").disabled_reason;
    assert!(reason.is_some_and(|r| r.contains(&e)), "{e}");
    g.spend(&q, &a[..2], 1);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = rbitcoin_query::sh_spend_reader::allow_sh_spend_reader();
    let read = q.scripthash_listunspent_in(&script_hash(A), &view);
    assert!(
        matches!(read, Err(QueryError::ShCreatesCap { .. })),
        "{read:?}"
    );
}

/// A confirm write publishes its height before it writes the block's spend
/// slots. A history read from the slots in between would lack the block's
/// spends for good, as the live list starts above it: on either path the
/// round waits, and the next one after the write has every spend.
#[test]
fn a_history_waits_for_the_spend_slots_of_its_last_block() {
    for (label, path) in [
        ("shss-slots-script", ShSpendHistoryPath::PerScript),
        ("shss-slots-pass", ShSpendHistoryPath::Sequential),
    ] {
        let (_dir, q) = new_query(label);
        let mut g = Gen::default();
        g.first(&q);
        let a = g.pay_each(&q, A, 30);
        g.spend(&q, &a[..3], 1);
        q.set_sh_spend_index(true).unwrap();
        let txs = [g.tx(&[], &[(50, C)]), g.tx(&[(a[3], 0)], &[(900, C)])];
        let block = g.publish(&q, &txs);
        activate(&q);
        let (live_from, _, _) = history(&q, A).expect("tracked");
        assert_eq!(live_from, q.tip_height().unwrap().0);
        let fill = || {
            q.sh_spend_backfill_round_on(
                ShSpendBackfillThrottle::default(),
                &mut free(),
                Some(path),
            )
        };
        let round = fill();
        assert!(round.stopped, "{path:?}: {round:?}");
        assert!(!history(&q, A).unwrap().2, "{path:?}: not done");
        assert!(q.sh_spend_index_enabled(), "{path:?}: the index stays on");

        block.annotate(&q);
        assert!(!fill().stopped, "{path:?}");
        assert_whole(&q, A);
        assert_whole(&q, C);
    }
}

/// A disconnect writes the applied block before the keys: no moment has a
/// script live from below a block that the applied file still names, which
/// a start would take as applied. The files are looked at before the
/// disconnect begins, while it runs and once after it.
#[test]
fn an_undo_lowers_the_applied_block_before_live_from() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    use std::sync::atomic::Ordering;
    let (dir, q) = new_query("shss-undo-order");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    let (keys, applied) = (
        dir.path().join(SH_SPEND_KEYS_NAME),
        dir.path().join(SH_SPEND_APPLIED_NAME),
    );
    for i in 0..8usize {
        // A is tracked from the tip, and the tip is taken out.
        let tip = g.spend(&q, &a[i..=i], 1);
        q.set_sh_spend_index(false).unwrap();
        let _ = std::fs::remove_file(&keys);
        q.set_sh_spend_index(true).unwrap();
        activate(&q);
        assert_eq!(live(&q, A).unwrap().0, tip);
        q.apply_sh_pending().unwrap();
        let named_tip = applied_file(&q, tip);
        let (looked, done) = (AtomicBool::new(false), AtomicBool::new(false));
        std::thread::scope(|s| {
            let watch = s.spawn(|| loop {
                let last = done.load(Ordering::SeqCst);
                let Some(k) = std::fs::read(&keys)
                    .ok()
                    .and_then(|b| ShSpendKeys::decode(&b))
                else {
                    continue;
                };
                let at = std::fs::read(&applied).unwrap_or_default();
                let lowered = k.keys.values().any(|l| *l < tip);
                assert!(
                    !(lowered && at == named_tip),
                    "round {i}: live from below the applied block"
                );
                if last {
                    return lowered;
                }
                looked.store(true, Ordering::SeqCst);
            });
            while !looked.load(Ordering::SeqCst) && !watch.is_finished() {
                std::thread::yield_now();
            }
            g.disconnect(&q);
            done.store(true, Ordering::SeqCst);
            assert!(watch.join().unwrap(), "round {i}: the keys were lowered");
        });
    }
}

/// A store whose spend index was off for a gap short enough for the next
/// start itself, which closes it and writes nothing: B crossed the
/// threshold there. With the applied block on disk.
fn short_gap(label: &str) -> (TempDir, Query, Gen, u32) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    let first = q.tip_height().unwrap().0;
    drop(q);
    let q = without_the_flag(dir.path());
    g.pay_each(&q, B, 14);
    for coin in a.chunks(1).take(7) {
        g.spend(&q, coin, 1);
    }
    drop(q);

    let q = reopen(dir.path());
    (dir, q, g, first)
}

/// The file the undo of the tip writes first. A directory under the name of
/// its temp file fails a write, and the reason the index goes off for names
/// it.
fn first_write_of_an_undo(dir: &TempDir, q: &Query, g: &mut Gen) -> &'static str {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    let files = [SH_SPEND_APPLIED_NAME, SH_SPEND_KEYS_NAME];
    let blocked = files.map(|name| rbitcoin_store::file::tmp_sidecar_path(&dir.path().join(name)));
    for tmp in &blocked {
        std::fs::create_dir(tmp).unwrap();
    }
    g.disconnect(q);
    let reason = q.sh_spend_status().unwrap().disabled_reason.unwrap();
    let named = blocked.map(|tmp| reason.contains(&tmp.display().to_string()));
    assert_ne!(named[0], named[1], "{reason}");
    files[usize::from(named[1])]
}

/// The applied block on disk is never above what the keys file holds. An
/// undo that lowers it writes it before the keys; one that raises it, after
/// blocks no sync has written yet, writes the keys first: they hold a
/// script that crossed the threshold in one of those blocks.
#[test]
fn an_undo_writes_the_applied_block_first_only_to_lower_it() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    let (dir, q, mut g, first) = short_gap("shss-undo-raise");
    let on_disk = || std::fs::read(dir.path().join(SH_SPEND_APPLIED_NAME)).unwrap();
    let tip = q.tip_height().unwrap().0;
    assert_eq!(q.sh_spend.applied_height(), Some(tip));
    assert_eq!(on_disk(), applied_file(&q, first), "not synced yet");
    g.disconnect(&q);
    assert_eq!(on_disk(), applied_file(&q, tip - 1), "raised");
    let keys = std::fs::read(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    let keys = ShSpendKeys::decode(&keys).unwrap().keys;
    assert!(keys.contains_key(&script_hash(B)));

    // Down to below the block B was tracked from.
    while q.tip_height().unwrap().0 > first {
        g.disconnect(&q);
    }
    assert_eq!(on_disk(), applied_file(&q, first), "lowered");
    assert_eq!(
        first_write_of_an_undo(&dir, &q, &mut g),
        SH_SPEND_APPLIED_NAME
    );
    drop(q);

    let (dir, q, mut g, _) = short_gap("shss-undo-raise-order");
    assert_eq!(first_write_of_an_undo(&dir, &q, &mut g), SH_SPEND_KEYS_NAME);
}

/// The read budget of a round holds everything it reads: the create
/// counts, each script's create list with its heights, and the appends, not
/// the read pass alone.
#[test]
fn a_round_pays_for_all_it_reads() {
    use rbitcoin_store::read_count::{now, READ_COUNT_PAGE};
    use std::time::Duration;
    /// A clock that only its sleeps move.
    struct Paid(std::rc::Rc<std::cell::Cell<Duration>>);
    impl ShSpendPacer for Paid {
        fn io(&mut self) -> Option<ProcIo> {
            None
        }
        fn elapsed(&mut self) -> Duration {
            self.0.get()
        }
        fn sleep(&mut self, d: Duration) {
            self.0.set(self.0.get() + d);
        }
        fn cancelled(&self) -> bool {
            false
        }
    }
    let (_dir, q) = new_query("shss-round-paid");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 300);
    for coins in a.chunks(100) {
        g.spend(&q, coins, 1);
    }
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    let slept = std::rc::Rc::new(std::cell::Cell::new(Duration::ZERO));
    let r0 = now();
    let r = q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle {
            read_kib_s: 4,
            pause: Duration::ZERO,
        },
        &mut Paid(slept.clone()),
        Some(ShSpendHistoryPath::PerScript),
    );
    let read = now().since(r0).pages;
    assert!(!r.stopped && r.runs.len() == 2, "{r:?}");
    // One page of 4 KiB a second.
    assert_eq!(READ_COUNT_PAGE, 4096);
    assert_eq!(slept.get(), Duration::from_secs(read), "{read} pages");
}

/// A keys or applied file that is there but cannot be read is no first
/// start: the index stays off with the error, and its files stay for the
/// next start.
#[test]
fn a_file_that_cannot_be_read_does_not_remove_the_index() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    let (dir, q) = new_query("shss-read-error");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    round(&q);
    g.spend(&q, &a[..3], 1);
    q.apply_sh_pending().unwrap();
    drop(q);
    for name in [SH_SPEND_KEYS_NAME, SH_SPEND_APPLIED_NAME] {
        let (path, aside) = (dir.path().join(name), dir.path().join("aside"));
        std::fs::rename(&path, &aside).unwrap();
        // A directory in its place: a read error that is not "not found".
        std::fs::create_dir(&path).unwrap();
        let q = without_the_flag(dir.path());
        let e = q.set_sh_spend_index(true).unwrap_err().to_string();
        assert!(!q.sh_spend_index_enabled(), "{name}");
        let reason = q.sh_spend_status().expect("wanted").disabled_reason;
        assert!(reason.is_some_and(|r| r.contains(&e)), "{name}: {e}");
        drop(q);
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&aside, &path).unwrap();
        let q = reopen(dir.path());
        assert!(q.sh_spend.snapshot().unwrap().scan_done, "{name}");
        assert_whole(&q, A);
    }
}

/// A keys file that does not decode starts the index over and says so.
#[test]
fn a_keys_file_that_does_not_decode_is_logged() {
    let (dir, q) = new_query("shss-bad-keys-log");
    let mut g = Gen::default();
    g.first(&q);
    q.set_sh_spend_index(true).unwrap();
    drop(q);
    std::fs::write(dir.path().join(SH_SPEND_KEYS_NAME), b"no keys").unwrap();
    rbitcoin_log::capture_logs(true);
    let q = reopen(dir.path());
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(!q.sh_spend.snapshot().unwrap().scan_done);
    assert!(
        logs.iter().any(|l| l.1.contains(SH_SPEND_KEYS_NAME)),
        "{logs:?}"
    );
}

/// An index whose keys file has another version's magic is not read with
/// this version's layout: the start says so and builds the index again, and
/// it ends with the scripts and spends of one that never saw the old files.
#[test]
fn an_index_of_another_version_is_built_again() {
    let (dir, q) = new_query("shsi-other-version");
    let mut g = Gen::default();
    g.first(&q);
    let coins = g.pay_each(&q, D, 30);
    g.spend(&q, &coins[..4], 1);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    let build = |q: &Query| {
        let stop = AtomicBool::new(false);
        q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
            .unwrap()
            .expect("scan ran");
        assert!(!round(q).stopped);
        let keys = q.sh_spend.snapshot().unwrap();
        assert!(keys.history_done.contains(&script_hash(D)), "built");
        assert_eq!(history(q, D).unwrap().1.len(), 4, "D's spending txs");
        (keys.keys, history(q, D))
    };
    q.set_sh_spend_index(true).unwrap();
    let want = build(&q);
    drop(q);
    let path = dir.path().join(SH_SPEND_KEYS_NAME);
    let mut keys = std::fs::read(&path).unwrap();
    keys[..8].copy_from_slice(b"SHSPKEY4");
    std::fs::write(&path, &keys).unwrap();

    rbitcoin_log::capture_logs(true);
    let q = reopen(dir.path());
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter()
            .any(|l| l.1.contains("building the index again")),
        "{logs:?}"
    );
    let empty = q.sh_spend.snapshot().unwrap();
    assert!(empty.keys.is_empty() && !empty.scan_done, "{empty:?}");
    assert_eq!(build(&q), want);
}

/// Counts the waits of a pass.
struct Waits(u32);

impl ShSpendPacer for Waits {
    fn io(&mut self) -> Option<ProcIo> {
        self.0 += 1;
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// A chunk of the pass ends early when its creates have many outputs: with
/// chunks of 8 creates, creates of 100 outputs are read one at a time, and
/// the history is whole.
#[test]
fn a_chunk_of_the_pass_is_bounded_by_its_outputs() {
    let (_dir, q) = new_query("shsm-chunk-outputs");
    let mut g = Gen::default();
    g.first(&q);
    let mut outs: Vec<(u64, &[u8])> = vec![(1_000, A)];
    outs.extend(std::iter::repeat_n((10u64, C), 99));
    let fund: Vec<(u64, &[u8])> = vec![(10_000, C); 30];
    let cb = g.tx(&[], &fund);
    let id = cb.tx.txid;
    let mut txs = vec![cb];
    txs.extend((0..30).map(|i| g.tx(&[(id, i)], &outs)));
    let a: Vec<[u8; 32]> = txs[1..].iter().map(|t| t.tx.txid).collect();
    g.block(&q, &txs);
    g.spend(&q, &a[..5], 1);
    q.set_sh_spend_index(true).unwrap();
    activate(&q);
    q.set_sh_spend_pass_sizes(8, 1 << 20);
    let mut waits = Waits(0);
    assert!(!pass_round(&q, &mut waits).stopped);
    assert!(waits.0 >= 30, "{} waits", waits.0);
    assert_whole(&q, A);
}
