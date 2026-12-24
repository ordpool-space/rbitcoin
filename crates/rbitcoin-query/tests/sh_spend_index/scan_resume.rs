//! A scan of the create index cut between two checkpoints and continued
//! after a reopen tracks what an uninterrupted scan tracks, and a scan file
//! that is missing, damaged, stale or names another shard leads to the
//! same tracked set and never to a half index.

use super::*;
use rbitcoin_query::sh_spend_index::{ShSpendScan, ShSpendScanAt, SH_SPEND_SCAN_NAME};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// Slots per checkpoint: several checkpoints in the one main shard of a
/// tiny store.
pub(super) const EVERY: u64 = 2;

/// Twelve scripts above `T` and twelve below it in the sealed main shard,
/// and one more above `T` only in the overflow, with the index on and its scan pending.
pub(super) fn sealed_store(label: &str) -> (TempDir, Query) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    for tag in 0u8..12 {
        g.pay_each(&q, &[0x60, tag], T + 1 + u32::from(tag));
        g.pay_each(&q, &[0x62, tag], 2);
    }
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    assert!(dir
        .path()
        .join("scripthash.head")
        .join("00.packed")
        .is_file());
    g.pay_each(&q, &[0x61, 0], T + 2);
    q.set_sh_spend_index(true).unwrap();
    (dir, q)
}

fn tracked(q: &Query) -> BTreeMap<[u8; 32], u32> {
    q.sh_spend.snapshot().unwrap().keys.into_iter().collect()
}

fn scan(q: &Query, cut_at: Option<usize>) -> Option<ShSpendScan> {
    let stop = AtomicBool::new(false);
    let mut seen = 0usize;
    q.sh_spend_scan_with(
        ShSpendBackfillThrottle::default(),
        &stop,
        EVERY,
        &mut || {},
        &mut || {
            seen += 1;
            if Some(seen) == cut_at {
                stop.store(true, Ordering::SeqCst);
            }
        },
    )
    .unwrap()
}

/// The uninterrupted scan: its tracked set and how many keys it listed.
pub(super) fn reference() -> (BTreeMap<[u8; 32], u32>, u64) {
    let (_dir, q) = sealed_store("shsi-scan-ref");
    let done = scan(&q, None).expect("scan ran");
    let keys = tracked(&q);
    assert_eq!(
        done.listed,
        13 + 1,
        "the twelve, the overflow script, and C"
    );
    assert_eq!(keys.len() as u64, done.added);
    (keys, done.listed)
}

/// The first checkpoint after which some but not all scripts are tracked:
/// a cut there leaves a position with tracked keys before it.
pub(super) fn cut_point(want: usize) -> usize {
    let (_dir, q) = sealed_store("shsi-scan-probe");
    let stop = AtomicBool::new(false);
    let (mut seen, mut cut) = (0usize, None);
    q.sh_spend_scan_with(
        ShSpendBackfillThrottle::default(),
        &stop,
        EVERY,
        &mut || {},
        &mut || {
            seen += 1;
            let n = q.sh_spend.snapshot().unwrap().keys.len();
            if cut.is_none() && n > 0 && n < want {
                cut = Some(seen);
            }
        },
    )
    .unwrap()
    .expect("scan ran");
    cut.expect("a checkpoint with part of the scripts tracked")
}

/// Cut a scan at checkpoint `cut`, drop the query as a crash would leave
/// it, and return the store with the position it wrote.
pub(super) fn cut_store(
    label: &str,
    cut: usize,
) -> (TempDir, ShSpendScanAt, BTreeMap<[u8; 32], u32>) {
    let (dir, q) = sealed_store(label);
    assert_eq!(scan(&q, Some(cut)), None, "stopped");
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(!keys.scan_done);
    let at = keys.scan.clone().expect("a position");
    let part = tracked(&q);
    drop(q);
    (dir, at, part)
}

#[test]
fn scan_cut_and_resumed_after_a_reopen_tracks_what_an_uninterrupted_scan_tracks() {
    let (want, listed) = reference();
    let cut = cut_point(want.len());
    let (dir, at, part) = cut_store("shsi-scan-cut", cut);
    let ShSpendScanAt::Main { pos, shard } = &at else {
        panic!("cut in the main shard, got {at:?}");
    };
    assert_eq!(pos.shard, "00");
    assert_eq!(
        pos.slot,
        cut as u64 * EVERY,
        "position after the last checkpoint"
    );
    assert!(pos.slot < shard.val_bytes / 8);
    assert!(!part.is_empty() && part.len() < want.len(), "{part:?}");
    assert!(part.iter().all(|(sh, l)| want.get(sh) == Some(l)));
    assert!(dir.path().join(SH_SPEND_SCAN_NAME).is_file());

    let q = reopen(dir.path());
    let keys = q.sh_spend.snapshot().unwrap();
    assert_eq!(keys.scan.as_ref(), Some(&at), "position read back");
    assert_eq!(tracked(&q), part, "tracked keys read back");
    rbitcoin_log::capture_logs(true);
    let done = scan(&q, None).expect("scan ran");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(tracked(&q), want);
    assert!(
        done.listed < listed,
        "{} of {listed}: resumed, not started over",
        done.listed
    );
    assert_eq!(done.added as usize, want.len() - part.len());
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(keys.scan_done);
    assert_eq!(keys.scan, None);
    assert!(
        !dir.path().join(SH_SPEND_SCAN_NAME).exists(),
        "removed once done"
    );

    let total_main = shard.val_bytes;
    let start = logs
        .iter()
        .find(|l| l.1.contains("sh-spend-index: scan resumes"))
        .unwrap_or_else(|| panic!("{logs:?}"));
    let at_bytes = pos.slot * 8;
    assert!(
        start.1.contains(&format!(
            "at=shard 00 slot {} shards=1 at_bytes={at_bytes} of ",
            pos.slot
        )),
        "{}",
        start.1
    );
    let total: u64 = start.1.rsplit(" of ").next().unwrap().parse().unwrap();
    assert!(
        total > total_main,
        "the overflow counts: {total} vs {total_main}"
    );
    let progress = logs
        .iter()
        .find(|l| l.1.contains("progress phase=scan"))
        .unwrap_or_else(|| panic!("{logs:?}"));
    // The first line comes after the first run read past the position.
    assert!(
        progress
            .1
            .contains(&format!("slots={} of {} (", pos.slot + EVERY, total / 8)),
        "{}",
        progress.1
    );
    drop(q);
    let q = reopen(dir.path());
    assert!(q.sh_spend.snapshot().unwrap().scan_done);
    assert_eq!(tracked(&q), want);
}

#[test]
fn a_fresh_scan_says_it_starts_and_reports_its_position() {
    let (_dir, q) = sealed_store("shsi-scan-start");
    rbitcoin_log::capture_logs(true);
    scan(&q, None).expect("scan ran");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let start = logs
        .iter()
        .find(|l| l.1.contains("sh-spend-index: scan "))
        .unwrap_or_else(|| panic!("{logs:?}"));
    assert!(
        start
            .1
            .contains("sh-spend-index: scan starts shards=1 at_bytes=0 of "),
        "{}",
        start.1
    );
    let progress: Vec<&str> = logs
        .iter()
        .filter(|l| l.1.contains("progress phase=scan"))
        .map(|l| l.1.as_str())
        .collect();
    assert!(
        progress.first().is_some_and(|l| l.contains(" slots=")),
        "{progress:?}"
    );
}

/// What a broken or stale scan file is replaced with before the reopen.
enum Scan {
    Missing,
    Garbage,
    FlippedByte,
    /// The position of an earlier checkpoint: the keys file is newer, as
    /// after a crash between writing the two.
    Older,
    /// The saved shard with another size: a seal since.
    OtherShard,
    /// Written for another threshold.
    OtherThreshold,
}

#[test]
fn a_missing_damaged_or_stale_scan_file_still_ends_in_the_whole_tracked_set() {
    let (want, listed) = reference();
    let cut = cut_point(want.len());
    for (i, case) in [
        Scan::Missing,
        Scan::Garbage,
        Scan::FlippedByte,
        Scan::Older,
        Scan::OtherShard,
        Scan::OtherThreshold,
    ]
    .into_iter()
    .enumerate()
    {
        let (dir, at, part) = cut_store(&format!("shsi-scan-bad-{i}"), cut);
        let path = dir.path().join(SH_SPEND_SCAN_NAME);
        let ShSpendScanAt::Main { pos, shard } = at.clone() else {
            panic!("{at:?}");
        };
        let mut older = pos.clone();
        older.slot = pos.slot - 1;
        let other = rbitcoin_store::sh_census::ShCensusShard {
            val_bytes: shard.val_bytes + 8,
            ..shard.clone()
        };
        let (read_back, fresh) = match case {
            Scan::Missing => {
                std::fs::remove_file(&path).unwrap();
                (None, true)
            }
            Scan::Garbage => {
                std::fs::write(&path, b"not a scan file").unwrap();
                (None, true)
            }
            Scan::FlippedByte => {
                let mut b = std::fs::read(&path).unwrap();
                let at = b.len() - 40;
                b[at] ^= 1;
                std::fs::write(&path, b).unwrap();
                (None, true)
            }
            Scan::Older => {
                let older = ShSpendScanAt::Main {
                    pos: older,
                    shard: shard.clone(),
                };
                std::fs::write(&path, older.encode(T)).unwrap();
                (Some(older), false)
            }
            Scan::OtherShard => {
                let moved = ShSpendScanAt::Main {
                    pos: pos.clone(),
                    shard: other,
                };
                std::fs::write(&path, moved.encode(T)).unwrap();
                (Some(moved), true)
            }
            Scan::OtherThreshold => {
                std::fs::write(&path, at.encode(T + 1)).unwrap();
                (None, true)
            }
        };
        let q = reopen(dir.path());
        assert_eq!(q.sh_spend.snapshot().unwrap().scan, read_back, "case {i}");
        assert_eq!(tracked(&q), part, "case {i}: tracked keys kept");
        rbitcoin_log::capture_logs(true);
        let done = scan(&q, None).expect("scan ran");
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        assert_eq!(tracked(&q), want, "case {i}");
        assert_eq!(done.added as usize, want.len() - part.len(), "case {i}");
        let start = logs
            .iter()
            .find(|l| {
                l.1.contains("sh-spend-index: scan resumes")
                    || l.1.contains("sh-spend-index: scan starts")
            })
            .unwrap_or_else(|| panic!("case {i}: {logs:?}"));
        if fresh {
            assert_eq!(done.listed, listed, "case {i}: started over");
            assert!(
                start.1.contains("scan starts shards=1 at_bytes=0 of "),
                "case {i}: {}",
                start.1
            );
        } else {
            let want_line = format!("scan resumes at=shard 00 slot {} ", pos.slot - 1);
            assert!(start.1.contains(&want_line), "case {i}: {}", start.1);
        }
        assert!(q.sh_spend.snapshot().unwrap().scan_done, "case {i}");
        assert!(!path.exists(), "case {i}");
    }
}

/// A scan cut after its last main checkpoint continues with the overflow
/// alone.
#[test]
fn scan_cut_after_the_main_shards_resumes_at_the_overflow() {
    let (want, listed) = reference();
    let checkpoints = {
        let (_dir, q) = sealed_store("shsi-scan-count");
        let stop = AtomicBool::new(false);
        let mut n = 0usize;
        q.sh_spend_scan_with(
            ShSpendBackfillThrottle::default(),
            &stop,
            EVERY,
            &mut || {},
            &mut || n += 1,
        )
        .unwrap()
        .expect("scan ran");
        n
    };
    let (dir, at, part) = cut_store("shsi-scan-ovf", checkpoints);
    assert!(matches!(at, ShSpendScanAt::Overflow { .. }));
    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.snapshot().unwrap().scan, Some(at));
    rbitcoin_log::capture_logs(true);
    let done = scan(&q, None).expect("scan ran");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(tracked(&q), want);
    assert_eq!(done.added as usize, want.len() - part.len());
    assert!(done.listed < listed, "{} of {listed}", done.listed);
    assert!(
        logs.iter().any(|l| l
            .1
            .contains("sh-spend-index: scan resumes at=overflow shards=1 at_bytes=")),
        "{logs:?}"
    );
}

/// The position file moves only after the keys file is written: when the
/// keys file cannot be written, the checkpoint fails and the position on
/// disk stays where it was.
#[test]
fn position_stays_when_the_keys_file_cannot_be_written() {
    let (want, _) = reference();
    let cut = cut_point(want.len());
    let (dir, _, _) = cut_store("shsi-scan-order", cut);
    let scan_path = dir.path().join(SH_SPEND_SCAN_NAME);
    let before = std::fs::read(&scan_path).unwrap();
    let q = reopen(dir.path());
    let keys_path = dir.path().join(SH_SPEND_KEYS_NAME);
    std::fs::remove_file(&keys_path).unwrap();
    std::fs::create_dir(&keys_path).unwrap();
    std::fs::write(keys_path.join("blocker"), b"x").unwrap();
    let stop = AtomicBool::new(false);
    let r = q.sh_spend_scan_with(
        ShSpendBackfillThrottle::default(),
        &stop,
        EVERY,
        &mut || {},
        &mut || {},
    );
    assert!(r.is_err(), "{r:?}");
    assert_eq!(std::fs::read(&scan_path).unwrap(), before);
}

/// A checkpoint that finds no script still writes its position: a cut
/// there resumes after it. One slot per checkpoint, so an empty slot of
/// the shard is a checkpoint without scripts.
#[test]
fn a_checkpoint_without_scripts_writes_its_position() {
    let (want, _) = reference();
    let run = |q: &Query, stop: &AtomicBool, each: &mut dyn FnMut()| {
        q.sh_spend_scan_with(
            ShSpendBackfillThrottle::default(),
            stop,
            1,
            &mut || {},
            each,
        )
        .unwrap()
    };
    let counts = {
        let (_dir, q) = sealed_store("shsi-scan-light-probe");
        let stop = AtomicBool::new(false);
        let mut counts = vec![0usize];
        run(&q, &stop, &mut || {
            counts.push(q.sh_spend.snapshot().unwrap().keys.len())
        })
        .expect("scan ran");
        counts
    };
    let light = (1..counts.len() - 1)
        .find(|&i| counts[i] == counts[i - 1])
        .unwrap_or_else(|| panic!("a main checkpoint without scripts: {counts:?}"));
    let (dir, q) = sealed_store("shsi-scan-light");
    let stop = AtomicBool::new(false);
    let mut seen = 0usize;
    assert_eq!(
        run(&q, &stop, &mut || {
            seen += 1;
            if seen == light {
                stop.store(true, Ordering::SeqCst);
            }
        }),
        None
    );
    let at = q.sh_spend.snapshot().unwrap().scan.expect("a position");
    drop(q);
    let ShSpendScanAt::Main { pos, .. } = &at else {
        panic!("{at:?}");
    };
    assert_eq!(pos.slot, light as u64);
    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.snapshot().unwrap().scan, Some(at.clone()));
    assert_eq!(tracked(&q).len(), counts[light]);
    scan(&q, None).expect("scan ran");
    assert_eq!(tracked(&q), want);
}

/// A stop after a checkpoint wrote the keys and the scan position and
/// before it wrote the first applied block, with no script tracked yet: no
/// file says from which block on the crossings are known, so the index is
/// built again, and it ends caught up.
#[test]
fn a_scan_position_without_an_applied_block_starts_the_index_over() {
    let (dir, q) = new_query("shsi-scan-no-applied");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, D, 3);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    q.set_sh_spend_index(true).unwrap();
    assert_eq!(scan(&q, Some(1)), None, "stopped");
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(keys.keys.is_empty() && keys.scan.is_some(), "{keys:?}");
    drop(q);
    std::fs::remove_file(
        dir.path()
            .join(rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME),
    )
    .unwrap();

    let q = reopen(dir.path());
    assert!(!q.sh_spend_behind(), "the lists stand at the tip");
    let coins = g.pay_each(&q, A, T + 1);
    scan(&q, None).expect("scan ran");
    g.spend(&q, &coins[..2], 1);
    assert!(!q.sh_spend_behind());
    assert!(q.sh_spend.snapshot().unwrap().scan_done);
    assert_eq!(live(&q, A).expect("A crossed").1.len(), 2);
}

/// A create index built again after the main shards were read holds the
/// former overflow scripts in its main shards: the scan reads them all
/// again instead of resuming at the overflow.
#[test]
fn an_overflow_position_of_another_create_index_starts_the_scan_over() {
    let (want, _) = reference();
    let (dir, q) = sealed_store("shsi-scan-ovf-pack");
    let stop = AtomicBool::new(false);
    q.sh_spend_scan_with(
        ShSpendBackfillThrottle::default(),
        &stop,
        EVERY,
        &mut || {},
        &mut || {
            let at = q.sh_spend.snapshot().unwrap().scan;
            stop.store(
                matches!(at, Some(ShSpendScanAt::Overflow { .. })),
                Ordering::SeqCst,
            );
        },
    )
    .unwrap();
    assert!(matches!(
        q.sh_spend.snapshot().unwrap().scan,
        Some(ShSpendScanAt::Overflow { .. })
    ));
    assert!(tracked(&q).len() < want.len());
    q.mark_sh_degraded("built again");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    drop(q);
    let q = reopen(dir.path());
    assert!(scan(&q, None).is_some(), "the scan ended");
    assert_eq!(
        tracked(&q).into_keys().collect::<Vec<_>>(),
        want.into_keys().collect::<Vec<_>>()
    );
}
