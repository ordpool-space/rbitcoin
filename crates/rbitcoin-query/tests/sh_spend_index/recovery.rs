//! The recovery of an ended scan whose unresolved file is missing: every
//! key above the threshold that no tracked script owns is named and
//! tracked, or written to the file with its reason, and the file is
//! written once, at the end.

use super::*;
use rbitcoin_query::sh_spend_index::{ShSpendRecovery, ShSpendScan, SH_SPEND_UNRESOLVED_NAME};
use rbitcoin_store::sh_census::ListPlace;
use rbitcoin_store::ShHeadValue;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// A main-shard script the scan cannot read.
const M: &[u8] = &[0x60, 1];
/// An overflow script the scan cannot read.
const O: &[u8] = &[0x61, 0];
/// An overflow script the scan tracks, whose list moves during the
/// recovery.
const MOVES: &[u8] = &[0x61, 1];

/// Four scripts above `T` in the sealed main shard, two in the overflow,
/// with the index on and its scan pending.
fn store(label: &str) -> (TempDir, Query, Gen) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    for tag in 0u8..4 {
        g.pay_each(&q, &[0x60, tag], T + 1 + u32::from(tag));
    }
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    g.pay_each(&q, O, T + 2);
    g.pay_each(&q, MOVES, 30);
    q.set_sh_spend_index(true).unwrap();
    (dir, q, g)
}

/// The slab of `script`'s list: its body file, offset and bytes.
fn slab(q: &Query, script: &[u8]) -> (u64, Vec<u8>) {
    let sh = script_hash(script);
    let t = &q.store.scripthash;
    let Some(ShHeadValue::Slab { class, off, .. }) = t.head_value(&sh).unwrap() else {
        panic!("a slab key");
    };
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    let mut bytes = vec![0u8; rbitcoin_store::scripthash_layout::slab_bytes(class) as usize];
    body.read_at(off, &mut bytes).unwrap();
    (off, bytes)
}

fn write_slab(q: &Query, script: &[u8], off: u64, bytes: &[u8]) {
    let sh = script_hash(script);
    let t = &q.store.scripthash;
    t.body_for(&sh, t.key_home(&sh).unwrap())
        .write_at(off, bytes)
        .unwrap();
}

/// The scan, with M's and O's slabs unreadable while it names, then the
/// slabs as they were and the unresolved file removed: the state of a
/// scan that kept no file.
fn scanned_without_file(label: &str) -> (TempDir, Query, Gen, ShSpendScan) {
    let (dir, q, g) = store(label);
    let saved: Vec<_> = [M, O].iter().map(|s| (*s, slab(&q, s))).collect();
    let stop = AtomicBool::new(false);
    let scan = q
        .sh_spend_activate_with(ShSpendBackfillThrottle::default(), &stop, &mut || {
            for (s, (off, bytes)) in &saved {
                write_slab(&q, s, *off, &vec![0u8; bytes.len()]);
            }
        })
        .unwrap()
        .expect("scan ran");
    for (s, (off, bytes)) in &saved {
        write_slab(&q, s, *off, bytes);
    }
    assert_eq!(scan.reasons.unreadable, 2, "{:?}", scan.reasons);
    assert!(live(&q, M).is_none() && live(&q, O).is_none());
    assert!(live(&q, MOVES).is_some());
    std::fs::remove_file(q.store.path().join(SH_SPEND_UNRESOLVED_NAME)).unwrap();
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, None);
    (dir, q, g, scan)
}

/// The list place of every tracked script, as the head names it now.
fn places(q: &Query) -> BTreeMap<[u8; 32], Option<ListPlace>> {
    let t = &q.store.scripthash;
    q.sh_spend
        .snapshot()
        .unwrap()
        .keys
        .keys()
        .map(|sh| {
            let place = t
                .locate_head(sh)
                .unwrap()
                .and_then(|(v, home)| ListPlace::of(t.body_for(sh, home.into()).path(), &v));
            (*sh, place)
        })
        .collect()
}

fn recover(q: &Query, between: &mut dyn FnMut()) -> Option<ShSpendRecovery> {
    q.sh_spend_recover_with(
        ShSpendBackfillThrottle::default(),
        &AtomicBool::new(false),
        between,
    )
    .unwrap()
}

/// The recovery names the main-shard and the overflow key nobody tracked
/// and tracks them from the watermark. It names again only the tracked
/// keys whose list moved between the census and the second lookup, and
/// none of the rest. Every script above the threshold ends tracked, and
/// the file exists, empty. A second start finds the file and recovers
/// nothing.
#[test]
fn the_recovery_names_only_the_keys_no_tracked_script_owns() {
    let (_dir, q, mut g, scan) = scanned_without_file("shsr-recover");
    let before = places(&q);
    let done = recover(&q, &mut || {
        g.pay_each(&q, MOVES, 5);
    })
    .expect("recovery ran");
    let after = places(&q);
    let moved = before
        .iter()
        .filter(|(sh, v)| after.get(*sh) != Some(*v))
        .count() as u64;
    assert!(
        after.get(&script_hash(MOVES)) != before.get(&script_hash(MOVES)),
        "MOVES moved"
    );
    assert_eq!(done.census_keys, scan.listed, "the same keys as the scan");
    assert_eq!(done.scan.listed, 2 + moved, "M, O and the moved lists only");
    assert_eq!(done.already_tracked, done.census_keys - done.scan.listed);
    assert_eq!((done.scan.unresolved, done.scan.added), (0, 2));
    let watermark = q.sh_indexed_through_height();
    for s in [M, O] {
        let (live_from, _) = live(&q, s).expect("tracked by the recovery");
        assert_eq!(Some(live_from), watermark);
    }
    let path = q.store.path().join(SH_SPEND_UNRESOLVED_NAME);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, Some(0));
    assert!(recover(&q, &mut || {}).is_none(), "the file is there");
}

/// A recovery stopped after its census writes no file: the next start
/// recovers again and completes.
#[test]
fn a_stopped_recovery_leaves_the_file_missing() {
    let (_dir, q, _g, _scan) = scanned_without_file("shsr-stop");
    let stop = AtomicBool::new(false);
    let got = q
        .sh_spend_recover_with(ShSpendBackfillThrottle::default(), &stop, &mut || {
            stop.store(true, Ordering::SeqCst)
        })
        .unwrap();
    assert!(got.is_none());
    let path = q.store.path().join(SH_SPEND_UNRESOLVED_NAME);
    assert!(!path.exists(), "no file before the end");
    assert!(live(&q, M).is_none());
    let done = recover(&q, &mut || {}).expect("recovery ran");
    assert_eq!((done.scan.listed, done.scan.added), (2, 2));
    assert!(live(&q, M).is_some() && live(&q, O).is_some());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
}

/// A key the recovery still cannot name is in the file with its reason.
#[test]
fn a_key_the_recovery_cannot_name_is_in_the_file() {
    let (_dir, q, _g, _scan) = scanned_without_file("shsr-unnamed");
    let (off, bytes) = slab(&q, M);
    let done = recover(&q, &mut || {
        write_slab(&q, M, off, &vec![0u8; bytes.len()]);
    })
    .expect("recovery ran");
    write_slab(&q, M, off, &bytes);
    assert_eq!((done.scan.unresolved, done.scan.added), (1, 1));
    assert!(live(&q, M).is_none() && live(&q, O).is_some());
    let st = q.sh_spend_status().unwrap();
    assert_eq!(st.unresolved_total, Some(1));
    assert!(
        st.unresolved[0].starts_with("unreadable candidates=0 creates=12 "),
        "{:?}",
        st.unresolved
    );
}
