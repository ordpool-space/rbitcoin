//! Naming the keys the scan lists, and the reason for each key it cannot
//! name: in the scan's counters, in the unresolved file and in the status.

use super::*;
use rbitcoin_query::sh_spend_backfill::ShListedName;
use rbitcoin_query::sh_spend_index::{ShSpendScan, ShSpendUnresolved, SH_SPEND_UNRESOLVED_NAME};
use rbitcoin_store::ShHeadValue;

const X: &[u8] = &[0x57];
const Y: &[u8] = &[0x58];

fn creates(q: &Query, script: &[u8]) -> Vec<Fk> {
    q.store.scripthash.create_fks(&script_hash(script)).unwrap()
}

/// The scan with `between` run once between the census and the naming of
/// the keys it found.
fn scan_with(q: &Query, between: &mut dyn FnMut()) -> ShSpendScan {
    let stop = AtomicBool::new(false);
    q.sh_spend_activate_with(ShSpendBackfillThrottle::default(), &stop, between)
        .unwrap()
        .expect("scan ran")
}

/// `n` transactions in one block, each paying every script of `to` and
/// nothing else, funded by one coinbase paying C.
fn pay_together(g: &mut Gen, q: &Query, to: &[&[u8]], n: u32) {
    let fund: Vec<(u64, &[u8])> = (0..n).map(|_| (10_000u64, C)).collect();
    let cb = g.tx(&[], &fund);
    let cb_id = cb.tx.txid;
    let mut txs = vec![cb];
    for i in 0..n {
        let outs: Vec<(u64, &[u8])> = to.iter().map(|s| (1_000u64, *s)).collect();
        txs.push(g.tx(&[(cb_id, i)], &outs));
    }
    g.block(q, &txs);
}

/// A key whose slab list grows into a larger class between the census and
/// its naming is named from the slab its head word names now: tracked,
/// nothing unresolved.
#[test]
fn a_slab_moved_before_naming_is_named_from_its_new_slab() {
    let (_dir, q) = new_query("shsn-slab-named");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let before = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    let scan = scan_with(&q, &mut || {
        g.pay_each(&q, A, 5);
    });
    let after = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    assert_ne!(before, after, "A's list moved");
    assert_eq!((scan.listed, scan.unresolved), (2, 0));
    assert!(live(&q, A).is_some(), "A tracked");
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, Some(0));
}

/// A key whose slab list grows into a larger class and whose head word
/// a seal then moves to another overflow layer, both between the census
/// and its naming: the word at the census's position no longer names the
/// key, and the freed slab where the census found its list no longer
/// decodes. The key is unresolved as `unreadable`, counted in the scan and
/// written with its reason, creates and location to the file, which the
/// status serves.
#[test]
fn a_slab_moved_and_sealed_before_naming_is_unreadable_and_in_the_file() {
    let (_dir, q) = new_query("shsn-slab");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let before = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    let scan = scan_with(&q, &mut || {
        g.pay_each(&q, A, 5);
        q.store.scripthash.seal_ingest().unwrap();
    });
    let after = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    assert_ne!(before, after, "A's list moved");
    assert_eq!((scan.listed, scan.unresolved), (2, 1));
    assert_eq!(
        scan.reasons,
        ShSpendUnresolved {
            unreadable: 1,
            ..Default::default()
        }
    );
    let st = q.sh_spend_status().unwrap();
    assert_eq!(st.unresolved_total, Some(1));
    assert_eq!(
        st.unresolved_reasons,
        [("unreadable".to_string(), 1)].into()
    );
    assert_eq!(st.unresolved.len(), 1);
    let line = &st.unresolved[0];
    assert!(
        line.starts_with("unreadable candidates=0 creates=30 list=slab:"),
        "{line}"
    );
    assert!(line.contains(" word="), "{line}");
    let file = std::fs::read_to_string(q.store.path().join(SH_SPEND_UNRESOLVED_NAME)).unwrap();
    assert_eq!(file, format!("{line}\n"));
    // The block that grew A tracked it; the follow-up names A in the
    // overflow again and its line leaves the file.
    assert!(live(&q, A).is_some(), "tracked by the block that paid it");
    let done = follow_up(&q).expect("follow-up ran");
    assert_eq!((done.unresolved, done.added), (0, 0), "{:?}", done.reasons);
    assert_eq!(unresolved_file(&q), "");
}

/// A key whose extent gets a new page between the census and its naming
/// is named from the last page its head word names now.
#[test]
fn an_extent_grown_by_a_page_before_naming_is_named_from_its_new_page() {
    let (_dir, q) = new_query("shsn-extent-named");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 2000);
    q.set_sh_spend_index(true).unwrap();
    let head = || q.store.scripthash.head_value(&script_hash(A)).unwrap();
    let before = head();
    assert!(
        matches!(before, Some(ShHeadValue::Extent { .. })),
        "{before:?}"
    );
    let scan = scan_with(&q, &mut || {
        while head() == before {
            g.pay_each(&q, A, 1000);
        }
    });
    assert_eq!(scan.unresolved, 0, "{:?}", scan.reasons);
    assert!(live(&q, A).is_some(), "A tracked");
}

/// A key whose extent gets a new page and whose head word a seal then
/// moves, both between the census and its naming: the page the census
/// found is no longer the last one and holds no pointer to the first
/// page, so the key is `unreadable`.
#[test]
fn an_extent_grown_by_a_page_and_sealed_before_naming_is_unreadable() {
    let (_dir, q) = new_query("shsn-extent");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 2000);
    q.set_sh_spend_index(true).unwrap();
    let head = || q.store.scripthash.head_value(&script_hash(A)).unwrap();
    let before = head();
    assert!(
        matches!(before, Some(ShHeadValue::Extent { .. })),
        "{before:?}"
    );
    let mut grown = 0;
    let scan = scan_with(&q, &mut || {
        while head() == before {
            g.pay_each(&q, A, 1000);
            grown += 1000;
        }
        q.store.scripthash.seal_ingest().unwrap();
    });
    assert!(scan.reasons.unreadable >= 1, "{:?}", scan.reasons);
    let st = q.sh_spend_status().unwrap();
    assert!(
        st.unresolved
            .iter()
            .any(|l| l.starts_with("unreadable candidates=0 creates=2000 list=extent:")),
        "{:?}",
        st.unresolved
    );
}

/// Every reason [`Query::sh_name_listed`] gives for a list, and the
/// scripts it names, on lists built from the chain.
#[test]
fn each_reason_from_its_list() {
    let (_dir, q) = new_query("shsn-reasons");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    let e_only = g.tx(&[], &[(50, E)]);
    let e_fk_block = g.block(&q, &[e_only]);
    let a = creates(&q, A);
    let e_fk = q.block_tx_fks(Height(e_fk_block)).unwrap()[0];
    let whole = |v: Vec<Fk>| move || Some(v.clone());

    assert_eq!(
        q.sh_name_listed(&a, &mut whole(a.clone())).unwrap(),
        ShListedName::Named(vec![script_hash(A)])
    );
    assert_eq!(
        q.sh_name_listed(&[], &mut || None).unwrap(),
        ShListedName::Unreadable
    );
    let past_tip = Fk(e_fk.0 + 1_000_000);
    assert_eq!(
        q.sh_name_listed(&[past_tip], &mut || None).unwrap(),
        ShListedName::CreatesUnread
    );
    // A's creates pay A and C, the coinbase pays only E.
    assert_eq!(
        q.sh_name_listed(&[a[0], e_fk], &mut || None).unwrap(),
        ShListedName::NoCommonScript
    );
    // Without A's first create: A and C in common, neither list starts so.
    assert_eq!(
        q.sh_name_listed(&a[1..], &mut || None).unwrap(),
        ShListedName::NoMatchingList { candidates: 2 }
    );
}

/// Two scripts paid by the same transactions have the same list. Both
/// first pages match, the whole lists decide: equal lists name both,
/// a list that is only the start of another names the longer one too, as
/// both hold at least the key's creates. With the key's whole list
/// unreadable or held by neither the key stays `ambiguous`.
#[test]
fn equal_first_pages_are_decided_by_the_whole_list() {
    let (_dir, q) = new_query("shsn-shared");
    let mut g = Gen::default();
    g.first(&q);
    pay_together(&mut g, &q, &[X, Y], 30);
    let (x, y) = (script_hash(X), script_hash(Y));
    let mut both = vec![x, y];
    both.sort_unstable();
    let xs = creates(&q, X);
    assert_eq!(xs, creates(&q, Y));
    let whole = |v: Vec<Fk>| move || Some(v.clone());
    assert_eq!(
        q.sh_name_listed(&xs, &mut whole(xs.clone())).unwrap(),
        ShListedName::Named(both.clone())
    );
    assert_eq!(
        q.sh_name_listed(&xs, &mut || None).unwrap(),
        ShListedName::Ambiguous { candidates: 2 }
    );
    let mut other = xs.clone();
    other.push(Fk(xs[xs.len() - 1].0 + 1_000_000));
    assert_eq!(
        q.sh_name_listed(&xs, &mut whole(other)).unwrap(),
        ShListedName::Ambiguous { candidates: 2 }
    );

    g.pay_each(&q, X, 5);
    let xs = creates(&q, X);
    let ys = creates(&q, Y);
    assert_eq!(
        q.sh_name_listed(&xs, &mut whole(xs.clone())).unwrap(),
        ShListedName::Named(vec![x]),
        "Y's list is shorter than X's"
    );
    assert_eq!(
        q.sh_name_listed(&ys, &mut whole(ys.clone())).unwrap(),
        ShListedName::Named(both),
        "X's list starts with all of Y's"
    );
}

/// The scan tracks both scripts of a shared list and counts the keys named
/// with more than one script; nothing is unresolved, and the file a scan
/// from the start begins with is empty.
#[test]
fn the_scan_tracks_every_script_of_a_shared_list() {
    let (_dir, q) = new_query("shsn-scan-shared");
    let mut g = Gen::default();
    g.first(&q);
    pay_together(&mut g, &q, &[X, Y], 30);
    q.set_sh_spend_index(true).unwrap();
    std::fs::write(
        q.store.path().join(SH_SPEND_UNRESOLVED_NAME),
        "unreadable candidates=0 creates=1 list=slab:b:0:0 word=w@0\n",
    )
    .unwrap();
    let scan = scan_with(&q, &mut || {});
    assert_eq!(scan.unresolved, 0);
    assert_eq!(scan.shared_lists, 2, "X and Y each name both");
    assert!(live(&q, X).is_some());
    assert!(live(&q, Y).is_some());
    let st = q.sh_spend_status().unwrap();
    assert_eq!((st.unresolved_total, st.unresolved.len()), (Some(0), 0));
    let file = std::fs::read_to_string(q.store.path().join(SH_SPEND_UNRESOLVED_NAME)).unwrap();
    assert_eq!(file, "");
}

fn follow_up(q: &Query) -> Option<ShSpendScan> {
    q.sh_spend_follow_up(ShSpendBackfillThrottle::default(), &AtomicBool::new(false))
        .unwrap()
}

fn unresolved_file(q: &Query) -> String {
    std::fs::read_to_string(q.store.path().join(SH_SPEND_UNRESOLVED_NAME)).unwrap()
}

/// The follow-up over the unresolved file: a main-shard key whose slab did
/// not decode at the scan is named where its head word names it once the
/// slab reads, tracked from the scripthash watermark, and its line leaves
/// the file. A second follow-up finds the file empty and does nothing.
#[test]
fn the_follow_up_names_a_main_shard_key_the_scan_could_not_read() {
    let (_dir, q) = super::scan_resume::sealed_store("shsn-follow-main");
    let script: &[u8] = &[0x60, 3];
    let sh = script_hash(script);
    let t = &q.store.scripthash;
    let Some(ShHeadValue::Slab { class, off, .. }) = t.head_value(&sh).unwrap() else {
        panic!("a slab key");
    };
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    let mut saved = vec![0u8; rbitcoin_store::scripthash_layout::slab_bytes(class) as usize];
    body.read_at(off, &mut saved).unwrap();
    let scan = scan_with(&q, &mut || {
        body.write_at(off, &vec![0u8; saved.len()]).unwrap();
    });
    body.write_at(off, &saved).unwrap();
    assert_eq!(scan.reasons.unreadable, 1, "{:?}", scan.reasons);
    assert!(live(&q, script).is_none(), "untracked after the scan");
    let file = unresolved_file(&q);
    assert!(
        file.contains("scripthash.head"),
        "a main-shard word: {file}"
    );
    let tracked = q.sh_spend.snapshot().unwrap().keys.len();

    let done = follow_up(&q).expect("follow-up ran");
    assert_eq!((done.listed, done.unresolved, done.added), (1, 0, 1));
    let (live_from, _) = live(&q, script).expect("tracked by the follow-up");
    assert_eq!(Some(live_from), q.sh_indexed_through_height());
    assert_eq!(q.sh_spend.snapshot().unwrap().keys.len(), tracked + 1);
    assert_eq!(unresolved_file(&q), "");
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, Some(0));
    assert!(follow_up(&q).is_none(), "nothing left to read again");
}

/// The follow-up over an overflow key whose slab did not decode at the
/// scan: the overflow layers are read again whole, the key is named there
/// and tracked, and its line leaves the file.
#[test]
fn the_follow_up_reads_the_overflow_again_for_an_overflow_line() {
    let (_dir, q) = new_query("shsn-follow-ovf");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let sh = script_hash(A);
    let t = &q.store.scripthash;
    let Some(ShHeadValue::Slab { class, off, .. }) = t.head_value(&sh).unwrap() else {
        panic!("a slab key");
    };
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    let mut saved = vec![0u8; rbitcoin_store::scripthash_layout::slab_bytes(class) as usize];
    body.read_at(off, &mut saved).unwrap();
    let scan = scan_with(&q, &mut || {
        body.write_at(off, &vec![0u8; saved.len()]).unwrap();
    });
    body.write_at(off, &saved).unwrap();
    assert_eq!(scan.reasons.unreadable, 1, "{:?}", scan.reasons);
    assert!(live(&q, A).is_none(), "untracked after the scan");
    let file = unresolved_file(&q);
    assert!(file.contains("scripthash.ovf"), "an overflow word: {file}");

    let done = follow_up(&q).expect("follow-up ran");
    assert_eq!((done.unresolved, done.added), (0, 1), "{:?}", done.reasons);
    assert!(live(&q, A).is_some(), "A tracked");
    assert_eq!(unresolved_file(&q), "");
}

/// A line the follow-up cannot parse stays as it is, and a key it still
/// cannot name keeps its line with its reason now; nothing is tracked.
#[test]
fn the_follow_up_keeps_what_it_cannot_parse_or_name() {
    let (_dir, q) = new_query("shsn-follow-keep");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    scan_with(&q, &mut || {});
    let tracked = q.sh_spend.snapshot().unwrap().keys.len();
    let gone = q.store.path().join("gone");
    let unnamed = format!(
        "unreadable candidates=0 creates=30 list=slab:{}:3:0 word={}@8",
        gone.join("body").display(),
        gone.join("head").display()
    );
    let lines = format!("not a line\n{unnamed}\n");
    std::fs::write(q.store.path().join(SH_SPEND_UNRESOLVED_NAME), &lines).unwrap();

    let done = follow_up(&q).expect("follow-up ran");
    assert_eq!((done.listed, done.unresolved, done.added), (1, 1, 0));
    assert_eq!(done.reasons.unreadable, 1);
    assert_eq!(unresolved_file(&q), lines);
    assert_eq!(q.sh_spend.snapshot().unwrap().keys.len(), tracked);
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, Some(2));
}

/// Before the scan has ended there is no follow-up, and the file stays.
#[test]
fn there_is_no_follow_up_before_the_scan_ends() {
    let (_dir, q) = new_query("shsn-follow-early");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let path = q.store.path().join(SH_SPEND_UNRESOLVED_NAME);
    std::fs::write(&path, "not a line\n").unwrap();
    assert!(follow_up(&q).is_none());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "not a line\n");
}

/// After the scan, a missing unresolved file is an unknown count, not zero,
/// and the follow-up has nothing to read again.
#[test]
fn a_missing_unresolved_file_is_an_unknown_count() {
    let (_dir, q) = new_query("shsn-follow-missing");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    scan_with(&q, &mut || {});
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, Some(0));
    std::fs::remove_file(q.store.path().join(SH_SPEND_UNRESOLVED_NAME)).unwrap();
    let st = q.sh_spend_status().unwrap();
    assert!(st.scan_done);
    assert_eq!(st.unresolved_total, None);
    assert!(st.unresolved.is_empty() && st.unresolved_reasons.is_empty());
    assert!(follow_up(&q).is_none());
}
