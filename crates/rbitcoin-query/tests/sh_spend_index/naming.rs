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
    assert_eq!(q.sh_spend_status().unwrap().unresolved_total, 0);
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
    assert_eq!(st.unresolved_total, 1);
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
    assert_eq!((st.unresolved_total, st.unresolved.len()), (0, 0));
    let file = std::fs::read_to_string(q.store.path().join(SH_SPEND_UNRESOLVED_NAME)).unwrap();
    assert_eq!(file, "");
}
