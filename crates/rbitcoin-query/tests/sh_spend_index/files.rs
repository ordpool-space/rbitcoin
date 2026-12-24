//! The index files on disk after a disconnect cover the next block.

use super::*;
use rbitcoin_query::scripthash::ScriptHashChainStats;

/// The history and the live list together are the join's spenders of
/// `script`, and the history is complete.
fn assert_whole(q: &Query, script: &[u8]) {
    let (_, mut got, done) = history(q, script).expect("tracked");
    assert!(done, "history complete");
    got.extend(live(q, script).unwrap().1);
    got.sort_unstable_by_key(|f| f.0);
    assert_eq!(got, joined_spenders_above(q, script, 0));
}

/// B's chain stats folded from the lists, and from the join.
fn totals(q: &Query) -> (ScriptHashChainStats, ScriptHashChainStats) {
    let (sh, view) = (script_hash(B), q.pin_sh_chain_view().unwrap().unwrap());
    let fold = q
        .sh_totals_fold(&sh, &view, Default::default(), &mut free())
        .unwrap()
        .expect("not cancelled");
    let _lift = lift_max_sh_creates();
    (fold, q.scripthash_chain_stats_in(&sh, &view).unwrap())
}

/// B crosses the threshold in the tip block and its history is complete and
/// on disk. Returns B's first coins and the height of the crossing.
fn crossed(q: &Query, g: &mut Gen) -> (Vec<[u8; 32]>, u32) {
    q.set_sh_spend_index(true).unwrap();
    g.first(q);
    let b = g.pay_each(q, B, 8);
    g.spend(q, &b[4..6], 1);
    g.pay_each(q, B, 6);
    let at = q.tip_height().unwrap().0;
    assert_eq!(live(q, B).unwrap().0, at);
    scan(q);
    round(q);
    assert_whole(q, B);
    assert_eq!(keys_on_disk(q).keys.get(&script_hash(B)), Some(&at));
    (b, at)
}

fn scan(q: &Query) {
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
}

fn keys_on_disk(q: &Query) -> ShSpendKeys {
    let keys = std::fs::read(q.store().path().join(SH_SPEND_KEYS_NAME)).unwrap();
    ShSpendKeys::decode(&keys).unwrap()
}

/// Another block at the height of the crossing, which pays B over the
/// threshold again and spends one of its coins.
fn replace(q: &Query, g: &mut Gen, b: &[[u8; 32]], at: u32) {
    let fund: Vec<(u64, &[u8])> = (0..6).map(|_| (10_000u64, C)).collect();
    let mut txs = vec![g.tx(&[], &fund)];
    let cb = txs[0].tx.txid;
    for i in 0..6 {
        txs.push(g.tx(&[(cb, i)], &[(1_000, B)]));
    }
    txs.push(g.tx(&[(b[0], 0)], &[(900, C)]));
    assert_eq!(g.block(q, &txs), at);
}

#[test]
fn live_from_on_disk_follows_a_disconnect() {
    let (dir, q) = new_query("shss-files");
    let mut g = Gen::default();
    let (b, at) = crossed(&q, &mut g);
    g.disconnect(&q);
    drop(q);
    let q = reopen(dir.path());
    replace(&q, &mut g, &b, at);
    assert_whole(&q, B);
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let to = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), &to).unwrap();
        }
    }
}

/// All spenders in B's two lists.
fn both_lists(q: &Query) -> Vec<Fk> {
    let (_, mut all, _) = history(q, B).expect("tracked");
    all.extend(live(q, B).unwrap().1);
    all.sort_unstable_by_key(|f| f.0);
    all
}

/// The files `end` copies, opened and with the next block: the lists and the
/// totals are the join's, and those of an index built anew on that chain.
fn whole_after(label: &str, end: fn(Query, &std::path::Path, &std::path::Path)) {
    let (dir, q) = new_query(label);
    let copy = TempDir::labeled("shss-copy").unwrap();
    let mut g = Gen::default();
    let (b, at) = crossed(&q, &mut g);
    g.disconnect(&q);
    end(q, dir.path(), copy.path());
    let q = reopen(copy.path());
    replace(&q, &mut g, &b, at);
    let (fold, join) = totals(&q);
    let lists = both_lists(&q);
    assert_eq!((&lists, &fold), (&joined_spenders_above(&q, B, 0), &join));
    round(&q);
    assert_whole(&q, B);
    q.set_sh_spend_index(false).unwrap();
    std::fs::remove_file(copy.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    q.set_sh_spend_index(true).unwrap();
    assert!(live(&q, B).is_none(), "an index built anew");
    scan(&q);
    round(&q);
    assert_eq!((both_lists(&q), totals(&q).0), (lists, fold));
}

/// The files as they are while the index is open.
#[test]
fn unflushed_files_cover_the_next_block() {
    whole_after("shss-files-open", |q, from, to| {
        copy_tree(from, to);
        drop(q);
    });
}

/// The files after [`Query::flush_for_shutdown`].
#[test]
fn flushed_files_cover_the_next_block() {
    whole_after("shss-files-flushed", |q, from, to| {
        q.flush_for_shutdown().unwrap();
        drop(q);
        copy_tree(from, to);
    });
}

/// The first disconnect after an open writes the lower applied height, then
/// the keys file.
#[test]
fn the_first_disconnect_after_an_open_writes_the_applied_height_first() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    let (dir, q) = new_query("shss-files-order");
    let mut g = Gen::default();
    let (_, at) = crossed(&q, &mut g);
    q.flush_for_shutdown().unwrap();
    drop(q);
    let q = reopen(dir.path());
    let file = |name: &str| q.store().path().join(name);
    let applied = || std::fs::read(file(SH_SPEND_APPLIED_NAME)).unwrap();
    let written = |name: &str| file(name).metadata().unwrap().modified().unwrap();
    assert_eq!(applied(), at.to_le_bytes());
    g.disconnect(&q);
    assert_eq!(applied(), (at - 1).to_le_bytes());
    assert!(written(SH_SPEND_APPLIED_NAME) < written(SH_SPEND_KEYS_NAME));
}

/// Files with the applied height and `live_from` below the tip block and its
/// spends in the history: they count once.
#[test]
fn a_block_in_both_lists_counts_once() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_APPLIED_NAME;
    let (dir, q) = new_query("shss-files-both");
    let mut g = Gen::default();
    let (b, at) = crossed(&q, &mut g);
    g.disconnect(&q);
    replace(&q, &mut g, &b, at);
    q.set_sh_spend_index(false).unwrap();
    std::fs::remove_file(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    q.set_sh_spend_index(true).unwrap();
    scan(&q);
    round(&q);
    let mut keys = keys_on_disk(&q);
    assert_eq!(history(&q, B).unwrap().0, at);
    drop(q);
    for l in keys.keys.values_mut() {
        *l = at - 1;
    }
    std::fs::write(dir.path().join(SH_SPEND_KEYS_NAME), keys.encode()).unwrap();
    std::fs::write(
        dir.path().join(SH_SPEND_APPLIED_NAME),
        (at - 1).to_le_bytes(),
    )
    .unwrap();
    let q = reopen(dir.path());
    assert_eq!(live(&q, B).unwrap().1.len(), 1, "in the live list too");
    let mut lists = both_lists(&q);
    lists.dedup();
    assert_eq!(lists, joined_spenders_above(&q, B, 0));
    let (fold, join) = totals(&q);
    assert_eq!(fold, join);
    g.disconnect(&q);
    assert_whole(&q, B);
}
