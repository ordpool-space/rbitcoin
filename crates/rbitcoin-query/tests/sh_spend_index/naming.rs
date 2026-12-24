//! Naming the keys the scan lists by their head word: the scripts of a
//! key's first create that the scripthash table reads from that word. A
//! key that moved in the overflow layers before it was named is named
//! after the layers are read again; anything else that does not name is an
//! error that stops the scan.

use super::*;
use rbitcoin_query::sh_spend_index::ShSpendScan;
use rbitcoin_store::file::RawWrites as _;
use rbitcoin_store::scripthash::{HeadWordAt, ScriptHashRecord};
use rbitcoin_store::scripthash_layout::head_key_from_full;
use rbitcoin_store::sh_census::{
    sh_census_main_resumable, sh_census_overflow_paced, LargeKey, ShCensusCheckpoints,
};
use rbitcoin_store::ShHeadValue;

const X: &[u8] = &[0x57];
const Y: &[u8] = &[0x58];

/// The scan with `between` run once between the census and the naming of
/// the keys it found.
fn scan_with(q: &Query, between: &mut dyn FnMut()) -> ShSpendScan {
    try_scan(q, between).unwrap().expect("scan ran")
}

fn try_scan(
    q: &Query,
    between: &mut dyn FnMut(),
) -> Result<Option<ShSpendScan>, rbitcoin_query::QueryError> {
    let stop = AtomicBool::new(false);
    q.sh_spend_activate_with(ShSpendBackfillThrottle::default(), &stop, between)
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

/// Append `n` creates to the list of `sh` in the table alone, after `from`
/// earlier ones. Their fks lie so far apart that a few hundred fill a page;
/// no transaction stands behind them.
fn append_far(q: &Query, sh: &[u8; 32], from: u64, n: u64) {
    let recs: Vec<_> = (from + 1..=from + n)
        .map(|i| ScriptHashRecord::from_fk(*sh, Fk(i << 36)))
        .collect();
    q.store.scripthash.put_create_batch_append(&recs).unwrap();
}

/// A's list, one paying transaction and [`append_far`] creates after it:
/// an extent. Returns its head word.
fn a_with_an_extent(g: &mut Gen, q: &Query) -> Option<ShHeadValue> {
    g.pay_each(q, A, 1);
    append_far(q, &script_hash(A), 0, 1000);
    let head = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    assert!(matches!(head, Some(ShHeadValue::Extent { .. })), "{head:?}");
    head
}

/// Append to A's list until its extent has a new last page.
fn grow_a_page(q: &Query, before: &Option<ShHeadValue>) {
    let sh = script_hash(A);
    let mut from = 1000;
    while q.store.scripthash.head_value(&sh).unwrap() == *before {
        append_far(q, &sh, from, 300);
        from += 300;
    }
}

/// The key the census lists for `sh`: the one at `sh`'s head word.
fn listed_key(q: &Query, sh: &[u8; 32]) -> LargeKey {
    q.store.scripthash.flush().unwrap();
    let dir = q.store.path();
    let mut keys: Vec<LargeKey> = Vec::new();
    let mut take = |_: &_, found| {
        keys.extend::<Vec<LargeKey>>(found);
        Ok(true)
    };
    let mut cp = ShCensusCheckpoints {
        from: None,
        every_slots: 1 << 20,
        at: &mut take,
    };
    sh_census_main_resumable(dir, T, &mut cp, &mut |_| {}, &mut |_| true).unwrap();
    keys.extend(
        sh_census_overflow_paced(dir, T, &mut |_| {}, &mut |_| true)
            .unwrap()
            .large_keys,
    );
    let at = q.store.scripthash.head_word_at(sh).unwrap();
    keys.into_iter()
        .find(|k| match &at {
            Some(HeadWordAt::Keyed) => k.word_key() == &head_key_from_full(sh)[..],
            Some(HeadWordAt::Slot { val, off }) => {
                k.word_key().is_empty() && k.word() == (val.as_path(), *off)
            }
            None => false,
        })
        .expect("listed")
}

/// The slab of `script`: its body, offset, and bytes.
fn slab<'q>(q: &'q Query, script: &[u8]) -> (&'q rbitcoin_store::file::TableFile, u64, Vec<u8>) {
    let sh = script_hash(script);
    let t = &q.store.scripthash;
    let Some(ShHeadValue::Slab { class, off, .. }) = t.head_value(&sh).unwrap() else {
        panic!("a slab key");
    };
    let body = t.body_for(&sh, t.key_home(&sh).unwrap());
    let mut saved = vec![0u8; rbitcoin_store::scripthash_layout::slab_bytes(class) as usize];
    body.read_at(off, &mut saved).unwrap();
    (body, off, saved)
}

/// A key whose slab list grows into a larger class between the census and
/// its naming is named from the slab its head word names now.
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
    assert_eq!(scan.listed, 2);
    assert!(live(&q, A).is_some(), "A tracked");
}

/// A key whose slab list grows into a larger class and whose head word a
/// seal then moves to another overflow layer, both between the census and
/// its naming: the word at the census's place no longer names the key, so
/// the overflow layers are read again, and the key is named and listed
/// from that census. D, whose word the seal moved too and which no block
/// pays in between, is tracked by the scan alone.
#[test]
fn a_slab_moved_and_sealed_before_naming_is_named_after_the_overflow_is_read_again() {
    let (_dir, q) = new_query("shsn-slab");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    g.pay_each(&q, D, 30);
    q.set_sh_spend_index(true).unwrap();
    let before = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    let scan = scan_with(&q, &mut || {
        g.pay_each(&q, A, 5);
        q.store.scripthash.seal_ingest().unwrap();
    });
    let after = q.store.scripthash.head_value(&script_hash(A)).unwrap();
    assert_ne!(before, after, "A's list moved");
    assert_eq!(scan.listed, 3, "A, C and D, from the second census");
    assert!(live(&q, A).is_some(), "A tracked");
    assert!(
        live(&q, D).is_some(),
        "D, whose word the seal moved, tracked by the scan"
    );
    assert!(q.sh_spend_status().unwrap().scan_done);
}

/// A key whose extent gets a new page between the census and its naming
/// is named from the last page its head word names now.
#[test]
fn an_extent_grown_by_a_page_before_naming_is_named_from_its_new_page() {
    let (_dir, q) = new_query("shsn-extent-named");
    let mut g = Gen::default();
    g.first(&q);
    let before = a_with_an_extent(&mut g, &q);
    q.set_sh_spend_index(true).unwrap();
    let scan = scan_with(&q, &mut || grow_a_page(&q, &before));
    assert_eq!(scan.listed, 1);
    assert!(live(&q, A).is_some(), "A tracked");
}

/// A key whose extent gets a new page and whose head word a seal then
/// moves, both between the census and its naming: the overflow layers are
/// read again and the key is named there, as is D, whose word the seal
/// moved too.
#[test]
fn an_extent_grown_by_a_page_and_sealed_before_naming_is_named_after_the_overflow_is_read_again() {
    let (_dir, q) = new_query("shsn-extent");
    let mut g = Gen::default();
    g.first(&q);
    let before = a_with_an_extent(&mut g, &q);
    g.pay_each(&q, D, 30);
    q.set_sh_spend_index(true).unwrap();
    let scan = scan_with(&q, &mut || {
        grow_a_page(&q, &before);
        q.store.scripthash.seal_ingest().unwrap();
    });
    assert_eq!(scan.listed, 3, "A, C and D, from the second census");
    assert!(live(&q, A).is_some(), "A tracked");
    assert!(
        live(&q, D).is_some(),
        "D, whose word the seal moved, tracked by the scan"
    );
    assert!(q.sh_spend_status().unwrap().scan_done);
}

/// A main-shard key whose list does not read when it is named (here its
/// slab is zeroed between the census and the naming) stops the scan with
/// an error: the scan does not end, and nothing of that checkpoint is
/// tracked. Once the list reads, the next scan names and tracks it.
#[test]
fn a_main_shard_list_that_does_not_read_stops_the_scan() {
    let (_dir, q) = super::scan_resume::sealed_store("shsn-main-unread");
    let script: &[u8] = &[0x60, 3];
    let (body, off, saved) = slab(&q, script);
    let err = try_scan(&q, &mut || {
        body.write_at(off, &vec![0u8; saved.len()]).unwrap();
    })
    .unwrap_err();
    body.write_at(off, &saved).unwrap();
    assert!(err.to_string().contains("list does not read"), "{err}");
    assert!(live(&q, script).is_none());
    assert!(!q.sh_spend_status().unwrap().scan_done);

    let scan = scan_with(&q, &mut || {});
    assert!(scan.added >= 1);
    assert!(live(&q, script).is_some(), "tracked once its list reads");
    assert!(q.sh_spend_status().unwrap().scan_done);
}

/// A main-shard key whose creates a disconnect takes out between the census
/// and its naming is no longer large: the scan passes it and ends.
#[test]
fn a_main_shard_key_emptied_before_naming_is_passed() {
    let (_dir, q) = new_query("shsn-main-emptied");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    g.pay_each(&q, X, 30);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    assert!(listed_key(&q, &script_hash(X)).word_key().is_empty());
    q.set_sh_spend_index(true).unwrap();
    scan_with(&q, &mut || g.disconnect(&q));
    assert!(creates(&q, X).is_empty());
    assert!(live(&q, X).is_none());
    assert!(live(&q, A).is_some());
    assert!(q.sh_spend_status().unwrap().scan_done);
}

/// An overflow key whose list does not read under the word the census
/// read (its slab zeroed between the census and the naming) is an error:
/// the word did not move, so reading the layers again would find the same.
#[test]
fn an_overflow_list_that_does_not_read_under_its_word_is_an_error() {
    let (_dir, q) = new_query("shsn-ovf-unread");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let (body, off, saved) = slab(&q, A);
    let err = try_scan(&q, &mut || {
        body.write_at(off, &vec![0u8; saved.len()]).unwrap();
    })
    .unwrap_err();
    body.write_at(off, &saved).unwrap();
    assert!(err.to_string().contains("list does not read"), "{err}");
    assert!(!q.sh_spend_status().unwrap().scan_done);
}

/// A list that does not read while its writer, under the appender lock, is
/// slower than the tries is not broken: the last try waits for the writer.
#[test]
fn a_list_in_the_middle_of_a_slow_write_is_named_after_it() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let (_dir, q) = new_query("shsn-slow-write");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    let sh = script_hash(A);
    let key = listed_key(&q, &sh);
    let (body, off, saved) = slab(&q, A);
    let reads = AtomicU32::new(0);
    let named = std::thread::scope(|s| {
        let writer = q.sh.appender.lock().unwrap();
        body.write_at(off, &vec![0u8; saved.len()]).unwrap();
        let naming = s.spawn(|| {
            q.sh_name_large_key_with(&key, &mut || {
                reads.fetch_add(1, Ordering::SeqCst);
            })
        });
        while reads.load(Ordering::SeqCst) < 2 {
            std::thread::yield_now();
        }
        // Longer than the wait before the last try.
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert!(!naming.is_finished(), "waits for the writer");
        assert_eq!(reads.load(Ordering::SeqCst), 2, "no read under the writer");
        body.write_at(off, &saved).unwrap();
        drop(writer);
        naming.join().unwrap()
    });
    assert_eq!(named.unwrap(), Some(vec![sh]));
}

/// A listed key whose first create has no transaction body (a list that
/// names creates the store does not hold) is an error.
#[test]
fn a_create_without_a_body_is_an_error() {
    let (_dir, q) = new_query("shsn-no-body");
    let mut g = Gen::default();
    g.first(&q);
    let sh = [0x5a; 32];
    let recs: Vec<_> = (0..30u64)
        .map(|i| ScriptHashRecord::from_fk(sh, Fk(1_000_000 + i)))
        .collect();
    q.store.scripthash.put_create_batch_append(&recs).unwrap();
    let key = listed_key(&q, &sh);
    let err = q.sh_name_large_key(&key).unwrap_err();
    assert!(err.to_string().contains("has no body"), "{err}");
}

/// A key in an ingest record whose first create pays no script with the
/// key's word is an error: the record still holds the key, so its list
/// is the key's and nothing moved.
#[test]
fn a_create_without_the_key_is_an_error() {
    let (_dir, q) = new_query("shsn-no-key");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    let x = script_hash(X);
    let recs: Vec<_> = creates(&q, A)
        .into_iter()
        .map(|fk| ScriptHashRecord::from_fk(x, fk))
        .collect();
    q.store.scripthash.put_create_batch_append(&recs).unwrap();
    let key = listed_key(&q, &x);
    let err = q.sh_name_large_key(&key).unwrap_err();
    assert!(err.to_string().contains("has its head word"), "{err}");
}

fn creates(q: &Query, script: &[u8]) -> Vec<Fk> {
    q.store.scripthash.create_fks(&script_hash(script)).unwrap()
}

/// Two scripts paid by the same transactions are two keys, each named
/// with its own script alone: equal lists and a list that starts another
/// name nothing more than the key's own word.
#[test]
fn scripts_paid_together_are_each_named_by_their_own_key() {
    let (_dir, q) = new_query("shsn-together");
    let mut g = Gen::default();
    g.first(&q);
    pay_together(&mut g, &q, &[X, Y], 30);
    let (x, y) = (script_hash(X), script_hash(Y));
    assert_eq!(creates(&q, X), creates(&q, Y));
    assert_eq!(
        q.sh_name_large_key(&listed_key(&q, &x)).unwrap(),
        Some(vec![x])
    );
    assert_eq!(
        q.sh_name_large_key(&listed_key(&q, &y)).unwrap(),
        Some(vec![y])
    );

    g.pay_each(&q, X, 5);
    assert_ne!(creates(&q, X), creates(&q, Y));
    assert_eq!(
        q.sh_name_large_key(&listed_key(&q, &x)).unwrap(),
        Some(vec![x])
    );
    assert_eq!(
        q.sh_name_large_key(&listed_key(&q, &y)).unwrap(),
        Some(vec![y])
    );
}

/// The scan tracks both scripts paid together; no key names more than
/// its own script.
#[test]
fn the_scan_tracks_every_script_paid_together() {
    let (_dir, q) = new_query("shsn-scan-shared");
    let mut g = Gen::default();
    g.first(&q);
    pay_together(&mut g, &q, &[X, Y], 30);
    q.set_sh_spend_index(true).unwrap();
    let scan = scan_with(&q, &mut || {});
    assert_eq!((scan.listed, scan.shared_lists), (2, 0), "X and Y");
    assert!(live(&q, X).is_some());
    assert!(live(&q, Y).is_some());
}

/// A list that moves between the read of its word and the read of the
/// list, its old slab then empty or holding another key's list, is named
/// from where the word names it after that.
#[test]
fn a_list_that_moves_while_it_is_read_is_named_from_its_new_place() {
    for reused in [false, true] {
        let (_dir, q) = new_query("shsn-moves");
        let mut g = Gen::default();
        g.first(&q);
        g.pay_each(&q, A, 30);
        pay_together(&mut g, &q, &[X], 30);
        let sh = script_hash(A);
        let key = listed_key(&q, &sh);
        let (_, off, old) = slab(&q, A);
        let other = if reused {
            slab(&q, X).2
        } else {
            vec![0u8; old.len()]
        };
        assert_eq!(other.len(), old.len(), "one slab class");
        let mut reads = 0;
        let named = q.sh_name_large_key_with(&key, &mut || {
            reads += 1;
            if reads == 1 {
                while slab(&q, A).1 == off {
                    g.pay_each(&q, A, 5);
                }
                slab(&q, A).0.write_at(off, &other).unwrap();
            }
        });
        assert_eq!(named.unwrap(), Some(vec![sh]), "reused {reused}");
        assert_eq!(reads, 2, "the word was read again");
    }
}
