//! `create_fks_before` and `create_fks_from` against the whole list, on
//! inline, slab and extent lists, an extent with linked pages after it, and
//! the pages a deep bound reads.

use crate::scripthash::{push_chain, seal_session};
use rbitcoin_primitives::Fk;
use rbitcoin_store::scripthash::{ScriptHashRecord, ScriptHashTable};
use rbitcoin_store::scripthash_layout::ShHeadValue;
use rbitcoin_store::scripthash_pages::{
    sh_page_as_array, sh_page_extent, sh_page_next, SH_PAGE_SIZE,
};
use rbitcoin_store::StoreError;

/// A check that never ends a walk.
fn free() -> Result<(), StoreError> {
    Ok(())
}

fn tmp() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("shrange").expect("temp dir")
}

/// Checks both reads at bound `b` with `n` against `all`: each is the
/// stretch of `all` next to the bound, at least `n` long or every entry on
/// its side.
fn assert_ranges(t: &ScriptHashTable, sh: &[u8; 32], all: &[Fk], b: u64, n: usize) {
    let below: Vec<Fk> = all.iter().copied().filter(|f| f.0 < b).collect();
    let got = t.create_fks_before(sh, b, n, &free).unwrap();
    assert!(
        got.len() >= n.min(below.len()),
        "before {b} n={n}: {} of {}",
        got.len(),
        below.len()
    );
    assert_eq!(got, below[below.len() - got.len()..], "before {b} n={n}");
    let from: Vec<Fk> = all.iter().copied().filter(|f| f.0 >= b).collect();
    let got = t.create_fks_from(sh, b, n, &free).unwrap();
    assert!(
        got.len() >= n.min(from.len()),
        "from {b} n={n}: {} of {}",
        got.len(),
        from.len()
    );
    assert_eq!(got, from[..got.len()], "from {b} n={n}");
}

/// Bounds at, between and past the entries of `all`.
fn bounds(all: &[Fk]) -> Vec<u64> {
    let mut b = vec![0, 1, u64::MAX];
    let step = (all.len() / 12).max(1);
    for f in all.iter().step_by(step).chain(all.last()) {
        b.extend([f.0.saturating_sub(1), f.0, f.0 + 1]);
    }
    b
}

/// An inline and a slab list are read whole and filtered.
#[test]
fn small_lists_answer_every_bound() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    for (key, len) in [(0x61u8, 2u64), (0x62, 100)] {
        let sh = rbitcoin_store::script_hash(&[key]);
        let all: Vec<Fk> = (1..=len).map(|i| Fk(i * 3)).collect();
        let recs: Vec<_> = all
            .iter()
            .map(|f| ScriptHashRecord::from_fk(sh, *f))
            .collect();
        t.put_create_batch_append(&recs).unwrap();
        assert_eq!(t.create_fks(&sh).unwrap(), all);
        for b in bounds(&all) {
            for n in [1, 3, 1000] {
                assert_ranges(&t, &sh, &all, b, n);
            }
        }
    }
    let absent = rbitcoin_store::script_hash(&[0x63]);
    assert!(t
        .create_fks_before(&absent, u64::MAX, 5, &free)
        .unwrap()
        .is_empty());
    assert!(t.create_fks_from(&absent, 0, 5, &free).unwrap().is_empty());
}

/// Distance between two fks of a list: each takes six bytes of a page, so
/// a few hundred fill one.
const WIDE: u64 = 1 << 36;

/// An extent sealed from a pack, then grown past its last page by
/// appends that link new pages after it. Returns the list.
fn extent_with_tail(t: &ScriptHashTable, sh: [u8; 32], extent: u64, tail: u64) -> Vec<Fk> {
    let ents: Vec<Fk> = (1..=extent).map(|i| Fk(i * WIDE)).collect();
    let mut gap = sh;
    gap[1] ^= 1;
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, gap, &[Fk(1), Fk(2)]);
    seal_session(t, 0, session);
    let more: Vec<Fk> = (1..=tail).map(|i| Fk((extent + i) * WIDE)).collect();
    let recs: Vec<_> = more
        .iter()
        .map(|f| ScriptHashRecord::from_fk(sh, *f))
        .collect();
    t.put_create_batch_append(&recs).unwrap();
    [ents, more].concat()
}

/// `(base, n, last_page)` of an extent list.
fn extent_meta(t: &ScriptHashTable, sh: &[u8; 32]) -> (u64, u64, u64) {
    let ShHeadValue::Extent { last_page } = t.head_value(sh).unwrap().unwrap() else {
        panic!("not an extent");
    };
    let mut page = [0u8; SH_PAGE_SIZE];
    t.body().read_at(last_page, &mut page).unwrap();
    let (base, n) = sh_page_extent(sh_page_as_array(&page).unwrap())
        .unwrap()
        .expect("ver=2 last page");
    (base, u64::from(n), last_page)
}

/// Linked pages after the extent of an extent list, counted along the chain.
fn linked_pages(t: &ScriptHashTable, sh: &[u8; 32]) -> u64 {
    let (base, n, last_page) = extent_meta(t, sh);
    let extent = base..base + n * SH_PAGE_SIZE as u64;
    let mut linked = 0u64;
    let mut cur = base;
    let mut page = [0u8; SH_PAGE_SIZE];
    while cur != last_page {
        t.body().read_at(cur, &mut page).unwrap();
        cur = sh_page_next(sh_page_as_array(&page).unwrap()).unwrap();
        assert_ne!(cur, 0, "the chain ends before its last page");
        linked += u64::from(!extent.contains(&cur));
    }
    linked
}

/// Every bound of an extent with linked pages after it, in the extent, at
/// its end, in the linked pages and past both ends, matches the whole list.
#[test]
fn an_extent_with_linked_pages_answers_every_bound() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0x40;
    let all = extent_with_tail(&t, sh, 2_100, 700);
    assert_eq!(t.create_fks(&sh).unwrap(), all);
    let (base, n, last_page) = extent_meta(&t, &sh);
    assert!(n >= 4, "{n} extent pages");
    assert!(
        last_page != base + (n - 1) * SH_PAGE_SIZE as u64,
        "the list has linked pages after the extent"
    );
    for b in bounds(&all) {
        for n in [1, 700] {
            assert_ranges(&t, &sh, &all, b, n);
        }
    }
}

/// A bound deep in the extent reads the pages of its binary search and
/// the pages it returns, far fewer than the whole list; the newest fks
/// read the linked pages and the extent's last page.
#[test]
fn a_deep_bound_reads_a_few_pages_not_the_list() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0x50;
    let all = extent_with_tail(&t, sh, 40_000, 500);
    let pages = |f: &dyn Fn() -> Vec<Fk>| {
        let r0 = rbitcoin_store::read_count::now();
        let got = f();
        (got, rbitcoin_store::read_count::now().since(r0).pages)
    };
    let (whole, whole_pages) = pages(&|| t.create_fks(&sh).unwrap());
    assert_eq!(whole, all);
    let n_ext = extent_meta(&t, &sh).1;
    let deep = all[all.len() / 3].0;
    let (got, before_pages) = pages(&|| t.create_fks_before(&sh, deep, 25, &free).unwrap());
    assert!(got.len() >= 25);
    let (got, from_pages) = pages(&|| t.create_fks_from(&sh, deep, 25, &free).unwrap());
    assert!(got.len() >= 25);
    let (got, newest_pages) = pages(&|| t.create_fks_before(&sh, u64::MAX, 25, &free).unwrap());
    assert!(got.len() >= 25);
    let search = u64::from(u64::BITS - n_ext.leading_zeros());
    // Head, last page, last extent page, the search, and one or two pages
    // returned.
    for (what, p) in [("before", before_pages), ("from", from_pages)] {
        assert!(
            p <= search + 6,
            "{what} read {p} pages, search depth {search}"
        );
    }
    assert!(newest_pages < whole_pages / 4, "newest read {newest_pages}");
    assert!(whole_pages > 4 * (search + 6), "whole list {whole_pages}");
}

/// A list of 700 fks sealed as an extent, then grown by 4500 fks. A
/// second list in the same shard grows first and takes the page after the
/// extent, so the new pages link after it instead of growing it. Returns
/// the key and the list.
fn linked_list(t: &ScriptHashTable, tag: u8) -> ([u8; 32], Vec<Fk>) {
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = tag;
    let mut other = sh;
    other[2] ^= 0x0f;
    let mut all: Vec<Fk> = (1..=700u64).map(|i| Fk(i * WIDE)).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &all);
    push_chain(&mut session, other, &all);
    seal_session(t, 0, session);
    let more: Vec<Fk> = (701..=5_200u64).map(|i| Fk(i * WIDE)).collect();
    for (key, n) in [(other, 700), (sh, more.len())] {
        let recs: Vec<_> = more[..n]
            .iter()
            .map(|f| ScriptHashRecord::from_fk(key, *f))
            .collect();
        t.put_create_batch_append(&recs).unwrap();
    }
    all.extend(more);
    assert_eq!(t.create_fks(&sh).unwrap(), all);
    (sh, all)
}

/// The newest fks of a list come from its last page alone, and a read of
/// more of them keeps only the newest linked pages it needs: what it
/// returns depends on the count asked for, not on how long the list grew
/// by appends. The oldest-first read from the last page's fks reads that
/// page alone too. A walk over the linked pages runs its caller's check on
/// each, and ends with its error.
#[test]
fn the_newest_fks_of_a_grown_list_are_a_few_pages() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, all) = linked_list(&t, 0x71);
    let linked = linked_pages(&t, &sh);
    assert!(linked > 5, "{linked}");
    let pages = |f: &dyn Fn() -> Vec<Fk>| {
        let r0 = rbitcoin_store::read_count::now();
        let got = f();
        (got, rbitcoin_store::read_count::now().since(r0).pages)
    };
    let (newest, read) = pages(&|| t.create_fks_before(&sh, u64::MAX, 25, &free).unwrap());
    assert!(newest.len() >= 25);
    assert_eq!(newest[..], all[all.len() - newest.len()..]);
    // Head, last page, last extent page.
    assert!(read <= 6, "newest read {read} pages");
    let lo = all[all.len() - 10].0;
    let (last, read) = pages(&|| t.create_fks_from(&sh, lo, 25, &free).unwrap());
    assert_eq!(last[..], all[all.len() - 10..]);
    assert!(read <= 6, "the last ten read {read} pages");

    let n = 1_000;
    let got = t.create_fks_before(&sh, u64::MAX, n, &free).unwrap();
    assert!(got.len() >= n && got.len() < 3 * n, "{}", got.len());
    assert_eq!(got[..], all[all.len() - got.len()..]);

    let mid = all[all.len() * 3 / 4].0;
    let left = std::cell::Cell::new(u64::MAX);
    let check = || match left.get() {
        0 => Err(StoreError::Cancelled("test")),
        n => {
            left.set(n - 1);
            Ok(())
        }
    };
    type Read<'a> = &'a dyn Fn() -> Result<Vec<Fk>, StoreError>;
    let reads: [Read; 2] = [&|| t.create_fks_before(&sh, mid, 25, &check), &|| {
        t.create_fks_from(&sh, mid, 25, &check)
    }];
    let pages = |read: Read| {
        let r0 = rbitcoin_store::read_count::now();
        let got = read();
        (got, rbitcoin_store::read_count::now().since(r0).pages)
    };
    for read in reads {
        left.set(u64::MAX);
        let (whole, walked) = pages(read);
        assert!(whole.unwrap().len() >= 25);
        assert!(u64::MAX - left.get() > linked / 3, "checked per page");
        left.set(1);
        let (cut, few) = pages(read);
        assert!(matches!(cut, Err(StoreError::Cancelled(_))), "{cut:?}");
        assert!(few + linked / 4 < walked, "{few} of {walked} pages");
    }
}

/// A read of many fks takes many pages of an extent. The caller's check runs
/// before each, and its error ends the read there, in both directions.
#[test]
fn a_walk_over_an_extent_ends_with_its_callers_check() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = [0x73u8; 32];
    let all = extent_with_tail(&t, sh, 20_000, 1);
    let n = extent_meta(&t, &sh).1;
    assert!(n > 20, "{n}");
    let left = std::cell::Cell::new(3u32);
    let check = || match left.get() {
        0 => Err(StoreError::Cancelled("test")),
        n => {
            left.set(n - 1);
            Ok(())
        }
    };
    for up in [false, true] {
        left.set(3);
        let r0 = rbitcoin_store::read_count::now();
        let cut = if up {
            t.create_fks_from(&sh, all[1].0, all.len(), &check)
        } else {
            t.create_fks_before(&sh, all[all.len() - 2].0, all.len(), &check)
        };
        let pages = rbitcoin_store::read_count::now().since(r0).pages;
        assert!(
            matches!(cut, Err(StoreError::Cancelled(_))),
            "{pages} pages"
        );
        assert!(pages < n / 2, "{pages} of {n} pages");
    }
}
