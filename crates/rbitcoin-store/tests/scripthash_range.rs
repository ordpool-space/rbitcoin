//! `create_fks_before` and `create_fks_from` against the whole list, on
//! inline, slab and extent lists, an extent with linked pages after it, and
//! the pages a deep bound reads, and a list's layout.

use crate::scripthash::{push_chain, seal_session};
use rbitcoin_primitives::Fk;
use rbitcoin_store::scripthash::{ScriptHashRecord, ScriptHashTable};
use rbitcoin_store::scripthash_layout::ShHeadValue;
use rbitcoin_store::scripthash_pages::{
    sh_page_as_array, sh_page_entries, sh_page_extent, sh_page_next, SH_PAGE_SIZE,
};
use rbitcoin_store::scripthash_range::{ShPageHint, SH_HINT_OVF_BODY};

fn tmp() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("shrange").expect("temp dir")
}

/// Checks both reads at bound `b` with `n` against `all`: each is the
/// stretch of `all` next to the bound, at least `n` long or every entry on
/// its side.
fn assert_ranges(t: &ScriptHashTable, sh: &[u8; 32], all: &[Fk], b: u64, n: usize) {
    let below: Vec<Fk> = all.iter().copied().filter(|f| f.0 < b).collect();
    let got = t.create_fks_before(sh, b, n).unwrap();
    assert!(
        got.len() >= n.min(below.len()),
        "before {b} n={n}: {} of {}",
        got.len(),
        below.len()
    );
    assert_eq!(got, below[below.len() - got.len()..], "before {b} n={n}");
    let from: Vec<Fk> = all.iter().copied().filter(|f| f.0 >= b).collect();
    let got = t.create_fks_from(sh, b, n).unwrap();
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
    let step = (all.len() / 40).max(1);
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
        .create_fks_before(&absent, u64::MAX, 5)
        .unwrap()
        .is_empty());
    assert!(t.create_fks_from(&absent, 0, 5).unwrap().is_empty());
}

/// An extent sealed from a pack, then grown past its last page by
/// appends that link new pages after it. Returns the list.
fn extent_with_tail(t: &ScriptHashTable, sh: [u8; 32], extent: u64, tail: u64) -> Vec<Fk> {
    let ents: Vec<Fk> = (1..=extent).map(|i| Fk(i * 3)).collect();
    let mut gap = sh;
    gap[1] ^= 1;
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &ents);
    push_chain(&mut session, gap, &[Fk(1), Fk(2)]);
    seal_session(t, 0, session);
    let more: Vec<_> = (extent + 1..=extent + tail)
        .map(|i| ScriptHashRecord::from_fk(sh, Fk(i * 3)))
        .collect();
    t.put_create_batch_append(&more).unwrap();
    (1..=extent + tail).map(|i| Fk(i * 3)).collect()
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

/// Every bound of an extent with linked pages after it, in the extent, at
/// its end, in the linked pages and past both ends, matches the whole list.
#[test]
fn an_extent_with_linked_pages_answers_every_bound() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0x40;
    let all = extent_with_tail(&t, sh, 40_000, 12_000);
    assert_eq!(t.create_fks(&sh).unwrap(), all);
    let (base, n, last_page) = extent_meta(&t, &sh);
    assert!(n >= 8, "{n} extent pages");
    assert!(
        last_page != base + (n - 1) * SH_PAGE_SIZE as u64,
        "the list has linked pages after the extent"
    );
    for b in bounds(&all) {
        for n in [1, 700, 5000, 100_000] {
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
    let all = extent_with_tail(&t, sh, 200_000, 3_000);
    let pages = |f: &dyn Fn() -> Vec<Fk>| {
        let r0 = rbitcoin_store::read_count::now();
        let got = f();
        (got, rbitcoin_store::read_count::now().since(r0).pages)
    };
    let (whole, whole_pages) = pages(&|| t.create_fks(&sh).unwrap());
    assert_eq!(whole, all);
    let n_ext = extent_meta(&t, &sh).1;
    let deep = all[all.len() / 3].0;
    let (got, before_pages) = pages(&|| t.create_fks_before(&sh, deep, 25).unwrap());
    assert!(got.len() >= 25);
    let (got, from_pages) = pages(&|| t.create_fks_from(&sh, deep, 25).unwrap());
    assert!(got.len() >= 25);
    let (got, newest_pages) = pages(&|| t.create_fks_before(&sh, u64::MAX, 25).unwrap());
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

/// A list of 20000 fks sealed as an extent, then grown by 200000 fks
/// appended in turns with a second list in the same shard, so its new
/// pages link after the extent instead of growing it. Returns the key
/// and the list.
fn linked_list(t: &ScriptHashTable, tag: u8) -> ([u8; 32], Vec<Fk>) {
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = tag;
    let mut other = sh;
    other[2] ^= 0x0f;
    let mut all: Vec<Fk> = (1..=20_000u64).map(|i| Fk(i * 3)).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &all);
    push_chain(&mut session, other, &all);
    seal_session(t, 0, session);
    for k in 0..100u64 {
        for (key, list) in [(sh, true), (other, false)] {
            let recs: Vec<_> = (0..2_000u64)
                .map(|i| Fk(100_000 + (k * 2_000 + i) * 3))
                .inspect(|f| {
                    if list {
                        all.push(*f);
                    }
                })
                .map(|f| ScriptHashRecord::from_fk(key, f))
                .collect();
            t.put_create_batch_append(&recs).unwrap();
        }
    }
    assert_eq!(t.create_fks(&sh).unwrap(), all);
    (sh, all)
}

/// A page hint in the linked pages starts a read at its page: the same fks
/// as the read from the list's start, in a few pages wherever the page
/// lies, where the read from the start walks the linked pages before it.
/// A hint walked on from an earlier one is the one found afresh, and names
/// an interior page wholly below its bound. A hint from another extent
/// base, whose page no longer holds its first fk, last fk and count, or
/// above the bound does not apply.
#[test]
fn a_page_hint_starts_a_read_at_its_page() {
    use rbitcoin_store::scripthash_range::ShPageHint;
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, all) = linked_list(&t, 0x60);
    let (base, n_ext, last_page) = extent_meta(&t, &sh);
    assert!(
        last_page != base + (n_ext - 1) * SH_PAGE_SIZE as u64,
        "the list has linked pages after the extent"
    );
    let pages = |f: &dyn Fn() -> Vec<Fk>| {
        let r0 = rbitcoin_store::read_count::now();
        let got = f();
        (got, rbitcoin_store::read_count::now().since(r0).pages)
    };
    let mut earlier: Option<ShPageHint> = None;
    for pct in [5usize, 50, 90, 99] {
        let p = all[all.len() * pct / 100].0;
        let h = t.page_hint(&sh, p, None).unwrap().expect("hint");
        assert!(h.last_fk < p, "{pct}%: {h:?}");
        assert_eq!(
            ShPageHint::decode(&{
                let mut b = Vec::new();
                h.encode(&mut b);
                b
            }),
            Some(h)
        );
        if let Some(e) = earlier {
            assert_eq!(t.page_hint(&sh, p, Some(e)).unwrap(), Some(h), "{pct}%");
        }
        earlier = Some(h);
        let from: Vec<Fk> = all.iter().copied().filter(|f| f.0 >= p).take(25).collect();
        let (got, hinted) = pages(&|| t.create_fks_from_hint(&sh, p, 25, &h).unwrap().unwrap());
        assert_eq!(got[..25], from[..], "{pct}%");
        let (_, plain) = pages(&|| t.create_fks_from(&sh, p, 25).unwrap());
        assert!(hinted <= 7, "{pct}%: hinted read {hinted} pages");
        if pct >= 50 {
            assert!(plain > 4 * hinted, "{pct}%: plain {plain}, hinted {hinted}");
        }
        let below: Vec<Fk> = all
            .iter()
            .copied()
            .filter(|f| f.0 >= h.first_fk && f.0 <= p)
            .collect();
        let want = &below[below.len().saturating_sub(25)..];
        let (got, between) = pages(&|| {
            t.create_fks_between_hint(&sh, p + 1, 25, &h)
                .unwrap()
                .unwrap()
        });
        assert_eq!(got, want, "{pct}%");
        assert!(between <= 7, "{pct}%: between read {between} pages");
    }
    let h = earlier.expect("hint");
    let lo = all.last().unwrap().0;
    let moved = ShPageHint {
        extent_base: h.extent_base + SH_PAGE_SIZE as u64,
        ..h
    };
    let shifted = ShPageHint {
        first_fk: h.first_fk + 3,
        ..h
    };
    let longer = ShPageHint {
        last_fk: h.last_fk + 3,
        ..h
    };
    let fewer = ShPageHint {
        n_fks: h.n_fks - 1,
        ..h
    };
    for bad in [moved, shifted, longer, fewer, ShPageHint::default()] {
        assert_eq!(
            t.create_fks_from_hint(&sh, lo, 5, &bad).unwrap(),
            None,
            "{bad:?}"
        );
        assert_eq!(
            t.create_fks_between_hint(&sh, lo, 5, &bad).unwrap(),
            None,
            "{bad:?}"
        );
    }
    assert_eq!(
        t.create_fks_from_hint(&sh, h.first_fk - 1, 5, &h).unwrap(),
        None
    );
    assert_eq!(
        t.create_fks_between_hint(&sh, h.first_fk, 5, &h).unwrap(),
        None
    );
    assert_eq!(
        t.page_hint(&sh, 0, None).unwrap(),
        None,
        "no fk at or below 0"
    );
}

/// Reads from a list of hints, one about every 5 % of a list in linked
/// pages, give what the plain reads give, for small and for large `n` and
/// every bound; a small read takes the pages from the hint below its bound to
/// the bound (a 5 % spacing here), wherever the bound lies, in both orders,
/// where the plain read walks the linked pages before it.
#[test]
fn reads_from_hints_match_the_plain_reads_in_a_few_pages() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, all) = linked_list(&t, 0x70);
    let mut hints = Vec::new();
    for pct in (5..100).step_by(5) {
        let at = all[all.len() * pct / 100].0;
        let h = t
            .page_hint(&sh, at, hints.last().copied())
            .unwrap()
            .expect("hint");
        if hints.last() != Some(&h) {
            hints.push(h);
        }
    }
    assert!(hints.len() >= 15, "{} hints", hints.len());
    let pages = |f: &dyn Fn() -> Vec<Fk>| {
        let r0 = rbitcoin_store::read_count::now();
        let got = f();
        (got, rbitcoin_store::read_count::now().since(r0).pages)
    };
    for b in bounds(&all) {
        for n in [1, 25, 5_000] {
            assert_eq!(
                t.create_fks_from_hints(&sh, b, n, &hints).unwrap(),
                t.create_fks_from(&sh, b, n).unwrap(),
                "from {b} n={n}"
            );
            let before = t.create_fks_before_hints(&sh, b, n, &hints).unwrap();
            let below: Vec<Fk> = all.iter().copied().filter(|f| f.0 < b).collect();
            assert!(before.len() >= n.min(below.len()), "before {b} n={n}");
            assert_eq!(
                before,
                below[below.len() - before.len()..],
                "before {b} n={n}"
            );
        }
    }
    let r0 = rbitcoin_store::scripthash_range::hinted_reads();
    for pct in [10usize, 50, 90, 99] {
        let b = all[all.len() * pct / 100].0;
        let (_, from) = pages(&|| t.create_fks_from_hints(&sh, b, 25, &hints).unwrap());
        let (_, before) = pages(&|| t.create_fks_before_hints(&sh, b, 25, &hints).unwrap());
        let (_, plain) = pages(&|| t.create_fks_before(&sh, b, 25).unwrap());
        assert!(
            from <= 10 && before <= 10,
            "{pct}%: from {from}, before {before} pages"
        );
        if pct >= 50 {
            assert!(plain > 3 * before, "{pct}%: plain {plain}, hinted {before}");
        }
    }
    let r1 = rbitcoin_store::scripthash_range::hinted_reads();
    assert_eq!((r1.0 - r0.0, r1.1 - r0.1), (4, 4));
}

/// A list's layout: an absent key, an inline and a slab list, a sealed
/// extent alone, and an extent with linked pages after it, by its extent
/// pages and its linked pages with their fks; a walk bound stops counting
/// the linked pages and says so.
#[test]
fn list_pages_counts_extent_and_linked_pages() {
    use rbitcoin_store::scripthash_range::{ShListKind, ShListPages};
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, _) = linked_list(&t, 0x80);
    let (base, n_ext, last_page) = extent_meta(&t, &sh);
    // The linked pages: the chain from its first page to its last, outside
    // the extent.
    let extent = base..base + n_ext * SH_PAGE_SIZE as u64;
    let (mut linked, mut linked_fks) = (0u64, 0u64);
    let mut cur = base;
    let mut page = [0u8; SH_PAGE_SIZE];
    for _ in 0..1_000_000 {
        t.body().read_at(cur, &mut page).unwrap();
        let p = sh_page_as_array(&page).unwrap();
        if !extent.contains(&cur) {
            linked += 1;
            linked_fks += sh_page_entries(p).unwrap().len() as u64;
        }
        if cur == last_page {
            break;
        }
        cur = sh_page_next(p).unwrap();
    }
    assert_eq!(cur, last_page);
    assert!(linked > 20, "{linked} linked pages");
    let got = t.list_pages(&sh, u64::MAX).unwrap();
    assert_eq!(
        got,
        ShListPages {
            kind: ShListKind::Extent,
            ovf: false,
            extent_pages: n_ext,
            tail_pages: linked,
            tail_fks: linked_fks,
            tail_complete: true,
        }
    );
    let cut = t.list_pages(&sh, 5).unwrap();
    assert_eq!(
        (cut.extent_pages, cut.tail_pages, cut.tail_complete),
        (n_ext, 5, false)
    );
    assert!(cut.tail_fks < linked_fks && cut.tail_fks > 0, "{cut:?}");
    let exact = t.list_pages(&sh, linked).unwrap();
    assert_eq!(exact, got);

    let dir2 = tmp();
    let t2 = ScriptHashTable::create_tiny(&dir2).unwrap();
    let mut sealed = [0u8; 32];
    sealed[0] = 0x21;
    sealed[1] = 0x81;
    extent_with_tail(&t2, sealed, 40_000, 0);
    assert_eq!(
        t2.list_pages(&sealed, u64::MAX).unwrap(),
        ShListPages {
            kind: ShListKind::Extent,
            ovf: false,
            extent_pages: extent_meta(&t2, &sealed).1,
            tail_pages: 0,
            tail_fks: 0,
            tail_complete: true,
        }
    );

    for (key, len, kind) in [
        (0x61u8, 1u64, ShListKind::Inline),
        (0x62, 100, ShListKind::Slab),
    ] {
        let sh = rbitcoin_store::script_hash(&[key]);
        let recs: Vec<_> = (1..=len)
            .map(|i| ScriptHashRecord::from_fk(sh, Fk(i * 3)))
            .collect();
        t.put_create_batch_append(&recs).unwrap();
        assert_eq!(
            t.list_pages(&sh, u64::MAX).unwrap(),
            ShListPages {
                kind,
                ovf: true,
                tail_complete: true,
                ..ShListPages::default()
            }
        );
    }
    assert_eq!(
        t.list_pages(&rbitcoin_store::script_hash(&[0x63]), u64::MAX)
            .unwrap(),
        ShListPages::default()
    );
}

/// Hints taken before an unlink of a list's suffix, which frees the pages
/// they name, and before another list takes the freed pages: every read
/// from them gives what the plain read gives, never fails on a freed page
/// and never walks into the other list.
#[test]
fn hints_of_freed_pages_fall_back_to_the_plain_read() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, all) = linked_list(&t, 0x74);
    let mut hints = Vec::new();
    for pct in (5..100).step_by(5) {
        let at = all[all.len() * pct / 100].0;
        let h = t
            .page_hint(&sh, at, hints.last().copied())
            .unwrap()
            .expect("hint");
        if hints.last() != Some(&h) {
            hints.push(h);
        }
    }
    let cut = all.len() * 55 / 100;
    let gone: Vec<Fk> = all[cut..].to_vec();
    assert!(t.unlink_creates(&sh, &gone).unwrap());
    let kept = &all[..cut];
    assert_eq!(t.create_fks(&sh).unwrap(), kept);
    let check = |t: &ScriptHashTable, sh: &[u8; 32], hints: &[_], label: &str| {
        for b in bounds(&all) {
            for n in [1, 25, 5_000] {
                assert_eq!(
                    t.create_fks_from_hints(sh, b, n, hints).unwrap(),
                    t.create_fks_from(sh, b, n).unwrap(),
                    "{label}: from {b} n={n}"
                );
                assert_eq!(
                    t.create_fks_before_hints(sh, b, n, hints).unwrap(),
                    t.create_fks_before(sh, b, n).unwrap(),
                    "{label}: before {b} n={n}"
                );
            }
        }
    };
    check(&t, &sh, &hints, "freed");
    let mut taker = sh;
    taker[3] ^= 0x5a;
    for chunk in gone.chunks(2_000) {
        let recs: Vec<_> = chunk
            .iter()
            .map(|f| ScriptHashRecord::from_fk(taker, *f))
            .collect();
        t.put_create_batch_append(&recs).unwrap();
    }
    assert_eq!(t.create_fks(&taker).unwrap(), gone);
    check(&t, &sh, &hints, "taken");
}

/// The free count of `sh`'s body.
fn free_seq(t: &ScriptHashTable, sh: &[u8; 32]) -> u64 {
    let home = t.key_home(sh).unwrap();
    t.alloc_for(sh, home).lock().unwrap().free_seq
}

/// Reads from just above `hint`'s page that went through the hinted path.
fn hinted_from(t: &ScriptHashTable, sh: &[u8; 32], hint: &ShPageHint) -> u64 {
    let (before, _) = rbitcoin_store::scripthash_range::hinted_reads();
    let lo = hint.last_fk + 1;
    assert_eq!(
        t.create_fks_from_hints(sh, lo, 25, &[*hint]).unwrap(),
        t.create_fks_from(sh, lo, 25).unwrap()
    );
    rbitcoin_store::scripthash_range::hinted_reads().0 - before
}

/// The free count is in the body's alloc header: an unlink, the writer of
/// every freeing path above the store (a history list emptied, a live
/// list cleared, a disconnected block's creates and spends), moves it, and
/// a reopen reads it back. A hint taken after the unlink starts a read
/// after the reopen; one taken before it, whose page the unlink kept,
/// does not.
#[test]
fn the_free_count_survives_a_reopen() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, all) = linked_list(&t, 0x75);
    let at = all[all.len() / 4].0;
    let old = t.page_hint(&sh, at, None).unwrap().expect("hint");
    let seq = free_seq(&t, &sh);
    let cut = all.len() * 55 / 100;
    t.unlink_creates_batch(&[(sh, all[cut..].to_vec())])
        .unwrap();
    t.commit_deferred_empty_heads().unwrap();
    assert!(free_seq(&t, &sh) > seq, "the unlink freed pages");
    let new = t.page_hint(&sh, at, None).unwrap().expect("hint");
    assert_eq!(
        (new.page, new.first_fk, new.last_fk),
        (old.page, old.first_fk, old.last_fk),
        "the unlink kept the hinted page"
    );
    assert_eq!(hinted_from(&t, &sh, &new), 1);
    assert_eq!(hinted_from(&t, &sh, &old), 0);
    let seq = free_seq(&t, &sh);
    t.flush().unwrap();
    drop(t);
    let t = ScriptHashTable::open_tiny(&dir).unwrap();
    assert_eq!(free_seq(&t, &sh), seq);
    assert_eq!(t.create_fks(&sh).unwrap(), &all[..cut]);
    assert_eq!(hinted_from(&t, &sh, &new), 1);
    assert_eq!(hinted_from(&t, &sh, &old), 0);
}

/// A hint names its list's body: one from another body, as a list has
/// after a seal moves it, is not read even when the page and the count
/// match.
#[test]
fn a_hint_from_another_body_is_not_read() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let (sh, all) = linked_list(&t, 0x76);
    let hint = t
        .page_hint(&sh, all[all.len() / 2].0, None)
        .unwrap()
        .expect("hint");
    assert_eq!(hinted_from(&t, &sh, &hint), 1);
    for body in [hint.body ^ 1, SH_HINT_OVF_BODY] {
        assert_ne!(body, hint.body);
        assert_eq!(
            hinted_from(&t, &sh, &ShPageHint { body, ..hint }),
            0,
            "{body}"
        );
    }
    let wiped = ShPageHint {
        free_seq: hint.free_seq.wrapping_add(1),
        ..hint
    };
    assert_eq!(hinted_from(&t, &sh, &wiped), 0);
}

/// A body made afresh, by a wipe or as a new file, starts its own free
/// count, so a hint from the body before is not read from a list written
/// page for page the same. The wipe writes its count with the header it
/// clears, so a reopen reads it.
#[test]
fn a_new_body_starts_a_fresh_free_count() {
    let (dir_a, dir_b) = (tmp(), tmp());
    let a = ScriptHashTable::create_tiny(&dir_a).unwrap();
    let b = ScriptHashTable::create_tiny(&dir_b).unwrap();
    let (sh, all) = linked_list(&a, 0x77);
    assert_eq!(linked_list(&b, 0x77), (sh, all.clone()));
    let at = all[all.len() / 2].0;
    let hint = a.page_hint(&sh, at, None).unwrap().expect("hint");
    let same = b.page_hint(&sh, at, None).unwrap().expect("hint");
    assert_eq!(
        ShPageHint {
            free_seq: hint.free_seq,
            ..same
        },
        hint,
        "the list was written page for page the same"
    );
    assert_eq!(hinted_from(&b, &sh, &same), 1);
    assert_eq!(hinted_from(&b, &sh, &hint), 0);
    let main = || {
        a.alloc_for(&sh, rbitcoin_store::scripthash::KeyHome::Main)
            .lock()
            .unwrap()
            .free_seq
    };
    let seq = main();
    assert_eq!(free_seq(&a, &sh), seq, "the list is in its main shard");
    a.reinit_empty_for_cold_materialize().unwrap();
    let fresh = main();
    assert_ne!(fresh, seq, "a wipe starts a fresh count");
    drop(a);
    let a = ScriptHashTable::open_tiny(&dir_a).unwrap();
    assert_eq!(
        a.alloc_for(&sh, rbitcoin_store::scripthash::KeyHome::Main)
            .lock()
            .unwrap()
            .free_seq,
        fresh,
        "the wipe wrote its count"
    );
}

/// A restore puts the allocator's words back and keeps the free count it
/// finds: frees between the snapshot and the restore are not undone in
/// the count, so a hint taken before them stays refused.
#[test]
fn a_restore_keeps_the_free_count() {
    use rbitcoin_store::scripthash::AllocState;
    let saved = AllocState {
        live_count: 3,
        bump: 4096,
        free_head: [0; 25],
        free_seq: 7,
    };
    let current = AllocState {
        live_count: 5,
        bump: 8192,
        free_head: [1; 25],
        free_seq: 9,
    };
    let back = saved.restored_over(&current);
    assert_eq!(
        (back.live_count, back.bump, back.free_head, back.free_seq),
        (3, 4096, [0; 25], 9)
    );
}

/// Appends that link tail pages onto a packed extent free no page: the
/// free count of the list's body stays from the seal through every append,
/// and a hint taken between appends is still read after more pages are
/// linked. A second list appended in turn keeps the new pages apart, so
/// they link instead of extending the extent.
#[test]
fn appends_that_link_tail_pages_keep_the_free_count() {
    let dir = tmp();
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let mut sh = [0u8; 32];
    sh[0] = 0x21;
    sh[1] = 0x78;
    let mut other = sh;
    other[2] ^= 0x0f;
    let mut all: Vec<Fk> = (1..=20_000u64).map(|i| Fk(i * 3)).collect();
    let mut session = t.pack_shard_session(0).unwrap();
    push_chain(&mut session, sh, &all);
    push_chain(&mut session, other, &all);
    seal_session(&t, 0, session);
    assert_eq!(
        t.list_pages(&sh, u64::MAX).unwrap().tail_pages,
        0,
        "a packed extent has no linked pages"
    );
    let seq = free_seq(&t, &sh);
    let mut next = 100_000u64;
    let mut append = |t: &ScriptHashTable, all: &mut Vec<Fk>, rounds: u64| {
        for _ in 0..rounds {
            for key in [sh, other] {
                let recs: Vec<_> = (0..2_000u64)
                    .map(|i| Fk(next + i * 3))
                    .inspect(|f| {
                        if key == sh {
                            all.push(*f);
                        }
                    })
                    .map(|f| ScriptHashRecord::from_fk(key, f))
                    .collect();
                t.put_create_batch_append(&recs).unwrap();
            }
            next += 2_000 * 3;
        }
    };
    append(&t, &mut all, 20);
    let linked = t.list_pages(&sh, u64::MAX).unwrap().tail_pages;
    assert!(linked > 0, "the appends linked tail pages");
    assert_eq!(free_seq(&t, &sh), seq, "linking pages freed none");
    let hint = t
        .page_hint(&sh, all[all.len() - 1_000].0, None)
        .unwrap()
        .expect("hint in the linked pages");
    let extent = t.list_pages(&sh, u64::MAX).unwrap().extent_pages * SH_PAGE_SIZE as u64;
    assert!(
        !(hint.extent_base..hint.extent_base + extent).contains(&hint.page),
        "the hint names a linked page: {hint:?}"
    );
    append(&t, &mut all, 20);
    assert!(t.list_pages(&sh, u64::MAX).unwrap().tail_pages > linked);
    assert_eq!(free_seq(&t, &sh), seq, "linking more pages freed none");
    assert_eq!(t.create_fks(&sh).unwrap(), all);
    assert_eq!(hinted_from(&t, &sh, &hint), 1);
}
