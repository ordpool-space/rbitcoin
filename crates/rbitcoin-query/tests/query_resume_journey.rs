/// Header-only chain of `n` blocks on `parent`, labeled from `first` so
/// sibling forks never share a hash. Returns the headers in order.
fn put_header_fork(
    q: &Query,
    parent: (Fk, [u8; 32]),
    first: u32,
    n: u32,
) -> Vec<HeaderRecord> {
    let (mut prev_fk, mut prev_hash) = parent;
    (first..first + n)
        .map(|label| {
            let (h, _) = coinbase_block(label, prev_fk, Some(prev_hash));
            prev_fk = q.put_header(&h).unwrap();
            prev_hash = h.hash;
            h
        })
        .collect()
}

fn path_hashes(path: &[ResumeWorkEntry]) -> Vec<[u8; 32]> {
    path.iter().map(|e| e.hash).collect()
}

/// Resume after a restart walks the most-work header lineage from the
/// confirmed tip: a heavier header-only sibling beats a loser tip that has
/// a body, the ancestor walk reaches forks under the grandparent and takes
/// the heaviest, `exclude` falls back to the next child, a deep band ahead
/// of the tip does not overflow the stack, and a `prev_fk` cycle ends.
#[test]
fn resume_most_work_header_path() {
    let (dir, q) = temp_query("resume-most-work-journey");
    let (g, tg) = coinbase_block(0, Fk::NULL, None);
    let gfk = q.connect_block(Height(0), &g, &[tg]).unwrap();
    let (p, tp) = coinbase_block(1, gfk, Some(g.hash));
    let pfk = q.connect_block(Height(1), &p, &[tp]).unwrap();
    let (lose, tl) = coinbase_block(2, pfk, Some(p.hash));
    q.connect_block(Height(2), &lose, &[tl]).unwrap();
    assert_eq!(q.tip_height(), Some(Height(2)));

    let w = put_header_fork(&q, (pfk, p.hash), 21, 2);
    let path = q.resume_work_path_after_tip(lose.hash, 2, 8).unwrap();
    assert_eq!(
        path_hashes(&path)[..2],
        [w[0].hash, w[1].hash],
        "from the loser tip, the heavier sibling at tip height"
    );
    assert_eq!(path[0].height, 2);
    assert!(!path[0].has_body, "the winner's first hop has no body yet");
    let from_parent = q.resume_work_path_after_tip(p.hash, 1, 8).unwrap();
    assert_eq!(
        from_parent[0].hash, w[0].hash,
        "more work beats the loser's Class A body"
    );
    let excluded = q
        .resume_work_path_after_tip_excluding(p.hash, 1, 8, &[w[0].hash])
        .unwrap();
    assert_eq!(excluded[0].hash, lose.hash, "exclude falls back to the loser");
    assert!(excluded[0].has_body);

    let y = put_header_fork(&q, (gfk, g.hash), 31, 3);
    let x = put_header_fork(&q, (gfk, g.hash), 41, 4);
    let path = q.resume_work_path_after_tip(lose.hash, 2, 8).unwrap();
    assert_eq!(
        path[0].hash, w[0].hash,
        "the nearest better sibling wins before the ancestor walk climbs"
    );
    let without_w = |max| {
        q.resume_work_path_after_tip_excluding(lose.hash, 2, max, &[w[0].hash])
            .unwrap()
    };
    let path = without_w(8);
    assert_eq!(
        path_hashes(&path)[..2],
        [x[0].hash, x[1].hash],
        "the ancestor walk takes the heaviest fork under the grandparent"
    );
    assert_eq!(path[0].height, 1);
    assert_ne!(path[0].hash, y[0].hash);

    let x_tip = x.last().unwrap();
    let x_tip_fk = q.get_header_by_hash(&x_tip.hash).unwrap().unwrap().0;
    // Longer than the 32-cap. Scored on a stack a recursive walk of this
    // band would overflow; the production walk is a heap stack.
    const DEEP: u32 = 256;
    put_header_fork(&q, (x_tip_fk, x_tip.hash), 1_000, DEEP);
    let path = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(32 * 1024)
            .spawn_scoped(scope, || without_w(32))
            .expect("spawn")
            .join()
            .expect("deep resume walk")
    });
    assert_eq!(path.len(), 32, "capped walk length");
    assert_eq!((path[0].height, path[31].height), (1, 32));

    // A `prev_fk` cycle: each of `g` and `p` names the other as its parent.
    let n = q.store().header_count() as usize;
    let mut prevs = vec![0u64; n];
    prevs[(gfk.0 - 1) as usize] = pfk.0;
    prevs[(pfk.0 - 1) as usize] = gfk.0;
    let index = rbitcoin_query::ResumeHeaderIndex::new(
        vec![0x1d00ffff; n],
        prevs,
        vec![[0u8; 32]; n],
        &[],
    )
    .unwrap();
    let mut memo = rbitcoin_query::U64Map::default();
    let (_w, d) = rbitcoin_query::Query::resume_subtree_score(&index, gfk, &mut memo)
        .expect("a prev_fk cycle must not hang");
    assert!(memo.contains_key(&gfk.0) && memo.contains_key(&pfk.0));
    assert!(d >= 1);
    let _ = std::fs::remove_dir_all(dir);
}

/// One hard header beats a longer run of easy headers.
#[test]
fn resume_shorter_heavier_header_beats_longer_easy_fork() {
    use bitcoin::{CompactTarget, Target};
    let (dir, q) = temp_query("resume-short-heavy");
    let (g, tg) = coinbase_block(0, Fk::NULL, None);
    let gfk = q.connect_block(Height(0), &g, &[tg]).unwrap();
    let (p, tp) = coinbase_block(1, gfk, Some(g.hash));
    let pfk = q.connect_block(Height(1), &p, &[tp]).unwrap();
    let (tip, tt) = coinbase_block(2, pfk, Some(p.hash));
    q.connect_block(Height(2), &tip, &[tt]).unwrap();

    let easy_bits = 0x207f_ffffu32;
    let hard_bits = 0x1d00_ffffu32;
    let easy = Target::from_compact(CompactTarget::from_consensus(easy_bits)).to_work();
    let hard = Target::from_compact(CompactTarget::from_consensus(hard_bits)).to_work();
    let mut easy_chain = easy;
    for _ in 0..7 {
        easy_chain = easy_chain + easy;
    }
    assert!(hard > easy_chain);

    let long = put_header_fork(&q, (gfk, g.hash), 50, 8);
    let (mut short, _) = coinbase_block(70, gfk, Some(g.hash));
    short.bits = hard_bits;
    rehash_header(&mut short, &g.hash);
    q.put_header(&short).unwrap();

    let path = q
        .resume_work_path_after_tip_excluding(tip.hash, 2, 8, &[p.hash])
        .unwrap();
    assert_eq!(path[0].hash, short.hash);
    assert_ne!(path[0].hash, long[0].hash);
    let _ = std::fs::remove_dir_all(dir);
}

/// Compact `nBits` whose header work is exactly twice [`TIE_HALF`].
const TIE_SUM: u32 = 0x017f_ffff;
/// Compact `nBits` whose header work is half of [`TIE_SUM`].
const TIE_HALF: u32 = 0x0200_ffff;

fn subtree_scores(
    bits: &[u32],
    prevs: &[u64],
) -> (
    rbitcoin_query::U64Map<(bitcoin::Work, u32)>,
    u32,
) {
    let index = rbitcoin_query::ResumeHeaderIndex::new(
        bits.to_vec(),
        prevs.to_vec(),
        vec![[0u8; 32]; bits.len()],
        &[],
    )
    .unwrap();
    let mut memo = rbitcoin_query::U64Map::default();
    let (_w, d) =
        rbitcoin_query::Query::resume_subtree_score(&index, Fk(1), &mut memo).unwrap();
    (memo, d)
}

/// Two children of equal work: the deeper one wins, seen first or second.
#[test]
fn resume_subtree_score_keeps_the_deeper_child_on_a_work_tie() {
    // fk 2 has a child, so its depth is 2. fk 4 is a leaf of equal work.
    let (memo, depth) = subtree_scores(
        &[0x207f_ffff, TIE_HALF, TIE_HALF, TIE_SUM],
        &[0, 1, 2, 1],
    );
    let deep = memo.get(&2).copied().unwrap();
    let shallow = memo.get(&4).copied().unwrap();
    assert_eq!(deep.0, shallow.0, "the fixture is a work tie");
    assert_eq!((deep.1, shallow.1), (2, 1));
    assert_eq!(depth, 3, "a deeper child already first stays");

    // fk 2 is the leaf. fk 3 has the extra child and is seen second.
    let (memo, depth) = subtree_scores(
        &[0x207f_ffff, TIE_SUM, TIE_HALF, TIE_HALF],
        &[0, 1, 1, 3],
    );
    let shallow = memo.get(&2).copied().unwrap();
    let deep = memo.get(&3).copied().unwrap();
    assert_eq!(deep.0, shallow.0, "the fixture is a work tie");
    assert_eq!((deep.1, shallow.1), (2, 1));
    assert_eq!(depth, 3, "a deeper child replaces a shallower tie");
}

fn fork_header(
    q: &Query,
    label: u32,
    prev: Fk,
    parent_hash: &[u8; 32],
    bits: u32,
    body: bool,
) -> HeaderRecord {
    let (mut h, tx) = coinbase_block(label, prev, Some(*parent_hash));
    h.bits = bits;
    rehash_header(&mut h, parent_hash);
    if body {
        q.commit_class_a_only(&h, std::slice::from_ref(&tx)).unwrap();
    } else {
        q.put_header(&h).unwrap();
    }
    h
}

fn resume_parent_and_tip(label: &str) -> (rbitcoin_query::testutil::TempDir, Query, Fk, [u8; 32], Fk) {
    let (dir, q) = temp_query(label);
    let (g, tg) = coinbase_block(0, Fk::NULL, None);
    let gfk = q.connect_block(Height(0), &g, &[tg]).unwrap();
    let (p, tp) = coinbase_block(1, gfk, Some(g.hash));
    let pfk = q.connect_block(Height(1), &p, &[tp]).unwrap();
    let (tip, tt) = coinbase_block(2, pfk, Some(p.hash));
    let tip_fk = q.connect_block(Height(2), &tip, &[tt]).unwrap();
    (dir, q, pfk, p.hash, tip_fk)
}

fn resume_index(q: &Query) -> rbitcoin_query::ResumeHeaderIndex {
    let n = q.store().header_count();
    rbitcoin_query::Query::resume_index_children(q.store(), n, &[]).unwrap()
}

/// Equal-work siblings: deeper, then a stored body, then the higher fk.
#[test]
fn resume_nearest_better_sib_breaks_work_ties() {
    let (dir, q, parent, parent_hash, tip_fk) = resume_parent_and_tip("resume-sib-deeper-second");
    let shallow = fork_header(&q, 10, parent, &parent_hash, TIE_SUM, false);
    let deep = fork_header(&q, 11, parent, &parent_hash, TIE_HALF, false);
    let deep_fk = q.get_header_by_hash(&deep.hash).unwrap().unwrap().0;
    fork_header(&q, 12, deep_fk, &deep.hash, TIE_HALF, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let sib = q
        .resume_nearest_better_sib(tip_fk, 2, &index, &mut memo, 4)
        .unwrap()
        .expect("heavier sib");
    assert_eq!(sib.1, deep.hash, "equal work takes the deeper sib");
    assert_ne!(sib.1, shallow.hash);
    assert!(!sib.2);
    let _ = std::fs::remove_dir_all(dir);

    let (dir, q, parent, parent_hash, tip_fk) = resume_parent_and_tip("resume-sib-deeper-first");
    let deep = fork_header(&q, 10, parent, &parent_hash, TIE_HALF, false);
    let deep_fk = q.get_header_by_hash(&deep.hash).unwrap().unwrap().0;
    fork_header(&q, 11, deep_fk, &deep.hash, TIE_HALF, false);
    let shallow = fork_header(&q, 12, parent, &parent_hash, TIE_SUM, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let sib = q
        .resume_nearest_better_sib(tip_fk, 2, &index, &mut memo, 4)
        .unwrap()
        .expect("heavier sib");
    assert_eq!(sib.1, deep.hash, "a later shallower tie does not replace");
    assert_ne!(sib.1, shallow.hash);
    let _ = std::fs::remove_dir_all(dir);

    let (dir, q, parent, parent_hash, tip_fk) = resume_parent_and_tip("resume-sib-higher-fk");
    let low = fork_header(&q, 10, parent, &parent_hash, TIE_SUM, false);
    let high = fork_header(&q, 11, parent, &parent_hash, TIE_SUM, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let sib = q
        .resume_nearest_better_sib(tip_fk, 2, &index, &mut memo, 4)
        .unwrap()
        .expect("heavier sib");
    assert_eq!(sib.1, high.hash, "equal work and depth take the higher fk");
    assert_ne!(sib.1, low.hash);
    let _ = std::fs::remove_dir_all(dir);

    let (dir, q, parent, parent_hash, tip_fk) = resume_parent_and_tip("resume-sib-body-first");
    let body = fork_header(&q, 10, parent, &parent_hash, TIE_SUM, true);
    let bare = fork_header(&q, 11, parent, &parent_hash, TIE_SUM, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let sib = q
        .resume_nearest_better_sib(tip_fk, 2, &index, &mut memo, 4)
        .unwrap()
        .expect("heavier sib");
    assert_eq!(sib.1, body.hash, "a stored body beats a higher fk");
    assert!(sib.2);
    assert_ne!(sib.1, bare.hash);
    let _ = std::fs::remove_dir_all(dir);

    let (dir, q, parent, parent_hash, tip_fk) = resume_parent_and_tip("resume-sib-body-second");
    let bare = fork_header(&q, 10, parent, &parent_hash, TIE_SUM, false);
    let body = fork_header(&q, 11, parent, &parent_hash, TIE_SUM, true);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let sib = q
        .resume_nearest_better_sib(tip_fk, 2, &index, &mut memo, 4)
        .unwrap()
        .expect("heavier sib");
    assert_eq!(sib.1, body.hash, "a later stored body replaces a bare tie");
    assert!(sib.2);
    assert_ne!(sib.1, bare.hash);
    let _ = std::fs::remove_dir_all(dir);
}

/// The walk under the tip uses the same tie order as the sibling pick.
#[test]
fn resume_walk_best_kids_breaks_work_ties() {
    let (dir, q, _parent, _parent_hash, tip_fk) = resume_parent_and_tip("resume-walk-deeper");
    let tip = q.get_header(tip_fk).unwrap();
    let shallow = fork_header(&q, 10, tip_fk, &tip.hash, TIE_SUM, false);
    let deep = fork_header(&q, 11, tip_fk, &tip.hash, TIE_HALF, false);
    let deep_fk = q.get_header_by_hash(&deep.hash).unwrap().unwrap().0;
    fork_header(&q, 12, deep_fk, &deep.hash, TIE_HALF, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let path = q
        .resume_walk_best_kids(tip_fk, 2, 4, None, &index, &mut memo)
        .unwrap();
    assert_eq!(path[0].hash, deep.hash, "equal work takes the deeper child");
    assert_ne!(path[0].hash, shallow.hash);
    assert!(!path[0].has_body);
    let _ = std::fs::remove_dir_all(dir);

    let (dir, q, _parent, _parent_hash, tip_fk) = resume_parent_and_tip("resume-walk-fk");
    let tip = q.get_header(tip_fk).unwrap();
    let low = fork_header(&q, 10, tip_fk, &tip.hash, TIE_SUM, false);
    let high = fork_header(&q, 11, tip_fk, &tip.hash, TIE_SUM, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let path = q
        .resume_walk_best_kids(tip_fk, 2, 1, None, &index, &mut memo)
        .unwrap();
    assert_eq!(path[0].hash, high.hash, "equal work and depth take the higher fk");
    assert_ne!(path[0].hash, low.hash);
    let _ = std::fs::remove_dir_all(dir);

    let (dir, q, _parent, _parent_hash, tip_fk) = resume_parent_and_tip("resume-walk-body");
    let tip = q.get_header(tip_fk).unwrap();
    let body = fork_header(&q, 10, tip_fk, &tip.hash, TIE_SUM, true);
    let bare = fork_header(&q, 11, tip_fk, &tip.hash, TIE_SUM, false);
    let index = resume_index(&q);
    let mut memo = rbitcoin_query::U64Map::default();
    let path = q
        .resume_walk_best_kids(tip_fk, 2, 1, None, &index, &mut memo)
        .unwrap();
    assert_eq!(path[0].hash, body.hash, "a stored body beats a higher fk");
    assert!(path[0].has_body);
    assert_ne!(path[0].hash, bare.hash);
    let _ = std::fs::remove_dir_all(dir);
}
