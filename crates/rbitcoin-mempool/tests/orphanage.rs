use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::{OutPoint, ScriptBuf, Witness};
use bitcoin::{Transaction, Txid};
use rbitcoin_mempool::orphanage::*;
use std::collections::BTreeSet;

fn txid_n(n: u8) -> Txid {
    Txid::from_byte_array([n; 32])
}

fn make_orphan(parent: Txid, mark: u8) -> Transaction {
    rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_rbf(parent, 0)],
        vec![rbitcoin_consensus::testutil::tx_out(
            1000 + mark as u64,
            ScriptBuf::new_p2wpkh(&bitcoin::WPubkeyHash::from_byte_array([mark; 20])),
        )],
    )
}

#[test]
fn one_peer_cannot_fill_the_orphanage() {
    let mut o = Orphanage::new();
    let parent = txid_n(8);
    let tx2 = {
        let mut tx = make_orphan(parent, 1);
        tx.input[0].witness = Witness::from_slice(&[vec![2u8; 64]]);
        tx
    };
    let mut miss = BTreeSet::new();
    miss.insert(parent);
    assert!(o.insert_from(tx2.clone(), miss.clone(), Some(2)));
    let mut first_peer = None;
    let mut last_peer = None;
    for i in 0..80u8 {
        let mut tx = make_orphan(parent, i.wrapping_add(3));
        tx.input[0].witness = Witness::from_slice(&[vec![i.wrapping_add(3); 20_000]]);
        tx.lock_time = LockTime::from_height(i as u32).unwrap();
        let tid = tx.compute_txid();
        if first_peer.is_none() {
            first_peer = Some(tid);
        }
        last_peer = Some(tid);
        o.insert_from(tx, miss.clone(), Some(1));
    }
    assert!(
        o.peer_orphan_weight(1) <= ORPHAN_RESERVED_WEIGHT_PER_PEER,
        "peer weight {}",
        o.peer_orphan_weight(1)
    );
    assert!(o.contains(&last_peer.expect("inserted")));
    assert!(!o.contains(&first_peer.expect("inserted")));
    let mut exact = make_orphan(txid_n(4), 1);
    let base = exact.weight().to_wu();
    let mut pad = ORPHAN_RESERVED_WEIGHT_PER_PEER.saturating_sub(base) as usize;
    for _ in 0..6 {
        exact.input[0].witness = Witness::from_slice(&[vec![1u8; pad]]);
        let got = exact.weight().to_wu();
        if got == ORPHAN_RESERVED_WEIGHT_PER_PEER {
            break;
        }
        if got > ORPHAN_RESERVED_WEIGHT_PER_PEER {
            pad = pad.saturating_sub((got - ORPHAN_RESERVED_WEIGHT_PER_PEER) as usize);
        } else {
            pad = pad.saturating_add((ORPHAN_RESERVED_WEIGHT_PER_PEER - got) as usize);
        }
    }
    assert_eq!(exact.weight().to_wu(), ORPHAN_RESERVED_WEIGHT_PER_PEER);
    let mut alone = Orphanage::new();
    let mut exact_miss = BTreeSet::new();
    exact_miss.insert(txid_n(4));
    assert!(alone.insert_from(exact, exact_miss, Some(9)));
    let peer2_kept = o.announcers_of(&tx2.compute_wtxid()).contains(&2);
    assert!(peer2_kept, "peer 2 must keep its orphan");
}

/// Peer B re-announces peer A's orphan, then overflows its own reserve.
/// The eviction drops B only. The parent still delivers A's orphan.
#[test]
fn shared_announcer_eviction_keeps_the_other_peer() {
    let mut o = Orphanage::new();
    let parent = txid_n(8);
    let mut miss = BTreeSet::new();
    miss.insert(parent);
    let tx_a = make_orphan(parent, 1);
    let tid = tx_a.compute_txid();
    let wid = tx_a.compute_wtxid();
    assert!(o.insert_from(tx_a, miss.clone(), Some(1)));
    assert!(o.add_announcer(&wid, 2));
    for i in 0..80u8 {
        let mut tx = make_orphan(parent, i.wrapping_add(3));
        tx.input[0].witness = Witness::from_slice(&[vec![i.wrapping_add(3); 20_000]]);
        tx.lock_time = LockTime::from_height(i as u32).unwrap();
        o.insert_from(tx, miss.clone(), Some(2));
    }
    assert!(o.peer_orphan_weight(2) <= ORPHAN_RESERVED_WEIGHT_PER_PEER);
    assert!(
        o.contains(&tid),
        "peer 1's orphan must survive peer 2's reserve"
    );
    assert!(o.announcers_of(&wid).contains(&1));
    let kids = o.claim_children_of(&parent, |_| false);
    assert!(
        kids.iter().any(|tx| tx.tx.compute_txid() == tid),
        "the parent still delivers peer 1's orphan"
    );
}

#[test]
fn insert_and_take_by_parent() {
    let mut o = Orphanage::new();
    let p = txid_n(1);
    let tx = make_orphan(p, 2);
    let tid = tx.compute_txid();
    let mut miss = BTreeSet::new();
    miss.insert(p);
    let wtxid = tx.compute_wtxid();
    assert!(o.insert_from(tx, miss, None));
    assert!(o.contains(&tid));
    assert!(o.contains_wtxid(&wtxid));
    assert_eq!(o.missing_of(&wtxid).map(|s| s.len()), Some(1));
    assert_eq!(o.len(), 1);
    let kids = o.claim_children_of(&p, |_| false);
    assert_eq!(kids.len(), 1);
    assert!(
        o.contains_wtxid(&wtxid),
        "in-place promote keeps entry until settled"
    );
    assert!(o
        .finish_promote(&wtxid, kids[0].claim, PromoteOutcome::Admitted, |_| false)
        .is_none());
    assert!(o.is_empty());
    assert!(!o.contains_wtxid(&wtxid));
}

#[test]
fn fifo_evicts_under_count_cap() {
    let mut o = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 2);
    let p = txid_n(9);
    for i in 0..3u8 {
        let tx = make_orphan(p, i + 1);
        let mut miss = BTreeSet::new();
        miss.insert(p);
        o.insert_from(tx, miss, None);
    }
    assert!(o.len() <= 2);
    assert!(o.total_weight() <= DEFAULT_ORPHAN_MAX_WEIGHT);
}

/// A removed orphan leaves no place in the eviction order. Parked again, it
/// is the newest, so the next eviction takes the older one.
#[test]
fn reparked_orphan_counts_as_newest() {
    let mut o = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 2);
    let p = txid_n(9);
    let miss = || BTreeSet::from([p]);
    let a = make_orphan(p, 1);
    let b = make_orphan(p, 2);
    let c = make_orphan(p, 3);
    assert!(o.insert_from(a.clone(), miss(), None));
    assert!(o.remove_wtxid(&a.compute_wtxid()).is_some());
    assert!(o.insert_from(b.clone(), miss(), None));
    assert!(o.insert_from(a.clone(), miss(), None));
    assert!(o.insert_from(c.clone(), miss(), None));
    assert!(!o.contains_wtxid(&b.compute_wtxid()), "the oldest goes");
    assert!(
        o.contains_wtxid(&a.compute_wtxid()),
        "the reparked one stays"
    );
    assert!(o.contains_wtxid(&c.compute_wtxid()));
    assert_eq!(o.fifo.len(), o.len(), "one fifo id per orphan");
}

#[test]
fn core_like_budget_constants() {
    assert_eq!(ORPHAN_RESERVED_WEIGHT_PER_PEER, 404_000);
    assert_eq!(DEFAULT_ORPHAN_MAX_WEIGHT, 404_000 * 25);
    const {
        assert!(DEFAULT_ORPHAN_MAX_WEIGHT > 10_000_000);
        assert!(DEFAULT_ORPHAN_MAX_WEIGHT < 11_000_000);
    }
}

#[test]
fn reject_oversize_duplicate_and_remove() {
    let mut o = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 100);
    let p = txid_n(3);
    let tx = make_orphan(p, 1);
    assert!(!o.insert_from(tx.clone(), BTreeSet::new(), None));
    let mut miss = BTreeSet::new();
    miss.insert(p);
    assert!(o.insert_from(tx.clone(), miss.clone(), None));
    assert!(!o.insert_from(tx.clone(), miss.clone(), None));
    let tid = tx.compute_txid();
    o.remove_wtxid(&tx.compute_wtxid());
    assert!(!o.contains(&tid));
    assert!(o.claim_children_of(&txid_n(99), |_| false).is_empty());
    // Count-cap eviction (with_limits floors max_weight at MAX_ORPHAN_TX_WEIGHT).
    let mut o2 = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 3);
    for i in 0..8u8 {
        let t = make_orphan(p, i + 1);
        let mut m = BTreeSet::new();
        m.insert(p);
        o2.insert_from(t, m, None);
    }
    assert!(o2.len() <= 3);
    let t3 = make_orphan(p, 50);
    let tid3 = t3.compute_txid();
    let mut m = BTreeSet::new();
    m.insert(p);
    o2.insert_from(t3, m, None);
    o2.erase_for_block(&[tid3]);
    assert!(!o2.contains(&tid3));
}

/// In-place promotion handles disconnect, eviction, concurrent parent `recheck`,
/// and claim-token ABA (stale `Rejected`/`StillMissing`/`Admitted` cannot
/// clobber a freshly re-parked and re-claimed entry).
#[test]
fn inplace_promote_handles_disconnect_eviction_and_concurrent_parent_recheck() {
    let mut o = Orphanage::new();
    let p_a = txid_n(4);
    let p_b = txid_n(5);
    let tx = make_orphan(p_a, 7);
    let wtxid = tx.compute_wtxid();
    let miss_ab = BTreeSet::from([p_a, p_b]);
    assert!(o.insert_from(tx.clone(), miss_ab.clone(), Some(3)));
    assert!(o.add_announcer(&wtxid, 8));
    assert_eq!(o.total_latency_score(), 2);

    // Claim for p_a; while in flight, p_b also arrives (sets `recheck`) and peer 3 disconnects.
    let claimed = o.claim_children_of(&p_a, |_| false);
    assert_eq!(claimed.len(), 1);
    let claim1 = claimed[0].claim;
    assert!(
        o.claim_children_of(&p_b, |_| false).is_empty(),
        "second claim marks recheck"
    );
    o.erase_for_peer(3);
    assert_eq!(o.announcers_of(&wtxid), vec![8]);
    assert_eq!(o.total_latency_score(), 1);

    // Settling StillMissing({p_b}) returns the orphan immediately because `recheck` was set.
    let again = o
        .finish_promote(
            &wtxid,
            claim1,
            PromoteOutcome::StillMissing(BTreeSet::from([p_b])),
            |_| false,
        )
        .expect("recheck must re-deliver orphan immediately");
    assert_eq!(again.announcers, vec![8]);
    assert_eq!(again.claim, claim1);
    assert_eq!(o.missing_of(&wtxid), Some(&BTreeSet::from([p_b])));
    assert!(!o.by_parent.contains_key(&p_a));

    // Peer 8 disconnects while still in flight -> removed; stale StillMissing does not re-park.
    o.erase_for_peer(8);
    assert!(!o.contains_wtxid(&wtxid));
    assert_eq!(o.total_latency_score(), 0);
    assert!(o
        .finish_promote(
            &wtxid,
            claim1,
            PromoteOutcome::StillMissing(BTreeSet::from([p_b])),
            |_| false,
        )
        .is_none());
    assert!(!o.contains_wtxid(&wtxid));

    // ABA: Peer 9 re-parks `tx` and a new claim (`claim2`) claims it. Stale
    // `claim1` outcomes (`Rejected`, `StillMissing`, `Admitted`) must all be
    // ignored without mutating or deleting `claim2`'s active entry.
    assert!(o.insert_from(tx, BTreeSet::from([p_b]), Some(9)));
    let claim2 = o.claim_children_of(&p_b, |_| false)[0].claim;
    assert_ne!(claim2, claim1);
    for stale in [
        PromoteOutcome::Rejected,
        PromoteOutcome::StillMissing(miss_ab),
        PromoteOutcome::Admitted,
    ] {
        assert!(o.finish_promote(&wtxid, claim1, stale, |_| false).is_none());
    }
    assert!(o.has_announcer_for(&wtxid, 9) && o.is_in_flight(&wtxid));
    assert_eq!(o.missing_of(&wtxid), Some(&BTreeSet::from([p_b])));

    // Settling with matching `claim2` removes it cleanly.
    assert!(o
        .finish_promote(&wtxid, claim2, PromoteOutcome::Admitted, |_| false)
        .is_none());
    assert!(!o.contains_wtxid(&wtxid));
}

#[test]
fn announcers_and_erase_for_peer() {
    let mut o = Orphanage::new();
    let p = txid_n(4);
    let tx = make_orphan(p, 7);
    let tid = tx.compute_txid();
    let wtxid = tx.compute_wtxid();
    let mut miss = BTreeSet::new();
    miss.insert(p);
    assert!(o.insert_from(tx.clone(), miss, Some(3)));
    assert!(o.has_announcer(3));
    assert!(!o.has_announcer(9));
    assert_eq!(o.announcers_of(&wtxid), vec![3]);
    assert!(o.add_announcer(&wtxid, 9));
    assert_eq!(o.announcers_of(&wtxid), vec![3, 9]);
    o.erase_for_peer(3);
    assert_eq!(o.announcers_of(&wtxid), vec![9]);
    assert!(o.contains(&tid));
    o.erase_for_peer(9);
    assert!(!o.contains(&tid));
    assert!(o.is_empty());
}
#[test]
fn mempool_under_pressure() {
    assert_eq!(ORPHAN_EXPIRE_MS, 1_200_000);

    let mut o = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 2);
    let parent = txid_n(11);
    let mut miss = BTreeSet::new();
    miss.insert(parent);

    let first = make_orphan(parent, 1);
    let second = make_orphan(parent, 2);
    assert!(o.insert_from_at(first, miss.clone(), Some(7), 0));
    let one = o.peer_orphan_weight(7);
    assert!(one > 0);
    assert!(o.insert_from_at(second.clone(), miss.clone(), Some(7), 0));
    assert!(o.peer_orphan_weight(7) > one);
    o.erase_for_block(&[second.compute_txid()]);
    assert_eq!(o.peer_orphan_weight(7), one);

    let filler = make_orphan(parent, 4);
    assert!(o.insert_from_at(filler, miss.clone(), Some(2), 0));
    assert_eq!(o.len(), 2);
    let later = make_orphan(parent, 3);
    let later_id = later.compute_txid();
    assert!(
        o.insert_from_at(later, miss.clone(), Some(3), 0),
        "a full per-peer reserve must still admit a newer orphan"
    );
    assert!(o.contains(&later_id));
    assert!(o.len() <= 2);

    let held = make_orphan(parent, 5);
    let held_id = held.compute_txid();
    assert!(o.insert_from_at(held, miss.clone(), Some(7), ORPHAN_EXPIRE_MS));
    assert!(
        !o.contains(&later_id),
        "an orphan parked for ORPHAN_EXPIRE_MS is gone"
    );
    assert!(o.contains(&held_id));
    let tail = make_orphan(parent, 6);
    assert!(o.insert_from_at(tail, miss, Some(7), ORPHAN_EXPIRE_MS + ORPHAN_EXPIRE_MS));
    assert!(
        !o.contains(&held_id),
        "the next expiry bound drops the orphan that survived the first"
    );
}

/// Orphan count, the per-peer reserve, and taking children of one parent.
/// A peer tx parks an orphan. The reserve choice (drop the unannounced
/// tx, keep the peer's) is not a field `getmempoolinfo` returns.
#[test]
fn orphan_counters_limits_and_child_take() {
    let parent = txid_n(21);
    let other = txid_n(22);
    let tx = make_orphan(parent, 1);
    let w = tx.weight().to_wu();
    assert!(w > 1);
    let mut miss = BTreeSet::new();
    miss.insert(parent);
    miss.insert(other);

    let mut empty = Orphanage::with_limits(w, 4);
    assert!(empty.is_empty());
    assert_eq!(empty.total_weight(), 0);
    assert!(empty.insert_from_at(tx.clone(), miss.clone(), None, 0));
    assert!(!empty.is_empty());
    assert_eq!(empty.total_weight(), w);

    let mut counted = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 1);
    assert!(counted.insert_from_at(tx.clone(), miss.clone(), None, 0));
    let extra = make_orphan(parent, 3);
    assert!(
        counted.insert_from_at(extra, miss_one_parent(parent), None, 0),
        "count cap evicts the older orphan"
    );
    assert_eq!(counted.len(), 1);

    let mut linked = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 4);
    let body = make_orphan(parent, 4);
    let id = body.compute_wtxid();
    assert!(linked.insert_from_at(body, miss.clone(), None, 0));
    let taken = linked.claim_children_of(&parent, |_| false);
    assert!(linked
        .finish_promote(
            &taken[0].tx.compute_wtxid(),
            taken[0].claim,
            PromoteOutcome::Admitted,
            |_| false,
        )
        .is_none());
    assert_eq!(taken.len(), 1);
    assert!(
        !linked
            .by_parent
            .get(&other)
            .is_some_and(|set| set.contains(&id)),
        "the other missing parent drops the taken child"
    );

    let mut reserved = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 2);
    let protected = make_orphan(parent, 5);
    let protected_id = protected.compute_txid();
    let loose = make_orphan(parent, 6);
    let loose_id = loose.compute_txid();
    assert!(reserved.insert_from_at(protected, miss_one_parent(parent), Some(1), 0));
    assert!(reserved.insert_from_at(loose, miss_one_parent(parent), None, 0));
    let newer = make_orphan(parent, 7);
    let newer_id = newer.compute_txid();
    assert!(reserved.insert_from_at(newer, miss_one_parent(parent), Some(2), 0));
    assert!(
        reserved.contains(&protected_id),
        "peer reserve keeps the older announcer"
    );
    assert!(reserved.contains(&newer_id));
    assert!(
        !reserved.contains(&loose_id),
        "the unannounced orphan is the one evicted"
    );
}

/// `with_limits` floors the weight cap at one max-size orphan. A tx that
/// lands on that cap is admitted. One past it evicts a single orphan.
/// The default orphan pool is far above one max-size tx. A journey cannot
/// fill it. Every orphan a peer sends still runs this compare.
#[test]
fn weight_cap_admits_exact_and_evicts_one_past() {
    let parent = txid_n(21);
    let cap = MAX_ORPHAN_TX_WEIGHT;
    let mut exact = Orphanage::with_limits(cap, 100_000);
    let seed = make_orphan(parent, 1);
    let seed_w = seed.weight().to_wu();
    assert!(exact.insert_from_at(seed, miss_one_parent(parent), None, 0));
    let filler = orphan_of_weight(parent, cap - seed_w);
    assert_eq!(filler.weight().to_wu(), cap - seed_w);
    assert!(
        exact.insert_from_at(filler, miss_one_parent(parent), None, 0),
        "a tx that lands on the weight cap still fits"
    );
    assert_eq!(exact.len(), 2);
    assert_eq!(exact.total_weight(), cap);
    let spill = make_orphan(parent, 2);
    assert!(exact.total_weight().saturating_add(spill.weight().to_wu()) > cap);
    assert_ne!(
        exact.total_weight().saturating_add(spill.weight().to_wu()),
        cap
    );
    assert!(
        exact.insert_from_at(spill, miss_one_parent(parent), None, 0),
        "one eviction makes room past the cap"
    );
    assert_eq!(exact.len(), 2);
    assert!(exact.total_weight() <= cap);

    // Dropping only the oldest still leaves the new tx over the cap.
    let mut twice = Orphanage::with_limits(cap, 100_000);
    let mut oldest = orphan_of_weight(parent, 50_000);
    oldest.lock_time = LockTime::from_height(1).unwrap();
    let oldest_id = oldest.compute_txid();
    let mut second = orphan_of_weight(parent, 300_000);
    second.lock_time = LockTime::from_height(2).unwrap();
    let second_id = second.compute_txid();
    let mut incoming = orphan_of_weight(parent, 200_000);
    incoming.lock_time = LockTime::from_height(3).unwrap();
    assert!(twice.insert_from_at(oldest, miss_one_parent(parent), None, 0));
    assert!(twice.insert_from_at(second, miss_one_parent(parent), None, 0));
    assert_eq!(twice.total_weight(), 350_000);
    assert!(twice.total_weight().saturating_add(200_000) > cap);
    assert!(300_000u64.saturating_add(200_000) > cap);
    assert!(
        twice.insert_from_at(incoming.clone(), miss_one_parent(parent), None, 0),
        "the weight cap evicts until the incoming orphan fits"
    );
    assert_eq!(twice.len(), 1);
    assert_eq!(twice.total_weight(), incoming.weight().to_wu());
    assert!(twice.contains(&incoming.compute_txid()));
    assert!(!twice.contains(&oldest_id));
    assert!(!twice.contains(&second_id));
}

fn miss_one_parent(parent: Txid) -> BTreeSet<Txid> {
    let mut miss = BTreeSet::new();
    miss.insert(parent);
    miss
}

/// Pad a witness until the tx weighs `target` wu. Witness bytes move the
/// weight by one, so every target above the bare orphan is reachable.
fn orphan_of_weight(parent: Txid, target: u64) -> Transaction {
    let mut n = 1usize;
    for _ in 0..8 {
        let mut tx = make_orphan(parent, 9);
        tx.lock_time = LockTime::from_height(50_000).unwrap();
        tx.input[0].witness = Witness::from_slice(&[vec![0x11; n]]);
        let got = tx.weight().to_wu();
        if got == target {
            return tx;
        }
        if got > target {
            n -= (got - target) as usize;
        } else {
            n += (target - got) as usize;
        }
    }
    panic!("no witness length weighs {target}");
}

fn witnessed(tx: &Transaction, mark: u8) -> Transaction {
    let mut w = tx.clone();
    w.input[0].witness = Witness::from_slice(&[[mark]]);
    w
}

/// Two witnesses of one txid are two orphans. The txid index follows the
/// one that is left, and a block that confirms the txid drops both.
#[test]
fn two_witnesses_of_one_txid_are_two_orphans() {
    let mut o = Orphanage::new();
    let p = txid_n(20);
    let plain = make_orphan(p, 1);
    let marked = witnessed(&plain, 9);
    let tid = plain.compute_txid();
    assert_eq!(tid, marked.compute_txid());
    for tx in [&plain, &marked] {
        assert!(o.insert_from(tx.clone(), BTreeSet::from([p]), Some(1)));
    }
    assert_eq!(o.len(), 2);

    assert!(o.remove_wtxid(&plain.compute_wtxid()).is_some());
    assert!(o.contains(&tid), "the other witness is still parked");
    assert!(o.contains_wtxid(&marked.compute_wtxid()));
    assert_eq!(o.by_txid.get(&tid), Some(&vec![marked.compute_wtxid()]));
    assert!(o.remove_wtxid(&marked.compute_wtxid()).is_some());
    assert!(!o.contains(&tid));
    assert!(o.by_txid.is_empty() && o.by_parent.is_empty());

    for tx in [&plain, &marked] {
        assert!(o.insert_from(tx.clone(), BTreeSet::from([p]), Some(1)));
    }
    o.erase_for_block(&[tid]);
    assert!(o.is_empty(), "a confirmed txid drops every witness");
    assert!(o.by_txid.is_empty() && o.by_parent.is_empty());
    assert_eq!(o.peer_orphan_weight(1), 0);
}

/// A promote leaves a child whose txid is already pooled where it is,
/// still under the parent, and takes the rest.
#[test]
fn take_children_leaves_a_pooled_txid_parked() {
    let mut o = Orphanage::new();
    let p = txid_n(21);
    let pooled = make_orphan(p, 1);
    let other = make_orphan(p, 2);
    for tx in [&pooled, &other] {
        assert!(o.insert_from(tx.clone(), BTreeSet::from([p]), Some(1)));
    }
    let pooled_id = pooled.compute_txid();
    let taken = o.claim_children_of(&p, |t| *t == pooled_id);
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].tx.compute_txid(), other.compute_txid());
    assert!(o
        .finish_promote(
            &other.compute_wtxid(),
            taken[0].claim,
            PromoteOutcome::Admitted,
            |_| false,
        )
        .is_none());
    assert!(o.contains_wtxid(&pooled.compute_wtxid()));
    assert!(o
        .by_parent
        .get(&p)
        .is_some_and(|set| set.len() == 1 && set.contains(&pooled.compute_wtxid())));
    let taken2 = o.claim_children_of(&p, |_| false);
    assert_eq!(taken2.len(), 1);
    assert!(o
        .finish_promote(
            &pooled.compute_wtxid(),
            taken2[0].claim,
            PromoteOutcome::Admitted,
            |_| false,
        )
        .is_none());
    assert!(o.by_parent.is_empty());
}

/// `erase_pooled_children` drops only the sending peer's orphans, and only
/// those whose txid is pooled.
#[test]
fn erase_pooled_children_keeps_other_peers_and_unpooled() {
    let mut o = Orphanage::new();
    let p = txid_n(22);
    let mine = make_orphan(p, 1);
    let mine_witness = witnessed(&mine, 9);
    let theirs = make_orphan(p, 2);
    let unpooled = make_orphan(p, 3);
    assert!(o.insert_from(mine.clone(), BTreeSet::from([p]), Some(1)));
    assert!(o.insert_from(mine_witness.clone(), BTreeSet::from([p]), Some(1)));
    assert!(o.insert_from(theirs.clone(), BTreeSet::from([p]), Some(2)));
    assert!(o.insert_from(unpooled.clone(), BTreeSet::from([p]), Some(1)));
    let pooled = [mine.compute_txid(), theirs.compute_txid()];
    o.erase_pooled_children(&p, 1, |t| pooled.contains(t));
    assert!(!o.contains(&mine.compute_txid()), "both witnesses go");
    assert!(
        o.contains_wtxid(&theirs.compute_wtxid()),
        "another peer's stays"
    );
    assert!(
        o.contains_wtxid(&unpooled.compute_wtxid()),
        "an unpooled one stays"
    );
    assert_eq!(o.len(), 2);
    assert_eq!(o.snapshot().len(), 2, "the fifo holds no erased id");
}

#[test]
fn has_announcer_for_tracks_parked_peers() {
    let mut o = Orphanage::new();
    let p1 = txid_n(23);
    let p2 = txid_n(24);
    let mut tx = make_orphan(p1, 1);
    tx.input.push(bitcoin::TxIn {
        previous_output: OutPoint::new(p1, 1),
        ..Default::default()
    });
    tx.input.push(bitcoin::TxIn {
        previous_output: OutPoint::new(p2, 0),
        ..Default::default()
    });
    let wtxid = tx.compute_wtxid();
    assert!(!o.has_announcer_for(&wtxid, 1));
    assert!(o.input_parents_of(&wtxid).is_empty());
    assert!(o.insert_from(tx, BTreeSet::from([p2]), Some(1)));
    let mut want = vec![p1, p2];
    want.sort_unstable();
    assert_eq!(o.input_parents_of(&wtxid), want);
    assert!(o.has_announcer_for(&wtxid, 1));
    assert!(!o.has_announcer_for(&wtxid, 2));
    assert!(o.add_announcer(&wtxid, 2));
    assert!(o.has_announcer_for(&wtxid, 2));
    assert!(!o.remove_announcer(&wtxid, 99));
    assert!(o.remove_announcer(&wtxid, 1));
    assert!(!o.has_announcer_for(&wtxid, 1));
    assert!(o.has_announcer_for(&wtxid, 2));
    assert!(o.remove_announcer(&wtxid, 2));
    assert!(!o.contains_wtxid(&wtxid));
    assert!(!o.remove_announcer(&wtxid, 2));
}

fn orphanage_lines(
    logs: &[(rbitcoin_log::Level, String)],
    level: rbitcoin_log::Level,
) -> Vec<String> {
    logs.iter()
        .filter(|(l, m)| *l == level && m.contains("orphanage: "))
        .map(|(_, m)| m.clone())
        .collect()
}

/// Each eviction is a DEBUG line with its reason. The INFO summary appears
/// when an insert evicted something, at most once per
/// [`EVICTION_SUMMARY_MS`], and counts every eviction since the last one.
#[test]
fn evictions_are_logged_with_a_reason_and_summarized_once_a_minute() {
    use rbitcoin_log::Level;
    let parent = txid_n(30);
    let heavy = |lock: u32| {
        let mut tx = orphan_of_weight(parent, 150_000);
        tx.lock_time = LockTime::from_height(lock).unwrap();
        tx
    };
    let t0 = 1_000_000u64;
    let mut o = Orphanage::new();
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();

    assert!(o.insert_from_at(heavy(1), miss_one_parent(parent), Some(1), t0));
    assert!(o.insert_from_at(heavy(2), miss_one_parent(parent), Some(1), t0));
    let quiet = rbitcoin_log::take_logs();
    assert_eq!(orphanage_lines(&quiet, Level::Info), Vec::<String>::new());

    let first = heavy(1).compute_txid();
    assert!(o.insert_from_at(heavy(3), miss_one_parent(parent), Some(1), t0));
    let logs = rbitcoin_log::take_logs();
    let debug = orphanage_lines(&logs, Level::Debug);
    assert_eq!(debug.len(), 1);
    assert!(debug[0].contains(&format!("orphanage: evicted {first} ")));
    assert!(debug[0].ends_with("peer=1 over its reserve"));
    assert_eq!(
        orphanage_lines(&logs, Level::Info),
        vec![
            "orphanage: evicted 1 orphans in the last 0 s (per-peer reserve 1, full 0, expired 0)"
        ]
    );

    assert!(o.insert_from_at(heavy(4), miss_one_parent(parent), Some(1), t0 + 1_000));
    let logs = rbitcoin_log::take_logs();
    assert_eq!(orphanage_lines(&logs, Level::Debug).len(), 1);
    assert_eq!(orphanage_lines(&logs, Level::Info), Vec::<String>::new());

    let minute = t0 + EVICTION_SUMMARY_MS;
    assert!(o.insert_from_at(heavy(5), miss_one_parent(parent), Some(2), minute));
    let logs = rbitcoin_log::take_logs();
    assert_eq!(
        orphanage_lines(&logs, Level::Info),
        vec![
            "orphanage: evicted 1 orphans in the last 59 s (per-peer reserve 1, full 0, expired 0)"
        ]
    );

    assert!(o.insert_from_at(
        heavy(8),
        miss_one_parent(parent),
        Some(4),
        minute + EVICTION_SUMMARY_MS
    ));
    let logs = rbitcoin_log::take_logs();
    assert_eq!(
        orphanage_lines(&logs, Level::Debug),
        Vec::<String>::new(),
        "an insert that evicts nothing"
    );
    assert_eq!(orphanage_lines(&logs, Level::Info), Vec::<String>::new());

    let stale = t0 + 1_000 + ORPHAN_EXPIRE_MS;
    assert!(o.insert_from_at(heavy(6), miss_one_parent(parent), Some(3), stale));
    let logs = rbitcoin_log::take_logs();
    let expired: Vec<String> = orphanage_lines(&logs, Level::Debug)
        .into_iter()
        .filter(|m| m.contains("orphanage: expired "))
        .collect();
    assert_eq!(expired.len(), 2);
    assert_eq!(
        orphanage_lines(&logs, Level::Info),
        vec![
            "orphanage: evicted 2 orphans in the last 0 s (per-peer reserve 0, full 0, expired 2)"
        ]
    );

    let mut full = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 1);
    assert!(full.insert_from_at(heavy(1), miss_one_parent(parent), None, t0));
    assert!(full.insert_from_at(heavy(2), miss_one_parent(parent), None, t0));
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let debug = orphanage_lines(&logs, Level::Debug);
    assert_eq!(debug.len(), 1);
    assert!(debug[0].ends_with("orphanage full"));
    assert_eq!(
        orphanage_lines(&logs, Level::Info),
        vec![
            "orphanage: evicted 1 orphans in the last 0 s (per-peer reserve 0, full 1, expired 0)"
        ]
    );
}

/// An eviction inside the window after a summary gets its line from the
/// periodic tick once the window has passed, even when no orphan follows.
#[test]
fn eviction_summary_is_due_without_a_further_orphan() {
    use rbitcoin_log::Level;
    let parent = txid_n(31);
    let t0 = 2_000_000u64;
    let mut o = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, 1);
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    assert!(o.insert_from_at(make_orphan(parent, 1), miss_one_parent(parent), None, t0));
    assert!(o.insert_from_at(make_orphan(parent, 2), miss_one_parent(parent), None, t0));
    assert!(o.insert_from_at(
        make_orphan(parent, 3),
        miss_one_parent(parent),
        None,
        t0 + 1_000
    ));
    let first = rbitcoin_log::take_logs();
    o.summarize_evictions(t0 + EVICTION_SUMMARY_MS - 1);
    let early = rbitcoin_log::take_logs();
    o.summarize_evictions(t0 + EVICTION_SUMMARY_MS);
    let due = rbitcoin_log::take_logs();
    o.summarize_evictions(t0 + 2 * EVICTION_SUMMARY_MS);
    let later = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(
        orphanage_lines(&first, Level::Info),
        vec![
            "orphanage: evicted 1 orphans in the last 0 s (per-peer reserve 0, full 1, expired 0)"
        ]
    );
    assert_eq!(orphanage_lines(&early, Level::Info), Vec::<String>::new());
    assert_eq!(
        orphanage_lines(&due, Level::Info),
        vec![
            "orphanage: evicted 1 orphans in the last 59 s (per-peer reserve 0, full 1, expired 0)"
        ]
    );
    assert_eq!(orphanage_lines(&later, Level::Info), Vec::<String>::new());
}

/// Core `TxOrphanage` DoS/latency cap + per-peer `seq` eviction:
/// 1. Announcement fanout + `vin.len()/10` input score are capped at 3,000,
///    evicting the highest-DoS peer so honest peers survive floods.
/// 2. At unique-count and global-weight caps, DoS-score eviction trims heavy /
///    flooding peers instead of an honest peer's older tiny orphan.
/// 3. Per-peer eviction drops that peer's own oldest announcement (`seq`), not
///    a globally older orphan it only announced more recently.
#[test]
fn dos_and_latency_caps_protect_honest_peers_and_drop_peers_oldest_seq() {
    // 1. Shared-orphan fanout hits the 3,000 announcement cap; honest peer survives flood.
    let mut o = Orphanage::new();
    let parent = txid_n(40);
    let shared: Vec<_> = (0u8..51).map(|i| make_orphan(parent, i)).collect();
    for tx in &shared {
        assert!(o.insert_from(tx.clone(), miss_one_parent(parent), Some(1)));
    }
    for peer in 2u64..=60 {
        for tx in &shared {
            let _ = o.add_announcer(&tx.compute_wtxid(), peer);
        }
    }
    let total_anns =
        |o: &Orphanage| -> usize { o.snapshot().iter().map(|s| s.announcers.len()).sum() };
    assert_eq!(total_anns(&o), 3_000);
    let honest = make_orphan(txid_n(41), 255);
    let honest_w = honest.compute_wtxid();
    assert!(o.insert_from(honest, miss_one_parent(txid_n(41)), Some(999)));
    for i in 0u8..100 {
        let _ = o.insert_from(
            make_orphan(txid_n(42), i),
            miss_one_parent(txid_n(42)),
            Some(1_000),
        );
    }
    assert!(o.contains_wtxid(&honest_w));
    assert_eq!(total_anns(&o), 3_000);

    // 2. High-input orphans contribute `vin.len() / 10` (300 * 11 = 3,300 > 3,000).
    let mut o_wide = Orphanage::new();
    let p_wide = txid_n(43);
    for idx in 0u16..300 {
        let mut tx = make_orphan(p_wide, (idx & 0xff) as u8);
        tx.lock_time = LockTime::from_height(10_000 + idx as u32).unwrap();
        for vout in 1u32..100 {
            tx.input
                .push(rbitcoin_consensus::testutil::tx_in_rbf(p_wide, vout));
        }
        let _ = o_wide.insert_from(tx, miss_one_parent(p_wide), Some((idx / 10) as u64 + 1));
    }
    assert!(
        o_wide.len() < 300,
        "input latency score must cap high-input orphans"
    );

    // 3. Unique-count cap (2 dosers x 1,550 minimal orphans) preserves honest peer.
    let mut o_cnt = Orphanage::new();
    let h_cnt = make_orphan(txid_n(50), 1);
    let h_cnt_w = h_cnt.compute_wtxid();
    assert!(o_cnt.insert_from(h_cnt, miss_one_parent(txid_n(50)), Some(1)));
    let park_many = |o: &mut Orphanage, parent: Txid, peer: u64, count: u32, h_base: u32| {
        for i in 0..count {
            let mut tx = make_orphan(parent, (i & 0xff) as u8);
            tx.lock_time = LockTime::from_height(h_base + i).unwrap();
            let _ = o.insert_from(tx, miss_one_parent(parent), Some(peer));
        }
    };
    park_many(&mut o_cnt, txid_n(53), 2, 1_550, 50_000);
    park_many(&mut o_cnt, txid_n(54), 3, 1_550, 60_000);
    assert!(o_cnt.contains_wtxid(&h_cnt_w));
    assert!(o_cnt.len() <= DEFAULT_ORPHAN_MAX_COUNT);

    // 4. Global-weight cap (26 heavy peers) preserves honest peer's older tiny orphan.
    let mut o_wt = Orphanage::new();
    let h_wt = make_orphan(txid_n(49), 1);
    let h_wt_w = h_wt.compute_wtxid();
    assert!(o_wt.insert_from(h_wt, miss_one_parent(txid_n(49)), Some(1)));
    for peer in 2u64..=27 {
        let mut heavy = orphan_of_weight(txid_n(48), ORPHAN_RESERVED_WEIGHT_PER_PEER);
        heavy.lock_time = LockTime::from_height(peer as u32).unwrap();
        let _ = o_wt.insert_from(heavy, miss_one_parent(txid_n(48)), Some(peer));
    }
    assert!(o_wt.contains_wtxid(&h_wt_w));
}

/// Core `ByPeerView`: per-peer eviction drops that peer's own oldest
/// announcement (`seq`), not a globally older orphan it only announced later.
#[test]
fn evict_one_from_peer_drops_peers_oldest_seq() {
    let mut o_seq = Orphanage::new();
    let shared_old = make_orphan(txid_n(60), 1);
    let shared_old_w = shared_old.compute_wtxid();
    let peer2_first = make_orphan(txid_n(61), 2);
    let peer2_first_w = peer2_first.compute_wtxid();
    assert!(o_seq.insert_from(shared_old, miss_one_parent(txid_n(60)), Some(1)));
    assert!(o_seq.insert_from(peer2_first, miss_one_parent(txid_n(61)), Some(2)));
    assert!(o_seq.add_announcer(&shared_old_w, 2));
    assert!(o_seq.evict_one_from_peer(2));
    assert!(!o_seq.has_announcer_for(&peer2_first_w, 2));
    assert!(o_seq.has_announcer_for(&shared_old_w, 2));
}

/// Deterministic xorshift, so the operation sequence is the same on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// An orphan spending `inputs` outputs of the parents in `parents`, with a
/// `pad`-byte output script, made unique by `n` (its lock time).
fn acct_orphan(parents: &[Txid], inputs: usize, pad: usize, n: u32) -> Transaction {
    let ins = (0..inputs)
        .map(|i| rbitcoin_consensus::testutil::tx_in_rbf(parents[i % parents.len()], i as u32))
        .collect();
    let mut tx = rbitcoin_consensus::testutil::tx_v2(
        ins,
        vec![rbitcoin_consensus::testutil::tx_out(
            1000,
            ScriptBuf::from_bytes(vec![0x6a; pad]),
        )],
    );
    tx.lock_time = LockTime::from_consensus(n);
    tx
}

/// Recompute every counter of `o` from its parked entries and compare.
fn assert_orphanage_accounting(o: &Orphanage, max_count: usize, peers: u64, step: usize, op: &str) {
    use std::collections::{BTreeMap, HashMap, HashSet};
    let ctx = format!("step {step} ({op})");
    let mut weight = 0u64;
    let mut latency = 0u64;
    let mut anon = 0usize;
    let mut peer_weight: HashMap<u64, u64> = HashMap::new();
    let mut peer_latency: HashMap<u64, u64> = HashMap::new();
    let mut peer_rows: HashMap<u64, Vec<(u64, bitcoin::Wtxid)>> = HashMap::new();
    let mut by_txid: BTreeMap<Txid, BTreeSet<bitcoin::Wtxid>> = BTreeMap::new();
    let mut by_parent: BTreeMap<Txid, BTreeSet<bitcoin::Wtxid>> = BTreeMap::new();
    for (w, e) in &o.by_wtxid {
        assert!(!e.missing.is_empty(), "{ctx}: parked with nothing missing");
        weight += e.weight;
        let input_score = (e.tx.input.len() / 10) as u64;
        if e.announcers.is_empty() {
            anon += 1;
        } else {
            latency += e.announcers.len() as u64 + input_score;
        }
        for (&p, &seq) in &e.announcers {
            *peer_weight.entry(p).or_default() += e.weight;
            *peer_latency.entry(p).or_default() += 1 + input_score;
            peer_rows.entry(p).or_default().push((seq, *w));
        }
        by_txid.entry(e.txid).or_default().insert(*w);
        for p in &e.missing {
            by_parent.entry(*p).or_default().insert(*w);
        }
    }
    assert_eq!(o.total_weight(), weight, "{ctx}: total weight");
    assert_eq!(o.total_latency_score(), latency, "{ctx}: total latency");
    assert_eq!(o.anon_count(), anon, "{ctx}: anonymous count");
    for p in 0..=peers {
        assert_eq!(
            o.peer_orphan_weight(p),
            peer_weight.get(&p).copied().unwrap_or(0),
            "{ctx}: weight of peer {p}"
        );
        assert_eq!(
            o.peer_latency_score(p),
            peer_latency.get(&p).copied().unwrap_or(0),
            "{ctx}: latency of peer {p}"
        );
        assert_eq!(
            o.has_announcer(p),
            peer_weight.contains_key(&p),
            "{ctx}: per-peer index of peer {p}"
        );
        assert!(
            o.peer_orphan_weight(p) <= ORPHAN_RESERVED_WEIGHT_PER_PEER,
            "{ctx}: peer {p} over its reserve"
        );
        let mut rows = peer_rows.remove(&p).unwrap_or_default();
        rows.sort();
        assert_eq!(o.peer_seq_rows(p), rows, "{ctx}: seq index of peer {p}");
    }
    let claims: Vec<u64> = o
        .by_wtxid
        .keys()
        .map(|w| o.claim_of(w))
        .filter(|&c| c != 0)
        .collect();
    let unique: HashSet<u64> = claims.iter().copied().collect();
    assert_eq!(
        unique.len(),
        claims.len(),
        "{ctx}: one claim token per entry"
    );
    let got_txid: BTreeMap<Txid, BTreeSet<bitcoin::Wtxid>> = o
        .by_txid
        .iter()
        .map(|(t, ws)| {
            let set: BTreeSet<_> = ws.iter().copied().collect();
            assert_eq!(set.len(), ws.len(), "{ctx}: duplicate in by_txid");
            (*t, set)
        })
        .collect();
    assert_eq!(got_txid, by_txid, "{ctx}: by_txid");
    let got_parent: BTreeMap<Txid, BTreeSet<bitcoin::Wtxid>> = o
        .by_parent
        .iter()
        .map(|(t, ws)| (*t, ws.iter().copied().collect()))
        .collect();
    assert_eq!(got_parent, by_parent, "{ctx}: by_parent");
    let fifo: HashSet<_> = o.fifo.iter().copied().collect();
    assert_eq!(fifo.len(), o.fifo.len(), "{ctx}: duplicate in fifo");
    assert_eq!(
        fifo,
        o.by_wtxid.keys().copied().collect::<HashSet<_>>(),
        "{ctx}: fifo"
    );
    assert!(o.len() <= max_count, "{ctx}: over the count cap");
    assert!(
        o.total_latency_score() <= DEFAULT_ORPHAN_MAX_LATENCY_SCORE,
        "{ctx}: over the latency cap"
    );
}

/// Every operation that parks, announces, claims, settles, evicts or removes
/// an orphan keeps the counters equal to a recount of the parked entries.
/// Two runs: a small count cap and few peers, so count and per-peer reserve
/// eviction run often, and the default limits with many peers and wide
/// orphans, so the latency cap runs.
#[test]
fn orphanage_counters_match_a_recount_after_every_operation() {
    for (seed, max_count, peers, wide) in [
        (0x2750_0001u64, 40usize, 7u64, false),
        (0x2750_0002u64, DEFAULT_ORPHAN_MAX_COUNT, 60u64, true),
    ] {
        let mut rng = Rng(seed);
        let mut o = Orphanage::with_limits(DEFAULT_ORPHAN_MAX_WEIGHT, max_count);
        let parents: Vec<Txid> = (1..=12u8).map(txid_n).collect();
        let mut made: Vec<Transaction> = Vec::new();
        let mut claims: Vec<(bitcoin::Wtxid, u64, Vec<Txid>)> = Vec::new();
        let mut now = 1_000_000u64;
        let mut latency_capped = false;
        for step in 0..6_000usize {
            let pick_peer = |r: &mut Rng| r.below(peers);
            // The wide run parks first, so the latency cap is reached.
            let op = if wide && step < 1_500 {
                [0, 1, 2, 5][rng.below(4) as usize]
            } else {
                rng.below(13)
            };
            let name;
            match op {
                0..=3 => {
                    name = "insert";
                    let k = 1 + rng.below(3) as usize;
                    let mut ps: Vec<Txid> = (0..k)
                        .map(|_| parents[rng.below(parents.len() as u64) as usize])
                        .collect();
                    ps.sort();
                    ps.dedup();
                    let inputs = if wide {
                        10 + rng.below(30) as usize
                    } else {
                        1 + rng.below(25) as usize
                    };
                    let pad = if !wide && rng.below(6) == 0 {
                        60_000
                    } else {
                        0
                    };
                    let tx = acct_orphan(&ps, inputs.max(ps.len()), pad, step as u32 + 1);
                    let missing: BTreeSet<Txid> = ps.iter().copied().collect();
                    let from = (rng.below(10) != 0).then(|| pick_peer(&mut rng));
                    made.push(tx.clone());
                    o.insert_from_at(tx, missing, from, now);
                }
                4 => {
                    name = "repark";
                    if let Some(tx) = made.get(rng.below(made.len() as u64 + 1) as usize) {
                        let ps: BTreeSet<Txid> =
                            tx.input.iter().map(|i| i.previous_output.txid).collect();
                        let from = Some(pick_peer(&mut rng));
                        o.insert_from_at(tx.clone(), ps, from, now);
                    }
                }
                5 => {
                    name = "add_announcer";
                    let keys: Vec<_> = o.by_wtxid.keys().copied().collect();
                    if !keys.is_empty() {
                        let w = keys[rng.below(keys.len() as u64) as usize];
                        o.add_announcer(&w, pick_peer(&mut rng));
                    }
                }
                6 => {
                    name = "remove_announcer";
                    let keys: Vec<_> = o.by_wtxid.keys().copied().collect();
                    if !keys.is_empty() {
                        let w = keys[rng.below(keys.len() as u64) as usize];
                        o.remove_announcer(&w, pick_peer(&mut rng));
                    }
                }
                7 => {
                    name = "erase_for_peer";
                    let p = pick_peer(&mut rng);
                    o.erase_for_peer(p);
                    assert!(!o.has_announcer(p), "step {step}: peer {p} still announces");
                }
                8 => {
                    name = "claim";
                    let p = parents[rng.below(parents.len() as u64) as usize];
                    let pooled_bit = rng.next();
                    for s in o.claim_children_of(&p, |t| {
                        t.to_byte_array()[0] as u64 & 7 == pooled_bit & 7
                    }) {
                        let ps: Vec<Txid> =
                            s.tx.input.iter().map(|i| i.previous_output.txid).collect();
                        claims.push((s.tx.compute_wtxid(), s.claim, ps));
                    }
                }
                9 => {
                    name = "finish";
                    if !claims.is_empty() {
                        let i = rng.below(claims.len() as u64) as usize;
                        let (w, claim, ps) = claims.swap_remove(i);
                        let outcome = match rng.below(3) {
                            0 => PromoteOutcome::Admitted,
                            1 => PromoteOutcome::Rejected,
                            _ => {
                                let m: BTreeSet<Txid> =
                                    ps.iter().copied().filter(|_| rng.below(2) == 0).collect();
                                PromoteOutcome::StillMissing(m)
                            }
                        };
                        let pooled_bit = rng.next();
                        if let Some(again) = o.finish_promote(&w, claim, outcome, |t| {
                            t.to_byte_array()[0] as u64 & 7 == pooled_bit & 7
                        }) {
                            claims.push((w, again.claim, ps));
                        }
                    }
                }
                10 => {
                    name = "erase_pooled_children";
                    let p = parents[rng.below(parents.len() as u64) as usize];
                    let peer = pick_peer(&mut rng);
                    let pooled_bit = rng.next();
                    o.erase_pooled_children(&p, peer, |t| {
                        t.to_byte_array()[1] as u64 & 3 == pooled_bit & 3
                    });
                }
                11 => {
                    name = "remove";
                    if !made.is_empty() {
                        let tx = &made[rng.below(made.len() as u64) as usize];
                        if rng.below(2) == 0 {
                            o.remove_wtxid(&tx.compute_wtxid());
                        } else {
                            o.erase_for_block(&[tx.compute_txid()]);
                        }
                    }
                }
                _ => {
                    name = "evict_or_expire";
                    if !wide && rng.below(4) == 0 {
                        now += ORPHAN_EXPIRE_MS / 3;
                        o.expire(now);
                    } else {
                        o.evict_one_from_peer(pick_peer(&mut rng));
                    }
                }
            }
            assert_orphanage_accounting(&o, max_count, peers, step, name);
            latency_capped |= o.total_latency_score() + 4 > DEFAULT_ORPHAN_MAX_LATENCY_SCORE;
        }
        assert_eq!(latency_capped, wide, "seed {seed:#x}: latency cap reached");
    }
}

/// A parent that `StillMissing` names for the first time and that is
/// already pooled re-delivers the orphan. That parent's own claim pass ran
/// before the orphan waited on it, so it set no `recheck`.
#[test]
fn still_missing_on_an_already_pooled_new_parent_redelivers_the_orphan() {
    let mut o = Orphanage::new();
    let p_a = txid_n(4);
    let p_b = txid_n(5);
    let tx = make_orphan(p_a, 7);
    let wtxid = tx.compute_wtxid();
    assert!(o.insert_from(tx, BTreeSet::from([p_a]), Some(3)));
    let claim = o.claim_children_of(&p_a, |_| false)[0].claim;
    assert!(o.claim_children_of(&p_b, |_| false).is_empty());

    let again = o
        .finish_promote(
            &wtxid,
            claim,
            PromoteOutcome::StillMissing(BTreeSet::from([p_b])),
            |t| *t == p_b,
        )
        .expect("a pooled new parent re-delivers the orphan");
    assert_eq!(again.claim, claim);
    assert_eq!(o.claim_of(&wtxid), claim);

    assert!(o
        .finish_promote(
            &wtxid,
            claim,
            PromoteOutcome::StillMissing(BTreeSet::from([p_b])),
            |_| false,
        )
        .is_none());
    assert_eq!(o.claim_of(&wtxid), 0, "settled without a new parent");
    assert_eq!(o.missing_of(&wtxid), Some(&BTreeSet::from([p_b])));
}
