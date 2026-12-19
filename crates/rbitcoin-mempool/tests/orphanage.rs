use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::transaction::Version;
use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, TxIn, TxOut, Witness};
use bitcoin::{Transaction, Txid};
use rbitcoin_mempool::orphanage::*;
use std::collections::BTreeSet;

fn txid_n(n: u8) -> Txid {
    Txid::from_byte_array([n; 32])
}

fn make_orphan(parent: Txid, mark: u8) -> Transaction {
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1000 + mark as u64),
            script_pubkey: ScriptBuf::new_p2wpkh(&bitcoin::WPubkeyHash::from_byte_array(
                [mark; 20],
            )),
        }],
    }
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
    let kids = o.take_children_of(&parent, |_| false);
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
    let kids = o.take_children_of(&p, |_| false);
    assert_eq!(kids.len(), 1);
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
    assert!(o.take_children_of(&txid_n(99), |_| false).is_empty());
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

/// Promote forgets the in-flight row for the gen it took (`promote_orphans_of`).
/// Gen 0 is not a take. A matching gen drops the announcer; a stale gen does not.
#[test]
fn forget_taken_gen_drops_only_the_matching_take() {
    let mut o = Orphanage::new();
    let parent = txid_n(4);
    let tx = make_orphan(parent, 7);
    let mut miss = BTreeSet::new();
    miss.insert(parent);
    assert!(o.insert_from(tx, miss, Some(3)));
    let taken = o.take_children_of(&parent, |_| false);
    assert_eq!(taken.len(), 1);
    let gen = taken[0].taken_gen;
    assert_ne!(gen, 0);
    o.forget_taken_gen(0);
    assert!(o.has_announcer(3), "gen 0 is not a take");
    o.forget_taken_gen(gen.wrapping_add(1));
    assert!(o.has_announcer(3), "a newer take must survive");
    o.forget_taken_gen(gen);
    assert!(!o.has_announcer(3), "the taken gen drops the in-flight row");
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
    let taken = linked.take_children_of(&parent, |_| false);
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
    let taken = o.take_children_of(&p, |t| *t == pooled_id);
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].tx.compute_txid(), other.compute_txid());
    assert!(o.contains_wtxid(&pooled.compute_wtxid()));
    assert!(o
        .by_parent
        .get(&p)
        .is_some_and(|set| set.len() == 1 && set.contains(&pooled.compute_wtxid())));
    assert!(o.take_children_of(&p, |_| false).len() == 1);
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

/// Core `p2p_opportunistic_1p1c.py:test_orphanage_dos_many`: announcement
/// fanout is capped at global latency score 3,000, evicting from the highest-
/// score peer so an honest peer's single orphan survives both shared-orphan
/// fanout and a single-peer flood.
#[test]
fn latency_score_cap_evicts_dosiest_peer_and_protects_honest_peer() {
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
    assert!(o.contains_wtxid(&honest_w));
    assert_eq!(total_anns(&o), 3_000);

    for i in 0u8..100 {
        let flood = make_orphan(txid_n(42), i);
        let _ = o.insert_from(flood, miss_one_parent(txid_n(42)), Some(1_000));
    }
    assert!(
        o.contains_wtxid(&honest_w),
        "honest peer's orphan must survive a doser's flood"
    );
    assert_eq!(total_anns(&o), 3_000);
}

/// Core `LimitOrphans` (`txorphanage.cpp`) has no unique-count cap and trims
/// the peer with the highest DoS score. Three peers parking 1,500 one-input
/// orphans each, inside their weight reserves, reach the count cap before the
/// latency-score cap; the room is taken from them, not from the honest
/// peer's single, oldest orphan.
#[test]
fn unique_orphan_flood_at_the_count_cap_keeps_the_honest_orphan() {
    fn orphan(parent: Txid, n: u32) -> Transaction {
        let mut tx = make_orphan(parent, 0);
        tx.lock_time = LockTime::from_height(1 + n).unwrap();
        // An empty output script keeps 1,500 orphans inside one reserve.
        tx.output[0].script_pubkey = ScriptBuf::new();
        tx
    }
    let mut o = Orphanage::new();
    let honest_parent = txid_n(50);
    let honest = orphan(honest_parent, 0);
    let honest_w = honest.compute_wtxid();
    assert!(o.insert_from(honest, miss_one_parent(honest_parent), Some(999)));
    let flood_parent = txid_n(51);
    let mut n = 1u32;
    for peer in 1u64..=3 {
        for _ in 0..1_500 {
            let _ = o.insert_from(
                orphan(flood_parent, n),
                miss_one_parent(flood_parent),
                Some(peer),
            );
            n += 1;
        }
        assert!(
            o.peer_orphan_weight(peer) <= ORPHAN_RESERVED_WEIGHT_PER_PEER,
            "the flood stays inside each peer's reserve"
        );
    }
    assert_eq!(
        o.len(),
        DEFAULT_ORPHAN_MAX_COUNT,
        "the flood reached the count cap"
    );
    assert!(
        o.contains_wtxid(&honest_w),
        "the honest peer's orphan must survive a flood that fills the count cap"
    );
}

/// High-input orphans contribute `vin.len() / 10` (deduplicated per unique
/// orphan globally, charged per peer) and DoS eviction compares normalized
/// memory usage and latency score so a heavy-weight peer is evicted ahead of a
/// peer with a few tiny orphans.
#[test]
fn latency_score_charges_inputs_and_dos_score_weighs_memory_and_latency() {
    let mut o = Orphanage::new();
    let parent = txid_n(43);

    // 300 distinct 100-input small orphans: each unique orphan adds
    // `100 / 10 = 10` input score plus 1 announcement (= 11), so 300 orphans
    // reach score 3,300 > 3,000 well under 3,000 announcements and 10.1M WU.
    let mut wide_orphans = Vec::new();
    for i in 0u16..300 {
        let mut tx = make_orphan(parent, (i & 0xff) as u8);
        tx.lock_time = LockTime::from_height(10_000 + i as u32).unwrap();
        for vout in 1u32..100 {
            tx.input.push(TxIn {
                previous_output: OutPoint { txid: parent, vout },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            });
        }
        wide_orphans.push(tx);
    }
    // 300 unique 100-input orphans = 300 * (10 + 1) = 3,300 > 3,000, even
    // though total announcements is only 300 and weight is well below 10.1M WU.
    for (idx, tx) in wide_orphans.iter().enumerate() {
        let peer = (idx / 10) as u64 + 1;
        let _ = o.insert_from(tx.clone(), miss_one_parent(parent), Some(peer));
    }
    assert!(
        o.len() < wide_orphans.len(),
        "input-count latency score must cap high-input orphans before 3,000 announcements: len={}",
        o.len()
    );

    // Now test Core `GetDosScore` dynamic per-peer divisor (`3000 / peer_count`):
    // 1. With 62 peers (peer_allowance = 3000 / 62 ~= 48.4), 60 fanout peers
    //    at latency 50 (50 / 48.4 = 103.3%) outrank a peer at 100% memory
    //    reserve (1 x 404k WU, latency 1) and are trimmed first; the reserve
    //    peer survives!
    let mut o2 = Orphanage::new();
    let heavy_parent = txid_n(44);
    let heavy = orphan_of_weight(heavy_parent, ORPHAN_RESERVED_WEIGHT_PER_PEER);
    let heavy_w = heavy.compute_wtxid();
    assert!(o2.insert_from(heavy, miss_one_parent(heavy_parent), Some(1)));

    let tiny_parent = txid_n(45);
    let tiny1 = make_orphan(tiny_parent, 1);
    let tiny2 = make_orphan(tiny_parent, 2);
    let tiny1_w = tiny1.compute_wtxid();
    let tiny2_w = tiny2.compute_wtxid();
    assert!(o2.insert_from(tiny1, miss_one_parent(tiny_parent), Some(2)));
    assert!(o2.insert_from(tiny2, miss_one_parent(tiny_parent), Some(2)));

    let shared: Vec<_> = (0u8..50).map(|i| make_orphan(txid_n(46), i)).collect();
    for tx in &shared {
        let _ = o2.insert_from(tx.clone(), miss_one_parent(txid_n(46)), Some(100));
    }
    for peer in 101u64..160 {
        for tx in &shared {
            let _ = o2.add_announcer(&tx.compute_wtxid(), peer);
        }
    }
    assert!(
        o2.contains_wtxid(&heavy_w),
        "with 62 peers, 50-score fanout peers exceed Core allowance (3000/62) and must be evicted ahead of a 100%-reserve peer"
    );
    assert!(o2.contains_wtxid(&tiny1_w));
    assert!(o2.contains_wtxid(&tiny2_w));

    // 2. When global weight cap triggers with 25 peers at 100% memory reserve
    //    plus 1 honest peer with 1 tiny orphan, DoS-score eviction trims a
    //    100%-memory peer rather than the honest peer's older tiny orphan.
    let mut o3 = Orphanage::new();
    let honest3 = make_orphan(txid_n(49), 1);
    let honest3_w = honest3.compute_wtxid();
    assert!(o3.insert_from(honest3, miss_one_parent(txid_n(49)), Some(1)));
    for peer in 2u64..=27 {
        let mut heavy = orphan_of_weight(txid_n(48), ORPHAN_RESERVED_WEIGHT_PER_PEER);
        heavy.lock_time = LockTime::from_height(peer as u32).unwrap();
        let _ = o3.insert_from(heavy, miss_one_parent(txid_n(48)), Some(peer));
    }
    assert!(
        o3.contains_wtxid(&honest3_w),
        "honest peer's older tiny orphan must survive 26 heavy-weight peers filling the weight cap"
    );
}

/// Claude Bug #3: two doser peers staying inside their 404k WU per-peer weight
/// reserves by parking 1,500 minimal orphans each (3,000 total) must NOT evict
/// an honest peer's older single orphan via FIFO when `max_count` is reached;
/// DoS-score eviction must trim the dosers instead.
#[test]
fn two_dosers_cannot_evict_honest_peer_at_unique_count_cap() {
    let mut o = Orphanage::new();
    let honest = make_orphan(txid_n(50), 1);
    let honest_w = honest.compute_wtxid();
    assert!(o.insert_from(honest, miss_one_parent(txid_n(50)), Some(1)));

    for doser in [2u64, 3u64] {
        for i in 0u32..1_550 {
            let mut tx = make_orphan(txid_n(51 + doser as u8), (i & 0xff) as u8);
            tx.lock_time = LockTime::from_height(50_000 + i).unwrap();
            let _ = o.insert_from(tx, miss_one_parent(txid_n(51 + doser as u8)), Some(doser));
        }
    }
    assert!(
        o.contains_wtxid(&honest_w),
        "honest peer's single orphan must survive 2 dosers flooding 3,100 minimal orphans inside their weight reserves"
    );
    assert!(o.len() <= DEFAULT_ORPHAN_MAX_COUNT);
}

/// Cancelling a failed 1p1c child removes it from the orphanage and also marks
/// any in-flight `take_children_of` record dropped so concurrent promotion
/// cannot re-park it.
#[test]
fn cancel_and_remove_wtxid_prevents_inflight_take_repark() {
    let mut o = Orphanage::new();
    let parent = txid_n(47);
    let tx = make_orphan(parent, 1);
    let wtxid = tx.compute_wtxid();
    assert!(o.insert_from(tx, miss_one_parent(parent), Some(5)));
    let taken = o.take_children_of(&parent, |_| false);
    assert_eq!(taken.len(), 1);
    assert!(o.cancel_and_remove_wtxid(&wtxid).is_none());
    assert!(!o.has_announcer(5));
}
