use std::collections::BTreeSet;

use rbitcoin_net::tx_relay::parent_req::*;
use rbitcoin_net::tx_relay::{
    GETDATA_TX_INTERVAL_SECS, MAX_PARENTS_PER_PARK, MAX_PEER_TX_REQUEST_IN_FLIGHT,
    NONPREF_PEER_TX_DELAY_SECS, OVERLOADED_PEER_TX_DELAY_SECS, TXID_RELAY_DELAY_SECS,
};

#[test]
fn txid_parent_already_have_does_not_follow_another_peers_wtxid() {
    let mut t = ParentTracker::new();
    let hash = [0xcd; 32];
    t.schedule(hash, 2, true, 1_000);
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, true),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(3, true), hash, 1_000, true),
        ParentNote::Deferred
    );
    let now = 1_000 + GETDATA_TX_INTERVAL_SECS;
    let mut saw_txid = false;
    let dropped = t.take_due(2, now, |h, wtxid, orphan_parent| {
        assert_eq!(*h, hash);
        assert!(!wtxid, "txid parent is checked as a txid");
        assert!(
            orphan_parent,
            "scheduled parent is flagged as orphan_parent"
        );
        saw_txid = true;
        ParentHave::Have
    });
    assert!(saw_txid);
    assert!(
        dropped.is_empty(),
        "a txid parent already in the mempool is not requested"
    );
    let follow = t.take_due(3, now, |_, wtxid, orphan_parent| {
        assert!(wtxid, "wtxid follow-up is not checked as a txid");
        assert!(!orphan_parent);
        ParentHave::Need
    });
    assert_eq!(follow.len(), 1);
    assert!(follow[0].wtxid);
}

/// Core `NONPREF_PEER_TX_DELAY`: a non-preferred (inbound) announcer is not
/// asked at once, so a preferred announcer that arrives within the delay
/// gets the request. Alone, the inbound announcer is asked when the delay
/// ends, and a second announcement from it does not skip the delay.
#[test]
fn non_preferred_announcer_waits_for_a_preferred_one() {
    let mut t = ParentTracker::new();
    let hash = [0x77; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, false), hash, 1_000, true),
        ParentNote::Deferred
    );
    assert_eq!(
        t.note_inv(InvSource::new(1, false), hash, 1_001, true),
        ParentNote::Deferred
    );
    assert!(t.take_due(1, 1_001, |_, _, _| ParentHave::Need).is_empty());
    assert_eq!(
        t.note_inv(InvSource::new(2, true), hash, 1_001, true),
        ParentNote::RequestNow
    );
    assert!(
        t.take_due(1, 1_000 + NONPREF_PEER_TX_DELAY_SECS, |_, _, _| {
            ParentHave::Need
        })
        .is_empty(),
        "the preferred announcer holds the request"
    );

    let mut t = ParentTracker::new();
    let alone = [0x78; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, false), alone, 2_000, true),
        ParentNote::Deferred
    );
    assert!(t
        .take_due(1, 2_000 + NONPREF_PEER_TX_DELAY_SECS - 1, |_, _, _| {
            ParentHave::Need
        })
        .is_empty());
    let due = t.take_due(1, 2_000 + NONPREF_PEER_TX_DELAY_SECS, |_, _, _| {
        ParentHave::Need
    });
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].hash, alone);
    assert!(due[0].wtxid);
}

/// Core `TxRequestTracker::GetRequestable` returns a peer's due
/// announcements in announcement order, so a parent announced before its
/// child is asked first. That holds within one second, across sweeps capped
/// at [`MAX_PARENTS_PER_PARK`], and when an older row became due later than
/// a newer one.
#[test]
fn due_rows_are_asked_in_announcement_order() {
    let mut t = ParentTracker::new();
    let n = MAX_PARENTS_PER_PARK as u32 + 20;
    let burst: Vec<[u8; 32]> = (0..n).rev().map(shared_hash).collect();
    for hash in &burst {
        assert_eq!(
            t.note_inv(InvSource::new(1, false), *hash, 1_000, true),
            ParentNote::Deferred
        );
    }
    let due = 1_000 + NONPREF_PEER_TX_DELAY_SECS;
    let mut asked: Vec<[u8; 32]> = t
        .take_due(1, due, |_, _, _| ParentHave::Need)
        .into_iter()
        .map(|d| d.hash)
        .collect();
    assert_eq!(asked.len(), MAX_PARENTS_PER_PARK);
    asked.extend(
        t.take_due(1, due, |_, _, _| ParentHave::Need)
            .into_iter()
            .map(|d| d.hash),
    );
    assert_eq!(asked, burst);

    let mut t = ParentTracker::new();
    let from = InvSource {
        wtxid_peers: true,
        ..InvSource::new(1, false)
    };
    let (older, newer) = ([0xb0; 32], [0xa0; 32]);
    assert_eq!(t.note_inv(from, older, 1_000, false), ParentNote::Deferred);
    assert_eq!(t.note_inv(from, newer, 1_000, true), ParentNote::Deferred);
    let both = 1_000 + NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS;
    let order: Vec<[u8; 32]> = t
        .take_due(1, both, |_, _, _| ParentHave::Need)
        .into_iter()
        .map(|d| d.hash)
        .collect();
    assert_eq!(order, vec![older, newer]);
}

/// A new announcement is not asked at once while an older row of the same
/// peer is already due: the next sweep asks both, oldest first.
#[test]
fn new_announcement_does_not_overtake_an_older_due_row() {
    let mut t = ParentTracker::new();
    let (older, newer) = ([0xee; 32], [0x11; 32]);
    assert_eq!(
        t.note_inv(InvSource::new(2, true), older, 1_000, true),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(1, true), older, 1_000, true),
        ParentNote::Deferred
    );
    t.note_not_found(2, [older]);
    assert_eq!(
        t.note_inv(InvSource::new(1, true), newer, 1_001, true),
        ParentNote::Deferred
    );
    assert_eq!(
        t.note_inv(InvSource::new(1, true), newer, 1_001, true),
        ParentNote::Deferred,
        "announcing again does not jump the queue either"
    );
    let order: Vec<[u8; 32]> = t
        .take_due(1, 1_001, |_, _, _| ParentHave::Need)
        .into_iter()
        .map(|d| d.hash)
        .collect();
    assert_eq!(order, vec![older, newer]);
    assert_indexes_match_rows(&t);
}

/// Announcement order is per peer. One peer's due backlog does not hold
/// another peer's request, and each peer is asked in its own order.
#[test]
fn announcement_order_is_kept_per_peer() {
    let mut t = ParentTracker::new();
    let from_a: Vec<[u8; 32]> = [0xa3, 0xa2, 0xa1].map(|b| [b; 32]).to_vec();
    let from_c: Vec<[u8; 32]> = [0xc1, 0xc3, 0xc2].map(|b| [b; 32]).to_vec();
    for (a, c) in from_a.iter().zip(&from_c) {
        assert_eq!(
            t.note_inv(InvSource::new(1, false), *a, 1_000, true),
            ParentNote::Deferred
        );
        assert_eq!(
            t.note_inv(InvSource::new(3, false), *c, 1_000, true),
            ParentNote::Deferred
        );
    }
    let due = 1_000 + NONPREF_PEER_TX_DELAY_SECS;
    assert_eq!(
        t.note_inv(InvSource::new(2, true), [0xb1; 32], due, true),
        ParentNote::RequestNow,
        "peer 1's due rows do not hold peer 2"
    );
    let asked = |t: &mut ParentTracker, peer| -> Vec<[u8; 32]> {
        t.take_due(peer, due, |_, _, _| ParentHave::Need)
            .into_iter()
            .map(|d| d.hash)
            .collect()
    };
    assert_eq!(asked(&mut t, 3), from_c);
    assert_eq!(asked(&mut t, 1), from_a);
    assert_indexes_match_rows(&t);
}

/// Core `AddTxAnnouncement` adds its delays. A peer with a full request
/// window and no relay permission that announces by txid while a
/// wtxid-relay peer is connected waits for both, and for the
/// non-preferred delay on top when it is not preferred.
#[test]
fn announcement_delays_add_up() {
    for (preferred, wait) in [
        (true, TXID_RELAY_DELAY_SECS + OVERLOADED_PEER_TX_DELAY_SECS),
        (
            false,
            NONPREF_PEER_TX_DELAY_SECS + TXID_RELAY_DELAY_SECS + OVERLOADED_PEER_TX_DELAY_SECS,
        ),
    ] {
        let mut t = ParentTracker::new();
        let full = InvSource::new(1, true);
        for i in 0..MAX_PEER_TX_REQUEST_IN_FLIGHT as u32 {
            assert_eq!(
                t.note_inv(full, shared_hash(i), 1_000, true),
                ParentNote::RequestNow
            );
        }
        let from = InvSource {
            wtxid_peers: true,
            ..InvSource::new(1, preferred)
        };
        let hash = [0x79; 32];
        assert_eq!(t.note_inv(from, hash, 1_000, false), ParentNote::Deferred);
        assert!(
            t.take_due(1, 1_000 + wait - 1, |_, _, _| ParentHave::Need)
                .is_empty(),
            "preferred={preferred}: asked before {wait}s"
        );
        let due = t.take_due(1, 1_000 + wait, |_, _, _| ParentHave::Need);
        assert_eq!(due.len(), 1, "preferred={preferred}: due at {wait}s");
        assert_eq!(due[0].hash, hash);
        assert!(!due[0].wtxid);
    }
}

#[test]
fn inflight_wtxid_of_the_same_hash_is_not_requested_again_as_txid() {
    let mut t = ParentTracker::new();
    let inflight = [0x11; 32];
    let missing = [0x22; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), inflight, 1_000, true),
        ParentNote::RequestNow
    );
    t.schedule(inflight, 2, false, 1_000);
    t.schedule(missing, 2, false, 1_000);
    let due = t.take_due(2, 1_000, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "the in-flight hash must not join this getdata"
    );
    assert_eq!(due[0].hash, missing);
    assert!(!due[0].wtxid, "the other parent stays a txid request");
}

/// RAM bound: rows stop at the per-peer cap, and a peer's rows and index
/// entries leave with it, so the table is at most the cap times the live
/// sessions. A hash one peer announced holds one announcement, not spare
/// capacity.
#[test]
fn rows_are_bounded_per_live_peer() {
    let mut t = ParentTracker::new();
    let peers = 3u64;
    for p in 0..peers {
        for i in 0..=MAX_PARENT_ANN_PER_PEER as u32 {
            let mut h = [0u8; 32];
            h[0] = p as u8;
            h[1..5].copy_from_slice(&i.to_le_bytes());
            t.note_inv(
                InvSource::new(p, true),
                h,
                1_000 + u64::from(i / 1_000),
                true,
            );
        }
    }
    assert_eq!(t.announcements, peers as usize * MAX_PARENT_ANN_PER_PEER);
    assert!(t.by_hash.iter().all(|(_, slot)| slot.anns.capacity() == 1));
    for p in 0..peers {
        t.forget_peer(p);
    }
    assert_eq!(t.announcements, 0);
    assert!(t.by_hash.is_empty());
    assert!(t.due_by_peer.is_empty() && t.inflight_by_peer.is_empty());
    assert!(t.inflight_exp_by_peer.is_empty());
    assert!(t.hashes_by_peer.is_empty() && t.ann_per_peer.is_empty());
    assert!(t.sessions.is_empty());
}

fn shared_hash(i: u32) -> [u8; 32] {
    let mut h = [0xa5; 32];
    h[..4].copy_from_slice(&i.to_le_bytes());
    h
}

/// Peer 0 holds the request for every hash and every other peer waits on it.
fn tracker_with_shared_hashes(peers: u64, hashes: u32) -> ParentTracker {
    let mut t = ParentTracker::new();
    for p in 0..peers {
        let from = InvSource {
            relay_perm: true,
            ..InvSource::new(p, true)
        };
        for i in 0..hashes {
            let note = t.note_inv(from, shared_hash(i), 1_000 + p.min(1), true);
            let want = if p == 0 {
                ParentNote::RequestNow
            } else {
                ParentNote::Deferred
            };
            assert_eq!(note, want);
        }
    }
    t.by_hash.take_steps();
    t
}

/// With no process-wide cap, every live peer can wait on the same hashes.
/// The peer that holds their requests going away, its notfounds, and a
/// heartbeat over hashes another peer is asking for all run under the
/// tracker mutex. The first two fetch the rows of a hash at most eight
/// times per hash, not once per waiter, and a subsequent heartbeat after
/// deferral fetches zero entries for hashes another peer is being asked for.
/// Pins fetches (`Slots` charges each one the slot's row count), not time.
#[test]
fn work_on_shared_hashes_is_linear_in_rows() {
    let (peers, hashes) = (40u64, 400u32);
    let rows = peers * u64::from(hashes);

    let mut t = tracker_with_shared_hashes(peers, hashes);
    t.forget_peer(0);
    let read = t.by_hash.take_steps();
    assert!(
        read <= 8 * rows,
        "the holder leaving read {read} rows for {rows} announcements"
    );
    let got = t.take_due(1, 1_002, |_, _, _| ParentHave::Need);
    assert_eq!(
        got.len(),
        MAX_PARENTS_PER_PARK,
        "a waiter is asked once the holder is gone"
    );
    for p in 2..peers {
        t.take_due(p, 1_002, |_, _, _| ParentHave::Need);
    }
    t.by_hash.take_steps();
    let blocked = t.take_due(peers - 1, 1_003, |_, _, _| ParentHave::Need);
    assert!(
        blocked.is_empty(),
        "every hash is in flight at another peer"
    );
    assert_eq!(
        t.by_hash.take_steps(),
        0,
        "a heartbeat after deferral skips hashes another peer is asked for"
    );

    let mut t = tracker_with_shared_hashes(peers, hashes);
    t.note_not_found(0, (0..hashes).map(shared_hash));
    let read = t.by_hash.take_steps();
    assert!(
        read <= 8 * rows,
        "the holder's notfounds read {read} rows for {rows} announcements"
    );
    assert_eq!(
        t.take_due(1, 1_002, |_, _, _| ParentHave::Need).len(),
        MAX_PARENTS_PER_PARK,
        "a waiter is asked after the notfound"
    );
}

/// Every waiting row has one due entry at its `due_at`, every requested row
/// has one in-flight entry at its `requested_until`, and a slot's
/// `inflight_until` is its earliest request.
fn assert_indexes_match_rows(t: &ParentTracker) {
    let mut due = BTreeSet::new();
    let mut inflight = BTreeSet::new();
    let mut rows = 0;
    for (hash, slot) in t.by_hash.iter() {
        assert!(!slot.anns.is_empty(), "an empty slot is removed");
        assert_eq!(
            slot.inflight_until.map(|until| until.get()),
            slot.anns.iter().filter_map(|a| a.requested_until).min(),
        );
        for a in &slot.anns {
            rows += 1;
            match (a.requested_until, a.due_at) {
                (Some(exp), None) => assert!(inflight.insert((a.peer, exp, *hash, a.wtxid))),
                (None, Some(at)) => assert!(due.insert((a.peer, at, a.seq, *hash, a.wtxid))),
                (None, None) => assert!(a.failed, "a row waits, is asked, or failed"),
                (Some(_), Some(_)) => panic!("a requested row is not also waiting"),
            }
        }
    }
    assert_eq!(rows, t.announcements);
    let entries = |index: &TimeIndex| -> BTreeSet<(u64, u64, [u8; 32], bool)> {
        index
            .iter()
            .flat_map(|(peer, rows)| {
                rows.iter()
                    .map(move |(at, h, wtxid)| (*peer, *at, *h, *wtxid))
            })
            .collect()
    };
    let due_entries: BTreeSet<(u64, u64, u64, [u8; 32], bool)> = t
        .due_by_peer
        .iter()
        .flat_map(|(peer, rows)| {
            rows.iter()
                .map(move |(at, seq, h, wtxid)| (*peer, *at, *seq, *h, *wtxid))
        })
        .collect();
    assert_eq!(due_entries, due);
    assert_eq!(entries(&t.inflight_by_peer), inflight);
    assert!(t.due_by_peer.values().all(|rows| !rows.is_empty()));
    assert!(t.inflight_by_peer.values().all(|rows| !rows.is_empty()));
    let exp_entries: BTreeSet<(u64, u64, [u8; 32], bool)> = t
        .inflight_exp_by_peer
        .iter()
        .flat_map(|(peer, by_hash)| {
            assert!(!by_hash.is_empty());
            by_hash.iter().flat_map(move |(h, exps)| {
                assert!(exps.txid.is_some() || exps.wtxid.is_some());
                [(false, exps.txid), (true, exps.wtxid)]
                    .into_iter()
                    .filter_map(move |(wtxid, exp)| exp.map(|at| (*peer, at, *h, wtxid)))
            })
        })
        .collect();
    assert_eq!(exp_entries, inflight);
}

/// A fixed sequence of mixed calls over a few peers and hashes, so one
/// peer holds a txid row and a wtxid row for the same hash and requests
/// end every way they can. The indexes and each slot's earliest request
/// match the rows after every call.
#[test]
fn indexes_match_rows_after_every_call() {
    let mut t = ParentTracker::new();
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    };
    let hash = |i: u64| [i as u8 + 1; 32];
    let mut now = 1_000u64;
    let mut asked = 0usize;
    for _ in 0..6_000 {
        let (peer, h) = (next(6), hash(next(8)));
        match next(10) {
            0..=2 => {
                t.note_inv(InvSource::new(peer, next(2) == 0), h, now, next(2) == 0);
            }
            3 => t.schedule(h, peer, next(2) == 0, now + next(5)),
            4 => t.note_not_found(peer, [h]),
            5 | 6 => {
                let have = match next(7) {
                    0 => ParentHave::Have,
                    1 => ParentHave::Reconsiderable,
                    _ => ParentHave::Need,
                };
                asked += t.take_due(peer, now, |_, _, _| have).len();
            }
            7 => t.resolve(Some(peer), [h, hash(next(8))], next(3) == 0),
            8 if next(4) == 0 => t.forget_peer(peer),
            _ => now += next(25),
        }
        assert_indexes_match_rows(&t);
    }
    assert!(asked > 100, "the sequence asks peers: {asked}");
    for peer in 0..6 {
        t.forget_peer(peer);
    }
    assert!(
        t.by_hash.is_empty()
            && t.due_by_peer.is_empty()
            && t.inflight_by_peer.is_empty()
            && t.inflight_exp_by_peer.is_empty()
    );
}

/// Neighborhood of schedule / rearm / select / forget that the parent
/// GETDATA journey already reaches.
#[test]
fn parent_tracker_schedule_rearm_select_neighborhood() {
    let hash = [0xab; 32];
    let mut t = ParentTracker::new();
    t.schedule(hash, 1, true, 1_000);
    t.schedule(hash, 2, true, 1_000);
    assert_eq!(t.announcements, 2, "a second peer's txid row is kept");
    assert!(!t.by_hash.is_empty());

    let mut t = ParentTracker::new();
    assert_eq!(
        t.note_inv(InvSource::new(1, false), hash, 1_000, true),
        ParentNote::Deferred
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, true), hash, 1_000, false),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(
            InvSource::new(1, false),
            hash,
            1_000 + NONPREF_PEER_TX_DELAY_SECS,
            true
        ),
        ParentNote::RequestNow,
        "a wtxid waiter is not blocked by another peer's txid request"
    );

    let mut t = ParentTracker::new();
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, true),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, true), hash, 1_000, true),
        ParentNote::Deferred
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, true), hash, 1_000, true),
        ParentNote::Deferred,
        "another in-flight wtxid keeps this announcer waiting"
    );

    let mut t = ParentTracker::new();
    t.schedule(hash, 1, true, 1_000);
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, false),
        ParentNote::RequestNow,
        "reqtime equal to now is due"
    );

    let mut t = ParentTracker::new();
    let other = [0xcd; 32];
    t.note_inv(InvSource::new(1, true), hash, 1_000, true);
    t.note_inv(InvSource::new(1, true), other, 1_000, true);
    let (peer, exp, wtxid) = t.inflight_peers(&hash)[0];
    t.fail_inflight(&hash, peer, exp, wtxid);
    assert!(t.slot_all_failed(&hash));
    assert!(!t.slot_all_failed(&other));
    assert!(!t.slot_all_failed(&[0xff; 32]));
    assert_eq!(t.ann_per_peer.get(&1).copied(), Some(2));
    t.remove_hash(&hash);
    assert_eq!(t.ann_per_peer.get(&1).copied(), Some(1));
    assert!(t.hashes_by_peer.get(&1).is_some_and(|s| s.contains(&other)));

    let mut t = ParentTracker::new();
    t.note_inv(InvSource::new(1, true), hash, 1_000, true);
    t.schedule(hash, 1, true, 1_000);
    t.drop_kind_matching(&hash, true, ParentHave::Have);
    assert!(
        t.hashes_by_peer.get(&1).is_some_and(|s| s.contains(&hash)),
        "the remaining txid row still owns the hash"
    );

    // `drop_kind_matching(&hash, false, ParentHave::Reconsiderable)` drops ordinary
    // txid inv rows while preserving orphan-parent txid rows for the same hash.
    let mut t = ParentTracker::new();
    t.note_inv(InvSource::new(1, false), hash, 1_000, false);
    t.schedule(hash, 2, false, 1_000);
    t.drop_kind_matching(&hash, false, ParentHave::Reconsiderable);
    assert!(!t.hashes_by_peer.get(&1).is_some_and(|s| s.contains(&hash)));
    assert!(t.hashes_by_peer.get(&2).is_some_and(|s| s.contains(&hash)));
    assert_eq!(t.select(2, 1_000, &hash), Some((false, true)));

    let mut t = ParentTracker::new();
    t.note_inv(InvSource::new(1, true), hash, 2_000, true);
    t.by_hash.get_mut(&hash).unwrap().anns[0].failed = true;
    t.by_hash.get_mut(&hash).unwrap().anns[0].requested_until = None;
    t.by_hash.get_mut(&hash).unwrap().anns[0].due_at = None;
    assert_eq!(
        t.note_inv(InvSource::new(2, false), hash, 2_000, true),
        ParentNote::Deferred
    );
    assert_eq!(
        t.select(2, 2_000 + NONPREF_PEER_TX_DELAY_SECS, &hash),
        Some((true, false)),
        "a failed preferred announcer does not block a due inbound"
    );

    let mut t = ParentTracker::new();
    t.note_inv(InvSource::new(1, true), hash, 3_000, true);
    t.by_hash.get_mut(&hash).unwrap().anns[0].reqtime = 3_000 + NONPREF_PEER_TX_DELAY_SECS + 10;
    t.by_hash.get_mut(&hash).unwrap().anns[0].requested_until = None;
    t.by_hash.get_mut(&hash).unwrap().anns[0].due_at =
        Some(3_000 + NONPREF_PEER_TX_DELAY_SECS + 10);
    t.note_inv(InvSource::new(2, false), hash, 3_000, true);
    assert_eq!(
        t.select(2, 3_000 + NONPREF_PEER_TX_DELAY_SECS, &hash),
        Some((true, false)),
        "a preferred announcer still in its delay does not win"
    );

    let mut t = ParentTracker::new();
    t.note_inv(InvSource::new(1, true), hash, 4_000, true);
    let mut pulled = 0usize;
    t.note_not_found(
        1,
        std::iter::once(hash).chain(
            std::iter::repeat_with(|| {
                pulled += 1;
                other
            })
            .take(100),
        ),
    );
    assert_eq!(
        pulled, 0,
        "note_not_found stops immediately after the peer's last in-flight request completes"
    );
    t.note_not_found(
        1,
        std::iter::repeat_with(|| {
            pulled += 1;
            hash
        })
        .take(100),
    );
    assert_eq!(
        pulled, 0,
        "note_not_found pulls no items when the peer has zero in-flight requests"
    );
}

#[test]
fn try_schedule_orphan_parents_reuses_existing_txid_rows_at_cap() {
    let mut t = ParentTracker::new();
    let peer = 7;
    let other_peer = 8;
    let now = 5_000;
    let existing_ordinary = [0x11; 32];
    let existing_failed = [0x12; 32];
    let existing_wtxid = [0x22; 32];
    let new_parent = [0x33; 32];

    // 1. Ordinary delayed txid row (`orphan_parent = false`, delayed by NONPREF_PEER_TX_DELAY_SECS).
    assert_eq!(
        t.note_inv(InvSource::new(peer, false), existing_ordinary, now, false),
        ParentNote::Deferred
    );
    // 2. Failed ordinary txid row (kept alive in the slot by `other_peer`).
    assert_eq!(
        t.note_inv(InvSource::new(peer, true), existing_failed, now, false),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(
            InvSource::new(other_peer, true),
            existing_failed,
            now,
            false
        ),
        ParentNote::Deferred
    );
    t.note_not_found(peer, [existing_failed]);
    // 3. A wtxid row (does NOT satisfy a txid parent ask).
    t.note_inv(InvSource::new(peer, true), existing_wtxid, now, true);
    for i in 0..(MAX_PARENT_ANN_PER_PEER - 4) as u32 {
        let mut h = [0x99; 32];
        h[..4].copy_from_slice(&i.to_le_bytes());
        t.schedule(h, peer, true, now);
    }
    assert_eq!(
        t.ann_per_peer.get(&peer).copied(),
        Some(MAX_PARENT_ANN_PER_PEER - 1)
    );
    assert_indexes_match_rows(&t);

    // Slow path (`current + missing.len() > MAX_PARENT_ANN_PER_PEER`): only
    // `new_parent` needs a new slot, AND both existing txid rows must be
    // upgraded (`orphan_parent = true`, `failed = false`, `due_at = Some(now)`).
    assert!(
        t.try_schedule_orphan_parents(
            [existing_ordinary, existing_failed, new_parent].into_iter(),
            peer,
            true,
            now
        ),
        "only one new row is needed when the other parents already have txid rows"
    );
    assert_eq!(
        t.ann_per_peer.get(&peer).copied(),
        Some(MAX_PARENT_ANN_PER_PEER)
    );
    for h in [existing_ordinary, existing_failed, new_parent] {
        let ann = t
            .by_hash
            .get(&h)
            .unwrap()
            .anns
            .iter()
            .find(|a| a.peer == peer && !a.wtxid)
            .expect("peer txid row present");
        assert!(
            ann.orphan_parent,
            "existing row must be upgraded to orphan_parent"
        );
        assert!(!ann.failed, "failed row must be re-armed");
        assert_eq!(
            ann.due_at,
            Some(now),
            "row must be due at orphan-parent reqtime"
        );
    }
    assert_indexes_match_rows(&t);

    // Zero new rows needed when all missing parents already have txid rows.
    assert!(
        t.try_schedule_orphan_parents(
            [existing_ordinary, existing_failed, new_parent].into_iter(),
            peer,
            true,
            now
        ),
        "zero new rows are needed when all missing parents already have txid rows"
    );
    assert_eq!(
        t.ann_per_peer.get(&peer).copied(),
        Some(MAX_PARENT_ANN_PER_PEER)
    );
    assert_indexes_match_rows(&t);

    assert!(
        !t.try_schedule_orphan_parents([existing_wtxid].into_iter(), peer, true, now),
        "a wtxid row does not satisfy a txid parent ask at the cap"
    );
    assert_eq!(
        t.ann_per_peer.get(&peer).copied(),
        Some(MAX_PARENT_ANN_PER_PEER)
    );
    assert_indexes_match_rows(&t);
}

/// Core `MakeCompleted` (`txrequest.cpp`): a notfound that ends the last
/// open announcement of a hash removes every announcement of it, and its
/// charge against the announcer's cap. A later announcement of the same
/// hash is asked again.
#[test]
fn notfound_from_the_only_announcer_completes_the_hash() {
    let mut t = ParentTracker::new();
    let hash = [0x5a; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, true),
        ParentNote::RequestNow
    );
    assert_eq!(t.ann_per_peer.get(&1).copied(), Some(1));
    t.note_not_found(1, [hash]);
    assert!(!t.by_hash.contains_key(&hash));
    assert_eq!(t.ann_per_peer.get(&1), None);
    assert_eq!(t.announcements, 0);
    assert!(!t.hashes_by_peer.get(&1).is_some_and(|s| s.contains(&hash)));

    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_001, true),
        ParentNote::RequestNow,
        "announced again, the hash is asked again"
    );

    // A peer that answers notfound for everything it announced never
    // reaches its cap.
    let mut t = ParentTracker::new();
    for i in 0..(MAX_PARENT_ANN_PER_PEER as u32 + 10) {
        let mut h = [0x6b; 32];
        h[..4].copy_from_slice(&i.to_be_bytes());
        assert_eq!(
            t.note_inv(InvSource::new(1, true), h, 1_000, true),
            ParentNote::RequestNow,
            "announcement {i}"
        );
        t.note_not_found(1, [h]);
    }
    assert!(!t.peer_at_cap(1));
    assert_eq!(t.ann_per_peer.get(&1), None);
}

/// While another announcer of the hash is still open, the failed row stays
/// and keeps counting against its peer's cap, as a COMPLETED announcement
/// does in Core. The same peer announcing again is not asked again. When
/// the second announcer fails too, the hash and both charges go, and the
/// next announcement is asked.
#[test]
fn notfound_keeps_the_row_while_another_announcer_is_open() {
    let mut t = ParentTracker::new();
    let hash = [0x7c; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, true),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, true), hash, 1_000, true),
        ParentNote::Deferred
    );
    t.note_not_found(1, [hash]);
    assert!(t.by_hash.contains_key(&hash));
    assert_eq!(t.ann_per_peer.get(&1).copied(), Some(1));
    assert_eq!(t.ann_per_peer.get(&2).copied(), Some(1));
    assert_ne!(
        t.note_inv(InvSource::new(1, true), hash, 1_001, true),
        ParentNote::RequestNow,
        "the peer that answered notfound is not asked again"
    );

    let asked = t.take_due(2, 1_001, |_, _, _| ParentHave::Need);
    assert_eq!(asked.len(), 1);
    t.note_not_found(2, [hash]);
    assert!(!t.by_hash.contains_key(&hash));
    assert_eq!(t.ann_per_peer.get(&1), None);
    assert_eq!(t.ann_per_peer.get(&2), None);
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_002, true),
        ParentNote::RequestNow
    );
}

/// Core `DisconnectedPeer` (`txrequest.cpp`): a peer's announcements go when
/// it disconnects, and a hash whose remaining announcements have all failed
/// is completed with them (`MakeCompleted`). Peer 1 is asked for a full cap
/// of hashes that peer 2 announces too, peer 1 answers notfound for each,
/// peer 2 disconnects: every hash and peer 1's charges go, so
/// peer 1 is below its cap and a new announcement from it is asked.
#[test]
fn disconnect_of_the_last_open_announcer_completes_the_failed_hashes() {
    let mut t = ParentTracker::new();
    let hash_of = |i: u32| {
        let mut h = [0x8d; 32];
        h[..4].copy_from_slice(&i.to_be_bytes());
        h
    };
    for i in 0..MAX_PARENT_ANN_PER_PEER as u32 {
        assert_eq!(
            t.note_inv(InvSource::new(1, true), hash_of(i), 1_000, true),
            ParentNote::RequestNow,
            "announcement {i}"
        );
        assert_eq!(
            t.note_inv(InvSource::new(2, true), hash_of(i), 1_000, true),
            ParentNote::Deferred,
            "announcement {i}"
        );
        t.note_not_found(1, [hash_of(i)]);
    }
    assert!(t.peer_at_cap(1), "peer 2 is still open on every hash");

    t.forget_peer(2);
    assert!(t.by_hash.is_empty());
    assert_eq!(t.announcements, 0);
    assert_eq!(t.ann_per_peer.get(&1), None);
    assert!(!t.peer_at_cap(1));
    assert!(!t.hashes_by_peer.contains_key(&1));
    assert_indexes_match_rows(&t);
    let next = hash_of(MAX_PARENT_ANN_PER_PEER as u32);
    assert_eq!(
        t.note_inv(InvSource::new(1, true), next, 1_001, true),
        ParentNote::RequestNow
    );
}

/// A disconnect leaves a hash whose remaining rows include an open
/// announcer: peer 1 failed, peer 3 is still open, peer 2 disconnects. The
/// row and peer 1's charge stay, and peer 3 is asked next.
#[test]
fn disconnect_keeps_a_hash_with_an_open_announcer() {
    let mut t = ParentTracker::new();
    let hash = [0x9e; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, true),
        ParentNote::RequestNow
    );
    for peer in [2, 3] {
        assert_eq!(
            t.note_inv(InvSource::new(peer, true), hash, 1_000, true),
            ParentNote::Deferred
        );
    }
    t.note_not_found(1, [hash]);
    t.forget_peer(2);
    assert!(t.by_hash.contains_key(&hash));
    assert_eq!(t.ann_per_peer.get(&1).copied(), Some(1));
    assert_eq!(t.ann_per_peer.get(&3).copied(), Some(1));
    assert_indexes_match_rows(&t);
    assert_eq!(t.take_due(3, 1_001, |_, _, _| ParentHave::Need).len(), 1);
}

/// `schedule` re-arms a peer's failed or delayed ordinary txid row when
/// upgrading it to `orphan_parent`, without reviving an already-failed
/// `orphan_parent` row.
#[test]
fn schedule_rearms_failed_and_delayed_txid_rows_for_orphan_parent() {
    // 1. Existing failed ordinary txid row (kept alive by another peer's row)
    // is re-armed and indexed in `due_by_peer` when `schedule` runs.
    let mut t = ParentTracker::new();
    let hash = [0xa1; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, false),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, true), hash, 1_000, false),
        ParentNote::Deferred
    );
    t.note_not_found(1, [hash]);
    t.schedule(hash, 1, true, 1_001);
    assert_indexes_match_rows(&t);
    let due = t.take_due(1, 1_001, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "re-armed failed txid row must become due for orphan-parent fetch"
    );
    assert!(!due[0].wtxid && due[0].hash == hash);

    // 2. Existing delayed ordinary txid row takes the minimum of the two
    // `reqtime` values instead of waiting behind the inv delay.
    let mut t = ParentTracker::new();
    let hash2 = [0xa2; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, false), hash2, 2_000, false),
        ParentNote::Deferred
    );
    t.schedule(hash2, 1, false, 2_000);
    assert_indexes_match_rows(&t);
    let due = t.take_due(1, 2_000, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "delayed ordinary txid row upgraded by schedule must fire at orphan-parent reqtime"
    );
    assert!(!due[0].wtxid && due[0].hash == hash2);

    // 3. An already-failed `orphan_parent` row (kept alive by another peer)
    // must NOT be revived by a second `schedule` for the same peer.
    let mut t = ParentTracker::new();
    let hash3 = [0xa3; 32];
    t.schedule(hash3, 1, true, 3_000);
    t.schedule(hash3, 2, false, 3_010);
    assert_eq!(t.take_due(1, 3_000, |_, _, _| ParentHave::Need).len(), 1);
    t.note_not_found(1, [hash3]);
    t.schedule(hash3, 1, true, 3_001);
    assert!(
        t.take_due(1, 3_001, |_, _, _| ParentHave::Need).is_empty(),
        "already-failed orphan_parent row must not be revived"
    );
    assert_indexes_match_rows(&t);
}

/// 1. Upgrading a `!wtxid` row in `schedule` while another peer holds an
///    in-flight `wtxid=true` request does not pin `due_at` to the cross-kind
///    expiry, so an early `notfound` lets the orphan-parent row fire at once.
/// 2. `ParentHave::Have` drops both ordinary and `orphan_parent` rows in one pass.
/// 3. `ParentHave::Reconsiderable` drops only ordinary rows while keeping
///    (and emitting if selected) `orphan_parent` rows; 3b covers a deferred
///    ordinary txid row after `resolve(false)`.
/// 4. `resolve(false)` releases a same-kind waiter pinned to an in-flight
///    expiry without waiting for timeout.
#[test]
fn schedule_cross_kind_notfound_recovers_and_have_drops_all_rows_in_one_pass() {
    let mut t = ParentTracker::new();
    let hash = [0xb1; 32];
    // Peer 1 holds an in-flight `wtxid = true` request expiring at 1_060.
    assert_eq!(
        t.note_inv(InvSource::new(1, true), hash, 1_000, true),
        ParentNote::RequestNow
    );
    // Peer 2 announces by ordinary `!wtxid` inv (deferred), then upgrades via `schedule`.
    assert_eq!(
        t.note_inv(InvSource::new(2, false), hash, 1_000, false),
        ParentNote::Deferred
    );
    t.schedule(hash, 2, false, 1_001);
    assert_indexes_match_rows(&t);
    // While Peer 1's wtxid request is still in flight, Peer 2 is blocked.
    assert!(t.take_due(2, 1_001, |_, _, _| ParentHave::Need).is_empty());
    // Peer 1 answers `notfound` early at 1_002 -> Peer 2 fires immediately at 1_002!
    t.note_not_found(1, [hash]);
    let due = t.take_due(2, 1_002, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "orphan-parent txid row must fire immediately after cross-kind wtxid notfound"
    );
    assert!(!due[0].wtxid && due[0].hash == hash);
    assert_indexes_match_rows(&t);

    // 2. `ParentHave::Have` on Peer A's ordinary `!wtxid` row drops Peer B's
    // `orphan_parent: true` row in one pass; `ParentHave::Reconsiderable` keeps it.
    let mut t = ParentTracker::new();
    let h_have = [0xb2; 32];
    t.note_inv(InvSource::new(1, false), h_have, 2_000, false);
    t.schedule(h_have, 2, false, 2_000);
    assert!(t.take_due(1, 2_010, |_, _, _| ParentHave::Have).is_empty());
    assert!(
        !t.by_hash.contains_key(&h_have),
        "ParentHave::Have must drop both ordinary and orphan_parent rows in one pass"
    );
    assert_indexes_match_rows(&t);

    // 3. `ParentHave::Reconsiderable` drops Peer 1's ordinary row while keeping
    // Peer 2's `orphan_parent` row, and emits Peer 2's row even if the callback
    // returns `Reconsiderable` directly for an `orphan_parent` selection.
    let mut t = ParentTracker::new();
    let h_rec = [0xb3; 32];
    t.note_inv(InvSource::new(1, false), h_rec, 2_000, false);
    t.schedule(h_rec, 2, false, 2_000);
    assert!(t
        .take_due(1, 2_010, |_, _, _| ParentHave::Reconsiderable)
        .is_empty());
    let due = t.take_due(2, 2_010, |_, _, _| ParentHave::Reconsiderable);
    assert_eq!(
        due.len(),
        1,
        "Reconsiderable must preserve and emit orphan_parent row"
    );
    assert!(!due[0].wtxid && due[0].hash == h_rec);
    assert_indexes_match_rows(&t);

    // 3b. Deferred ordinary txid announcement after Peer 1 resolves false
    // is dropped when callback returns `Reconsiderable` (Core AlreadyHaveTx).
    let mut t = ParentTracker::new();
    let h_def = [0xb5; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), h_def, 2_000, false),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, true), h_def, 2_000, false),
        ParentNote::Deferred
    );
    t.resolve(Some(1), [h_def, h_def], false);
    assert!(t
        .take_due(2, 10_000, |_, _, _| ParentHave::Reconsiderable)
        .is_empty());
    assert!(!t.by_hash.contains_key(&h_def));
    assert_indexes_match_rows(&t);

    // 4. `resolve(false)` releases same-kind waiters without waiting for expiry.
    let mut t = ParentTracker::new();
    let h_rel = [0xb4; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), h_rel, 3_000, false),
        ParentNote::RequestNow
    );
    assert_eq!(
        t.note_inv(InvSource::new(2, false), h_rel, 3_000, false),
        ParentNote::Deferred
    );
    t.schedule(h_rel, 2, false, 3_001);
    assert!(
        t.take_due(2, 3_002, |_, _, _| ParentHave::Need).is_empty(),
        "upgraded row stays pinned while peer 1's same-kind request is in flight"
    );
    t.resolve(Some(1), [h_rel, h_rel], false);
    let due = t.take_due(2, 3_002, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "resolve(false) must release same-kind waiters"
    );
    assert_indexes_match_rows(&t);
}

/// Upgrading an in-flight ordinary txid row via `schedule` re-arms it ONCE on
/// expiry or `notfound`, never on a delivered-and-rejected `resolve(false)`,
/// and never for a second orphan child hitting an already-`orphan_parent` row.
#[test]
fn inflight_ordinary_txid_upgraded_to_orphan_parent_rearms_once_on_expiry_and_notfound() {
    // 1. Timeout / expiry path.
    let mut t = ParentTracker::new();
    let hash = [0xc1; 32];
    assert_eq!(
        t.note_inv(InvSource::new(7, true), hash, 1_000, false),
        ParentNote::RequestNow
    );
    // Child parks missing `hash` while Peer 7's ordinary txid request is in flight.
    t.schedule(hash, 7, true, 1_001);
    assert_indexes_match_rows(&t);

    // At 1_000 + GETDATA_TX_INTERVAL_SECS (1_060), the original ordinary request
    // expires -> must re-arm ONCE and become due immediately on `take_due`.
    let due = t.take_due(7, 1_060, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "upgraded in-flight ordinary txid row must re-arm once on expiry"
    );
    assert!(!due[0].wtxid && due[0].hash == hash);
    assert_indexes_match_rows(&t);

    // If the re-armed request ALSO expires, it must fail cleanly (no infinite retry).
    let due_again = t.take_due(7, 1_120, |_, _, _| ParentHave::Need);
    assert!(
        due_again.is_empty(),
        "second expiry must not re-arm infinitely"
    );
    assert!(!t.by_hash.contains_key(&hash));
    assert_indexes_match_rows(&t);

    // 2. `notfound` path.
    let mut t = ParentTracker::new();
    let hash2 = [0xc2; 32];
    assert_eq!(
        t.note_inv(InvSource::new(7, true), hash2, 2_000, false),
        ParentNote::RequestNow
    );
    t.schedule(hash2, 7, true, 2_001);
    assert_indexes_match_rows(&t);

    t.note_not_found(7, [hash2]);
    assert!(
        t.by_hash.contains_key(&hash2),
        "upgraded in-flight row must survive first notfound to retry once"
    );
    let due = t.take_due(7, 2_001, |_, _, _| ParentHave::Need);
    assert_eq!(
        due.len(),
        1,
        "upgraded in-flight row must become due after first notfound"
    );
    assert!(!due[0].wtxid && due[0].hash == hash2);
    assert_indexes_match_rows(&t);

    // Second notfound completes and removes the hash.
    t.note_not_found(7, [hash2]);
    assert!(!t.by_hash.contains_key(&hash2));
    assert_indexes_match_rows(&t);

    // 3. An already-`orphan_parent` in-flight row receiving a second `schedule`
    // (e.g. a second orphan child from the same peer sharing the same missing
    // parent, as in Core `test_orphans_overlapping_parents`) must NOT re-arm on expiry.
    let mut t = ParentTracker::new();
    let hash3 = [0xc3; 32];
    t.schedule(hash3, 7, true, 3_000);
    assert_eq!(t.take_due(7, 3_000, |_, _, _| ParentHave::Need).len(), 1);
    t.schedule(hash3, 7, true, 3_005);
    assert!(
        t.take_due(7, 3_060, |_, _, _| ParentHave::Need).is_empty(),
        "second orphan child sharing an already in-flight orphan_parent row must not re-request on expiry"
    );
    assert!(!t.by_hash.contains_key(&hash3));
    assert_indexes_match_rows(&t);

    // 4. `resolve(false)` (peer actually delivered the tx and it was rejected)
    // must NOT re-arm the upgraded row.
    let mut t = ParentTracker::new();
    let hash4 = [0xc4; 32];
    assert_eq!(
        t.note_inv(InvSource::new(7, true), hash4, 4_000, false),
        ParentNote::RequestNow
    );
    t.schedule(hash4, 7, true, 4_001);
    t.resolve(Some(7), [hash4, hash4], false);
    assert!(
        t.take_due(7, 4_002, |_, _, _| ParentHave::Need).is_empty(),
        "resolve(false) must not re-request a tx the peer just delivered"
    );
    assert!(!t.by_hash.contains_key(&hash4));
    assert_indexes_match_rows(&t);
}

#[test]
fn schedule_defers_behind_inflight_and_take_due_defers_and_bounds_scan() {
    // 1. Same-kind in-flight: new schedule row defers until expiry, then
    //    releases immediately on early notfound.
    let mut t = ParentTracker::new();
    let h1 = [0xd1; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), h1, 1_000, false),
        ParentNote::RequestNow
    );
    t.schedule(h1, 2, false, 1_000);
    let exp1 = 1_000 + GETDATA_TX_INTERVAL_SECS;
    let ann2 = t
        .by_hash
        .get(&h1)
        .unwrap()
        .anns
        .iter()
        .find(|a| a.peer == 2)
        .unwrap();
    assert_eq!(ann2.due_at, Some(exp1));
    assert!(t.take_due(2, 1_000, |_, _, _| ParentHave::Need).is_empty());
    t.note_not_found(1, [h1]);
    assert_eq!(t.take_due(2, 1_000, |_, _, _| ParentHave::Need).len(), 1);
    assert_indexes_match_rows(&t);

    // 2. Cross-kind in-flight: wtxid in-flight to peer 1 defers peer 2's
    //    scheduled !wtxid row and releases it on peer 1 notfound.
    let mut t = ParentTracker::new();
    let h2 = [0xd2; 32];
    assert_eq!(
        t.note_inv(InvSource::new(1, true), h2, 2_000, true),
        ParentNote::RequestNow
    );
    t.schedule(h2, 2, false, 2_000);
    let exp2 = 2_000 + GETDATA_TX_INTERVAL_SECS;
    let ann2 = t
        .by_hash
        .get(&h2)
        .unwrap()
        .anns
        .iter()
        .find(|a| a.peer == 2)
        .unwrap();
    assert_eq!(ann2.due_at, Some(exp2));
    assert!(t.take_due(2, 2_000, |_, _, _| ParentHave::Need).is_empty());
    t.note_not_found(1, [h2]);
    assert_eq!(t.take_due(2, 2_000, |_, _, _| ParentHave::Need).len(), 1);
    assert_indexes_match_rows(&t);

    // 3. take_due defers skipped in-flight rows past now and bounds work.
    let mut t = ParentTracker::new();
    let now = 3_000u64;
    let exp3 = now + GETDATA_TX_INTERVAL_SECS;
    let mut blocked = Vec::new();
    for i in 0..50u32 {
        let mut h = [0u8; 32];
        h[..4].copy_from_slice(&i.to_le_bytes());
        h[31] = 0xe1;
        t.add_ann(
            h,
            ParentAnn {
                peer: 1,
                preferred: true,
                reqtime: now,
                due_at: None,
                requested_until: Some(exp3),
                failed: false,
                wtxid: false,
                orphan_parent: false,
                rearm_after_inflight: false,
                seq: 0,
            },
        );
        t.add_ann(
            h,
            ParentAnn {
                peer: 2,
                preferred: true,
                reqtime: now,
                due_at: Some(now),
                requested_until: None,
                failed: false,
                wtxid: false,
                orphan_parent: true,
                rearm_after_inflight: false,
                seq: 0,
            },
        );
        blocked.push(h);
    }
    let total_free = MAX_PARENTS_PER_PARK * 4 + 50;
    for i in 0..total_free {
        let mut h = [0u8; 32];
        h[..8].copy_from_slice(&(i as u64).to_le_bytes());
        h[31] = 0xe2;
        t.schedule(h, 2, true, now);
    }
    let got = t.take_due(2, now, |_, _, _| ParentHave::Need);
    assert_eq!(got.len(), MAX_PARENTS_PER_PARK);
    for h in &blocked {
        let ann = t
            .by_hash
            .get(h)
            .unwrap()
            .anns
            .iter()
            .find(|a| a.peer == 2)
            .unwrap();
        assert_eq!(
            ann.due_at,
            Some(exp3),
            "skipped in-flight row must be deferred to expiry"
        );
    }
    assert_indexes_match_rows(&t);
}
