//! Scripts that share a tracked script's head word. A main shard finds a
//! key by its slot and checks a 64-bit tag (`mix_key16`: the two halves of
//! the 16-byte key XORed), so a script that is not in the shard but has a
//! member's tag reads, and is appended to, that member's create list. The
//! scan names the list's key from its first create; the history backfill
//! of that script tracks every other script it meets on the list with the
//! same head word.

use super::*;

/// Two scripts whose scripthashes differ in their 16-byte keys and agree
/// in `mix_key16` (`0x596e44b097e72201`): `<8 bytes> OP_DROP OP_TRUE`, the
/// 8 bytes found by a collision search.
const P: &[u8] = &[
    0x08, 0xe8, 0xdb, 0xf7, 0xc1, 0xd5, 0x21, 0xa1, 0xbe, 0x75, 0x51,
];
const Q: &[u8] = &[
    0x08, 0x2b, 0xca, 0x0e, 0xec, 0xe1, 0xc8, 0xb5, 0xb1, 0x75, 0x51,
];

/// P above the threshold in a sealed main shard, then Q paid three times
/// and once spent, all before the index is on: Q's creates join P's list.
fn shared_slot(label: &str) -> (TempDir, Query, Gen) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, P, 30);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    let qs = g.pay_each(&q, Q, 3);
    g.spend(&q, &qs[..1], 1);
    let (p, s) = (script_hash(P), script_hash(Q));
    let (hp, hq) = (
        rbitcoin_store::scripthash_layout::head_key_from_full(&p),
        rbitcoin_store::scripthash_layout::head_key_from_full(&s),
    );
    assert_ne!(hp, hq);
    assert_eq!(
        rbitcoin_store::scripthash_mphf::mix_key16(&hp),
        rbitcoin_store::scripthash_mphf::mix_key16(&hq)
    );
    let t = &q.store.scripthash;
    assert!(matches!(
        t.head_word_at(&p).unwrap(),
        Some(rbitcoin_store::scripthash::HeadWordAt::Slot { .. })
    ));
    assert_eq!(t.head_word_at(&p).unwrap(), t.head_word_at(&s).unwrap());
    assert_eq!(t.create_fks(&p).unwrap(), t.create_fks(&s).unwrap());
    assert!(q.sh_same_head_word(&p, &s).unwrap());
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(
        live(&q, P).is_some(),
        "P named from the list's first create"
    );
    assert!(live(&q, Q).is_none(), "Q pays none of P's first creates");
    (dir, q, g)
}

/// The per-script backfill of P meets Q's outputs on P's list and tracks
/// Q; the next round fills Q's history, and both live lists follow the
/// join.
#[test]
fn the_per_script_backfill_tracks_a_script_with_the_same_head_word() {
    let (_dir, q, mut g) = shared_slot("shsb-script");
    let r = round(&q);
    assert!(!r.stopped);
    assert!(live(&q, Q).is_some(), "Q tracked by P's backfill");
    let r = round(&q);
    assert!(!r.stopped);
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(keys.history_done.contains(&script_hash(P)));
    assert!(keys.history_done.contains(&script_hash(Q)));
    assert_eq!(history(&q, Q).unwrap().1.len(), 1, "Q's one spend");
    let qs = g.pay_each(&q, Q, 1);
    g.spend(&q, &qs, 1);
    assert_live_is_join(&q, P);
    assert_live_is_join(&q, Q);
}

/// The sequential pass with P among its scripts meets Q's outputs and
/// tracks Q.
#[test]
fn the_sequential_pass_tracks_a_script_with_the_same_head_word() {
    let (_dir, q, _g) = shared_slot("shsb-pass");
    let r = pass_round(&q, &mut || Box::new(free()));
    assert!(!r.stopped);
    assert!(live(&q, Q).is_some(), "Q tracked by the pass");
    let r = pass_round(&q, &mut || Box::new(free()));
    assert!(!r.stopped);
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(keys.history_done.contains(&script_hash(Q)));
    assert_eq!(history(&q, Q).unwrap().1.len(), 1, "Q's one spend");
}

/// A store whose keys file is `SHSPKEY2` with P tracked and its history
/// complete and Q, which shares P's head word, not tracked: the state a
/// build that filled histories without tracking such scripts left. P's
/// backfill tracked Q here; the file is written again without it.
fn v2_without_sibling(label: &str) -> TempDir {
    let (dir, q, _g) = shared_slot(label);
    assert!(!round(&q).stopped);
    assert!(live(&q, Q).is_some());
    drop(q);
    let path = dir.path().join(SH_SPEND_KEYS_NAME);
    let mut keys = ShSpendKeys::decode(&std::fs::read(&path).unwrap()).unwrap();
    assert!(keys.history_done.contains(&script_hash(P)));
    keys.keys.remove(&script_hash(Q));
    keys.history_done.remove(&script_hash(Q));
    let v4 = keys.encode();
    assert_eq!(&v4[..8], b"SHSPKEY4");
    // `SHSPKEY2` is `SHSPKEY4` without the 17 bytes of the sweep after the
    // 17-byte head.
    let mut v2 = b"SHSPKEY2".to_vec();
    v2.extend_from_slice(&v4[8..17]);
    v2.extend_from_slice(&v4[34..]);
    std::fs::write(&path, &v2).unwrap();
    dir
}

/// The start of a build that tracks such scripts finds the sweep pending
/// in a `SHSPKEY2` file with a complete history. The scan, which names P's
/// list from its first create, leaves Q untracked; the sweep after it reads
/// every output, tracks Q, and ends; the next round fills Q's history and
/// only then is the index ready.
#[test]
fn the_sibling_sweep_tracks_a_sibling_of_a_script_done_before_it() {
    let dir = v2_without_sibling("shsb-sweep");
    let q = reopen(dir.path());
    let keys = q.sh_spend.snapshot().unwrap();
    assert_eq!(keys.sibling_sweep, Some(ShSpendSweepAt::default()));
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(live(&q, Q).is_none(), "the scan does not name Q");
    assert!(!q.sh_spend_status().unwrap().ready, "sweep pending");

    let r = round(&q);
    let sweep = r.sweep.expect("the sweep ran");
    assert!(sweep.done && !r.stopped);
    assert_eq!(sweep.tracked, 1);
    assert!(live(&q, Q).is_some(), "Q tracked by the sweep");
    assert_eq!(q.sh_spend.snapshot().unwrap().sibling_sweep, None);
    let r = round(&q);
    assert!(r.sweep.is_none() && !r.stopped);
    assert_eq!(history(&q, Q).unwrap().1.len(), 1, "Q's one spend");
    assert!(q.sh_spend_status().unwrap().ready);
    drop(q);
    let on_disk = std::fs::read(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    assert_eq!(&on_disk[..8], b"SHSPKEY4");
    assert_eq!(ShSpendKeys::decode(&on_disk).unwrap().sibling_sweep, None);
}

/// A sweep stopped after its first chunk writes its position to the keys
/// file; the next start goes on from there and reads only the rest.
#[test]
fn a_stopped_sibling_sweep_goes_on_where_it_stopped() {
    let dir = v2_without_sibling("shsb-sweep-resume");
    let q = reopen(dir.path());
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    q.set_sh_spend_pass_sizes(4, 0);
    let r = q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle::default(),
        &mut || Box::new(stop_after(2)),
        Some(ShSpendHistoryPath::PerScript),
    );
    assert!(r.stopped);
    let sweep = r.sweep.expect("the sweep ran");
    assert_eq!((sweep.creates, sweep.done), (4, false));
    assert!(live(&q, Q).is_none(), "Q pays no create in the first chunk");
    drop(q);
    let on_disk = std::fs::read(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    let at = ShSpendKeys::decode(&on_disk)
        .unwrap()
        .sibling_sweep
        .unwrap();
    assert_eq!(at.next_fk, 5);
    assert!(at.last_fk > 5);

    let q = reopen(dir.path());
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap();
    let r = round(&q);
    let sweep = r.sweep.expect("the sweep ran");
    assert!(sweep.done);
    assert_eq!(sweep.creates, at.last_fk - 4, "only the rest is read");
    assert!(live(&q, Q).is_some(), "Q tracked by the sweep");
}

/// Tracked scripts added to the keys file for the sweep's allocation test.
const SWEEP_ALLOC_EXTRA: u32 = 40_000;

/// The bytes a round asks for whose sweep reads `chunk` creates per chunk
/// and tracks nothing: a sweep set pending again after the first one
/// tracked Q, over `SWEEP_ALLOC_EXTRA` more tracked scripts. Also the
/// sweep's creates.
fn sweep_round_asks(label: &str, chunk: u64) -> (u64, u64) {
    let dir = v2_without_sibling(label);
    let path = dir.path().join(SH_SPEND_KEYS_NAME);
    let q = reopen(dir.path());
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert_eq!(round(&q).sweep.expect("the sweep ran").tracked, 1);
    assert!(round(&q).sweep.is_none());
    drop(q);
    let mut keys = ShSpendKeys::decode(&std::fs::read(&path).unwrap()).unwrap();
    assert!(keys.keys.contains_key(&script_hash(Q)));
    keys.sibling_sweep = Some(ShSpendSweepAt::default());
    for i in 0..SWEEP_ALLOC_EXTRA {
        let mut sh = [0xee; 32];
        sh[..4].copy_from_slice(&i.to_le_bytes());
        keys.keys.insert(sh, 0);
        keys.history_done.insert(sh);
    }
    std::fs::write(&path, keys.encode()).unwrap();
    let q = reopen(dir.path());
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap();
    q.set_sh_spend_pass_sizes(chunk, 0);
    let (r, asked) = crate::alloc_count::asked_by(|| round(&q));
    let sweep = r.sweep.expect("the sweep ran");
    assert!(sweep.done && sweep.tracked == 0, "{sweep:?}");
    (asked.bytes, sweep.creates)
}

/// A sweep chunk counts the tracked scripts without a copy of the keys:
/// the same sweep read one create per chunk asks for less than one more
/// copy of the keys than read in one chunk, whatever the chunk count.
#[test]
fn a_sibling_sweep_chunk_does_not_copy_the_tracked_keys() {
    let (one, creates) = sweep_round_asks("shsb-sweep-alloc-1", 1);
    let (all, _) = sweep_round_asks("shsb-sweep-alloc-all", 1 << 20);
    assert!(creates >= 16, "{creates} chunks of one create");
    // A copy of the keys holds at least each tracked scripthash.
    let per_copy = u64::from(SWEEP_ALLOC_EXTRA) * 32;
    assert!(
        one.saturating_sub(all) < per_copy,
        "{creates} chunks asked {one} bytes, one chunk {all}; one key copy is at least {per_copy}"
    );
}
