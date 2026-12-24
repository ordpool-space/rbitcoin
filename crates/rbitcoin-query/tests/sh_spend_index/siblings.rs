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
pub(super) const P: &[u8] = &[
    0x08, 0xe8, 0xdb, 0xf7, 0xc1, 0xd5, 0x21, 0xa1, 0xbe, 0x75, 0x51,
];
pub(super) const Q: &[u8] = &[
    0x08, 0x2b, 0xca, 0x0e, 0xec, 0xe1, 0xc8, 0xb5, 0xb1, 0x75, 0x51,
];

/// P above the threshold in a sealed main shard, then Q paid three times
/// and once spent, all before the index is on: Q's creates join P's list.
pub(super) fn shared_slot(label: &str) -> (TempDir, Query, Gen) {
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
