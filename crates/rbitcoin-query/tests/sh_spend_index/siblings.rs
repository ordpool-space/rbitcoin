//! Scripts that share a tracked script's head word. A main shard finds a
//! key by its slot and checks a 64-bit tag, so a script that is not in the shard but has a
//! member's tag reads, and is appended to, that member's create list. The
//! scan names the list's key from its first create; the history backfill
//! of that script tracks every other script it meets on the list with the
//! same head word.
//!
//! A shard file with a mix key of its own gives no two known scripts one
//! tag. A file without that footer tags with `mix_key16`, the two halves of
//! the 16-byte key XORed, and still opens: the tests put the shards in that
//! format ([`unkeyed_heads`]).

use super::*;
use rbitcoin_query::scripthash::HistoryFilter;
use rbitcoin_query::sh_spend_reader::{allow_sh_spend_reader, set_sh_spend_reader_page_budget};
use rbitcoin_store::bdz::BdzMphf;
use rbitcoin_store::error::StoreError as QueryError;
use rbitcoin_store::scripthash::LocatedHome;
use rbitcoin_store::scripthash_layout::{head_key_from_full, pack8};
use rbitcoin_store::scripthash_mphf::{mix_key16, mphf_path, val_path, MphfHead};
use std::collections::BTreeMap;

/// Two scripts whose scripthashes differ in their 16-byte keys and agree
/// in `mix_key16` (`0x596e44b097e72201`): `<8 bytes> OP_DROP OP_TRUE`, the
/// 8 bytes found by a collision search.
pub(super) const P: &[u8] = &[
    0x08, 0xe8, 0xdb, 0xf7, 0xc1, 0xd5, 0x21, 0xa1, 0xbe, 0x75, 0x51,
];
pub(super) const Q: &[u8] = &[
    0x08, 0x2b, 0xca, 0x0e, 0xec, 0xe1, 0xc8, 0xb5, 0xb1, 0x75, 0x51,
];

/// Write every main shard of `q` again as a file without a mix key, with
/// the same keys and head words, and open it in place of the sealed one.
pub(super) fn unkeyed_heads(q: &Query) {
    let t = &q.store.scripthash;
    let mut shards: BTreeMap<usize, BTreeMap<[u8; 16], u64>> = BTreeMap::new();
    q.store
        .txs
        .for_each_script_hashes_in_fk_span(1, q.store.txs.count(), |_, sh| {
            if let Some((v, LocatedHome::Main)) = t.locate_head(&sh)? {
                shards
                    .entry(t.shard_index(&sh))
                    .or_default()
                    .insert(head_key_from_full(&sh), pack8(&v)?);
            }
            Ok(())
        })
        .unwrap();
    assert!(!shards.is_empty());
    for (shard, recs) in shards {
        let base = {
            let head = t.sorted_main[shard].read().unwrap();
            let head = head.as_ref().unwrap();
            assert_eq!(head.mphf.n() as usize, recs.len(), "every key of the shard");
            head.base.clone()
        };
        let tags: Vec<u64> = recs.keys().map(mix_key16).collect();
        let mphf = BdzMphf::build_compact(&tags).unwrap();
        let (mut tag_words, mut vals) = (vec![0u8; tags.len() * 8], vec![0u8; tags.len() * 8]);
        for (tag, word) in tags.iter().zip(recs.values()) {
            let at = mphf.index(*tag).unwrap() as usize * 8;
            tag_words[at..at + 8].copy_from_slice(&tag.to_le_bytes());
            vals[at..at + 8].copy_from_slice(&word.to_le_bytes());
        }
        mphf.write_compact_to(&mphf_path(&base)).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(mphf_path(&base))
            .unwrap();
        std::io::Write::write_all(&mut file, &tag_words).unwrap();
        std::fs::write(val_path(&base), &vals).unwrap();
        t.install_sorted_main(shard, MphfHead::open(&base).unwrap());
    }
}

/// P above the threshold in a sealed main shard, then Q paid three times
/// and once spent, all before the index is on: Q's creates join P's list.
pub(super) fn shared_slot(label: &str) -> (TempDir, Query, Gen) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, P, 30);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    unkeyed_heads(&q);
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

/// A shard file with a mix key tags by it: the tagger names that tag, and P
/// and Q, which `mix_key16` cannot tell apart, share no head word.
#[test]
fn a_keyed_shard_tells_two_scripts_of_one_unkeyed_tag_apart() {
    let (_dir, q) = new_query("shsb-keyed");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, P, 30);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    g.pay_each(&q, Q, 3);
    let (p, s) = (script_hash(P), script_hash(Q));
    let hp = head_key_from_full(&p);
    let t = &q.store.scripthash;
    let tagger = t.slot_tagger();
    let tags = tagger.tags(&p);
    let own = {
        let file = t.sorted_main[t.shard_index(&p)].read().unwrap();
        file.as_ref().unwrap().mix_key(&hp)
    };
    assert_eq!(tags, [None, Some(own)]);
    assert_ne!(own, mix_key16(&hp));
    assert!(!tagger.matches(&tags, &s));
    assert!(!q.sh_same_head_word(&p, &s).unwrap());
    unkeyed_heads(&q);
    // Q has an ingest record of its own, which a read finds first.
    let tagger = t.slot_tagger();
    assert!(tagger.matches(&tagger.tags(&p), &s));
    assert_eq!(tagger.tags(&p)[1], Some(mix_key16(&hp)));
}

/// A rebuild between the epoch and the tags is seen: the epoch is the one
/// from before the files the tags are of.
#[test]
fn a_rebuild_before_the_tags_are_taken_ends_their_epoch() {
    let (_dir, q, _g) = shared_slot("shsb-epoch");
    let (epoch, _) = q.sh_slot_tagger_with(&mut || {}).unwrap();
    q.sh_epoch_holds(epoch).unwrap();
    let (epoch, tagger) = q
        .sh_slot_tagger_with(&mut || {
            q.mark_sh_degraded("built again");
            assert!(q.rebuild_sh_if_degraded(None).unwrap());
        })
        .unwrap();
    let (p, s) = (script_hash(P), script_hash(Q));
    assert!(!tagger.matches(&tagger.tags(&p), &s), "the new, keyed file");
    assert!(matches!(
        q.sh_epoch_holds(epoch),
        Err(rbitcoin_store::StoreError::Stale(_))
    ));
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

/// Whether electrs leaves Q out is read from a create that pays Q: P's
/// create at the end of the shared list says nothing about it.
#[test]
fn a_siblings_create_does_not_say_whether_a_script_is_skipped() {
    let (_dir, q, mut g) = shared_slot("shsb-skips");
    assert!(!round(&q).stopped);
    assert!(!round(&q).stopped);
    q.set_sh_totals(true);
    let s = script_hash(Q);
    let known = |q: &Query| {
        q.sh_totals.queue_seed(&s);
        // On a thread of its own: this one remembers Q's script from before.
        std::thread::scope(|t| {
            t.spawn(|| {
                q.sh_totals_seed_next(Default::default(), &mut free())
                    .unwrap();
            });
        });
        q.sh_seed_skipped.lock().unwrap().get(&s).copied()
    };
    g.pay_each(&q, P, 1);
    assert_eq!(known(&q), None);
}

/// The sequential pass with P among its scripts meets Q's outputs and
/// tracks Q.
#[test]
fn the_sequential_pass_tracks_a_script_with_the_same_head_word() {
    let (_dir, q, _g) = shared_slot("shsb-pass");
    let r = pass_round(&q, &mut free());
    assert!(!r.stopped);
    assert!(live(&q, Q).is_some(), "Q tracked by the pass");
    let r = pass_round(&q, &mut free());
    assert!(!r.stopped);
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(keys.history_done.contains(&script_hash(Q)));
    assert_eq!(history(&q, Q).unwrap().1.len(), 1, "Q's one spend");
}

/// Q's first creates sit in a block the lists of the spend index do not
/// hold yet, so Q is on P's create list and not tracked: a page of P reads
/// that block for its spends, sees Q there, and keeps P's rows only.
#[test]
fn a_script_new_on_the_list_above_the_applied_block_adds_no_row() {
    use rbitcoin_query::scripthash::HistoryFilter;
    use rbitcoin_query::sh_spend_reader::{allow_sh_spend_reader, set_sh_spend_reader_page_budget};
    let (dir, q) = new_query("shsb-gap");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, P, 30);
    q.set_sh_force_rebuild(true);
    q.finalize_sh_runs().unwrap();
    unkeyed_heads(&q);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    round(&q);
    let applied = q.sh_spend.applied_height().unwrap();
    drop(q);
    // More blocks than a start closes the gap over.
    let q = without_the_flag(dir.path());
    let seen = g.pay_each(&q, Q, 3).len() as u32;
    for _ in 0..12 {
        g.spend(&q, &[], 1);
    }
    drop(q);
    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.applied_height(), Some(applied));
    assert!(q
        .sh_same_head_word(&script_hash(P), &script_hash(Q))
        .unwrap());
    assert!(live(&q, Q).is_none(), "{seen} creates, not tracked");
    let (_, rec) = q.header_at_height(Height(applied + 1)).unwrap().unwrap();
    let view = q.pin_sh_chain_view_at(&rec.hash).unwrap().unwrap();
    let f = HistoryFilter {
        limit: Some(5),
        ..HistoryFilter::esplora_chain_page(None)
    };
    let _allow = allow_sh_spend_reader();
    let _max = set_sh_spend_reader_page_budget(u64::MAX);
    let page = |lift: bool| {
        let _lift = lift.then(lift_max_sh_creates);
        q.scripthash_history_summary_filtered_in(&script_hash(P), &f, &view)
            .map(|p| p.rows)
    };
    assert_eq!(page(false).unwrap(), page(true).unwrap());
}

/// The first page of P from the reader, `k` rows.
fn reader_page_of_p(q: &Query, k: usize) -> Result<Vec<[u8; 32]>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    let _budget = set_sh_spend_reader_page_budget(u64::MAX);
    let f = HistoryFilter {
        limit: Some(k),
        ..HistoryFilter::esplora_chain_page(None)
    };
    q.scripthash_history_summary_filtered_in(&script_hash(P), &f, &view)
        .map(|p| p.rows.iter().map(|r| r.txid).collect())
}

/// P and Q on one list, `wide` transactions on it that pay Q once and C
/// `to_c` times, P's history complete and its newest creates on the page.
fn shared_with_wide(label: &str, wide: u32, to_c: u32) -> (TempDir, Query) {
    let (dir, q, mut g) = shared_slot(label);
    for _ in 0..wide {
        let cb = g.tx(&[], &[(10_000, C)]);
        let mut outs: Vec<(u64, &[u8])> = vec![(100, Q)];
        outs.extend((0..to_c).map(|_| (100, C)));
        let pay = g.tx(&[(cb.tx.txid, 0)], &outs);
        g.block(&q, &[cb, pay]);
    }
    for _ in 0..2 {
        assert!(!round(&q).stopped);
    }
    (dir, q)
}

/// A page of a script on a shared create list decodes the other script's
/// creates to leave them out. Their outputs count toward
/// `--heavy-sh-creates`: past it the page takes the heavy turn, once for
/// the page, and is refused while the turn is held elsewhere.
#[test]
fn a_page_on_a_shared_list_takes_the_heavy_turn_on_decoded_outputs() {
    let (_dir, q) = shared_with_wide("shsb-heavy", 6, T - 1);
    q.set_heavy_sh_creates(0);
    let want = reader_page_of_p(&q, 2).unwrap();
    assert_eq!(want.len(), 2);
    // Above P's creates and spenders, below the outputs of the six.
    let heavy = q.scripthash_create_count(&script_hash(P)).unwrap() + 20;
    assert!(6 * T > heavy, "six wide creates pass {heavy}");
    q.set_heavy_sh_creates(heavy);
    assert_eq!(reader_page_of_p(&q, 2).expect("turn free"), want);
    let held = q.take_heavy_turn().expect("given back");
    let busy = reader_page_of_p(&q, 2);
    assert!(
        matches!(busy, Err(QueryError::Rejected("heavy turn busy"))),
        "{busy:?}"
    );
    drop(held);
}

/// The outputs of the page's rows add to those its list reads decoded: 30
/// creates of P and 3 of Q with 2 outputs each, 6 wide ones with `T`, and
/// then 2 for each row. The page is served without the turn from a setting
/// of exactly that sum on.
#[test]
fn a_page_on_a_shared_list_adds_its_rows_to_the_decoded_outputs() {
    let (_dir, q) = shared_with_wide("shsb-sum", 6, T - 1);
    let _held = q.take_heavy_turn().unwrap();
    for k in [1u32, 3] {
        let sum = 33 * 2 + 6 * T + 2 * k;
        q.set_heavy_sh_creates(sum - 1);
        let busy = reader_page_of_p(&q, k as usize);
        assert!(
            matches!(busy, Err(QueryError::Rejected("heavy turn busy"))),
            "{k} rows below {sum}: {busy:?}"
        );
        q.set_heavy_sh_creates(sum);
        assert_eq!(reader_page_of_p(&q, k as usize).unwrap().len(), k as usize);
    }
}

/// A create on a shared list with more outputs than the outputs bound is
/// refused from its `create.loc` row, before its body is decoded.
#[test]
fn a_page_on_a_shared_list_refuses_a_transaction_past_the_cap() {
    let bound = u32::try_from(rbitcoin_query::scripthash::sh_outputs_bound(T)).unwrap();
    let (_dir, q) = shared_with_wide("shsb-wide", 1, bound);
    let _ = q.sample_reset_sh_decode_wave_peak();
    let r = reader_page_of_p(&q, 2);
    assert!(
        matches!(
            r,
            Err(QueryError::ShTxOutputsCap { outputs, cap }) if outputs == bound + 1 && cap == T
        ),
        "{r:?}"
    );
    assert!(q.sample_reset_sh_decode_wave_peak() <= u64::from(T));
}
