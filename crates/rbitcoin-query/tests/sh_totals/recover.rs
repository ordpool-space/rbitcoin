//! Kept totals across stops, reorgs, faults and gaps.

use super::rebuild::{refill, wipe};
use super::*;
use rbitcoin_query::scripthash::heavy_turn_job;
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, set_sh_spend_reader_page_budget,
};
use rbitcoin_query::QueryError;
use std::sync::Arc;

fn kept(c: &Chain, sh: &[u8; 32]) -> Option<ScriptHashChainStats> {
    c.q.sh_totals.snapshot().records.get(sh).cloned()
}

fn step(c: &Chain) -> Option<[u8; 32]> {
    c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
        .unwrap()
}

/// A of [`over_cap_chain`], seeded.
fn seeded(label: &str) -> (Chain, [u8; 32], [u8; 32]) {
    let (c, genesis, _coin) = over_cap_chain(label);
    track(&c, 2);
    c.q.set_sh_totals(true);
    seed_queue(&c);
    let sh = script_hash(A);
    assert_eq!(kept(&c, &sh), Some(c.lifted(&sh)));
    (c, genesis, sh)
}

/// A seed is on disk when it is kept: a restart before the next block finds
/// it.
#[test]
fn a_seed_survives_a_stop_before_the_next_block() {
    let (c, genesis, sh) = seeded("sh-totals-seed-on-disk");
    let want = kept(&c, &sh);
    let c = c.reopen(genesis);
    assert_eq!(kept(&c, &sh), want);
}

/// A stop between a disconnect and the next block leaves a file that names
/// the disconnected block. It loads, answers at the block below, and moves
/// over to the replacement.
#[test]
fn totals_at_a_disconnected_block_load_and_move_on() {
    let (mut c, genesis, sh) = seeded("sh-totals-stop-after-disconnect");
    let cb = c.coinbase(&[(5, A)]);
    c.block(&[cb], 0);
    c.disconnect();
    let mut c = c.reopen(genesis);
    assert!(kept(&c, &sh).is_some(), "loaded");
    assert_eq!(c.joined(&sh), c.lifted(&sh), "at the block below");
    let cb = c.coinbase(&[(9, A)]);
    c.block(&[cb], 3);
    assert_eq!(kept(&c, &sh), Some(c.lifted(&sh)));
}

/// Blocks the scripthash index took without the write-behind, by a rebuild
/// or in a run without the flag, are added to the kept totals. The seeder's
/// thread takes a long way, one block per step, and a read meanwhile is
/// seeding.
#[test]
fn totals_cross_blocks_they_missed() {
    let (mut c, _genesis, sh) = seeded("sh-totals-missed-blocks");
    wipe(&c.q);
    for v in 0..3 {
        let cb = c.coinbase(&[(20 + v, A)]);
        c.block_unapplied(&[cb], 0);
    }
    refill(&c.q);
    let cb = c.coinbase(&[(2, A)]);
    c.block(&[cb], 0);
    assert_eq!(kept(&c, &sh), Some(c.lifted(&sh)), "across a rebuild");

    c.q.set_sh_totals(false);
    for v in 0..12 {
        let cb = c.coinbase(&[(40 + v, A)]);
        c.block(&[cb], 0);
    }
    c.q.set_sh_totals(true);
    let cb = c.coinbase(&[(3, A)]);
    c.block(&[cb], 0);
    assert!(kept(&c, &sh).is_some(), "kept, twelve blocks behind");
    assert_eq!(
        cap_refusal(&c, &sh),
        rbitcoin_store::error::SH_TOTALS_SEEDING
    );
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO));
    for _ in 0..13 {
        assert_eq!(step(&c), None);
    }
    assert_eq!(
        kept(&c, &sh),
        Some(c.lifted(&sh)),
        "across a run without them"
    );
    assert_eq!(c.joined(&sh), c.lifted(&sh));
}

/// A script the spend reader can answer is answered while its totals are
/// not there yet, and queued; above the reader's bound the read is seeding.
#[test]
fn a_script_within_the_readers_bound_is_answered_unkept() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-reader-first");
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    let _allow = allow_sh_spend_reader();
    {
        let _max = set_sh_spend_reader_max_entries(2);
        assert_eq!(
            cap_refusal(&c, &sh),
            rbitcoin_store::error::SH_TOTALS_SEEDING
        );
    }
    let _max = set_sh_spend_reader_max_entries(100);
    assert_eq!(c.joined(&sh), c.lifted(&sh));
    assert_eq!(c.q.sh_totals.seeds_pending(), 1);
}

/// A view beside the kept block reads whole blocks: under the heavy turn,
/// and no further block once the page budget is spent.
#[test]
fn a_view_beside_the_kept_block_is_read_under_turn_and_budget() {
    let (mut c, _genesis, sh) = seeded("sh-totals-asof-bound");
    for _ in 0..4 {
        let cb = c.coinbase(&[(1, C)]);
        c.block(&[cb], 0);
    }
    let at3 = c.view_at(3);
    let read = || c.q.scripthash_chain_stats_in(&sh, &at3);
    c.q.set_heavy_sh_creates(1);
    let (r, again) = heavy_turn_job(None, read);
    assert!(again && matches!(r, Err(QueryError::Rejected(_))), "{r:?}");
    let turn = Arc::clone(&c.q.heavy_sh_join).try_acquire_owned().unwrap();
    let (r, again) = heavy_turn_job(Some(turn), || {
        let _budget = set_sh_spend_reader_page_budget(1);
        read()
    });
    assert!(!again);
    assert!(
        r.unwrap_err()
            .to_string()
            .ends_with("page read budget exceeded"),
        "one block over it"
    );
    let turn = Arc::clone(&c.q.heavy_sh_join).try_acquire_owned().unwrap();
    let beside = c.view_at(6);
    let (r, _) = heavy_turn_job(Some(turn), || {
        let _budget = set_sh_spend_reader_page_budget(1);
        c.q.scripthash_chain_stats_in(&sh, &beside)
    });
    assert_eq!(
        r.unwrap(),
        c.lifted_at(&sh, &beside),
        "a single block is read whole"
    );
    let turn = Arc::clone(&c.q.heavy_sh_join).try_acquire_owned().unwrap();
    let (r, _) = heavy_turn_job(Some(turn), || {
        let _budget = set_sh_spend_reader_page_budget(u64::MAX);
        read()
    });
    assert_eq!(r.unwrap(), c.lifted_at(&sh, &at3));
    // A caller the join or the spend reader answers is not refused with it.
    let _budget = set_sh_spend_reader_page_budget(1);
    let turn = Arc::clone(&c.q.heavy_sh_join).try_acquire_owned().unwrap();
    let (r, _) = heavy_turn_job(Some(turn), || {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        read()
    });
    assert_eq!(r.unwrap(), c.lifted_at(&sh, &at3), "cap lifted");
    let turn = Arc::clone(&c.q.heavy_sh_join).try_acquire_owned().unwrap();
    let (r, _) = heavy_turn_job(Some(turn), || {
        let _allow = allow_sh_spend_reader();
        let _max = set_sh_spend_reader_max_entries(100);
        read()
    });
    assert_eq!(r.unwrap(), c.lifted_at(&sh, &at3), "spend reader");
    // At the kept block nothing is read.
    let (r, again) = heavy_turn_job(None, || c.q.scripthash_chain_stats(&sh));
    assert!(!again && r.is_ok());
}

/// The mempool half of the stats takes the prevouts of a script with kept
/// totals above the cap, and the join of any other script the join or the
/// spend reader answers.
#[test]
fn the_mempool_half_follows_the_join_where_it_answers() {
    let (c, _genesis, sh) = seeded("sh-totals-over-cap");
    assert!(c.q.sh_totals_over_cap(&sh).unwrap());
    {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        assert!(!c.q.sh_totals_over_cap(&sh).unwrap(), "cap lifted");
    }
    let _allow = allow_sh_spend_reader();
    {
        let _max = set_sh_spend_reader_max_entries(2);
        assert!(c.q.sh_totals_over_cap(&sh).unwrap());
    }
    let _max = set_sh_spend_reader_max_entries(100);
    assert!(c.q.sh_totals_over_cap(&sh).unwrap(), "kept");
    let (unkept, _genesis, _coin) = over_cap_chain("sh-totals-over-cap-unkept");
    track(&unkept, 2);
    unkept.q.set_sh_totals(true);
    assert!(!unkept.q.sh_totals_over_cap(&sh).unwrap(), "spend reader");
}

/// A script whose transactions pay it several outputs each is within the
/// reader's bound by its creates and spenders, and passes it, or the cap on
/// one transaction's outputs, once they are decoded. Its stats are seeding
/// until they are kept. From then on the kept totals answer, and its mempool
/// half reads prevouts: the listunspent is refused.
#[test]
fn a_script_past_the_readers_bound_by_its_outputs_is_seeded() {
    for (outputs, max, why) in [
        (2, 5, "page read budget exceeded"),
        (5, 100, "has 5 outputs, cap 2)"),
    ] {
        let mut c = Chain::new("sh-totals-many-outputs");
        let g = c.coinbase(&[(50, B)]);
        c.q.set_genesis_coinbase_txid(g.tx.txid);
        c.block(&[g], 0);
        for v in 1..=3 {
            let cb = c.coinbase(&vec![(v, A); outputs]);
            c.block(&[cb], 0);
        }
        c.q.set_heavy_sh_creates(0);
        let sh = script_hash(A);
        track(&c, 2);
        let _allow = allow_sh_spend_reader();
        let _max = set_sh_spend_reader_max_entries(max);
        let past = c.q.scripthash_listunspent(&sh).unwrap_err().to_string();
        assert!(past.ends_with(why), "{past}");
        assert_eq!(cap_refusal(&c, &sh), past, "without totals");
        c.q.set_sh_totals(true);
        let seeding = rbitcoin_store::error::SH_TOTALS_SEEDING;
        assert_eq!(cap_refusal(&c, &sh), seeding);
        let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
        let slot =
            c.q.scripthash_chain_stats_slot_in(&sh, &mut None, &view)
                .unwrap_err();
        assert_eq!(slot.to_string(), seeding);
        seed_queue(&c);
        assert_eq!(c.joined(&sh), c.lifted(&sh));
        assert!(c.q.scripthash_listunspent(&sh).is_err());
        assert!(c.q.sh_totals_over_cap(&sh).unwrap());
    }
}
