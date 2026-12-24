//! Kept totals and the shared pass across stops, reorgs, faults and gaps.

use super::pass::{pass_dir, rich_chain, run, seed_all, CancelAfter};
use super::rebuild::{refill, wipe};
use super::*;
use rbitcoin_query::scripthash::heavy_turn_job;
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath::Sequential;
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, set_sh_spend_reader_page_budget,
};
use rbitcoin_query::QueryError;
use std::cell::Cell;
use std::sync::Arc;

fn kept(c: &Chain, sh: &[u8; 32]) -> Option<ScriptHashChainStats> {
    c.q.sh_totals.snapshot().records.get(sh).cloned()
}

fn step(c: &Chain) -> Option<[u8; 32]> {
    c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
        .unwrap()
}

/// A of [`over_cap_chain`], seeded on its own.
fn seeded(label: &str) -> (Chain, [u8; 32], [u8; 32]) {
    let (c, genesis, _coin) = over_cap_chain(label);
    track(&c, 2);
    c.q.set_sh_totals(true);
    c.q.force_sh_totals_path(Some(PerScript));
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

/// A shared pass is on disk before its files go.
#[test]
fn a_finished_pass_survives_a_stop_before_the_next_block() {
    let (c, genesis, keys, _spare) = rich_chain("sh-totals-pass-on-disk");
    c.q.force_sh_totals_path(Some(Sequential));
    seed_all(&c);
    assert!(!pass_dir(&c).exists());
    let c = c.reopen(genesis);
    for sh in &keys {
        assert_eq!(kept(&c, sh), Some(c.lifted(sh)));
    }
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

/// The pass takes its stats from the chain, so it keeps them also when the
/// spend index went off meanwhile.
#[test]
fn a_pass_ends_with_its_totals_without_the_spend_index() {
    let (c, _g, keys, _spare) = rich_chain("sh-totals-pass-no-index");
    c.q.force_sh_totals_path(Some(Sequential));
    assert_eq!(step(&c), None);
    assert!(c.q.sh_totals_pass_pending());
    c.q.set_sh_spend_index(false).unwrap();
    let r = run(&c, &mut Free(false));
    assert!(r.done, "{r:?}");
    assert_eq!(r.kept, keys.len() as u64);
}

/// A stop while a pass moves its stats to the kept block ends at the next
/// block, and the pass goes on from there without reading a create again.
#[test]
fn a_stop_keeps_how_far_the_stats_of_a_pass_came() {
    let (mut c, _g, keys, _spare) = rich_chain("sh-totals-pass-move-stop");
    c.q.force_sh_totals_path(Some(Sequential));
    assert_eq!(step(&c), None);
    let anchor = c.q.sh_totals_pass_state().unwrap().unwrap().anchor;
    for v in 0..20 {
        let cb = c.coinbase(&[(1 + v, A)]);
        c.block(&[cb], 0);
    }
    let r = run(&c, &mut CancelAfter(Cell::new(6)));
    assert!(!r.done && !r.restarted, "{r:?}");
    let state = c.q.sh_totals_pass_state().unwrap().expect("state");
    assert!(state.merging(), "{state:?}");
    assert!(
        state.anchor.0 > anchor.0 && state.anchor.0 < anchor.0 + 20,
        "{} from {}",
        state.anchor.0,
        anchor.0
    );
    // The block it came to leaves the chain: its rows are taken back.
    while c.q.tip_height().unwrap().0 >= state.anchor.0 {
        c.disconnect();
    }
    let cb = c.coinbase(&[(77, A)]);
    c.block(&[cb], 5);
    let r = run(&c, &mut Free(false));
    assert!(r.done && r.creates == 0, "{r:?}");
    for sh in &keys {
        assert_eq!(kept(&c, sh), Some(c.lifted(sh)));
    }
}

/// A stop between two runs writes the edges read since the last one.
#[test]
fn a_stopped_pass_keeps_its_edges() {
    let (c, _g, mut keys, _spare) = rich_chain("sh-totals-pass-edges");
    keys.sort_unstable();
    c.q.set_sh_totals_pass_sizes(2, 0);
    c.q.sh_totals_pass_start(&keys).unwrap();
    let r = run(&c, &mut CancelAfter(Cell::new(3)));
    let state = c.q.sh_totals_pass_state().unwrap().expect("state");
    assert!(r.creates > 0 && !r.done, "{r:?}");
    assert_eq!(state.next_fk, r.creates + 1);
    assert!(run(&c, &mut Free(false)).done);
    for sh in &keys {
        assert_eq!(kept(&c, sh), Some(c.lifted(sh)));
    }
}

/// A run file that is gone or cut starts the pass over instead of failing
/// it at every try.
#[test]
fn a_lost_run_starts_the_pass_over() {
    for cut in [false, true] {
        let (c, _g, keys, _spare) = rich_chain("sh-totals-pass-lost-run");
        c.q.force_sh_totals_path(Some(Sequential));
        c.q.set_sh_totals_pass_sizes(2, 1);
        assert_eq!(step(&c), None);
        assert!(!run(&c, &mut CancelAfter(Cell::new(3))).done);
        let path = pass_dir(&c).join("run.0");
        if cut {
            let bytes = std::fs::read(&path).unwrap();
            std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        let r = run(&c, &mut Free(false));
        assert!(r.restarted && !r.done, "{r:?}");
        seed_all(&c);
        for sh in &keys {
            assert_eq!(kept(&c, sh), Some(c.lifted(sh)));
        }
    }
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
/// and no further than the page budget.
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
    let (r, _) = heavy_turn_job(Some(turn), || {
        let _budget = set_sh_spend_reader_page_budget(u64::MAX);
        read()
    });
    assert_eq!(r.unwrap(), c.lifted_at(&sh, &at3));
    // At the kept block nothing is read.
    let (r, again) = heavy_turn_job(None, || c.q.scripthash_chain_stats(&sh));
    assert!(!again && r.is_ok());
}

/// A queued script that alone costs more than a shared pass is not seeded
/// on its own: the pass starts and keeps it with the others.
#[test]
fn a_queued_script_dearer_than_a_pass_is_left_to_it() {
    let (c, first, second) = two_tracked("sh-totals-queue-dear");
    c.q.force_sh_totals_path(Some(Sequential));
    assert_eq!(
        cap_refusal(&c, &first),
        rbitcoin_store::error::SH_TOTALS_SEEDING
    );
    assert_eq!(step(&c), None);
    assert_eq!(kept(&c, &first), None);
    assert_eq!(c.q.sh_totals.seeds_pending(), 0);
    seed_all(&c);
    for sh in [first, second] {
        assert_eq!(kept(&c, &sh), Some(c.lifted(&sh)));
    }
}

/// A shared pass reads the chain for the scripts it starts with, so it
/// waits while the spend index still completes histories. It then starts
/// with all of them, at once.
#[test]
fn a_shared_pass_waits_for_every_history() {
    let (mut c, a, d) = one_tracked_one_at_the_cap("sh-totals-pass-waits");
    c.q.force_sh_totals_path(Some(Sequential));
    let cb = c.coinbase(&[(21, D)]);
    c.block(&[cb], 0);
    assert_eq!(c.q.sh_spend.tracked_len(), 2, "D crossed the cap");
    assert_eq!(step(&c), None);
    assert!(!c.q.sh_totals_pass_pending(), "D has no history yet");
    assert!(!c.q.sh_totals_wait(std::time::Duration::ZERO));
    fill(&c);
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "due");
    assert_eq!(step(&c), None);
    let mut both = vec![a, d];
    both.sort_unstable();
    assert_eq!(c.q.sh_totals_pass_state().unwrap().unwrap().scripts, both);
}
