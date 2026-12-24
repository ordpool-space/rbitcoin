//! The shared seed pass of the kept totals against the per-script seed and
//! the lifted join.

use super::*;
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath;
use rbitcoin_query::sh_totals_pass::{ShTotalsPassRun, SH_TOTALS_PASS_DIR};
use std::cell::Cell;

/// A chain with scripts A, B, C and the unspendable U above the cap of 1,
/// tracked with a complete spend history, and kept totals on: a coin spent
/// long after its create, a tx that spends and pays the same script,
/// several outputs to one script in one tx, a tx spending two outputs of
/// one script, a tx spending outputs of two scripts, a spend in the same
/// block as its create, unspendable outputs, the genesis coinbase, and a
/// disconnect with its replacement. Returns the chain, the genesis txid, the
/// scripts, and a tx with two unspent coins of A.
pub(super) fn rich_chain(label: &str) -> (Chain, [u8; 32], Vec<[u8; 32]>, [u8; 32]) {
    let mut c = Chain::new(label);
    let g = c.coinbase(&[(50, A)]);
    let genesis = g.tx.txid;
    c.q.set_genesis_coinbase_txid(genesis);
    c.block(&[g], 0);
    let cb1 = c.coinbase(&[(50, A), (0, U)]);
    let cb1_txid = cb1.tx.txid;
    c.block(&[cb1], 0);
    let cb2 = c.coinbase(&[(30, B), (0, U), (11, A), (12, A)]);
    let cb2_txid = cb2.tx.txid;
    c.block(&[cb2], 0);
    let cb3 = c.coinbase(&[(1, C)]);
    let t3 = c.spend(&[(cb1_txid, 0)], &[(20, A), (25, B)]);
    let t3_txid = t3.tx.txid;
    c.block(&[cb3, t3], 0);
    let cb4 = c.coinbase(&[(7, A), (1, C)]);
    let cb4_txid = cb4.tx.txid;
    let pay = c.spend(&[(t3_txid, 1)], &[(24, A)]);
    let same = c.spend(&[(pay.tx.txid, 0)], &[(23, C)]);
    c.block(&[cb4, pay, same], 0);
    let cb5 = c.coinbase(&[(1, C)]);
    let both = c.spend(&[(cb2_txid, 2), (cb2_txid, 3)], &[(22, B), (1, A)]);
    c.block(&[cb5, both], 0);
    let cb6 = c.coinbase(&[(1, C)]);
    let t6 = c.spend(&[(cb2_txid, 0), (cb4_txid, 0)], &[(36, C)]);
    c.block(&[cb6, t6], 0);
    c.disconnect();
    let cb6b = c.coinbase(&[(2, B)]);
    let t6b = c.spend(&[(cb4_txid, 0), (cb2_txid, 0)], &[(6, A)]);
    c.block(&[cb6b, t6b], 9);
    let spare = c.coinbase(&[(40, A), (41, A), (3, C)]);
    let spare_txid = spare.tx.txid;
    c.block(&[spare], 0);
    track(&c, 1);
    c.q.set_sh_totals(true);
    let keys: Vec<[u8; 32]> = [A, B, C, U].iter().map(|s| script_hash(s)).collect();
    for sh in &keys {
        assert_eq!(c.q.sh_spend.history_complete(sh), Some(true));
    }
    (c, genesis, keys, spare_txid)
}

/// Blocks on top of the anchor: a block spending a coin of A to A and B
/// with a spend of that in the same block, disconnected and replaced by
/// one spending both coins of `spare` to C, then a block paying A.
fn blocks_after_the_anchor(c: &mut Chain, spare: [u8; 32]) {
    let cb = c.coinbase(&[(1, C)]);
    let t1 = c.spend(&[(spare, 0)], &[(3, A), (2, B)]);
    let t2 = c.spend(&[(t1.tx.txid, 0)], &[(1, C)]);
    c.block(&[cb, t1, t2], 0);
    c.disconnect();
    let cb = c.coinbase(&[(2, C)]);
    let t = c.spend(&[(spare, 0), (spare, 1)], &[(80, C)]);
    c.block(&[cb, t], 4);
    let cb = c.coinbase(&[(9, A), (8, A)]);
    c.block(&[cb], 0);
}

/// Seed until there is nothing left: queued scripts, the shared pass under
/// way, the tracked scripts.
pub(super) fn seed_all(c: &Chain) {
    loop {
        let seeded =
            c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
                .unwrap();
        if seeded.is_none() && !c.q.sh_totals_pass_pending() {
            break;
        }
    }
}

pub(super) fn run(
    c: &Chain,
    pacer: &mut dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer,
) -> ShTotalsPassRun {
    c.q.sh_totals_pass_run(Default::default(), pacer).unwrap()
}

pub(super) fn pass_dir(c: &Chain) -> std::path::PathBuf {
    c._dir.path().join(SH_TOTALS_PASS_DIR)
}

/// A pacer that is cancelled from its `n`th check on.
pub(super) struct CancelAfter(pub(super) Cell<u32>);

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for CancelAfter {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        let n = self.0.get();
        self.0.set(n.saturating_sub(1));
        n == 0
    }
}

/// The shared pass keeps, for every tracked script, the totals the
/// per-script seed keeps on an identical chain, and both equal the lifted
/// join: with the pass anchored below blocks that a disconnect and its
/// replacement change, so the pass moves its stats to the kept height. The
/// per-script seed path reads none of the pass's files.
#[test]
fn the_shared_pass_equals_the_per_script_seed() {
    let (mut shared, _g, keys, spare) = rich_chain("sh-totals-pass-diff-shared");
    let (mut single, _g2, _keys, spare2) = rich_chain("sh-totals-pass-diff-single");
    assert_eq!(spare, spare2, "identical chains");
    shared
        .q
        .force_sh_totals_path(Some(ShSpendHistoryPath::Sequential));
    single
        .q
        .force_sh_totals_path(Some(ShSpendHistoryPath::PerScript));
    assert_eq!(
        shared
            .q
            .sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        None,
        "the shared pass starts"
    );
    assert!(shared.q.sh_totals_pass_pending());
    let anchor = shared
        .q
        .sh_totals_pass_state()
        .unwrap()
        .expect("state")
        .anchor;
    blocks_after_the_anchor(&mut shared, spare);
    blocks_after_the_anchor(&mut single, spare2);
    seed_all(&shared);
    seed_all(&single);
    assert!(!pass_dir(&shared).exists(), "pass files removed");
    assert!(
        !pass_dir(&single).exists(),
        "no pass on the per-script path"
    );
    let (got, want) = (shared.q.sh_totals.snapshot(), single.q.sh_totals.snapshot());
    assert!(got.through.unwrap().0 > anchor.0, "moved above the anchor");
    assert_eq!(got.through, want.through);
    for sh in &keys {
        let lifted = shared.lifted(sh);
        assert_eq!(got.records.get(sh), Some(&lifted), "shared pass");
        assert_eq!(want.records.get(sh), Some(&lifted), "per-script seed");
        assert_eq!(fold(&shared, sh), lifted);
    }
    let a = &got.records[&keys[0]];
    assert_eq!(
        (a.funded_txo_count, a.spent_txo_count),
        (12, 7),
        "genesis left out; multi-output txs, same-block spends and two-output spends counted"
    );
    let u = &got.records[&keys[3]];
    assert_eq!(
        (u.tx_count, u.funded_txo_count),
        (2, 0),
        "unspendable: history only"
    );
}

/// A pass whose anchor block a reorg replaces starts over before it reads
/// on: its files go, nothing is kept from it, and the next pass keeps the
/// lifted join.
#[test]
fn a_reorg_of_the_anchor_starts_the_pass_over() {
    let (mut c, _g, keys, _spare) = rich_chain("sh-totals-pass-reorg");
    c.q.force_sh_totals_path(Some(ShSpendHistoryPath::Sequential));
    c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
        .unwrap();
    let anchor = c.q.sh_totals_pass_state().unwrap().expect("state").anchor;
    c.disconnect();
    let cb = c.coinbase(&[(5, A)]);
    c.block(&[cb], 3);
    let tip = c.q.tip_height().unwrap().0;
    assert_eq!(tip, anchor.0, "the anchor's height, another block");
    let r = run(&c, &mut Free(false));
    assert!(r.restarted && !r.done, "{r:?}");
    assert_eq!(
        r.creates, 0,
        "the anchor is checked before any create is read"
    );
    assert!(!pass_dir(&c).exists());
    for sh in &keys {
        assert!(!c.q.sh_totals.snapshot().records.contains_key(sh));
    }
    seed_all(&c);
    for sh in &keys {
        assert_eq!(
            c.q.sh_totals.snapshot().records.get(sh),
            Some(&c.lifted(sh))
        );
    }
}

/// A pass stopped mid-way resumes after a restart from its last run: it
/// reads only the creates after the checkpoint and keeps the lifted join.
/// Meanwhile the status names the pass, its position and its end.
#[test]
fn the_pass_resumes_after_a_restart() {
    let (c, genesis, keys, _spare) = rich_chain("sh-totals-pass-resume");
    c.q.set_sh_totals_pass_sizes(2, 1);
    c.q.sh_totals_pass_start(&{
        let mut k = keys.clone();
        k.sort_unstable();
        k
    })
    .unwrap();
    let first = run(&c, &mut CancelAfter(Cell::new(3)));
    assert!(!first.done && !first.restarted, "{first:?}");
    let state = c.q.sh_totals_pass_state().unwrap().expect("state");
    assert!(state.runs >= 2, "{state:?}");
    assert!(
        state.next_fk > 1 && state.next_fk <= state.last_fk,
        "{state:?}"
    );
    assert_eq!(first.creates, state.next_fk - 1, "every chunk checkpointed");
    let progress = c.q.sh_totals_progress().expect("totals on");
    let pass = progress.pass.expect("pass under way");
    assert_eq!(progress.kept, 0);
    assert_eq!((pass.scripts, pass.merging), (keys.len() as u64, false));
    assert!(pass.done > 0 && pass.done < pass.total, "{pass:?}");
    let status = c.q.sh_spend_status().expect("index on");
    assert_eq!(
        status.totals,
        c.q.sh_totals_progress(),
        "the status carries it"
    );

    let want: Vec<ScriptHashChainStats> = keys.iter().map(|sh| c.lifted(sh)).collect();
    let c = c.reopen(genesis);
    c.q.set_sh_totals_pass_sizes(2, 1);
    let again = c.q.sh_totals_pass_state().unwrap().expect("state kept");
    assert_eq!(again, state, "state survives the restart");
    let rest = run(&c, &mut Free(false));
    assert!(rest.done, "{rest:?}");
    assert_eq!(
        rest.creates,
        state.last_fk - state.next_fk + 1,
        "resumed, not from the start"
    );
    for (sh, want) in keys.iter().zip(&want) {
        assert_eq!(c.q.sh_totals.snapshot().records.get(sh), Some(want));
    }
    let done = c.q.sh_totals_progress().expect("totals on");
    assert_eq!((done.kept, done.pass), (keys.len() as u64, None));
}

/// The pass reads every create and decodes every output once, whether it
/// seeds one script or four: its reads do not grow with the scripts. Only
/// the spend slots it reads grow, one per coin of a pass script.
#[test]
fn the_pass_reads_each_create_once_whatever_the_scripts() {
    let (one, _g, keys, _spare) = rich_chain("sh-totals-pass-reads-one");
    let (all, _g2, _keys, _spare2) = rich_chain("sh-totals-pass-reads-all");
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    one.q.sh_totals_pass_start(&[keys[0]]).unwrap();
    all.q.sh_totals_pass_start(&sorted).unwrap();
    let last = one
        .q
        .sh_totals_pass_state()
        .unwrap()
        .expect("state")
        .last_fk;
    let (r1, r4) = (run(&one, &mut Free(false)), run(&all, &mut Free(false)));
    assert!(r1.done && r4.done);
    assert_eq!((r1.creates, r4.creates), (last, last));
    assert_eq!(r1.outputs, r4.outputs, "every output decoded once");
    let outputs: u64 = (1..=last)
        .map(|fk| one.q.get_tx(Fk(fk)).unwrap().output_count as u64)
        .sum();
    assert_eq!(r1.outputs, outputs);
    let a = one.lifted(&keys[0]);
    assert_eq!(
        r1.slots,
        u64::from(a.funded_txo_count),
        "one slot per coin of A"
    );
    assert!(r4.slots > r1.slots);
    assert_eq!((r1.kept, r4.kept), (1, 4));
}

/// A pacer that reads the stats of each of `reads` at its first check, so
/// the reads queue those scripts while the pass runs.
struct ReadsMidPass<'a> {
    q: &'a Query,
    reads: Vec<[u8; 32]>,
    done: Cell<bool>,
}

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for ReadsMidPass<'_> {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        if !self.done.replace(true) {
            for sh in &self.reads {
                let err = self.q.scripthash_chain_stats(sh).unwrap_err();
                assert_eq!(err.to_string(), rbitcoin_store::error::SH_TOTALS_SEEDING);
            }
        }
        false
    }
}

/// Reads during the pass go first: a queued script outside the pass is
/// seeded on its own before the pass goes on, while a queued pass script
/// whose creates cost more than the rest of the pass waits for the pass.
/// Both end with the lifted join.
#[test]
fn reads_during_the_pass_go_first() {
    let (c, inside, outside) = two_tracked("sh-totals-pass-reads");
    c.q.sh_totals_pass_start(&[inside]).unwrap();
    let r = run(
        &c,
        &mut ReadsMidPass {
            q: &c.q,
            reads: vec![inside, outside],
            done: Cell::new(false),
        },
    );
    assert!(r.done, "{r:?}");
    assert_eq!(r.reads_served, 1, "the script outside the pass");
    assert_eq!(r.kept, 1, "the pass kept its own script");
    for sh in [inside, outside] {
        assert_eq!(
            c.q.sh_totals.snapshot().records.get(&sh),
            Some(&c.lifted(&sh))
        );
    }
}

/// A pacer whose clock stood at 1000 s when the pass began and moves only
/// by its sleeps, with this thread's own reads as the process's.
struct LateClock {
    slept: std::time::Duration,
}

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for LateClock {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        Some(rbitcoin_query::sh_spend_backfill::ProcIo {
            read_bytes: self.own_bytes(),
            ..Default::default()
        })
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::from_secs(1000) + self.slept
    }
    fn sleep(&mut self, d: std::time::Duration) {
        self.slept += d;
    }
    fn cancelled(&self) -> bool {
        false
    }
}

/// A seed a read asks for during the pass is held to the read budget from
/// its own first read, not by the time the pass has run before it, and the
/// pass after it owes its own reads only: the whole run sleeps what its
/// reads cost.
#[test]
fn a_seed_inside_the_pass_keeps_the_read_budget() {
    let (c, inside, outside) = two_tracked("sh-totals-pass-pace");
    c.q.sh_totals_pass_start(&[inside]).unwrap();
    assert!(c.q.scripthash_chain_stats(&outside).is_err(), "queued");
    let throttle = rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle {
        read_kib_s: 1,
        ..Default::default()
    };
    let mut pacer = LateClock {
        slept: Default::default(),
    };
    let r = c.q.sh_totals_pass_run(throttle, &mut pacer).unwrap();
    assert!(r.done && r.reads_served == 1, "{r:?}");
    let due = r.read_bytes / 1024;
    let slept = pacer.slept.as_secs();
    assert!(
        slept >= due / 2 && slept <= due,
        "slept {slept} s for reads of {due} s, {r:?}"
    );
}

/// A tracked script electrs leaves out (`OP_RETURN` first,
/// [`rbitcoin_query::scripthash::electrs_skips_script`]) has a create count
/// of 0, so neither seed keeps totals for it and its stats stay the empty
/// join; a spendable script of the same blocks is kept as usual.
#[test]
fn a_script_electrs_leaves_out_gets_no_kept_totals() {
    const R: &[u8] = &[0x6a, 0x01, 0x02];
    let mut c = Chain::new("sh-totals-skipped-script");
    let g = c.coinbase(&[(50, A)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    let cb1 = c.coinbase(&[(50, A), (0, R)]);
    c.block(&[cb1], 0);
    let cb2 = c.coinbase(&[(30, A), (0, R)]);
    c.block(&[cb2], 0);
    track(&c, 1);
    c.q.set_sh_totals(true);
    let (a, r) = (script_hash(A), script_hash(R));
    assert_eq!(c.q.sh_spend.history_complete(&r), Some(true), "tracked");
    assert_eq!(c.q.scripthash_create_count(&r).unwrap(), 0);
    seed_all(&c);
    let kept = c.q.sh_totals.snapshot();
    assert_eq!(kept.records.get(&a), Some(&c.lifted(&a)));
    assert_eq!(kept.records.get(&r), None);
    assert_eq!(c.joined(&r), ScriptHashChainStats::default());
}

/// The shared pass over the tracked scripts leaves out a script electrs
/// does not index: the pass holds only the other script, and only that one
/// is kept.
#[test]
fn the_shared_pass_leaves_out_a_script_electrs_skips() {
    let (c, _genesis, a, r) = skipped_tracked("sh-totals-skip-shared");
    c.q.set_sh_totals(true);
    c.q.force_sh_totals_path(Some(ShSpendHistoryPath::Sequential));
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        None,
        "the shared pass starts"
    );
    let state = c.q.sh_totals_pass_state().unwrap().expect("a pass");
    assert_eq!(state.scripts, vec![a], "A only");
    seed_all(&c);
    let kept = c.q.sh_totals.snapshot();
    assert_eq!(kept.records.keys().collect::<Vec<_>>(), vec![&a]);
    assert_eq!(kept.records.get(&a), Some(&c.lifted(&a)));
    assert!(!kept.records.contains_key(&r));
}

/// After a shared pass kept the tracked scripts, a script that crosses the
/// cap is seeded on its own as soon as its history is there, without
/// another pass and without waiting for the next one to be due.
#[test]
fn a_script_crossing_the_cap_after_the_shared_pass_is_seeded() {
    let (mut c, a, d) = one_tracked_one_at_the_cap("sh-totals-cross-after-shared");
    c.q.force_sh_totals_path(Some(ShSpendHistoryPath::Sequential));
    seed_all(&c);
    assert!(
        c.q.sh_totals.snapshot().records.contains_key(&a),
        "kept by the pass"
    );
    assert!(!c.q.sh_totals_pass_pending());
    c.q.force_sh_totals_path(Some(ShSpendHistoryPath::PerScript));
    d_crosses_the_cap(&mut c, &d);
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "D is due");
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(d),
        "seeded on its own"
    );
    assert!(!c.q.sh_totals_pass_pending(), "no second shared pass");
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&d),
        Some(&c.lifted(&d))
    );
}

/// The pass reads the spend slots, which a confirm write fills only after
/// it published the block: a pass anchored at that block waits, and then
/// counts the block's spends.
#[test]
fn the_shared_pass_waits_for_the_spend_slots_of_its_anchor() {
    let (mut c, _g, mut keys, spare) = rich_chain("sh-totals-pass-slots");
    keys.sort_unstable();
    c.q.force_sh_totals_path(Some(ShSpendHistoryPath::Sequential));
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(spare, 0), (spare, 1)], &[(80, C)]);
    let annotate = c.block_unannotated(&[cb, t]);
    c.q.sh_totals_pass_start(&keys).unwrap();
    let err =
        c.q.sh_totals_pass_run(Default::default(), &mut Free(false))
            .unwrap_err();
    assert!(matches!(err, rbitcoin_query::QueryError::Stale(_)), "{err}");
    assert!(c.q.sh_totals_pass_pending(), "the pass goes on later");
    annotate(&c.q);
    assert!(run(&c, &mut Free(false)).done);
    let kept = c.q.sh_totals.snapshot().records;
    for sh in &keys {
        assert_eq!(kept.get(sh), Some(&c.lifted(sh)));
    }
}
