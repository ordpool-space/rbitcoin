//! Folds while the scripthash index changes under them, and seeds that reads
//! interrupt.

use super::*;
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendPacer};
use rbitcoin_query::{QueryError, ScriptHashChainStats};
use std::time::Duration;

/// Degrade the scripthash index and wipe its create lists, as a fault and
/// the first steps of the rebuild do. Finished by [`refill`].
pub(crate) fn wipe(q: &Query) {
    q.mark_sh_degraded("test");
    let rebuild = q.begin_sh_rebuild(None).unwrap().expect("degraded");
    rebuild.drain_and_wipe(None).unwrap();
}

pub(crate) fn refill(q: &Query) {
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    q.apply_sh_pending().unwrap();
}

/// Disconnect the top `n` blocks and connect the same blocks again.
pub(crate) fn blink(q: &Query, n: u32) {
    let tip = q.tip_height().unwrap().0;
    let hashes: Vec<[u8; 32]> = (tip + 1 - n..=tip)
        .map(|h| q.header_at_height(Height(h)).unwrap().unwrap().1.hash)
        .collect();
    for _ in 0..n {
        q.disconnect_tip().unwrap();
    }
    for (h, hash) in (tip + 1 - n..).zip(&hashes) {
        q.confirm_block(Height(h), hash).unwrap();
        q.apply_sh_pending().unwrap();
    }
}

/// A pacer that runs `act` at its `at`th call of `io` or `elapsed`.
pub(crate) struct ActAt<'a> {
    pub(crate) q: &'a Query,
    pub(crate) at: u32,
    pub(crate) act: &'a dyn Fn(&Query),
}

impl ActAt<'_> {
    fn tick(&mut self) {
        self.at = self.at.wrapping_sub(1);
        if self.at == 0 {
            (self.act)(self.q);
        }
    }
}

impl ShSpendPacer for ActAt<'_> {
    fn io(&mut self) -> Option<ProcIo> {
        self.tick();
        None
    }
    fn elapsed(&mut self) -> Duration {
        self.tick();
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// A fold whose create lists a rebuild wiped is refused, not answered from
/// what was left of them.
#[test]
fn a_fold_across_a_rebuild_is_stale() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-fold-rebuild");
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    let whole = fold(&c, &sh);
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    let mut pacer = ActAt {
        q: &c.q,
        at: 1,
        act: &wipe,
    };
    let got =
        c.q.sh_totals_fold(&sh, &view, Default::default(), &mut pacer);
    assert!(matches!(got, Err(QueryError::Stale(_))), "{got:?}");
    refill(&c.q);
    assert_eq!(fold(&c, &sh), whole);
}

/// A fold that ends while a disconnect rewrites the lists is refused: the
/// block's entries are gone from them before the tip is lower, so the view
/// still reads as live. A tracked script whose seed ends so keeps its turn.
#[test]
fn a_fold_during_an_unlink_is_stale() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-fold-frozen");
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    let whole = fold(&c, &sh);
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    let held = std::cell::RefCell::new(None);
    let freeze = |_: &Query| *held.borrow_mut() = Some(c.q.freeze_sh_readers());
    let mut pacer = ActAt {
        q: &c.q,
        at: 1,
        act: &freeze,
    };
    let got =
        c.q.sh_totals_fold(&sh, &view, Default::default(), &mut pacer);
    assert!(view.still_live(&c.q).unwrap());
    assert!(matches!(got, Err(QueryError::Stale(_))), "{got:?}");
    // A freeze dropped here marks the index degraded.
    drop(held.take().expect("frozen"));
    refill(&c.q);
    assert_eq!(fold(&c, &sh), whole);

    assert_eq!(c.q.sh_totals_queue_tracked(), 1);
    // Past the lookup of the script, which reads through the pacer too.
    pacer.at = 3;
    let got = c.q.sh_totals_seed_next(Default::default(), &mut pacer);
    assert!(matches!(got, Err(QueryError::Stale(_))), "{got:?}");
    drop(held.take().expect("frozen"));
    refill(&c.q);
    assert!(
        c.q.sh_totals_wait(Duration::ZERO),
        "the script keeps its turn"
    );
    seed_queue(&c);
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&sh),
        Some(&c.lifted(&sh))
    );
}

/// A script of the pass looked up while a rebuild has its create list wiped
/// keeps its turn: it is seeded once the list is back.
#[test]
fn a_script_looked_up_in_a_rebuild_keeps_its_turn() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-lookup-rebuild");
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    let mut pacer = ActAt {
        q: &c.q,
        at: 1,
        act: &wipe,
    };
    let got = c.q.sh_totals_seed_next(Default::default(), &mut pacer);
    assert!(matches!(got, Err(QueryError::Stale(_))), "{got:?}");
    refill(&c.q);
    seed_queue(&c);
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&sh),
        Some(&c.lifted(&sh))
    );
}

/// A fold whose block left the best chain and came back while it read is
/// refused, though its view reads as live again: the lists were without the
/// block's entries for a while. A block above the view changes nothing.
#[test]
fn a_fold_across_a_block_that_left_and_came_back_is_stale() {
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-fold-blink");
    let cb = c.coinbase(&[(5, A)]);
    c.block(&[cb], 0);
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    let whole = fold(&c, &sh);
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    let at = |view: &rbitcoin_query::ChainView| {
        let mut pacer = ActAt {
            q: &c.q,
            at: 1,
            act: &|q| blink(q, 1),
        };
        c.q.sh_totals_fold(&sh, view, Default::default(), &mut pacer)
    };
    let got = at(&view);
    assert!(view.still_live(&c.q).unwrap());
    assert!(matches!(got, Err(QueryError::Stale(_))), "{got:?}");
    assert_eq!(fold(&c, &sh), whole);
    let below = c.view_at(view.height.0 - 1);
    assert_eq!(at(&below).unwrap(), Some(c.lifted_at(&sh, &below)));
}

/// The tip block, which pays and spends the script, leaves the best chain at
/// one read of the script's seed and is back at a later one, or stays away.
/// The seed reads without the block's entries in between. The kept totals
/// are the full join's afterwards.
#[test]
fn a_seed_across_a_disconnect_ends_at_the_join() {
    let sh = script_hash(A);
    // The calls of the pacer in one undisturbed seed.
    let calls = std::cell::Cell::new(u32::MAX);
    let seed = |leave: u32, back: u32| {
        let (mut c, _genesis, coin) = over_cap_chain("sh-totals-seed-disconnect");
        let cb = c.coinbase(&[(5, A)]);
        let spend = c.spend(&[(coin, 0)], &[(4, A), (3, B)]);
        c.block(&[cb, spend], 0);
        track(&c, 2);
        c.q.set_sh_totals(true);
        let (h, _, hash) = c.tip.unwrap();
        let mut pacer = AtCalls {
            n: 0,
            act: &|n| {
                if n == leave {
                    c.q.disconnect_tip().unwrap();
                }
                if n == back {
                    c.q.confirm_block(Height(h), &hash).unwrap();
                    c.q.apply_sh_pending().unwrap();
                }
            },
        };
        c.q.sh_totals.queue_seed(&sh);
        let got = c.q.sh_totals_seed_next(Default::default(), &mut pacer);
        assert!(
            matches!(got, Ok(_) | Err(QueryError::Stale(_))),
            "leave={leave} back={back}: {got:?}"
        );
        if leave == 0 {
            calls.set(pacer.n);
        }
        c.q.sh_totals.queue_seed(&sh);
        seed_queue(&c);
        assert_eq!(c.joined(&sh), c.lifted(&sh), "leave={leave} back={back}");
    };
    seed(0, 0);
    let calls = calls.get();
    assert!(calls > 2, "the seed reads through the pacer");
    // Away for one whole read, which is two calls, then for good.
    for leave in (1..calls).step_by(2) {
        seed(leave, leave + 2);
    }
    seed(1, u32::MAX);
}

/// A pacer that calls `act` with the number of each `io` or `elapsed` call.
struct AtCalls<'a> {
    n: u32,
    act: &'a dyn Fn(u32),
}

impl AtCalls<'_> {
    fn tick(&mut self) {
        self.n += 1;
        (self.act)(self.n);
    }
}

impl ShSpendPacer for AtCalls<'_> {
    fn io(&mut self) -> Option<ProcIo> {
        self.tick();
        None
    }
    fn elapsed(&mut self) -> Duration {
        self.tick();
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// A pacer that wipes the scripthash index at its `at`th call and fills it
/// again when it sleeps after that.
struct WipeAt<'a> {
    act: ActAt<'a>,
    calls: u32,
    slept: u32,
}

impl ShSpendPacer for WipeAt<'_> {
    fn io(&mut self) -> Option<ProcIo> {
        self.calls += 1;
        self.act.io()
    }
    fn elapsed(&mut self) -> Duration {
        self.calls += 1;
        self.act.elapsed()
    }
    fn sleep(&mut self, _: Duration) {
        if self.act.q.rebuild_sh_if_degraded(None).unwrap() {
            self.act.q.apply_sh_pending().unwrap();
            self.slept += 1;
        }
    }
    fn cancelled(&self) -> bool {
        false
    }
}

/// A finished fold is kept while the scripthash height is unknown: the seed
/// goes on with it.
#[test]
fn a_finished_fold_outlives_a_stale_height() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-fold-kept");
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    let mut pacer = WipeAt {
        act: ActAt {
            q: &c.q,
            at: 0,
            act: &wipe,
        },
        calls: 0,
        slept: 0,
    };
    let folded =
        c.q.sh_totals_fold(&sh, &view, Default::default(), &mut pacer)
            .unwrap();
    pacer.act.at = pacer.calls + 1;
    c.q.sh_totals.queue_seed(&sh);
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut pacer)
            .unwrap(),
        Some(sh)
    );
    assert_eq!(pacer.slept, 1);
    assert_eq!(c.q.sh_totals.snapshot().records.get(&sh), folded.as_ref());
}

/// A seed whose block is not the kept totals' block moves the one that is
/// behind: the empty totals off a block a reorg took out, or the folded
/// stats over a block that came during the fold.
#[test]
fn a_seed_and_the_kept_block_meet() {
    for came in [false, true] {
        let (mut c, _genesis, coin) = over_cap_chain("sh-totals-seed-meets");
        let sh = script_hash(A);
        track(&c, 2);
        c.q.set_sh_totals(true);
        let cb = c.coinbase(&[(5, A)]);
        let spend = c.spend(&[(coin, 0)], &[(4, A), (3, B)]);
        c.block(&[cb, spend], 0);
        let (h, _, hash) = c.tip.unwrap();
        c.disconnect();
        assert_eq!(c.q.sh_totals.snapshot().through, Some((h, hash)));
        let act = |q: &Query| {
            if came {
                q.confirm_block(Height(h), &hash).unwrap();
                q.apply_sh_pending().unwrap();
            }
        };
        let mut pacer = ActAt {
            q: &c.q,
            at: 1,
            act: &act,
        };
        c.q.sh_totals.queue_seed(&sh);
        let seeded = c.q.sh_totals_seed_next(Default::default(), &mut pacer);
        assert_eq!(seeded.unwrap(), Some(sh));
        let kept = c.q.sh_totals.snapshot();
        assert_eq!(kept.through.unwrap().0, h - u32::from(!came));
        assert_eq!(kept.records.get(&sh), Some(&c.lifted(&sh)), "{came}");
    }
}

/// Reads that keep queueing other scripts stop a tracked script's seed
/// once: its next seed runs to the end.
#[test]
fn reads_stop_a_tracked_seed_only_once() {
    let (c, first, second) = two_tracked("sh-totals-yield-once");
    let read = |read| ReadMidSeed {
        q: &c.q,
        read,
        done: std::cell::Cell::new(false),
    };
    let next = |p: &mut dyn ShSpendPacer| c.q.sh_totals_seed_next(Default::default(), p).unwrap();
    let kept = |sh: &[u8; 32]| -> Option<ScriptHashChainStats> {
        c.q.sh_totals.snapshot().records.get(sh).cloned()
    };
    assert_eq!(next(&mut read(second)), Some(first));
    assert_eq!(kept(&first), None, "made way for the read");
    // The queued script goes unseeded, so the next read queues it again.
    assert_eq!(next(&mut Free(true)), Some(second));
    assert_eq!(kept(&second), None);
    assert_eq!(next(&mut read(second)), Some(first));
    assert_eq!(kept(&first), Some(c.lifted(&first)));
}
