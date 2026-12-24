//! Folds and the shared pass while the scripthash index is rebuilt under
//! them, and seeds that reads interrupt.

use super::*;
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendPacer};
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath;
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

/// A pacer that wipes the create lists at its `at`th call of `io` or
/// `elapsed`.
pub(crate) struct WipeAt<'a> {
    pub(crate) q: &'a Query,
    pub(crate) at: u32,
}

impl WipeAt<'_> {
    fn tick(&mut self) {
        self.at = self.at.wrapping_sub(1);
        if self.at == 0 {
            wipe(self.q);
        }
    }
}

impl ShSpendPacer for WipeAt<'_> {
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
    let mut pacer = WipeAt { q: &c.q, at: 1 };
    let got =
        c.q.sh_totals_fold(&sh, &view, Default::default(), &mut pacer);
    assert!(matches!(got, Err(QueryError::Stale(_))), "{got:?}");
    refill(&c.q);
    assert_eq!(fold(&c, &sh), whole);
}

/// The shared pass ends its reads while the scripthash index is rebuilt: it
/// keeps its runs, and stores its totals after the rebuild.
#[test]
fn a_rebuild_at_the_end_of_the_pass_keeps_its_runs() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-pass-rebuild");
    let sh = script_hash(A);
    track(&c, 2);
    c.q.set_sh_totals(true);
    c.q.force_sh_totals_path(Some(ShSpendHistoryPath::Sequential));
    c.q.sh_totals_pass_start(&[sh]).unwrap();
    // `io` at the start, then the chunk's `io` and `elapsed`.
    let mut pacer = WipeAt { q: &c.q, at: 3 };
    let run = c.q.sh_totals_pass_run(Default::default(), &mut pacer);
    assert!(matches!(run, Err(QueryError::Stale(_))), "{run:?}");
    assert!(c.q.sh_totals_pass_pending(), "the runs stay");
    refill(&c.q);
    let run =
        c.q.sh_totals_pass_run(Default::default(), &mut Free(false))
            .unwrap();
    assert!(run.done && run.kept == 1 && run.creates == 0, "{run:?}");
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&sh),
        Some(&c.lifted(&sh))
    );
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
