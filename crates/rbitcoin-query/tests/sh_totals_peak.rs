//! The memory a kept-totals fold holds, process-wide. Its own test binary
//! with one test, so no other test's allocations land in the count.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::{ScriptHashOutpoint, ShJoinNeed};
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendBackfillThrottle, ShSpendPacer};
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath;
use rbitcoin_query::sh_totals::SH_TOTALS_FOLD_WINDOW;
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, ScriptHashChainStats, TxApply};
use rbitcoin_store::{script_hash, InputParent, InputRecord, OutputRecord, TxRecord};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;

/// Bytes the process holds through the allocator, and the most it held
/// since [`peak_by`] last reset it. Every thread counts.
static HELD: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);

fn hold(delta: i64) {
    let now = HELD.fetch_add(delta, Ordering::Relaxed) + delta;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

struct Held;

// SAFETY: every call forwards to `System` with the caller's layout and
// pointer unchanged; the counters are atomics, which need no allocation.
unsafe impl GlobalAlloc for Held {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        hold(layout.size() as i64);
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        hold(layout.size() as i64);
        // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        hold(new_size as i64 - layout.size() as i64);
        // SAFETY: the caller upholds `GlobalAlloc::realloc`'s contract.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        hold(-(layout.size() as i64));
        // SAFETY: the caller upholds `GlobalAlloc::dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Held = Held;

/// Run `f`; the most bytes the process held at once meanwhile, above what
/// it held when `f` started.
fn peak_by<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let start = HELD.load(Ordering::Relaxed);
    PEAK.store(start, Ordering::Relaxed);
    let out = f();
    let peak = PEAK.load(Ordering::Relaxed);
    (out, (peak - start).max(0) as u64)
}

const A: &[u8] = &[0x52];
const B: &[u8] = &[0x53];
const C: &[u8] = &[0x54];

fn txid(seed: &mut u32) -> [u8; 32] {
    *seed += 1;
    let mut t = [0u8; 32];
    t[..4].copy_from_slice(&seed.to_le_bytes());
    t[31] = 0x7b;
    t
}

fn tx(seed: &mut u32, inputs: Vec<InputRecord>, outs: &[(u64, &[u8])]) -> TxApply {
    let txid = txid(seed);
    let inputs = if inputs.is_empty() {
        vec![InputRecord::coinbase(u32::MAX, txid[..4].to_vec(), vec![])]
    } else {
        inputs
    };
    TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: inputs.len() as u32,
            output_count: outs.len() as u32,
        },
        inputs,
        outputs: outs
            .iter()
            .map(|(v, s)| OutputRecord::unspent(*v, s.to_vec()))
            .collect(),
    }
}

/// A pacer without a clock or read counters that never sleeps.
struct Free;

impl ShSpendPacer for Free {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// How the creates of script A sit in the chain.
#[derive(Clone, Copy)]
struct Shape {
    outs_per_tx: u32,
    txs_per_block: u32,
}

/// Few transactions with many outputs each: a short create list, large
/// transactions to decode.
const WIDE_TXS: Shape = Shape {
    outs_per_tx: 1_000,
    txs_per_block: 10,
};

/// Many transactions with few outputs each: a create list of many pages.
const LONG_LIST: Shape = Shape {
    outs_per_tx: 10,
    txs_per_block: 1_000,
};

/// Script A with `n` creates in `shape` and one tx spending output 0 of the
/// first two creating transactions;
/// cap 5 (a count of creating transactions), the spend index on from
/// block 1 with A's history complete, `--sh-totals` on.
fn wide(label: &str, n: u32, shape: Shape) -> (TempDir, Query) {
    let (dir, q) = tiny_query_labeled(label);
    let mut seed = 0u32;
    let mut tip: Option<(u32, Fk, [u8; 32])> = None;
    let mut block = |q: &Query, txs: &[TxApply]| {
        let (h, prev_fk, prev_hash) = match tip {
            None => (0, Fk::NULL, None),
            Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
        };
        let header = fixture_header(h, 0, prev_fk, prev_hash, txs);
        q.commit_class_a_only(&header, txs).unwrap();
        let hfk = q.confirm_block(Height(h), &header.hash).unwrap();
        tip = Some((h, hfk, header.hash));
        q.apply_sh_pending().unwrap();
    };
    let g = tx(&mut seed, vec![], &[(50, B)]);
    q.set_genesis_coinbase_txid(g.tx.txid);
    block(&q, &[g]);
    // On from the start, so the write-behind tracks A once more than five
    // transactions pay it.
    q.set_max_sh_creates(5);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let mut first = None;
    let per_block = shape.outs_per_tx * shape.txs_per_block;
    for _ in 0..n / per_block {
        let outs: Vec<(u64, &[u8])> = (0..u64::from(shape.outs_per_tx))
            .map(|v| (v + 1, A))
            .collect();
        let txs: Vec<TxApply> = (0..shape.txs_per_block)
            .map(|_| tx(&mut seed, vec![], &outs))
            .collect();
        first.get_or_insert((txs[0].tx.txid, txs[1].tx.txid));
        block(&q, &txs);
    }
    let first = first.expect("a create");
    let spend_of = |prev_txid| InputRecord {
        prev_txid,
        parent: InputParent::Unlinked { vout: 0 },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    };
    let cb = tx(&mut seed, vec![], &[(1, C)]);
    let t = tx(
        &mut seed,
        vec![spend_of(first.0), spend_of(first.1)],
        &[(2, B)],
    );
    block(&q, &[cb, t]);
    let round = q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle::default(),
        &mut || Box::new(Free),
        Some(ShSpendHistoryPath::PerScript),
    );
    assert!(!round.stopped, "{round:?}");
    assert_eq!(q.sh_spend.history_complete(&script_hash(A)), Some(true));
    q.set_sh_totals(true);
    (dir, q)
}

fn fold_peak(n: u32, shape: Shape) -> (u64, ScriptHashChainStats) {
    let (_dir, q) = wide(&format!("sh-totals-peak-{n}"), n, shape);
    let sh = script_hash(A);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let (stats, peak) =
        peak_by(|| q.sh_totals_fold(&sh, &view, ShSpendBackfillThrottle::default(), &mut Free));
    (peak, stats.unwrap().expect("not cancelled"))
}

/// The bytes the process holds while decoding one window of A's creates
/// ([`SH_TOTALS_FOLD_WINDOW`] transactions) and their outputs.
fn window_peak(shape: Shape) -> u64 {
    let n = shape.outs_per_tx * shape.txs_per_block * SH_TOTALS_FOLD_WINDOW as u32;
    let (_dir, q) = wide("sh-totals-peak-window", n, shape);
    let sh = script_hash(A);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let fks = q.strong_sh_creates(&sh, &view).unwrap();
    let wave = &fks[..SH_TOTALS_FOLD_WINDOW.min(fks.len())];
    peak_by(|| {
        q.expand_create_fks_wave(&sh, wave, ShJoinNeed::BALANCE)
            .unwrap()
    })
    .1
}

/// The fold peaks at `small` and `large` creates in `shape`, both checked
/// for their funded and spent counts.
fn peaks(small: u32, large: u32, shape: Shape) -> (u64, u64) {
    let (s_peak, s) = fold_peak(small, shape);
    let (l_peak, l) = fold_peak(large, shape);
    assert_eq!((s.funded_txo_count, s.spent_txo_count), (small, 2));
    assert_eq!((l.funded_txo_count, l.spent_txo_count), (large, 2));
    (s_peak, l_peak)
}

/// The outpoints of a whole window of creates in `shape`, each paying A
/// at every output: what a fold holding a window's outputs at once holds
/// for them alone, a floor.
fn window_outpoints_floor(shape: Shape) -> u64 {
    (SH_TOTALS_FOLD_WINDOW as u64)
        * u64::from(shape.outs_per_tx)
        * std::mem::size_of::<ScriptHashOutpoint>() as u64
}

/// Folding the kept totals of a script holds memory bounded by a window of
/// its creates, on every thread, not by how many creates it has. With
/// transactions of 1,000 outputs each, the fold at 100,000 creates holds
/// less than twice what it holds at 10,000, and less than twice what
/// decoding one window of those transactions holds. It consumes each
/// decode wave's outputs before the next, so it holds less than the
/// outpoints of one window ([`window_outpoints_floor`]). With 10 outputs
/// per transaction the create list spans many pages, read one at a time:
/// 400,000 creates hold less than twice what 100,000 hold. One test, so the
/// shapes run one after the other in the one counter.
#[test]
fn the_totals_seed_holds_memory_independent_of_the_create_count() {
    let (small, large) = peaks(10_000, 100_000, WIDE_TXS);
    let window = window_peak(WIDE_TXS);
    assert!(
        large < 2 * small,
        "fold peak {small} bytes at 10,000 creates, {large} at 100,000"
    );
    assert!(
        large < 2 * window,
        "fold peak {large} bytes at 100,000 creates, one window {window}"
    );
    let floor = window_outpoints_floor(WIDE_TXS);
    assert!(
        large < floor,
        "fold peak {large} bytes at 100,000 creates, a window's outpoints {floor}: \
         the fold holds a whole window's outputs, not one wave's"
    );
    let (small, large) = peaks(100_000, 400_000, LONG_LIST);
    assert!(
        large < 2 * small,
        "fold peak {small} bytes at 100,000 creates, {large} at 400,000"
    );
}
