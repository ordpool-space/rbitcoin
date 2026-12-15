//! The memory a kept-unspent fold holds, process-wide. Its own test binary
//! with one test, so no other test's allocations land in the count.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::ScriptHashOutpoint;
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendBackfillThrottle, ShSpendPacer};
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath;
use rbitcoin_query::sh_unspent::{ShUnspentDepth, SH_UNSPENT_DEEP_ANCHOR_DEPTH};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, TxApply};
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

/// Transactions paying A, all in one block.
const TXS: u32 = 16;
/// Outputs of each, all paying A: one transaction fills a decode wave.
const OUTS_PER_TX: u32 = 1_000;
/// `--utxos-limit` for the fold: far below A's coins, so the fold stops
/// adding coins long before it has read A's creates.
const LIMIT: u32 = 100;

fn txid(seed: &mut u32) -> [u8; 32] {
    *seed += 1;
    let mut t = [0u8; 32];
    t[..4].copy_from_slice(&seed.to_le_bytes());
    t[31] = 0x7d;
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

/// [`TXS`] transactions of [`OUTS_PER_TX`] outputs each paying A in one
/// block, a later tx spending output 0 of the first two, then enough
/// blocks that the deep set's anchor is above all of them; cap 5, the
/// spend index on with A's history complete, `--sh-unspent` on and
/// `--utxos-limit` [`LIMIT`].
fn wide(label: &str) -> (TempDir, Query) {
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
    q.set_max_sh_creates(5);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let outs: Vec<(u64, &[u8])> = (0..u64::from(OUTS_PER_TX)).map(|v| (v + 1, A)).collect();
    let txs: Vec<TxApply> = (0..TXS).map(|_| tx(&mut seed, vec![], &outs)).collect();
    let first = (txs[0].tx.txid, txs[1].tx.txid);
    block(&q, &txs);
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
    for _ in 0..=SH_UNSPENT_DEEP_ANCHOR_DEPTH {
        let cb = tx(&mut seed, vec![], &[(1, C)]);
        block(&q, &[cb]);
    }
    let round = q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle::default(),
        &mut || Box::new(Free),
        Some(ShSpendHistoryPath::PerScript),
    );
    assert!(!round.stopped, "{round:?}");
    assert_eq!(q.sh_spend.history_complete(&script_hash(A)), Some(true));
    q.set_sh_unspent(true, u64::MAX);
    q.set_utxos_limit(LIMIT);
    (dir, q)
}

/// Seeding A's kept unspent sets folds its creates, which all come before
/// its one spend, as one run. The fold stops adding coins past
/// `--utxos-limit` and consumes each decode wave's outputs before the
/// next, so it holds less than the outpoints of the run's creates: no more
/// than one transaction's outputs and the coins below the limit, however
/// many outputs the run pays A.
#[test]
fn the_unspent_seed_holds_one_wave_of_outputs_not_the_run() {
    let (_dir, q) = wide("sh-unspent-peak");
    let sh = script_hash(A);
    assert!(q.sh_unspent.queue_seed(&sh));
    let (seeded, peak) = peak_by(|| {
        q.sh_unspent_seed_next(ShSpendBackfillThrottle::default(), &mut Free)
            .unwrap()
    });
    assert_eq!(seeded, Some(sh));
    let deep = q
        .sh_unspent_load(&sh, ShUnspentDepth::Deep)
        .unwrap()
        .expect("kept");
    assert!(deep.too_many, "A's coins are above the limit");
    let run =
        u64::from(TXS) * u64::from(OUTS_PER_TX) * std::mem::size_of::<ScriptHashOutpoint>() as u64;
    assert!(
        peak < run,
        "seed peak {peak} bytes, the run's outpoints {run}: the fold holds the whole \
         run's outputs, not one wave's"
    );
}
