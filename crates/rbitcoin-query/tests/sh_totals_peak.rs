//! The memory a kept-totals fold holds, process-wide. Its own test binary
//! with one test, so no other test's allocations land in the count.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::archive::CreatePinInner;
use rbitcoin_query::scripthash::{ScriptHashOutpoint, ShJoinNeed};
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendBackfillThrottle, ShSpendPacer};
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath;
use rbitcoin_query::sh_totals::SH_TOTALS_FOLD_WINDOW;
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{ConfirmPrepared, FkMap, Query, ScriptHashChainStats, TxApply};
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

const B: &[u8] = &[0x53];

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

/// A script with few creating transactions of many outputs each: a short
/// create list, large transactions to decode.
const WIDE: Paid = Paid {
    script: &[0x52],
    outs_per_tx: 125,
};

/// A script with many creating transactions of one output each: a create
/// list of many pages.
const LONG: Paid = Paid {
    script: &[0x55],
    outs_per_tx: 1,
};

struct Paid {
    script: &'static [u8],
    outs_per_tx: u32,
}

/// A chain that pays [`WIDE`] and [`LONG`] in the same blocks, so both
/// lists take few block commits. Cap 5 (a count of creating transactions),
/// the spend index on from block 1, `--sh-totals` on.
struct Chain {
    _dir: TempDir,
    q: Query,
    seed: u32,
    tip: Option<(u32, Fk, [u8; 32])>,
}

impl Chain {
    fn new() -> Self {
        let (dir, q) = tiny_query_labeled("sh-totals-peak");
        let mut c = Self {
            _dir: dir,
            q,
            seed: 0,
            tip: None,
        };
        let g = tx(&mut c.seed, vec![], &[(50, B)]);
        c.q.set_genesis_coinbase_txid(g.tx.txid);
        c.block(&[g]);
        // On from the start, so the write-behind tracks a script once more
        // than five transactions pay it.
        c.q.set_max_sh_creates(5);
        c.q.set_sh_spend_index(true).unwrap();
        let stop = AtomicBool::new(false);
        c.q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
            .unwrap()
            .expect("scan ran");
        c.q.set_sh_totals(true);
        c
    }

    /// A block on the tip. As on the wire path, the confirm takes the outputs
    /// from memory. Spends are marked for the txs that have any; reading the
    /// coinbases back would mark nothing.
    fn block(&mut self, txs: &[TxApply]) {
        let (h, prev_fk, prev_hash) = match self.tip {
            None => (0, Fk::NULL, None),
            Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
        };
        let header = fixture_header(h, 0, prev_fk, prev_hash, txs);
        self.q.commit_class_a_only(&header, txs).unwrap();
        let (header_fk, _) = self.q.get_header_by_hash(&header.hash).unwrap().unwrap();
        let mut block = ConfirmPrepared {
            height: Height(h),
            header_fk,
            tx_fks: self.q.header_tx_fks(header_fk, None).unwrap().unwrap(),
            hash: header.hash,
        };
        let pins: FkMap<_> = block
            .tx_fks
            .iter()
            .zip(txs)
            .map(|(&fk, t)| (fk, CreatePinInner::records(t.tx.clone(), t.outputs.clone())))
            .collect();
        let pending = self.q.store().note_spend_annotate_pending(h);
        self.q
            .confirm_blocks_run_with_create_pins(std::slice::from_ref(&block), Some(&pins), &[])
            .unwrap();
        let mut spends = txs.iter().map(|t| !t.inputs[0].is_coinbase());
        block.tx_fks.retain(|_| spends.next().unwrap());
        self.q.annotate_spends_for_confirmed(&[block]).unwrap();
        self.q.store().clear_spend_annotate_pending(pending);
        self.tip = Some((h, header_fk, header.hash));
        self.q.apply_sh_pending().unwrap();
    }

    /// One block with that many more creates of each script and, per script,
    /// one tx spending output 0 of its first two creating transactions among
    /// them. The history of both is complete after it.
    fn grow(&mut self, wide: u32, long: u32) {
        let mut txs = Vec::new();
        for (to, n) in [(&WIDE, wide), (&LONG, long)] {
            let outs: Vec<(u64, &[u8])> = (0..u64::from(to.outs_per_tx))
                .map(|v| (v + 1, to.script))
                .collect();
            let at = txs.len();
            txs.extend((0..n / to.outs_per_tx).map(|_| tx(&mut self.seed, vec![], &outs)));
            let spend_of = |t: &TxApply| InputRecord {
                prev_txid: t.tx.txid,
                parent: InputParent::Unlinked { vout: 0 },
                sequence: u32::MAX,
                script_sig: vec![],
                witness: vec![],
            };
            let spends = vec![spend_of(&txs[at]), spend_of(&txs[at + 1])];
            txs.push(tx(&mut self.seed, spends, &[(2, B)]));
        }
        self.block(&txs);
        let round = self.q.sh_spend_backfill_round_on(
            ShSpendBackfillThrottle::default(),
            &mut Free,
            Some(ShSpendHistoryPath::PerScript),
        );
        assert!(!round.stopped, "{round:?}");
        for to in [&WIDE, &LONG] {
            assert_eq!(
                self.q.sh_spend.history_complete(&script_hash(to.script)),
                Some(true)
            );
        }
    }

    /// The fold's peak for `to`, checked for its funded and spent counts.
    fn fold_peak(&self, to: &Paid, counts: (u32, u32)) -> u64 {
        let sh = script_hash(to.script);
        let view = self.q.pin_sh_chain_view().unwrap().expect("sh view");
        let (stats, peak) = peak_by(|| {
            self.q
                .sh_totals_fold(&sh, &view, ShSpendBackfillThrottle::default(), &mut Free)
        });
        let stats: ScriptHashChainStats = stats.unwrap().expect("not cancelled");
        assert_eq!((stats.funded_txo_count, stats.spent_txo_count), counts);
        peak
    }

    /// The bytes the process holds while decoding one window of [`WIDE`]'s creates
    /// ([`SH_TOTALS_FOLD_WINDOW`] transactions) and their outputs.
    fn window_peak(&self) -> u64 {
        let sh = script_hash(WIDE.script);
        let view = self.q.pin_sh_chain_view().unwrap().expect("sh view");
        let fks = self.q.strong_sh_creates(&sh, &view).unwrap();
        let wave = &fks[..SH_TOTALS_FOLD_WINDOW];
        peak_by(|| {
            self.q
                .expand_create_fks_wave(&sh, wave, ShJoinNeed::BALANCE)
                .unwrap()
        })
        .1
    }
}

/// Folding the kept totals of a script holds memory bounded by a window of
/// its creates, on every thread, not by how many creates it has: with more
/// creates on top it grows by less than half of what those alone take. It
/// consumes each decode wave's outputs before the next, so with transactions
/// of 125 outputs it holds less than decoding one window of them, and less
/// than the window's outpoints. With one output per transaction the create
/// list spans several pages, read one at a time. One test, so the folds run
/// one after the other in the one counter.
#[test]
fn the_totals_seed_holds_memory_independent_of_the_create_count() {
    let outpoint = std::mem::size_of::<ScriptHashOutpoint>() as u64;
    let mut c = Chain::new();
    c.grow(2_000, 4_000);
    let small = c.fold_peak(&WIDE, (2_000, 2));
    let long_small = c.fold_peak(&LONG, (4_000, 2));
    c.grow(1_000, 2_000);
    let large = c.fold_peak(&WIDE, (3_000, 4));
    let long_large = c.fold_peak(&LONG, (6_000, 4));
    assert!(
        large < small + 500 * outpoint,
        "fold peak {small} bytes at 2,000 creates, {large} at 3,000"
    );
    let window = c.window_peak();
    assert!(large < window, "fold peak {large} bytes, a window {window}");
    let floor = SH_TOTALS_FOLD_WINDOW as u64 * u64::from(WIDE.outs_per_tx) * outpoint;
    assert!(
        large < floor,
        "fold peak {large} bytes, a window's outpoints {floor}: \
         the fold holds a whole window's outputs, not one wave's"
    );
    // The smaller list nearly fills a page. A fold of the whole list at
    // once holds each fk more than twice, read, queued and on its page; one
    // that reads a window at a time holds the page it is in.
    let (small, large) = (long_small, long_large);
    assert!(
        large < small + 4_000 * std::mem::size_of::<Fk>() as u64,
        "fold peak {small} bytes at 4,000 creates, {large} at 6,000"
    );
}
