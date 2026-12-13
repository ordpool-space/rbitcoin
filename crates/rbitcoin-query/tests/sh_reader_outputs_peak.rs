//! The memory the spend-index reader holds, process-wide, when a script
//! above `--max-sh-creates` is paid by many transactions that each carry
//! many outputs. The reader serves such a script without refusing, so it
//! must still decode its creates in output-bounded waves, not the whole
//! join at once. Its own test binary with one test, so no other test's
//! allocations land in the count.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendBackfillThrottle, ShSpendPacer};
use rbitcoin_query::sh_spend_index::ShSpendHistoryPath;
use rbitcoin_query::sh_spend_reader::{allow_sh_spend_reader, set_sh_spend_reader_max_entries};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::{script_hash, InputRecord, OutputRecord, StoreError, TxRecord};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

rbitcoin_store::skip_flushes_before_main!();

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

/// A pacer without a clock or read counters that never sleeps or cancels,
/// so a backfill round runs to the end of its work.
struct Free;

impl ShSpendPacer for Free {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// Run per-script backfill rounds until A's spend history is complete, the
/// shape the reader needs to serve the script.
fn build_history(q: &Query) {
    let sh = script_hash(A);
    for _ in 0..1_000 {
        if q.sh_spend_history(&sh)
            .unwrap()
            .is_some_and(|(_, _, done)| done)
        {
            return;
        }
        q.sh_spend_backfill_round_on(
            ShSpendBackfillThrottle::default(),
            &mut || Box::new(Free),
            Some(ShSpendHistoryPath::PerScript),
        );
    }
    panic!("A's spend history never completed");
}

/// Run `f`; the most bytes the process held at once meanwhile, above what
/// it held when `f` started.
fn peak_by<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let start = HELD.load(Ordering::Relaxed);
    PEAK.store(start, Ordering::Relaxed);
    let out = f();
    let peak = PEAK.load(Ordering::Relaxed);
    (out, (peak - start).max(0) as u64)
}

/// The script whose history the reader serves.
const A: &[u8] = &[0x52];
/// A filler script the paying transactions also pay. Large, so the outputs
/// decoded in a wave outweigh the outpoints the join keeps; only the one
/// output per transaction that pays A lands in the answer.
const FILLER: &[u8] = &[0x6a; 80];
/// The create cap these stores run at: small, so a few transactions put a
/// script above it and onto the reader path. Each paying transaction
/// carries this many outputs, so a create fills a whole decode wave.
const CAP: u32 = 30;

/// `n` outputs: the first pays A, the rest pay the filler.
fn pay_outputs() -> Vec<(u64, &'static [u8])> {
    let mut outs: Vec<(u64, &[u8])> = vec![(1_000, A)];
    outs.extend((1..CAP).map(|v| (u64::from(v) + 1, FILLER)));
    outs
}

/// A store at cap [`CAP`] paid by `payers` transactions of [`CAP`] outputs
/// each (one output to A, the rest to the filler), one per block, with A's
/// first output spent so the scan tracks A, the index on and A's history
/// built, so the reader serves A once it is above the cap. Returns the
/// query and A's create count.
fn reader_store(label: &str, payers: u32) -> (TempDir, Query, u32) {
    let (dir, q) = tiny_query_labeled(label);
    q.set_max_sh_creates(CAP);
    let mut seed = 0u32;
    let mut tip: Option<(u32, Fk, [u8; 32])> = None;
    let mut tx = |ins: &[([u8; 32], u32)], outs: &[(u64, &[u8])]| {
        seed += 1;
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&seed.to_le_bytes());
        txid[31] = 0x7c;
        let inputs = if ins.is_empty() {
            vec![InputRecord::coinbase(u32::MAX, txid[..4].to_vec(), vec![])]
        } else {
            ins.iter()
                .map(|(prev, vout)| InputRecord {
                    prev_txid: *prev,
                    parent: rbitcoin_store::InputParent::Unlinked { vout: *vout },
                    sequence: u32::MAX,
                    script_sig: vec![],
                    witness: vec![],
                })
                .collect()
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
    };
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
    let g = tx(&[], &[(50, &[0x53])]);
    q.set_genesis_coinbase_txid(g.tx.txid);
    block(&q, &[g]);
    let outs = pay_outputs();
    let mut first_payer = None;
    for _ in 0..payers {
        let pay = tx(&[], &outs);
        if first_payer.is_none() {
            first_payer = Some(pay.tx.txid);
        }
        block(&q, &[pay]);
    }
    // Spend A's first output so the scan tracks A and fills its history,
    // the shape the reader needs to serve the script.
    let spend = tx(&[(first_payer.unwrap(), 0)], &[(900, &[0x53])]);
    block(&q, &[spend]);

    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    build_history(&q);
    let creates = q.scripthash_create_count(&script_hash(A)).unwrap();
    (dir, q, creates)
}

/// The peak of one chain-stats read of A, and what it returned.
fn stats_peak(q: &Query) -> (u64, Result<u32, StoreError>) {
    let sh = script_hash(A);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let (stats, peak) = peak_by(|| q.scripthash_chain_stats_in(&sh, &view));
    (peak, stats.map(|s| s.funded_txo_count))
}

/// What one decoded output body costs, a floor. Each create here carries
/// [`CAP`] outputs; the filler scripts alone are `(CAP - 1) * FILLER.len()`
/// bytes, and a decoded output holds its value and vectors besides. If the
/// reader held every create's output body at once rather than one wave at a
/// time, each extra paying transaction would add at least this to the peak.
const ONE_BODY_FLOOR: u64 = (CAP as u64 - 1) * FILLER.len() as u64;

/// Measure one reader chain-stats read of A above the cap: it answers (the
/// reader serves it, where the counted path refuses on the create count),
/// funds once per paying transaction, and holds `peak` bytes.
fn reader_peak(payers: u32) -> u64 {
    let (_dir, q, creates) = reader_store(&format!("sh-reader-peak-{payers}"), payers);
    assert!(
        creates > CAP,
        "A must be above the create cap: {creates} creates, cap {CAP}"
    );
    let sh = script_hash(A);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    // Without the reader the create count alone refuses the read.
    let off = q.scripthash_chain_stats_in(&sh, &view);
    assert!(
        matches!(off, Err(StoreError::ShCreatesCap { .. })),
        "reader off, above the cap: {off:?}"
    );
    let _allow = allow_sh_spend_reader();
    let _bound = set_sh_spend_reader_max_entries(u64::MAX);
    let (peak, funded) = stats_peak(&q);
    assert_eq!(
        funded.unwrap(),
        payers,
        "the reader answers: A is funded once per paying transaction"
    );
    peak
}

/// The spend-index reader serves a script above `--max-sh-creates` without
/// refusing, and decodes its creates in the same output-bounded waves as a
/// counted read. The outpoints the join keeps grow one small entry per
/// paying transaction, but the decoded output bodies do not accumulate: the
/// reader holds one wave of outputs at a time, not every create's body at
/// once.
///
/// Doubling the paying transactions from twice to four times the cap adds
/// only that one small outpoint per extra transaction, far less than a
/// create's whole output body ([`ONE_BODY_FLOOR`]): the marginal peak per
/// transaction stays well under one body, which it could not if the reader
/// decoded the whole join at once. One test, so every read runs after the
/// last in the one process-wide counter.
#[test]
fn the_reader_holds_memory_bounded_by_the_wave_not_the_transaction_count() {
    let twice = reader_peak(2 * CAP);
    let four = reader_peak(4 * CAP);
    // The extra paying transactions between the two reads.
    let extra = u64::from(4 * CAP - 2 * CAP);
    let marginal = four.saturating_sub(twice);
    let per_tx = marginal / extra;
    assert!(
        per_tx < ONE_BODY_FLOOR,
        "each extra paying transaction added {per_tx} bytes to the reader's peak \
         (twice the cap {twice}, four times {four}), as much as a create's whole \
         output body is at least {ONE_BODY_FLOOR}: the decode is holding bodies, not waving"
    );
}
