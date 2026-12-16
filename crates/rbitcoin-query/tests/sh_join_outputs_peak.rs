//! The memory an unpaged scripthash read holds, process-wide, when few
//! transactions pay the script many times each. Its own test binary with
//! one test, so no other test's allocations land in the count.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, TxApply, DEFAULT_HEAVY_SH_CREATES, DEFAULT_MAX_SH_CREATES};
use rbitcoin_store::{script_hash, InputRecord, OutputRecord, StoreError, TxRecord};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, Ordering};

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

/// The script every create pays.
const A: &[u8] = &[0x52];
/// Paying transactions of the answered read at the outputs bound: the
/// bound at the default cap is split evenly among them.
const AT_BOUND_TXS: u32 = 4;

/// A store whose script A is paid by `txs` transactions of `outs_per_tx`
/// outputs each, one per block, at the default caps.
fn store(label: &str, txs: u32, outs_per_tx: u32) -> (TempDir, Query) {
    let (dir, q) = tiny_query_labeled(label);
    let mut seed = 0u32;
    let mut tip: Option<(u32, Fk, [u8; 32])> = None;
    let mut tx = |outs: &[(u64, &[u8])]| {
        seed += 1;
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&seed.to_le_bytes());
        txid[31] = 0x7c;
        TxApply {
            tx: TxRecord {
                txid,
                version: 2,
                locktime: 0,
                input_count: 1,
                output_count: outs.len() as u32,
            },
            inputs: vec![InputRecord::coinbase(u32::MAX, txid[..4].to_vec(), vec![])],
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
    let g = tx(&[(50, &[0x53])]);
    q.set_genesis_coinbase_txid(g.tx.txid);
    block(&q, &[g]);
    let outs: Vec<(u64, &[u8])> = (0..u64::from(outs_per_tx)).map(|v| (v + 1, A)).collect();
    for _ in 0..txs {
        let pay = tx(&outs);
        block(&q, &[pay]);
    }
    assert_eq!(q.max_sh_creates(), DEFAULT_MAX_SH_CREATES);
    assert_eq!(q.heavy_sh_creates(), DEFAULT_HEAVY_SH_CREATES);
    assert_eq!(q.scripthash_create_count(&script_hash(A)).unwrap(), txs);
    (dir, q)
}

/// The peak of one chain-stats read of script A paid by `txs`
/// transactions of `outs_per_tx` outputs each, and what it returned.
fn stats_peak(txs: u32, outs_per_tx: u32) -> (u64, Result<u32, StoreError>) {
    let (_dir, q) = store(
        &format!("sh-outputs-peak-{txs}-{outs_per_tx}"),
        txs,
        outs_per_tx,
    );
    let sh = script_hash(A);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let (stats, peak) = peak_by(|| q.scripthash_chain_stats_in(&sh, &view));
    (peak, stats.map(|s| s.funded_txo_count))
}

/// `--max-sh-creates` bounds what an unpaged read holds by the outputs
/// paying the script through its outputs bound
/// ([`rbitcoin_query::scripthash::sh_outputs_bound`]), not by its
/// transactions, and the bound holds whether the outputs accumulate across
/// many transactions or arrive in one.
///
/// Every store here has far fewer paying transactions than the default cap.
/// At the outputs bound the read answers. At four and at sixteen times the
/// bound, accumulated across transactions, it refuses and holds less than
/// the answered read: the refusal comes after one bounded wave, not the
/// whole join. A single transaction carrying one output more than the
/// bound, more than one decode wave
/// ([`rbitcoin_query::scripthash::SH_JOIN_WAVE_OUTPUTS`]), refuses before
/// that create is decoded and holds less still: a create's whole output
/// body decodes at once, so the bound must stop it before the decode, not
/// after. Relay policy keeps a standard transaction well under
/// the cap, but a miner can include a non-standard one and the index keeps
/// whatever a block carries, so the bound must not rest on relay policy. One
/// test, so every read runs after the last in the one process-wide counter.
#[test]
fn an_unpaged_read_holds_memory_bounded_by_outputs_not_transactions() {
    let cap = DEFAULT_MAX_SH_CREATES;
    let bound = rbitcoin_query::scripthash::sh_outputs_bound(cap);
    assert_eq!(
        bound % u64::from(AT_BOUND_TXS),
        0,
        "bound {bound} splits evenly"
    );
    let outs_per_tx = u32::try_from(bound / u64::from(AT_BOUND_TXS)).unwrap();
    let (answered, funded) = stats_peak(AT_BOUND_TXS, outs_per_tx);
    assert_eq!(u64::from(funded.unwrap()), bound);
    let (small, refused) = stats_peak(4 * AT_BOUND_TXS, outs_per_tx);
    assert!(
        matches!(refused, Err(StoreError::ShOutputsCap { cap: c, .. }) if c == cap),
        "{refused:?}"
    );
    let (large, refused) = stats_peak(16 * AT_BOUND_TXS, outs_per_tx);
    assert!(
        matches!(refused, Err(StoreError::ShOutputsCap { cap: c, .. }) if c == cap),
        "{refused:?}"
    );
    assert!(
        small < answered,
        "accumulated refused read held {small} bytes, the answered read at the bound {answered}"
    );
    assert!(
        large < answered,
        "accumulated refused read held {large} bytes, the answered read at the bound {answered}"
    );

    // One transaction with one output past the bound, more than one wave.
    let big = u32::try_from(bound + 1).unwrap();
    assert!(
        big > rbitcoin_query::scripthash::SH_JOIN_WAVE_OUTPUTS as u32,
        "the single create must exceed one decode wave"
    );
    let (single, refused) = stats_peak(1, big);
    assert!(
        matches!(refused, Err(StoreError::ShTxOutputsCap { outputs, cap: c }) if c == cap && outputs == big),
        "{refused:?}"
    );
    assert!(
        single < answered,
        "oversized-create read held {single} bytes, the answered read at the bound {answered}: it must refuse before decoding the create"
    );
}
