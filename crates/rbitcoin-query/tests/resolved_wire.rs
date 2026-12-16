use rbitcoin_query::resolved_wire::*;
use rbitcoin_query::TxPrecompute;
use std::sync::Arc;

#[test]
fn resolved_wire_stamps_n_inputs() {
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let n = genesis
        .txdata
        .iter()
        .map(|tx| tx.input.len() as u32)
        .fold(0u32, u32::saturating_add);
    let pres: Arc<[TxPrecompute]> = genesis
        .txdata
        .iter()
        .map(TxPrecompute::from_tx)
        .collect::<Vec<_>>()
        .into();
    let wire = ResolvedWire::new(Arc::new(genesis), pres);
    assert_eq!(wire.n_inputs, n);
    assert_eq!(n, 1);
    let stamped = ResolvedWire {
        block: Arc::clone(&wire.block),
        pres: Arc::clone(&wire.pres),
        n_inputs: 9,
        header_fk: 7,
        spend_keys: Arc::from([[0x11u8; 32]]),
        sender: None,
        heap: Arc::clone(&wire.heap),
    };
    assert_eq!(stamped.n_inputs, 9);
    assert_eq!(stamped.header_fk, 7);
    assert_eq!(wire.header_fk, 0);
    assert_eq!(stamped.spend_keys.as_ref(), &[[0x11u8; 32]]);
}

/// A decoded block holds at least its serialized bytes on the heap: every
/// script and witness is its own allocation, beside a struct per
/// transaction, input and output, a precompute row per transaction, and a
/// boxed script precompute per non-coinbase segwit transaction.
#[test]
fn decoded_heap_bytes_cover_the_block_and_its_rows() {
    use bitcoin::hashes::Hash;
    use bitcoin::{OutPoint, Transaction, TxIn, TxOut, Txid, Witness};
    use rbitcoin_query::TxScriptPrecompute;
    use std::mem::size_of;
    // Genesis plus one segwit spend, so `pres` holds a `Connect` row (the
    // coinbase) and a boxed `Script` row (the spend).
    let mut block = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Bitcoin);
    let mut spend = block.txdata[0].clone();
    spend.input[0] = TxIn {
        previous_output: OutPoint::new(Txid::from_byte_array([7; 32]), 0),
        witness: Witness::from_slice(&[[1u8; 33]]),
        ..TxIn::default()
    };
    block.txdata.push(spend);
    let pres: Arc<[TxPrecompute]> = block
        .txdata
        .iter()
        .map(TxPrecompute::from_tx)
        .collect::<Vec<_>>()
        .into();
    assert!(matches!(pres[0], TxPrecompute::Connect(_)));
    assert!(matches!(pres[1], TxPrecompute::Script(_)));
    let wire = bitcoin::consensus::serialize(&block).len() as u64;
    let rows = (pres.len() * size_of::<TxPrecompute>()) as u64;
    let bytes = decoded_heap_bytes(&block, &pres);
    assert!(bytes >= wire + rows, "{bytes} < {wire} + {rows}");
    // Each term is its own allocation. An empty witness still holds its
    // count byte.
    let per_tx = |tx: &Transaction| {
        tx.input.capacity() * size_of::<TxIn>()
            + tx.output.capacity() * size_of::<TxOut>()
            + tx.input[0].script_sig.len()
            + tx.input[0].witness.size()
            + tx.output[0].script_pubkey.len()
    };
    let want = block.txdata.capacity() * size_of::<Transaction>()
        + per_tx(&block.txdata[0])
        + per_tx(&block.txdata[1])
        + pres.len() * size_of::<TxPrecompute>()
        + size_of::<TxScriptPrecompute>();
    assert_eq!(bytes, want as u64);
}

/// A charge counts while the value carrying it lives, and dropping it gives
/// its bytes back.
#[test]
fn a_heap_charge_follows_the_value_that_carries_it() {
    use rbitcoin_query::process_mem_stats::{HeapCharge, HeapGauge};
    static GAUGE: HeapGauge = HeapGauge::new();
    let a = HeapCharge::new(&GAUGE, 100);
    assert_eq!(GAUGE.load(), (1, 100));
    let b = HeapCharge::new(&GAUGE, 50);
    assert_eq!(GAUGE.load(), (2, 150));
    drop(a);
    assert_eq!(GAUGE.load(), (1, 50));
    drop(b);
    assert_eq!(GAUGE.load(), (0, 0));
}

/// The governor reads the owned sizes once per pruning wave on the load
/// thread and never the heap meters, so that snapshot leaves them out; the
/// meters are read for the perf line only.
#[test]
fn the_owned_snapshot_leaves_the_heap_meters_to_the_perf_line() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("heap-meters-split");
    let block = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let pres: Arc<[TxPrecompute]> = block
        .txdata
        .iter()
        .map(TxPrecompute::from_tx)
        .collect::<Vec<_>>()
        .into();
    let bytes = decoded_heap_bytes(&block, &pres);
    let live = ResolvedWire::new(Arc::new(block), pres);
    assert!(q.heap_meters().decoded >= bytes);
    assert_eq!(q.process_owned_size_snapshot().heap.decoded, 0);
    q.publish_progress_snapshots();
    assert!(q.published_owned_sizes().heap.decoded >= bytes);
    drop(live);
}
