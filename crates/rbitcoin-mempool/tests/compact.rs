use bitcoin::absolute::LockTime;
use bitcoin::hashes::Hash;
use bitcoin::transaction::Version;
use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Txid, Witness};
use rbitcoin_mempool::accept::MapUtxoProvider;
use rbitcoin_mempool::{ActiveMempool, ChainTipCtx, Coin, Removal, RemovalReason};

const BLOCK: Removal = Removal::Committed(RemovalReason::Block);
use std::collections::HashMap;

const TIP_OK: ChainTipCtx = ChainTipCtx {
    height: 1_000_000,
    mtp: u32::MAX,
};

const COIN_SAT: u64 = 1_000_000;
const FEE_SAT: u64 = 1_000;

fn tmp_dir() -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled("mempool-compact").unwrap()
}

/// Confirmed coin `i`, worth [`COIN_SAT`], spendable by an empty script.
fn chain_op(i: u32) -> OutPoint {
    OutPoint {
        txid: Txid::from_byte_array([0xc7; 32]),
        vout: i,
    }
}

fn chain_coins(n: u32) -> MapUtxoProvider {
    let map = (0..n)
        .map(|i| {
            let coin = Coin {
                txout: TxOut {
                    value: Amount::from_sat(COIN_SAT),
                    script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
                },
                create_height: 1,
                create_mtp: 0,
                is_coinbase: false,
                create_fk: None,
            };
            (chain_op(i), coin)
        })
        .collect::<HashMap<_, _>>();
    MapUtxoProvider { map }
}

/// Spend `op` (worth `value`) into `outs` equal outputs, paying `fee`.
fn spend(op: OutPoint, value: u64, outs: u64, fee: u64) -> Transaction {
    let each = (value - fee) / outs;
    Transaction {
        version: Version::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: op,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: (0..outs)
            .map(|_| TxOut {
                value: Amount::from_sat(each),
                script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
            })
            .collect(),
    }
}

/// One cluster: a single tx, a chain, or a parent with children. Members are
/// in parent-first order.
#[derive(Clone, Copy)]
enum Shape {
    Chain(u64),
}

/// Admit one cluster per shape, cluster `i` funded by chain coin `i`.
fn admit(
    mp: &mut ActiveMempool,
    utxos: &MapUtxoProvider,
    shapes: &[Shape],
) -> Vec<Vec<Transaction>> {
    let mut groups = Vec::new();
    for (i, shape) in shapes.iter().enumerate() {
        let root_op = chain_op(i as u32);
        let mut members = Vec::new();
        match *shape {
            Shape::Chain(len) => {
                let mut prev = (root_op, COIN_SAT);
                for _ in 0..len {
                    let tx = spend(prev.0, prev.1, 1, FEE_SAT);
                    prev = (
                        OutPoint::new(tx.compute_txid(), 0),
                        tx.output[0].value.to_sat(),
                    );
                    members.push(tx);
                }
            }
        }
        for tx in &members {
            mp.accept_tx(tx, utxos, TIP_OK).expect("admit");
        }
        groups.push(members);
    }
    groups
}

fn ids(txs: &[&Transaction]) -> Vec<Txid> {
    txs.iter().map(|t| t.compute_txid()).collect()
}

/// A compact's wall time is counted, so a slow one can be named.
#[cfg(debug_assertions)]
#[test]
fn compact_stats_count_each_run_and_its_wall_time() {
    use std::time::Duration;
    let dir = tmp_dir();
    let utxos = chain_coins(2);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let groups = admit(&mut mp, &utxos, &[Shape::Chain(1), Shape::Chain(1)]);
    mp.remove_live_txids(&ids(&[&groups[0][0]]), BLOCK).unwrap();
    let before = mp.compact_stats();
    let delay = Duration::from_millis(60);
    rbitcoin_mempool::store::delay_next_mempool_compact(dir.path(), delay);
    mp.compact().unwrap();
    let after = mp.compact_stats();
    assert_eq!(after.runs, before.runs + 1);
    assert!(
        after.wall_ns - before.wall_ns >= delay.as_nanos() as u64,
        "{before:?} -> {after:?}"
    );
}
