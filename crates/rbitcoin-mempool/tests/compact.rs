use bitcoin::hashes::Hash;
use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, TxIn, Txid};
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
                txout: rbitcoin_consensus::testutil::op_true_out(COIN_SAT),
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
    rbitcoin_consensus::testutil::tx_v2(
        vec![rbitcoin_consensus::testutil::tx_in_rbf(op.txid, op.vout)],
        (0..outs)
            .map(|_| rbitcoin_consensus::testutil::op_true_out(each))
            .collect(),
    )
}

/// One cluster: a single tx, a chain, or a parent with children. Members are
/// in parent-first order.
#[derive(Clone, Copy)]
enum Shape {
    Chain(u64),
    Tree(u64),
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
            Shape::Tree(children) => {
                let root = spend(root_op, COIN_SAT, children, FEE_SAT);
                for vout in 0..children {
                    let op = OutPoint::new(root.compute_txid(), vout as u32);
                    let value = root.output[vout as usize].value.to_sat();
                    members.push(spend(op, value, 1, FEE_SAT));
                }
                members.insert(0, root);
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

/// Replace the singles funded by coins `1..5` and ensure orphaned body bytes
/// clear `MIN_COMPACT_ORPHAN_BYTES` and catch up with live bytes. The call
/// that gets there does not compact; the next accept does.
/// `fee` is the last replacement fee paid; each round pays more.
fn replace_until_compaction_due(mp: &mut ActiveMempool, utxos: &MapUtxoProvider, fee: &mut u64) {
    let before = mp.compact_stats();
    *fee += FEE_SAT;
    for i in 1..5u32 {
        mp.accept_tx(&spend(chain_op(i), COIN_SAT, 1, *fee), utxos, TIP_OK)
            .expect("replacement");
    }
    let pad = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let mut big_dead = spend(chain_op(1), COIN_SAT, 1, 20_000);
    for _ in 0..10 {
        big_dead.output.push(bitcoin::TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: pad.clone(),
        });
    }
    let mut nonce = *fee as u32;
    while !mp.store.body_compaction_due().unwrap() {
        let mut t = big_dead.clone();
        t.lock_time = bitcoin::absolute::LockTime::from_height(nonce).unwrap();
        nonce = nonce.wrapping_add(1);
        let slot = mp
            .store
            .append_live_tx(
                &t,
                &t.compute_txid(),
                &t.compute_wtxid(),
                1_000,
                t.weight().to_wu(),
                0,
                1,
                &[],
            )
            .unwrap();
        mp.store.mark_slot_dead(slot).unwrap();
    }
    assert_eq!(mp.compact_stats(), before, "no compaction yet");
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
    let stretch = Duration::from_millis(60);
    rbitcoin_mempool::store::stretch_next_mempool_compact(dir.path(), stretch);
    mp.compact().unwrap();
    let after = mp.compact_stats();
    assert_eq!(after.runs, before.runs + 1);
    assert!(
        after.wall_ns - before.wall_ns >= stretch.as_nanos() as u64,
        "{before:?} -> {after:?}"
    );
}

/// The compact stretch is armed for the thread that arms it: a compact of
/// the same pool on another thread does not take it.
#[cfg(debug_assertions)]
#[test]
fn a_compact_stretch_fires_only_on_the_arming_thread() {
    use std::time::Duration;
    let dir = tmp_dir();
    let utxos = chain_coins(2);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let groups = admit(&mut mp, &utxos, &[Shape::Chain(1), Shape::Chain(1)]);
    mp.remove_live_txids(&ids(&[&groups[0][0]]), BLOCK).unwrap();
    let stretch = Duration::from_secs(30);
    rbitcoin_mempool::store::stretch_next_mempool_compact(dir.path(), stretch);
    let mp = std::thread::spawn(move || {
        mp.compact().unwrap();
        mp
    })
    .join()
    .unwrap();
    assert!(
        mp.compact_stats().wall_ns < stretch.as_nanos() as u64,
        "{:?}",
        mp.compact_stats()
    );
}

/// Confirm `txs` in a block that also spends `double_spent`, as the strip
/// after a connect does.
fn connect(mp: &mut ActiveMempool, txs: &[&Transaction], double_spent: &[OutPoint]) {
    let mut spent: Vec<OutPoint> = txs
        .iter()
        .flat_map(|t| t.input.iter().map(|i| i.previous_output))
        .collect();
    spent.extend_from_slice(double_spent);
    mp.remove_block_txids(&ids(txs), &spent).unwrap();
}

/// Each graph entry's slot is a LIVE row naming it, and the slot table holds
/// no other LIVE row. A removal marks `entry.slot` DEAD on disk.
fn assert_in_step(mp: &ActiveMempool) {
    for (txid, e) in mp.graph.iter() {
        assert_eq!(
            mp.store.live_txid_at(e.slot),
            Some(*txid),
            "slot {} of {txid}",
            e.slot
        );
    }
    let (_, live_rows, _) = mp.store.slot_stats();
    assert_eq!(live_rows as usize, mp.graph.len(), "live rows vs graph");
    assert_eq!(mp.store.live_count() as usize, mp.graph.len());
}

/// The pool's cluster index equals the one a graph that inserted only the
/// live entries, one at a time, has. Chunks of equal feerate keep the entry
/// map's order, so the chunk list compares as a set.
fn assert_index_fresh(mp: &ActiveMempool) {
    let mut fresh = rbitcoin_mempool::graph::TxGraph::new();
    for (txid, e) in mp.graph.iter() {
        let mut e = e.clone();
        e.parents.clear();
        e.children.clear();
        fresh.insert(e, &mp.bodies[txid]);
    }
    assert_eq!(mp.graph.worst_chunks, fresh.worst_chunks);
    assert_eq!(mp.graph.worst_rep_rate, fresh.worst_rep_rate);
    let chunks = |g: &rbitcoin_mempool::graph::TxGraph| {
        let mut c = g.mining_chunks_best_first().to_vec();
        c.sort_by(|a, b| a.txids.cmp(&b.txids));
        c
    };
    assert_eq!(chunks(&mp.graph), chunks(&fresh));
}

fn live_set(mp: &ActiveMempool) -> Vec<Txid> {
    let mut v: Vec<Txid> = mp.graph.iter().map(|(t, _)| *t).collect();
    v.sort();
    v
}

/// Flush, reopen, and return what the reopened pool holds.
fn reopened(mut mp: ActiveMempool, dir: &std::path::Path) -> Vec<Txid> {
    mp.flush().unwrap();
    drop(mp);
    live_set(&ActiveMempool::open_or_create(dir).unwrap())
}

fn warn_lines() -> Vec<String> {
    rbitcoin_log::take_logs()
        .into_iter()
        .filter(|(level, _)| *level == rbitcoin_log::Level::Warn)
        .map(|(_, line)| line)
        .collect()
}

/// A compact renumbers slots under a live graph. A strip after it marks the
/// renumbered slots DEAD, so the slot each entry names has to be its own row:
/// after more strips, conflicts included, a reopen loads exactly the pool
/// that was in RAM, and nothing confirmed or conflicted comes back.
#[test]
fn compaction_keeps_ram_and_disk_in_step() {
    let dir = tmp_dir();
    let mut shapes = vec![
        Shape::Chain(5),
        Shape::Chain(4),
        Shape::Tree(4),
        Shape::Tree(3),
    ];
    shapes.extend(std::iter::repeat_n(Shape::Chain(1), 6));
    let utxos = chain_coins(shapes.len() as u32);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(&mut mp, &utxos, &shapes);

    let first: Vec<&Transaction> = [&g[0][0], &g[0][1], &g[4][0], &g[5][0]]
        .into_iter()
        .chain(g[2].iter())
        .collect();
    connect(&mut mp, &first, &[]);
    let rebuilds = mp.compact_stats().rebuilds;
    mp.compact().unwrap();
    assert_eq!(mp.compact_stats().rebuilds, rebuilds, "renumbered in place");
    assert_in_step(&mp);

    // The second block confirms a chain root, a tree root and a single, and
    // double-spends the output chain 0's third member spends (taking its
    // two descendants) and the coin of single 9.
    let double = [OutPoint::new(g[0][1].compute_txid(), 0), chain_op(9)];
    connect(&mut mp, &[&g[1][0], &g[3][0], &g[6][0]], &double);
    assert_in_step(&mp);
    assert_index_fresh(&mp);

    let gone: Vec<Txid> = ids(&first)
        .into_iter()
        .chain(ids(&[&g[1][0], &g[3][0], &g[6][0], &g[9][0]]))
        .chain(ids(&[&g[0][2], &g[0][3], &g[0][4]]))
        .collect();
    let ram = live_set(&mp);
    let admitted: usize = g.iter().map(Vec::len).sum();
    assert_eq!(ram.len(), admitted - gone.len());
    let disk = reopened(mp, dir.path());
    assert_eq!(disk, ram, "a reopen loads the pool that was in RAM");
    assert!(
        gone.iter().all(|t| !disk.contains(t)),
        "a removed tx came back"
    );
}

/// The strip after a block calls the same compaction. It renumbers there too.
#[test]
fn a_strip_that_compacts_renumbers_the_graph() {
    let dir = tmp_dir();
    let shapes = [
        Shape::Chain(4),
        Shape::Tree(3),
        Shape::Chain(1),
        Shape::Chain(1),
    ];
    let utxos = chain_coins(shapes.len() as u32);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(&mut mp, &utxos, &shapes);
    let before = mp.compact_stats();
    // Five of ten rows die: dead slots catch up with live ones.
    connect(
        &mut mp,
        &[&g[0][0], &g[0][1], &g[1][0], &g[2][0], &g[3][0]],
        &[],
    );
    let after = mp.compact_stats();
    assert_eq!(after.runs, before.runs + 1, "the strip compacted");
    assert_eq!(after.rebuilds, before.rebuilds, "renumbered in place");
    assert_in_step(&mp);
    connect(&mut mp, &[&g[0][2], &g[1][1]], &[]);
    assert_in_step(&mp);
    let ram = live_set(&mp);
    assert_eq!(reopened(mp, dir.path()), ram);
}

/// An accept compacts before it appends when dead body bytes have caught up
/// with live ones. Replacements leave those bytes; the next accept renumbers.
#[test]
fn an_accept_that_compacts_renumbers_the_graph() {
    let dir = tmp_dir();
    let mut shapes = vec![Shape::Chain(3)];
    shapes.extend(std::iter::repeat_n(Shape::Chain(1), 5));
    let utxos = chain_coins(shapes.len() as u32);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(&mut mp, &utxos, &shapes[..5]);
    replace_until_compaction_due(&mut mp, &utxos, &mut FEE_SAT.clone());
    let before = mp.compact_stats();
    admit_one(&mut mp, &utxos, 5);
    let after = mp.compact_stats();
    assert_eq!(after.runs, before.runs + 1, "the accept compacted");
    assert_eq!(after.rebuilds, before.rebuilds, "renumbered in place");
    assert_in_step(&mp);
    connect(&mut mp, &[&g[0][0]], &[]);
    assert_in_step(&mp);
    let ram = live_set(&mp);
    assert_eq!(ram.len(), 2 + 4 + 1);
    assert_eq!(reopened(mp, dir.path()), ram);
}

fn admit_one(mp: &mut ActiveMempool, utxos: &MapUtxoProvider, coin: u32) -> Transaction {
    let tx = spend(chain_op(coin), COIN_SAT, 1, FEE_SAT);
    mp.accept_tx(&tx, utxos, TIP_OK).expect("admit");
    tx
}

/// Store rows the graph does not hold cannot be renumbered. The compact
/// reloads the graph from disk and says so at warn.
#[test]
fn a_compact_whose_rows_are_not_the_graph_rebuilds_it() {
    let dir = tmp_dir();
    let utxos = chain_coins(6);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(
        &mut mp,
        &utxos,
        &[Shape::Chain(2), Shape::Chain(1), Shape::Chain(1)],
    );
    let disk_only = |mp: &mut ActiveMempool, coin: u32| {
        let tx = spend(chain_op(coin), COIN_SAT, 1, FEE_SAT);
        let (txid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
        let weight = tx.weight().to_wu();
        mp.store
            .append_live_tx(&tx, &txid, &wtxid, FEE_SAT, weight, 0, 0, &[])
            .unwrap();
        txid
    };

    // One more live row than graph entries.
    let extra = disk_only(&mut mp, 3);
    connect(&mut mp, &[&g[1][0]], &[]);
    rbitcoin_log::capture_logs(true);
    let before = mp.compact_stats();
    mp.compact().unwrap();
    let warned = warn_lines();
    assert_eq!(mp.compact_stats().rebuilds, before.rebuilds + 1);
    assert!(
        warned
            .iter()
            .any(|l| l.contains("compact rebuilds the pool graph from disk")
                && l.contains("live rows")),
        "{warned:?}"
    );
    assert!(mp.graph.contains(&extra), "the rebuild loads the row");
    assert_in_step(&mp);

    // As many live rows as entries, but not the same txids.
    let only_ram = g[2][0].compute_txid();
    let slot = mp.graph.get(&only_ram).unwrap().slot;
    mp.store.mark_slot_dead(slot).unwrap();
    let other = disk_only(&mut mp, 4);
    assert_eq!(mp.store.slot_stats().1 as usize, mp.graph.len());
    let before = mp.compact_stats();
    mp.compact().unwrap();
    let warned = warn_lines();
    rbitcoin_log::capture_logs(false);
    assert_eq!(mp.compact_stats().rebuilds, before.rebuilds + 1);
    assert!(
        warned.iter().any(|l| l.contains("is not in the graph")),
        "{warned:?}"
    );
    assert!(mp.graph.contains(&other) && !mp.graph.contains(&only_ram));
    assert_in_step(&mp);
    let ram = live_set(&mp);
    assert_eq!(reopened(mp, dir.path()), ram);
}

/// Copy the LIVE record in `slot` onto the first FREE slot and return that
/// slot. The node never writes this.
fn copy_live_row(mp: &mut ActiveMempool, slot: u32) -> u32 {
    use rbitcoin_mempool::store::{SLOTS_HEADER, SLOT_FREE, SLOT_REC};
    let src = SLOTS_HEADER + slot as usize * SLOT_REC;
    let dst = (0..mp.store.slot_cap as usize)
        .map(|s| SLOTS_HEADER + s * SLOT_REC)
        .find(|off| mp.store.slots[*off] == SLOT_FREE)
        .expect("free slot");
    let rec = mp.store.slots[src..src + SLOT_REC].to_vec();
    mp.store.slots[dst..dst + SLOT_REC].copy_from_slice(&rec);
    mp.store.set_live_count(mp.store.live_count + 1);
    ((dst - SLOTS_HEADER) / SLOT_REC) as u32
}

/// Two LIVE rows for one txid load as one graph entry. The rebuild retires
/// the row that entry does not name, on disk before the compact returns: a
/// process killed right after it reopens with one row per entry. Confirming
/// the tx then leaves no LIVE row for it, and a reopen does not bring it back.
#[test]
fn a_rebuild_retires_a_second_live_row_for_one_txid() {
    let dir = tmp_dir();
    let utxos = chain_coins(3);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(
        &mut mp,
        &utxos,
        &[Shape::Chain(2), Shape::Chain(1), Shape::Chain(1)],
    );
    mp.flush().unwrap();
    let twice = g[1][0].compute_txid();
    let slot = mp.graph.get(&twice).unwrap().slot;
    copy_live_row(&mut mp, slot);
    rbitcoin_log::capture_logs(true);
    let before = mp.compact_stats();
    let (live, _) = mp.compact().unwrap();
    assert_eq!(
        live as usize,
        mp.graph.len(),
        "compact reports the live rows it left"
    );
    let warned = warn_lines();
    rbitcoin_log::capture_logs(false);
    assert_eq!(mp.compact_stats().rebuilds, before.rebuilds + 1);
    assert!(
        warned
            .iter()
            .any(|l| l.contains("compact rebuilds the pool graph from disk")),
        "{warned:?}"
    );
    assert_in_step(&mp);
    let ram = live_set(&mp);
    // The process dies here: nothing flushes on the way out.
    std::mem::forget(mp);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    assert_eq!(live_set(&mp), ram);
    assert_in_step(&mp);

    connect(&mut mp, &[&g[1][0]], &[]);
    assert_in_step(&mp);
    let ram = live_set(&mp);
    assert!(!ram.contains(&twice));
    assert_eq!(reopened(mp, dir.path()), ram);
}

/// Of two LIVE rows for one txid, only the earlier one carries the trust
/// mark. The rebuild keeps the marked row and retires the other, so a reopen
/// without a flush still loads the tx as marked.
#[test]
fn a_rebuild_keeps_the_trust_mark_of_a_duplicate() {
    let dir = tmp_dir();
    let utxos = chain_coins(3);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(
        &mut mp,
        &utxos,
        &[Shape::Chain(2), Shape::Chain(1), Shape::Chain(1)],
    );
    let marked = g[1][0].compute_txid();
    let slot = mp.graph.get(&marked).unwrap().slot;
    mp.store.set_slot_trust_kept(slot, true);
    mp.trust_kept.insert(marked);
    mp.flush().unwrap();
    let copy = copy_live_row(&mut mp, slot);
    assert!(copy > slot, "the unmarked copy is the later row");
    mp.store.set_slot_trust_kept(copy, false);

    let before = mp.compact_stats();
    mp.compact().unwrap();
    assert_eq!(mp.compact_stats().rebuilds, before.rebuilds + 1);
    assert_in_step(&mp);
    assert!(mp.trust_kept.contains(&marked));
    let ram = live_set(&mp);
    // The process dies here: nothing flushes on the way out.
    std::mem::forget(mp);
    let mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    assert_eq!(live_set(&mp), ram);
    assert_in_step(&mp);
    assert!(mp.trust_kept.contains(&marked), "the reopen lost the mark");
}

/// A store compaction that fails after it adopted the packed slot table
/// leaves rows where the old graph does not look. The compact reloads the
/// graph from those slots and says so at warn.
#[test]
fn a_failed_store_compaction_rebuilds_the_graph() {
    let dir = tmp_dir();
    let shapes = [
        Shape::Chain(3),
        Shape::Tree(2),
        Shape::Chain(1),
        Shape::Chain(1),
    ];
    let utxos = chain_coins(shapes.len() as u32);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(&mut mp, &utxos, &shapes);
    mp.flush().unwrap();
    connect(&mut mp, &[&g[0][0], &g[2][0]], &[]);

    // A directory at `slots` fails the second rename, after the body rename
    // and after the store took the packed table.
    let slots = dir.path().join("slots");
    std::fs::remove_file(&slots).unwrap();
    std::fs::create_dir(&slots).unwrap();
    rbitcoin_log::capture_logs(true);
    let before = mp.compact_stats();
    assert!(mp.compact().is_err());
    let warned = warn_lines();
    rbitcoin_log::capture_logs(false);
    assert_eq!(mp.compact_stats().rebuilds, before.rebuilds + 1);
    assert!(
        warned
            .iter()
            .any(|l| l.contains("compact rebuilds the pool graph from disk")
                && l.contains("store compaction failed")),
        "{warned:?}"
    );
    assert_in_step(&mp);

    connect(&mut mp, &[&g[0][1], &g[1][0]], &[]);
    std::fs::remove_dir(&slots).unwrap();
    let ram = live_set(&mp);
    assert_eq!(reopened(mp, dir.path()), ram);
}

/// The rebuild a failed compaction falls back to builds its graph with the
/// pool's cluster limits and sigop knobs already set, and ranks the same
/// clusters the same way the graph it replaces did.
#[test]
fn a_rebuild_keeps_the_pool_knobs_and_its_index() {
    let dir = tmp_dir();
    let shapes = [Shape::Chain(3), Shape::Tree(3), Shape::Chain(1)];
    let utxos = chain_coins(shapes.len() as u32 + 1);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    mp.set_cluster_limits(Some(40), Some(80));
    mp.set_bytes_per_sigop(7);
    mp.set_block_reserved_sigops(12);
    let g = admit(&mut mp, &utxos, &shapes);
    // A child whose output holds 100 `OP_CHECKSIG`s: its sigop-adjusted
    // weight, and so its cluster's worst chunk, differs at 7 and at 20
    // bytes per sigop.
    let mut heavy = spend(
        OutPoint::new(g[2][0].compute_txid(), 0),
        COIN_SAT - FEE_SAT,
        1,
        FEE_SAT,
    );
    heavy.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0xac; 100]);
    mp.accept_tx(&heavy, &utxos, TIP_OK).expect("admit");
    let adjusted = |bytes_per_sigop| {
        let e = mp.graph.get(&heavy.compute_txid()).unwrap();
        rbitcoin_mempool::graph::sigops_adjusted_weight(e.weight, e.sigop_cost, bytes_per_sigop)
    };
    assert!(adjusted(7) > heavy.weight().to_wu() && adjusted(20) > adjusted(7));
    let index = mp.graph.worst_chunks.clone();
    let rates = mp.graph.worst_rep_rate.clone();

    let slots = dir.path().join("slots");
    std::fs::remove_file(&slots).unwrap();
    std::fs::create_dir(&slots).unwrap();
    let before = mp.compact_stats();
    assert!(mp.compact().is_err());
    assert_eq!(mp.compact_stats().rebuilds, before.rebuilds + 1);
    assert_eq!(mp.graph.cluster_count_limit(), 40);
    assert_eq!(mp.graph.cluster_vsize_limit(), 80_000);
    assert_eq!(mp.graph.bytes_per_sigop(), 7);
    assert_eq!(mp.graph.block_reserved_sigops(), 12);
    assert_eq!(mp.graph.worst_chunks, index);
    assert_eq!(mp.graph.worst_rep_rate, rates);
    std::fs::remove_dir(&slots).unwrap();
}

/// The renumbering is RAM only: the packed store is on disk before it starts.
/// A process killed halfway through reopens to exactly the pool it held.
#[cfg(debug_assertions)]
#[test]
fn a_compact_killed_mid_remap_reopens_the_live_set() {
    let dir = tmp_dir();
    let mut shapes = vec![Shape::Chain(4), Shape::Tree(3)];
    shapes.extend(std::iter::repeat_n(Shape::Chain(1), 4));
    let utxos = chain_coins(shapes.len() as u32);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let g = admit(&mut mp, &utxos, &shapes);
    mp.flush().unwrap();
    connect(&mut mp, &[&g[0][0], &g[2][0]], &[]);
    let ram = live_set(&mp);

    rbitcoin_mempool::store::interrupt_next_mempool_remap(dir.path());
    let killed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mp.compact()));
    let payload = killed.expect_err("the armed remap panics");
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .unwrap_or_default();
    assert!(
        message.starts_with("remap interrupted at slot"),
        "unexpected panic: {message}"
    );
    // The process dies here: nothing flushes on the way out.
    std::mem::forget(mp);
    let disk = live_set(&ActiveMempool::open_or_create(dir.path()).unwrap());
    assert_eq!(disk, ram);
}

/// The remap interrupt is armed for the thread that arms it: a compact of
/// the same pool on another thread renumbers to the end, and the arming
/// thread's next compact still takes the interrupt.
#[cfg(debug_assertions)]
#[test]
fn a_remap_interrupt_fires_only_on_the_arming_thread() {
    let dir = tmp_dir();
    let shapes = [Shape::Chain(3), Shape::Chain(1), Shape::Chain(1)];
    let utxos = chain_coins(shapes.len() as u32);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    admit(&mut mp, &utxos, &shapes);
    rbitcoin_mempool::store::interrupt_next_mempool_remap(dir.path());
    let mut mp = std::thread::spawn(move || {
        mp.compact().unwrap();
        mp
    })
    .join()
    .expect("a compact on another thread is not interrupted");
    assert_in_step(&mp);
    let killed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mp.compact()));
    let payload = killed.expect_err("the arming thread's compact is interrupted");
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .unwrap_or_default();
    assert!(
        message.starts_with("remap interrupted at slot"),
        "unexpected panic: {message}"
    );
    std::mem::forget(mp);
}

/// The line exists only at or past the bound, and its field order is fixed
/// for greps.
#[test]
fn slow_accept_compact_line_starts_at_the_bound() {
    use rbitcoin_mempool::accept::{slow_accept_compact_line, SLOW_ACCEPT_COMPACT_LOG};
    let bound = SLOW_ACCEPT_COMPACT_LOG.as_nanos() as u64;
    assert_eq!(slow_accept_compact_line(bound - 1, 9, false), None);
    assert_eq!(
        slow_accept_compact_line(bound, 99_000, false).as_deref(),
        Some("mempool: slow compact on accept ms=3000 live=99000 rebuilt=false")
    );
    assert_eq!(
        slow_accept_compact_line(bound + 1_500_000, 7, true).as_deref(),
        Some("mempool: slow compact on accept ms=3001 live=7 rebuilt=true")
    );
}

/// Slow-compaction lines the accept path logged since the last take.
#[cfg(debug_assertions)]
fn slow_lines() -> Vec<(rbitcoin_log::Level, String)> {
    rbitcoin_log::take_logs()
        .into_iter()
        .filter(|(_, line)| line.contains("slow compact on accept"))
        .collect()
}

/// The `ms=` field of a slow-compaction line.
#[cfg(debug_assertions)]
fn slow_ms(line: &str) -> u64 {
    line.strip_prefix("mempool: slow compact on accept ms=")
        .and_then(|rest| rest.split(' ').next())
        .and_then(|ms| ms.parse().ok())
        .expect("slow compact line carries ms=")
}

/// An accept that compacts first holds the pool write lock for that time.
/// A compaction past the bound logs one info line; a line never reports
/// less than the bound. The slow case reaches the bound through the debug
/// stretch, which counts extra wall time without sleeping. A stalled host
/// can make the quick case slow, so it asserts the bound, not silence.
#[cfg(debug_assertions)]
#[test]
fn a_slow_compaction_on_accept_logs_one_info_line() {
    use rbitcoin_mempool::accept::SLOW_ACCEPT_COMPACT_LOG;
    let bound_ms = SLOW_ACCEPT_COMPACT_LOG.as_millis() as u64;
    let dir = tmp_dir();
    let utxos = chain_coins(7);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let mut shapes = vec![Shape::Chain(2)];
    shapes.extend(std::iter::repeat_n(Shape::Chain(1), 4));
    admit(&mut mp, &utxos, &shapes);
    rbitcoin_log::capture_logs(true);

    let mut fee = FEE_SAT;
    replace_until_compaction_due(&mut mp, &utxos, &mut fee);
    admit_one(&mut mp, &utxos, 5);
    assert_eq!(mp.compact_stats().runs, 1);
    for (_, line) in slow_lines() {
        assert!(slow_ms(&line) >= bound_ms, "{line}");
    }

    replace_until_compaction_due(&mut mp, &utxos, &mut fee);
    rbitcoin_mempool::store::stretch_next_mempool_compact(dir.path(), SLOW_ACCEPT_COMPACT_LOG);
    admit_one(&mut mp, &utxos, 6);
    let lines = slow_lines();
    rbitcoin_log::capture_logs(false);
    assert_eq!(mp.compact_stats().runs, 2);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let (level, line) = &lines[0];
    assert_eq!(*level, rbitcoin_log::Level::Info);
    assert!(slow_ms(line) >= bound_ms, "{line}");
    // The compaction ran before the accepted tx joined the pool.
    let live = mp.graph.len() - 1;
    assert!(
        line.ends_with(&format!(" live={live} rebuilt=false")),
        "{line}"
    );
}

/// A slow compaction on the accept path that fails still logs its line, with
/// `rebuilt=true` for the fallback that reloaded the graph. The accept
/// returns the error and appends nothing.
#[cfg(debug_assertions)]
#[test]
fn a_slow_failed_compaction_on_accept_logs_its_line() {
    use rbitcoin_mempool::accept::SLOW_ACCEPT_COMPACT_LOG;
    let dir = tmp_dir();
    let utxos = chain_coins(6);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let mut shapes = vec![Shape::Chain(2)];
    shapes.extend(std::iter::repeat_n(Shape::Chain(1), 4));
    admit(&mut mp, &utxos, &shapes);
    replace_until_compaction_due(&mut mp, &utxos, &mut FEE_SAT.clone());
    mp.flush().unwrap();

    // A directory at `slots` fails the store compaction after it adopted
    // the packed table.
    let slots = dir.path().join("slots");
    std::fs::remove_file(&slots).unwrap();
    std::fs::create_dir(&slots).unwrap();
    rbitcoin_log::capture_logs(true);
    rbitcoin_mempool::store::stretch_next_mempool_compact(dir.path(), SLOW_ACCEPT_COMPACT_LOG);
    let tx = spend(chain_op(5), COIN_SAT, 1, FEE_SAT);
    let accepted = mp.accept_tx(&tx, &utxos, TIP_OK);
    let lines = slow_lines();
    rbitcoin_log::capture_logs(false);
    std::fs::remove_dir(&slots).unwrap();
    assert!(accepted.is_err(), "{accepted:?}");
    assert!(!mp.graph.contains(&tx.compute_txid()));
    assert_eq!(mp.compact_stats().rebuilds, 1);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let (level, line) = &lines[0];
    assert_eq!(*level, rbitcoin_log::Level::Info);
    assert!(
        slow_ms(line) >= SLOW_ACCEPT_COMPACT_LOG.as_millis() as u64,
        "{line}"
    );
    let live = mp.graph.len();
    assert!(
        line.ends_with(&format!(" live={live} rebuilt=true")),
        "{line}"
    );
}

/// A strip removes the block's txs and then their conflicts as one batch,
/// so a cluster both phases touch is linearized once. C spends P and Q; the
/// block confirms P and spends P's output elsewhere, which evicts C and
/// leaves Q.
#[test]
fn a_strip_indexes_a_cluster_both_phases_touch_once() {
    let dir = tmp_dir();
    let utxos = chain_coins(2);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let p = spend(chain_op(0), COIN_SAT, 1, FEE_SAT);
    let q = spend(chain_op(1), COIN_SAT, 1, FEE_SAT);
    let mut c = spend(OutPoint::new(p.compute_txid(), 0), COIN_SAT, 1, FEE_SAT);
    c.input.push(TxIn {
        previous_output: OutPoint::new(q.compute_txid(), 0),
        ..c.input[0].clone()
    });
    c.output[0].value = Amount::from_sat(2 * (COIN_SAT - FEE_SAT) - FEE_SAT);
    for tx in [&p, &q, &c] {
        mp.accept_tx(tx, &utxos, TIP_OK).expect("admit");
    }

    let runs = mp.graph.cluster_index_runs();
    connect(&mut mp, &[&p], &[OutPoint::new(p.compute_txid(), 0)]);
    assert_eq!(live_set(&mp), ids(&[&q]));
    assert_eq!(mp.graph.cluster_index_runs() - runs, 1);
    assert_index_fresh(&mp);
    assert_in_step(&mp);
}

#[test]
fn body_compaction_due_waits_for_orphan_byte_floor() {
    let dir = tmp_dir();
    let utxos = chain_coins(2);
    let mut mp = ActiveMempool::open_or_create(dir.path()).unwrap();
    let small_live = spend(chain_op(0), COIN_SAT, 1, FEE_SAT);
    let small_dead = spend(chain_op(1), COIN_SAT, 1, FEE_SAT);
    mp.accept_tx(&small_live, &utxos, TIP_OK).unwrap();
    let dead_res = mp.accept_tx(&small_dead, &utxos, TIP_OK).unwrap();
    mp.store.mark_slot_dead(dead_res.slot).unwrap();
    assert!(
        mp.store.orphaned_body_bytes().unwrap() >= mp.store.live_body_bytes,
        "dead bytes have caught up with live bytes"
    );
    assert!(
        !mp.store.body_compaction_due().unwrap(),
        "tiny orphaned payloads below the minimum byte floor must not trigger compaction"
    );

    // Push dead bytes past MIN_COMPACT_ORPHAN_BYTES while keeping dead >= live.
    let pad = ScriptBuf::from_bytes(vec![0x51; 9_000]);
    let mut big_outputs = Vec::new();
    for _ in 0..10 {
        big_outputs.push(bitcoin::TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: pad.clone(),
        });
    }
    let mut big_dead = spend(chain_op(1), COIN_SAT, 1, 20_000);
    big_dead.output.extend(big_outputs);
    for i in 0..13u32 {
        let mut t = big_dead.clone();
        t.lock_time = bitcoin::absolute::LockTime::from_height(i).unwrap();
        let slot = mp
            .store
            .append_live_tx(
                &t,
                &t.compute_txid(),
                &t.compute_wtxid(),
                1_000,
                t.weight().to_wu(),
                0,
                1,
                &[],
            )
            .unwrap();
        mp.store.mark_slot_dead(slot).unwrap();
    }
    assert!(
        mp.store.orphaned_body_bytes().unwrap()
            >= rbitcoin_mempool::store::Mempool::MIN_COMPACT_ORPHAN_BYTES
    );
    assert!(
        mp.store.body_compaction_due().unwrap(),
        "dead >= MIN_COMPACT_ORPHAN_BYTES and dead >= live must trigger compaction"
    );
}
