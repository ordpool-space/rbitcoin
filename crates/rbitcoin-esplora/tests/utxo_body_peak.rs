//! The memory one Esplora `/utxo` body holds while it is encoded. Its own
//! test binary with one test, so no other test's allocations land in the
//! count.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::{ScriptHashOutpoint, ShJoinedOut};
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::{Query, ScriptHashUtxo, TxApply};
use rbitcoin_store::{HeaderRecord, InputParent, InputRecord, OutputRecord, TxRecord};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, Ordering};

/// Bytes the process holds through the allocator, and the most it held
/// since [`peak_by`] last reset it.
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

/// The encode of a `/utxo` body holds its output buffer, which grows by
/// doubling, so at most twice the body, and one row's txid at a time: no
/// tree of the rows. The reply's encode allocates the body's bound once,
/// and the share it keeps covers the capacity it holds, not only the
/// length.
#[test]
fn a_utxo_body_encodes_without_a_tree_of_its_rows() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("esplora-utxo-peak").unwrap();
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let merkle = [7u8; 32];
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: merkle,
        hash: merkle,
        size: 0,
        weight: 0,
    };
    let tx = TxApply {
        tx: TxRecord {
            txid: [1; 32],
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0; 32],
            parent: InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![0],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50, vec![0x51])],
    };
    q.connect_block(Height(0), &header, &[tx]).unwrap();
    let list: Vec<ScriptHashUtxo> = (0..20_000u32)
        .map(|i| {
            let mut tx_hash = [0u8; 32];
            tx_hash[..4].copy_from_slice(&i.to_le_bytes());
            ScriptHashUtxo {
                tx_hash,
                tx_pos: i,
                height: 0,
                value: 1_000 + i64::from(i),
                create_tx_fk: Fk(1),
            }
        })
        .collect();
    let body = rbitcoin_esplora::tx_json::utxo_list_body(&q, list).unwrap();
    let (bytes, peak) = peak_by(|| serde_json::to_vec(&body).unwrap());
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(v.as_array().unwrap().len(), 20_000);
    assert!(v[0]["status"]["block_hash"].is_string(), "{}", v[0]);
    let len = bytes.len() as u64;
    assert!(peak <= 2 * len + 4096, "peak={peak} body={len}");

    // The reply's encode writes into one buffer of the bound, already
    // charged, and the share it keeps covers the buffer it holds.
    let bound = body.len_bound();
    let (out, peak) = peak_by(|| rbitcoin_esplora::server::encode_within(&body, bound));
    assert_eq!(out, bytes);
    // Beside the buffer the encode holds one row's txid at a time.
    assert!(peak <= bound as u64 + 4096, "peak={peak} bound={bound}");
    assert!(
        out.capacity() <= bound,
        "capacity={} bound={bound}",
        out.capacity()
    );
    let budget = rbitcoin_esplora::server::ReplyBytes::new(bound);
    let share = budget.try_take(bound).expect("share");
    let reply = budget.share_encoded(out, share);
    let (capacity, charged) = reply.held();
    assert!(capacity <= charged, "capacity={capacity} charged={charged}");
    assert_eq!(budget.available(), bound - charged);
    drop(reply);
    assert_eq!(budget.available(), bound);
    // A buffer with room past its length is charged for the room too.
    let mut slack = Vec::with_capacity(1000);
    slack.extend_from_slice(b"[]");
    let reply = budget.share_encoded(slack, budget.try_take(bound).expect("share"));
    let (capacity, charged) = reply.held();
    assert!(
        capacity >= 1000 && capacity <= charged,
        "capacity={capacity} charged={charged}"
    );
    a_utxo_reply_holds_at_most_its_hold_bound();
    a_kept_read_holds_at_most_its_bound();
}

/// What a `/utxo` reply holds from its read to the end of its encode: the
/// list the reader builds from joined outputs, the height map with one
/// height per row (the most it can hold) and the body. Its peak stays
/// within `utxo_hold_bound`, the share the reply takes before it reads,
/// and the list and the map each within their own bound; a reader whose
/// ceiling is below the rows holds no row past it and counts them all.
/// Run from the one test of this binary.
fn a_utxo_reply_holds_at_most_its_hold_bound() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("esplora-utxo-hold").unwrap();
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_spend_index(true);
    for rows in [1usize, 3, 7, 100, 20_000] {
        let recs: Vec<ShJoinedOut> = (0..rows as u32)
            .map(|i| {
                let mut txid = [0u8; 32];
                txid[..4].copy_from_slice(&i.to_le_bytes());
                ShJoinedOut {
                    out: ScriptHashOutpoint {
                        scripthash: [9; 32],
                        create_tx_fk: Fk(u64::from(i) + 1),
                        vout: i,
                        txid,
                        value: 1_000 + i64::from(i),
                        create_height: i,
                        unspendable: false,
                    },
                    spent: false,
                    spender_fks: Vec::new(),
                    spenders: Vec::new(),
                }
            })
            .collect();
        let half = rows / 2;
        let (over, peak) = peak_by(|| q.listunspent_from_joined_within(&recs, half).unwrap());
        assert_eq!(over, Err(rows));
        let list_bound = rbitcoin_esplora::tx_json::utxo_list_bytes_bound(half);
        assert!(
            peak <= list_bound as u64,
            "rows={rows} ceiling={half} peak={peak} bound={list_bound}"
        );
        let hex = "f".repeat(64);
        let (by_h, peak) = peak_by(|| {
            rbitcoin_esplora::tx_json::utxo_status_by_height_with(0..rows as u32, |_| {
                Ok(Some((hex.clone(), u32::MAX)))
            })
            .unwrap()
        });
        assert_eq!(by_h.len(), rows);
        drop(by_h);
        let map_bound = rbitcoin_esplora::tx_json::utxo_height_map_bound(rows);
        assert!(
            peak <= map_bound as u64,
            "rows={rows} map peak={peak} bound={map_bound}"
        );
        let bound = rbitcoin_esplora::tx_json::utxo_hold_bound(rows);
        let (out, peak) = peak_by(|| {
            let list = q
                .listunspent_from_joined_within(&recs, rows)
                .unwrap()
                .unwrap();
            let by_h = rbitcoin_esplora::tx_json::utxo_status_by_height_with(
                list.iter().map(|u| u.height as u32),
                |_| Ok(Some((hex.clone(), u32::MAX))),
            )
            .unwrap();
            assert_eq!(by_h.len(), rows);
            let body = rbitcoin_esplora::tx_json::UtxoListBody::from_parts(list, by_h);
            rbitcoin_esplora::server::encode_within(&body, body.len_bound())
        });
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v.as_array().unwrap().len(), rows);
        assert!(
            peak <= bound as u64,
            "rows={rows} peak={peak} bound={bound}"
        );
    }
}

/// A kept set's read of at most `rows` coins holds at most
/// `sh_unspent_read_bytes_bound(rows)`, which the reply's hold bound
/// covers, and each step at most its own part of it: the load its file
/// beside its decoded coins, and its path, which a load of no coins holds
/// too; the fold's tree, built from the decoded set,
/// grown one past the ceiling and shrunk by spends, at most
/// `sh_unspent_coins_bytes_bound` of the coins it holds, whatever order
/// they come in, also with every node down to the fewest entries std
/// keeps; the answer taken from the tree its own coins.
fn a_kept_read_holds_at_most_its_bound() {
    use rbitcoin_query::sh_unspent::{
        sh_unspent_coins_bytes_bound, sh_unspent_load_bytes_bound, sh_unspent_read_bytes_bound,
        ShUnspentCoins, ShUnspentDepth, ShUnspentSet,
    };
    let dir = rbitcoin_query::testutil::TempDir::labeled("esplora-kept-peak").unwrap();
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_sh_unspent(true, u64::MAX);
    let coin = |i: u32| {
        let mut tx_hash = [0u8; 32];
        tx_hash[..4].copy_from_slice(&i.to_le_bytes());
        ScriptHashUtxo {
            tx_hash,
            tx_pos: i % 3,
            height: i64::from(i),
            value: 1_000 + i64::from(i),
            create_tx_fk: Fk(u64::from(i) + 1),
        }
    };
    let row = std::mem::size_of::<ScriptHashUtxo>() as u64;
    // A permutation of 0..n: multiplying by a step coprime to n.
    let shuffled = |n: u32| -> Vec<u32> {
        let step = (2..n.max(2)).rev().find(|s| gcd(*s, n) == 1).unwrap_or(1);
        (0..n)
            .map(|i| (i as u64 * step as u64 % n as u64) as u32)
            .collect()
    };
    // The load also holds the set's path, whatever its coins: what a load
    // of no coins holds above the bound of no coins.
    let empty = [0xee; 32];
    let none = ShUnspentSet {
        anchor: (1, [1; 32]),
        too_many: false,
        coins: Vec::new(),
    };
    q.keep_sh_unspent(&empty, ShUnspentDepth::Shallow, &none)
        .unwrap();
    let (_, path) = peak_by(|| q.sh_unspent_load(&empty, ShUnspentDepth::Shallow).unwrap());
    let path = path.saturating_sub(sh_unspent_load_bytes_bound(0) as u64);
    for rows in [1usize, 3, 4, 7, 100, 20_000] {
        let n = rows as u32;
        let key = [rows as u8; 32];
        let set = ShUnspentSet {
            anchor: (1, [1; 32]),
            too_many: false,
            coins: (0..n).map(coin).collect(),
        };
        q.keep_sh_unspent(&key, ShUnspentDepth::Shallow, &set)
            .unwrap();
        drop(set);
        q.set_utxos_limit(n);
        let bound = sh_unspent_read_bytes_bound(rows);
        assert!(rbitcoin_esplora::tx_json::utxo_hold_bound(rows) >= bound);
        let load = || {
            q.sh_unspent_load(&key, ShUnspentDepth::Shallow)
                .unwrap()
                .expect("kept")
        };
        // The read as a whole: grown one past the ceiling, then spent from
        // the oldest.
        let (list, peak) = peak_by(|| {
            let mut coins = ShUnspentCoins::from_base(load().coins);
            coins.insert(coin(n));
            for i in 0..n / 2 {
                coins.remove(u64::from(i) + 1, i % 3);
            }
            coins.into_list()
        });
        assert_eq!(list.len(), rows + 1 - rows / 2);
        drop(list);
        assert!(
            peak <= bound as u64,
            "rows={rows}: peak={peak} bound={bound}"
        );
        // Each step.
        let (set, load_peak) = peak_by(load);
        let load_bound = sh_unspent_load_bytes_bound(rows) as u64 + path;
        assert!(
            load_peak <= load_bound,
            "rows={rows}: load {load_peak} > {load_bound}"
        );
        let (mut coins, build) = peak_by(|| ShUnspentCoins::from_base(set.coins));
        let tree = |len: usize| sh_unspent_coins_bytes_bound(len) as u64;
        assert!(
            build <= tree(rows),
            "rows={rows}: build {build} > {}",
            tree(rows)
        );
        coins.insert(coin(n));
        let (list, answer) = peak_by(|| coins.into_list());
        assert_eq!(list.len(), rows + 1);
        assert!(
            answer <= (rows as u64 + 1) * row,
            "rows={rows}: answer {answer}"
        );
        drop(list);
        // The tree alone, in ascending, descending and shuffled order; then
        // one coin in seven taken out. Filled in ascending order, std
        // splits a full leaf into six coins, one up to the parent and the
        // rest, so its leaves hold coins 7k to 7k + 5: taking 7k out leaves
        // each at the fewest entries std keeps, without merging them.
        let orders: [Vec<u32>; 3] = [(0..=n).collect(), (0..=n).rev().collect(), shuffled(n + 1)];
        for order in orders {
            let start = HELD.load(Ordering::Relaxed);
            let (mut coins, peak) = peak_by(|| {
                let mut coins = ShUnspentCoins::from_base(Vec::new());
                for i in &order {
                    coins.insert(coin(*i));
                }
                coins
            });
            assert_eq!(coins.len(), rows + 1);
            assert!(peak <= tree(rows + 1), "rows={rows}: tree peak={peak}");
            for i in (0..=n).step_by(7) {
                coins.remove(u64::from(i) + 1, i % 3);
            }
            let held = (HELD.load(Ordering::Relaxed) - start) as u64;
            assert!(
                held <= tree(coins.len()),
                "rows={rows}: {held} held for {} coins > {}",
                coins.len(),
                tree(coins.len())
            );
        }
        eprintln!(
            "kept read rows={rows}: peak={peak} bound={bound} load={load_peak} path={path} build={build} tree bound={}",
            tree(rows + 1)
        );
    }
}

fn gcd(a: u32, b: u32) -> u32 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}
