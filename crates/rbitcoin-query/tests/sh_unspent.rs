//! Kept unspent sets of scripts above `--max-sh-creates` (`--sh-unspent`):
//! the file format and the directory's caps.

use rbitcoin_primitives::Fk;
use rbitcoin_query::scripthash::ScriptHashUtxo;
use rbitcoin_query::sh_unspent::{ShUnspentSet, SH_UNSPENT_DIR, SH_UNSPENT_MAX_KEYS};
use rbitcoin_query::testutil::{tiny_query_labeled, TempDir};
use rbitcoin_query::Query;

fn coin(i: u32) -> ScriptHashUtxo {
    let mut tx_hash = [0u8; 32];
    tx_hash[..4].copy_from_slice(&i.to_le_bytes());
    tx_hash[31] = 0x9e;
    ScriptHashUtxo {
        tx_hash,
        tx_pos: i % 3,
        height: i64::from(100 + i),
        value: 1_000 + i64::from(i),
        create_tx_fk: Fk(7_000 + u64::from(i)),
    }
}

fn set(height: u32, coins: u32) -> ShUnspentSet {
    ShUnspentSet {
        anchor: (height, [height as u8; 32]),
        too_many: false,
        coins: (0..coins).map(coin).collect(),
    }
}

fn key(i: u32) -> [u8; 32] {
    let mut k = [0u8; 32];
    k[..4].copy_from_slice(&i.to_be_bytes());
    k
}

fn on_disk(dir: &TempDir) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.path().join(SH_UNSPENT_DIR))
        .map(|d| {
            d.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn hex(k: &[u8; 32]) -> String {
    rbitcoin_primitives::hex_encode(k)
}

/// A set comes back from its bytes as it was, a marker set too. A changed
/// byte anywhere, a cut-off file and a flag other than 0 or 1 do not
/// decode.
#[test]
fn a_set_decodes_only_from_its_own_whole_bytes() {
    let s = set(812, 5);
    let bytes = s.encode();
    assert_eq!(ShUnspentSet::decode(&bytes), Some(s.clone()));
    let marker = ShUnspentSet {
        too_many: true,
        coins: Vec::new(),
        ..s.clone()
    };
    assert_eq!(ShUnspentSet::decode(&marker.encode()), Some(marker));
    for i in 0..bytes.len() {
        let mut bad = bytes.clone();
        bad[i] ^= 0x01;
        assert_eq!(ShUnspentSet::decode(&bad), None, "byte {i} flipped");
    }
    for len in [0, 31, 32, bytes.len() - 1] {
        assert_eq!(ShUnspentSet::decode(&bytes[..len]), None, "cut at {len}");
    }
    // A flag of 2 under a checksum that matches it.
    let mut body = bytes[..bytes.len() - 32].to_vec();
    body[44] = 2;
    use bitcoin::hashes::{sha256, Hash};
    let sum = sha256::Hash::hash(&body).to_byte_array();
    body.extend_from_slice(&sum);
    assert_eq!(ShUnspentSet::decode(&body), None, "flag 2");
}

/// Kept sets stay within `--sh-unspent-max-bytes`: a new set removes the
/// least recently read ones, a read counts as use, and a set larger than
/// the cap alone is not kept and removes the old file of its script.
#[test]
fn kept_sets_stay_within_the_byte_cap_least_recently_read_first() {
    let (dir, q) = tiny_query_labeled("sh-unspent-bytes");
    let one = set(10, 4).encode().len() as u64;
    q.set_sh_unspent(true, 2 * one);
    let (a, b, c) = (key(1), key(2), key(3));
    q.keep_sh_unspent(&a, &set(10, 4)).unwrap();
    q.keep_sh_unspent(&b, &set(11, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(q.sh_unspent_load(&a).unwrap(), Some(set(10, 4)));
    q.keep_sh_unspent(&c, &set(12, 4)).unwrap();
    assert_eq!(on_disk(&dir), {
        let mut v = vec![hex(&a), hex(&c)];
        v.sort();
        v
    });
    assert_eq!(
        q.sh_unspent_load(&b).unwrap(),
        None,
        "b was read least recently"
    );
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));

    // Rewriting a kept script replaces its own bytes, nothing else goes.
    q.keep_sh_unspent(&c, &set(13, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(q.sh_unspent_load(&c).unwrap(), Some(set(13, 4)));

    // Larger than the whole cap: not kept, the old file goes too.
    assert!(!q.sh_unspent.unkeepable(&c));
    q.keep_sh_unspent(&c, &set(14, 400)).unwrap();
    assert!(q.sh_unspent.unkeepable(&c));
    assert_eq!(q.sh_unspent_load(&c).unwrap(), None);
    assert_eq!(on_disk(&dir), vec![hex(&a)]);
    assert_eq!(q.sh_unspent.usage(), (1, one));
    q.keep_sh_unspent(&c, &set(15, 4)).unwrap();
    assert!(
        !q.sh_unspent.unkeepable(&c),
        "a set that fits again is kept"
    );
}

/// No more than `SH_UNSPENT_MAX_KEYS` scripts keep a set: one more
/// removes the least recently read.
#[test]
fn kept_sets_stay_within_the_count_cap() {
    let (dir, q) = tiny_query_labeled("sh-unspent-count");
    assert_eq!(q.sh_unspent.max_keys(), SH_UNSPENT_MAX_KEYS);
    q.sh_unspent.set_max_keys(3);
    q.set_sh_unspent(true, u64::MAX);
    let n = 3u32;
    for i in 0..n {
        q.keep_sh_unspent(&key(i), &set(1, 0)).unwrap();
    }
    assert!(q.sh_unspent_load(&key(0)).unwrap().is_some());
    q.keep_sh_unspent(&key(n), &set(1, 0)).unwrap();
    assert_eq!(q.sh_unspent.usage().0, 3);
    assert_eq!(on_disk(&dir).len(), 3);
    assert!(q.sh_unspent_load(&key(0)).unwrap().is_some(), "read last");
    assert_eq!(
        q.sh_unspent_load(&key(1)).unwrap(),
        None,
        "read least recently"
    );
}

/// Turned on, the node lists the directory: its sets count against the
/// cap and what does not fit is removed, as is a file that is not named
/// by a scripthash. A file that does not decode is removed when read.
#[test]
fn turning_on_lists_the_directory_within_the_cap() {
    let (dir, q) = tiny_query_labeled("sh-unspent-list");
    q.set_sh_unspent(true, u64::MAX);
    for i in 1..=3 {
        q.keep_sh_unspent(&key(i), &set(i, 4)).unwrap();
    }
    let one = set(1, 4).encode().len() as u64;
    std::fs::write(dir.path().join(SH_UNSPENT_DIR).join("not-a-key"), b"x").unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_sh_unspent(true, 2 * one);
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(on_disk(&dir), vec![hex(&key(1)), hex(&key(2))]);
    assert_eq!(q.sh_unspent_load(&key(2)).unwrap(), Some(set(2, 4)));

    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&key(1)));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[50] ^= 0x01;
    std::fs::write(&path, bytes).unwrap();
    assert_eq!(q.sh_unspent_load(&key(1)).unwrap(), None);
    assert_eq!(on_disk(&dir), vec![hex(&key(2))]);
    assert_eq!(q.sh_unspent.usage(), (1, one));
}

use crate::sh_totals::{fill, track, Chain, Free};
use rbitcoin_primitives::Height;
use rbitcoin_query::sh_unspent::SH_UNSPENT_ANCHOR_DEPTH;
use rbitcoin_store::script_hash;

const A: &[u8] = &[0x52];
const B: &[u8] = &[0x53];
const C: &[u8] = &[0x54];

/// The join's unspent outputs of `sh` at `view` with the cap lifted, in
/// create fk, then vout order: the reference.
fn lifted_coins(c: &Chain, sh: &[u8; 32], view: &rbitcoin_query::ChainView) -> Vec<ScriptHashUtxo> {
    let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
    let mut coins = c.q.scripthash_listunspent_in(sh, view).unwrap();
    coins.sort_by_key(|u| (u.create_tx_fk.0, u.tx_pos));
    coins
}

/// Run the background seed until the queue is empty; the log lines it
/// wrote.
fn seed_queue(c: &Chain) -> Vec<String> {
    rbitcoin_log::capture_logs(true);
    while c
        .q
        .sh_unspent_seed_next(Default::default(), &mut Free(false))
        .unwrap()
        .is_some()
    {}
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    logs.into_iter()
        .map(|l| l.1)
        .filter(|l| l.contains("sh-unspent: kept"))
        .collect()
}

/// A chain where A is paid in every block, some coins of A are spent long
/// after their create, one tx spends A and pays A and B, one pays A twice,
/// one spends two coins of A at once, and one pay is spent in its own
/// block. A is above the cap of 2 and tracked with its history filled.
/// Returns the chain and the txids of A's coins still unspent, oldest
/// first.
fn busy_chain(label: &str) -> (Chain, Vec<[u8; 32]>) {
    let mut c = Chain::new(label);
    let g = c.coinbase(&[(50, A)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    let mut coins = Vec::new();
    for v in 1..=6 {
        let cb = c.coinbase(&[(10 * v, A), (1, C)]);
        coins.push(cb.tx.txid);
        c.block(&[cb], 0);
    }
    let cb = c.coinbase(&[(3, C)]);
    let change = c.spend(&[(coins[0], 0)], &[(7, A), (2, B)]);
    let twice = c.spend(&[(coins[1], 0)], &[(4, A), (5, A)]);
    let pay = c.spend(&[(coins[2], 1)], &[(1, A)]);
    let same = c.spend(&[(pay.tx.txid, 0)], &[(1, C)]);
    let (change_id, twice_id) = (change.tx.txid, twice.tx.txid);
    c.block(&[cb, change, twice, pay, same], 0);
    let cb = c.coinbase(&[(3, C)]);
    let both = c.spend(&[(twice_id, 0), (twice_id, 1)], &[(9, A)]);
    let both_id = both.tx.txid;
    c.block(&[cb, both], 0);
    track(&c, 2);
    coins.drain(..2);
    coins.extend([change_id, both_id]);
    (c, coins)
}

/// Blocks that only pay C, to move the tip.
fn quiet_blocks(c: &mut Chain, n: u32) {
    for _ in 0..n {
        let cb = c.coinbase(&[(1, C)]);
        c.block(&[cb], 0);
    }
}

/// The background seed keeps A's unspent outputs as of
/// `SH_UNSPENT_ANCHOR_DEPTH` blocks below the scripthash view: the join's
/// at that block. A later seed moves the set forward from its anchor and
/// reads only the blocks above it, giving the same set as a seed from
/// scratch. A script whose history is not complete is not seeded.
#[test]
fn the_seed_keeps_the_join_at_the_anchor_and_moves_it_forward() {
    let (mut c, coins) = busy_chain("sh-unspent-seed");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 2);
    assert!(c.q.sh_unspent.queue_seed(&sh));
    let lines = seed_queue(&c);
    let tip = c.q.tip_height().unwrap().0;
    let anchor = tip - SH_UNSPENT_ANCHOR_DEPTH;
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    let view = c.view_at(anchor);
    assert_eq!(set.anchor, (anchor, view.hash));
    assert!(!set.too_many);
    assert_eq!(set.coins, lifted_coins(&c, &sh, &view));
    assert!(lines[0].contains("from=0 "), "{lines:?}");

    // Spends of old coins and new pays above the anchor.
    let cb = c.coinbase(&[(2, C)]);
    let t = c.spend(&[(coins[0], 0), (coins[3], 0)], &[(11, A), (12, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(&mut c, 3);
    fill(&c);
    c.q.sh_unspent.queue_seed(&sh);
    let lines = seed_queue(&c);
    let tip = c.q.tip_height().unwrap().0;
    let moved = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    let view = c.view_at(tip - SH_UNSPENT_ANCHOR_DEPTH);
    assert_eq!(moved.anchor.0, tip - SH_UNSPENT_ANCHOR_DEPTH);
    assert_eq!(moved.coins, lifted_coins(&c, &sh, &view));
    assert!(
        !lines[0].contains("from=0 "),
        "moved from its anchor: {lines:?}"
    );
    let from_scratch = {
        c.q.drop_sh_unspent(&sh);
        c.q.sh_unspent.queue_seed(&sh);
        assert!(seed_queue(&c)[0].contains("from=0 "));
        c.q.sh_unspent_load(&sh).unwrap().expect("kept")
    };
    assert_eq!(moved, from_scratch);

    // Another script above the cap whose history is not filled yet.
    let (c2, _) = busy_chain("sh-unspent-seed-building");
    c2.q.set_sh_unspent(true, u64::MAX);
    let sh_c = script_hash(C);
    assert_eq!(c2.q.sh_spend.history_complete(&sh_c), Some(true));
    c2.q.sh_unspent.queue_seed(&script_hash(&[0x60]));
    assert!(
        seed_queue(&c2).is_empty(),
        "an untracked script is not seeded"
    );
}

/// A set that grows past `--utxos-limit` while it is folded is kept as a
/// marker without coins, as electrs refuses once its set exceeds the
/// limit at any point. A cancelled seed keeps nothing.
#[test]
fn the_seed_marks_too_many_and_keeps_nothing_when_cancelled() {
    let (mut c, _) = busy_chain("sh-unspent-too-many");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 7);
    c.q.sh_unspent.queue_seed(&sh);
    assert_eq!(
        c.q.sh_unspent_seed_next(Default::default(), &mut Free(true))
            .unwrap(),
        Some(sh)
    );
    assert_eq!(c.q.sh_unspent_load(&sh).unwrap(), None, "cancelled");
    let view = c.view_at(c.q.tip_height().unwrap().0 - SH_UNSPENT_ANCHOR_DEPTH);
    let n = lifted_coins(&c, &sh, &view).len() as u32;
    c.q.set_utxos_limit(n - 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("marker kept");
    assert!(set.too_many);
    assert!(set.coins.is_empty());
    // The fold counts the outputs unspent at each point of the history,
    // as electrs does: coins spent later count while they are unspent.
    c.q.set_utxos_limit(n + 8);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many, "a marker is seeded again from scratch");
    assert_eq!(set.coins, lifted_coins(&c, &sh, &view));
}

/// The seeded set is the join's for every script of the chain at the
/// anchor, the genesis coinbase's output to A left out.
#[test]
fn every_tracked_script_seeds_to_the_join() {
    let (mut c, _) = busy_chain("sh-unspent-every");
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    let anchor = c.q.tip_height().unwrap().0 - SH_UNSPENT_ANCHOR_DEPTH;
    let view = c.view_at(anchor);
    for s in [A, C] {
        let sh = script_hash(s);
        assert_eq!(c.q.sh_spend.history_complete(&sh), Some(true));
        c.q.sh_unspent.queue_seed(&sh);
        seed_queue(&c);
        let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
        assert_eq!(set.coins, lifted_coins(&c, &sh, &view));
    }
    let a = c.q.sh_unspent_load(&script_hash(A)).unwrap().unwrap();
    assert!(a.coins.iter().all(|u| u.height > 0), "genesis left out");
    let _ = Height(0);
}
