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
/// least recently read ones. A client's read counts as use, the refresh of
/// a set, which loads and rewrites it, does not.
#[test]
fn kept_sets_stay_within_the_byte_cap_least_recently_read_first() {
    let (dir, q) = tiny_query_labeled("sh-unspent-bytes");
    let one = set(10, 4).encode().len() as u64;
    q.set_sh_unspent(true, 2 * one);
    let (a, b, c) = (key(1), key(2), key(3));
    q.keep_sh_unspent(&a, &set(10, 4)).unwrap();
    q.keep_sh_unspent(&b, &set(11, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    q.sh_unspent.touch(&a);
    assert_eq!(q.sh_unspent_load(&b).unwrap(), Some(set(11, 4)));
    q.keep_sh_unspent(&b, &set(12, 4)).unwrap();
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
}

/// A set whose file cannot be removed stays in the accounts: the set it
/// should make room for is not written, a start over the cap lists it, and
/// a damaged one is no answer but still counts.
#[test]
fn a_set_that_cannot_be_removed_still_counts() {
    let (dir, q) = tiny_query_labeled("sh-unspent-stuck");
    let one = set(10, 4).encode().len() as u64;
    q.set_sh_unspent(true, 2 * one);
    let (a, b, c) = (key(1), key(2), key(3));
    q.keep_sh_unspent(&a, &set(10, 4)).unwrap();
    q.keep_sh_unspent(&b, &set(10, 4)).unwrap();
    // A directory under the set's name is not removed as a file.
    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&a));
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    q.keep_sh_unspent(&c, &set(10, 4)).unwrap_err();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(q.sh_unspent_load(&c).unwrap(), None, "not written");
    q.drop_sh_unspent(&a);
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one), "still there");
    std::fs::remove_dir(&path).unwrap();
    q.keep_sh_unspent(&c, &set(10, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(on_disk(&dir).len(), 2);
}

/// A damaged file that cannot be removed when the directory is listed counts
/// against the byte cap: beside it there is no room for a second set.
#[test]
fn a_damaged_file_that_cannot_be_removed_counts_from_the_start() {
    let (dir, q) = tiny_query_labeled("sh-unspent-stuck-start");
    // A directory under a set's name is not removed as a file.
    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&key(1)));
    std::fs::create_dir_all(path.join("in-it")).unwrap();
    let stuck = std::fs::metadata(&path).unwrap().len();
    let one = set(10, 4).encode().len() as u64;
    q.set_sh_unspent(true, stuck + 2 * one - 1);
    assert_eq!(q.sh_unspent.usage(), (0, stuck));
    q.keep_sh_unspent(&key(2), &set(10, 4)).unwrap();
    q.keep_sh_unspent(&key(3), &set(10, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (1, stuck + one));
}

/// A set that does not fit beside bytes that cannot be removed is not
/// written, and the others stay. The kept set of the same script goes: it
/// would be found stale, and folded for nothing, again and again.
#[test]
fn a_set_that_cannot_fit_is_not_written_and_removes_no_other() {
    let (dir, q) = tiny_query_labeled("sh-unspent-no-room");
    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&key(1)));
    std::fs::create_dir_all(path.join("in-it")).unwrap();
    let stuck = std::fs::metadata(&path).unwrap().len();
    let small = set(10, 1).encode().len() as u64;
    q.set_sh_unspent(true, stuck + 2 * small);
    q.keep_sh_unspent(&key(2), &set(10, 1)).unwrap();
    q.keep_sh_unspent(&key(3), &set(10, 1)).unwrap();
    assert!(set(11, 40).encode().len() as u64 > 2 * small);
    q.keep_sh_unspent(&key(4), &set(11, 40)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, stuck + 2 * small));
    q.keep_sh_unspent(&key(3), &set(11, 40)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (1, stuck + small));
    assert_eq!(q.sh_unspent_load(&key(2)).unwrap(), Some(set(10, 1)));
    assert_eq!(q.sh_unspent_load(&key(3)).unwrap(), None);
}

/// A set with more coins than `--utxos-limit` loads as a too-many marker
/// at its anchor from its header alone; one whose header names more coins
/// than its length holds is dropped, as a file that does not decode, and
/// is no marker.
#[test]
fn a_set_above_the_limit_loads_as_a_marker_by_its_whole_header() {
    let (dir, q) = tiny_query_labeled("sh-unspent-head");
    q.set_sh_unspent(true, u64::MAX);
    let (a, b) = (key(1), key(2));
    q.keep_sh_unspent(&a, &set(10, 5)).unwrap();
    q.keep_sh_unspent(&b, &set(10, 5)).unwrap();
    q.set_utxos_limit(5);
    rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes();
    assert_eq!(q.sh_unspent_load(&a).unwrap(), Some(set(10, 5)));
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes(), 1);
    q.set_utxos_limit(4);
    let marker = ShUnspentSet {
        too_many: true,
        coins: Vec::new(),
        ..set(10, 0)
    };
    assert_eq!(q.sh_unspent_load(&a).unwrap(), Some(marker));
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes(), 0);
    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&b));
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(q.sh_unspent_load(&b).unwrap(), None);
    assert_eq!(on_disk(&dir), vec![hex(&a)]);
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
    q.sh_unspent.touch(&key(0));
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
use rbitcoin_query::sh_unspent::{
    set_sh_unspent_window, SH_UNSPENT_ANCHOR_DEPTH, SH_UNSPENT_REFRESH_LAG,
    SH_UNSPENT_TOO_MANY_RECHECK,
};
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
fn busy_blocks(label: &str) -> (Chain, Vec<[u8; 32]>) {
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
    coins.drain(..2);
    coins.extend([change_id, both_id]);
    (c, coins)
}

/// [`busy_blocks`] with A tracked and its history filled.
fn busy_chain(label: &str) -> (Chain, Vec<[u8; 32]>) {
    let (c, coins) = busy_blocks(label);
    track(&c, 2);
    (c, coins)
}

/// Blocks that only pay C, to move the tip.
fn quiet_blocks(c: &mut Chain, n: u32) {
    for _ in 0..n {
        let cb = c.coinbase(&[(1, C)]);
        c.block(&[cb], 0);
    }
}

/// The background seed keeps the set of A as of `SH_UNSPENT_ANCHOR_DEPTH`
/// blocks below the scripthash view, from the whole history: the join's at
/// that block. A later seed moves it forward from its own anchor, giving
/// the set a seed from scratch gives. A script whose history is not
/// complete is not seeded.
#[test]
fn the_seed_keeps_the_set_at_its_anchor_and_moves_it_forward() {
    let (mut c, coins) = busy_chain("sh-unspent-seed");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH);
    let seed = |c: &Chain| {
        assert!(c.q.sh_unspent.queue_seed(&sh));
        let lines = seed_queue(c);
        let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
        let view = c.view_at(c.q.tip_height().unwrap().0 - SH_UNSPENT_ANCHOR_DEPTH);
        assert_eq!(set.anchor, (view.height.0, view.hash));
        assert!(!set.too_many);
        assert_eq!(set.coins, lifted_coins(c, &sh, &view));
        (lines, set)
    };
    let (lines, _) = seed(&c);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(" from=0 "), "{lines:?}");

    // Spends of old coins and new pays above the anchor, then below it.
    let cb = c.coinbase(&[(2, C)]);
    let t = c.spend(&[(coins[0], 0), (coins[3], 0)], &[(11, A), (12, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    fill(&c);
    let (lines, moved) = seed(&c);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(!lines[0].contains(" from=0 "), "{lines:?}");
    c.q.drop_sh_unspent(&sh);
    let (lines, from_scratch) = seed(&c);
    assert!(lines[0].contains(" from=0 "), "{lines:?}");
    assert_eq!(moved, from_scratch);
    let (lines, again) = seed(&c);
    assert!(lines.is_empty(), "a set at its anchor folds nothing");
    assert_eq!(again, from_scratch);

    let (c2, _) = busy_chain("sh-unspent-seed-untracked");
    c2.q.set_sh_unspent(true, u64::MAX);
    c2.q.sh_unspent.queue_seed(&script_hash(&[0x60]));
    assert!(
        seed_queue(&c2).is_empty(),
        "an untracked script is not seeded"
    );
}

/// After a reorg that ends with a shorter chain the block the seed keeps
/// sets at lies below the set's anchor, which is still on the best chain:
/// the set stays, a seed folds nothing, and the reads from it are the
/// join's. A view below the anchor is left to the join, and no seed is
/// queued for it.
#[test]
fn a_seed_never_moves_a_set_back() {
    let (mut c, _) = busy_chain("sh-unspent-shorter");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 2);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    for _ in 1..SH_UNSPENT_ANCHOR_DEPTH {
        c.disconnect();
    }
    let view = tip_view(&c);
    assert_eq!(view.height.0, set.anchor.0 + 1);
    c.q.sh_unspent.queue_seed(&sh);
    rbitcoin_query::sh_unspent::take_sh_unspent_folds();
    assert!(seed_queue(&c).is_empty());
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_folds(), 0);
    assert_eq!(c.q.sh_unspent_load(&sh).unwrap(), Some(set.clone()));
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Ok(Some(lifted_list(&c, &sh, &view)))
    );
    let below = c.view_at(set.anchor.0 - 1);
    assert_eq!(kept_read(&c, &sh, &below, None), Ok(None));
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0);
}

/// A set with more than `--utxos-limit` unspent outputs at its anchor is
/// kept as a marker holding the limit and one of them. A set that held
/// more than the limit only at an earlier block is kept whole: the limit
/// judges the set at the anchor, not electrs' running peak. A cancelled
/// seed keeps nothing.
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
    let unspent = lifted_coins(&c, &sh, &view);
    assert_eq!(set.coins.len(), n as usize, "the limit and one");
    assert!(
        set.coins.iter().all(|u| unspent.contains(u)),
        "every one unspent at the anchor"
    );
    // The marker is seeded again once its anchor is
    // `SH_UNSPENT_TOO_MANY_RECHECK` blocks behind the seed's block.
    c.q.sh_unspent_queue_stale();
    seed_queue(&c);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "every set fresh");
    let behind = SH_UNSPENT_ANCHOR_DEPTH + SH_UNSPENT_TOO_MANY_RECHECK;
    let recheck = set.anchor.0 + behind;
    let tip = c.q.tip_height().unwrap().0;
    quiet_blocks(&mut c, recheck - 1 - tip);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "below the recheck");
    quiet_blocks(&mut c, 1);
    let markers = [A, B, C]
        .iter()
        .filter_map(|s| c.q.sh_unspent_load(&script_hash(s)).unwrap())
        .filter(|set| set.too_many && set.anchor.0 + behind <= recheck)
        .count();
    assert!(markers >= 1, "A's marker");
    assert_eq!(
        c.q.sh_unspent_queue_stale(),
        markers,
        "the markers at the recheck"
    );
    // The limit judges the set at the anchor: busy_chain's A held more
    // than its set at the anchor at earlier blocks, which do not count.
    c.q.set_utxos_limit(n);
    c.q.drop_sh_unspent(&sh);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many);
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
}

/// Readiness counts the tracked scripts with a set. With the queue
/// empty, every tracked script with a complete history and no set is
/// queued; once seeded, none is until an anchor falls more than
/// `SH_UNSPENT_REFRESH_LAG` blocks behind the seed's block.
#[test]
fn every_tracked_script_is_queued_until_seeded_and_again_when_stale() {
    let (mut c, _) = busy_chain("sh-unspent-stale");
    assert_eq!(c.q.sh_unspent_progress(), None, "off");
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    let tracked = c.q.sh_spend.tracked_len() as u64;
    assert!(tracked >= 2, "A and C are above the cap");
    let p = c.q.sh_unspent_progress().unwrap();
    assert_eq!((p.seeded, p.tracked, p.bytes), (0, tracked, 0));
    assert!(
        c.q.sh_unspent_wait(std::time::Duration::ZERO),
        "the wait queues"
    );
    assert_eq!(c.q.sh_unspent.seeds_pending() as u64, tracked);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "queued once");
    seed_queue(&c);
    let p = c.q.sh_unspent_progress().unwrap();
    assert_eq!((p.seeded, p.tracked), (tracked, tracked));
    assert_eq!(p.bytes, c.q.sh_unspent.usage().1);
    assert!(p.bytes > 0);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "fresh");
    assert!(
        !c.q.sh_unspent_wait(std::time::Duration::ZERO),
        "nothing to seed"
    );

    // A script without its set is not seeded, and is queued.
    c.q.drop_sh_unspent(&script_hash(A));
    assert_eq!(c.q.sh_unspent_progress().unwrap().seeded, tracked - 1);
    assert_eq!(c.q.sh_unspent_queue_stale(), 1, "A's set is missing");
    seed_queue(&c);
    assert_eq!(c.q.sh_unspent_progress().unwrap().seeded, tracked);
    quiet_blocks(&mut c, SH_UNSPENT_REFRESH_LAG);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "at the lag");
    quiet_blocks(&mut c, 1);
    assert_eq!(c.q.sh_unspent_queue_stale() as u64, tracked, "past the lag");
}

/// The read as Esplora makes it: the reader allowed, the page budget lifted
/// unless `budget` is given.
fn kept_read(
    c: &Chain,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    budget: Option<u64>,
) -> Result<Option<Vec<ScriptHashUtxo>>, String> {
    let _allow = rbitcoin_query::sh_spend_reader::allow_sh_spend_reader();
    let _budget = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_page_budget(
        budget.unwrap_or(u64::MAX),
    );
    c.q.sh_unspent_listunspent(sh, view)
        .map_err(|e| e.to_string())
}

/// The join's answer at `view` with the cap lifted, in listunspent order.
fn lifted_list(c: &Chain, sh: &[u8; 32], view: &rbitcoin_query::ChainView) -> Vec<ScriptHashUtxo> {
    let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
    c.q.scripthash_listunspent_in(sh, view).unwrap()
}

fn tip_view(c: &Chain) -> rbitcoin_query::ChainView {
    c.q.pin_sh_chain_view().unwrap().expect("sh view")
}

/// Run `f` as a job that holds the heavy turn.
fn with_turn<T>(c: &Chain, f: impl FnOnce() -> T) -> T {
    let permit = std::sync::Arc::clone(&c.q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    rbitcoin_query::scripthash::heavy_turn_job(Some(permit), f).0
}

/// The read equals the lifted join at the tip through every shape the set
/// meets, and never answers seeding while its block is on the best chain:
/// spends of coins below the anchor, pays and a pay spent in its own block
/// above it, blocks the spend index has not applied yet, and a reorg above
/// the anchor (no new seed). After a reorg deeper than the anchor it is 503
/// seeding without a fold, the script queued, then seeded again. A view
/// below the anchor is left to the join without a fold, with the heavy turn
/// or not: above the spend index's entry bound it is refused before the
/// lists are read.
#[test]
fn the_read_is_the_join_across_reorgs_and_unapplied_blocks() {
    let (mut c, coins) = busy_chain("sh-unspent-read");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    assert!(c.q.sh_unspent.queue_seed(&script_hash(C)));
    assert_eq!(kept_read(&c, &sh, &tip_view(&c), None), Err(SEEDING.into()));
    assert_eq!(c.q.sh_unspent.seeds_pending(), 2, "the read queued A");
    assert_eq!(
        c.q.sh_unspent_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(sh),
        "ahead of C"
    );
    seed_queue(&c);
    let check = |c: &Chain, what: &str| {
        let view = tip_view(c);
        assert_eq!(
            kept_read(c, &sh, &view, None),
            Ok(Some(lifted_list(c, &sh, &view))),
            "{what}"
        );
    };
    check(&c, "at the seed");

    // Above the anchor: an old coin spent, a pay, a pay spent in its own
    // block, two pays in one tx.
    let cb = c.coinbase(&[(4, A), (1, C)]);
    let cb_id = cb.tx.txid;
    let old = c.spend(&[(coins[1], 0)], &[(13, B)]);
    let pay = c.spend(&[(cb_id, 1)], &[(1, A)]);
    let same = c.spend(&[(pay.tx.txid, 0)], &[(1, C)]);
    c.block(&[cb, old, pay, same], 0);
    let cb = c.coinbase(&[(2, A), (3, A)]);
    c.block(&[cb], 0);
    check(&c, "two blocks above");

    // Blocks the spend index has not applied: read from the blocks.
    let cb = c.coinbase(&[(5, A)]);
    let cb_id = cb.tx.txid;
    c.block_unapplied(&[cb], 0);
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(cb_id, 0), (coins[2], 0)], &[(20, C)]);
    c.block_unapplied(&[cb, t], 0);
    check(&c, "unapplied blocks");
    c.q.apply_sh_pending().unwrap();

    // A reorg above the anchor: two blocks out, a replacement that spends
    // other coins.
    let anchor = c.q.sh_unspent_load(&sh).unwrap().unwrap().anchor;
    c.disconnect();
    c.disconnect();
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[3], 0)], &[(8, A)]);
    c.block(&[cb, t], 5);
    check(&c, "after a reorg above the anchor");
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0, "no seed for it");
    assert_eq!(c.q.sh_unspent_load(&sh).unwrap().unwrap().anchor, anchor);

    // A reorg deeper than the anchor takes the set's block out.
    let tip = c.q.tip_height().unwrap().0;
    for _ in anchor.0..=tip {
        c.disconnect();
    }
    let cb = c.coinbase(&[(7, A)]);
    c.block(&[cb], 12);
    quiet_blocks(&mut c, tip - anchor.0 + 1);
    let view = tip_view(&c);
    rbitcoin_query::sh_unspent::take_sh_unspent_folds();
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err(SEEDING.into()),
        "the seed keeps a set for the view"
    );
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, None)),
        Err(SEEDING.into()),
        "with the turn as well"
    );
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_folds(), 0);
    assert_eq!(c.q.sh_unspent.seeds_pending(), 1, "and queues the script");
    seed_queue(&c);
    check(&c, "seeded again after a reorg deeper than the anchor");

    // A view below the set's block: the seed keeps no set for it.
    let anchor = c.q.sh_unspent_load(&sh).unwrap().unwrap().anchor;
    let old = c.view_at(anchor.0 - 1);
    rbitcoin_query::sh_unspent::take_sh_unspent_folds();
    assert_eq!(kept_read(&c, &sh, &old, None), Ok(None));
    assert_eq!(with_turn(&c, || kept_read(&c, &sh, &old, None)), Ok(None));
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_folds(), 0);
    let _allow = rbitcoin_query::sh_spend_reader::allow_sh_spend_reader();
    {
        let _max = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_max_entries(1);
        let err = c.q.scripthash_listunspent_in(&sh, &old).unwrap_err();
        assert!(
            err.to_string().ends_with("page read budget exceeded"),
            "{err}"
        );
    }
    let _max = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_max_entries(u64::MAX);
    let _budget = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_page_budget(u64::MAX);
    assert_eq!(
        c.q.scripthash_listunspent_in(&sh, &old).unwrap(),
        lifted_list(&c, &sh, &old)
    );
}

/// Above the anchor the read stays within the page budget of a reader
/// page; a read that needs more holds the heavy turn and queues the
/// script, whose seed moves the anchor up so the read fits again. So does
/// a set of more than `--heavy-sh-creates` outputs. A set that grows past
/// `--utxos-limit` above the anchor is electrs' 400; a marker set is the
/// same 400 at once.
#[test]
fn the_read_keeps_the_budget_the_turn_and_the_limit() {
    let (mut c, _) = busy_chain("sh-unspent-budget");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    for v in 0..20 {
        let cb = c.coinbase(&[(v + 1, A)]);
        c.block(&[cb], 0);
    }
    let view = tip_view(&c);
    let want = Ok(Some(lifted_list(&c, &sh, &view)));
    // Past the page budget it is seeding, with the turn or not.
    let seeding = Err(SEEDING.into());
    assert_eq!(kept_read(&c, &sh, &view, Some(1)), seeding);
    assert_eq!(c.q.sh_unspent.seeds_pending(), 1);
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, Some(1))),
        seeding
    );
    seed_queue(&c);
    assert_eq!(kept_read(&c, &sh, &view, Some(1_000)), want);

    let n = lifted_list(&c, &sh, &view).len() as u32;
    c.q.set_heavy_sh_creates(n - 7);
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err("heavy turn busy".into()),
        "a set above --heavy-sh-creates"
    );
    assert_eq!(with_turn(&c, || kept_read(&c, &sh, &view, None)), want);
    c.q.set_heavy_sh_creates(rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);

    c.q.set_utxos_limit(n - 1);
    let too_many = |limit: u32| {
        format!("Too many unspent transaction outputs (>{limit}). Contact support to raise limits.")
    };
    assert_eq!(kept_read(&c, &sh, &view, None), Err(too_many(n - 1)));
    let kept = c.q.sh_unspent_load(&sh).unwrap().unwrap().coins.len() as u32;
    c.q.set_utxos_limit(kept - 1);
    c.q.drop_sh_unspent(&sh);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    assert!(c.q.sh_unspent_load(&sh).unwrap().unwrap().too_many);
    assert_eq!(
        kept_read(&c, &sh, &tip_view(&c), None),
        Err(too_many(kept - 1))
    );
}

/// The limit check from the kept totals reads nothing: beside their block
/// it leaves the answer to the kept set, without the heavy turn.
#[test]
fn the_limit_from_the_totals_needs_no_turn() {
    let (mut c, _) = busy_chain("sh-unspent-limit-totals");
    let sh = script_hash(A);
    quiet_blocks(&mut c, 2);
    c.q.set_sh_totals(true);
    c.q.sh_totals.queue_seed(&sh);
    c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
        .unwrap();
    c.q.set_utxos_limit(1);
    c.q.set_heavy_sh_creates(1);
    let tip = tip_view(&c);
    let check = |view| c.q.sh_utxos_limit_from_totals(&sh, view);
    assert!(matches!(
        check(&tip),
        Err(rbitcoin_query::QueryError::TooManyUtxos { limit: 1, .. })
    ));
    check(&c.view_at(tip.height.0 - 1)).unwrap();
}

/// A set kept under a higher `--utxos-limit` than the one in force is
/// over the limit at its anchor, but its header alone holds no coins that
/// prove the set over the limit at the view: the read is 503 seeding,
/// with the heavy turn or not, and queues the script, and the seed folds
/// a marker with the limit and one coin anew, neither decoding the set.
/// From that marker the read is too many without the turn while its coins
/// stay unspent. With the limit raised to the marker's count, the read
/// answers the set, from the marker and from the set the seed then keeps.
#[test]
fn a_set_above_the_limit_is_too_many_from_its_header() {
    let (mut c, _) = busy_chain("sh-unspent-head-limit");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let n = c.q.sh_unspent_load(&sh).unwrap().expect("kept").coins.len() as u32;
    let view = tip_view(&c);
    c.q.set_utxos_limit(n - 1);
    let too_many = Err(format!(
        "Too many unspent transaction outputs (>{}). Contact support to raise limits.",
        n - 1
    ));
    rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes();
    rbitcoin_query::sh_unspent::take_sh_unspent_folds();
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err(SEEDING.into()),
        "the whole history is the seed's"
    );
    assert_eq!(c.q.sh_unspent.seeds_pending(), 1, "and queues the script");
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, None)),
        Err(SEEDING.into())
    );
    assert_eq!(
        rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes(),
        0,
        "read"
    );
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_folds(), 0);
    seed_queue(&c);
    assert_eq!(
        rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes(),
        0,
        "seed"
    );
    let marker = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(marker.too_many);
    assert_eq!(marker.coins.len(), n as usize);
    assert_eq!(kept_read(&c, &sh, &view, None), too_many, "from the marker");
    // Under a limit of the marker's count the read goes on past its coins
    // and answers the set, before the seed folds the marker anew and after.
    c.q.set_utxos_limit(n);
    let want = Ok(Some(lifted_list(&c, &sh, &view)));
    assert_eq!(kept_read(&c, &sh, &view, None), want);
    assert!(c.q.sh_unspent_queue_stale() > 0);
    seed_queue(&c);
    assert!(!c.q.sh_unspent_load(&sh).unwrap().expect("kept").too_many);
    assert_eq!(kept_read(&c, &sh, &view, None), want);
    // At the marker's block its coins, the limit now, are not too many.
    let at_anchor = c.view_at(marker.anchor.0);
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &at_anchor, None)),
        Ok(Some(lifted_list(&c, &sh, &at_anchor)))
    );
}

/// While more than the limit of a marker's coins and the outputs paid since
/// are unspent, the read is too many. Once the script is at the limit the
/// read answers its set from the marker, without the turn and without a
/// seed. A read that passes the page budget on the way is 503 seeding, with
/// the turn or not, and queues the script, whose seed folds the marker anew
/// though it is fresh, once the seed's target is past the spends.
#[test]
fn a_marker_answers_once_its_coins_are_spent_below_the_limit() {
    let (mut c, coins) = busy_chain("sh-unspent-marker-spent");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    let n = lifted_list(&c, &sh, &tip_view(&c)).len();
    let limit = n - 2;
    c.q.set_utxos_limit(limit as u32);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let marker = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(marker.too_many);
    assert_eq!(marker.coins.len(), limit + 1);
    let too_many = Err(format!(
        "Too many unspent transaction outputs (>{limit}). Contact support to raise limits."
    ));

    // One of the marker's coins spent, one coin paid: the marker's other
    // coins and the new one are over the limit at the view.
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[0], 0)], &[(1, A)]);
    c.block(&[cb, t], 0);
    let view = tip_view(&c);
    assert_eq!(lifted_list(&c, &sh, &view).len(), limit + 2);
    assert_eq!(kept_read(&c, &sh, &view, None), too_many, "over the limit");
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0);

    // Two more spent: at the limit, though the set was over it before.
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[1], 0), (coins[2], 0)], &[(1, C)]);
    c.block(&[cb, t], 0);
    let view = tip_view(&c);
    let want = lifted_list(&c, &sh, &view);
    assert_eq!(want.len(), limit);
    assert_eq!(kept_read(&c, &sh, &view, None), Ok(Some(want.clone())));
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH);
    let view = tip_view(&c);
    assert_eq!(kept_read(&c, &sh, &view, Some(1)), Err(SEEDING.into()));
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, Some(1))),
        Err(SEEDING.into()),
        "the rest of the history is the seed's"
    );
    assert_eq!(c.q.sh_unspent.seeds_pending(), 1, "and queues the script");
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many, "the seed keeps the set");
    assert_eq!(kept_read(&c, &sh, &view, None), Ok(Some(want)));
}

/// A script that still holds more than the limit is too many also when the
/// coins of its marker no longer show it: the read goes on over the creates
/// after the marker's last coin.
#[test]
fn a_script_over_the_limit_is_too_many_past_its_markers_coins() {
    let (mut c, coins) = busy_chain("sh-unspent-marker-beyond");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    let n = lifted_list(&c, &sh, &tip_view(&c)).len();
    let limit = n - 3;
    c.q.set_utxos_limit(limit as u32);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let marker = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(marker.too_many);
    assert_eq!(
        marker.coins.len(),
        limit + 1,
        "two of its coins are left out"
    );
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[0], 0)], &[(1, C)]);
    c.block(&[cb, t], 0);
    let view = tip_view(&c);
    assert_eq!(lifted_list(&c, &sh, &view).len(), limit + 2);
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err(format!(
            "Too many unspent transaction outputs (>{limit}). Contact support to raise limits."
        ))
    );
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0, "the marker still serves");
}

/// The limit judges the set at the view, not a set in between: with the
/// limit below the most A held in busy_chain's history, the seed keeps A's
/// set. A transaction that spends coins of A and pays A more than it
/// spends is too many for that limit; at the set after the transaction,
/// both the read folding over it and a seed past it answer the set, though
/// the set with the payments added before the spends would be over the
/// limit.
#[test]
fn a_transaction_spends_before_it_pays_against_the_limit() {
    let (mut c, coins) = busy_chain("sh-unspent-spend-first");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    let view = tip_view(&c);
    let before = lifted_list(&c, &sh, &view).len();
    // The most A held at once in busy_chain's history is two more, after
    // its fourth transaction of block 7.
    let limit = before + 2;
    c.q.set_utxos_limit(before as u32);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let kept = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!kept.too_many);
    assert_eq!(kept.coins.len(), before);
    let cb = c.coinbase(&[(1, C)]);
    let outs: Vec<(i64, &[u8])> = (0..5).map(|_| (1, A)).collect();
    let swap = c.spend(&[(coins[0], 0), (coins[1], 0), (coins[2], 0)], &outs);
    c.block(&[cb, swap], 0);
    let view = tip_view(&c);
    let want = lifted_list(&c, &sh, &view);
    assert_eq!(want.len(), limit, "the set after the transaction");
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err(format!(
            "Too many unspent transaction outputs (>{before}). Contact support to raise limits."
        )),
        "over the limit at the view"
    );
    c.q.set_utxos_limit(limit as u32);
    assert_eq!(kept_read(&c, &sh, &view, None), Ok(Some(want)), "read");
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    c.q.drop_sh_unspent(&sh);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many, "seed");
    let anchor = c.view_at(set.anchor.0);
    assert_eq!(set.coins, lifted_coins(&c, &sh, &anchor));
}

/// A fold past `--utxos-limit` stops adding coins at the limit: a block
/// after the anchor that pays A many outputs is refused as too many while
/// the fold holds at most the limit and one coin, not the block's outputs.
#[test]
fn a_fold_past_the_limit_holds_at_most_the_limit_and_one() {
    let (mut c, _) = busy_chain("sh-unspent-fold-limit");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let kept = c.q.sh_unspent_load(&sh).unwrap().expect("kept").coins.len();
    let outs: Vec<(i64, &[u8])> = (0..40).map(|_| (1, A)).collect();
    let cb = c.coinbase(&outs);
    c.block(&[cb], 0);
    let limit = kept + 2;
    c.q.set_utxos_limit(limit as u32);
    rbitcoin_query::sh_unspent::take_sh_unspent_fold_most_coins();
    assert_eq!(
        kept_read(&c, &sh, &tip_view(&c), None),
        Err(format!(
            "Too many unspent transaction outputs (>{limit}). Contact support to raise limits."
        ))
    );
    let most = rbitcoin_query::sh_unspent::take_sh_unspent_fold_most_coins();
    assert!(most > kept, "the fold ran: {most}");
    assert!(most <= limit + 1, "{most} coins held, limit {limit}");
}

/// The kept set answers only where it applies: `--sh-unspent` off, a
/// thread without the reader (Electrum), a script at or below the cap all
/// leave the read to the join. A script whose history is not complete is
/// refused as building.
#[test]
fn the_read_answers_only_where_it_applies() {
    let (mut c, _) = busy_chain("sh-unspent-applies");
    let sh = script_hash(A);
    quiet_blocks(&mut c, 6);
    let view = tip_view(&c);
    assert_eq!(kept_read(&c, &sh, &view, None), Ok(None), "off");
    c.q.set_sh_unspent(true, u64::MAX);
    assert_eq!(
        c.q.sh_unspent_listunspent(&sh, &view).unwrap(),
        None,
        "no reader"
    );
    assert_eq!(
        kept_read(&c, &script_hash(B), &view, None),
        Ok(None),
        "below the cap"
    );
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    assert!(kept_read(&c, &sh, &view, None).unwrap().is_some());
    // Such a read counts as use: the set outlives one kept after it.
    c.q.sh_unspent.set_max_keys(2);
    c.q.keep_sh_unspent(&key(9), &set(1, 1)).unwrap();
    assert!(kept_read(&c, &sh, &view, None).unwrap().is_some());
    c.q.keep_sh_unspent(&key(10), &set(1, 1)).unwrap();
    assert!(c.q.sh_unspent_load(&sh).unwrap().is_some());
    assert!(c.q.sh_unspent_load(&key(9)).unwrap().is_none());

    // Tracked by the scan, its history not filled yet.
    let (c2, _) = busy_blocks("sh-unspent-applies-building");
    crate::sh_totals::scan(&c2, 2);
    c2.q.set_sh_unspent(true, u64::MAX);
    assert_eq!(c2.q.sh_spend.history_complete(&sh), Some(false));
    assert_eq!(
        kept_read(&c2, &sh, &tip_view(&c2), None),
        Err("scripthash spend index: building".into())
    );
}

const SEEDING: &str = "scripthash totals not yet kept, seeding";

/// A busy chain with A's set seeded, then replaced by a marker without
/// coins at its anchor, the shape a set file kept with the
/// too-many flag and no coins has.
fn coinless_marker(label: &str) -> Chain {
    let (mut c, _) = busy_chain(label);
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many);
    let marker = ShUnspentSet {
        anchor: set.anchor,
        too_many: true,
        coins: Vec::new(),
    };
    c.q.keep_sh_unspent(&sh, &marker).unwrap();
    c
}

/// A marker without coins proves nothing at the view: a read of it is
/// 503 seeding without folding anything, holding the heavy turn or not,
/// and queues the script ahead of the scripts already queued. Once the
/// seed has folded it, the read answers the join's coins.
#[test]
fn a_coinless_marker_is_seeding_queued_first_and_never_folded_by_a_read() {
    use rbitcoin_query::sh_unspent::take_sh_unspent_folds;
    let c = coinless_marker("sh-unspent-coinless-read");
    let sh = script_hash(A);
    let other = script_hash(C);
    assert!(c.q.sh_unspent.queue_seed(&other));
    let view = tip_view(&c);
    take_sh_unspent_folds();
    assert_eq!(kept_read(&c, &sh, &view, None), Err(SEEDING.into()));
    assert_eq!(take_sh_unspent_folds(), 0, "the read folds nothing");
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, None)),
        Err(SEEDING.into()),
        "the turn changes nothing"
    );
    assert_eq!(take_sh_unspent_folds(), 0);
    assert_eq!(c.q.sh_unspent.seeds_pending(), 2);
    assert_eq!(
        c.q.sh_unspent_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(sh),
        "the read's script is seeded first"
    );
    assert!(take_sh_unspent_folds() > 0, "the seed folds");
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many);
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Ok(Some(lifted_list(&c, &sh, &view)))
    );
}

/// A read of a set over `--heavy-sh-creates` waits for the heavy turn
/// before it reads the set's file.
#[test]
fn a_heavy_set_is_not_read_without_the_turn() {
    use rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes;
    let (mut c, _) = busy_chain("sh-unspent-heavy-load");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let view = tip_view(&c);
    c.q.set_heavy_sh_creates(1);
    take_sh_unspent_set_decodes();
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err("heavy turn busy".into())
    );
    assert_eq!(take_sh_unspent_set_decodes(), 0, "the file is not read");
    let whole = lifted_list(&c, &sh, &view);
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, None)),
        Ok(Some(whole))
    );
    assert_eq!(take_sh_unspent_set_decodes(), 1);
}

/// [`rbitcoin_query::sh_spend_backfill::ShSpendPacer`] that stops the seed
/// at its second pace, after its first list read, until the test lets it
/// go on.
struct Gate {
    calls: u32,
    at: std::sync::Arc<std::sync::Barrier>,
}

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for Gate {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        self.calls += 1;
        if self.calls == 2 {
            self.at.wait();
            self.at.wait();
        }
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

/// A second read of a coinless marker while the seed is folding the script
/// is 503 seeding as well, without a fold and without queueing it again;
/// after the seed the read answers.
#[test]
fn a_read_while_the_seed_folds_the_script_is_seeding_too() {
    use rbitcoin_query::sh_unspent::take_sh_unspent_folds;
    let c = coinless_marker("sh-unspent-coinless-concurrent");
    let sh = script_hash(A);
    let view = tip_view(&c);
    assert_eq!(kept_read(&c, &sh, &view, None), Err(SEEDING.into()));
    let at = std::sync::Arc::new(std::sync::Barrier::new(2));
    std::thread::scope(|s| {
        let gate = Gate {
            calls: 0,
            at: std::sync::Arc::clone(&at),
        };
        let q = &c.q;
        let seed = s.spawn(move || {
            let mut gate = gate;
            q.sh_unspent_seed_next(Default::default(), &mut gate)
                .unwrap()
        });
        at.wait();
        take_sh_unspent_folds();
        let second = kept_read(&c, &sh, &view, None);
        let folds = take_sh_unspent_folds();
        let pending = c.q.sh_unspent.seeds_pending();
        // The seed goes on before anything is checked: a failed check would
        // wait for it forever.
        at.wait();
        assert_eq!(seed.join().unwrap(), Some(sh));
        assert_eq!(second, Err(SEEDING.into()));
        assert_eq!(folds, 0, "the second read folds nothing");
        assert_eq!(pending, 1, "the one being seeded");
    });
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0);
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Ok(Some(lifted_list(&c, &sh, &view)))
    );
}

/// After a start, the background seed queues a script whose set is a
/// marker that cannot answer (no coins, or other than the limit and one)
/// without a read asking for it, and folds it to the join's coins.
#[test]
fn the_seed_refolds_a_coinless_marker_after_start_without_a_read() {
    let c = coinless_marker("sh-unspent-coinless-start");
    let sh = script_hash(A);
    // Every other script's set is kept.
    for s in [B, C] {
        c.q.sh_unspent.queue_seed(&script_hash(s));
    }
    seed_queue(&c);
    c.q.set_sh_unspent(false, u64::MAX);
    c.q.set_sh_unspent(true, u64::MAX);
    assert!(
        c.q.sh_unspent_wait(std::time::Duration::ZERO),
        "the wait queues the marker"
    );
    assert_eq!(c.q.sh_unspent.seeds_pending(), 1);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(!set.too_many);
    assert_eq!(set.coins, lifted_coins(&c, &sh, &c.view_at(set.anchor.0)));
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "then fresh");

    // A marker of fewer coins than the limit and one, as one kept under a
    // lower limit holds, is folded anew as well.
    let lower = ShUnspentSet {
        too_many: true,
        ..set.clone()
    };
    assert!(!lower.coins.is_empty());
    c.q.keep_sh_unspent(&sh, &lower).unwrap();
    c.q.set_sh_unspent(false, u64::MAX);
    c.q.set_sh_unspent(true, u64::MAX);
    assert_eq!(
        c.q.sh_unspent_queue_stale(),
        1,
        "a marker under a lower limit"
    );
    seed_queue(&c);
    assert_eq!(c.q.sh_unspent_load(&sh).unwrap(), Some(set));
}

/// A marker is seeded again once its anchor is
/// `SH_UNSPENT_TOO_MANY_RECHECK` blocks behind the seed's block: right
/// after the seed it is not stale.
#[test]
fn a_marker_is_seeded_again_at_the_recheck() {
    let (mut c, _) = busy_chain("sh-unspent-marker-recheck");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    let view = tip_view(&c);
    let n = lifted_coins(&c, &sh, &view).len() as u32;
    c.q.set_utxos_limit(n - 1);
    c.q.sh_unspent_queue_stale();
    seed_queue(&c);
    let kept_at = c.q.tip_height().unwrap().0;
    let set = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert!(set.too_many);
    assert_eq!(set.coins.len(), n as usize);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "the marker is fresh");
    c.q.sh_unspent.queue_seed(&sh);
    assert!(seed_queue(&c).is_empty(), "a fresh marker is kept as it is");
    c.q.set_sh_unspent(false, u64::MAX);
    c.q.set_sh_unspent(true, u64::MAX);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "fresh after a start");
    quiet_blocks(&mut c, SH_UNSPENT_TOO_MANY_RECHECK - 1);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "below the recheck");
    quiet_blocks(&mut c, 1);
    assert_eq!(
        c.q.tip_height().unwrap().0,
        kept_at + SH_UNSPENT_TOO_MANY_RECHECK
    );
    assert!(c.q.sh_unspent_queue_stale() >= 1, "at the recheck");
}

/// The seed leaves out a tracked script electrs does not index: the wait
/// queues it once, the seed folds none of its lists and keeps no set for
/// it, removing one a store still holds, and it is not queued again.
/// Readiness then counts the other scripts only.
#[test]
fn the_seed_leaves_out_a_script_electrs_skips() {
    use crate::sh_totals::skipped_tracked;
    let (mut c, _genesis, a, r) = skipped_tracked("sh-unspent-skip");
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + SH_UNSPENT_REFRESH_LAG + 1);
    c.q.keep_sh_unspent(&r, &set(1, 2)).unwrap();
    assert!(c.q.sh_unspent_load(&r).unwrap().is_some(), "a stale set");
    let tracked = c.q.sh_spend.tracked_len() as u64;
    assert_eq!(tracked, 3, "A, R and C are above the cap");
    assert!(c.q.sh_unspent_wait(std::time::Duration::ZERO));
    let lines = seed_queue(&c);
    let r_hex = hex(&r);
    assert!(
        lines.iter().all(|l| !l.contains(&r_hex)),
        "R not folded: {lines:?}"
    );
    assert!(lines.iter().any(|l| l.contains(&hex(&a))), "A folded");
    assert_eq!(c.q.sh_unspent_load(&r).unwrap(), None, "no set");
    assert!(c.q.sh_unspent_load(&a).unwrap().is_some());
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "R is not queued again");
    // C crossed the cap in the quiet blocks; its history is not filled.
    let p = c.q.sh_unspent_progress().unwrap();
    assert_eq!((p.seeded, p.tracked), (1, tracked - 1), "A of A and C");
}

/// A seed keeps no set from create lists a rebuild wiped, at whichever of
/// its reads that happens. A has more creates than one window reads, so a
/// wipe between two reads of one fold leaves a list that looks complete.
#[test]
fn a_seed_across_a_rebuild_keeps_nothing() {
    use crate::sh_totals::rebuild::{refill, wipe, ActAt};
    // More than a page of the create list, and several windows of the fold.
    const CREATES: usize = 4_200;
    let _window = set_sh_unspent_window(1_400);
    let mut c = Chain::new("sh-unspent-rebuild");
    let g = c.coinbase(&[(50, B)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    let mut txs = vec![c.coinbase(&[(CREATES as i64, C)])];
    for left in (0..CREATES as i64).rev() {
        let parent = txs[txs.len() - 1].tx.txid;
        txs.push(c.spend(&[(parent, 0)], &[(left, C), (1, A)]));
    }
    c.block(&txs, 0);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH);
    c.q.set_max_sh_creates(CREATES as u32 - 1);
    c.q.set_utxos_limit(2 * CREATES as u32);
    c.q.set_sh_unspent(true, 1 << 30);
    track(&c, CREATES as u32 - 1);
    let sh = script_hash(A);
    let mut whole = 0;
    for at in 1.. {
        c.q.drop_sh_unspent(&sh);
        c.q.sh_unspent.queue_seed(&sh);
        let mut pacer = ActAt {
            q: &c.q,
            at,
            act: &wipe,
        };
        let got = c.q.sh_unspent_seed_next(Default::default(), &mut pacer);
        let wiped = pacer.at == 0 || pacer.at > at;
        if let Some(kept) = c.q.sh_unspent_load(&sh).unwrap() {
            assert_eq!(kept.coins.len(), CREATES, "wiped at {at}: {got:?}");
            whole += 1;
        }
        if !wiped {
            break;
        }
        refill(&c.q);
    }
    assert!(whole >= 1, "a seed without a wipe keeps the set");
}

/// A seed whose blocks left the best chain and came back while its fold
/// read ends as stale, though its view reads as live again. Before the fold
/// it reads the lists afresh and keeps what they hold.
#[test]
fn a_seed_across_blocks_that_left_and_came_back_is_stale() {
    use crate::sh_totals::rebuild::{blink, ActAt};
    let mut c = Chain::new("sh-unspent-blink");
    let g = c.coinbase(&[(50, B)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    for v in 1..=3 {
        let cb = c.coinbase(&[(v, A)]);
        c.block(&[cb], 0);
    }
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH);
    c.q.set_sh_unspent(true, 1 << 30);
    track(&c, 2);
    let sh = script_hash(A);
    let mut stale = Vec::new();
    for at in 1.. {
        c.q.drop_sh_unspent(&sh);
        c.q.sh_unspent.queue_seed(&sh);
        let mut pacer = ActAt {
            q: &c.q,
            at,
            act: &|q| blink(q, SH_UNSPENT_ANCHOR_DEPTH + 1),
        };
        let got = c.q.sh_unspent_seed_next(Default::default(), &mut pacer);
        let ran = pacer.at == 0 || pacer.at > at;
        match got {
            Ok(seeded) => {
                assert_eq!(seeded, Some(sh));
                let view = tip_view(&c);
                let kept = kept_read(&c, &sh, &view, None).unwrap();
                assert_eq!(kept, Some(lifted_list(&c, &sh, &view)), "{at}");
                stale.push(false);
            }
            Err(rbitcoin_store::error::StoreError::Stale(_)) => stale.push(true),
            Err(e) => panic!("{at}: {e}"),
        }
        if !ran {
            break;
        }
    }
    let folds = stale.windows(2).filter(|w| !w[0] && w[1]).count();
    assert_eq!(folds, 1, "{stale:?}");
}

/// With room for fewer sets than there are tracked scripts, the background
/// seeds until the room is full and rests: a set evicted by another is
/// seeded again when a read asks for it.
#[test]
fn a_full_set_directory_is_not_seeded_in_circles() {
    let (mut c, _) = busy_chain("sh-unspent-full");
    quiet_blocks(&mut c, 3);
    c.q.set_sh_unspent(true, 1 << 30);
    c.q.sh_unspent.set_max_keys(1);
    assert!(c.q.sh_spend.snapshot().unwrap().keys.len() > 1);
    seed_until_rest(&c);
    assert_eq!(c.q.sh_unspent.usage().0, 1);
    let evicted = script_hash(C);
    let kept = |sh| c.q.sh_unspent_load(sh).unwrap().is_some();
    let (evicted, other) = if kept(&evicted) {
        (script_hash(A), evicted)
    } else {
        (evicted, script_hash(A))
    };
    assert!(c.q.sh_unspent.queue_seed_first(&evicted));
    seed_queue(&c);
    assert!(kept(&evicted) && !kept(&other));
    assert_eq!(c.q.sh_unspent_queue_stale(), 0);
}

/// Seed what is stale until nothing is; the seeds must come to rest.
fn seed_until_rest(c: &Chain) {
    let mut rounds = 0;
    while c.q.sh_unspent_queue_stale() > 0 {
        rounds += 1;
        assert!(rounds < 10, "the seeds evict each other");
        seed_queue(c);
    }
}

/// The background seeds a script without a set only while a set of the
/// largest size fits beside the kept ones: with room for one it keeps the
/// first it seeded, and the other script waits for a read, whose seed takes
/// the room.
#[test]
fn a_background_seed_of_a_new_script_evicts_no_set() {
    use rbitcoin_query::sh_unspent::sh_unspent_largest_set;
    let (mut c, _) = busy_chain("sh-unspent-one-fits");
    quiet_blocks(&mut c, 6);
    c.q.set_utxos_limit(3);
    let largest = sh_unspent_largest_set(3);
    c.q.set_sh_unspent(true, 2 * largest - 1);
    assert_eq!(c.q.sh_unspent_queue_stale(), 1, "room for one");
    seed_queue(&c);
    assert_eq!(c.q.sh_unspent.usage(), (1, largest), "a marker");
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "no room for another");
    let kept = |s| c.q.sh_unspent_load(&script_hash(s)).unwrap().is_some();
    let (first, other) = if kept(A) { (A, C) } else { (C, A) };
    let view = tip_view(&c);
    assert_eq!(
        kept_read(&c, &script_hash(other), &view, None),
        Err(SEEDING.into())
    );
    seed_queue(&c);
    assert!(kept(other) && !kept(first));
    assert_eq!(c.q.sh_unspent_queue_stale(), 0);
}

/// Cancelled after `left` more waits.
struct CancelledAfter {
    left: u32,
    waits: u32,
}

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for CancelledAfter {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        self.waits += 1;
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        self.waits > self.left
    }
}

/// The fold checks its budget, and the seed its pacer, after every decode
/// wave of the creates, not only after a list read: a read within one list
/// read of 600 creates stops at the budget, a cancelled seed stops as
/// early, and a read past the limit decodes nothing more.
#[test]
fn the_fold_stops_between_decode_waves() {
    let (mut c, _) = busy_chain("sh-unspent-waves");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 6);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let kept = c.q.sh_unspent_load(&sh).unwrap().expect("kept").coins.len();
    let outs: Vec<(i64, &[u8])> = (0..600).map(|_| (2, C)).collect();
    let cb = c.coinbase(&outs);
    let from = cb.tx.txid;
    let mut txs = vec![cb];
    txs.extend((0..600).map(|v| c.spend(&[(from, v)], &[(1, A)])));
    c.block(&txs, 0);
    let view = tip_view(&c);
    let pages = |f: &mut dyn FnMut()| {
        let r0 = rbitcoin_store::read_count::now();
        f();
        rbitcoin_store::read_count::now().since(r0).pages
    };
    c.q.set_utxos_limit(1_000);
    let full = pages(&mut || {
        let all = kept_read(&c, &sh, &view, None).unwrap().expect("kept");
        assert_eq!(all, lifted_list(&c, &sh, &view));
    });
    let stopped = pages(&mut || {
        assert_eq!(
            kept_read(&c, &sh, &view, Some(full / 20)),
            Err(SEEDING.into())
        );
    });
    assert!(stopped < full / 5, "budget: {stopped} of {full} pages");
    c.q.set_utxos_limit(kept as u32 + 2);
    let over = pages(&mut || {
        let err = kept_read(&c, &sh, &view, None).unwrap_err();
        assert!(err.starts_with("Too many"), "{err}");
    });
    assert!(over < full / 5, "past the limit: {over} of {full} pages");

    c.q.set_utxos_limit(1_000);
    c.q.drop_sh_unspent(&sh);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH);
    c.q.sh_unspent.queue_seed(&sh);
    let seeded = pages(&mut || {
        let mut pacer = CancelledAfter { left: 4, waits: 0 };
        c.q.sh_unspent_seed_next(Default::default(), &mut pacer)
            .unwrap();
    });
    assert_eq!(c.q.sh_unspent_load(&sh).unwrap(), None);
    assert!(seeded < full / 5, "cancelled: {seeded} of {full} pages");
}

/// The fold reads the spend slots of the creates, which a confirm write
/// fills only after it published the block: a seed and a read at that
/// block keep and answer nothing until the slots are written.
#[test]
fn a_fold_waits_for_the_spend_slots_of_its_block() {
    let (mut c, _coins) = busy_chain("sh-unspent-slots");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let cb = c.coinbase(&[(6, A)]);
    let same = c.spend(&[(cb.tx.txid, 0)], &[(1, C)]);
    let annotate = c.block_unannotated(&[cb, same]);
    let view = tip_view(&c);
    let err = kept_read(&c, &sh, &view, None).unwrap_err();
    assert!(err.contains("spend slots"), "{err}");
    annotate(&c.q);
    assert_eq!(
        kept_read(&c, &sh, &view, None).unwrap(),
        Some(lifted_list(&c, &sh, &view))
    );
}

/// A marker due for its recheck is moved forward from its own coins: the
/// spends above its block and the creates from its last coin's on, not the
/// history from the first create. The marker then is what a seed from
/// scratch keeps, and so is the set once enough coins are spent.
#[test]
fn a_marker_moves_forward_from_its_last_coin() {
    let (mut c, coins) = busy_chain("sh-unspent-marker-forward");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 1);
    let n = lifted_list(&c, &sh, &tip_view(&c)).len();
    c.q.set_utxos_limit(n as u32 - 2);
    let kept = |c: &Chain| c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    let seed = |c: &Chain| {
        c.q.sh_unspent.queue_seed(&sh);
        let lines = seed_queue(c);
        let forward = kept(c);
        c.q.drop_sh_unspent(&sh);
        c.q.sh_unspent.queue_seed(&sh);
        seed_queue(c);
        assert_eq!(forward, kept(c), "as from scratch");
        (lines, forward)
    };
    let (_, first) = seed(&c);
    let last = first.coins.last().unwrap().create_tx_fk.0;
    assert!(first.too_many && last > 1);

    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[0], 0)], &[(1, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(
        &mut c,
        SH_UNSPENT_ANCHOR_DEPTH + SH_UNSPENT_TOO_MANY_RECHECK,
    );
    let (lines, next) = seed(&c);
    assert!(next.too_many);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(&format!(" from={last} ")), "{lines:?}");

    // Down to the limit: a whole set, still from the marker.
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[1], 0)], &[(1, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(
        &mut c,
        SH_UNSPENT_ANCHOR_DEPTH + SH_UNSPENT_TOO_MANY_RECHECK,
    );
    let (lines, whole) = seed(&c);
    assert!(!whole.too_many);
    assert!(!lines[0].contains(" from=0 "), "{lines:?}");
    assert_eq!(whole.coins, lifted_coins(&c, &sh, &tip_view(&c)));
}

/// A pacer that takes blocks off the tip at its second reading of the
/// clock: after the first list read.
struct ReorgOnce<'a> {
    q: &'a Query,
    blocks: u32,
    calls: u32,
}

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for ReorgOnce<'_> {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        self.calls += 1;
        if self.calls < 2 {
            return std::time::Duration::ZERO;
        }
        for _ in 0..std::mem::take(&mut self.blocks) {
            self.q.disconnect_tip().unwrap();
        }
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// A reorg above the block a fold is for does not end the seed: the set
/// is kept. One that takes that block out does.
#[test]
fn a_reorg_above_the_anchor_does_not_end_a_seed() {
    for (blocks, kept) in [(1, true), (SH_UNSPENT_ANCHOR_DEPTH + 1, false)] {
        let (mut c, _) = busy_chain("sh-unspent-seed-reorg");
        let sh = script_hash(A);
        c.q.set_sh_unspent(true, u64::MAX);
        quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH + 10);
        c.q.sh_unspent.queue_seed(&sh);
        let mut pacer = ReorgOnce {
            q: &c.q,
            blocks,
            calls: 0,
        };
        let r = c.q.sh_unspent_seed_next(Default::default(), &mut pacer);
        assert_eq!(pacer.blocks, 0, "the reorg came during the seed");
        assert_eq!(r.is_ok(), kept, "{blocks} blocks: {r:?}");
        let set = c.q.sh_unspent_load(&sh).unwrap();
        assert_eq!(set.is_some(), kept);
        if let Some(set) = set {
            let view = c.view_at(set.anchor.0);
            assert_eq!(set.coins, lifted_coins(&c, &sh, &view));
        }
    }
}

/// A read at an `asof` view of a script that went on since reads none of the
/// later creates: it costs what it cost before them.
#[test]
fn a_read_at_an_old_view_ends_at_the_view() {
    let (mut c, _) = busy_chain("sh-unspent-asof-end");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 8);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let view = tip_view(&c);
    let cost = |c: &Chain| {
        let r0 = rbitcoin_store::read_count::now();
        let got = kept_read(c, &sh, &view, None);
        let pages = rbitcoin_store::read_count::now().since(r0).pages;
        assert_eq!(got, Ok(Some(lifted_list(c, &sh, &view))));
        pages
    };
    let before = cost(&c);
    // More than a page of the create list and than a window: a fold that
    // does not end at the view reads another one.
    const LATER: i64 = 4_200;
    let _window = set_sh_unspent_window(1_400);
    let mut txs = vec![c.coinbase(&[(LATER, C)])];
    for left in (0..LATER).rev() {
        let parent = txs[txs.len() - 1].tx.txid;
        txs.push(c.spend(&[(parent, 0)], &[(left, C), (1, A)]));
    }
    c.block(&txs, 0);
    let after = cost(&c);
    assert!(after <= before + 2, "{after} pages, {before} before");
}

/// A set no more than [`SH_UNSPENT_ANCHOR_DEPTH`] blocks below the view is as
/// new as a seed makes it. A read of it past the page budget takes the heavy
/// turn and answers, and queues no seed, as one would keep the set as it is.
/// One block further down the seed has a block to add: seeding, one seed,
/// then the answer.
#[test]
fn a_read_past_the_page_budget_from_a_fresh_set_answers_with_the_heavy_turn() {
    let (mut c, _) = busy_chain("sh-unspent-fold-budget");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    for _ in 0..SH_UNSPENT_ANCHOR_DEPTH {
        let cb = c.coinbase(&[(2, A), (3, A)]);
        c.block(&[cb], 0);
    }
    assert!(c.q.sh_unspent.queue_seed(&sh));
    seed_queue(&c);
    let view = tip_view(&c);
    let anchor = c.q.sh_unspent_load(&sh).unwrap().expect("kept").anchor.0;
    assert_eq!(view.height.0 - anchor, SH_UNSPENT_ANCHOR_DEPTH);
    let want = Ok(Some(lifted_list(&c, &sh, &view)));
    assert_eq!(
        kept_read(&c, &sh, &view, Some(1)),
        Err("heavy turn busy".into())
    );
    assert_eq!(with_turn(&c, || kept_read(&c, &sh, &view, Some(1))), want);
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0, "no seed queued");

    let cb = c.coinbase(&[(4, A)]);
    c.block(&[cb], 0);
    let view = tip_view(&c);
    assert_eq!(
        with_turn(&c, || kept_read(&c, &sh, &view, Some(1))),
        Err(SEEDING.into())
    );
    assert_eq!(c.q.sh_unspent.seeds_pending(), 1);
    seed_queue(&c);
    let want = Ok(Some(lifted_list(&c, &sh, &view)));
    assert_eq!(with_turn(&c, || kept_read(&c, &sh, &view, Some(1))), want);
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0);
}

/// A block that pays A in three transactions.
fn three_pays(c: &mut Chain) -> Vec<rbitcoin_query::TxApply> {
    let cb = c.coinbase(&[(1, A), (2, C), (3, C)]);
    let id = cb.tx.txid;
    let (a, b) = (
        c.spend(&[(id, 1)], &[(2, A)]),
        c.spend(&[(id, 2)], &[(3, A)]),
    );
    vec![cb, a, b]
}

/// A block is stored again under blocks that kept their rows, so its fks are
/// new and above theirs. The read is the join's whether the set was kept
/// before that, holding coins by the old fks, or after it, from the block
/// itself or from the one above it, also once the coins of either are spent.
/// The block above spends a coin of it, whose old row its input names.
/// The totals are the join's too.
#[test]
fn the_read_is_the_join_over_a_block_stored_again() {
    for kept_before in [true, false] {
        for depth in [SH_UNSPENT_ANCHOR_DEPTH, SH_UNSPENT_ANCHOR_DEPTH - 1] {
            let (mut c, _) = busy_chain("sh-unspent-again");
            let sh = script_hash(A);
            c.q.set_sh_totals(true);
            c.q.set_sh_unspent(true, u64::MAX);
            let lower = three_pays(&mut c);
            c.block(&lower, 0);
            let low = c.q.tip_height().unwrap().0;
            let mut upper = three_pays(&mut c);
            upper.push(c.spend(&[(lower[2].tx.txid, 0)], &[(3, C)]));
            c.block(&upper, 0);
            quiet_blocks(&mut c, depth - 1);
            let seed = |c: &Chain| {
                c.q.sh_unspent.queue_seed(&sh);
                seed_queue(c);
            };
            let at = format!("kept_before={kept_before} depth={depth}");
            if kept_before {
                seed(&c);
            }
            c.store_again(low, &lower);
            if !kept_before {
                seed(&c);
            }
            let same = |c: &Chain, step: &str| {
                let view = tip_view(c);
                let mut kept = kept_read(c, &sh, &view, None);
                if kept == Err(SEEDING.into()) {
                    seed(c);
                    kept = kept_read(c, &sh, &view, None);
                }
                assert_eq!(kept, Ok(Some(lifted_list(c, &sh, &view))), "{at}: {step}");
            };
            same(&c, "stored again");
            let cb = c.coinbase(&[(1, C)]);
            let ins = [(lower[1].tx.txid, 0), (upper[1].tx.txid, 0)];
            let t = c.spend(&ins, &[(4, A)]);
            c.block(&[cb, t], 0);
            same(&c, "a coin of each spent");
            quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH);
            seed(&c);
            same(&c, "seeded forward");
        }
    }
}

/// The oldest coins of a too-many marker are the ones with the lowest fks.
/// After its block was stored again under another, that one's creates are
/// below the marker's last coin and are read all the same.
#[test]
fn a_marker_of_a_block_stored_again_reads_the_block_above_it() {
    let (mut c, coins) = busy_chain("sh-unspent-again-marker");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    let lower = three_pays(&mut c);
    c.block(&lower, 0);
    let low = c.q.tip_height().unwrap().0;
    let upper = three_pays(&mut c);
    c.block(&upper, 0);
    quiet_blocks(&mut c, SH_UNSPENT_ANCHOR_DEPTH - 1);
    c.store_again(low, &lower);
    // Over the limit by one at the marker's block.
    let held = lifted_list(&c, &sh, &c.view_at(low)).len();
    c.q.set_utxos_limit(held as u32 - 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let marker = c.q.sh_unspent_load(&sh).unwrap().expect("kept");
    assert_eq!((marker.too_many, marker.anchor.0), (true, low));
    let ins: Vec<_> = coins.iter().map(|id| (*id, 0)).collect();
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&ins, &[(1, C)]);
    c.block(&[cb, t], 0);
    let view = tip_view(&c);
    let want = lifted_list(&c, &sh, &view);
    assert!(want.len() < held);
    assert_eq!(kept_read(&c, &sh, &view, None), Ok(Some(want)));
}
