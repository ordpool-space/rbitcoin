//! Kept unspent sets of scripts above `--max-sh-creates` (`--sh-unspent`):
//! the file format and the directory's caps.

use rbitcoin_primitives::Fk;
use rbitcoin_query::scripthash::ScriptHashUtxo;
use rbitcoin_query::sh_unspent::{
    ShUnspentDepth, ShUnspentSet, SH_UNSPENT_DIR, SH_UNSPENT_MAX_KEYS,
};

const S: ShUnspentDepth = ShUnspentDepth::Shallow;
const D: ShUnspentDepth = ShUnspentDepth::Deep;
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
    q.keep_sh_unspent(&a, S, &set(10, 4)).unwrap();
    q.keep_sh_unspent(&b, S, &set(11, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(q.sh_unspent_load(&a, S).unwrap(), Some(set(10, 4)));
    q.keep_sh_unspent(&c, S, &set(12, 4)).unwrap();
    assert_eq!(on_disk(&dir), {
        let mut v = vec![hex(&a), hex(&c)];
        v.sort();
        v
    });
    assert_eq!(
        q.sh_unspent_load(&b, S).unwrap(),
        None,
        "b was read least recently"
    );
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));

    // Rewriting a kept script replaces its own bytes, nothing else goes.
    q.keep_sh_unspent(&c, S, &set(13, 4)).unwrap();
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(q.sh_unspent_load(&c, S).unwrap(), Some(set(13, 4)));

    // Larger than the whole cap: not kept, the old file goes too.
    assert!(!q.sh_unspent.unkeepable(&c));
    q.keep_sh_unspent(&c, S, &set(14, 400)).unwrap();
    assert!(q.sh_unspent.unkeepable(&c));
    assert_eq!(q.sh_unspent_load(&c, S).unwrap(), None);
    assert_eq!(on_disk(&dir), vec![hex(&a)]);
    assert_eq!(q.sh_unspent.usage(), (1, one));
    q.keep_sh_unspent(&c, S, &set(15, 4)).unwrap();
    assert!(
        !q.sh_unspent.unkeepable(&c),
        "a set that fits again is kept"
    );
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
    q.keep_sh_unspent(&a, S, &set(10, 5)).unwrap();
    q.keep_sh_unspent(&b, S, &set(10, 5)).unwrap();
    q.set_utxos_limit(5);
    rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes();
    assert_eq!(q.sh_unspent_load(&a, S).unwrap(), Some(set(10, 5)));
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes(), 1);
    q.set_utxos_limit(4);
    let marker = ShUnspentSet {
        too_many: true,
        coins: Vec::new(),
        ..set(10, 0)
    };
    assert_eq!(q.sh_unspent_load(&a, S).unwrap(), Some(marker));
    assert_eq!(rbitcoin_query::sh_unspent::take_sh_unspent_set_decodes(), 0);
    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&b));
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(q.sh_unspent_load(&b, S).unwrap(), None);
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
        q.keep_sh_unspent(&key(i), S, &set(1, 0)).unwrap();
    }
    assert!(q.sh_unspent_load(&key(0), S).unwrap().is_some());
    q.keep_sh_unspent(&key(n), S, &set(1, 0)).unwrap();
    assert_eq!(q.sh_unspent.usage().0, 3);
    assert_eq!(on_disk(&dir).len(), 3);
    assert!(
        q.sh_unspent_load(&key(0), S).unwrap().is_some(),
        "read last"
    );
    assert_eq!(
        q.sh_unspent_load(&key(1), S).unwrap(),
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
        q.keep_sh_unspent(&key(i), S, &set(i, 4)).unwrap();
    }
    let one = set(1, 4).encode().len() as u64;
    std::fs::write(dir.path().join(SH_UNSPENT_DIR).join("not-a-key"), b"x").unwrap();
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_sh_unspent(true, 2 * one);
    assert_eq!(q.sh_unspent.usage(), (2, 2 * one));
    assert_eq!(on_disk(&dir), vec![hex(&key(1)), hex(&key(2))]);
    assert_eq!(q.sh_unspent_load(&key(2), S).unwrap(), Some(set(2, 4)));

    let path = dir.path().join(SH_UNSPENT_DIR).join(hex(&key(1)));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[50] ^= 0x01;
    std::fs::write(&path, bytes).unwrap();
    assert_eq!(q.sh_unspent_load(&key(1), S).unwrap(), None);
    assert_eq!(on_disk(&dir), vec![hex(&key(2))]);
    assert_eq!(q.sh_unspent.usage(), (1, one));
}

use crate::sh_totals::{fill, track, Chain, Free};
use rbitcoin_query::sh_unspent::{
    SH_UNSPENT_ANCHOR_DEPTH, SH_UNSPENT_DEEP_ANCHOR_DEPTH, SH_UNSPENT_REFRESH_LAG,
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

/// The line the seed logged for the set at `depth`.
fn line_of<'a>(lines: &'a [String], depth: &str) -> &'a str {
    lines
        .iter()
        .find(|l| l.contains(&format!(" depth={depth} ")))
        .unwrap_or_else(|| panic!("no {depth} line in {lines:?}"))
}

/// The background seed keeps both sets of A: the deep one as of
/// `SH_UNSPENT_DEEP_ANCHOR_DEPTH` blocks below the scripthash view, from
/// the whole history, and the shallow one as of `SH_UNSPENT_ANCHOR_DEPTH`
/// blocks below it, moved forward from the deep one; each is the join's at
/// its block. A later seed moves each set forward from its own anchor,
/// giving the sets a seed from scratch gives. A script whose history is
/// not complete is not seeded.
#[test]
fn the_seed_keeps_both_sets_at_their_anchors_and_moves_them_forward() {
    let (mut c, coins) = busy_chain("sh-unspent-seed");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH);
    assert!(c.q.sh_unspent.queue_seed(&sh));
    let lines = seed_queue(&c);
    assert!(line_of(&lines, "deep").contains(" from=0 "), "{lines:?}");
    assert!(
        !line_of(&lines, "shallow").contains(" from=0 "),
        "{lines:?}"
    );
    let tip = c.q.tip_height().unwrap().0;
    for (depth, blocks) in [
        (S, SH_UNSPENT_ANCHOR_DEPTH),
        (D, SH_UNSPENT_DEEP_ANCHOR_DEPTH),
    ] {
        let set = c.q.sh_unspent_load(&sh, depth).unwrap().expect("kept");
        let view = c.view_at(tip - blocks);
        assert_eq!(set.anchor, (tip - blocks, view.hash), "{depth:?}");
        assert!(!set.too_many);
        assert_eq!(set.coins, lifted_coins(&c, &sh, &view), "{depth:?}");
    }

    // Spends of old coins and new pays above both anchors.
    let cb = c.coinbase(&[(2, C)]);
    let t = c.spend(&[(coins[0], 0), (coins[3], 0)], &[(11, A), (12, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(&mut c, 3);
    fill(&c);
    c.q.sh_unspent.queue_seed(&sh);
    let lines = seed_queue(&c);
    assert!(!line_of(&lines, "deep").contains(" from=0 "), "{lines:?}");
    assert!(
        !line_of(&lines, "shallow").contains(" from=0 "),
        "{lines:?}"
    );
    let tip = c.q.tip_height().unwrap().0;
    let moved: Vec<_> = [S, D]
        .map(|d| c.q.sh_unspent_load(&sh, d).unwrap().expect("kept"))
        .into();
    for (set, blocks) in moved
        .iter()
        .zip([SH_UNSPENT_ANCHOR_DEPTH, SH_UNSPENT_DEEP_ANCHOR_DEPTH])
    {
        let view = c.view_at(tip - blocks);
        assert_eq!(set.anchor.0, tip - blocks);
        assert_eq!(set.coins, lifted_coins(&c, &sh, &view));
    }
    c.q.drop_sh_unspent(&sh);
    c.q.sh_unspent.queue_seed(&sh);
    assert!(line_of(&seed_queue(&c), "deep").contains(" from=0 "));
    let from_scratch: Vec<_> = [S, D]
        .map(|d| c.q.sh_unspent_load(&sh, d).unwrap().expect("kept"))
        .into();
    assert_eq!(moved, from_scratch);
    c.q.sh_unspent.queue_seed(&sh);
    assert!(
        seed_queue(&c).is_empty(),
        "sets at their anchors fold nothing"
    );
    let again: Vec<_> = [S, D]
        .map(|d| c.q.sh_unspent_load(&sh, d).unwrap().expect("kept"))
        .into();
    assert_eq!(again, from_scratch);

    let (c2, _) = busy_chain("sh-unspent-seed-untracked");
    c2.q.set_sh_unspent(true, u64::MAX);
    c2.q.sh_unspent.queue_seed(&script_hash(&[0x60]));
    assert!(
        seed_queue(&c2).is_empty(),
        "an untracked script is not seeded"
    );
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
    for d in [S, D] {
        assert_eq!(c.q.sh_unspent_load(&sh, d).unwrap(), None, "cancelled");
    }
    let view = c.view_at(c.q.tip_height().unwrap().0 - SH_UNSPENT_ANCHOR_DEPTH);
    let n = lifted_coins(&c, &sh, &view).len() as u32;
    c.q.set_utxos_limit(n - 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("marker kept");
    assert!(set.too_many);
    let unspent = lifted_coins(&c, &sh, &view);
    assert_eq!(set.coins.len(), n as usize, "the limit and one");
    assert!(
        set.coins.iter().all(|u| unspent.contains(u)),
        "every one unspent at the anchor"
    );
    // The marker is seeded again once its anchor is
    // `SH_UNSPENT_TOO_MANY_RECHECK` blocks behind its depth.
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
        .filter_map(|s| c.q.sh_unspent_load(&script_hash(s), S).unwrap())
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
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
        let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
        assert_eq!(set.coins, lifted_coins(&c, &sh, &view));
    }
    let a = c.q.sh_unspent_load(&script_hash(A), S).unwrap().unwrap();
    assert!(a.coins.iter().all(|u| u.height > 0), "genesis left out");
}

/// Readiness counts the tracked scripts with both sets. With the queue
/// empty, every tracked script with a complete history and no set is
/// queued; once seeded, none is until an anchor falls more than
/// `SH_UNSPENT_REFRESH_LAG` blocks behind its depth.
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

    // A script with one set only is not seeded, and is queued.
    let sh = script_hash(A);
    let shallow = c.q.sh_unspent_load(&sh, S).unwrap().unwrap();
    c.q.drop_sh_unspent(&sh);
    c.q.keep_sh_unspent(&sh, S, &shallow).unwrap();
    assert_eq!(c.q.sh_unspent_progress().unwrap().seeded, tracked - 1);
    assert_eq!(c.q.sh_unspent_queue_stale(), 1, "the deep set is missing");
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

/// The read equals the lifted join at the tip through every shape the sets
/// meet, and never answers seeding once a set is kept: spends of coins
/// below the anchor, pays and a pay spent in its own block above it,
/// blocks the spend index has not applied yet, a reorg above the shallow
/// anchor (no new seed), a view below the shallow anchor and a reorg below
/// it (from the deep set), and a reorg below the deep anchor (503
/// seeding without a fold, the script queued, then seeded again). A view
/// below both sets the seed keeps is left to the join without a fold, with
/// the heavy turn or not: above the spend index's entry bound it is refused
/// before the lists are read.
#[test]
fn the_read_is_the_join_across_reorgs_and_unapplied_blocks() {
    let (mut c, coins) = busy_chain("sh-unspent-read");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH);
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

    // A reorg above the shallow anchor: two blocks out, a replacement
    // that spends other coins.
    let shallow = c.q.sh_unspent_load(&sh, S).unwrap().unwrap().anchor;
    c.disconnect();
    c.disconnect();
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[3], 0)], &[(8, A)]);
    c.block(&[cb, t], 5);
    check(&c, "after a reorg above the shallow anchor");
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0, "no seed for it");
    assert_eq!(
        c.q.sh_unspent_load(&sh, S).unwrap().unwrap().anchor,
        shallow
    );

    // A view below the shallow anchor starts from the deep set.
    let below = c.view_at(shallow.0 - 1);
    assert_eq!(
        kept_read(&c, &sh, &below, None),
        Ok(Some(lifted_list(&c, &sh, &below)))
    );

    // A reorg below the shallow anchor: its block leaves the chain, the
    // deep set's stays.
    let tip = c.q.tip_height().unwrap().0;
    for _ in shallow.0..=tip {
        c.disconnect();
    }
    let cb = c.coinbase(&[(6, A)]);
    c.block(&[cb], 11);
    quiet_blocks(&mut c, tip - shallow.0 + 1);
    check(&c, "after a reorg below the shallow anchor");
    assert_eq!(c.q.sh_unspent.seeds_pending(), 0, "the deep set is near");
    seed_queue(&c);

    // A reorg below the deep anchor: neither set's block stays.
    let deep = c.q.sh_unspent_load(&sh, D).unwrap().unwrap().anchor;
    let tip = c.q.tip_height().unwrap().0;
    for _ in deep.0..=tip {
        c.disconnect();
    }
    let cb = c.coinbase(&[(7, A)]);
    c.block(&[cb], 12);
    quiet_blocks(&mut c, tip - deep.0 + 1);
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
    check(&c, "seeded again after a reorg below the deep anchor");

    // A view below the deep set's block: the seed keeps no set for it.
    let deep = c.q.sh_unspent_load(&sh, D).unwrap().unwrap().anchor;
    let old = c.view_at(deep.0 - 1);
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
    let kept = c.q.sh_unspent_load(&sh, S).unwrap().unwrap().coins.len() as u32;
    c.q.set_utxos_limit(kept - 1);
    c.q.drop_sh_unspent(&sh);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    assert!(c.q.sh_unspent_load(&sh, S).unwrap().unwrap().too_many);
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
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH + 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let n =
        c.q.sh_unspent_load(&sh, S)
            .unwrap()
            .expect("kept")
            .coins
            .len() as u32;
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
    let marker = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
    assert!(!c.q.sh_unspent_load(&sh, S).unwrap().expect("kept").too_many);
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
    let marker = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
    let marker = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
    let kept = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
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
    let kept =
        c.q.sh_unspent_load(&sh, S)
            .unwrap()
            .expect("kept")
            .coins
            .len();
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
/// refused as building; one whose set alone is above the byte cap is
/// refused with the page budget's text.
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

    c.q.set_sh_unspent(false, u64::MAX);
    c.q.set_sh_unspent(true, 64);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    assert!(c.q.sh_unspent.unkeepable(&sh));
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Err("scripthash spend index: page read budget exceeded".into())
    );

    let (c2, _) = busy_chain("sh-unspent-applies-building");
    c2.q.set_sh_spend_index(false).unwrap();
    c2.q.set_sh_spend_index(true).unwrap();
    c2.q.set_sh_unspent(true, u64::MAX);
    let view = tip_view(&c2);
    if c2.q.sh_spend.history_complete(&sh) != Some(true) {
        assert_eq!(
            kept_read(&c2, &sh, &view, None),
            Err("scripthash spend index: building".into())
        );
    }
}

const SEEDING: &str = "scripthash totals not yet kept, seeding";

/// A busy chain with A's both sets seeded, then each replaced by a marker
/// without coins at its anchor, the shape a set file kept with the
/// too-many flag and no coins has.
fn coinless_markers(label: &str) -> Chain {
    let (mut c, _) = busy_chain(label);
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH + 1);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    for d in [S, D] {
        let set = c.q.sh_unspent_load(&sh, d).unwrap().expect("kept");
        assert!(!set.too_many);
        let marker = ShUnspentSet {
            anchor: set.anchor,
            too_many: true,
            coins: Vec::new(),
        };
        c.q.keep_sh_unspent(&sh, d, &marker).unwrap();
    }
    c
}

/// A marker without coins proves nothing at the view: a read of it is
/// 503 seeding without folding anything, holding the heavy turn or not,
/// and queues the script ahead of the scripts already queued. Once the
/// seed has folded it, the read answers the join's coins.
#[test]
fn a_coinless_marker_is_seeding_queued_first_and_never_folded_by_a_read() {
    use rbitcoin_query::sh_unspent::take_sh_unspent_folds;
    let c = coinless_markers("sh-unspent-coinless-read");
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
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
    assert!(!set.too_many);
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Ok(Some(lifted_list(&c, &sh, &view)))
    );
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
    let c = coinless_markers("sh-unspent-coinless-concurrent");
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
        assert_eq!(kept_read(&c, &sh, &view, None), Err(SEEDING.into()));
        assert_eq!(take_sh_unspent_folds(), 0, "the second read folds nothing");
        assert_eq!(c.q.sh_unspent.seeds_pending(), 1, "the one being seeded");
        at.wait();
        assert_eq!(seed.join().unwrap(), Some(sh));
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
    let c = coinless_markers("sh-unspent-coinless-start");
    let sh = script_hash(A);
    // The deep set answers; only the shallow one is a marker.
    c.q.drop_sh_unspent(&sh);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let shallow = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
    let marker = ShUnspentSet {
        anchor: shallow.anchor,
        too_many: true,
        coins: Vec::new(),
    };
    c.q.keep_sh_unspent(&sh, S, &marker).unwrap();
    // Every other script's sets are kept.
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
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
    assert!(!set.too_many);
    assert_eq!(set.anchor, shallow.anchor);
    assert_eq!(set.coins, shallow.coins);
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "then fresh");

    // A marker of fewer coins than the limit and one, as one kept under a
    // lower limit holds, is folded anew as well.
    let lower = ShUnspentSet {
        anchor: shallow.anchor,
        too_many: true,
        coins: shallow.coins.clone(),
    };
    assert!(!lower.coins.is_empty());
    c.q.keep_sh_unspent(&sh, S, &lower).unwrap();
    c.q.set_sh_unspent(false, u64::MAX);
    c.q.set_sh_unspent(true, u64::MAX);
    assert_eq!(
        c.q.sh_unspent_queue_stale(),
        1,
        "a marker under a lower limit"
    );
    seed_queue(&c);
    let set = c.q.sh_unspent_load(&sh, S).unwrap().expect("kept");
    assert!(!set.too_many);
    assert_eq!(set.coins, shallow.coins);
}

/// A marker is seeded again once its anchor is
/// `SH_UNSPENT_TOO_MANY_RECHECK` blocks behind its depth, the deep one as
/// the shallow one: right after the seed neither is stale.
#[test]
fn a_marker_is_seeded_again_at_the_recheck_at_either_depth() {
    let (mut c, _) = busy_chain("sh-unspent-marker-recheck");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH + 1);
    let view = tip_view(&c);
    let n = lifted_coins(&c, &sh, &view).len() as u32;
    c.q.set_utxos_limit(n - 1);
    c.q.sh_unspent_queue_stale();
    seed_queue(&c);
    let kept_at = c.q.tip_height().unwrap().0;
    for d in [S, D] {
        let set = c.q.sh_unspent_load(&sh, d).unwrap().expect("kept");
        assert!(set.too_many, "{d:?}");
        assert_eq!(set.coins.len(), n as usize, "{d:?}");
    }
    assert_eq!(c.q.sh_unspent_queue_stale(), 0, "both markers fresh");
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
/// queues it once, the seed folds none of its lists and keeps no set or
/// row checkpoints for it, removing those a store still holds, and it is
/// not queued again. Readiness then counts the other scripts only.
#[test]
fn the_seed_leaves_out_a_script_electrs_skips() {
    use crate::sh_totals::skipped_tracked;
    let (mut c, _genesis, a, r) = skipped_tracked("sh-unspent-skip");
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH);
    c.q.keep_sh_unspent(&r, S, &set(1, 2)).unwrap();
    assert!(c.q.sh_unspent_load(&r, S).unwrap().is_some(), "a stale set");
    let cp = rbitcoin_query::sh_rows::ShRowsCheckpoint {
        height: 1,
        rows_below: 0,
        prev_hash: [0; 32],
        pages: std::array::from_fn(|_| None),
    };
    c.q.set_sh_rows_checkpoints(&r, vec![cp]).unwrap();
    assert!(c.q.sh_rows_checkpoints(&r).is_some(), "stale checkpoints");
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
    for depth in [S, D] {
        assert_eq!(c.q.sh_unspent_load(&r, depth).unwrap(), None, "no set");
        assert!(c.q.sh_unspent_load(&a, depth).unwrap().is_some());
    }
    assert!(c.q.sh_rows_checkpoints(&r).is_none(), "no row checkpoints");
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
    const CREATES: usize = 2 * 4096;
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
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH);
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
        for depth in [S, D] {
            if let Some(kept) = c.q.sh_unspent_load(&sh, depth).unwrap() {
                assert_eq!(kept.coins.len(), CREATES, "wiped at {at}: {got:?}");
                whole += 1;
            }
        }
        if !wiped {
            break;
        }
        refill(&c.q);
    }
    assert!(whole >= 2, "a seed without a wipe keeps both");
}

/// A seed whose blocks left the best chain and came back while one of its
/// two folds read ends as stale, though its view reads as live again. Before
/// and between the folds it reads the lists afresh and keeps what they hold.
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
    assert_eq!(folds, 2, "{stale:?}");
}

/// With room for fewer sets than there are tracked scripts, the background
/// seeds until the room is full and rests: a set evicted by another is
/// seeded again when a read asks for it.
#[test]
fn a_full_set_directory_is_not_seeded_in_circles() {
    let (mut c, _) = busy_chain("sh-unspent-full");
    quiet_blocks(&mut c, 3);
    c.q.set_sh_unspent(true, 1 << 30);
    c.q.sh_unspent.set_max_keys(2);
    assert!(c.q.sh_spend.snapshot().unwrap().keys.len() > 1);
    let mut rounds = 0;
    while c.q.sh_unspent_queue_stale() > 0 {
        rounds += 1;
        assert!(rounds < 10, "the seeds evict each other");
        seed_queue(&c);
    }
    assert_eq!(c.q.sh_unspent.usage().0, 2);
    let evicted = script_hash(C);
    let kept = |sh| c.q.sh_unspent_load(sh, S).unwrap().is_some();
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

/// With room for three sets, a read's seed of a second script evicts one
/// of the two of the first: the first is not seeded again in the background
/// for it, which would evict a set of the second.
#[test]
fn a_script_with_one_set_evicted_is_not_seeded_in_circles() {
    let (mut c, _) = busy_chain("sh-unspent-odd");
    quiet_blocks(&mut c, 3);
    c.q.set_sh_unspent(true, 1 << 30);
    c.q.sh_unspent.set_max_keys(3);
    assert!(c.q.sh_spend.snapshot().unwrap().keys.len() > 1);
    seed_until_rest(&c);
    for sh in [script_hash(A), script_hash(C)] {
        c.q.sh_unspent.queue_seed_first(&sh);
    }
    seed_queue(&c);
    assert_eq!(c.q.sh_unspent.usage().0, 3, "one of the two lost a set");
    seed_until_rest(&c);
    assert_eq!(c.q.sh_unspent.usage().0, 3);
}

/// A script whose two sets fit the byte cap only one at a time keeps one
/// and is not seeded in circles for the other.
#[test]
fn a_script_whose_sets_do_not_fit_together_is_not_seeded_in_circles() {
    let (mut c, _) = busy_chain("sh-unspent-one-fits");
    quiet_blocks(&mut c, 3);
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, 1 << 30);
    c.q.sh_unspent.queue_seed(&sh);
    seed_queue(&c);
    let one = [S, D].map(|d| {
        c.q.sh_unspent_load(&sh, d)
            .unwrap()
            .expect("kept")
            .encode()
            .len() as u64
    });
    c.q.set_sh_unspent(false, 0);
    c.q.set_sh_unspent(true, one[0] + one[1] - 1);
    seed_until_rest(&c);
    assert!(c.q.sh_unspent.usage().1 < one[0] + one[1]);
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
/// history from the first create. Both markers then are what a seed from
/// scratch keeps, and so is the set once enough coins are spent.
#[test]
fn a_marker_moves_forward_from_its_last_coin() {
    let (mut c, coins) = busy_chain("sh-unspent-marker-forward");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH + 1);
    let n = lifted_list(&c, &sh, &tip_view(&c)).len();
    c.q.set_utxos_limit(n as u32 - 2);
    let sets = |c: &Chain| [S, D].map(|d| c.q.sh_unspent_load(&sh, d).unwrap().expect("kept"));
    let seed_both = |c: &Chain| {
        c.q.sh_unspent.queue_seed(&sh);
        let lines = seed_queue(c);
        let forward = sets(c);
        c.q.drop_sh_unspent(&sh);
        c.q.sh_unspent.queue_seed(&sh);
        seed_queue(c);
        assert_eq!(forward, sets(c), "as from scratch");
        (lines, forward)
    };
    let (_, first) = seed_both(&c);
    let last = first[1].coins.last().unwrap().create_tx_fk.0;
    assert!(first.iter().all(|s| s.too_many) && last > 1);

    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[0], 0)], &[(1, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(
        &mut c,
        SH_UNSPENT_DEEP_ANCHOR_DEPTH + SH_UNSPENT_TOO_MANY_RECHECK,
    );
    let (lines, next) = seed_both(&c);
    assert!(next.iter().all(|s| s.too_many));
    assert_eq!(lines.len(), 2, "{lines:?}");
    for l in &lines {
        assert!(l.contains(&format!(" from={last} ")), "{l}");
    }

    // Down to the limit: a whole set, still from the marker.
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coins[1], 0)], &[(1, C)]);
    c.block(&[cb, t], 0);
    quiet_blocks(
        &mut c,
        SH_UNSPENT_DEEP_ANCHOR_DEPTH + SH_UNSPENT_TOO_MANY_RECHECK,
    );
    let (lines, whole) = seed_both(&c);
    assert!(whole.iter().all(|s| !s.too_many));
    assert!(lines.iter().all(|l| !l.contains(" from=0 ")), "{lines:?}");
    assert_eq!(whole[0].coins, lifted_coins(&c, &sh, &tip_view(&c)));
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

/// A reorg above the block a fold is for does not end the seed: both sets
/// and the row checkpoints are kept. One that takes that block out does.
#[test]
fn a_reorg_above_the_anchor_does_not_end_a_seed() {
    for (blocks, kept) in [(1, true), (SH_UNSPENT_ANCHOR_DEPTH + 1, false)] {
        let (mut c, _) = busy_chain("sh-unspent-seed-reorg");
        let sh = script_hash(A);
        c.q.set_sh_unspent(true, u64::MAX);
        quiet_blocks(&mut c, SH_UNSPENT_DEEP_ANCHOR_DEPTH + 10);
        c.q.sh_unspent.queue_seed(&sh);
        let mut pacer = ReorgOnce {
            q: &c.q,
            blocks,
            calls: 0,
        };
        let r = c.q.sh_unspent_seed_next(Default::default(), &mut pacer);
        assert_eq!(pacer.blocks, 0, "the reorg came during the seed");
        assert_eq!(r.is_ok(), kept, "{blocks} blocks: {r:?}");
        assert_eq!(c.q.sh_rows_checkpoints(&sh).is_some(), kept);
        // The sets were not begun when the reorg came: they pin their own
        // block after it.
        for d in [S, D] {
            let set = c.q.sh_unspent_load(&sh, d).unwrap().expect("kept");
            let view = c.view_at(set.anchor.0);
            assert_eq!(set.coins, lifted_coins(&c, &sh, &view), "{d:?}");
        }
    }
}

/// Row checkpoints that cannot be written keep neither set from being
/// seeded. The seed reports the error, and the script stays due until its
/// checkpoints are kept.
#[test]
fn an_error_of_the_row_checkpoints_leaves_the_sets() {
    let (mut c, _) = busy_chain("sh-unspent-rows-error");
    let sh = script_hash(A);
    c.q.set_sh_unspent(true, u64::MAX);
    quiet_blocks(&mut c, 7);
    let dir =
        c.q.store()
            .path()
            .join(rbitcoin_query::sh_rows::SH_ROWS_DIR);
    std::fs::write(&dir, b"in the way").unwrap();
    c.q.sh_unspent.queue_seed(&sh);
    let r =
        c.q.sh_unspent_seed_next(Default::default(), &mut Free(false));
    assert!(
        matches!(r, Err(rbitcoin_query::QueryError::Io { .. })),
        "{r:?}"
    );
    let view = tip_view(&c);
    assert_eq!(
        kept_read(&c, &sh, &view, None),
        Ok(Some(lifted_list(&c, &sh, &view)))
    );
    std::fs::remove_file(&dir).unwrap();
    assert!(c.q.sh_unspent_queue_stale() >= 1);
    seed_queue(&c);
    assert!(c.q.sh_rows_checkpoints(&sh).is_some());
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
    // Several windows of the fold.
    const LATER: i64 = 2 * 4096;
    let mut txs = vec![c.coinbase(&[(LATER, C)])];
    for left in (0..LATER).rev() {
        let parent = txs[txs.len() - 1].tx.txid;
        txs.push(c.spend(&[(parent, 0)], &[(left, C), (1, A)]));
    }
    c.block(&txs, 0);
    let after = cost(&c);
    assert!(after <= before + 5, "{after} pages, {before} before");
}
