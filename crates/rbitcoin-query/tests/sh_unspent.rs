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
