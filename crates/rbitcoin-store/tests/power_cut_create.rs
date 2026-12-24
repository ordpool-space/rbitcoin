//! A power cut early in a new datadir (issue 2354): tables created without a
//! sync, under a `meta` that was synced. Each test builds the state the cut
//! leaves, then opens again.

use rbitcoin_store::file::FILE_HEADER_LEN;
use rbitcoin_store::scripthash::{ScriptHashTable, ShFiles};
use rbitcoin_store::spend_durable::SpendDurable;
use rbitcoin_store::spender_table::{SpenderTable, SPENT_OVF_NAME};
use rbitcoin_store::store::Store;
use rbitcoin_store::testutil::TempDir;
use rbitcoin_store::StoreError;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

fn tmp() -> TempDir {
    TempDir::labeled("power-cut-create").unwrap()
}

/// Put a table's header length back to `len`, as a cut before the length
/// write reached disk leaves it.
fn set_header_len(path: &Path, len: u64) {
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(8)).unwrap();
    f.write_all(&len.to_le_bytes()).unwrap();
}

/// Zero a file at its length: one extent that was never written.
fn zero_file(path: &Path) {
    let len = std::fs::metadata(path).unwrap().len();
    std::fs::write(path, vec![0u8; len as usize]).unwrap();
}

fn bare_shard_and_ovf(dir: &Path) {
    set_header_len(&ShFiles::CREATES.shard_body(dir, 0), FILE_HEADER_LEN as u64);
    set_header_len(&ShFiles::CREATES.ovf_body(dir), FILE_HEADER_LEN as u64);
}

/// A shard body whose length is the bare header has no record a flush
/// published: open treats it as empty.
#[test]
fn a_bare_shard_header_opens_as_an_empty_shard() {
    let dir = tmp();
    drop(ScriptHashTable::create_tiny(&dir).unwrap());
    bare_shard_and_ovf(&dir);
    let t = ScriptHashTable::open_tiny(&dir).expect("bare header opens");
    assert!(t.bodies[0].logical_len() > FILE_HEADER_LEN as u64);
    drop(t);
    ScriptHashTable::open_tiny(&dir).expect("the reset header is durable");
}

/// The same through a full store open, with no `scripthash.dirty` mark (a
/// Direct IBD defers the index and writes none).
#[test]
fn a_bare_shard_header_does_not_stop_the_store_open() {
    let dir = tmp();
    drop(Store::create_tiny(&dir).unwrap());
    bare_shard_and_ovf(&dir);
    Store::open_tiny(&dir).expect("store opens");
}

/// Under `scripthash.dirty` a bare header may be an index write a crash
/// cut: open leaves it to the store's rebuild instead of setting it up.
#[test]
fn a_bare_shard_header_under_a_dirty_mark_is_rebuilt() {
    let dir = tmp();
    drop(Store::create_tiny(&dir).unwrap());
    bare_shard_and_ovf(&dir);
    std::fs::write(dir.join(rbitcoin_store::scripthash::SH_DIRTY_NAME), [1]).unwrap();
    assert!(ScriptHashTable::open_tiny(&dir).is_err());
    Store::open_tiny(&dir).expect("store opens");
    assert!(rbitcoin_store::scripthash::sh_rebuild_marked(&dir));
}

/// The spend table looks at its own dirty mark, not at the create table's:
/// its bare header stays unread under `scripthash_spend.dirty` and is set up
/// empty beside a create table whose write a crash cut.
#[test]
fn a_bare_spend_table_header_reads_its_own_dirty_mark() {
    use rbitcoin_store::HeadScale;
    let spends = ShFiles::SPENDS;
    let open = |dir: &Path| ScriptHashTable::open_with_scale(dir, spends, HeadScale::Tiny);
    for (mark, opens) in [(ShFiles::CREATES, true), (spends, false)] {
        let dir = tmp();
        drop(ScriptHashTable::create_with_scale(&dir, spends, HeadScale::Tiny).unwrap());
        set_header_len(&spends.shard_body(&dir, 0), FILE_HEADER_LEN as u64);
        std::fs::write(mark.dirty(&dir), [1]).unwrap();
        assert_eq!(open(&dir).is_ok(), opens);
    }
}

/// Shard creation syncs the length that names the SHAL page, after the
/// page itself.
#[cfg(debug_assertions)]
#[test]
fn create_syncs_each_shard_length_after_its_alloc_page() {
    let dir = tmp();
    let shard = ShFiles::CREATES.shard_body(&dir, 0);
    rbitcoin_store::file::arm_sync_barrier_trace(std::slice::from_ref(&shard));
    drop(ScriptHashTable::create_tiny(&dir).unwrap());
    let lens: Vec<u64> = rbitcoin_store::file::take_sync_barrier_trace()
        .into_iter()
        .filter(|b| b.synced.contains(&shard))
        .flat_map(|b| b.headers)
        .map(|(_, len)| len)
        .collect();
    assert_eq!(lens.first(), Some(&(FILE_HEADER_LEN as u64)), "page first");
    assert!(
        lens.last().is_some_and(|&l| l > FILE_HEADER_LEN as u64),
        "no sync after the length was written: {lens:?}"
    );
}

/// A `spent.ovf` that never reached disk reads all zero, header included.
/// No spend checkpoint committed (no `spend_durable`), so nothing names a
/// spender row in it: open recreates it.
#[test]
fn a_zeroed_spent_ovf_before_any_checkpoint_is_recreated() {
    let dir = tmp();
    drop(Store::create_tiny(&dir).unwrap());
    zero_file(&dir.join(SPENT_OVF_NAME));
    let s = Store::open_tiny(&dir).expect("store opens");
    assert_eq!(s.spenders.count(), 0);
    drop(s);
    SpenderTable::open(&dir).expect("the recreated header is durable");
}

/// After a spend checkpoint a zeroed `spent.ovf` may have lost spender rows
/// `spent.body` names. Open refuses rather than serve them as missing.
#[test]
fn a_zeroed_spent_ovf_after_a_checkpoint_refuses() {
    let dir = tmp();
    drop(Store::create_tiny(&dir).unwrap());
    SpendDurable::new(0, 0).store(&dir).unwrap();
    zero_file(&dir.join(SPENT_OVF_NAME));
    assert!(matches!(
        SpenderTable::open(&dir),
        Err(StoreError::Corrupt(msg)) if msg.contains("spent.ovf")
    ));
}

/// Create syncs `spent.ovf`'s header and its directory entry.
#[cfg(all(unix, debug_assertions))]
#[test]
fn spent_ovf_create_syncs_its_header_and_directory() {
    let dir = tmp();
    let ovf: std::path::PathBuf = dir.join(SPENT_OVF_NAME);
    rbitcoin_store::file::arm_sync_barrier_trace(std::slice::from_ref(&ovf));
    rbitcoin_store::file::arm_fsync_dir_trace();
    drop(SpenderTable::create(&dir).unwrap());
    let barriers = rbitcoin_store::file::take_sync_barrier_trace();
    assert!(
        barriers.iter().any(|b| b.synced.contains(&ovf)),
        "{barriers:?}"
    );
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(synced.contains(&dir.to_path_buf()), "{synced:?}");
}
