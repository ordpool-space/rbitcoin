//! The read-only census against tables built through the store's own write
//! paths: every head layer, the spend edges, a concurrent writer, and no
//! byte or timestamp of the store changed.
use crate::scripthash::{four_shard_dir_table, push_chain, seal_session, sh_prefix_key};
use crate::testutil::tmp;
use rbitcoin_primitives::Fk;
use rbitcoin_store::scripthash::{script_hash, ScriptHashRecord, ScriptHashTable};
use rbitcoin_store::sh_census::{sh_census, ShCensus, ShCensusOpts};
use rbitcoin_store::store::Store;
use rbitcoin_store::tx_table::{InputRecord, OutputRecord, TxRecord};
use rbitcoin_store::InputParent;
use std::path::Path;

fn census(dir: &Path, min_creates: u32, count_spends: bool) -> ShCensus {
    let opts = ShCensusOpts {
        min_creates,
        count_spends,
    };
    sh_census(dir, None, opts, &mut |_| {}).unwrap()
}

/// Overwrite bytes at `off` of a file the census reads.
fn patch(path: &Path, off: u64, bytes: &[u8]) {
    use std::io::{Seek, SeekFrom, Write};
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(off)).unwrap();
    f.write_all(bytes).unwrap();
}

fn keys(c: &ShCensus) -> u64 {
    c.keys_inline + c.keys_slab + c.keys_extent
}

/// Keys with 1, 2, 5, 300 and 600 creates, plus `singles` one-create keys.
fn fill(t: &ScriptHashTable, singles: u32) -> Vec<[u8; 32]> {
    let mut all = Vec::new();
    let mut fk = 1u64;
    for (tag, n) in [(1u8, 1u64), (2, 2), (3, 5), (4, 300), (5, 600)] {
        let sh = script_hash(&[0xc5, tag]);
        let recs: Vec<_> = (0..n)
            .map(|i| ScriptHashRecord::from_fk(sh, Fk(fk + i)))
            .collect();
        fk += n;
        t.put_create_batch_append(&recs).unwrap();
        all.push(sh);
    }
    for i in 0..singles {
        let sh = script_hash(&[0xc6, (i & 0xff) as u8, (i >> 8) as u8]);
        t.put_create_batch_append(&[ScriptHashRecord::from_fk(sh, Fk(fk))])
            .unwrap();
        fk += 1;
        all.push(sh);
    }
    all
}

fn assert_matches_table(t: &ScriptHashTable, dir: &Path, all: &[[u8; 32]], what: &str) {
    t.flush().unwrap();
    let counts: Vec<u32> = all.iter().map(|k| t.create_count(k).unwrap()).collect();
    let c = census(dir, 256, false);
    assert_eq!(keys(&c), all.len() as u64, "{what}: keys");
    assert_eq!(
        c.creates,
        counts.iter().map(|n| u64::from(*n)).sum::<u64>(),
        "{what}: creates"
    );
    assert_eq!(c.above, 2, "{what}: keys above 256");
    assert_eq!(c.keys_extent, 2, "{what}: extents");
    assert_eq!(c.hist[8], 1, "{what}: 300 lands in [256, 512)");
    assert_eq!(c.hist[9], 1, "{what}: 600 lands in [512, 1024)");
    assert_eq!(c.unknown, 0, "{what}: unknown");
    assert!(!c.ovf_unstable, "{what}");
}

#[test]
fn census_counts_ingest_sealed_and_promoted_heads() {
    let dir = tmp("sh-census-layers");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 40);
    assert_matches_table(&t, &dir, &all, "ingest");
    t.seal_ingest().unwrap();
    assert_matches_table(&t, &dir, &all, "sealed L0");
    let more = script_hash(&[0xc8]);
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(more, Fk(5000))])
        .unwrap();
    t.seal_ingest().unwrap();
    let all: Vec<_> = all.into_iter().chain([more]).collect();
    assert_matches_table(&t, &dir, &all, "two L0 segments");
    t.compact_sealed_ovf().unwrap();
    assert_matches_table(&t, &dir, &all, "promoted L1");
    let c = census(&dir, 1, false);
    assert_eq!(c.above, 4, "keys above 1: those with 2, 5, 300 and 600");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_counts_an_extent_without_a_stamp_apart() {
    let dir = tmp("sh-census-unstamped");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 0);
    t.flush().unwrap();
    let rbitcoin_store::scripthash_layout::ShHeadValue::Extent { last_page } =
        t.head_value(&all[4]).unwrap().unwrap()
    else {
        panic!("extent");
    };
    let body = t.body_for(&all[4], t.key_home(&all[4]).unwrap());
    let mut page = [0u8; rbitcoin_store::scripthash_pages::SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent_creates(&mut page, 0);
    body.write_at(last_page, &page).unwrap();
    t.flush().unwrap();
    let c = census(&dir, 256, false);
    assert_eq!(c.keys_extent, 1);
    assert_eq!(c.keys_extent_unstamped, 1);
    assert_eq!(c.creates, 1 + 2 + 5 + 300);
    assert_eq!(c.above, 1);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

fn spend_tx(mark: u32, parents: &[u64]) -> (TxRecord, Vec<InputRecord>, Vec<OutputRecord>) {
    let mut txid = [0u8; 32];
    txid[..4].copy_from_slice(&mark.to_le_bytes());
    txid[31] = 1;
    let inputs: Vec<InputRecord> = if parents.is_empty() {
        vec![InputRecord::coinbase(u32::MAX, vec![1], vec![])]
    } else {
        parents
            .iter()
            .map(|p| InputRecord {
                prev_txid: [0u8; 32],
                parent: InputParent::Prevout {
                    create_fk: Fk(*p),
                    vout: 0,
                },
                sequence: u32::MAX,
                script_sig: vec![1],
                witness: vec![],
            })
            .collect()
    };
    (
        TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: inputs.len() as u32,
            output_count: 1,
        },
        inputs,
        vec![OutputRecord::unspent(50, vec![0x51])],
    )
}

/// 1500 creates: every 100th a coinbase, every 7th spends two parents, the
/// rest one. Returns (inputs, spend edges).
fn spend_store(dir: &Path) -> (u64, u64) {
    let s = Store::create_tiny(dir).unwrap();
    let mut batch = Vec::new();
    let (mut inputs, mut edges) = (0u64, 0u64);
    for i in 1..=1500u32 {
        let parents: Vec<u64> = if i % 100 == 1 {
            vec![]
        } else if i % 7 == 0 {
            vec![u64::from(i) - 1, u64::from(i) - 2]
        } else {
            vec![u64::from(i) - 1]
        };
        inputs += parents.len().max(1) as u64;
        edges += parents.len() as u64;
        batch.push(spend_tx(i, &parents));
    }
    s.put_tx_full_batch_indexed(&batch, false).unwrap();
    s.txs.sync_class_a_named(1500).unwrap();
    s.flush().unwrap();
    (inputs, edges)
}

#[test]
fn census_counts_spend_edges_through_the_stamp() {
    let dir = tmp("sh-census-spends");
    let (inputs, edges) = spend_store(&dir);
    // Creates 1..=4 strong (bits 0..=3 of byte 0), 5..=16 not.
    let strong = dir.join("strong_tx.body");
    patch(&strong, 16, &[0x0f, 0x00]);
    let s = census(&dir, 256, true).spends.unwrap().unwrap();
    assert_eq!(s.stamp_creates, 1500);
    assert_eq!(s.loc_rows, 1500);
    assert_eq!(s.inputs, inputs);
    assert_eq!(s.spend_edges, edges);
    assert_eq!(s.unstamped, 0);
    // Of creates 1..=4, the coinbase 1 spends nothing and 2, 3, 4 one each.
    assert_eq!(s.strong_spend_edges, 3);
    // The stamp is the synced count when the rows run ahead of it.
    std::fs::write(dir.join("class_a.synced"), 1000u64.to_le_bytes()).unwrap();
    let s = census(&dir, 256, true).spends.unwrap().unwrap();
    assert_eq!((s.stamp_creates, s.loc_rows), (1000, 1500));
    let below: u64 = (2..=1000u64)
        .map(|i| match i {
            _ if i % 100 == 1 => 0,
            _ if i % 7 == 0 => 2,
            _ => 1,
        })
        .sum();
    assert_eq!(s.spend_edges, below);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_reports_spends_unknown_when_a_checkpoint_disagrees() {
    let dir = tmp("sh-census-cp");
    spend_store(&dir);
    let off = dir.join("input.off");
    patch(&off, 16, &8u64.to_le_bytes());
    assert_eq!(census(&dir, 256, true).spends, Some(None));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every file under `dir` with its length, mtime, and bytes.
fn snapshot(dir: &Path) -> Vec<(String, u64, std::time::SystemTime, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(p) = stack.pop() {
        let meta = std::fs::symlink_metadata(&p).unwrap();
        if meta.is_dir() {
            for e in std::fs::read_dir(&p).unwrap() {
                stack.push(e.unwrap().path());
            }
            out.push((
                p.display().to_string(),
                0,
                meta.modified().unwrap(),
                Vec::new(),
            ));
        } else {
            let bytes = std::fs::read(&p).unwrap();
            out.push((
                p.display().to_string(),
                meta.len(),
                meta.modified().unwrap(),
                bytes,
            ));
        }
    }
    out.sort();
    out
}

#[test]
fn census_writes_nothing_and_takes_no_lock() {
    let dir = tmp("sh-census-ro");
    spend_store(&dir);
    {
        let s = Store::open_tiny(&dir).unwrap();
        let all = fill(&s.scripthash, 30);
        s.scripthash.seal_ingest().unwrap();
        s.scripthash
            .put_create_batch_append(&[ScriptHashRecord::from_fk(all[0], Fk(9000))])
            .unwrap();
        s.flush().unwrap();
    }
    let before = snapshot(&dir);
    let c = census(&dir, 256, true);
    assert!(keys(&c) > 0 && c.spends.as_ref().unwrap().is_some());
    assert_eq!(snapshot(&dir), before, "the census changed the store");
    // The store opens afterwards: no lock left behind.
    drop(Store::open_tiny(&dir).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A census racing a writer that appends, seals, promotes, and flushes
/// never errors, and a census with a stable overflow listing never counts
/// more creates than the writer had started to write.
#[test]
fn census_beside_a_writer_never_fails_or_overcounts() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = tmp("sh-census-live");
    let t = std::sync::Arc::new(ScriptHashTable::create_tiny(&dir).unwrap());
    let claimed = std::sync::Arc::new(AtomicU64::new(0));
    // Censuses with a clean overflow pass that saw creates. The writer runs
    // until there are enough of them: a filesystem with coarse timestamps
    // leaves many passes unsettled.
    let seen = std::sync::Arc::new(AtomicU64::new(0));
    let writer = {
        let (t, claimed, seen) = (t.clone(), claimed.clone(), seen.clone());
        std::thread::spawn(move || {
            let mut fk = 1u64;
            let mut round = 0u32;
            while seen.load(Ordering::Acquire) < 5 && round < 5000 {
                let recs: Vec<_> = (0..64u32)
                    .map(|i| {
                        let sh = script_hash(&[0xc7, (i % 8) as u8, (round & 0xff) as u8]);
                        let r = ScriptHashRecord::from_fk(sh, Fk(fk));
                        fk += 1;
                        r
                    })
                    .collect();
                claimed.store(fk - 1, Ordering::Release);
                t.put_create_batch_append(&recs).unwrap();
                if round % 5 == 4 {
                    t.seal_ingest().unwrap();
                }
                if round == 10 {
                    t.compact_sealed_ovf().unwrap();
                }
                t.flush().unwrap();
                round += 1;
            }
            fk - 1
        })
    };
    let mut runs = 0u32;
    while !writer.is_finished() {
        let c = census(&dir, 256, false);
        let bound = claimed.load(Ordering::Acquire);
        runs += 1;
        if !c.ovf_unstable {
            assert!(c.creates <= bound, "{} > {bound}", c.creates);
            if c.creates > 0 {
                seen.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
    let written = writer.join().unwrap();
    let seen = seen.load(Ordering::Acquire);
    assert!(
        seen >= 5,
        "only {seen} of {runs} censuses overlapped the writer"
    );
    let c = census(&dir, 256, false);
    assert_eq!(c.creates, written, "settled census equals every create");
    assert_eq!(c.unknown, 0);
    assert!(!c.ovf_unstable);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_counts_packed_main_shards_and_skips_unpacked_ones() {
    let dir = tmp("sh-census-main");
    let t = four_shard_dir_table(&dir);
    let small: Vec<Fk> = (1..=8).map(Fk).collect();
    let big: Vec<Fk> = (1..=600).map(Fk).collect();
    let mut s = t.pack_shard_session(0).unwrap();
    push_chain(&mut s, sh_prefix_key(0, 0), &small);
    push_chain(&mut s, sh_prefix_key(0, 1), &big);
    seal_session(&t, 0, s);
    let mut s = t.pack_shard_session(2).unwrap();
    push_chain(&mut s, sh_prefix_key(2, 0), &small[..3]);
    seal_session(&t, 2, s);
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(sh_prefix_key(1, 0), Fk(9))])
        .unwrap();
    t.flush().unwrap();
    let c = census(&dir, 256, false);
    assert_eq!(keys(&c), 4);
    assert_eq!(c.creates, 8 + 600 + 3 + 1);
    assert_eq!(c.above, 1);
    assert_eq!(c.hist[9], 1, "600 lands in [512, 1024)");
    assert_eq!(c.unsealed_shards, 0);
    drop(t);
    std::fs::remove_file(dir.join("scripthash.head").join("02.packed")).unwrap();
    let c = census(&dir, 256, false);
    assert_eq!(c.unsealed_shards, 1);
    assert_eq!(c.creates, 8 + 600 + 1, "an unpacked shard is not counted");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Class A rows rewritten under the scan (a reorg below the stamp) make the
/// spend counts unknown instead of a number.
#[test]
fn census_reports_spends_unknown_when_the_last_window_changes() {
    let dir = tmp("sh-census-tail");
    spend_store(&dir);
    let loc = dir.join("input.loc");
    let opts = ShCensusOpts {
        min_creates: 256,
        count_spends: true,
    };
    let c = sh_census(&dir, None, opts, &mut |line| {
        if line.contains("checking the last window") {
            patch(&loc, 16 + 1499 * 2, &3u16.to_le_bytes());
        }
    })
    .unwrap();
    assert_eq!(c.spends, Some(None));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `input.*` files are read from the cold store when one is given.
#[test]
fn census_reads_inputs_from_the_cold_store() {
    let dir = tmp("sh-census-hot");
    let (inputs, edges) = spend_store(&dir);
    let cold = tmp("sh-census-cold");
    for name in ["input.loc", "input.off", "input.body"] {
        std::fs::rename(dir.join(name), cold.join(name)).unwrap();
    }
    let opts = ShCensusOpts {
        min_creates: 256,
        count_spends: true,
    };
    let s = sh_census(&dir, Some(&cold), opts, &mut |_| {})
        .unwrap()
        .spends
        .unwrap()
        .unwrap();
    assert_eq!((s.inputs, s.spend_edges), (inputs, edges));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&cold);
}

/// A seal between the census reading one segment and reading the ingest
/// moves the ingest keys into a segment the pass did not list; the pass
/// rescans and counts them.
#[test]
fn census_rescans_overflow_sealed_during_the_pass() {
    let dir = tmp("sh-census-rescan");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 10);
    t.seal_ingest().unwrap();
    let late: Vec<_> = (0..5u8).map(|i| script_hash(&[0xc9, i])).collect();
    for (i, k) in late.iter().enumerate() {
        t.put_create_batch_append(&[ScriptHashRecord::from_fk(*k, Fk(7000 + i as u64))])
            .unwrap();
    }
    t.flush().unwrap();
    // The settled rule needs the ingest's mtime past the segment's, and
    // file times can be as coarse as one scheduler tick.
    std::thread::sleep(std::time::Duration::from_millis(20));
    let opts = ShCensusOpts {
        min_creates: 256,
        count_spends: false,
    };
    let (mut sealed, mut rescans) = (false, 0);
    let c = sh_census(&dir, None, opts, &mut |line| {
        if line.contains("overflow 000000 pass 1") {
            sealed = true;
            t.seal_ingest().unwrap();
        }
        if line.contains("rescanning") {
            rescans += 1;
        }
    })
    .unwrap();
    assert!(sealed);
    assert_eq!(rescans, 1);
    assert_eq!(keys(&c), (all.len() + late.len()) as u64);
    assert!(!c.ovf_unstable);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}
