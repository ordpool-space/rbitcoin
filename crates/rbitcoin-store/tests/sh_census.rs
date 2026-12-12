//! The read-only census against tables built through the store's own write
//! paths: every head layer, the spend edges, a concurrent writer, and no
//! byte or timestamp of the store changed.
use crate::scripthash::{four_shard_dir_table, push_chain, seal_session, sh_prefix_key};
use crate::testutil::tmp;
use rbitcoin_primitives::Fk;
use rbitcoin_store::scripthash::{script_hash, ScriptHashRecord, ScriptHashTable};
use rbitcoin_store::sh_census::{
    sh_census, sh_census_main_resumable, sh_census_main_shards, sh_census_overflow_paced, ShCensus,
    ShCensusCheckpoints, ShCensusOpts, ShCensusPos, DEFAULT_GROUP_CREATES,
};
use rbitcoin_store::store::Store;
use rbitcoin_store::tx_table::{InputRecord, OutputRecord, TxRecord};
use rbitcoin_store::InputParent;
use std::path::Path;

fn census(dir: &Path, min_creates: u32, count_spends: bool) -> ShCensus {
    let opts = ShCensusOpts {
        min_creates,
        count_spends,
        walk_unstamped: false,
        large_key_spends: false,
        list_large_keys: false,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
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

fn listing(min_creates: u32) -> ShCensusOpts {
    ShCensusOpts {
        min_creates,
        count_spends: false,
        walk_unstamped: true,
        large_key_spends: false,
        list_large_keys: true,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
    }
}

/// The resumable census of the main shards, cut after two checkpoints and
/// started again from the last position it reported, hands out every
/// large key of the main shards once, as the full census lists them, and
/// the overflow census lists the rest. Positions run in shard order and
/// end each shard at its last slot.
#[test]
fn resumable_main_census_cut_and_resumed_lists_each_large_key_once() {
    let dir = tmp("sh-census-resume");
    let t = four_shard_dir_table(&dir);
    for (shard, sizes) in [
        (0u8, &[300u64, 8, 301][..]),
        (1, &[302, 303]),
        (3, &[9, 304]),
    ] {
        let mut s = t.pack_shard_session(usize::from(shard)).unwrap();
        for (i, n) in sizes.iter().enumerate() {
            let fks: Vec<Fk> = (1..=*n).map(Fk).collect();
            push_chain(&mut s, sh_prefix_key(shard, i as u8), &fks);
        }
        seal_session(&t, usize::from(shard), s);
    }
    let fks: Vec<Fk> = (1..=305).map(Fk).collect();
    let recs: Vec<ScriptHashRecord> = fks
        .iter()
        .map(|fk| ScriptHashRecord::from_fk(sh_prefix_key(2, 7), *fk))
        .collect();
    t.put_create_batch_append(&recs).unwrap();
    t.flush().unwrap();
    drop(t);
    let full = sh_census(&dir, None, listing(256), &mut |_| {}).unwrap();
    let mut want: Vec<u32> = full.large_keys.iter().map(|k| k.creates).collect();
    want.sort_unstable();
    assert_eq!(want, [300, 301, 302, 303, 304, 305]);
    let shards = sh_census_main_shards(&dir).unwrap();
    let names: Vec<&str> = shards.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["00", "01", "03"], "sealed shards only, in order");
    let slots = shards[0].val_bytes / 8;
    assert!(slots > 2, "{slots}");

    let mut got: Vec<u32> = Vec::new();
    let mut positions: Vec<ShCensusPos> = Vec::new();
    let mut at = |pos: &ShCensusPos, keys: Vec<rbitcoin_store::sh_census::LargeKey>| {
        got.extend(keys.iter().map(|k| k.creates));
        positions.push(pos.clone());
        Ok(!(pos.shard == "01" && pos.slot == 1))
    };
    let mut cp = ShCensusCheckpoints {
        from: None,
        every_slots: 1,
        at: &mut at,
    };
    let cut = sh_census_main_resumable(&dir, listing(256), &mut cp, &mut |_| {}, &mut |_| true);
    assert!(
        cut.is_err(),
        "cancelled at the first checkpoint of shard 01"
    );
    let mut want_pos: Vec<ShCensusPos> = (1..=slots)
        .map(|slot| ShCensusPos {
            shard: "00".into(),
            slot,
        })
        .collect();
    want_pos.push(ShCensusPos {
        shard: "01".into(),
        slot: 1,
    });
    assert_eq!(positions, want_pos);
    let from = positions.last().cloned();
    let mut ends: Vec<ShCensusPos> = Vec::new();
    let mut at = |pos: &ShCensusPos, keys: Vec<rbitcoin_store::sh_census::LargeKey>| {
        got.extend(keys.iter().map(|k| k.creates));
        ends.push(pos.clone());
        Ok(true)
    };
    let mut cp = ShCensusCheckpoints {
        from,
        every_slots: 3,
        at: &mut at,
    };
    sh_census_main_resumable(&dir, listing(256), &mut cp, &mut |_| {}, &mut |_| true).unwrap();
    for s in &shards {
        let last = ShCensusPos {
            shard: s.name.clone(),
            slot: s.val_bytes / 8,
        };
        assert!(
            ends.contains(&last) || positions.contains(&last),
            "{last:?} in {positions:?} {ends:?}"
        );
    }
    assert!(ends
        .windows(2)
        .all(|w| (&w[0].shard, w[0].slot) < (&w[1].shard, w[1].slot)));
    let ovf = sh_census_overflow_paced(&dir, listing(256), &mut |_| {}, &mut |_| true).unwrap();
    got.extend(ovf.large_keys.iter().map(|k| k.creates));
    got.sort_unstable();
    assert_eq!(got, want, "every large key once");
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
        walk_unstamped: false,
        large_key_spends: false,
        list_large_keys: false,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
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
        walk_unstamped: false,
        large_key_spends: false,
        list_large_keys: false,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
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
        walk_unstamped: false,
        large_key_spends: false,
        list_large_keys: false,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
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

/// One key of `n` creates whose fks are `gap` apart, written in batches of
/// `batch` so the list grows past its first extent into a linked tail.
fn spread_key(t: &ScriptHashTable, tag: u8, n: u64, gap: u64, batch: usize) -> [u8; 32] {
    let sh = script_hash(&[0xc7, tag]);
    let recs: Vec<_> = (1..=n)
        .map(|i| ScriptHashRecord::from_fk(sh, Fk(i * gap)))
        .collect();
    for chunk in recs.chunks(batch) {
        t.put_create_batch_append(chunk).unwrap();
    }
    sh
}

/// Clear the count stamped on a key's last extent page.
fn unstamp(t: &ScriptHashTable, sh: &[u8; 32]) {
    let rbitcoin_store::scripthash_layout::ShHeadValue::Extent { last_page } =
        t.head_value(sh).unwrap().unwrap()
    else {
        panic!("extent");
    };
    let body = t.body_for(sh, t.key_home(sh).unwrap());
    let mut page = [0u8; rbitcoin_store::scripthash_pages::SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    rbitcoin_store::scripthash_pages::sh_page_set_extent_creates(&mut page, 0);
    body.write_at(last_page, &page).unwrap();
}

#[test]
fn census_walks_unstamped_extents_when_asked() {
    let dir = tmp("sh-census-walk");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 0);
    // 3-byte gaps: about 1350 creates per page, so several pages, and
    // batches of 700 make the list grow page by page past its extent.
    let wide = spread_key(&t, 1, 9000, 1 << 15, 700);
    let one_batch = spread_key(&t, 2, 4000, 1 << 15, 4000);
    t.flush().unwrap();
    let n_wide = t.create_count(&wide).unwrap();
    let n_one = t.create_count(&one_batch).unwrap();
    assert_eq!((n_wide, n_one), (9000, 4000));
    for sh in [&all[4], &wide, &one_batch] {
        unstamp(&t, sh);
    }
    t.flush().unwrap();
    let opts = |walk_unstamped| ShCensusOpts {
        min_creates: 5000,
        count_spends: false,
        walk_unstamped,
        large_key_spends: false,
        list_large_keys: false,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
    };
    let skip = sh_census(&dir, None, opts(false), &mut |_| {}).unwrap();
    assert_eq!(skip.keys_extent_unstamped, 3);
    assert_eq!(skip.keys_extent_walked, 0);
    assert_eq!(skip.creates, 1 + 2 + 5 + 300);
    assert_eq!(skip.above, 0);
    let mut lines = Vec::new();
    let walk = sh_census(&dir, None, opts(true), &mut |l| lines.push(l.to_owned())).unwrap();
    assert_eq!(walk.keys_extent_unstamped, 0);
    assert_eq!(walk.keys_extent_walked, 3);
    assert_eq!(walk.keys_extent, 4);
    assert_eq!(walk.creates, 1 + 2 + 5 + 300 + 600 + 9000 + 4000);
    assert_eq!(walk.above, 1);
    assert_eq!(walk.hist[(9000u32).ilog2() as usize], 1);
    assert_eq!(walk.hist[(4000u32).ilog2() as usize], 1);
    assert_eq!(walk.unknown, 0);
    assert!(walk.walked_pages > 3, "{}", walk.walked_pages);
    assert!(lines.iter().any(|l| l.contains("walked")), "{lines:?}");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_counts_a_broken_walk_as_unknown() {
    let dir = tmp("sh-census-walk-broken");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let wide = spread_key(&t, 1, 9000, 1 << 15, 700);
    t.flush().unwrap();
    unstamp(&t, &wide);
    // Break the version byte of the list's first page: the walk cannot
    // decode it.
    let rbitcoin_store::scripthash_layout::ShHeadValue::Extent { last_page } =
        t.head_value(&wide).unwrap().unwrap()
    else {
        panic!("extent");
    };
    let body = t.body_for(&wide, t.key_home(&wide).unwrap());
    let mut page = [0u8; rbitcoin_store::scripthash_pages::SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    let first = rbitcoin_store::scripthash_pages::sh_page_first_off(
        rbitcoin_store::scripthash_pages::sh_page_as_array(&page).unwrap(),
    )
    .unwrap();
    let mut first_page = [0u8; rbitcoin_store::scripthash_pages::SH_PAGE_SIZE];
    body.read_at(first, &mut first_page).unwrap();
    first_page[0] = 0x7f;
    body.write_at(first, &first_page).unwrap();
    t.flush().unwrap();
    let c = sh_census(
        &dir,
        None,
        ShCensusOpts {
            min_creates: 5000,
            count_spends: false,
            walk_unstamped: true,
            large_key_spends: false,
            list_large_keys: false,
            group_creates: DEFAULT_GROUP_CREATES,
            strict: false,
        },
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(c.unknown, 1);
    assert_eq!(c.keys_extent_walked, 0);
    assert_eq!(c.creates, 0);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_counts_a_walk_ending_on_another_list_as_unknown() {
    use rbitcoin_store::scripthash_pages::{
        sh_page_as_array, sh_page_first_off, sh_page_set_last, SH_PAGE_SIZE,
    };
    let dir = tmp("sh-census-walk-elsewhere");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let wide = spread_key(&t, 1, 9000, 1 << 15, 700);
    let other = spread_key(&t, 2, 4000, 1 << 15, 4000);
    t.flush().unwrap();
    unstamp(&t, &wide);
    let last_of = |sh: &[u8; 32]| match t.head_value(sh).unwrap().unwrap() {
        rbitcoin_store::scripthash_layout::ShHeadValue::Extent { last_page } => last_page,
        _ => panic!("extent"),
    };
    let body = t.body_for(&wide, t.key_home(&wide).unwrap());
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_of(&other), &mut page).unwrap();
    let other_first = sh_page_first_off(sh_page_as_array(&page).unwrap()).unwrap();
    // The wide list's last page names the other list's first page: the
    // walk decodes cleanly but ends on the other list's last page.
    let wide_last = last_of(&wide);
    body.read_at(wide_last, &mut page).unwrap();
    let mut arr = *sh_page_as_array(&page).unwrap();
    sh_page_set_last(&mut arr, other_first).unwrap();
    body.write_at(wide_last, &arr).unwrap();
    t.flush().unwrap();
    let c = sh_census(
        &dir,
        None,
        ShCensusOpts {
            min_creates: 5000,
            count_spends: false,
            walk_unstamped: true,
            large_key_spends: false,
            list_large_keys: false,
            group_creates: DEFAULT_GROUP_CREATES,
            strict: false,
        },
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(c.unknown, 1);
    assert_eq!(c.keys_extent_walked, 0);
    assert_eq!(c.creates, 4000);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Upper bound per large key against a count from the test's own chain:
/// create `c` spends `c - 1`, and also `c - 2` when `c % 7 == 0`; every
/// 100th create from 1 is a coinbase.
#[test]
fn census_bounds_the_spends_of_each_large_key() {
    let dir = tmp("sh-census-large");
    spend_store(&dir);
    let s = Store::open_tiny(&dir).unwrap();
    let a: Vec<u64> = (1..=500u64).map(|i| 2 * i).collect();
    let b: Vec<u64> = (1..=300u64).collect();
    let small: Vec<u64> = (1..=100u64).collect();
    for (tag, fks) in [(1u8, &a), (2, &b), (3, &small)] {
        let sh = script_hash(&[0xc8, tag]);
        let recs: Vec<_> = fks
            .iter()
            .map(|fk| ScriptHashRecord::from_fk(sh, Fk(*fk)))
            .collect();
        s.scripthash.put_create_batch_append(&recs).unwrap();
    }
    s.scripthash.flush().unwrap();
    drop(s);
    // Every create strong but 9..=16 (byte 1 of the bitmap).
    let mut strong = vec![0xffu8; 1500 / 8 + 1];
    strong[1] = 0;
    patch(&dir.join("strong_tx.body"), 16, &strong);
    let expect = |set: &[u64]| {
        let (mut edges, mut txs) = (0u64, 0u64);
        for c in 2..=1500u64 {
            if c % 100 == 1 || (9..=16).contains(&c) {
                continue;
            }
            let mut parents = vec![c - 1];
            if c % 7 == 0 {
                parents.push(c - 2);
            }
            let hits = parents.iter().filter(|p| set.contains(p)).count() as u64;
            edges += hits;
            txs += u64::from(hits > 0);
        }
        (edges, txs)
    };
    let (ea, ta) = expect(&a);
    let (eb, tb) = expect(&b);
    for group_creates in [DEFAULT_GROUP_CREATES, 400] {
        let c = sh_census(
            &dir,
            None,
            ShCensusOpts {
                min_creates: 256,
                count_spends: false,
                walk_unstamped: false,
                large_key_spends: true,
                list_large_keys: false,
                group_creates,
                strict: false,
            },
            &mut |_| {},
        )
        .unwrap();
        let scan = c.large_spends.clone().unwrap();
        assert!(scan.complete);
        assert_eq!(scan.stamp_creates, 1500);
        assert_eq!(scan.groups, if group_creates == 400 { 2 } else { 1 });
        let got: Vec<_> = c
            .large_keys
            .iter()
            .map(|k| (k.creates, k.edges_upper, k.spend_txs_upper))
            .collect();
        assert_eq!(
            got,
            [(300, Some(eb), Some(tb)), (500, Some(ea), Some(ta))],
            "group_creates {group_creates}"
        );
        let text = c.to_string();
        assert!(
            text.contains(&format!("large_key 300 {eb} {tb}\n")),
            "{text}"
        );
        assert!(
            text.contains(&format!("large_spend_edges_upper {}\n", ea + eb)),
            "{text}"
        );
    }
    // A slab list: the 100-create key, once the threshold is below it.
    let (es, ts) = expect(&small);
    let c = sh_census(
        &dir,
        None,
        ShCensusOpts {
            min_creates: 50,
            count_spends: false,
            walk_unstamped: false,
            large_key_spends: true,
            list_large_keys: false,
            group_creates: DEFAULT_GROUP_CREATES,
            strict: false,
        },
        &mut |_| {},
    )
    .unwrap();
    let k = &c.large_keys[0];
    assert_eq!(
        (k.creates, k.edges_upper, k.spend_txs_upper),
        (100, Some(es), Some(ts))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_reports_large_spends_unknown_when_a_checkpoint_disagrees() {
    let dir = tmp("sh-census-large-cp");
    spend_store(&dir);
    let s = Store::open_tiny(&dir).unwrap();
    let sh = script_hash(&[0xc8, 9]);
    let recs: Vec<_> = (1..=300u64)
        .map(|fk| ScriptHashRecord::from_fk(sh, Fk(fk)))
        .collect();
    s.scripthash.put_create_batch_append(&recs).unwrap();
    let sh2 = script_hash(&[0xc8, 10]);
    let recs: Vec<_> = (1..=400u64)
        .map(|fk| ScriptHashRecord::from_fk(sh2, Fk(fk)))
        .collect();
    s.scripthash.put_create_batch_append(&recs).unwrap();
    s.scripthash.flush().unwrap();
    drop(s);
    // One key per group; Class A changes after the first group's pass, so
    // the first key's finished numbers must not stand either.
    let off = dir.join("input.off");
    let c = sh_census(
        &dir,
        None,
        ShCensusOpts {
            min_creates: 256,
            count_spends: false,
            walk_unstamped: false,
            large_key_spends: true,
            list_large_keys: false,
            group_creates: 1,
            strict: false,
        },
        &mut |line| {
            if line.contains("large keys 2..2") {
                patch(&off, 16, &8u64.to_le_bytes());
            }
        },
    )
    .unwrap();
    let scan = c.large_spends.as_ref().unwrap();
    assert!(!scan.complete);
    assert_eq!(scan.groups, 2);
    assert_eq!(c.large_keys.len(), 2);
    assert!(c.large_keys.iter().all(|k| k.edges_upper.is_none()));
    assert!(c.to_string().contains("large_spends unknown"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_reports_a_large_key_whose_list_does_not_read() {
    let dir = tmp("sh-census-large-unread");
    spend_store(&dir);
    let s = Store::open_tiny(&dir).unwrap();
    let wide = spread_key(&s.scripthash, 1, 9000, 1, 700);
    s.scripthash.flush().unwrap();
    let rbitcoin_store::scripthash_layout::ShHeadValue::Extent { last_page } =
        s.scripthash.head_value(&wide).unwrap().unwrap()
    else {
        panic!("extent");
    };
    let body = s
        .scripthash
        .body_for(&wide, s.scripthash.key_home(&wide).unwrap());
    let mut page = [0u8; rbitcoin_store::scripthash_pages::SH_PAGE_SIZE];
    body.read_at(last_page, &mut page).unwrap();
    let first = rbitcoin_store::scripthash_pages::sh_page_first_off(
        rbitcoin_store::scripthash_pages::sh_page_as_array(&page).unwrap(),
    )
    .unwrap();
    body.read_at(first, &mut page).unwrap();
    page[0] = 0x7f;
    body.write_at(first, &page).unwrap();
    s.scripthash.flush().unwrap();
    drop(s);
    let c = sh_census(
        &dir,
        None,
        ShCensusOpts {
            min_creates: 256,
            count_spends: false,
            walk_unstamped: false,
            large_key_spends: true,
            list_large_keys: false,
            group_creates: DEFAULT_GROUP_CREATES,
            strict: false,
        },
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(c.large_keys.len(), 1);
    assert_eq!(c.large_keys[0].edges_upper, None);
    let lines = c.lines();
    assert!(
        lines.contains(&"large_key 9000 unknown unknown".to_owned()),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"large_keys_unreadable 1".to_owned()),
        "{lines:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `first_create_fks` reads the oldest page of a list: the whole list of a
/// slab, the first page of an extent, from the table and from the census's
/// large keys alike.
#[test]
fn first_create_fks_is_the_head_of_the_list() {
    let dir = tmp("sh-census-first");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 0);
    let wide = spread_key(&t, 1, 9000, 1 << 15, 700);
    t.flush().unwrap();
    let full = t.create_fks(&wide).unwrap();
    let first = t.first_create_fks(&wide).unwrap();
    assert!(
        !first.is_empty() && first.len() < full.len(),
        "{}",
        first.len()
    );
    assert_eq!(first[..], full[..first.len()]);
    assert_eq!(
        t.first_create_fks(&all[3]).unwrap(),
        t.create_fks(&all[3]).unwrap()
    );
    assert_eq!(t.first_create_fks(&script_hash(&[0xc8])).unwrap(), vec![]);

    let opts = ShCensusOpts {
        min_creates: 200,
        count_spends: false,
        walk_unstamped: true,
        large_key_spends: false,
        list_large_keys: true,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
    };
    let c = sh_census(&dir, None, opts, &mut |_| {}).unwrap();
    let mut got: Vec<_> = c
        .large_keys
        .iter()
        .map(|k| (k.creates, k.first_create_fks().unwrap()))
        .collect();
    got.sort_by_key(|g| g.0);
    let mut want = vec![
        (300, t.create_fks(&all[3]).unwrap()),
        (600, t.first_create_fks(&all[4]).unwrap()),
        (9000, first),
    ];
    want.sort_by_key(|w| w.0);
    assert_eq!(got, want);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The census hands its read bytes to `pace` after each chunk, and a `pace`
/// that returns `false` ends it with `Cancelled`.
#[test]
fn paced_census_reports_its_reads_and_stops_on_false() {
    use rbitcoin_store::sh_census::sh_census_paced;
    let dir = tmp("sh-census-pace");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    fill(&t, 3000);
    spread_key(&t, 1, 9000, 1 << 15, 700);
    t.flush().unwrap();
    let opts = || ShCensusOpts {
        min_creates: 5000,
        count_spends: false,
        walk_unstamped: true,
        large_key_spends: false,
        list_large_keys: true,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: false,
    };
    let mut seen = Vec::new();
    let c = sh_census_paced(&dir, None, opts(), &mut |_| {}, &mut |b| {
        seen.push(b.read_bytes);
        true
    })
    .unwrap();
    assert_eq!(c.above, 1);
    assert!(seen.len() > 1, "{seen:?}");
    assert!(seen.windows(2).all(|w| w[0] <= w[1]), "{seen:?}");
    assert!(seen[0] > 0);
    let mut calls = 0;
    let err = sh_census_paced(&dir, None, opts(), &mut |_| {}, &mut |_| {
        calls += 1;
        false
    })
    .unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Cancelled(_)),
        "{err}"
    );
    assert_eq!(calls, 1);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The listed key of `sh`, from a full census at `min_creates`.
fn listed_key(
    dir: &Path,
    min_creates: u32,
    sh: &[u8; 32],
    t: &ScriptHashTable,
) -> rbitcoin_store::sh_census::LargeKey {
    t.flush().unwrap();
    let want = t.create_fks(sh).unwrap();
    sh_census(dir, None, listing(min_creates), &mut |_| {})
        .unwrap()
        .large_keys
        .into_iter()
        .find(|k| k.create_fks().as_deref() == Some(&want[..]))
        .expect("listed")
}

/// A listed key read again where its head word names it now: the same
/// list while nothing moved; the grown list after its slab moved to a
/// larger class or its extent grew a page, where the census's location
/// still reads the old list; nothing once a seal moved an overflow key
/// to another layer, whose record key no longer stands at the word.
#[test]
fn a_listed_key_is_read_again_where_its_word_names_it_now() {
    let dir = tmp("sh-census-current");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let slab = script_hash(&[0xd1]);
    let ext = script_hash(&[0xd2]);
    let put = |sh: [u8; 32], fks: std::ops::Range<u64>| {
        let recs: Vec<_> = fks.map(|f| ScriptHashRecord::from_fk(sh, Fk(f))).collect();
        t.put_create_batch_append(&recs).unwrap();
    };
    put(slab, 1..31);
    put(ext, 1000..1300);
    let ks = listed_key(&dir, 20, &slab, &t);
    let ke = listed_key(&dir, 20, &ext, &t);
    assert_eq!(
        ks.current().unwrap().create_fks(),
        Some(t.create_fks(&slab).unwrap())
    );
    assert_eq!(
        ke.current().unwrap().create_fks(),
        Some(t.create_fks(&ext).unwrap())
    );

    let slab_was = t.head_value(&slab).unwrap();
    put(slab, 31..80);
    let ext_was = t.head_value(&ext).unwrap();
    let mut next = 1300;
    while t.head_value(&ext).unwrap() == ext_was {
        put(ext, next..next + 500);
        next += 500;
    }
    t.flush().unwrap();
    assert_ne!(t.head_value(&slab).unwrap(), slab_was, "the slab moved");
    for (k, sh) in [(&ks, slab), (&ke, ext)] {
        let now = t.create_fks(&sh).unwrap();
        assert_ne!(
            k.create_fks(),
            Some(now.clone()),
            "the census's location is stale"
        );
        let cur = k.current().expect("the word still names the key");
        assert_eq!(cur.create_fks(), Some(now.clone()));
        assert_eq!(cur.first_create_fks().unwrap()[0], now[0]);
        assert!(cur.creates >= k.creates);
    }

    t.seal_ingest().unwrap();
    t.flush().unwrap();
    assert!(ks.current().is_none(), "sealed into a segment");
    assert!(ke.current().is_none(), "sealed into a segment");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The head file and offset of a listed key's word, from its description.
fn word_of(k: &rbitcoin_store::sh_census::LargeKey) -> (std::path::PathBuf, u64) {
    let d = k.describe();
    let (path, off) = d.split_once(" word=").unwrap().1.rsplit_once('@').unwrap();
    (path.into(), off.parse().unwrap())
}

/// An overflow word is the key's only behind the key's own record: after a
/// seal, a new ingest file whose slot at the census's offset holds the
/// census's word behind another record does not name the key.
#[test]
fn an_overflow_word_behind_another_record_is_not_the_key() {
    let dir = tmp("sh-census-record");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xd3]);
    let recs: Vec<_> = (1..31)
        .map(|f| ScriptHashRecord::from_fk(sh, Fk(f)))
        .collect();
    t.put_create_batch_append(&recs).unwrap();
    let k = listed_key(&dir, 20, &sh, &t);
    let (path, off) = word_of(&k);
    let mut word = [0u8; 8];
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = std::fs::File::open(&path).unwrap();
        f.seek(SeekFrom::Start(off)).unwrap();
        f.read_exact(&mut word).unwrap();
    }
    assert!(k.current().is_some());
    t.seal_ingest().unwrap();
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(script_hash(&[0xd4]), Fk(900))])
        .unwrap();
    t.flush().unwrap();
    assert!(path.is_file(), "a new ingest file at the same path");
    patch(&path, off, &word);
    assert!(k.current().is_none());
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

fn strict_opts(min_creates: u32) -> ShCensusOpts {
    ShCensusOpts {
        min_creates,
        count_spends: false,
        walk_unstamped: false,
        large_key_spends: false,
        list_large_keys: false,
        group_creates: DEFAULT_GROUP_CREATES,
        strict: true,
    }
}

/// A sealed main shard 0 holding one key with one create, its `.val`, and
/// the byte offset of the key's word there.
fn one_main_key(dir: &Path) -> (ScriptHashTable, std::path::PathBuf, u64) {
    let t = four_shard_dir_table(dir);
    let mut s = t.pack_shard_session(0).unwrap();
    push_chain(&mut s, sh_prefix_key(0, 1), &[Fk(7)]);
    seal_session(&t, 0, s);
    t.flush().unwrap();
    let val = dir.join("scripthash.head").join("00.val");
    let bytes = std::fs::read(&val).unwrap();
    let at: Vec<u64> = bytes
        .chunks(8)
        .enumerate()
        .filter(|(_, w)| u64::from_le_bytes((*w).try_into().unwrap()) == 7)
        .map(|(i, _)| i as u64 * 8)
        .collect();
    assert_eq!(at.len(), 1, "one word holds the inline create");
    (t, val, at[0])
}

/// A word that reads the same twice and does not decode (mode 2).
const UNDECODABLE: u64 = 2 << 62 | 1;

/// A strict census reads a main-shard word again while two reads of it
/// differ, and counts it once they agree. A writer flips the word between
/// two inline creates; both count one create, so every census counts
/// exactly one whenever it reads a word that agreed with itself.
#[test]
fn a_strict_census_reads_a_changing_main_word_again() {
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tmp("sh-census-strict-unstable");
    let (t, val, off) = one_main_key(&dir);
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let writer = {
        let (stop, val) = (stop.clone(), val.clone());
        std::thread::spawn(move || {
            let mut f = std::fs::OpenOptions::new().write(true).open(&val).unwrap();
            let mut put = |w: u64| {
                f.seek(SeekFrom::Start(off)).unwrap();
                f.write_all(&w.to_le_bytes()).unwrap();
            };
            let mut w = 7u64;
            while !stop.load(Ordering::Acquire) {
                w = if w == 7 { 8 } else { 7 };
                put(w);
            }
            put(7);
        })
    };
    let mut runs = 0u32;
    let reread = loop {
        let c = sh_census(&dir, None, strict_opts(256), &mut |_| {}).unwrap();
        runs += 1;
        assert_eq!((c.creates, c.unknown), (1, 0), "run {runs}");
        if c.reread > 0 || runs == 2000 {
            break c.reread;
        }
    };
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    assert!(reread > 0, "no read of {runs} censuses met the writer");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A main-shard word that reads the same twice and does not decode is read
/// again [`BROKEN_TRIES`] times and then fails the strict census; one that
/// decodes before then is counted. Without strict it is `unknown`.
#[test]
fn a_strict_census_fails_on_a_broken_main_word() {
    let dir = tmp("sh-census-strict-broken");
    let (t, val, off) = one_main_key(&dir);
    patch(&val, off, &UNDECODABLE.to_le_bytes());
    assert!(rbitcoin_store::scripthash_layout::unpack8(UNDECODABLE).is_err());
    let loose = census(&dir, 256, false);
    assert_eq!((loose.creates, loose.unknown), (0, 1));
    let mut paces = 0u32;
    let err = rbitcoin_store::sh_census::sh_census_paced(
        &dir,
        None,
        strict_opts(256),
        &mut |_| {},
        &mut |_| {
            paces += 1;
            true
        },
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("head word does not decode"),
        "{err}"
    );
    assert!(paces >= rbitcoin_store::sh_census::BROKEN_TRIES - 1);

    let mut fixed = false;
    let c = rbitcoin_store::sh_census::sh_census_paced(
        &dir,
        None,
        strict_opts(256),
        &mut |_| {},
        &mut |_| {
            if !fixed {
                patch(&val, off, &7u64.to_le_bytes());
                fixed = true;
            }
            true
        },
    )
    .unwrap();
    assert!(fixed);
    assert_eq!((c.creates, c.unknown, c.reread), (1, 0, 1));
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A main shard with a `.val` and no pack commit fails a strict census;
/// without strict it is skipped and counted in `unsealed_shards`.
#[test]
fn a_strict_census_fails_on_a_main_shard_without_a_pack_commit() {
    let dir = tmp("sh-census-strict-unsealed");
    let (t, _val, _) = one_main_key(&dir);
    drop(t);
    std::fs::remove_file(dir.join("scripthash.head").join("00.packed")).unwrap();
    let loose = census(&dir, 256, false);
    assert_eq!((loose.creates, loose.unsealed_shards), (0, 1));
    let err = sh_census(&dir, None, strict_opts(256), &mut |_| {}).unwrap_err();
    assert!(
        err.to_string().contains("main shard without a pack commit"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A strict census reads the overflow layers again until a pass reads
/// every word: an ingest word that does not decode fails the pass, and the
/// pass after the word decodes again counts it. Without strict the census
/// stops after [`OVF_TRIES`] passes with the word `unknown`.
#[test]
fn a_strict_census_reads_the_overflow_until_every_word_reads() {
    let dir = tmp("sh-census-strict-ovf");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[0xd7]);
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(sh, Fk(9))])
        .unwrap();
    t.flush().unwrap();
    let key = rbitcoin_store::scripthash_layout::head_key_from_full(&sh);
    let ovf = rbitcoin_store::scripthash::ShFiles::CREATES.ovf_dir(&dir);
    let mut at = Vec::new();
    for e in std::fs::read_dir(&ovf).unwrap() {
        let p = e.unwrap().path();
        let bytes = std::fs::read(&p).unwrap();
        for (i, w) in bytes.windows(24).enumerate() {
            if w[..16] == key[..] && u64::from_le_bytes(w[16..].try_into().unwrap()) == 9 {
                at.push((p.clone(), i as u64 + 16));
            }
        }
    }
    assert_eq!(at.len(), 1, "one ingest record holds the key: {at:?}");
    let (path, off) = at.remove(0);
    patch(&path, off, &UNDECODABLE.to_le_bytes());
    let loose = census(&dir, 256, false);
    assert_eq!((loose.creates, loose.unknown), (0, 1));

    let failed = std::cell::Cell::new(0u32);
    let mut fixed = false;
    let c = rbitcoin_store::sh_census::sh_census_paced(
        &dir,
        None,
        strict_opts(256),
        &mut |line| {
            if line.contains("overflow changed during pass") {
                failed.set(failed.get() + 1);
            }
        },
        &mut |_| {
            if failed.get() >= 2 && !fixed {
                patch(&path, off, &9u64.to_le_bytes());
                fixed = true;
            }
            true
        },
    )
    .unwrap();
    assert!(fixed);
    assert_eq!(failed.get(), 2, "two passes met the broken word");
    assert_eq!((c.creates, c.unknown), (1, 0));
    assert!(!c.ovf_unstable);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}
