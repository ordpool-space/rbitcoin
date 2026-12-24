//! The read-only census against tables built through the store's own write
//! paths: every head layer, a concurrent writer, and no byte or timestamp
//! of the store changed.
use crate::scripthash::{four_shard_dir_table, push_chain, seal_session, sh_prefix_key};
use crate::testutil::tmp;
use rbitcoin_primitives::Fk;
use rbitcoin_store::file::RawWrites as _;
use rbitcoin_store::scripthash::{script_hash, ScriptHashRecord, ScriptHashTable};
use rbitcoin_store::sh_census::{
    sh_census_main_resumable, sh_census_main_shards, sh_census_overflow_paced, sorted_entries,
    LargeKey, ShCensus, ShCensusCheckpoints, ShCensusPos,
};
use rbitcoin_store::store::Store;
use rbitcoin_store::StoreError;
use std::path::Path;

/// The census of the main shards and then of the overflow layers, with
/// every large key in one list by create count.
fn census_paced(
    dir: &Path,
    min_creates: u32,
    progress: &mut dyn FnMut(&str),
    pace: &mut dyn FnMut(u64) -> bool,
) -> Result<ShCensus, StoreError> {
    let mut large: Vec<LargeKey> = Vec::new();
    let mut at = |_: &ShCensusPos, keys: Vec<LargeKey>| {
        large.extend(keys);
        Ok(true)
    };
    let mut cp = ShCensusCheckpoints {
        from: None,
        every_slots: 1 << 20,
        at: &mut at,
    };
    let main = sh_census_main_resumable(dir, min_creates, &mut cp, progress, &mut |r| {
        pace(r.read_bytes)
    })?;
    let mut c = sh_census_overflow_paced(dir, min_creates, progress, &mut |r| pace(r.read_bytes))?;
    c.keys += main.keys;
    c.creates += main.creates;
    c.walked_pages += main.walked_pages;
    c.reread += main.reread;
    c.large_keys.extend(large);
    c.large_keys.sort_by_key(|k| k.creates);
    Ok(c)
}

fn census(dir: &Path, min_creates: u32) -> ShCensus {
    census_paced(dir, min_creates, &mut |_| {}, &mut |_| true).unwrap()
}

fn sizes(c: &ShCensus) -> Vec<u32> {
    c.large_keys.iter().map(|k| k.creates).collect()
}

/// Overwrite bytes at `off` of a file the census reads.
fn patch(path: &Path, off: u64, bytes: &[u8]) {
    use std::io::{Seek, SeekFrom, Write};
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(off)).unwrap();
    f.write_all(bytes).unwrap();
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
    let c = census(dir, 256);
    assert_eq!(c.keys, all.len() as u64, "{what}: keys");
    assert_eq!(
        c.creates,
        counts.iter().map(|n| u64::from(*n)).sum::<u64>(),
        "{what}: creates"
    );
    assert_eq!(sizes(&c), [300, 600], "{what}: keys above 256");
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
    assert_eq!(sizes(&census(&dir, 1)), [2, 5, 300, 600]);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The ingest slots end before the `SHMX` footer. An ingest without a
/// footer is read to its last slot.
#[test]
fn census_reads_the_last_ingest_slot_and_no_footer() {
    use rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE;
    use rbitcoin_store::scripthash_mphf::MIX_FOOTER_LEN;

    let dir = tmp("sh-census-footer");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    fill(&t, 0);
    t.flush().unwrap();
    let key = census(&dir, 599).large_keys.remove(0);
    drop(t);
    let (path, word) = key.word();
    let mut slots = std::fs::read(path).unwrap();
    let footer = slots.split_off(slots.len() - MIX_FOOTER_LEN);
    assert_eq!(&footer[..4], b"SHMX");
    // The key's record trades places with the last slot.
    let last = slots.len() - SH_HEAD_SLOT_SIZE;
    for i in 0..SH_HEAD_SLOT_SIZE {
        slots.swap(word as usize - 16 + i, last + i);
    }
    for footer in [&footer[..], &[]] {
        std::fs::write(path, [&slots, footer].concat()).unwrap();
        let c = census(&dir, 256);
        assert_eq!((c.keys, sizes(&c)), (5, vec![300, 600]));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A directory entry that cannot be read fails the listing: a census that
/// left it out would return a count without its file.
#[test]
fn an_unreadable_directory_entry_is_an_error() {
    let entry = |name: &str| Ok(std::path::PathBuf::from(name));
    let dir = Path::new("scripthash.heads");
    let whole = sorted_entries(dir, [entry("b"), entry("a")].into_iter()).unwrap();
    assert_eq!(whole, [Path::new("a"), Path::new("b")]);
    let failed = Err(std::io::Error::other("entry not read"));
    let err = sorted_entries(dir, [entry("a"), failed].into_iter()).unwrap_err();
    let text = err.to_string();
    assert!(
        text.contains("scripthash.heads") && text.contains("entry not read"),
        "{text}"
    );
}

/// An ingest cut short is an error, not a census of the slots that are
/// left: without its last slot, inside a slot, inside the footer, with nothing
/// after the file header, and one slot past half the table, where a slot is in the place of
/// the footer. So is a whole table whose footer is damaged. Each case has its
/// own table and thread: the census waits between its tries.
#[test]
fn a_truncated_ingest_is_corrupt() {
    use rbitcoin_store::file::FILE_HEADER_LEN;
    use rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE;
    use rbitcoin_store::scripthash_mphf::MIX_FOOTER_LEN;

    type Damage = fn(&mut Vec<u8>, usize);
    let cases: [(&str, Damage); 6] = [
        ("last-slot", |b, slots| {
            b.truncate(slots - SH_HEAD_SLOT_SIZE)
        }),
        ("inside-a-slot", |b, slots| b.truncate(slots - 1)),
        ("inside-the-footer", |b, slots| b.truncate(slots + 1)),
        ("header-only", |b, _| b.truncate(FILE_HEADER_LEN)),
        ("past-half", |b, slots| {
            b.truncate(FILE_HEADER_LEN + (slots - FILE_HEADER_LEN) / 2 + SH_HEAD_SLOT_SIZE)
        }),
        ("footer", |b, slots| b[slots] ^= 0xff),
    ];
    std::thread::scope(|s| {
        for (name, damage) in cases {
            s.spawn(move || {
                let dir = tmp(&format!("sh-census-cut-{name}"));
                let t = ScriptHashTable::create_tiny(&dir).unwrap();
                fill(&t, 0);
                t.flush().unwrap();
                let key = census(&dir, 599).large_keys.remove(0);
                drop(t);
                let (path, _) = key.word();
                let mut bytes = std::fs::read(path).unwrap();
                let slots = bytes.len() - MIX_FOOTER_LEN;
                damage(&mut bytes, slots);
                std::fs::write(path, bytes).unwrap();
                let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap_err();
                assert!(
                    err.to_string().contains("ingest is not a whole slot table"),
                    "{name}: {err}"
                );
                let _ = std::fs::remove_dir_all(&dir);
            });
        }
    });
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
    {
        let s = Store::create_tiny(&dir).unwrap();
        let all = fill(&s.scripthash, 30);
        s.scripthash.seal_ingest().unwrap();
        s.scripthash
            .put_create_batch_append(&[ScriptHashRecord::from_fk(all[0], Fk(9000))])
            .unwrap();
        s.flush().unwrap();
    }
    let before = snapshot(&dir);
    assert_eq!(census(&dir, 256).keys, 35);
    assert_eq!(snapshot(&dir), before, "the census changed the store");
    // The store opens afterwards: no lock left behind.
    drop(Store::open_tiny(&dir).unwrap());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A census racing a writer that appends, seals, promotes, and flushes
/// never errors and never counts more creates than the writer had started
/// to write.
#[test]
fn census_beside_a_writer_never_fails_or_overcounts() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = tmp("sh-census-live");
    let t = std::sync::Arc::new(ScriptHashTable::create_tiny(&dir).unwrap());
    let claimed = std::sync::Arc::new(AtomicU64::new(0));
    // Censuses since one met the writer. The writer runs until there are
    // enough of them, then stops, so the last census can settle.
    let seen = std::sync::Arc::new(AtomicU64::new(0));
    // Seals of the writer: each changes the overflow file names.
    let seals = std::sync::Arc::new(AtomicU64::new(0));
    let writer = {
        let (t, claimed) = (t.clone(), claimed.clone());
        let (seen, seals) = (seen.clone(), seals.clone());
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
                    seals.fetch_add(1, Ordering::AcqRel);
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
    let rescans = std::cell::Cell::new(0u32);
    while !writer.is_finished() {
        let c = census_paced(
            &dir,
            256,
            &mut |line| {
                if line.contains("rescanning") {
                    rescans.set(rescans.get() + 1);
                }
            },
            // Until a census has met the writer, a read waits for its next
            // seal, so that pass sees the file names change.
            &mut |_| {
                let from = seals.load(Ordering::Acquire);
                while rescans.get() == 0
                    && seals.load(Ordering::Acquire) == from
                    && !writer.is_finished()
                {
                    std::thread::yield_now();
                }
                true
            },
        )
        .unwrap();
        let bound = claimed.load(Ordering::Acquire);
        assert!(c.creates <= bound, "{} > {bound}", c.creates);
        if rescans.get() > 0 {
            seen.fetch_add(1, Ordering::AcqRel);
        }
    }
    let written = writer.join().unwrap();
    assert!(rescans.get() > 0, "no census met the writer");
    assert_eq!(census(&dir, 256).creates, written, "every create");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_counts_packed_main_shards_and_the_overflow_beside_them() {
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
    let c = census(&dir, 256);
    assert_eq!(c.keys, 4);
    assert_eq!(c.creates, 8 + 600 + 3 + 1);
    assert_eq!(sizes(&c), [600]);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The resumable census of the main shards, cut after two checkpoints and
/// started again from the last position it reported, hands out every
/// large key of the main shards once, and the overflow census lists the
/// rest. Positions run in shard order and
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
    let want = [300u32, 301, 302, 303, 304, 305];
    assert_eq!(sizes(&census(&dir, 256)), want);
    let shards = sh_census_main_shards(&dir).unwrap();
    let names: Vec<&str> = shards.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["00", "01", "03"], "sealed shards only, in order");
    let slots = shards[0].val_bytes / 8;
    assert!(slots > 2, "{slots}");

    let mut got: Vec<u32> = Vec::new();
    let mut positions: Vec<ShCensusPos> = Vec::new();
    let mut at = |pos: &ShCensusPos, keys: Vec<LargeKey>| {
        got.extend(keys.iter().map(|k| k.creates));
        positions.push(pos.clone());
        Ok(!(pos.shard == "01" && pos.slot == 1))
    };
    let mut cp = ShCensusCheckpoints {
        from: None,
        every_slots: 1,
        at: &mut at,
    };
    let cut = sh_census_main_resumable(&dir, 256, &mut cp, &mut |_| {}, &mut |_| true);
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
    let mut at = |pos: &ShCensusPos, keys: Vec<LargeKey>| {
        got.extend(keys.iter().map(|k| k.creates));
        ends.push(pos.clone());
        Ok(true)
    };
    let mut cp = ShCensusCheckpoints {
        from,
        every_slots: 3,
        at: &mut at,
    };
    sh_census_main_resumable(&dir, 256, &mut cp, &mut |_| {}, &mut |_| true).unwrap();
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
    let ovf = sh_census_overflow_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap();
    got.extend(ovf.large_keys.iter().map(|k| k.creates));
    got.sort_unstable();
    assert_eq!(got, want, "every large key once");
    let _ = std::fs::remove_dir_all(&dir);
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
    let (mut sealed, mut rescans) = (false, 0);
    let mut progress = |line: &str| {
        if line.contains("overflow 000000 pass 1") {
            sealed = true;
            t.seal_ingest().unwrap();
        }
        if line.contains("rescanning") {
            rescans += 1;
        }
    };
    let c = census_paced(&dir, 256, &mut progress, &mut |_| true).unwrap();
    assert!(sealed);
    assert_eq!(rescans, 1);
    assert_eq!(c.keys, (all.len() + late.len()) as u64);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Distance between two fks of a list: each takes six bytes of a page, so
/// a few hundred creates fill one.
const WIDE: u64 = 1 << 36;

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
fn census_walks_extents_without_a_stamped_count() {
    let dir = tmp("sh-census-walk");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 0);
    // Batches of less than a page make the list grow page by page past its
    // extent.
    let wide = spread_key(&t, 1, 3000, WIDE, 300);
    let one_batch = spread_key(&t, 2, 1000, WIDE, 1000);
    t.flush().unwrap();
    let n_wide = t.create_count(&wide).unwrap();
    let n_one = t.create_count(&one_batch).unwrap();
    assert_eq!((n_wide, n_one), (3000, 1000));
    for sh in [&all[4], &wide, &one_batch] {
        unstamp(&t, sh);
    }
    t.flush().unwrap();
    let c = census(&dir, 2000);
    assert_eq!(c.creates, 1 + 2 + 5 + 300 + 600 + 3000 + 1000);
    assert_eq!(sizes(&c), [3000]);
    assert!(c.walked_pages > 3, "{}", c.walked_pages);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The walk of an extent without a stamped count is charged what it reads:
/// a whole window from the list's first page, though the list ends before
/// it, and the head word read again after it.
#[test]
fn a_walk_is_charged_the_window_it_reads() {
    let dir = tmp("sh-census-walk-bytes");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = spread_key(&t, 1, 1000, WIDE, 1000);
    spread_key(&t, 2, 45_000, WIDE, 45_000);
    t.flush().unwrap();
    let read = || {
        let mut read = 0;
        let c = census_paced(&dir, 2000, &mut |_| {}, &mut |n| {
            read = n;
            true
        })
        .unwrap();
        (read, c.walked_pages)
    };
    let (stamped, none) = read();
    unstamp(&t, &sh);
    t.flush().unwrap();
    let (walked, pages) = read();
    assert_eq!(none, 0);
    assert!((1..64).contains(&pages), "{pages}");
    assert_eq!(walked - stamped, (256 << 10) + 8);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The walk of a long extent without a stamped count calls the pacer after
/// each window it reads, and a pacer that ends the census there ends it as
/// cancelled, not as a list that does not read.
#[test]
fn a_walk_is_paced_and_can_be_cancelled() {
    const WINDOW: u64 = 256 << 10;
    let dir = tmp("sh-census-walk-pace");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = spread_key(&t, 2, 135_000, WIDE, 135_000);
    unstamp(&t, &sh);
    t.flush().unwrap();
    let mut at = vec![0];
    let c = census_paced(&dir, 2000, &mut |_| {}, &mut |n| {
        at.push(n);
        true
    })
    .unwrap();
    assert!(c.walked_pages > 3 * 64, "{}", c.walked_pages);
    assert!(
        at.windows(2).all(|w| w[1] < w[0] + 2 * WINDOW),
        "no two windows without a call: {at:?}"
    );
    let mut last = 0;
    let cut = census_paced(&dir, 2000, &mut |_| {}, &mut |n| {
        let go = n < last + WINDOW;
        last = n;
        go
    });
    assert!(matches!(cut, Err(StoreError::Cancelled(_))), "{cut:?}");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A census whose first two overflow passes meet a list that does not
/// read; `mend` then repairs it.
fn census_mended(dir: &Path, mend: impl Fn()) -> ShCensus {
    let failed = std::cell::Cell::new(0u32);
    let mut mended = false;
    let c = census_paced(
        dir,
        2000,
        &mut |line| {
            if line.contains("overflow changed during pass") {
                failed.set(failed.get() + 1);
            }
        },
        &mut |_| {
            if failed.get() == 2 && !mended {
                mend();
                mended = true;
            }
            true
        },
    )
    .unwrap();
    assert!(mended);
    assert_eq!(failed.get(), 2, "two passes met the broken list");
    c
}

/// A copied store whose file times do not follow the order the files were
/// written in: the census accepts an overflow that stays the same instead
/// of reading it without end.
#[test]
fn census_accepts_an_unchanged_overflow_whatever_its_times() {
    let dir = tmp("sh-census-copied");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 0);
    t.seal_ingest().unwrap();
    let more = script_hash(&[0xc9]);
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(more, Fk(5000))])
        .unwrap();
    t.flush().unwrap();
    drop(t);
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1);
    std::fs::File::options()
        .write(true)
        .open(
            rbitcoin_store::scripthash::ShFiles::CREATES
                .ovf_dir(&dir)
                .join("ingest"),
        )
        .unwrap()
        .set_modified(old)
        .unwrap();
    let passes = std::cell::Cell::new(0u32);
    let c = census_paced(
        &dir,
        1,
        &mut |line| {
            if line.contains("rescanning") {
                passes.set(passes.get() + 1);
            }
        },
        &mut |_| passes.get() < 10,
    )
    .expect("the census ends");
    assert_eq!(c.keys, all.len() as u64 + 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_reads_the_overflow_again_while_a_walk_is_broken() {
    let dir = tmp("sh-census-walk-broken");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let wide = spread_key(&t, 1, 3000, WIDE, 300);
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
    let good = first_page;
    first_page[0] = 0x7f;
    body.write_at(first, &first_page).unwrap();
    t.flush().unwrap();
    let c = census_mended(&dir, || {
        body.write_at(first, &good).unwrap();
        t.flush().unwrap();
    });
    assert_eq!((c.creates, sizes(&c)), (3000, vec![3000]));
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn census_does_not_count_a_walk_ending_on_another_list() {
    use rbitcoin_store::scripthash_pages::{
        sh_page_as_array, sh_page_first_off, sh_page_set_last, SH_PAGE_SIZE,
    };
    let dir = tmp("sh-census-walk-elsewhere");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let wide = spread_key(&t, 1, 2_100, WIDE, 1_050);
    let other = spread_key(&t, 2, 700, WIDE, 700);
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
    let good = page;
    let mut arr = *sh_page_as_array(&page).unwrap();
    sh_page_set_last(&mut arr, other_first).unwrap();
    body.write_at(wide_last, &arr).unwrap();
    t.flush().unwrap();
    let c = census_mended(&dir, || {
        body.write_at(wide_last, &good).unwrap();
        t.flush().unwrap();
    });
    assert_eq!((c.creates, sizes(&c)), (2_800, vec![2_100]));
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `first_create_fks` of the census's large keys reads the oldest page of a
/// list: the whole list of a slab, the first page of an extent.
#[test]
fn first_create_fks_is_the_head_of_the_list() {
    let dir = tmp("sh-census-first");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 0);
    let wide = spread_key(&t, 1, 3000, WIDE, 300);
    t.flush().unwrap();

    let c = census(&dir, 200);
    let mut keys: Vec<_> = c.large_keys.iter().collect();
    keys.sort_by_key(|k| k.creates);
    let lists = [(300, all[3]), (600, all[4]), (3000, wide)];
    assert_eq!(keys.len(), lists.len());
    for (k, (creates, sh)) in keys.iter().zip(lists) {
        assert_eq!(k.creates, creates);
        let first = k.first_create_fks().unwrap();
        let full = t.create_fks(&sh).unwrap();
        assert!(!first.is_empty());
        assert_eq!(first[..], full[..first.len()], "{creates} creates");
        assert_eq!(first.len() < full.len(), creates == 3000, "{creates}");
    }
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The census hands its read bytes to `pace` after each chunk, and a `pace`
/// that returns `false` ends it with `Cancelled`.
#[test]
fn paced_census_reports_its_reads_and_stops_on_false() {
    let dir = tmp("sh-census-pace");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let singles: Vec<_> = (0..300u64)
        .map(|i| ScriptHashRecord::from_fk(script_hash(&i.to_le_bytes()), Fk(i + 1)))
        .collect();
    t.put_create_batch_append(&singles).unwrap();
    spread_key(&t, 1, 3000, WIDE, 3000);
    t.flush().unwrap();
    let mut seen = Vec::new();
    let c = census_paced(&dir, 2000, &mut |_| {}, &mut |read| {
        seen.push(read);
        true
    })
    .unwrap();
    assert_eq!(sizes(&c), [3000]);
    assert!(seen.len() > 1, "{seen:?}");
    assert!(seen.windows(2).all(|w| w[0] <= w[1]), "{seen:?}");
    assert!(seen[0] > 0);
    let mut calls = 0;
    let err = census_paced(&dir, 2000, &mut |_| {}, &mut |_| {
        calls += 1;
        false
    })
    .unwrap_err();
    assert!(matches!(err, StoreError::Cancelled(_)), "{err}");
    assert_eq!(calls, 1);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The listed key of `sh`, from a full census at `min_creates`.
fn listed_key(dir: &Path, min_creates: u32, sh: &[u8; 32], t: &ScriptHashTable) -> LargeKey {
    t.flush().unwrap();
    let want = t.create_fks(sh).unwrap();
    census(dir, min_creates)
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
    // Wide apart, so that a page is nearly full with a few hundred.
    let put_wide = |fks: std::ops::Range<u64>| {
        let recs: Vec<_> = fks
            .map(|f| ScriptHashRecord::from_fk(ext, Fk(f * WIDE)))
            .collect();
        t.put_create_batch_append(&recs).unwrap();
    };
    put_wide(1..651);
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
    put_wide(651..851);
    t.flush().unwrap();
    assert_ne!(
        t.head_value(&ext).unwrap(),
        ext_was,
        "the extent grew a page"
    );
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
    let (path, off) = (k.word().0.to_path_buf(), k.word().1);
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

/// The census reads a main-shard word again while two reads of it
/// differ, and counts it once they agree. A writer flips the word between
/// two inline creates; both count one create, so every census counts
/// exactly one whenever it reads a word that agreed with itself. The writer
/// holds still from the census's first wait on, so the next read agrees.
#[test]
fn census_reads_a_changing_main_word_again() {
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tmp("sh-census-strict-unstable");
    let (t, val, off) = one_main_key(&dir);
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    // Held for each write, so none follows once the census has set it.
    let still = std::sync::Arc::new(std::sync::Mutex::new(false));
    let writer = {
        let (stop, still, val) = (stop.clone(), still.clone(), val.clone());
        std::thread::spawn(move || {
            let mut f = std::fs::OpenOptions::new().write(true).open(&val).unwrap();
            let mut put = |w: u64| {
                f.seek(SeekFrom::Start(off)).unwrap();
                f.write_all(&w.to_le_bytes()).unwrap();
            };
            let mut w = 7u64;
            while !stop.load(Ordering::Acquire) {
                let still = still.lock().unwrap();
                if !*still {
                    w = if w == 7 { 8 } else { 7 };
                    put(w);
                }
            }
            put(7);
        })
    };
    // The writer flips the word until a census has met it.
    let t0 = std::time::Instant::now();
    let (mut miscounted, mut met) = (None, false);
    while !met && miscounted.is_none() && t0.elapsed().as_secs() < 60 {
        *still.lock().unwrap() = false;
        let c = census_paced(&dir, 256, &mut |_| {}, &mut |_| {
            *still.lock().unwrap() = true;
            true
        })
        .unwrap();
        miscounted = (c.creates != 1).then_some(c.creates);
        met = c.reread > 0;
        assert!(c.reread <= 1, "read again {} times", c.reread);
    }
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    assert_eq!(miscounted, None);
    assert!(met, "no census met the writer");
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A main-shard word that reads the same twice and does not decode is read
/// again [`BROKEN_TRIES`] times and then fails the census; one that
/// decodes before then is counted.
#[test]
fn census_fails_on_a_broken_main_word() {
    let dir = tmp("sh-census-strict-broken");
    let (t, val, off) = one_main_key(&dir);
    patch(&val, off, &UNDECODABLE.to_le_bytes());
    assert!(rbitcoin_store::scripthash_layout::unpack8(UNDECODABLE).is_err());
    let mut paces = 0u32;
    let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| {
        paces += 1;
        true
    })
    .unwrap_err();
    assert!(
        err.to_string().contains("head word does not decode"),
        "{err}"
    );
    assert!(paces >= rbitcoin_store::sh_census::BROKEN_TRIES - 1);

    let mut fixed = false;
    let c = census_paced(&dir, 256, &mut |_| {}, &mut |_| {
        if !fixed {
            patch(&val, off, &7u64.to_le_bytes());
            fixed = true;
        }
        true
    })
    .unwrap();
    assert!(fixed);
    assert_eq!((c.creates, c.reread), (1, 1));
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A segment with fewer records than its header counts is read again, and
/// counted once it is whole.
#[test]
fn census_waits_for_a_segment_that_is_still_written() {
    let dir = tmp("sh-census-segment-in-writing");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let recs: Vec<_> = (1..=8u8)
        .map(|i| ScriptHashRecord::from_fk(script_hash(&[i]), Fk(u64::from(i))))
        .collect();
    t.put_create_batch_append(&recs).unwrap();
    t.seal_ingest().unwrap();
    t.flush().unwrap();
    drop(t);
    let segment = dir.join("scripthash.ovf").join("000000");
    let whole = std::fs::read(&segment).unwrap();
    std::fs::write(&segment, &whole[..whole.len() / 2]).unwrap();
    let c = census_mended(&dir, || std::fs::write(&segment, &whole).unwrap());
    assert_eq!(c.creates, 8);
    let _ = std::fs::remove_dir_all(&dir);
}

/// An overflow segment that stays shorter than its header counts is damaged,
/// and fails the census instead of leaving out the keys that are gone.
#[test]
fn census_fails_on_a_segment_shorter_than_its_count() {
    let dir = tmp("sh-census-short-segment");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let recs: Vec<_> = (1..=8u8)
        .map(|i| ScriptHashRecord::from_fk(script_hash(&[i]), Fk(u64::from(i))))
        .collect();
    t.put_create_batch_append(&recs).unwrap();
    t.seal_ingest().unwrap();
    t.flush().unwrap();
    drop(t);
    assert_eq!(census(&dir, 256).creates, 8);
    let segment = dir.join("scripthash.ovf").join("000000");
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&segment)
        .unwrap();
    f.set_len(f.metadata().unwrap().len() - 1).unwrap();
    let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap_err();
    assert!(
        err.to_string()
            .contains("segment shorter than its record count"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A segment without a whole header is read again, and one that stays so is
/// damaged and fails the census.
#[test]
fn census_reads_a_segment_without_a_header_again() {
    let dir = tmp("sh-census-headless-segment");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(script_hash(&[1]), Fk(1))])
        .unwrap();
    t.seal_ingest().unwrap();
    t.flush().unwrap();
    drop(t);
    let segment = dir.join("scripthash.ovf").join("000000");
    let whole = std::fs::read(&segment).unwrap();
    std::fs::write(&segment, b"").unwrap();
    let c = census_mended(&dir, || std::fs::write(&segment, &whole).unwrap());
    assert_eq!(c.creates, 1);
    std::fs::write(&segment, &whole[..31]).unwrap();
    let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap_err();
    assert!(err.to_string().contains("segment has no header"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `.val` whose length is not the slot count of its `.mphf` misses keys:
/// it fails the census, in a main shard and in the overflow.
#[test]
fn census_fails_on_a_val_of_another_length_than_its_slots() {
    let dir = tmp("sh-census-short-val");
    let (t, main, _) = one_main_key(&dir);
    drop(t);
    let l1 = dir.join("scripthash.ovf").join("000007.val");
    std::fs::create_dir_all(l1.parent().unwrap()).unwrap();
    let whole = std::fs::read(&main).unwrap();
    std::fs::copy(main.with_extension("mphf"), l1.with_extension("mphf")).unwrap();
    let half = whole.len() / 2;
    for (val, other, len) in [(&main, &l1, 0), (&main, &l1, half), (&l1, &main, 0)] {
        std::fs::write(other, &whole).unwrap();
        std::fs::write(val, &whole[..len]).unwrap();
        let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap_err();
        assert!(
            err.to_string().contains("not the length of its slots"),
            "{len}: {err}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// An overflow `.val` whose `.mphf` stays away fails the census after the
/// passes a writer gets, instead of being read again without end.
#[test]
fn census_fails_on_an_overflow_val_without_its_mphf() {
    let dir = tmp("sh-census-no-mphf");
    let (t, main, _) = one_main_key(&dir);
    drop(t);
    let l1 = dir.join("scripthash.ovf").join("000007.val");
    std::fs::create_dir_all(l1.parent().unwrap()).unwrap();
    std::fs::copy(&main, &l1).unwrap();
    let mut left = 40;
    let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| {
        left -= 1;
        left > 0
    })
    .unwrap_err();
    assert!(err.to_string().contains("head file is gone"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An overflow `.mphf` whose `.val` stays away is an L1 without its words:
/// the census fails instead of leaving the L1's keys out.
#[test]
fn census_fails_on_an_overflow_mphf_without_its_val() {
    let dir = tmp("sh-census-no-val");
    let (t, main, _) = one_main_key(&dir);
    drop(t);
    let l1 = dir.join("scripthash.ovf").join("000007.mphf");
    std::fs::create_dir_all(l1.parent().unwrap()).unwrap();
    std::fs::copy(main.with_extension("mphf"), &l1).unwrap();
    let mut rescans = 0;
    let err = census_paced(
        &dir,
        256,
        &mut |line| rescans += u32::from(line.contains("rescanning")),
        &mut |_| true,
    )
    .unwrap_err();
    assert!(err.to_string().contains("head file is gone"), "{err}");
    assert_eq!(rescans, 2, "a promotion gets two more passes");

    // The `.val` of a promotion arrives between two passes.
    let val = l1.with_extension("val");
    let c = census_paced(
        &dir,
        256,
        &mut |line| {
            if line.contains("rescanning") {
                std::fs::copy(&main, &val).unwrap();
            }
        },
        &mut |_| true,
    )
    .unwrap();
    assert_eq!(c.keys, 2, "the main shard's key and the L1's");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An ingest beside the segment it was sealed into holds the same keys. The
/// census accepts the two after its passes and lists each large list once.
#[test]
fn census_lists_a_key_of_two_overflow_layers_once() {
    let dir = tmp("sh-census-overlap");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    let all = fill(&t, 10);
    t.flush().unwrap();
    let ovf = rbitcoin_store::scripthash::ShFiles::CREATES.ovf_dir(&dir);
    let ingest = std::fs::read(ovf.join("ingest")).unwrap();
    let once = sizes(&census(&dir, 1));
    assert!(once.len() > 1);
    t.seal_ingest().unwrap();
    t.flush().unwrap();
    drop(t);
    std::fs::write(ovf.join("ingest"), &ingest).unwrap();
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1);
    std::fs::File::options()
        .write(true)
        .open(ovf.join("ingest"))
        .unwrap()
        .set_modified(old)
        .unwrap();
    let c = census(&dir, 1);
    assert_eq!(c.keys, 2 * all.len() as u64, "both layers are read");
    assert_eq!(sizes(&c), once);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A sealed segment gets its name only when it is whole: a seal that cannot
/// write leaves none, so the census reads no segment that is still written.
#[test]
fn a_seal_that_cannot_write_leaves_no_segment() {
    let dir = tmp("sh-seal-whole");
    let t = ScriptHashTable::create_tiny(&dir).unwrap();
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(script_hash(&[1]), Fk(1))])
        .unwrap();
    let ovf = dir.join("scripthash.ovf");
    // The staging name is taken by a directory.
    std::fs::create_dir_all(ovf.join("000000.tmp")).unwrap();
    t.seal_ingest().unwrap_err();
    assert!(!ovf.join("000000").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A main shard with a `.val` and no pack commit fails the census.
#[test]
fn census_fails_on_a_main_shard_without_a_pack_commit() {
    let dir = tmp("sh-census-strict-unsealed");
    let (t, _val, _) = one_main_key(&dir);
    drop(t);
    std::fs::remove_file(dir.join("scripthash.head").join("00.packed")).unwrap();
    let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap_err();
    assert!(
        err.to_string().contains("main shard without a pack commit"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A main shard with a pack commit and no `.val` fails the census and the
/// list of shards, instead of leaving out the shard's keys.
#[test]
fn census_fails_on_a_packed_main_shard_without_its_val() {
    let dir = tmp("sh-census-strict-no-val");
    let (t, val, _) = one_main_key(&dir);
    drop(t);
    std::fs::remove_file(val).unwrap();
    let gone = "head file is gone";
    let err = census_paced(&dir, 256, &mut |_| {}, &mut |_| true).unwrap_err();
    assert!(err.to_string().contains(gone), "{err}");
    let err = sh_census_main_shards(&dir).unwrap_err();
    assert!(err.to_string().contains(gone), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A table with one key, its create 9 inline in the overflow ingest: the
/// ingest file and the offset of the key's word.
fn one_ingest_key(dir: &Path) -> (ScriptHashTable, std::path::PathBuf, u64) {
    let t = ScriptHashTable::create_tiny(dir).unwrap();
    let sh = script_hash(&[0xd7]);
    t.put_create_batch_append(&[ScriptHashRecord::from_fk(sh, Fk(9))])
        .unwrap();
    t.flush().unwrap();
    let key = rbitcoin_store::scripthash_layout::head_key_from_full(&sh);
    let ovf = rbitcoin_store::scripthash::ShFiles::CREATES.ovf_dir(dir);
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
    (t, path, off)
}

/// An overflow word that reads the same twice and does not decode in
/// [`BROKEN_TRIES`] passes after each other fails the census, as one in a
/// main shard does.
#[test]
fn census_fails_on_an_overflow_word_that_stays_broken() {
    let dir = tmp("sh-census-strict-ovf-broken");
    let (t, path, off) = one_ingest_key(&dir);
    patch(&path, off, &UNDECODABLE.to_le_bytes());
    let passes = std::cell::Cell::new(0u32);
    let err = census_paced(
        &dir,
        256,
        &mut |line| {
            if line.contains("overflow ingest pass") {
                passes.set(passes.get() + 1);
            }
        },
        &mut |_| passes.get() < 2 * rbitcoin_store::sh_census::BROKEN_TRIES,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("head word does not decode"),
        "{err}"
    );
    assert_eq!(passes.get(), rbitcoin_store::sh_census::BROKEN_TRIES);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The census reads the overflow layers again until a pass reads
/// every word: an ingest word that does not decode fails the pass, and the
/// pass after the word decodes again counts it.
#[test]
fn census_reads_the_overflow_until_every_word_reads() {
    let dir = tmp("sh-census-strict-ovf");
    let (t, path, off) = one_ingest_key(&dir);
    patch(&path, off, &UNDECODABLE.to_le_bytes());

    let failed = std::cell::Cell::new(0u32);
    let mut fixed = false;
    let c = census_paced(
        &dir,
        256,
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
    assert_eq!(c.creates, 1);
    drop(t);
    let _ = std::fs::remove_dir_all(&dir);
}
