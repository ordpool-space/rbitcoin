use rbitcoin_primitives::{Fk, TableKind};
use rbitcoin_store::error::StoreError;
use rbitcoin_store::file::RawWrites as _;
use rbitcoin_store::file::TableFile;
use rbitcoin_store::scripthash::{
    pop_free_head, read_alloc_header, write_alloc_header, AllocState,
};
use rbitcoin_store::scripthash_layout::{slab_bytes, SH_MAX_CLASS, SH_PREFIX_PAGE};
use rbitcoin_store::scripthash_pages::SH_FLAG_BIT;
use rbitcoin_store::scripthash_slabs::*;

fn encode_stream(fks: &[u64]) -> Result<Vec<u8>, StoreError> {
    let mut out = vec![0u8; fks.len().saturating_mul(10).max(1)];
    let n = encode_fk_delta_stream_into(&mut out, fks)?;
    out.truncate(n);
    Ok(out)
}

fn decode_stream(buf: &[u8], n: usize) -> Result<Vec<Fk>, StoreError> {
    let mut out = Vec::new();
    decode_fk_delta_stream_into(buf, n, &mut out)?;
    Ok(out)
}

fn encode_slab(fks: &[u64]) -> Result<Vec<u8>, StoreError> {
    let mut out = vec![0u8; 2 + fks.len().saturating_mul(10).max(1)];
    let n = encode_slab_payload_into(&mut out, fks)?;
    out.truncate(n);
    Ok(out)
}

fn decode_slab(buf: &[u8]) -> Result<Vec<Fk>, StoreError> {
    let mut out = Vec::new();
    decode_slab_payload_into(buf, &mut out)?;
    Ok(out)
}

#[test]
fn alloc_header_rejects_a_free_head_past_bump() {
    let dir = rbitcoin_store::testutil::fresh_path("sh-alloc-range");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("scripthash.body");
    let file = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    file.set_logical_len(SH_PREFIX_PAGE as u64).unwrap();
    let mut state = AllocState {
        live_count: 0,
        bump: SH_PREFIX_PAGE as u64,
        free_head: [0u64; SH_MAX_CLASS as usize + 1],
    };
    state.free_head[0] = state.bump.saturating_add(8);
    write_alloc_header(&file.batch().sync().unwrap(), &state).unwrap();
    match read_alloc_header(&file) {
        Err(StoreError::Corrupt(_)) => {}
        Ok((_, version)) => {
            panic!("out-of-range free head must be Corrupt, read version {version}")
        }
        Err(other) => panic!("out-of-range free head must be Corrupt, got {other}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A free head whose slab ends on the bump is inside the body.
#[test]
fn alloc_header_accepts_a_free_head_that_ends_on_the_bump() {
    let dir = rbitcoin_store::testutil::fresh_path("sh-alloc-fit");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("scripthash.body");
    let file = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    let bump = (SH_PREFIX_PAGE as u64).saturating_add(slab_bytes(0));
    file.set_logical_len(bump).unwrap();
    let mut state = AllocState {
        live_count: 1,
        bump,
        free_head: [0u64; SH_MAX_CLASS as usize + 1],
    };
    state.free_head[0] = SH_PREFIX_PAGE as u64;
    write_alloc_header(&file.batch().sync().unwrap(), &state).unwrap();
    let (got, _) = read_alloc_header(&file).unwrap();
    assert_eq!(got.free_head[0], SH_PREFIX_PAGE as u64);
    assert_eq!(got.bump, bump);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn alloc_header_rejects_a_bump_outside_the_body() {
    let dir = rbitcoin_store::testutil::fresh_path("sh-alloc-bump");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("scripthash.body");
    let file = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    file.set_logical_len(8192).unwrap();
    let state = AllocState {
        live_count: 0,
        bump: 8,
        free_head: [0u64; SH_MAX_CLASS as usize + 1],
    };
    write_alloc_header(&file.batch().sync().unwrap(), &state).unwrap();
    match read_alloc_header(&file) {
        Err(StoreError::Corrupt(msg)) => assert!(msg.contains("bump"), "{msg}"),
        Ok(_) => panic!("bump below the prefix must be Corrupt"),
        Err(other) => panic!("bump below the prefix must be Corrupt, got {other}"),
    }
    let state = AllocState {
        live_count: 0,
        bump: 9000,
        free_head: [0u64; SH_MAX_CLASS as usize + 1],
    };
    write_alloc_header(&file.batch().sync().unwrap(), &state).unwrap();
    match read_alloc_header(&file) {
        Err(StoreError::Corrupt(msg)) => assert!(msg.contains("bump"), "{msg}"),
        Ok(_) => panic!("bump past the body must be Corrupt"),
        Err(other) => panic!("bump past the body must be Corrupt, got {other}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pop_free_head_rejects_an_out_of_range_head() {
    let dir = rbitcoin_store::testutil::fresh_path("sh-free-head");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("scripthash.body");
    let file = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    file.set_logical_len(8192).unwrap();
    let mut heads = [0u64; SH_MAX_CLASS as usize + 1];
    heads[0] = 8;
    match pop_free_head(&file, &mut heads, 0, 8192) {
        Err(StoreError::Corrupt(msg)) => assert!(msg.contains("free head"), "{msg}"),
        Ok(_) => panic!("a free head below the prefix must be Corrupt"),
        Err(other) => panic!("a free head below the prefix must be Corrupt, got {other}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn slab_class_picks_smallest_fit_and_slack() {
    assert_eq!(slab_class_for_n_fks(0), None);
    assert_eq!(slab_class_for_n_fks(1), None);
    assert_eq!(slab_class_for_n_fks(2), Some(0));
    assert_eq!(slab_class_for_n_fks(3), Some(0));
    assert_eq!(slab_class_for_n_fks(4), Some(0));
    assert_eq!(slab_class_for_n_fks(5), Some(1));
    assert_eq!(slab_class_for_n_fks(8), Some(1));
    assert_eq!(slab_class_for_n_fks(9), Some(2));
    assert_eq!(slab_class_for_n_fks(256), Some(6));
    assert_eq!(slab_class_for_n_fks(257), None);
    assert_eq!(slab_class_for_n_fks_with_slack(4), Some(1));
    assert_eq!(slab_class_for_n_fks_with_slack(256), Some(6));
    let five: Vec<u64> = (1..=5u64).collect();
    let packed = encode_slab(&five).unwrap();
    assert_eq!(slab_class_for_packed_len(packed.len()), Some(0));
    let two = [1u64, 2];
    let packed2 = encode_slab(&two).unwrap();
    assert_eq!(slab_bytes(0), 16);
    assert_eq!(slab_class_for_packed_len(packed2.len()), Some(0));
    assert!(
        packed2.len() as u64 <= slab_bytes(0),
        "2-fk ULEB must fit class 0 16 B (len={})",
        packed2.len()
    );
    let three_hundred: Vec<u64> = (1..=300u64).collect();
    let packed = encode_slab(&three_hundred).unwrap();
    let class = slab_class_for_packed_len(packed.len()).expect("300 tight deltas fit a slab");
    assert!(class <= 5, "class={class} packed={}", packed.len());
    assert_eq!(slab_class_for_packed_len(0), None);
    assert_eq!(slab_class_for_packed_len(2049), None);
}

#[test]
fn fk_delta_stream_roundtrip_and_packed_len() {
    let cases: &[&[u64]] = &[
        &[],
        &[1],
        &[3, 4, 5, 7],
        &[1_000_000_000, 1_000_000_003, 1_000_000_010],
        &[10, 11, 12, 13, 14, 15, 16, 20],
    ];
    for raw in cases {
        let fks: Vec<Fk> = raw.iter().copied().map(Fk).collect();
        let stream = encode_stream(raw).unwrap();
        assert!(
            stream.len() <= 8 * fks.len() || fks.is_empty(),
            "packed length {} > 8×n={}",
            stream.len(),
            fks.len()
        );
        let got = decode_stream(&stream, fks.len()).unwrap();
        assert_eq!(got, fks);
        let mut into = Vec::new();
        decode_fk_delta_stream_into(&stream, fks.len(), &mut into).unwrap();
        assert_eq!(into, got);
        let slab = encode_slab(raw).unwrap();
        assert_eq!(decode_slab(&slab).unwrap(), fks);
        let mut slab_got = Vec::new();
        decode_slab_payload_into(&slab, &mut slab_got).unwrap();
        assert_eq!(slab_got, fks);
        assert_eq!(slab.len(), 2 + stream.len());
        let mut stream_into = vec![0u8; raw.len().saturating_mul(10).max(1)];
        let sn = encode_fk_delta_stream_into(&mut stream_into, raw).unwrap();
        assert_eq!(&stream_into[..sn], stream.as_slice());
        let mut slab_into = vec![0u8; 2 + raw.len().saturating_mul(10).max(1)];
        let pn = encode_slab_payload_into(&mut slab_into, raw).unwrap();
        assert_eq!(&slab_into[..pn], slab.as_slice());
    }
    assert!(encode_stream(&[5, 5]).is_err());
    assert!(encode_stream(&[0]).is_err());
    assert!(encode_stream(&[SH_FLAG_BIT | 1]).is_err());
    assert!(encode_stream(&[1, SH_FLAG_BIT | 2]).is_err());
    assert!(decode_stream(&[0x00], 1).is_err());
    let mut flagged = Vec::new();
    rbitcoin_primitives::write_uleb128(&mut flagged, SH_FLAG_BIT);
    assert!(decode_stream(&flagged, 1).is_err());
    assert!(decode_stream(&[0x01, 0x00], 2).is_err());
    assert!(decode_slab(&[0]).is_err());
    assert!(decode_stream(&[], 0).unwrap().is_empty());
    let mut keep = vec![Fk(99)];
    decode_fk_delta_stream_into(&[], 0, &mut keep).unwrap();
    assert_eq!(keep, vec![Fk(99)]);
    assert!(decode_slab_payload_into(&[0], &mut Vec::new()).is_err());
}

/// encode_slab_payload_into used/dest bounds the encode path already reaches.
#[test]
fn encode_slab_payload_used_and_dest_bounds() {
    let over: Vec<u64> = vec![0; (u16::MAX as usize) + 1];
    match encode_slab_payload_into(&mut [0u8; 8], &over) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("used overflow"), "{m}"),
        other => panic!("u16::MAX+1 must be used overflow, got {other:?}"),
    }
    let mut at_max = vec![0u8; 2];
    let n = u16::MAX as usize;
    let many: Vec<u64> = (1..=n as u64).collect();
    match encode_slab_payload_into(&mut at_max, &many) {
        Err(StoreError::Corrupt(m)) => {
            assert!(
                !m.contains("used overflow"),
                "u16::MAX must pass the used check: {m}"
            );
        }
        Ok(_) => {}
        _ => {}
    }
    match encode_slab_payload_into(&mut [], &[1u64]) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("dest short"), "{m}"),
        other => panic!("empty dest must be dest short, got {other:?}"),
    }
    match encode_slab_payload_into(&mut [0u8; 1], &[1u64]) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("dest short"), "{m}"),
        other => panic!("1-byte dest must be dest short, got {other:?}"),
    }
    let mut two = [0u8; 2];
    assert_eq!(encode_slab_payload_into(&mut two, &[]).unwrap(), 2);
}

#[test]
fn popped_free_link_out_of_range_is_corrupt() {
    let dir = rbitcoin_store::testutil::fresh_path("sh-free-link");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("scripthash.body");
    let file = TableFile::create(&path, TableKind::ScriptHash).unwrap();
    file.set_logical_len(8192).unwrap();
    let mut state = AllocState {
        live_count: 0,
        bump: 8192,
        free_head: [0u64; SH_MAX_CLASS as usize + 1],
    };
    state.free_head[0] = 4096;
    write_alloc_header(&file.batch().sync().unwrap(), &state).unwrap();
    file.write_at(4096, &8200u64.to_le_bytes()).unwrap();
    let mut heads = state.free_head;
    match pop_free_head(&file, &mut heads, 0, 8192) {
        Err(StoreError::Corrupt(_)) => {}
        Ok(_) => panic!("an out-of-range next link must be Corrupt"),
        Err(e) => panic!("an out-of-range next link must be Corrupt, got {e}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A side-file pack is a raw delta stream. The body `u16` prefix cannot name
/// this many fks, so the count lives beside the slab.
#[test]
#[allow(clippy::cognitive_complexity)] // one side-file round trip past the u16 prefix
fn utxo_side_file_roundtrips_past_65535_fks() {
    use rbitcoin_store::scripthash::{ScriptHashTable, SH_UTXO_FILE};
    use rbitcoin_store::scripthash_layout::{unpack8, ShHeadValue, SH_PREFIX_PAGE};
    use rbitcoin_store::HeadScale;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-side");
    let table = ScriptHashTable::create_tiny(&dir).unwrap();
    let marker = dir.join(SH_UTXO_FILE);
    std::fs::File::create(&marker).unwrap();
    assert_eq!(std::fs::metadata(&marker).unwrap().len(), 0);
    let body_before = table.bodies[0].logical_len();
    let ovf_before = table.ovf_body.as_ref().unwrap().logical_len();

    let wide: Vec<u64> = (1..=100_000).collect();
    match encode_slab_payload_into(&mut [0u8; 8], &wide) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("used overflow"), "{m}"),
        other => panic!("100_000 fks must not fit a u16 slab prefix, got {other:?}"),
    }

    let placed = table.write_utxo_side_pack(&wide).unwrap();
    assert!((8..=24).contains(&placed.class), "class {}", placed.class);
    assert_eq!(placed.ckpt_len, 100_000);
    match unpack8(placed.pack8).unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert_eq!(class, placed.class);
            assert_eq!(used, 2);
            assert_eq!(off, placed.off);
        }
        other => panic!("side pack must be a slab with used 2, got {other:?}"),
    }
    assert_eq!(table.bodies[0].logical_len(), body_before);
    assert_eq!(table.ovf_body.as_ref().unwrap().logical_len(), ovf_before);

    let utxo_path = dir.join(SH_UTXO_FILE);
    let bytes = std::fs::read(&utxo_path).unwrap();
    let at = placed.off as usize;
    assert!(bytes.len() > at + 1, "payload must sit in scripthash.utxo");
    assert_eq!(bytes[at], 0x01, "fk 1 is a raw uleb, not a u16 length");
    assert_eq!(
        bytes[at + 1],
        0x01,
        "the next byte is the delta, not a prefix"
    );

    let back = table
        .read_utxo_side_pack(placed.class, placed.off, placed.ckpt_len)
        .unwrap();
    assert_eq!(back.len(), 100_000);
    assert_eq!(back[0].0, 1);
    assert_eq!(back[99_999].0, 100_000);

    match table.read_utxo_side_pack(placed.class, placed.off, placed.ckpt_len + 1) {
        Err(StoreError::Corrupt(_)) => {}
        other => panic!("a count the stream does not hold must be Corrupt, got {other:?}"),
    }
    let again = table
        .read_utxo_side_pack(placed.class, placed.off, placed.ckpt_len)
        .unwrap();
    assert_eq!(again.len(), 100_000);

    let band: Vec<u64> = (1..=200).collect();
    let small = table.write_utxo_side_pack(&band).unwrap();
    assert_eq!(small.class, 8, "200 fks stay one class-8 side blob");
    assert_eq!(small.ckpt_len, 200);
    match unpack8(small.pack8).unwrap() {
        ShHeadValue::Slab { class, used, .. } => {
            assert_eq!(class, 8);
            assert_eq!(used, 2);
        }
        other => panic!("class-8 band must be a slab, got {other:?}"),
    }
    let got = table
        .read_utxo_side_pack(small.class, small.off, small.ckpt_len)
        .unwrap();
    assert_eq!(got.len(), 200);
    assert_eq!(got[199].0, 200);
    assert_ne!(small.off, placed.off);

    drop(table);
    let utxo = TableFile::open(&utxo_path, TableKind::ScriptHash).unwrap();
    let (state, ver) = read_alloc_header(&utxo).unwrap();
    assert_eq!(ver, 3);
    assert_eq!(state.live_count, 2);
    assert!(state.bump > SH_PREFIX_PAGE as u64);

    let reopened = ScriptHashTable::open_with_scale(&dir, HeadScale::Tiny).unwrap();
    let persisted = reopened
        .read_utxo_side_pack(placed.class, placed.off, placed.ckpt_len)
        .unwrap();
    assert_eq!(persisted.len(), 100_000);
    assert_eq!(persisted[99_999].0, 100_000);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A rebuild removes the side file. The next install creates it again.
#[test]
fn rebuild_drops_the_utxo_side_file() {
    use rbitcoin_primitives::Fk;
    use rbitcoin_store::scripthash::{mark_sh_rebuild, SH_UTXO_FILE};
    use rbitcoin_store::scripthash_pages::ShHistoryStats;
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-wipe");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: 1,
        funded_txo_sum: 1,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    store
        .scripthash
        .install_history(&[0x41; 32], &rows, n, &stats, None)
        .unwrap();
    let band: Vec<u64> = (1..=200).collect();
    store.scripthash.write_utxo_side_pack(&band).unwrap();
    assert!(store.scripthash.utxo_side_exists());
    assert!(dir.join(SH_UTXO_FILE).is_file());

    store.scripthash.reset_all_bodies().unwrap();
    assert!(!store.scripthash.utxo_side_exists());
    assert!(!dir.join(SH_UTXO_FILE).exists());

    store
        .scripthash
        .install_history(&[0x42; 32], &rows, n, &stats, None)
        .unwrap();
    assert!(store.scripthash.utxo_side_exists());
    assert_synced_utxo_side(&dir);
    drop(store);

    let store = rbitcoin_store::Store::create_tiny(dir.join("rebuild")).unwrap();
    let rebuild = dir.join("rebuild");
    std::fs::File::create(rebuild.join(SH_UTXO_FILE)).unwrap();
    mark_sh_rebuild(&rebuild).unwrap();
    drop(store);
    let store = rbitcoin_store::Store::open_tiny(&rebuild).unwrap();
    assert!(!rebuild.join(SH_UTXO_FILE).exists());
    assert!(!store.scripthash.utxo_side_exists());
    let _ = std::fs::remove_dir_all(&dir);
}

fn assert_synced_utxo_side(dir: &std::path::Path) {
    use rbitcoin_store::scripthash::SH_UTXO_FILE;
    use rbitcoin_store::scripthash_layout::SH_PREFIX_PAGE;
    let len = std::fs::metadata(dir.join(SH_UTXO_FILE)).unwrap().len();
    assert!(
        len >= SH_PREFIX_PAGE as u64,
        "the history mark is preceded by a SHAL scripthash.utxo, len {len}"
    );
}

/// `ensure_utxo_side` (called by `install_history`) creates `scripthash.utxo`
/// with a synced allocator header. `persist_all_allocs` rewrites that header
/// from the in-process allocator, and `flush_all_bodies` includes the file.
#[test]
fn ensure_utxo_side_persists_the_utxo_side_allocator() {
    use rbitcoin_primitives::Fk;
    use rbitcoin_store::scripthash::SH_UTXO_FILE;
    use rbitcoin_store::scripthash_pages::ShHistoryStats;
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    use std::io::{Seek, SeekFrom, Write};

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-side-persist");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: 1,
        funded_txo_sum: 1,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    store
        .scripthash
        .install_history(&[0x61; 32], &rows, n, &stats, None)
        .unwrap();
    assert_synced_utxo_side(&dir);
    let band: Vec<u64> = (1..=200).collect();
    store.scripthash.write_utxo_side_pack(&band).unwrap();
    let path = dir.join(SH_UTXO_FILE);
    let before = std::fs::read(&path).unwrap();
    // Alloc bump sits 16 bytes into the SHAL region, which itself starts
    // after the 16-byte file header.
    const BUMP_AT: usize = 32;
    assert_ne!(&before[BUMP_AT..BUMP_AT + 8], &1u64.to_le_bytes());
    let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start(BUMP_AT as u64)).unwrap();
    file.write_all(&1u64.to_le_bytes()).unwrap();
    file.sync_all().unwrap();
    drop(file);
    store.scripthash.persist_all_allocs().unwrap();
    store.scripthash.flush_all_bodies().unwrap();
    let after = std::fs::read(&path).unwrap();
    assert_eq!(
        &after[BUMP_AT..BUMP_AT + 8],
        &before[BUMP_AT..BUMP_AT + 8],
        "persist rewrites the side-file allocator header"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// 256 create fks stay in a body slab. 257 spills to the side file and stays
/// there through 200. 128 returns to a body slab.
#[test]
#[allow(clippy::cognitive_complexity)] // spill at 257, stay through 200, return at 128
fn utxo_storage_band_spills_at_257_and_returns_at_128() {
    use rbitcoin_primitives::Fk;
    use rbitcoin_store::scripthash::SH_UTXO_FILE;
    use rbitcoin_store::scripthash_layout::{unpack8, ShHeadValue};
    use rbitcoin_store::scripthash_pages::ShHistoryStats;
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-band");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: 1,
        funded_txo_sum: 1,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    let key = [0x51; 32];
    store
        .scripthash
        .install_history(&key, &rows, n, &stats, None)
        .unwrap();
    let creates = store.scripthash.entry_count();
    let body_at_history = store.scripthash.ovf_file().logical_len();
    let utxo = dir.join(SH_UTXO_FILE);
    assert_synced_utxo_side(&dir);
    let side_at_history = std::fs::metadata(&utxo).unwrap().len();

    let packed = |store: &rbitcoin_store::Store, n_fks: u64| {
        let fks: Vec<u64> = (1..=n_fks).collect();
        store
            .scripthash
            .replace_utxo_checkpoint(&key, &fks, n_fks, 7, n_fks as u32)
            .unwrap();
        store.scripthash.read_utxo_checkpoint(&key).unwrap()
    };

    let at_256 = packed(&store, 256);
    assert!(!at_256.side_file, "256 fks stay in the body");
    assert!(
        at_256.class.unwrap() <= 7,
        "class {}",
        at_256.class.unwrap()
    );
    assert_eq!(at_256.ckpt_len, 256);
    assert_eq!(at_256.fks.len(), 256);
    assert_eq!(at_256.fks[255].0, 256);
    match unpack8(at_256.pack8).unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert!(class <= 7);
            assert_eq!(used, 256);
            assert_eq!(off, at_256.off);
        }
        other => panic!("256 fks must be a body slab, got {other:?}"),
    }
    assert_eq!(
        std::fs::metadata(&utxo).unwrap().len(),
        side_at_history,
        "a body pack does not extend scripthash.utxo"
    );
    let body_at_256 = store.scripthash.ovf_file().logical_len();
    assert!(body_at_256 > body_at_history);
    let mut prefix = [0u8; 2];
    store
        .scripthash
        .ovf_file()
        .read_at(at_256.off, &mut prefix)
        .unwrap();
    assert_eq!(
        u16::from_le_bytes(prefix),
        256,
        "body slab keeps the u16 count"
    );
    assert_eq!(store.scripthash.history_stats(&key).unwrap(), Some(stats));
    assert_eq!(store.scripthash.entry_count(), creates);

    let at_257 = packed(&store, 257);
    assert!(at_257.side_file, "257 fks spill to scripthash.utxo");
    assert!(at_257.class.unwrap() >= 8);
    assert_eq!(at_257.ckpt_len, 257);
    assert_eq!(at_257.fks.len(), 257);
    assert_eq!(at_257.fks[256].0, 257);
    match unpack8(at_257.pack8).unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert!(class >= 8);
            assert_eq!(used, 2);
            assert_eq!(off, at_257.off);
        }
        other => panic!("257 fks must be a side slab, got {other:?}"),
    }
    assert_eq!(store.scripthash.ovf_file().logical_len(), body_at_256);
    let side_bytes = std::fs::read(&utxo).unwrap();
    assert_eq!(
        side_bytes[at_257.off as usize], 0x01,
        "side stream has no u16 prefix"
    );
    assert_eq!(store.scripthash.entry_count(), creates);

    let at_200 = packed(&store, 200);
    assert!(at_200.side_file, "200 fks stay in the side file");
    assert_eq!(at_200.class.unwrap(), 8);
    assert_eq!(at_200.ckpt_len, 200);
    assert_eq!(at_200.fks.len(), 200);
    assert_eq!(at_200.fks[199].0, 200);
    match unpack8(at_200.pack8).unwrap() {
        ShHeadValue::Slab { used, class, .. } => {
            assert_eq!(class, 8);
            assert_eq!(used, 2);
        }
        other => panic!("200 fks must stay a class-8 side slab, got {other:?}"),
    }
    assert_ne!(at_200.off, at_257.off);
    assert_eq!(store.scripthash.ovf_file().logical_len(), body_at_256);

    let at_128 = packed(&store, 128);
    assert!(!at_128.side_file, "128 fks return to a body slab");
    assert!(at_128.class.unwrap() <= 7);
    assert_eq!(at_128.ckpt_len, 128);
    assert_eq!(at_128.fks.len(), 128);
    assert_eq!(at_128.fks[127].0, 128);
    match unpack8(at_128.pack8).unwrap() {
        ShHeadValue::Slab { class, used, off } => {
            assert!(class <= 7);
            assert_eq!(used, 128);
            assert_eq!(off, at_128.off);
        }
        other => panic!("128 fks must be a body slab, got {other:?}"),
    }
    assert!(store.scripthash.ovf_file().logical_len() > body_at_256);
    assert_eq!(store.scripthash.history_stats(&key).unwrap(), Some(stats));
    assert_eq!(store.scripthash.entry_count(), creates);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Enter and drop are different lines. `track_max == 0` drops only the
/// absolute clause. `1A1z` stays out because `U * 4` is not below `N`.
#[test]
fn utxo_track_band_hysteresis() {
    use rbitcoin_store::scripthash::{utxo_track_keeps_pack, SH_UTXO_TRACK_MAX_DEFAULT};
    let max = SH_UTXO_TRACK_MAX_DEFAULT;
    assert_eq!(max, 1024);
    // 1A1z: 84086 live outputs, 68090 txs.
    assert!(!utxo_track_keeps_pack(false, 84_086, 68_090, 0));
    assert!(!utxo_track_keeps_pack(false, 84_086, 68_090, max));
    // Already tracked: 1500 stays, 2049 drops on 2 * track_max.
    assert!(utxo_track_keeps_pack(true, 1_500, 100_000, max));
    assert!(!utxo_track_keeps_pack(true, 2_049, 100_000, max));
    // Ratio drop is U * 3 >= N. 510 * 3 = 1530.
    assert!(utxo_track_keeps_pack(true, 510, 2_000, max));
    assert!(!utxo_track_keeps_pack(true, 510, 1_500, max));
    // Re-seed only inside the enter band: U * 4 < N and U <= track_max.
    assert!(utxo_track_keeps_pack(false, 1_024, 5_000, max));
    assert!(!utxo_track_keeps_pack(false, 1_025, 5_000, max));
    // track_max 0 omits the absolute line and still keeps the ratio.
    assert!(utxo_track_keeps_pack(false, 1_025, 100_000, 0));
    assert!(utxo_track_keeps_pack(true, 5_000, 100_000, 0));
    assert!(!utxo_track_keeps_pack(true, 40_000, 100_000, 0));

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-track");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n = rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let keep = [0x61u8; 32];
    let drop = [0x62u8; 32];
    store
        .scripthash
        .install_history(
            &keep,
            &rows,
            n,
            &rbitcoin_store::scripthash_pages::ShHistoryStats {
                tx_count: n,
                funded_txo_count: 50,
                funded_txo_sum: 50,
                spent_txo_count: 0,
                spent_txo_sum: 0,
            },
            None,
        )
        .unwrap();
    store
        .scripthash
        .install_history(
            &drop,
            &rows,
            n,
            &rbitcoin_store::scripthash_pages::ShHistoryStats {
                tx_count: n,
                funded_txo_count: 2_049,
                funded_txo_sum: 2_049,
                spent_txo_count: 0,
                spent_txo_sum: 0,
            },
            None,
        )
        .unwrap();
    for key in [keep, drop] {
        store
            .scripthash
            .replace_utxo_checkpoint(&key, &[1, 2], 2, 1, 2)
            .unwrap();
    }
    assert!(!store.scripthash.sync_utxo_track(&keep, max).unwrap());
    assert_eq!(
        store
            .scripthash
            .read_utxo_checkpoint(&keep)
            .unwrap()
            .fks
            .len(),
        2,
        "50 live outputs on 257 txs stays inside the drop line"
    );
    assert!(store.scripthash.sync_utxo_track(&drop, max).unwrap());
    assert!(
        store
            .scripthash
            .read_utxo_checkpoint(&drop)
            .unwrap()
            .fks
            .is_empty(),
        "2049 live outputs drops the pack"
    );
    assert!(
        !store.scripthash.sync_utxo_track(&drop, max).unwrap(),
        "a NONE key is not re-seeded here"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A checkpoint whose fk sits on an earlier history page records that page.
/// Page word 0 means the fk is on the last page.
#[test]
fn stamp_records_the_page_that_holds_ckpt_fk() {
    use rbitcoin_primitives::Fk;
    use rbitcoin_store::scripthash_pages::ShHistoryStats;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-page-word");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let n = 8_000u32;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: 1,
        funded_txo_sum: 1,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    let key = [0x61; 32];
    store
        .scripthash
        .install_history(&key, &rows, n, &stats, None)
        .unwrap();
    store
        .scripthash
        .replace_utxo_checkpoint(&key, &[1], 1, 1, 1)
        .unwrap();
    let stamp = store.scripthash.utxo_ckpt_stamp(&key).unwrap();
    let word = store
        .scripthash
        .utxo_page_word_for_fk(&key, 1)
        .unwrap()
        .expect("ckpt fk is on a history page");
    assert_ne!(word, 0, "fk 1 is not on the last page");
    assert_eq!(stamp.page, word);
    assert_eq!(stamp.fk, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

fn history_of(n: u32) -> rbitcoin_store::scripthash_pages::ShHistoryStats {
    rbitcoin_store::scripthash_pages::ShHistoryStats {
        tx_count: n,
        funded_txo_count: 2,
        funded_txo_sum: 2,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    }
}

fn install_numbered(store: &rbitcoin_store::Store, key: &[u8; 32], n: u32) {
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    store
        .scripthash
        .install_history(key, &rows, n, &history_of(n), None)
        .expect("history install");
}

fn unlink_from(store: &rbitcoin_store::Store, key: &[u8; 32], from: u64, to: u64) {
    let rows: Vec<Fk> = (from..=to).map(Fk).collect();
    let dropped = u32::try_from(rows.len()).unwrap();
    assert!(store
        .scripthash
        .unlink_history(
            key,
            &rows,
            dropped,
            &rbitcoin_store::scripthash_pages::ShStatDelta::default(),
        )
        .unwrap());
}

fn first_fk_on_last_page(store: &rbitcoin_store::Store, key: &[u8; 32], n: u64) -> u64 {
    let mut lo = 1u64;
    let mut hi = n;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let word = store
            .scripthash
            .utxo_page_word_for_fk(key, mid)
            .unwrap()
            .expect("fk is on the history");
        if word == 0 {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

fn free_head_at(store: &rbitcoin_store::Store, key: &[u8; 32], class: u8) -> u64 {
    use rbitcoin_store::scripthash::KeyHome;
    let (_, home) = store.scripthash.locate_head(key).unwrap().unwrap();
    let alloc = store
        .scripthash
        .alloc_for(key, KeyHome::from(home))
        .lock()
        .unwrap();
    alloc.free_head[class as usize]
}

fn last_page_of(store: &rbitcoin_store::Store, key: &[u8; 32]) -> u64 {
    use rbitcoin_store::scripthash_layout::ShHeadValue;
    match store.scripthash.locate_head(key).unwrap().unwrap().0 {
        ShHeadValue::Extent { last_page } => last_page,
        other => panic!("history extent, got {other:?}"),
    }
}

/// Replacing a history list leaves the old page readable until its reader
/// epoch is empty. The freelist does not name it at the publish.
#[test]
fn install_history_retires_the_replaced_page() {
    use rbitcoin_primitives::Fk;
    use rbitcoin_store::scripthash_layout::SH_PAGE_SLAB_CLASS;
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-install-retire");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let key = [0x81; 32];
    let n = SH_MEGAKEY_MIN_FKS;
    install_numbered(&store, &key, n);
    let old = last_page_of(&store, &key);
    let again: Vec<Fk> = (10_000..10_000 + u64::from(n)).map(Fk).collect();
    store
        .scripthash
        .install_history(&key, &again, n, &history_of(n), None)
        .unwrap();
    assert_ne!(
        free_head_at(&store, &key, SH_PAGE_SLAB_CLASS),
        old,
        "the replaced page stays off the freelist"
    );
    assert!(
        store.scripthash.tag_retired_utxo(1) > 0,
        "the replaced page is on the retirement list"
    );
    store.scripthash.reclaim_retired_utxo(|_| true).unwrap();
    assert_eq!(free_head_at(&store, &key, SH_PAGE_SLAB_CLASS), old);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A suffix that drops a history page, and one that clears the pack, leave
/// those slabs off the freelist until the reader epoch is empty.
#[test]
fn suffix_clear_retires_the_page_and_the_pack() {
    use rbitcoin_store::scripthash_layout::SH_PAGE_SLAB_CLASS;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-suffix-retire");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let wide = [0x82; 32];
    let n = 8_000u64;
    install_numbered(&store, &wide, n as u32);
    let old_last = last_page_of(&store, &wide);
    let tip = first_fk_on_last_page(&store, &wide, n);
    assert!(tip > 1, "the list covers more than one page");
    unlink_from(&store, &wide, tip, n);
    assert_ne!(last_page_of(&store, &wide), old_last);
    assert_ne!(
        free_head_at(&store, &wide, SH_PAGE_SLAB_CLASS),
        old_last,
        "the dropped page stays off the freelist"
    );
    assert!(
        store.scripthash.tag_retired_utxo(1) > 0,
        "the dropped page is on the retirement list"
    );
    store.scripthash.reclaim_retired_utxo(|_| true).unwrap();
    assert_eq!(free_head_at(&store, &wide, SH_PAGE_SLAB_CLASS), old_last);

    let cut = [0x83; 32];
    install_numbered(&store, &cut, 400);
    store
        .scripthash
        .replace_utxo_checkpoint(&cut, &[40, 150], 150, 3, 2)
        .unwrap();
    let pack = store.scripthash.read_utxo_checkpoint(&cut).unwrap();
    let class = pack.class.expect("two fks are a body slab");
    unlink_from(&store, &cut, 100, 400);
    assert_eq!(store.scripthash.utxo_ckpt_height(&cut).unwrap(), u32::MAX);
    assert_ne!(
        free_head_at(&store, &cut, class),
        pack.off,
        "the cleared pack stays off the freelist"
    );
    assert!(
        store.scripthash.tag_retired_utxo(2) > 0,
        "the cleared pack is on the retirement list"
    );
    store.scripthash.reclaim_retired_utxo(|_| true).unwrap();
    assert_eq!(free_head_at(&store, &cut, class), pack.off);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A suffix of fks above `ckpt_fk` keeps the pack. A suffix that includes
/// `ckpt_fk` stamps `NONE`. Dropping the last page stores page word 0 when
/// `ckpt_fk` is now on the last page.
#[test]
fn suffix_unlink_keeps_a_checkpoint_above_the_cut() {
    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-suffix-ckpt");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();
    let wide = [0x71; 32];
    let n = 8_000u32;
    install_numbered(&store, &wide, n);
    store
        .scripthash
        .replace_utxo_checkpoint(&wide, &[1, 2], 1, 4, 2)
        .unwrap();
    let before = store.scripthash.utxo_ckpt_stamp(&wide).unwrap();
    assert_ne!(before.page, 0);
    let pack = store.scripthash.read_utxo_checkpoint(&wide).unwrap();
    unlink_from(&store, &wide, u64::from(n), u64::from(n));
    let kept = store.scripthash.utxo_ckpt_stamp(&wide).unwrap();
    assert_eq!(kept.height, before.height);
    assert_eq!(kept.fk, before.fk);
    assert_eq!(kept.page, before.page);
    assert_eq!(kept.len, before.len);
    assert_eq!(
        store.scripthash.read_utxo_checkpoint(&wide).unwrap().fks,
        pack.fks
    );

    let tip = first_fk_on_last_page(&store, &wide, u64::from(n) - 1);
    let on_prev = tip - 1;
    store
        .scripthash
        .replace_utxo_checkpoint(&wide, &[on_prev], on_prev, 5, 1)
        .unwrap();
    let moved = store.scripthash.utxo_ckpt_stamp(&wide).unwrap();
    assert_ne!(moved.page, 0, "ckpt fk still sits before the last page");
    unlink_from(&store, &wide, tip, u64::from(n) - 1);
    let now_last = store.scripthash.utxo_ckpt_stamp(&wide).unwrap();
    assert_eq!(now_last.fk, on_prev);
    assert_eq!(now_last.height, 5);
    assert_eq!(now_last.page, 0, "ckpt fk is on the new last page");
    assert_eq!(
        store.scripthash.read_utxo_checkpoint(&wide).unwrap().fks,
        vec![Fk(on_prev)]
    );

    let cut = [0x72; 32];
    install_numbered(&store, &cut, 400);
    store
        .scripthash
        .replace_utxo_checkpoint(&cut, &[40, 150], 150, 3, 2)
        .unwrap();
    unlink_from(&store, &cut, 100, 400);
    let cleared = store.scripthash.utxo_ckpt_stamp(&cut).unwrap();
    assert_eq!(cleared.height, u32::MAX);
    assert_eq!(cleared.fk, 0);
    assert_eq!(cleared.page, 0);
    assert!(store
        .scripthash
        .read_utxo_checkpoint(&cut)
        .unwrap()
        .fks
        .is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn utxo_side_bare_header_and_stale_tmp_recover() {
    use rbitcoin_primitives::{Fk, TableKind};
    use rbitcoin_store::file::TableFile;
    use rbitcoin_store::scripthash::SH_UTXO_FILE;
    use rbitcoin_store::scripthash_pages::ShHistoryStats;
    use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;

    let dir = rbitcoin_store::testutil::fresh_path("sh-utxo-side-bare-header");
    let store = rbitcoin_store::Store::create_tiny(&dir).unwrap();

    // Simulate a cut that left a bare 16-byte header scripthash.utxo and no dirty mark.
    let side_path = dir.join(SH_UTXO_FILE);
    let tmp_path = dir.join(format!("{SH_UTXO_FILE}.tmp"));
    let side_file = TableFile::create(&side_path, TableKind::ScriptHash).unwrap();
    assert_eq!(side_file.logical_len(), 16);
    drop(side_file);
    std::fs::write(&tmp_path, b"stale").unwrap();

    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    store
        .scripthash
        .install_history(&[0x73; 32], &rows, n, &stats, None)
        .unwrap();
    assert_synced_utxo_side(&dir);

    let band: Vec<u64> = (1..=300).collect();
    let placed = store.scripthash.write_utxo_side_pack(&band).unwrap();
    let back = store
        .scripthash
        .read_utxo_side_pack(placed.class, placed.off, placed.ckpt_len)
        .unwrap();
    assert_eq!(back.len(), band.len());
    assert_eq!(back[0].0, 1);
    assert_eq!(back[299].0, 300);
    let _ = std::fs::remove_dir_all(&dir);
}
