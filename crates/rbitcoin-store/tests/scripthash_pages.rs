use rbitcoin_primitives::Fk;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::scripthash::unlink::{HeadWord, HEAD_NONE};
use rbitcoin_store::scripthash::{script_hash, ScriptHashRecord, ScriptHashTable};
use rbitcoin_store::scripthash_layout::ShHeadValue;
use rbitcoin_store::scripthash_pages::*;
use rbitcoin_store::scripthash_slabs::encode_fk_delta_stream_into;

fn raw(fks: &[Fk]) -> Vec<u64> {
    fks.iter().map(|fk| fk.0).collect()
}

#[test]
fn sh_page_pack_delta_and_constants() {
    assert_eq!(rbitcoin_store::scripthash_layout::SH_HEAD_SLOT_SIZE, 24);
    assert_eq!(rbitcoin_store::scripthash_layout::SH_HEAD_VALUE_LEN, 8);
    assert_eq!(SH_PAGE_SIZE, 4096);
    assert_eq!(SH_PAGE_HEADER_LEN, 8);
    assert_eq!(SH_PAGE_FK_CAP, 511);
    assert_eq!(SH_FLAG_BIT, 1u64 << 63);

    let fks: Vec<u64> = (1..=80).collect();
    let mut stream = vec![0u8; fks.len().saturating_mul(10).max(1)];
    let sn = encode_fk_delta_stream_into(&mut stream, &fks).unwrap();
    stream.truncate(sn);
    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_fks(&mut page, &fks, 8192).unwrap();
    assert_eq!(sh_page_n_fks(&page).unwrap() as usize, fks.len());
    assert_eq!(sh_page_next(&page).unwrap(), 8192);
    assert_eq!(
        &page[SH_PAGE_OFF_FKS..SH_PAGE_OFF_FKS + stream.len()],
        stream.as_slice()
    );
    let wrapped = sh_page_entries(&page).unwrap();
    let mut into = Vec::new();
    sh_page_entries_into(&page, &mut into).unwrap();
    assert_eq!(into, wrapped);
    assert_eq!(wrapped.iter().map(|fk| fk.0).collect::<Vec<_>>(), fks);
    let (next, slice_ents) = sh_page_decode_slice(&page).unwrap();
    let mut slice_into = Vec::new();
    assert_eq!(
        sh_page_decode_slice_into(&page, &mut slice_into).unwrap(),
        next
    );
    assert_eq!(slice_into, slice_ents);
    assert_eq!(slice_ents, wrapped);

    let mut over = [0u8; SH_PAGE_SIZE];
    let too_many: Vec<u64> = (1..=SH_PAGE_STREAM_MAX as u64 + 2).collect();
    match sh_page_pack_fks(&mut over, &too_many, 0) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("entries exceed page capacity"), "{m}"),
        other => panic!("expected capacity Corrupt, got {other:?}"),
    }
}

#[test]
fn sh_page_append_fill_and_stream_tail() {
    let mut empty = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut empty);
    assert_eq!(sh_page_n_fks(&empty).unwrap(), 0);
    assert_eq!(sh_page_next(&empty).unwrap(), 0);
    assert_eq!(sh_page_last_fk(&empty).unwrap(), None);
    assert!(sh_page_entries(&empty).unwrap().is_empty());

    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_fks(&mut page, &[9], 0).unwrap();
    assert_eq!(
        sh_page_last_fk(&page).unwrap(),
        sh_page_entries(&page).unwrap().last().copied()
    );

    let ents600: Vec<_> = (1u64..=600).map(Fk).collect();
    let mut big = [0u8; SH_PAGE_SIZE];
    sh_page_pack_fks(&mut big, &raw(&ents600), 0).unwrap();
    assert_eq!(big[SH_PAGE_OFF_VER], SH_PAGE_DELTA_VER);
    assert_eq!(sh_page_n_fks(&big).unwrap(), 600);
    assert_eq!(sh_page_last_fk(&big).unwrap(), Some(Fk(600)));
    assert_eq!(
        sh_page_last_fk(&big).unwrap(),
        sh_page_entries(&big).unwrap().last().copied()
    );
    assert_eq!(sh_page_entries(&big).unwrap(), ents600);

    let mut small = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut small);
    assert!(sh_page_try_append(&mut small, Fk(1)).unwrap());
    assert!(sh_page_try_append(&mut small, Fk(2)).unwrap());
    assert_eq!(sh_page_entries(&small).unwrap(), vec![Fk(1), Fk(2)]);
    sh_page_set_next(&mut small, 8192).unwrap();
    assert_eq!(sh_page_next(&small).unwrap(), 8192);

    let mut full = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut full);
    let mut n = 1u64;
    while sh_page_try_append(&mut full, Fk(n)).unwrap() {
        n += 1;
    }
    assert!(
        n > SH_PAGE_FK_CAP as u64,
        "delta must beat raw slots, n={n}"
    );
    assert!(sh_page_n_fks(&full).unwrap() as u64 >= SH_PAGE_FK_CAP as u64);
    assert_eq!(sh_page_last_fk(&full).unwrap(), Some(Fk(n - 1)));
    assert!(!sh_page_try_append(&mut full, Fk(n)).unwrap());
    assert_eq!(sh_page_entries(&full).unwrap().len() as u64, n - 1);
    let (used, last) = sh_page_stream_tail(&full).unwrap();
    assert_eq!(last, Some(Fk(n - 1)));
    assert_eq!(used, sh_page_stream_cap(&full));
}

#[test]
fn sh_page_headers_and_packed_index() {
    let mut page = [0u8; SH_PAGE_SIZE];
    let page_len = SH_PAGE_SIZE as u64;
    let bound = 1u64 << 39;
    assert!(sh_page_write_packed(&mut page, false, (bound - 1) * page_len).is_ok());
    assert!(sh_page_write_packed(&mut page, true, bound * page_len).is_err());
    assert!(sh_page_write_packed(&mut page, false, (bound + 1) * page_len).is_err());

    sh_page_init_empty(&mut page);
    assert!(sh_page_is_last(&page).unwrap());
    assert_eq!(sh_page_next(&page).unwrap(), 0);
    assert_eq!(sh_page_first_off(&page).unwrap(), 0);
    sh_page_set_next(&mut page, 8192).unwrap();
    assert!(!sh_page_is_last(&page).unwrap());
    assert_eq!(sh_page_next(&page).unwrap(), 8192);
    assert!(sh_page_first_off(&page).is_err());
    sh_page_set_last(&mut page, 4096).unwrap();
    assert!(sh_page_is_last(&page).unwrap());
    assert_eq!(sh_page_next(&page).unwrap(), 0);
    assert_eq!(sh_page_first_off(&page).unwrap(), 4096);
    assert!(sh_page_set_next(&mut page, 100).is_err());
}

#[test]
fn sh_page_ver2_extent_roundtrip_and_bounds() {
    let mut page = [0u8; SH_PAGE_SIZE];
    let ents: Vec<_> = (1u64..=3).map(Fk).collect();
    sh_page_pack_extent_last_fks(&mut page, &raw(&ents), 4096, 2, 0).unwrap();
    assert_eq!(page[SH_PAGE_OFF_VER], SH_PAGE_EXTENT_VER);
    assert_eq!(sh_page_extent(&page).unwrap(), Some((4096, 2)));
    assert_eq!(sh_page_next(&page).unwrap(), 0);
    assert_eq!(sh_page_first_off(&page).unwrap(), 4096);
    assert_eq!(sh_page_entries(&page).unwrap(), ents);
    let mut tailed = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut tailed, &raw(&ents), 4096, 2, 12288).unwrap();
    assert_eq!(sh_page_next(&tailed).unwrap(), 12288);
    assert_eq!(sh_page_extent(&tailed).unwrap(), Some((4096, 2)));
    assert!(!sh_page_is_last(&tailed).unwrap());

    sh_page_init_empty(&mut page);
    assert_eq!(sh_page_extent(&page).unwrap(), None);
    assert_eq!(sh_page_extent_creates(&page), 0);
    assert!(sh_page_set_extent(&mut page, 4096, 0).is_err());
    assert!(sh_page_set_extent(&mut page, 4097, 1).is_err());
    assert!(sh_page_set_extent(&mut page, 0, 1).is_err());
    sh_page_set_extent(&mut page, 8192, 3).unwrap();
    sh_page_set_extent_creates(&mut page, 11);
    sh_page_set_n_fks(&mut page, 6);
    assert_eq!(sh_page_extent(&page).unwrap(), Some((8192, 3)));
    assert_eq!(sh_page_extent_creates(&page), 11);
    assert_eq!(sh_page_n_fks(&page).unwrap(), 6);
    page[SH_PAGE_OFF_EXTENT_N..SH_PAGE_OFF_EXTENT_N + 4].copy_from_slice(&0u32.to_le_bytes());
    assert!(sh_page_extent(&page).is_err());
    sh_page_set_extent(&mut page, 8192, 3).unwrap();
    page[SH_PAGE_OFF_EXTENT_BASE..SH_PAGE_OFF_EXTENT_BASE + 8]
        .copy_from_slice(&100u64.to_le_bytes());
    assert!(sh_page_extent(&page).is_err());
}

#[test]
fn sh_page_chunk_ranges_pack_and_extent_tail() {
    let n_ext = SH_PAGE_EXTENT_STREAM_MAX + 8;
    assert!(n_ext <= SH_PAGE_STREAM_MAX && n_ext > SH_PAGE_EXTENT_STREAM_MAX);
    let fks_ext: Vec<Fk> = (1..=n_ext as u64).map(Fk).collect();
    let chunks_ext = sh_page_chunk_ranges(&fks_ext).unwrap();
    assert!(
        chunks_ext.len() >= 2,
        "ver=2 tail must split: {chunks_ext:?}"
    );
    let n_pages = chunks_ext.len() as u32;
    let mut got_ext = Vec::new();
    for (pi, &(start, end)) in chunks_ext.iter().enumerate() {
        let mut page = [0u8; SH_PAGE_SIZE];
        if pi + 1 == chunks_ext.len() {
            sh_page_pack_extent_last_fks(&mut page, &raw(&fks_ext[start..end]), 4096, n_pages, 0)
                .expect("last chunk must pack as ver=2");
            assert_eq!(sh_page_extent(&page).unwrap(), Some((4096, n_pages)));
        } else {
            let next = 4096 + ((pi as u64) + 1) * (SH_PAGE_SIZE as u64);
            sh_page_pack_fks(&mut page, &raw(&fks_ext[start..end]), next).unwrap();
        }
        got_ext.extend(sh_page_entries(&page).unwrap());
    }
    assert_eq!(got_ext, fks_ext);

    let fks: Vec<Fk> = (1..=(SH_PAGE_STREAM_MAX + 200) as u64).map(Fk).collect();
    let chunks = sh_page_chunk_ranges(&fks).unwrap();
    assert!(chunks.len() >= 2, "stream overflow must split pages");
    let base = 4096u64;
    let mut pages = Vec::new();
    for (pi, &(start, end)) in chunks.iter().enumerate() {
        let off = base + (pi as u64) * (SH_PAGE_SIZE as u64);
        let next = if pi + 1 < chunks.len() {
            off + SH_PAGE_SIZE as u64
        } else {
            0
        };
        let mut page = [0u8; SH_PAGE_SIZE];
        sh_page_pack_fks(&mut page, &raw(&fks[start..end]), next).unwrap();
        assert_eq!(sh_page_next(&page).unwrap(), next);
        assert_eq!(sh_page_n_fks(&page).unwrap() as usize, end - start);
        pages.push(page);
    }
    assert_eq!(sh_page_next(&pages[0]).unwrap(), base + SH_PAGE_SIZE as u64);
    assert_eq!(sh_page_next(pages.last().unwrap()).unwrap(), 0);
    let mut got = Vec::new();
    for p in &pages {
        got.extend(sh_page_entries(p).unwrap());
    }
    assert_eq!(got, fks);
}

#[test]
fn sh_page_chunk_bounds_two_byte_deltas_and_u16_overflow() {
    let fks_multi: Vec<Fk> = (1..=(SH_PAGE_STREAM_MAX * 2 + 100) as u64)
        .map(Fk)
        .collect();
    let chunks = sh_page_chunk_ranges(&fks_multi).unwrap();
    assert!(chunks.len() >= 3);
    assert_eq!(chunks[0], (0, SH_PAGE_STREAM_MAX));

    let wide: Vec<Fk> = (0..SH_PAGE_STREAM_MAX as u64)
        .map(|i| Fk(2 + i * 128))
        .collect();
    let wide_chunks = sh_page_chunk_ranges(&wide).unwrap();
    assert!(wide_chunks.len() >= 2);
    assert_eq!(wide_chunks[0].0, 0);
    assert!(wide_chunks[0].1 < SH_PAGE_STREAM_MAX);

    let fks_4100: Vec<Fk> = (1..=4100).map(Fk).collect();
    let mut split = vec![(0, fks_4100.len())];
    split_last_chunk_for_extent(&fks_4100, &mut split);
    assert!(split.len() >= 2);
    let (start, end) = *split.last().unwrap();
    assert!(end - start <= SH_PAGE_EXTENT_STREAM_MAX);
    let small = vec![Fk(1), Fk(2)];
    let mut one = vec![(0, small.len())];
    split_last_chunk_for_extent(&small, &mut one);
    assert_eq!(one, vec![(0, 2)]);

    let step128: Vec<Fk> = (1..=2045).map(|i| Fk(i * 128)).collect();
    assert_eq!(sh_page_chunk_ranges(&step128).unwrap()[0], (0, 2044));
    let mut ext_one = vec![(0usize, step128.len())];
    split_last_chunk_for_extent(&step128, &mut ext_one);
    assert_eq!(ext_one[0], (0, 2036));

    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut page);
    let over: Vec<u64> = (1..=(u16::MAX as u64) + 1).collect();
    match sh_page_write_stream(&mut page, &over) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("exceed page capacity"), "{m}"),
        other => panic!("u16::MAX+1 must refuse, got {other:?}"),
    }
}

#[test]
fn sh_page_corrupt_slice_raw_and_n_fks() {
    let short = [0u8; 100];
    assert!(sh_page_as_array(&short).is_err());
    assert!(sh_page_decode_slice(&short).is_err());
    let mut long = vec![0u8; SH_PAGE_SIZE + 1];
    assert!(sh_page_as_array(&long).is_err());
    assert!(sh_page_as_array_mut(&mut long[..SH_PAGE_SIZE - 1]).is_err());

    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut page);
    page[SH_PAGE_OFF_VER] = 0;
    page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2].copy_from_slice(&0u16.to_le_bytes());
    sh_page_require_delta(&page).unwrap();
    assert!(sh_page_entries(&page).unwrap().is_empty());

    page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2].copy_from_slice(&1u16.to_le_bytes());
    page[SH_PAGE_OFF_FKS..SH_PAGE_OFF_FKS + 8].copy_from_slice(&1u64.to_le_bytes());
    match sh_page_entries(&page) {
        Err(StoreError::Corrupt(m)) => {
            assert!(m.contains("rematerialize") || m.contains("raw"), "{m}")
        }
        other => panic!("expected leftover Corrupt, got {other:?}"),
    }

    sh_page_init_empty(&mut page);
    page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2]
        .copy_from_slice(&((SH_PAGE_STREAM_MAX + 1) as u16).to_le_bytes());
    assert!(sh_page_n_fks(&page).is_err());
    assert!(sh_page_entries(&page).is_err());
}

#[test]
fn sh_page_corrupt_order_null_and_flagged_fks() {
    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut page);
    assert!(sh_page_try_append(&mut page, Fk::NULL).is_err());
    assert!(sh_page_try_append(&mut page, Fk(SH_FLAG_BIT | 1)).is_err());
    assert!(sh_page_try_append(&mut page, Fk(10)).unwrap());
    assert!(sh_page_try_append(&mut page, Fk(20)).unwrap());
    assert!(sh_page_try_append(&mut page, Fk(20)).is_err());
    assert!(sh_page_try_append(&mut page, Fk(5)).is_err());
    assert_eq!(sh_page_last_fk(&page).unwrap(), Some(Fk(20)));
    assert!(sh_page_pack_fks(&mut page, &[3u64, 1, 2], 0).is_err());

    sh_page_init_empty(&mut page);
    sh_page_try_append(&mut page, Fk(1)).unwrap();
    sh_page_try_append(&mut page, Fk(2)).unwrap();
    page[SH_PAGE_OFF_FKS + 1] = 0;
    assert!(sh_page_entries(&page).is_err());

    sh_page_init_empty(&mut page);
    page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2].copy_from_slice(&1u16.to_le_bytes());
    page[SH_PAGE_OFF_FKS] = 0;
    assert!(sh_page_entries(&page).is_err());
    assert!(sh_page_last_fk(&page).is_err());
    let mut flagged = Vec::new();
    rbitcoin_primitives::write_uleb128(&mut flagged, SH_FLAG_BIT | 42);
    page[SH_PAGE_OFF_FKS..SH_PAGE_OFF_FKS + flagged.len()].copy_from_slice(&flagged);
    assert!(sh_page_entries(&page).is_err());
    assert!(sh_page_last_fk(&page).is_err());
    sh_page_init_empty(&mut page);
    assert!(sh_page_try_append(&mut page, Fk(42)).unwrap());
    assert_eq!(sh_page_last_fk(&page).unwrap(), Some(Fk(42)));
    let (next, ents) = sh_page_decode_slice(&page).unwrap();
    assert_eq!((next, ents), (0, vec![Fk(42)]));
}

fn sample_stats() -> ShHistoryStats {
    ShHistoryStats {
        tx_count: 400,
        funded_txo_count: 250,
        funded_txo_sum: 9_000_000,
        spent_txo_count: 240,
        spent_txo_sum: 8_000_000,
    }
}

#[test]
fn sh_page_ver3_history_roundtrip_keeps_ver2() {
    assert_eq!(SH_PAGE_HISTORY_VER, 3);
    assert_eq!(SH_PAGE_HISTORY_HEADER_LEN, 88);
    assert_eq!(SH_PAGE_HISTORY_STREAM_MAX, SH_PAGE_SIZE - 88);

    let ents: Vec<_> = (1u64..=3).map(Fk).collect();
    let stats = sample_stats();
    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut page, &raw(&ents), 4096, 2, 0, &stats).unwrap();
    assert_eq!(page[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_stream_off(&page), SH_PAGE_HISTORY_HEADER_LEN);
    assert!(sh_page_checkpoint_is_none(&page));
    assert_eq!(sh_page_extent(&page).unwrap(), Some((4096, 2)));
    assert_eq!(sh_page_entries(&page).unwrap(), ents);
    assert_eq!(sh_page_history_stats(&page), Some(stats));
    assert_eq!(sh_page_next(&page).unwrap(), 0);
    assert_eq!(sh_page_first_off(&page).unwrap(), 4096);
    // The create counter stays in the ver=2 prefix. Stats do not replace it.
    sh_page_set_extent_creates(&mut page, 17);
    assert_eq!(page[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_extent_creates(&page), 17);
    assert_eq!(sh_page_history_stats(&page), Some(stats));

    let mut tailed = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut tailed, &raw(&ents), 4096, 2, 12288, &stats).unwrap();
    assert_eq!(sh_page_next(&tailed).unwrap(), 12288);
    assert_eq!(sh_page_history_stats(&tailed), Some(stats));
    assert!(sh_page_checkpoint_is_none(&tailed));

    let mut plain = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut plain, &raw(&ents), 4096, 1, 0).unwrap();
    assert_eq!(sh_page_history_stats(&plain), None);
    sh_page_set_extent_creates(&mut plain, 9);
    assert_eq!(plain[SH_PAGE_OFF_VER], SH_PAGE_EXTENT_VER);
    assert_eq!(sh_page_extent_creates(&plain), 9);
}

#[test]
fn sh_page_carry_checkpoint_names_the_old_last_page() {
    let stats = sample_stats();
    let ents: Vec<_> = (1u64..=2).map(Fk).collect();
    let mut from = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut from, &raw(&ents), 4096, 1, 0, &stats).unwrap();
    let mut none_dest = [0u8; SH_PAGE_SIZE];
    sh_page_carry_checkpoint(&mut none_dest, &from, 4096);
    assert!(sh_page_checkpoint_is_none(&none_dest));

    from[SH_PAGE_OFF_UTXO_CKPT_HEIGHT..SH_PAGE_OFF_UTXO_CKPT_HEIGHT + 4]
        .copy_from_slice(&7u32.to_le_bytes());
    from[SH_PAGE_OFF_UTXO_CKPT_FK..SH_PAGE_OFF_UTXO_CKPT_FK + 8]
        .copy_from_slice(&99u64.to_le_bytes());
    let mut spilled = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut spilled, &raw(&ents), 8192, 2, 0, &stats).unwrap();
    sh_page_carry_checkpoint(&mut spilled, &from, 4096);
    assert_eq!(
        u64::from_le_bytes(spilled[80..88].try_into().unwrap()),
        4096
    );
    assert_eq!(u64::from_le_bytes(spilled[60..68].try_into().unwrap()), 99);
    assert_eq!(u32::from_le_bytes(spilled[68..72].try_into().unwrap()), 7);
    assert_eq!(sh_page_entries(&spilled).unwrap(), ents);
}

#[test]
fn sh_page_ver3_relocates_ver2_stream_and_refuses_a_tight_page() {
    let ents: Vec<_> = (1u64..=3).map(Fk).collect();
    let stats = sample_stats();
    let mut extent = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut extent, &raw(&ents), 8192, 4, 0).unwrap();
    assert_eq!(sh_page_stream_off(&extent), SH_PAGE_EXTENT_HEADER_LEN);
    let before = extent;
    sh_page_set_history(&mut extent, &stats).unwrap();
    assert_eq!(extent[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_entries(&extent).unwrap(), ents);
    assert_eq!(sh_page_history_stats(&extent), Some(stats));
    assert!(sh_page_checkpoint_is_none(&extent));
    assert_eq!(sh_page_extent(&extent).unwrap(), Some((8192, 4)));
    assert_ne!(extent, before);

    let mut replaced = stats;
    replaced.funded_txo_sum = 1;
    replaced.tx_count = 7;
    sh_page_set_history(&mut extent, &replaced).unwrap();
    assert_eq!(sh_page_entries(&extent).unwrap(), ents);
    assert_eq!(sh_page_history_stats(&extent).unwrap().tx_count, 7);
    assert_eq!(sh_page_history_stats(&extent).unwrap().funded_txo_sum, 1);

    sh_page_set_extent(&mut extent, 12288, 5).unwrap();
    assert_eq!(extent[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(sh_page_extent(&extent).unwrap(), Some((12288, 5)));
    assert_eq!(sh_page_history_stats(&extent).unwrap().funded_txo_sum, 1);

    let mut delta = [0u8; SH_PAGE_SIZE];
    sh_page_pack_fks(&mut delta, &raw(&ents), 0).unwrap();
    assert!(sh_page_set_history(&mut delta, &stats).is_err());
    assert_eq!(delta[SH_PAGE_OFF_VER], SH_PAGE_DELTA_VER);
    assert_eq!(sh_page_entries(&delta).unwrap(), ents);

    let fat: Vec<u64> = (1..=(SH_PAGE_HISTORY_STREAM_MAX as u64 + 8)).collect();
    let mut fat_page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut fat_page, &fat, 4096, 1, 0).unwrap();
    let fat_before = fat_page;
    match sh_page_set_history(&mut fat_page, &stats) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("exceed page capacity"), "{m}"),
        other => panic!("expected capacity Corrupt, got {other:?}"),
    }
    assert_eq!(fat_page, fat_before);
    match sh_page_pack_history_last_fks(&mut fat_page, &fat, 4096, 1, 0, &stats) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("exceed page capacity"), "{m}"),
        other => panic!("expected capacity Corrupt, got {other:?}"),
    }
    assert_eq!(fat_page, fat_before);
}

#[test]
fn sh_page_ver3_append_bumps_tx_count_and_add_stats_skips_it() {
    let ents: Vec<_> = (1u64..=3).map(Fk).collect();
    let stats = sample_stats();
    let mut grew = [0u8; SH_PAGE_SIZE];
    sh_page_pack_history_last_fks(&mut grew, &raw(&ents), 4096, 1, 0, &stats).unwrap();
    assert!(sh_page_try_append(&mut grew, Fk(4)).unwrap());
    assert_eq!(grew[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
    assert_eq!(
        sh_page_entries(&grew).unwrap(),
        vec![Fk(1), Fk(2), Fk(3), Fk(4)]
    );
    let after = sh_page_history_stats(&grew).unwrap();
    assert_eq!(after.tx_count, stats.tx_count + 1);
    assert_eq!(after.funded_txo_sum, stats.funded_txo_sum);
    assert_eq!(after.spent_txo_sum, stats.spent_txo_sum);

    let mut full = [0u8; SH_PAGE_SIZE];
    sh_page_init_empty(&mut full);
    sh_page_set_extent(&mut full, 4096, 1).unwrap();
    sh_page_set_history(&mut full, &stats).unwrap();
    let mut n = 1u64;
    while sh_page_try_append(&mut full, Fk(n)).unwrap() {
        n += 1;
    }
    let frozen = sh_page_history_stats(&full).unwrap();
    let frozen_n = sh_page_n_fks(&full).unwrap();
    assert!(!sh_page_try_append(&mut full, Fk(n)).unwrap());
    assert_eq!(sh_page_history_stats(&full).unwrap(), frozen);
    assert_eq!(sh_page_n_fks(&full).unwrap(), frozen_n);
    assert!(frozen.tx_count > stats.tx_count);

    let delta = ShHistoryStats {
        tx_count: 99,
        funded_txo_count: 2,
        funded_txo_sum: 50,
        spent_txo_count: 1,
        spent_txo_sum: -10,
    };
    sh_page_add_stats(&mut full, &delta).unwrap();
    let summed = sh_page_history_stats(&full).unwrap();
    assert_eq!(summed.tx_count, frozen.tx_count);
    assert_eq!(summed.funded_txo_count, frozen.funded_txo_count + 2);
    assert_eq!(summed.funded_txo_sum, frozen.funded_txo_sum + 50);
    assert_eq!(summed.spent_txo_count, frozen.spent_txo_count + 1);
    assert_eq!(summed.spent_txo_sum, frozen.spent_txo_sum - 10);
    let mut plain_add = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut plain_add, &[1], 4096, 1, 0).unwrap();
    assert!(sh_page_add_stats(&mut plain_add, &delta).is_err());
    assert_eq!(plain_add[SH_PAGE_OFF_VER], SH_PAGE_EXTENT_VER);

    let overflow = ShHistoryStats {
        tx_count: 1,
        funded_txo_count: u32::MAX,
        funded_txo_sum: i64::MAX,
        spent_txo_count: 0,
        spent_txo_sum: i64::MIN,
    };
    sh_page_set_history(&mut full, &overflow).unwrap();
    let bump = ShHistoryStats {
        tx_count: 0,
        funded_txo_count: 1,
        funded_txo_sum: 0,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    match sh_page_add_stats(&mut full, &bump) {
        Err(StoreError::Corrupt(m)) => assert!(m.contains("stat overflow"), "{m}"),
        other => panic!("expected stat overflow, got {other:?}"),
    }
    assert_eq!(sh_page_history_stats(&full).unwrap(), overflow);
}

#[test]
fn sh_page_ver3_chunk_ranges_fit_the_shorter_stream() {
    let stats = sample_stats();
    let n_hist = SH_PAGE_HISTORY_STREAM_MAX + 8;
    let hist_fks: Vec<Fk> = (1..=n_hist as u64).map(Fk).collect();
    let hist_chunks = sh_page_chunk_ranges_history(&hist_fks).unwrap();
    assert!(hist_chunks.len() >= 2, "{hist_chunks:?}");
    let (start, end) = *hist_chunks.last().unwrap();
    assert!(end - start <= SH_PAGE_HISTORY_STREAM_MAX);
    let ext_chunks = sh_page_chunk_ranges(&hist_fks).unwrap();
    let (ext_start, ext_end) = *ext_chunks.last().unwrap();
    assert!(ext_end - ext_start <= SH_PAGE_EXTENT_STREAM_MAX);
    assert!(end - start < ext_end - ext_start || hist_chunks.len() > ext_chunks.len());
    let mut packed = Vec::new();
    let n_pages = hist_chunks.len() as u32;
    for (pi, &(s, e)) in hist_chunks.iter().enumerate() {
        let mut chunk = [0u8; SH_PAGE_SIZE];
        if pi + 1 == hist_chunks.len() {
            sh_page_pack_history_last_fks(
                &mut chunk,
                &raw(&hist_fks[s..e]),
                4096,
                n_pages,
                0,
                &stats,
            )
            .unwrap();
            assert_eq!(chunk[SH_PAGE_OFF_VER], SH_PAGE_HISTORY_VER);
        } else {
            let next = 4096 + ((pi as u64) + 1) * (SH_PAGE_SIZE as u64);
            sh_page_pack_fks(&mut chunk, &raw(&hist_fks[s..e]), next).unwrap();
        }
        packed.extend(sh_page_entries(&chunk).unwrap());
    }
    assert_eq!(packed, hist_fks);
}

fn five_slab(
    tag: u8,
) -> (
    rbitcoin_store::testutil::TempDir,
    ScriptHashTable,
    [u8; 32],
    u64,
) {
    let dir = rbitcoin_store::testutil::TempDir::labeled("sh-slab").expect("temp dir");
    let table = ScriptHashTable::create_tiny(&dir).unwrap();
    let sh = script_hash(&[tag]);
    let recs: Vec<_> = (1..=5u64)
        .map(|tx| ScriptHashRecord::from_fk(sh, Fk(tx)))
        .collect();
    table.put_create_batch_append(&recs).unwrap();
    let off = match table.head_value(&sh).unwrap() {
        Some(ShHeadValue::Slab { off, .. }) => off,
        other => panic!("five creates must be a slab, got {other:?}"),
    };
    (dir, table, sh, off)
}

#[test]
fn slab_unlink_reuse_deferred_retry_and_head_none_undo() {
    let (_dir, table, sh, off) = five_slab(0x41);
    table
        .restore_head_word(&HeadWord {
            tag: HEAD_NONE,
            index: 0,
            off: 0,
            old: [0; 8],
        })
        .unwrap();
    let home = table.key_home(&sh).unwrap();
    let len = table.body_for(&sh, home).logical_len();
    let fks: Vec<_> = (1..=5).map(Fk).collect();
    let recs: Vec<_> = (1..=5u64)
        .map(|tx| ScriptHashRecord::from_fk(sh, Fk(tx)))
        .collect();
    assert!(table.unlink_creates(&sh, &fks).unwrap());
    assert!(table.entries(&sh).unwrap().is_empty());
    table.put_create_batch_append(&recs).unwrap();
    match table.head_value(&sh).unwrap() {
        Some(ShHeadValue::Slab { off: again, .. }) => assert_eq!(again, off),
        other => panic!("expected the freed slab, got {other:?}"),
    }
    assert_eq!(table.body_for(&sh, home).logical_len(), len);
    assert_eq!(table.entries(&sh).unwrap().len(), 5);

    let (_dir2, table2, sh2, off2) = five_slab(0x42);
    let home2 = table2.key_home(&sh2).unwrap();
    let len2 = table2.body_for(&sh2, home2).logical_len();
    let recs2: Vec<_> = (1..=5u64)
        .map(|tx| ScriptHashRecord::from_fk(sh2, Fk(tx)))
        .collect();
    ScriptHashTable::fail_next_deferred_free();
    let err = table2.unlink_creates(&sh2, &fks).unwrap_err();
    assert!(
        matches!(err, StoreError::Corrupt(m) if m.contains("deferred free")),
        "{err:?}"
    );
    assert!(table2.deferred_empty(&sh2));
    table2.commit_deferred_empty_heads().unwrap();
    assert!(!table2.deferred_empty(&sh2));
    assert!(table2.entries(&sh2).unwrap().is_empty());
    table2.put_create_batch_append(&recs2).unwrap();
    match table2.head_value(&sh2).unwrap() {
        Some(ShHeadValue::Slab { off: again, .. }) => assert_eq!(again, off2),
        other => panic!("expected the freed slab, got {other:?}"),
    }
    assert_eq!(table2.body_for(&sh2, home2).logical_len(), len2);
}
