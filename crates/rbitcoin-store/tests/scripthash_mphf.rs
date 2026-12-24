use crate::testutil::tmp;
use rbitcoin_store::bdz::BdzMphf;
use rbitcoin_store::error::StoreError;
use rbitcoin_store::scripthash_layout::{pack8, ShHeadKey, ShHeadValue, SH_HEAD_KEY_LEN};
use rbitcoin_store::scripthash_mphf::*;
use std::fs::OpenOptions;

use rbitcoin_primitives::Fk;

fn key(tag: u8) -> ShHeadKey {
    let mut k = [0u8; SH_HEAD_KEY_LEN];
    k[0] = tag;
    k[1] = tag.wrapping_add(1);
    k
}

#[test]
fn pread_file_exact_reports_the_pread_errno() {
    let dir = tmp("sh-mphf");
    // A directory fd reports EISDIR. Windows `File::open` of a directory
    // fails before pread, so this half stays on unix.
    #[cfg(unix)]
    {
        let file = std::fs::File::open(&dir).unwrap();
        let mut buf = [0u8; 4];
        let err = pread_file_exact(&file, 0, &mut buf).unwrap_err();
        assert_eq!(
            err.raw_os_error(),
            Some(libc::EISDIR),
            "positional read must surface the negated pread errno, got {err:?}"
        );
    }
    let rw = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(dir.join("empty"))
        .unwrap();
    let mut short = [0u8; 4];
    let short_err = pread_file_exact(&rw, 0, &mut short).unwrap_err();
    assert_eq!(short_err.kind(), std::io::ErrorKind::UnexpectedEof);
    assert!(short_err.to_string().contains("pread short"), "{short_err}");
}

/// The `.mphf` gets its name once the words are on disk too: a write that
/// cannot stage its `.val` leaves neither name.
#[test]
fn a_pack_that_cannot_write_its_words_names_no_mphf() {
    let dir = tmp("sh-mphf-words-first");
    let base = dir.join("00");
    let recs = [(key(1), pack8(&ShHeadValue::inline_one(Fk(11))).unwrap())];
    // The staging name of the words is taken by a directory.
    std::fs::create_dir_all(dir.join("00.val.tmp")).unwrap();
    assert!(MphfHead::write_pack8(&base, &recs).is_err());
    assert!(!mphf_path(&base).exists());
    assert!(!val_path(&base).exists());
    std::fs::remove_dir(dir.join("00.val.tmp")).unwrap();
    let h = MphfHead::write_pack8(&base, &recs).unwrap();
    assert_eq!(
        h.get(&key(1)).unwrap(),
        Some(ShHeadValue::inline_one(Fk(11)))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sh_mphf_two_keys_get_and_miss() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let a = ShHeadValue::inline_one(Fk(11));
    let b = ShHeadValue::inline_one(Fk(22));
    let recs = [(key(1), pack8(&a).unwrap()), (key(2), pack8(&b).unwrap())];
    let h = MphfHead::write_pack8(&base, &recs).unwrap();
    let raw = std::fs::read(mphf_path(&base)).unwrap();
    assert_eq!(&raw[0..4], b"BDZ3");
    let compact = BdzMphf::read_compact_from(&mphf_path(&base)).unwrap();
    assert_eq!(
        raw.len() as u64,
        compact.trailer_off() + (recs.len() as u64) * 8 + MIX_FOOTER_LEN as u64
    );
    assert_eq!(h.get(&key(1)).unwrap().unwrap(), a);
    assert_eq!(h.get(&key(2)).unwrap().unwrap(), b);
    assert!(h.get(&key(9)).unwrap().is_none());
    h.flush().unwrap();
    assert!(MphfHead::exists(&base));
    assert!(mphf_path(&base).is_file());
    assert!(val_path(&base).is_file());
    assert_eq!(std::fs::metadata(val_path(&base)).unwrap().len(), 16);
    let h2 = MphfHead::open(&base).unwrap();
    assert_eq!(h2.g_bytes_resident(), 0);
    let occ = h2.occ_bytes_resident();
    assert!(
        occ > 1 && occ < 64,
        "open must keep supers, not copy occ, got {occ}"
    );
    assert_eq!(h2.get(&key(1)).unwrap().unwrap(), a);
    assert!(h2.get(&key(7)).unwrap().is_none());
    std::fs::remove_file(val_path(&base)).unwrap();
    assert!(!MphfHead::exists(&base), "mphf without val must not exist");
    std::fs::write(val_path(&base), [0u8; 8]).unwrap();
    std::fs::remove_file(mphf_path(&base)).unwrap();
    assert!(!MphfHead::exists(&base), "val without mphf must not exist");
}

#[test]
fn sh_mphf_update_inline_to_slab() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let one = ShHeadValue::inline_one(Fk(3));
    let h = MphfHead::write_pack8(&base, &[(key(4), pack8(&one).unwrap())]).unwrap();
    let slab = ShHeadValue::slab(0, 2, 4096);
    assert!(h.update_value(&key(4), &slab).unwrap());
    assert!(!h.update_value(&key(5), &slab).unwrap());
    match h.get(&key(4)).unwrap().unwrap() {
        ShHeadValue::Slab {
            class: 0,
            used: 2,
            off: 4096,
        } => {}
        other => panic!("{other:?}"),
    }
}

#[test]
fn sh_mphf_empty_and_extent_last_only() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let h = MphfHead::write_pack8(&base, &[]).unwrap();
    assert!(h.is_empty());
    assert!(h.get(&key(1)).unwrap().is_none());
    let extent = ShHeadValue::extent(8192);
    let h = MphfHead::write_pack8(&base, &[(key(1), pack8(&extent).unwrap())]).unwrap();
    match h.get(&key(1)).unwrap().unwrap() {
        ShHeadValue::Extent { last_page: 8192 } => {}
        other => panic!("{other:?}"),
    }
}

#[test]
fn sh_mphf_write_keys_zero_val_then_rewrite_slots() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let k1 = key(1);
    let k2 = key(2);
    let h = MphfHead::write_pack8(&base, &[(k1, 0), (k2, 0)]).unwrap();
    assert!(h.get(&k1).unwrap().unwrap().is_empty());
    let s1 = h.slot_for_key16(&k1).unwrap();
    let s2 = h.slot_for_key16(&k2).unwrap();
    let a = pack8(&ShHeadValue::inline_one(Fk(11))).unwrap();
    let b = pack8(&ShHeadValue::inline_one(Fk(22))).unwrap();
    h.rewrite_val_slots(&[]).unwrap();
    assert!(h.get(&k1).unwrap().unwrap().is_empty());
    h.rewrite_val_slots(&[(s1, a), (s2, b)]).unwrap();
    assert_eq!(
        h.get(&k1).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(11))
    );
    assert_eq!(
        h.get(&k2).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(22))
    );
}

#[test]
fn sh_mphf_rewrite_val_edges_keep_middle_and_length() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let keys: Vec<ShHeadKey> = (1..=4).map(key).collect();
    let recs: Vec<(ShHeadKey, u64)> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| {
            (
                *k,
                pack8(&ShHeadValue::inline_one(Fk(100 + i as u64))).unwrap(),
            )
        })
        .collect();
    let h = MphfHead::write_pack8(&base, &recs).unwrap();
    let n = h.mphf.n();
    assert_eq!(n, 4);
    assert_eq!(std::fs::metadata(val_path(&base)).unwrap().len(), 32);
    let mut by_slot = vec![None; n as usize];
    for (i, k) in keys.iter().enumerate() {
        let slot = h.slot_for_key16(k).unwrap() as usize;
        by_slot[slot] = Some((i, *k));
    }
    let (_i0, k0) = by_slot[0].unwrap();
    let (_il, kl) = by_slot[n as usize - 1].unwrap();
    let mid_slot = (1..n as usize - 1).find(|s| by_slot[*s].is_some()).unwrap();
    let (im, km) = by_slot[mid_slot].unwrap();
    let w0 = pack8(&ShHeadValue::inline_one(Fk(7))).unwrap();
    let wl = pack8(&ShHeadValue::inline_one(Fk(9))).unwrap();
    h.rewrite_val_slots(&[(0, w0), (n - 1, wl)]).unwrap();
    assert_eq!(h.get(&k0).unwrap().unwrap(), ShHeadValue::inline_one(Fk(7)));
    assert_eq!(h.get(&kl).unwrap().unwrap(), ShHeadValue::inline_one(Fk(9)));
    assert_eq!(
        h.get(&km).unwrap().unwrap(),
        ShHeadValue::inline_one(Fk(100 + im as u64))
    );
    assert_eq!(std::fs::metadata(val_path(&base)).unwrap().len(), 32);
}

#[test]
fn sh_mphf_rewrite_val_oob_does_not_tear() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let k1 = key(1);
    let k2 = key(2);
    let a = ShHeadValue::inline_one(Fk(11));
    let b = ShHeadValue::inline_one(Fk(22));
    let h = MphfHead::write_pack8(&base, &[(k1, pack8(&a).unwrap()), (k2, pack8(&b).unwrap())])
        .unwrap();
    let s1 = h.slot_for_key16(&k1).unwrap();
    let before = std::fs::read(val_path(&base)).unwrap();
    let err = h
        .rewrite_val_slots(&[
            (s1, pack8(&ShHeadValue::inline_one(Fk(99))).unwrap()),
            (99, 1),
        ])
        .unwrap_err();
    assert!(matches!(err, StoreError::Corrupt(m) if m.contains("slot OOB")));
    assert_eq!(std::fs::read(val_path(&base)).unwrap(), before);
    assert_eq!(h.get(&k1).unwrap().unwrap(), a);
    assert_eq!(h.get(&k2).unwrap().unwrap(), b);
}

/// A short `.val` fails the one-image read. `len <= VAL_REWRITE_FULL_MAX`
/// replaced with `>` takes 1 MiB windows and rewrites the one present slot.
#[test]
fn rewrite_short_val_fails_the_full_image_read() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let k1 = key(1);
    let k2 = key(2);
    let h = MphfHead::write_pack8(&base, &[(k1, 0), (k2, 0)]).unwrap();
    let s1 = h.slot_for_key16(&k1).unwrap();
    let val = val_path(&base);
    assert_eq!(std::fs::metadata(&val).unwrap().len(), 16);
    OpenOptions::new()
        .write(true)
        .open(&val)
        .unwrap()
        .set_len(8)
        .unwrap();
    let err = h.rewrite_val_slots(&[(s1, 1)]).unwrap_err();
    match err {
        StoreError::Io { source, .. } => {
            assert_eq!(source.kind(), std::io::ErrorKind::UnexpectedEof);
            assert!(source.to_string().contains("pread short"), "{source}");
        }
        other => panic!("short val image must fail the full read, got {other:?}"),
    }
}

#[test]
fn val_window_spans_split_on_gap() {
    let words = [(0u32, 1u64), (1, 2), (10, 3), (10, 4), (11, 5)];
    assert_eq!(val_window_spans(&words, 24), vec![(0, 1), (10, 11)]);
    assert_eq!(
        val_window_spans(&words, 8),
        vec![(0, 0), (1, 1), (10, 10), (11, 11)]
    );
    assert_eq!(VAL_REWRITE_FULL_MAX, 512 * 1024 * 1024);
    assert_eq!(VAL_REWRITE_WINDOW, 1024 * 1024);
}

#[test]
fn rewrite_val_windows_last_duplicate_wins() {
    let dir = tmp("sh-mphf");
    let path = dir.join("val");
    let mut raw = vec![0u8; 16 * 8];
    for slot in 0..16u32 {
        let off = slot as usize * 8;
        raw[off..off + 8].copy_from_slice(&(u64::from(slot) + 1).to_le_bytes());
    }
    std::fs::write(&path, &raw).unwrap();
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    rewrite_val_windows(&f, &[(0, 9), (15, 7), (0, 4), (2, 8)], 16).unwrap();
    let got = std::fs::read(&path).unwrap();
    assert_eq!(u64::from_le_bytes(got[0..8].try_into().unwrap()), 4);
    assert_eq!(u64::from_le_bytes(got[8..16].try_into().unwrap()), 2);
    assert_eq!(u64::from_le_bytes(got[16..24].try_into().unwrap()), 8);
    assert_eq!(u64::from_le_bytes(got[24..32].try_into().unwrap()), 4);
    assert_eq!(
        u64::from_le_bytes(got[15 * 8..16 * 8].try_into().unwrap()),
        7
    );
}

#[test]
fn sh_mphf_duplicate_key16_does_not_clone_sort_mix64() {
    let dir = tmp("sh-mphf");
    let base = dir.join("00");
    let a = ShHeadValue::inline_one(Fk(11));
    let recs = [(key(1), pack8(&a).unwrap()), (key(1), pack8(&a).unwrap())];
    match MphfHead::write_pack8(&base, &recs) {
        Err(StoreError::Corrupt(m)) if m.contains("mix64 collision") => {
            panic!("mix64 clone-sort is not the collision path: {m}")
        }
        Err(StoreError::Corrupt(m)) if m.contains("graph did not peel") => {}
        Ok(_) => panic!("duplicate key16 must fail peel"),
        Err(e) => panic!("unexpected {e}"),
    }
}

fn colliding_lo_xor_hi_key(tag: u8, mix: u64) -> ShHeadKey {
    let lo = (u64::from(tag) << 8) | 0x20;
    let hi = lo ^ mix;
    let mut k = [0u8; SH_HEAD_KEY_LEN];
    k[0..8].copy_from_slice(&lo.to_le_bytes());
    k[8..16].copy_from_slice(&hi.to_le_bytes());
    k
}

#[test]
fn sh_mphf_colliding_lo_xor_hi_keys_build_lookup_and_reopen() {
    let dir = tmp("sh-mphf-collide");
    let base = dir.join("00");
    let mix = 0x1122_3344_5566_7788u64;
    let k1 = colliding_lo_xor_hi_key(1, mix);
    let k2 = colliding_lo_xor_hi_key(2, mix);
    let k3 = colliding_lo_xor_hi_key(3, mix);
    assert_ne!(k1, k2);
    assert_eq!(k1[0], k2[0]);
    assert_eq!(mix_key16(&k1), mix_key16(&k2));
    assert_eq!(mix_key16(&k1), mix_key16(&k3));

    let a = ShHeadValue::inline_one(Fk(11));
    let b = ShHeadValue::inline_one(Fk(22));
    let c = ShHeadValue::inline_one(Fk(33));
    let h = MphfHead::write_pack8(&base, &[(k1, pack8(&a).unwrap()), (k2, pack8(&b).unwrap())])
        .unwrap();
    assert_eq!(h.get(&k1).unwrap().unwrap(), a);
    assert_eq!(h.get(&k2).unwrap().unwrap(), b);
    assert!(h.get(&k3).unwrap().is_none());
    assert_ne!(
        h.slot_for_key16(&k1).unwrap(),
        h.slot_for_key16(&k2).unwrap()
    );
    assert!(h.update_value(&k1, &c).unwrap());
    assert!(!h.update_value(&k3, &c).unwrap());
    h.flush().unwrap();
    drop(h);

    let h2 = MphfHead::open(&base).unwrap();
    assert_eq!(h2.get(&k1).unwrap().unwrap(), c);
    assert_eq!(h2.get(&k2).unwrap().unwrap(), b);
    assert!(h2.get(&k3).unwrap().is_none());
}

#[test]
fn sh_mphf_opens_legacy_footerless_and_rejects_bad_footer() {
    let dir = tmp("sh-mphf-footer");
    let k1 = key(1);
    let k2 = key(2);
    let a = ShHeadValue::inline_one(Fk(11));
    let b = ShHeadValue::inline_one(Fk(22));
    let recs = [(k1, pack8(&a).unwrap()), (k2, pack8(&b).unwrap())];

    // Legacy footerless file (n = 2) still opens with unkeyed mix_key16.
    let legacy_base = dir.join("legacy");
    let legacy_keys: Vec<u64> = recs.iter().map(|(k, _)| mix_key16(k)).collect();
    let legacy_mphf = BdzMphf::build_compact(&legacy_keys).unwrap();
    let mut legacy_tags = vec![0u8; recs.len() * 8];
    let mut legacy_val = vec![0u8; recs.len() * 8];
    for (i, (_k, w)) in recs.iter().enumerate() {
        let slot = legacy_mphf.index(legacy_keys[i]).unwrap() as usize;
        legacy_tags[slot * 8..slot * 8 + 8].copy_from_slice(&legacy_keys[i].to_le_bytes());
        legacy_val[slot * 8..slot * 8 + 8].copy_from_slice(&w.to_le_bytes());
    }
    legacy_mphf
        .write_compact_to(&mphf_path(&legacy_base))
        .unwrap();
    let mut f = OpenOptions::new()
        .append(true)
        .open(mphf_path(&legacy_base))
        .unwrap();
    std::io::Write::write_all(&mut f, &legacy_tags).unwrap();
    drop(f);
    std::fs::write(val_path(&legacy_base), &legacy_val).unwrap();

    rbitcoin_log::capture_logs(true);
    let h = MphfHead::open(&legacy_base).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let [(rbitcoin_log::Level::Warn, line)] = logs.as_slice() else {
        panic!("one warning for an old file, got {logs:?}");
    };
    assert!(
        line.contains("legacy.mphf") && line.contains("RBITCOIN_SH_FORCE_REBUILD=1"),
        "the warning names the file and what replaces it: {line}"
    );
    assert_eq!(h.mix_key(&k1), mix_key16(&k1));
    assert_eq!(h.get(&k1).unwrap().unwrap(), a);
    assert_eq!(h.get(&k2).unwrap().unwrap(), b);
    assert!(h.get(&key(9)).unwrap().is_none());

    // Legacy footerless empty shard (n = 0).
    let empty_base = dir.join("empty-legacy");
    let empty_mphf = BdzMphf::build_compact(&[]).unwrap();
    empty_mphf
        .write_compact_to(&mphf_path(&empty_base))
        .unwrap();
    std::fs::write(val_path(&empty_base), []).unwrap();
    let he = MphfHead::open(&empty_base).unwrap();
    assert!(he.is_empty());
    assert_eq!(he.mix_key(&k1), mix_key16(&k1));

    // Keyed file footer validation: SipHash matches footer key, bad magic, bad version, truncated, extended.
    let keyed_base = dir.join("keyed");
    let hk = MphfHead::write_pack8(&keyed_base, &recs).unwrap();
    let raw = std::fs::read(mphf_path(&keyed_base)).unwrap();
    let footer_at = raw.len() - MIX_FOOTER_LEN;
    let fk0 = u64::from_le_bytes(raw[footer_at + 8..footer_at + 16].try_into().unwrap());
    let fk1 = u64::from_le_bytes(raw[footer_at + 16..footer_at + 24].try_into().unwrap());
    assert_eq!(
        hk.mix_key(&k1),
        bitcoin_hashes::siphash24::Hash::hash_to_u64_with_keys(fk0, fk1, &k1)
    );
    drop(hk);

    let mut bad_magic = raw.clone();
    bad_magic[footer_at] ^= 0x01;
    std::fs::write(mphf_path(&keyed_base), &bad_magic).unwrap();
    assert!(matches!(
        MphfHead::open(&keyed_base),
        Err(StoreError::Corrupt(m)) if m.contains("bad mix footer magic")
    ));

    let mut bad_ver = raw.clone();
    bad_ver[footer_at + 4..footer_at + 8].copy_from_slice(&2u32.to_le_bytes());
    std::fs::write(mphf_path(&keyed_base), &bad_ver).unwrap();
    assert!(matches!(
        MphfHead::open(&keyed_base),
        Err(StoreError::Corrupt(m)) if m.contains("bad mix footer version")
    ));

    std::fs::write(mphf_path(&keyed_base), &raw[..raw.len() - 1]).unwrap();
    assert!(matches!(
        MphfHead::open(&keyed_base),
        Err(StoreError::Corrupt(m)) if m.contains("tag length")
    ));

    let mut extended = raw;
    extended.push(0);
    std::fs::write(mphf_path(&keyed_base), &extended).unwrap();
    assert!(matches!(
        MphfHead::open(&keyed_base),
        Err(StoreError::Corrupt(m)) if m.contains("tag length")
    ));
}

#[test]
fn mphf_walk_crosses_the_val_chunk_boundary() {
    let dir = tmp("sh-mphf-walk");
    let base = dir.path.join("l1");
    let n = (VAL_WALK_WORDS + 1_000) as u32;
    let k32 = |i: u32| {
        let mut k = [0u8; SH_HEAD_KEY_LEN];
        k[0..4].copy_from_slice(&i.to_le_bytes());
        k[8..12].copy_from_slice(&i.wrapping_mul(0x9e37_79b9).to_le_bytes());
        k
    };
    let recs: Vec<(ShHeadKey, u64)> = (0..n)
        .map(|i| {
            let v = if i % 5 == 2 {
                ShHeadValue::Empty
            } else {
                ShHeadValue::inline_one(Fk(u64::from(i) + 1))
            };
            (k32(i), pack8(&v).unwrap())
        })
        .collect();
    let h = MphfHead::write_pack8(&base, &recs).unwrap();
    let mut seen = Vec::new();
    h.for_each_occupied(|k, v| {
        assert_eq!(k, [0u8; SH_HEAD_KEY_LEN]);
        seen.push(v.inline_fks()[0].0);
        Ok(())
    })
    .unwrap();
    seen.sort_unstable();
    let want: Vec<u64> = (0..n)
        .filter(|i| i % 5 != 2)
        .map(|i| u64::from(i) + 1)
        .collect();
    assert_eq!(seen, want);
}

#[test]
fn mphf_walk_rereads_slab_words_replaced_mid_chunk() {
    // Both slots sit in one walk chunk. While `f` handles whichever comes
    // first, a writer replaces the other slab (and could free the old one).
    // The walk must hand `f` the replacement, not the word sampled with the
    // chunk, or it would read body space the writer has released.
    for replacement in [ShHeadValue::slab(1, 3, 12288), ShHeadValue::Empty] {
        let dir = tmp("sh-mphf-reread");
        let base = dir.path.join("00");
        let a = ShHeadValue::slab(0, 2, 4096);
        let b = ShHeadValue::slab(0, 2, 8192);
        let h = MphfHead::write_pack8(
            &base,
            &[(key(1), pack8(&a).unwrap()), (key(2), pack8(&b).unwrap())],
        )
        .unwrap();
        let mut seen = Vec::new();
        h.for_each_occupied(|_, v| {
            if seen.is_empty() {
                let other = if v == a { key(2) } else { key(1) };
                assert!(h.update_value(&other, &replacement).unwrap());
            }
            seen.push(v);
            Ok(())
        })
        .unwrap();
        let mut want = vec![seen[0].clone()];
        if replacement != ShHeadValue::Empty {
            want.push(replacement.clone());
        }
        assert_eq!(seen, want, "replacement {replacement:?}");
    }
}
