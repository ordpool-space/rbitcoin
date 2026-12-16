use rbitcoin_store::bdz::splitmix64;
use rbitcoin_store::binary_fuse8::*;

#[test]
fn single_key_and_small_set_no_false_negatives() {
    let one = BinaryFuse8::try_from_keys(&[0x1122_3344_5566_7788]).unwrap();
    assert!(one.contains(0x1122_3344_5566_7788));
    assert!(!one.is_empty());
    let g1 = fuse8_geom(1);
    assert_eq!(one.len(), g1.fp_array_len);
    assert_eq!(one.fingerprint_heap_bytes(), one.len());

    let keys: Vec<u64> = (0u64..50)
        .map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        .collect();
    let f = BinaryFuse8::try_from_keys(&keys).unwrap();
    for &k in &keys {
        assert!(f.contains(k), "FN on {k:#x}");
    }
    // Re-encode-style field invariants used by fuse8_filter decode.
    assert_eq!(f.segment_length_mask, f.segment_length.saturating_sub(1));
    assert!(f.segment_length >= 4);
    assert!(f.segment_count_length >= f.segment_length);
    let g50 = fuse8_geom(50);
    assert_eq!(f.len(), g50.fp_array_len);
    assert_eq!(f.fingerprint_heap_bytes(), f.len());
}

#[test]
fn empty_keys_constructs_via_caller_dummy_only() {
    // size==0 geometry: empty reverse_order / zero stack still builds.
    assert!(BinaryFuse8::try_from_keys(&[]).is_ok());
    let g0 = fuse8_geom(0);
    assert_eq!(g0.segment_length, 4);
    assert_eq!(g0.segment_length_mask, 3);
    assert_eq!(g0.fp_array_len, 12);
    assert_eq!(g0.segment_count_length, 4);
    assert_eq!(g0.block_bits, 1);
    let g1 = fuse8_geom(1);
    assert_eq!(g1.fp_array_len, 12);
    let g25 = fuse8_geom(25);
    assert_eq!(g25.segment_length, 16);
    assert_eq!(g25.fp_array_len, 64);
    assert_eq!(g25.segment_count_length, 32);
    assert_eq!(g25.block_bits, 1);
    let g50 = fuse8_geom(50);
    assert_eq!(g50.segment_length, 32);
    assert_eq!(g50.fp_array_len, 96);
    assert_eq!(g50.block_bits, 1);
    let g55 = fuse8_geom(55);
    assert_eq!(g55.fp_array_len, 96);
    let g10k = fuse8_geom(10_000);
    assert_eq!(g10k.segment_length, 512);
    assert_eq!(g10k.fp_array_len, 12_800);
    assert_eq!(g10k.segment_count_length, 11_776);
    assert_eq!(g10k.block_bits, 5);
}

/// Mix, fingerprint, segment length, size factor, and hash_of_hash are the
/// cells construction already reaches. Golden values distinguish the arithmetic.
#[test]
fn fuse8_mix_fingerprint_and_segment_cells() {
    let mut seed = 0u64;
    assert_eq!(splitmix64(&mut seed), 0xe220_a839_7b1d_cdaf);
    assert_eq!(mix(1, 0), 0xb456_bcfc_34c2_cb2c);
    assert_eq!(fingerprint(0x0123_4567_89ab_cdef), 0x0123_4567_8888_8888);
    assert_eq!(segment_length(3, 50), 32);
    assert_eq!(segment_length(3, 10_000), 512);
    assert_eq!(size_factor(3, 1_000_000), 1.125);
    let sf50 = size_factor(3, 50);
    assert!(
        (sf50 - 1.757_887_865_101_668_3).abs() < 1e-12,
        "size_factor(50)={sf50}"
    );
    let g = fuse8_geom(50);
    assert_eq!(
        hash_of_hash(
            0x0123_4567_89ab_cdef,
            g.segment_length,
            g.segment_length_mask,
            g.segment_count_length
        ),
        (0, 42, 79)
    );
}

/// Duplicate keys take the duplicate-count arm. A few thousand distinct keys
/// must still construct with no false negatives (the XOR occupancy walk).
#[test]
fn try_from_keys_keeps_duplicates_and_a_few_thousand() {
    let k = 0x1111_2222_3333_4444u64;
    let dups = BinaryFuse8::try_from_keys(&[k, k, k]).unwrap();
    assert!(dups.contains(k));
    let keys: Vec<u64> = (0u64..2_000)
        .map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(3))
        .collect();
    let f = BinaryFuse8::try_from_keys(&keys).unwrap();
    for &key in &keys {
        assert!(f.contains(key), "FN on {key:#x}");
    }
    assert_eq!(f.len(), fuse8_geom(keys.len()).fp_array_len);
}

/// Two copies of one key stay members. Five distinct keys keep the first
/// seed. Empty fingerprint storage is empty; a stored byte is not.
#[test]
fn repeated_key_stays_a_member_and_empty_fingerprints_are_empty() {
    let two = BinaryFuse8::try_from_keys(&[1, 1]).unwrap();
    assert!(two.contains(1), "both copies are the same member");

    let keys = [1u64, 2, 3, 4, 5];
    let five = BinaryFuse8::try_from_keys(&keys).unwrap();
    let mut rng = 1u64;
    assert_eq!(five.seed, splitmix64(&mut rng), "the first seed wins");
    for k in keys {
        assert!(five.contains(k), "FN on {k}");
    }

    assert!(Fingerprints::Heap(Vec::<u8>::new().into()).is_empty());
    assert!(!Fingerprints::Heap(vec![0u8].into()).is_empty());
}
