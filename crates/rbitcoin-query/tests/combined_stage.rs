use rbitcoin_primitives::Fk;
use rbitcoin_query::combined_stage::*;
use rbitcoin_query::Query;
use rbitcoin_store::{decode_packed_tx_with_spender_rels_secret, IdxBodyMode};
use rbitcoin_store::{InputRecord, OutputRecord, TxRecord};

fn temp_query() -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled("combined")
}

fn put_tx(q: &Query, seed: u8) -> Fk {
    let mut txid = [0u8; 32];
    txid[0] = seed;
    let tx = TxRecord {
        txid,
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 2,
    };
    let inputs = vec![InputRecord::coinbase(u32::MAX, vec![0x01, seed], vec![])];
    let outs = vec![
        OutputRecord::unspent(10, vec![0x76, 0xa9, seed]),
        OutputRecord::unspent(20, vec![0x51]),
    ];
    q.store()
        .txs
        .put_full_batch_indexed(&[(tx, inputs, outs)], true)
        .unwrap()[0]
}

/// Drive shipped `load_creates_once` (wire pin + SH).
#[test]
fn load_creates_once_combined_body_path() {
    let (_dir, q) = temp_query();
    let fks: Vec<Fk> = (0..4u8).map(|i| put_tx(&q, i + 20)).collect();
    let creates = load_creates_once(q.store(), &fks, IdxBodyMode::Full).unwrap();
    assert_eq!(creates.len(), fks.len());
    // Schema 13: identity lives in txid.body / plan RAM, not body prefix.
    let c = &creates[0];
    let t = c
        .decoded_full
        .as_ref()
        .map(|(tx, _, _, _)| tx.txid)
        .unwrap_or([0u8; 32]);
    // Full decode leaves zero unless filled; sidefile holds identity.
    let tid = if t == [0u8; 32] {
        q.store().txs.body_txid(c.fk).unwrap()
    } else {
        t
    };
    assert_ne!(tid, [0u8; 32], "sidefile must supply identity");
}

/// OutsDenserels parent path returns denserels decode without process pins.
#[test]
fn outs_denserels_loads_parent_decode() {
    let (_dir, q) = temp_query();
    let fk = put_tx(&q, 7);
    let creates = load_creates_once(q.store(), &[fk], IdxBodyMode::Outs).unwrap();
    assert_eq!(creates.len(), 1);
    assert!(
        creates[0].decoded_outs.is_some(),
        "decode must succeed for pin"
    );
}

#[test]
fn block_queue_via_query_enqueue_reopen_empty() {
    let (dir, q) = temp_query();
    let payload = b"ibd-block-payload-bytes".to_vec();
    let id = q
        .block_queue_enqueue(42, [0xCDu8; 32], 7, &payload)
        .unwrap();
    assert_eq!(q.block_queue_stats().1, 1);
    let _ = id;
    assert!(q.block_queue_has_height(42));
    assert_eq!(
        q.block_queue_payload(42).unwrap().as_deref(),
        Some(payload.as_slice())
    );
    assert_eq!(q.block_queue_dequeue_height(42).unwrap(), 1);
    assert_eq!(q.block_queue_stats().1, 0);
    // Restart: RAM queue is empty (by design — redownload, no double disk write).
    drop(q);
    let q2 = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(!q2.block_queue_has_height(42));
    assert_eq!(q2.block_queue_stats().1, 0);
}

/// Offer always lands in the process-local RAM queue.
#[test]
fn block_queue_offer_always_ram() {
    let (_dir, q) = temp_query();
    let p1 = vec![1u8; 64 * 1024];
    let p2 = vec![2u8; 64 * 1024];
    let o1 = q.block_queue_offer(1, [1u8; 32], 1, &p1).unwrap();
    assert!(o1.queue_id > 0);
    assert_eq!(q.block_queue_stats().1, 1);
    let o2 = q.block_queue_offer(2, [2u8; 32], 2, &p2).unwrap();
    assert!(o2.queue_id > 0);
    assert_eq!(q.block_queue_stats().1, 2);
    let n = q.block_queue_dequeue_height(1).unwrap();
    assert_eq!(n, 1);
    assert_eq!(q.block_queue_stats().1, 1);
    assert!(q.block_queue_has_height(2));
    assert!(!q.block_queue_has_height(1));
    assert_eq!(
        q.block_queue_payload(2).unwrap().as_deref(),
        Some(p2.as_slice())
    );
}

/// Confirm load intake: payload by height from RAM (no dequeue).
#[test]
fn block_queue_payload_peek_ram() {
    let (_dir, q) = temp_query();
    let wire = b"ram-payload".to_vec();
    q.block_queue_enqueue(10, [0xAAu8; 32], 1, &wire).unwrap();
    assert_eq!(
        q.block_queue_payload(10).unwrap().as_deref(),
        Some(wire.as_slice())
    );
    assert!(q.block_queue_has_height(10));
    assert_eq!(q.block_queue_stats().1, 1, "peek does not dequeue");
    assert!(q.block_queue_payload(999).unwrap().is_none());
}

#[allow(clippy::cognitive_complexity)] // one fixture, many window/byte cases
#[test]
fn block_queue_soft_free_bytes_and_confirm_window() {
    use rbitcoin_query::soft_densify::BQ_SOFT_CONFIRM_SECS;
    use rbitcoin_query::{
        soft_assign_restricted, soft_confirm_window_covered, soft_confirm_window_n,
        soft_densify_band_hi, BQ_SOFT_FREE_BYTES,
    };
    // 5 blk/s × 60s → window 300.
    assert_eq!(soft_confirm_window_n(Some(5.0)), 300);
    assert_eq!(soft_confirm_window_n(None), 0);
    assert_eq!(
        soft_confirm_window_n(Some(2.0)),
        (2.0 * BQ_SOFT_CONFIRM_SECS).ceil() as u32
    );

    let free = BQ_SOFT_FREE_BYTES;
    let over = free + 1;
    // Under free: full densify_hi regardless of rate.
    assert_eq!(
        soft_densify_band_hi(100, 1000, free, Some(0.1), u64::MAX, None),
        1000
    );
    assert!(!soft_assign_restricted(free));
    // densify_hi < path_lo edge (empty band).
    assert_eq!(
        soft_densify_band_hi(50, 40, free, Some(1.0), u64::MAX, None),
        40
    );
    assert_eq!(
        soft_densify_band_hi(50, 40, over, Some(1.0), u64::MAX, None),
        40
    );
    // Over free: confirm window only.
    assert_eq!(
        soft_densify_band_hi(100, 1000, over, Some(0.1), u64::MAX, None),
        105,
        "0.1 blk/s × 60s = 6 heights → path_lo..path_lo+5"
    );
    assert_eq!(
        soft_densify_band_hi(100, 1000, over, None, u64::MAX, None),
        100,
        "rate cold → tip-adjacent only"
    );
    assert_eq!(
        soft_densify_band_hi(100, 110, over, Some(5.0), u64::MAX, None),
        110,
        "window 300 clamped to densify_hi=110"
    );
    assert!(soft_assign_restricted(over));
    assert!(!soft_confirm_window_covered(50, over, Some(5.0))); // 50 < 300
    assert!(soft_confirm_window_covered(300, over, Some(5.0)));
    assert!(soft_confirm_window_covered(1, over, None)); // cold + over free
    assert!(!soft_confirm_window_covered(1, free, None)); // under free never covered

    let (_dir, q) = temp_query();
    assert!(!q.block_queue_update_soft_pressure(Some(5.0)));
    // Many tiny payloads — under free floor, unrestricted.
    for i in 0..451u32 {
        q.block_queue_enqueue(
            i,
            {
                let mut h = [0u8; 32];
                h[..4].copy_from_slice(&i.to_le_bytes());
                h
            },
            1,
            b"x",
        )
        .unwrap();
    }
    assert!(
        !q.block_queue_update_soft_pressure(Some(5.0)),
        "early-chain style: many tiny blocks under free-byte floor"
    );
    // Two ~80 MiB payloads → over free floor → restricted.
    for i in 0..451u32 {
        let _ = q.block_queue_dequeue_height(i);
    }
    let chunk = vec![0u8; 80 * 1024 * 1024];
    q.block_queue_enqueue(1, [1u8; 32], 1, &chunk).unwrap();
    q.block_queue_enqueue(2, [2u8; 32], 2, &chunk).unwrap();
    assert!(q.block_queue_stats().0 > BQ_SOFT_FREE_BYTES);
    assert!(
        q.block_queue_update_soft_pressure(None),
        "bytes over free floor → restricted"
    );
    // Drop one chunk → under free floor → unrestricted.
    q.block_queue_dequeue_height(1).unwrap();
    assert!(q.block_queue_stats().0 < BQ_SOFT_FREE_BYTES);
    assert!(
        !q.block_queue_update_soft_pressure(None),
        "bytes under free floor → unrestricted"
    );

    // Soft restriction must never block peer offer / enqueue (request-limited only).
    let chunk2 = vec![0u8; 80 * 1024 * 1024];
    q.block_queue_enqueue(3, [3u8; 32], 3, &chunk2).unwrap();
    q.block_queue_enqueue(4, [4u8; 32], 4, &chunk2).unwrap();
    assert!(
        q.block_queue_update_soft_pressure(None),
        "re-enter restricted for offer regression"
    );
    assert!(q.block_queue_soft_pressure());
    let offered = q
        .block_queue_offer(5, [5u8; 32], 5, &[0u8; 81])
        .expect("offer must succeed while soft densify is restricted");
    assert!(offered.queue_id > 0);
    assert!(q.block_queue_has_height(5));
}

#[test]
fn block_queue_promote_marks_resolve_and_omits_missing() {
    use bitcoin::block::{Header, Version};
    use bitcoin::hashes::Hash;
    use bitcoin::{Block, BlockHash, CompactTarget, TxMerkleNode};
    use rbitcoin_query::ResolvedWire;
    use std::sync::Arc;

    let (_dir, q) = temp_query();
    q.block_queue_enqueue(7, [7u8; 32], 1, b"wire-7").unwrap();
    q.block_queue_enqueue(8, [8u8; 32], 2, b"wire-8").unwrap();
    let block = Block {
        header: Header {
            version: Version::ONE,
            prev_blockhash: BlockHash::from_byte_array([0; 32]),
            merkle_root: TxMerkleNode::from_byte_array([0; 32]),
            time: 1,
            bits: CompactTarget::from_consensus(0x207fffff),
            nonce: 0,
        },
        txdata: vec![],
    };
    let wire = ResolvedWire::new(Arc::new(block), Arc::from(Vec::new()));
    q.block_queue_promote_wave(vec![(7, wire, 64)]).unwrap();
    q.block_queue_mark_resolve_complete(7).unwrap();
    assert!(q.block_queue_is_resolve_complete(7));
    assert!(q.block_queue_resolved(7).is_some());
    assert_eq!(q.block_queue_hash_at_height(7), Some([7u8; 32]));
    assert!(q.block_queue_has_height(8));
    assert!(!q.block_queue_is_resolve_complete(8));
    assert!(q.block_queue_resolved(8).is_none());
    assert!(!q.block_queue_has_height(9));
}

#[test]
fn block_queue_unresolved_heights_via_query() {
    use std::collections::HashSet;
    let (_dir, q) = temp_query();
    for h in 10..18u32 {
        q.block_queue_enqueue(h, [h as u8; 32], 1, b"w").unwrap();
    }
    q.block_queue_mark_resolve_complete(10).unwrap();
    q.block_queue_mark_resolve_complete(11).unwrap();
    let skip: HashSet<u32> = [12].into_iter().collect();
    let mut lens = Vec::new();
    let got = q.block_queue_unresolved_heights(10, &skip, 8, Some(&mut lens));
    assert_eq!(got, vec![13, 14, 15, 16, 17]);
    assert_eq!(lens, vec![1, 1, 1, 1, 1]);
    assert_eq!(
        q.block_queue_unresolved_heights(10, &skip, 2, None),
        vec![13, 14]
    );
}

#[test]
fn unresolved_heights_walks_past_taken_bq_hole() {
    use std::collections::HashSet;
    let (_dir, q) = temp_query();
    for h in 10..20u32 {
        q.block_queue_enqueue(h, [h as u8; 32], 1, b"w").unwrap();
    }
    for h in 10..=12u32 {
        assert!(q.block_queue_take_raw(h).is_some());
    }
    q.set_lookup_taken_hi(Some(12));
    let none = HashSet::new();
    assert_eq!(
        q.block_queue_unresolved_heights(10, &none, 8, None),
        vec![13, 14, 15, 16, 17, 18, 19]
    );
    assert!(q.block_queue_take_raw(15).is_some());
    assert_eq!(
        q.block_queue_unresolved_heights(10, &none, 8, None),
        vec![13, 14]
    );
    assert_eq!(
        q.block_queue_unresolved_heights(16, &none, 8, None),
        vec![16, 17, 18, 19]
    );
}

/// A re-arm (a reject offering bodies back at the tip) between lookup's
/// selection and its take wins: the take does not move the mark back
/// over the offered-back heights.
#[test]
fn lookup_take_after_a_rearm_keeps_the_rearm() {
    let (_dir, q) = temp_query();
    q.set_lookup_taken_hi(Some(300));
    let gen = q.lookup_taken_gen();
    q.set_lookup_taken_hi(Some(100));
    assert!(!q.advance_lookup_taken_hi(gen, 400), "stale take");
    assert_eq!(q.lookup_taken_hi(), Some(100));
    assert!(!q.lookup_already_taken(101));

    let gen = q.lookup_taken_gen();
    assert!(q.advance_lookup_taken_hi(gen, 101));
    assert_eq!(q.lookup_taken_hi(), Some(101));
    assert_eq!(q.lookup_taken_gen(), gen, "a take is not a re-arm");
}

/// Lowering the mark keeps a lower re-arm another thread made first, and
/// leaves an unset mark unset. Every call bumps the generation.
#[test]
fn lowering_the_lookup_mark_keeps_a_lower_rearm() {
    let (_dir, q) = temp_query();
    q.set_lookup_taken_hi(Some(300));
    let gen = q.lookup_taken_gen();
    q.lower_lookup_taken_hi(200);
    assert_eq!(q.lookup_taken_hi(), Some(200));
    assert_ne!(q.lookup_taken_gen(), gen);

    q.set_lookup_taken_hi(Some(100));
    let gen = q.lookup_taken_gen();
    q.lower_lookup_taken_hi(200);
    assert_eq!(q.lookup_taken_hi(), Some(100), "a lower re-arm is kept");
    assert_ne!(q.lookup_taken_gen(), gen);

    q.set_lookup_taken_hi(None);
    let gen = q.lookup_taken_gen();
    q.lower_lookup_taken_hi(200);
    assert_eq!(q.lookup_taken_hi(), None, "an unset mark stays unset");
    assert_ne!(q.lookup_taken_gen(), gen);
}

#[test]
fn lookup_take_removes_bq_row_via_query() {
    let (_dir, q) = temp_query();
    q.block_queue_enqueue(3, [3u8; 32], 1, b"xyz").unwrap();
    assert!(q.block_queue_has_height(3));
    let got = q.block_queue_take_raw(3).expect("take");
    assert_eq!(got.payload, b"xyz");
    assert!(!q.block_queue_has_height(3));
    assert!(q.block_queue_take_raw(3).is_none());
    assert!(!q.lookup_already_taken(3));
    q.set_lookup_taken_hi(Some(3));
    assert!(q.lookup_already_taken(3));
    assert!(q.lookup_already_taken(2));
    assert!(!q.lookup_already_taken(4));
    q.set_lookup_taken_hi(None);
    assert!(!q.lookup_already_taken(3));
}

#[test]
fn wave_intake_does_not_clone_raw_for_asked_set() {
    let (_dir, q) = temp_query();
    for h in 0..64u32 {
        q.block_queue_enqueue(h, [h as u8; 32], 1, &[h as u8; 64])
            .unwrap();
    }
    let asked: Vec<u32> = (0..64).collect();
    let intake = q.block_queue_wave_intake(&asked);
    assert_eq!(intake.raw.len(), 64, "all still-raw heights classified");
    assert_eq!(intake.raw[0].0, 0);
    assert_eq!(
        intake.raw[0].2, 1,
        "enqueue header_fk rides the intake stamp"
    );
    for &h in asked.iter().take(16) {
        let a = q.block_queue_raw_payload(h).unwrap().expect("raw");
        let b = q.block_queue_raw_payload(h).unwrap().expect("raw");
        assert!(std::sync::Arc::ptr_eq(&a, &b));
        assert_eq!(a.as_slice(), &[h as u8; 64]);
    }
}

#[test]
fn block_queue_promote_wave_keeps_resolved_drops_raw() {
    let (_dir, q) = temp_query();
    q.block_queue_enqueue(7, [7u8; 32], 1, b"wire-7").unwrap();
    q.block_queue_enqueue(8, [8u8; 32], 2, b"wire-8").unwrap();
    let wire = empty_resolved_wire();
    let intake = q.block_queue_wave_intake(&[7, 8]);
    assert_eq!(intake.raw.len(), 2);
    assert!(intake.resolved.is_empty());
    q.block_queue_promote_wave(vec![(7, wire.clone(), 64)])
        .unwrap();
    assert!(q.block_queue_raw_payload(7).unwrap().is_none());
    assert!(q.block_queue_payload(7).unwrap().unwrap().is_empty());
    assert_eq!(
        q.block_queue_stats().0,
        64 + 6,
        "charge 64 + leftover raw wire-8"
    );
    let got = q.block_queue_resolved(7).expect("resolved");
    assert_eq!(got.block.header.time, 1);
    let intake2 = q.block_queue_wave_intake(&[7, 8]);
    assert_eq!(intake2.resolved.len(), 1);
    assert_eq!(intake2.raw.len(), 1);
    assert_eq!(intake2.raw[0], (8, 0, 2, None));
    q.block_queue_drop_resolved_from(7);
    assert!(q.block_queue_resolved(7).is_none());
    assert_eq!(q.block_queue_dequeue_height(8).unwrap(), 1);
    assert!(q.block_queue_resolved(8).is_none());
}

fn empty_resolved_wire() -> rbitcoin_query::ResolvedWire {
    use bitcoin::block::{Header, Version};
    use bitcoin::hashes::Hash;
    use bitcoin::{Block, BlockHash, CompactTarget, TxMerkleNode};
    use rbitcoin_query::ResolvedWire;
    use std::sync::Arc;

    let block = Block {
        header: Header {
            version: Version::ONE,
            prev_blockhash: BlockHash::from_byte_array([0; 32]),
            merkle_root: TxMerkleNode::from_byte_array([0; 32]),
            time: 1,
            bits: CompactTarget::from_consensus(0x207fffff),
            nonce: 0,
        },
        txdata: vec![],
    };
    ResolvedWire::new(Arc::new(block), Arc::from(Vec::new()))
}

/// Dropping from a height keeps the decoded body below it.
#[test]
fn block_queue_drop_from_keeps_the_lower_height() {
    let (_dir, q) = temp_query();
    let wire = empty_resolved_wire();
    q.block_queue_promote_wave(vec![(6, wire.clone(), 64), (8, wire, 64)])
        .unwrap();
    q.block_queue_drop_resolved_from(8);
    assert!(q.block_queue_resolved(6).is_some());
    assert!(q.block_queue_resolved(8).is_none());
}

/// Dequeue above a height keeps the decoded body at and below it.
#[test]
fn block_queue_dequeue_above_keeps_the_height_at_the_bound() {
    let (_dir, q) = temp_query();
    let wire = empty_resolved_wire();
    q.block_queue_promote_wave(vec![
        (6, wire.clone(), 64),
        (7, wire.clone(), 64),
        (8, wire, 64),
    ])
    .unwrap();
    q.block_queue_dequeue_above(7).unwrap();
    assert!(q.block_queue_resolved(6).is_some());
    assert!(q.block_queue_resolved(7).is_some());
    assert!(q.block_queue_resolved(8).is_none());
}

#[test]
fn obfuscation_on_disk_via_store_put() {
    let (_dir, q) = temp_query();
    let script = vec![0x76, 0xa9, 0x14, 0x11, 0x22, 0x33];
    let mut txid = [0u8; 32];
    txid[0] = 0xee;
    let tx = TxRecord {
        txid,
        version: 1,
        locktime: 0,
        input_count: 1,
        output_count: 1,
    };
    let inputs = vec![InputRecord::coinbase(
        u32::MAX,
        script.clone(),
        vec![vec![9]],
    )];
    let outs = vec![OutputRecord::unspent(1, script.clone())];
    let mut plain = Vec::new();
    rbitcoin_store::encode_packed_tx_with_secret(&tx, &inputs, &outs, &mut plain, None);
    let mut obf = Vec::new();
    rbitcoin_store::encode_packed_tx_with_secret(
        &tx,
        &inputs,
        &outs,
        &mut obf,
        Some(q.store().txs.store_secret()),
    );
    assert_ne!(plain, obf);
    let fk = q
        .store()
        .txs
        .put_full_batch_indexed(&[(tx, inputs, outs)], true)
        .unwrap()[0];
    let creates = load_creates_once(q.store(), &[fk], IdxBodyMode::Full).unwrap();
    assert_eq!(creates.len(), 1);
    assert!(
        !creates[0]
            .raw
            .windows(script.len())
            .any(|w| w == script.as_slice()),
        "plaintext script must not appear on disk"
    );
    let (_dtx, _ins, douts, _) = decode_packed_tx_with_spender_rels_secret(
        &creates[0].raw,
        creates[0]
            .decoded_full
            .as_ref()
            .map(|(tx, _, _, _)| tx.output_count)
            .unwrap_or(1),
        Some(q.store().txs.store_secret()),
    )
    .unwrap();
    assert_eq!(douts[0].script, script);
}
