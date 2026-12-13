use rbitcoin_primitives::Fk;
use rbitcoin_query::archive::CreatePin;
use rbitcoin_query::archive::CreatePinInner;
use rbitcoin_query::in_flight::*;
use rbitcoin_store::{OutputRecord, TxRecord};

fn pin(id: u64) -> CreatePin {
    let mut txid = [0u8; 32];
    txid[..8].copy_from_slice(&id.to_le_bytes());
    pin_with_txid(txid)
}

fn pin_with_txid(txid: [u8; 32]) -> CreatePin {
    CreatePinInner::records(
        TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![OutputRecord::unspent(1, vec![0x51])],
    )
}

/// Ids 10 and 12 leave a hole at 11. Dropping the low pin advances the base.
/// Dropping the higher of two pin packs that share a txid leaves the lower
/// pin and clears `creates` (the newer fk is gone, not restored).
#[test]
fn out_base_keeps_a_hole_and_a_lower_pin() {
    let mut m = InFlight::new();
    let low = pin(10);
    let high = pin(12);
    m.note_pins([(Fk(10), &low)], Some(1));
    m.note_pins([(Fk(12), &high)], Some(2));
    assert_eq!(m.out_base(), Some(10));
    assert!(m.get_out(11).is_none());
    assert_eq!(m.get_out(12).map(|pin| pin.tx().txid), Some(high.tx().txid));
    m.prune_below_height(Some(2));
    assert_eq!(m.out_base(), Some(12));
    assert!(m.get_out(10).is_none());
    assert!(m.get_out(12).is_some());

    let txid = [0x44; 32];
    let older = pin_with_txid(txid);
    let newer = pin_with_txid(txid);
    m.note_pins([(Fk(20), &older)], Some(3));
    m.note_pins([(Fk(21), &newer)], Some(4));
    m.drop_from_height(4);
    assert_eq!(
        m.get_create_fk(&txid),
        None,
        "creates must not point at the dropped pack"
    );
    assert!(m.get_out(20).is_some());
    assert!(m.get_out(21).is_none());
}

/// A creates-only row and a pin for the same txid can share a height.
/// Pruning that height must not delete a newer pack's fk.
#[test]
fn merged_height_pin_keeps_the_newer_fk() {
    let mut m = InFlight::new();
    let txid = [0x55; 32];
    let older = pin_with_txid(txid);
    let newer = pin_with_txid(txid);
    m.note_creates([(txid, Fk(1))], Some(1));
    m.note_pins([(Fk(1), &older)], Some(1));
    m.note_pins([(Fk(2), &newer)], Some(2));
    m.prune_below_height(Some(2));
    assert_eq!(m.get_create_fk(&txid), Some(Fk(2)));
    assert!(m.get_out(2).is_some());
    assert!(m.get_out(1).is_none());
}

#[test]
fn null_fk_pin_does_not_keep_a_create() {
    let mut m = InFlight::new();
    let p = pin(1);
    m.note_pins([(Fk(0), &p)], Some(1));
    assert_eq!(m.get_create_fk(&p.tx().txid), None);
    m.prune_below_height(Some(2));
    assert!(m.is_empty());
    assert_eq!(m.size_snapshot().2, 0);
}

#[test]
fn creates_only_resolves_txid() {
    let mut m = InFlight::new();
    let mut tid = [0u8; 32];
    tid[0] = 0xab;
    m.note_creates([(tid, Fk(42))], None);
    assert_eq!(m.get_create_fk(&tid), Some(Fk(42)));
    assert!(m.get_out(42).is_none(), "creates-only has no denserels pin");
}

/// Two fks for one txid count as an eviction. Consuming the last count
/// forgets the row. `== 0` vs `!= 0` would leak it.
#[test]
fn create_fk_eviction_is_consumed_to_zero() {
    let mut m = InFlight::new();
    let tid = [0x77u8; 32];
    m.note_create_fk(tid, Fk(1));
    m.note_create_fk(tid, Fk(2));
    m.note_create_fk(tid, Fk(3));
    assert!(m.consume_eviction(&tid));
    assert!(m.consume_eviction(&tid), "two overwrites are two evictions");
    assert!(!m.consume_eviction(&tid), "evictions are spent to zero");
    // The create row is still fk 3, so 4 and 5 are two more overwrites.
    m.note_create_fk(tid, Fk(4));
    m.note_create_fk(tid, Fk(5));
    assert!(m.consume_eviction(&tid));
    assert!(m.consume_eviction(&tid));
    assert!(
        !m.consume_eviction(&tid),
        "the second pair is spent to zero"
    );
}

/// `is_empty` needs both maps empty. An untagged pack still counts in
/// `pack_count`.
#[test]
fn empty_and_pack_count_see_untagged_creates() {
    let mut m = InFlight::new();
    assert!(m.is_empty());
    assert_eq!(m.pack_count(), 0);
    let tid = [0x12u8; 32];
    m.note_creates([(tid, Fk(7))], None);
    assert!(!m.is_empty());
    assert_eq!(m.pack_count(), 1, "untagged creates are one pack");
    m.clear();
    assert!(m.is_empty());
    assert_eq!(m.pack_count(), 0);
    let p = pin(3);
    m.note_pins([(Fk(3), &p)], Some(1));
    assert_eq!(m.pack_count(), 1);
    m.note_creates([(tid, Fk(9))], None);
    assert_eq!(m.pack_count(), 2, "tagged pin pack plus untagged creates");
}

#[test]
fn size_snapshot_counts_packs_and_bytes() {
    let mut m = InFlight::new();
    let p1 = pin(1);
    let p2 = pin(2);
    m.note_pins([(Fk(1), &p1)], Some(1));
    m.note_pins([(Fk(2), &p2)], Some(2));
    let (packs, entries, bytes) = m.size_snapshot();
    assert_eq!(packs, 2);
    assert_eq!(entries, 2);
    assert!(bytes > 0, "expected non-zero approx bytes");
    assert!(bytes < 4096, "bytes={bytes}");
    let again = m.size_snapshot();
    assert_eq!(
        (packs, entries, bytes),
        again,
        "size_snapshot must reuse cached bytes (no pin walk)"
    );
}

/// The pin estimate falls to zero when every pack is pruned, but the maps
/// keep the capacity they grew to; `map_bytes` meters that capacity.
#[test]
fn map_bytes_meter_the_capacity_a_prune_leaves() {
    let mut m = InFlight::new();
    let pins: Vec<CreatePin> = (1..=2_000).map(pin).collect();
    m.note_pins(
        pins.iter().enumerate().map(|(i, p)| (Fk(i as u64 + 1), p)),
        Some(1),
    );
    let full = m.map_bytes();
    let txid_map = rbitcoin_primitives::heap_bytes::hash_table_bytes::<[u8; 32], Fk>(2_000);
    assert!(full >= txid_map, "{full} < {txid_map}");
    m.prune_below_height(Some(2));
    assert_eq!(m.size_snapshot().2, 0);
    assert!(m.map_bytes() >= txid_map, "{}", m.map_bytes());
}

/// Noting the id that is already the window base replaces that pin.
#[test]
fn renoting_the_base_id_keeps_one_entry() {
    let mut m = InFlight::new();
    let first = pin(10);
    let again = pin(10);
    m.note_pins([(Fk(10), &first)], Some(1));
    m.note_pins([(Fk(10), &again)], Some(1));
    assert_eq!(m.entry_count(), 1);
    assert_eq!(m.get_out(10).expect("base pin").tx().txid, again.tx().txid);
    let beside = pin(11);
    m.note_pins([(Fk(11), &beside)], Some(1));
    assert_eq!(m.entry_count(), 2);
    assert!(m.get_out(11).is_some());
}

#[test]
fn get_misses_until_note() {
    let mut m = InFlight::new();
    let p = pin(1);
    assert!(m.get_create_fk(&p.tx().txid).is_none());
    m.note_pins([(Fk(1), &p)], Some(1));
    assert!(m.get_create_fk(&p.tx().txid).is_some());
    assert!(m.get_out(1).is_some());
}

#[test]
fn prune_drops_whole_old_packs() {
    let mut m = InFlight::new();
    let a = pin(10);
    let b = pin(50);
    m.note_pins([(Fk(10), &a)], Some(1));
    m.note_pins([(Fk(50), &b)], Some(3));
    assert_eq!(m.pack_count(), 2);
    m.prune_below_height(Some(2));
    assert_eq!(m.pack_count(), 1);
    assert!(m.get_out(50).is_some());
    assert!(m.get_out(10).is_none());
}

/// Drop is pack height vs the wave's pre-TipOnly drain+fence snapshot,
/// not `tx.head` occupied or `confirmed[]` HWM (mainnet 931147 / 945952).
#[test]
fn prune_below_height_drops_strictly_below() {
    let mut m = InFlight::new();
    let confirmed = pin(10);
    let ahead = pin(50);
    m.note_pins([(Fk(10), &confirmed)], Some(5));
    m.note_pins([(Fk(50), &ahead)], Some(6));
    m.prune_below_height(None);
    assert_eq!(m.pack_count(), 2, "no snapshot: keep every pack");

    m.prune_below_height(Some(5));
    assert!(
        m.get_create_fk(&confirmed.tx().txid).is_some(),
        "equality keeps (drop is strictly below)"
    );
    assert!(m.get_create_fk(&ahead.tx().txid).is_some());

    m.prune_below_height(Some(6));
    assert!(
        m.get_create_fk(&confirmed.tx().txid).is_none(),
        "height 5 is below noted 6"
    );
    assert!(
        m.get_create_fk(&ahead.tx().txid).is_some(),
        "height == noted keeps"
    );

    m.prune_below_height(Some(7));
    assert!(m.is_empty());
}

#[test]
fn prune_below_height_keeps_untagged() {
    let mut m = InFlight::new();
    let a = pin(10);
    let b = pin(20);
    m.note_pins([(Fk(10), &a)], Some(1));
    m.note_pins([(Fk(20), &b)], None);
    m.prune_below_height(Some(99));
    assert!(m.get_create_fk(&a.tx().txid).is_none());
    assert!(m.get_create_fk(&b.tx().txid).is_some(), "untagged stays");
}

#[test]
fn prune_below_height_drops_height_index_prefix() {
    let mut m = InFlight::new();
    let pins: Vec<_> = (1u32..=20).map(|h| (h, pin(u64::from(h)))).collect();
    for (h, p) in &pins {
        m.note_pins([(Fk(u64::from(*h)), p)], Some(*h));
    }
    m.prune_below_height(Some(10));
    assert_eq!(m.pack_count(), 11, "heights 10..=20");
    assert!(m.get_out(9).is_none());
    assert!(m.get_out(10).is_some());
    assert!(m.get_out(20).is_some());
    m.drop_from_height(15);
    assert!(m.get_out(14).is_some());
    assert!(m.get_out(15).is_none());
    assert!(m.get_out(20).is_none());
    assert_eq!(m.pack_count(), 5, "heights 10..=14");
}

#[test]
fn drop_from_height_keeps_lower_and_untagged() {
    let mut m = InFlight::new();
    let a = pin(10);
    let b = pin(20);
    let c = pin(30);
    m.note_pins([(Fk(10), &a)], Some(1));
    m.note_pins([(Fk(20), &b)], Some(3));
    m.note_pins([(Fk(30), &c)], None);
    m.drop_from_height(3);
    assert!(m.get_create_fk(&a.tx().txid).is_some());
    assert!(m.get_create_fk(&b.tx().txid).is_none());
    assert!(m.get_create_fk(&c.tx().txid).is_some(), "untagged stays");
}

#[test]
fn clear_drops_all_packs_and_entries() {
    let mut m = InFlight::new();
    for i in 1u64..=5 {
        let p = pin(i);
        m.note_pins([(Fk(i), &p)], Some(i as u32));
    }
    assert_eq!(m.pack_count(), 5);
    assert_eq!(m.entry_count(), 5);
    m.clear();
    assert_eq!(m.pack_count(), 0);
    assert_eq!(m.entry_count(), 0);
    assert!(m.is_empty());
    let p = pin(99);
    m.note_pins([(Fk(99), &p)], Some(9));
    assert_eq!(m.pack_count(), 1);
    assert!(m.get_out(99).is_some());
    assert!(m.get_out(1).is_none());
}

/// BIP30 overwrite (91722 then 91880): prune of the older pack must not
/// drop the last-write fk from `creates`.
#[test]
fn prune_older_pack_keeps_newer_same_txid_last_write() {
    let mut m = InFlight::new();
    let mut txid = [0u8; 32];
    txid[0] = 0xe3;
    let old = pin_with_txid(txid);
    let new = pin_with_txid(txid);
    m.note_pins([(Fk(91722), &old)], Some(91722));
    m.note_pins([(Fk(91880), &new)], Some(91880));
    assert_eq!(m.get_create_fk(&txid), Some(Fk(91880)));
    m.prune_below_height(Some(91750));
    assert_eq!(
        m.get_create_fk(&txid),
        Some(Fk(91880)),
        "prune of 91722 must not drop last-write at 91880"
    );
    assert!(m.get_out(91880).is_some());
    assert!(m.get_out(91722).is_none());
}

/// Disconnect drops packs newest-first. Dropping the newer of two
/// same-txid packs must not leave `creates` pointing at the dropped
/// pack's fk, and the older pack's later prune must still clean up.
#[test]
fn drop_newer_same_txid_does_not_strand_creates() {
    let mut m = InFlight::new();
    let mut txid = [0u8; 32];
    txid[0] = 0xe3;
    let old = pin_with_txid(txid);
    let new = pin_with_txid(txid);
    m.note_pins([(Fk(1), &old)], Some(91722));
    m.note_pins([(Fk(2), &new)], Some(91880));
    m.drop_from_height(91880);
    assert_ne!(
        m.get_create_fk(&txid),
        Some(Fk(2)),
        "creates must not point at the dropped pack"
    );
    assert!(m.get_out(2).is_none());
    m.prune_below_height(Some(91723));
    assert_eq!(m.get_create_fk(&txid), None);
    assert!(m.is_empty(), "no leaked entries after both packs retire");
}

#[test]
fn prune_older_creates_only_keeps_newer_same_txid() {
    let mut m = InFlight::new();
    let mut txid = [0u8; 32];
    txid[0] = 0xe3;
    m.note_creates([(txid, Fk(1))], Some(91722));
    m.note_creates([(txid, Fk(2))], Some(91880));
    m.prune_below_height(Some(91750));
    assert_eq!(m.get_create_fk(&txid), Some(Fk(2)));
}

#[test]
fn same_txid_overwrite_does_not_double_count_creates_bytes() {
    let mut m = InFlight::new();
    let mut txid = [0u8; 32];
    txid[0] = 0xe3;
    m.note_creates([(txid, Fk(1))], Some(91722));
    let (_, _, once) = m.size_snapshot();
    m.note_creates([(txid, Fk(2))], Some(91880));
    let (_, _, twice) = m.size_snapshot();
    assert_eq!(
        twice, once,
        "creates map still holds one slot; iflight= must not grow on clobber"
    );
    m.prune_below_height(Some(91750));
    let (_, _, after) = m.size_snapshot();
    assert_eq!(after, once);
}

#[test]
fn prune_keeps_the_next_pack_lowest_out() {
    let mut m = InFlight::new();
    let low = pin(10);
    let mid = pin(30);
    let high = pin(20);
    m.note_pins([(Fk(10), &low), (Fk(30), &mid)], Some(1));
    m.note_pins([(Fk(20), &high)], Some(2));
    assert_eq!(m.by_height.get(&1).unwrap().lowest_out(), Some(10));
    assert_eq!(m.by_height.get(&2).unwrap().lowest_out(), Some(20));
    let lower = pin(15);
    m.note_pins([(Fk(15), &lower)], Some(2));
    assert_eq!(m.by_height.get(&2).unwrap().lowest_out(), Some(15));
    m.prune_below_height(Some(2));
    assert_eq!(m.min_out_id(), Some(15));
    assert_eq!(m.by_height.get(&2).unwrap().lowest_out(), Some(15));

    let again = pin(20);
    let later = pin(40);
    m.note_pins([(Fk(20), &again), (Fk(40), &later)], Some(3));
    m.prune_below_height(Some(3));
    assert_eq!(
        m.min_out_id(),
        Some(40),
        "a shared id removed with the older pack is not the survivor's minimum"
    );
    assert!(m.get_out(20).is_none());
    assert!(m.get_out(40).is_some());
}

#[test]
fn min_out_id_follows_note_and_prune() {
    let mut m = InFlight::new();
    assert_eq!(m.min_out_id(), None);
    let low = pin(10);
    let high = pin(50);
    m.note_pins([(Fk(50), &high)], Some(3));
    assert_eq!(m.min_out_id(), Some(50));
    m.note_pins([(Fk(10), &low)], Some(1));
    assert_eq!(m.min_out_id(), Some(10));
    m.prune_below_height(Some(2));
    assert_eq!(m.min_out_id(), Some(50));
    assert!(m.get_out(10).is_none());
    m.drop_from_height(3);
    assert_eq!(m.min_out_id(), None);
    assert!(m.get_out(50).is_none());
}

#[test]
fn empty_note_is_noop() {
    let mut m = InFlight::new();
    m.note_pins(std::iter::empty(), Some(1));
    m.note_creates(std::iter::empty(), Some(1));
    assert!(m.is_empty());
    assert_eq!(m.pack_count(), 0);
}

/// The estimate charges 40 B for each txid entry and each pin beside the
/// pin's own bytes; the maps' heap past it leaves those out, so the two
/// together count the pins once and the maps once.
#[test]
fn the_estimate_and_the_maps_past_it_count_each_entry_once() {
    let mut m = InFlight::new();
    let pins: Vec<CreatePin> = (1..=500).map(pin).collect();
    m.note_pins(
        pins.iter().enumerate().map(|(i, p)| (Fk(i as u64 + 1), p)),
        Some(1),
    );
    let payload: u64 = pins
        .iter()
        .map(|p| rbitcoin_query::archive::create_pin_approx_bytes(p) as u64)
        .sum();
    let est = m.size_snapshot().2;
    assert_eq!(est + m.map_bytes_past_estimate(), payload + m.map_bytes());
}

#[test]
fn prune_and_drop_shrink_oversized_creates_and_out_window() {
    let mut m = InFlight::new();
    let mut next_id = 1u64;
    for h in 1u32..=20 {
        let batch: Vec<(Fk, CreatePin)> = (0..1_000)
            .map(|_| {
                let id = next_id;
                next_id += 1;
                (Fk(id), pin(id))
            })
            .collect();
        m.note_pins(batch.iter().map(|(fk, p)| (*fk, p)), Some(h));
    }
    let peak_map = m.map_bytes();
    assert!(
        peak_map > 1_000_000,
        "peak map bytes should exceed 1 MiB: {peak_map}"
    );

    m.prune_below_height(Some(20));
    assert_eq!(m.entry_count(), 1_000);
    let after_prune = m.map_bytes();
    assert!(
        after_prune < peak_map / 2,
        "prune must shrink oversized tables: peak={peak_map} after={after_prune}"
    );
    for id in 19_001u64..=20_000 {
        let p = m.get_out(id).expect("surviving pin");
        assert_eq!(m.get_create_fk(&p.tx().txid), Some(Fk(id)));
    }
    let surviving_payload: u64 = (19_001u64..=20_000)
        .map(|id| rbitcoin_query::archive::create_pin_approx_bytes(m.get_out(id).unwrap()) as u64)
        .sum();
    assert_eq!(
        m.size_snapshot().2 + m.map_bytes_past_estimate(),
        surviving_payload + m.map_bytes()
    );

    for h in 21u32..=40 {
        let batch: Vec<(Fk, CreatePin)> = (0..1_000)
            .map(|_| {
                let id = next_id;
                next_id += 1;
                (Fk(id), pin(id))
            })
            .collect();
        m.note_pins(batch.iter().map(|(fk, p)| (*fk, p)), Some(h));
    }
    let second_peak = m.map_bytes();
    m.drop_from_height(21);
    assert_eq!(m.entry_count(), 1_000);
    let after_drop = m.map_bytes();
    assert!(
        after_drop < second_peak / 2,
        "drop_from_height must shrink oversized tables: peak={second_peak} after={after_drop}"
    );
}

/// Two creates 100k ids apart: the out window spans the gap while the creates
/// map stays tiny, so only the window's own shrink can meet the bound.
#[test]
fn prune_and_drop_shrink_a_sparse_out_window() {
    for prune in [true, false] {
        let mut m = InFlight::new();
        m.note_pins([(Fk(1), &pin(1))], Some(1));
        m.note_pins([(Fk(100_000), &pin(100_000))], Some(2));
        let peak = m.map_bytes();
        if prune {
            m.prune_below_height(Some(2));
        } else {
            m.drop_from_height(2);
        }
        assert_eq!(m.entry_count(), 1);
        let after = m.map_bytes();
        assert!(after < peak / 4, "prune={prune} peak={peak} after={after}");
    }
}
