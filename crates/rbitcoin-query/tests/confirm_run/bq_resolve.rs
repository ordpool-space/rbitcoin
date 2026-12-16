use bitcoin::absolute::LockTime;
use bitcoin::block::{Header, Version};
use bitcoin::consensus::encode::serialize;
use bitcoin::hashes::Hash;
use bitcoin::transaction::Version as TxVersion;
use bitcoin::Block;
use bitcoin::{
    Amount, BlockHash, CompactTarget, OutPoint, ScriptBuf, Sequence, Transaction, TxIn,
    TxMerkleNode, TxOut, Txid, Witness,
};
use rbitcoin_consensus::mine_empty_regtest;
use rbitcoin_consensus::{ChainParams, Milestone};
use rbitcoin_primitives::Height;
use rbitcoin_query::accept_and_connect_block;
use rbitcoin_query::confirm_run::bq_resolve::*;
use rbitcoin_query::Query;
use rbitcoin_query::TxPrecompute;
fn numbered_txid(i: u32) -> [u8; 32] {
    let mut t = [0u8; 32];
    t[..4].copy_from_slice(&i.to_le_bytes());
    t[31] = 1;
    t
}

fn tmp_query() -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled("bq-resolve")
}

fn take_emitted(q: &Query, wave: &BqResolveWave) {
    assert!(take_wave_items_for_load(q, &wave.items, q.lookup_taken_gen()).unwrap());
}

fn resolve_wave(
    q: &Query,
    params: &ChainParams,
    milestone: Milestone,
    heights: &[u32],
) -> BqResolveWave {
    resolve_wave_with(
        q,
        params,
        milestone,
        heights,
        &mut UndrainedCreates::default(),
    )
}

/// One wave on the lookup thread's own set, as the thread runs wave after wave.
fn resolve_wave_with(
    q: &Query,
    params: &ChainParams,
    milestone: Milestone,
    heights: &[u32],
    undrained: &mut UndrainedCreates,
) -> BqResolveWave {
    resolve_wave_selected_at(
        q,
        params,
        milestone,
        heights,
        q.lookup_taken_gen(),
        undrained,
    )
}

/// One wave whose heights were selected under re-arm generation `gen`.
fn resolve_wave_selected_at(
    q: &Query,
    params: &ChainParams,
    milestone: Milestone,
    heights: &[u32],
    gen: u32,
    undrained: &mut UndrainedCreates,
) -> BqResolveWave {
    confirm_bq_resolve_wave_capped(
        q,
        params,
        milestone,
        heights,
        gen,
        BQ_RESOLVE_WAVE_MAX_BLOCKS,
        BQ_RESOLVE_WAVE_MAX_INPUTS,
        undrained,
    )
    .unwrap()
}

/// Genesis connected, then `n` empty blocks on the body queue. Returns their
/// heights.
fn queue_empty_chain(q: &Query, params: &ChainParams, n: u32) -> Vec<u32> {
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(q, params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=n {
        time += 600;
        let b = mine_empty_regtest(prev, time, h);
        prev = b.block_hash();
        q.block_queue_enqueue(h, prev.to_byte_array(), 1, &serialize(&b))
            .unwrap();
    }
    (1..=n).collect()
}

/// Genesis connected, then block 1 and a block 2 that spends block 1's
/// coinbase. Both are on the body queue. Returns block 1 and the txid
/// block 2 spends. A wave reads identity only, so the spend need not be
/// mature.
fn queue_parent_and_child(q: &Query, params: &ChainParams) -> (Block, [u8; 32]) {
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(q, params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let b1 = mine_empty_regtest(genesis.block_hash(), genesis.header.time + 600, 1);
    let parent = b1.txdata[0].compute_txid();
    let b2 = super::mine(
        b1.block_hash(),
        b1.header.time + 600,
        2,
        vec![spend_op_true(parent, 0, Amount::from_sat(48_0000_0000))],
    );
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    q.block_queue_enqueue(2, b2.block_hash().to_byte_array(), 2, &serialize(&b2))
        .unwrap();
    (b1, parent.to_byte_array())
}

fn resolve_and_take(q: &Query, params: &ChainParams, heights: &[u32]) -> BqResolveWaveStats {
    let wave = resolve_wave(q, params, Milestone::NONE, heights);
    take_emitted(q, &wave);
    wave.stats
}

fn spend_op_true(prev: Txid, vout: u32, value: Amount) -> Transaction {
    Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint { txid: prev, vout },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value,
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

#[test]
fn wire_input_count_matches_serialized_block() {
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let n: u32 = genesis
        .txdata
        .iter()
        .map(|tx| tx.input.len() as u32)
        .fold(0u32, u32::saturating_add);
    assert_eq!(
        rbitcoin_store::block_wire_input_count(&serialize(&genesis)),
        Some(n)
    );
    let g_cb = genesis.txdata[0].compute_txid();
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(49_0000_0000))],
    );
    let n1: u32 = b1
        .txdata
        .iter()
        .map(|tx| tx.input.len() as u32)
        .fold(0u32, u32::saturating_add);
    assert_eq!(
        rbitcoin_store::block_wire_input_count(&serialize(&b1)),
        Some(n1)
    );
    assert!(n1 >= 2, "coinbase + spend");
}

#[test]
fn push_resolve_keys_dedups_same_prev_txid() {
    let params = ChainParams::regtest();
    let prev = Txid::from_byte_array([0x11u8; 32]);
    let spend = Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            },
            TxIn {
                previous_output: OutPoint {
                    txid: prev,
                    vout: 1,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            },
        ],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let height = params.btc.bip34_height;
    let block = Block {
        header: Header {
            version: Version::from_consensus(4),
            prev_blockhash: BlockHash::from_byte_array([0u8; 32]),
            merkle_root: TxMerkleNode::from_byte_array([0u8; 32]),
            time: 0,
            bits: CompactTarget::from_consensus(0x207f_ffff),
            nonce: 0,
        },
        txdata: vec![super::coinbase(height), spend],
    };
    let pres: Vec<TxPrecompute> = block.txdata.iter().map(TxPrecompute::from_tx).collect();
    let mut keys = WaveKeys::default();
    let skip = UndrainedCreates::default();
    let spends = push_resolve_keys(&params, height, &block, &pres, &skip, &mut keys, 1);
    assert_eq!(keys.need.len(), 1);
    assert!(keys.need.contains(&prev.to_byte_array()));
    assert!(keys.skipped.is_empty());
    assert_eq!(
        spends,
        vec![prev.to_byte_array()],
        "one key per parent txid"
    );
    let mut skip_same = UndrainedCreates::default();
    skip_same.note_block(height, std::iter::once(prev.to_byte_array()));
    let mut keys2 = WaveKeys::default();
    let skipped = push_resolve_keys(&params, height, &block, &pres, &skip_same, &mut keys2, 1);
    assert!(
        keys2.need.is_empty(),
        "a prev the set holds is not TipOnly need"
    );
    assert_eq!(
        keys2.skipped,
        vec![prev.to_byte_array(), prev.to_byte_array()],
        "each skipped input is kept, to go back into the need if its create drains"
    );
    let empty = UndrainedCreates::default();
    assert_eq!(
        keys2.readmit(&skip_same),
        2,
        "still skipped: two inputs left out"
    );
    assert!(keys2.need.is_empty() && keys2.skipped.is_empty());
    keys2.skipped.push(prev.to_byte_array());
    assert_eq!(keys2.readmit(&empty), 0);
    assert!(
        keys2.need.contains(&prev.to_byte_array()),
        "a prev the set no longer holds is TipOnly need again"
    );
    assert_eq!(
        skipped,
        vec![prev.to_byte_array()],
        "spend_keys must still carry same-wave prevs for in-flight stamp"
    );

    // Regtest BIP34 starts at height 1. Height 0 still records the create txid.
    let pre = Block {
        header: block.header,
        txdata: block.txdata.clone(),
    };
    let pre_pres: Vec<TxPrecompute> = pre.txdata.iter().map(TxPrecompute::from_tx).collect();
    let cb = pre_pres[0].txid;
    let mut pre_keys = WaveKeys::default();
    push_resolve_keys(&params, 0, &pre, &pre_pres, &skip, &mut pre_keys, 1);
    assert!(
        pre_keys.need.contains(&cb),
        "before BIP34 the create txid is a resolve key"
    );
    let mut skip_cb = UndrainedCreates::default();
    skip_cb.note_block(0, std::iter::once(cb));
    let mut hidden = WaveKeys::default();
    push_resolve_keys(&params, 0, &pre, &pre_pres, &skip_cb, &mut hidden, 1);
    assert!(
        !hidden.need.contains(&cb),
        "a skipped create txid is not a TipOnly key"
    );
}

#[test]
fn same_wave_create_is_not_tiponly_need() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let g_cb = genesis.txdata[0].compute_txid();
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(49_0000_0000))],
    );
    let h1_create = b1.txdata[1].compute_txid();
    let b2 = super::mine(
        b1.block_hash(),
        b1.header.time + 600,
        2,
        vec![spend_op_true(h1_create, 0, Amount::from_sat(48_0000_0000))],
    );
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    q.block_queue_enqueue(2, b2.block_hash().to_byte_array(), 2, &serialize(&b2))
        .unwrap();
    let wave = resolve_wave(&q, &params, Milestone::NONE, &[1, 2]);
    assert_eq!(wave.items.len(), 2);
    assert_eq!(
        wave.stats.keys, 1,
        "same-wave h=1 create must not be TipOnly need; archived genesis still is"
    );
    assert!(
        wave.stats.hits >= 1,
        "archived genesis parent must still TipOnly-hit"
    );
    let h1 = h1_create.to_byte_array();
    assert!(
        wave.parent_ids.get(&h1).is_none(),
        "same-wave create is not a TipOnly skeleton id"
    );
    assert!(
        wave.items[1].2.spend_keys.contains(&h1),
        "h=2 spend_keys must name the same-wave parent so load stamp can in-flight bind"
    );
}

/// Block 1 went to load in an earlier wave and is not connected. Load holds
/// its creates in-flight, so the wave for block 2 does not read them from
/// `tx.head`.
#[test]
fn earlier_wave_create_above_the_snapshot_is_not_tiponly_need() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (_b1, parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1], &mut undrained);
    take_emitted(&q, &first);

    let second = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(second.items.len(), 1);
    assert_eq!(
        second.stats.keys, 0,
        "block 1 is above the drain+fence snapshot: its create is load's in-flight bind"
    );
    assert_eq!(second.stats.undrained_skip, 1);
    assert!(second.parent_ids.get(&parent).is_none());
    assert!(
        second.items[0].2.spend_keys.contains(&parent),
        "spend_keys still name the parent so load can bind it in-flight"
    );
}

/// Once the drain and the fence have passed block 1, load may have dropped
/// its pack: the wave reads the parent from `tx.head` again.
#[test]
fn create_the_snapshot_has_passed_is_tiponly_need_again() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (b1, parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1], &mut undrained);
    take_emitted(&q, &first);
    accept_and_connect_block(&q, &params, Height(1), &b1, Milestone::NONE).unwrap();
    assert_eq!(q.drain_and_fence_hi(), Some(1));

    let second = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(second.stats.keys, 1);
    assert_eq!(second.stats.hits, 1);
    assert_eq!(second.stats.undrained_skip, 0);
    assert!(second.parent_ids.get(&parent).is_some());
}

/// A re-arm makes load drop every in-flight pack, so the next wave reads
/// every parent again.
#[test]
fn rearm_makes_the_next_wave_read_every_parent() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (_b1, parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1], &mut undrained);
    take_emitted(&q, &first);
    q.set_lookup_taken_hi(Some(1));

    let second = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(
        second.stats.keys, 1,
        "the parent is TipOnly need after a re-arm"
    );
    assert_eq!(second.stats.hits, 0, "block 1 is not connected");
    assert!(second.parent_ids.get(&parent).is_none());
}

/// Rows a wave decoded but did not send are selected again, and their
/// creates are still this wave's own.
#[test]
fn unsent_heights_walked_again_are_still_the_waves_own_creates() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (_b1, _parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1, 2], &mut undrained);
    assert_eq!(first.items.len(), 2);
    let again = resolve_wave_with(&q, &params, Milestone::NONE, &[1, 2], &mut undrained);
    assert_eq!(again.items.len(), 2);
    assert_eq!(again.stats.keys, 0, "the parent is this wave's own create");
}

/// The table never grows. A create that finds its bucket full overwrites
/// the lowest height there, so the newest creates are always held and the
/// oldest give way, and their spends are read from `tx.head` as before.
/// Twice the table's slots go in here with nothing drained.
#[test]
fn a_full_table_overwrites_the_oldest_create() {
    let per_block = 1_000u32;
    let blocks = 2 * UNDRAINED_SLOTS as u32 / per_block;
    let mut undrained = UndrainedCreates::default();
    for height in 0..blocks {
        let lo = height * per_block;
        undrained.note_block(height, (lo..lo + per_block).map(numbered_txid));
    }
    let newest = (blocks - 20) * per_block..blocks * per_block;
    let held_newest = newest
        .clone()
        .filter(|&i| undrained.holds(&numbered_txid(i)))
        .count();
    assert_eq!(held_newest, newest.len(), "the newest 20 blocks are held");
    let held_oldest = (0..per_block)
        .filter(|&i| undrained.holds(&numbered_txid(i)))
        .count();
    assert!(
        held_oldest < per_block as usize / 10,
        "the oldest block gave way, {held_oldest} of its creates held"
    );
}

/// A height the snapshot has reached is dead at once, while the map that
/// holds it lives on for its higher heights.
#[test]
fn a_height_the_snapshot_has_reached_is_not_held() {
    let mut undrained = UndrainedCreates::default();
    undrained.note_block(10, std::iter::once(numbered_txid(10)));
    undrained.note_block(11, std::iter::once(numbered_txid(11)));

    undrained.drop_through(Some(10));
    assert!(!undrained.holds(&numbered_txid(10)));
    assert!(undrained.holds(&numbered_txid(11)));

    undrained.drop_through(Some(9));
    assert!(
        !undrained.holds(&numbered_txid(10)),
        "a lower snapshot brings nothing back"
    );
}

/// The prune floor passed from lookup to load never moves backward within a
/// re-arm generation, and resets when the generation changes.
#[test]
fn advance_floor_is_monotone_and_resets_on_rearm() {
    let mut undrained = UndrainedCreates::default();
    undrained.rearm(1);
    assert_eq!(undrained.advance_floor(Some(100)), Some(100));
    assert_eq!(undrained.advance_floor(Some(60)), Some(100));
    assert_eq!(undrained.advance_floor(None), Some(100));
    assert_eq!(undrained.advance_floor(Some(120)), Some(120));

    undrained.rearm(2);
    assert_eq!(undrained.advance_floor(Some(60)), Some(60));
}

/// When load keeps a retained band below drain+fence, lookup keeps those
/// heights live in `UndrainedCreates` and emits the lowered floor. Dropping
/// `retain_extra` advances the floor and re-admits them to TipOnly; growing
/// `retain_extra` again clamps monotonically and does not move the floor back.
#[test]
fn retained_band_below_drain_fence_stays_undrained_and_floor_is_monotone() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (b1, parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();
    undrained.set_retain_extra(64);

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1], &mut undrained);
    take_emitted(&q, &first);
    accept_and_connect_block(&q, &params, Height(1), &b1, Milestone::NONE).unwrap();
    assert_eq!(q.drain_and_fence_hi(), Some(1));

    let second = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(second.drain_fence_hi, Some(1));
    assert_eq!(second.prune_floor, Some(0));
    assert_eq!(second.stats.keys, 0, "block 1 is inside the retained band");
    assert_eq!(second.stats.undrained_skip, 1);
    assert!(second.parent_ids.get(&parent).is_none());

    undrained.set_retain_extra(0);
    let third = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(third.drain_fence_hi, Some(1));
    assert_eq!(third.prune_floor, Some(1));
    assert_eq!(third.stats.keys, 1);
    assert_eq!(third.stats.hits, 1);
    assert_eq!(third.stats.undrained_skip, 0);
    assert!(third.parent_ids.get(&parent).is_some());

    undrained.set_retain_extra(64);
    let fourth = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(fourth.drain_fence_hi, Some(1));
    assert_eq!(
        fourth.prune_floor,
        Some(1),
        "floor must not retreat below a height already handed to load"
    );
    assert_eq!(fourth.stats.keys, 1);
    assert_eq!(fourth.stats.undrained_skip, 0);
}

/// Already-archived heights enter load's in-flight map as creates-only (no
/// `CreatePin`). Forgetting those heights keeps surrounding heights intact
/// while ensuring later waves spending them still probe `tx.head` for their
/// `create.loc` range even inside the retained band.
#[test]
fn forget_heights_drops_only_archived_heights_so_retained_spends_probe_head() {
    let mut set = UndrainedCreates::default();
    set.note_block(10, std::iter::once(numbered_txid(10)));
    set.note_block(11, std::iter::once(numbered_txid(11)));
    set.note_block(12, std::iter::once(numbered_txid(12)));
    set.forget_heights(&[11]);
    assert!(set.holds(&numbered_txid(10)));
    assert!(!set.holds(&numbered_txid(11)));
    assert!(set.holds(&numbered_txid(12)));

    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (b1, parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();
    undrained.set_retain_extra(64);

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1], &mut undrained);
    undrained.forget_heights(&[1]);
    take_emitted(&q, &first);
    accept_and_connect_block(&q, &params, Height(1), &b1, Milestone::NONE).unwrap();
    assert_eq!(q.drain_and_fence_hi(), Some(1));

    let second = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(second.drain_fence_hi, Some(1));
    assert_eq!(second.prune_floor, Some(0));
    assert_eq!(second.stats.keys, 1);
    assert_eq!(second.stats.hits, 1);
    assert_eq!(second.stats.undrained_skip, 0);
    assert!(second.parent_ids.get(&parent).is_some());
}

/// The skip and the load bind together. Wave 1 decodes block 1 and load
/// plans it, which puts its create in in-flight. Wave 2 decodes block 2,
/// which spends that create, and leaves the parent out of its read. Load
/// binds it to the fk it planned for block 1. Without in-flight the same
/// need reads `tx.head`, which block 1 has not reached, so it is an
/// unresolved parent.
#[test]
fn a_skipped_parent_binds_from_in_flight_or_not_at_all() {
    use rbitcoin_query::{
        confirm_wire_lookup_stamp, stamp_external_parents, InFlight, WireLoadPipeline,
    };
    use std::sync::Arc;

    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let (b1, parent) = queue_parent_and_child(&q, &params);
    let mut undrained = UndrainedCreates::default();

    let first = resolve_wave_with(&q, &params, Milestone::NONE, &[1], &mut undrained);
    let mut in_flight = InFlight::new();
    let plan = {
        let pipe = WireLoadPipeline {
            path_lo: 1,
            parent_hash: None,
            next_tx_start: q.tx_body_count().saturating_add(1),
            in_flight: &in_flight,
            skeleton: Some(first.parent_ids.clone()),
            carried_need: Vec::new(),
            carried_header_fks: Vec::new(),
            carried_header_hashes: Vec::new(),
        };
        let items = [(Height(1), Arc::new(b1.clone()), None)];
        confirm_wire_lookup_stamp(&q, &params, Milestone::NONE, &items, Some(&pipe))
            .unwrap()
            .plan
            .expect("block 1 is a new body")
    };
    let planned_fk = plan.planned_fks[0];
    in_flight.note_pins(
        plan.planned_fks
            .iter()
            .zip(plan.batch_pin.iter())
            .map(|(fk, pin)| (*fk, pin)),
        Some(1),
    );
    take_emitted(&q, &first);

    let second = resolve_wave_with(&q, &params, Milestone::NONE, &[2], &mut undrained);
    assert_eq!(second.stats.undrained_skip, 1);
    assert!(second.parent_ids.get(&parent).is_none());

    let bound = stamp_external_parents(
        q.store(),
        &[parent],
        &in_flight,
        Some(&second.parent_ids),
        q.confirm_stats(),
    )
    .unwrap();
    assert_eq!(
        bound.resolved.get(&parent).copied(),
        Some(planned_fk),
        "the skipped parent is the create load planned for block 1"
    );
    assert!(
        bound.from_head.is_empty(),
        "in-flight bound it, so no warning"
    );

    match stamp_external_parents(
        q.store(),
        &[parent],
        &InFlight::new(),
        Some(&second.parent_ids),
        q.confirm_stats(),
    ) {
        Err(e) => assert!(e.to_string().contains("parent create_fk unresolved"), "{e}"),
        Ok(stamp) => panic!(
            "a skipped parent with no in-flight create bound to {:?}",
            stamp.resolved.get(&parent)
        ),
    }
}

/// Hashes every txid to one value, so all of them share one bucket and one
/// tag in the [`UndrainedCreates`] table.
#[derive(Clone, Copy, Default)]
struct OneSlot;

impl std::hash::BuildHasher for OneSlot {
    type Hasher = OneSlot;
    fn build_hasher(&self) -> OneSlot {
        OneSlot
    }
}

impl std::hash::Hasher for OneSlot {
    fn finish(&self) -> u64 {
        0
    }
    fn write(&mut self, _bytes: &[u8]) {}
}

/// A tag shared with a recorded create leaves a parent out of the read
/// although nothing in the pipeline creates it. Here every txid shares one
/// slot, so block 2's own creates hide block 1's coinbase, which is
/// connected and in `tx.head`. Load finds the parent in neither in-flight
/// nor the skeleton, reads that one key from `tx.head`, binds it with the
/// ranges `tx.head` gives, and warns with the block, its height, and the
/// prev. It does so for a new body (the plan) and again once that body is
/// archived (the archived stamp).
#[test]
fn a_forced_tag_collision_reads_the_parent_from_tx_head_and_warns() {
    use rbitcoin_query::{confirm_wire_lookup_stamp, InFlight, WireLoadPipeline};
    use std::sync::Arc;

    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let b1 = mine_empty_regtest(genesis.block_hash(), genesis.header.time + 600, 1);
    accept_and_connect_block(&q, &params, Height(1), &b1, Milestone::NONE).unwrap();
    let parent = b1.txdata[0].compute_txid();
    let b2 = super::mine(
        b1.block_hash(),
        b1.header.time + 600,
        2,
        vec![spend_op_true(parent, 0, Amount::from_sat(48_0000_0000))],
    );
    q.block_queue_enqueue(2, b2.block_hash().to_byte_array(), 2, &serialize(&b2))
        .unwrap();
    let (on_disk, pair) = q
        .store()
        .get_fk_by_txid_batch(&[parent.to_byte_array()])
        .unwrap()[0]
        .1
        .expect("block 1's coinbase is in tx.head");
    let on_disk_id = on_disk.get().expect("a real fk");

    let mut undrained = UndrainedCreates::with_hasher(OneSlot);
    let wave = confirm_bq_resolve_wave_capped(
        &q,
        &params,
        Milestone::NONE,
        &[2],
        q.lookup_taken_gen(),
        BQ_RESOLVE_WAVE_MAX_BLOCKS,
        BQ_RESOLVE_WAVE_MAX_INPUTS,
        &mut undrained,
    )
    .unwrap();
    assert_eq!(
        wave.stats.undrained_skip, 1,
        "the shared slot hid the parent"
    );
    assert!(wave.parent_ids.get(&parent.to_byte_array()).is_none());

    let in_flight = InFlight::new();
    let pipe = WireLoadPipeline {
        path_lo: 2,
        parent_hash: None,
        next_tx_start: q.tx_body_count().saturating_add(1),
        in_flight: &in_flight,
        skeleton: Some(wave.parent_ids.clone()),
        // IBD load carries every wave item's spend keys.
        carried_need: wave
            .items
            .iter()
            .flat_map(|(_, _, wire)| wire.spend_keys.iter().copied())
            .collect(),
        carried_header_fks: Vec::new(),
        carried_header_hashes: Vec::new(),
    };
    let items = [(Height(2), Arc::new(b2.clone()), None)];
    let stamp = || {
        rbitcoin_log::capture_logs(true);
        let stamped = confirm_wire_lookup_stamp(&q, &params, Milestone::NONE, &items, Some(&pipe));
        let logs = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let stamped = stamped.expect("the parent binds from tx.head");
        assert_eq!(stamped.parent_pin.from_head, vec![parent.to_byte_array()]);
        let ident = stamped
            .parent_pin
            .idents
            .get(&on_disk_id)
            .expect("the parent's identity");
        assert_eq!(
            (ident.body, ident.spent, ident.n_out),
            (Some(pair.txout), Some(pair.spent), Some(pair.n_out)),
            "the ranges tx.head gives"
        );
        let warns: Vec<&String> = logs
            .iter()
            .filter(|(level, _)| *level == rbitcoin_log::Level::Warn)
            .map(|(_, line)| line)
            .collect();
        assert_eq!(warns.len(), 1, "{logs:?}");
        for part in [
            b2.block_hash().to_string(),
            "height 2".to_string(),
            parent.to_string(),
        ] {
            assert!(warns[0].contains(&part), "{part} not in {}", warns[0]);
        }
        stamped
    };

    let mut plan = stamp().plan.expect("block 2 is a new body");
    let spend = plan
        .edges
        .values()
        .flatten()
        .find(|e| e.vout != u32::MAX)
        .expect("block 2 spends block 1's coinbase");
    assert_eq!(spend.create_fk, on_disk);

    rbitcoin_query::archive::stamp_wire_plan_txstat(&q, &mut plan).unwrap();
    q.archive_commit_plan(plan).unwrap();
    assert!(stamp().plan.is_none(), "block 2's body is archived");
}

/// A height decoded again replaces that height and every height above it.
/// Lookup walks upward from the first unsent height, so the rows above a
/// re-walked height were queued again and may differ.
#[test]
fn a_height_decoded_again_replaces_it_and_every_height_above() {
    let mut undrained = UndrainedCreates::default();
    undrained.note_block(10, std::iter::once(numbered_txid(10)));
    undrained.note_block(11, std::iter::once(numbered_txid(11)));
    undrained.note_block(12, std::iter::once(numbered_txid(12)));

    undrained.note_block(11, std::iter::once(numbered_txid(99)));
    assert!(undrained.holds(&numbered_txid(10)), "height 10 stays");
    assert!(undrained.holds(&numbered_txid(99)));
    assert!(
        !undrained.holds(&numbered_txid(11)),
        "the old height 11 left"
    );
    assert!(
        !undrained.holds(&numbered_txid(12)),
        "height 12 was above the height walked again"
    );

    undrained.drop_through(Some(11));
    assert!(!undrained.holds(&numbered_txid(99)));
}

/// The set's heap is its table: none until lookup records a block, then
/// the same 8 MiB however many creates it holds or has dropped.
#[test]
fn the_sets_heap_is_its_fixed_table() {
    assert_eq!(UNDRAINED_TABLE_BYTES, 8 << 20);
    let mut undrained = UndrainedCreates::default();
    assert_eq!(undrained.heap_bytes(), 0);

    undrained.note_block(10, (0..1_000).map(numbered_txid));
    assert_eq!(undrained.heap_bytes(), UNDRAINED_TABLE_BYTES);
    undrained.drop_through(Some(10));
    undrained.rearm(7);
    undrained.note_block(11, (0..1_000).map(numbered_txid));
    assert_eq!(undrained.heap_bytes(), UNDRAINED_TABLE_BYTES);
}

/// A slot keeps a height in 24 bits. A block above that is not recorded, so
/// spends of its creates are read from `tx.head` as before, and a snapshot
/// that high passes every height the table holds.
#[test]
fn a_height_past_the_slot_width_is_not_recorded() {
    let widest = (1u32 << 24) - 2;
    let mut undrained = UndrainedCreates::default();
    undrained.note_block(widest, std::iter::once(numbered_txid(1)));
    assert!(undrained.holds(&numbered_txid(1)));

    undrained.note_block(widest + 1, std::iter::once(numbered_txid(2)));
    assert!(!undrained.holds(&numbered_txid(2)));
    assert!(undrained.holds(&numbered_txid(1)), "the lower height stays");

    undrained.drop_through(Some(u32::MAX));
    assert!(!undrained.holds(&numbered_txid(1)));
}

/// Wall-clock cost of the set per block at three pipeline depths. Each
/// block records 3,600 creates, probes 7,200 prevs (43% of them creates of
/// the live blocks, the rest txids the set never held), then moves the
/// snapshot up. `UNDRAINED_BENCH_EVICT=1` rewrites a 64 MiB buffer before
/// each block so the set starts cold, as it does between waves on a node.
#[test]
#[ignore = "wall-clock bench: cargo test --release -p rbitcoin-query --test suite undrained_set_cost_per_block -- --ignored --nocapture"]
fn undrained_set_cost_per_block() {
    const CREATES: u64 = 3_600;
    const PROBES: u64 = 7_200;
    const LIVE_PCT: u64 = 43;
    fn mix(mut z: u64) -> u64 {
        z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn txid(i: u64) -> [u8; 32] {
        let mut t = [0u8; 32];
        for (k, chunk) in t.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            chunk.copy_from_slice(&mix(i.wrapping_mul(4).wrapping_add(k as u64)).to_le_bytes());
        }
        t
    }
    let evict = std::env::var_os("UNDRAINED_BENCH_EVICT").is_some();
    let mut buf = vec![0u8; if evict { 64 << 20 } else { 0 }];
    for live in [50_000u64, 200_000, 450_000] {
        let depth = (live / CREATES) as u32;
        let (warm, timed) = (depth + 200, 1_000u32);
        let mut set = UndrainedCreates::default();
        let mut busy = std::time::Duration::ZERO;
        let (mut live_n, mut live_miss, mut old_hit) = (0u64, 0u64, 0u64);
        let mut rng = u64::from(depth);
        for h in 0..warm + timed {
            for b in buf.iter_mut().step_by(64) {
                *b = b.wrapping_add(1);
            }
            let first = u64::from(h) * CREATES;
            let creates: Vec<[u8; 32]> = (first..first + CREATES).map(txid).collect();
            let lo = u64::from(h.saturating_sub(depth)) * CREATES;
            let probes: Vec<(bool, [u8; 32])> = (0..PROBES)
                .map(|_| {
                    rng = mix(rng);
                    if h > 0 && rng % 100 < LIVE_PCT {
                        (true, txid(lo + (rng >> 8) % (first - lo)))
                    } else {
                        (false, txid(u64::MAX - (rng >> 1)))
                    }
                })
                .collect();
            let txids: Vec<[u8; 32]> = probes.iter().map(|(_, p)| *p).collect();
            let t = std::time::Instant::now();
            set.note_block(h, creates);
            let held = set.holds_each(&txids);
            set.drop_through(h.checked_sub(depth + 1));
            if h < warm {
                continue;
            }
            busy += t.elapsed();
            for ((is_live, _), held) in probes.iter().zip(held) {
                live_n += u64::from(*is_live);
                live_miss += u64::from(*is_live && !held);
                old_hit += u64::from(!*is_live && held);
            }
        }
        println!(
            "live {live}: {:.3} ms a block, live misses {:.3}%, false hits {old_hit}",
            busy.as_secs_f64() * 1e3 / f64::from(timed),
            live_miss as f64 * 100.0 / live_n as f64,
        );
    }
}

#[test]
fn bq_resolve_wave_attaches_tiponly_hits_multi_height() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let g_cb = genesis.txdata[0].compute_txid();
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(49_0000_0000))],
    );
    let b2 = super::mine(
        b1.block_hash(),
        b1.header.time + 600,
        2,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(48_0000_0000))],
    );
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    q.block_queue_enqueue(2, b2.block_hash().to_byte_array(), 2, &serialize(&b2))
        .unwrap();

    let wave = resolve_wave(&q, &params, Milestone::NONE, &[1, 2]);
    let st = wave.stats;
    assert_eq!(st.heights, 2);
    assert_eq!(wave.items.len(), 2);
    assert!(st.keys >= 1);
    assert!(st.hits >= 1);
    assert!(
        st.decode_ns > 0 && st.precompute_ns > 0 && st.collect_ns > 0 && st.head_ns > 0,
        "raw-payload wave must meter decode=/precompute=/collect=/head= (decode={} pre={} collect={} head={})",
        st.decode_ns,
        st.precompute_ns,
        st.collect_ns,
        st.head_ns
    );
    let g = g_cb.to_byte_array();
    let (fk, _body, spent, n_out) = wave
        .parent_ids
        .get(&g)
        .expect("genesis coinbase must be a TipOnly skeleton hit");
    assert!(!fk.is_null());
    assert!(
        spent.is_some(),
        "archived parent must carry spent range on the skeleton"
    );
    assert_eq!(n_out, Some(1), "loc n_out on TipOnly skeleton");
    take_emitted(&q, &wave);
    assert!(!q.block_queue_has_height(1));
    assert!(!q.block_queue_has_height(2));
    let spend_pre = &wave.items[0].2.pres[1];
    assert!(
        spend_pre.sha_prevouts().is_none(),
        "a legacy spend stores no bip143 midstates"
    );
    assert_eq!(spend_pre.txid, b1.txdata[1].compute_txid().to_byte_array());
}

#[test]
fn bq_resolve_wave_connect_precompute_omits_midstates() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let g_cb = genesis.txdata[0].compute_txid();
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(49_0000_0000))],
    );
    let expect_txid = TxPrecompute::from_tx(&b1.txdata[1]).txid;
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    let wave = resolve_wave(&q, &params, Milestone::height(100), &[1]);
    assert_eq!(wave.items.len(), 1);
    let spend_pre = &wave.items[0].2.pres[1];
    assert_eq!(spend_pre.txid, expect_txid);
    assert_eq!(spend_pre.sha_prevouts(), None);
    assert_eq!(spend_pre.sha_sequences(), None);
    assert_eq!(spend_pre.sha_outputs(), None);
}

#[test]
fn resolve_wave_takes_nine_tiny_heights() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let heights = queue_empty_chain(&q, &params, 9);
    let wave = resolve_wave(&q, &params, Milestone::NONE, &heights);
    assert_eq!(
        wave.stats.heights, 9,
        "lookup wave must outgrow the old 8-height cap (soft 64000 inputs / hard 1080 blocks)"
    );
    take_emitted(&q, &wave);
    assert!(
        !q.block_queue_has_height(1),
        "take after send dequeues the BQ row"
    );
    assert!(q.block_queue_resolved(1).is_none());
}

#[test]
fn resolve_wave_pack_limits_are_4x_load_class() {
    assert_eq!(BQ_RESOLVE_WAVE_MAX_BLOCKS, 1080);
    assert_eq!(BQ_RESOLVE_WAVE_MAX_INPUTS, 64_000);
    assert_eq!(BQ_RESOLVE_WAVE_MIN_INPUTS, 8000);
    assert_eq!(BQ_RESOLVE_WAVE_MAX_KEYS, 256_000);
    assert!(!stop_for_key_cap(BQ_RESOLVE_WAVE_MAX_KEYS, 0));
    assert!(stop_for_key_cap(BQ_RESOLVE_WAVE_MAX_KEYS, 1));
    assert!(!stop_for_key_cap(BQ_RESOLVE_WAVE_MAX_KEYS - 1, 1));
    assert!(!wave_queue_still_filling(143, 10));
    assert!(wave_queue_still_filling(144, 143));
    assert!(wave_queue_still_filling(200, 10));
    assert!(!wave_queue_still_filling(144, 144));
    assert!(!wave_queue_still_filling(100, 50));
    assert!(wave_more_remain(1, 2, false));
    assert!(!wave_more_remain(1, 1, false));
    assert!(wave_more_remain(1, 1, true));
    const {
        assert!(BQ_RESOLVE_WAVE_MAX_BLOCKS >= 144 * 4);
        assert!(BQ_RESOLVE_WAVE_MAX_INPUTS >= BQ_RESOLVE_WAVE_MIN_INPUTS * 8);
    }
    // Include-overshoot: take the crossing block, then stop.
    assert!(!bq_resolve_wave_stop_after(63_900, 1, 64_000, 1080));
    assert!(bq_resolve_wave_stop_after(64_100, 2, 64_000, 1080));
    assert!(bq_resolve_wave_stop_after(1, 1080, 64_000, 1080));
    assert!(!bq_resolve_wave_stop_after(64_000, 1079, 64_000, 1080));
}

#[test]
fn hold_partial_table() {
    const MAX_IN: u32 = BQ_RESOLVE_WAVE_MAX_INPUTS;
    const MAX_BL: usize = BQ_RESOLVE_WAVE_MAX_BLOCKS;
    // far unresolved (beyond first half of win) + fat + short → hold
    assert!(bq_resolve_wave_hold_partial(
        330, 180, 4_000, 1, 100, 191, false, MAX_IN, MAX_BL
    ));
    // above min, gap in the first half of the window → emit (load needs it)
    assert!(!bq_resolve_wave_hold_partial(
        330, 180, 9_000, 2, 100, 190, true, MAX_IN, MAX_BL
    ));
    assert!(!bq_resolve_wave_hold_partial(
        330, 180, 9_000, 2, 100, 100, true, MAX_IN, MAX_BL
    ));
    // fat BQ + full input wave → emit
    assert!(!bq_resolve_wave_hold_partial(
        330, 180, 64_100, 16, 100, 250, true, MAX_IN, MAX_BL
    ));
    // fat BQ + full block cap → emit
    assert!(!bq_resolve_wave_hold_partial(
        330, 180, 1, 1080, 100, 250, true, MAX_IN, MAX_BL
    ));
    // thin BQ + short wave, nothing more to join → emit
    assert!(!bq_resolve_wave_hold_partial(
        50, 180, 4_000, 1, 100, 250, false, MAX_IN, MAX_BL
    ));
    // rate unknown (win=0), nothing more to join → emit
    assert!(!bq_resolve_wave_hold_partial(
        330, 0, 4_000, 1, 100, 250, false, MAX_IN, MAX_BL
    ));
    assert!(!bq_resolve_wave_hold_partial(
        330, 180, 0, 0, 100, 100, true, MAX_IN, MAX_BL
    ));
    // Hard min 8000: hold a thin *far* layer when more BQ heights can
    // still join. A single block at the load frontier (tip+1) must emit.
    assert!(
        bq_resolve_wave_hold_partial(0, 180, 4_000, 1, 100, 150, true, MAX_IN, MAX_BL),
        "ready=0 must still hold a far <8000-input layer when more remain"
    );
    assert!(
        !bq_resolve_wave_hold_partial(330, 180, 4_000, 1, 100, 100, true, MAX_IN, MAX_BL),
        "one tip+1 block must emit even under the 8000-input floor"
    );
    assert!(
        bq_resolve_wave_hold_partial(0, 0, 4_000, 1, 100, 150, true, MAX_IN, MAX_BL),
        "unknown window must still hold a far <8000 layer when more remain"
    );
    assert!(
        !bq_resolve_wave_hold_partial(0, 180, 4_000, 1, 100, 100, false, MAX_IN, MAX_BL),
        "last available thin wave must emit (tip / empty BQ)"
    );
    assert!(
        !bq_resolve_wave_hold_partial(0, 0, 8_000, 1, 100, 150, true, MAX_IN, MAX_BL),
        "exactly 8000 inputs is not under the floor"
    );
    assert!(
        !bq_resolve_wave_hold_partial(90, 180, 9_000, 1, 100, 191, false, MAX_IN, MAX_BL),
        "ready equal to half the window does not hold"
    );
    assert!(!bq_resolve_wave_hold_partial(
        0, 180, 8_000, 2, 100, 100, true, MAX_IN, MAX_BL
    ));
    // remaining-loadq cap counts as at_max so a packed remaining=1 wave emits
    assert!(!bq_resolve_wave_hold_partial(
        330, 180, 8_001, 2, 100, 250, true, 8_000, 144
    ));
}

#[test]
fn fat_bq_holds_short_unresolved_tail() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=8u32 {
        time += 600;
        let b = mine_empty_regtest(prev, time, h);
        q.block_queue_enqueue(h, b.block_hash().to_byte_array(), 1, &serialize(&b))
            .unwrap();
        prev = b.block_hash();
    }
    for h in 1..=7u32 {
        q.block_queue_mark_resolve_complete(h).unwrap();
    }
    // win = 0.2 * 60 = 12; ready=8 > 6 → hold the 1-block tail
    let _ = q.block_queue_update_soft_pressure(Some(0.2));
    let st = resolve_wave(&q, &params, Milestone::NONE, &[8]).stats;
    assert_eq!(st.heights, 0, "fat BQ must not mint a 1-block layer");
    assert_eq!(
        st.decode_ns, 0,
        "hold must not consensus_decode; n_inputs is stamped at enqueue"
    );
    assert_eq!(
        st.precompute_ns, 0,
        "hold must not TxPrecompute::from_tx_wire"
    );
    assert!(!q.block_queue_is_resolve_complete(8));
    assert!(
        q.block_queue_has_height(8),
        "hold leaves raw on BQ until the wave emits"
    );
    assert!(q.block_queue_raw_payload(8).unwrap().is_some());
    assert!(q.block_queue_resolved(8).is_none());

    let _ = q.block_queue_update_soft_pressure(None);
    let st = resolve_and_take(&q, &params, &[8]);
    assert_eq!(st.heights, 1, "unknown window must allow a short wave");
    assert!(!q.block_queue_has_height(8));
}

#[test]
fn fat_bq_emits_short_wave_when_gap_is_at_load_frontier() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=20u32 {
        time += 600;
        let b = mine_empty_regtest(prev, time, h);
        q.block_queue_enqueue(h, b.block_hash().to_byte_array(), 1, &serialize(&b))
            .unwrap();
        prev = b.block_hash();
    }
    for h in 2..=20u32 {
        q.block_queue_mark_resolve_complete(h).unwrap();
    }
    // win=12; ready=20 > 6 (fat) but height 1 is path_lo — load is waiting on it.
    let _ = q.block_queue_update_soft_pressure(Some(0.2));
    let st = resolve_and_take(&q, &params, &[1]);
    assert_eq!(
        st.heights, 1,
        "unresolved height in the first half of the soft window must emit"
    );
    assert!(!q.block_queue_has_height(1));
}

#[test]
fn tip_block_emits_under_min_inputs_while_bq_filling() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=10u32 {
        time += 600;
        let b = mine_empty_regtest(prev, time, h);
        q.block_queue_enqueue(h, b.block_hash().to_byte_array(), 1, &serialize(&b))
            .unwrap();
        prev = b.block_hash();
    }
    // IBD-sized window, BQ still filling (10 < 180). Height 1 is tip+1.
    let _ = q.block_queue_update_soft_pressure(Some(3.0));
    let all: Vec<u32> = (1..=10).collect();
    let st = resolve_and_take(&q, &params, &all);
    assert_eq!(
        st.heights, 10,
        "tip+1 must emit even under 8000 inputs while the BQ is filling"
    );
    assert!(!q.block_queue_has_height(1));
    assert!(!q.block_queue_has_height(10));
}

#[test]
fn far_thin_wave_holds_under_min_inputs_when_more_remain() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=20u32 {
        time += 600;
        let b = mine_empty_regtest(prev, time, h);
        q.block_queue_enqueue(h, b.block_hash().to_byte_array(), 1, &serialize(&b))
            .unwrap();
        prev = b.block_hash();
    }
    for h in 1..=10u32 {
        q.block_queue_mark_resolve_complete(h).unwrap();
    }
    let _ = q.block_queue_update_soft_pressure(Some(3.0));
    let st = resolve_wave(&q, &params, Milestone::NONE, &[15]).stats;
    assert_eq!(
        st.heights, 0,
        "a far 1-block layer must hold under 8000 inputs while more remain"
    );
    assert_eq!(st.decode_ns, 0);
    assert_eq!(st.precompute_ns, 0);
    assert!(q.block_queue_has_height(15));
    assert!(
        q.lookup_started_hi().is_none(),
        "hold_partial must not bump started_hi; got {:?}",
        q.lookup_started_hi()
    );
}

#[test]
fn resolve_wave_emits_a_promoted_height() {
    use rbitcoin_query::{ResolvedWire, TxPrecompute};
    use std::sync::Arc;

    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let b1 = mine_empty_regtest(genesis.block_hash(), genesis.header.time + 600, 1);
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    let pres: Arc<[TxPrecompute]> = b1
        .txdata
        .iter()
        .map(TxPrecompute::from_tx)
        .collect::<Vec<_>>()
        .into();
    let wire = ResolvedWire::new(Arc::new(b1), pres);
    q.block_queue_promote_wave(vec![(1, wire, 64)]).unwrap();
    let wave = resolve_wave(&q, &params, Milestone::NONE, &[1]);
    assert_eq!(
        wave.stats.heights, 1,
        "a promoted row is still part of the wave"
    );
}

#[test]
fn bq_resolve_wave_skips_claimed_height() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let g_cb = genesis.txdata[0].compute_txid();
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(49_0000_0000))],
    );
    let b2 = super::mine(
        b1.block_hash(),
        b1.header.time + 600,
        2,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(48_0000_0000))],
    );
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    q.block_queue_enqueue(2, b2.block_hash().to_byte_array(), 2, &serialize(&b2))
        .unwrap();
    // Caller skipped height 2 (claimed / inflight) — only resolve 1.
    let st = resolve_and_take(&q, &params, &[1]);
    assert_eq!(st.heights, 1);
    assert!(!q.block_queue_has_height(1), "emitted height is dequeued");
    assert!(q.block_queue_has_height(2));
}

/// Head occupied may already cover the parent fk; prune until the parent
/// height is confirmed so stamp does not MissingPrevout (931147 / 933474).
#[test]
fn stamp_uses_inflight_until_tip_covers_parent_height() {
    use rbitcoin_query::InFlight;
    use rbitcoin_store::{OutputRecord, TxRecord};
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let parent_txid = [0x22u8; 32];
    let parent_fk = rbitcoin_primitives::Fk(99);
    let pin = rbitcoin_query::CreatePinInner::records(
        TxRecord {
            txid: parent_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![OutputRecord::unspent(1, vec![0x51])],
    );
    let mut log = InFlight::new();
    log.note_pins([(parent_fk, &pin)], Some(1));
    // Production: a wave that snapshotted drain+fence at genesis keeps height 1.
    log.prune_below_height(Some(0));
    assert!(
        log.get_create_fk(&parent_txid).is_some(),
        "in-flight must survive drain while parent height is unconfirmed"
    );
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(
            Txid::from_byte_array(parent_txid),
            0,
            Amount::from_sat(49_0000_0000),
        )],
    );
    let stamped = {
        let pipe = rbitcoin_query::WireLoadPipeline {
            path_lo: 1,
            parent_hash: None,
            next_tx_start: q.tx_body_count().saturating_add(1).max(1),
            in_flight: &log,
            skeleton: None,
            carried_need: Vec::new(),
            carried_header_fks: Vec::new(),
            carried_header_hashes: Vec::new(),
        };
        let items = [(Height(1), std::sync::Arc::new(b1), None)];
        rbitcoin_query::confirm_wire_lookup_stamp(&q, &params, Milestone::NONE, &items, Some(&pipe))
            .expect("in-flight parent must stamp until tip covers the parent height")
    };
    let plan = stamped.plan.expect("plan");
    let inp = plan
        .edges
        .values()
        .flatten()
        .find(|e| e.vout != u32::MAX)
        .expect("spend");
    assert_eq!(inp.create_fk, parent_fk);
    log.prune_below_height(Some(2));
    assert!(
        log.get_create_fk(&parent_txid).is_none(),
        "after a later wave snapshots drain+fence past the pack, TipOnly owns it"
    );
}

/// Simulated torn publish (`confirmed.set` ahead of the fence). Confirm now
/// extends before `set_many`; this still pins that prune-on-confirmed-tip
/// would drop the parent (mainnet 945952 leftover_n=3546 hit=2811).
#[test]
fn stamp_uses_inflight_when_confirmed_tip_leads_fence() {
    use rbitcoin_query::InFlight;
    use rbitcoin_store::{OutputRecord, TxRecord};
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();

    q.store()
        .confirmed
        .set(
            &rbitcoin_store::ClassCWrite::for_test(),
            Height(1),
            rbitcoin_primitives::Fk(2),
        )
        .unwrap();
    assert_eq!(q.tip_height(), Some(Height(1)));
    assert_eq!(
        q.fence_tip_height(),
        Some(0),
        "production torn publish: tip leads fence"
    );

    let parent_txid = [0x33u8; 32];
    let parent_fk = rbitcoin_primitives::Fk(99);
    let pin = rbitcoin_query::CreatePinInner::records(
        TxRecord {
            txid: parent_txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        vec![OutputRecord::unspent(1, vec![0x51])],
    );
    let mut log = InFlight::new();
    log.note_pins([(parent_fk, &pin)], Some(1));
    log.prune_below_height(q.drain_and_fence_hi());
    assert!(
        log.get_create_fk(&parent_txid).is_some(),
        "in-flight stays until a wave snapshots drain+fence covering the pack, not confirmed HWM"
    );
    // Dummy height-1 confirmed row was only to tear tip vs fence; stamp
    // still connects at tip+1 from genesis.
    q.store()
        .confirmed
        .disconnect_tip(&rbitcoin_store::ClassCWrite::for_test(), Height(1))
        .unwrap();
    assert_eq!(q.tip_height(), Some(Height(0)));

    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(
            Txid::from_byte_array(parent_txid),
            0,
            Amount::from_sat(49_0000_0000),
        )],
    );
    let stamped = {
        let pipe = rbitcoin_query::WireLoadPipeline {
            path_lo: 1,
            parent_hash: None,
            next_tx_start: q.tx_body_count().saturating_add(1).max(1),
            in_flight: &log,
            skeleton: None,
            carried_need: Vec::new(),
            carried_header_fks: Vec::new(),
            carried_header_hashes: Vec::new(),
        };
        let items = [(Height(1), std::sync::Arc::new(b1), None)];
        rbitcoin_query::confirm_wire_lookup_stamp(&q, &params, Milestone::NONE, &items, Some(&pipe))
            .expect("in-flight parent must stamp while confirmed tip leads the fence")
    };
    let plan = stamped.plan.expect("plan");
    let inp = plan
        .edges
        .values()
        .flatten()
        .find(|e| e.vout != u32::MAX)
        .expect("spend");
    assert_eq!(inp.create_fk, parent_fk);
}

#[test]
fn wave_selected_before_a_disconnect_keeps_the_started_rewind() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let heights = queue_empty_chain(&q, &params, 4);
    let gen = q.lookup_taken_gen();
    q.note_disconnect_height(2);
    assert_eq!(q.lookup_started_hi(), Some(1));
    let wave = resolve_wave_selected_at(
        &q,
        &params,
        Milestone::NONE,
        &heights,
        gen,
        &mut UndrainedCreates::default(),
    );
    assert!(!take_wave_items_for_load(&q, &wave.items, gen).unwrap());
    assert_eq!(
        q.lookup_started_hi(),
        Some(1),
        "a wave selected before the disconnect must not undo its rewind"
    );
    let wave = resolve_wave(&q, &params, Milestone::NONE, &heights);
    assert_eq!(wave.items.len(), 4);
    assert_eq!(q.lookup_started_hi(), Some(4));
}

#[test]
fn taken_hi_tracks_sent_load_batches_not_unsent_wave() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let heights = queue_empty_chain(&q, &params, 4);
    let df_before = q.drain_and_fence_hi();
    let wave = resolve_wave(&q, &params, Milestone::NONE, &heights);
    assert_eq!(wave.items.len(), 4);
    assert_eq!(
        wave.drain_fence_hi, df_before,
        "wave must snapshot drain+fence before TipOnly"
    );
    assert!(
        q.lookup_taken_hi().is_none(),
        "resolve must not bump taken_hi before load-batch send; got {:?}",
        q.lookup_taken_hi()
    );
    assert_eq!(
        q.lookup_started_hi(),
        Some(4),
        "resolve wave must bump started_hi at start of TipOnly"
    );
    assert!(
        q.block_queue_has_height(4),
        "unsent wave tail must stay on the BQ"
    );
    assert!(
        q.block_queue_resolved(4).is_some(),
        "unsent tail is parked decoded (no re-decode)"
    );
    q.block_queue_dequeue_height(1).unwrap();
    q.set_lookup_taken_hi(Some(1));
    assert_eq!(q.lookup_taken_hi(), Some(1));
    assert_eq!(
        q.lookup_started_hi(),
        Some(4),
        "take must not rewind started_hi"
    );
    assert!(!q.block_queue_has_height(1));
    assert!(q.block_queue_has_height(4));
}

/// A re-arm between selection and take wins: the take reports it lost,
/// leaves its rows on the queue for lookup to select again, and does not
/// move the mark. A take at the live generation consumes the rows.
#[test]
fn take_after_a_rearm_leaves_its_rows_queued() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=2u32 {
        time += 600;
        let b = mine_empty_regtest(prev, time, h);
        prev = b.block_hash();
        q.block_queue_enqueue(h, prev.to_byte_array(), 1, &serialize(&b))
            .unwrap();
    }
    let wave = resolve_wave(&q, &params, Milestone::NONE, &[1, 2]);
    assert_eq!(wave.items.len(), 2);
    let gen = q.lookup_taken_gen();
    q.set_lookup_taken_hi(Some(0));
    assert!(!take_wave_items_for_load(&q, &wave.items, gen).unwrap());
    assert_eq!(q.lookup_taken_hi(), Some(0));
    assert!(q.block_queue_has_height(1) && q.block_queue_has_height(2));

    assert!(take_wave_items_for_load(&q, &wave.items, q.lookup_taken_gen()).unwrap());
    assert_eq!(q.lookup_taken_hi(), Some(2));
    assert!(!q.block_queue_has_height(1) && !q.block_queue_has_height(2));
}

/// IBD teardown sets the confirm cancel, then joins the lookup thread. A wave
/// under that flag returns cancelled instead of resolving its TipOnly need: a
/// full wave is up to 64k cold reads, most of an hour on a busy HDD. Each
/// height is promoted as it decodes, so its raw bytes never wait on that read.
#[test]
fn wave_under_confirm_cancel_returns_cancelled_and_keeps_the_decode() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let g_cb = genesis.txdata[0].compute_txid();
    let b1 = super::mine(
        genesis.block_hash(),
        genesis.header.time + 600,
        1,
        vec![spend_op_true(g_cb, 0, Amount::from_sat(49_0000_0000))],
    );
    q.block_queue_enqueue(1, b1.block_hash().to_byte_array(), 1, &serialize(&b1))
        .unwrap();
    q.request_confirm_cancel();
    let err = match confirm_bq_resolve_wave_capped(
        &q,
        &params,
        Milestone::NONE,
        &[1],
        q.lookup_taken_gen(),
        BQ_RESOLVE_WAVE_MAX_BLOCKS,
        BQ_RESOLVE_WAVE_MAX_INPUTS,
        &mut UndrainedCreates::default(),
    ) {
        Ok(_) => panic!("a wave under the confirm cancel must not resolve"),
        Err(e) => e,
    };
    assert!(err.is_cancelled(), "want cancelled, got {err:?}");
    // Dequeue sits after the `?`, so a cancelled wave leaves the height
    // queued for the next session. Promote runs at decode, so the row holds
    // only the decoded block and the next wave does not decode it again.
    assert!(q.block_queue_has_height(1));
    assert!(
        q.block_queue_raw_payload(1).unwrap().is_none(),
        "a decoded height drops its raw row before TipOnly"
    );
    assert!(q.block_queue_resolved(1).is_some());
    q.clear_confirm_cancel();
    let wave = resolve_wave(&q, &params, Milestone::NONE, &[1]);
    assert_eq!(wave.items.len(), 1);
    assert_eq!(
        wave.stats.decode_ns, 0,
        "the promoted row is not decoded again"
    );
}

/// The cancellable batch is one resolve of the whole need. Uncancelled it
/// returns the rows the one-shot batch does. The cancel is asked before the
/// resolve and before each identity shot, so a flag set on the first ask
/// returns cancelled and never resolves.
#[test]
fn txid_batch_asks_cancel_before_the_identity_shot() {
    let (_path, q) = tmp_query();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let mut txids = vec![genesis.txdata[0].compute_txid().to_byte_array()];
    let mut prev = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=2u32 {
        time += 600;
        let b = super::mine(prev, time, h, vec![]);
        accept_and_connect_block(&q, &params, Height(h), &b, Milestone::NONE).unwrap();
        txids.push(b.txdata[0].compute_txid().to_byte_array());
        prev = b.block_hash();
    }
    let whole = q.store().get_fk_by_txid_batch(&txids).unwrap();
    assert!(
        whole.iter().all(|(_, row)| row.is_some()),
        "connected coinbases resolve"
    );
    let once = q
        .store()
        .get_fk_by_txid_batch_cancellable(&txids, &|| false)
        .unwrap();
    assert_eq!(once, whole, "one resolve returns the one-shot rows");

    let asked = std::cell::Cell::new(0u32);
    let err = q
        .store()
        .get_fk_by_txid_batch_cancellable(&txids, &|| {
            asked.set(asked.get() + 1);
            true
        })
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Cancelled(_)),
        "{err:?}"
    );
    assert_eq!(asked.get(), 1, "the resolve asks before any identity shot");
}
