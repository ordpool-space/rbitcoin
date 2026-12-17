use crate::Admit;
use crate::Mine;
use bitcoin::block::Header;
use bitcoin::hashes::Hash;
use bitcoin::{
    Amount, Block, BlockHash, CompactTarget, OutPoint, ScriptBuf, Target, Transaction, TxOut, Work,
};
use rbitcoin_consensus::{genesis_block, mine_regtest_paying, ChainParams, Milestone};
use rbitcoin_net::chain::*;
use rbitcoin_net::error::NetError;
use rbitcoin_net::most_work::work_better;
use rbitcoin_net::send_queue::peer_out_channel;
use rbitcoin_net::tip_accept::run_on_tip_accept;
use rbitcoin_primitives::{Fk, Height};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

#[test]
fn fork_tips_drop_the_oldest_at_the_cap() {
    let mut tips = ForkTips::new();
    let hashes: Vec<BlockHash> = (0..65u8)
        .map(|i| BlockHash::from_byte_array([i; 32]))
        .collect();
    for hash in &hashes {
        tips.insert(*hash);
    }
    let kept: Vec<BlockHash> = tips.iter().collect();
    assert_eq!(kept.len(), FORK_TIP_CAP);
    assert!(!kept.contains(&hashes[0]));
    assert_eq!(kept[0], hashes[1]);
    assert_eq!(*kept.last().unwrap(), hashes[64]);
    tips.remove(&hashes[1]);
    assert!(!tips.iter().any(|h| h == hashes[1]));
    let before = tips.iter().count();
    tips.insert(hashes[64]);
    assert_eq!(
        tips.iter().count(),
        before,
        "a hash already kept is not moved"
    );
    tips.insert(hashes[1]);
    assert_eq!(tips.iter().count(), before + 1);
    assert_eq!(tips.iter().last(), Some(hashes[1]));
}
use bitcoin::absolute::LockTime;
use bitcoin::block::Version;
use rbitcoin_net::most_work::sum_work;

use bitcoin::transaction::Version as TxVersion;
use bitcoin::{Sequence, TxIn, Witness};

use rbitcoin_mempool::UtxoProvider;
use rbitcoin_query::confirm_scripts_phase;

fn tmp_hub() -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    rbitcoin_net::chain::tiny_regtest_hub_labeled("chain")
}

/// Height 101, built once. Each generate-commit case opens a private copy.
fn generate_commit_pad() -> &'static rbitcoin_query::testutil::TempDir {
    use std::sync::OnceLock;
    static PAD: OnceLock<rbitcoin_query::testutil::TempDir> = OnceLock::new();
    PAD.get_or_init(|| {
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("generate-commit-pad");
        hub.ensure_genesis().unwrap();
        hub.confirm_empty_regtest(101).unwrap();
        hub.query.flush().expect("flush generate-commit pad");
        dir
    })
}

fn open_generate_commit_hub(label: &str) -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    open_generate_commit_hub_with(label, ChainParams::regtest())
}

/// A private copy of the pad under `params`, which must accept the pad as
/// its own chain. Rules `params` adds bind the blocks mined on top.
fn open_generate_commit_hub_with(
    label: &str,
    params: ChainParams,
) -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    let dir = rbitcoin_query::testutil::TempDir::labeled(label).expect(label);
    rbitcoin_store::testutil::copy_store_tree(generate_commit_pad().path(), dir.path());
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).expect("open generate copy");
    let hub = ChainHub::new(q, params, Milestone::NONE);
    (dir, hub)
}

/// Two classifies of one announcement must not both ask. The claim is the
/// check and the insert under one write lock.
#[test]
fn two_threads_claiming_one_block_produce_one_ask() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();
    assert!(
        hub.claim_block_ask(&tip).is_none(),
        "a connected block is not an ask"
    );
    let hash = BlockHash::from_byte_array([0x41; 32]);
    let hub = Arc::new(hub);
    let start = Arc::new(std::sync::Barrier::new(2));
    let mut threads = Vec::new();
    for _ in 0..2 {
        let hub = Arc::clone(&hub);
        let start = Arc::clone(&start);
        threads.push(std::thread::spawn(move || {
            start.wait();
            hub.claim_block_ask(&hash)
        }));
    }
    let wins: Vec<_> = threads
        .into_iter()
        .filter_map(|t| t.join().expect("claim thread"))
        .collect();
    assert_eq!(wins.len(), 1, "one claim wins the ask");
    assert!(hub.already_have_or_asked_block(&hash));
    assert!(
        hub.claim_block_ask(&hash).is_none(),
        "the loser stays a loser"
    );
    let other = BlockHash::from_byte_array([0x42; 32]);
    let second = hub.claim_block_ask(&other);
    assert!(second.is_some(), "a second hash is a new ask");
    assert!(
        hub.already_have_or_asked_block(&hash),
        "the first ask stays in flight"
    );
    drop(wins);
    assert!(
        !hub.already_have_or_asked_block(&hash),
        "dropping the claim releases the ask"
    );
    assert!(hub.already_have_or_asked_block(&other));
}

/// Core drops only the leaving peer's in-flight entry. A body two peers
/// were asked for stays asked until both asks end, and an ask from before
/// the set cleared at its cap does not end a later claim.
#[test]
fn a_body_stays_asked_until_its_last_ask_ends() {
    let (_dir, hub) = tmp_hub();
    let hash = BlockHash::from_byte_array([0x51; 32]);
    let first = hub.ask_block(hash);
    let second = hub.ask_block(hash);
    drop(first);
    assert!(
        hub.claim_block_ask(&hash).is_none(),
        "the second ask is still in flight"
    );
    drop(second);
    let before_clear = hub.claim_block_ask(&hash).expect("the last ask ended");
    let mut others = Vec::new();
    let after_clear = loop {
        if let Some(ask) = hub.claim_block_ask(&hash) {
            break ask;
        }
        assert!(others.len() < 10_000, "the asked set clears at its cap");
        let mut other = [0xff; 32];
        other[..8].copy_from_slice(&(others.len() as u64).to_le_bytes());
        others.push(hub.ask_block(BlockHash::from_byte_array(other)));
    };
    drop(before_clear);
    assert!(
        hub.already_have_or_asked_block(&hash),
        "an ask from before the clear does not end the later claim"
    );
    drop(after_clear);
    assert!(!hub.already_have_or_asked_block(&hash));
}

/// A full `block.invalid` drops its oldest hash for a new failure, so the
/// newest one survives restart.
#[test]
fn a_full_invalid_file_keeps_the_newest_failure() {
    let (dir, hub) = tmp_hub();
    drop(hub);
    let mut full = b"rbtcinv1".to_vec();
    full.extend_from_slice(&4_096u32.to_le_bytes());
    for i in 0..4_096u32 {
        let mut raw = [0u8; 32];
        raw[..4].copy_from_slice(&i.to_le_bytes());
        raw[31] = 0xaa;
        full.extend_from_slice(&raw);
    }
    let marks = dir.path().join("block.invalid");
    std::fs::write(&marks, &full).unwrap();
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    let newest = BlockHash::from_byte_array([0xbb; 32]);
    hub.note_failed_connect(newest);
    let kept = std::fs::read(&marks).unwrap();
    assert_eq!(kept.len(), full.len(), "the file stays at its cap");
    assert!(
        kept.windows(32).any(|w| w == newest.as_byte_array()),
        "the newest failure is kept"
    );
    assert!(
        !kept.windows(32).any(|w| w == &full[12..44]),
        "the oldest one gives way"
    );

    drop(hub);
    let mut over = b"rbtcinv1".to_vec();
    over.extend_from_slice(&4_097u32.to_le_bytes());
    for i in 0..4_097u32 {
        let mut raw = [0u8; 32];
        raw[..4].copy_from_slice(&i.to_le_bytes());
        raw[31] = 0xcc;
        over.extend_from_slice(&raw);
    }
    std::fs::write(&marks, &over).unwrap();
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    let first = BlockHash::from_byte_array({
        let mut raw = [0u8; 32];
        raw[31] = 0xcc;
        raw
    });
    assert!(
        !hub.is_block_invalid(&first),
        "a count past the cap does not parse"
    );
}

#[test]
fn ancestor_walk_stops_at_cap() {
    let hashes: Vec<BlockHash> = (0..9u8)
        .map(|i| BlockHash::from_byte_array([i + 1; 32]))
        .collect();
    let mut steps = 0u32;
    let got = ancestor_walk(
        &hashes[0],
        4,
        |hash| {
            steps += 1;
            let idx = hashes.iter().position(|h| h == hash)?;
            let prev = *hashes.get(idx + 1)?;
            Some(Header {
                version: Version::from_consensus(4),
                prev_blockhash: prev,
                merkle_root: bitcoin::TxMerkleNode::from_byte_array([0; 32]),
                time: 1,
                bits: CompactTarget::from_consensus(0x207f_ffff),
                nonce: 0,
            })
        },
        |hash| (hash == &hashes[8]).then_some(0),
    );
    assert_eq!(got, None);
    assert_eq!(steps, 4);
}

/// A stored header past the cap is still kept, and the next header does
/// not walk those steps again.
#[test]
fn stored_run_past_the_cap_is_kept_and_walks_once() {
    let hashes: Vec<BlockHash> = (0..9u8)
        .map(|i| BlockHash::from_byte_array([i + 1; 32]))
        .collect();
    let header_for = |prev: BlockHash| Header {
        version: Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0; 32]),
        time: 1,
        bits: CompactTarget::from_consensus(0x207f_ffff),
        nonce: 0,
    };
    let lookup = |hash: &BlockHash| {
        let idx = hashes.iter().position(|h| h == hash)?;
        let prev = *hashes.get(idx + 1)?;
        Some(header_for(prev))
    };
    let known = |hash: &BlockHash| (hash == &hashes[8]).then_some(0);
    let mut steps = 0u32;
    let mut batch = HashMap::new();
    let cap = 4;
    remember_stored_header(
        &mut batch,
        hashes[0].to_byte_array(),
        hashes[1].to_byte_array(),
        rbitcoin_primitives::Fk::NULL,
        header_for(hashes[1]),
        || {
            ancestor_walk(
                &hashes[0],
                cap,
                |hash| {
                    steps += 1;
                    lookup(hash)
                },
                known,
            )
        },
    );
    let child = BlockHash::from_byte_array([0x44; 32]);
    remember_stored_header(
        &mut batch,
        child.to_byte_array(),
        hashes[0].to_byte_array(),
        rbitcoin_primitives::Fk(1),
        header_for(hashes[0]),
        || {
            ancestor_walk(
                &child,
                cap,
                |hash| {
                    steps += 1;
                    lookup(hash)
                },
                known,
            )
        },
    );
    assert_eq!(
        steps, 4,
        "the run walks one capped chain, not one per header"
    );
    assert_eq!(
        batch.get(&hashes[0].to_byte_array()).map(|n| n.height),
        Some(None),
        "a header past the cap is still kept"
    );
    assert_eq!(
        batch.get(&child.to_byte_array()).map(|n| n.height),
        Some(None)
    );
}

#[test]
fn tip_hash_after_genesis_is_the_published_snapshot() {
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("pub-tip");
    hub.ensure_genesis().unwrap();
    let published = hub
        .query
        .published_tip()
        .expect("genesis publishes the tip");
    assert_eq!(hub.tip_height(), Some(published.height));
    assert_eq!(
        hub.tip_hash().map(|h| h.to_byte_array()),
        Some(published.hash)
    );
}

/// An empty-store branch, a block the node already has, a held child that
/// finishes the accept, rewind bounds, a stale body cache, and the body
/// count on the tip perf line.
#[test]
fn latest_run_chain_surfaces() {
    let (_dir, hub) = tmp_hub();
    let genesis = genesis_block(&hub.params);
    let ghash = genesis.block_hash();
    let child = mine(ghash, genesis.header.time.saturating_add(1), 1);
    match hub
        .accept_branch(&arcs(&[genesis.clone(), child.clone()]))
        .unwrap()
    {
        AcceptOutcome::Accepted { height } => assert_eq!(height, 1),
        other => panic!("an empty store connects a genesis branch, got {other:?}"),
    }
    assert_eq!(hub.tip_height(), Some(1));
    assert_eq!(
        hub.cache_body_count(),
        2,
        "tip: perf cache_bodies counts the genesis and the child still in the body window"
    );
    assert!(
        matches!(
            hub.accept_block(genesis.clone()).unwrap(),
            AcceptOutcome::AlreadyHave
        ),
        "genesis is already on the chain, so a second accept does not connect it"
    );

    let t0 = child.header.time;
    let parent = mine(child.block_hash(), t0.saturating_add(1), 2);
    let taller = mine(parent.block_hash(), t0.saturating_add(2), 3);
    let taller_hash = taller.block_hash();
    hub.hold_body(Arc::new(taller), false);
    match hub.accept_received_block(parent).unwrap() {
        AcceptOutcome::Accepted { height } => assert_eq!(
            height, 3,
            "the outcome names the held child the offer pulled in"
        ),
        other => panic!("held child should connect, got {other:?}"),
    }
    assert_eq!(hub.tip_hash(), Some(taller_hash));

    let tip_h = hub.tip_height().unwrap();
    hub.chain_work().unwrap();
    let prefix_at_tip = hub.test_chain_work_prefix_len();
    hub.rewind_to_height(tip_h).unwrap();
    assert_eq!(
        hub.tip_height(),
        Some(tip_h),
        "rewinding to the tip keeps it"
    );
    assert_eq!(
        hub.test_chain_work_prefix_len(),
        prefix_at_tip,
        "rewinding to the tip keeps the chain-work prefix"
    );
    let err = hub.rewind_to_height(tip_h + 1).unwrap_err();
    assert!(
        err.to_string().contains("rewind above tip"),
        "a height past the tip is refused: {err}"
    );

    hub.chain_work().unwrap();
    assert_eq!(hub.test_chain_work_prefix_len(), tip_h as usize + 1);
    hub.query.disconnect_tip().unwrap();
    hub.cache.truncate_to_height(tip_h - 1);
    assert_eq!(hub.tip_height(), Some(tip_h - 1));
    hub.chain_work().unwrap();
    assert_eq!(
        hub.test_chain_work_prefix_len(),
        tip_h as usize,
        "chain work drops the prefix entry above the new tip"
    );
    assert!(hub.cached_chain_work().is_some());

    let store_tip = hub.tip_hash().unwrap();
    let store_header = hub.header_of(&store_tip).unwrap();
    let store_h = hub.tip_height().unwrap();
    hub.cache.truncate_to_height(0);
    let stale = mine_distinct(
        ghash,
        genesis.header.time.saturating_add(9),
        1,
        &[store_tip, child.block_hash()],
    );
    hub.cache.push_best(1, stale.clone());
    let mut stale_tip = stale;
    for n in 2..=store_h {
        stale_tip = mine(
            stale_tip.block_hash(),
            genesis.header.time.saturating_add(9 + n),
            n,
        );
        hub.cache.push_best(n, stale_tip.clone());
    }
    assert_eq!(hub.cache.tip_height(), Some(store_h));
    assert_eq!(hub.query.tip_height().map(|h| h.0), Some(store_h));
    assert_ne!(hub.cache.tip_hash(), Some(store_tip));
    assert_eq!(
        hub.tip_hash(),
        Some(store_tip),
        "equal cache and store heights keep the published tip"
    );
    assert_eq!(
        hub.header_of(&store_tip).unwrap().block_hash(),
        store_header.block_hash(),
        "a stale cached body is not the header of the store block"
    );
    let ahead = mine(
        stale_tip.block_hash(),
        genesis.header.time.saturating_add(40),
        store_h + 1,
    );
    hub.cache.push_best(store_h + 1, ahead.clone());
    assert!(hub.cache.tip_height().unwrap() > store_h);
    assert_eq!(
        hub.tip_hash(),
        Some(ahead.block_hash()),
        "a cache ahead of the store is the tip hash"
    );
}

#[test]
fn precious_archive_block_returns_after_the_tip_is_invalidated() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a1 = mine(gen, t0.saturating_add(1), 1);
    let a1_hash = a1.block_hash();
    let a2 = mine(a1_hash, t0.saturating_add(2), 2);
    let a2_hash = a2.block_hash();
    hub.accept_block(a1).unwrap();
    hub.accept_block(a2).unwrap();
    run_on_tip_accept(|| hub.precious_block_inner(a2_hash)).unwrap();
    hub.rewind_to_height(0).unwrap();
    let weak = mine_distinct(gen, t0.saturating_add(3), 1, &[a2_hash]);
    let weak_hash = weak.block_hash();
    hub.accept_block(weak).unwrap();
    assert_eq!(hub.tip_hash(), Some(weak_hash));
    run_on_tip_accept(|| hub.invalidate_block_inner(weak_hash)).unwrap();
    assert_eq!(
        hub.tip_hash(),
        Some(a2_hash),
        "invalidate applies the precious chain that is only in the archive"
    );
    assert_eq!(hub.tip_height(), Some(2));

    hub.rewind_to_height(0).unwrap();
    let sibling = mine_distinct(gen, t0.saturating_add(4), 1, &[a2_hash, weak_hash]);
    let sibling_hash = sibling.block_hash();
    run_on_tip_accept(|| hub.precious_block_inner(a1_hash)).unwrap();
    // a1 is one archive block and the tip is genesis, so precious connects it.
    // Park it as precious while a taller chain is the tip, then rewind again.
    let tall = mine(sibling_hash, t0.saturating_add(5), 2);
    hub.accept_branch(&arcs(&[sibling, tall])).unwrap();
    assert_eq!(hub.tip_height(), Some(2));
    run_on_tip_accept(|| hub.precious_block_inner(a1_hash)).unwrap();
    assert_ne!(hub.tip_hash(), Some(a1_hash));
    hub.rewind_to_height(0).unwrap();
    let other = mine_distinct(
        gen,
        t0.saturating_add(6),
        1,
        &[a2_hash, weak_hash, sibling_hash],
    );
    hub.accept_received_block(other).unwrap();
    assert_eq!(
        hub.tip_hash(),
        Some(a1_hash),
        "a precious archive block that is not held replaces the block just received"
    );
}

#[test]
fn invalid_child_missing_parent_and_linked_reconsider() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let on_tip = mine(gen, t0.saturating_add(1), 1);
    hub.hold_body(Arc::new(on_tip.clone()), false);
    assert!(
        hub.held_missing_parents().is_empty(),
        "the parent is connected, so the held block is not missing one"
    );
    let orphan = mine(on_tip.block_hash(), t0.saturating_add(2), 2);
    hub.drop_held(on_tip.block_hash());
    hub.hold_body(Arc::new(orphan.clone()), false);
    assert_eq!(hub.held_missing_parents(), vec![on_tip.block_hash()]);

    hub.accept_block(on_tip.clone()).unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(on_tip.block_hash())).unwrap();
    let child = mine_distinct(
        on_tip.block_hash(),
        t0.saturating_add(3),
        2,
        &[orphan.block_hash()],
    );
    hub.hold_body(Arc::new(child.clone()), false);
    assert!(
        hub.is_block_invalid(&child.block_hash()),
        "a held child of an invalid block is invalid"
    );
    // As in Core, the held child is the `invalid` tip and its parent is not.
    let status = |h: BlockHash| {
        hub.chaintips()
            .into_iter()
            .find(|t| t.hash == h)
            .map(|t| t.status.to_string())
    };
    assert_eq!(status(child.block_hash()).as_deref(), Some("invalid"));
    assert_eq!(status(on_tip.block_hash()), None);

    let b = mine(gen, t0.saturating_add(4), 1);
    let c = mine(b.block_hash(), t0.saturating_add(5), 2);
    let c_hash = c.block_hash();
    hub.accept_block(b.clone()).unwrap();
    hub.accept_block(c).unwrap();
    let d = mine(c_hash, t0.saturating_add(6), 3);
    let d_hash = d.block_hash();
    hub.ensure_header(&d.header).unwrap();
    hub.hold_body(Arc::new(d), false);
    run_on_tip_accept(|| hub.invalidate_block_inner(d_hash)).unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(b.block_hash())).unwrap();
    run_on_tip_accept(|| hub.reconsider_block_inner(b.block_hash())).unwrap();
    assert!(
        !hub.is_block_invalid(&d_hash),
        "reconsider clears a path whose parent was on the path just restored"
    );
}

#[test]
fn held_genesis_is_a_valid_header_chain() {
    let (_dir, hub) = tmp_hub();
    let genesis = genesis_block(&hub.params);
    let hash = genesis.block_hash();
    hub.hold_body(Arc::new(genesis), false);
    let status = hub
        .chaintips()
        .into_iter()
        .find(|t| t.hash == hash)
        .map(|t| t.status.to_string());
    assert_eq!(
        status.as_deref(),
        Some("valid-headers"),
        "a held genesis body has no gap: {status:?}"
    );
}

#[test]
fn wire_load_skips_a_block_below_the_pipeline_floor() {
    use rbitcoin_query::WireLoadPipeline;

    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let b1 = mine(gen, t0.saturating_add(1), 1);
    let b2 = mine(b1.block_hash(), t0.saturating_add(2), 2);
    hub.accept_block(b1.clone()).unwrap();
    let stray = mine_distinct(gen, t0.saturating_add(3), 1, &[b1.block_hash()]);
    let batch = [(Height(1), stray), (Height(2), b2)];
    let inflight = rbitcoin_query::InFlight::new();
    let pipe = WireLoadPipeline {
        path_lo: 2,
        parent_hash: Some(b1.block_hash().to_byte_array()),
        next_tx_start: hub.query.tx_body_count().saturating_add(1).max(1),
        in_flight: &inflight,
        skeleton: None,
        carried_need: Vec::new(),
        carried_header_fks: Vec::new(),
        carried_header_hashes: Vec::new(),
    };
    let loaded = hub
        .confirm_wire_load_phase_pipelined(&batch, Some(&pipe))
        .expect("load")
        .expect("the height-2 block is still a contiguous load");
    assert_eq!(loaded.batch.len(), 1);
}

#[test]
fn conflicting_mempool_spend_leaves_with_the_block() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mp = attach_mp(dir.path(), &hub);
    hub.confirm_empty_regtest(101).unwrap();
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .compute_txid();
    let spend = |seq: u32| Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint { txid: cb, vout: 0 },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::from_consensus(seq),
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_9999_0000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let live = spend(Sequence::ENABLE_RBF_NO_LOCKTIME.to_consensus_u32());
    let in_block = spend(Sequence::MAX.to_consensus_u32());
    let live_id = live.compute_txid();
    mp.admit(&live).expect("mature coinbase spend");
    assert!(mp.contains(&live_id));
    let prev = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time.saturating_add(1);
    let height = hub.tip_height().unwrap().saturating_add(1);
    let block = rbitcoin_consensus::mine_regtest_paying(
        prev,
        time,
        height,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![in_block],
    );
    hub.accept_block(block)
        .expect("block that spends the same coinbase");
    assert!(
        !mp.contains(&live_id),
        "the mempool tx that spends the coinbase leaves with the block"
    );
}

/// Production cap is 10_000. One past it is refused before genesis is
/// touched.
#[test]
fn generate_refuses_one_past_its_cap() {
    let (_dir, fresh) = tmp_hub();
    let fresh = Arc::new(fresh);
    let err = fresh
        .mine(
            ChainHub::GENERATE_MAX_BLOCKS + 1,
            ScriptBuf::from_bytes(vec![0x51]),
            vec![],
        )
        .expect_err("one past the production cap");
    assert!(
        err.to_string().contains("nblocks too large (max 10000)"),
        "{err}"
    );
    assert_eq!(fresh.tip_height(), None, "refusal must not mine");
}

/// A count equal to the production cap is not refused; one more is. This
/// runs from `tests/`, where the net suite actually compiles.
#[test]
fn generate_cap_is_inclusive() {
    assert!(ChainHub::refuse_over_cap(
        ChainHub::GENERATE_MAX_BLOCKS,
        ChainHub::GENERATE_MAX_BLOCKS
    )
    .is_ok());
    let err = ChainHub::refuse_over_cap(
        ChainHub::GENERATE_MAX_BLOCKS + 1,
        ChainHub::GENERATE_MAX_BLOCKS,
    )
    .expect_err("one past the production cap");
    assert!(
        err.to_string().contains("nblocks too large (max 10000)"),
        "{err}"
    );
}

/// Block 1 on a real clock is still the pow limit (the min-difficulty gap).
/// Block 2 takes the overlay. `0x1b7fffff` does not fit one nonce span, so
/// generate returns instead of panicking inside the grind.
#[test]
fn generate_returns_when_regtest_pow_does_not_fit_one_nonce_span() {
    let (_dir, mut hub) = tmp_hub();
    hub.params.apply_regtest_pow_bits(0x1b7f_ffff).unwrap();
    let hub = Arc::new(hub);
    let err = hub
        .mine(2, ScriptBuf::from_bytes(vec![0x51]), vec![])
        .expect_err("block 2 cannot be ground");
    assert!(
        err.to_string().contains("regtest pow grind exhausted"),
        "{err}"
    );
    assert_eq!(hub.tip_height(), Some(1));
    assert_eq!(
        hub.tip_header().unwrap().bits,
        CompactTarget::from_consensus(0x207f_ffff)
    );
}

#[test]
fn rewind_defers_while_a_tip_commit_is_open() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_041_000, 1);
    hub.accept_block(b1).unwrap();
    assert_eq!(hub.tip_height(), Some(1));
    let hold = hub.query.lock_tip_commit().unwrap();
    assert!(
        !hub.try_rewind_to_height(0).unwrap(),
        "rewind must not disconnect while the tip commit is open"
    );
    assert_eq!(hub.tip_height(), Some(1));
    drop(hold);
    assert!(hub.try_rewind_to_height(0).unwrap());
    assert_eq!(hub.tip_height(), Some(0));
}

/// The selection named tip 2 and LCA 1. Another rewind lowers the tip to
/// genesis before the call. That is a moved tip, not `rewind above tip`.
#[test]
fn rewind_at_a_tip_below_the_lca_is_a_retry_not_an_error() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_041_100, 1);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine(b1.block_hash(), 1_300_041_200, 2);
    hub.accept_block(b2).unwrap();
    let expect = (2, hub.tip_hash().unwrap());
    hub.rewind_to_height(0).unwrap();
    assert_eq!(hub.tip_height(), Some(0));
    assert!(
        !hub.try_rewind_to_height_at(1, expect).unwrap(),
        "a tip below the LCA is a stale selection, not an error"
    );
    assert_eq!(hub.tip_height(), Some(0));
}

#[test]
fn into_arc_shares_one_hub() {
    let (_dir, hub) = tmp_hub();
    assert!(hub.shared_arc().is_none());
    let hub = ChainHub::into_arc(hub);
    let again = hub.shared_arc().expect("weak upgrades");
    assert!(std::sync::Arc::ptr_eq(&hub, &again));
}

#[test]
fn drain_tip_accept_for_shutdown_drains_running_and_queued_jobs_and_rejects_late_connects() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let _lane = rbitcoin_net::tip_accept::LanePermit::take();
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let (j1_started_tx, j1_started_rx) = mpsc::sync_channel(1);
    let (j1_release_tx, j1_release_rx) = mpsc::sync_channel(1);
    let (j2_started_tx, j2_started_rx) = mpsc::sync_channel(1);
    let (j2_release_tx, j2_release_rx) = mpsc::sync_channel(1);
    let j2_done = Arc::new(AtomicBool::new(false));
    let j2_done_bg = Arc::clone(&j2_done);

    let w1 = thread::spawn(move || {
        rbitcoin_net::tip_accept::arm_lane_oneshot();
        rbitcoin_net::tip_accept::run_on_tip_accept(move || {
            j1_started_tx.send(()).unwrap();
            j1_release_rx.recv().unwrap();
        });
    });
    j1_started_rx.recv().unwrap();

    // Enqueue a second job synchronously into the FIFO queue behind job 1 before
    // shutdown drains the lane. It does not call `begin_job`, so `wait_idle`
    // alone would miss it; only the FIFO barrier waits for it to finish.
    rbitcoin_net::tip_accept::try_enqueue(Box::new(move || {
        j2_started_tx.send(()).unwrap();
        j2_release_rx.recv().unwrap();
        j2_done_bg.store(true, Ordering::Release);
    }))
    .expect("enqueue job 2 behind job 1");
    let seen = rbitcoin_net::tip_accept::subscribe_wait_seen();
    let (id_tx, id_rx) = mpsc::channel();
    let hub_drain = Arc::clone(&hub);
    let waiter = thread::spawn(move || {
        id_tx.send(thread::current().id()).unwrap();
        rbitcoin_net::tip_accept::arm_lane_oneshot();
        hub_drain.drain_tip_accept_for_shutdown();
    });
    let id = id_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter started");
    assert!(
        rbitcoin_net::tip_accept::wait_seen_from(&seen, id, Duration::from_secs(2)),
        "drain_tip_accept_for_shutdown did not observe the running job"
    );
    assert!(
        !waiter.is_finished(),
        "drain_tip_accept_for_shutdown returned while job 1 was running"
    );

    // Release job 1; job 2 starts and must still block the FIFO drain barrier.
    j1_release_tx.send(()).unwrap();
    j2_started_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("queued job 2 started");
    assert!(
        !waiter.is_finished(),
        "drain_tip_accept_for_shutdown returned before queued job 2 finished"
    );

    j2_release_tx.send(()).unwrap();
    waiter.join().expect("drain");
    assert!(
        j2_done.load(Ordering::Acquire),
        "drain_tip_accept_for_shutdown returned before job 2 completed"
    );
    w1.join().expect("job 1");
    drop(_lane);

    // Subsequent connects and rewinds are rejected once shutdown closes the chain.
    let prev = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time.saturating_add(1);
    let next = mine_regtest_paying(prev, time, 1, ScriptBuf::from_bytes(vec![0x51]), Vec::new());
    assert!(matches!(hub.accept_block(next), Err(NetError::Cancelled)));
    assert!(matches!(
        hub.rewind_to_height_inner(0, false),
        Err(NetError::Cancelled)
    ));
    assert!(matches!(
        hub.ensure_genesis_inner(),
        Err(NetError::Cancelled)
    ));
    assert_eq!(hub.tip_height(), Some(0));
}

fn attach_mp(dir: &std::path::Path, hub: &ChainHub) -> Arc<rbitcoin_net::tx_relay::MempoolHub> {
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    mp
}

#[tokio::test]
async fn confirmed_private_broadcast_is_not_sent_again_before_the_pool_is_maintained() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    hub.set_blocks_only(true);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    mp.set_isolated_broadcast(true);
    hub.confirm_empty_regtest(101).unwrap();
    let local = mature_spend_tx(&hub, 1);
    let txid = local.compute_txid();
    mp.accept_tx_from_async(local.clone(), rbitcoin_net::TxOrigin::Local)
        .await
        .expect("local");
    assert_eq!(mp.next_isolated().await.0, txid);
    mp.isolated_sent(&txid);
    mp.note_mock_now(mp.relay_now_secs() + 181);
    assert_eq!(mp.requeue_unreturned(), 1);
    // A connected block, not `generate`: RPC generate commits its own txids
    // out of the pool whether or not the pool is maintained.
    let time = hub.tip_header().unwrap().time.saturating_add(1);
    let height = hub.tip_height().unwrap().saturating_add(1);
    hub.accept_block(mine_with_extra(
        hub.tip_hash().unwrap(),
        time,
        height,
        vec![local],
    ))
    .unwrap();
    assert!(!mp.pool_maintained());
    assert!(
        mp.is_local_origin(&txid),
        "an unmaintained pool keeps the row"
    );
    assert_eq!(mp.next_isolated().await.0, txid);
    assert!(
        matches!(
            mp.isolated_tx_to_send(&txid),
            rbitcoin_net::tx_relay::IsolatedTake::InBlock
        ),
        "a tx mined while it waited its turn is not sent"
    );
    assert!(mp.skip_standing_inv(&txid));

    run_on_tip_accept(|| hub.invalidate_block_inner(hub.tip_hash().unwrap())).unwrap();
    mp.note_mock_now(mp.relay_now_secs() + 181);
    assert_eq!(mp.requeue_unreturned(), 1, "a reorg can retry the tx");
    assert_eq!(mp.next_isolated().await.0, txid);
    assert!(
        matches!(
            mp.isolated_tx_to_send(&txid),
            rbitcoin_net::tx_relay::IsolatedTake::Send(_)
        ),
        "once the block is gone the tx is sent again"
    );
}

/// A tx spending the coinbase at `height`.
fn mature_spend_tx(hub: &ChainHub, height: u32) -> Transaction {
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(height))
        .unwrap()
        .txdata[0]
        .compute_txid();
    Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint { txid: cb, vout: 0 },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_9999_0000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

/// One regtest hub with DERSIG at 102 and CLTV at 111, mined forward:
/// the compact prefill knob, a mock clock behind the tip, the SH index
/// after generate, the version floors, and which txs a generated or
/// submitted block prefills.
#[test]
fn chain_hub_prefill_and_version() {
    use bitcoin::block::Version;
    use rbitcoin_consensus::mine_regtest_paying;
    use rbitcoin_store::script_hash;

    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("prefill-version");
    let mut params = ChainParams::regtest();
    params.apply_test_activation_height("dersig", 102).unwrap();
    params.apply_test_activation_height("cltv", 111).unwrap();
    let hub = ChainHub::new(q, params, Milestone::NONE);
    let hub = std::sync::Arc::new(hub);
    hub.ensure_genesis().unwrap();
    let op_true = || ScriptBuf::from_bytes(vec![0x51]);

    // A prefill plan is kept only with the knob on and only for a tip
    // child, and the knob off neither shows nor overwrites it.
    let tip = hub.tip_hash().expect("genesis");
    let child = BlockHash::from_byte_array([2; 32]);
    hub.remember_cmpct_prefill(child, tip, vec![0, 1]);
    assert!(
        hub.cmpct_prefill_indexes(&child).is_none(),
        "default knob off"
    );
    hub.set_prefill_compact(true);
    hub.remember_cmpct_prefill(child, tip, vec![0, 1]);
    assert_eq!(hub.cmpct_prefill_indexes(&child), Some(vec![0, 1]));
    hub.remember_cmpct_prefill(child, BlockHash::from_byte_array([3; 32]), vec![0, 2]);
    assert_eq!(
        hub.cmpct_prefill_indexes(&child),
        Some(vec![0, 1]),
        "non tip-child must not replace"
    );
    hub.set_prefill_compact(false);
    hub.remember_cmpct_prefill(child, tip, vec![0, 9]);
    assert!(
        hub.cmpct_prefill_indexes(&child).is_none(),
        "knob off hides the plan"
    );
    hub.set_prefill_compact(true);
    assert_eq!(
        hub.cmpct_prefill_indexes(&child),
        Some(vec![0, 1]),
        "off remember must not overwrite"
    );
    hub.set_prefill_compact(false);

    // Two blocks put the tip 10,000 s past the median time. A mock clock
    // between them still mines, stamped from the mock (Core UpdateTime).
    let mid = 1_300_000_000u32;
    let tip_time = mid + 10_000;
    let h1 = mine(tip, mid, 1);
    hub.accept_block(h1.clone()).unwrap();
    hub.accept_block(mine(h1.block_hash(), tip_time, 2))
        .unwrap();
    let mock = i64::from(tip_time) - 3_000;
    assert!(mock as u32 > mid, "mock must sit above MTP");
    hub.clock.set_mock(mock);
    assert_eq!(hub.mine(1, op_true(), vec![]).unwrap().len(), 1);
    let t = hub.tip_header().unwrap().time;
    assert!(
        t >= mock as u32 && t < tip_time,
        "expected mock-based stamp, got {t} tip={tip_time} mock={mock}"
    );
    hub.clock.set_mock(0);

    // Generate drains the SH write-behind, so its coinbase is indexed.
    let sh_script = ScriptBuf::from_bytes(vec![0x52]);
    let sh = script_hash(sh_script.as_bytes());
    hub.mine(1, sh_script, vec![]).unwrap();
    let hist = hub.query.scripthash_history(&sh).unwrap();
    assert!(
        hist.iter().any(|row| row.height == 4),
        "generate must drain SH so the height-4 coinbase is indexed, got {hist:?}"
    );

    // `feature_dersig.py`: from 102 a version-2 block is `bad-version`.
    hub.confirm_empty_regtest(97).unwrap();
    assert_eq!(hub.tip_height(), Some(101));
    let bad_version = |height: u32, version: i32| {
        let prev = hub.tip_hash().unwrap();
        let time = hub.tip_header().unwrap().time + 1;
        let mut block = mine_regtest_paying(prev, time, height, op_true(), vec![]);
        block.header.version = Version::from_consensus(version);
        rbitcoin_consensus::grind_regtest_pow(&mut block.header);
        let hash = block.block_hash();
        let err = hub
            .accept_block(block)
            .expect_err("bad version")
            .to_string();
        let needle = format!("bad-version(0x{version:08x})");
        assert!(err.contains(&needle), "shipped reject: {err}");
        assert_eq!(
            rbitcoin_consensus::block_reject_log_line(hash, &needle),
            format!("{hash}, {needle}")
        );
    };
    bad_version(102, 2);

    // With the knob on and a mempool attached, a generated block
    // prefills a tx the mempool lacks, not one it already has; a
    // submitted block prefills one the mempool lacks.
    let mp = attach_mp(dir.path(), &hub);
    hub.set_prefill_compact(true);
    let hashes = hub
        .mine(1, op_true(), vec![mature_spend_tx(&hub, 1)])
        .unwrap();
    assert_eq!(
        hub.cmpct_prefill_indexes(&hashes[0]),
        Some(vec![0, 1]),
        "tx absent from mempool rides the generate announce"
    );
    let live = mature_spend_tx(&hub, 2);
    mp.admit(&live).expect("in mempool");
    let hashes = hub.mine(1, op_true(), vec![live]).unwrap();
    assert_eq!(
        hub.cmpct_prefill_indexes(&hashes[0]),
        Some(vec![0]),
        "live mempool hit stays coinbase-only after strip"
    );
    let block = mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time + 600,
        104,
        op_true(),
        vec![mature_spend_tx(&hub, 3)],
    );
    let hash = block.block_hash();
    match hub.accept_received_block(block) {
        Ok(AcceptOutcome::Accepted { .. }) => {}
        other => panic!("submit must connect: {other:?}"),
    }
    assert_eq!(hub.cmpct_prefill_indexes(&hash), Some(vec![0, 1]));

    // `feature_cltv.py`: from 111 a version-3 block is `bad-version`.
    hub.mine(6, op_true(), vec![]).unwrap();
    assert_eq!(hub.tip_height(), Some(110));
    bad_version(111, 3);
}

fn coinbase(height: u32) -> Transaction {
    rbitcoin_consensus::regtest_coinbase(
        height,
        Amount::from_sat(50_0000_0000),
        ScriptBuf::from_bytes(vec![0x51]),
    )
}

#[test]
fn strip_txids_from_pres_match_compute_txid() {
    let a = coinbase(1);
    let b = coinbase(2);
    let pres: Vec<_> = [&a, &b]
        .into_iter()
        .map(rbitcoin_query::TxPrecompute::from_tx)
        .collect();
    let got = ChainHub::strip_txids_from_pres(&pres);
    assert_eq!(got, vec![a.compute_txid(), b.compute_txid()]);
}

fn mine(prev: BlockHash, time: u32, height: u32) -> Block {
    rbitcoin_consensus::mine_empty_regtest(prev, time, height)
}

fn mine_distinct(prev: BlockHash, time: u32, height: u32, avoid: &[BlockHash]) -> Block {
    let mut b = mine(prev, time, height);
    if !avoid.iter().any(|h| *h == b.block_hash()) {
        return b;
    }
    let target = Target::from_compact(b.header.bits);
    for nonce in 0..u32::MAX {
        b.header.nonce = nonce;
        if b.header.validate_pow(target).is_ok() && !avoid.iter().any(|h| *h == b.block_hash()) {
            return b;
        }
    }
    panic!("no distinct pow sibling");
}
fn block_with_wire_len(n: usize) -> Block {
    let mut b = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let mut len = n;
    for _ in 0..6 {
        b.txdata[0].input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0u8; len]);
        let got = b.total_size();
        if got == n {
            return b;
        }
        if got > n {
            len = len.saturating_sub(got - n);
        } else {
            len = len.saturating_add(n - got);
        }
    }
    panic!("wire len {n} landed on {}", b.total_size());
}

#[test]
fn hold_body_caps_fifo() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut exact = block_with_wire_len(HeldBodies::MAX_BLOCK_SERIALIZED);
    exact.header.nonce = 1;
    let exact_h = exact.block_hash();
    hub.hold_body(Arc::new(exact), false);
    assert!(hub.held_body(&exact_h).is_some());
    let mut over = block_with_wire_len(HeldBodies::MAX_BLOCK_SERIALIZED);
    over.txdata[0].input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0u8; 4_000_001]);
    over.header.nonce = 2;
    let over_h = over.block_hash();
    hub.hold_body(Arc::new(over), false);
    assert!(hub.held_body(&over_h).is_none());
    hub.drop_held(exact_h);
    let gen = hub.tip_hash().unwrap();
    let n = HeldBodies::CAP.saturating_add(1);
    let mut hashes = Vec::with_capacity(n);
    let mut avoid = Vec::new();
    for i in 0..n as u32 {
        let b = mine_distinct(gen, 1_300_000_000 + i, 1, &avoid);
        let h = b.block_hash();
        avoid.push(h);
        hashes.push(h);
        hub.hold_body(Arc::new(b), false);
    }
    assert_eq!(hub.held_body_count(), HeldBodies::CAP);
    assert!(
        hub.held_body(&hashes[0]).is_none(),
        "lowest-seq (first held) must be FIFO-evicted at cap"
    );
    assert!(hub.held_body(&hashes[HeldBodies::CAP]).is_some());
}

#[test]
fn hold_body_spares_asked_getdata_from_fifo() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let asked = mine_distinct(gen, 1_400_000_000, 1, &[]);
    let asked_h = asked.block_hash();
    let _ask = hub.claim_block_ask(&asked_h).expect("unasked body");
    hub.hold_body(Arc::new(asked), false);
    let mut avoid = vec![asked_h];
    for i in 0..HeldBodies::CAP as u32 {
        let b = mine_distinct(gen, 1_400_000_100 + i, 1, &avoid);
        avoid.push(b.block_hash());
        hub.hold_body(Arc::new(b), false);
    }
    assert!(
        hub.held_body(&asked_h).is_some(),
        "in-flight getdata body must not FIFO-evict at cap"
    );
    assert_eq!(hub.held_body_count(), HeldBodies::CAP);
}

/// A held side block is one `Arc`: the hub hands out the body it holds,
/// and the branch it assembles for connect is those same bodies. A copy per
/// ancestor step made a long side branch cost its length squared per block.
#[test]
fn held_body_and_best_held_branch_are_the_held_arcs() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = Arc::new(mine_distinct(gen, 1_500_000_000, 1, &[]));
    let b2 = Arc::new(mine_distinct(b1.block_hash(), 1_500_000_001, 2, &[]));
    hub.hold_body(Arc::clone(&b1), false);
    hub.hold_body(Arc::clone(&b2), false);
    let held = hub.held_body(&b1.block_hash()).unwrap();
    assert!(Arc::ptr_eq(&held, &b1), "held_body returns the held Arc");
    let branch = hub.best_held_branch().unwrap();
    assert_eq!(branch.len(), 2);
    assert!(Arc::ptr_eq(&branch[0], &b1), "assembled branch shares b1");
    assert!(Arc::ptr_eq(&branch[1], &b2), "assembled branch shares b2");
}

/// `best_held_branch` walks each held leaf once. A ranked branch covers the
/// held blocks under it and beats each of them on work. A walk from every
/// held block cost a long side branch its length squared per accepted block.
#[test]
fn best_held_branch_walks_each_leaf_once() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    let mut held = Vec::new();
    for i in 0..4u32 {
        let b = mine_distinct(prev, 1_600_000_000 + i, i + 1, &held);
        prev = b.block_hash();
        held.push(prev);
        hub.hold_body(Arc::new(b), false);
    }
    hub.reset_side_branch_walks();
    let branch = hub.best_held_branch().unwrap();
    assert_eq!(branch.len(), 4);
    assert_eq!(branch[3].block_hash(), held[3]);
    assert_eq!(hub.side_branch_walks(), 1, "one held leaf, one walk");
    hub.note_invalid_block(held[3]);
    let branch = hub.best_held_branch().unwrap();
    assert_eq!(
        branch.len(),
        3,
        "an invalid leaf still yields its valid prefix"
    );
    assert_eq!(branch[2].block_hash(), held[2]);
}

/// A held leaf whose branch cannot be ranked does not hide its held
/// parent. The child here has a zero target, so its branch work does not
/// sum; the parent's branch is still the best held branch.
#[test]
fn best_held_branch_keeps_a_parent_whose_child_cannot_rank() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let parent = mine_distinct(gen, 1_700_000_000, 1, &[]);
    let p = parent.block_hash();
    let mut child = mine_distinct(p, 1_700_000_001, 2, &[]);
    child.header.bits = bitcoin::CompactTarget::from_consensus(0);
    hub.hold_body(Arc::new(parent), false);
    hub.hold_body(Arc::new(child), false);
    let branch = hub.best_held_branch().unwrap();
    assert_eq!(branch.len(), 1);
    assert_eq!(branch[0].block_hash(), p);
}

#[test]
fn held_missing_parents_skips_connected_and_held() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let orphan_prev = BlockHash::from_byte_array([0x09; 32]);
    let b = mine(orphan_prev, 1_300_000_500, 1);
    hub.hold_body(Arc::new(b), false);
    let parent = mine(gen, 1_300_000_600, 1);
    let child = mine(parent.block_hash(), 1_300_000_700, 2);
    hub.hold_body(Arc::new(parent.clone()), false);
    hub.hold_body(Arc::new(child), false);
    let missing = hub.held_missing_parents();
    assert!(missing.contains(&orphan_prev));
    assert!(!missing.contains(&gen));
    assert!(
        !missing.contains(&parent.block_hash()),
        "a held parent that is not connected yet is not missing"
    );
}

#[test]
fn core_log_helpers_match_step21_needles() {
    let h = BlockHash::from_byte_array([0x11; 32]);
    assert_eq!(
        accept_block_header_nodos_log(h),
        format!("p2p: header {h} missing pow proof — not stored")
    );
    assert_eq!(
        accept_prev_not_found_log(h),
        format!("p2p: accept dropped {h} (prev not found)")
    );
    assert_eq!(
        ignoring_low_work_chain_log(14),
        "p2p: ignore low-work headers height=14"
    );
    assert_eq!(
        synchronizing_blockheaders_log(14),
        "p2p: headers sync height=14"
    );
    assert_eq!(
        initial_getheaders_log(0, 0),
        "p2p: initial getheaders height=0 peer=0"
    );
    assert_eq!(
        headers_timeout_disconnect_log(0),
        "p2p: headers sync timeout, disconnect peer=0"
    );
    assert_eq!(
        headers_timeout_noban_log(0),
        "p2p: headers sync timeout, keep peer=0"
    );
    assert_eq!(
        received_getdata_wtx_log("aabbccdd", 3),
        "getdata wtx aabbccdd peer=3"
    );
    assert_eq!(received_tx_log(), "received tx");
    // Test formula: now=1_000_000, genesis=0 → variable = ceil(1e6/6e5)=2.
    assert_eq!(
        headers_download_timeout_secs(1_000_000, 0),
        1_000_000 + 900 + 2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accept_received_block_async_connects_off_worker() {
    let (_dir, hub) = tmp_hub();
    let hub = ChainHub::into_arc(hub);
    let task = tokio::spawn(async move {
        {
            let _g = rbitcoin_net::reactor::BlockingRegion::enter();
            hub.ensure_genesis().unwrap();
        }
        let genesis = hub.tip_hash().unwrap();
        let b = mine(genesis, 1_300_000_000, 1);
        let out = hub.accept_received_block_async(b).await.unwrap();
        (out, hub.tip_height())
    });
    let (out, tip) = task.await.expect("join worker task");
    assert_eq!(out, AcceptOutcome::Accepted { height: 1 });
    assert_eq!(tip, Some(1));
}

fn linux_thread_comms() -> Vec<String> {
    let Ok(dir) = std::fs::read_dir("/proc/self/task") else {
        return Vec::new();
    };
    dir.filter_map(|e| {
        let p = e.ok()?.path().join("comm");
        std::fs::read_to_string(p).ok()
    })
    .map(|s| s.trim().to_string())
    .collect()
}

/// Two real script jobs in one tip block must publish to `rbtc-scripts-*`
/// (same steal pool as IBD). Single-item waves still run inline on the
/// publisher — this pin needs N≥2.
#[test]
fn tip_accept_script_jobs_use_steal_pool() {
    let (dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    hub.confirm_empty_regtest(101).expect("mature coinbases");
    let cb1 = hub.block_at_height(1).unwrap().unwrap().txdata[0].compute_txid();
    let cb2 = hub.block_at_height(2).unwrap().unwrap().txdata[0].compute_txid();
    let spend = |txid, value| Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint { txid, vout: 0 },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    hub.mine(
        1,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![spend(cb1, 49_9999_0000), spend(cb2, 49_9999_0000)],
    )
    .expect("spend block");
    assert_eq!(hub.tip_height(), Some(102));
    let comms = linux_thread_comms();
    if comms.is_empty() {
        let _ = std::fs::remove_dir_all(dir);
        return;
    }
    assert!(
        comms.iter().any(|c| c.starts_with("rbtc-scripts-")),
        "tip connect must publish script jobs to steal workers, comms={comms:?}"
    );
}

#[test]
fn tip_is_stale_respects_configured_max_tip_age() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let tip_time = 1_700_000_000u32;
    hub.accept_block(mine(gen, tip_time, 1)).unwrap();

    hub.set_max_tip_age_secs(3600);
    hub.clock.set_mock(i64::from(tip_time) + 3601);
    assert!(
        hub.tip_is_stale_for_ibd(),
        "tip older than configured max must be stale for IBD"
    );

    hub.clock.set_mock(i64::from(tip_time) + 3600);
    assert!(
        !hub.tip_is_stale_for_ibd(),
        "tip at exactly max age must leave IBD"
    );
    assert!(!hub.in_ibd(), "leaving IBD latches");
    hub.clock.set_mock(i64::from(tip_time) + 3600 * 48);
    assert!(
        hub.tip_is_stale_for_ibd(),
        "stale helper still follows clock"
    );
    assert!(
        !hub.in_ibd(),
        "Core m_cached_finished_ibd stays false after leave"
    );
}

#[test]
fn feefilter_sat_kvb_is_rounded_max_during_ibd() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    assert!(hub.in_ibd(), "regtest genesis is older than 24h");
    assert_eq!(hub.feefilter_sat_kvb(), IBD_FEEFILTER_SAT_KVB);
}

#[test]
fn ibd_accept_does_not_fill_recent_confirmed_wtxid() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    assert!(hub.in_ibd(), "regtest genesis is older than 24h");
    assert!(!mp.relay_enabled());
    let gen = hub.tip_hash().unwrap();
    let old = hub.clock.now_secs() as u32 - 2 * 24 * 3600;
    let block = mine(gen, old, 1);
    let wtxid = block.txdata[0].compute_wtxid();
    hub.accept_block(block).unwrap();
    assert!(hub.in_ibd());
    assert!(
        !mp.try_contains_wtxid(&wtxid),
        "txs confirmed during IBD must not be in the recently-confirmed filter"
    );
}

/// Regtest `generate` runs while scripthash materialize still holds the
/// startup task, so the tip-follow loop has not enabled peer relay yet.
/// Leaving IBD on this path maintains the pool (purge, then per-block
/// strip) so `getblocktemplate` can run. It does not tell peers about
/// transactions or preload fee history (`feature_nulldummy`).
#[test]
fn fresh_tip_accept_maintains_pool_without_peer_relay() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    assert!(hub.in_ibd());
    assert!(!mp.relay_enabled());
    let gen = hub.tip_hash().unwrap();
    let now = hub.clock.now_secs() as u32;
    hub.accept_block(mine(gen, now, 1)).unwrap();
    assert!(!hub.in_ibd());
    assert!(
        !mp.relay_enabled(),
        "leaving IBD maintains the pool and leaves peer relay off"
    );
    assert!(
        mp.pool_maintained(),
        "leaving IBD purges the pool and strips later blocks"
    );
    assert!(
        !mp.take_fee_backfill_due(),
        "fee-history preload waits until peer relay turns on"
    );
    assert!(
        mp.block_p10_history.lock().unwrap().get(1).is_some(),
        "the block that leaves IBD is in fee history before peer relay"
    );
    // Coinbase at height 1 matures once the tip reaches 101. Those blocks
    // are still inside the pack, with relay off, and must strip.
    hub.confirm_empty_regtest(100).unwrap();
    assert!(!mp.relay_enabled());
    let spend = mature_spend_tx(&hub, 1);
    let txid = spend.compute_txid();
    mp.admit(&spend).expect("mature coinbase spend");
    assert_eq!(mp.live_count(), 1);
    let prev = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time.saturating_add(1);
    let height = hub.tip_height().unwrap().saturating_add(1);
    let block = rbitcoin_consensus::mine_regtest_paying(
        prev,
        time,
        height,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![spend],
    );
    hub.accept_block(block)
        .expect("block confirms the mempool tx");
    assert!(
        !mp.contains(&txid),
        "a later block strips while peer relay is still off"
    );
    assert!(!mp.relay_enabled());
}

/// Catch-up can still be writing blocks after the connect that leaves IBD
/// has latched maintenance. That writer has to strip and move the template
/// mark while peer relay is still off. `connect_at` never sees those blocks.
#[test]
fn bulk_confirm_strips_once_the_pool_is_maintained() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let gen = hub.tip_hash().unwrap();
    let now = hub.clock.now_secs() as u32;
    hub.accept_block(mine(gen, now, 1)).unwrap();
    assert!(mp.pool_maintained());
    assert!(!mp.relay_enabled());
    hub.confirm_empty_regtest(100).unwrap();
    let spend = mature_spend_tx(&hub, 1);
    let txid = spend.compute_txid();
    mp.admit(&spend).expect("mature coinbase spend");
    let prev = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time.saturating_add(1);
    let height = hub.tip_height().unwrap().saturating_add(1);
    let block = mine_regtest_paying(
        prev,
        time,
        height,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![spend],
    );
    let hash = block.block_hash();
    let header = block.header;
    rbitcoin_query::accept_and_connect_block(
        &hub.query,
        &hub.params,
        Height(height),
        &block,
        hub.milestone,
    )
    .expect("connect without the mempool strip");
    assert!(
        mp.contains(&txid),
        "the query connect must leave the pool alone"
    );
    let buried = mp.template_prev();
    hub.note_confirmed_tip(&[(height, hash)], &[header])
        .expect("bulk confirm");
    assert!(
        !mp.contains(&txid),
        "a catch-up batch after maintenance must drop the confirmed tx"
    );
    assert_eq!(
        mp.template_prev(),
        Some(hash.to_byte_array()),
        "templates must follow that batch, not {buried:?}"
    );
    assert!(
        mp.block_p10_history.lock().unwrap().get(height).is_some(),
        "the catch-up batch is in fee history"
    );
    assert!(!mp.relay_enabled());
}

/// `-blocksonly` stays quiet after the same fresh tip. The accept path must
/// not turn relay on just because the tip left IBD.
#[test]
fn fresh_tip_accept_stays_quiet_when_blocks_only() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    hub.set_blocks_only(true);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let gen = hub.tip_hash().unwrap();
    let now = hub.clock.now_secs() as u32;
    hub.accept_block(mine(gen, now, 1)).unwrap();
    assert!(!hub.in_ibd());
    assert!(!mp.relay_enabled());
    assert!(!mp.pool_maintained());
    assert!(!mp.take_fee_backfill_due());
}

/// A local `accept_block` does not start peer relay. Maintenance stays set
/// once the leaving-IBD connect has published it. A later peer block is a
/// different path and can turn relay on.
#[test]
fn fresh_tip_does_not_reenable_relay_once_ibd_has_ended() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let gen = hub.tip_hash().unwrap();
    let now = hub.clock.now_secs() as u32;
    hub.accept_block(mine(gen, now, 1)).unwrap();
    assert!(
        !mp.relay_enabled(),
        "the block that leaves IBD does not enable peer relay"
    );
    assert!(mp.pool_maintained());
    assert!(!mp.take_fee_backfill_due());
    mp.set_relay_enabled(true);
    assert!(mp.take_fee_backfill_due());
    mp.set_relay_enabled(false);
    assert!(!mp.take_fee_backfill_due());
    assert!(
        mp.pool_maintained(),
        "pausing peer relay leaves maintenance on"
    );
    let tip = hub.tip_hash().unwrap();
    hub.accept_block(mine(tip, now.saturating_add(1), 2))
        .unwrap();
    assert!(!hub.in_ibd());
    assert!(
        !mp.relay_enabled(),
        "a local accept_block does not start peer relay"
    );
    assert!(mp.pool_maintained());
}

#[test]
fn feefilter_sat_kvb_is_min_relay_once_tip_is_fresh() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let now = 1_700_000_000u32;
    hub.clock.set_mock(i64::from(now));
    hub.accept_block(mine(gen, now, 1)).unwrap();
    assert!(!hub.in_ibd());
    assert_eq!(
        hub.feefilter_sat_kvb(),
        rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB
    );
}

#[test]
fn feefilter_sat_kvb_tracks_enforced_floor() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let now = 1_700_000_000u32;
    hub.clock.set_mock(i64::from(now));
    hub.accept_block(mine(gen, now, 1)).unwrap();
    assert!(!hub.in_ibd());
    let mp = rbitcoin_net::tx_relay::MempoolHub::open_with_weight(
        dir.path().join("mp"),
        Arc::clone(&hub.query),
        0,
    )
    .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let min = rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB;
    // A zero weight cap is within one standard tx of full, so the floor
    // is min relay plus one incremental step.
    assert_eq!(hub.feefilter_sat_kvb(), min + min);
    mp.set_min_relay_sat_kvb(1_000);
    assert_eq!(hub.feefilter_sat_kvb(), 1_100);
}

#[test]
fn stale_relay_allowed_withholds_month_old_side_block() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = 1_700_000_000u32;
    hub.clock.set_mock(i64::from(t0));
    let a = mine(gen, t0, 1);
    hub.accept_block(a.clone()).unwrap();
    let a_hash = a.block_hash();
    run_on_tip_accept(|| hub.invalidate_block_inner(a_hash)).unwrap();
    let best_time = t0 + STALE_RELAY_AGE_LIMIT_SECS as u32;
    hub.clock.set_mock(i64::from(best_time));
    let c1 = mine(gen, best_time, 1);
    hub.accept_block(c1.clone()).unwrap();
    assert!(!hub.is_connected(&a_hash));
    assert!(
        !hub.stale_relay_allowed(&a_hash),
        "a side block exactly one month behind the best header is not served"
    );
    let younger = mine_distinct(gen, best_time - 1, 1, &[a.block_hash(), c1.block_hash()]);
    assert!(matches!(
        hub.accept_received_block(younger.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(
        hub.stale_relay_allowed(&younger.block_hash()),
        "one second inside the month is still served"
    );
    let older = mine_distinct(
        gen,
        t0 - 1,
        1,
        &[a.block_hash(), c1.block_hash(), younger.block_hash()],
    );
    assert!(matches!(
        hub.accept_received_block(older.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(
        !hub.stale_relay_allowed(&older.block_hash()),
        "stale more than a month behind best header must not be served"
    );
    assert!(hub.stale_relay_allowed(&hub.tip_hash().unwrap()));
}

/// Work floor, submitheader parents, chaintips rank, and the 288-header
/// window past which an unrequested header is too far ahead.
#[test]
#[allow(clippy::cognitive_complexity)] // one hub, many chain-edge arms
fn chain_edges_pin_work_headers_and_reopen() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let genesis = hub.header_of(&gen).unwrap();

    let fresh = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let (dir0, bare) = tmp_hub();
    let genesis_submit = bare.process_submitted_header(&fresh.header);
    assert!(
        genesis_submit
            .as_ref()
            .err()
            .map(|e| !e.contains("Must submit previous header"))
            .unwrap_or(true),
        "the zero parent is known before genesis is stored: {genesis_submit:?}"
    );
    let _ = std::fs::remove_dir_all(dir0);

    let child = mine(gen, genesis.time.saturating_add(1), 1);
    let equal_work = hub.work_with_header(&child.header).to_be_bytes();
    hub.set_minimum_chain_work(Some(equal_work));
    assert!(
        !hub.header_below_minwork(&child.header),
        "work equal to -minimumchainwork is not below it"
    );
    assert!(
        !hub.header_below_anti_dos(&child.header),
        "anti-DoS threshold equal to the header's work still accepts it"
    );
    let mut above = equal_work;
    for byte in above.iter_mut().rev() {
        if *byte != u8::MAX {
            *byte += 1;
            break;
        }
        *byte = 0;
    }
    hub.set_minimum_chain_work(Some(above));
    assert!(hub.header_below_minwork(&child.header));
    assert!(hub.header_below_anti_dos(&child.header));
    hub.set_minimum_chain_work(None);

    hub.process_submitted_header(&child.header).unwrap();
    assert!(hub.process_submitted_header(&child.header).is_ok());
    let grandchild = mine(child.block_hash(), child.header.time.saturating_add(1), 2);
    hub.process_submitted_header(&grandchild.header)
        .expect("a header-only parent is enough");

    let parked = mine_distinct(
        gen,
        genesis.time.saturating_add(2),
        1,
        &[child.block_hash()],
    );
    hub.hold_body(Arc::new(parked.clone()), false);
    assert!(
        hub.query
            .get_header_by_hash(&parked.block_hash().to_byte_array())
            .unwrap()
            .is_some(),
        "a parked body on a known parent has a header row (#2090)"
    );
    let parked_child = mine(parked.block_hash(), parked.header.time.saturating_add(1), 2);
    hub.process_submitted_header(&parked_child.header)
        .expect("the parked parent is a known header");
    let missing = BlockHash::from_byte_array([0x44; 32]);
    let err = run_on_tip_accept(|| hub.reconsider_block_inner(missing)).unwrap_err();
    assert!(
        err.to_string().contains("Block not found"),
        "reconsider of an unknown hash fails: {err}"
    );
    run_on_tip_accept(|| hub.reconsider_block_inner(parked.block_hash()))
        .expect("a parked body is a known block");
    assert_eq!(
        hub.tip_hash(),
        Some(parked.block_hash()),
        "reconsider connects a parked body that is not on an invalidated path"
    );

    let main = mine_distinct(
        gen,
        genesis.time.saturating_add(3),
        1,
        &[child.block_hash(), parked.block_hash()],
    );
    hub.accept_block(main.clone()).unwrap();
    let side = mine_distinct(
        gen,
        genesis.time.saturating_add(4),
        1,
        &[child.block_hash(), parked.block_hash(), main.block_hash()],
    );
    assert!(matches!(
        hub.accept_received_block(side.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    hub.ensure_header(&side.header).unwrap();
    let side_status = |hub: &ChainHub| {
        hub.chaintips()
            .into_iter()
            .find(|t| t.hash == side.block_hash())
            .map(|t| t.status.to_string())
    };
    assert_eq!(
        side_status(&hub).as_deref(),
        Some("valid-headers"),
        "a held side block outranks a header-only label"
    );
    run_on_tip_accept(|| hub.reconsider_block_inner(side.block_hash())).unwrap();
    assert_eq!(
        side_status(&hub).as_deref(),
        Some("valid-headers"),
        "a block that never connected is not a valid fork after reconsider"
    );
    run_on_tip_accept(|| hub.invalidate_block_inner(side.block_hash())).unwrap();
    assert_eq!(
        side_status(&hub).as_deref(),
        Some("invalid"),
        "invalidate replaces the held status"
    );

    let s1 = mine_distinct(
        gen,
        genesis.time.saturating_add(5),
        1,
        &[
            child.block_hash(),
            parked.block_hash(),
            main.block_hash(),
            side.block_hash(),
        ],
    );
    let s2 = mine(s1.block_hash(), s1.header.time.saturating_add(1), 2);
    hub.accept_branch(&arcs(&[s1, s2])).unwrap();
    assert_eq!(hub.tip_height(), Some(2));
    hub.hold_body(Arc::new(parked.clone()), false);
    let fork_status = hub
        .chaintips()
        .into_iter()
        .find(|t| t.hash == parked.block_hash())
        .map(|t| t.status.to_string());
    assert_eq!(
        fork_status.as_deref(),
        Some("valid-fork"),
        "a reorg loser that is also held stays a valid fork"
    );
    run_on_tip_accept(|| hub.invalidate_block_inner(parked.block_hash())).unwrap();
    let fork_status = hub
        .chaintips()
        .into_iter()
        .find(|t| t.hash == parked.block_hash())
        .map(|t| t.status.to_string());
    assert_eq!(
        fork_status.as_deref(),
        Some("invalid"),
        "invalidate outranks the valid-fork label"
    );
    run_on_tip_accept(|| hub.reconsider_block_inner(parked.block_hash())).unwrap();
    assert!(!hub.is_block_invalid(&parked.block_hash()));
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(tip)).unwrap();
    assert_eq!(hub.tip_height(), Some(tip_h - 1));
    run_on_tip_accept(|| hub.reconsider_block_inner(tip)).unwrap();
    assert_eq!(hub.tip_height(), Some(tip_h));

    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    let tip_h = hub.tip_height().unwrap();
    for n in 1..=288u32 {
        time = time.saturating_add(1);
        let block = mine(prev, time, tip_h + n);
        if n == 288 {
            assert!(!hub.unrequested_too_far_ahead(&block.header));
        }
        hub.process_submitted_header(&block.header)
            .unwrap_or_else(|e| panic!("header {n}: {e}"));
        prev = block.block_hash();
    }
    time = time.saturating_add(1);
    let past = mine(prev, time, tip_h + 289);
    assert!(hub.unrequested_too_far_ahead(&past.header));
}

#[test]
fn min_diff_limit_starts_after_two_spacings_and_walks_back() {
    let (_dir, mut hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    hub.params.btc.no_pow_retargeting = false;
    hub.params.btc.allow_min_difficulty_blocks = true;
    let spacing = hub.params.btc.pow_target_spacing;
    hub.params.btc.pow_target_timespan = spacing.saturating_mul(20);
    let limit = hub.params.pow_limit.to_compact_lossy();
    let gen_hash = hub.tip_hash().unwrap();
    let genesis = hub.header_of(&gen_hash).unwrap();
    let mut prev = genesis;
    let mut headers = Vec::new();
    for height in 1..=22u32 {
        let parent = headers.last().copied().unwrap_or(genesis);
        let time = if height == 21 {
            parent
                .time
                .saturating_add((spacing as u32).saturating_mul(2) + 1)
        } else if height == 22 {
            parent.time.saturating_add(1)
        } else {
            genesis
                .time
                .saturating_add((spacing as u32 / 2).saturating_mul(height))
        };
        let probe = Header { time, ..parent };
        let none = HashMap::new();
        let first = hub.period_first_off_tip(&parent, height - 1, &none);
        let bits = hub
            .expected_bits_off_tip(&probe, &parent, height - 1, first, &none)
            .unwrap();
        let mut block = mine(prev.block_hash(), time, height);
        block.header.bits = bits;
        block.header.nonce = 0;
        rbitcoin_consensus::grind_regtest_pow(&mut block.header);
        hub.accept_block(block.clone())
            .unwrap_or_else(|e| panic!("height {height} bits {bits:?}: {e}"));
        headers.push(block.header);
        prev = block.header;
    }
    let h20 = headers[19];
    let h21 = headers[20];
    assert_ne!(h20.bits, limit, "the retarget leaves the pow limit");
    assert_eq!(
        h21.bits, limit,
        "two spacings plus one second is min difficulty"
    );
    let on_the_line = Header {
        time: h20.time.saturating_add((spacing as u32).saturating_mul(2)),
        ..h21
    };
    let empty = HashMap::new();
    assert_eq!(
        hub.min_diff_off_tip(&on_the_line, &h20, 20, &empty),
        h20.bits,
        "exactly two spacings keeps the parent's bits"
    );
    let past = Header {
        time: h20
            .time
            .saturating_add((spacing as u32).saturating_mul(2) + 1),
        ..h21
    };
    assert_eq!(
        hub.min_diff_off_tip(&past, &h20, 20, &empty),
        limit,
        "one second past two spacings is the pow limit"
    );
    assert_eq!(
        hub.min_diff_off_tip(&headers[21], &h21, 21, &empty),
        h20.bits,
        "a fast header after min difficulty walks back to the last harder bits"
    );
    let odd_bits = CompactTarget::from_consensus(0x1e00ffff);
    assert_ne!(odd_bits, h20.bits);
    assert_ne!(odd_bits, limit);
    let odd = Header {
        bits: odd_bits,
        time: h21.time.saturating_add(1),
        ..h21
    };
    assert_eq!(
        hub.min_diff_off_tip(&odd, &odd, 21, &empty),
        odd_bits,
        "non-limit bits are kept without walking"
    );
    let threshold = hub.anti_dos_work_threshold();
    let tip_work = hub.chain_work().unwrap();
    assert!(threshold <= tip_work);
}

#[test]
fn reopened_chain_seeds_heights_between_genesis_and_the_tip() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    for h in 1..=3u32 {
        time = time.saturating_add(1);
        let b = mine(prev, time, h);
        prev = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    let mid = hub
        .query
        .header_at_height(Height(1))
        .unwrap()
        .expect("height 1")
        .1
        .hash;
    let mid = BlockHash::from_byte_array(mid);
    drop(hub);
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !hub.has_block(&mid) && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        hub.has_block(&mid),
        "reopening a height-3 chain fills the height between genesis and the tip"
    );
}

#[test]
fn has_block_follows_the_best_chain_across_rewind_and_restart() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    let mut chain = Vec::new();
    for h in 1..=6u32 {
        time = time.saturating_add(1);
        let b = mine(prev, time, h);
        prev = b.block_hash();
        chain.push(prev);
        hub.accept_block(b).unwrap();
    }
    hub.rewind_to_height(3).unwrap();
    let (kept, gone) = chain.split_at(3);
    for (h, hash) in (4u32..).zip(gone) {
        assert!(!hub.has_block(hash), "rewind drops disconnected height {h}");
    }
    let hub = restart_hub(&dir, hub);
    hub.cache.clear();
    for (h, hash) in (1u32..).zip(kept) {
        assert!(hub.has_block(hash), "restart answers confirmed height {h}");
    }
    for (h, hash) in (4u32..).zip(gone) {
        assert!(
            !hub.has_block(hash),
            "restart does not bring back height {h}"
        );
    }
    assert!(
        hub.has_block(&genesis_block(&hub.params).block_hash()),
        "genesis is still the header at height 0"
    );
}

/// A pin makes a below-fence body readable. Rewind still stops before any
/// disconnect once the keep height is under the prune watermark.
#[test]
fn pinned_rewind_does_not_disconnect_above_the_prune_fence() {
    let (_dir, hub) = tmp_hub();
    hub.query.set_prune_seqsigwit(true).unwrap();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    for h in 1..=3u32 {
        time = time.saturating_add(1);
        let b = mine(prev, time, h);
        prev = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    let hash = hub
        .query
        .header_at_height(Height(1))
        .unwrap()
        .unwrap()
        .1
        .hash;
    hub.query.publish_seqsigwit_pin(1, hash).unwrap();
    hub.query.set_pruneheight(Some(Height(1))).unwrap();
    let err = hub.rewind_to_height(0).unwrap_err();
    assert!(err.to_string().contains("pruned"), "{err}");
    assert_eq!(
        hub.tip_height(),
        Some(3),
        "rewind crossed the prune fence before it was refused"
    );
    hub.rewind_to_height(1).unwrap();
    assert_eq!(hub.tip_height(), Some(1));
}

/// Drop the hub and open a new one on the same store, as a node restart does
/// (`run.rs` sets prune on the query before the hub is built).
fn restart_hub(dir: &rbitcoin_query::testutil::TempDir, hub: ChainHub) -> ChainHub {
    let prune = hub.query.prune_seqsigwit();
    hub.query.flush().unwrap();
    drop(hub);
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_prune_seqsigwit(prune).unwrap();
    let hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    hub.ensure_genesis().unwrap();
    hub
}

/// Tip A1, B1+B2 reorg away from it, then the heavier A2+A3 with A1 resent
/// by a peer. `prune` is `--prune-seqsigwit`; `restart` reopens the store
/// before A1 arrives. True when the node ends on A3.
fn reorg_back_reaches_a3(label: &str, prune: bool, restart: bool) -> bool {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.query.set_prune_seqsigwit(prune).unwrap();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    for h in 1..=2u32 {
        time += 1;
        let b = mine(prev, time, h);
        prev = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    let hub = if restart { restart_hub(&dir, hub) } else { hub };
    let a1 = mine(prev, time + 1, 3);
    let b1 = mine(prev, time + 2, 3);
    let b2 = mine(b1.block_hash(), time + 3, 4);
    let a2 = mine(a1.block_hash(), time + 4, 4);
    let a3 = mine(a2.block_hash(), time + 5, 5);
    let (a1h, a3h) = (a1.block_hash(), a3.block_hash());
    hub.accept_received_block(a1.clone()).unwrap();
    let _ = hub.accept_received_block(b1);
    hub.accept_received_block(b2.clone()).unwrap();
    assert_eq!(hub.tip_hash(), Some(b2.block_hash()), "B2 is the tip");
    assert!(
        !hub.already_have(a1h),
        "a disconnected block is not one we already have"
    );
    let _ = hub.accept_received_block(a2);
    let _ = hub.accept_received_block(a3);
    if hub.tip_hash() != Some(a3h) {
        // The archive could not rebuild A1. The node asks for it and the
        // peer session takes the resent body.
        assert!(prune && hub.held_missing_parents().contains(&a1h));
        let mut follow = rbitcoin_net::peer::PeerFollowState::new();
        follow.requested_blocks.ask(&hub, a1h);
        let (out_tx, _out_rx) = peer_out_channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(rbitcoin_net::peer::on_block(
            &hub,
            &out_tx,
            &mut follow,
            None,
            &a1,
        ))
        .unwrap();
    }
    let on_a3 = hub.tip_hash() == Some(a3h);
    drop(hub);
    let _ = std::fs::remove_dir_all(dir);
    on_a3
}

/// Core keeps the last 288 bodies on a pruned node and reads A1 from disk in
/// `ConnectTip`. A pruned node that restarted must still reorg back onto A3.
#[test]
fn reorg_back_pruned_after_restart_reaches_the_heavier_branch() {
    assert!(reorg_back_reaches_a3("reorg-back-prune-reopen", true, true));
}

#[test]
fn reorg_back_control_unpruned_after_restart() {
    assert!(reorg_back_reaches_a3(
        "reorg-back-noprune-reopen",
        false,
        true
    ));
}

#[test]
fn reorg_back_control_pruned_without_restart() {
    assert!(reorg_back_reaches_a3("reorg-back-prune-fresh", true, false));
}

#[test]
fn reorg_back_control_unpruned_without_restart() {
    assert!(reorg_back_reaches_a3(
        "reorg-back-noprune-fresh",
        false,
        false
    ));
}

/// After a restart the RAM cache starts at the first block connected, not at
/// genesis. A height read still returns the store's block at that height.
#[test]
fn block_at_height_after_restart_is_the_block_at_that_height() {
    let (dir, mut hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("bah-reopen");
    hub.ensure_genesis().unwrap();
    let mut hashes = vec![hub.tip_hash().unwrap()];
    let mut time = hub.tip_header().unwrap().time;
    for h in 1..=4u32 {
        if h == 3 {
            hub = restart_hub(&dir, hub);
        }
        time += 1;
        let b = mine(*hashes.last().unwrap(), time, h);
        hashes.push(b.block_hash());
        hub.accept_block(b).unwrap();
    }
    for (h, want) in (0u32..).zip(&hashes) {
        let got = hub.block_at_height(h).unwrap().map(|b| b.block_hash());
        assert_eq!(got, Some(*want), "block_at_height({h})");
    }
    drop(hub);
}

/// A disconnect that fails after the store tip dropped still trims the cache
/// to the store tip, so the block it took off is not "already have".
#[test]
fn failed_disconnect_after_the_tip_drops_trims_the_cache() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    for h in 1..=3u32 {
        time += 1;
        let b = mine(prev, time, h);
        prev = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    let top = prev;
    hub.query
        .store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(2), 0)
        .unwrap();
    let err = hub.rewind_to_height(1).unwrap_err();
    assert!(err.to_string().contains("no header"), "{err}");
    assert_eq!(
        hub.query.tip_height(),
        Some(Height(2)),
        "the store tip dropped"
    );
    assert_eq!(hub.cache.tip_height(), Some(2));
    assert_ne!(hub.tip_hash(), Some(top));
    assert!(!hub.already_have(top));
}

#[test]
fn unrequested_header_below_minwork_is_anti_dos() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut min = [0u8; 32];
    min[31] = 0x10;
    hub.set_minimum_chain_work(Some(min));
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_000, 1);
    assert!(
        hub.header_below_minwork(&b1.header),
        "genesis+1 must stay below 0x10"
    );
    hub.set_minimum_chain_work(None);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine(b1.block_hash(), 1_300_000_100, 2);
    hub.accept_block(b2.clone()).unwrap();
    let fork = mine(gen, 1_300_000_200, 1);
    assert!(
        rbitcoin_net::most_work::work_better(
            hub.chain_work().unwrap(),
            hub.work_with_header(&fork.header)
        ),
        "genesis-fork at height 1 is weaker than tip 2"
    );
}

#[test]
fn disconnect_to_without_mempool_skips_block_at_height() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_040_000, 1);
    hub.accept_block(b1).unwrap();
    assert!(hub.mempool().is_none());
    let before = hub.block_at_height_calls();
    hub.rewind_to_height(0).unwrap();
    assert_eq!(
        hub.block_at_height_calls(),
        before,
        "IBD disconnect must not reconstruct the losing branch"
    );
    assert_eq!(hub.tip_height(), Some(0));
}

#[test]
fn disconnect_to_with_mempool_still_harvests() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_040_100, 1);
    hub.accept_block(b1).unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(mp).is_ok());
    let before = hub.block_at_height_calls();
    hub.rewind_to_height(0).unwrap();
    assert!(
        hub.block_at_height_calls() > before,
        "tip-mode reorg still reconstructs for reorg_reaccept"
    );
    assert_eq!(hub.tip_height(), Some(0));
}

/// Fork point `fork` (mature coinbases at 1 and 2), then the old branch:
/// `parent` at `fork + 1` and `child` at `fork + 2`. The child's lock time is
/// `fork + 1`, the height a Core wallet stamps after one block: final in its
/// block and on any later tip, not on the fork point.
struct ReorgPad {
    dir: rbitcoin_query::testutil::TempDir,
    hub: Arc<ChainHub>,
    mp: Arc<rbitcoin_net::tx_relay::MempoolHub>,
    fork: u32,
    fork_hash: BlockHash,
    fork_time: u32,
    parent: Transaction,
    child: Transaction,
}

fn spend_out0(prev: bitcoin::Txid, sat: u64, lock_time: LockTime) -> Transaction {
    Transaction {
        version: TxVersion::TWO,
        lock_time,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: prev,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(sat),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

/// The reorg chain, built once: tip at fork + 2 with the parent in a1 and
/// its child in a2. Each [`reorg_pad`] opens a private copy.
struct ReorgSeed {
    dir: rbitcoin_query::testutil::TempDir,
    /// Bodies the building hub's cache held at the tip.
    cached_bodies: usize,
    fork: u32,
    fork_hash: BlockHash,
    fork_time: u32,
    parent: Transaction,
    child: Transaction,
}

fn reorg_seed() -> &'static ReorgSeed {
    use std::sync::OnceLock;
    static SEED: OnceLock<ReorgSeed> = OnceLock::new();
    SEED.get_or_init(|| {
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("reorg-seed");
        let hub = Arc::new(hub);
        hub.ensure_genesis().unwrap();
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query))
            .unwrap();
        assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
        let gen = hub.tip_hash().unwrap();
        hub.accept_block(mine(gen, hub.clock.now_secs() as u32, 1))
            .unwrap();
        // Per-block accept. The fault test truncates `txout.body` by half and
        // relies on Class A appending one height at a time.
        hub.mine(100, ScriptBuf::from_bytes(vec![0x51]), vec![])
            .unwrap();
        let fork = hub.tip_height().unwrap();
        let fork_hash = hub.tip_hash().unwrap();
        let fork_time = hub.tip_header().unwrap().time;
        let parent = mature_spend_tx(&hub, 1);
        let child = spend_out0(
            parent.compute_txid(),
            49_9998_0000,
            LockTime::from_height(fork + 1).unwrap(),
        );
        let a1 = mine_with_extra(fork_hash, fork_time + 1, fork + 1, vec![parent.clone()]);
        let a2 = mine_with_extra(
            a1.block_hash(),
            fork_time + 2,
            fork + 2,
            vec![child.clone()],
        );
        hub.accept_block(a1).unwrap();
        hub.accept_block(a2).unwrap();
        // Quiescent after init. Each pad copies these files.
        hub.query.flush().expect("flush reorg seed");
        ReorgSeed {
            cached_bodies: hub.cache.stored_bodies(),
            dir,
            fork,
            fork_hash,
            fork_time,
            parent,
            child,
        }
    })
}

fn reorg_pad() -> ReorgPad {
    let seed = reorg_seed();
    let dir = rbitcoin_query::testutil::TempDir::labeled("reorg").expect("reorg copy");
    rbitcoin_store::testutil::copy_store_tree(seed.dir.path(), dir.path());
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).expect("open reorg copy");
    let hub = Arc::new(ChainHub::new(q, ChainParams::regtest(), Milestone::NONE));
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let tip = seed.fork + 2;
    assert_eq!(hub.tip_height(), Some(tip));
    // A reopened hub starts with an empty block cache. Accepting the chain
    // filled it, and the read-fault test relies on those cached tip bodies.
    for h in 0..=tip {
        let block = hub.block_at_height(h).unwrap().expect("seed block");
        hub.cache.push_best(h, block);
    }
    assert_eq!(hub.cache.tip_height(), Some(tip));
    assert_eq!(hub.cache.stored_bodies(), seed.cached_bodies);
    ReorgPad {
        dir,
        hub,
        mp,
        fork: seed.fork,
        fork_hash: seed.fork_hash,
        fork_time: seed.fork_time,
        parent: seed.parent.clone(),
        child: seed.child.clone(),
    }
}

/// Mine `txs.len()` blocks on the fork point, block `i` holding `txs[i]`.
fn pad_branch(pad: &ReorgPad, txs: Vec<Vec<Transaction>>) -> Vec<Block> {
    let mut branch = Vec::new();
    let mut prev = pad.fork_hash;
    for (i, extra) in txs.into_iter().enumerate() {
        let i = i as u32 + 1;
        let b = mine_with_extra(prev, pad.fork_time + 10 + i, pad.fork + i, extra);
        prev = b.block_hash();
        branch.push(b);
    }
    branch
}

/// Core re-adds disconnected txs after the new branch connects
/// (`MaybeUpdateMempoolForReorg`), so the child is final there (issue #1236).
/// Parents go first, so the child comes back from its block, not the orphanage.
#[test]
fn branch_reorg_reaccepts_on_the_new_tip() {
    let pad = reorg_pad();
    let branch = pad_branch(&pad, vec![vec![], vec![], vec![]]);
    assert_eq!(
        pad.hub.accept_branch(&arcs(&branch)).unwrap(),
        AcceptOutcome::Accepted {
            height: pad.fork + 3
        }
    );
    assert!(
        pad.mp.contains(&pad.parent.compute_txid()),
        "parent is back"
    );
    assert!(
        pad.mp.contains(&pad.child.compute_txid()),
        "the child is final on the new tip"
    );
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// Core signals `BlockConnected` after `MaybeUpdateMempoolForReorg`. The
/// branch's first tip event already finds the child back, so an Electrum
/// restatus on that event does not go stale.
#[test]
fn branch_reorg_tip_events_follow_the_reaccept() {
    let pad = reorg_pad();
    let mut tips = pad.hub.subscribe_tips();
    let mp = Arc::clone(&pad.mp);
    let child = pad.child.compute_txid();
    let seen = std::thread::spawn(move || {
        let ev = tips.blocking_recv().expect("tip event");
        (ev.height, ev.reorg_branch_len, mp.contains(&child))
    });
    let branch = pad_branch(&pad, vec![vec![], vec![], vec![]]);
    pad.hub.accept_branch(&arcs(&branch)).unwrap();
    let (height, reorg_len, back) = seen.join().unwrap();
    assert_eq!(height, pad.fork + 1);
    assert_eq!(reorg_len, 1, "the first connected block is branch length 1");
    assert!(back, "the child is back before the first tip event");
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// A disconnect whose blocks cannot all be read back fails before it moves
/// the tip. The 16 cached tip bodies read fine, and the next one down
/// faults, so a disconnect that read as it went would stop halfway.
#[test]
fn disconnect_fails_when_the_block_read_faults() {
    let pad = reorg_pad();
    let tip = pad.hub.tip_height();
    let tip_hash = pad.hub.tip_hash();
    assert_eq!(
        pad.hub.cache.stored_bodies(),
        rbitcoin_net::cache::DEFAULT_BODY_DEPTH
    );
    let inputs = find_store_file(pad.dir.path(), "input.body").expect("input.body");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&inputs)
        .unwrap()
        .set_len(0)
        .unwrap();
    pad.hub
        .rewind_to_height(pad.fork - 20)
        .expect_err("a block below the cache cannot be read back");
    assert_eq!(pad.hub.tip_height(), tip, "nothing was disconnected");
    assert_eq!(pad.hub.tip_hash(), tip_hash);
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// A connected height below the cached bodies whose header row is gone
/// reads back as no block. That fails the disconnect too, before it moves
/// the tip, and is not read as an empty block.
#[test]
fn disconnect_fails_when_a_connected_height_has_no_block() {
    let pad = reorg_pad();
    let tip = pad.hub.tip_height();
    let tip_hash = pad.hub.tip_hash();
    let hole = pad.fork - 20;
    pad.hub
        .query
        .store()
        .confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(hole), 0)
        .unwrap();
    assert!(pad.hub.block_at_height(hole).unwrap().is_none());
    pad.hub
        .rewind_to_height(hole - 1)
        .expect_err("a connected height has no block");
    assert_eq!(pad.hub.tip_height(), tip, "nothing was disconnected");
    assert_eq!(pad.hub.tip_hash(), tip_hash);
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// The new branch double-spends the parent. Core drops the parent and its
/// child. The child does not wait in the orphanage for a parent that cannot
/// come back.
#[test]
fn branch_reorg_drops_the_child_of_a_double_spent_parent() {
    let pad = reorg_pad();
    let mut rival = mature_spend_tx(&pad.hub, 1);
    rival.output[0].value = Amount::from_sat(49_9998_0000);
    let branch = pad_branch(&pad, vec![vec![rival], vec![], vec![]]);
    pad.hub.accept_branch(&arcs(&branch)).unwrap();
    assert!(!pad.mp.contains(&pad.parent.compute_txid()));
    assert!(!pad.mp.contains(&pad.child.compute_txid()));
    assert_eq!(pad.mp.orphan_count(), 0);
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// A failed connect restores the old branch under the same template hold.
/// A tx only in the dropped prefix goes back in the pool. Subscribers last
/// saw the old tip, so the one tip event is that tip, with the restored
/// length, as a reorg Electrum reads every status again for.
#[test]
fn branch_reorg_restore_puts_the_prefix_back() {
    let pad = reorg_pad();
    let old_tip = pad.hub.tip_hash().unwrap();
    let old_height = pad.hub.tip_height().unwrap();
    let mut tips = pad.hub.subscribe_tips();
    let side = mature_spend_tx(&pad.hub, 2);
    let bad = spend_out0(
        bitcoin::Txid::from_byte_array([0xee; 32]),
        1,
        LockTime::ZERO,
    );
    let branch = pad_branch(&pad, vec![vec![side.clone()], vec![bad], vec![]]);
    pad.hub
        .accept_branch(&arcs(&branch))
        .expect_err("the second block spends a missing coin");
    assert_eq!(pad.hub.tip_hash(), Some(old_tip));
    let mut events = Vec::new();
    while let Ok(tip) = tips.try_recv() {
        events.push((tip.height, tip.hash, tip.reorg_branch_len));
    }
    assert!(
        events.iter().all(|&(height, _, _)| height >= old_height),
        "no event below the old tip: {events:?}"
    );
    assert_eq!(events, vec![(old_height, old_tip, 2)]);
    assert!(pad.mp.contains(&side.compute_txid()), "prefix tx is back");
    assert!(!pad.mp.contains(&pad.parent.compute_txid()));
    assert!(!pad.mp.contains(&pad.child.compute_txid()));
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// A branch on the tip whose second block hits a store fault comes off
/// with no old block to put back. Subscribers never saw its first block,
/// but that block's tx is now in the pool, so one reorg event for the tip
/// has Electrum read every status again.
#[test]
fn branch_on_the_tip_undone_by_a_fault_sends_one_reorg_event() {
    let pad = reorg_pad();
    let tip_h = pad.hub.tip_height().unwrap();
    let tip = pad.hub.tip_hash().unwrap();
    let time = pad.hub.tip_header().unwrap().time;
    let side = mature_spend_tx(&pad.hub, 2);
    let late = spend_out0(pad.child.compute_txid(), 49_9997_0000, LockTime::ZERO);
    let b1 = mine_with_extra(tip, time + 1, tip_h + 1, vec![side.clone()]);
    let b2 = mine_with_extra(b1.block_hash(), time + 2, tip_h + 2, vec![late]);
    // Class A appends by height. Half the outputs keep the side's coin and
    // drop the child's, so only the second block faults.
    let txout = find_store_file(pad.dir.path(), "txout.body").expect("txout.body");
    let len = std::fs::metadata(&txout).unwrap().len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&txout)
        .unwrap()
        .set_len(len / 2)
        .unwrap();
    let mut tips = pad.hub.subscribe_tips();
    let err = pad
        .hub
        .accept_branch(&arcs(&[b1, b2]))
        .expect_err("the second block faults");
    assert!(err.is_local_fault(), "{err}");
    assert_eq!(pad.hub.tip_hash(), Some(tip));
    assert!(
        pad.mp.contains(&side.compute_txid()),
        "the first block's tx is back"
    );
    let mut events = Vec::new();
    while let Ok(ev) = tips.try_recv() {
        events.push((ev.height, ev.hash, ev.reorg_branch_len > 0));
    }
    assert_eq!(events, vec![(tip_h, tip, true)]);
    let _ = std::fs::remove_dir_all(pad.dir);
}

/// A branch whose first block fails puts the old blocks back as they were,
/// with the pool unchanged. No tip event is sent, as Core sends no
/// `UpdatedBlockTip` when the tip ends where it started.
#[test]
fn branch_reorg_whose_first_block_fails_sends_no_tip_event() {
    let pad = reorg_pad();
    let old_tip = pad.hub.tip_hash().unwrap();
    let mut tips = pad.hub.subscribe_tips();
    let bad = spend_out0(
        bitcoin::Txid::from_byte_array([0xee; 32]),
        1,
        LockTime::ZERO,
    );
    let branch = pad_branch(&pad, vec![vec![bad], vec![], vec![]]);
    pad.hub
        .accept_branch(&arcs(&branch))
        .expect_err("the first block spends a missing coin");
    assert_eq!(pad.hub.tip_hash(), Some(old_tip));
    assert!(tips.try_recv().is_err(), "no tip event");
    let _ = std::fs::remove_dir_all(pad.dir);
}

#[test]
fn ensure_header_rejects_claimed_hard_bits_without_pow() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let mut bad = mine(gen, 1_300_031_000, 1).header;
    bad.bits = CompactTarget::from_consensus(0x1d00ffff);
    bad.nonce = 0;
    assert!(
        hub.ensure_header(&bad).is_err(),
        "persist must not accept nBits/POW that confirm would reject"
    );
}

#[test]
fn ensure_header_fork_child_rejects_old_time_and_wrong_bits() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_000, 1);
    hub.ensure_header(&b1.header).unwrap();
    let before = hub.query.store().header_count();

    let mut old = b1.header;
    old.prev_blockhash = b1.block_hash();
    old.time = b1.header.time;
    old.merkle_root = bitcoin::TxMerkleNode::from_byte_array([1u8; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut old);
    let err = hub.ensure_header(&old).unwrap_err();
    assert!(
        err.to_string().contains("median-time-past"),
        "fork child with time==parent must fail MTP: {err}"
    );
    assert_eq!(hub.query.store().header_count(), before);

    let mut wrong_bits = b1.header;
    wrong_bits.prev_blockhash = b1.block_hash();
    wrong_bits.time = b1.header.time.saturating_add(600);
    wrong_bits.bits = CompactTarget::from_consensus(0x207f_fffe);
    wrong_bits.merkle_root = bitcoin::TxMerkleNode::from_byte_array([2u8; 32]);
    let target = Target::from_compact(wrong_bits.bits);
    for nonce in 0..u32::MAX {
        wrong_bits.nonce = nonce;
        if wrong_bits.validate_pow(target).is_ok() {
            break;
        }
    }
    let err = hub.ensure_header(&wrong_bits).unwrap_err();
    assert!(
        err.to_string().contains("proof of work bits"),
        "fork child with nBits != parent continuation must fail: {err}"
    );
    assert_eq!(hub.query.store().header_count(), before);

    let mut low_ver = b1.header;
    low_ver.prev_blockhash = b1.block_hash();
    low_ver.time = b1.header.time.saturating_add(600);
    low_ver.version = Version::from_consensus(1);
    low_ver.merkle_root = bitcoin::TxMerkleNode::from_byte_array([3u8; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut low_ver);
    let err = hub.ensure_header(&low_ver).unwrap_err();
    assert!(
        err.to_string().contains("bad-version"),
        "fork child below BIP65 nVersion: {err}"
    );
    assert_eq!(hub.query.store().header_count(), before);

    let mut h2 = b1.header;
    h2.prev_blockhash = b1.block_hash();
    h2.time = b1.header.time.saturating_add(600);
    h2.merkle_root = bitcoin::TxMerkleNode::from_byte_array([4u8; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut h2);
    let n = hub
        .ensure_headers_batch(&[b1.header, h2])
        .expect("in-batch parent of a valid fork child")
        .len();
    assert_eq!(n, 2);
    assert!(hub.query.store().header_count() > before);

    let mut far = h2;
    far.prev_blockhash = h2.block_hash();
    far.time = h2.time.saturating_add(1_201);
    far.merkle_root = bitcoin::TxMerkleNode::from_byte_array([5u8; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut far);
    hub.ensure_header(&far)
        .expect("regtest min-diff after 2×spacing must persist pow_limit bits");

    let mut batch_old = h2;
    batch_old.prev_blockhash = h2.block_hash();
    batch_old.time = b1.header.time;
    batch_old.merkle_root = bitcoin::TxMerkleNode::from_byte_array([6u8; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut batch_old);
    let after_far = hub.query.store().header_count();
    let err = hub
        .ensure_headers_batch(&[h2, batch_old])
        .expect_err("batch must fail closed on MTP");
    assert!(
        err.to_string().contains("median-time-past"),
        "in-batch MTP fail: {err}"
    );
    assert_eq!(hub.query.store().header_count(), after_far);

    let empty = HashMap::new();
    assert_eq!(hub.stored_header_height(&b1.block_hash()), Some(1));
    assert!(hub
        .stored_header_height(&BlockHash::from_byte_array([0xab; 32]))
        .is_none());
    let mtp = hub
        .mtp_off_tip(&b1.header, &empty)
        .expect("the walk from b1 reaches genesis");
    assert!(mtp <= b1.header.time);
    let mut orphan = b1.header;
    orphan.prev_blockhash = BlockHash::from_byte_array([0xab; 32]);
    let err = hub
        .mtp_off_tip(&orphan, &empty)
        .expect_err("an unknown ancestor leaves the median window incomplete");
    assert!(
        err.is_local_fault(),
        "an incomplete median window is a local fault: {err}"
    );
    let child_bits = hub
        .expected_bits_off_tip(&h2, &b1.header, 1, None, &empty)
        .unwrap();
    assert_eq!(child_bits, b1.header.bits);
    let mut far_bits = h2;
    far_bits.time = b1.header.time.saturating_add(10_000);
    let md = hub.min_diff_off_tip(&far_bits, &b1.header, 1, &empty);
    assert_eq!(md, hub.params.pow_limit.to_compact_lossy());
    let along = hub
        .header_along_off_tip(&b1.header, 1, 0, &empty)
        .expect("walk back one header reaches genesis");
    assert_eq!(along.block_hash(), gen);
    assert_eq!(
        hub.header_along_off_tip(&b1.header, 1, 1, &empty)
            .expect("the parent height is that header")
            .block_hash(),
        b1.block_hash()
    );
    assert!(hub.header_along_off_tip(&b1.header, 1, 2, &empty).is_none());
}

#[test]
fn tip_follow_accept_logs_update_tip_per_block() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_000, 1);
    let h = b1.header;
    let hash = b1.block_hash();
    let line_probe = log_update_tip_line(1, &hash, &h, b1.txdata.len());
    assert_eq!(
        line_probe,
        format!(
            "tip: best={hash} height=1 version={} tx={} date={}",
            h.version.to_consensus(),
            b1.txdata.len(),
            h.time
        )
    );
    assert!(!line_probe.contains("UpdateTip"), "{line_probe}");
    assert!(matches!(
        hub.accept_block(b1).unwrap(),
        AcceptOutcome::Accepted { height: 1 }
    ));
    assert_eq!(hub.tip_height(), Some(1));
    // Second block also accepted (one log per height on real path).
    let b2 = mine(hash, 1_300_000_600, 2);
    assert!(matches!(
        hub.accept_block(b2).unwrap(),
        AcceptOutcome::Accepted { height: 2 }
    ));
    assert_eq!(hub.tip_height(), Some(2));
}

#[test]
fn ensure_headers_batch_chain_and_missing_parent() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_000, 1);
    let b2 = mine(b1.block_hash(), 1_300_000_600, 2);
    let b3 = mine(b2.block_hash(), 1_300_001_200, 3);
    let before = hub.query.store().header_count();
    let fks = hub
        .ensure_headers_batch(&[b1.header, b2.header, b3.header])
        .unwrap();
    assert_eq!(fks.len(), 3);
    assert_eq!(hub.query.store().header_count(), before + 3);
    assert_eq!(
        hub.query
            .get_header_by_hash(&b2.header.block_hash().to_byte_array())
            .unwrap()
            .unwrap()
            .0,
        fks[1]
    );
    let mut orphan = b1.header;
    orphan.prev_blockhash = BlockHash::from_byte_array([0x9e; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut orphan);
    let err = hub.ensure_headers_batch(&[orphan]).unwrap_err();
    assert!(err.to_string().contains("header parent unknown"), "{err}");
    let b4 = mine(b3.block_hash(), 1_300_001_800, 4);
    let mut bad = b4.header;
    bad.prev_blockhash = BlockHash::from_byte_array([0x9e; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut bad);
    let after_ok = hub.query.store().header_count();
    assert!(hub
        .ensure_headers_batch(&[b4.header, bad])
        .unwrap_err()
        .to_string()
        .contains("header parent unknown"));
    assert_eq!(hub.query.store().header_count(), after_ok);
    // Only genesis has an all-zero parent. Any other zero-parent header
    // is an orphan, as in Core, and writes no row.
    let mut zero = b4.header;
    zero.prev_blockhash = BlockHash::from_byte_array([0u8; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut zero);
    let err = hub.ensure_header(&zero).unwrap_err();
    assert!(err.to_string().contains("header parent unknown"), "{err}");
    let err = hub.ensure_headers_batch(&[zero, b4.header]).unwrap_err();
    assert!(err.to_string().contains("header parent unknown"), "{err}");
    assert_eq!(
        hub.process_submitted_header(&zero).unwrap_err(),
        "Must submit previous header"
    );
    assert_eq!(hub.query.store().header_count(), after_ok);
    assert!(!hub.knows_header(&zero.block_hash()));
    hub.ensure_header(&rbitcoin_consensus::genesis_block(&hub.params).header)
        .expect("genesis still writes its zero-parent row");
}

#[test]
fn tip_accept_line_is_timestamped_json() {
    let line = format_tip_accept_sh_line(&TipAcceptShInput {
        height: 961_445,
        tx_count: 4,
        wall_ns: 2_500_000_000,
        load_ns: 100_000_000,
        script_ns: 0,
        class_a_ns: 0,
        class_c_ns: 0,
        spend_ns: 0,
        strong_ns: 0,
        tip_ns: 0,
        lookup_ns: 0,
        structural_ns: 0,
        drain_ns: 0,
        mp_strip_ns: 0,
        pres_ns: 0,
        bf_ns: 0,
        bf_lag: 0,
        sh_lag: 0,
        sh: rbitcoin_query::TipShSnap::default(),
    });
    assert!(line.starts_with('{') && line.ends_with('}'), "{line}");
    assert!(line.contains("\"height\":961445"), "{line}");
    assert!(line.contains("\"ts\":"), "{line}");
    assert!(line.contains("\"wall_ns\":2500000000"), "{line}");
}

#[test]
fn tip_accept_drain_ns_is_the_head_join() {
    let (_dir, hub) = tmp_hub();
    tip_accept_stats_reset(&hub.query);
    rbitcoin_query::note_confirm(&hub.query.confirm_stats().write_head_sub_ns, 42_000);
    rbitcoin_query::note_confirm(&hub.query.confirm_stats().write_drain_join_ns, 99_000);
    let line = log_tip_accept_sh(&hub.query, 1, 1, 1, 0, 0);
    assert!(
        line.contains("\"drain_ns\":99000"),
        "drain_ns is the residual head join: {line}"
    );
}

#[test]
fn ensure_genesis_accept_extend_and_already_have() {
    let (_dir, hub) = tmp_hub();
    assert!(hub.tip_height().is_none());
    hub.ensure_genesis().unwrap();
    assert_eq!(hub.tip_height(), Some(0));
    // Second call is a no-op once tip exists.
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    assert!(hub.has_block(&gen));
    assert!(hub.query.is_block_archived(&gen.to_byte_array()).unwrap());

    let b1 = mine(gen, 1_300_000_000, 1);
    assert!(matches!(
        hub.accept_block(b1.clone()).unwrap(),
        AcceptOutcome::Accepted { height: 1 }
    ));
    assert_eq!(hub.tip_height(), Some(1));
    assert!(matches!(
        hub.accept_block(b1.clone()).unwrap(),
        AcceptOutcome::AlreadyHave
    ));

    let (_dir2, empty) = tmp_hub();
    let err = empty.accept_block(b1.clone()).unwrap_err();
    assert!(matches!(err, NetError::Protocol(_)));

    assert!(hub.chain_work().unwrap().to_be_bytes() != [0u8; 32]);
    assert!(hub.tip_header().is_some());
    let gwork = hub.work_through_height(0).unwrap();
    assert_eq!(gwork, hub.tip_header().unwrap().work());
    let b2 = mine(hub.tip_hash().unwrap(), 1_300_000_100, 2);
    assert!(matches!(
        hub.accept_block(b2.clone()).unwrap(),
        AcceptOutcome::Accepted { height: 2 }
    ));
    let tip_w = hub.chain_work().unwrap();
    assert_eq!(tip_w, hub.work_through_height(2).unwrap());
    assert_eq!(hub.work_through_height(0).unwrap(), gwork);
    assert_eq!(tip_w - gwork, b1.header.work() + b2.header.work());
    hub.test_clear_chain_work_prefix();
    assert_eq!(hub.chain_work().unwrap(), tip_w);
    let extra = mine(b2.block_hash(), 1_300_000_200, 3);
    assert_eq!(
        hub.work_with_header(&extra.header),
        tip_w + extra.header.work()
    );
    assert!(hub.mempool().is_none());
    let _ = hub.subscribe_tips();
}

/// A failed rebuild must not leave a prefix the next call will extend.
#[test]
fn chain_work_error_leaves_prefix_empty() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let b1 = mine(hub.tip_hash().unwrap(), 1_300_000_000, 1);
    hub.accept_block(b1).unwrap();
    assert!(hub.chain_work().is_ok());
    hub.test_clear_chain_work_prefix();
    hub.query
        .store()
        .confirmed
        .set(
            &rbitcoin_store::ClassCWrite::for_test(),
            rbitcoin_primitives::Height(1),
            Fk(9_000),
        )
        .unwrap();
    assert!(hub.chain_work().is_err());
    assert_eq!(
        hub.test_chain_work_prefix_len(),
        0,
        "a failed chain-work fill does not keep the heights already summed"
    );
}

/// Shifted `nBits` must not still sum, so the three headers use different targets.
#[test]
fn chain_work_sums_distinct_header_bits() {
    use rbitcoin_query::testutil::FixtureChain;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, hub) = tmp_hub();
    let targets = [0x207f_ffffu32, 0x1e0f_ffff, 0x1d00_ffff];
    let works: Vec<_> = targets.iter().copied().map(header_work_bits).collect();
    assert_ne!(works[0], works[1]);
    assert_ne!(works[1], works[2]);
    let mut prev_fk = Fk::NULL;
    let mut parent = [0u8; 32];
    let mut sum = Work::from_be_bytes([0u8; 32]);
    for (h, &bits) in targets.iter().enumerate() {
        sum = sum + works[h];
        let label = h as u32;
        let mut merkle = [0u8; 32];
        merkle[0..4].copy_from_slice(&label.to_le_bytes());
        let hash = if h == 0 {
            merkle
        } else {
            rbitcoin_store::block_header_hash(1, &parent, &merkle, label + 1, bits, label)
        };
        let rec = HeaderRecord {
            prev_fk,
            version: 1,
            timestamp: label + 1,
            bits,
            nonce: label,
            merkle_root: merkle,
            hash,
            ..HeaderRecord::default()
        };
        let mut txid = [0u8; 32];
        txid[31] = label as u8;
        prev_fk = hub
            .query
            .connect_block(
                Height(label),
                &rec,
                &[TxApply {
                    tx: TxRecord {
                        txid,
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    inputs: vec![InputRecord::coinbase(u32::MAX, vec![label as u8], vec![])],
                    outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
                }],
            )
            .unwrap();
        parent = hash;
    }
    hub.test_clear_chain_work_prefix();
    assert_eq!(hub.chain_work().unwrap(), sum);
}

/// Writes a header with `bits = 0` over confirmed slot `h`, as a corrupted
/// store can hold. It carries all-ones work.
fn plant_zero_target_header(hub: &ChainHub, h: u32) {
    let (parent_fk, parent) = hub.query.header_at_height(Height(h - 1)).unwrap().unwrap();
    let mut bad = rbitcoin_store::HeaderRecord {
        prev_fk: parent_fk,
        bits: 0,
        ..parent.clone()
    };
    bad.hash = rbitcoin_store::block_header_hash(
        bad.version,
        &parent.hash,
        &bad.merkle_root,
        bad.timestamp,
        bad.bits,
        bad.nonce,
    );
    let bad_fk = hub.query.put_header(&bad).unwrap();
    hub.query
        .store()
        .confirmed
        .set(&rbitcoin_store::ClassCWrite::for_test(), Height(h), bad_fk)
        .unwrap();
}

fn three_block_hub() -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut prev = hub.tip_hash().unwrap();
    for h in 1..=3 {
        let b = mine(prev, 1_300_000_000 + 100 * h, h);
        hub.accept_block(b.clone()).unwrap();
        prev = b.block_hash();
    }
    assert!(hub.chain_work().is_ok());
    (dir, hub)
}

/// A confirmed header whose `bits` decode to a zero target carries all-ones
/// work. Both prefix builders saturate there: the append past a warm prefix
/// and the cold fill from `header.body`. A sum on top of that prefix
/// saturates too. A range above it is not the difference of two capped
/// totals: that read is an error, not zero work for the tip side.
#[test]
fn chain_work_prefix_saturates_on_zero_target_bits() {
    let (_dir, hub) = three_block_hub();
    plant_zero_target_header(&hub, 2);
    let saturated = Work::from_be_bytes([0xff; 32]);
    hub.chain_work_prefix.write().unwrap().truncate(2);
    assert_eq!(hub.chain_work().unwrap(), saturated, "append");
    hub.test_clear_chain_work_prefix();
    assert_eq!(hub.chain_work().unwrap(), saturated, "cold fill");
    let child = mine(hub.tip_hash().unwrap(), 1_300_000_400, 4);
    assert_eq!(
        hub.branch_chain_work(&[Arc::new(child)]).unwrap(),
        saturated
    );
    for fork in [0, 1, 2] {
        let err = hub.work_from_fork_to_tip(Some(fork)).unwrap_err();
        assert!(err.is_local_fault(), "fork {fork}: {err}");
    }
    assert_eq!(hub.work_from_fork_to_tip(None).unwrap(), saturated);
}

/// The anti-DoS window adds the tip header's work 144 times. A tip header
/// with a zero target saturates the window instead of overflowing it.
#[test]
fn anti_dos_threshold_with_a_zero_target_tip_header() {
    let (_dir, hub) = three_block_hub();
    plant_zero_target_header(&hub, 3);
    hub.test_clear_chain_work_prefix();
    assert_eq!(hub.tip_header().unwrap().bits.to_consensus(), 0);
    let floor = hub
        .min_chain_work_floor()
        .map_or(Work::from_be_bytes([0u8; 32]), Work::from_be_bytes);
    assert_eq!(hub.anti_dos_work_threshold(), floor);
}

/// Multi-peer concurrent accept of the same tip block: exactly one Accepted,
/// rest AlreadyHave; single tip height; no orphan Class C outside tip body.
#[test]
fn concurrent_same_block_accept_no_orphan_class_c() {
    use std::sync::Arc;
    let (_dir, hub) = tmp_hub();
    let hub = Arc::new(hub);
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_000, 1);
    let n = 8usize;
    let mut handles = Vec::new();
    for _ in 0..n {
        let h = Arc::clone(&hub);
        let b = b1.clone();
        handles.push(std::thread::spawn(move || h.accept_block(b)));
    }
    let mut accepted = 0u32;
    let mut already = 0u32;
    for h in handles {
        match h.join().unwrap().unwrap() {
            AcceptOutcome::Accepted { height: 1 } => accepted += 1,
            AcceptOutcome::AlreadyHave => already += 1,
            other => panic!("unexpected outcome {other:?}"),
        }
    }
    assert_eq!(accepted, 1, "exactly one Accepted");
    assert_eq!(already, (n as u32) - 1);
    assert_eq!(hub.tip_height(), Some(1));
    // Tip body membership: every strong+height tx at tip is in header_txs.
    let tip_fks = hub
        .query
        .block_tx_fks(rbitcoin_primitives::Height(1))
        .unwrap();
    let tip_set: std::collections::HashSet<u64> = tip_fks.iter().filter_map(|f| f.get()).collect();
    for &fk in &tip_fks {
        let id = fk.get().unwrap();
        assert!(
            tip_set.contains(&id),
            "orphan Class C fk={id} at tip height not in header_txs"
        );
        assert!(hub.query.store().is_confirmed_strong(fk).unwrap());
    }
}

/// Load batch N+1 must succeed while N is only loaded (not committed).
/// Regression: hub used store tip+1 only → Ok(None) "empty outcome" thrash.
#[test]
fn wire_prep_ahead_of_store_tip_with_pipeline() {
    use rbitcoin_query::WireLoadPipeline;

    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    hub.query.enter_direct_index_mode().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_200, 1);
    let b2 = mine(b1.block_hash(), 1_300_000_800, 2);
    let h1 = b1.block_hash();
    let h2 = b2.block_hash();

    let batch1 = [(rbitcoin_primitives::Height(1), b1.clone())];
    let mut inflight = rbitcoin_query::InFlight::new();
    let mut next_tx_start = hub.query.tx_body_count().saturating_add(1).max(1);
    let mat1 = {
        let pipe = WireLoadPipeline {
            path_lo: 1,
            parent_hash: None,
            next_tx_start,
            in_flight: &inflight,
            skeleton: None,
            carried_need: Vec::new(),
            carried_header_fks: Vec::new(),
            carried_header_hashes: Vec::new(),
        };
        hub.confirm_wire_load_phase_pipelined(&batch1, Some(&pipe))
            .expect("prep1")
            .expect("prep1 some")
    };
    assert_eq!(mat1.batch.len(), 1);
    assert!(mat1.batch.archive_plan.is_some());
    assert_eq!(
        hub.tip_height(),
        Some(0),
        "tip must not advance on load alone"
    );

    // Update pipeline caches from plan (load-thread note_lookup_ok).
    let plan = mat1.batch.archive_plan.as_ref().unwrap();
    inflight.note_pins(
        plan.planned_fks
            .iter()
            .zip(plan.batch_pin.iter())
            .map(|(fk, pin)| (*fk, pin)),
        None,
    );
    if let Some(last) = plan.planned_fks.last().and_then(|f| f.get()) {
        next_tx_start = last.saturating_add(1).max(1);
    }

    let batch2 = [(rbitcoin_primitives::Height(2), b2.clone())];
    let mat2 = {
        let pipe = WireLoadPipeline {
            path_lo: 2,
            parent_hash: Some(h1.to_byte_array()),
            next_tx_start,
            in_flight: &inflight,
            skeleton: None,
            carried_need: Vec::new(),
            carried_header_fks: Vec::new(),
            carried_header_hashes: Vec::new(),
        };
        hub.confirm_wire_load_phase_pipelined(&batch2, Some(&pipe))
            .expect("prep2 err")
            .expect("prep2 must Some — pipeline path_lo=2 with tip=0")
    };
    assert_eq!(mat2.batch.len(), 1);
    assert!(mat2.batch.archive_plan.is_some());
    let p1_last = plan.planned_fks.last().unwrap().get().unwrap();
    let p2_first = mat2
        .batch
        .archive_plan
        .as_ref()
        .unwrap()
        .planned_fks
        .first()
        .unwrap()
        .get()
        .unwrap();
    assert!(
        p2_first > p1_last,
        "batch2 fks must not collide with batch1 reserved fks ({p2_first} <= {p1_last})"
    );
    assert_eq!(hub.tip_height(), Some(0));
    let _ = (h2,);
}

#[test]
fn archive_then_confirm_run_and_empty_paths() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_000_100, 1);
    let h1 = b1.block_hash();

    // Header then accept (confirm is sole Class A).
    hub.ensure_header(&b1.header).unwrap();
    hub.ensure_header_fk(&b1.header).unwrap();
    assert!(hub.confirm_wire_load_phase(&[]).unwrap().is_none());
    let acc = hub.accept_block(b1.clone()).unwrap();
    assert!(matches!(acc, AcceptOutcome::Accepted { height: 1 }));
    assert!(hub.has_block(&h1));
    assert_eq!(hub.tip_height(), Some(1));
    assert!(matches!(
        hub.accept_block(b1.clone()).unwrap(),
        AcceptOutcome::AlreadyHave
    ));
    assert!(hub
        .confirm_wire_load_phase(&[(Height(1), b1.clone())])
        .unwrap()
        .is_none());

    let orphan = mine(BlockHash::from_byte_array([9u8; 32]), 1_300_000_200, 99);
    assert!(matches!(
        hub.accept_block(orphan).unwrap_err(),
        NetError::UnknownParent
    ));

    assert!(hub.accept_branch(&arcs(&[])).is_err());
    let b2 = mine(h1, 1_300_000_300, 2);
    let b3_bad = mine(BlockHash::from_byte_array([1u8; 32]), 1_300_000_400, 3);
    assert!(hub.accept_branch(&arcs(&[b2.clone(), b3_bad])).is_err());
    assert!(matches!(
        hub.accept_branch(&arcs(std::slice::from_ref(&b2))).unwrap(),
        AcceptOutcome::Accepted { height: 2 }
    ));
}

#[test]
fn accept_unknown_parent_errors() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let orphan = mine(BlockHash::from_byte_array([9u8; 32]), 1_300_000_500, 99);
    assert!(matches!(
        hub.accept_block(orphan).unwrap_err(),
        NetError::UnknownParent
    ));
}

/// A long easy regtest chain asks for min-difficulty bits on every header.
/// The walk result depends only on the parent, so the batch must not repeat
/// it back to the retarget boundary.
#[test]
fn regtest_header_batch_remembers_the_min_diff_walk() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let mut header = hub.tip_header().unwrap();
    let mut prev = header.block_hash();
    let seeded = mine(prev, header.time.saturating_add(1), 1);
    header.version = seeded.header.version;
    header.bits = seeded.header.bits;
    let mut headers = Vec::with_capacity(800);
    for height in 1u32..=800 {
        header.prev_blockhash = prev;
        header.time = header.time.saturating_add(1);
        header.merkle_root = bitcoin::TxMerkleNode::from_byte_array(
            bitcoin::hashes::sha256d::Hash::hash(&height.to_le_bytes()).to_byte_array(),
        );
        rbitcoin_consensus::grind_regtest_pow(&mut header);
        prev = header.block_hash();
        headers.push(header);
    }
    #[cfg(debug_assertions)]
    hub.take_min_diff_walk_steps();
    hub.ensure_headers_batch(&headers).unwrap();
    assert_eq!(hub.best_header_height(), 800);
    #[cfg(debug_assertions)]
    {
        let steps = hub.take_min_diff_walk_steps();
        assert!(
            steps < 2_000,
            "min-diff walk rewalked the easy chain: {steps} steps"
        );
    }
}

/// The remembered walk has to agree with the slow walk when an ancestor
/// left the pow limit. The oracle fills the batch with `min_diff_walk: None`.
#[test]
fn header_batch_min_diff_matches_the_unremembered_walk() {
    let (_dir, mut hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    hub.params.btc.no_pow_retargeting = false;
    hub.params.btc.allow_min_difficulty_blocks = true;
    let spacing = hub.params.btc.pow_target_spacing;
    hub.params.btc.pow_target_timespan = spacing.saturating_mul(20);
    let limit = hub.params.pow_limit.to_compact_lossy();
    let genesis = hub.tip_header().unwrap();
    let mut prev = genesis;
    let mut batch: HashMap<[u8; 32], HeaderSyncNode> = HashMap::new();
    let mut headers = Vec::new();
    for height in 1..=22u32 {
        let parent = headers.last().copied().unwrap_or(genesis);
        let time = if height == 21 {
            parent
                .time
                .saturating_add((spacing as u32).saturating_mul(2) + 1)
        } else if height == 22 {
            parent.time.saturating_add(1)
        } else {
            genesis
                .time
                .saturating_add((spacing as u32 / 2).saturating_mul(height))
        };
        let probe = Header {
            time,
            prev_blockhash: parent.block_hash(),
            ..parent
        };
        let first = hub.period_first_off_tip(&parent, height - 1, &batch);
        let bits = hub
            .expected_bits_off_tip(&probe, &parent, height - 1, first, &batch)
            .unwrap_or_else(|e| panic!("height {height}: {e}"));
        let mut header = probe;
        header.version = mine(prev.block_hash(), time, height).header.version;
        header.bits = bits;
        header.merkle_root = bitcoin::TxMerkleNode::from_byte_array(
            bitcoin::hashes::sha256d::Hash::hash(&height.to_le_bytes()).to_byte_array(),
        );
        rbitcoin_consensus::grind_regtest_pow(&mut header);
        batch.insert(
            header.block_hash().to_byte_array(),
            HeaderSyncNode {
                fk: Fk(0),
                header,
                height: Some(height),
                min_diff_walk: None,
            },
        );
        headers.push(header);
        prev = header;
    }
    assert_ne!(headers[19].bits, limit, "the retarget leaves the pow limit");
    assert_eq!(headers[20].bits, limit, "the time gap is min difficulty");
    assert_eq!(
        headers[21].bits, headers[19].bits,
        "the next header walks back to the harder bits"
    );
    hub.ensure_headers_batch(&headers)
        .unwrap_or_else(|e| panic!("batch disagreed with the walk: {e}"));
    assert_eq!(hub.best_header_height(), 22);
}

#[test]
fn submit_header_child_is_headers_only_tip() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_020_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    let child = mine(b1.block_hash(), 1_300_020_100, 2);
    hub.ensure_header(&child.header).unwrap();
    let tips = hub.chaintips();
    let ho = tips
        .iter()
        .find(|t| t.status == "headers-only")
        .expect("headers-only child");
    assert_eq!(ho.hash, child.block_hash());
    assert_eq!(ho.height, 2);
    assert_eq!(ho.branchlen, 1);
    assert_eq!(hub.best_header_height(), 2);
    assert_eq!(hub.tip_height(), Some(1));
    let shorter = mine(gen, 1_300_020_200, 9);
    hub.ensure_header(&shorter.header).unwrap();
    assert_eq!(
        hub.best_header_height(),
        2,
        "a shorter valid header cannot lower the best header height"
    );
    run_on_tip_accept(|| hub.invalidate_block_inner(child.block_hash())).unwrap();
    assert_eq!(
        hub.best_header_height(),
        1,
        "an invalidated taller header does not count"
    );
    // Cross the old ancestry cap with headers only, not a tall block fixture.
    let mut header = b1.header;
    let mut headers = Vec::new();
    for height in 2u32..=10_003 {
        header.prev_blockhash = if height == 2 {
            b1.block_hash()
        } else {
            header.block_hash()
        };
        header.time = b1.header.time + height;
        header.merkle_root = bitcoin::TxMerkleNode::from_byte_array(
            bitcoin::hashes::sha256d::Hash::hash(&height.to_le_bytes()).to_byte_array(),
        );
        rbitcoin_consensus::grind_regtest_pow(&mut header);
        headers.push(header);
    }
    hub.ensure_headers_batch(&headers).unwrap();
    assert_eq!(hub.best_header_height(), 10_003);
    let interior = headers[4_998].block_hash();
    run_on_tip_accept(|| hub.invalidate_block_inner(interior)).unwrap();
    assert_eq!(
        hub.best_header_height(),
        4_999,
        "keep the valid prefix below height 5,000"
    );
    let higher = headers[6_998].block_hash();
    run_on_tip_accept(|| hub.invalidate_block_inner(higher)).unwrap();
    assert_eq!(
        hub.best_header_height(),
        4_999,
        "a second invalid descendant must not hide the lower failure"
    );
    run_on_tip_accept(|| hub.reconsider_block_inner(interior)).unwrap();
    assert_eq!(hub.best_header_height(), 6_999);
    run_on_tip_accept(|| hub.reconsider_block_inner(higher)).unwrap();
    assert_eq!(hub.best_header_height(), 10_003);
    run_on_tip_accept(|| hub.invalidate_block_inner(b1.block_hash())).unwrap();
    assert_eq!(
        hub.best_header_height(),
        1,
        "only the shorter valid sibling remains"
    );
    run_on_tip_accept(|| hub.reconsider_block_inner(b1.block_hash())).unwrap();
    assert_eq!(hub.best_header_height(), 10_003);
}

/// `prev_of` names the parent of genesis, a best-chain block, a disconnected
/// once-confirmed block, a header-only tip, and a held side body without
/// rebuilding any archived block.
#[test]
fn prev_of_reads_parent_without_archive_rebuild() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_031_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine(b1.block_hash(), 1_300_031_100, 2);
    hub.accept_block(b2.clone()).unwrap();
    let child = mine(b2.block_hash(), 1_300_031_200, 3);
    hub.ensure_header(&child.header).unwrap();
    let side = mine(gen, 1_300_031_300, 1);
    hub.hold_body(Arc::new(side.clone()), false);
    assert!(hub.held_body(&side.block_hash()).is_some());
    hub.query.sample_reset_reconstruct_archived();

    let zero = BlockHash::from_byte_array([0u8; 32]);
    assert_eq!(hub.prev_of(&gen), Some(zero), "genesis");
    assert_eq!(hub.prev_of(&b1.block_hash()), Some(gen), "genesis child");
    assert_eq!(
        hub.prev_of(&b2.block_hash()),
        Some(b1.block_hash()),
        "best chain"
    );
    assert_eq!(
        hub.prev_of(&child.block_hash()),
        Some(b2.block_hash()),
        "header-only tip"
    );
    assert_eq!(hub.prev_of(&side.block_hash()), Some(gen), "held side body");
    assert_eq!(
        hub.prev_of(&BlockHash::from_byte_array([7u8; 32])),
        None,
        "unknown hash"
    );
    assert_eq!(hub.query.sample_reset_reconstruct_archived(), 0);
    run_on_tip_accept(|| hub.invalidate_block_inner(b2.block_hash())).unwrap();
    hub.query.sample_reset_reconstruct_archived();
    assert_eq!(
        hub.prev_of(&b2.block_hash()),
        Some(b1.block_hash()),
        "disconnected once-confirmed block"
    );
    assert_eq!(hub.query.sample_reset_reconstruct_archived(), 0);
}

/// `best_header_height` and `chaintips` walk ancestry through `prev_of`,
/// which read-locks `header_tips` and (via `held_body`) `held_bodies`. std's `RwLock` refuses a new reader while a writer
/// waits, so a walk that holds one of those guards deadlocks against a
/// writer: the writer waits for the held read, and the walk's second read
/// waits for the writer.
#[test]
fn ancestry_walks_never_reread_a_held_chain_lock() {
    use std::sync::mpsc::{self, RecvTimeoutError};
    use std::thread;
    use std::time::{Duration, Instant};

    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_030_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    // A header-only tip (`header_tips`) and a parked side body (`held_bodies`).
    let child = mine(b1.block_hash(), 1_300_030_100, 2);
    hub.ensure_header(&child.header).unwrap();
    let side = mine(gen, 1_300_030_200, 1);
    hub.hold_body(Arc::new(side.clone()), false);
    assert!(hub.held_body(&side.block_hash()).is_some());
    let tip = child.block_hash();

    let hub = ChainHub::into_arc(hub);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (hub, stop) = (hub.clone(), stop.clone());
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                drop(hub.header_tips.write().unwrap());
                drop(hub.held_bodies.write().unwrap());
            }
        })
    };
    let (done_tx, done_rx) = mpsc::channel();
    {
        let hub = hub.clone();
        thread::spawn(move || {
            let until = Instant::now() + Duration::from_secs(2);
            while Instant::now() < until {
                assert_eq!(hub.best_header_height(), 2);
                assert!(hub.chaintips().iter().any(|t| t.hash == tip));
            }
            let _ = done_tx.send(());
        });
    }
    let outcome = done_rx.recv_timeout(Duration::from_secs(20));
    stop.store(true, Ordering::Relaxed);
    match outcome {
        Ok(()) => writer.join().unwrap(),
        Err(RecvTimeoutError::Timeout) => {
            panic!("an ancestry walk deadlocked against a chain-lock writer")
        }
        Err(RecvTimeoutError::Disconnected) => panic!("the walk thread panicked"),
    }
}

#[test]
fn accept_competing_tip_and_block_at_height_paths() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_001_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    assert_eq!(hub.tip_height(), Some(1));
    assert_eq!(
        hub.tip_header().expect("tip header").work(),
        b1.header.work(),
        "equal-height compare uses header work, not a body reconstruct"
    );

    // Competing tip at same height with more work reorgs (or IgnoredWeaker if equal).
    // Mine many nonces for a sibling of b1 with higher work is hard on regtest
    // equal-bits; exercise IgnoredWeaker via accept of a different equal-work sibling.
    let mut sibling = mine(gen, 1_300_001_001, 1);
    if sibling.block_hash() == b1.block_hash() {
        sibling.header.nonce = sibling.header.nonce.wrapping_add(1);
        let target = Target::from_compact(sibling.header.bits);
        for nonce in sibling.header.nonce..u32::MAX {
            sibling.header.nonce = nonce;
            if sibling.header.validate_pow(target).is_ok()
                && sibling.block_hash() != b1.block_hash()
            {
                break;
            }
        }
    }
    let out = hub.accept_block(sibling).unwrap();
    assert!(matches!(
        out,
        AcceptOutcome::IgnoredWeaker | AcceptOutcome::Accepted { .. }
    ));

    let b2 = mine(hub.tip_hash().unwrap(), 1_300_001_100, 2);
    hub.accept_block(b2.clone()).unwrap();
    let got = hub.block_at_height(2).unwrap().unwrap();
    assert_eq!(got.block_hash(), b2.block_hash());
    assert!(hub.block_at_height(9_999).unwrap().is_none());

    let mp_dir = dir.join("mp");
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(&mp_dir, Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(mp).is_ok());
    assert!(hub.mempool().is_some());
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    let b_next = mine(tip, 1_300_001_200, tip_h + 1);
    hub.accept_block(b_next).unwrap();
}

#[test]
fn connect_at_releases_sh_after_tip_event() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let genesis = hub
        .block_at_height(0)
        .unwrap()
        .expect("genesis after ensure");
    rbitcoin_query::pad_empty_from(
        hub.query.as_ref(),
        &hub.params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        2,
        0,
    );
    assert_eq!(hub.query.sh_indexed_through_height(), Some(2));
    let mut tip_rx = hub.subscribe_tips();
    let block = hub
        .assemble_block_to_script(ScriptBuf::from_bytes(vec![0x51]), vec![])
        .expect("assemble");
    match hub.accept_block(block).expect("connect") {
        AcceptOutcome::Accepted { height } => assert_eq!(height, 3),
        other => panic!("expected Accepted, got {other:?}"),
    }
    let ev = tip_rx.try_recv().expect("tip event after accept");
    assert_eq!(ev.height, 3);
    assert_eq!(hub.query.index_released_through_height(), Some(3));
    assert_eq!(
        hub.query.sh_indexed_through_height(),
        Some(2),
        "release must not seed; worker/apply does that"
    );
}

#[test]
fn note_confirmed_tip_sends_the_wire_header() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let block = hub
        .assemble_block_to_script(ScriptBuf::from_bytes(vec![0x51]), vec![])
        .expect("assemble");
    let wire = block.header;
    let hash = block.block_hash();
    match hub.accept_block(block).expect("connect") {
        AcceptOutcome::Accepted { height } => assert_eq!(height, 1),
        other => panic!("expected Accepted, got {other:?}"),
    }
    let stored = hub
        .query
        .wire_header_at_height(Height(1))
        .expect("stored header");
    assert_eq!(stored.nonce, wire.nonce);
    let mut claimed = wire;
    claimed.nonce = wire.nonce.wrapping_add(1);
    let mut tip_rx = hub.subscribe_tips();
    hub.note_confirmed_tip(&[(1, hash)], &[claimed])
        .expect("note");
    let ev = tip_rx.try_recv().expect("tip event");
    assert_eq!(ev.header, claimed);
    assert_eq!(
        hub.query
            .wire_header_at_height(Height(1))
            .expect("store")
            .nonce,
        stored.nonce
    );
    let err = hub
        .note_confirmed_tip(&[(1, hash)], &[])
        .expect_err("header count");
    assert!(
        err.to_string().contains("invariant: wire headers length"),
        "{err}"
    );
}

#[test]
fn exclusive_sh_handoff_mempool_to_pending() {
    use rbitcoin_store::script_hash;

    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let genesis = hub
        .block_at_height(0)
        .unwrap()
        .expect("genesis after ensure");
    let (_tip, _time, cbs) = rbitcoin_query::pad_empty_from(
        hub.query.as_ref(),
        &hub.params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        100,
        1,
    );
    assert_eq!(hub.tip_height(), Some(100));
    let through = hub.query.sh_indexed_through_height();
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let sh = script_hash(spk.as_bytes());
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());

    let spend = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_9999_0000),
            script_pubkey: spk.clone(),
        }],
    };
    let spend_id = spend.compute_txid().to_byte_array();
    mp.admit(&spend).expect("accept spend");
    let in_mp = |mp: &rbitcoin_net::tx_relay::MempoolHub| {
        mp.scripthash_mempool(&sh)
            .iter()
            .any(|r| r.txid == spend_id)
    };
    let in_hist = || {
        hub.query
            .scripthash_history(&sh)
            .unwrap()
            .iter()
            .any(|r| r.txid == spend_id)
    };
    assert!(in_mp(&mp), "pre-connect: tx must be in mempool overlay");
    assert!(!in_hist(), "pre-connect: tx must not be confirmed history");

    let cold0 = hub
        .query
        .confirm_stats()
        .sh_collect_cold
        .load(std::sync::atomic::Ordering::Relaxed);
    let block = hub
        .assemble_block_to_script(spk, vec![spend])
        .expect("assemble");
    match hub.accept_block(block).expect("connect spend block") {
        AcceptOutcome::Accepted { height } => assert_eq!(height, 101),
        other => panic!("expected Accepted, got {other:?}"),
    }
    let cold1 = hub
        .query
        .confirm_stats()
        .sh_collect_cold
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        cold1, cold0,
        "mempool-origin creates must collect from pins, not cold Class A"
    );
    assert_eq!(
        hub.query.sh_indexed_through_height(),
        through,
        "accept must not drain durable SH"
    );
    assert!(
        !in_mp(&mp),
        "post-connect: mempool overlay must not keep the confirmed tx"
    );
    assert!(
        in_hist(),
        "post-connect: pending SH must show the confirmed tx before durable apply"
    );
    let hist_hits = hub
        .query
        .scripthash_history(&sh)
        .unwrap()
        .iter()
        .filter(|r| r.txid == spend_id)
        .count();
    let mp_hits = mp
        .scripthash_mempool(&sh)
        .iter()
        .filter(|r| r.txid == spend_id)
        .count();
    assert_eq!(
        hist_hits + mp_hits,
        1,
        "tx must not vanish or duplicate across overlay and history"
    );

    let h101 = hub.tip_hash().expect("spend block");
    run_on_tip_accept(|| hub.invalidate_block_inner(h101)).expect("reorg spend block");
    assert_eq!(hub.tip_height(), Some(100));
    assert!(
        in_mp(&mp),
        "reorg must restore mempool overlay before dropping RAM SH head"
    );
    assert!(
        !in_hist(),
        "disconnected spend must not remain confirmed history"
    );
}

/// `mempool_reorg.py`. Invalidating the block that confirmed a parent puts
/// the parent back in the pool, and its seq=1 child, now BIP68 non-final
/// behind an unconfirmed parent, leaves with a `reorg` row. Invalidating
/// below coinbase maturity then empties the pool.
#[test]
fn invalidate_evicts_bip68_and_immature_spends() {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, OutPoint, Sequence, TxIn, TxOut, Witness};

    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let hashes = hub
        .confirm_empty_regtest(103)
        .expect("pad to mature coinbase");
    assert_eq!(hashes.len(), 103);
    assert_eq!(hub.tip_height(), Some(103));
    let cb_at = |h: u32| hub.block_at_height(h).unwrap().expect("padded").txdata[0].compute_txid();
    let cb = cb_at(1);

    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp.clone()).is_ok());

    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let spend_tx = |prev: OutPoint, sequence: Sequence, value: u64| Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: prev,
            script_sig: ScriptBuf::new(),
            sequence,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: spk.clone(),
        }],
    };

    let parent = spend_tx(
        OutPoint {
            txid: cb_at(2),
            vout: 0,
        },
        Sequence::ENABLE_RBF_NO_LOCKTIME,
        49_9999_0000,
    );
    let parent_id = parent.compute_txid();
    let block = hub
        .assemble_block_to_script(spk.clone(), vec![parent])
        .expect("assemble");
    let confirmed = block.block_hash();
    match hub.accept_block(block).expect("connect parent block") {
        AcceptOutcome::Accepted { height } => assert_eq!(height, 104),
        other => panic!("expected Accepted, got {other:?}"),
    }
    let seq1 = spend_tx(
        OutPoint {
            txid: parent_id,
            vout: 0,
        },
        Sequence::from_consensus(1),
        49_9998_0000,
    );
    let seq1_id = seq1.compute_txid();
    mp.admit(&seq1).expect("parent one block deep");
    run_on_tip_accept(|| hub.invalidate_block_inner(confirmed)).expect("invalidate parent block");
    assert_eq!(hub.tip_height(), Some(103));
    assert!(mp.contains(&parent_id), "the parent is back in the pool");
    assert!(!mp.contains(&seq1_id), "the seq=1 child stayed");
    let reasons: Vec<_> = mp
        .removed_rows()
        .rows
        .iter()
        .filter(|r| r.txid == seq1_id)
        .map(|r| r.reason)
        .collect();
    assert_eq!(reasons, [rbitcoin_mempool::RemovalReason::Reorg]);

    let spend = spend_tx(
        OutPoint { txid: cb, vout: 0 },
        Sequence::ENABLE_RBF_NO_LOCKTIME,
        49_9999_0000,
    );
    mp.admit(&spend).expect("mature coinbase spend");
    let child = spend_tx(
        OutPoint {
            txid: spend.compute_txid(),
            vout: 0,
        },
        Sequence::ENABLE_RBF_NO_LOCKTIME,
        49_9998_0000,
    );
    mp.admit(&child).expect("child of coinbase spend");
    assert_eq!(mp.live_count(), 3);

    // QueryUtxoProvider must see a coinbase at height 1 (same path evict uses).
    let coin = rbitcoin_net::tx_relay::QueryUtxoProvider::new(hub.query.as_ref())
        .get_coin(&OutPoint { txid: cb, vout: 0 })
        .expect("coinbase still a chain coin");
    assert!(coin.is_coinbase, "shipped get_coin must mark coinbase");
    assert_eq!(coin.create_height, 1);

    let h10 = hub.block_at_height(10).unwrap().expect("height 10");
    run_on_tip_accept(|| hub.invalidate_block_inner(h10.block_hash()))
        .expect("invalidate height 10");
    assert_eq!(hub.tip_height(), Some(9));
    assert_eq!(
        mp.live_count(),
        0,
        "invalidate below maturity must evict the coinbase spends and the child"
    );
}

#[test]
fn work_better_and_sum_work_helpers() {
    let z = Work::from_be_bytes([0u8; 32]);
    let one = {
        let mut b = [0u8; 32];
        b[31] = 1;
        Work::from_be_bytes(b)
    };
    assert!(work_better(one, z));
    assert!(!work_better(z, one));
    assert_eq!(sum_work(std::iter::empty()).unwrap(), z);
    assert_eq!(sum_work([one].into_iter()).unwrap(), one);
}

#[test]
fn confirm_wire_script_split() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_004_000, 1);
    let cb_txid = b1.txdata[0].compute_txid();
    let cb_wtxid = b1.txdata[0].compute_wtxid();
    let loaded = hub.confirm_wire_load_phase(&[(Height(1), b1)]).unwrap();
    assert!(loaded.is_some());
    let batch = loaded.unwrap();
    let script_out = confirm_scripts_phase(batch.batch).unwrap();
    let mp = attach_mp(dir.path(), &hub);
    let write_out = hub.confirm_write(script_out.batch).unwrap();
    assert_eq!(write_out.len(), 1);
    assert!(matches!(
        write_out[0],
        AcceptOutcome::Accepted { height: 1 }
    ));
    assert_eq!(hub.tip_height(), Some(1));
    assert!(
        mp.try_contains_wtxid(&cb_wtxid),
        "IBD confirm_write must fill recent-confirmed wtxid"
    );
    assert!(mp.try_contains(&cb_txid));
}

/// Mine a coinbase-only block with optional extra txs (for invalid mid-branch).
fn mine_with_extra(prev: BlockHash, time: u32, height: u32, extra: Vec<Transaction>) -> Block {
    mine_regtest_paying(prev, time, height, ScriptBuf::from_bytes(vec![0x51]), extra)
}

/// Journey: deep most-work reorg (≥16), weaker ignored, mid-branch invalid
/// restores pre-attempt tip (shipped `accept_branch`).
#[test]
fn most_work_reorg_depth16_and_invalid_mid_branch_restores_tip() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let mut tip = gen;
    let time = 1_400_000_000u32;
    for h in 1..=8u32 {
        let b = mine(tip, time + h * 600, h);
        tip = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    assert_eq!(hub.tip_height(), Some(8));
    let main_tip = hub.tip_hash().unwrap();

    let fork_parent = hub
        .query
        .header_at_height(Height(2))
        .unwrap()
        .unwrap()
        .1
        .hash;
    let fork_prev = BlockHash::from_byte_array(fork_parent);
    let fork_time = hub
        .query
        .header_at_height(Height(2))
        .unwrap()
        .unwrap()
        .1
        .timestamp;

    let mut branch = Vec::new();
    let mut p = fork_prev;
    let mut t = fork_time;
    for (i, h) in (3..=18u32).enumerate() {
        let b = mine(p, t + 601 + i as u32, h);
        p = b.block_hash();
        t = b.header.time;
        branch.push(b);
    }
    assert_eq!(branch.len(), 16);
    let out = hub.accept_branch(&arcs(&branch)).unwrap();
    assert!(
        matches!(out, AcceptOutcome::Accepted { height: 18 }),
        "depth-16 reorg must accept, got {out:?}"
    );
    assert_eq!(hub.tip_height(), Some(18));
    assert_eq!(hub.tip_hash().unwrap(), branch.last().unwrap().block_hash());
    assert_ne!(hub.tip_hash().unwrap(), main_tip);

    let weak = mine(hub.tip_hash().unwrap(), t + 10, 19);
    let _ = weak;
    let weak_side = mine(fork_prev, t + 9000, 3);
    let weak_out = hub.accept_branch(&arcs(&[weak_side])).unwrap();
    assert!(
        matches!(weak_out, AcceptOutcome::IgnoredWeaker),
        "short side from old LCA must be weaker: {weak_out:?}"
    );
    assert_eq!(hub.tip_height(), Some(18));

    let pre_tip = hub.tip_hash().unwrap();
    let pre_h = hub.tip_height().unwrap();
    let fork2 = hub
        .query
        .header_at_height(Height(10))
        .unwrap()
        .unwrap()
        .1
        .hash;
    let fork2_prev = BlockHash::from_byte_array(fork2);
    let fork2_time = hub
        .query
        .header_at_height(Height(10))
        .unwrap()
        .unwrap()
        .1
        .timestamp;

    // Path length 10 (> remaining 8 on main from 11..=18) so work_better.
    let mut bad_branch = Vec::new();
    let mut p = fork2_prev;
    let mut t = fork2_time;
    for (i, h) in (11..=20u32).enumerate() {
        let b = if i == 2 {
            let bad_tx = Transaction {
                version: TxVersion::ONE,
                lock_time: LockTime::ZERO,
                input: vec![TxIn {
                    previous_output: OutPoint {
                        txid: bitcoin::Txid::from_byte_array([0xee; 32]),
                        vout: 0,
                    },
                    script_sig: ScriptBuf::new(),
                    sequence: Sequence::MAX,
                    witness: Witness::new(),
                }],
                output: vec![TxOut {
                    value: Amount::from_sat(1),
                    script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
                }],
            };
            mine_with_extra(p, t + 701 + i as u32, h, vec![bad_tx])
        } else {
            mine(p, t + 701 + i as u32, h)
        };
        p = b.block_hash();
        t = b.header.time;
        bad_branch.push(b);
    }
    assert_eq!(bad_branch.len(), 10);
    let err = hub
        .accept_branch(&arcs(&bad_branch))
        .expect_err("invalid mid-branch must fail connect");
    assert!(
        matches!(err, NetError::Consensus(_) | NetError::ConnectFailed { .. }),
        "expected consensus fail, got {err}"
    );
    // The two-block valid prefix does not out-work the eight-block old
    // branch, so the old tip is restored.
    assert_eq!(
        hub.tip_height(),
        Some(pre_h),
        "tip height must restore after failed reorg"
    );
    assert_eq!(
        hub.tip_hash().unwrap(),
        pre_tip,
        "tip hash must equal pre-attempt tip after mid-branch invalid"
    );
}

/// Tip-follow capacity: 99-block competing branch via shipped `accept_branch`.
#[test]
fn most_work_reorg_depth99_tip_follow_capacity() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let mut tip = gen;
    let time = 1_600_000_000u32;
    for h in 1..=10u32 {
        let b = mine(tip, time + h * 600, h);
        tip = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    assert_eq!(hub.tip_height(), Some(10));
    let fork_parent = hub
        .query
        .header_at_height(Height(1))
        .unwrap()
        .unwrap()
        .1
        .hash;
    let fork_prev = BlockHash::from_byte_array(fork_parent);
    let fork_time = hub
        .query
        .header_at_height(Height(1))
        .unwrap()
        .unwrap()
        .1
        .timestamp;
    let mut branch = Vec::with_capacity(99);
    let mut p = fork_prev;
    let mut t = fork_time;
    for (i, h) in (2..=100u32).enumerate() {
        let b = mine(p, t + 601 + i as u32, h);
        p = b.block_hash();
        t = b.header.time;
        branch.push(b);
    }
    assert_eq!(branch.len(), 99);
    const {
        assert!(rbitcoin_net::peer::MAX_PENDING_BLOCKS_FOR_TEST >= 99);
    }
    let out = hub.accept_branch(&arcs(&branch)).unwrap();
    assert!(
        matches!(out, AcceptOutcome::Accepted { height: 100 }),
        "99-block reorg must accept, got {out:?}"
    );
    assert_eq!(hub.tip_height(), Some(100));
    assert_eq!(hub.tip_hash().unwrap(), branch.last().unwrap().block_hash());
}

#[test]
fn held_bodies_trim_stale_below_unrequested_window() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_040_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    let stale = mine_distinct(gen, 1_300_040_001, 1, &[b1.block_hash()]);
    assert!(matches!(
        hub.accept_received_block(stale.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(hub.held_body(&stale.block_hash()).is_some());

    rbitcoin_query::pad_empty_from(
        hub.query.as_ref(),
        &hub.params,
        b1.block_hash(),
        b1.header.time,
        2,
        288,
        0,
    );
    assert_eq!(hub.tip_height(), Some(288));
    let padded = hub.tip_hash().unwrap();
    let padded_block = hub
        .block_at_height(288)
        .unwrap()
        .expect("padded tip reconstructable");
    let step = rbitcoin_consensus::mine_empty_regtest(
        padded,
        padded_block.header.time.saturating_add(600),
        289,
    );
    hub.accept_block(step).unwrap();
    assert_eq!(hub.tip_height(), Some(289));
    assert!(
        hub.held_body(&stale.block_hash()).is_some(),
        "288 blocks behind the tip is still inside the hold window"
    );
    let edge = mine_distinct(
        gen,
        1_300_040_050,
        1,
        &[b1.block_hash(), stale.block_hash()],
    );
    assert!(matches!(
        hub.accept_received_block(edge.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(
        hub.held_body(&edge.block_hash()).is_some(),
        "a new body exactly 288 behind the tip is held"
    );
    let tip_hash = hub.tip_hash().unwrap();
    let tip_block = hub
        .block_at_height(289)
        .unwrap()
        .expect("height 289 reconstructable");
    let mut near = rbitcoin_consensus::mine_empty_regtest(
        tip_block.header.prev_blockhash,
        tip_block.header.time.saturating_add(1),
        289,
    );
    if near.block_hash() == tip_hash {
        let target = Target::from_compact(near.header.bits);
        for nonce in 0..u32::MAX {
            near.header.nonce = nonce;
            if near.header.validate_pow(target).is_ok() && near.block_hash() != tip_hash {
                break;
            }
        }
    }
    assert!(matches!(
        hub.accept_received_block(near.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(hub.held_body(&near.block_hash()).is_some());

    let next = rbitcoin_consensus::mine_empty_regtest(
        tip_hash,
        tip_block.header.time.saturating_add(600),
        290,
    );
    hub.accept_block(next).unwrap();
    assert_eq!(hub.tip_height(), Some(290));
    assert!(
        hub.held_body(&stale.block_hash()).is_none(),
        "held body 289 heights behind tip must trim"
    );
    assert!(
        hub.held_body(&near.block_hash()).is_some(),
        "sibling at previous tip height must stay held"
    );

    let far = mine_distinct(
        gen,
        1_300_040_002,
        1,
        &[b1.block_hash(), stale.block_hash(), edge.block_hash()],
    );
    assert!(matches!(
        hub.accept_received_block(far.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(
        hub.held_body(&far.block_hash()).is_none(),
        "must not hold IgnoredWeaker already >288 below tip"
    );
}

fn missing_prevout_child(prev: BlockHash, time: u32, height: u32) -> Block {
    let spend = Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: bitcoin::Txid::from_byte_array([0x29; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    mine_regtest_paying(
        prev,
        time,
        height,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![spend],
    )
}

#[test]
fn invalid_held_child_does_not_poison_later_apply() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_050_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    let side = mine_distinct(gen, 1_300_050_001, 1, &[b1.block_hash()]);
    assert!(matches!(
        hub.accept_received_block(side.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(hub.held_body(&side.block_hash()).is_some());

    let bad = missing_prevout_child(side.block_hash(), side.header.time.saturating_add(600), 2);
    let err = hub
        .accept_received_block(bad.clone())
        .expect_err("missing prevout must reject");
    match err {
        NetError::Consensus(s) => {
            assert!(s.contains("bad-txns-inputs-missingorspent"), "got {s}");
        }
        NetError::ConnectFailed { msg, hash, .. } => {
            assert!(msg.contains("bad-txns-inputs-missingorspent"), "got {msg}");
            assert_eq!(hash, bad.block_hash().to_byte_array());
        }
        other => panic!("expected consensus reject, got {other:?}"),
    }
    assert_eq!(hub.tip_hash(), Some(b1.block_hash()));
    assert!(
        hub.held_body(&bad.block_hash()).is_none(),
        "consensus-invalid child must leave held_bodies"
    );
    assert!(
        hub.is_block_invalid(&bad.block_hash()),
        "missingorspent child is BLOCK_FAILED"
    );

    assert!(matches!(
        hub.accept_received_block(side.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker | AcceptOutcome::AlreadyHave
    ));
    assert_eq!(
        hub.tip_hash(),
        Some(b1.block_hash()),
        "retrying the sibling must not fail or reorg onto the invalid child"
    );

    let good = mine(side.block_hash(), side.header.time.saturating_add(601), 2);
    assert!(matches!(
        hub.accept_received_block(good.clone()).unwrap(),
        AcceptOutcome::Accepted { height: 2 }
    ));
    assert_eq!(hub.tip_hash(), Some(good.block_hash()));

    hub.note_invalid_block(good.block_hash());
    let err = hub
        .accept_branch(&arcs(&[side.clone(), good.clone()]))
        .expect_err("invalidated tip must not apply");
    match err {
        NetError::Consensus(s) => {
            assert!(s.contains("invalidat"), "got {s}");
        }
        other => panic!("expected invalidated refuse, got {other:?}"),
    }
}

fn mine_chain(hub: &ChainHub, len: u32, time: u32) -> Vec<Block> {
    let mut prev = hub.tip_hash().unwrap();
    let base = hub.tip_height().unwrap();
    let mut out = Vec::new();
    for h in base + 1..=base + len {
        let b = mine(prev, time + h * 600, h);
        prev = b.block_hash();
        hub.accept_block(b.clone()).unwrap();
        out.push(b);
    }
    out
}

#[test]
fn sibling_claiming_more_work_with_wrong_bits_keeps_the_tip() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 5, 1_300_060_000);
    let tip = main[4].block_hash();
    for h in (2..=5u32).rev() {
        let parent = &main[h as usize - 2];
        let mut bogus = mine(parent.block_hash(), parent.header.time + 1, h);
        bogus.header.bits = CompactTarget::from_consensus(0x1700_ffff);
        let err = hub
            .accept_received_block(bogus)
            .expect_err("a sibling with wrong nBits must be rejected");
        assert!(err.to_string().contains("bits"), "height {h}: {err}");
        assert_eq!(
            hub.tip_hash(),
            Some(tip),
            "a rejected sibling at height {h} must not move the tip"
        );
    }
}

/// Side branch `w2, w3, w4` off `main[0]`, where `w4` has a wrong BIP34
/// height. `w2` and `w4` arrive first; returns `w3`'s outcome.
fn side_branch_with_bad_tip(
    hub: &ChainHub,
    main: &[Block],
) -> (Result<AcceptOutcome, NetError>, [Block; 3]) {
    let x1 = &main[0];
    let w2 = mine_distinct(
        x1.block_hash(),
        x1.header.time + 1,
        2,
        &[main[1].block_hash()],
    );
    let w3 = mine(w2.block_hash(), w2.header.time + 600, 3);
    let w4 = mine(w3.block_hash(), w3.header.time + 600, 9);
    for early in [&w2, &w4] {
        assert!(matches!(
            hub.accept_received_block(early.clone()).unwrap(),
            AcceptOutcome::IgnoredWeaker
        ));
    }
    let out = hub.accept_received_block(w3.clone());
    (out, [w2, w3, w4])
}

#[test]
fn unrecorded_side_walk_stops_past_the_cap() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let genesis = hub.tip_hash().expect("genesis");
    struct RestoreWalkCap(u32);
    impl Drop for RestoreWalkCap {
        fn drop(&mut self) {
            set_unrecorded_walk_cap(self.0);
        }
    }
    let _restore = RestoreWalkCap(set_unrecorded_walk_cap(3));
    let b1 = mine(genesis, 1_300_080_000, 1);
    let b2 = mine(b1.block_hash(), b1.header.time + 600, 2);
    let b3 = mine(b2.block_hash(), b2.header.time + 600, 3);
    let b4 = mine(b3.block_hash(), b3.header.time + 600, 4);
    for block in [&b1, &b2, &b3, &b4] {
        hub.hold_body(Arc::new(block.clone()), false);
    }
    let three = hub
        .assemble_side_branch(b3.block_hash(), &HashSet::new())
        .expect("three unrecorded headers stay under the cap");
    assert_eq!(three.len(), 3);
    assert!(
        hub.assemble_side_branch(b4.block_hash(), &HashSet::new())
            .is_none(),
        "the fourth unrecorded header stops the walk"
    );
}

#[test]
fn failed_branch_tip_keeps_the_heavier_valid_prefix() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 2, 1_300_070_000);
    let (out, [_, w3, w4]) = side_branch_with_bad_tip(&hub, &main);
    assert!(
        matches!(out, Ok(AcceptOutcome::Accepted { height: 3 })),
        "valid w3 out-works x2: {out:?}"
    );
    assert_eq!(hub.tip_hash(), Some(w3.block_hash()));
    assert!(hub.is_block_invalid(&w4.block_hash()));
    assert!(!hub.is_block_invalid(&w3.block_hash()));
}

/// `w2, w3` are held and out-work `x2`; the offered `w4` fails connect.
/// The prefix stays the tip, and the call that delivered `w4` fails. Its
/// coinbase overpays, which only connect sees: a rule `AcceptBlock` checks
/// would refuse `w4` before it is held.
#[test]
fn failed_offered_block_is_rejected_when_its_held_prefix_stays() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 2, 1_300_074_000);
    let x1 = &main[0];
    let w2 = mine_distinct(
        x1.block_hash(),
        x1.header.time + 1,
        2,
        &[main[1].block_hash()],
    );
    let w3 = mine(w2.block_hash(), w2.header.time + 600, 3);
    let mut w4 = mine(w3.block_hash(), w3.header.time + 600, 4);
    w4.txdata[0].output[0].value += bitcoin::Amount::from_sat(1);
    w4.header.merkle_root = w4.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut w4.header);
    hub.hold_body(Arc::new(w2), false);
    hub.hold_body(Arc::new(w3.clone()), false);
    let err = hub
        .accept_received_block(w4.clone())
        .expect_err("w4's coinbase overpays");
    assert_eq!(
        err.failing_block_hash(),
        Some(w4.block_hash().to_byte_array())
    );
    assert_eq!(hub.tip_hash(), Some(w3.block_hash()));
    assert!(hub.is_block_invalid(&w4.block_hash()));
}

/// Core `AcceptBlock` checks a peer's side block against its own parent
/// before the body is kept: a non-final tx on an equal-work sibling, and a
/// wrong BIP34 height on a block whose parent is held.
#[test]
fn side_block_is_checked_against_its_parent_before_it_is_held() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 2, 1_300_075_000);
    let x1 = &main[0];
    let nonfinal = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::from_consensus(1_000_000),
        input: vec![bitcoin::TxIn {
            previous_output: OutPoint {
                txid: bitcoin::Txid::from_byte_array([0x5a; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: bitcoin::Sequence::ZERO,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    let sibling = mine_regtest_paying(
        x1.block_hash(),
        x1.header.time + 7,
        2,
        op_true,
        vec![nonfinal],
    );
    let reason = |b: &Block| {
        let err = hub.accept_received_block(b.clone()).unwrap_err();
        let rule = err.consensus_rules().cloned().expect("a rule reject");
        assert!(hub.is_block_invalid(&b.block_hash()));
        assert!(hub.held_body(&b.block_hash()).is_none());
        rbitcoin_consensus::block_reject_reason(&rule)
    };
    assert_eq!(reason(&sibling), "bad-txns-nonfinal");

    let genesis = x1.header.prev_blockhash;
    let w1 = mine_distinct(genesis, x1.header.time + 1, 1, &[x1.block_hash()]);
    assert_eq!(
        hub.accept_received_block(w1.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    );
    assert!(hub.held_body(&w1.block_hash()).is_some());
    let w2 = mine(w1.block_hash(), w1.header.time + 600, 9);
    assert_eq!(reason(&w2), "bad-cb-height");
    assert_eq!(hub.tip_hash(), Some(main[1].block_hash()));
}

#[test]
fn failed_branch_tip_does_not_reject_the_offered_parent() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 3, 1_300_071_000);
    let (out, [_, w3, w4]) = side_branch_with_bad_tip(&hub, &main);
    assert!(
        matches!(out, Ok(AcceptOutcome::IgnoredWeaker)),
        "w3 only ties x3, and w4's failure is not w3's: {out:?}"
    );
    assert_eq!(hub.tip_hash(), Some(main[2].block_hash()));
    assert!(hub.is_block_invalid(&w4.block_hash()));
    assert!(!hub.is_block_invalid(&w3.block_hash()));
}

/// Two held branches score the same work from their own fork points.
/// The later one forks higher, so it has more total chain work.
#[test]
fn held_branch_with_more_total_work_beats_an_earlier_local_tie() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 3, 1_300_072_000);
    let [x1, x2, x3] = [&main[0], &main[1], &main[2]];
    let y2 = mine_distinct(x1.block_hash(), x1.header.time + 1, 2, &[x2.block_hash()]);
    let y3 = mine(y2.block_hash(), y2.header.time + 600, 3);
    let z3 = mine_distinct(x2.block_hash(), x2.header.time + 1, 3, &[x3.block_hash()]);
    let z4 = mine(z3.block_hash(), z3.header.time + 600, 4);
    for b in [&y2, &y3, &z3] {
        assert!(matches!(
            hub.accept_received_block(b.clone()).unwrap(),
            AcceptOutcome::IgnoredWeaker
        ));
    }
    let out = hub.accept_received_block(z4.clone()).unwrap();
    assert!(
        matches!(out, AcceptOutcome::Accepted { height: 4 }),
        "z4 has the most total work: {out:?}"
    );
    assert_eq!(hub.tip_hash(), Some(z4.block_hash()));
}

/// `p2` completes two held branches. The heavier one fails at `m3`; the
/// lighter `n3` is still heavier than the tip and must win.
#[test]
fn failed_heavier_held_branch_does_not_hide_a_valid_one() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let main = mine_chain(&hub, 2, 1_300_073_000);
    let x1 = &main[0];
    let p2 = mine_distinct(
        x1.block_hash(),
        x1.header.time + 1,
        2,
        &[main[1].block_hash()],
    );
    let m3 = mine(p2.block_hash(), p2.header.time + 600, 9);
    let m4 = mine(m3.block_hash(), m3.header.time + 600, 4);
    let n3 = mine_distinct(p2.block_hash(), p2.header.time + 601, 3, &[m3.block_hash()]);
    for b in [&m3, &m4, &n3] {
        assert!(matches!(
            hub.accept_received_block(b.clone()).unwrap(),
            AcceptOutcome::IgnoredWeaker
        ));
    }
    let out = hub.accept_received_block(p2.clone()).unwrap();
    assert!(
        matches!(out, AcceptOutcome::Accepted { height: 3 }),
        "n3 is the most-work valid tip: {out:?}"
    );
    assert_eq!(hub.tip_hash(), Some(n3.block_hash()));
    assert!(hub.is_block_invalid(&m3.block_hash()));
}

fn find_store_file(root: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    for e in std::fs::read_dir(root).ok()?.flatten() {
        let p = e.path();
        if p.is_dir() {
            if let Some(hit) = find_store_file(&p, name) {
                return Some(hit);
            }
        } else if p.file_name().is_some_and(|n| n == name) {
            return Some(p);
        }
    }
    None
}

fn spend_block(prev: BlockHash, time: u32, height: u32, outpoint: OutPoint) -> Block {
    let spend = Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: outpoint,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    mine_regtest_paying(
        prev,
        time,
        height,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![spend],
    )
}

/// Hub at `t2` on `b1` with `txout.body` cut to zero bytes: any later
/// read of a confirmed out is a local IO fault, not a block verdict.
fn hub_with_truncated_body() -> (rbitcoin_query::testutil::TempDir, ChainHub, Block, Block) {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_080_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    let t2 = mine(b1.block_hash(), b1.header.time + 600, 2);
    hub.accept_block(t2.clone()).unwrap();
    let body = find_store_file(dir.path(), "txout.body").expect("txout.body");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&body)
        .unwrap()
        .set_len(0)
        .unwrap();
    (dir, hub, b1, t2)
}

fn coinbase_out(b: &Block) -> OutPoint {
    OutPoint {
        txid: b.txdata[0].compute_txid(),
        vout: 0,
    }
}

/// Core treats a local read fault as fatal, never `BLOCK_FAILED_VALID`.
/// The spend is also immature, so a missed fault would cache the hash.
#[test]
fn store_fault_on_tip_connect_does_not_cache_block_invalid() {
    let (_dir, hub, b1, t2) = hub_with_truncated_body();

    let b3 = spend_block(t2.block_hash(), t2.header.time + 600, 3, coinbase_out(&b1));
    let err = hub
        .accept_received_block(b3.clone())
        .expect_err("parent body read past EOF must fail");
    assert!(matches!(err, NetError::Store(_)), "tip extend: {err:?}");
    assert!(
        !hub.is_block_invalid(&b3.block_hash()),
        "a store fault on tip extend is not a block verdict"
    );
    assert_eq!(hub.tip_hash(), Some(t2.block_hash()));

    let s2 = mine_distinct(b1.block_hash(), t2.header.time + 1, 2, &[t2.block_hash()]);
    assert!(matches!(
        hub.accept_received_block(s2.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    let s3 = spend_block(s2.block_hash(), s2.header.time + 600, 3, coinbase_out(&b1));
    let err = hub
        .accept_received_block(s3.clone())
        .expect_err("reorg must hit the same read fault");
    assert!(matches!(err, NetError::Store(_)), "reorg: {err:?}");
    assert!(
        !hub.is_block_invalid(&s3.block_hash()),
        "a store fault during reorg is not a block verdict"
    );
    assert_eq!(hub.tip_hash(), Some(t2.block_hash()));
}

/// Equal-height accept parks before the branch attempt. A store fault must
/// drop a hold this call just created. A hold that was already there stays.
/// An equal-work loser stays parked.
#[test]
fn equal_height_store_fault_drops_only_a_fresh_hold() {
    let (dir, hub, b1, t2) = hub_with_truncated_body();
    let rival = spend_block(b1.block_hash(), t2.header.time + 1, 2, coinbase_out(&b1));
    let hash = rival.block_hash();
    *hub.precious.write().unwrap() = Some(hash);
    let err = hub
        .accept_received_block(rival.clone())
        .expect_err("truncated txout on the equal-height reorg");
    assert!(matches!(err, NetError::Store(_)), "{err:?}");
    assert!(
        hub.held_body(&hash).is_none(),
        "a fresh equal-height hold must not survive a store fault"
    );
    assert!(!hub.is_block_invalid(&hash));

    hub.hold_body(Arc::new(rival.clone()), false);
    let err = hub
        .accept_received_block(rival)
        .expect_err("the same fault with a hold that was already there");
    assert!(matches!(err, NetError::Store(_)), "{err:?}");
    assert!(
        hub.held_body(&hash).is_some(),
        "a hold from an earlier call stays across the store fault"
    );
    let _ = std::fs::remove_dir_all(dir);

    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let genesis = hub.tip_hash().unwrap();
    let tip = mine(genesis, 1_300_080_000, 1);
    hub.accept_block(tip.clone()).unwrap();
    let loser = mine_distinct(genesis, tip.header.time + 1, 1, &[tip.block_hash()]);
    let loser_hash = loser.block_hash();
    let out = hub.accept_received_block(loser).unwrap();
    assert!(
        matches!(out, AcceptOutcome::IgnoredWeaker),
        "equal work without precious stays a loser: {out:?}"
    );
    assert!(
        hub.held_body(&loser_hash).is_some(),
        "an equal-work loser stays parked"
    );
}

#[test]
fn store_fault_applying_held_child_does_not_cache_block_invalid() {
    let (_dir, hub, b1, t2) = hub_with_truncated_body();

    let b3 = mine(t2.block_hash(), t2.header.time + 600, 3);
    let c4 = spend_block(b3.block_hash(), b3.header.time + 600, 4, coinbase_out(&b1));
    assert!(matches!(
        hub.accept_received_block(c4.clone()).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(hub.held_body(&c4.block_hash()).is_some());

    let err = hub
        .accept_received_block(b3.clone())
        .expect_err("held child connect must hit the read fault");
    assert!(matches!(err, NetError::Store(_)), "held apply: {err:?}");
    assert_eq!(hub.tip_hash(), Some(b3.block_hash()));
    assert!(
        !hub.is_block_invalid(&c4.block_hash()),
        "a store fault applying a held child is not a block verdict"
    );
}

/// A tip-connect store fault must not stick the hash in `asked_blocks`.
/// The session stays up and the block is not cached invalid.
#[test]
fn store_fault_on_block_releases_the_body_ask() {
    let (_dir, hub, b1, t2) = hub_with_truncated_body();
    let b3 = spend_block(t2.block_hash(), t2.header.time + 600, 3, coinbase_out(&b1));
    let hash = b3.block_hash();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("on_block runtime");
    rt.block_on(async {
        let (tx, _rx) = peer_out_channel();
        let mut follow = rbitcoin_net::peer::PeerFollowState::new();
        assert!(follow.requested_blocks.claim(&hub, hash));
        rbitcoin_net::peer::on_block(&hub, &tx, &mut follow, None, &b3)
            .await
            .expect("store fault keeps the session");
        assert!(
            hub.claim_block_ask(&hash).is_some(),
            "on_block store fault must release the body ask"
        );
    });
    assert!(
        !hub.is_block_invalid(&hash),
        "store fault is not a block verdict"
    );
    assert_eq!(hub.tip_hash(), Some(t2.block_hash()));

    let mut drain_follow = rbitcoin_net::peer::PeerFollowState::new();
    drain_follow
        .pending_blocks
        .insert(hash, b3, hub.claim_block_ask(&hash));
    assert!(
        hub.already_have_or_asked_block(&hash),
        "parked with its ask"
    );
    rt.block_on(async {
        rbitcoin_net::peer::drain_pending_once(&hub, &mut drain_follow, None)
            .await
            .expect("drain keeps the session");
    });
    assert!(
        hub.claim_block_ask(&hash).is_some(),
        "drain_pending store fault must release the body ask"
    );
}

/// A body we already have must return while another accept still owns the
/// lane. The session reads the next frame only after `on_block` returns, so
/// a resent tip that waits here holds the ping that follows it.
#[test]
fn resent_block_returns_while_the_tip_accept_lane_is_busy() {
    // A live session accepts through `shared_arc`. Without it, `on_block`
    // blocks the caller thread and a timeout on that same thread never fires.
    let (_dir, hub) = tmp_hub();
    let hub = hub.into_arc();
    hub.ensure_genesis().unwrap();
    hub.mine(1, ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let tip = hub.block_at_height(1).unwrap().expect("generated tip");
    assert!(hub.already_have(tip.block_hash()));

    let (started_tx, started_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let holder = std::thread::spawn(move || {
        rbitcoin_net::tip_accept::run_on_tip_accept(move || {
            started_tx.send(()).expect("lane started");
            let _ = release_rx.recv();
        });
    });
    started_rx
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("tip-accept job did not start");

    let hub_for_block = Arc::clone(&hub);
    let block = tip.clone();
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    let handler = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("on_block runtime");
        let result = rt.block_on(async {
            let (tx, _rx) = peer_out_channel();
            let mut follow = rbitcoin_net::peer::PeerFollowState::new();
            rbitcoin_net::peer::on_block(&hub_for_block, &tx, &mut follow, None, &block).await
        });
        let _ = done_tx.send(result);
    });
    let in_time = done_rx.recv_timeout(std::time::Duration::from_secs(2));
    let _ = release_tx.send(());
    handler.join().expect("on_block thread");
    holder.join().expect("lane job");
    let result = in_time.expect("a block we already have waited on the tip-accept lane");
    assert!(
        result.is_ok(),
        "resent tip is not a session error: {result:?}"
    );
}

/// Coinbase outputs with distinct values and scripts. Sum is the subsidy.
fn mine_split(prev: BlockHash, time: u32, height: u32, scripts: &[u8]) -> Block {
    let subsidy = rbitcoin_consensus::block_subsidy(height, &ChainParams::regtest()) as u64;
    let mut outputs = Vec::with_capacity(scripts.len());
    let mut used = 0u64;
    for (i, script) in scripts.iter().enumerate() {
        let value = if i + 1 == scripts.len() {
            subsidy - used
        } else {
            10_000 * (i as u64 + 1)
        };
        used += value;
        outputs.push(TxOut {
            value: Amount::from_sat(value),
            script_pubkey: ScriptBuf::from_bytes(vec![*script]),
        });
    }
    let mut tx =
        rbitcoin_consensus::regtest_coinbase(height, Amount::from_sat(0), ScriptBuf::new());
    tx.output = outputs;
    let header = Header {
        version: Version::from_consensus(4),
        prev_blockhash: prev,
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0u8; 32]),
        time,
        bits: CompactTarget::from_consensus(rbitcoin_consensus::REGTEST_POW_BITS),
        nonce: 0,
    };
    let mut block = Block {
        header,
        txdata: vec![tx],
    };
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    block
}

fn connected_outputs(hub: &ChainHub, txid: &bitcoin::Txid) -> Vec<(u64, Vec<u8>)> {
    let Some(fk) = hub.query.tx_fk_by_txid_tip(txid.as_byte_array()).unwrap() else {
        return Vec::new();
    };
    let meta = hub.query.get_tx(fk).unwrap();
    (0..meta.output_count)
        .map(|vout| {
            let out = hub.query.tx_output_at_fk(fk, vout).unwrap();
            (out.value, out.script)
        })
        .collect()
}

fn expect_outputs(block: &Block, got: &[(u64, Vec<u8>)]) {
    let want: Vec<(u64, Vec<u8>)> = block.txdata[0]
        .output
        .iter()
        .map(|o| (o.value.to_sat(), o.script_pubkey.to_bytes()))
        .collect();
    assert_eq!(got, want, "gettxout value/script");
}

/// A short body write during tip connect is a store fault. It must not mark
/// the block or the next valid block invalid, and a later connect must not
/// make `gettxout` return another output. A real consensus failure still
/// persists.
#[test]
fn short_pwrite_on_tip_connect_does_not_swap_gettxout() {
    let (dir, mut hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let base = mine(gen, t0 + 1, 1);
    let base_txid = base.txdata[0].compute_txid();
    hub.accept_received_block(base.clone()).unwrap();
    let base_outs = connected_outputs(&hub, &base_txid);

    let failed = mine_split(base.block_hash(), t0 + 2, 2, &[0x51, 0x52, 0x53, 0x54]);
    let failed_hash = failed.block_hash();
    let failed_txid = failed.txdata[0].compute_txid();
    let err = {
        // Tip connect runs on another thread. Disarm on drop so a panic
        // cannot leave later tests in this process short-writing.
        struct Disarm<'a>(&'a ChainHub);
        impl Drop for Disarm<'_> {
            fn drop(&mut self) {
                self.0.query.store().txs.disarm_short_body_pwrite();
            }
        }
        hub.query.store().txs.arm_short_body_pwrite("txout");
        let _disarm = Disarm(&hub);
        hub.accept_received_block(failed.clone())
    };
    let err = err.expect_err("short txout.body write");
    assert!(matches!(err, NetError::Store(_)), "tip extend: {err:?}");
    assert!(
        !hub.is_block_invalid(&failed_hash),
        "store fault is not a verdict"
    );
    assert_eq!(hub.tip_hash(), Some(base.block_hash()));
    assert_eq!(connected_outputs(&hub, &base_txid), base_outs);
    assert!(
        connected_outputs(&hub, &failed_txid).is_empty(),
        "the failed block is not served as another output"
    );
    let marks = dir.path().join("block.invalid");
    let file_has = |hash: &BlockHash| {
        std::fs::read(&marks)
            .unwrap_or_default()
            .windows(32)
            .any(|w| w == hash.as_byte_array())
    };
    assert!(
        !file_has(&failed_hash),
        "block.invalid gained the store fault"
    );

    drop(hub);
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    assert!(!hub.is_block_invalid(&failed_hash));
    assert!(!file_has(&failed_hash));
    assert_eq!(connected_outputs(&hub, &base_txid), base_outs);

    hub.accept_received_block(failed.clone()).unwrap();
    expect_outputs(&failed, &connected_outputs(&hub, &failed_txid));
    let next = mine_split(failed_hash, t0 + 3, 3, &[0x61, 0x62, 0x63, 0x64]);
    let next_hash = next.block_hash();
    let next_txid = next.txdata[0].compute_txid();
    hub.accept_received_block(next.clone()).unwrap();
    expect_outputs(&next, &connected_outputs(&hub, &next_txid));
    expect_outputs(&failed, &connected_outputs(&hub, &failed_txid));
    assert!(!hub.is_block_invalid(&failed_hash));
    assert!(!hub.is_block_invalid(&next_hash));
    assert!(!file_has(&failed_hash));
    assert!(!file_has(&next_hash));

    drop(hub);
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    hub = ChainHub::new(q, ChainParams::regtest(), Milestone::NONE);
    expect_outputs(&failed, &connected_outputs(&hub, &failed_txid));
    expect_outputs(&next, &connected_outputs(&hub, &next_txid));
    assert!(!file_has(&failed_hash));
    assert!(!file_has(&next_hash));

    let mut bad = mine(next_hash, t0 + 4, 4);
    let cb = &mut bad.txdata[0].output[0].value;
    *cb = Amount::from_sat(cb.to_sat() + 1);
    bad.header.merkle_root = bad.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut bad.header);
    let bad_hash = bad.block_hash();
    let err = hub.accept_received_block(bad).expect_err("excess coinbase");
    assert!(
        matches!(err, NetError::Rules(_) | NetError::Consensus(_)),
        "consensus reject: {err:?}"
    );
    assert!(hub.is_block_invalid(&bad_hash));
    assert!(
        file_has(&bad_hash),
        "a consensus connect failure is persisted"
    );
    assert!(!file_has(&failed_hash));
    assert!(!file_has(&next_hash));
}

/// A reconstructed compact block takes the same tip-connect read fault.
/// The hub ask must come back so a later getdata can claim the hash.
#[test]
fn store_fault_on_cmpct_releases_the_body_ask() {
    use bitcoin::bip152::HeaderAndShortIds;

    let (_dir, hub, b1, t2) = hub_with_truncated_body();
    let b3 = spend_block(t2.block_hash(), t2.header.time + 600, 3, coinbase_out(&b1));
    let hash = b3.block_hash();
    let hsi = HeaderAndShortIds::from_block(&b3, 1, 2, &[0]).expect("compact header");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("cmpct runtime");
    rt.block_on(async {
        let (tx, _rx) = peer_out_channel();
        let mut follow = rbitcoin_net::peer::PeerFollowState::new();
        assert!(follow.requested_blocks.claim(&hub, hash));
        rbitcoin_net::peer::on_cmpct_got_block(&hub, &tx, &mut follow, None, &hsi, hash, b3, None)
            .await
            .expect("compact store fault keeps the session");
        assert!(
            hub.claim_block_ask(&hash).is_some(),
            "compact store fault must release the body ask"
        );
    });
    assert!(
        !hub.is_block_invalid(&hash),
        "store fault is not a block verdict"
    );
    assert_eq!(hub.tip_hash(), Some(t2.block_hash()));
}

#[allow(clippy::cognitive_complexity)] // one hub: tip rejects, 64-byte body, in-block duplicates
#[test]
fn hostile_peer_session() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let tip = hub.tip_hash().unwrap();

    let mut zero = mine(tip, 1_300_000_100, 1);
    zero.header.prev_blockhash = BlockHash::from_byte_array([0u8; 32]);
    let err = hub.accept_received_block(zero).expect_err("zero prev");
    assert!(
        err.to_string().contains("non-genesis prev is zero"),
        "{err}"
    );
    assert_eq!(hub.tip_hash(), Some(tip));
    assert_eq!(hub.held_body_count(), 0);

    let honest = mine(tip, 1_300_070_000, 1);
    let mut padded = honest.clone();
    let mut wit = Witness::new();
    wit.push(vec![0u8; 4_000_000]);
    padded.txdata[0].input[0].witness = wit;
    assert_eq!(padded.block_hash(), honest.block_hash());
    let _err = hub
        .accept_received_block(padded)
        .expect_err("witness padding past the weight limit must reject");
    assert!(
        !hub.is_block_invalid(&honest.block_hash()),
        "witness padding must not cache the block hash"
    );
    let mut short_cb = honest.clone();
    short_cb.txdata[0].input[0].script_sig = ScriptBuf::from_bytes(vec![0x51]);
    assert_eq!(short_cb.block_hash(), honest.block_hash());
    let err = hub
        .accept_received_block(short_cb)
        .expect_err("a coinbase the header does not commit to must reject");
    assert!(matches!(&err, NetError::Mutated(_)), "{err:?}");
    assert!(
        !hub.is_block_invalid(&honest.block_hash()),
        "a swapped coinbase scriptSig must not cache the block hash"
    );
    assert!(matches!(
        hub.accept_received_block(honest.clone()).unwrap(),
        AcceptOutcome::Accepted { height: 1 }
    ));

    let inner =
        rbitcoin_net::chain::sixty_four_byte_body(honest.block_hash(), honest.header.time + 1);
    let err = hub
        .accept_received_block(inner.clone())
        .expect_err("a body with no coinbase must reject");
    assert!(matches!(err, NetError::Mutated(_)), "got {err:?}");
    assert!(
        !hub.is_block_invalid(&inner.block_hash()),
        "a 64-byte tx without a coinbase may be an inner merkle node: \
         the header's real body must stay acceptable"
    );
    hub.settle_rejected_ask(
        hub.claim_block_ask(&inner.block_hash()),
        inner.block_hash(),
        &err,
    );
    assert!(
        !hub.already_have_or_asked_block(&inner.block_hash()),
        "a mutated reject releases the ask so the real body can be fetched"
    );
    assert_eq!(hub.tip_hash(), Some(honest.block_hash()));

    // The header commits to these txs, so the hash itself is invalid
    // (Core bad-cb-multiple; a repeat that leaves the tree unmutated is
    // bad-txns-inputs-missingorspent at connect).
    let spend = |n: u8| Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: bitcoin::Txid::from_byte_array([n; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let t2 = honest.header.time + 600;
    for (extra, want) in [
        (vec![coinbase(3)], "bad-cb-multiple"),
        (
            vec![spend(1), spend(2), spend(1)],
            "bad-txns-inputs-missingorspent",
        ),
    ] {
        let bad = mine_with_extra(honest.block_hash(), t2, 2, extra);
        let err = hub.accept_received_block(bad.clone()).expect_err(want);
        let reason = err
            .consensus_rules()
            .map(rbitcoin_consensus::block_reject_reason);
        assert!(
            reason.as_deref().is_some_and(|s| s.contains(want)),
            "{want}: {err:?}"
        );
        assert!(hub.is_block_invalid(&bad.block_hash()), "{want} cached");
        hub.settle_rejected_ask(
            hub.claim_block_ask(&bad.block_hash()),
            bad.block_hash(),
            &err,
        );
        assert!(
            hub.already_have_or_asked_block(&bad.block_hash()),
            "{want}: an invalid body stays asked so it is not fetched again"
        );
    }

    let now = honest.header.time;
    hub.clock.set_mock(i64::from(now));
    let far = now + 2 * 3600 + 1;
    let future = mine(honest.block_hash(), far, 2);
    let err = hub
        .accept_received_block(future.clone())
        .expect_err("header more than two hours ahead of mock");
    let msg = err
        .consensus_rules()
        .map(rbitcoin_consensus::block_reject_reason)
        .unwrap_or_else(|| panic!("expected a rule failure, got {err:?}"));
    assert!(msg.contains("time-too-new"), "got {msg}");
    assert!(
        !hub.is_block_invalid(&future.block_hash()),
        "time-too-new must not cache BLOCK_FAILED"
    );
    hub.settle_rejected_ask(
        hub.claim_block_ask(&future.block_hash()),
        future.block_hash(),
        &err,
    );
    assert!(
        !hub.already_have_or_asked_block(&future.block_hash()),
        "time-too-new releases the ask so a later getdata can retry"
    );
    assert_eq!(hub.tip_hash(), Some(honest.block_hash()));

    // The median of genesis and `honest` is `honest`'s own stamp, so a child
    // at exactly that time fails the `<=` check and can never become valid.
    let old = mine(honest.block_hash(), honest.header.time, 2);
    let err = hub
        .accept_received_block(old.clone())
        .expect_err("header at the parent median time past");
    let msg = err
        .consensus_rules()
        .map(rbitcoin_consensus::block_reject_reason)
        .unwrap_or_else(|| panic!("expected a rule failure, got {err:?}"));
    assert!(msg.contains("time-too-old"), "got {msg}");
    assert!(
        hub.is_block_invalid(&old.block_hash()),
        "time-too-old caches BLOCK_FAILED"
    );
    assert_eq!(hub.tip_hash(), Some(honest.block_hash()));
}

/// A cached create height is not spendable once the fence drops that fk.
/// The maturity short-circuit must not run on a height the best chain no
/// longer has: a disconnect between the parent memo and this check is
/// `bad-txns-inputs-missingorspent`.
#[test]
fn coinbase_spend_rejects_cached_height_after_disconnect() {
    let (_dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true, vec![]).unwrap();
    let fk = hub.query.block_tx_fks(Height(1)).unwrap()[0];
    let created_h = hub.query.store().tx_height_get(fk).unwrap().unwrap();
    assert_eq!(created_h, 1);
    run_on_tip_accept(|| hub.invalidate_block_inner(hub.tip_hash().unwrap())).unwrap();
    assert_eq!(
        hub.query.store().tx_height_get(fk).unwrap(),
        None,
        "invalidate drops the create off the fence"
    );
    let err = coinbase_spend_is_immature(
        hub.query.as_ref(),
        fk,
        created_h,
        created_h.saturating_add(100),
        100,
    )
    .expect_err("a disconnected create is not a mature input");
    assert_eq!(err, "bad-txns-inputs-missingorspent");
}

/// One regtest node at height 101 checking block proposals, the Core
/// `TestBlockValidity` path behind `getblocktemplate` proposal mode.
/// Regtest coinbase maturity is 100, so a mature spend needs a 101-block
/// chain and no smaller N reaches one; that one boot is what runs this
/// test past the two-second budget, and it serves every beat. The
/// tip-child, coinbase-amount, immature-coinbase, and mature-spend beats
/// do not observe each other; they ride this hub rather than a shared
/// fixture because they only read the 101-block tip the mutating beats
/// then build on (the parent mined at 102, its child confirmed at 103,
/// that block invalidated), so a second setup would add store copies and
/// test names without a new observation.
/// A tip child passes; a block on any other
/// parent is `inconclusive-not-best-prevblk`. Core prices the coinbase
/// in ConnectBlock, after CheckBlock: a coinbase over subsidy + fees is
/// `bad-cb-amount` once the structure checks pass, and a structure
/// reject on the same block still wins. An immature coinbase is not a
/// fee source: spending this block's coinbase, or one still inside the
/// maturity window, is `bad-txns-premature-spend-of-coinbase` before
/// fees are summed, even when that spend would cover an overpaying
/// coinbase. `Ok` carries the block fees, so a template provider can
/// price the coinbase at exactly subsidy + fees. A fan-out parent is
/// decoded once per check, not once per child
/// (`TxTable::sample_reset_body_decodes`); output `i` carries a distinct
/// value so the fee total also pins vout indexing. Spentness is probed
/// per input: with vout 0 confirmed spent, a proposal whose first sight
/// of the parent is the unspent vout 1 still rejects a fresh spend of
/// vout 0 (a fresh tx, so Core's answer is the same reject and not
/// `bad-txns-BIP30`).
/// Parents resolve on the connected chain only: after the block that
/// confirmed `child(0)` is invalidated, a spend of its output is
/// `bad-txns-inputs-missingorspent` and the stale row is not decoded.
#[test]
fn check_block_proposal_prices_fees_and_rejects_on_one_chain() {
    let (_dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.confirm_empty_regtest(101).unwrap();

    let block = hub
        .assemble_block_to_script(op_true.clone(), vec![])
        .unwrap();
    assert_eq!(
        hub.check_block_proposal(&block),
        Ok(0),
        "no fees in a coinbase-only block"
    );
    let mut off_tip = block.clone();
    off_tip.header.prev_blockhash = BlockHash::from_byte_array([0xab; 32]);
    assert_eq!(
        hub.check_block_proposal(&off_tip).unwrap_err(),
        "inconclusive-not-best-prevblk"
    );

    let mut fat_cb = block;
    let cb = &mut fat_cb.txdata[0].output[0].value;
    *cb = Amount::from_sat(cb.to_sat() + 1);
    let root_for_fat_cb = fat_cb.compute_merkle_root().unwrap();
    assert_eq!(
        hub.check_block_proposal(&fat_cb).unwrap_err(),
        "bad-txnmrklroot",
        "structure checks run before the coinbase is priced"
    );
    fat_cb.header.merkle_root = root_for_fat_cb;
    assert_eq!(
        hub.check_block_proposal(&fat_cb).unwrap_err(),
        "bad-cb-amount"
    );

    let cb_txid = fat_cb.txdata[0].compute_txid();
    fat_cb.txdata.push(spend_out(cb_txid, 0));
    assert_eq!(
        hub.check_block_proposal(&fat_cb).unwrap_err(),
        "bad-txnmrklroot",
        "structure checks run before the immature spend"
    );
    fat_cb.header.merkle_root = fat_cb.compute_merkle_root().unwrap();
    assert_eq!(
        hub.check_block_proposal(&fat_cb).unwrap_err(),
        "bad-txns-premature-spend-of-coinbase",
        "a same-block coinbase spend must not inflate fees"
    );
    let tip_cb = hub
        .query
        .reconstruct_block_at_height(Height(101))
        .unwrap()
        .txdata[0]
        .clone();
    let tip_cb_value = tip_cb.output[0].value.to_sat();
    let immature = spend_out(tip_cb.compute_txid(), tip_cb_value - 1_000);
    let block = hub
        .assemble_block_to_script(op_true.clone(), vec![immature])
        .unwrap();
    assert_eq!(
        hub.check_block_proposal(&block).unwrap_err(),
        "bad-txns-premature-spend-of-coinbase"
    );
    let over = spend_out(tip_cb.compute_txid(), tip_cb_value + 1);
    let block = hub
        .assemble_block_to_script(op_true.clone(), vec![over])
        .unwrap();
    assert_eq!(
        hub.check_block_proposal(&block).unwrap_err(),
        "bad-txns-premature-spend-of-coinbase",
        "maturity is reported before bad-txns-in-belowout"
    );

    let spend = mature_spend_tx(&hub, 1);
    let mut block = hub
        .assemble_block_to_script(op_true.clone(), vec![spend])
        .unwrap();
    assert_eq!(hub.check_block_proposal(&block), Ok(10_000));
    let subsidy = rbitcoin_consensus::block_subsidy(102, &hub.params) as u64;
    block.txdata[0].output[0].value = Amount::from_sat(subsidy + 10_000);
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    assert_eq!(hub.check_block_proposal(&block), Ok(10_000));

    let payout = 98_000_000u64;
    let parent_value = |vout: u32| payout + 1_000 * u64::from(vout + 1);
    let mut parent = mature_spend_tx(&hub, 1);
    parent.output = (0..50)
        .map(|vout| TxOut {
            value: Amount::from_sat(parent_value(vout)),
            script_pubkey: op_true.clone(),
        })
        .collect();
    let parent_txid = parent.compute_txid();
    hub.mine(1, op_true.clone(), vec![parent]).unwrap();
    let child_paying = |vout: u32, value: u64| Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent_txid,
                vout,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: op_true.clone(),
        }],
    };
    let child = |vout: u32| child_paying(vout, payout);
    let block = hub
        .assemble_block_to_script(op_true.clone(), (0..50).map(child).collect())
        .unwrap();
    let fees: u64 = (0..50).map(|vout| parent_value(vout) - payout).sum();
    let store = hub.query.store();
    let _ = store.txs.sample_reset_body_decodes();
    assert_eq!(hub.check_block_proposal(&block), Ok(fees));
    assert_eq!(
        store.txs.sample_reset_body_decodes(),
        1,
        "one packed body decode per distinct parent; the spentness probes and the fk resolve decode nothing"
    );

    hub.mine(1, op_true.clone(), vec![child(0)]).unwrap();
    let respend = child_paying(0, payout - 1_000);
    let block = hub
        .assemble_block_to_script(op_true.clone(), vec![child(1), respend])
        .unwrap();
    let _ = store.txs.sample_reset_body_decodes();
    assert_eq!(
        hub.check_block_proposal(&block).unwrap_err(),
        "bad-txns-inputs-missingorspent",
        "spentness is probed per input; the parent seen first through unspent vout 1 does not vouch for vout 0"
    );
    assert_eq!(store.txs.sample_reset_body_decodes(), 1);

    let stale = hub.tip_hash().unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(stale)).unwrap();
    assert_eq!(hub.tip_height(), Some(102));
    let grandchild = spend_out(child(0).compute_txid(), payout - 1_000);
    let block = hub
        .assemble_block_to_script(op_true, vec![grandchild])
        .unwrap();
    let _ = store.txs.sample_reset_body_decodes();
    assert_eq!(
        hub.check_block_proposal(&block).unwrap_err(),
        "bad-txns-inputs-missingorspent",
        "an output that exists only in a reorged-out block is not spendable"
    );
    assert_eq!(
        store.txs.sample_reset_body_decodes(),
        0,
        "a row with no fence height is not decoded"
    );
}

fn trust_log_text() -> String {
    rbitcoin_log::take_logs()
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn spend_coinbase(txid: bitcoin::Txid, sats: u64, spk: ScriptBuf) -> Transaction {
    Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: OutPoint { txid, vout: 0 },
            script_sig: ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(sats),
            script_pubkey: spk,
        }],
    }
}

/// A side block whose parent header read is cancelled is not `BLOCK_FAILED`.
#[test]
fn cancelled_header_read_on_a_side_block_is_not_cached_invalid() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, 1_300_050_000, 1);
    hub.accept_block(b1.clone()).unwrap();
    let side = mine_distinct(gen, 1_300_050_001, 1, &[b1.block_hash()]);
    hub.query.fail_next_header_read_cancelled();
    let err = hub
        .accept_received_block(side.clone())
        .expect_err("a cancelled header read is not an accept");
    assert!(
        err.is_local_fault(),
        "cancel must stay a store/engine result, got {err}"
    );
    assert!(
        !hub.is_block_invalid(&side.block_hash()),
        "a cancelled header read must not be BLOCK_FAILED, err={err}"
    );
}

#[test]
fn store_fault_during_header_check_is_not_a_failed_block() {
    let hash = [0x11; 32];
    let store = connect_failed_for_header(hash, NetError::Store("budget full: SQ".into()));
    assert!(
        matches!(store, NetError::Store(_)),
        "a store fault must not name a block, got {store}"
    );
    let bad = connect_failed_for_header(hash, NetError::Consensus("bad-diffbits".into()));
    match bad {
        NetError::ConnectFailed { hash: h, msg, .. } => {
            assert_eq!(h, hash);
            assert!(msg.contains("bad-diffbits"), "{msg}");
        }
        other => panic!("consensus header failure must name the block, got {other}"),
    }
}

/// A proposal reads its medians from confirmed headers, as connect does.
/// With blocks 600 s apart, a coin's time is the median of the block
/// before the one that created it: 118 intervals pass and 119 do not,
/// and 118 would fail on the creating block's own median. A median the
/// store cannot read is that store error. The tip median does not fall
/// back to the tip's own time, and a coin median is not
/// `bad-txns-nonfinal`.
#[test]
fn check_block_proposal_reads_medians_from_confirmed_headers() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let mut tip = hub.tip_hash().unwrap();
    for h in 1..=112u32 {
        let b = mine(tip, t0 + 600 * h, h);
        tip = b.block_hash();
        hub.accept_block(b).unwrap();
    }
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    let time_locked = |intervals: u16| {
        let mut tx = mature_spend_tx(&hub, 12);
        tx.input[0].sequence = Sequence::from_512_second_intervals(intervals);
        hub.assemble_block_to_script(op_true.clone(), vec![tx])
            .unwrap()
    };
    let met = time_locked(118);
    assert_eq!(hub.check_block_proposal(&met), Ok(10_000));
    assert_eq!(
        hub.check_block_proposal(&time_locked(119)).unwrap_err(),
        "bad-txns-nonfinal"
    );
    let empty = hub
        .assemble_block_to_script(op_true.clone(), vec![])
        .unwrap();

    let missing = "missing confirmed header";
    let confirmed = &hub.query.store().confirmed;
    confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(11), 0)
        .unwrap();
    let err = hub.check_block_proposal(&met).unwrap_err();
    assert!(err.contains(missing), "coin median: {err}");
    assert_eq!(hub.check_block_proposal(&empty), Ok(0));
    confirmed
        .set_raw_for_test(&rbitcoin_store::ClassCWrite::for_test(), Height(110), 0)
        .unwrap();
    hub.query.store().rebuild_height_fence().unwrap();
    let err = hub.check_block_proposal(&empty).unwrap_err();
    assert!(err.contains(missing), "tip median: {err}");
}

/// Witness sigops are not in the structure walk. Eight P2WSH inputs of
/// 10_000 `OP_CHECKSIG` each are the 80_000 limit; nine are over it.
#[test]
fn check_block_proposal_rejects_witness_sigops_over_the_limit() {
    let (_dir, hub) = tmp_hub();
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.confirm_empty_regtest(101).unwrap();
    let ws = ScriptBuf::from_bytes(vec![0xac; 10_000]);
    let p2wsh = ScriptBuf::new_p2wsh(&ws.wscript_hash());
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .compute_txid();
    let spend_fan = |hub: &ChainHub, coinbase: bitcoin::Txid, n: u32| {
        let per = (50_0000_0000u64 - 1_000) / u64::from(n);
        let fan = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: coinbase,
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            }],
            output: (0..n)
                .map(|_| TxOut {
                    value: Amount::from_sat(per),
                    script_pubkey: p2wsh.clone(),
                })
                .collect(),
        };
        let fan_id = fan.compute_txid();
        let spend = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: (0..n)
                .map(|vout| TxIn {
                    previous_output: OutPoint { txid: fan_id, vout },
                    script_sig: ScriptBuf::new(),
                    sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                    witness: Witness::from_slice(&[ws.as_bytes()]),
                })
                .collect(),
            output: vec![TxOut {
                value: Amount::from_sat(per * u64::from(n) - 1_000),
                script_pubkey: op_true.clone(),
            }],
        };
        hub.assemble_block_to_script(op_true.clone(), vec![fan, spend])
            .unwrap()
    };
    let at_limit = spend_fan(&hub, cb, 8);
    match hub.check_block_proposal(&at_limit) {
        Ok(_) => {}
        Err(e) => assert_ne!(
            e, "bad-blk-sigops",
            "80_000 witness sigops is the limit, not over it"
        ),
    }
    let cb2 = hub
        .query
        .reconstruct_block_at_height(Height(2))
        .unwrap()
        .txdata[0]
        .compute_txid();
    let over = spend_fan(&hub, cb2, 9);
    assert_eq!(
        hub.check_block_proposal(&over).unwrap_err(),
        "bad-blk-sigops"
    );
}

/// Core `HaveInputs` drops a leading `OP_RETURN` and a script longer than
/// 10_000 bytes before fee math. A 10_000-byte non-`OP_RETURN` script is
/// still a coin. Creating the output and not spending it connects.
#[test]
fn proposal_spend_of_an_unspendable_output_is_missing() {
    fn spendable_10k() -> Vec<u8> {
        let mut script = Vec::with_capacity(10_000);
        let chunk = [0x11u8; 520];
        for _ in 0..19 {
            script.push(0x4d);
            script.extend_from_slice(&520u16.to_le_bytes());
            script.extend_from_slice(&chunk);
        }
        script.push(0x4c);
        script.push(61);
        script.extend_from_slice(&[0x11u8; 61]);
        script
    }
    fn one_sat(txid: bitcoin::Txid, vout: u32, script: Vec<u8>) -> Transaction {
        Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint { txid, vout },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(1),
                script_pubkey: ScriptBuf::from_bytes(script),
            }],
        }
    }

    let (_dir, hub) = tmp_hub();
    let hub = Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.confirm_empty_regtest(101).unwrap();
    let mut op_return = one_sat(
        mature_spend_tx(&hub, 1).input[0].previous_output.txid,
        0,
        vec![0x6a],
    );
    // The coinbase pays 50 BTC. One sat in the output leaves the rest unclaimed.
    op_return.input = mature_spend_tx(&hub, 1).input;
    let mut oversize_script = spendable_10k();
    oversize_script.push(0x00);
    let mut oversize = one_sat(
        mature_spend_tx(&hub, 2).input[0].previous_output.txid,
        0,
        oversize_script,
    );
    oversize.input = mature_spend_tx(&hub, 2).input;
    let mut coin = one_sat(
        mature_spend_tx(&hub, 3).input[0].previous_output.txid,
        0,
        spendable_10k(),
    );
    coin.input = mature_spend_tx(&hub, 3).input;
    hub.mine(1, op_true.clone(), vec![op_return.clone()])
        .expect("an unspent OP_RETURN output still connects");
    hub.mine(1, op_true.clone(), vec![oversize.clone()])
        .unwrap();
    hub.mine(1, op_true.clone(), vec![coin.clone()]).unwrap();

    let missing = |tx: Transaction| {
        let block = hub
            .assemble_block_to_script(op_true.clone(), vec![tx])
            .unwrap();
        assert_eq!(
            hub.check_block_proposal(&block).unwrap_err(),
            "bad-txns-inputs-missingorspent"
        );
    };
    missing(one_sat(op_return.compute_txid(), 0, vec![0x51]));
    missing(one_sat(oversize.compute_txid(), 0, vec![0x51]));
    let block = hub
        .assemble_block_to_script(
            op_true.clone(),
            vec![one_sat(coin.compute_txid(), 0, vec![0x51])],
        )
        .unwrap();
    assert_eq!(hub.check_block_proposal(&block), Ok(0));

    let parent = one_sat(
        mature_spend_tx(&hub, 4).input[0].previous_output.txid,
        0,
        vec![0x6a],
    );
    let child = one_sat(parent.compute_txid(), 0, vec![0x51]);
    let block = hub
        .assemble_block_to_script(op_true.clone(), vec![parent, child])
        .unwrap();
    assert_eq!(
        hub.check_block_proposal(&block).unwrap_err(),
        "bad-txns-inputs-missingorspent"
    );
}

fn spend_out(txid: bitcoin::Txid, value: u64) -> Transaction {
    Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint { txid, vout: 0 },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

#[test]
fn reconsider_skips_a_branch_that_fails() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let mut a = Vec::new();
    let mut prev = gen;
    for h in 1..=4u32 {
        let b = mine(prev, t0 + h, h);
        prev = b.block_hash();
        a.push(prev);
        hub.accept_block(b).unwrap();
    }
    let mut bad = mine(a[0], t0 + 20, 2);
    let cb = &mut bad.txdata[0].output[0].value;
    *cb = Amount::from_sat(cb.to_sat() + 1);
    bad.header.merkle_root = bad.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut bad.header);
    let bad_hash = bad.block_hash();
    let b3 = mine(bad_hash, t0 + 21, 3);
    let b4 = mine(b3.block_hash(), t0 + 22, 4);
    for b in [bad, b3, b4] {
        let _ = hub.accept_received_block(b);
    }
    assert_eq!(hub.tip_hash(), Some(a[3]));
    run_on_tip_accept(|| hub.invalidate_block_inner(a[1])).unwrap();
    assert_eq!(hub.tip_hash(), Some(a[0]));
    run_on_tip_accept(|| hub.reconsider_block_inner(a[1])).unwrap();
    assert_eq!(hub.tip_hash(), Some(a[3]));
    assert!(hub.is_block_invalid(&bad_hash));

    // A held child of a4 whose time is below the median fails its header
    // check. That is not a mark, and a4 under it still connects.
    run_on_tip_accept(|| hub.invalidate_block_inner(a[3])).unwrap();
    assert_eq!(hub.tip_hash(), Some(a[2]));
    let late = mine(a[3], t0, 5);
    let _ = hub.accept_received_block(late);
    run_on_tip_accept(|| hub.reconsider_block_inner(a[3])).unwrap();
    assert_eq!(hub.tip_hash(), Some(a[3]));

    // A tip child that failed connect keeps its archived body. It was
    // never connected, so reconsider does not make it a valid fork.
    let mut bad5 = mine(a[3], t0 + 30, 5);
    let cb = &mut bad5.txdata[0].output[0].value;
    *cb = Amount::from_sat(cb.to_sat() + 1);
    bad5.header.merkle_root = bad5.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut bad5.header);
    let bad5_hash = bad5.block_hash();
    assert!(hub.accept_received_block(bad5).is_err());
    let marks = dir.path().join("block.invalid");
    let kept = |marks: &std::path::Path| {
        std::fs::read(marks)
            .unwrap()
            .windows(32)
            .any(|w| w == bad5_hash.as_byte_array())
    };
    assert!(kept(&marks), "a connect failure is kept across restart");
    let a5 = mine_distinct(a[3], t0 + 31, 5, &[bad5_hash]);
    let a6 = mine(a5.block_hash(), t0 + 32, 6);
    hub.accept_block(a5).unwrap();
    hub.accept_block(a6).unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(bad5_hash)).unwrap();
    run_on_tip_accept(|| hub.reconsider_block_inner(bad5_hash)).unwrap();
    assert!(!kept(&marks), "reconsiderblock forgets the kept failure");
    let tip_block = hub
        .block_at_height(hub.tip_height().unwrap())
        .unwrap()
        .unwrap();
    let tip_hash = tip_block.block_hash();
    run_on_tip_accept(|| hub.invalidate_block_inner(tip_hash)).unwrap();
    assert!(hub.accept_received_block(tip_block).is_err());
    assert!(
        !std::fs::read(&marks)
            .unwrap()
            .windows(32)
            .any(|w| w == tip_hash.as_byte_array()),
        "a block refused as already invalidated is not a connect failure"
    );
    run_on_tip_accept(|| hub.reconsider_block_inner(tip_hash)).unwrap();
    assert!(
        !hub.fork_tips.read().unwrap().iter().any(|h| h == bad5_hash),
        "a block that never connected is not kept as a fork tip"
    );

    // Last, because it truncates the store: a fault reading chain work
    // while ranking is an error. Its invalidate path is gone, so the
    // restored tip is still kept as a fork tip to return to.
    let tip = hub.tip_hash().unwrap();
    let tip_body = hub
        .block_at_height(hub.tip_height().unwrap())
        .unwrap()
        .unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(tip)).unwrap();
    hub.hold_body(Arc::new(tip_body), false);
    hub.chain_work_prefix.write().unwrap().clear();
    let header_body = dir.path().join("header.body");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&header_body)
        .unwrap()
        .set_len(16)
        .unwrap();
    let err = run_on_tip_accept(|| hub.reconsider_block_inner(tip)).unwrap_err();
    assert!(err.is_local_fault(), "{err}");
    assert!(hub.fork_tips.read().unwrap().iter().any(|h| h == tip));
}

/// Core `ActivateBestChainStep` after `invalidateblock`: a fork block that
/// fails connect is marked invalid with its descendants, the next fork is
/// tried, and the call succeeds (#1258).
#[test]
fn invalidate_skips_a_fork_that_fails() {
    fn bad_coinbase(prev: BlockHash, time: u32, height: u32) -> Block {
        let mut b = mine(prev, time, height);
        let cb = &mut b.txdata[0].output[0].value;
        *cb = Amount::from_sat(cb.to_sat() + 1);
        b.header.merkle_root = b.compute_merkle_root().unwrap();
        rbitcoin_consensus::grind_regtest_pow(&mut b.header);
        b
    }
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let mut a = vec![hub.tip_hash().unwrap()];
    for h in 1..=3u32 {
        let b = mine(a[a.len() - 1], t0 + h, h);
        a.push(b.block_hash());
        hub.accept_block(b).unwrap();
    }
    // From a1: bad2 <- c3, the most work once a2 is invalid, and v2.
    let bad2 = bad_coinbase(a[1], t0 + 10, 2);
    let bad2_hash = bad2.block_hash();
    let c3 = mine(bad2_hash, t0 + 11, 3);
    let c3_hash = c3.block_hash();
    let v2 = mine_distinct(a[1], t0 + 12, 2, &[a[2], bad2_hash]);
    let v2_hash = v2.block_hash();
    for b in [bad2, c3, v2] {
        let _ = hub.accept_received_block(b);
    }
    assert_eq!(hub.tip_hash(), Some(a[3]));
    let status = |h: BlockHash| {
        hub.chaintips()
            .into_iter()
            .find(|t| t.hash == h)
            .map(|t| t.status)
    };

    run_on_tip_accept(|| hub.invalidate_block_inner(a[2])).unwrap();
    assert_eq!(hub.tip_hash(), Some(v2_hash));
    assert!(hub.is_block_invalid(&bad2_hash));
    assert_eq!(status(c3_hash), Some("invalid"));
    assert_eq!(status(bad2_hash), None, "c3 builds on it");
    assert_eq!(status(a[3]), Some("invalid"));

    // From v2: w3 <- w4 <- w5 active, and p3 <- p4 <- bad5 held at equal
    // work. With w4 invalid, p3 and p4 connect and outweigh w3, so they
    // stay the tip when bad5 fails.
    let mut w = vec![v2_hash];
    for h in 3..=5u32 {
        let b = mine(w[w.len() - 1], t0 + 20 + h, h);
        w.push(b.block_hash());
        hub.accept_block(b).unwrap();
    }
    let p3 = mine_distinct(v2_hash, t0 + 30, 3, &[w[1]]);
    let p4 = mine(p3.block_hash(), t0 + 31, 4);
    let p4_hash = p4.block_hash();
    let bad5 = bad_coinbase(p4_hash, t0 + 32, 5);
    let bad5_hash = bad5.block_hash();
    for b in [p3, p4, bad5] {
        let _ = hub.accept_received_block(b);
    }
    assert_eq!(hub.tip_hash(), Some(w[3]));

    run_on_tip_accept(|| hub.invalidate_block_inner(w[2])).unwrap();
    assert_eq!(hub.tip_hash(), Some(p4_hash));
    assert!(hub.is_block_invalid(&bad5_hash));
    assert_eq!(status(bad5_hash), Some("invalid"));

    // q5 <- q6 loses to r5 <- r6 <- r7 and stays a fork tip. Core lists q6
    // `invalid` once q5 is, and q5 not at all.
    let q5 = mine(p4_hash, t0 + 40, 5);
    let q5_hash = q5.block_hash();
    hub.accept_block(q5).unwrap();
    let q6 = mine(q5_hash, t0 + 41, 6);
    let q6_hash = q6.block_hash();
    hub.accept_block(q6).unwrap();
    let mut r = vec![p4_hash];
    for (i, h) in (5..=7u32).enumerate() {
        let b = if i == 0 {
            mine_distinct(p4_hash, t0 + 50, h, &[q5_hash, bad5_hash])
        } else {
            mine(r[r.len() - 1], t0 + 50 + h, h)
        };
        r.push(b.block_hash());
        let _ = hub.accept_received_block(b);
    }
    assert_eq!(hub.tip_hash(), Some(r[3]));
    assert_eq!(status(q6_hash), Some("valid-fork"));
    run_on_tip_accept(|| hub.invalidate_block_inner(q5_hash)).unwrap();
    assert_eq!(hub.tip_hash(), Some(r[3]));
    assert_eq!(status(q6_hash), Some("invalid"));
    assert_eq!(status(q5_hash), None, "q6 builds on it");

    // `reconsiderblock` clears the mark before it prunes the kept failure.
    hub.invalidated.set.write().unwrap().remove(&bad5_hash);
    assert_ne!(status(bad5_hash), Some("invalid"));
}

/// A block that extends the tip, claims difficulty 1, and has no matching
/// proof of work must not connect and must not add that claimed work.
#[test]
fn review_trust_no_pow_block_credits_claimed_work() {
    fn forged_block(hub: &Arc<ChainHub>) -> bitcoin::Block {
        let op_true = ScriptBuf::from_bytes(vec![0x51]);
        hub.mine(1, op_true.clone(), vec![]).unwrap();
        let mut forged = hub.assemble_block_to_script(op_true, vec![]).unwrap();
        forged.header.bits = bitcoin::CompactTarget::from_consensus(0x1d00_ffff);
        forged.header.merkle_root = forged.compute_merkle_root().unwrap();
        while forged.header.validate_pow(forged.header.target()).is_ok() {
            forged.header.nonce = forged.header.nonce.wrapping_add(1);
        }
        forged
    }
    let (_d_off, off_hub) = tiny_regtest_hub_labeled("review-pow-off");
    let off_hub = Arc::new(off_hub);
    let r_off = off_hub.accept_received_block(forged_block(&off_hub));
    assert!(r_off.is_err(), "flag off rejects: {r_off:?}");

    let (_d_on, hub) = tiny_regtest_hub_labeled("review-pow-on");
    let hub = Arc::new(hub);
    let forged = forged_block(&hub);
    let hash = forged.block_hash();
    let before = hub.chain_work().unwrap();
    hub.query.set_trust_peer(true);
    let r = hub.accept_received_block(forged);
    let after = hub.chain_work().unwrap();
    assert!(r.is_err(), "no-PoW block applied: {r:?}");
    assert_eq!(
        after, before,
        "claimed work moved\nbefore {before:?}\nafter {after:?}"
    );
    assert!(
        hub.header_of(&hash).is_none(),
        "high-hash header was stored"
    );
    // `capture_logs` is thread-local. Tip-accept emits the not-applied line
    // on its own thread; the same-thread header and confirm tests pin that text.
    assert!(r.as_ref().err().is_some_and(|e| !e.is_mutated()));
}

/// Local `submitblock` of a heavier side chain stays strict while the mode is
/// on. An equal-work sibling is parked, then a child makes that branch win.
/// The parked body's own bit is what connect reads. The process bit does not.
#[test]
fn review_trust_local_side_subsidy_is_not_applied() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-local-side");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true, vec![]).unwrap();
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    let tip_block = hub.block_at_height(tip_h).unwrap().unwrap();
    let sibling = mine_distinct(
        tip_block.header.prev_blockhash,
        tip_block.header.time,
        tip_h,
        &[tip],
    );
    let sibling_hash = sibling.block_hash();
    hub.query.set_trust_peer(true);
    let parked = hub.accept_received_block(sibling).unwrap();
    assert_eq!(parked, AcceptOutcome::IgnoredWeaker);
    assert_eq!(hub.tip_hash(), Some(tip));
    assert!(hub.held_body(&sibling_hash).is_some());
    let mut child = mine(
        sibling_hash,
        tip_block.header.time.saturating_add(1),
        tip_h + 1,
    );
    let bumped = child.txdata[0].output[0].value.to_sat() + 1;
    child.txdata[0].output[0].value = Amount::from_sat(bumped);
    child.header.merkle_root = child.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut child.header);
    assert!(child.header.validate_pow(child.header.target()).is_ok());
    let r = hub.accept_received_block(child);
    assert!(r.is_err(), "local side-chain subsidy applied: {r:?}");
    assert_eq!(
        hub.tip_hash(),
        Some(tip),
        "tip moved onto the local side chain"
    );
    assert_eq!(hub.tip_height(), Some(tip_h));
}

/// The mode is on. A side chain the trusted session held still applies an
/// excess coinbase. The process flag alone does not.
#[test]
fn review_trust_session_side_subsidy_is_applied() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-session-side");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true, vec![]).unwrap();
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    let tip_block = hub.block_at_height(tip_h).unwrap().unwrap();
    let sibling = mine_distinct(
        tip_block.header.prev_blockhash,
        tip_block.header.time,
        tip_h,
        &[tip],
    );
    let sibling_hash = sibling.block_hash();
    hub.query.set_trust_peer(true);
    let parked =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(sibling, true))
            .unwrap();
    assert_eq!(parked, AcceptOutcome::IgnoredWeaker);
    assert_eq!(hub.tip_hash(), Some(tip));
    let mut child = mine(
        sibling_hash,
        tip_block.header.time.saturating_add(1),
        tip_h + 1,
    );
    let bumped = child.txdata[0].output[0].value.to_sat() + 1;
    child.txdata[0].output[0].value = Amount::from_sat(bumped);
    child.header.merkle_root = child.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut child.header);
    let r =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(child, true));
    assert!(
        matches!(r, Ok(AcceptOutcome::Accepted { .. })),
        "session side-chain subsidy was not applied: {r:?}"
    );
    assert_eq!(hub.tip_height(), Some(tip_h + 1));
    assert_ne!(hub.tip_hash(), Some(tip));
}

/// A tip that connected under the session bit must come back if a later local
/// branch fails. Restore does not read the process flag.
#[test]
fn review_trust_restore_keeps_a_waived_tip() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-restore-waive");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true.clone(), vec![]).unwrap();
    let parent_h = hub.tip_height().unwrap();
    let parent = hub.tip_hash().unwrap();
    let mut bad = hub.assemble_block_to_script(op_true, vec![]).unwrap();
    let bumped = bad.txdata[0].output[0].value.to_sat() + 1;
    bad.txdata[0].output[0].value = Amount::from_sat(bumped);
    bad.header.merkle_root = bad.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut bad.header);
    let bad_hash = bad.block_hash();
    hub.query.set_trust_peer(true);
    let applied =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(bad, true))
            .unwrap();
    assert_eq!(
        applied,
        AcceptOutcome::Accepted {
            height: parent_h + 1
        }
    );
    let bad_time = hub.tip_header().unwrap().time;
    let sibling = mine_distinct(parent, bad_time, parent_h + 1, &[bad_hash]);
    let sibling_hash = sibling.block_hash();
    assert_eq!(
        hub.accept_received_block(sibling).unwrap(),
        AcceptOutcome::IgnoredWeaker
    );
    let mut child = mine(sibling_hash, bad_time.saturating_add(1), parent_h + 2);
    let bumped = child.txdata[0].output[0].value.to_sat() + 1;
    child.txdata[0].output[0].value = Amount::from_sat(bumped);
    child.header.merkle_root = child.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut child.header);
    let r = hub.accept_received_block(child);
    assert!(r.is_err(), "local child of a waived tip applied: {r:?}");
    let msg = r.unwrap_err().to_string();
    assert!(
        !msg.contains("tip restore failed"),
        "waived tip tore on restore: {msg}"
    );
    assert_eq!(hub.tip_hash(), Some(bad_hash));
    assert_eq!(hub.tip_height(), Some(parent_h + 1));
}

/// `accept_received_block` is local submit and generate. The process bit does
/// not waive an excess coinbase.
#[test]
fn review_trust_local_excess_subsidy_is_not_applied() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-local-subsidy");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true.clone(), vec![]).unwrap();
    let mut block = hub.assemble_block_to_script(op_true, vec![]).unwrap();
    let bumped = block.txdata[0].output[0].value.to_sat() + 1;
    block.txdata[0].output[0].value = Amount::from_sat(bumped);
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    for _ in 0..10_000 {
        if block.header.validate_pow(block.header.target()).is_ok() {
            break;
        }
        block.header.nonce = block.header.nonce.wrapping_add(1);
    }
    assert!(block.header.validate_pow(block.header.target()).is_ok());
    let before = hub.tip_height();
    hub.query.set_trust_peer(true);
    let r = hub.accept_received_block(block);
    assert!(r.is_err(), "local excess subsidy applied: {r:?}");
    assert_eq!(hub.tip_height(), before);
}

fn excess_on(prev: BlockHash, time: u32, height: u32) -> Block {
    let mut block = mine(prev, time, height);
    let bumped = block.txdata[0].output[0].value.to_sat() + 1;
    block.txdata[0].output[0].value = Amount::from_sat(bumped);
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    block
}

/// Proof of work is never warn-and-apply. A local high-hash reject sticks
/// while the mode is on.
#[test]
fn review_trust_high_hash_reject_sticks() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-reject-stick");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true.clone(), vec![]).unwrap();
    hub.query.set_trust_peer(true);
    let mut forged = hub.assemble_block_to_script(op_true, vec![]).unwrap();
    forged.header.bits = CompactTarget::from_consensus(0x1d00_ffff);
    forged.header.merkle_root = forged.compute_merkle_root().unwrap();
    while forged.header.validate_pow(forged.header.target()).is_ok() {
        forged.header.nonce = forged.header.nonce.wrapping_add(1);
    }
    let forged_hash = forged.block_hash();
    let work = hub.chain_work().unwrap();
    let pow = hub.accept_received_block(forged);
    assert!(pow.is_err(), "no-PoW block applied: {pow:?}");
    assert_eq!(hub.chain_work().unwrap(), work);
    assert!(
        hub.is_block_invalid(&forged_hash),
        "high-hash reject did not stick"
    );
}

/// A strict hold is upgraded when the trusted session delivers the same body.
/// Until then a local child cannot connect the excess subsidy.
#[test]
fn review_trust_session_upgrades_held_waive() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-hold-upgrade");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(2, op_true, vec![]).unwrap();
    let tip = hub.tip_hash().unwrap();
    let tip_h = hub.tip_height().unwrap();
    let genesis = hub.block_at_height(0).unwrap().unwrap();
    let excess = excess_on(
        genesis.block_hash(),
        genesis.header.time.saturating_add(1),
        1,
    );
    let excess_hash = excess.block_hash();
    hub.query.set_trust_peer(true);
    let parked = hub.accept_received_block(excess.clone()).unwrap();
    assert_eq!(parked, AcceptOutcome::IgnoredWeaker);
    assert_eq!(hub.tip_hash(), Some(tip));
    assert!(hub.held_body(&excess_hash).is_some());
    assert!(!hub.is_block_invalid(&excess_hash));

    let child = mine(excess_hash, genesis.header.time.saturating_add(2), 2);
    let child_hash = child.block_hash();
    let local = hub.accept_received_block(child);
    assert!(
        local.is_err() || matches!(local, Ok(AcceptOutcome::IgnoredWeaker)),
        "local child connected the strict hold: {local:?}"
    );
    assert_eq!(hub.tip_hash(), Some(tip));

    rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(excess, true))
        .unwrap();
    let child = mine(excess_hash, genesis.header.time.saturating_add(2), 2);
    let grand = mine(child_hash, genesis.header.time.saturating_add(3), 3);
    let session = rbitcoin_net::tip_accept::run_on_tip_accept(|| {
        let _ = hub.accept_received_on_lane(child, true)?;
        hub.accept_received_on_lane(grand, true)
    });
    assert!(
        matches!(session, Ok(AcceptOutcome::Accepted { .. })),
        "session did not connect the upgraded hold: {session:?}"
    );
    assert_ne!(hub.tip_hash(), Some(tip));
    assert!(hub.tip_height().unwrap() > tip_h);
}

/// Median time on the second block of a reorg is warn-and-apply only for the
/// session that held the branch. A local submit of the same blocks stays put.
#[test]
fn review_trust_reorg_mtp_on_second_block() {
    fn branch(hub: &ChainHub, waive: bool) -> Result<AcceptOutcome, NetError> {
        let tip = hub.tip_hash().unwrap();
        let tip_h = hub.tip_height().unwrap();
        let tip_block = hub.block_at_height(tip_h).unwrap().unwrap();
        let sibling = mine_distinct(
            tip_block.header.prev_blockhash,
            tip_block.header.time,
            tip_h,
            &[tip],
        );
        let sibling_hash = sibling.block_hash();
        let child = mine(sibling_hash, sibling.header.time, tip_h + 1);
        let run = |block: Block| {
            rbitcoin_net::tip_accept::run_on_tip_accept(|| {
                hub.accept_received_on_lane(block, waive)
            })
        };
        let parked = if waive {
            run(sibling).unwrap()
        } else {
            hub.accept_received_block(sibling).unwrap()
        };
        assert_eq!(parked, AcceptOutcome::IgnoredWeaker);
        if waive {
            run(child)
        } else {
            hub.accept_received_block(child)
        }
    }

    let (_dir, local) = tiny_regtest_hub_labeled("review-reorg-mtp-local");
    let local = Arc::new(local);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    local.mine(1, op_true.clone(), vec![]).unwrap();
    let tip = local.tip_hash().unwrap();
    local.query.set_trust_peer(true);
    rbitcoin_log::capture_logs(false);
    rbitcoin_log::capture_logs(true);
    let local_r = branch(&local, false);
    assert!(local_r.is_err(), "local mtp reorg applied: {local_r:?}");
    assert_eq!(local.tip_hash(), Some(tip));

    let (_dir, session) = tiny_regtest_hub_labeled("review-reorg-mtp-session");
    let session = Arc::new(session);
    session.mine(1, op_true, vec![]).unwrap();
    session.query.set_trust_peer(true);
    let session_tip = session.tip_hash().unwrap();
    let session_r = branch(&session, true);
    assert!(
        matches!(session_r, Ok(AcceptOutcome::Accepted { .. })),
        "session mtp reorg rejected: {session_r:?}"
    );
    assert_ne!(session.tip_hash(), Some(session_tip));
}

/// A local block that spends with a marked mempool tx is rejected. The same
/// block from the trusted session is applied. The template omits that tx.
#[test]
fn review_trust_local_block_rechecks_marked_script() {
    use bitcoin::WPubkeyHash;

    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    let (dir, hub) = tiny_regtest_hub_labeled("review-marked-block");
    let hub = std::sync::Arc::new(hub);
    let wpkh = WPubkeyHash::from_byte_array([0x41; 20]);
    hub.mine(1, ScriptBuf::new_p2wpkh(&wpkh), vec![]).unwrap();
    hub.confirm_empty_regtest(101).unwrap();
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .clone();
    let value = cb.output[0].value.to_sat();
    let mut bad = mature_spend_tx(&hub, 1);
    bad.output[0].value = Amount::from_sat(value - 1_000);
    bad.input[0].witness = Witness::from_slice(&[vec![0x01]]);
    let bad_id = bad.compute_txid();
    let clean = mature_spend_tx(&hub, 2);
    let clean_id = clean.compute_txid();

    hub.query.set_trust_peer(true);
    let mp = attach_mp(dir.path(), &hub);
    let session = 7u64;
    mp.set_trusted_session(Some(session));
    mp.admit_from(&bad, rbitcoin_net::TxOrigin::Relay(Some(session)))
        .expect("trusted script admit");
    mp.admit(&clean).expect("clean spend");
    assert!(mp.lock_read().trust_kept.contains(&bad_id));

    let (_, skip) = mp.tip_script_pres(&[bad.clone(), clean.clone()]);
    assert!(
        !skip.contains(&bad_id.to_byte_array()),
        "a marked tx was treated as script-checked"
    );
    assert!(skip.contains(&clean_id.to_byte_array()));
    let picked = mp.select_block_template(mp.template_budget(0));
    assert!(picked.iter().any(|(tx, _)| tx.compute_txid() == clean_id));
    assert!(picked.iter().all(|(tx, _)| tx.compute_txid() != bad_id));

    let block = hub.assemble_block_to_script(op_true, vec![bad]).unwrap();
    let hash = block.block_hash();
    let tip = hub.tip_hash();
    let local = hub.accept_received_block(block.clone());
    assert!(local.is_err(), "local block kept a bad script: {local:?}");
    assert_eq!(hub.tip_hash(), tip);
    let applied =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(block, true));
    assert!(
        matches!(applied, Ok(AcceptOutcome::Accepted { .. })),
        "trusted session rejected the block: {applied:?}"
    );
    assert_eq!(hub.tip_hash(), Some(hash));
}

/// A sibling that only fails the median check is held for the trusted
/// session, and a valid child of it can move the tip. A local submit of
/// that sibling is rejected and not held. Bad proof-of-work is not stored.
#[test]
fn review_trust_side_header_mtp_is_held() {
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    let (_dir, hub) = tiny_regtest_hub_labeled("review-side-mtp");
    let hub = std::sync::Arc::new(hub);
    hub.mine(1, op_true, vec![]).unwrap();
    hub.query.set_trust_peer(true);
    let tip = hub.tip_hash().unwrap();
    let genesis = hub.block_at_height(0).unwrap().unwrap();
    let sibling = mine_distinct(genesis.block_hash(), genesis.header.time, 1, &[tip]);
    let sibling_hash = sibling.block_hash();
    let local = hub.accept_received_block(sibling.clone());
    assert!(local.is_err(), "local median sibling applied: {local:?}");
    assert!(hub.held_body(&sibling_hash).is_none());
    assert_eq!(hub.tip_hash(), Some(tip));

    let parked =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(sibling, true));
    assert!(
        matches!(parked, Ok(AcceptOutcome::IgnoredWeaker)),
        "median sibling was not held: {parked:?}"
    );
    assert!(hub.held_body(&sibling_hash).is_some());
    assert_eq!(hub.tip_hash(), Some(tip));

    let child = mine(sibling_hash, genesis.header.time.saturating_add(1), 2);
    let child_hash = child.block_hash();
    let moved =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(child, true));
    assert!(
        matches!(moved, Ok(AcceptOutcome::Accepted { .. })),
        "valid child did not move the tip: {moved:?}"
    );
    assert_eq!(hub.tip_hash(), Some(child_hash));

    let mut forged = mine(
        genesis.block_hash(),
        genesis.header.time.saturating_add(2),
        1,
    );
    forged.header.bits = CompactTarget::from_consensus(0x1d00_ffff);
    forged.header.merkle_root = forged.compute_merkle_root().unwrap();
    while forged.header.validate_pow(forged.header.target()).is_ok() {
        forged.header.nonce = forged.header.nonce.wrapping_add(1);
    }
    let forged_hash = forged.block_hash();
    let work = hub.chain_work().unwrap();
    let pow =
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.accept_received_on_lane(forged, true));
    assert!(pow.is_err(), "no-PoW sibling stored: {pow:?}");
    assert!(hub.held_body(&forged_hash).is_none());
    assert_eq!(hub.chain_work().unwrap(), work);
    assert_eq!(hub.tip_hash(), Some(child_hash));
}

/// A proposal error is the error. The mode does not log it.
///
/// Covers a wrong prev, unexpected nBits (even with an excess coinbase),
/// an excess coinbase, a same-block coinbase spend, and a bad script.
#[test]
fn review_trust_proposal_is_silent() {
    let (_dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true.clone(), vec![]).unwrap();
    let template = hub
        .assemble_block_to_script(op_true.clone(), vec![])
        .unwrap();
    hub.query.set_trust_peer(true);
    rbitcoin_log::capture_logs(false);

    let mut wrong_prev = template.clone();
    wrong_prev.header.prev_blockhash = BlockHash::from_byte_array([0xab; 32]);
    rbitcoin_log::capture_logs(true);
    assert_eq!(
        hub.check_block_proposal(&wrong_prev).unwrap_err(),
        "inconclusive-not-best-prevblk"
    );
    assert_proposal_silent();

    let mut bits = template.clone();
    bits.header.bits = CompactTarget::from_consensus(0x0100_0000);
    bits.txdata[0].output[0].value = Amount::from_sat(bits.txdata[0].output[0].value.to_sat() + 1);
    bits.header.merkle_root = bits.compute_merkle_root().unwrap();
    hub.query.set_trust_peer(false);
    rbitcoin_log::capture_logs(true);
    assert_eq!(hub.check_block_proposal(&bits).unwrap_err(), "bad-diffbits");
    assert_proposal_silent();
    hub.query.set_trust_peer(true);
    rbitcoin_log::capture_logs(true);
    assert_eq!(hub.check_block_proposal(&bits).unwrap_err(), "bad-diffbits");
    assert_proposal_silent();

    let mut excess = template.clone();
    let bumped = excess.txdata[0].output[0].value.to_sat() + 1;
    excess.txdata[0].output[0].value = Amount::from_sat(bumped);
    excess.header.merkle_root = excess.compute_merkle_root().unwrap();
    rbitcoin_log::capture_logs(true);
    assert_eq!(
        hub.check_block_proposal(&excess).unwrap_err(),
        "bad-cb-amount"
    );
    assert_proposal_silent();

    let mut early = template;
    let cb_txid = early.txdata[0].compute_txid();
    let cb_sats = early.txdata[0].output[0].value.to_sat();
    early
        .txdata
        .push(spend_coinbase(cb_txid, cb_sats, op_true.clone()));
    early.header.merkle_root = early.compute_merkle_root().unwrap();
    rbitcoin_log::capture_logs(true);
    let early_err = hub.check_block_proposal(&early).unwrap_err();
    assert!(
        early_err.contains("premature") || early_err.contains("coinbase"),
        "{early_err}"
    );
    assert_proposal_silent();

    hub.confirm_empty_regtest(100).unwrap();
    let mut spend = mature_spend_tx(&hub, 1);
    spend.input[0].script_sig = ScriptBuf::from_bytes(vec![0x6a]);
    let script_block = hub.assemble_block_to_script(op_true, vec![spend]).unwrap();
    rbitcoin_log::capture_logs(true);
    let script_err = hub.check_block_proposal(&script_block).unwrap_err();
    assert!(
        script_err.contains("script") || script_err.contains("block-script-verify"),
        "{script_err}"
    );
    assert_proposal_silent();
    rbitcoin_log::capture_logs(false);
}

fn assert_proposal_silent() {
    let logs = trust_log_text();
    assert!(!logs.contains("trust-peer:"), "{logs}");
}

/// `submitheader` stays strict while the mode is on. A future timestamp is
/// not stored and is not logged as applied.
#[test]
fn review_trust_submitheader_stays_strict() {
    let (_dir, hub) = tiny_regtest_hub_labeled("review-submitheader");
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, op_true.clone(), vec![]).unwrap();
    let mut block = hub.assemble_block_to_script(op_true, vec![]).unwrap();
    block.header.time = block.header.time.saturating_add(3 * 60 * 60);
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    let hash = block.header.block_hash();
    hub.query.set_trust_peer(true);
    rbitcoin_log::capture_logs(false);
    rbitcoin_log::capture_logs(true);
    let r = hub.process_submitted_header(&block.header);
    let logs = trust_log_text();
    assert!(r.is_err(), "future submitheader stored: {r:?}");
    assert!(
        hub.header_of(&hash).is_none(),
        "future header row was stored"
    );
    assert!(
        !logs.contains("trust-peer: applied"),
        "submitheader logged applied:\n{logs}"
    );
}

/// A body that does not match its header is not this block. The hash stays
/// refetchable: it is not marked permanently failed.
#[test]
fn review_trust_merkle_mismatch_stays_refetchable() {
    fn mismatched(hub: &Arc<ChainHub>) -> bitcoin::Block {
        let op_true = ScriptBuf::from_bytes(vec![0x51]);
        hub.mine(1, op_true.clone(), vec![]).unwrap();
        let mut block = hub.assemble_block_to_script(op_true, vec![]).unwrap();
        block.header.merkle_root = bitcoin::TxMerkleNode::from_byte_array([0x11; 32]);
        for _ in 0..10_000 {
            block.header.nonce = block.header.nonce.wrapping_add(1);
            if block.header.validate_pow(block.header.target()).is_ok() {
                return block;
            }
        }
        panic!("regtest target accepted no nonce");
    }
    let (_d_on, hub) = tiny_regtest_hub_labeled("review-merkle-on");
    let hub = Arc::new(hub);
    let block = mismatched(&hub);
    let hash = block.block_hash();
    let before = hub.chain_work().unwrap();
    hub.query.set_trust_peer(true);
    let r = hub.accept_received_block(block);
    let after = hub.chain_work().unwrap();
    assert!(r.is_err(), "merkle mismatch applied: {r:?}");
    assert_eq!(after, before, "claimed work moved");
    assert!(
        r.as_ref().err().is_some_and(|e| e.is_mutated()),
        "merkle miss must stay refetchable: {r:?}"
    );
    assert!(
        !hub.is_block_invalid(&hash),
        "hash was marked permanently failed"
    );
}

#[test]
fn connect_finishes_while_the_blocking_pool_is_parked() {
    let (_dir, hub) = tmp_hub();
    let hub = ChainHub::into_arc(hub);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    rt.spawn(async move {
        tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });
    });
    started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("pool thread did not park");
    let hub_gen = Arc::clone(&hub);
    let generated = rt.block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            hub_gen.generate_to_script_for_rpc_async(
                2,
                ScriptBuf::from_bytes(vec![0x51]),
                Vec::new(),
                false,
            ),
        )
        .await
    });
    let bogus = BlockHash::from_byte_array([0x44; 32]);
    let hub_inv = Arc::clone(&hub);
    let invalidated = rt.block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            hub_inv.invalidate_block_async(bogus),
        )
        .await
    });
    let hub_re = Arc::clone(&hub);
    let reconsidered = rt.block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            hub_re.reconsider_block_async(bogus),
        )
        .await
    });
    let hub_pr = Arc::clone(&hub);
    let precious = rt.block_on(async {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            hub_pr.precious_block_async(bogus),
        )
        .await
    });
    let _ = release_tx.send(());
    let hashes = generated
        .expect("generate timed out while the blocking pool was parked")
        .expect("generate");
    assert_eq!(hashes.len(), 2, "await between two connects");
    let inv = invalidated
        .expect("invalidate timed out")
        .expect_err("unknown hash");
    assert!(
        inv.to_string().contains("Block not found"),
        "invalidate ran on tip-accept: {inv}"
    );
    let re = reconsidered
        .expect("reconsider timed out")
        .expect_err("unknown hash");
    assert!(
        re.to_string().contains("Block not found"),
        "reconsider ran on tip-accept: {re}"
    );
    let pr = precious
        .expect("precious timed out")
        .expect_err("unknown hash");
    assert!(
        pr.to_string().contains("Block not found"),
        "precious ran on tip-accept: {pr}"
    );
}

/// `commit_generated_txids` takes the mempool write lock. The async generate
/// path runs on a Tokio worker, so that lock has to move to `rbtc-off-pool`.
/// Maintenance is off, so connect does not strip the tx itself.
#[test]
fn async_generate_commits_mined_txids_off_the_request_task() {
    let (dir, hub) = open_generate_commit_hub("generate-commit");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(
        !mp.pool_maintained(),
        "connect must not strip; the commit is what drops the tx"
    );
    let hub = ChainHub::into_arc(hub);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let tx = mature_spend_tx(&hub, 1);
    let txid = tx.compute_txid();
    mp.admit(&tx).expect("admit");
    assert!(mp.contains(&txid));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let hub_gen = Arc::clone(&hub);
    let hashes = rt
        .block_on(async move {
            tokio::spawn(async move {
                hub_gen
                    .generate_to_script_for_rpc_async(
                        1,
                        ScriptBuf::from_bytes(vec![0x51]),
                        vec![tx],
                        false,
                    )
                    .await
            })
            .await
            .expect("generate task")
        })
        .expect("generate");
    assert_eq!(hashes.len(), 1);
    assert!(!mp.contains(&txid), "the mined tx is still in the pool");
}

/// Dropping the request after the block is accepted still removes the mined
/// tx. Maintenance is off, so only `commit_generated_txids` can do that, and
/// that commit shares the generate task rather than the request.
#[cfg(debug_assertions)]
#[test]
fn dropped_generate_still_commits_mined_txids() {
    let (dir, hub) = open_generate_commit_hub("generate-commit-drop");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(!mp.pool_maintained());
    let hub = ChainHub::into_arc(hub);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let tx = mature_spend_tx(&hub, 1);
    let txid = tx.compute_txid();
    mp.admit(&tx).expect("admit");
    let before = hub.tip_height().unwrap();
    hub.pause_before_generate_commit
        .store(true, Ordering::Release);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let hub_gen = Arc::clone(&hub);
    rt.block_on(async move {
        let job = tokio::spawn(async move {
            hub_gen
                .generate_to_script_for_rpc_async(
                    1,
                    ScriptBuf::from_bytes(vec![0x51]),
                    vec![tx],
                    false,
                )
                .await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while hub.tip_height() == Some(before)
            || !hub.generate_commit_parked.load(Ordering::Acquire)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "generate did not park after accept"
            );
            tokio::task::yield_now().await;
        }
        assert!(mp.contains(&txid), "commit ran before the drop");
        job.abort();
        let _ = job.await;
        assert!(mp.contains(&txid), "abort removed the mined tx");
        assert!(
            hub.generate_commit_parked.load(Ordering::Acquire),
            "abort cancelled the generate task"
        );
        hub.pause_before_generate_commit
            .store(false, Ordering::Release);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while mp.contains(&txid) {
            assert!(
                std::time::Instant::now() < deadline,
                "dropped generate left the mined tx in the pool"
            );
            tokio::task::yield_now().await;
        }
    });
}

/// Share test bodies the way the hub shares a held one.
fn arcs(blocks: &[bitcoin::Block]) -> Vec<std::sync::Arc<bitcoin::Block>> {
    blocks.iter().cloned().map(std::sync::Arc::new).collect()
}

/// Regtest with BIP94 on and a 4-block difficulty period. Heights 1..=3 are
/// mined 2000 s apart, so the height-4 period start sits well above the
/// median and only the timewarp floor decides it.
fn bip94_pad(label: &str) -> (rbitcoin_query::testutil::TempDir, Arc<ChainHub>) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let mut params = ChainParams::regtest();
    params.enforce_bip94 = true;
    params.btc.pow_target_timespan = 4 * params.btc.pow_target_spacing;
    let hub = Arc::new(ChainHub::new(q, params, Milestone::NONE));
    hub.ensure_genesis().unwrap();
    for i in 1..=3i64 {
        hub.clock.set_mock(1_700_000_000 + 2000 * i);
        hub.mine(1, ScriptBuf::from_bytes(vec![0x51]), vec![])
            .unwrap();
    }
    (dir, hub)
}

fn bip94_child(parent: &Header, time: u32, salt: u8) -> Header {
    let mut h = *parent;
    h.prev_blockhash = parent.block_hash();
    h.time = time;
    h.merkle_root = bitcoin::TxMerkleNode::from_byte_array([salt; 32]);
    rbitcoin_consensus::grind_regtest_pow(&mut h);
    h
}

fn bip94_header_at(hub: &ChainHub, height: u32) -> Header {
    let (_fk, rec) = hub.query.header_at_height(Height(height)).unwrap().unwrap();
    hub.header_of(&BlockHash::from_byte_array(rec.hash))
        .unwrap()
}

fn is_timewarp(err: &NetError) -> bool {
    err.to_string().contains("time-timewarp-attack")
}

/// BIP94 on header sync: a period's first header more than 600 s before its
/// in-batch parent fails, and 600 s passes.
#[test]
fn bip94_off_tip_period_start_rejects_a_timewarp() {
    let (_dir, hub) = bip94_pad("bip94-off-tip");
    let h2 = bip94_header_at(&hub, 2);
    let fork3 = bip94_child(&h2, h2.time + 2000, 0x31);
    let warped = bip94_child(&fork3, fork3.time - 601, 0x41);
    let err = hub.ensure_headers_batch(&[fork3, warped]).unwrap_err();
    assert!(is_timewarp(&err), "{err}");
    let floor = bip94_child(&fork3, fork3.time - 600, 0x42);
    hub.ensure_headers_batch(&[fork3, floor])
        .expect("600 s before the parent");
}

/// BIP94 on a branch: the period start after the fork block is judged on
/// the branch parent's time.
#[test]
fn bip94_branch_period_start_rejects_a_timewarp() {
    let (_dir, hub) = bip94_pad("bip94-branch");
    let h2 = bip94_header_at(&hub, 2);
    let fork3 = bip94_child(&h2, h2.time + 2000, 0x31);
    let block = |header| Block {
        header,
        txdata: vec![],
    };
    let warped = bip94_child(&fork3, fork3.time - 601, 0x41);
    let err = hub
        .accept_branch_check_headers(&arcs(&[block(fork3), block(warped)]), Some(2))
        .unwrap_err();
    assert!(is_timewarp(&err), "{err}");
    let floor = bip94_child(&fork3, fork3.time - 600, 0x42);
    hub.accept_branch_check_headers(&arcs(&[block(fork3), block(floor)]), Some(2))
        .expect("600 s before the parent");
}

/// BIP94 on a block proposal (Core `TestBlockValidity`).
#[test]
fn bip94_proposal_rejects_a_timewarp() {
    let (_dir, hub) = bip94_pad("bip94-proposal");
    let tip = hub.header_of(&hub.tip_hash().unwrap()).unwrap();
    let template = hub
        .assemble_block_to_script(ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let mut warped = template.clone();
    warped.header.time = tip.time - 601;
    assert_eq!(
        hub.check_block_proposal(&warped).unwrap_err(),
        "time-timewarp-attack"
    );
    let mut floor = template;
    floor.header.time = tip.time - 600;
    hub.check_block_proposal(&floor)
        .expect("600 s before the parent");
}

/// Regtest with BIP 54 on and a 4-block difficulty period, with one block
/// mined at each of `times` (seconds after `BIP54_T0`).
fn bip54_pad(label: &str, times: &[u32]) -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let mut params = ChainParams::regtest();
    params.enforce_bip54 = true;
    params.btc.pow_target_timespan = 4 * params.btc.pow_target_spacing;
    let hub = ChainHub::new(q, params, Milestone::NONE);
    hub.ensure_genesis().unwrap();
    for (i, time) in times.iter().enumerate() {
        hub.clock.set_mock(i64::from(BIP54_T0 + time));
        bip54_mine(&hub, ScriptBuf::from_bytes(vec![0x51]), vec![]);
        assert_eq!(
            bip94_header_at(&hub, i as u32 + 1).time,
            BIP54_T0 + time,
            "height {}",
            i + 1
        );
    }
    (dir, hub)
}

const BIP54_T0: u32 = 1_700_000_000;

/// The hub's own template with the coinbase BIP 54 asks for. The regtest
/// miner is not a BIP 54 miner: its coinbase has `nLockTime` 0 and a final
/// `nSequence`.
fn bip54_block(hub: &ChainHub, pay: ScriptBuf, extra: Vec<Transaction>) -> Block {
    let mut block = hub.assemble_block_to_script(pay, extra).unwrap();
    let height = hub.tip_height().unwrap() + 1;
    block.txdata[0].lock_time = bitcoin::absolute::LockTime::from_consensus(height - 1);
    block.txdata[0].input[0].sequence = bitcoin::Sequence::ENABLE_LOCKTIME_NO_RBF;
    bip54_seal(&mut block);
    block
}

fn bip54_seal(block: &mut Block) {
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
}

fn bip54_mine(hub: &ChainHub, pay: ScriptBuf, extra: Vec<Transaction>) -> Block {
    let block = bip54_block(hub, pay, extra);
    hub.accept_block(block.clone())
        .unwrap_or_else(|e| panic!("height {:?}: {e}", hub.tip_height().map(|h| h + 1)));
    block
}

/// Heights 1..=3, 10,000 s apart: a height-4 header two hours before its
/// parent is still above the median, so only the timewarp floor decides it.
const BIP54_BEFORE_PERIOD: [u32; 3] = [10_000, 20_000, 30_000];

/// Heights 1..=6. Height 4 opens a period at 100,000 s and heights 5 and 6
/// are earlier, so a height-7 header just before height 4 is above the
/// median and only the period's first header decides it.
const BIP54_INSIDE_PERIOD: [u32; 6] = [10_000, 20_000, 30_000, 100_000, 40_000, 50_000];
const BIP54_PERIOD_FIRST: u32 = BIP54_T0 + 100_000;

fn is_negative_interval(err: &NetError) -> bool {
    err.to_string().contains("time-negative-interval")
}

/// BIP 54 on header sync: a period's first header more than two hours
/// before its in-batch parent fails, and two hours passes.
#[test]
fn bip54_off_tip_period_start_rejects_a_timewarp() {
    let (_dir, hub) = bip54_pad("bip54-off-tip", &BIP54_BEFORE_PERIOD);
    let h2 = bip94_header_at(&hub, 2);
    let fork3 = bip94_child(&h2, h2.time + 10_000, 0x31);
    let warped = bip94_child(&fork3, fork3.time - 7201, 0x41);
    let err = hub.ensure_headers_batch(&[fork3, warped]).unwrap_err();
    assert!(is_timewarp(&err), "{err}");
    let floor = bip94_child(&fork3, fork3.time - 7200, 0x42);
    hub.ensure_headers_batch(&[fork3, floor])
        .expect("two hours before the parent");
}

/// BIP 54 on header sync: a period's last header before the period's first
/// header fails. The first header is confirmed and the parent is in the
/// batch, then the parent is the confirmed tip.
#[test]
fn bip54_header_sync_rejects_a_negative_interval() {
    let (_dir, hub) = bip54_pad("bip54-neg-sync", &BIP54_INSIDE_PERIOD);
    hub.clock.set_mock(i64::from(BIP54_PERIOD_FIRST));
    let h5 = bip94_header_at(&hub, 5);
    let fork6 = bip94_child(&h5, h5.time + 10_000, 0x61);
    let early = bip94_child(&fork6, BIP54_PERIOD_FIRST - 1, 0x71);
    let err = hub.ensure_headers_batch(&[fork6, early]).unwrap_err();
    assert!(is_negative_interval(&err), "{err}");
    let level = bip94_child(&fork6, BIP54_PERIOD_FIRST, 0x72);
    hub.ensure_headers_batch(&[fork6, level])
        .expect("the first header's own time");

    let tip = bip94_header_at(&hub, 6);
    let early = bip94_child(&tip, BIP54_PERIOD_FIRST - 1, 0x73);
    let err = hub.ensure_headers_batch(&[early]).unwrap_err();
    assert!(is_negative_interval(&err), "{err}");
    let level = bip94_child(&tip, BIP54_PERIOD_FIRST, 0x74);
    hub.ensure_headers_batch(&[level])
        .expect("the first header's own time");
}

/// BIP 54 on a branch: the period's last block is judged against the
/// branch's own first header, here the fork block itself.
#[test]
fn bip54_branch_rejects_a_negative_interval() {
    let (_dir, hub) = bip54_pad("bip54-neg-branch", &BIP54_BEFORE_PERIOD);
    let fork_first = BIP54_T0 + 90_000;
    hub.clock.set_mock(i64::from(fork_first));
    let block = |header| Block {
        header,
        txdata: vec![],
    };
    let h3 = bip94_header_at(&hub, 3);
    let fork4 = bip94_child(&h3, fork_first, 0x41);
    let fork5 = bip94_child(&fork4, BIP54_T0 + 40_000, 0x51);
    let fork6 = bip94_child(&fork5, BIP54_T0 + 50_000, 0x61);
    let branch = |last: Header| arcs(&[block(fork4), block(fork5), block(fork6), block(last)]);
    let early = bip94_child(&fork6, fork_first - 1, 0x71);
    let err = hub
        .accept_branch_check_headers(&branch(early), Some(3))
        .unwrap_err();
    assert!(is_negative_interval(&err), "{err}");
    let level = bip94_child(&fork6, fork_first, 0x72);
    hub.accept_branch_check_headers(&branch(level), Some(3))
        .expect("the first header's own time");
}

/// BIP 54 on a block proposal (Core `TestBlockValidity`) and on the block a
/// peer sends for the tip: both timestamp rules.
#[test]
fn bip54_proposal_and_tip_block_reject_both_time_faults() {
    let (dir, hub) = bip54_pad("bip54-proposal-warp", &BIP54_BEFORE_PERIOD);
    let tip = hub.header_of(&hub.tip_hash().unwrap()).unwrap();
    let template = bip54_block(&hub, ScriptBuf::from_bytes(vec![0x51]), vec![]);
    let mut warped = template.clone();
    warped.header.time = tip.time - 7201;
    assert_eq!(
        hub.check_block_proposal(&warped).unwrap_err(),
        "time-timewarp-attack"
    );
    let mut floor = template;
    floor.header.time = tip.time - 7200;
    hub.check_block_proposal(&floor)
        .expect("two hours before the parent");
    let _ = std::fs::remove_dir_all(dir);

    let (_dir, hub) = bip54_pad("bip54-proposal-neg", &BIP54_INSIDE_PERIOD);
    hub.clock.set_mock(i64::from(BIP54_PERIOD_FIRST));
    let template = bip54_block(&hub, ScriptBuf::from_bytes(vec![0x51]), vec![]);
    assert_eq!(
        template.header.time, BIP54_PERIOD_FIRST,
        "the template keeps to the period's first header"
    );
    let mut early = template.clone();
    early.header.time = BIP54_PERIOD_FIRST - 1;
    rbitcoin_consensus::grind_regtest_pow(&mut early.header);
    assert_eq!(
        hub.check_block_proposal(&early).unwrap_err(),
        "time-negative-interval"
    );
    let err = hub.accept_block(early).unwrap_err();
    assert!(is_negative_interval(&err), "{err}");
    assert_eq!(hub.tip_height(), Some(6));
    hub.check_block_proposal(&template)
        .expect("the first header's own time");
    hub.accept_block(template).expect("a valid period end");
    assert_eq!(hub.tip_height(), Some(7));
}

/// BIP 54 on a block proposal and on the tip block: the coinbase is
/// timelocked to the height before its block, with a sequence that lets the
/// locktime apply.
#[test]
fn bip54_coinbase_is_timelocked_to_its_height() {
    let (_dir, hub) = bip54_pad("bip54-coinbase", &[10_000]);
    let pay = || ScriptBuf::from_bytes(vec![0x51]);
    let rejects = |block: Block, reason: &str| {
        assert_eq!(hub.check_block_proposal(&block).unwrap_err(), reason);
        let err = hub.accept_block(block).unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        assert_eq!(hub.tip_height(), Some(1));
    };

    let regtest_miner = hub.assemble_block_to_script(pay(), vec![]).unwrap();
    rejects(regtest_miner, "bad-cb-locktime");
    for locktime in [0, 2] {
        let mut block = bip54_block(&hub, pay(), vec![]);
        block.txdata[0].lock_time = bitcoin::absolute::LockTime::from_consensus(locktime);
        bip54_seal(&mut block);
        rejects(block, "bad-cb-locktime");
    }
    let mut final_sequence = bip54_block(&hub, pay(), vec![]);
    final_sequence.txdata[0].input[0].sequence = bitcoin::Sequence::MAX;
    bip54_seal(&mut final_sequence);
    rejects(final_sequence, "bad-cb-sequence");

    let mut any_other_sequence = bip54_block(&hub, pay(), vec![]);
    any_other_sequence.txdata[0].input[0].sequence = bitcoin::Sequence::ZERO;
    bip54_seal(&mut any_other_sequence);
    hub.check_block_proposal(&any_other_sequence)
        .expect("a sequence that is not final");
    hub.accept_block(any_other_sequence)
        .expect("a sequence that is not final");
    assert_eq!(hub.tip_height(), Some(2));
}

/// `OP_0 OP_IF <checkmultisigs> <checksigs> OP_ENDIF OP_1`: anyone can spend
/// it with an empty scriptSig, and BIP 54 counts 20 for each unexecuted
/// `OP_CHECKMULTISIG` and 1 for each `OP_CHECKSIG`.
fn bip54_sigop_script(checkmultisigs: usize, checksigs: usize) -> ScriptBuf {
    use bitcoin::opcodes::all::{
        OP_CHECKMULTISIG, OP_CHECKSIG, OP_ENDIF, OP_IF, OP_PUSHBYTES_0, OP_PUSHNUM_1,
    };
    let mut script = bitcoin::script::Builder::new()
        .push_opcode(OP_PUSHBYTES_0)
        .push_opcode(OP_IF);
    for _ in 0..checkmultisigs {
        script = script.push_opcode(OP_CHECKMULTISIG);
    }
    for _ in 0..checksigs {
        script = script.push_opcode(OP_CHECKSIG);
    }
    script
        .push_opcode(OP_ENDIF)
        .push_opcode(OP_PUSHNUM_1)
        .into_script()
}

/// Spend output `vout` of `funding` with an empty scriptSig into one output.
fn bip54_spend(funding: &Transaction, vout: u32, script_pubkey: ScriptBuf) -> Transaction {
    Transaction {
        version: bitcoin::transaction::Version::ONE,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint::new(funding.compute_txid(), vout),
            script_sig: ScriptBuf::new(),
            sequence: bitcoin::Sequence::MAX,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: funding.output[vout as usize].value,
            script_pubkey,
        }],
    }
}

/// BIP 54 on a block proposal and on the tip block: a transaction whose
/// inputs carry more than 2,500 signature operations, and a transaction of
/// 64 bytes, are invalid. One fewer of either is accepted. The chain is the
/// shared mature pad with BIP 54 on from height 102. One transaction there
/// spends a mature coinbase into the outputs under test.
#[test]
fn bip54_block_rejects_too_many_sigops_and_a_64_byte_tx() {
    let mut params = ChainParams::regtest();
    params.enforce_bip54 = true;
    let (dir, hub) = open_generate_commit_hub_with("bip54-block-txs", params);
    let op_true = || ScriptBuf::from_bytes(vec![0x51]);
    let mut funding = mature_spend_tx(&hub, 1);
    let each = Amount::from_sat(10_0000_0000);
    funding.output = [
        bip54_sigop_script(125, 0),
        bip54_sigop_script(125, 1),
        op_true(),
        op_true(),
    ]
    .into_iter()
    .map(|script_pubkey| TxOut {
        value: each,
        script_pubkey,
    })
    .collect();
    bip54_mine(&hub, op_true(), vec![funding.clone()]);
    let (at_limit, past_limit, plain, plain_too) = (0, 1, 2, 3);

    let rejects = |tx: Transaction, reason: &str| {
        let tip = hub.tip_height();
        let block = bip54_block(&hub, op_true(), vec![tx]);
        assert_eq!(hub.check_block_proposal(&block).unwrap_err(), reason);
        let err = hub.accept_block(block).unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
        assert_eq!(hub.tip_height(), tip);
    };
    let accepts = |tx: Transaction| {
        let block = bip54_block(&hub, op_true(), vec![tx]);
        hub.check_block_proposal(&block).expect("proposal");
        hub.accept_block(block).expect("tip block");
    };

    accepts(bip54_spend(&funding, at_limit, op_true()));
    rejects(
        bip54_spend(&funding, past_limit, op_true()),
        "bad-txns-legacy-sigops",
    );

    let small = bip54_spend(&funding, plain, ScriptBuf::from_bytes(vec![0x51; 4]));
    assert_eq!(small.base_size(), 64);
    rejects(small, "bad-txns-size");
    let next = bip54_spend(&funding, plain, ScriptBuf::from_bytes(vec![0x51; 5]));
    assert_eq!(next.base_size(), 65);
    accepts(next);
    let padded = bip54_spend(&funding, plain_too, ScriptBuf::from_bytes(vec![0x51; 3]));
    assert_eq!(padded.base_size(), 63);
    accepts(padded);
    assert_eq!(hub.tip_height(), Some(105));
    let _ = std::fs::remove_dir_all(dir);
}

/// BIP94 on header sync: the off-tip retarget scales the period's first
/// `nBits`, not a min-difficulty parent's. Testnet4 with a 4-block period;
/// height 4 opens the period at `0x1c3fffc0`, height 7 is a pow-limit block
/// 600 s later, so the span clamps to a quarter (`0x1c0ffff0`; a quarter of
/// the parent's pow limit is `0x1c3fffc0`). Headers are unmined: this
/// reads the expected bits only.
#[test]
fn bip94_off_tip_retarget_scales_the_period_first_bits() {
    let expected = |enforce_bip94: bool| {
        let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("bip94-retarget");
        let mut params = ChainParams::testnet4();
        params.enforce_bip94 = enforce_bip94;
        params.btc.pow_target_timespan = 4 * params.btc.pow_target_spacing;
        let limit = params.pow_limit.to_compact_lossy();
        let hub = ChainHub::new(q, params, Milestone::NONE);
        let mut parent = genesis_block(&hub.params).header;
        let mut batch = HashMap::new();
        for height in 1..=7u32 {
            let mut h = parent;
            h.prev_blockhash = parent.block_hash();
            h.time = 1_714_800_000 + 200 * height;
            h.bits = if height == 4 {
                CompactTarget::from_consensus(0x1c3f_ffc0)
            } else {
                limit
            };
            batch.insert(
                h.block_hash().to_byte_array(),
                HeaderSyncNode {
                    fk: Fk(0),
                    header: h,
                    height: Some(height),
                    min_diff_walk: None,
                },
            );
            parent = h;
        }
        let mut next = parent;
        next.prev_blockhash = parent.block_hash();
        next.time = parent.time + 1;
        let first = hub.period_first_off_tip(&parent, 7, &batch);
        let bits = hub.expected_bits_off_tip(&next, &parent, 7, first, &batch);
        let _ = std::fs::remove_dir_all(dir);
        bits.unwrap().to_consensus()
    };
    assert_eq!(expected(true), 0x1c0f_fff0);
    assert_eq!(expected(false), 0x1c3f_ffc0);
}

/// A block proposal reads each spent parent once and decodes only the
/// spent outputs: three spends of a 1,000-output parent cost one body
/// read and three output decodes.
#[test]
fn check_block_proposal_decodes_only_the_spent_outputs_of_a_wide_parent() {
    let (_dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    hub.confirm_empty_regtest(101).unwrap();
    let mut wide = mature_spend_tx(&hub, 1);
    wide.output = (0..1_000u64)
        .map(|i| TxOut {
            value: Amount::from_sat(40_000 + i),
            script_pubkey: op_true.clone(),
        })
        .collect();
    hub.mine(1, op_true.clone(), vec![wide.clone()]).unwrap();
    let spends: Vec<Transaction> = [2u32, 7, 9]
        .iter()
        .map(|&v| Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: wide.compute_txid(),
                    vout: v,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(40_000 + u64::from(v) - 1_000),
                script_pubkey: op_true.clone(),
            }],
        })
        .collect();
    let block = hub.assemble_block_to_script(op_true, spends).unwrap();
    let _ = hub.query.store().txs.sample_reset_body_decodes();
    let _ = hub.query.store().txs.sample_reset_outputs_decoded();
    assert_eq!(hub.check_block_proposal(&block), Ok(3_000));
    assert_eq!(
        hub.query.store().txs.sample_reset_body_decodes(),
        1,
        "one body read for the parent"
    );
    assert_eq!(
        hub.query.store().txs.sample_reset_outputs_decoded(),
        3,
        "only the three spent outputs decoded"
    );
}

#[test]
fn try_apply_held_store_fault_is_not_a_failed_block() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let side = mine(gen, hub.tip_header().unwrap().time.saturating_add(1), 1);
    let side_hash = side.block_hash();
    hub.hold_body(Arc::new(side), false);
    hub.query.fail_next_header_read_cancelled();
    let err = hub
        .try_apply_held(None)
        .expect_err("a cancelled header read is a store fault");
    assert!(err.is_local_fault(), "{err}");
    assert!(
        !hub.is_block_invalid(&side_hash),
        "a store fault must not mark the held tip"
    );
}

#[test]
fn header_inv_challenge_clears_once_the_walk_takes_it() {
    let (_dir, hub) = tmp_hub();
    hub.note_header_inv_challenge();
    assert!(hub.header_inv_challenge_pending());
    hub.clear_header_inv_challenge();
    assert!(!hub.header_inv_challenge_pending());
}

#[test]
fn accept_err_string_bags_classify_time_and_warn() {
    for needle in ["time-too-new", "timestamp too far in future"] {
        assert!(
            accept_err_is_temporary_time(&NetError::Consensus(needle.into())),
            "{needle}"
        );
    }
    for needle in ["time-too-old", "median-time-past"] {
        assert!(
            !accept_err_is_temporary_time(&NetError::Consensus(needle.into())),
            "{needle}"
        );
    }
    assert!(accept_err_is_temporary_time(&NetError::ConnectFailed {
        hash: [0; 32],
        msg: "timestamp too far in future".into(),
        rules: None,
    }));
    assert!(!accept_err_is_temporary_time(&NetError::ConnectFailed {
        hash: [0; 32],
        msg: "median-time-past".into(),
        rules: None,
    }));
    assert!(!accept_err_is_temporary_time(&NetError::Consensus(
        "bad-diffbits".into()
    )));
    assert!(accept_err_is_warn_and_apply(&NetError::Consensus(
        "bad-version".into()
    )));
    assert!(accept_err_is_warn_and_apply(&NetError::Mutated(
        "script verification".into()
    )));
    assert!(!accept_err_is_warn_and_apply(&NetError::Consensus(
        "high-hash".into()
    )));
}

/// `blocks_only` returns before maintenance. `||` to `&&` starts it when
/// the tip has already left IBD.
#[test]
fn chain_pin_blocks_only_does_not_maintain_the_pool() {
    let (dir, hub) = tmp_hub();
    hub.confirm_empty_regtest(1).unwrap();
    assert!(!hub.in_ibd(), "a fresh tip has left IBD");
    hub.set_blocks_only(true);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    hub.maintain_pool_after_ibd(true);
    assert!(
        !mp.pool_maintained(),
        "blocksonly must not start pool maintenance"
    );
}

/// A marked grandparent of another mark is under that mark. Deleting `!`
/// stops the single walk on the first new ancestor, so the grandparent is
/// listed. The child must not also be a header tip: that second walk reaches
/// the grandparent either way.
#[test]
fn chain_pin_a_marked_grandparent_is_not_a_tip() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time;
    let a = mine(gen, time.saturating_add(100), 1);
    hub.ensure_header(&a.header).unwrap();
    let b = mine(a.block_hash(), time.saturating_add(200), 2);
    hub.ensure_header(&b.header).unwrap();
    let c = mine(b.block_hash(), time.saturating_add(300), 3);
    hub.ensure_header(&c.header).unwrap();
    assert!(hub.note_failed_connect(a.block_hash()));
    assert!(hub.note_failed_connect(c.block_hash()));
    // `chaintips` walks every listed tip and then every mark. Leaving C as a
    // header tip walks it twice, and the second pass still reaches A when
    // `!` is gone. A mark that is not itself a tip is the one walk.
    hub.header_tips.write().unwrap().remove(&c.block_hash());
    let tips = hub.chaintips();
    assert!(
        tips.iter()
            .any(|t| t.hash == c.block_hash() && t.status == "invalid"),
        "the marked child is an invalid tip: {tips:?}"
    );
    assert!(
        !tips.iter().any(|t| t.hash == a.block_hash()),
        "the marked grandparent is under that tip: {tips:?}"
    );
}

/// Off a retarget boundary, bits that are not the pow limit are the answer.
/// `||` to `&&` ignores those bits and returns the cached parent walk.
#[test]
fn chain_pin_harder_bits_off_retarget_skip_the_cache() {
    let (_dir, hub) = tmp_hub();
    let limit = hub.params.pow_limit.to_compact_lossy();
    let interval = hub.params.difficulty_adjustment_interval();
    assert!(interval > 1, "height 1 must not be a retarget");
    let mut header = genesis_block(&hub.params).header;
    header.bits = CompactTarget::from_consensus(0x1d00ffff);
    header.prev_blockhash = BlockHash::from_byte_array([0xab; 32]);
    assert_ne!(header.bits, limit);
    let mut in_batch = HashMap::new();
    in_batch.insert(
        header.prev_blockhash.to_byte_array(),
        HeaderSyncNode {
            fk: Fk(0),
            header,
            height: Some(0),
            min_diff_walk: Some(limit),
        },
    );
    assert_eq!(hub.min_diff_walk_bits(&header, 1, &in_batch), header.bits);
}

/// Invalidating a tip that was already out of IBD does not start maintenance.
/// `&&` to `||` does, because the tip hash is present.
#[test]
fn chain_pin_invalidating_a_fresh_tip_does_not_maintain() {
    let (dir, hub) = tmp_hub();
    hub.confirm_empty_regtest(1).unwrap();
    assert!(!hub.in_ibd(), "a fresh tip has left IBD");
    let tip = hub.tip_hash().unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    hub.invalidate_block_inner(tip).unwrap();
    assert!(
        !mp.pool_maintained(),
        "leaving a fresh tip does not start pool maintenance"
    );
}

/// No outer template hold, so maintenance runs. Deleting `!` skips it.
#[test]
fn chain_pin_a_reorg_without_a_hold_maintains_the_pool() {
    let (dir, hub) = tmp_hub();
    hub.confirm_empty_regtest(1).unwrap();
    assert!(!hub.in_ibd(), "a fresh tip has left IBD");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    hub.finish_branch_reorg(BranchReorg::without_hold(), true);
    assert!(
        mp.pool_maintained(),
        "a reorg with no template hold maintains the pool"
    );
}

/// The RPC tip wait follows the job that is running. An empty body returns
/// while that job still holds the lane.
#[test]
fn chain_pin_rpc_tip_wait_blocks_until_the_job_finishes() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let (_dir, hub) = tmp_hub();
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let worker = thread::spawn(move || {
        rbitcoin_net::tip_accept::run_on_tip_accept(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
    });
    started_rx.recv().unwrap();
    let seen = rbitcoin_net::tip_accept::subscribe_wait_seen();
    let (id_tx, id_rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        id_tx.send(thread::current().id()).unwrap();
        hub.wait_tip_stable_for_rpc();
    });
    let id = id_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter started");
    assert!(
        rbitcoin_net::tip_accept::wait_seen_from(&seen, id, Duration::from_secs(2)),
        "wait_tip_stable_for_rpc did not observe the running job"
    );
    assert!(
        !waiter.is_finished(),
        "wait_tip_stable_for_rpc returned while a tip-accept job was running"
    );
    release_tx.send(()).unwrap();
    waiter.join().expect("wait");
    worker.join().expect("job");
}

/// A disconnect that fails before the tip moves leaves that block connected.
#[test]
fn chain_pin_a_stuck_disconnect_keeps_the_confirmed_mark() {
    let (_dir, hub) = tmp_hub();
    hub.confirm_empty_regtest(1).unwrap();
    let tip = hub.tip_hash().unwrap();
    let height = hub.tip_height().unwrap();
    assert!(hub.is_connected(&tip));
    hub.query
        .set_pruneheight(Some(Height(height)))
        .expect("prune height");
    let err = hub
        .disconnect_to(0)
        .expect_err("the tip block is inside the prune window");
    assert!(
        err.to_string().contains("pruned") || err.is_local_fault(),
        "{err}"
    );
    assert_eq!(hub.tip_height(), Some(height));
    assert!(
        hub.is_connected(&tip),
        "the tip did not move, so the block stays connected"
    );
}

#[cfg(debug_assertions)]
#[test]
fn generate_stops_before_the_fail_latch() {
    let (_dir, hub) = tmp_hub();
    let hub = Arc::new(hub);
    hub.generate_fail_before.store(1, Ordering::Relaxed);
    let err = hub
        .mine(2, ScriptBuf::from_bytes(vec![0x51]), vec![])
        .expect_err("the latch stops the second block");
    assert!(
        err.to_string()
            .contains("generate lost the tip during proof-of-work"),
        "{err}"
    );
    assert_eq!(hub.tip_height(), Some(1));
}

#[test]
fn remember_failed_accept_skips_not_found() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let missing = BlockHash::from_byte_array([0x11; 32]);
    hub.remember_failed_accept(missing, &NetError::Consensus("Block not found".into()));
    assert!(!hub.is_block_invalid(&missing));
    let marked = BlockHash::from_byte_array([0x22; 32]);
    hub.remember_failed_accept(marked, &NetError::Consensus("high-hash".into()));
    assert!(hub.is_block_invalid(&marked));
}

#[test]
fn prune_failed_stays_pending_when_the_file_cannot_write() {
    let (dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let h1 = BlockHash::from_byte_array([0x31; 32]);
    let h2 = BlockHash::from_byte_array([0x32; 32]);
    assert!(hub.note_failed_connect(h1));
    assert!(hub.note_failed_connect(h2));
    let marks = dir.path().join("block.invalid");
    std::fs::remove_file(&marks).unwrap();
    std::fs::create_dir(&marks).unwrap();
    run_on_tip_accept(|| hub.reconsider_block_inner(h1)).unwrap();
    assert!(!hub.is_block_invalid(&h1));
    assert!(hub.is_block_invalid(&h2));
    assert!(
        !hub.invalid_marks_on_disk(),
        "a failed prune write stays pending"
    );
    assert!(
        !hub.note_failed_connect(h2),
        "retry still cannot write while the path is a directory"
    );
}

/// Equal work and equal sequence is a tie. The candidate does not beat the
/// incumbent; `<=` would prefer it.
#[test]
fn held_branch_beats_equal_seq_does_not_prefer_the_candidate() {
    let w = Work::from_be_bytes([0u8; 32]);
    assert!(!held_branch_beats(w, false, 5, w, false, 5));
    assert!(held_branch_beats(w, false, 4, w, false, 5));
}

#[test]
fn chaintips_invalid_outranks_a_held_valid_headers_row() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let side = mine(gen, hub.tip_header().unwrap().time.saturating_add(1), 1);
    let hash = side.block_hash();
    hub.ensure_header(&side.header).unwrap();
    hub.fork_tips.write().unwrap().insert(hash);
    hub.note_invalid_block(hash);
    hub.hold_body(Arc::new(side), false);
    let status = hub
        .chaintips()
        .into_iter()
        .find(|t| t.hash == hash)
        .map(|t| t.status);
    assert_eq!(status, Some("invalid"));
}

#[test]
fn header_ancestry_stops_at_a_connected_parent() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let b1 = mine(gen, hub.tip_header().unwrap().time.saturating_add(1), 1);
    hub.accept_block(b1.clone()).unwrap();
    let child = mine(b1.block_hash(), b1.header.time.saturating_add(1), 2);
    hub.ensure_header(&child.header).unwrap();
    hub.note_invalid_block(b1.block_hash());
    let status = hub
        .chaintips()
        .into_iter()
        .find(|t| t.hash == child.block_hash())
        .map(|t| t.status);
    assert_eq!(status, Some("headers-only"));
    assert!(!hub.is_block_invalid(&child.block_hash()));
}

#[test]
fn precious_later_equal_work_held_tip_wins() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a1 = mine(gen, t0.saturating_add(1), 1);
    let a1_hash = a1.block_hash();
    hub.accept_block(a1).unwrap();
    let b1 = mine_distinct(gen, t0.saturating_add(2), 1, &[a1_hash]);
    let b1_hash = b1.block_hash();
    let c1 = mine_distinct(gen, t0.saturating_add(3), 1, &[a1_hash, b1_hash]);
    let c1_hash = c1.block_hash();
    assert!(matches!(
        hub.accept_received_block(b1).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    assert!(matches!(
        hub.accept_received_block(c1).unwrap(),
        AcceptOutcome::IgnoredWeaker
    ));
    *hub.precious.write().unwrap() = Some(c1_hash);
    let ranked = hub.best_held_branch().expect("held sides");
    assert_eq!(
        ranked.last().unwrap().block_hash(),
        c1_hash,
        "equal work prefers the precious held tip"
    );
    run_on_tip_accept(|| hub.invalidate_block_inner(a1_hash)).unwrap();
    assert_eq!(hub.tip_hash(), Some(c1_hash));
}

#[test]
fn check_block_proposal_allows_time_at_mtp() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    let mut block = hub.assemble_block_to_script(op_true, vec![]).unwrap();
    let mtp = hub.tip_header().unwrap().time;
    block.header.time = mtp;
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    assert_eq!(hub.check_block_proposal(&block), Ok(0));
    block.header.time = 0;
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);
    assert_eq!(
        hub.check_block_proposal(&block).unwrap_err(),
        "time-too-old"
    );
}

/// IBD look-ahead height is the last increasing anchor on the fast path.
/// A stale epoch, a decreasing walk, and a new invalid mark refuse the
/// publish. Refresh after an invalid ancestor keeps the proved prefix.
#[test]
fn ibd_header_publish_tracks_look_ahead_height() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let epoch0 = hub.ibd_header_epoch();
    assert_eq!(epoch0, IbdHeaderEpoch::default());
    let dummy_hi = BlockHash::from_byte_array([0x41; 32]);
    let dummy_lo = BlockHash::from_byte_array([0x42; 32]);
    assert_eq!(
        hub.publish_ibd_header_tip(epoch0, vec![(dummy_hi, 4), (dummy_lo, 3)]),
        None,
        "decreasing heights are not a walk"
    );
    assert_eq!(hub.best_header_height(), 0);
    assert_eq!(
        hub.publish_ibd_header_tip(epoch0, vec![(dummy_lo, 3), (dummy_hi, 9)]),
        Some(epoch0)
    );
    assert_eq!(hub.best_header_height(), 9);
    hub.refresh_header_report();
    assert_eq!(
        hub.best_header_height(),
        9,
        "a fast look-ahead stays without a dirty refresh"
    );
    assert_eq!(hub.publish_ibd_header_tip(epoch0, vec![]), Some(epoch0));
    assert_eq!(
        hub.best_header_height(),
        0,
        "empty same-epoch anchors clear the look-ahead"
    );

    let b1 = mine(gen, t0.saturating_add(1), 1);
    let b2 = mine(b1.block_hash(), t0.saturating_add(2), 2);
    let b3 = mine(b2.block_hash(), t0.saturating_add(3), 3);
    hub.accept_block(b1.clone()).unwrap();
    hub.ensure_header(&b2.header).unwrap();
    hub.ensure_header(&b3.header).unwrap();
    assert_eq!(hub.best_header_height(), 3);
    let s2 = mine_distinct(
        b1.block_hash(),
        t0.saturating_add(20),
        2,
        &[b2.block_hash()],
    );
    hub.ensure_header(&s2.header).unwrap();
    hub.note_invalid_block(s2.block_hash());
    let epoch_side = hub.ibd_header_epoch();
    assert_eq!(
        hub.publish_ibd_header_tip(
            epoch_side,
            vec![
                (b1.block_hash(), 1),
                (b2.block_hash(), 2),
                (b3.block_hash(), 3)
            ]
        ),
        None,
        "a new invalid mark needs a refresh"
    );
    hub.refresh_header_report();
    assert_eq!(
        hub.best_header_height(),
        3,
        "an off-walk invalid leaves the walk"
    );
    let look = BlockHash::from_byte_array([0x43; 32]);
    assert_eq!(
        hub.publish_ibd_header_tip(
            epoch_side,
            vec![
                (b1.block_hash(), 1),
                (b2.block_hash(), 2),
                (b3.block_hash(), 3),
                (look, 8)
            ]
        ),
        Some(epoch_side),
        "extending a fully proved walk is the reusable fast path"
    );
    assert_eq!(hub.best_header_height(), 8);

    hub.note_invalid_block(b2.block_hash());
    let epoch1 = hub.ibd_header_epoch();
    assert_ne!(epoch1, epoch0);
    assert_ne!(epoch1, IbdHeaderEpoch::default());
    assert_eq!(hub.publish_ibd_header_tip(epoch0, vec![]), None);
    assert_eq!(
        hub.publish_ibd_header_tip(epoch1, vec![(b1.block_hash(), 1), (b3.block_hash(), 3)]),
        None,
        "a new invalid mark needs a refresh, not the fast path"
    );
    hub.refresh_header_report();
    assert_eq!(
        hub.best_header_height(),
        1,
        "the proved prefix stops below the invalid ancestor"
    );
    assert_eq!(
        hub.publish_ibd_header_tip(epoch1, vec![(b1.block_hash(), 1)]),
        Some(epoch1),
        "a prefix of the last walk reuses the proof"
    );
    assert_eq!(hub.best_header_height(), 1);
    let other = BlockHash::from_byte_array([0x44; 32]);
    assert_eq!(
        hub.publish_ibd_header_tip(epoch1, vec![(other, 1)]),
        None,
        "an unrelated walk is not the reusable prefix"
    );
    assert_eq!(hub.best_header_height(), 1);
    let b2_child = mine(b2.block_hash(), t0.saturating_add(4), 4);
    hub.ensure_header(&b2_child.header).unwrap();
    assert_eq!(
        hub.best_header_height(),
        1,
        "a header whose parent is invalid does not raise the proved height"
    );
    hub.ensure_header(&b2.header).unwrap();
    assert_eq!(
        hub.best_header_height(),
        1,
        "re-submitting an invalid header with a connected parent does not raise the proved height"
    );
}

/// Fast publish is same-epoch with no invalid marks, or a reusable prefix
/// after an invalid mark.
#[test]
fn ibd_header_publish_fast_path_is_epoch_or_reusable() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let epoch0 = hub.ibd_header_epoch();
    let look = BlockHash::from_byte_array([0x51; 32]);
    assert_eq!(
        hub.publish_ibd_header_tip(epoch0, vec![(look, 4)]),
        Some(epoch0),
        "same epoch and empty invalid is the fast path"
    );
    assert_eq!(hub.best_header_height(), 4);

    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let b1 = mine(gen, t0.saturating_add(1), 1);
    hub.ensure_header(&b1.header).unwrap();
    let side = mine_distinct(gen, t0.saturating_add(20), 1, &[b1.block_hash()]);
    hub.ensure_header(&side.header).unwrap();
    hub.note_invalid_block(side.block_hash());
    let epoch1 = hub.ibd_header_epoch();
    assert_ne!(epoch1, epoch0);
    let walk = vec![(b1.block_hash(), 1)];
    assert_eq!(
        hub.publish_ibd_header_tip(epoch1, walk.clone()),
        None,
        "a new invalid mark is not the epoch-empty fast path"
    );
    hub.refresh_header_report();
    assert_eq!(
        hub.publish_ibd_header_tip(epoch1, walk),
        Some(epoch1),
        "a proved walk is the reusable fast path"
    );
}

/// Reconsider of a losing fork parks the leaf, not an ancestor under it.
#[test]
fn reconsider_losing_fork_parks_only_the_leaf() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a1 = mine(gen, t0 + 1, 1);
    let a1_hash = a1.block_hash();
    hub.accept_block(a1).unwrap();
    let c2 = mine(a1_hash, t0 + 2, 2);
    let c2_hash = c2.block_hash();
    hub.accept_block(c2).unwrap();
    let c3 = mine(c2_hash, t0 + 3, 3);
    let c3_hash = c3.block_hash();
    hub.accept_block(c3).unwrap();
    let mut b = vec![a1_hash];
    for h in 2..=4u32 {
        let block = mine(b[b.len() - 1], t0 + 10 + h, h);
        b.push(block.block_hash());
        let _ = hub.accept_received_block(block);
    }
    run_on_tip_accept(|| hub.invalidate_block_inner(c2_hash)).unwrap();
    assert_eq!(hub.tip_hash(), Some(b[3]));
    run_on_tip_accept(|| hub.reconsider_block_inner(c2_hash)).unwrap();
    assert_eq!(hub.tip_hash(), Some(b[3]));
    let status = |h: BlockHash| {
        hub.chaintips()
            .into_iter()
            .find(|t| t.hash == h)
            .map(|t| t.status)
    };
    assert_eq!(status(c3_hash), Some("valid-fork"));
    assert_ne!(
        status(c2_hash),
        Some("valid-fork"),
        "an ancestor under a parked leaf is not a fork tip"
    );
    let forks: Vec<BlockHash> = hub.fork_tips.read().unwrap().iter().collect();
    assert!(
        forks.contains(&c3_hash),
        "leaf must stay a fork tip: {forks:?}"
    );
    assert!(
        !forks.contains(&c2_hash),
        "an ancestor under a parked leaf is not itself a fork tip: {forks:?}"
    );
}

/// A heavier time-reject fork is tried once and is not a mark. The next
/// most-work valid fork still connects.
#[test]
fn invalidate_skips_a_time_reject_heavier_fork() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a1 = mine(gen, t0 + 1, 1);
    let a1_hash = a1.block_hash();
    hub.accept_block(a1).unwrap();
    let a2 = mine(a1_hash, t0 + 2, 2);
    let a2_hash = a2.block_hash();
    hub.accept_block(a2).unwrap();
    let a3 = mine(a2_hash, t0 + 3, 3);
    hub.accept_block(a3).unwrap();
    let mut late = Vec::new();
    let mut prev = a1_hash;
    for h in 2..=4u32 {
        let b = mine(prev, 1, h);
        prev = b.block_hash();
        late.push(prev);
        let _ = hub.accept_received_block(b);
    }
    let v2 = mine_distinct(a1_hash, t0 + 20, 2, &late);
    let v2_hash = v2.block_hash();
    let _ = hub.accept_received_block(v2);
    run_on_tip_accept(|| hub.invalidate_block_inner(a2_hash)).unwrap();
    assert_eq!(hub.tip_hash(), Some(v2_hash));
    assert!(!hub.is_block_invalid(&late[2]));
}

/// Equal-work precious at the same height reorgs. The new tip is not held.
#[test]
fn precious_equal_height_received_block_is_not_held() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a1 = mine(gen, t0 + 1, 1);
    let a1_hash = a1.block_hash();
    hub.accept_block(a1).unwrap();
    let b1 = mine_distinct(gen, t0 + 2, 1, &[a1_hash]);
    let b1_hash = b1.block_hash();
    *hub.precious.write().unwrap() = Some(b1_hash);
    let out = hub.accept_received_block(b1).unwrap();
    assert!(
        matches!(out, AcceptOutcome::Accepted { height: 1 }),
        "equal work at the same height follows precious: {out:?}"
    );
    assert_eq!(hub.tip_hash(), Some(b1_hash));
    assert!(
        hub.held_body(&b1_hash).is_none(),
        "a connected equal-height tip is not held"
    );
}

/// A zero-target held child cannot be ranked. Invalidate still connects the
/// valid parent and does not return that consensus skip as a fault.
#[test]
fn zero_target_held_child_does_not_fail_invalidate() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a1 = mine(gen, t0 + 1, 1);
    let a1_hash = a1.block_hash();
    hub.accept_block(a1).unwrap();
    let parent = mine_distinct(gen, t0 + 2, 1, &[a1_hash]);
    let p = parent.block_hash();
    let mut child = mine_distinct(p, t0 + 3, 2, &[]);
    child.header.bits = CompactTarget::from_consensus(0);
    hub.hold_body(Arc::new(parent), false);
    hub.hold_body(Arc::new(child), false);
    run_on_tip_accept(|| hub.invalidate_block_inner(a1_hash)).unwrap();
    assert_eq!(hub.tip_hash(), Some(p));
}

/// A store fault while ActivateBestChain connects a side branch is not a
/// block verdict.
#[test]
fn activate_best_side_branch_store_fault_is_not_a_failed_block() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let b1 = mine(gen, t0 + 1, 1);
    let b1_hash = b1.block_hash();
    hub.hold_body(Arc::new(b1), false);
    let dummy = mine_distinct(gen, t0 + 2, 1, &[b1_hash]);
    let dummy_hash = dummy.block_hash();
    hub.hold_body(Arc::new(dummy), false);
    hub.query.fail_next_header_read_cancelled();
    let err = run_on_tip_accept(|| hub.invalidate_block_inner(dummy_hash))
        .expect_err("a cancelled header read while activating the other held tip is a store fault");
    assert!(err.is_local_fault(), "{err}");
    assert!(
        !hub.is_block_invalid(&b1_hash),
        "a store fault on the side branch is not a block verdict"
    );
}

/// T1: two equal-work siblings are scripted together and exactly one becomes
/// the tip. The held sibling is discovered before its own lane job runs.
#[test]
fn equal_work_sibling_pair_connects_exactly_one_tip() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t = 1_700_000_000u32;
    let b1 = mine(gen, t, 1);
    hub.accept_block(b1.clone()).unwrap();
    let mut prev = b1.block_hash();
    for h in 2..=102u32 {
        let b = mine(prev, t.saturating_add(h), h);
        hub.accept_block(b.clone()).unwrap();
        prev = b.block_hash();
    }
    // Two siblings at 103, each with a real script job: spend a mature
    // OP_TRUE coinbase. The height 2 and 3 coinbases mature at 103.
    let out2 = hub.block_at_height(2).unwrap().expect("height 2");
    let out3 = hub.block_at_height(3).unwrap().expect("height 3");
    let a = spend_block(prev, t.saturating_add(103), 103, coinbase_out(&out2));
    let b = spend_block(prev, t.saturating_add(104), 103, coinbase_out(&out3));
    assert_eq!(a.header.prev_blockhash, b.header.prev_blockhash);
    // Park the sibling before the first accept so the pair path sees it.
    hub.hold_unconnected_body(b.clone());
    let out = hub.accept_received_block(a.clone()).unwrap();
    assert!(
        matches!(
            out,
            AcceptOutcome::Accepted { .. } | AcceptOutcome::IgnoredWeaker
        ),
        "one of the pair wins: {out:?}"
    );
    let (won, lost) = if hub.tip_hash() == Some(a.block_hash()) {
        (a.clone(), b.clone())
    } else {
        (b.clone(), a.clone())
    };
    assert_eq!(hub.tip_height(), Some(103));
    assert_eq!(hub.tip_hash(), Some(won.block_hash()));
    assert!(!hub.is_connected(&lost.block_hash()));
    assert!(hub.held_body(&lost.block_hash()).is_some());
    // The loser's own job reports a lost equal-work race and moves nothing.
    let out_lost = hub.accept_received_block(lost.clone()).unwrap();
    assert!(
        matches!(out_lost, AcceptOutcome::IgnoredWeaker),
        "{out_lost:?}"
    );
    assert_eq!(hub.tip_hash(), Some(won.block_hash()));
    // A child of the winner must connect. A stale loser plan left in
    // `ConfirmParentCache` at 103 makes its parent MTP/bits lookup bind the
    // loser and reject the child.
    let child = mine(won.block_hash(), t.saturating_add(105), 104);
    let out_c = hub.accept_received_block(child.clone()).unwrap();
    assert!(
        matches!(out_c, AcceptOutcome::Accepted { height: 104 }),
        "{out_c:?}"
    );
    assert_eq!(hub.tip_hash(), Some(child.block_hash()));
}

/// P2PK needs a signature; an empty scriptSig fails the script stage.
fn p2pk_requires_sig() -> ScriptBuf {
    let mut v = vec![0x21, 0x02];
    v.extend([0x01u8; 32]);
    v.push(0xac);
    ScriptBuf::from_bytes(v)
}

/// T1: a one-job, script-invalid sibling must not abort the pair or mark the
/// honest block invalid. The valid sibling wins and the bad hash is marked.
#[test]
fn pair_script_invalid_sibling_loses_and_is_marked() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t = 1_700_000_000u32;
    let mature = rbitcoin_consensus::mine_regtest_paying(gen, t, 1, p2pk_requires_sig(), vec![]);
    hub.accept_block(mature.clone()).unwrap();
    let mut prev = mature.block_hash();
    for h in 2..=101u32 {
        let b = mine(prev, t.saturating_add(h), h);
        hub.accept_block(b.clone()).unwrap();
        prev = b.block_hash();
    }
    // Empty scriptSig against P2PK: one script job, it fails inline.
    let bad = spend_block(prev, t.saturating_add(102), 102, coinbase_out(&mature));
    let good = mine(prev, t.saturating_add(102), 102);
    hub.hold_unconnected_body(good.clone());
    let out = hub.accept_received_block(bad.clone()).unwrap();
    assert!(matches!(out, AcceptOutcome::IgnoredWeaker), "{out:?}");
    assert_eq!(hub.tip_hash().unwrap(), good.block_hash());
    assert!(
        hub.is_block_invalid(&bad.block_hash()),
        "the script-invalid sibling is marked, not the honest block"
    );
    assert!(
        hub.held_body(&bad.block_hash()).is_none(),
        "an invalid pair loser is not re-parked"
    );
    assert!(!hub.is_connected(&bad.block_hash()));
    let child = mine(good.block_hash(), t.saturating_add(103), 103);
    assert!(matches!(
        hub.accept_received_block(child.clone()).unwrap(),
        AcceptOutcome::Accepted { height: 103 }
    ));
}

/// T3: a heavier held branch whose first block fails scripts must not strand
/// the valid tip child. The branch is recorded and the child connects.
#[test]
fn failed_heavier_branch_does_not_strand_the_tip_child() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t = 1_700_000_000u32;
    let mature = rbitcoin_consensus::mine_regtest_paying(gen, t, 1, p2pk_requires_sig(), vec![]);
    hub.accept_block(mature.clone()).unwrap();
    let mut prev = mature.block_hash();
    for h in 2..=101u32 {
        let b = mine(prev, t.saturating_add(h), h);
        hub.accept_block(b.clone()).unwrap();
        prev = b.block_hash();
    }
    let fork = hub.block_at_height(100).unwrap().expect("height 100");
    // Three-block branch from height 100; the first block's spend has an
    // empty scriptSig against P2PK, so the branch fails at its first connect.
    let q1 = spend_block(
        fork.block_hash(),
        t.saturating_add(101),
        101,
        coinbase_out(&mature),
    );
    let q2 = mine(q1.block_hash(), t.saturating_add(102), 102);
    let q3 = mine(q2.block_hash(), t.saturating_add(103), 103);
    hub.hold_unconnected_body(q1.clone());
    hub.hold_unconnected_body(q2.clone());
    hub.hold_unconnected_body(q3);
    // A non-coinbase child: `held_heavier_branch` only runs above one tx.
    // Spend an OP_TRUE coinbase (height 2, mature at 102), not the P2PK one.
    let op_true_mature = hub.block_at_height(2).unwrap().expect("height 2");
    let child = spend_block(
        prev,
        t.saturating_add(102),
        102,
        coinbase_out(&op_true_mature),
    );
    let out = hub.accept_received_block(child.clone()).unwrap();
    assert!(
        matches!(out, AcceptOutcome::Accepted { height: 102 }),
        "the child connects after the failed preemption: {out:?}"
    );
    assert_eq!(hub.tip_hash().unwrap(), child.block_hash());
    assert!(hub.is_block_invalid(&q1.block_hash()));
}

/// T3: a valid heavier held branch connects before the tip child. The child
/// is parked and its caller is told it did not win.
#[test]
fn valid_heavier_branch_wins_before_the_tip_child() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t = 1_700_000_000u32;
    let b1 = mine(gen, t, 1);
    hub.accept_block(b1.clone()).unwrap();
    let mut prev = b1.block_hash();
    for h in 2..=101u32 {
        let b = mine(prev, t.saturating_add(h), h);
        hub.accept_block(b.clone()).unwrap();
        prev = b.block_hash();
    }
    let fork = hub.block_at_height(100).unwrap().expect("height 100");
    let q1 = mine(fork.block_hash(), t.saturating_add(101), 101);
    let q2 = mine(q1.block_hash(), t.saturating_add(102), 102);
    let q3 = mine(q2.block_hash(), t.saturating_add(103), 103);
    hub.hold_unconnected_body(q1.clone());
    hub.hold_unconnected_body(q2);
    hub.hold_unconnected_body(q3.clone());
    // A non-coinbase child so the preemption runs.
    let out2 = hub.block_at_height(2).unwrap().expect("height 2");
    let child = spend_block(prev, t.saturating_add(102), 102, coinbase_out(&out2));
    let out = hub.accept_received_block(child.clone()).unwrap();
    assert!(matches!(out, AcceptOutcome::IgnoredWeaker), "{out:?}");
    assert_eq!(hub.tip_hash(), Some(q3.block_hash()));
    assert_eq!(hub.tip_height(), Some(103));
    assert!(!hub.is_connected(&child.block_hash()));
    assert!(hub.held_body(&child.block_hash()).is_some());
}

/// The pair winner can fail its write with no index wave. The loser was
/// unpublished for that write; the promotion must re-publish it and finish,
/// not wait for chunks no worker can claim. The loser carries many script
/// jobs so an unclaimed chunk remains when it is withdrawn.
#[test]
fn pair_winner_write_failure_promotes_an_unpublished_loser() {
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    hub.confirm_empty_regtest(101).unwrap();
    let op_true = ScriptBuf::from_bytes(vec![0x51]);
    // A fan-out at 102 gives the held sibling many one-input script jobs.
    let mut fan = mature_spend_tx(&hub, 1);
    fan.output = (0..8000u32)
        .map(|_| TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: op_true.clone(),
        })
        .collect();
    let fan_txid = fan.compute_txid();
    let fan_block = hub
        .assemble_block_to_script(op_true.clone(), vec![fan])
        .unwrap();
    hub.accept_block(fan_block).unwrap();
    let h = hub.tip_height().unwrap().saturating_add(1);
    // B: 8000 one-input OP_TRUE spends. Its wave has more chunks than the
    // pool has workers, so withdrawing it without a re-publish hangs.
    let spends: Vec<Transaction> = (0..8000u32)
        .map(|vout| Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: fan_txid,
                    vout,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::new(),
            }],
            output: vec![TxOut {
                value: Amount::from_sat(1),
                script_pubkey: op_true.clone(),
            }],
        })
        .collect();
    let good = hub
        .assemble_block_to_script(op_true.clone(), spends)
        .unwrap();
    // A: coinbase-only (no script wave) with an overpaid coinbase. It wins
    // the race at once, then fails the write on `bad-cb-amount`.
    let mut bad = hub.assemble_block_to_script(op_true, vec![]).unwrap();
    let subsidy = rbitcoin_consensus::block_subsidy(h, &hub.params) as u64;
    bad.txdata[0].output[0].value = Amount::from_sat(subsidy.saturating_add(1));
    bad.header.merkle_root = bad.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut bad.header);
    assert_eq!(bad.header.prev_blockhash, good.header.prev_blockhash);
    hub.hold_unconnected_body(good.clone());
    let out = hub.accept_received_block(bad.clone()).unwrap();
    assert!(matches!(out, AcceptOutcome::IgnoredWeaker), "{out:?}");
    assert_eq!(hub.tip_hash(), Some(good.block_hash()));
    assert!(hub.is_block_invalid(&bad.block_hash()));
    assert!(hub.held_body(&bad.block_hash()).is_none());
}

/// A side block held as a body (a `submitblock` that lost a race) gets its
/// header row when its parent has one. A peer that extends it then sends a
/// header that connects, instead of one the store refused as "header parent
/// unknown", which scored and disconnected the honest sender (#2090). A held
/// orphan has no row, so a header built on it is unconnecting, not scored.
#[test]
fn held_body_has_a_header_row_and_a_held_orphan_does_not() {
    use rbitcoin_net::peer::{
        header_announcement_connects, header_is_stored, persist_pending_header_path,
    };
    let (_dir, hub) = tmp_hub();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let a = mine(gen, t0.saturating_add(1), 1);
    hub.accept_block(a.clone()).unwrap();
    let b = mine_distinct(gen, t0.saturating_add(2), 1, &[a.block_hash()]);
    hub.hold_body(Arc::new(b.clone()), false);
    assert!(
        header_is_stored(&hub, &b.block_hash()),
        "held side block has a row"
    );

    let c = mine(b.block_hash(), t0.saturating_add(3), 2);
    let pending: HashMap<BlockHash, Header> = [(c.block_hash(), c.header)].into();
    assert!(header_announcement_connects(
        &hub,
        &pending,
        c.header.prev_blockhash
    ));
    persist_pending_header_path(&hub, &pending, c.block_hash())
        .expect("the child of a held body connects");
    assert!(
        header_is_stored(&hub, &c.block_hash()),
        "child header written"
    );

    // An orphan: its parent has no row and is not held.
    let missing = mine_distinct(
        gen,
        t0.saturating_add(4),
        1,
        &[a.block_hash(), b.block_hash()],
    );
    let orphan = mine(missing.block_hash(), t0.saturating_add(5), 2);
    hub.hold_body(Arc::new(orphan.clone()), false);
    assert!(hub.held_body(&orphan.block_hash()).is_some());
    assert!(
        !hub.knows_header(&orphan.block_hash()),
        "a held orphan has no row"
    );
    let d = mine(orphan.block_hash(), t0.saturating_add(6), 3);
    let pending: HashMap<BlockHash, Header> = [(d.block_hash(), d.header)].into();
    assert!(
        !header_announcement_connects(&hub, &pending, d.header.prev_blockhash),
        "a header on a held orphan is unconnecting"
    );
}

#[test]
fn trim_prealloc_for_tip_waits_for_connect_lock_and_tightens_store() {
    let (dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    hub.ensure_genesis().unwrap();
    let four = 4 * 1024 * 1024u64;
    hub.query
        .store()
        .txs
        .body
        .body
        .ensure_capacity_grow(four)
        .unwrap();
    hub.query
        .store()
        .headers
        .body
        .ensure_capacity_grow(four)
        .unwrap();

    let store_dir = dir.path().to_path_buf();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_bg = std::sync::Arc::clone(&done);
    let hub_bg = std::sync::Arc::clone(&hub);
    let guard = hub.connect_lock.lock().unwrap();
    let worker = std::thread::spawn(move || {
        let released = hub_bg.trim_prealloc_for_tip(true).unwrap();
        done_bg.store(true, std::sync::atomic::Ordering::Release);
        released
    });
    #[cfg(debug_assertions)]
    {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while hub.connect_lock_waiters_for_tests() == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "trim_prealloc_for_tip did not contend on connect_lock"
            );
            std::thread::yield_now();
        }
    }
    assert!(
        !done.load(std::sync::atomic::Ordering::Acquire),
        "trim_prealloc_for_tip completed while connect_lock was held"
    );
    assert_eq!(
        std::fs::metadata(store_dir.join("txout.body"))
            .unwrap()
            .len(),
        four
    );
    drop(guard);

    let released = worker.join().unwrap();
    assert!(released > 7 * 1024 * 1024, "released={released}");
    assert!(
        std::fs::metadata(store_dir.join("txout.body"))
            .unwrap()
            .len()
            < 64 * 1024
    );
    assert!(
        std::fs::metadata(store_dir.join("header.body"))
            .unwrap()
            .len()
            < 64 * 1024
    );
    hub.query
        .store()
        .txs
        .body
        .body
        .ensure_capacity_grow(four)
        .unwrap();
    assert_eq!(
        std::fs::metadata(store_dir.join("txout.body"))
            .unwrap()
            .len(),
        four + (1 << 20)
    );
}

#[test]
fn flush_for_shutdown_waits_for_connect_lock() {
    let (dir, hub) = tmp_hub();
    let hub = std::sync::Arc::new(hub);
    hub.ensure_genesis().unwrap();
    let four = 4 * 1024 * 1024u64;
    hub.query
        .store()
        .txs
        .body
        .body
        .ensure_capacity_grow(four)
        .unwrap();

    let store_dir = dir.path().to_path_buf();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_bg = std::sync::Arc::clone(&done);
    let hub_bg = std::sync::Arc::clone(&hub);
    let guard = hub.connect_lock.lock().unwrap();
    let worker = std::thread::spawn(move || {
        hub_bg.flush_for_shutdown().unwrap();
        done_bg.store(true, std::sync::atomic::Ordering::Release);
    });
    #[cfg(debug_assertions)]
    {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while hub.connect_lock_waiters_for_tests() == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "flush_for_shutdown did not contend on connect_lock"
            );
            std::thread::yield_now();
        }
    }
    assert!(
        !done.load(std::sync::atomic::Ordering::Acquire),
        "flush_for_shutdown completed while connect_lock was held"
    );
    assert_eq!(
        std::fs::metadata(store_dir.join("txout.body"))
            .unwrap()
            .len(),
        four
    );
    drop(guard);

    worker.join().unwrap();
    assert!(
        std::fs::metadata(store_dir.join("txout.body"))
            .unwrap()
            .len()
            < 64 * 1024
    );
    assert!(matches!(
        hub.ensure_genesis_inner(),
        Err(NetError::Cancelled)
    ));
}

/// Connect `block` on `tip-accept` and return the `tip: slow connect` lines
/// it logged there.
#[cfg(debug_assertions)]
fn slow_connect_lines(hub: Arc<ChainHub>, block: Block) -> Vec<String> {
    rbitcoin_net::tip_accept::run_on_tip_accept(move || {
        rbitcoin_log::capture_logs(true);
        let _ = rbitcoin_log::take_logs();
        let accepted = hub.accept_incoming(Arc::new(block), false, false);
        let lines = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        assert!(accepted.is_ok(), "{accepted:?}");
        lines
            .into_iter()
            .filter(|(_, line)| line.contains("tip: slow connect"))
            .map(|(level, line)| {
                assert_eq!(level, rbitcoin_log::Level::Info, "{line}");
                line
            })
            .collect()
    })
}

/// A connect of at least `SLOW_CONNECT_LOG` logs one info line with its
/// height, hash and phase times. A quick connect logs none.
#[cfg(debug_assertions)]
#[test]
fn a_slow_connect_logs_its_phases_and_a_quick_one_does_not() {
    use std::time::Duration;
    let (_dir, hub) = tmp_hub();
    let hub = hub.into_arc();
    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let now = hub.clock.now_secs() as u32;
    let quick = slow_connect_lines(Arc::clone(&hub), mine(gen, now, 1));
    assert!(quick.is_empty(), "a quick connect logged {quick:?}");

    let block = mine(hub.tip_hash().unwrap(), now + 1, 2);
    let hash = block.block_hash();
    hub.test_park.arm(ParkAt::ConnectBeforeStrip);
    let bg = Arc::clone(&hub);
    let connect = std::thread::spawn(move || slow_connect_lines(bg, block));
    assert!(hub.test_park.wait_parked(Duration::from_secs(10)));
    std::thread::sleep(SLOW_CONNECT_LOG + Duration::from_millis(100));
    hub.test_park.release();
    let slow = connect.join().unwrap();
    assert_eq!(slow.len(), 1, "{slow:?}");
    let line = &slow[0];
    let prefix = format!("tip: slow connect height=2 hash={hash} total_ms=");
    assert!(line.starts_with(&prefix), "{line}");
    let field = |name: &str| -> u64 {
        let at = line
            .find(&format!(" {name}="))
            .unwrap_or_else(|| panic!("{name}: {line}"));
        line[at + name.len() + 2..]
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    let total = field("total_ms");
    assert!(total >= SLOW_CONNECT_LOG.as_millis() as u64, "{line}");
    let parts = [
        "script_ms",
        "write_ms",
        "sh_collect_ms",
        "strip_ms",
        "other_ms",
    ];
    let sum: u64 = parts.iter().map(|p| field(p)).sum();
    assert!(sum <= total && total - sum <= parts.len() as u64, "{line}");
    assert!(
        field("other_ms") >= SLOW_CONNECT_LOG.as_millis() as u64,
        "the park: {line}"
    );
    assert_eq!(field("compact_ms"), 0, "no pool, no compaction: {line}");
}

/// A strip that compacts the pool names the compaction's wall time in
/// `compact_ms`, inside `strip_ms`. The compaction is held past the bound
/// by the store's test delay, so the connect is slow because of it.
#[cfg(debug_assertions)]
#[test]
fn a_slow_compaction_in_the_strip_shows_as_compact_ms() {
    use std::time::Duration;
    let (dir, hub) = tmp_hub();
    let hub = hub.into_arc();
    hub.ensure_genesis().unwrap();
    let mp_dir = dir.path().join("mp");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(mp_dir.clone(), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let gen = hub.tip_hash().unwrap();
    let now = hub.clock.now_secs() as u32;
    hub.accept_block(mine(gen, now, 1)).unwrap();
    hub.confirm_empty_regtest(100).unwrap();
    assert!(mp.pool_maintained());
    let spend = mature_spend_tx(&hub, 1);
    let txid = spend.compute_txid();
    mp.admit(&spend).expect("mature coinbase spend");
    let prev = hub.tip_hash().unwrap();
    let time = hub.tip_header().unwrap().time.saturating_add(1);
    let height = hub.tip_height().unwrap().saturating_add(1);
    let block = rbitcoin_consensus::mine_regtest_paying(
        prev,
        time,
        height,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![spend],
    );
    // The strip leaves one dead row and no live one, so it compacts.
    let delay = SLOW_CONNECT_LOG + Duration::from_millis(100);
    rbitcoin_mempool::store::delay_next_mempool_compact(&mp_dir, delay);
    let slow = slow_connect_lines(Arc::clone(&hub), block);
    assert!(!mp.contains(&txid));
    assert_eq!(mp.lock_read().compact_stats().runs, 1);
    assert_eq!(slow.len(), 1, "{slow:?}");
    let line = &slow[0];
    let field = |name: &str| -> u64 {
        let at = line
            .find(&format!(" {name}="))
            .unwrap_or_else(|| panic!("{name}: {line}"));
        line[at + name.len() + 2..]
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    let compact = field("compact_ms");
    assert!(compact >= delay.as_millis() as u64, "{line}");
    assert!(field("strip_ms") >= compact, "{line}");
    let total = field("total_ms");
    let named: u64 = [
        "script_ms",
        "write_ms",
        "sh_collect_ms",
        "strip_ms",
        "other_ms",
    ]
    .iter()
    .map(|p| field(p))
    .sum();
    assert!(
        named <= total && total - named <= 5,
        "compact_ms is inside strip_ms: {line}"
    );
}

/// The line only exists at or past the bound, and its field order is fixed
/// for greps.
#[test]
fn slow_connect_line_starts_at_the_bound() {
    let bound = SLOW_CONNECT_LOG.as_nanos() as u64;
    let c = |total_ns| SlowConnect {
        height: 7,
        hash: BlockHash::all_zeros(),
        total_ns,
        script_ns: 1_000_000_000,
        write_ns: 1_500_000_000,
        sh_collect_ns: 200_000_000,
        strip_ns: 100_000_000,
        compact_ns: 60_000_000,
    };
    assert_eq!(slow_connect_line(&c(bound - 1)), None);
    assert_eq!(
        slow_connect_line(&c(bound)).as_deref(),
        Some(
            "tip: slow connect height=7 hash=0000000000000000000000000000000000000000000000000000000000000000 \
             total_ms=3000 script_ms=1000 write_ms=1500 sh_collect_ms=200 strip_ms=100 \
             compact_ms=60 other_ms=200"
        )
    );
}
