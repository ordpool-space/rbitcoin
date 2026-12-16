//! Short regtest IBD smoke: seed node with a few blocks, peer catch-up via
//! [`P2PNode::sync`]. Hits the main IBD loop, archive pipeline, confirm engine,
//! peer_io, and dial/events paths without live datadirs.
use rbitcoin_ibd::ibd::IbdConfig;
use rbitcoin_net::service::P2PNode;

use bitcoin::hashes::Hash;
use bitcoin::{Block, BlockHash};
use rbitcoin_consensus::{ChainParams, Milestone};

use rbitcoin_query::Query;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn tmp_dir(label: &str) -> rbitcoin_store::testutil::TempDir {
    rbitcoin_store::testutil::TempDir::labeled(label).unwrap()
}

fn mine(prev: BlockHash, time: u32, height: u32) -> Block {
    rbitcoin_consensus::mine_empty_regtest(prev, time, height)
}

async fn start_node(dir: &std::path::Path) -> P2PNode {
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    P2PNode::start(
        "127.0.0.1:0".parse().unwrap(),
        q,
        ChainParams::regtest(),
        Milestone::NONE,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .expect("listen")
}

fn seed_chain(node: &P2PNode, blocks: u32) {
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    node.ingest_block(genesis.clone()).unwrap();
    let mut tip = genesis.block_hash();
    let mut time = genesis.header.time;
    for h in 1..=blocks {
        let b = mine(tip, time + 600, h);
        tip = b.block_hash();
        time = b.header.time;
        node.ingest_block(b).unwrap();
    }
}

/// Cancel flag exits IBD cooperatively without hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ibd_cancellable_exits_when_flag_set() {
    let seed_dir = tmp_dir("seed-cancel");
    let peer_dir = tmp_dir("peer-cancel");

    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 4);

    let peer = start_node(&peer_dir).await;
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_c = cancel.clone();
    // Flip cancel after a short delay so dial/handshake may start.
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel_c.store(true, Ordering::SeqCst);
    });
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    // Cancelled IBD should return Ok (partial) or complete if race finishes first.
    let _ = rbitcoin_ibd::sync_cancellable(
        &peer,
        &[rbitcoin_net::NetAddr::Ip(seed.local_addr)],
        cfg,
        Some(cancel),
    )
    .await;

    seed.shutdown().await;
    peer.shutdown().await;
}

/// At genesis the coordinator can drain received work without finishing IBD.
#[tokio::test(flavor = "current_thread")]
async fn tip_reads_follow_the_live_coordinator_at_genesis() {
    use rbitcoin_net::NetError;

    let seed_dir = tmp_dir("tip-read-seed");
    let peer_dir = tmp_dir("tip-read-peer");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 0);
    let peer = start_node(&peer_dir).await;
    peer.hub.enable_rpc_wait_received_blocks();
    let cancel = Arc::new(AtomicBool::new(false));
    let targets = [rbitcoin_net::NetAddr::Ip(seed.local_addr)];
    let sync = rbitcoin_ibd::sync_cancellable(
        &peer,
        &targets,
        IbdConfig::for_test(),
        Some(Arc::clone(&cancel)),
    );
    let read = async {
        while !peer.hub.query.confirm_write_attached() {
            tokio::task::yield_now().await;
        }
        // The coordinator shares this task and cannot answer until we yield.
        assert!(matches!(
            peer.hub.wait_received_tip_for_rpc(Duration::ZERO),
            Err(NetError::Timeout)
        ));
        let hub = Arc::clone(&peer.hub);
        tokio::task::spawn_blocking(move || hub.wait_received_tip_for_rpc(Duration::from_secs(5)))
            .await
            .unwrap()
            .expect("idle coordinator must acknowledge the read");
        cancel.store(true, Ordering::SeqCst);
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        let (result, ()) = tokio::join!(sync, read);
        result.expect("cooperative cancellation");
    })
    .await
    .expect("genesis sync");
    assert!(matches!(
        peer.hub.wait_received_tip_for_rpc(Duration::ZERO),
        Err(NetError::Cancelled)
    ));
    peer.hub.resume_rpc_tip_reads_for_follow();
    peer.hub
        .wait_received_tip_for_rpc(Duration::ZERO)
        .expect("tip-follow read");
    seed.shutdown().await;
    peer.shutdown().await;
}

/// A failed writer is not safe for tip-follow, and no other source connects
/// a block while catch-up winds down: catch-up still owns the chain.
#[tokio::test(flavor = "current_thread")]
async fn received_drain_failure_blocks_catch_up_and_other_writers() {
    let seed_dir = tmp_dir("drain-seed");
    let peer_dir = tmp_dir("drain-peer");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 0);
    let peer = start_node(&peer_dir).await;
    peer.hub.enable_rpc_wait_received_blocks();
    let targets = [rbitcoin_net::NetAddr::Ip(seed.local_addr)];
    let sync = rbitcoin_ibd::sync(&peer, &targets, IbdConfig::for_test());
    let fail_writer = async {
        while !peer.hub.query.confirm_write_attached() {
            tokio::task::yield_now().await;
        }
        crate::send_incomplete_batch(&peer.hub.query, BlockHash::from_byte_array([1; 32]), 0);
        while peer.hub.query.confirm_write_attached() {
            tokio::task::yield_now().await;
        }
        // Another source offers the next block while IBD winds down.
        let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
        let offered = peer.ingest_block(mine(genesis.block_hash(), genesis.header.time + 600, 1));
        assert!(
            matches!(offered, Err(rbitcoin_net::NetError::CatchUpOwnsChain)),
            "catch-up still owns the chain: {offered:?}"
        );
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(sync, fail_writer)
    })
    .await
    .expect("writer failure during sync");
    assert_eq!(peer.tip_height(), Some(0));
    assert!(matches!(
        peer.hub.wait_received_tip_for_rpc(Duration::ZERO),
        Err(rbitcoin_net::NetError::Cancelled)
    ));
    seed.shutdown().await;
    peer.shutdown().await;
    assert!(matches!(result, Err(rbitcoin_net::NetError::IbdUndrained)));
}

/// A repeated engine-fault halt returns `NetError::Consensus` even when a
/// later body is still queued in received-tip-read mode.
#[tokio::test(flavor = "current_thread")]
async fn engine_fault_halt_beats_undrained_when_a_queued_body_remains() {
    use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness};
    use rbitcoin_consensus::mine_regtest_paying;
    use rbitcoin_net::NetError;
    use rbitcoin_query::pad_empty_from;

    let seed_dir = tmp_dir("halt-seed");
    let peer_dir = tmp_dir("halt-peer");
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let spk = ScriptBuf::from_bytes(vec![0x51]);
    let spend = |prev| Transaction {
        version: bitcoin::transaction::Version::ONE,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: prev,
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(49_0000_0000),
            script_pubkey: spk.clone(),
        }],
    };

    let last = params.coinbase_maturity() + 1;
    let (b2, b3, b4, b5, h_after_b1) = {
        let seed_q = Query::open_or_create_tiny(seed_dir.join("store")).unwrap();
        let peer_q = Query::open_or_create_tiny(peer_dir.join("store")).unwrap();
        peer_q.enter_direct_index_mode().unwrap();
        let seed_hub = rbitcoin_net::chain::ChainHub::new(seed_q, params.clone(), Milestone::NONE);
        let peer_hub = rbitcoin_net::chain::ChainHub::new(peer_q, params.clone(), Milestone::NONE);
        seed_hub.ensure_genesis().unwrap();
        peer_hub.ensure_genesis().unwrap();
        let _ = pad_empty_from(
            &seed_hub.query,
            &params,
            genesis.block_hash(),
            genesis.header.time,
            1,
            last,
            1,
        );
        let (tip, tip_time, cbs) = pad_empty_from(
            &peer_hub.query,
            &params,
            genesis.block_hash(),
            genesis.header.time,
            1,
            last,
            1,
        );
        let parent = spend(cbs[0]);
        let b1 = mine_regtest_paying(
            tip,
            tip_time + 600,
            last + 1,
            spk.clone(),
            vec![parent.clone()],
        );
        seed_hub.accept_block(b1.clone()).unwrap();
        peer_hub.accept_block(b1.clone()).unwrap();
        let b2 = mine_regtest_paying(
            b1.block_hash(),
            b1.header.time + 600,
            last + 2,
            spk.clone(),
            vec![],
        );
        let b3 = mine_regtest_paying(
            b2.block_hash(),
            b2.header.time + 600,
            last + 3,
            spk.clone(),
            vec![spend(parent.compute_txid())],
        );
        let b4 = mine_regtest_paying(
            b3.block_hash(),
            b3.header.time + 600,
            last + 4,
            spk.clone(),
            vec![],
        );
        let b5 = mine_regtest_paying(
            b4.block_hash(),
            b4.header.time + 600,
            last + 5,
            spk.clone(),
            vec![],
        );
        seed_hub.accept_block(b2.clone()).unwrap();
        seed_hub.accept_block(b3.clone()).unwrap();
        seed_hub.query.flush().unwrap();
        peer_hub.query.flush().unwrap();
        (b2, b3, b4, b5, last + 1)
    };
    rbitcoin_store::testutil::drop_unsynced_tx_head_pages(&peer_dir.join("store"));

    let seed = start_node(&seed_dir).await;
    let peer = start_node(&peer_dir).await;
    peer.hub.query.enter_direct_index_mode().unwrap();
    peer.hub.ensure_header(&b2.header).unwrap();
    peer.hub.ensure_header(&b3.header).unwrap();
    peer.hub.ensure_header(&b4.header).unwrap();
    let fk5 = peer.hub.ensure_header_fk(&b5.header).unwrap();
    let raw5 = bitcoin::consensus::encode::serialize(&b5);
    peer.hub
        .query
        .block_queue_enqueue(
            h_after_b1 + 4,
            b5.block_hash().to_byte_array(),
            fk5.0,
            &raw5,
        )
        .unwrap();
    peer.hub.enable_rpc_wait_received_blocks();

    let targets = [rbitcoin_net::NetAddr::Ip(seed.local_addr)];
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync(&peer, &targets, IbdConfig::for_test()),
    )
    .await
    .expect("halt during sync");

    assert_eq!(peer.tip_height(), Some(h_after_b1 + 1));
    assert!(
        peer.hub.query.block_queue_has_height(h_after_b1 + 4),
        "queued body remains present when halt exits"
    );
    assert!(matches!(
        peer.hub.wait_received_tip_for_rpc(Duration::ZERO),
        Err(NetError::Cancelled)
    ));
    seed.shutdown().await;
    peer.shutdown().await;
    assert!(
        matches!(&result, Err(NetError::Consensus(msg)) if msg.contains("engine fault repeated")),
        "expected halt consensus error, got {result:?}"
    );
}

/// Empty peer list is a clean protocol error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ibd_no_peers_errors() {
    let dir = tmp_dir("empty");
    let node = start_node(&dir).await;
    let err = rbitcoin_ibd::sync(&node, &[], IbdConfig::for_test())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no peers") || err.to_string().contains("protocol"));
    node.shutdown().await;
}

/// Unreachable peer → dial fail / no peers connected (main-loop error arm).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ibd_unreachable_peer_errors() {
    let dir = tmp_dir("unreachable");
    let node = start_node(&dir).await;
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    cfg.connect_timeout = Duration::from_millis(150);
    // Loopback port 1 — closed / non-listening.
    let dead: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let err = rbitcoin_ibd::sync(&node, &[rbitcoin_net::NetAddr::Ip(dead)], cfg)
        .await
        .unwrap_err();
    let s = err.to_string();
    assert!(
        s.contains("no peers") || s.contains("protocol") || s.contains("connect"),
        "unexpected: {s}"
    );
    node.shutdown().await;
}

/// Under `Peerless::Redial` the last initial wave is not the end of
/// catch-up: it waits, sweeps the book again, and reaches the seed that the
/// same one-wave `GiveUp` config never dials. With only dead addresses it
/// keeps sweeping until cancelled, then stops without an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ibd_redial_keeps_dialing_until_a_peer_or_cancel() {
    let seed_dir = tmp_dir("seed-redial");
    let peer_dir = tmp_dir("peer-redial");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 2);
    let peer = start_node(&peer_dir).await;
    let dead: Vec<rbitcoin_net::NetAddr> = ["127.0.0.1:1", "127.0.0.1:2"]
        .iter()
        .map(|a| rbitcoin_net::NetAddr::Ip(a.parse().unwrap()))
        .collect();
    let redial_cfg = |book: rbitcoin_net::AddrMan| {
        let mut cfg = IbdConfig::for_test();
        cfg.target_peers = 1;
        cfg.connect_timeout = Duration::from_millis(300);
        cfg.initial_dial_waves = 1;
        cfg.peerless = rbitcoin_ibd::Peerless::Redial {
            cap: Duration::from_millis(100),
        };
        cfg.peers = Some(Arc::new(std::sync::Mutex::new(book)));
        cfg
    };
    let mut book = rbitcoin_net::AddrMan::new();
    for a in &dead {
        book.add_addr(*a);
    }
    book.add_addr(rbitcoin_net::NetAddr::Ip(seed.local_addr));
    let synced = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync(&peer, &dead, redial_cfg(book)),
    )
    .await
    .expect("catch-up finishes");
    assert!(
        synced.is_ok(),
        "the next sweep reaches the seed: {synced:?}"
    );
    assert_eq!(peer.tip_height(), Some(2));

    let dark_dir = tmp_dir("peer-redial-dark");
    let dark = start_node(&dark_dir).await;
    let mut book = rbitcoin_net::AddrMan::new();
    for a in &dead {
        book.add_addr(*a);
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let stop = Arc::clone(&cancel);
    let clock = Arc::clone(&dark.hub.clock);
    tokio::spawn(async move {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while clock.connection_attempt_at() == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "redial never issued a dial"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.store(true, Ordering::SeqCst);
    });
    let stopped = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync_cancellable(&dark, &dead, redial_cfg(book), Some(cancel)),
    )
    .await
    .expect("cancel ends a dark catch-up");
    assert_ne!(
        dark.hub.clock.connection_attempt_at(),
        0,
        "dead addresses alone do not end catch-up before a dial"
    );
    assert_eq!(stopped.ok(), Some(0));
    assert_eq!(dark.tip_height(), Some(0));
    dark.shutdown().await;
    let _ = std::fs::remove_dir_all(&dark_dir);
    seed.shutdown().await;
    peer.shutdown().await;
}

/// A row added to the shared book after catch-up starts (the deferred DNS
/// seeds) is dialled on the next sweep and kept when catch-up flushes the
/// book. While that session is live the hub counts it as outbound full
/// relay, and the count drops to 0 when catch-up ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ibd_dials_a_row_added_to_the_shared_book_mid_catch_up() {
    let seed_dir = tmp_dir("seed-late-row");
    let peer_dir = tmp_dir("peer-late-row");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 2);
    let peer = start_node(&peer_dir).await;
    let dead = rbitcoin_net::NetAddr::Ip("127.0.0.1:1".parse().unwrap());
    let late = rbitcoin_net::NetAddr::Ip(seed.local_addr);
    let mut book = rbitcoin_net::AddrMan::new();
    book.add_addr(dead);
    let shared = Arc::new(std::sync::Mutex::new(book));
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    cfg.connect_timeout = Duration::from_millis(300);
    cfg.initial_dial_waves = 1;
    cfg.peerless = rbitcoin_ibd::Peerless::Redial {
        cap: Duration::from_millis(100),
    };
    cfg.peers = Some(Arc::clone(&shared));

    let clock = Arc::clone(&peer.hub.clock);
    let add_to = Arc::clone(&shared);
    tokio::spawn(async move {
        while clock.connection_attempt_at() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        add_to.lock().unwrap().add_addr(late);
    });
    let done = Arc::new(AtomicBool::new(false));
    let max_out = {
        let (hub, done) = (Arc::clone(&peer.peers), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut max = 0;
            while !done.load(Ordering::SeqCst) {
                max = max.max(hub.full_outbound_count());
                std::thread::sleep(Duration::from_micros(100));
            }
            max
        })
    };
    let synced = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync(&peer, &[dead], cfg),
    )
    .await
    .expect("the next sweep reaches the late row");
    done.store(true, Ordering::SeqCst);
    assert!(synced.is_ok(), "{synced:?}");
    assert_eq!(peer.tip_height(), Some(2));
    assert_eq!(max_out.join().unwrap(), 1, "the catch-up session counted");
    assert_eq!(peer.peers.full_outbound_count(), 0);
    assert!(
        shared.lock().unwrap().entry_of(&late).is_some(),
        "flush keeps it"
    );

    seed.shutdown().await;
    peer.shutdown().await;
}

fn logs_from_sync() -> impl Fn() -> Vec<String> {
    rbitcoin_log::capture_logs(true);
    || {
        rbitcoin_log::take_logs()
            .into_iter()
            .map(|(_, line)| line)
            .collect()
    }
}

/// One live seed and a higher target reaches the redial clock. An empty body
/// queue must not claim it noted rows, and a store with no Class A bodies must
/// not announce a seed count of zero.
#[tokio::test(flavor = "current_thread")]
async fn ibd_redials_immediately_and_does_not_invent_a_rehydrate() {
    let seed_dir = tmp_dir("seed-redial");
    let peer_dir = tmp_dir("peer-redial");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 2);
    let peer = start_node(&peer_dir).await;
    peer.hub.ensure_genesis().unwrap();
    let archived = peer.hub.query.archived_block_count().unwrap();
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 2;
    let take = logs_from_sync();
    // This chain is two blocks, so catch-up exits on its own.
    let finished = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync_cancellable(
            &peer,
            &[rbitcoin_net::NetAddr::Ip(seed.local_addr)],
            cfg,
            None,
        ),
    )
    .await;
    let logs = take();
    rbitcoin_log::capture_logs(false);
    assert!(finished.is_ok(), "short-chain ibd did not finish: {logs:?}");
    assert!(
        logs.iter().any(|line| line.contains("ibd: redialing")),
        "a short peer set redials on the first loop: {logs:?}"
    );
    assert!(
        logs.iter().all(|line| !line.contains("noted 0")),
        "an empty body queue is not reported as noted: {logs:?}"
    );
    let seed_line = format!("store has {archived} Class A bodies (seed)");
    if archived > 0 {
        assert!(
            logs.iter().any(|line| line.contains(&seed_line)),
            "Class A bodies already in the store are named: {logs:?}"
        );
    } else {
        assert!(
            logs.iter()
                .all(|line| !line.contains("Class A bodies (seed)")),
            "an empty store does not announce a Class A seed: {logs:?}"
        );
    }
    seed.shutdown().await;
    peer.shutdown().await;
}

/// A block left in the RAM body queue above the tip is noted into confirm.
#[tokio::test(flavor = "current_thread")]
async fn ibd_notes_a_body_queue_row_above_the_tip() {
    let seed_dir = tmp_dir("seed-bq");
    let peer_dir = tmp_dir("peer-bq");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 1);
    let peer = start_node(&peer_dir).await;
    peer.hub.ensure_genesis().unwrap();
    let gen = peer.hub.tip_hash().unwrap();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let block = mine(gen, genesis.header.time + 600, 1);
    let fk = peer.hub.ensure_header_fk(&block.header).unwrap();
    let raw = bitcoin::consensus::encode::serialize(&block);
    peer.hub
        .query
        .block_queue_enqueue(1, block.block_hash().to_byte_array(), fk.0, &raw)
        .unwrap();
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    let take = logs_from_sync();
    let finished = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync_cancellable(
            &peer,
            &[rbitcoin_net::NetAddr::Ip(seed.local_addr)],
            cfg,
            None,
        ),
    )
    .await;
    let logs = take();
    rbitcoin_log::capture_logs(false);
    assert!(finished.is_ok(), "short-chain ibd did not finish: {logs:?}");
    assert!(
        logs.iter()
            .any(|line| line.contains("ibd: rehydrate: noted 1 in-RAM body queue entries")),
        "the queued block is noted: {logs:?}"
    );
    seed.shutdown().await;
    peer.shutdown().await;
}

/// A first dial wave that reaches no one is not the end of catch-up while the
/// book still has untried addresses (Core keeps opening connections). With
/// `initial_dial_waves = 1`, as the stale-tip retry runs, it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ibd_dials_a_second_wave_when_the_first_reaches_no_one() {
    let seed_dir = tmp_dir("seed-wave");
    let peer_dir = tmp_dir("peer-wave");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 2);
    let peer = start_node(&peer_dir).await;
    let dead: Vec<rbitcoin_net::NetAddr> = ["127.0.0.1:1", "127.0.0.1:2"]
        .iter()
        .map(|a| rbitcoin_net::NetAddr::Ip(a.parse().unwrap()))
        .collect();
    let mut book = rbitcoin_net::AddrMan::new();
    for a in &dead {
        book.add_addr(*a);
    }
    book.add_addr(rbitcoin_net::NetAddr::Ip(seed.local_addr));
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    cfg.connect_timeout = Duration::from_millis(300);
    cfg.peers = Some(Arc::new(std::sync::Mutex::new(book)));
    let synced = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync(&peer, &dead, cfg),
    )
    .await
    .expect("catch-up finishes");
    assert!(
        synced.is_ok(),
        "the second wave reaches the seed: {synced:?}"
    );
    assert_eq!(peer.tip_height(), Some(2));

    let fresh_dir = tmp_dir("peer-wave-cap");
    let fresh = start_node(&fresh_dir).await;
    let mut book = rbitcoin_net::AddrMan::new();
    for a in &dead {
        book.add_addr(*a);
    }
    book.add_addr(rbitcoin_net::NetAddr::Ip(seed.local_addr));
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    cfg.connect_timeout = Duration::from_millis(300);
    cfg.initial_dial_waves = 1;
    cfg.peers = Some(Arc::new(std::sync::Mutex::new(book)));
    let capped = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync(&fresh, &dead, cfg),
    )
    .await
    .expect("a capped catch-up returns");
    assert!(
        capped.is_err(),
        "one wave stops before the seed: {capped:?}"
    );
    assert_eq!(fresh.tip_height(), Some(0));
    fresh.shutdown().await;
    let _ = std::fs::remove_dir_all(&fresh_dir);
    seed.shutdown().await;
    peer.shutdown().await;
}

/// A seeded header batch and the getdata that connects it reach the seed's
/// tip and best header with an unrelated invalid header already stored.
#[tokio::test(flavor = "current_thread")]
async fn seeded_catch_up_passes_an_unrelated_invalid_header() {
    let seed_dir = tmp_dir("seed-coord-lock");
    let peer_dir = tmp_dir("peer-coord-lock");
    let seed = start_node(&seed_dir).await;
    seed_chain(&seed, 2);
    let peer = start_node(&peer_dir).await;
    peer.hub.ensure_genesis().unwrap();
    let unrelated = mine(peer.hub.tip_hash().unwrap(), 1_300_123_456, 1).header;
    peer.hub.ensure_header(&unrelated).unwrap();
    peer.hub.note_invalid_block(unrelated.block_hash());
    let mut cfg = IbdConfig::for_test();
    cfg.target_peers = 1;
    let finished = tokio::time::timeout(
        Duration::from_secs(20),
        rbitcoin_ibd::sync_cancellable(
            &peer,
            &[rbitcoin_net::NetAddr::Ip(seed.local_addr)],
            cfg,
            None,
        ),
    )
    .await;
    assert!(finished.is_ok(), "seeded catch-up did not finish");
    let synced = finished.expect("timeout").expect("sync");
    assert!(synced >= 2, "getdata drain accepted {synced}");
    assert_eq!(peer.tip_height(), Some(2));
    assert_eq!(peer.hub.best_header_height(), 2);
    seed.shutdown().await;
    peer.shutdown().await;
}

#[test]
fn for_test_is_the_short_dial_the_catch_up_journeys_use() {
    // Catch-up journeys dial with for_test. The node default waits longer.
    let test = IbdConfig::for_test();
    let node = IbdConfig::default();
    assert!(test.connect_timeout < node.connect_timeout);
    assert!(test.stall < node.stall);
    assert!(test.window < node.window);
    assert!(test.per_peer < node.per_peer);
    assert!(test.target_peers < node.target_peers);
}
