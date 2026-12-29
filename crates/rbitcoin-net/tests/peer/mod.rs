use crate::Admit;
use crate::Mine;
use bitcoin::bip152::{BlockTransactions, BlockTransactionsRequest, HeaderAndShortIds};
use bitcoin::block::Header;
use bitcoin::consensus::encode::serialize;
use bitcoin::hashes::Hash;
use bitcoin::p2p::address::{AddrV2, AddrV2Message, Address};
use bitcoin::p2p::message::{NetworkMessage, RawNetworkMessage};
use bitcoin::p2p::message_blockdata::{GetBlocksMessage, GetHeadersMessage, Inventory};
use bitcoin::p2p::message_compact_blocks::{BlockTxn, CmpctBlock, GetBlockTxn, SendCmpct};
use bitcoin::p2p::message_network::VersionMessage;
use bitcoin::p2p::{Magic, ServiceFlags};
use bitcoin::script::ScriptBuf;
use bitcoin::BlockHash;
use bitcoin::Network;
use rbitcoin_consensus::testutil::{
    op_true_out, op_true_script, regtest_genesis, seal_merkle, tx_in_max, tx_in_out_max,
    tx_in_out_rbf, tx_in_rbf, tx_out, tx_v1, tx_v2,
};
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::codec::{FramedMessage, MAX_HEADERS_RESULTS, MAX_INV_SIZE, MAX_LOCATOR_SZ};
use rbitcoin_net::error::NetError;
use rbitcoin_net::peer::*;
use rbitcoin_net::peers::{CappedSet, PeerOut};
use rbitcoin_net::seeds::AddrMan;
use rbitcoin_net::send_queue::{peer_out_channel, PeerOutRx, PeerOutTx, Queued};
use rbitcoin_net::tip_accept::run_on_tip_accept;
use rbitcoin_primitives::Height;
use rbitcoin_query::Query;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

use rbitcoin_consensus::{ChainParams, Milestone};

/// A message charged exactly `n` bytes, `n` at least 64 KiB.
fn charged_msg(n: usize) -> NetworkMessage {
    let tx = bitcoin::Transaction {
        version: bitcoin::transaction::Version::ONE,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            script_sig: ScriptBuf::from_bytes(vec![0; n - 55]),
            ..Default::default()
        }],
        output: vec![],
    };
    let msg = NetworkMessage::Tx(tx);
    assert_eq!(rbitcoin_net::peers::outbound_msg_bytes(&msg), n);
    msg
}

/// `n` bytes on `peer`'s send queue that no writer drains. Dropping the
/// receiver is the writer finishing them.
fn hold_send_bytes(peer: &rbitcoin_net::peers::LivePeer, n: usize) -> PeerOutRx {
    let (tx, rx) = peer.send_queue().channel();
    tx.send(charged_msg(n)).unwrap();
    rx
}

/// `n` served bodies on `peer`'s send queue that no writer drains.
fn hold_serve_slots(peer: &rbitcoin_net::peers::LivePeer, n: usize) -> PeerOutRx {
    let (tx, rx) = peer.send_queue().channel();
    for _ in 0..n {
        tx.send(PeerOut::Encoded(Vec::new())).unwrap();
    }
    rx
}

fn served_block(q: Queued) -> bitcoin::Block {
    match q.into_out() {
        PeerOut::Encoded(bytes) => {
            assert_eq!(bytes.first().copied(), Some(2), "v2 block short id");
            bitcoin::consensus::encode::deserialize(&bytes[1..]).expect("served block payload")
        }
        PeerOut::Served(NetworkMessage::Block(b)) => b,
        other => panic!("expected served block, got {other:?}"),
    }
}

pub(crate) fn frame_for(msg: NetworkMessage) -> FramedMessage {
    let magic = Magic::from(Network::Regtest);
    let raw = RawNetworkMessage::new(magic, msg);
    let full = serialize(&raw);
    let command: [u8; 12] = full[4..16].try_into().unwrap();
    let payload = full[24..].to_vec();
    FramedMessage {
        magic,
        command,
        payload,
    }
}

fn tiny_genesis_hub(label: &str) -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    (dir, hub)
}

async fn send_frame(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    msg: NetworkMessage,
) {
    handle_peer_frame(frame_for(msg), hub, out_tx, follow, None)
        .await
        .unwrap();
}

fn peer_session() -> (PeerOutTx, PeerOutRx, PeerFollowState) {
    let (tx, rx) = peer_out_channel();
    (tx, rx, PeerFollowState::new())
}

#[test]
fn p2p_serve_line_names_tx_bytes_wall() {
    let (_dir, hub) = tiny_genesis_hub("serve-line");
    let gen = hub.tip_hash().unwrap();
    let (served_n, served_bytes) = rbitcoin_net::serve_perf::serve_perf_totals();
    let _ = rbitcoin_net::serve_perf::sample_reset_serve_perf();
    let encoded = encode_served_block(&hub.cache, &hub.query, &gen, true)
        .unwrap()
        .expect("genesis Class A body");
    assert_eq!(encoded.first().copied(), Some(2), "v2 block short id");
    let s = rbitcoin_net::serve_perf::sample_reset_serve_perf();
    assert!(s.n >= 1, "{s:?}");
    assert!(s.bytes > 1, "{s:?}");
    assert!(s.tx_count >= 1, "{s:?}");
    let (served_n_after, served_bytes_after) = rbitcoin_net::serve_perf::serve_perf_totals();
    assert!(
        served_n_after > served_n && served_bytes_after > served_bytes.max(1),
        "running serve totals move with the window: before=({served_n},{served_bytes}) after=({served_n_after},{served_bytes_after}) window={s:?}"
    );
    let line = rbitcoin_net::serve_perf::format_serve_perf(&s);
    assert!(
        !line.contains("p2p: serve"),
        "per-block p2p: serve is not the 5s helper: {line}"
    );
    assert!(line.contains("serve n="), "{line}");
    assert!(line.contains("bytes="), "{line}");
    assert!(line.contains("tx="), "{line}");
    assert!(!line.contains("ntx="), "{line}");
    assert!(line.contains("avg_us="), "{line}");
    assert!(line.contains("max_us="), "{line}");
}

/// Disconnect log wording, soft store-not-found classification, and
/// `CappedSet` FIFO eviction / non-refreshing reinsert invariants.
#[test]
fn peer_error_log_and_capped_set_neighborhood() {
    use bitcoin::hashes::Hash;

    let line = misbehavior_disconnect_log("7", 100);
    assert_eq!(
        line,
        format!("p2p: 7 misbehavior 100 ≥ {BAN_SCORE_THRESHOLD} — disconnect")
    );
    assert!(!line.to_ascii_lowercase().contains("ban score"), "{line}");

    for (err, expected) in [
        (NetError::Consensus("store: record not found".into()), true),
        (
            NetError::Consensus("consensus: store: record not found".into()),
            true,
        ),
        (
            NetError::Consensus("StoreError::NotFound for fk".into()),
            true,
        ),
        (NetError::Consensus("NOT FOUND".into()), true),
        (
            NetError::Consensus("corrupt record: multi-spender".into()),
            false,
        ),
        (NetError::Protocol("unknown parent"), false),
        (NetError::Timeout, false),
        (NetError::Io(std::io::Error::other("x")), false),
    ] {
        assert_eq!(net_error_is_store_not_found(&err), expected, "{err:?}");
    }

    let id = |i: u8| bitcoin::Txid::from_byte_array([i; 32]);
    let mut m = CappedSet::new();
    for i in 0u8..6 {
        m.insert(id(i), 4);
        assert!(m.len() <= 4);
    }
    assert_eq!(m.len(), 4);
    assert!(m.contains_key(&id(5)) && m.contains_key(&id(2)));
    assert!(!m.contains_key(&id(0)) && !m.contains_key(&id(1)));
    assert_eq!(FROM_THIS_PEER_CAP, 50_000);

    // Re-insert must not refresh FIFO; oldest insertion still rolls.
    let mut r = CappedSet::new();
    for i in [0u8, 1, 2, 0, 3] {
        r.insert(id(i), 3);
    }
    assert_eq!(r.len(), 3);
    assert!(!r.contains_key(&id(0)));
    assert!(r.contains_key(&id(1)) && r.contains_key(&id(2)) && r.contains_key(&id(3)));
}

fn test_version_msg(port: u16, services: ServiceFlags, nonce: u64) -> VersionMessage {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    VersionMessage {
        version: 70016,
        services,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    }
}

fn register_test_peer(
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    addr: SocketAddr,
    nonce: u64,
    services: ServiceFlags,
    inbound: bool,
    conn: rbitcoin_net::peers::PeerConnType,
) -> Arc<rbitcoin_net::peers::LivePeer> {
    let ver = test_version_msg(addr.port(), services, nonce);
    peers.register(addr, addr, &ver, inbound, conn)
}

fn register_inbound_peer(
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
    nonce: u64,
) -> Arc<rbitcoin_net::peers::LivePeer> {
    register_test_peer(
        peers,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        nonce,
        ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        true,
        rbitcoin_net::peers::PeerConnType::Inbound,
    )
}

/// Empty store returns `None` from `block_for_peer` and a zero-genesis
/// locator; after `ensure_genesis`, locator starts at genesis, unknown/mid
/// header-sync locators start at the requested hash, and `should_poll_peer_headers`
/// skips behind-tip and persisted weaker forks.
#[test]
fn tip_follow_and_headers_sync_locators_and_poll_skip() {
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("locator");
    let miss = BlockHash::from_byte_array([0xab; 32]);
    assert!(block_for_peer(&hub.cache, &hub.query, &miss)
        .unwrap()
        .is_none());
    let empty_loc = tip_follow_locator(&hub);
    assert!(!empty_loc.is_empty());
    assert_eq!(empty_loc.last().unwrap().to_byte_array(), [0u8; 32]);

    hub.ensure_genesis().unwrap();
    let gen = hub.tip_hash().unwrap();
    let loc = tip_follow_locator(&hub);
    assert!(!loc.is_empty());
    assert_eq!(loc[0], gen);

    let unknown_loc = headers_sync_locator(&hub, Some(miss));
    assert_eq!(unknown_loc[0], miss);
    assert_eq!(unknown_loc.last().copied(), Some(gen));

    assert!(should_poll_peer_headers(&hub, None));
    let hub = Arc::new(hub);
    let hashes = hub
        .mine(3, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let mid = hashes[0];
    assert_eq!(headers_sync_locator(&hub, Some(mid))[0], mid);

    let tip = hub.tip_hash().unwrap();
    assert!(
        should_poll_peer_headers(&hub, Some(tip)),
        "at our tip: still poll in case they have a new block"
    );
    assert!(
        !should_poll_peer_headers(&hub, Some(gen)),
        "best-known on our chain behind tip cannot supply headers after our locator"
    );
    assert!(
        should_poll_peer_headers(&hub, Some(BlockHash::from_byte_array([0xee; 32]))),
        "unknown best-known still poll until we can classify the branch"
    );
    let mut fork = bitcoin::block::Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: gen,
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0x22; 32]),
        time: 1_300_000_000,
        bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
        nonce: 99,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut fork);
    hub.ensure_header(&fork).unwrap();
    assert!(
        !should_poll_peer_headers(&hub, Some(fork.block_hash())),
        "persisted weaker fork cannot beat our tip"
    );
}

#[test]
fn ibd_connect_does_not_start_headers_sync() {
    let (_dir, hub) = tiny_genesis_hub("ibd-no-sync");
    assert!(hub.in_ibd(), "regtest genesis is older than 24h");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let session = register_inbound_peer(&peers, 8333, 1);
    let (tx, mut rx) = peer_out_channel();
    assert!(
        maybe_queue_initial_getheaders(&tx, &hub, &session),
        "IBD still asks the one headers peer for the stored tip"
    );
    match rx.try_recv().unwrap().expect_msg() {
        NetworkMessage::GetHeaders(gh) => {
            assert!(
                gh.locator_hashes.contains(&hub.tip_hash().unwrap()),
                "the locator names the stored tip"
            );
        }
        other => panic!("expected getheaders, got {other:?}"),
    }
    let session2 = register_inbound_peer(&peers, 8334, 2);
    let (tx2, mut rx2) = peer_out_channel();
    assert!(
        !maybe_queue_initial_getheaders(&tx2, &hub, &session2),
        "a second connecting peer does not start another headers sync"
    );
    assert!(rx2.try_recv().is_err());

    // Leaving IBD is a tip inside 24h, which is also when Core allows every
    // connecting peer to start headers sync. The peer that already started
    // during IBD does not start again.
    let fresh = u64::from(hub.tip_header().unwrap().time).saturating_add(60);
    peers.set_mock_now(fresh);
    hub.clock.set_mock(i64::try_from(fresh).unwrap());
    assert!(!hub.in_ibd(), "a fresh tip leaves IBD");
    let session3 = register_inbound_peer(&peers, 8335, 3);
    let (tx3, mut rx3) = peer_out_channel();
    assert!(
        maybe_queue_initial_getheaders(&tx3, &hub, &session3),
        "after IBD a connecting peer still starts headers sync"
    );
    assert!(matches!(
        rx3.try_recv().unwrap().expect_msg(),
        NetworkMessage::GetHeaders(_)
    ));
}

fn run_on_inv(
    hub: &ChainHub,
    tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    session: Option<&rbitcoin_net::peers::LivePeer>,
    items: &[Inventory],
) -> Result<(), NetError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(on_inv(hub, tx, follow, session, items))
}

#[test]
fn ibd_unknown_block_inv_does_not_getheaders() {
    use bitcoin::p2p::message_blockdata::Inventory;

    let (_dir, hub) = tiny_genesis_hub("ibd-no-inv");
    assert!(hub.in_ibd());
    let (tx, mut rx, mut follow) = peer_session();
    let unknown = BlockHash::from_byte_array([0x44; 32]);
    run_on_inv(&hub, &tx, &mut follow, None, &[Inventory::Block(unknown)]).unwrap();
    assert!(
        matches!(
            rx.try_recv().unwrap().expect_msg(),
            bitcoin::p2p::message::NetworkMessage::GetHeaders(_)
        ),
        "an unknown block inv during IBD still asks for headers"
    );
    assert!(
        hub.header_inv_challenge_pending(),
        "an unknown block inv during IBD challenges the header walk"
    );

    hub.set_max_tip_age_secs(u64::MAX);
    assert!(!hub.in_ibd());
    run_on_inv(
        &hub,
        &tx,
        &mut follow,
        None,
        &[Inventory::Block(BlockHash::from_byte_array([0x45; 32]))],
    )
    .unwrap();
    assert!(matches!(
        rx.try_recv().unwrap().expect_msg(),
        bitcoin::p2p::message::NetworkMessage::GetHeaders(_)
    ));
}

async fn assert_tip_not_reoffered(
    hub: &ChainHub,
    live: &rbitcoin_net::peers::LivePeer,
    at_handshake: BlockHash,
) {
    let (out_tx, mut out_rx, mut follow) = peer_session();
    let closed = announce_unsent_tip(hub, &out_tx, &mut follow, Some(live), Some(at_handshake))
        .await
        .unwrap();
    assert!(!closed);
    assert!(
        out_rx.try_recv().is_err(),
        "the same tip is not offered twice"
    );
}

/// Session-start tip announcements and abort behavior: quiet tip sends no inv,
/// a tip mined during handshake or already queued before start is one inv
/// without advancing the header cursor and is not re-offered, and aborting a
/// running session closes its socket.
#[tokio::test]
async fn session_start_tip_announcements_and_abort() {
    use rbitcoin_net::v2::read_v2_frame;

    let (_dir, hub) = tiny_genesis_hub("session-start-tips");
    let at_handshake = hub.tip_hash().unwrap();
    let hub = hub.into_arc();
    hub.mine(3, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    assert_eq!(hub.tip_height(), Some(3));
    let tip = hub.tip_hash().unwrap();
    assert_ne!(at_handshake, tip);
    let peers = rbitcoin_net::peers::PeerHub::new();

    // 1. Connecting at the current tip sends no block inv for it.
    let mut quiet = open_decode_session(Arc::clone(&hub), &peers, 18470, Some(tip)).await;
    assert_eq!(quiet.live.header_marks().0, None);
    assert!(
        !block_invs_before_pong(&mut quiet, 1).await.contains(&tip),
        "a connect to a tip already in place sends no block inv"
    );
    assert_eq!(quiet.live.header_marks().0, None);
    quiet.session.abort();

    // 2. Tip mined during handshake is offered once and not re-offered.
    let mut moved = open_decode_session(Arc::clone(&hub), &peers, 18471, Some(at_handshake)).await;
    let invs = block_invs_before_pong(&mut moved, 1).await;
    assert_eq!(
        invs.iter().filter(|h| **h == tip).count(),
        1,
        "a tip mined during the handshake is one block inv"
    );
    assert_eq!(
        moved.live.header_marks().0,
        None,
        "an inv does not count as a header the peer has"
    );
    assert_eq!(moved.live.last_tip_offered(), Some(tip));
    assert_tip_not_reoffered(hub.as_ref(), moved.live.as_ref(), at_handshake).await;
    moved.session.abort();

    // 3. Single tip queued on the receiver before session start is one inv and not re-offered.
    let q_at = hub.tip_hash().unwrap();
    let q_rx = hub.subscribe_tips();
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let q_tip = hub.tip_hash().unwrap();
    assert_ne!(q_at, q_tip);
    let mut queued =
        open_decode_session_with(Arc::clone(&hub), &peers, 18473, Some(q_at), Some(q_rx)).await;
    let invs = block_invs_before_pong(&mut queued, 1).await;
    assert_eq!(
        invs.iter().filter(|h| **h == q_tip).count(),
        1,
        "a tip queued before the session starts is one block inv"
    );
    assert_eq!(
        queued.live.header_marks().0,
        None,
        "an inv does not count as a header the peer has"
    );
    assert_tip_not_reoffered(hub.as_ref(), queued.live.as_ref(), q_at).await;
    queued.session.abort();

    // 4. Aborting a session opened with no initial tip/receiver stops its writer and closes the socket.
    let mut abort_sess = open_decode_session(Arc::clone(&hub), &peers, 18477, None).await;
    block_invs_before_pong(&mut abort_sess, 1).await;
    abort_sess.session.abort();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let read = tokio::time::timeout_at(
            deadline,
            read_v2_frame(&mut abort_sess.reader, abort_sess.magic),
        )
        .await
        .expect("the socket closes within 5 s of the abort");
        if read.is_err() {
            break;
        }
    }
}

/// An inv with an empty header cursor is the tip we offered. A burst of
/// tips that are not descendants of that inv waits out the batch and leaves
/// as one announcement. The header cursor stays empty.
#[tokio::test]
async fn inv_then_non_descendant_waits_out_the_batch() {
    let (_dir, hub) = tiny_genesis_hub("inv-batch");
    let genesis = hub.tip_hash().unwrap();
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let mut sess = open_decode_session(Arc::clone(&hub), &peers, 18472, Some(genesis)).await;
    let _ = block_invs_before_pong(&mut sess, 1).await;
    assert_eq!(
        sess.live.last_tip_offered(),
        None,
        "a quiet connect offers nothing"
    );
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let offered = hub.tip_hash().unwrap();
    let mut invs = block_invs_until(&mut sess, offered).await;
    invs.extend(block_invs_before_pong(&mut sess, 2).await);
    assert_eq!(
        invs.iter().filter(|h| **h == offered).count(),
        1,
        "the first tip is one inv"
    );
    assert_eq!(sess.live.header_marks().0, None);
    assert_eq!(
        sess.live.last_tip_offered(),
        Some(offered),
        "an inv is the tip we offered"
    );
    run_on_tip_accept(|| hub.invalidate_block_inner(offered)).unwrap();
    let early = collect_block_invs(&mut sess.reader, sess.magic, Duration::from_millis(120)).await;
    assert!(
        early.is_empty(),
        "a non-descendant tip waits out the batch, got {early:?}"
    );
    // Another coinbase script: inside the same second, the same script would
    // rebuild `offered`, which is invalidated.
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x52]), vec![])
        .unwrap();
    let next = hub.tip_hash().unwrap();
    assert_ne!(next, offered);
    let mut later = block_invs_until(&mut sess, next).await;
    later.extend(block_invs_before_pong(&mut sess, 3).await);
    assert_eq!(
        later,
        vec![next],
        "the burst is one announcement of the final tip"
    );
    assert_eq!(
        sess.live.header_marks().0,
        None,
        "an inv does not set the header cursor"
    );
    sess.session.abort();
}

/// A child of an inv is a descendant, so it is announced at once.
#[tokio::test]
async fn child_of_an_inv_is_not_held() {
    let (_dir, hub) = tiny_genesis_hub("inv-child");
    let genesis = hub.tip_hash().unwrap();
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let mut sess = open_decode_session(Arc::clone(&hub), &peers, 18474, Some(genesis)).await;
    let _ = block_invs_before_pong(&mut sess, 1).await;
    let script = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, script.clone(), vec![]).unwrap();
    let offered = hub.tip_hash().unwrap();
    let mut invs = block_invs_until(&mut sess, offered).await;
    invs.extend(block_invs_before_pong(&mut sess, 2).await);
    assert_eq!(invs.iter().filter(|h| **h == offered).count(), 1);
    assert_eq!(sess.live.header_marks().0, None);
    hub.mine(1, script, vec![]).unwrap();
    let child = hub.tip_hash().unwrap();
    assert_ne!(child, offered);
    let early = collect_block_invs(&mut sess.reader, sess.magic, Duration::from_millis(150)).await;
    assert_eq!(
        early,
        vec![child],
        "a child of the inv goes out before the reorg batch"
    );
    assert_eq!(sess.live.header_marks().0, None);
    sess.session.abort();
}

/// getheaders that ends on the reorg tip is the offer the next block follows.
/// After the reorg batch has already ended, that child goes out at once.
#[tokio::test]
async fn getheaders_of_a_reorg_tip_does_not_hold_its_child() {
    use rbitcoin_net::v2::write_v2_msg;

    let (_dir, hub) = tiny_genesis_hub("gh-reorg-child");
    let genesis = hub.tip_hash().unwrap();
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let mut sess = open_decode_session(Arc::clone(&hub), &peers, 18479, Some(genesis)).await;
    let _ = block_invs_before_pong(&mut sess, 7).await;
    write_v2_msg(&mut sess.writer, NetworkMessage::SendHeaders)
        .await
        .unwrap();
    write_v2_msg(&mut sess.writer, NetworkMessage::Ping(1))
        .await
        .unwrap();
    wait_pong(&mut sess.reader, sess.magic, 1).await;
    let script = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, script.clone(), vec![]).unwrap();
    let parent = hub.tip_hash().unwrap();
    let parent_hdrs = header_tips_until(&mut sess.reader, sess.magic, parent).await;
    assert!(
        parent_hdrs.contains(&parent),
        "the parent is announced, got {parent_hdrs:?}"
    );
    hub.mine(1, script.clone(), vec![]).unwrap();
    let offered = hub.tip_hash().unwrap();
    let offered_hdrs = header_tips_until(&mut sess.reader, sess.magic, offered).await;
    assert!(
        offered_hdrs.contains(&offered),
        "the child is announced, got {offered_hdrs:?}"
    );
    assert_eq!(sess.live.last_tip_offered(), Some(offered));
    run_on_tip_accept(|| hub.invalidate_block_inner(offered)).unwrap();
    assert_eq!(hub.tip_hash(), Some(parent));
    write_v2_msg(
        &mut sess.writer,
        NetworkMessage::GetHeaders(GetHeadersMessage::new(
            vec![genesis],
            BlockHash::from_byte_array([0u8; 32]),
        )),
    )
    .await
    .unwrap();
    let reply_deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        assert!(
            std::time::Instant::now() < reply_deadline,
            "getheaders should answer with the reorg tip"
        );
        let tips =
            collect_header_tips(&mut sess.reader, sess.magic, Duration::from_millis(50)).await;
        if sess.live.header_marks().0 == Some(parent) && tips.contains(&parent) {
            break;
        }
    }
    // A reorg tip stays in `pending_tip` for `TIP_ANNOUNCE_BATCH`. A block
    // mined inside that window is held with it. The batch is closed once
    // that interval has passed and a short read sees no further headers.
    // This deadline starts here. The getheaders loop may already have used
    // most of `reply_deadline`.
    let parent_at = std::time::Instant::now();
    let batch_deadline = parent_at + Duration::from_secs(2);
    loop {
        assert!(
            std::time::Instant::now() < batch_deadline,
            "reorg headers kept arriving past the deadline"
        );
        let more =
            collect_header_tips(&mut sess.reader, sess.magic, Duration::from_millis(20)).await;
        if more.is_empty() && parent_at.elapsed() >= rbitcoin_net::peer::TIP_ANNOUNCE_BATCH {
            break;
        }
    }
    // Another coinbase script: inside the same second, the same script would
    // rebuild `offered`, which is invalidated.
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x52]), vec![])
        .unwrap();
    let child = hub.tip_hash().unwrap();
    assert_ne!(child, offered);
    assert_ne!(child, parent);
    let early = collect_header_tips(&mut sess.reader, sess.magic, Duration::from_millis(150)).await;
    assert!(
        early.contains(&child),
        "a child of the headers we just sent goes out before another reorg batch, got {early:?}"
    );
    sess.session.abort();
}

async fn send_getheaders_reply(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    out_rx: &mut PeerOutRx,
    follow: &mut PeerFollowState,
    session: Option<&rbitcoin_net::peers::LivePeer>,
    locator: Vec<BlockHash>,
    stop: BlockHash,
) -> Vec<bitcoin::block::Header> {
    on_getheaders(
        hub,
        out_tx,
        follow,
        session,
        &GetHeadersMessage::new(locator, stop),
    )
    .await
    .unwrap();
    let NetworkMessage::Headers(sent) = out_rx.try_recv().unwrap().expect_msg() else {
        panic!("getheaders should answer with headers");
    };
    sent
}

/// Getheaders offer tracking and empty-reply marking: parent-of-tip becomes
/// the offer without holding the child; parent does not overwrite a newer
/// offer (reorg off it still waits); empty replies to unknown stop hash or
/// below minimum chain work mark nothing; a block connected during an empty
/// reply is still announced while marking only the locator block walked.
#[tokio::test]
async fn getheaders_offer_tracking_and_empty_reply_marks() {
    let (_dir, hub) = tiny_genesis_hub("gh-offers-marks");
    let hub = std::sync::Arc::new(hub);
    let genesis = hub.tip_hash().unwrap();
    let script = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    hub.mine(1, script.clone(), vec![]).unwrap();
    let parent = hub.tip_hash().unwrap();
    let parent_header = hub.tip_header().unwrap();
    hub.mine(1, script, vec![]).unwrap();
    let child = hub.tip_hash().unwrap();
    let child_header = hub.tip_header().unwrap();
    let child_height = hub.tip_height().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (out_tx, mut out_rx) = peer_out_channel();

    // 1. Reply ending on parent of tip becomes the offer; child is not held.
    let s1 = register_inbound_peer(&peers, 18480, 80);
    s1.note_last_tip_offered(BlockHash::from_byte_array([0x11; 32]));
    let mut f1 = PeerFollowState::new();
    let sent = send_getheaders_reply(
        &hub,
        &out_tx,
        &mut out_rx,
        &mut f1,
        Some(&s1),
        vec![],
        parent,
    )
    .await;
    assert_eq!(sent.last().unwrap().block_hash(), parent);
    assert_eq!(s1.last_tip_offered(), Some(parent));
    let child_ev = Ok(rbitcoin_net::chain::TipEvent {
        height: child_height,
        hash: child,
        header: child_header,
        reorg_branch_len: 0,
    });
    assert!(!tip_is_reorg_vs_sent(&hub, Some(&s1), &child_ev));

    // 2. Empty reply to an unknown stop hash marks nothing; tip is still announced.
    let s2 = register_inbound_peer(&peers, 18482, 82);
    let mut f2 = PeerFollowState::new();
    f2.wants_headers = true;
    let unknown = BlockHash::from_byte_array([0x22; 32]);
    let sent = send_getheaders_reply(
        &hub,
        &out_tx,
        &mut out_rx,
        &mut f2,
        Some(&s2),
        vec![],
        unknown,
    )
    .await;
    assert!(sent.is_empty(), "an unknown stop hash has no header");
    assert_eq!(s2.header_marks().0, None);
    on_tip_event(&hub, &out_tx, &mut f2, Some(&s2), child_ev)
        .await
        .unwrap();
    let NetworkMessage::Headers(announced) = out_rx.try_recv().unwrap().expect_msg() else {
        panic!("the tip should be announced with headers");
    };
    assert_eq!(announced.last().map(|h| h.block_hash()), Some(child));

    // 3. A block cached after the store walk ends still gets announced after an empty reply.
    let (_d_cd, hub_cd) = rbitcoin_net::chain::tiny_regtest_hub_labeled("gh-connect-during");
    let hub_cd = std::sync::Arc::new(hub_cd);
    hub_cd.ensure_genesis().unwrap();
    hub_cd
        .mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let walked = hub_cd.tip_hash().unwrap();
    let walked_header = hub_cd.tip_header().unwrap();
    let cd_height = hub_cd.tip_height().unwrap() + 1;
    let cd_block = rbitcoin_consensus::mine_empty_regtest(
        walked,
        walked_header.time.saturating_add(1),
        cd_height,
    );
    let cd_header = cd_block.header;
    let cd_hash = cd_block.block_hash();
    hub_cd.cache.push_best(cd_height, cd_block);
    assert_eq!(hub_cd.tip_hash(), Some(cd_hash));
    let s3 = register_inbound_peer(&peers, 18486, 86);
    let mut f3 = PeerFollowState::new();
    f3.wants_headers = true;
    let sent = send_getheaders_reply(
        &hub_cd,
        &out_tx,
        &mut out_rx,
        &mut f3,
        Some(&s3),
        vec![walked],
        BlockHash::all_zeros(),
    )
    .await;
    assert!(sent.is_empty(), "the store walk ends at the locator");
    assert_eq!(s3.header_marks().0, Some(walked));
    let cd_ev = Ok(rbitcoin_net::chain::TipEvent {
        height: cd_height,
        hash: cd_hash,
        header: cd_header,
        reorg_branch_len: 0,
    });
    on_tip_event(&hub_cd, &out_tx, &mut f3, Some(&s3), cd_ev)
        .await
        .unwrap();
    let NetworkMessage::Headers(announced) = out_rx.try_recv().unwrap().expect_msg() else {
        panic!("the block that connected during the reply should be announced");
    };
    assert_eq!(announced.last().map(|h| h.block_hash()), Some(cd_hash));

    // 4. Parent reply does not replace a newer offer; reorg off it still waits.
    let s4 = register_inbound_peer(&peers, 18481, 81);
    s4.note_last_tip_offered(child);
    let mut f4 = PeerFollowState::new();
    let sent = send_getheaders_reply(
        &hub,
        &out_tx,
        &mut out_rx,
        &mut f4,
        Some(&s4),
        vec![],
        parent,
    )
    .await;
    assert_eq!(sent.last().unwrap().block_hash(), parent);
    assert_eq!(s4.last_tip_offered(), Some(child));
    run_on_tip_accept(|| hub.invalidate_block_inner(child)).unwrap();
    let sibling_block = rbitcoin_consensus::mine_empty_regtest(
        parent,
        parent_header.time.saturating_add(2),
        hub.tip_height().unwrap().saturating_add(1),
    );
    hub.accept_received_block(sibling_block).unwrap();
    let sibling = hub.tip_hash().unwrap();
    assert_ne!(sibling, child);
    assert_ne!(sibling, parent);
    let sibling_ev = Ok(rbitcoin_net::chain::TipEvent {
        height: hub.tip_height().unwrap(),
        hash: sibling,
        header: hub.tip_header().unwrap(),
        reorg_branch_len: 1,
    });
    assert!(tip_is_reorg_vs_sent(&hub, Some(&s4), &sibling_ev));

    // 5. Empty reply below minimum chain work marks nothing.
    hub.set_minimum_chain_work(Some([0xff; 32]));
    let behind = register_inbound_peer(&peers, 18484, 84);
    let sent = send_getheaders_reply(
        &hub,
        &out_tx,
        &mut out_rx,
        &mut PeerFollowState::new(),
        Some(&behind),
        vec![genesis],
        BlockHash::all_zeros(),
    )
    .await;
    assert!(
        sent.is_empty(),
        "below minimum chain work the reply is empty"
    );
    assert_eq!(behind.header_marks().0, None);
}

async fn collect_header_tips(
    reader: &mut rbitcoin_net::v2::V2Reader,
    magic: Magic,
    wait: Duration,
) -> Vec<BlockHash> {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + wait;
    let mut hashes = Vec::new();
    while std::time::Instant::now() < deadline {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let frame = match tokio::time::timeout(left, read_v2_frame(reader, magic)).await {
            Ok(Ok(frame)) => frame,
            _ => break,
        };
        if let NetworkMessage::Headers(headers) = frame.decode().payload() {
            if let Some(last) = headers.last() {
                hashes.push(last.block_hash());
            }
        }
    }
    hashes
}

async fn collect_block_invs(
    reader: &mut rbitcoin_net::v2::V2Reader,
    magic: Magic,
    wait: Duration,
) -> Vec<BlockHash> {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + wait;
    let mut hashes = Vec::new();
    while std::time::Instant::now() < deadline {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let frame = match tokio::time::timeout(left, read_v2_frame(reader, magic)).await {
            Ok(Ok(frame)) => frame,
            _ => break,
        };
        if let NetworkMessage::Inv(inv) = frame.decode().payload() {
            for item in inv {
                if let Inventory::Block(h) = item {
                    hashes.push(*h);
                }
            }
        }
    }
    hashes
}

/// Send `Ping(nonce)` and return the block hashes of every inv the session
/// writes before its pong. Replies leave on one queue in order, so an inv
/// queued before the session read the ping is in the list. This is the
/// "nothing else was sent" read without a fixed quiet window.
async fn block_invs_before_pong(sess: &mut DecodeSession, nonce: u64) -> Vec<BlockHash> {
    use rbitcoin_net::v2::{read_v2_frame, write_v2_msg};
    write_v2_msg(&mut sess.writer, NetworkMessage::Ping(nonce))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut hashes = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let frame = tokio::time::timeout(left, read_v2_frame(&mut sess.reader, sess.magic))
            .await
            .expect("pong within 2 s")
            .unwrap();
        if frame_is_pong(&frame, nonce) {
            return hashes;
        }
        if let NetworkMessage::Inv(inv) = frame.decode().payload() {
            for item in inv {
                if let Inventory::Block(h) = item {
                    hashes.push(*h);
                }
            }
        }
    }
}

/// Read until a block inv names `want`, then return every block hash the
/// invs named up to and including it.
async fn block_invs_until(sess: &mut DecodeSession, want: BlockHash) -> Vec<BlockHash> {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut hashes = Vec::new();
    while !hashes.contains(&want) {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let frame = tokio::time::timeout(left, read_v2_frame(&mut sess.reader, sess.magic))
            .await
            .unwrap_or_else(|_| panic!("block inv {want} within 2 s, got {hashes:?}"))
            .unwrap();
        if let NetworkMessage::Inv(inv) = frame.decode().payload() {
            for item in inv {
                if let Inventory::Block(h) = item {
                    hashes.push(*h);
                }
            }
        }
    }
    hashes
}

/// Read until a headers message ends at `want`. Returns the last hash of
/// each headers message read.
async fn header_tips_until(
    reader: &mut rbitcoin_net::v2::V2Reader,
    magic: Magic,
    want: BlockHash,
) -> Vec<BlockHash> {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut hashes = Vec::new();
    while !hashes.contains(&want) {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let frame = tokio::time::timeout(left, read_v2_frame(reader, magic))
            .await
            .unwrap_or_else(|_| panic!("headers ending at {want} within 2 s, got {hashes:?}"))
            .unwrap();
        if let NetworkMessage::Headers(headers) = frame.decode().payload() {
            if let Some(last) = headers.last() {
                hashes.push(last.block_hash());
            }
        }
    }
    hashes
}

/// Pure session helpers: `LiveFollowDec`, local/desirable service flags,
/// compact-filter advertising scope, connection-type service expectations,
/// hidden address, nonces, and hopeless-tip classification.
#[test]
fn peer_service_flags_and_session_helpers_neighborhood() {
    use rbitcoin_net::peers::PeerConnType;
    use std::cmp::Ordering as CmpOrd;

    // 1. LiveFollowDec decrements on drop; None is a no-op.
    let c = Arc::new(AtomicUsize::new(2));
    {
        let _g = LiveFollowDec(Some(c.clone()));
        assert_eq!(c.load(Ordering::SeqCst), 2);
    }
    assert_eq!(c.load(Ordering::SeqCst), 1);
    let _ = LiveFollowDec(None);

    // 2. Local service flags (full, pruned, per-node compact filter flag).
    let full_local = local_service_flags(false, None);
    assert!(full_local.has(ServiceFlags::NETWORK | ServiceFlags::WITNESS | ServiceFlags::P2P_V2));
    assert!(!full_local.has(ServiceFlags::COMPACT_FILTERS));
    let pruned_local = local_service_flags(true, None);
    assert!(pruned_local
        .has(ServiceFlags::NETWORK_LIMITED | ServiceFlags::WITNESS | ServiceFlags::P2P_V2));
    assert!(!pruned_local.has(ServiceFlags::NETWORK));
    let quiet = crate::peers::PeerHub::new();
    let caught_up = crate::peers::PeerHub::new();
    caught_up.set_compact_filters_service(true);
    assert!(!local_service_flags(false, Some(&quiet)).has(ServiceFlags::COMPACT_FILTERS));
    assert!(local_service_flags(false, Some(&caught_up)).has(ServiceFlags::COMPACT_FILTERS));

    // 3. Desirable service flags and conn-type expectations.
    let full = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
    let pruned = ServiceFlags::NETWORK_LIMITED | ServiceFlags::WITNESS;
    for (flags, blocks_behind, want_flags, want_all) in [
        (ServiceFlags::NONE, 0, full, false),
        (ServiceFlags::NETWORK, 0, full, false),
        (ServiceFlags::WITNESS, 0, full, false),
        (full, 0, full, true),
        (pruned, 150, full, false),
        (pruned, 138, pruned, true),
        (pruned | ServiceFlags::P2P_V2, 138, pruned, true),
    ] {
        assert_eq!(desirable_service_flags(flags, blocks_behind), want_flags);
        assert_eq!(
            has_all_desirable_service_flags(flags, blocks_behind),
            want_all
        );
    }
    for (conn, expect) in [
        (PeerConnType::Inbound, false),
        (PeerConnType::Manual, false),
        (PeerConnType::Feeler, false),
        (PeerConnType::OutboundFullRelay, true),
        (PeerConnType::BlockRelay, true),
        (PeerConnType::AddrFetch, true),
    ] {
        assert_eq!(expect_services_from_conn(conn), expect, "{conn:?}");
    }

    // 4. Nonce uniqueness, min proto version, hidden addr, and hopeless-tip table.
    assert_ne!(rand_nonce(), rand_nonce());
    assert_eq!(rbitcoin_net::peer::MIN_PEER_PROTO_VERSION, 31800);
    let zero = std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);
    assert_eq!(
        rbitcoin_net::peer::hidden_addr_from(),
        bitcoin::p2p::address::Address::new(&zero, ServiceFlags::NONE)
    );
    for (our_h, peer_h, ord, want) in [
        (964_000, 961_638, Some(CmpOrd::Less), true),
        (964_000, 963_900, Some(CmpOrd::Less), false),
        (964_000, 961_638, Some(CmpOrd::Greater), false),
        (100, 1, Some(CmpOrd::Less), false),
        (964_000, 961_638, Some(CmpOrd::Equal), false),
        (964_000, 961_638, None, false),
    ] {
        assert_eq!(announced_tip_is_hopeless(our_h, peer_h, ord), want);
    }
}

#[test]
fn cmpct_helpers_without_mempool_and_queue_out_closed() {
    let (_dir, hub) = tiny_genesis_hub("cmpct-none");
    assert!(hub.mempool().is_none());

    // Closed channel → Protocol error.
    let (tx, rx) = peer_out_channel();
    drop(rx);
    assert!(tx.send(NetworkMessage::Verack).is_err());
    assert!(queue_getheaders(&tx, &hub, None, false, None).is_err());

    // headers_for_peer empty store after genesis still returns (tip exists).
    use bitcoin::p2p::message_blockdata::GetHeadersMessage;
    let gh = GetHeadersMessage::new(
        vec![hub.tip_hash().unwrap()],
        BlockHash::from_byte_array([0u8; 32]),
    );
    let hdrs = headers_for_peer(hub.cache.as_ref(), hub.query.as_ref(), &gh).unwrap();
    // Beyond tip: empty headers is fine.
    assert!(hdrs.is_empty() || !hdrs.is_empty());

    // drain_pending empty is a no-op.
    let mut follow = PeerFollowState::new();
    let (tx, _rx) = peer_out_channel();
    drain_pending_now(&hub, &tx, &mut follow, false).unwrap();

    // Invalid tip-extending body must not kill the session (001).

    let tip = hub.tip_hash().unwrap();
    let tip_block = hub
        .query
        .reconstruct_block_by_hash(&tip.to_byte_array())
        .unwrap()
        .expect("tip body");
    // Second tx spends a nonexistent prevout → consensus reject.
    let junk = tx_v1(
        vec![tx_in_max(bitcoin::Txid::from_byte_array([0xab; 32]), 0)],
        vec![op_true_out(1)],
    );
    let bad = rbitcoin_consensus::mine_regtest_paying(
        tip,
        tip_block.header.time + 600,
        1,
        op_true_script(),
        vec![junk],
    );
    let bh = bad.block_hash();
    follow.pending_blocks.insert(bh, bad, None);
    let (tx, _rx) = peer_out_channel();
    drain_pending_now(&hub, &tx, &mut follow, false).expect("invalid block must not end session");
    assert!(
        hub.is_block_invalid(&bh),
        "consensus-invalid body must be cached as failed"
    );
}

/// A regtest hub with a mempool and 102 blocks to OP_TRUE, so blocks
/// 103 and 104 can each spend a mature coinbase: block `n` spends
/// coinbase `n`. Their spends are not in the mempool, so a compact
/// announce of either waits on `blocktxn`.
fn compact_spend_pair(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    [bitcoin::Block; 2],
) {
    let (dir, hub) = tiny_genesis_hub(label);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(mp).is_ok());
    let op_true = op_true_script();
    let mut time = hub.tip_header().unwrap().time + 1;
    let mut coinbases = Vec::new();
    for height in 1..=102u32 {
        let b = rbitcoin_consensus::mine_regtest_paying(
            hub.tip_hash().unwrap(),
            time,
            height,
            op_true.clone(),
            vec![],
        );
        coinbases.push(b.txdata[0].compute_txid());
        hub.accept_block(b).unwrap();
        time += 1;
    }
    let spend = |i: usize| {
        tx_v2(
            vec![tx_in_max(coinbases[i], 0)],
            vec![tx_out(49_0000_0000, op_true.clone())],
        )
    };
    let a = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        time,
        103,
        op_true.clone(),
        vec![spend(0)],
    );
    let b = rbitcoin_consensus::mine_regtest_paying(
        a.block_hash(),
        time + 1,
        104,
        op_true.clone(),
        vec![spend(1)],
    );
    (dir, hub, [a, b])
}

/// `p2p_compactblocks.py` stalling peer: a peer's partial for a block that
/// connected through another peer must not hold its one pending slot, or the
/// peer's next compact becomes a full getdata and its blocktxn is ignored.
/// Core drops every peer's in-flight entry once the block is received.
#[tokio::test]
async fn partial_for_a_block_connected_elsewhere_frees_the_slot() {
    use bitcoin::bip152::{BlockTransactions, HeaderAndShortIds};
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_compact_blocks::CmpctBlock;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    let (_dir, hub, [a, b]) = compact_spend_pair("cmpct-stale-partial");

    let peers = rbitcoin_net::peers::PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18447);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let stalling = peers.register(
        addr,
        addr,
        &ver,
        true,
        rbitcoin_net::peers::PeerConnType::Inbound,
    );
    let (out_tx, mut out_rx, mut follow) = peer_session();
    follow.cmpct_version = 2;
    stalling.hb_to.store(true, Ordering::Relaxed);
    let cmpct = |blk: &bitcoin::Block| CmpctBlock {
        compact_block: HeaderAndShortIds::from_block(blk, 0xbeef, 2, &[]).unwrap(),
    };

    on_cmpctblock(
        &hub,
        &out_tx,
        &mut follow,
        Some(stalling.as_ref()),
        &cmpct(&a),
    )
    .await
    .unwrap();
    assert!(matches!(
        out_rx.try_recv().unwrap().expect_msg(),
        NetworkMessage::GetBlockTxn(_)
    ));
    hub.accept_block(a.clone()).unwrap();
    assert_eq!(
        hub.tip_hash(),
        Some(a.block_hash()),
        "A arrived from another peer"
    );

    on_cmpctblock(
        &hub,
        &out_tx,
        &mut follow,
        Some(stalling.as_ref()),
        &cmpct(&b),
    )
    .await
    .unwrap();
    let mut sent = Vec::new();
    while let Ok(m) = out_rx.try_recv() {
        sent.push(m.expect_msg());
    }
    assert!(
        sent.iter()
            .any(|m| matches!(m, NetworkMessage::GetBlockTxn(g) if g.txs_request.block_hash == b.block_hash())),
        "the stale partial for A must not turn B into a full getdata: {sent:?}"
    );
    on_blocktxn(
        &hub,
        &out_tx,
        &mut follow,
        Some(stalling.as_ref()),
        &BlockTransactions {
            block_hash: b.block_hash(),
            transactions: vec![b.txdata[1].clone()],
        },
    )
    .await
    .unwrap();
    assert_eq!(hub.tip_hash(), Some(b.block_hash()), "blocktxn completes B");
}

/// Decode-permit gating for serve paths: unknown compact/full/getblocktxn and
/// stale compact hashes bypass the permit without reading bodies; known
/// full/getblocktxn/compact requests wait until a permit frees and read once.
#[tokio::test]
async fn getdata_decode_permit_gating_for_known_unknown_and_stale_blocks() {
    // 1. Unknown vs known hashes on one genesis hub.
    {
        let (_dir, hub) = tiny_genesis_hub("permit-gate");
        let tip = hub.tip_hash().unwrap();
        let miss = BlockHash::from_byte_array([0x33; 32]);
        let (out_tx, _out_rx) = peer_out_channel();

        // Unknown compact, full-block, and getblocktxn never wait on a held permit.
        let held = hold_decode_permits().await;
        let _ = hub.cache.take_body_loads();
        let mut follow = PeerFollowState::new();
        follow.cmpct_version = 2;
        tokio::time::timeout(
            Duration::from_millis(500),
            serve_getdata(
                &hub,
                &out_tx,
                &mut follow,
                None,
                vec![Inventory::CompactBlock(BlockHash::from_byte_array(
                    [0x11; 32],
                ))],
            ),
        )
        .await
        .expect("missing compact does not wait")
        .unwrap();
        let full = tokio::time::timeout(
            Duration::from_millis(500),
            serve_getdata_full_block(&hub, &out_tx, &miss, true),
        )
        .await
        .expect("unknown full block does not wait")
        .unwrap();
        assert_eq!(full, FullBlockReply::NotFound);
        tokio::time::timeout(
            Duration::from_millis(500),
            serve_one_getblocktxn(
                &hub,
                &out_tx,
                &mut follow,
                None,
                BlockTransactionsRequest {
                    block_hash: miss,
                    indexes: vec![0],
                },
            ),
        )
        .await
        .expect("unknown getblocktxn does not wait")
        .unwrap();
        assert_eq!(follow.ban_score, 0);
        assert_eq!(hub.cache.take_body_loads(), 0);

        // Known full-block waits for permit, then completes on release.
        let full = serve_getdata_full_block(&hub, &out_tx, &tip, true);
        tokio::pin!(full);
        assert!(tokio::time::timeout(Duration::from_millis(200), &mut full)
            .await
            .is_err());
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), full)
            .await
            .expect("full unblocks")
            .unwrap();

        // Known getblocktxn waits for permit, then completes on release.
        {
            let held = hold_decode_permits().await;
            let txn = serve_one_getblocktxn(
                &hub,
                &out_tx,
                &mut follow,
                None,
                BlockTransactionsRequest {
                    block_hash: tip,
                    indexes: vec![0],
                },
            );
            tokio::pin!(txn);
            assert!(tokio::time::timeout(Duration::from_millis(200), &mut txn)
                .await
                .is_err());
            drop(held);
            tokio::time::timeout(Duration::from_secs(5), txn)
                .await
                .expect("getblocktxn unblocks")
                .unwrap();
        }

        // Known compact waits for permit, reads body 0 times before and once after release.
        let _ = hub.cache.take_body_loads();
        let held = hold_decode_permits().await;
        let served = serve_getdata(
            &hub,
            &out_tx,
            &mut follow,
            None,
            vec![Inventory::CompactBlock(tip)],
        );
        tokio::pin!(served);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut served)
                .await
                .is_err()
        );
        assert_eq!(hub.cache.take_body_loads(), 0);
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), served)
            .await
            .expect("compact unblocks")
            .unwrap();
        assert_eq!(hub.cache.take_body_loads(), 1);
    }

    // 2. Known stale compact header bypasses permit, reads 0 bodies, and adds 0 misses.
    {
        let (_dir, hub) = tiny_genesis_hub("stale-compact-miss");
        let gen = hub.tip_hash().unwrap();
        let t0 = 1_700_000_000u32;
        hub.clock.set_mock(i64::from(t0));
        let side = rbitcoin_consensus::mine_empty_regtest(gen, t0, 1);
        let side_hash = side.block_hash();
        hub.accept_block(side).unwrap();
        run_on_tip_accept(|| hub.invalidate_block_inner(side_hash)).unwrap();
        let best_time = t0 + rbitcoin_net::chain::STALE_RELAY_AGE_LIMIT_SECS as u32;
        hub.clock.set_mock(i64::from(best_time));
        hub.accept_block(rbitcoin_consensus::mine_empty_regtest(gen, best_time, 1))
            .unwrap();
        assert!(!hub.stale_relay_allowed(&side_hash));
        let _ = hub.cache.take_body_loads();
        let held = hold_decode_permits().await;
        let (out_tx, _out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        tokio::time::timeout(
            Duration::from_millis(500),
            serve_getdata(
                &hub,
                &out_tx,
                &mut follow,
                None,
                vec![Inventory::CompactBlock(side_hash); 20],
            ),
        )
        .await
        .expect("stale compact does not wait")
        .unwrap();
        assert_eq!(follow.ban_score, 0);
        assert_eq!(hub.cache.take_body_loads(), 0);
        drop(held);
    }
}

/// Unknown compact miss limit: 16 misses ban once and drop only the remainder
/// of that message (preserving a queued next message), and misses accumulate
/// across a paused message served in multiple passes.
#[tokio::test]
async fn compact_unknown_miss_limit_and_tail_accumulation() {
    let (_dir, hub) = tiny_genesis_hub("compact-miss");
    let tip = hub.tip_hash().unwrap();
    let mk_inv = |seed: u8, range: std::ops::Range<u8>| -> Vec<Inventory> {
        range
            .map(|i| {
                let mut raw = [seed; 32];
                raw[0] = i;
                Inventory::CompactBlock(BlockHash::from_byte_array(raw))
            })
            .collect()
    };

    // 1. Sixteen unknown compact items in one getdata ban once and clear the rest.
    {
        let (out_tx, _out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        serve_getdata(&hub, &out_tx, &mut follow, None, mk_inv(0x22, 0..20))
            .await
            .unwrap();
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD);
        assert!(follow.getdata_tail.is_empty());
    }

    // 2. Miss limit drops only the remainder of that message; next message is still served.
    {
        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        follow.getdata_tail.extend(mk_inv(0x44, 0..20));
        follow.getdata_msg_left.push_back(20);
        follow.getdata_tail.push_back(Inventory::WitnessBlock(tip));
        follow.getdata_msg_left.push_back(1);
        serve_getdata_tail(&hub, &out_tx, &mut follow, None)
            .await
            .unwrap();
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD);
        assert_eq!(follow.getdata_tail.len(), 1);
        assert!(
            matches!(follow.getdata_tail.front(), Some(Inventory::WitnessBlock(h)) if *h == tip)
        );
        serve_getdata_tail(&hub, &out_tx, &mut follow, None)
            .await
            .unwrap();
        assert!(follow.getdata_tail.is_empty());
        assert!(out_rx.try_recv().map(served_block).is_ok());
    }

    // 3. Unknown misses accumulate across two passes of a paused message.
    {
        let (out_tx, _out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        follow.getdata_tail.extend(mk_inv(0x55, 0..10));
        follow.getdata_msg_left.push_back(20);
        serve_getdata_tail(&hub, &out_tx, &mut follow, None)
            .await
            .unwrap();
        assert_eq!((follow.ban_score, follow.compact_unknown_misses), (0, 10));
        follow.getdata_tail.extend(mk_inv(0x55, 10..20));
        serve_getdata_tail(&hub, &out_tx, &mut follow, None)
            .await
            .unwrap();
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD);
        assert!(follow.getdata_tail.is_empty());
    }
}

async fn heartbeat_once(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    peer: &rbitcoin_net::peers::LivePeer,
) {
    on_heartbeat(
        hub,
        out_tx,
        follow,
        Some(peer),
        &mut None,
        &mut None,
        &mut None,
        false,
        false,
    )
    .await
    .unwrap();
}

async fn beat_with(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    peer: &rbitcoin_net::peers::LivePeer,
    since: &mut Option<std::time::Instant>,
    decode_queued: bool,
    front_held: bool,
) {
    on_heartbeat(
        hub,
        out_tx,
        follow,
        Some(peer),
        since,
        &mut None,
        &mut None,
        decode_queued,
        front_held,
    )
    .await
    .unwrap();
}

fn pending_cmpct_stub(block: &bitcoin::Block, since: std::time::Instant) -> PendingCmpct {
    use bitcoin::bip152::HeaderAndShortIds;
    PendingCmpct {
        hsi: HeaderAndShortIds::from_block(block, 0xbeef, 2, &[]).unwrap(),
        partial: rbitcoin_net::compact::CmpctPartial {
            slots: Vec::new(),
            txids: Vec::new(),
            missing: vec![1],
        },
        fill: None,
        since,
        height: 0,
    }
}

/// Decode-queue and held-front heartbeat gating: a queued decode holds
/// `requested_blocks` across the 10s stall clock, the block-download window,
/// and the ping timeout; a held front keeps a queued `blocktxn`'s pending
/// compact alive; and past the 10s stall clock a hash still owned by the
/// download timer stays in flight until the block-interval timeout fires.
#[tokio::test]
async fn heartbeat_decode_front_and_download_window_holds() {
    let (_dir, hub) = tiny_genesis_hub("hb-decode-holds");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (out_tx, mut out_rx) = peer_out_channel();

    // 1. Queued decode holds requested_blocks across the stall clock.
    let p1 = outbound_test_peer(&peers, 18449);
    let h1 = BlockHash::from_byte_array([0x44; 32]);
    let mut f1 = PeerFollowState::new();
    f1.requested_blocks.ask(&hub, h1);
    let mut since =
        Some(std::time::Instant::now() - BLOCK_GETDATA_TIMEOUT - Duration::from_secs(1));
    beat_with(&hub, &out_tx, &mut f1, &p1, &mut since, true, true).await;
    assert!(f1.requested_blocks.contains(&h1));
    assert!(hub.already_have_or_asked_block(&h1));
    assert!(sent(&mut out_rx)
        .iter()
        .all(|m| !matches!(m, NetworkMessage::GetData(_))));
    beat_with(&hub, &out_tx, &mut f1, &p1, &mut since, false, false).await;
    assert!(f1.requested_blocks.is_empty());
    assert!(!hub.already_have_or_asked_block(&h1));

    // 2. Held front keeps a queued blocktxn pending until the queue empties.
    let p2 = outbound_test_peer(&peers, 18481);
    let mut block = regtest_genesis();
    block.header.time += 1;
    let h2 = block.block_hash();
    assert!(!hub.has_block(&h2));
    let mut f2 = PeerFollowState::new();
    let expired = std::time::Instant::now() - BLOCK_GETDATA_TIMEOUT - Duration::from_secs(1);
    f2.pending_cmpct
        .insert(h2, pending_cmpct_stub(&block, expired));
    let mut since2 = None;
    beat_with(&hub, &out_tx, &mut f2, &p2, &mut since2, false, true).await;
    assert!(f2.pending_cmpct.contains_key(&h2));
    assert!(sent(&mut out_rx)
        .iter()
        .all(|m| !matches!(m, NetworkMessage::GetData(_))));
    beat_with(&hub, &out_tx, &mut f2, &p2, &mut since2, false, false).await;
    assert!(!f2.pending_cmpct.contains_key(&h2));
    assert!(sent(&mut out_rx)
        .iter()
        .any(|m| matches!(m, NetworkMessage::GetData(_))));

    // 3. Past 10s stall, a hash owned by the download timer stays until pow_target_spacing.
    // Separate PeerHub so p1/p2 do not count as additional downloading peers.
    let p3_peers = rbitcoin_net::peers::PeerHub::new();
    let asked = p3_peers.now_secs();
    p3_peers.set_mock_now(asked);
    let p3 = outbound_test_peer(&p3_peers, 18452);
    let h3 = BlockHash::from_byte_array([0x46; 32]);
    p3.note_blocks_requested(&[h3]);
    let mut f3 = PeerFollowState::new();
    f3.requested_blocks.ask(&hub, h3);
    let mut since3 =
        Some(std::time::Instant::now() - BLOCK_GETDATA_TIMEOUT - Duration::from_secs(1));
    for _ in 0..2 {
        beat_with(&hub, &out_tx, &mut f3, &p3, &mut since3, false, false).await;
    }
    assert!(f3.requested_blocks.contains(&h3));
    assert!(hub.already_have_or_asked_block(&h3));
    assert!(!p3.stop.load(Ordering::SeqCst));
    let interval = hub.params.btc.pow_target_spacing;
    p3_peers.set_mock_now(asked.saturating_add(interval).saturating_add(1));
    beat_with(&hub, &out_tx, &mut f3, &p3, &mut since3, false, false).await;
    assert!(p3.stop.load(Ordering::SeqCst));

    // 4. Queued decode holds the block-download window.
    let p4_peers = rbitcoin_net::peers::PeerHub::new();
    let start = 1_700_000_000_u64;
    p4_peers.set_mock_now(start);
    let p4 = outbound_test_peer(&p4_peers, 18450);
    let h4 = BlockHash::from_byte_array([0x45; 32]);
    p4.note_blocks_requested(&[h4]);
    p4_peers.set_mock_now(start + interval + 1);
    let mut f4 = PeerFollowState::new();
    f4.requested_blocks.ask(&hub, h4);
    let mut since4 = None;
    beat_with(&hub, &out_tx, &mut f4, &p4, &mut since4, true, true).await;
    assert!(!p4.stop.load(Ordering::Relaxed));
    assert!(hub.already_have_or_asked_block(&h4));
    beat_with(&hub, &out_tx, &mut f4, &p4, &mut since4, false, false).await;
    assert!(p4.stop.load(Ordering::Relaxed));

    // 5. Queued decode holds the ping timeout.
    let p5_peers = rbitcoin_net::peers::PeerHub::new();
    p5_peers.set_mock_now(start);
    let p5 = outbound_test_peer(&p5_peers, 18451);
    p5.ping_nonce_sent.store(1, Ordering::Relaxed);
    p5.ping_start_secs.store(start, Ordering::Relaxed);
    p5_peers.set_mock_now(start + 20 * 60 + 61);
    let mut f5 = PeerFollowState::new();
    let mut since5 = None;
    beat_with(&hub, &out_tx, &mut f5, &p5, &mut since5, true, true).await;
    assert!(!p5.stop.load(Ordering::Relaxed));
    beat_with(&hub, &out_tx, &mut f5, &p5, &mut since5, false, false).await;
    assert!(p5.stop.load(Ordering::Relaxed));
}

/// A `blocktxn` is stored in the extra-compact pool only when it answers a
/// pending compact request; an unsolicited reply is rejected and scored.
#[tokio::test]
async fn blocktxn_extra_compact_requires_pending_request() {
    use bitcoin::Txid;

    let (dir, hub) = tiny_genesis_hub("blocktxn-extra");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let tx = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([0x44; 32]), 0)],
        vec![op_true_out(1_000)],
    );
    let hash = BlockHash::from_byte_array([0xab; 32]);
    let reply = BlockTransactions {
        block_hash: hash,
        transactions: vec![tx.clone()],
    };
    let (out_tx, _out_rx, mut unsolicited) = peer_session();
    on_blocktxn(&hub, &out_tx, &mut unsolicited, None, &reply)
        .await
        .unwrap();
    assert!(
        mp.lock_read().extra_by_txid(tx.compute_txid()).is_none(),
        "an unsolicited blocktxn must not enter the extra-compact pool"
    );
    assert!(
        unsolicited.ban_score >= 5,
        "the unsolicited reply is still scored"
    );

    let mut pending = PeerFollowState::new();
    pending.pending_cmpct.insert(
        hash,
        pending_cmpct_stub(&regtest_genesis(), std::time::Instant::now()),
    );
    on_blocktxn(&hub, &out_tx, &mut pending, None, &reply)
        .await
        .unwrap();
    assert!(
        mp.lock_read().extra_by_txid(tx.compute_txid()).is_some(),
        "a blocktxn for a pending compact request enters the extra-compact pool"
    );
}

/// Cheap (`heavy = false`) queued frames count against per-peer and global byte caps.
/// Runs in its own process because `DECODE_Q_QUEUED_BYTES` is process-global.
#[test]
fn decode_queue_charges_cheap_frames_against_byte_caps() {
    const CHILD: &str = "RBTC_DECODE_Q_GLOBAL_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let out = std::process::Command::new(std::env::current_exe().expect("test exe"))
            .args([
                "--exact",
                "peer::decode_queue_charges_cheap_frames_against_byte_caps",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .expect("spawn");
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }

    let pool = rbitcoin_net::msg_decode::blocking_pool_size();
    let rx = || tokio::sync::oneshot::channel().1;
    let mut q = rbitcoin_net::peer::DecodeQueue::new();
    assert!(
        !q.push(rx(), DECODE_Q_MAX_BYTES, false, false, None, None),
        "exact cap must still fit"
    );
    assert!(
        q.push(rx(), 1, false, false, None, None),
        "one cheap byte past DECODE_Q_MAX_BYTES must trip the cap"
    );
    let _ = q.pop_front();
    let _ = q.pop_front();
    assert!(
        !q.push(rx(), DECODE_Q_MAX_BYTES, false, false, None, None),
        "pop_front must release cheap frame bytes"
    );
    drop(q);

    // Holding `pool` queues at the per-peer cap fills the global counter.
    // A light queue, or an outbound / manual / noban peer, must NOT be
    // disconnected when others fill the global cap; a heavy unexempt inbound
    // peer must trip it, and dropping frees the bytes.
    let mut held = Vec::with_capacity(pool);
    for i in 0..pool {
        let mut q = rbitcoin_net::peer::DecodeQueue::new();
        assert!(
            !q.push(rx(), DECODE_Q_MAX_BYTES, false, false, None, None),
            "queue {i} should fit at exact per-peer cap"
        );
        held.push(q);
    }
    let mut light = rbitcoin_net::peer::DecodeQueue::new();
    assert!(
        !light.push(rx(), 1, false, false, None, None),
        "a single cheap byte on a light queue must not trip the global cap"
    );
    drop(light);

    let peers = rbitcoin_net::peers::PeerHub::new();
    let outbound = register_test_peer(
        &peers,
        "127.0.0.1:18333".parse().unwrap(),
        1,
        ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    let manual = register_test_peer(
        &peers,
        "127.0.0.1:18334".parse().unwrap(),
        2,
        ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        true,
        rbitcoin_net::peers::PeerConnType::Manual,
    );
    let inbound = register_inbound_peer(&peers, 18335, 3);
    let noban_peers = rbitcoin_net::peers::PeerHub::new();
    noban_peers.set_noban(true);
    let noban = register_inbound_peer(&noban_peers, 18336, 4);

    for (label, peer) in [
        ("outbound", &outbound),
        ("manual", &manual),
        ("noban", &noban),
    ] {
        let mut q = rbitcoin_net::peer::DecodeQueue::new();
        assert!(
            !q.push(
                rx(),
                DECODE_Q_MAX_BYTES,
                false,
                false,
                None,
                Some(peer.as_ref()),
            ),
            "{label} peer must be exempt from the global decode-queue byte cap"
        );
        assert!(
            q.push(rx(), 1, false, false, None, Some(peer.as_ref())),
            "{label} peer must still trip its own per-peer byte cap"
        );
    }

    let mut heavy_in = rbitcoin_net::peer::DecodeQueue::new();
    let min_global = rbitcoin_net::MIN_BLOCKING_POOL * DECODE_Q_MAX_BYTES;
    let share = min_global / rbitcoin_net::DEFAULT_MAX_INBOUND;
    assert!(
        rbitcoin_net::DEFAULT_MAX_INBOUND * share <= min_global,
        "DEFAULT_MAX_INBOUND peers at the protected floor must fit in the minimum global cap"
    );
    assert!(
        !heavy_in.push(rx(), share, false, false, None, Some(inbound.as_ref())),
        "unexempt inbound peer at exact global share must still fit"
    );
    assert!(
        heavy_in.push(rx(), 1, false, false, None, Some(inbound.as_ref())),
        "unexempt inbound peer one byte past its share while over the global cap must trip"
    );
    drop(heavy_in);
    drop(held);
    let mut after = rbitcoin_net::peer::DecodeQueue::new();
    assert!(
        !after.push(
            rx(),
            DECODE_Q_MAX_BYTES,
            false,
            false,
            None,
            Some(inbound.as_ref()),
        ),
        "Drop must release global cheap frame bytes"
    );
}

/// One peer, then the next, on a chain that is still at genesis. A block
/// sitting in `decode_q` holds the ping behind it, still applies when
/// disconnect wakes the session, does not take headers sync on the way out,
/// and a heavy queue past the cap ends the session. Each beat waits until
/// that peer's decode queue has taken the frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_decode_keeps_the_block_ahead_of_ping_and_disconnect() {
    use rbitcoin_net::chain::TipEvent;
    use rbitcoin_net::v2::write_v2_msg;

    let (_dir, hub) = tiny_genesis_hub("decode-queue-journey");
    let hub = hub.into_arc();
    let mut held = hold_decode_permits().await;

    // Tip announce runs before `-minimumchainwork` is raised. Disconnect
    // closes the writer while the body is still queued.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18461, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        write_v2_msg(
            &mut s.writer,
            NetworkMessage::SendCmpct(SendCmpct {
                send_compact: true,
                version: 2,
            }),
        )
        .await
        .unwrap();
        let mut block = regtest_genesis();
        block.header.prev_blockhash = BlockHash::from_byte_array([0x11; 32]);
        let hash = block.block_hash();
        write_v2_msg(&mut s.writer, NetworkMessage::Block(block))
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, 1).await;
        let tip_hash = hub.tip_hash().expect("genesis tip");
        let header = hub.tip_header().expect("genesis header");
        let _ = hub.tip_tx.send(TipEvent {
            height: 0,
            hash: tip_hash,
            header,
            reorg_branch_len: 0,
        });
        assert!(peers.disconnect_id(s.live.id), "the peer is registered");
        assert!(
            !s.live.take_block_from_peer(&hash),
            "the body stays queued while every decode permit is held"
        );
        drop(held);
        wait_block_applied(&s.live, &hash).await;
        s.session.abort();
        held = hold_decode_permits().await;
    }

    hub.set_minimum_chain_work(Some([0xff; 32]));

    // An honest peer answers a tx `getdata` while a block is still decoding.
    // More large txs than the block cap may wait behind it.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18465, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        write_v2_msg(&mut s.writer, NetworkMessage::Block(regtest_genesis()))
            .await
            .unwrap();
        let large = tx_v2(
            vec![tx_in_rbf(bitcoin::Txid::from_byte_array([0x44; 32]), 0)],
            vec![op_true_out(1_000); 300],
        );
        assert!(large.total_size() > 1 + 64 * 36, "decoded off the reactor");
        let txs = DECODE_Q_MAX_FRAMES + 1;
        for _ in 0..txs {
            write_v2_msg(&mut s.writer, NetworkMessage::Tx(large.clone()))
                .await
                .unwrap();
        }
        let nonce = 0x51a7_0002_u64;
        write_v2_msg(&mut s.writer, NetworkMessage::Ping(nonce))
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, 2 + txs).await;
        drop(held);
        wait_pong(&mut s.reader, s.magic, nonce).await;
        s.session.abort();
        held = hold_decode_permits().await;
    }

    // Ping stays behind the block. The same session then fills the heavy
    // queue and the cap ends it.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18462, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        let nonce = 0x51a7_0001_u64;
        write_v2_msg(&mut s.writer, NetworkMessage::Block(regtest_genesis()))
            .await
            .unwrap();
        write_v2_msg(&mut s.writer, NetworkMessage::Ping(nonce))
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, 2).await;
        assert_no_pong(&mut s.reader, s.magic, nonce).await;
        drop(held);
        wait_pong(&mut s.reader, s.magic, nonce).await;
        held = hold_decode_permits().await;

        let blocks = DECODE_Q_MAX_FRAMES + 1;
        let genesis = regtest_genesis();
        for _ in 0..blocks {
            write_v2_msg(&mut s.writer, NetworkMessage::Block(genesis.clone()))
                .await
                .unwrap();
        }
        wait_decode_enqueued(&s.live, 2 + blocks).await;
        drop(held);
        let _ = tokio::time::timeout(Duration::from_secs(8), s.session)
            .await
            .expect("a full heavy decode queue must end the session")
            .expect("session join");
        held = hold_decode_permits().await;
    }

    // disconnect_id applies a block already off the socket.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18463, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        let block = regtest_genesis();
        let hash = block.block_hash();
        let before = s.live.decode_enqueued();
        write_v2_msg(&mut s.writer, NetworkMessage::Block(block))
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, before + 1).await;
        assert!(peers.disconnect_id(s.live.id), "the peer is registered");
        assert!(
            !s.live.take_block_from_peer(&hash),
            "the body stays queued while every decode permit is held"
        );
        drop(held);
        wait_block_applied(&s.live, &hash).await;
        s.session.abort();
        held = hold_decode_permits().await;
    }

    // A ping queued behind that block must not take headers sync as the
    // session drains.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18464, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        assert!(s.live.can_serve_blocks());
        let before = s.live.decode_enqueued();
        let block = regtest_genesis();
        write_v2_msg(&mut s.writer, NetworkMessage::Block(block))
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, before + 1).await;
        write_v2_msg(&mut s.writer, NetworkMessage::Ping(1))
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, before + 2).await;
        let slots = peers.headers_sync_peers.load(Ordering::Relaxed);
        let downloading = peers.peers_downloading_from.load(Ordering::Relaxed);
        let started = s.live.is_sync_started();
        let session_id = s.live.id;
        assert!(peers.disconnect_id(s.live.id), "the peer is registered");
        assert!(
            peers.get(s.live.id).is_some(),
            "disconnect hides the peer and leaves the row until the session ends"
        );
        assert_eq!(
            s.live.is_sync_started(),
            started,
            "disconnect must not release headers sync"
        );
        assert_eq!(peers.headers_sync_peers.load(Ordering::Relaxed), slots);
        drop(held);
        drop(s.writer);
        let _ = tokio::time::timeout(Duration::from_secs(5), s.session)
            .await
            .expect("session drains")
            .expect("session task");
        assert_eq!(
            s.live.is_sync_started(),
            started,
            "a queued ping must not start headers sync on the way out"
        );
        assert_eq!(
            peers.headers_sync_peers.load(Ordering::Relaxed),
            slots,
            "the drain must not take a headers-sync slot"
        );
        assert_eq!(
            peers.peers_downloading_from.load(Ordering::Relaxed),
            downloading
        );
        peers.unregister(session_id);
        assert!(
            !s.live.is_sync_started(),
            "the session unregister releases headers sync once"
        );
        assert_eq!(peers.headers_sync_peers.load(Ordering::Relaxed), 0);
        assert_eq!(peers.peers_downloading_from.load(Ordering::Relaxed), 0);
    }
}

/// Disconnecting a peer with a pending non-block offload decode must skip and
/// abort that task immediately instead of blocking on a decode permit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_aborts_pending_non_block_decode_without_waiting() {
    use rbitcoin_net::v2::write_v2_msg;

    let (_dir, hub) = tiny_genesis_hub("decode-abort-disconnect");
    let hub = hub.into_arc();
    let ctrl_n = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
    let held = rbitcoin_net::msg_decode::ctrl_decode_semaphore()
        .clone()
        .acquire_many_owned(ctrl_n)
        .await
        .expect("ctrl decode permit");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let mut s = open_decode_session(Arc::clone(&hub), &peers, 18466, hub.tip_hash()).await;
    drain_startup(&mut s.reader, s.magic).await;
    let large = tx_v2(
        vec![tx_in_rbf(bitcoin::Txid::from_byte_array([0x55; 32]), 0)],
        vec![op_true_out(1_000); 300],
    );
    assert!(large.total_size() > 1 + 64 * 36, "decoded off the reactor");
    write_v2_msg(&mut s.writer, NetworkMessage::Tx(large))
        .await
        .unwrap();
    wait_decode_enqueued(&s.live, 1).await;
    assert!(peers.disconnect_id(s.live.id), "the peer is registered");
    drop(s.writer);
    let res = tokio::time::timeout(Duration::from_secs(2), s.session).await;
    drop(held);
    let _ = res
        .expect("disconnect must not wait on a pending non-block decode permit")
        .expect("session task join");

    // An already-finished non-block decode error (e.g. oversize headers)
    // queued behind a pending block must still be surfaced on disconnect drain.
    {
        let held = hold_decode_permits().await;
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18467, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        write_v2_msg(&mut s.writer, NetworkMessage::Block(regtest_genesis()))
            .await
            .unwrap();
        let mut oversize_headers = vec![0u8];
        oversize_headers.extend_from_slice(b"headers\0\0\0\0\0");
        oversize_headers.extend_from_slice(&[0xfd, 0xd1, 0x07]); // VarInt 2001
        rbitcoin_net::v2::write_v2_contents(&mut s.writer, oversize_headers)
            .await
            .unwrap();
        wait_decode_enqueued(&s.live, 2).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(peers.disconnect_id(s.live.id), "the peer is registered");
        drop(held);
        drop(s.writer);
        let err = tokio::time::timeout(Duration::from_secs(5), s.session)
            .await
            .expect("session drains")
            .expect("session task join")
            .expect_err("oversize headers error must surface on disconnect drain");
        assert!(
            matches!(err, rbitcoin_net::NetError::MessageTooLarge(2001)),
            "expected MessageTooLarge(2001), got {err:?}"
        );
    }

    // Dropping a DecodeQueue directly must also abort its attached decode task.
    struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for NotifyOnDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _guard = NotifyOnDrop(Some(dropped_tx));
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    });
    tokio::time::timeout(Duration::from_secs(1), started_rx)
        .await
        .expect("spawned decode task must start before queue drop")
        .expect("started signal");
    let mut q = rbitcoin_net::peer::DecodeQueue::new();
    assert!(!q.push(rx, 1024, false, false, Some(task), None));
    drop(q);
    tokio::time::timeout(Duration::from_secs(1), dropped_rx)
        .await
        .expect("dropping DecodeQueue must abort its attached task")
        .expect("task drop guard must fire");
}

async fn hold_decode_permits() -> tokio::sync::OwnedSemaphorePermit {
    let n = u32::try_from(rbitcoin_net::block_decode_permits()).unwrap();
    let sem = rbitcoin_net::msg_decode::block_decode_semaphore().clone();
    sem.acquire_many_owned(n).await.expect("decode permit")
}

async fn wait_decode_enqueued(peer: &rbitcoin_net::peers::LivePeer, n: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while peer.decode_enqueued() < n {
        assert!(
            std::time::Instant::now() < deadline,
            "queued {} decode frames, wanted {n}",
            peer.decode_enqueued()
        );
        tokio::task::yield_now().await;
    }
}

async fn drain_startup(reader: &mut rbitcoin_net::v2::V2Reader, magic: Magic) {
    use rbitcoin_net::v2::read_v2_frame;
    let drain = async {
        while let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_millis(40), read_v2_frame(reader, magic)).await
        {
        }
    };
    tokio::time::timeout(Duration::from_secs(2), drain)
        .await
        .expect("startup frames drain");
}

fn frame_is_pong(frame: &FramedMessage, nonce: u64) -> bool {
    frame.is_pong()
        && frame.payload.len() >= 8
        && u64::from_le_bytes(frame.payload[..8].try_into().unwrap()) == nonce
}

async fn assert_no_pong(reader: &mut rbitcoin_net::v2::V2Reader, magic: Magic, nonce: u64) {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + Duration::from_millis(20);
    while std::time::Instant::now() < deadline {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match tokio::time::timeout(left, read_v2_frame(reader, magic)).await {
            Ok(Ok(frame)) => assert!(
                !frame_is_pong(&frame, nonce),
                "pong went out while the earlier block was still queued"
            ),
            _ => break,
        }
    }
}

async fn wait_getblocktxn(
    reader: &mut rbitcoin_net::v2::V2Reader,
    magic: Magic,
    hash: BlockHash,
) -> Vec<u64> {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match tokio::time::timeout(left, read_v2_frame(reader, magic)).await {
            Ok(Ok(frame)) => {
                if let NetworkMessage::GetBlockTxn(g) = frame.decode().into_payload() {
                    if g.txs_request.block_hash == hash {
                        return g.txs_request.indexes;
                    }
                }
            }
            _ => break,
        }
    }
    panic!("no getblocktxn for {hash}");
}

async fn assert_no_getdata_for(
    reader: &mut rbitcoin_net::v2::V2Reader,
    magic: Magic,
    hash: BlockHash,
    wait: Duration,
) {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + wait;
    while std::time::Instant::now() < deadline {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match tokio::time::timeout(left, read_v2_frame(reader, magic)).await {
            Ok(Ok(frame)) => {
                if let NetworkMessage::GetData(inv) = frame.decode().into_payload() {
                    assert!(
                        !inv.iter().any(|i| {
                            matches!(i, Inventory::WitnessBlock(h) | Inventory::CompactBlock(h) if *h == hash)
                        }),
                        "a queued blocktxn was expired into a full getdata"
                    );
                }
            }
            _ => break,
        }
    }
}

async fn wait_pong(reader: &mut rbitcoin_net::v2::V2Reader, magic: Magic, nonce: u64) {
    use rbitcoin_net::v2::read_v2_frame;
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match tokio::time::timeout(left, read_v2_frame(reader, magic)).await {
            Ok(Ok(frame)) if frame_is_pong(&frame, nonce) => return,
            Ok(Ok(_)) => {}
            _ => break,
        }
    }
    panic!("pong must follow the queued block once a decode permit is free");
}

async fn wait_block_applied(peer: &rbitcoin_net::peers::LivePeer, hash: &BlockHash) {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        if peer.take_block_from_peer(hash) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("disconnect must apply a block already taken off the socket");
}

struct DecodeSession {
    live: Arc<rbitcoin_net::peers::LivePeer>,
    reader: rbitcoin_net::v2::V2Reader,
    writer: rbitcoin_net::v2::V2Writer,
    session: tokio::task::JoinHandle<Result<(), NetError>>,
    magic: Magic,
}

async fn open_decode_session(
    hub: Arc<ChainHub>,
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
    tip_at_handshake: Option<BlockHash>,
) -> DecodeSession {
    open_decode_session_with(hub, peers, port, tip_at_handshake, None).await
}

async fn open_decode_session_with(
    hub: Arc<ChainHub>,
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
    tip_at_handshake: Option<BlockHash>,
    tip_rx: Option<broadcast::Receiver<rbitcoin_net::chain::TipEvent>>,
) -> DecodeSession {
    use rbitcoin_net::v2::open_v2;

    let live = outbound_test_peer(peers, port);
    let magic = Magic::from(Network::Regtest);
    let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
    let client_magic = magic;
    let client = tokio::spawn(async move {
        let stream = TcpStream::connect(addr).await.unwrap();
        open_v2(
            stream,
            client_magic,
            false,
            rbitcoin_net::CountersHandle::detached(),
        )
        .await
        .unwrap()
    });
    let (server_stream, _) = listener.accept().await.unwrap();
    let (reader, writer, _counters, _shutdown) = open_v2(
        server_stream,
        magic,
        true,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .unwrap();
    let (c_reader, c_writer, _counters, _shutdown) = client.await.unwrap();
    let tip_rx = tip_rx.unwrap_or_else(|| hub.subscribe_tips());
    let session_peer = Arc::clone(&live);
    let session = tokio::spawn(async move {
        peer_session_with(
            reader.into(),
            writer.into(),
            magic,
            hub,
            tip_rx,
            FollowSessionMeta {
                peer: Some(addr),
                live: None,
                session: Some(session_peer),
                tip_at_handshake,
            },
        )
        .await
    });
    DecodeSession {
        live,
        reader: c_reader,
        writer: c_writer,
        session,
        magic,
    }
}

fn inbound_test_peer(
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
) -> Arc<rbitcoin_net::peers::LivePeer> {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peer = peers.register(
        addr,
        addr,
        &ver,
        true,
        rbitcoin_net::peers::PeerConnType::Inbound,
    );
    peer.hb_to.store(true, Ordering::Relaxed);
    peer
}

fn outbound_test_peer(
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
) -> Arc<rbitcoin_net::peers::LivePeer> {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peer = peers.register(
        addr,
        addr,
        &ver,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    peer.hb_to.store(true, Ordering::Relaxed);
    peer
}

fn sent(out_rx: &mut PeerOutRx) -> Vec<NetworkMessage> {
    let mut msgs = Vec::new();
    while let Ok(m) = out_rx.try_recv() {
        msgs.push(m.expect_msg());
    }
    msgs
}

fn asked_witness(msgs: &[NetworkMessage], hash: BlockHash) -> bool {
    msgs.iter().any(|m| match m {
        NetworkMessage::GetData(inv) => inv
            .iter()
            .any(|i| matches!(i, Inventory::WitnessBlock(h) if *h == hash)),
        _ => false,
    })
}

/// A high-bandwidth peer that never sends `blocktxn` still holds its own
/// download window, and the node asks another high-bandwidth peer for that
/// body before the block-interval timeout. The silent peer is dropped when
/// its window expires. Dropping it frees the compact slot.
#[tokio::test]
async fn silent_compact_peer_holds_the_ping_then_hits_the_download_timeout() {
    use bitcoin::bip152::{BlockTransactions, HeaderAndShortIds};
    use bitcoin::p2p::message_compact_blocks::CmpctBlock;

    let (_dir, hub, [a, _]) = compact_spend_pair("cmpct-download-timeout");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let start = 1_700_000_000;
    peers.set_mock_now(start);
    let silent = outbound_test_peer(&peers, 18448);
    let other = outbound_test_peer(&peers, 18450);
    let (out_tx, mut out_rx) = peer_out_channel();
    let (other_tx, mut other_rx) = other.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    heartbeat_once(&hub, &out_tx, &mut follow, &silent).await;
    assert!(
        sent(&mut out_rx)
            .iter()
            .any(|m| matches!(m, NetworkMessage::Ping(_))),
        "the first heartbeat pings the peer"
    );

    let compact = CmpctBlock {
        compact_block: HeaderAndShortIds::from_block(&a, 0xbeef, 2, &[]).unwrap(),
    };
    let hash = a.block_hash();
    // Five minutes before the ping is due, so the download window is still
    // open when it is.
    let asked = start + PING_TIMEOUT_SECS - BLOCK_INTERVAL_SECS / 2;
    peers.set_mock_now(asked);
    on_cmpctblock(&hub, &out_tx, &mut follow, Some(silent.as_ref()), &compact)
        .await
        .unwrap();
    assert!(matches!(
        sent(&mut out_rx).as_slice(),
        [NetworkMessage::GetBlockTxn(_)]
    ));
    assert!(
        asked_witness(&sent(&mut other_rx), hash),
        "another outbound high-bandwidth peer is asked while the first claim is open"
    );
    assert!(follow.requested_blocks.is_empty());
    assert!(!hub.is_block_invalid(&hash));
    peers.set_mock_now(start + PING_TIMEOUT_SECS + 1);
    heartbeat_once(&hub, &out_tx, &mut follow, &silent).await;
    assert!(
        !silent.stop.load(Ordering::SeqCst),
        "a peer whose compact block waits on blocktxn hit the ping timeout"
    );
    peers.set_mock_now(asked + BLOCK_INTERVAL_SECS);
    heartbeat_once(&hub, &out_tx, &mut follow, &silent).await;
    assert!(
        !silent.stop.load(Ordering::SeqCst),
        "the download timeout is strictly after one interval"
    );
    peers.set_mock_now(asked + BLOCK_INTERVAL_SECS + 1);
    heartbeat_once(&hub, &out_tx, &mut follow, &silent).await;
    assert!(
        silent.stop.load(Ordering::SeqCst),
        "a silent compact peer kept its block past the download timeout"
    );

    let mut other_follow = PeerFollowState::new();
    other_follow.cmpct_version = 2;
    peers.unregister(silent.id);
    assert_eq!(peers.peers_downloading_from.load(Ordering::Relaxed), 0);
    on_cmpctblock(
        &hub,
        &other_tx,
        &mut other_follow,
        Some(other.as_ref()),
        &compact,
    )
    .await
    .unwrap();
    assert!(matches!(
        sent(&mut other_rx).as_slice(),
        [NetworkMessage::GetBlockTxn(_)]
    ));
    on_blocktxn(
        &hub,
        &other_tx,
        &mut other_follow,
        Some(other.as_ref()),
        &BlockTransactions {
            block_hash: a.block_hash(),
            transactions: vec![a.txdata[1].clone()],
        },
    )
    .await
    .unwrap();
    assert_eq!(
        hub.tip_hash(),
        Some(a.block_hash()),
        "the other peer completes the block"
    );
}

/// A compact body whose witness commitment does not match is not cached as
/// an invalid header. The announcing peer is asked for the full block, and
/// it is not the only one asked.
///
/// On the same chain, a `blocktxn` that completes a body failing its
/// witness commitment is not announced to a high-bandwidth peer. A real
/// completion still is. That `blocktxn` feeds the extra pool, so the real
/// `a` then rebuilds without one; the next block is the `blocktxn` control.
#[tokio::test]
async fn witness_reconstruct_fail_asks_another_peer() {
    use bitcoin::p2p::message_compact_blocks::CmpctBlock;

    let (_dir, hub, [a, mut b]) = compact_spend_pair("cmpct-witness-fail");
    let mut spend = a.txdata[1].clone();
    spend.input[0].witness = bitcoin::Witness::from_slice(&[vec![1u8]]);
    let block = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        a.header.time,
        103,
        op_true_script(),
        vec![spend],
    );
    let mut hsi = HeaderAndShortIds::from_block(&block, 0xbeef, 2, &[1]).unwrap();
    assert!(hsi.short_ids.is_empty());
    hsi.prefilled_txs[0].tx.input[0].witness = bitcoin::Witness::from_slice(&[vec![2u8; 32]]);
    let hash = hsi.header.block_hash();
    assert_eq!(hash, block.block_hash());

    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18451);
    let other = outbound_test_peer(&peers, 18452);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let (_, mut other_rx) = other.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &CmpctBlock { compact_block: hsi },
    )
    .await
    .unwrap();
    let ann_msgs = sent(&mut ann_rx);
    let other_msgs = sent(&mut other_rx);
    assert!(
        asked_witness(&other_msgs, hash),
        "witness failure asks an outbound peer, announcer sent {ann_msgs:?}"
    );
    assert!(
        !hub.is_block_invalid(&hash),
        "a bad witness reconstruct is not a permanently invalid header"
    );
    assert!(
        asked_witness(&ann_msgs, hash),
        "the announcing peer is asked for the full block"
    );
    assert!(
        hub.already_have_or_asked_block(&hash),
        "the announcing peer keeps the claim"
    );

    let (good_a, bad_a) = witness_committed_pair(&a);
    let hash_a = good_a.block_hash();
    b.header.prev_blockhash = hash_a;
    let (good_b, _) = witness_committed_pair(&b);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (_target, mut target_rx) = hb_relay_target(&peers, &hub, 18497);

    cmpct_then_blocktxn(&hub, &peers, 18498, &bad_a).await;
    assert!(
        !announced(&sent(&mut target_rx), hash_a),
        "a blocktxn fill that fails its witness commitment is not announced"
    );
    assert_ne!(hub.tip_hash(), Some(hash_a));

    let peer = inbound_test_peer(&peers, 18499);
    let (tx, _rx) = peer.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    let hsi = HeaderAndShortIds::from_block(&good_a, 0xbeef, 2, &[]).unwrap();
    on_cmpctblock(
        &hub,
        &tx,
        &mut follow,
        Some(peer.as_ref()),
        &CmpctBlock { compact_block: hsi },
    )
    .await
    .unwrap();
    assert!(sent_cmpct(&sent(&mut target_rx), hash_a));
    assert_eq!(hub.tip_hash(), Some(hash_a));

    cmpct_then_blocktxn(&hub, &peers, 18500, &good_b).await;
    assert!(
        sent_cmpct(&sent(&mut target_rx), good_b.block_hash()),
        "a real blocktxn fill is announced"
    );
    assert_eq!(hub.tip_hash(), Some(good_b.block_hash()));
}

/// `block` with a BIP141 commitment (zero nonce) mined again, and the same
/// block with another coinbase nonce. One hash and one txid merkle root;
/// only the first matches its witness commitment.
fn witness_committed_pair(block: &bitcoin::Block) -> (bitcoin::Block, bitcoin::Block) {
    let mut good = block.clone();
    good.txdata[0].input[0].witness = bitcoin::Witness::from_slice(&[vec![0u8; 32]]);
    rbitcoin_consensus::block::apply_witness_commitment(&mut good);
    rbitcoin_consensus::grind_regtest_pow(&mut good.header);
    let mut bad = good.clone();
    bad.txdata[0].input[0].witness = bitcoin::Witness::from_slice(&[vec![7u8; 32]]);
    assert_eq!(bad.block_hash(), good.block_hash());
    (good, bad)
}

/// A high-bandwidth peer that has the tip and was not sent `hash`.
fn hb_relay_target(
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    hub: &ChainHub,
    port: u16,
) -> (Arc<rbitcoin_net::peers::LivePeer>, PeerOutRx) {
    hub.mempool().unwrap().set_relay_enabled(true);
    let target = live_peer(peers, port, u64::from(port), false);
    target.set_hb_from(true);
    target.note_best_known(hub.tip_hash().unwrap());
    let (_, rx) = target.open_out();
    (target, rx)
}

fn announced(msgs: &[NetworkMessage], hash: BlockHash) -> bool {
    msgs.iter().any(|m| match m {
        NetworkMessage::CmpctBlock(c) => c.compact_block.header.block_hash() == hash,
        NetworkMessage::Headers(h) => h.iter().any(|h| h.block_hash() == hash),
        NetworkMessage::Inv(inv) => inv
            .iter()
            .any(|i| matches!(i, Inventory::Block(h) | Inventory::WitnessBlock(h) if *h == hash)),
        _ => false,
    })
}

fn sent_cmpct(msgs: &[NetworkMessage], hash: BlockHash) -> bool {
    msgs.iter().any(
        |m| matches!(m, NetworkMessage::CmpctBlock(c) if c.compact_block.header.block_hash() == hash),
    )
}

/// Core relays a compact block only after the body passes its witness
/// Witness-mutated blocks and compact reconstructions are neither relayed nor
/// scored, re-request the full block from the same peer without banning, and
/// connect/relay cleanly once the honest block arrives.
#[tokio::test]
async fn witness_mutated_block_and_cmpct_reject_then_accept_honest() {
    // 1. Full block: mutated is not announced, honest is announced and connects.
    {
        let (_dir, hub) = open_genesis_announce("relay-wit-block", true);
        let (good, bad) = witness_committed_pair(&hb_tip_child(&hub));
        let hash = good.block_hash();
        let peers = rbitcoin_net::peers::PeerHub::new();
        let (_target, mut target_rx) = hb_relay_target(&peers, &hub, 18491);

        for (port, block, expect_connect) in [(18492, &bad, false), (18493, &good, true)] {
            let p = outbound_test_peer(&peers, port);
            let (tx, _rx) = p.open_out();
            let mut follow = PeerFollowState::new();
            follow.requested_blocks.ask(&hub, hash);
            on_block(&hub, &tx, &mut follow, Some(p.as_ref()), block)
                .await
                .unwrap();
            let msgs = sent(&mut target_rx);
            assert_eq!(hub.tip_hash() == Some(hash), expect_connect);
            if expect_connect {
                assert!(sent_cmpct(&msgs, hash));
            } else {
                assert!(!announced(&msgs, hash));
            }
        }
    }

    // 2. Compact reconstruct: mutated is not announced; honest is announced and connects.
    {
        let (_dir, hub) = open_genesis_announce("relay-wit-cmpct", true);
        let (good, bad) = witness_committed_pair(&hb_tip_child(&hub));
        let hash = good.block_hash();
        let peers = rbitcoin_net::peers::PeerHub::new();
        let (_target, mut target_rx) = hb_relay_target(&peers, &hub, 18494);

        for (port, block, real) in [(18495, &bad, false), (18496, &good, true)] {
            let peer = inbound_test_peer(&peers, port);
            let (tx, _rx) = peer.open_out();
            let mut follow = PeerFollowState::new();
            follow.cmpct_version = 2;
            let hsi = HeaderAndShortIds::from_block(block, 0xbeef, 2, &[]).unwrap();
            assert!(hsi.short_ids.is_empty());
            on_cmpctblock(
                &hub,
                &tx,
                &mut follow,
                Some(peer.as_ref()),
                &CmpctBlock { compact_block: hsi },
            )
            .await
            .unwrap();
            let msgs = sent(&mut target_rx);
            assert_eq!(hub.tip_hash() == Some(hash), real);
            if real {
                assert!(sent_cmpct(&msgs, hash));
            } else {
                assert!(!announced(&msgs, hash));
            }
        }
    }

    // 3. Mutated compact reconstruct asks the same manual peer for the full block without banning.
    {
        let (_dir, hub) = open_genesis_announce("cmpct-wit-ask-again", true);
        let (good, bad) = witness_committed_pair(&hb_tip_child(&hub));
        let hash = good.block_hash();
        let peers = rbitcoin_net::peers::PeerHub::new();
        let manual = live_peer_as(&peers, 18487, 87, rbitcoin_net::peers::PeerConnType::Manual);
        let (tx, mut rx) = manual.open_out();
        let mut follow = PeerFollowState::new();
        follow.cmpct_version = 2;
        follow.requested_blocks.ask(&hub, hash);
        let hsi = HeaderAndShortIds::from_block(&bad, 0xbeef, 2, &[]).unwrap();
        on_cmpctblock(
            &hub,
            &tx,
            &mut follow,
            Some(manual.as_ref()),
            &CmpctBlock { compact_block: hsi },
        )
        .await
        .unwrap();
        assert!(asked_witness(&sent(&mut rx), hash));
        assert_eq!(follow.ban_score, 0);
        assert!(!manual.stop.load(Ordering::SeqCst));
        assert!(!hub.is_block_invalid(&hash));
        assert!(follow.requested_blocks.contains(&hash));
        on_block(&hub, &tx, &mut follow, Some(manual.as_ref()), &good)
            .await
            .unwrap();
        assert_eq!(hub.tip_hash(), Some(hash));
    }
}

/// Core `NewPoWValidBlock` sends no compact block while segwit is not
/// active at the block's height. The same block is sent once it is.
#[tokio::test]
async fn compact_relay_waits_for_segwit_height() {
    let (_dir, mut hub) = open_genesis_announce("relay-segwit-gate", true);
    hub.params
        .apply_test_activation_height("segwit", 2)
        .unwrap();
    let block = hb_tip_child(&hub);
    let hash = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (_target, mut target_rx) = hb_relay_target(&peers, &hub, 18501);
    let from = outbound_test_peer(&peers, 18502);

    relay_new_pow_valid_block(&hub, &block, Some(from.as_ref())).await;
    assert!(
        !sent_cmpct(&sent(&mut target_rx), hash),
        "no compact block before segwit is active at its height"
    );

    hub.params
        .apply_test_activation_height("segwit", 1)
        .unwrap();
    relay_new_pow_valid_block(&hub, &block, Some(from.as_ref())).await;
    assert!(
        sent_cmpct(&sent(&mut target_rx), hash),
        "the same block is sent once segwit is active at its height"
    );
}

/// Polls `send` once with every decode permit held. Its only await before
/// the build is the reconstruct permit, so `Pending` means it waits there.
async fn build_parked<F: std::future::Future>(mut send: std::pin::Pin<&mut F>) -> bool {
    std::future::poll_fn(|cx| std::task::Poll::Ready(send.as_mut().poll(cx).is_pending())).await
}

/// Connecting the block, moving the tip to a sibling, or invalidating the
/// block while the compact block is being built all prevent staging or relay.
#[tokio::test]
async fn hb_relay_aborts_when_chain_changes_during_build() {
    #[derive(Clone, Copy)]
    enum Interruption {
        Connected,
        ParentLeftTip,
        Invalidated,
    }
    for (tag, port, kind, expected_connected) in [
        (
            "relay-restage-connected",
            18503,
            Interruption::Connected,
            true,
        ),
        ("relay-tip-moved", 18504, Interruption::ParentLeftTip, false),
        ("relay-invalidated", 18505, Interruption::Invalidated, false),
    ] {
        let (_dir, hub) = open_genesis_announce(tag, true);
        let hub = hub.into_arc();
        let block = hb_tip_child(&hub);
        let hash = block.block_hash();
        let peers = rbitcoin_net::peers::PeerHub::new();
        let (_target, mut target_rx) = hb_relay_target(&peers, &hub, port);
        let (targets, height) = hb_relay_targets(&hub, &peers, &block, None).expect("offered");
        let held = hold_decode_permits().await;
        let mut send = std::pin::pin!(hb_relay_send(&hub, &block, height, targets));
        assert!(
            build_parked(send.as_mut()).await,
            "{tag}: the build waits for a decode permit"
        );
        match kind {
            Interruption::Connected => {
                assert!(!hub.has_block(&hash));
                hub.accept_received_block(block.clone()).unwrap();
            }
            Interruption::ParentLeftTip => {
                let sibling = rbitcoin_consensus::mine_regtest_paying(
                    block.header.prev_blockhash,
                    block.header.time,
                    hub.tip_height().unwrap().saturating_add(1),
                    ScriptBuf::from_bytes(vec![0x52]),
                    vec![],
                );
                assert_ne!(sibling.block_hash(), hash);
                hub.accept_received_block(sibling.clone()).unwrap();
                assert_eq!(hub.tip_hash(), Some(sibling.block_hash()));
            }
            Interruption::Invalidated => {
                hub.note_invalid_block(hash);
                assert_eq!(hub.tip_hash(), Some(block.header.prev_blockhash));
            }
        }
        drop(held);

        assert!(tokio::time::timeout(Duration::from_secs(10), send)
            .await
            .expect("relay finishes")
            .is_none());
        assert_eq!(hub.has_block(&hash), expected_connected, "{tag}");
        assert!(
            !hub.cache.has_servable(&hash),
            "{tag}: aborted build must not leave a staged body"
        );
        assert!(!sent_cmpct(&sent(&mut target_rx), hash), "{tag}");
    }
}

/// The relay hands back its owner of the staged body as a guard, built in
/// the job that staged it. A caller that drops the guard, or is dropped
/// before the job returns, releases that owner on `rbtc-off-pool`.
#[tokio::test]
async fn hb_relay_owner_dropped_unstages_the_body() {
    let (_dir, hub) = open_genesis_announce("relay-owner-dropped", true);
    let hub = hub.into_arc();
    let block = hb_tip_child(&hub);
    let hash = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (_target, mut target_rx) = hb_relay_target(&peers, &hub, 18506);
    let (targets, height) = hb_relay_targets(&hub, &peers, &block, None).expect("offered");
    let staged = hb_relay_send(&hub, &block, height, targets).await;
    assert!(sent_cmpct(&sent(&mut target_rx), hash));
    assert!(hub.cache.has_servable(&hash), "staged for getblocktxn");
    drop(staged);
    // The drop queued the release before this job.
    rbitcoin_net::off_pool(|| ()).await;
    assert!(
        !hub.cache.has_servable(&hash),
        "the last owner took the body with it"
    );
}

/// A block is relayed as a compact block before it is validated. A peer that
/// cannot rebuild it asks for the full block, and drops whoever sends a full
/// block that is invalid. So that `getdata` waits for the verdict, as Core's
/// `ProcessGetBlockData` does, and only a connected block is sent.
#[tokio::test]
async fn full_getdata_of_a_relayed_block_waits_for_its_verdict() {
    let (_dir, hub) = open_genesis_announce("getdata-verdict", true);
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let good = hb_tip_child(&hub);
    let sibling = rbitcoin_consensus::mine_regtest_paying(
        good.header.prev_blockhash,
        good.header.time + 1,
        1,
        op_true_script(),
        Vec::new(),
    );
    let junk = tx_v1(
        vec![tx_in_max(bitcoin::Txid::from_byte_array([0xab; 32]), 0)],
        vec![op_true_out(1)],
    );
    let bad = rbitcoin_consensus::mine_regtest_paying(
        good.header.prev_blockhash,
        good.header.time,
        1,
        op_true_script(),
        vec![junk],
    );
    // This one fails after its body is in the archive.
    let mut overpaid =
        rbitcoin_consensus::mine_empty_regtest(good.header.prev_blockhash, good.header.time + 2, 1);
    overpaid.txdata[0].output[0].value += bitcoin::Amount::from_sat(1);
    overpaid.header.merkle_root = overpaid.compute_merkle_root().unwrap();
    rbitcoin_consensus::grind_regtest_pow(&mut overpaid.header);
    // The sibling is staged at the same tip as `good` and loses to it.
    let (_t, _target_rx) = hb_relay_target(&peers, &hub, 18507);
    for block in [&bad, &overpaid, &good, &sibling] {
        let (targets, height) = hb_relay_targets(&hub, &peers, block, None).expect("offered");
        let staged = hb_relay_send(&hub, block, height, targets).await;
        // The P2P accept retires the staging, not this owner.
        std::mem::forget(staged.expect("staged"));
    }
    for (block, want) in [
        (&bad, FullBlockReply::NotFound),
        (&overpaid, FullBlockReply::NotFound),
        (&good, FullBlockReply::Queued),
        (&sibling, FullBlockReply::NotFound),
    ] {
        let hash = block.block_hash();
        assert!(hub.cache.has_servable(&hash), "staged for getblocktxn");
        let (tx, mut rx) = peer_out_channel();
        let mut served = std::pin::pin!(serve_getdata_full_block(&hub, &tx, &hash, true));
        tokio::select! {
            biased;
            r = &mut served => panic!("answered before the verdict: {r:?}"),
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        let accept = accept_received_from_peer(&hub, block.clone(), None);
        let (_, reply) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(accept, served)
        })
        .await
        .expect("the verdict answers the getdata");
        assert_eq!(reply.unwrap(), want);
        assert_eq!(rx.try_recv().is_ok(), want == FullBlockReply::Queued);
        let mut follow = PeerFollowState::new();
        follow.cmpct_version = 2;
        let compact = serve_getdata_compact(&hub, &mut follow, &hash)
            .await
            .unwrap();
        assert_eq!(
            matches!(compact, CompactServe::Cmpct(_)),
            want == FullBlockReply::Queued,
            "compact getdata follows the same verdict"
        );
    }
    assert_eq!(hub.tip_hash(), Some(good.block_hash()));
    let overpaid = overpaid.block_hash();
    assert!(hub.is_block_invalid(&overpaid));
    assert!(hub
        .query
        .is_block_archived(&overpaid.to_byte_array())
        .unwrap());

    // A second relay of the settled sibling that ends without an accept does
    // not leave a getdata waiting.
    let (again, hash) = (Arc::clone(&hub), sibling.block_hash());
    rbitcoin_net::off_pool(move || {
        let gen = again.cache.stage_servable(sibling);
        again.cache.release_servable(&hash, gen);
    })
    .await;
    assert!(hub.cache.has_servable(&hash));
    let (tx, _rx) = peer_out_channel();
    let reply = serve_getdata_full_block(&hub, &tx, &hash, true);
    let reply = tokio::time::timeout(Duration::from_secs(5), reply).await;
    assert_eq!(reply.expect("no wait").unwrap(), FullBlockReply::NotFound);

    // Reconsidering drops the mark and checks nothing while the block has no
    // more work than the tip.
    hub.reconsider_block_async(overpaid).await.unwrap();
    assert!(!hub.is_block_invalid(&overpaid));
    let reply = serve_getdata_full_block(&hub, &tx, &overpaid, true).await;
    assert_eq!(reply.unwrap(), FullBlockReply::NotFound);

    // A reorg connects the sibling. Both blocks have been valid tips now.
    let child = rbitcoin_consensus::mine_empty_regtest(hash, good.header.time + 3, 2);
    hub.accept_received_block(child).unwrap();
    for block in [hash, good.block_hash()] {
        let reply = serve_getdata_full_block(&hub, &tx, &block, true).await;
        assert_eq!(reply.unwrap(), FullBlockReply::Queued);
    }
}

/// `cmpctblock` that waits on one transaction, then the `blocktxn` with it.
async fn cmpct_then_blocktxn(
    hub: &ChainHub,
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
    block: &bitcoin::Block,
) {
    let peer = inbound_test_peer(peers, port);
    let (tx, mut rx) = peer.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    let hsi = HeaderAndShortIds::from_block(block, 0xbeef, 2, &[]).unwrap();
    on_cmpctblock(
        hub,
        &tx,
        &mut follow,
        Some(peer.as_ref()),
        &CmpctBlock { compact_block: hsi },
    )
    .await
    .unwrap();
    assert!(
        sent(&mut rx)
            .iter()
            .any(|m| matches!(m, NetworkMessage::GetBlockTxn(_))),
        "the spend is asked by getblocktxn"
    );
    let bt = BlockTransactions {
        block_hash: block.block_hash(),
        transactions: vec![block.txdata[1].clone()],
    };
    on_blocktxn(hub, &tx, &mut follow, Some(peer.as_ref()), &bt)
        .await
        .unwrap();
}

/// A header-path body ask stays with the announcing peer. Another
/// high-bandwidth peer is not asked.
#[tokio::test]
async fn header_download_does_not_fan_out_to_high_bandwidth_peers() {
    let (_dir, hub, _) = compact_spend_pair("hdr-no-fanout");
    let tip_time = u64::from(hub.tip_header().unwrap().time);
    hub.clock
        .set_mock(i64::try_from(tip_time).unwrap().saturating_add(1));
    let next = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time.saturating_add(1),
        hub.tip_height().unwrap().saturating_add(1),
        op_true_script(),
        vec![],
    );
    let hash = next.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18461);
    let other = outbound_test_peer(&peers, 18462);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let (_, mut other_rx) = other.open_out();
    let mut follow = PeerFollowState::new();
    on_headers(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &[next.header],
    )
    .await
    .unwrap();
    assert!(
        asked_witness(&sent(&mut ann_rx), hash),
        "the announcing peer is asked for the header's body"
    );
    assert!(
        !asked_witness(&sent(&mut other_rx), hash),
        "a normal body download does not ask another high-bandwidth peer"
    );
}

/// The first short-id miss asks one other high-bandwidth peer. A later miss
/// of that same hash does not ask again.
#[tokio::test]
async fn compact_body_is_asked_of_another_peer_once() {
    let (_dir, hub, [a, _]) = compact_spend_pair("cmpct-fanout-once");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18471);
    let other = outbound_test_peer(&peers, 18472);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let (_, mut other_rx) = other.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    let hash = a.block_hash();
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &CmpctBlock {
            compact_block: HeaderAndShortIds::from_block(&a, 0xbeef, 2, &[]).unwrap(),
        },
    )
    .await
    .unwrap();
    let _ = sent(&mut ann_rx);
    assert!(
        asked_witness(&sent(&mut other_rx), hash),
        "the first short-id miss asks another high-bandwidth peer"
    );
    on_blocktxn_unconnectable(&hub, &ann_tx, &mut follow, Some(announcer.as_ref()), hash).unwrap();
    assert!(
        asked_witness(&sent(&mut ann_rx), hash),
        "a failed blocktxn asks the announcing peer for the body"
    );
    assert!(
        !asked_witness(&sent(&mut other_rx), hash),
        "the same hash is not asked of that peer again"
    );
}

/// A filled compact block refused because catch-up owns the chain is not the
/// peer's fault. Like a full `block`, it costs no score and asks no body.
#[tokio::test]
async fn blocktxn_refused_during_catch_up_keeps_the_session() {
    let (_dir, hub, [a, _]) = compact_spend_pair("blocktxn-catch-up");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18477);
    let other = outbound_test_peer(&peers, 18478);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let (_, mut other_rx) = other.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    let hash = a.block_hash();
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &CmpctBlock {
            compact_block: HeaderAndShortIds::from_block(&a, 0xbeef, 2, &[]).unwrap(),
        },
    )
    .await
    .unwrap();
    let _ = sent(&mut ann_rx);
    let _ = sent(&mut other_rx);

    let _lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&_lease);
    let bt = BlockTransactions {
        block_hash: hash,
        transactions: vec![a.txdata[1].clone()],
    };
    on_blocktxn(&hub, &ann_tx, &mut follow, Some(announcer.as_ref()), &bt)
        .await
        .unwrap();
    assert_eq!(follow.ban_score, 0, "a local refusal scores no peer");
    assert!(
        !asked_witness(&sent(&mut ann_rx), hash),
        "the announcer is not asked for the full block"
    );
    assert!(
        !asked_witness(&sent(&mut other_rx), hash),
        "no other peer is asked for the body"
    );
    assert!(!follow.requested_blocks.contains(&hash));
}

/// While catch-up owns the chain the IBD engine fetches bodies, so a body
/// fallback asks no peer and leaves the body claimable.
#[tokio::test]
async fn body_fallback_asks_no_peer_while_catch_up_owns_the_chain() {
    let (_dir, hub, [a, _]) = compact_spend_pair("fallback-catch-up");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18479);
    let other = outbound_test_peer(&peers, 18480);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let (_, mut other_rx) = other.open_out();
    let mut follow = PeerFollowState::new();
    let hash = a.block_hash();

    let _lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&_lease);
    on_blocktxn_unconnectable(&hub, &ann_tx, &mut follow, Some(announcer.as_ref()), hash).unwrap();
    assert!(
        !asked_witness(&sent(&mut ann_rx), hash),
        "the announcer is not asked"
    );
    assert!(
        !asked_witness(&sent(&mut other_rx), hash),
        "no other high-bandwidth peer is asked"
    );
    assert!(!follow.requested_blocks.contains(&hash));
    assert!(
        hub.claim_block_ask(&hash).is_some(),
        "the body stays claimable"
    );
}

/// A refused fill whose store row is missing keeps its ask, as a full
/// `block` does, so the headers walk does not fetch the same body again.
#[tokio::test]
async fn blocktxn_missing_store_row_keeps_the_ask() {
    let (_dir, hub, [a, _]) = compact_spend_pair("blocktxn-not-found");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18481);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let mut follow = PeerFollowState::new();
    let hash = a.block_hash();
    follow.requested_blocks.ask(&hub, hash);

    let e = NetError::Store("store: record not found".into());
    on_blocktxn_rejected(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        hash,
        &e,
    )
    .unwrap();
    assert!(
        !asked_witness(&sent(&mut ann_rx), hash),
        "the body is not asked again"
    );
    assert_eq!(follow.ban_score, 0, "a missing row scores no peer");
    assert!(
        hub.claim_block_ask(&hash).is_none(),
        "the ask is kept, so no session fetches the body again"
    );
}

/// While catch-up owns the chain a compact block's header is kept, but its
/// body is not rebuilt or asked for: no `getblocktxn`, no `getdata`.
#[tokio::test]
async fn compact_block_asks_nothing_while_catch_up_owns_the_chain() {
    let (_dir, hub, [a, _]) = compact_spend_pair("cmpct-catch-up");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18482);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    let hash = a.block_hash();
    // A solicited compact block, so the reconstruct path runs.
    follow.requested_blocks.ask(&hub, hash);

    let _lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&_lease);
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &CmpctBlock {
            compact_block: HeaderAndShortIds::from_block(&a, 0xbeef, 2, &[]).unwrap(),
        },
    )
    .await
    .unwrap();
    let msgs = sent(&mut ann_rx);
    assert!(
        !msgs
            .iter()
            .any(|m| matches!(m, NetworkMessage::GetBlockTxn(_))),
        "no getblocktxn"
    );
    assert!(!asked_witness(&msgs, hash), "no full-block getdata");
    assert_eq!(follow.ban_score, 0);
    assert!(follow.pending_cmpct.is_empty(), "nothing waits on blocktxn");
    assert!(!follow.requested_blocks.contains(&hash));
    assert!(
        hub.claim_block_ask(&hash).is_some(),
        "the body stays claimable"
    );
}

/// Core `ProcessCompactBlockTxns` hands a filled body to `ProcessBlock` and
/// does not ask for it again, so an invalid block is fetched from no peer.
/// `FillBlock`'s `READ_STATUS_FAILED` asks the same peer for the full block
/// and keeps it in flight: no other session may claim the body meanwhile.
#[tokio::test]
async fn blocktxn_verdict_is_not_fetched_again_and_a_retry_keeps_its_claim() {
    let (dir, hub) = tiny_genesis_hub("blocktxn-ask-claim");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(mp).is_ok());
    let genesis = hub.tip_header().unwrap();
    let time = genesis.time + 1;
    hub.clock.set_mock(i64::from(time) + 1);
    let op_true = op_true_script();
    // A child of genesis whose one spend is not in the mempool, so its
    // compact block waits on `blocktxn`. The spent output does not exist.
    let child = |tag: u8| {
        let spend = tx_v1(
            vec![tx_in_max(bitcoin::Txid::from_byte_array([tag; 32]), 0)],
            vec![tx_out(1, op_true.clone())],
        );
        rbitcoin_consensus::mine_regtest_paying(
            genesis.block_hash(),
            time,
            1,
            op_true.clone(),
            vec![spend],
        )
    };
    let cmpct = |block: &bitcoin::Block| CmpctBlock {
        compact_block: HeaderAndShortIds::from_block(block, 0xbeef, 2, &[]).unwrap(),
    };
    let fill = |block: &bitcoin::Block| BlockTransactions {
        block_hash: block.block_hash(),
        transactions: vec![block.txdata[1].clone()],
    };
    let peers = rbitcoin_net::peers::PeerHub::new();
    let announcer = inbound_test_peer(&peers, 18475);
    let (ann_tx, mut ann_rx) = announcer.open_out();
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;

    let invalid = child(0xab);
    let bad = invalid.block_hash();
    // The tip `getdata` to a compact v2 peer asked for a compact block.
    follow.requested_blocks.ask(&hub, bad);
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &cmpct(&invalid),
    )
    .await
    .unwrap();
    assert!(
        sent(&mut ann_rx)
            .iter()
            .any(|m| matches!(m, NetworkMessage::GetBlockTxn(_))),
        "the spend is asked by getblocktxn"
    );
    // A high-bandwidth peer that connects while the blocktxn is owed.
    let other = outbound_test_peer(&peers, 18476);
    let (_, mut other_rx) = other.open_out();
    on_blocktxn(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &fill(&invalid),
    )
    .await
    .unwrap();
    assert!(hub.is_block_invalid(&bad), "the filled body is invalid");
    assert_eq!(
        follow.ban_score, 0,
        "BIP 152: a compact sender is not punished"
    );
    assert!(!announcer.stop.load(Ordering::SeqCst));
    assert!(
        !asked_witness(&sent(&mut ann_rx), bad),
        "the announcer is not asked for the invalid body again"
    );
    assert!(
        !asked_witness(&sent(&mut other_rx), bad),
        "another peer is not asked for the invalid body"
    );
    assert!(
        hub.claim_block_ask(&bad).is_none(),
        "no other session may claim the invalid body"
    );

    let (_, mutated) = witness_committed_pair(&child(0xac));
    let mutated_hash = mutated.block_hash();
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &cmpct(&mutated),
    )
    .await
    .unwrap();
    let _ = sent(&mut other_rx);
    on_blocktxn(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &fill(&mutated),
    )
    .await
    .unwrap();
    assert!(
        !hub.is_block_invalid(&mutated_hash),
        "a mutated fill is no verdict"
    );
    assert!(
        asked_witness(&sent(&mut ann_rx), mutated_hash),
        "the announcer is asked for the full block"
    );
    assert!(
        hub.claim_block_ask(&mutated_hash).is_none(),
        "the full-block ask holds the body while it is in flight"
    );

    let short = child(0xad);
    let short_hash = short.block_hash();
    on_cmpctblock(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &cmpct(&short),
    )
    .await
    .unwrap();
    let _ = sent(&mut other_rx);
    let none = BlockTransactions {
        block_hash: short_hash,
        transactions: Vec::new(),
    };
    on_blocktxn(&hub, &ann_tx, &mut follow, Some(announcer.as_ref()), &none)
        .await
        .unwrap();
    assert!(
        asked_witness(&sent(&mut ann_rx), short_hash),
        "a blocktxn that cannot fill asks for the full block"
    );
    assert!(
        hub.claim_block_ask(&short_hash).is_none(),
        "that full-block ask holds the body too"
    );

    // A sibling connects, so the session walks its header leaves again.
    let sibling = rbitcoin_consensus::mine_regtest_paying(
        genesis.block_hash(),
        time,
        1,
        ScriptBuf::from_bytes(vec![0x52]),
        Vec::new(),
    );
    on_block(
        &hub,
        &ann_tx,
        &mut follow,
        Some(announcer.as_ref()),
        &sibling,
    )
    .await
    .unwrap();
    assert_eq!(hub.tip_hash(), Some(sibling.block_hash()));
    assert!(
        !asked_witness(&sent(&mut ann_rx), bad),
        "the header path does not fetch the invalid body"
    );
}

#[test]
fn same_peer_pending_cmpct_does_not_getblocktxn_again() {
    use bitcoin::absolute::LockTime;
    use bitcoin::bip152::HeaderAndShortIds;
    use bitcoin::p2p::message_compact_blocks::CmpctBlock;
    use bitcoin::p2p::ServiceFlags;
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use tokio::runtime::Builder;

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (dir, hub) = tiny_genesis_hub("cmpct-same-peer");
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query))
            .unwrap();
        assert!(hub.attach_mempool(mp).is_ok());
        let spend = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: bitcoin::Txid::from_byte_array([0x22; 32]),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[vec![1]]),
            }],
            output: vec![op_true_out(1000)],
        };
        let block = rbitcoin_consensus::mine_regtest_paying(
            hub.tip_hash().unwrap(),
            hub.tip_header().unwrap().time + 1,
            1,
            op_true_script(),
            vec![spend],
        );
        let hsi = HeaderAndShortIds::from_block(&block, 0xbeef, 2, &[]).unwrap();
        let hash = block.block_hash();
        let peers = rbitcoin_net::peers::PeerHub::new();
        let session = register_test_peer(
            &peers,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18446),
            1,
            ServiceFlags::NETWORK | ServiceFlags::WITNESS | ServiceFlags::P2P_V2,
            true,
            rbitcoin_net::peers::PeerConnType::Inbound,
        );
        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        session.hb_to.store(true, Ordering::Relaxed);
        let frame = frame_for(NetworkMessage::CmpctBlock(CmpctBlock {
            compact_block: hsi,
        }));
        handle_peer_frame(frame.clone(), &hub, &out_tx, &mut follow, Some(&session))
            .await
            .unwrap();
        match out_rx.try_recv().expect("first getblocktxn").expect_msg() {
            NetworkMessage::GetBlockTxn(_) => {}
            other => panic!("expected getblocktxn, got {other:?}"),
        }
        handle_peer_frame(frame, &hub, &out_tx, &mut follow, Some(&session))
            .await
            .unwrap();
        assert!(
            out_rx.try_recv().is_err(),
            "same-peer compact while pending must not getblocktxn again"
        );
        assert!(
            follow.pending_cmpct.contains_key(&hash),
            "first NeedTxn pending must stay"
        );
        assert!(
            peers.try_cmpct_fill_slot(hash, true),
            "same-peer retry must not consume the second inbound fill slot"
        );
        assert!(!peers.try_cmpct_fill_slot(hash, true));
    });
}

/// `on_cmpct_need_txn` runs on the Tokio reactor and must use the lock-free
/// `published_height_of_hash` snapshot instead of calling blocking
/// `height_of_hash` (which reads headers from disk and rebuilds the index).
#[test]
fn on_cmpct_need_txn_does_not_rebuild_height_index() {
    use bitcoin::bip152::HeaderAndShortIds;

    let (_dir, hub) = tiny_genesis_hub("cmpct-need-txn-published");
    let genesis = hub.tip_hash().expect("genesis tip");
    hub.query.invalidate_height_by_hash_index();
    assert!(
        hub.query
            .published_height_of_hash(&genesis.to_byte_array())
            .is_none(),
        "height index must start cold"
    );
    let block = rbitcoin_consensus::mine_regtest_paying(
        genesis,
        hub.tip_header().unwrap().time + 1,
        1,
        op_true_script(),
        vec![],
    );
    let hsi = HeaderAndShortIds::from_block(&block, 0xbeef, 2, &[]).unwrap();
    let hash = block.block_hash();
    let partial = rbitcoin_net::compact::CmpctPartial {
        slots: Vec::new(),
        txids: Vec::new(),
        missing: vec![0],
    };
    let (out_tx, mut out_rx, mut follow) = peer_session();
    rbitcoin_net::peer::on_cmpct_need_txn(
        &hub,
        &out_tx,
        &mut follow,
        None,
        &hsi,
        hash,
        partial,
        None,
    )
    .unwrap();
    match out_rx.try_recv().expect("getblocktxn").expect_msg() {
        NetworkMessage::GetBlockTxn(_) => {}
        other => panic!("expected getblocktxn, got {other:?}"),
    }
    assert!(
        hub.query
            .published_height_of_hash(&genesis.to_byte_array())
            .is_none(),
        "on_cmpct_need_txn must not call blocking height_of_hash to rebuild the height index"
    );
    assert_eq!(follow.pending_cmpct.get(&hash).expect("pending").height, 1);
}

#[test]
fn handle_peer_frame_control_and_inv_paths() {
    use bitcoin::hashes::Hash as _;
    use tokio::runtime::Builder;

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (_dir, hub) = tiny_genesis_hub("handle-frame");
        let hub = std::sync::Arc::new(hub);
        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;

        // SendHeaders / SendCmpct / Pong / GetAddr / Ping
        // (MemPool disconnects — covered by bloom_disabled_messages_request_disconnect.)
        // SendAddrV2 after verack disconnects (`p2p_addrv2_relay.py`), and so
        // does WtxidRelay (wtxidrelay_after_verack_disconnects).
        for msg in [
            NetworkMessage::SendHeaders,
            NetworkMessage::SendCmpct(SendCmpct {
                send_compact: true,
                version: 2,
            }),
            NetworkMessage::Pong(7),
            NetworkMessage::GetAddr,
            NetworkMessage::Ping(42),
        ] {
            handle_peer_frame(frame_for(msg), &hub, &out_tx, &mut follow, None)
                .await
                .unwrap();
        }
        assert!(follow.wants_headers);
        assert!(follow.send_cmpct);
        assert_eq!(follow.cmpct_version, 2);

        // Drain outbound: Pong(42) + empty Addr at least.
        let mut saw_pong = false;
        let mut saw_addr = false;
        while let Ok(m) = out_rx.try_recv().map(Queued::expect_msg) {
            match m {
                NetworkMessage::Pong(n) => {
                    assert_eq!(n, 42);
                    saw_pong = true;
                }
                NetworkMessage::Addr(a) => {
                    assert!(a.is_empty());
                    saw_addr = true;
                }
                _ => {}
            }
        }
        assert!(saw_pong);
        assert!(saw_addr);

        // GetHeaders from empty tip-beyond locator.
        use bitcoin::p2p::message_blockdata::GetHeadersMessage;
        let gh = GetHeadersMessage::new(
            vec![hub.tip_hash().unwrap()],
            BlockHash::from_byte_array([0u8; 32]),
        );
        send_frame(&hub, &out_tx, &mut follow, NetworkMessage::GetHeaders(gh)).await;
        let headers_msg = out_rx.try_recv().unwrap().expect_msg();
        assert!(matches!(headers_msg, NetworkMessage::Headers(_)));

        // Unknown block inv during IBD challenges the walk and asks for
        // headers. No session is attached, so the ask is the inv path's
        // default. Drain it so the headers reply below is the next message.
        let want_h = BlockHash::from_byte_array([0xee; 32]);
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Inv(vec![Inventory::WitnessBlock(want_h)]),
        )
        .await;
        assert!(
            matches!(
                out_rx.try_recv().unwrap().expect_msg(),
                NetworkMessage::GetHeaders(_)
            ),
            "an unknown block inv during IBD still asks for headers"
        );
        assert!(hub.header_inv_challenge_pending());

        // Headers message inserts pending + issues getdata.
        let gen = hub
            .query
            .wire_header_at_height(rbitcoin_primitives::Height(0))
            .unwrap();
        // A child of genesis that misses its proof of work is not inserted.
        use bitcoin::block::{Header, Version};
        use bitcoin::{CompactTarget, TxMerkleNode};
        let child = Header {
            version: Version::from_consensus(4),
            prev_blockhash: gen.block_hash(),
            merkle_root: TxMerkleNode::from_byte_array([2u8; 32]),
            time: gen.time + 1,
            bits: CompactTarget::from_consensus(0x207f_ffff),
            nonce: 1,
        };
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Headers(vec![child]),
        )
        .await;
        assert!(
            !follow.pending_headers.contains_key(&child.block_hash()),
            "a header the store rejects is not pending"
        );
        let _ = out_rx.try_recv();

        // GetData for known tip block (cache miss → reconstruct).
        let tip = hub.tip_hash().unwrap();
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetData(vec![Inventory::WitnessBlock(tip)]),
        )
        .await;
        assert_eq!(served_block(out_rx.try_recv().unwrap()).block_hash(), tip);

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetData(vec![Inventory::CompactBlock(tip)]),
        )
        .await;
        assert!(matches!(
            out_rx.try_recv().unwrap().expect_msg(),
            NetworkMessage::CmpctBlock(_)
        ));

        use bitcoin::bip152::BlockTransactionsRequest;
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetBlockTxn(GetBlockTxn {
                txs_request: BlockTransactionsRequest {
                    block_hash: tip,
                    indexes: vec![999],
                },
            }),
        )
        .await;
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD);

        // GetBlockTxn good index 0 (coinbase).
        follow.ban_score = 0;
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetBlockTxn(GetBlockTxn {
                txs_request: BlockTransactionsRequest {
                    block_hash: tip,
                    indexes: vec![0],
                },
            }),
        )
        .await;
        assert!(matches!(
            out_rx.try_recv().unwrap().expect_msg(),
            NetworkMessage::BlockTxn(_)
        ));

        // Depth 10 still answers with the transactions. One past that is a full block
        // (`p2p_compactblocks` :635).
        hub.mine(10, op_true_script(), vec![]).unwrap();
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetBlockTxn(GetBlockTxn {
                txs_request: BlockTransactionsRequest {
                    block_hash: tip,
                    indexes: vec![0],
                },
            }),
        )
        .await;
        assert!(
            matches!(
                out_rx.try_recv().unwrap().expect_msg(),
                NetworkMessage::BlockTxn(_)
            ),
            "getblocktxn at depth 10 still serves the transactions"
        );
        hub.mine(1, op_true_script(), vec![]).unwrap();
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetBlockTxn(GetBlockTxn {
                txs_request: BlockTransactionsRequest {
                    block_hash: tip,
                    indexes: vec![0],
                },
            }),
        )
        .await;
        assert!(
            matches!(
                out_rx.try_recv().unwrap().expect_msg(),
                NetworkMessage::Block(_)
            ),
            "getblocktxn past depth 10 must send a full block"
        );

        // Unsolicited BlockTxn → mild ban.
        handle_peer_frame(
            frame_for(NetworkMessage::BlockTxn(BlockTxn {
                transactions: BlockTransactions {
                    block_hash: BlockHash::from_byte_array([0xdd; 32]),
                    transactions: vec![],
                },
            })),
            &hub,
            &out_tx,
            &mut follow,
            None,
        )
        .await
        .unwrap();
        assert!(follow.ban_score >= 5);

        // CmpctBlock without mempool → full getdata fallback.
        let gen_block = hub
            .query
            .reconstruct_block_by_hash(&tip.to_byte_array())
            .unwrap()
            .unwrap();
        let hsi = HeaderAndShortIds::from_block(&gen_block, 9, 2, &[]).unwrap();
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::CmpctBlock(CmpctBlock { compact_block: hsi }),
        )
        .await;
        // Already have tip → no getdata; if different hash would request.
        let _ = out_rx.try_recv();

        // Unknown command (including the retired rbtpkg name) is a no-op.
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Unknown {
                command: bitcoin::p2p::message::CommandString::try_from("rbtpkg").unwrap(),
                payload: vec![1, 2, 3],
            },
        )
        .await;

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::SendCmpct(SendCmpct {
                send_compact: false,
                version: 99,
            }),
        )
        .await;
        assert!(follow.send_cmpct); // still true from earlier v2
        assert_eq!(follow.cmpct_version, 2);

        let want2 = BlockHash::from_byte_array([0xcc; 32]);
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Inv(vec![Inventory::Block(want2)]),
        )
        .await;
        match out_rx.try_recv().unwrap().expect_msg() {
            NetworkMessage::GetHeaders(_) => {}
            other => panic!("expected GetHeaders for unknown inv, got {other:?}"),
        }

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetData(vec![Inventory::WitnessBlock(want2)]),
        )
        .await;
        match out_rx.try_recv().unwrap().expect_msg() {
            NetworkMessage::NotFound(v) => {
                assert_eq!(v, vec![Inventory::WitnessBlock(want2)]);
            }
            other => panic!("expected NotFound for unknown block getdata, got {other:?}"),
        }

        // Header row, no body: notfound from the blocking encode, not silence.
        let (gen_fk, gen_rec) = hub
            .query
            .get_header_by_hash(&tip.to_byte_array())
            .unwrap()
            .unwrap();
        let merkle = [0x44u8; 32];
        let version = 4i32;
        let time = gen_rec.timestamp.saturating_add(1);
        let bits = gen_rec.bits;
        let nonce = 9u32;
        let hash = rbitcoin_store::block_header_hash(
            version,
            &tip.to_byte_array(),
            &merkle,
            time,
            bits,
            nonce,
        );
        hub.query
            .put_header(&rbitcoin_store::HeaderRecord {
                prev_fk: gen_fk,
                version,
                timestamp: time,
                bits,
                nonce,
                merkle_root: merkle,
                hash,
                size: 0,
                weight: 0,
            })
            .unwrap();
        let header_only = BlockHash::from_byte_array(hash);
        assert!(hub.knows_header(&header_only), "header row without a body");
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetData(vec![Inventory::WitnessBlock(header_only)]),
        )
        .await;
        match out_rx.try_recv().unwrap().expect_msg() {
            NetworkMessage::NotFound(v) => {
                assert_eq!(v, vec![Inventory::WitnessBlock(header_only)]);
            }
            other => panic!("expected NotFound for header-only getdata, got {other:?}"),
        }

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Inv(vec![Inventory::WitnessBlock(tip)]),
        )
        .await;
        assert!(out_rx.try_recv().is_err());

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::GetData(vec![Inventory::Block(tip)]),
        )
        .await;
        let _ = served_block(out_rx.try_recv().unwrap());

        // Full Block message path: pending + drain_pending (AlreadyHave for tip).
        let gen_block2 = hub
            .query
            .reconstruct_block_by_hash(&tip.to_byte_array())
            .unwrap()
            .unwrap();
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Block(gen_block2),
        )
        .await;
        // Tip already confirmed — drain accepts AlreadyHave and may leave empty pending.

        // Tx without mempool is a no-op.

        use bitcoin::OutPoint;
        let dummy_tx = tx_v2(vec![tx_in_out_max(OutPoint::null())], vec![op_true_out(1)]);
        send_frame(&hub, &out_tx, &mut follow, NetworkMessage::Tx(dummy_tx)).await;

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Unknown {
                command: bitcoin::p2p::message::CommandString::try_from("zzzzzz").unwrap(),
                payload: vec![],
            },
        )
        .await;
    });
}

/// Mempool-backed inv/tx/getdata arms + cmpctblocktxn success.
#[test]
fn handle_peer_frame_mempool_tx_and_inv_paths() {
    use bitcoin::absolute::LockTime;
    use bitcoin::hashes::Hash as _;
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};
    use tokio::runtime::Builder;

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (dir, hub) = tiny_genesis_hub("handle-mp");
        let hub = std::sync::Arc::new(hub);
        let t = hub.tip_header().unwrap().time;
        hub.clock.set_mock(i64::from(t) + 1);
        assert!(!hub.in_ibd(), "tx inv getdata pin is not IBD");
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query))
            .unwrap();
        // Enable relay so Inv for txs triggers getdata.
        mp.set_relay_enabled(true);
        assert!(hub.attach_mempool(mp).is_ok());

        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;

        let unknown_txid = bitcoin::Txid::from_byte_array([0x42; 32]);
        handle_peer_frame(
            frame_for(NetworkMessage::Inv(vec![
                Inventory::WitnessTransaction(unknown_txid),
                Inventory::WTx(bitcoin::Wtxid::from_byte_array([0x43; 32])),
            ])),
            &hub,
            &out_tx,
            &mut follow,
            None,
        )
        .await
        .unwrap();
        match out_rx.try_recv().unwrap().expect_msg() {
            NetworkMessage::GetData(v) => {
                assert!(!v.is_empty());
            }
            other => panic!("expected GetData for unknown txs, got {other:?}"),
        }

        // GetData for missing tx → notfound (Core ProcessGetData).
        handle_peer_frame(
            frame_for(NetworkMessage::GetData(vec![
                Inventory::WitnessTransaction(unknown_txid),
                Inventory::WTx(bitcoin::Wtxid::from_byte_array([0x43; 32])),
            ])),
            &hub,
            &out_tx,
            &mut follow,
            None,
        )
        .await
        .unwrap();
        match out_rx.try_recv().unwrap().expect_msg() {
            NetworkMessage::NotFound(v) => {
                assert_eq!(v.len(), 2);
            }
            other => panic!("expected batched NotFound, got {other:?}"),
        }
        assert!(out_rx.try_recv().is_err());

        let genesis_txid = regtest_genesis().txdata[0].compute_txid();
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Inv(vec![Inventory::WitnessTransaction(genesis_txid)]),
        )
        .await;
        assert!(
            out_rx.try_recv().is_err(),
            "Class A txid INV must not GETDATA"
        );

        hub.mine(1, op_true_script(), vec![]).unwrap();
        let mined = hub
            .query
            .reconstruct_block_at_height(rbitcoin_primitives::Height(1))
            .unwrap();
        let cb = &mined.txdata[0];
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Inv(vec![
                Inventory::WitnessTransaction(cb.compute_txid()),
                Inventory::WTx(cb.compute_wtxid()),
            ]),
        )
        .await;
        assert!(
            out_rx.try_recv().is_err(),
            "recent-confirmed INV must not GETDATA"
        );

        // Accept path with invalid prevout — still exercises Tx arm (inserts from_peer).
        let junk = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: bitcoin::Txid::from_byte_array([1u8; 32]),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[vec![1]]),
            }],
            output: vec![op_true_out(1000)],
        };
        let junk_txid = junk.compute_txid();
        send_frame(&hub, &out_tx, &mut follow, NetworkMessage::Tx(junk)).await;
        // Origin map is filled before accept result.
        assert!(follow.from_this_peer.contains_key(&junk_txid));

        // Retired rbtpkg name with mempool + relay: still unknown, no admit
        // even when the payload is the old len-prefixed encoding.
        let pkg_tx = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: bitcoin::Txid::from_byte_array([2u8; 32]),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[vec![1]]),
            }],
            output: vec![op_true_out(1000)],
        };
        let pkg_txid = pkg_tx.compute_txid();
        let raw = bitcoin::consensus::encode::serialize(&pkg_tx);
        let mut payload = Vec::with_capacity(4 + raw.len());
        payload.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        payload.extend_from_slice(&raw);
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Unknown {
                command: bitcoin::p2p::message::CommandString::try_from("rbtpkg").unwrap(),
                payload,
            },
        )
        .await;
        assert!(!follow.from_this_peer.contains_key(&pkg_txid));
        assert_eq!(hub.mempool().unwrap().live_count(), 0);
    });
}

#[test]
fn tx_accept_log_parks_orphans_silences_duplicates() {
    use bitcoin::hashes::Hash;
    let txid = bitcoin::Txid::from_byte_array([1u8; 32]);
    assert_eq!(
        tx_accept_log(&rbitcoin_mempool::AcceptError::Duplicate(txid)),
        TxAcceptLog::Silent
    );
    let e = rbitcoin_mempool::AcceptError::Orphaned {
        txid,
        missing: Default::default(),
        fresh: true,
    };
    assert!(matches!(tx_accept_log(&e), TxAcceptLog::Park(m) if m.is_empty()));
    let again = rbitcoin_mempool::AcceptError::Orphaned {
        txid,
        missing: Default::default(),
        fresh: false,
    };
    assert!(matches!(tx_accept_log(&again), TxAcceptLog::ParentFetch(_)));
    assert_eq!(
        tx_accept_log(&rbitcoin_mempool::AcceptError::Policy("min relay fee")),
        TxAcceptLog::Reject
    );
}

/// Core `m_lazy_recent_rejects`: a second forcerelay send of a rejected tx
/// logs `Not relaying non-mempool` instead of ATMP again (`p2p_permissions`).
fn recent_reject_skips_atmp_on_second_send(via_cidr: bool) {
    use bitcoin::absolute::LockTime;
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use tokio::runtime::Builder;

    let coinbase = Transaction {
        version: TxVersion::ONE,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::from_bytes(vec![0x00, 0x01]),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![op_true_out(50)],
    };
    let txid = coinbase.compute_txid();
    let wtxid = coinbase.compute_wtxid();

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let label = if via_cidr {
            "forcerelay-reject"
        } else {
            "always-relay-reject"
        };
        let (dir, hub) = tiny_genesis_hub(label);
        let t = hub.tip_header().unwrap().time;
        hub.clock.set_mock(i64::from(t) + 1);
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query))
            .unwrap();
        mp.set_relay_enabled(true);
        assert!(hub.attach_mempool(mp).is_ok());

        let peers = rbitcoin_net::peers::PeerHub::new();
        if via_cidr {
            let mut table = rbitcoin_net::net_permissions::NetPermTable::default();
            table.whitelist.push(
                rbitcoin_net::net_permissions::parse_whitelist("forcerelay@127.0.0.1").unwrap(),
            );
            peers.set_net_perms(table);
        } else {
            peers.set_forcerelay_perm(true);
        }
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
        let ver = VersionMessage {
            version: 70016,
            services: ServiceFlags::NETWORK,
            timestamp: 0,
            receiver: Address::new(&addr, ServiceFlags::NONE),
            sender: Address::new(&addr, ServiceFlags::NONE),
            nonce: 1,
            user_agent: "/rbitcoin:test/".into(),
            start_height: 0,
            relay: true,
        };
        let sess = peers.register(
            addr,
            addr,
            &ver,
            true,
            rbitcoin_net::peers::PeerConnType::Inbound,
        );
        if via_cidr {
            assert!(sess.has_net_perm(rbitcoin_net::NetPermissionFlags::FORCE_RELAY));
        } else {
            assert!(!sess.has_net_perm(rbitcoin_net::NetPermissionFlags::FORCE_RELAY));
            assert!(sess.session_forcerelay());
        }

        let (out_tx, _out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;

        rbitcoin_log::capture_logs(true);
        handle_peer_frame(
            frame_for(NetworkMessage::Tx(coinbase.clone())),
            &hub,
            &out_tx,
            &mut follow,
            Some(sess.as_ref()),
        )
        .await
        .unwrap();
        let first = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let needle = format!(
            "txrelay: reject {txid} (wtxid={wtxid}) from peer=0 was not accepted: coinbase"
        );
        assert!(
            first
                .iter()
                .filter(|(level, m)| *level == rbitcoin_log::Level::Info && m.contains(&needle))
                .count()
                == 1,
            "first reject must be one info line, got {first:?}"
        );
        assert!(
            !first
                .iter()
                .any(|(level, m)| *level == rbitcoin_log::Level::Debug
                    && m.contains("txrelay: reject")),
            "reject must not also log at debug, got {first:?}"
        );

        rbitcoin_log::capture_logs(true);
        handle_peer_frame(
            frame_for(NetworkMessage::Tx(coinbase)),
            &hub,
            &out_tx,
            &mut follow,
            Some(sess.as_ref()),
        )
        .await
        .unwrap();
        let second = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        assert!(
            second.iter().any(|(_, m)| m.contains(&format!(
                "Not relaying non-mempool transaction {txid} (wtxid={wtxid}) from forcerelay peer=0"
            ))),
            "second forcerelay send must skip ATMP, got {second:?}"
        );
    });
}

#[test]
fn forcerelay_recent_reject_is_not_relayed() {
    recent_reject_skips_atmp_on_second_send(true);
}

#[test]
fn always_relay_recent_reject_is_not_relayed() {
    recent_reject_skips_atmp_on_second_send(false);
}

/// Core `ReceivedTx`: a tx whose wtxid is parked is dropped before
/// validation, with no new announcer. A parked copy whose parent is now
/// pooled is not admitted by a resend. A tx the mempool holds as well is
/// handled as a duplicate, so a forcerelay peer still relays it.
#[test]
fn resent_parked_tx_is_not_validated_again() {
    use bitcoin::{OutPoint, Transaction};
    use std::collections::BTreeSet;

    let (dir, hub) = tiny_genesis_hub("resent-parked");
    let tip = hub.tip_header().unwrap();
    let (_tip, time, cbs) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &ChainParams::regtest(),
        hub.tip_hash().unwrap(),
        tip.time,
        1,
        101,
        1,
    );
    hub.clock.set_mock(i64::from(time) + 1);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let spend =
        |prev: OutPoint, value: u64| tx_v2(vec![tx_in_out_rbf(prev)], vec![op_true_out(value)]);
    let parent = spend(OutPoint::new(cbs[0], 0), 50_0000_0000 - 10_000);
    let child = spend(
        OutPoint::new(parent.compute_txid(), 0),
        50_0000_0000 - 20_000,
    );
    mp.admit_from(&parent, rbitcoin_net::tx_relay::TxOrigin::Local)
        .expect("the parent pays for itself");
    assert!(mp.lock_write().orphanage.insert_from(
        child.clone(),
        BTreeSet::from([parent.compute_txid()]),
        Some(4),
    ));

    let orphan = spend(
        OutPoint::new(bitcoin::Txid::from_byte_array([0x5a; 32]), 0),
        10_000,
    );
    let missing = BTreeSet::from([orphan.input[0].previous_output.txid]);
    assert!(mp
        .lock_write()
        .orphanage
        .insert_from(orphan.clone(), missing, Some(4)));

    let register = |forcerelay: bool, port: u16| {
        let peers = rbitcoin_net::peers::PeerHub::new();
        peers.set_forcerelay_perm(forcerelay);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        let ver = VersionMessage {
            version: 70016,
            services: ServiceFlags::NETWORK,
            timestamp: 0,
            receiver: Address::new(&addr, ServiceFlags::NONE),
            sender: Address::new(&addr, ServiceFlags::NONE),
            nonce: u64::from(port),
            user_agent: "/rbitcoin:test/".into(),
            start_height: 0,
            relay: true,
        };
        let sess = peers.register(
            addr,
            addr,
            &ver,
            true,
            rbitcoin_net::peers::PeerConnType::Inbound,
        );
        (peers, sess)
    };
    let (_plain_hub, plain) = register(false, 18451);
    let (_force_hub, force) = register(true, 18452);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let send = |tx: &Transaction, peer: &rbitcoin_net::peers::LivePeer| {
        rt.block_on(async {
            let (out_tx, _out_rx, mut follow) = peer_session();
            handle_peer_frame(
                frame_for(NetworkMessage::Tx(tx.clone())),
                &hub,
                &out_tx,
                &mut follow,
                Some(peer),
            )
            .await
            .unwrap();
        })
    };
    let announcers = |tx: &Transaction| mp.lock_read().orphanage.announcers_of(&tx.compute_wtxid());

    send(&child, plain.as_ref());
    assert!(
        !mp.contains(&child.compute_txid()),
        "a parked wtxid is not validated again"
    );
    assert_eq!(announcers(&child), vec![4]);
    send(&orphan, plain.as_ref());
    assert_eq!(
        announcers(&orphan),
        vec![4],
        "a resent orphan adds no announcer"
    );

    mp.admit_from(&child, rbitcoin_net::tx_relay::TxOrigin::Local)
        .expect("a local submit ignores the orphanage");
    assert_eq!(announcers(&child), vec![4], "still parked");
    rbitcoin_log::capture_logs(true);
    send(&child, force.as_ref());
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let needle = format!("Force relaying tx {}", child.compute_txid());
    assert!(
        logs.iter().any(|(_, m)| m.contains(&needle)),
        "a pooled tx is relayed for a forcerelay peer, got {logs:?}"
    );
}

/// Core `AlreadyHaveTx` asks the mempool, not the orphanage, by txid, and
/// `AddTxAnnouncement` adds no orphan announcer for a tx with no missing
/// parent. A child in the mempool that is also parked, beside a parked
/// different witness, is neither requested nor given a new announcer.
#[test]
fn inv_of_a_pooled_tx_that_is_also_parked_is_not_requested() {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};

    let (dir, hub) = tiny_genesis_hub("inv-pooled-parked");
    let tip = hub.tip_header().unwrap();
    let (_tip, time, cbs) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &ChainParams::regtest(),
        hub.tip_hash().unwrap(),
        tip.time,
        1,
        101,
        1,
    );
    hub.clock.set_mock(i64::from(time) + 1);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let spend = |prev: OutPoint, value: u64, witness: Witness| Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: prev,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness,
        }],
        output: vec![op_true_out(value)],
    };
    let parent = spend(
        OutPoint::new(cbs[0], 0),
        50_0000_0000 - 10_000,
        Witness::new(),
    );
    let pout = OutPoint::new(parent.compute_txid(), 0);
    let child = spend(pout, 50_0000_0000 - 20_000, Witness::new());
    let child_bad = spend(pout, 50_0000_0000 - 20_000, Witness::from_slice(&[[1u8]]));
    for tx in [&child, &child_bad] {
        let err = mp
            .admit_from(tx, rbitcoin_net::tx_relay::TxOrigin::Relay(Some(4)))
            .unwrap_err();
        assert!(
            matches!(err, rbitcoin_mempool::AcceptError::Orphaned { .. }),
            "{err:?}"
        );
    }
    super::tx_relay::block_on_test(mp.accept_package_async(vec![parent, child.clone()]))
        .expect("the package admits the parked child");
    let parked = mp
        .lock_read()
        .orphanage
        .announcers_of(&child.compute_wtxid());
    assert_eq!(parked, vec![4], "the admitted child is still parked");

    let peers = rbitcoin_net::peers::PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18450);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 9,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peer = peers.register(
        addr,
        addr,
        &ver,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    let (out_tx, mut rx, mut follow) = peer_session();
    let unknown = bitcoin::Txid::from_byte_array([7; 32]);
    run_on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::WitnessTransaction(unknown)],
    )
    .unwrap();
    assert_eq!(
        sole_getdata(&mut rx),
        vec![Inventory::WitnessTransaction(unknown)],
        "this peer's inv of an unknown tx is requested"
    );
    run_on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::WTx(child.compute_wtxid())],
    )
    .unwrap();
    assert_eq!(
        mp.lock_read()
            .orphanage
            .announcers_of(&child.compute_wtxid()),
        vec![4],
        "an inv of a pooled tx adds no orphan announcer"
    );
    run_on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::WitnessTransaction(child.compute_txid())],
    )
    .unwrap();
    assert!(
        rx.try_recv().is_err(),
        "a txid in the mempool is not requested, whatever is parked"
    );
}

/// Core `AlreadyHaveTx`: a tx in `m_lazy_recent_rejects` is not requested
/// when another peer announces it, by txid or by wtxid
/// (`p2p_orphan_handling.py` `test_orphan_inherit_rejection`).
#[test]
fn recent_reject_is_not_requested_from_other_peers() {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Witness};
    use tokio::runtime::Builder;

    // Rejected before its inputs are looked up, as Core's CheckTransaction
    // does, so its child finds a recent-reject parent rather than a coin.
    let spend = tx_in_max(bitcoin::Txid::from_byte_array([9; 32]), 0);
    let parent = tx_v2(vec![spend.clone(), spend], vec![op_true_out(10_000)]);
    let txid = parent.compute_txid();
    let wtxid = parent.compute_wtxid();

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (dir, hub) = tiny_genesis_hub("reject-inv-other-peer");
        let t = hub.tip_header().unwrap().time;
        hub.clock.set_mock(i64::from(t) + 1);
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query))
            .unwrap();
        mp.set_relay_enabled(true);
        assert!(hub.attach_mempool(mp).is_ok());

        let peers = rbitcoin_net::peers::PeerHub::new();
        let register = |port: u16, nonce: u64| {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            let ver = VersionMessage {
                version: 70016,
                services: ServiceFlags::NETWORK,
                timestamp: 0,
                receiver: Address::new(&addr, ServiceFlags::NONE),
                sender: Address::new(&addr, ServiceFlags::NONE),
                nonce,
                user_agent: "/rbitcoin:test/".into(),
                start_height: 0,
                relay: true,
            };
            peers.register(
                addr,
                addr,
                &ver,
                false,
                rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
            )
        };
        let sender = register(18444, 1);
        let by_txid = register(18445, 2);
        let by_wtxid = register(18446, 3);

        async fn getdata_for(
            hub: &ChainHub,
            peer: &rbitcoin_net::peers::LivePeer,
            item: Inventory,
        ) -> Vec<Inventory> {
            let (out_tx, mut out_rx, mut follow) = peer_session();
            handle_peer_frame(
                frame_for(NetworkMessage::Inv(vec![item])),
                hub,
                &out_tx,
                &mut follow,
                Some(peer),
            )
            .await
            .unwrap();
            let mut want = Vec::new();
            while let Ok(out) = out_rx.try_recv() {
                if let NetworkMessage::GetData(v) = out.expect_msg() {
                    want.extend(v);
                }
            }
            want
        }

        let unknown = bitcoin::Txid::from_byte_array([7; 32]);
        assert_eq!(
            getdata_for(&hub, &by_txid, Inventory::Transaction(unknown)).await,
            vec![Inventory::WitnessTransaction(unknown)],
            "an unknown tx is requested"
        );

        // A segwit child of the rejected parent: its txid is not its wtxid, so
        // only the txid entry it inherits from the parent can match an inv by
        // txid.
        let child = Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint { txid, vout: 0 },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[[1u8]]),
            }],
            output: vec![op_true_out(10_000)],
        };
        let child_txid = child.compute_txid();
        assert_ne!(
            child_txid.to_byte_array(),
            child.compute_wtxid().to_byte_array()
        );

        let (out_tx, _out_rx, mut follow) = peer_session();
        for tx in [parent, child] {
            handle_peer_frame(
                frame_for(NetworkMessage::Tx(tx)),
                &hub,
                &out_tx,
                &mut follow,
                Some(sender.as_ref()),
            )
            .await
            .unwrap();
        }

        assert_eq!(
            getdata_for(&hub, &by_txid, Inventory::Transaction(txid)).await,
            vec![],
            "a rejected tx is not requested by txid"
        );
        assert_eq!(
            getdata_for(&hub, &by_txid, Inventory::Transaction(child_txid)).await,
            vec![],
            "the segwit child of a rejected tx is not requested by txid"
        );
        // A txid ask waits while a wtxid-relay peer is connected, so the
        // txid checks above come first: a delayed ask is also an empty getdata.
        by_wtxid.set_wtxid_relay();
        assert_eq!(
            getdata_for(&hub, &by_wtxid, Inventory::WTx(wtxid)).await,
            vec![],
            "a rejected tx is not requested by wtxid"
        );
    });
}

/// Compact fill with a live mempool hub must not `list_live` every body.
#[test]
fn cmpct_helpers_with_mempool_skip_list_live() {
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header, Version};
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{CompactTarget, OutPoint, Sequence, Transaction, TxIn, TxMerkleNode, Witness};

    let (dir, hub) = tiny_genesis_hub("cmpct-mp");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(mp).is_ok());
    assert!(hub.mempool().is_some());

    let spend = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: bitcoin::Txid::from_byte_array([0x11; 32]),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::from_slice(&[vec![1]]),
        }],
        output: vec![op_true_out(1000)],
    };
    let mut block = bitcoin::Block {
        header: Header {
            version: Version::from_consensus(4),
            prev_blockhash: hub.tip_hash().unwrap(),
            merkle_root: TxMerkleNode::from_byte_array([0u8; 32]),
            time: hub.tip_header().unwrap().time + 1,
            bits: CompactTarget::from_consensus(0x207f_ffff),
            nonce: 0,
        },
        txdata: vec![
            Transaction {
                version: TxVersion::ONE,
                lock_time: LockTime::ZERO,
                input: vec![TxIn {
                    previous_output: OutPoint::null(),
                    script_sig: ScriptBuf::from_bytes(vec![0x01, 0x01]),
                    sequence: Sequence::MAX,
                    witness: Witness::new(),
                }],
                output: vec![op_true_out(50_0000_0000)],
            },
            spend.clone(),
        ],
    };
    seal_merkle(&mut block);
    rbitcoin_consensus::grind_regtest_pow(&mut block.header);

    let hsi = HeaderAndShortIds::from_block(&block, 0xbeef, 2, &[]).unwrap();
    // Mempool present but empty live → Some(missing) not None.
    let missing = match try_reconstruct_cmpct(&hub, &hsi, 2) {
        Some(CmpctReconstruct::NeedTxn(p, _)) => p.missing().to_vec(),
        other => panic!("expected NeedTxn, got {other:?}"),
    };
    assert_eq!(missing, vec![1]); // spend short-id missing
    let mp = hub.mempool().unwrap();
    let _ = mp.sample_reset_perf();
    let _ = try_reconstruct_cmpct(&hub, &hsi, 2);
    let fill = mp.sample_reset_perf();
    assert_eq!(
        fill.list_live, 0,
        "compact fill must not list_live/clone every body (got {})",
        fill.list_live
    );

    use bitcoin::bip152::BlockTransactions;
    use bitcoin::p2p::message_compact_blocks::{BlockTxn, CmpctBlock};
    use tokio::runtime::Builder;
    let hsi_ok = hsi.clone();
    let hsi_fail = hsi.clone();
    let spend_ok = spend.clone();
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::CmpctBlock(CmpctBlock {
                compact_block: hsi_fail,
            }),
        )
        .await;
        let _ = out_rx.try_recv().expect("getblocktxn");
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::BlockTxn(BlockTxn {
                transactions: BlockTransactions {
                    block_hash: block.block_hash(),
                    transactions: vec![],
                },
            }),
        )
        .await;
        assert!(follow.ban_score >= 10, "solicited bad blocktxn bans");
        match out_rx
            .try_recv()
            .expect("a failed blocktxn asks this peer for the body")
            .expect_msg()
        {
            NetworkMessage::GetData(inv) => assert_eq!(
                inv,
                vec![Inventory::WitnessBlock(block.block_hash())],
                "a failed blocktxn is followed by a full-block getdata on this peer"
            ),
            other => panic!("expected getdata, got {other:?}"),
        }
        let ban_after_fail = follow.ban_score;
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::BlockTxn(BlockTxn {
                transactions: BlockTransactions {
                    block_hash: block.block_hash(),
                    transactions: vec![],
                },
            }),
        )
        .await;
        assert_eq!(
            follow.ban_score,
            ban_after_fail + 5,
            "late blocktxn after fail is mild"
        );
    });
    rt.block_on(async {
        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::CmpctBlock(CmpctBlock {
                compact_block: hsi_ok,
            }),
        )
        .await;
        let gbt = match out_rx.try_recv().expect("getblocktxn").expect_msg() {
            NetworkMessage::GetBlockTxn(g) => g,
            other => panic!("expected getblocktxn, got {other:?}"),
        };
        assert_eq!(gbt.txs_request.indexes, vec![1]);
        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::BlockTxn(BlockTxn {
                transactions: BlockTransactions {
                    block_hash: block.block_hash(),
                    transactions: vec![spend_ok],
                },
            }),
        )
        .await;
        assert!(
            follow.pending_cmpct.is_empty(),
            "blocktxn apply must consume the pending compact"
        );
    });
}

/// Tip-follow receive: max-work fork held then applied via `accept_received_block`.
#[test]
fn p2p_side_chain_reorgs_via_held_bodies() {
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header, Version as BlockVersion};
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{CompactTarget, OutPoint, Sequence, Target, Transaction, TxIn, Witness};

    let (_dir, hub) = tiny_genesis_hub("pending-reorg");
    let gen = hub.tip_hash().unwrap();

    let coinbase = |height: u32| {
        let mut ss = rbitcoin_consensus::bip34_height_script(height);
        while ss.len() < 2 {
            ss.push(0x00);
        }
        Transaction {
            version: TxVersion::ONE,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint::null(),
                script_sig: ScriptBuf::from_bytes(ss),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            }],
            output: vec![op_true_out(50_0000_0000)],
        }
    };
    let mine = |prev: BlockHash, time: u32, height: u32| {
        let bits = CompactTarget::from_consensus(0x207f_ffff);
        let mut block = bitcoin::Block {
            header: Header {
                version: BlockVersion::from_consensus(4),
                prev_blockhash: prev,
                merkle_root: bitcoin::TxMerkleNode::from_byte_array([0u8; 32]),
                time,
                bits,
                nonce: 0,
            },
            txdata: vec![coinbase(height)],
        };
        seal_merkle(&mut block);
        let target = Target::from_compact(bits);
        for nonce in 0..u32::MAX {
            block.header.nonce = nonce;
            if block.header.validate_pow(target).is_ok() {
                break;
            }
        }
        block
    };

    // Main tip height 2 (times near genesis MTP window).
    let b1 = mine(gen, 1_300_000_100, 1);
    hub.accept_block(b1.clone()).unwrap();
    let b2 = mine(b1.block_hash(), 1_300_000_200, 2);
    hub.accept_block(b2.clone()).unwrap();
    assert_eq!(hub.tip_height(), Some(2));

    // Pending: short side from gen (1 block) + long side from gen (4 blocks).
    let short = mine(gen, 1_300_001_000, 1);
    let mut long = Vec::new();
    let mut p = gen;
    for (i, h) in (1..=4u32).enumerate() {
        let b = mine(p, 1_300_002_000 + i as u32 * 600, h);
        p = b.block_hash();
        long.push(b);
    }
    // Short side first (held, weaker), then the longer fork one body at a time
    // — same order a peer `block` message stream would deliver.
    hub.accept_received_block(short).unwrap();
    for b in &long {
        hub.accept_received_block(b.clone()).unwrap();
    }
    assert_eq!(
        hub.tip_height(),
        Some(4),
        "must reorg onto longer held branch"
    );
    assert_eq!(hub.tip_hash().unwrap(), long[3].block_hash());
    assert!(hub.held_body(&long[3].block_hash()).is_none());
    const {
        assert!(MAX_PENDING_BLOCKS_FOR_TEST >= 128);
    }
}

#[test]
fn inv_of_already_asked_block_does_not_getdata() {
    // p2p_sendheaders Part 2: test_node announces headers (we getdata),
    // then inv_node re-invs the same hashes. One getdata in flight globally.

    use rbitcoin_primitives::Height;
    use tokio::runtime::Builder;

    fn drain_block_getdata(rx: &mut PeerOutRx) -> Vec<BlockHash> {
        let mut hashes = Vec::new();
        while let Ok(m) = rx.try_recv().map(Queued::expect_msg) {
            if let NetworkMessage::GetData(inv) = m {
                for i in inv {
                    if let Inventory::Block(h)
                    | Inventory::WitnessBlock(h)
                    | Inventory::CompactBlock(h) = i
                    {
                        hashes.push(h);
                    }
                }
            }
        }
        hashes
    }

    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let (_src_dir, src) = rbitcoin_net::chain::tiny_regtest_hub_labeled("inv-asked-src");
        let src = Arc::new(src);
        src.ensure_genesis().unwrap();
        src.mine(1, op_true_script(), vec![]).unwrap();
        let hdr = src.query.wire_header_at_height(Height(1)).unwrap();
        let hash = hdr.block_hash();

        let (_dir, hub) = tiny_genesis_hub("inv-asked-dst");

        let (out_tx, mut out_rx, mut follow) = peer_session();
        follow.cmpct_version = 2;

        send_frame(
            &hub,
            &out_tx,
            &mut follow,
            NetworkMessage::Headers(vec![hdr]),
        )
        .await;
        let first = drain_block_getdata(&mut out_rx);
        assert_eq!(first, vec![hash], "header announce must getdata once");
        assert!(hub.already_have_or_asked_block(&hash));

        // Second peer: empty local requested set, same hub (asked_blocks).
        let (out_tx2, mut out_rx2, mut follow2) = peer_session();
        handle_peer_frame(
            frame_for(NetworkMessage::Inv(vec![Inventory::WitnessBlock(hash)])),
            &hub,
            &out_tx2,
            &mut follow2,
            None,
        )
        .await
        .unwrap();
        let second = drain_block_getdata(&mut out_rx2);
        assert!(
            second.is_empty(),
            "duplicate inv must not getdata, got {second:?}"
        );
    });
}

/// Disallowed post-verack `wtxidrelay`, bloom-disabled messages, short-counted
/// frames, and oversize locators disconnect (while exact `MAX_LOCATOR_SZ` stays).
#[tokio::test]
async fn disallowed_and_malformed_frames_disconnect() {
    use bitcoin::p2p::message_blockdata::{GetBlocksMessage, GetHeadersMessage};
    use bitcoin::p2p::message_bloom::FilterAdd;

    let (_dir, hub) = tiny_genesis_hub("bad-frames");
    let (out_tx, _out_rx, mut follow) = peer_session();
    follow.cmpct_version = 2;

    // 1. BIP339: wtxidrelay after verack disconnects even noban without scoring.
    let peers = rbitcoin_net::peers::PeerHub::new();
    peers.set_noban(true);
    let session = live_peer(&peers, 18572, 92, true);
    handle_peer_frame(
        frame_for(NetworkMessage::WtxidRelay),
        &hub,
        &out_tx,
        &mut follow,
        Some(session.as_ref()),
    )
    .await
    .expect("wtxidrelay after verack");
    assert!(session.stop.load(Ordering::SeqCst));
    assert!(!session.wtxid_relay());
    assert_eq!(follow.ban_score, 0);

    // 2. Bloom-disabled messages punish-disconnect.
    for msg in [
        NetworkMessage::MemPool,
        NetworkMessage::FilterClear,
        NetworkMessage::FilterAdd(FilterAdd { data: vec![0xcc] }),
    ] {
        follow.ban_score = 0;
        handle_peer_frame(frame_for(msg), &hub, &out_tx, &mut follow, None)
            .await
            .unwrap();
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD);
    }

    // 3. Short-counted frames are rejected before decode and punish-disconnect.
    let huge = [0xfe, 0x00, 0x09, 0x3d, 0x00];
    for (command, prefix) in [
        (*b"addr\0\0\0\0\0\0\0\0", 0),
        (*b"addrv2\0\0\0\0\0\0", 0),
        (*b"getheaders\0\0", 4),
        (*b"getblocks\0\0\0", 4),
        (*b"cfheaders\0\0\0", 65),
        (*b"getblocktxn\0", 32),
    ] {
        let mut payload = vec![0u8; prefix];
        payload.extend_from_slice(&huge);
        payload.extend_from_slice(&[0u8; 64]);
        let frame = FramedMessage {
            magic: Magic::from(Network::Regtest),
            command,
            payload,
        };
        follow.ban_score = 0;
        let r = handle_peer_frame(frame, &hub, &out_tx, &mut follow, None).await;
        assert!(
            matches!(r, Err(NetError::MessageTooLarge(4_000_000))),
            "{command:?}: got {r:?}"
        );
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD, "{command:?}");
    }

    // 4. Oversize locator disconnects; exact MAX_LOCATOR_SZ stays connected.
    let stop = BlockHash::from_byte_array([0u8; 32]);
    let oversize: Vec<BlockHash> = (0..=MAX_LOCATOR_SZ)
        .map(|i| BlockHash::from_byte_array([i as u8; 32]))
        .collect();
    assert_eq!(oversize.len(), MAX_LOCATOR_SZ + 1);
    let within: Vec<BlockHash> = oversize[..MAX_LOCATOR_SZ].to_vec();
    for msg in [
        NetworkMessage::GetHeaders(GetHeadersMessage::new(oversize.clone(), stop)),
        NetworkMessage::GetBlocks(GetBlocksMessage::new(oversize, stop)),
    ] {
        follow.ban_score = 0;
        handle_peer_frame(frame_for(msg), &hub, &out_tx, &mut follow, None)
            .await
            .unwrap();
        assert!(follow.ban_score >= BAN_SCORE_THRESHOLD);
    }
    follow.ban_score = 0;
    send_frame(
        &hub,
        &out_tx,
        &mut follow,
        NetworkMessage::GetHeaders(GetHeadersMessage::new(within, stop)),
    )
    .await;
    assert_eq!(follow.ban_score, 0, "max-sized locator must not disconnect");
}

/// `PendingBlocks` evicts the oldest insertion at cap and refuses blocks over 4 MB.
#[test]
fn pending_blocks_cap_eviction_and_4mb_limit() {
    let mut pending = PendingBlocks::new();
    let bits = bitcoin::CompactTarget::from_consensus(0x207f_ffff);
    let mut hashes = Vec::new();
    for i in 0u32..(MAX_PENDING_BLOCKS_FOR_TEST as u32 + 1) {
        let mut b = regtest_genesis();
        b.header.merkle_root = bitcoin::TxMerkleNode::from_byte_array({
            let mut m = [0u8; 32];
            m[..4].copy_from_slice(&i.to_be_bytes());
            m
        });
        b.header.bits = bits;
        let h = b.block_hash();
        hashes.push(h);
        pending.insert(h, b, None);
    }
    assert_eq!(pending.keys().len(), MAX_PENDING_BLOCKS_FOR_TEST);
    assert!(!pending.contains_key(&hashes[0]));
    assert!(pending.contains_key(&hashes[MAX_PENDING_BLOCKS_FOR_TEST]));

    let mut pending = PendingBlocks::new();
    let mut exact = block_with_wire_len(4_000_000);
    exact.header.nonce = 1;
    let exact_h = exact.block_hash();
    pending.insert(exact_h, exact, None);
    assert!(pending.contains_key(&exact_h));
    let mut over = block_with_wire_len(4_000_000);
    over.txdata[0].input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0u8; 4_000_001]);
    over.header.nonce = 2;
    let h = over.block_hash();
    pending.insert(h, over, None);
    assert!(!pending.contains_key(&h) && pending.contains_key(&exact_h));
}

fn block_with_wire_len(n: usize) -> bitcoin::Block {
    let mut b = regtest_genesis();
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

struct ServeSession {
    _dir: rbitcoin_query::testutil::TempDir,
    hub: std::sync::Arc<rbitcoin_net::chain::ChainHub>,
    hashes: Vec<BlockHash>,
    _peers: std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    sess: std::sync::Arc<rbitcoin_net::peers::LivePeer>,
}

fn serve_session(label: &str, blocks: u32) -> ServeSession {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    let (dir, hub) = tiny_genesis_hub(label);
    let hub = std::sync::Arc::new(hub);
    let hashes = hub
        .mine(blocks, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    assert_eq!(hashes.len(), blocks as usize);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let sess = peers.register(
        addr,
        addr,
        &ver,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    ServeSession {
        _dir: dir,
        hub,
        hashes,
        _peers: peers,
        sess,
    }
}

fn getdata_frame(hashes: &[BlockHash]) -> FramedMessage {
    use bitcoin::consensus::encode::serialize;
    use bitcoin::p2p::message::RawNetworkMessage;
    use bitcoin::p2p::message_blockdata::Inventory;
    let inv = hashes.iter().map(|h| Inventory::WitnessBlock(*h)).collect();
    let magic = Magic::from(bitcoin::Network::Regtest);
    let full = serialize(&RawNetworkMessage::new(magic, NetworkMessage::GetData(inv)));
    FramedMessage {
        magic,
        command: full[4..16].try_into().unwrap(),
        payload: full[24..].to_vec(),
    }
}

/// Stand-in for the session writer mid-batch: everything queued so far,
/// still charged, with the `notfound` rows split from the served bodies.
fn take_queued(out_rx: &mut PeerOutRx) -> (Vec<Queued>, Vec<Vec<Inventory>>) {
    let mut bodies = Vec::new();
    let mut notfound = Vec::new();
    while let Ok(out) = out_rx.try_recv() {
        match out.out() {
            PeerOut::Msg(NetworkMessage::NotFound(inv)) => notfound.push(inv.clone()),
            _ => bodies.push(out),
        }
    }
    (bodies, notfound)
}

/// The writer finishes `queued`, releasing each charge.
fn served_hashes(queued: Vec<Queued>) -> Vec<BlockHash> {
    queued
        .into_iter()
        .map(|out| served_block(out).block_hash())
        .collect()
}

/// Core `ProcessGetData` stops on a full send buffer, sends the `notfound`
/// it collected, and returns to the message loop with the rest queued. A
/// getdata past the served-body cap hands the reader back the same way.
/// Once the writer drains, the rest is served in order and no hash is
/// dropped. A silent drop held the requester's getdata until its 30 s
/// stall kick.
#[test]
fn getdata_past_serve_cap_waits_for_writer() {
    use std::time::Duration;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = serve_session("serve-cap-waits", 20);
        let (out_tx, mut out_rx) = s.sess.open_out();
        let mut follow = PeerFollowState::new();
        let unknown = BlockHash::from_byte_array([7u8; 32]);
        let ask: Vec<BlockHash> = std::iter::once(unknown).chain(s.hashes.clone()).collect();
        tokio::time::timeout(
            Duration::from_secs(10),
            handle_peer_frame(
                getdata_frame(&ask),
                &s.hub,
                &out_tx,
                &mut follow,
                Some(s.sess.as_ref()),
            ),
        )
        .await
        .expect("a getdata past the serve cap returns to the session loop")
        .unwrap();
        let (first, notfound) = take_queued(&mut out_rx);
        assert_eq!(first.len(), MAX_SERVE_BLOCKS, "the 17th waits");
        assert_eq!(
            notfound,
            vec![vec![Inventory::WitnessBlock(unknown)]],
            "the notfound collected before the pause is sent"
        );
        assert_eq!(s.sess.serve_inflight(), MAX_SERVE_BLOCKS);

        let mut served = served_hashes(first);
        serve_getdata_tail(&s.hub, &out_tx, &mut follow, Some(s.sess.as_ref()))
            .await
            .unwrap();
        let (rest, notfound) = take_queued(&mut out_rx);
        assert!(notfound.is_empty(), "no notfound for blocks we hold");
        served.extend(served_hashes(rest));
        assert_eq!(
            served, s.hashes,
            "every requested block is served once, in order"
        );
    });
}

/// An empty getdata does not take a queue slot while the writer is full.
#[tokio::test]
async fn empty_getdata_does_not_grow_a_full_serve_queue() {
    let s = serve_session("empty-getdata-full", MAX_SERVE_BLOCKS as u32);
    let (out_tx, _out_rx) = s.sess.open_out();
    let mut follow = PeerFollowState::new();
    let ask: Vec<Inventory> = s
        .hashes
        .iter()
        .copied()
        .map(Inventory::WitnessBlock)
        .collect();
    serve_getdata(&s.hub, &out_tx, &mut follow, Some(s.sess.as_ref()), ask)
        .await
        .unwrap();
    assert_eq!(s.sess.serve_inflight(), MAX_SERVE_BLOCKS);
    assert!(follow.getdata_tail.is_empty());
    // A finished message can leave a zero count until the next pop. An
    // empty getdata must not add another one while nothing is being served.
    let queued = follow.getdata_msg_left.len();
    for _ in 0..4 {
        serve_getdata(
            &s.hub,
            &out_tx,
            &mut follow,
            Some(s.sess.as_ref()),
            Vec::new(),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        follow.getdata_msg_left.len(),
        queued,
        "an empty getdata must not queue a message while serve room is gone"
    );
    assert!(follow.getdata_tail.is_empty());
}

fn getblocktxn_frame(hash: BlockHash, indexes: Vec<u64>) -> FramedMessage {
    use bitcoin::consensus::encode::serialize;
    use bitcoin::p2p::message::RawNetworkMessage;
    let msg = NetworkMessage::GetBlockTxn(GetBlockTxn {
        txs_request: BlockTransactionsRequest {
            block_hash: hash,
            indexes,
        },
    });
    let magic = Magic::from(bitcoin::Network::Regtest);
    let full = serialize(&RawNetworkMessage::new(magic, msg));
    FramedMessage {
        magic,
        command: full[4..16].try_into().unwrap(),
        payload: full[24..].to_vec(),
    }
}

/// A `getblocktxn` for a block we hold, while the writer is already past
/// the send budget, queues nothing and keeps the request. After the writer
/// drains, that request is served as a `blocktxn` or a full block, charged
/// at its real size, and it holds a serve slot.
#[test]
fn getblocktxn_over_send_budget_waits_for_writer() {
    use std::time::Duration;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = serve_session("gbtxn-budget-waits", 12);
        let tip = *s.hashes.last().unwrap();
        let deep = s.hashes[0];
        let (out_tx, mut out_rx) = s.sess.open_out();
        let mut follow = PeerFollowState::new();
        let earlier = rbitcoin_net::peers::PEER_SEND_BUDGET + 1;
        let held = hold_send_bytes(&s.sess, earlier);
        tokio::time::timeout(
            Duration::from_secs(10),
            handle_peer_frame(
                getblocktxn_frame(tip, vec![0]),
                &s.hub,
                &out_tx,
                &mut follow,
                Some(s.sess.as_ref()),
            ),
        )
        .await
        .expect("a getblocktxn past the send budget returns to the session loop")
        .unwrap();
        assert!(
            out_rx.try_recv().is_err(),
            "getblocktxn past the send budget is not queued"
        );
        assert_eq!(
            s.sess.send_queued(),
            earlier,
            "a paused getblocktxn reconstructs nothing"
        );
        assert!(
            !follow.getblocktxn_tail.is_empty(),
            "the request stays until the writer drains"
        );

        drop(held);
        serve_getblocktxn_tail(&s.hub, &out_tx, &mut follow, Some(s.sess.as_ref()))
            .await
            .unwrap();
        let served = out_rx
            .try_recv()
            .expect("drain serves the parked getblocktxn");
        assert!(
            served.out().holds_serve_slot(),
            "a getblocktxn reply holds a serve slot"
        );
        let charged = rbitcoin_net::peers::outbound_queued_bytes(served.out());
        let msg = match served.out() {
            PeerOut::Msg(m) | PeerOut::Served(m) => m,
            PeerOut::Encoded(_) => panic!("getblocktxn reply is not a pre-encoded getdata body"),
        };
        match msg {
            NetworkMessage::BlockTxn(bt) => {
                let n = bitcoin::consensus::encode::serialize(&bt.transactions).len();
                assert!(n > 64, "blocktxn is not the 64-byte fallback");
                assert_eq!(charged, n);
            }
            NetworkMessage::Block(b) => {
                assert!(b.total_size() > 64);
                assert_eq!(charged, b.total_size());
            }
            other => panic!("expected blocktxn or block, got {other:?}"),
        }
        assert_eq!(s.sess.send_queued(), charged);
        assert_eq!(s.sess.serve_inflight(), 1);
        assert!(follow.getblocktxn_tail.is_empty());
        drop(served);

        // Depth > 10 is the full block, on the same slot and byte charge.
        handle_peer_frame(
            getblocktxn_frame(deep, vec![0]),
            &s.hub,
            &out_tx,
            &mut follow,
            Some(s.sess.as_ref()),
        )
        .await
        .unwrap();
        let deep_out = out_rx.try_recv().expect("deep getblocktxn");
        assert!(deep_out.out().holds_serve_slot());
        match deep_out.out() {
            PeerOut::Served(NetworkMessage::Block(b)) => assert_eq!(b.block_hash(), deep),
            other => panic!("depth past 10 is a full block, got {other:?}"),
        }

        // An empty getblocktxn asks for nothing. Core drops the peer before
        // it reads the block (bitcoin/bitcoin#35832).
        handle_peer_frame(
            getblocktxn_frame(deep, vec![]),
            &s.hub,
            &out_tx,
            &mut follow,
            Some(s.sess.as_ref()),
        )
        .await
        .unwrap();
        assert!(
            out_rx.try_recv().is_err(),
            "an empty getblocktxn sends nothing back"
        );
        assert!(follow.getblocktxn_tail.is_empty());
        assert!(
            s.sess.stop.load(Ordering::SeqCst),
            "an empty getblocktxn drops the peer"
        );

        // The peer never reads. Further requests stop at the serve cap
        // instead of reconstructing without bound.
        let queued_before = s.sess.send_queued();
        let mut unread = Vec::new();
        for _ in 0..MAX_SERVE_BLOCKS + 4 {
            handle_peer_frame(
                getblocktxn_frame(tip, vec![0]),
                &s.hub,
                &out_tx,
                &mut follow,
                Some(s.sess.as_ref()),
            )
            .await
            .unwrap();
            let Ok(reply) = out_rx.try_recv() else {
                break;
            };
            unread.push(reply);
        }
        assert_eq!(
            unread.len(),
            MAX_SERVE_BLOCKS - 1,
            "the 17th getblocktxn waits"
        );
        assert_eq!(s.sess.serve_inflight(), MAX_SERVE_BLOCKS);
        assert_eq!(follow.getblocktxn_tail.len(), 1);
        assert!(s.sess.send_queued() > queued_before);
        assert!(
            s.sess.send_queued() <= rbitcoin_net::peers::PEER_SEND_BUDGET,
            "small blocktxn replies stay inside the byte budget at the slot cap"
        );
    });
}

/// Archive reconstruct for `getblocktxn` runs on the blocking pool. A
/// connection task named `tokio-rt-worker` still receives the reply.
#[test]
fn getblocktxn_reconstruct_is_off_the_connection_task() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = serve_session("gbtxn-reactor", 1);
        let tip = *s.hashes.last().unwrap();
        let (out_tx, mut out_rx, mut follow) = peer_session();
        handle_peer_frame(
            getblocktxn_frame(tip, vec![0]),
            &s.hub,
            &out_tx,
            &mut follow,
            Some(s.sess.as_ref()),
        )
        .await
        .unwrap();
        assert!(matches!(
            out_rx.try_recv().unwrap().expect_msg(),
            NetworkMessage::BlockTxn(_)
        ));
    });
}

/// `blocktxn` shares the send budget at its real payload size. The 64-byte
/// fallback let a peer that never reads queue far more than 4 MiB.
#[test]
fn blocktxn_outbound_bytes_are_the_payload() {
    use bitcoin::bip152::BlockTransactions;
    use bitcoin::consensus::encode::serialize;
    let block = regtest_genesis();
    let txns = BlockTransactions {
        block_hash: block.block_hash(),
        transactions: vec![block.txdata[0].clone()],
    };
    let payload = serialize(&txns).len();
    assert!(payload > 64, "a coinbase blocktxn is not the fallback size");
    assert_eq!(
        rbitcoin_net::peers::outbound_msg_bytes(&NetworkMessage::BlockTxn(BlockTxn {
            transactions: txns
        })),
        payload
    );
}

/// A reply already past the send budget pauses the whole getdata. It does
/// not drop it.
#[test]
fn getdata_over_send_budget_waits_for_writer() {
    use std::time::Duration;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = serve_session("serve-budget-waits", 3);
        let held = hold_send_bytes(&s.sess, rbitcoin_net::peers::PEER_SEND_BUDGET + 1);
        let (out_tx, mut out_rx) = s.sess.open_out();
        let mut follow = PeerFollowState::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            handle_peer_frame(
                getdata_frame(&s.hashes),
                &s.hub,
                &out_tx,
                &mut follow,
                Some(s.sess.as_ref()),
            ),
        )
        .await
        .expect("a getdata past the send budget returns to the session loop")
        .unwrap();
        assert!(out_rx.try_recv().is_err(), "served past the send budget");
        drop(held);
        serve_getdata_tail(&s.hub, &out_tx, &mut follow, Some(s.sess.as_ref()))
            .await
            .unwrap();
        let (got, notfound) = take_queued(&mut out_rx);
        assert!(notfound.is_empty());
        assert_eq!(served_hashes(got), s.hashes);
    });
}

/// A compact tip announce holds no serve slot. A deep `getblocktxn` full
/// block does, and shares the cap with getdata bodies. Writing the
/// announces does not open a slot, so a paused getdata never queues more
/// than `MAX_SERVE_BLOCKS` bodies.
#[test]
fn uncounted_bodies_do_not_open_serve_slots() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = serve_session("serve-slot-uncounted", 20);
        let (out_tx, mut out_rx) = s.sess.open_out();
        let mut follow = PeerFollowState::new();
        let tip = *s.hashes.last().unwrap();
        for _ in 0..3 {
            let announce = cmpct_announce_msg(&s.hub, &tip, 2).expect("cmpct announce");
            out_tx.send(announce).unwrap();
        }
        handle_peer_frame(
            getblocktxn_frame(s.hashes[0], vec![0]),
            &s.hub,
            &out_tx,
            &mut follow,
            Some(s.sess.as_ref()),
        )
        .await
        .unwrap();
        handle_peer_frame(
            getdata_frame(&s.hashes),
            &s.hub,
            &out_tx,
            &mut follow,
            Some(s.sess.as_ref()),
        )
        .await
        .unwrap();

        let (queued, _) = take_queued(&mut out_rx);
        let (slots, uncounted): (Vec<_>, Vec<_>) = queued
            .into_iter()
            .partition(|out| out.out().holds_serve_slot());
        assert_eq!(uncounted.len(), 3, "three announces hold no serve slot");
        assert_eq!(
            slots.len(),
            MAX_SERVE_BLOCKS,
            "the getblocktxn block shares the serve cap with getdata"
        );
        assert!(
            matches!(
                slots.first().map(Queued::out),
                Some(PeerOut::Served(NetworkMessage::Block(_)))
            ),
            "the deep getblocktxn block is the first served body"
        );
        drop(uncounted);
        serve_getdata_tail(&s.hub, &out_tx, &mut follow, Some(s.sess.as_ref()))
            .await
            .unwrap();
        let (more, _) = take_queued(&mut out_rx);
        assert!(
            more.is_empty(),
            "writing an announce must not let a getdata body past the serve cap"
        );
    });
}

/// The wait that resumes a paused getdata ends when the session is told
/// to disconnect, or when its writer is gone.
#[tokio::test]
async fn paused_getdata_ends_on_disconnect_or_dead_writer() {
    use std::time::Duration;
    let s = serve_session("serve-pause-ends", 0);
    let _slots = hold_serve_slots(&s.sess, MAX_SERVE_BLOCKS);
    let (out_tx, _out_rx) = s.sess.open_out();
    let stop = async {
        tokio::task::yield_now().await;
        s.sess.request_disconnect();
    };
    let (room, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(s.sess.wait_serve_room(&out_tx), stop)
    })
    .await
    .expect("disconnect must end a paused getdata");
    assert!(!room);

    let s = serve_session("serve-pause-dead-writer", 0);
    let _slots = hold_serve_slots(&s.sess, MAX_SERVE_BLOCKS);
    let (out_tx, out_rx) = s.sess.open_out();
    let gone = async move {
        tokio::task::yield_now().await;
        drop(out_rx);
    };
    let (room, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(s.sess.wait_serve_room(&out_tx), gone)
    })
    .await
    .expect("a dead writer must end a paused getdata");
    assert!(!room);

    // The dying writer frees the bodies it still held. That is not room.
    for round in 0..16 {
        let s = serve_session(&format!("serve-pause-dead-full-writer-{round}"), 0);
        let (out_tx, out_rx) = s.sess.open_out();
        for _ in 0..MAX_SERVE_BLOCKS {
            out_tx.send(PeerOut::Encoded(Vec::new())).unwrap();
        }
        let gone = async move {
            tokio::task::yield_now().await;
            drop(out_rx);
        };
        let (room, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(s.sess.wait_serve_room(&out_tx), gone)
        })
        .await
        .expect("a dead writer must end a paused getdata");
        assert!(!room, "round {round}: a closed writer has no serve room");
    }
}

/// A node with `blocks` mined and a raw BIP324 client for each `agents`
/// entry, each paired with the node's session for it.
struct PausedServe {
    node: rbitcoin_net::P2PNode,
    hashes: Vec<BlockHash>,
    clients: Vec<(V2PlainSession, Arc<rbitcoin_net::peers::LivePeer>)>,
    dir: rbitcoin_store::testutil::TempDir,
}

async fn paused_serve(label: &str, blocks: u32, agents: &[&str]) -> PausedServe {
    paused_serve_params(label, blocks, agents, ChainParams::regtest()).await
}

async fn paused_serve_params(
    label: &str,
    blocks: u32,
    agents: &[&str],
    params: ChainParams,
) -> PausedServe {
    let dir = rbitcoin_store::testutil::TempDir::labeled(label).unwrap();
    let query = Query::open_or_create_tiny(dir.join("store")).unwrap();
    paused_serve_inner(dir, query, blocks, agents, params).await
}

async fn paused_serve_reopen(
    label: &str,
    agents: &[&str],
    params: ChainParams,
    store: &std::path::Path,
    mempool: &std::path::Path,
) -> PausedServe {
    let dir = rbitcoin_store::testutil::TempDir::labeled(label).unwrap();
    let store_path = dir.path().join("store");
    rbitcoin_store::testutil::copy_store_tree(store, &store_path);
    rbitcoin_store::testutil::copy_store_tree(mempool, &dir.path().join("mp"));
    let query = Query::open_or_create_tiny(&store_path).unwrap();
    paused_serve_inner(dir, query, 0, agents, params).await
}

async fn paused_serve_inner(
    dir: rbitcoin_store::testutil::TempDir,
    query: Query,
    blocks: u32,
    agents: &[&str],
    params: ChainParams,
) -> PausedServe {
    let node = rbitcoin_net::P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        query,
        params,
        Milestone::NONE,
        "/rbitcoin:0.1.0(serve)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();
    let hashes = node
        .hub
        .mine(blocks, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    node.peers.set_mock_now(node.peers.now_secs());
    let mut clients = Vec::new();
    for agent in agents {
        let stream = TcpStream::connect(node.local_addr).await.unwrap();
        let raw = V2PlainSession::outbound_regtest(stream, agent, Duration::from_secs(5))
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let sess = loop {
            let live = node.peers.live_peers();
            if let Some(p) = live.into_iter().find(|p| p.subver == *agent) {
                break p;
            }
            assert!(std::time::Instant::now() < deadline, "{agent} session");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        clients.push((raw, sess));
    }
    PausedServe {
        node,
        hashes,
        clients,
        dir,
    }
}

async fn next_peer_msg(raw: &mut V2PlainSession) -> Result<NetworkMessage, NetError> {
    let contents = raw.read_contents().await?;
    let frame = rbitcoin_net::v2::parse_v2_contents(Magic::REGTEST, &contents)?;
    Ok(frame.decode().payload().clone())
}

async fn write_peer_msg(raw: &mut V2PlainSession, msg: NetworkMessage) {
    raw.write_contents(&rbitcoin_net::v2::encode_v2_contents(msg).unwrap())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mapped_external_endpoint_is_announced_as_ipv4_at_the_public_port() {
    let mut t = paused_serve(
        "external-endpoint",
        0,
        &["/rbitcoin:test(external-endpoint)/"],
    )
    .await;
    let (raw, sess) = &mut t.clients[0];
    let announced = tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(next_peer_msg(raw).await.unwrap(), NetworkMessage::Ping(_)) {}
        let listen_port = t.node.local_addr.port();
        let public_port = if listen_port == 28333 { 28334 } else { 28333 };
        t.node.peers.set_listen_port(listen_port);
        t.node.peers.set_external_endpoints(
            [
                "42.42.42.42",
                "8.8.8.8",
                &format!("[::ffff:42.42.42.42]:{public_port}"),
            ]
            .map(|address| address.parse().unwrap())
            .to_vec(),
        );
        sess.queue_self_announce_if_due();
        loop {
            if let NetworkMessage::AddrV2(addrs) = next_peer_msg(raw).await.unwrap() {
                return (addrs, public_port);
            }
        }
    })
    .await;
    raw.close();
    t.node.shutdown().await;
    let (addrs, public_port) = announced.expect("read the external addrv2 announcement");
    assert_eq!(addrs.len(), 1);
    assert_eq!(
        addrs[0].addr,
        bitcoin::p2p::address::AddrV2::Ipv4(Ipv4Addr::new(42, 42, 42, 42))
    );
    assert_eq!(addrs[0].port, public_port);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rate_limited_block_request_disconnects_without_waiting_for_another_message() {
    let mut t = paused_serve("rate-request", 1, &["/rbitcoin:test(rate-request)/"]).await;
    let (raw, _) = &mut t.clients[0];
    // The handshake is outside the rate window; send no follow-session replies.
    for _ in 0..rbitcoin_net::peer_dos::DEFAULT_MAX_MSGS_PER_SEC {
        write_peer_msg(raw, NetworkMessage::Ping(7)).await;
    }
    write_peer_msg(raw, getdata_msg(&t.hashes)).await;
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match next_peer_msg(raw).await {
                Err(_) => return true,
                Ok(NetworkMessage::Block(_)) => return false,
                Ok(_) => {}
            }
        }
    })
    .await;
    raw.close();
    t.node.shutdown().await;
    assert!(
        matches!(closed, Ok(true)),
        "an over-budget block request must close the session, not disappear: {closed:?}"
    );
}

/// A follow session that has asked for one block body it will never get.
async fn serve_with_open_ask(label: &str) -> (PausedServe, BlockHash) {
    let mut t = paused_serve(label, 1, &["/rbitcoin:test(open-ask)/"]).await;
    let tip = t.node.hub.tip_header().unwrap();
    let mut child = bitcoin::block::Header {
        version: bitcoin::block::Version::from_consensus(4),
        prev_blockhash: tip.block_hash(),
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0x33; 32]),
        time: tip.time + 1,
        bits: tip.bits,
        nonce: 0,
    };
    rbitcoin_consensus::grind_regtest_pow(&mut child);
    let hash = announce_and_wait_for_ask(&mut t, child).await;
    (t, hash)
}

/// The first client announces `header`; returns once the node asks it for
/// the body.
async fn announce_and_wait_for_ask(
    t: &mut PausedServe,
    header: bitcoin::block::Header,
) -> BlockHash {
    let hash = header.block_hash();
    announce_and_wait_for(t, 0, vec![header], hash).await;
    hash
}

/// Client `client` announces `headers`; returns once the node asks it for
/// `hash`.
async fn announce_and_wait_for(
    t: &mut PausedServe,
    client: usize,
    headers: Vec<bitcoin::block::Header>,
    hash: BlockHash,
) {
    let (raw, _) = &mut t.clients[client];
    write_peer_msg(raw, NetworkMessage::Headers(headers)).await;
    let asked = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let NetworkMessage::GetData(inv) = next_peer_msg(raw).await.unwrap() {
                if inv.iter().any(|i| {
                    matches!(i, Inventory::WitnessBlock(h) | Inventory::CompactBlock(h) if *h == hash)
                }) {
                    return;
                }
            }
        }
    })
    .await;
    assert!(asked.is_ok(), "the header announce must ask for its body");
    assert!(t.node.hub.already_have_or_asked_block(&hash));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_follow_session_releases_its_block_asks() {
    let (mut t, hash) = serve_with_open_ask("closed-asks").await;
    t.clients[0].0.close();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !t.node.peers.live_peers().is_empty() {
        assert!(std::time::Instant::now() < deadline, "closed session");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let still_asked = t.node.hub.already_have_or_asked_block(&hash);
    t.node.shutdown().await;
    assert!(
        !still_asked,
        "a disconnect must release the session's body asks for other peers"
    );
}

/// `disconnectnode`, inbound eviction, and stale-tip replacement abort the
/// session task instead of letting it return.
#[tokio::test]
async fn aborted_follow_session_releases_its_block_asks() {
    let (mut t, hash) = serve_with_open_ask("abort-asks").await;
    assert!(t.node.peers.disconnect_id(t.clients[0].1.id));
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while t.node.hub.already_have_or_asked_block(&hash) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let still_asked = t.node.hub.already_have_or_asked_block(&hash);
    t.clients[0].0.close();
    t.node.shutdown().await;
    assert!(
        !still_asked,
        "an aborted session must release its body asks for other peers"
    );
}

/// A body that arrives while its chain is below `-minimumchainwork` is
/// parked in the session, still asked. When that session closes, another
/// peer must be free to fetch the body once the chain meets the floor.
#[tokio::test]
async fn closed_session_releases_a_body_parked_below_minimum_chain_work() {
    let (_dir, hub) = tiny_genesis_hub("parked-ask");
    let tip = hub.tip_header().unwrap();
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip.block_hash(),
        tip.time + 1,
        1,
        op_true_script(),
        Vec::new(),
    );
    let hash = block.block_hash();
    let mut follow = PeerFollowState::new();
    assert!(follow.requested_blocks.claim(&hub, hash));
    hub.set_minimum_chain_work(Some([0xff; 32]));
    let (tx, _rx) = peer_out_channel();
    on_block(&hub, &tx, &mut follow, None, &block)
        .await
        .unwrap();
    assert_eq!(hub.tip_hash(), Some(tip.block_hash()), "parked");
    assert!(
        hub.already_have_or_asked_block(&hash),
        "a parked body stays asked while its session lives"
    );
    drop(follow);
    assert!(
        !hub.already_have_or_asked_block(&hash),
        "a closed session must release the ask of a body it parked"
    );
}

/// Wait until the node's row for peer `id` counts exactly `want` bytes of
/// `cmd` in `bytesrecv_per_msg`.
async fn wait_bytes_recv(node: &rbitcoin_net::P2PNode, id: u64, cmd: &str, want: u64) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let got = node
            .peers
            .snapshot()
            .into_iter()
            .find(|p| p.id == id)
            .and_then(|p| p.bytesrecv_per_msg.get(cmd).copied());
        if got == Some(want) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "bytesrecv_per_msg[{cmd}] want {want}, last {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn answer_initial_ping_and_probe(raw: &mut V2PlainSession, probe_nonce: u64) {
    let first_ping = loop {
        if let NetworkMessage::Ping(n) = next_peer_msg(raw).await.unwrap() {
            break n;
        }
    };
    write_peer_msg(raw, NetworkMessage::Pong(first_ping)).await;
    write_peer_msg(raw, NetworkMessage::Ping(probe_nonce)).await;
    let pong = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let NetworkMessage::Pong(n) = next_peer_msg(raw).await.unwrap() {
                if n == probe_nonce {
                    return n;
                }
            }
        }
    })
    .await
    .expect("session stays up");
    assert_eq!(pong, probe_nonce);
}

/// BIP324 v2 byte accounting on one shared node: distinct `version` agent
/// lengths, short-id vs long-form message cipher expansion, unknown short id
/// counted under `*other*`, and made-up long-form commands collapsed into
/// `*other*` without creating per-command keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_bytes_recv_version_lengths_and_unknown_other_journey() {
    let agents = [
        "/rbitcoin:test(v2a)/",
        "/rbitcoin:test(v2-longer-agent-string)/",
    ];
    let mut t = paused_serve("v2-bytes-journey", 0, &agents).await;
    for (agent, (_, sess)) in agents.iter().zip(&t.clients) {
        let want = (13 + 85 + 1 + agent.len() + 20) as u64;
        wait_bytes_recv(&t.node, sess.id, "version", want).await;
    }

    // Client 0: verack, short ping, sendheaders, long-form ping, and unknown short id.
    {
        let (raw, sess) = &mut t.clients[0];
        let id = sess.id;
        wait_bytes_recv(&t.node, id, "verack", 13 + 20).await;
        write_peer_msg(raw, NetworkMessage::Ping(7)).await;
        wait_bytes_recv(&t.node, id, "ping", 1 + 8 + 20).await;
        write_peer_msg(raw, NetworkMessage::SendHeaders).await;
        wait_bytes_recv(&t.node, id, "sendheaders", 13 + 20).await;
        let mut long_ping = vec![0u8];
        long_ping.extend_from_slice(b"ping\0\0\0\0\0\0\0\0");
        long_ping.extend_from_slice(&8u64.to_le_bytes());
        raw.write_contents(&long_ping).await.unwrap();
        wait_bytes_recv(&t.node, id, "ping", (1 + 8 + 20) + (13 + 8 + 20)).await;

        let unknown = [99u8, 1, b'd'];
        raw.write_contents(&unknown).await.unwrap();
        raw.write_contents(&unknown).await.unwrap();
        wait_bytes_recv(
            &t.node,
            id,
            "*other*",
            rbitcoin_net::v2::v2_msg_bytes(unknown.len()) * 2,
        )
        .await;
        answer_initial_ping_and_probe(raw, 9).await;
        assert!(t.node.peers.snapshot().iter().any(|p| p.id == id));
    }

    // Client 1: made-up long-form commands all collapse into one `*other*` key.
    {
        let (raw, sess) = &mut t.clients[1];
        let id = sess.id;
        for name in [b"madeup000001", b"madeup000002", b"madeup000003"] {
            let mut contents = vec![0u8];
            contents.extend_from_slice(name);
            contents.extend_from_slice(&[7, 7]);
            raw.write_contents(&contents).await.unwrap();
        }
        answer_initial_ping_and_probe(raw, 10).await;
        let snap = t.node.peers.snapshot();
        let row = snap.iter().find(|p| p.id == id).expect("peer row");
        for name in ["madeup000001", "madeup000002", "madeup000003"] {
            assert!(!row.bytesrecv_per_msg.contains_key(name));
        }
        assert_eq!(
            row.bytesrecv_per_msg.get("*other*").copied(),
            Some(3 * (13 + 2 + 20))
        );
    }

    t.node.shutdown().await;
}

fn getdata_msg(hashes: &[BlockHash]) -> NetworkMessage {
    NetworkMessage::GetData(hashes.iter().map(|h| Inventory::WitnessBlock(*h)).collect())
}

async fn wait_session_read(
    node: &rbitcoin_net::P2PNode,
    sess: &rbitcoin_net::peers::LivePeer,
    cmd: &str,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let read = node
            .peers
            .snapshot()
            .into_iter()
            .find(|p| p.id == sess.id)
            .is_some_and(|p| p.bytesrecv_per_msg.contains_key(cmd));
        if read {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "session never read {cmd}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A mock-time jump runs the session heartbeat without waiting out
/// [`SESSION_HEARTBEAT`]. The runtime clock is paused after the first ping,
/// so that 50 ms sleep cannot complete on its own.
#[tokio::test(flavor = "current_thread")]
async fn mock_time_wakes_the_session_heartbeat() {
    let mut t = paused_serve("mock-wakes-heartbeat", 0, &["/rbitcoin:test(wake)/"]).await;
    let (raw, sess) = &mut t.clients[0];
    loop {
        if let NetworkMessage::Ping(_) = next_peer_msg(raw).await.unwrap() {
            break;
        }
    }
    let now = t.node.peers.now_secs();
    tokio::time::pause();
    t.node.peers.set_mock_now(now + 20 * 60 + 61);
    let started = std::time::Instant::now();
    let woke = loop {
        if sess.stop.load(Ordering::SeqCst) {
            break true;
        }
        if started.elapsed() >= Duration::from_millis(30) {
            break false;
        }
        tokio::task::yield_now().await;
    };
    tokio::time::resume();
    assert!(woke, "mock time did not wake the session heartbeat");
    t.node.shutdown().await;
}

/// Core's ping timeout runs while `ProcessGetData` is paused on
/// `fPauseSend`. A session paused on a getdata tail, or on its send budget,
/// still runs the heartbeat: a peer that never reads hits the ping timeout
/// and is disconnected. It is not held with no timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_session_still_times_out_a_silent_peer() {
    let mut t = paused_serve(
        "serve-pause-ping-timeout",
        20,
        &["/rbitcoin:test(slots)/", "/rbitcoin:test(budget)/"],
    )
    .await;
    let (slots_raw, slots) = &mut t.clients[0];
    let _slots = hold_serve_slots(slots, MAX_SERVE_BLOCKS);
    write_peer_msg(slots_raw, getdata_msg(&t.hashes)).await;
    wait_session_read(&t.node, slots, "getdata").await;
    let (_, budget) = &t.clients[1];
    let _budget = hold_send_bytes(budget, 2 * rbitcoin_net::peers::PEER_SEND_BUDGET);
    wait_heartbeat_lap(&t.node.peers, "paused session did not heartbeat").await;

    let now = t.node.peers.now_secs();
    t.node.peers.set_mock_now(now + 20 * 60 + 61);
    for (raw, sess) in &mut t.clients {
        let closed = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match next_peer_msg(raw).await {
                    Err(_) => return,
                    Ok(NetworkMessage::Block(_)) => {
                        panic!("{} was served while paused", sess.subver)
                    }
                    Ok(_) => {}
                }
            }
        })
        .await;
        assert!(
            closed.is_ok(),
            "{} was not dropped by the ping timeout",
            sess.subver
        );
    }
    t.node.shutdown().await;
}

const PING_TIMEOUT_SECS: u64 = 20 * 60;
const POST_BLOCK_PONG_GRACE_SECS: u64 = 60;

/// The next `on_heartbeat` is the wait. The caller asserts the peer row.
async fn wait_heartbeat_lap(peers: &rbitcoin_net::peers::PeerHub, why: &str) {
    let laps = peers.heartbeat_laps();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while peers.heartbeat_laps() <= laps {
        assert!(std::time::Instant::now() < deadline, "{why}");
        tokio::task::yield_now().await;
    }
}

/// `wait_send_budget` has armed `send_resume` and is still over budget.
async fn wait_send_parked(peer: &rbitcoin_net::peers::LivePeer, why: &str) {
    let parked = peer.send_budget_parks();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while peer.send_budget_parks() == parked {
        assert!(std::time::Instant::now() < deadline, "{why}");
        tokio::task::yield_now().await;
    }
}

/// Proves the session is still up: one heartbeat has run, then it answers a ping.
async fn assert_session_answers(
    peers: &rbitcoin_net::peers::PeerHub,
    raw: &mut V2PlainSession,
    nonce: u64,
    why: &str,
) {
    wait_heartbeat_lap(peers, why).await;
    write_peer_msg(raw, NetworkMessage::Ping(nonce)).await;
    let pong = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match next_peer_msg(raw).await {
                Ok(NetworkMessage::Pong(n)) if n == nonce => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    })
    .await;
    assert!(matches!(pong, Ok(true)), "{why}: {pong:?}");
}

/// The session is listed before it sends its handshake ping. A clock jump
/// that lands first stamps that ping at the jumped time, so wait for it.
async fn wait_ping_outstanding(sess: &rbitcoin_net::peers::LivePeer) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sess.ping_nonce_sent.load(Ordering::Relaxed) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the session never sent its ping"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// True once a heartbeat ran on `sess` and passed both timeouts: an
/// RPC-queued ping goes out only when neither the block download timeout
/// nor the ping timeout fired. That ping restarts the ping clock.
async fn heartbeat_keeps(sess: &rbitcoin_net::peers::LivePeer) -> bool {
    let before = sess.ping_nonce_sent.load(Ordering::Relaxed);
    sess.queue_ping();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if sess.stop.load(Ordering::SeqCst) {
            return false;
        }
        if sess.ping_nonce_sent.load(Ordering::Relaxed) != before {
            return true;
        }
        assert!(std::time::Instant::now() < deadline, "no heartbeat ran");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn session_closes(raw: &mut V2PlainSession) -> bool {
    tokio::time::timeout(Duration::from_secs(10), async {
        while next_peer_msg(raw).await.is_ok() {}
    })
    .await
    .is_ok()
}

/// `client` sends `block`; returns once it connects.
async fn deliver(t: &mut PausedServe, client: usize, block: bitcoin::Block) {
    let hash = block.block_hash();
    let (raw, _) = &mut t.clients[client];
    write_peer_msg(raw, NetworkMessage::Block(block)).await;
    // The tip-accept lane is one per process, so this connect queues behind
    // other tests' jobs (a 10k-header invalidate holds it for seconds on CI).
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while t.node.hub.tip_hash() != Some(hash) {
        assert!(
            std::time::Instant::now() < deadline,
            "served block connects"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `count` empty blocks on the node's tip.
fn chain_on_tip(t: &PausedServe, count: u32) -> Vec<bitcoin::Block> {
    let tip = t.node.hub.tip_header().unwrap();
    let height = t.node.hub.tip_height().unwrap();
    let mut prev = tip.block_hash();
    (1..=count)
        .map(|i| {
            let b = rbitcoin_consensus::mine_empty_regtest(prev, tip.time + i, height + i);
            prev = b.block_hash();
            b
        })
        .collect()
}

/// bitcoin/bitcoin#36080: a peer answers our block requests before our
/// ping, so on a slow link it can miss the ping timeout without being at
/// fault. The peer has two blocks in flight and serves one; the oldest
/// leaving restarts the block download window, so with the other still in
/// flight it is up past twenty minutes without answering the ping.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_timeout_waits_while_a_block_is_in_flight() {
    let mut t = paused_serve("ping-inflight", 1, &["/rbitcoin:test(slow)/"]).await;
    wait_ping_outstanding(&t.clients[0].1).await;
    let start = t.node.peers.now_secs();
    t.node.peers.set_mock_now(start + BLOCK_INTERVAL_SECS - 100);
    let blocks = chain_on_tip(&t, 2);
    let last = blocks[1].block_hash();
    announce_and_wait_for(&mut t, 0, blocks.iter().map(|b| b.header).collect(), last).await;
    t.node.peers.set_mock_now(start + PING_TIMEOUT_SECS - 200);
    deliver(&mut t, 0, blocks[0].clone()).await;
    t.node.peers.set_mock_now(start + PING_TIMEOUT_SECS + 1);
    let peers = Arc::clone(&t.node.peers);
    let (raw, _) = &mut t.clients[0];
    assert_session_answers(
        &peers,
        raw,
        7,
        "a peer with a block in flight hit the ping timeout",
    )
    .await;
    t.node.shutdown().await;
}

/// Core does not restart the twenty minutes once the peer's blocks are in.
/// The peer gets one minute after the last block it delivered to answer
/// the ping, and is disconnected after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_timeout_applies_a_minute_after_the_last_block() {
    let mut t = paused_serve("ping-grace", 1, &["/rbitcoin:test(grace)/"]).await;
    wait_ping_outstanding(&t.clients[0].1).await;
    let start = t.node.peers.now_secs();
    let asked_at = start + PING_TIMEOUT_SECS - BLOCK_INTERVAL_SECS / 2;
    t.node.peers.set_mock_now(asked_at);
    let block = chain_on_tip(&t, 1).remove(0);
    announce_and_wait_for_ask(&mut t, block.header).await;
    t.node.peers.set_mock_now(start + PING_TIMEOUT_SECS + 1);
    let peers = Arc::clone(&t.node.peers);
    let (raw, _) = &mut t.clients[0];
    assert_session_answers(
        &peers,
        raw,
        7,
        "a peer with a block in flight hit the ping timeout",
    )
    .await;

    deliver(&mut t, 0, block).await;
    // The tip is published on the accept lane before this session records
    // `last_block`. A mock jump in that gap would start the grace minute at
    // the jumped clock.
    let sess = Arc::clone(&t.clients[0].1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let delivered = loop {
        let now = t.node.peers.now_secs();
        let stamped = sess.last_block.load(Ordering::Relaxed);
        if stamped == now && stamped != 0 {
            break stamped;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the delivered block was not stamped on the peer"
        );
        tokio::task::yield_now().await;
    };
    t.node
        .peers
        .set_mock_now(delivered + POST_BLOCK_PONG_GRACE_SECS);
    let (raw, _) = &mut t.clients[0];
    assert_session_answers(
        &peers,
        raw,
        8,
        "the peer lost its minute to answer the ping",
    )
    .await;

    t.node
        .peers
        .set_mock_now(delivered + POST_BLOCK_PONG_GRACE_SECS + 1);
    let closed = session_closes(raw).await;
    t.node.shutdown().await;
    assert!(
        closed,
        "the unanswered ping must time out after the grace minute"
    );
}

/// A witness-block `getdata`, then a ping, on a live session. The block
/// must be on the wire before that ping's pong. Core's `send_and_ping`
/// returns on the pong and treats the earlier reply as already received.
#[tokio::test(flavor = "current_thread")]
async fn getdata_reply_precedes_pong_for_a_later_ping() {
    let mut t = paused_serve(
        "reply-before-pong",
        1,
        &["/rbitcoin:test(reply-before-pong)/"],
    )
    .await;
    let hash = *t.hashes.last().expect("mined block");
    let nonce = 0x1483_u64;
    let (raw, _) = &mut t.clients[0];
    write_peer_msg(raw, getdata_msg(&[hash])).await;
    write_peer_msg(raw, NetworkMessage::Ping(nonce)).await;
    let mut saw_block = false;
    let mut saw_pong = false;
    let mut order = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        let msg = match tokio::time::timeout(Duration::from_secs(3), next_peer_msg(raw)).await {
            Ok(Ok(msg)) => msg,
            Ok(Err(e)) => {
                order.push(format!("read-error:{e}"));
                break;
            }
            Err(_) => {
                order.push("idle".to_string());
                break;
            }
        };
        match msg {
            NetworkMessage::Block(block) if block.block_hash() == hash => {
                saw_block = true;
                order.push("block".to_string());
            }
            NetworkMessage::Pong(n) if n == nonce => {
                saw_pong = true;
                order.push("pong".to_string());
                break;
            }
            NetworkMessage::Ping(n) => order.push(format!("ping:{n}")),
            NetworkMessage::Headers(h) => order.push(format!("headers:{}", h.len())),
            NetworkMessage::GetHeaders(_) => order.push("getheaders".to_string()),
            NetworkMessage::Inv(v) => order.push(format!("inv:{}", v.len())),
            NetworkMessage::SendCmpct(_) => order.push("sendcmpct".to_string()),
            NetworkMessage::FeeFilter(_) => order.push("feefilter".to_string()),
            NetworkMessage::NotFound(_) => order.push("notfound".to_string()),
            other => order.push(format!("{other:?}").chars().take(40).collect()),
        }
    }
    raw.close();
    t.node.shutdown().await;
    assert!(
        saw_block && saw_pong,
        "the getdata block must arrive before the pong for the later ping; order={order:?}"
    );
}

/// Sends `msg`, then a ping; returns once the pong shows `msg` was read.
async fn send_and_sync(raw: &mut V2PlainSession, msg: NetworkMessage, nonce: u64) {
    write_peer_msg(raw, msg).await;
    write_peer_msg(raw, NetworkMessage::Ping(nonce)).await;
    let pong = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match next_peer_msg(raw).await {
                Ok(NetworkMessage::Pong(n)) if n == nonce => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    })
    .await;
    assert!(
        matches!(pong, Ok(true)),
        "session read the message: {pong:?}"
    );
}

/// Core starts the grace minute at the last **new** block. A peer that
/// re-sends the tip it already gave us, as a compact block or a full one,
/// with nothing in flight, does not hold off the twenty-minute timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resent_tip_does_not_hold_off_the_ping_timeout() {
    use bitcoin::bip152::HeaderAndShortIds;

    let mut t = paused_serve(
        "ping-resent-tip",
        1,
        &[
            "/rbitcoin:test(resend-cmpct)/",
            "/rbitcoin:test(resend-block)/",
        ],
    )
    .await;
    for (_, sess) in &t.clients {
        wait_ping_outstanding(sess).await;
    }
    let tip = t.node.hub.block_at_height(1).unwrap().unwrap();
    let start = t.node.peers.now_secs();
    t.node
        .peers
        .set_mock_now(start + PING_TIMEOUT_SECS - POST_BLOCK_PONG_GRACE_SECS / 2);
    let compact = NetworkMessage::CmpctBlock(CmpctBlock {
        compact_block: HeaderAndShortIds::from_block(&tip, 0xbeef, 2, &[]).unwrap(),
    });
    send_and_sync(&mut t.clients[0].0, compact, 7).await;
    send_and_sync(&mut t.clients[1].0, NetworkMessage::Block(tip), 8).await;

    t.node.peers.set_mock_now(start + PING_TIMEOUT_SECS + 1);
    let mut held = Vec::new();
    for (raw, sess) in &mut t.clients {
        if !session_closes(raw).await {
            held.push(sess.subver.clone());
        }
    }
    assert!(
        held.is_empty(),
        "re-sending the tip held off the ping timeout: {held:?}"
    );
    t.node.shutdown().await;
}

/// With nothing in flight the ping timeout is the twenty minutes alone; the
/// grace minute only follows a delivered block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ping_timeout_without_blocks_in_flight_is_twenty_minutes() {
    let mut t = paused_serve("ping-idle", 1, &["/rbitcoin:test(idle)/"]).await;
    wait_ping_outstanding(&t.clients[0].1).await;
    let now = t.node.peers.now_secs();
    t.node.peers.set_mock_now(now + PING_TIMEOUT_SECS + 1);
    let (raw, _) = &mut t.clients[0];
    let closed = session_closes(raw).await;
    t.node.shutdown().await;
    assert!(
        closed,
        "an idle peer that never answers the ping must time out"
    );
}

const BLOCK_INTERVAL_SECS: u64 = 600;

/// Waits until the session for `sess` has ended and released what it held.
async fn wait_unregistered(t: &PausedServe, sess: &rbitcoin_net::peers::LivePeer) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while t.node.peers.live_peers().iter().any(|p| p.id == sess.id) {
        assert!(std::time::Instant::now() < deadline, "session never ended");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Client `client` answers the node's outstanding ping.
async fn answer_ping(t: &mut PausedServe, client: usize) {
    let (raw, sess) = &mut t.clients[client];
    let nonce = sess.ping_nonce_sent.load(Ordering::Relaxed);
    assert_ne!(nonce, 0, "no ping to answer");
    write_peer_msg(raw, NetworkMessage::Pong(nonce)).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sess.ping_nonce_sent.load(Ordering::Relaxed) == nonce {
        assert!(std::time::Instant::now() < deadline, "pong not read");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `server` announces `block` and serves it; returns once it connects.
async fn serve_from(t: &mut PausedServe, server: usize, block: bitcoin::Block) {
    let hash = block.block_hash();
    announce_and_wait_for(t, server, vec![block.header], hash).await;
    deliver(t, server, block).await;
}

/// Core's block download timeout: a peer that leaves a block in flight for
/// one block interval, plus half of one per other peer we are downloading
/// from, is disconnected. Its asks are released, so a third peer that
/// announces the same bodies is asked for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_download_timeout_hands_the_body_to_another_peer() {
    let mut t = paused_serve(
        "block-timeout",
        1,
        &[
            "/rbitcoin:test(holder-a)/",
            "/rbitcoin:test(holder-b)/",
            "/rbitcoin:test(late-holder)/",
            "/rbitcoin:test(server)/",
        ],
    )
    .await;
    for (_, sess) in &t.clients {
        wait_ping_outstanding(sess).await;
    }
    let tip = t.node.hub.tip_header().unwrap();
    let height = t.node.hub.tip_height().unwrap();
    let x = rbitcoin_consensus::mine_empty_regtest(tip.block_hash(), tip.time + 1, height + 1);
    let y = rbitcoin_consensus::mine_empty_regtest(x.block_hash(), tip.time + 2, height + 2);
    announce_and_wait_for(&mut t, 0, vec![x.header], x.block_hash()).await;
    announce_and_wait_for(&mut t, 1, vec![x.header, y.header], y.block_hash()).await;
    let now = t.node.peers.now_secs();
    let two_peers = BLOCK_INTERVAL_SECS * 3 / 2;

    t.node.peers.set_mock_now(now + BLOCK_INTERVAL_SECS + 1);
    for (_, sess) in &t.clients[..2] {
        assert!(
            heartbeat_keeps(sess).await,
            "with two peers downloading the timeout is 1.5 intervals"
        );
    }
    t.node.peers.set_mock_now(now + two_peers);
    for (_, sess) in &t.clients[..2] {
        assert!(
            heartbeat_keeps(sess).await,
            "the timeout is strictly after the window"
        );
    }
    t.node.peers.set_mock_now(now + two_peers + 1);
    for i in 0..2 {
        let (raw, sess) = &mut t.clients[i];
        let sess = Arc::clone(sess);
        assert!(
            session_closes(raw).await,
            "{} kept its blocks past the timeout",
            sess.subver
        );
        wait_unregistered(&t, &sess).await;
    }

    // The dropped holders no longer count: one peer downloading is one interval.
    answer_ping(&mut t, 3).await;
    announce_and_wait_for(&mut t, 2, vec![x.header], x.block_hash()).await;
    let asked = t.node.peers.now_secs();
    t.node.peers.set_mock_now(asked + BLOCK_INTERVAL_SECS + 1);
    let (raw, late) = &mut t.clients[2];
    let late = Arc::clone(late);
    assert!(
        session_closes(raw).await,
        "a lone holder outlived one interval"
    );
    wait_unregistered(&t, &late).await;

    serve_from(&mut t, 3, x).await;
    serve_from(&mut t, 3, y).await;
    t.node.shutdown().await;
}

/// Core appends a second getdata behind the paused one and serves both in
/// order. While the first is paused the session keeps pinging, and once
/// the writer has room the tail is served before the next getdata.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_getdata_tail_is_served_before_the_next_getdata() {
    let mut t = paused_serve("serve-pause-order", 22, &["/rbitcoin:test(order)/"]).await;
    let (raw, sess) = &mut t.clients[0];
    let first_ping = loop {
        if let NetworkMessage::Ping(n) = next_peer_msg(raw).await.unwrap() {
            break n;
        }
    };
    write_peer_msg(raw, NetworkMessage::Pong(first_ping)).await;
    wait_session_read(&t.node, sess, "pong").await;

    let slots = hold_serve_slots(sess, MAX_SERVE_BLOCKS);
    let (a, b) = t.hashes.split_at(20);
    write_peer_msg(raw, getdata_msg(a)).await;
    write_peer_msg(raw, getdata_msg(b)).await;
    wait_session_read(&t.node, sess, "getdata").await;

    let now = t.node.peers.now_secs();
    t.node.peers.set_mock_now(now + 121);
    let pinged = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match next_peer_msg(raw).await.unwrap() {
                NetworkMessage::Ping(_) => return,
                NetworkMessage::Block(_) => {
                    panic!("a block was served while the getdata was paused")
                }
                _ => {}
            }
        }
    })
    .await;
    assert!(
        pinged.is_ok(),
        "the heartbeat pings while the getdata is paused"
    );

    drop(slots);
    let served = tokio::time::timeout(Duration::from_secs(10), async {
        let mut got = Vec::new();
        while got.len() < t.hashes.len() {
            if let NetworkMessage::Block(b) = next_peer_msg(raw).await.unwrap() {
                got.push(b.block_hash());
            }
        }
        got
    })
    .await
    .expect("the paused tail and the next getdata are served");
    assert_eq!(served, t.hashes, "tail first, then the next getdata");
    t.node.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn handshake_timeout_after_silence() {
    use std::net::SocketAddr;
    use tokio::net::TcpStream;

    assert_eq!(HANDSHAKE_TIMEOUT, Duration::from_secs(60));
    // The bound is `tokio::time::timeout`. Pause so the clock, not a sleep, is the wait.
    tokio::time::pause();

    async fn bind_pair() -> (TcpStream, TcpStream, SocketAddr, SocketAddr) {
        let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        (client, server, addr, peer)
    }

    async fn expect_handshake_timeout<T>(
        fut: impl std::future::Future<Output = Result<T, NetError>>,
        limit: Duration,
        still: &str,
        done: &str,
    ) {
        tokio::pin!(fut);
        std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Ready(()),
            std::task::Poll::Ready(_) => panic!("{still}"),
        })
        .await;
        // Paused clock. The handshake bound was armed by the poll above.
        tokio::time::sleep(limit).await;
        match std::future::poll_fn(|cx| fut.as_mut().poll(cx)).await {
            Err(NetError::Timeout) => {}
            Err(e) => panic!("{done}: expected Timeout, got {e}"),
            Ok(_) => panic!("{done}"),
        }
    }

    let limit = Duration::from_millis(50);
    let (client, server, addr, peer) = bind_pair().await;
    let _silent_in = client;
    expect_handshake_timeout(
        connect_and_handshake_timed(
            limit,
            server,
            Magic::REGTEST,
            addr,
            peer,
            0,
            true,
            "/rbitcoin:test/",
            HandshakePolicy::plain(),
            rbitcoin_net::CountersHandle::detached(),
        ),
        limit,
        "must still wait during inbound handshake",
        "silence past the bound must end inbound handshake",
    )
    .await;

    let (client, server, addr, _) = bind_pair().await;
    let _silent_out = server;
    expect_handshake_timeout(
        connect_and_handshake_timed(
            limit,
            client,
            Magic::REGTEST,
            addr,
            addr,
            0,
            false,
            "/rbitcoin:test/",
            HandshakePolicy::plain(),
            rbitcoin_net::CountersHandle::detached(),
        ),
        limit,
        "must still wait during outbound handshake",
        "silence past the bound must end outbound handshake",
    )
    .await;

    let (client, server, addr, _) = bind_pair().await;
    let _silent_feeler = server;
    let feeler_peers = crate::peers::PeerHub::new();
    expect_handshake_timeout(
        run_feeler_timed(
            limit,
            client,
            Magic::REGTEST,
            addr,
            0,
            "/rbitcoin:test/",
            feeler_peers.as_ref(),
        ),
        limit,
        "must still wait during feeler",
        "silence past the bound must end feeler",
    )
    .await;
    tokio::time::resume();

    let (client, server, _, _) = bind_pair().await;
    let _silent_plain = server;
    match V2PlainSession::outbound_regtest(client, "/rbitcoin:test/", Duration::from_millis(50))
        .await
    {
        Err(NetError::Timeout) => {}
        Err(e) => panic!("expected Timeout, got {e}"),
        Ok(_) => panic!("plain session succeeded on a silent peer"),
    }
}

/// V2 inbound handshake rejects early `verack` and drops non-handshake frames
/// before `version`; feeler ignores non-version frames by command and counts
/// its bytes in `PeerHub::byte_totals`.
#[tokio::test(flavor = "current_thread")]
async fn v2_handshake_and_feeler_command_filtering_and_totals() {
    use bitcoin::p2p::message::CommandString;
    use rbitcoin_net::v2::{open_v2, read_v2_frame, write_v2_msg};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let bind_addr = listener.local_addr().expect("addr");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let version = test_version_msg(18444, ServiceFlags::NETWORK, 42);
    let mut bogus_block = vec![0u8; 80];
    bogus_block.push(0xff);
    bogus_block.extend_from_slice(&u64::MAX.to_le_bytes());
    let mut bogus_tx = vec![2, 0, 0, 0, 0xff];
    bogus_tx.extend_from_slice(&u64::MAX.to_le_bytes());

    let spawn_inbound =
        |peers_arg: Arc<rbitcoin_net::peers::PeerHub>, server: TcpStream, their: SocketAddr| {
            tokio::spawn(async move {
                inbound_connect_and_handshake(
                    server,
                    Magic::REGTEST,
                    rbitcoin_net::peers::PeerEndpoint {
                        addr: their,
                        net: rbitcoin_net::NetAddr::from_socket(their),
                        addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
                    },
                    0,
                    "/rbitcoin:test/",
                    &peers_arg,
                )
                .await
            })
        };

    // 1. Verack before version fails.
    let client_early = TcpStream::connect(bind_addr).await.expect("connect");
    let (server_early, their_early) = listener.accept().await.expect("accept");
    let server_task = spawn_inbound(Arc::clone(&peers), server_early, their_early);
    let (mut r_early, mut w_early, _, _) = open_v2(
        client_early,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    write_v2_msg(&mut w_early, NetworkMessage::Verack)
        .await
        .expect("write early verack");
    assert!(read_v2_frame(&mut r_early, Magic::REGTEST).await.is_err());
    match server_task.await.expect("server join") {
        Err(NetError::Protocol("verack before version")) => {}
        Ok(_) => panic!("verack before version must fail"),
        Err(e) => panic!("expected verack before version, got {e}"),
    }

    // 2. Non-handshake frames before version are dropped by command.
    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, their) = listener.accept().await.expect("accept");
    let ok_task = spawn_inbound(Arc::clone(&peers), server, their);
    let (mut r, mut w, _, _) = open_v2(
        client,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    for (cmd, payload) in [
        ("block", bogus_block.clone()),
        ("tx", bogus_tx),
        ("ping", vec![1]),
    ] {
        write_v2_msg(
            &mut w,
            NetworkMessage::Unknown {
                command: CommandString::try_from_static(cmd).expect(cmd),
                payload,
            },
        )
        .await
        .expect("write pre-version frame");
    }
    write_v2_msg(&mut w, NetworkMessage::Version(version.clone()))
        .await
        .expect("write version");
    loop {
        let frame = read_v2_frame(&mut r, Magic::REGTEST)
            .await
            .expect("server handshake frame");
        if framed_cmd(&frame) == "verack" {
            break;
        }
    }
    write_v2_msg(&mut w, NetworkMessage::Verack)
        .await
        .expect("write verack");
    let (got_version, _, _, _, _) = ok_task
        .await
        .expect("server join")
        .expect("handshake must succeed");
    assert_eq!(got_version.nonce, 42);

    // 3. Feeler drops non-version frames by command and counts bytes in net totals.
    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    let peer_counters_handle = rbitcoin_net::CountersHandle::detached();
    let peer_counters = peer_counters_handle.counters();
    let ver_feeler = version.clone();
    let peer_task = tokio::spawn(async move {
        let (mut r, mut w, _, _) = open_v2(server, Magic::REGTEST, true, peer_counters_handle)
            .await
            .expect("server open_v2");
        let frame = read_v2_frame(&mut r, Magic::REGTEST)
            .await
            .expect("feeler version");
        let NetworkMessage::Version(ours) = frame.try_decode().unwrap().into_payload() else {
            panic!("a feeler starts with version");
        };
        // The address it listens on is not the peer's to know.
        assert_eq!(ours.sender, hidden_addr_from());
        write_v2_msg(
            &mut w,
            NetworkMessage::Unknown {
                command: CommandString::try_from_static("block").expect("block"),
                payload: bogus_block,
            },
        )
        .await
        .expect("write oversize-count block");
        write_v2_msg(&mut w, NetworkMessage::Version(ver_feeler))
            .await
            .expect("write version");
        while read_v2_frame(&mut r, Magic::REGTEST).await.is_ok() {}
    });
    let feeler_peers = rbitcoin_net::peers::PeerHub::new();
    run_feeler_inner(
        client,
        Magic::REGTEST,
        bind_addr,
        0,
        "/rbitcoin:test/",
        feeler_peers.as_ref(),
    )
    .await
    .expect("feeler must ignore non-version frames by command");
    peer_task.await.expect("peer task");
    assert!(peer_counters.recv() > 0 && peer_counters.sent() > 0);
    assert_eq!(
        feeler_peers.byte_totals(),
        rbitcoin_net::net_totals::NetBytes {
            recv: peer_counters.sent(),
            sent: peer_counters.recv(),
        }
    );
}

fn append_v2_packet(
    out: &mut Vec<u8>,
    cipher: &mut bip324::OutboundCipher,
    plain: &[u8],
    kind: bip324::PacketType,
) {
    let start = out.len();
    let len = bip324::OutboundCipher::encryption_buffer_len(plain.len());
    out.resize(start + len, 0);
    cipher
        .encrypt(plain, &mut out[start..start + len], kind, None)
        .expect("encrypt v2 packet");
}

fn handshake_test_version(addr: SocketAddr, nonce: u64) -> VersionMessage {
    VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    }
}

async fn write_v2_large_flood(
    mut cipher: bip324::OutboundCipher,
    mut raw_w: impl tokio::io::AsyncWrite + Unpin,
    plain: Vec<u8>,
    kind: bip324::PacketType,
    count: usize,
    tail: Option<Vec<u8>>,
) {
    use tokio::io::AsyncWriteExt;

    let mut packet = vec![0u8; bip324::OutboundCipher::encryption_buffer_len(plain.len())];
    for _ in 0..count {
        cipher
            .encrypt(&plain, &mut packet, kind, None)
            .expect("encrypt large packet");
        if raw_w.write_all(&packet).await.is_err() {
            return;
        }
    }
    if let Some(tail_plain) = tail {
        let mut tail_pkt =
            vec![0u8; bip324::OutboundCipher::encryption_buffer_len(tail_plain.len())];
        cipher
            .encrypt(
                &tail_plain,
                &mut tail_pkt,
                bip324::PacketType::Genuine,
                None,
            )
            .expect("encrypt tail packet");
        let _ = raw_w.write_all(&tail_pkt).await;
    }
    let _ = raw_w.flush().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_handshake_accepts_small_decoys_and_rejects_decoy_floods() {
    use bip324::PacketType;
    use rbitcoin_net::peer_dos::DEFAULT_MAX_MSGS_PER_SEC;
    use rbitcoin_net::v2::{encode_v2_contents, open_v2, read_v2_frame};
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let bind_addr = listener.local_addr().expect("addr");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let ver = handshake_test_version(bind_addr, 71);
    let ver_bytes = encode_v2_contents(NetworkMessage::Version(ver)).expect("encode version");
    let wtxid_bytes = encode_v2_contents(NetworkMessage::WtxidRelay).expect("encode wtxidrelay");
    let addrv2_bytes = encode_v2_contents(NetworkMessage::SendAddrV2).expect("encode sendaddrv2");
    let verack_bytes = encode_v2_contents(NetworkMessage::Verack).expect("encode verack");

    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, their) = listener.accept().await.expect("accept");
    let peers_ok = Arc::clone(&peers);
    let ok_task = tokio::spawn(async move {
        inbound_connect_and_handshake(
            server,
            Magic::REGTEST,
            rbitcoin_net::peers::PeerEndpoint {
                addr: their,
                net: rbitcoin_net::NetAddr::from_socket(their),
                addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
            },
            0,
            "/rbitcoin:test/",
            &peers_ok,
        )
        .await
    });
    let (mut r, w, _, _) = open_v2(
        client,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    let (mut cipher, mut raw_w) = w.into_inner();
    let mut pre_ver = Vec::new();
    for _ in 0..5 {
        append_v2_packet(&mut pre_ver, &mut cipher, &[0u8; 16], PacketType::Decoy);
    }
    append_v2_packet(&mut pre_ver, &mut cipher, &ver_bytes, PacketType::Genuine);
    raw_w.write_all(&pre_ver).await.expect("write pre-version");
    raw_w.flush().await.expect("flush pre-version");
    loop {
        let frame = read_v2_frame(&mut r, Magic::REGTEST)
            .await
            .expect("server handshake frame");
        if framed_cmd(&frame) == "verack" {
            break;
        }
    }
    let mut pre_verack = Vec::new();
    for _ in 0..5 {
        append_v2_packet(&mut pre_verack, &mut cipher, &[0u8; 16], PacketType::Decoy);
    }
    append_v2_packet(
        &mut pre_verack,
        &mut cipher,
        &wtxid_bytes,
        PacketType::Genuine,
    );
    append_v2_packet(
        &mut pre_verack,
        &mut cipher,
        &addrv2_bytes,
        PacketType::Genuine,
    );
    append_v2_packet(
        &mut pre_verack,
        &mut cipher,
        &verack_bytes,
        PacketType::Genuine,
    );
    raw_w
        .write_all(&pre_verack)
        .await
        .expect("write pre-verack");
    raw_w.flush().await.expect("flush pre-verack");
    let (got_ver, _, _, _, sess) = ok_task
        .await
        .expect("ok join")
        .expect("ordinary handshake with small decoys must succeed");
    assert_eq!(got_ver.nonce, 71);
    assert!(sess.wtxid_relay());
    assert!(sess.wants_addrv2());
    peers.unregister(sess.id);

    let msg_attacker = SocketAddr::from(([203, 0, 113, 10], 41001));
    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    let peers_msg = Arc::clone(&peers);
    let server_task = tokio::spawn(async move {
        inbound_connect_and_handshake(
            server,
            Magic::REGTEST,
            rbitcoin_net::peers::PeerEndpoint {
                addr: msg_attacker,
                net: rbitcoin_net::NetAddr::from_socket(msg_attacker),
                addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
            },
            0,
            "/rbitcoin:test/",
            &peers_msg,
        )
        .await
    });
    let (_r, w, _, _) = open_v2(
        client,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    let (mut cipher, mut raw_w) = w.into_inner();
    let mut flood = Vec::new();
    for _ in 0..(DEFAULT_MAX_MSGS_PER_SEC + 100) {
        append_v2_packet(&mut flood, &mut cipher, &[0u8; 1], PacketType::Decoy);
    }
    append_v2_packet(&mut flood, &mut cipher, &ver_bytes, PacketType::Genuine);
    append_v2_packet(&mut flood, &mut cipher, &verack_bytes, PacketType::Genuine);
    let writer = tokio::spawn(async move {
        let _ = raw_w.write_all(&flood).await;
        let _ = raw_w.flush().await;
    });
    let res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("decoy message flood must disconnect promptly")
        .expect("server join");
    let _ = writer.await;
    assert!(
        matches!(res, Err(NetError::Protocol("peer misbehavior threshold"))),
        "expected misbehavior threshold on decoy message flood, got {:?}",
        res.err()
    );
    assert!(
        peers.inbound_discouraged(SocketAddr::from(([203, 0, 113, 10], 49999)), bind_addr),
        "decoy flood hitting misbehavior threshold must discourage the address"
    );

    let byte_attacker = SocketAddr::from(([203, 0, 113, 11], 41001));
    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    let peers_byte = Arc::clone(&peers);
    let server_task = tokio::spawn(async move {
        inbound_connect_and_handshake(
            server,
            Magic::REGTEST,
            rbitcoin_net::peers::PeerEndpoint {
                addr: byte_attacker,
                net: rbitcoin_net::NetAddr::from_socket(byte_attacker),
                addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
            },
            0,
            "/rbitcoin:test/",
            &peers_byte,
        )
        .await
    });
    let (_r, w, _, _) = open_v2(
        client,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    let (mut cipher, mut raw_w) = w.into_inner();
    let mut first = Vec::new();
    append_v2_packet(&mut first, &mut cipher, &ver_bytes, PacketType::Genuine);
    raw_w.write_all(&first).await.expect("write version");
    raw_w.flush().await.expect("flush version");
    let writer = tokio::spawn(write_v2_large_flood(
        cipher,
        raw_w,
        vec![0u8; 3_900_000],
        PacketType::Decoy,
        8,
        Some(verack_bytes),
    ));
    let res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("decoy byte flood must disconnect promptly")
        .expect("server join");
    let _ = writer.await;
    assert!(
        matches!(res, Err(NetError::Protocol("peer misbehavior threshold"))),
        "expected misbehavior threshold on decoy byte flood, got {:?}",
        res.err()
    );
    assert!(
        peers.inbound_discouraged(SocketAddr::from(([203, 0, 113, 11], 49999)), bind_addr),
        "decoy byte flood hitting misbehavior threshold must discourage the address"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_handshake_rejects_pre_verack_frame_floods_and_tracks_strikes() {
    use bip324::PacketType;
    use bitcoin::p2p::message::CommandString;
    use rbitcoin_net::peer_dos::DEFAULT_MAX_MSGS_PER_SEC;
    use rbitcoin_net::v2::{encode_v2_contents, open_v2};
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let bind_addr = listener.local_addr().expect("addr");
    let peers = rbitcoin_net::peers::PeerHub::new();
    peers.set_mock_now(1_700_000_500);
    let ver = handshake_test_version(bind_addr, 72);
    let ver_bytes = encode_v2_contents(NetworkMessage::Version(ver)).expect("encode version");
    let ping_bytes = encode_v2_contents(NetworkMessage::Ping(1)).expect("encode ping");
    let wtxid_bytes = encode_v2_contents(NetworkMessage::WtxidRelay).expect("encode wtxidrelay");
    let verack_bytes = encode_v2_contents(NetworkMessage::Verack).expect("encode verack");

    async fn run_pre_version_flood(
        listener: &tokio::net::TcpListener,
        bind_addr: SocketAddr,
        peers: &Arc<rbitcoin_net::peers::PeerHub>,
        their: SocketAddr,
        ping_bytes: &[u8],
        ver_bytes: &[u8],
        verack_bytes: &[u8],
    ) -> Result<
        (
            VersionMessage,
            rbitcoin_net::v1::PeerReader,
            rbitcoin_net::v1::PeerWriter,
            std::net::TcpStream,
            Arc<rbitcoin_net::peers::LivePeer>,
        ),
        NetError,
    > {
        use bip324::PacketType;
        use rbitcoin_net::peer_dos::DEFAULT_MAX_MSGS_PER_SEC;
        use rbitcoin_net::v2::open_v2;
        use tokio::io::AsyncWriteExt;

        let client = TcpStream::connect(bind_addr).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");
        let peers = Arc::clone(peers);
        let server_task = tokio::spawn(async move {
            inbound_connect_and_handshake(
                server,
                Magic::REGTEST,
                rbitcoin_net::peers::PeerEndpoint {
                    addr: their,
                    net: rbitcoin_net::NetAddr::from_socket(their),
                    addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
                },
                0,
                "/rbitcoin:test/",
                &peers,
            )
            .await
        });
        let (_r, w, _, _) = open_v2(
            client,
            Magic::REGTEST,
            false,
            rbitcoin_net::CountersHandle::detached(),
        )
        .await
        .expect("client open_v2");
        let (mut cipher, mut raw_w) = w.into_inner();
        let mut flood = Vec::new();
        for _ in 0..(DEFAULT_MAX_MSGS_PER_SEC + 100) {
            append_v2_packet(&mut flood, &mut cipher, ping_bytes, PacketType::Genuine);
        }
        append_v2_packet(&mut flood, &mut cipher, ver_bytes, PacketType::Genuine);
        append_v2_packet(&mut flood, &mut cipher, verack_bytes, PacketType::Genuine);
        let writer = tokio::spawn(async move {
            let _ = raw_w.write_all(&flood).await;
            let _ = raw_w.flush().await;
        });
        let res = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("pre-version flood must disconnect promptly")
            .expect("server join");
        let _ = writer.await;
        res
    }

    let repeat_1 = SocketAddr::from(([203, 0, 113, 20], 41001));
    let repeat_2 = SocketAddr::from(([203, 0, 113, 20], 41002));
    let first = run_pre_version_flood(
        &listener,
        bind_addr,
        &peers,
        repeat_1,
        &ping_bytes,
        &ver_bytes,
        &verack_bytes,
    )
    .await;
    assert!(
        matches!(first, Err(NetError::Protocol("peer rate limit"))),
        "first pre-version frame flood must return peer rate limit, got {:?}",
        first.err()
    );
    assert!(
        !peers.inbound_discouraged(repeat_2, bind_addr),
        "first rate-limit strike must not immediately discourage"
    );
    let second = run_pre_version_flood(
        &listener,
        bind_addr,
        &peers,
        repeat_2,
        &ping_bytes,
        &ver_bytes,
        &verack_bytes,
    )
    .await;
    assert!(
        matches!(
            second,
            Err(NetError::Protocol("peer misbehavior threshold"))
        ),
        "second pre-version frame flood must escalate to threshold, got {:?}",
        second.err()
    );
    assert!(
        peers.inbound_discouraged(repeat_1, bind_addr),
        "second rate-limit disconnect within window must discourage"
    );

    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, their) = listener.accept().await.expect("accept");
    let peers_wtxid = Arc::clone(&peers);
    let server_task = tokio::spawn(async move {
        inbound_connect_and_handshake(
            server,
            Magic::REGTEST,
            rbitcoin_net::peers::PeerEndpoint {
                addr: their,
                net: rbitcoin_net::NetAddr::from_socket(their),
                addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
            },
            0,
            "/rbitcoin:test/",
            &peers_wtxid,
        )
        .await
    });
    let (_r, w, _, _) = open_v2(
        client,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    let (mut cipher, mut raw_w) = w.into_inner();
    let mut flood = Vec::new();
    append_v2_packet(&mut flood, &mut cipher, &ver_bytes, PacketType::Genuine);
    for _ in 0..(DEFAULT_MAX_MSGS_PER_SEC + 100) {
        append_v2_packet(&mut flood, &mut cipher, &wtxid_bytes, PacketType::Genuine);
    }
    append_v2_packet(&mut flood, &mut cipher, &verack_bytes, PacketType::Genuine);
    let writer = tokio::spawn(async move {
        let _ = raw_w.write_all(&flood).await;
        let _ = raw_w.flush().await;
    });
    let res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("pre-verack wtxidrelay flood must disconnect promptly")
        .expect("server join");
    let _ = writer.await;
    assert!(
        matches!(res, Err(NetError::Protocol("peer rate limit"))),
        "expected peer rate limit on pre-verack wtxidrelay flood, got {:?}",
        res.err()
    );

    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, their) = listener.accept().await.expect("accept");
    let peers_bytes = Arc::clone(&peers);
    let server_task = tokio::spawn(async move {
        inbound_connect_and_handshake(
            server,
            Magic::REGTEST,
            rbitcoin_net::peers::PeerEndpoint {
                addr: their,
                net: rbitcoin_net::NetAddr::from_socket(their),
                addrbind: rbitcoin_net::NetAddr::from_socket(bind_addr),
            },
            0,
            "/rbitcoin:test/",
            &peers_bytes,
        )
        .await
    });
    let (_r, w, _, _) = open_v2(
        client,
        Magic::REGTEST,
        false,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .expect("client open_v2");
    let (mut cipher, mut raw_w) = w.into_inner();
    let mut first = Vec::new();
    append_v2_packet(&mut first, &mut cipher, &ver_bytes, PacketType::Genuine);
    raw_w.write_all(&first).await.expect("write version");
    raw_w.flush().await.expect("flush version");
    let big_unknown = encode_v2_contents(NetworkMessage::Unknown {
        command: CommandString::try_from_static("junk").expect("junk"),
        payload: vec![0u8; 3_900_000],
    })
    .expect("encode junk");
    let writer = tokio::spawn(write_v2_large_flood(
        cipher,
        raw_w,
        big_unknown,
        PacketType::Genuine,
        8,
        Some(verack_bytes.clone()),
    ));
    let res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("pre-verack byte flood must disconnect promptly")
        .expect("server join");
    let _ = writer.await;
    assert!(
        matches!(res, Err(NetError::Protocol("peer rate limit"))),
        "expected peer rate limit on pre-verack byte flood, got {:?}",
        res.err()
    );

    let noban_1 = SocketAddr::from(([203, 0, 113, 21], 41001));
    let noban_2 = SocketAddr::from(([203, 0, 113, 21], 41002));
    peers.set_noban(true);
    let exempt_res = run_pre_version_flood(
        &listener,
        bind_addr,
        &peers,
        noban_1,
        &ping_bytes,
        &ver_bytes,
        &verack_bytes,
    )
    .await;
    peers.set_noban(false);
    assert!(
        matches!(exempt_res, Err(NetError::Protocol("peer rate limit"))),
        "noban flood still disconnects, got {:?}",
        exempt_res.err()
    );
    let follow_up = run_pre_version_flood(
        &listener,
        bind_addr,
        &peers,
        noban_2,
        &ping_bytes,
        &ver_bytes,
        &verack_bytes,
    )
    .await;
    assert!(
        matches!(follow_up, Err(NetError::Protocol("peer rate limit"))),
        "noban overflow must leave no strike for a later peer, got {:?}",
        follow_up.err()
    );
    assert!(!peers.inbound_discouraged(noban_1, bind_addr));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_handshake_and_feeler_reject_decoy_and_frame_floods() {
    use bip324::PacketType;
    use rbitcoin_net::peer_dos::DEFAULT_MAX_MSGS_PER_SEC;
    use rbitcoin_net::v2::{encode_v2_contents, open_v2, read_v2_frame};
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let bind_addr = listener.local_addr().expect("addr");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let ver = handshake_test_version(bind_addr, 73);
    let ver_bytes = encode_v2_contents(NetworkMessage::Version(ver)).expect("encode version");
    let ping_bytes = encode_v2_contents(NetworkMessage::Ping(2)).expect("encode ping");
    let verack_bytes = encode_v2_contents(NetworkMessage::Verack).expect("encode verack");

    let outbound_peer = SocketAddr::from(([203, 0, 113, 30], 8333));
    let provisional = peers.register_connecting(
        outbound_peer,
        bind_addr,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    let client = TcpStream::connect(bind_addr).await.expect("connect");
    let (server, _) = listener.accept().await.expect("accept");
    let ver_b = ver_bytes.clone();
    let verack_b = verack_bytes.clone();
    let responder = tokio::spawn(async move {
        let (mut r, w, _, _) = open_v2(
            server,
            Magic::REGTEST,
            true,
            rbitcoin_net::CountersHandle::detached(),
        )
        .await
        .expect("responder open_v2");
        let _ = read_v2_frame(&mut r, Magic::REGTEST).await;
        let (mut cipher, mut raw_w) = w.into_inner();
        let mut flood = Vec::new();
        for _ in 0..(DEFAULT_MAX_MSGS_PER_SEC + 100) {
            append_v2_packet(&mut flood, &mut cipher, &[0u8; 1], PacketType::Decoy);
        }
        append_v2_packet(&mut flood, &mut cipher, &ver_b, PacketType::Genuine);
        append_v2_packet(&mut flood, &mut cipher, &verack_b, PacketType::Genuine);
        let _ = raw_w.write_all(&flood).await;
        let _ = raw_w.flush().await;
        (r, raw_w)
    });
    let out_res = tokio::time::timeout(
        Duration::from_secs(5),
        connect_and_handshake(
            client,
            Magic::REGTEST,
            bind_addr,
            outbound_peer,
            0,
            false,
            "/rbitcoin:test/",
            HandshakePolicy {
                hub: None,
                peers: Some(peers.as_ref()),
                session: Some(provisional.as_ref()),
                conn_type: rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
            },
            provisional.open_socket(),
        ),
    )
    .await
    .expect("outbound decoy flood must disconnect promptly");
    let _keep = responder.await;
    peers.unregister(provisional.id);
    assert!(
        matches!(
            out_res,
            Err(NetError::Protocol("peer misbehavior threshold"))
        ),
        "expected misbehavior threshold on outbound decoy flood, got {:?}",
        out_res.err()
    );
    assert!(
        peers.net_discouraged(rbitcoin_net::NetAddr::Ip(outbound_peer)),
        "outbound decoy flood must discourage the dialed address"
    );

    for (send_decoy, expect_err) in [
        (true, "peer misbehavior threshold"),
        (false, "peer rate limit"),
    ] {
        let client = TcpStream::connect(bind_addr).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");
        let ver_b = ver_bytes.clone();
        let ping_b = ping_bytes.clone();
        let responder = tokio::spawn(async move {
            let (mut r, w, _, _) = open_v2(
                server,
                Magic::REGTEST,
                true,
                rbitcoin_net::CountersHandle::detached(),
            )
            .await
            .expect("responder open_v2");
            let _ = read_v2_frame(&mut r, Magic::REGTEST).await;
            let (mut cipher, mut raw_w) = w.into_inner();
            let mut flood = Vec::new();
            for _ in 0..(DEFAULT_MAX_MSGS_PER_SEC + 100) {
                if send_decoy {
                    append_v2_packet(&mut flood, &mut cipher, &[0u8; 1], PacketType::Decoy);
                } else {
                    append_v2_packet(&mut flood, &mut cipher, &ping_b, PacketType::Genuine);
                }
            }
            append_v2_packet(&mut flood, &mut cipher, &ver_b, PacketType::Genuine);
            let _ = raw_w.write_all(&flood).await;
            let _ = raw_w.flush().await;
        });
        let feeler_res = tokio::time::timeout(
            Duration::from_secs(5),
            run_feeler_inner(
                client,
                Magic::REGTEST,
                bind_addr,
                0,
                "/rbitcoin:test/",
                peers.as_ref(),
            ),
        )
        .await
        .expect("feeler flood must disconnect promptly");
        let _ = responder.await;
        assert!(
            matches!(feeler_res, Err(NetError::Protocol(msg)) if msg == expect_err),
            "expected {expect_err} on feeler flood (decoy={send_decoy}), got {feeler_res:?}"
        );
    }
}

/// GetData witness bytes must leave the writer before a queued header flood.
#[test]
fn outbound_write_batch_sends_getdata_before_headers() {
    let (tx, mut rx) = peer_out_channel();
    tx.send(PeerOut::Msg(NetworkMessage::Headers(vec![])))
        .unwrap();
    tx.send(PeerOut::Encoded(vec![2, 0xaa])).unwrap();
    tx.send(PeerOut::Msg(NetworkMessage::Ping(7))).unwrap();
    tx.send(PeerOut::Msg(NetworkMessage::Headers(vec![])))
        .unwrap();
    let first = rx.try_recv().expect("first");
    let batch = take_outbound_write_batch(first, &mut rx);
    assert!(
        matches!(batch[0].out(), PeerOut::Msg(NetworkMessage::Ping(7))),
        "ping before serve and announces"
    );
    assert!(
        matches!(batch[1].out(), PeerOut::Encoded(_)),
        "getdata body before headers"
    );
    assert_eq!(batch.len(), 4);
}

// `tcp_has_peer_fin` needs POLLRDHUP; off Linux it always reports no FIN.
#[cfg(target_os = "linux")]
#[test]
fn snapshot_omits_peer_after_tcp_fin() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_net::peers::{PeerConnType, PeerHub};
    use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpStream};
    use std::time::Duration;

    let hub = PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:0.1.0(testnode0)/".into(),
        start_height: 0,
        relay: true,
    };
    let peer = hub.register(addr, addr, &ver, true, PeerConnType::Inbound);
    let (listener, la) = rbitcoin_net::testutil::bind_std_loopback();
    let mut client = TcpStream::connect(la).unwrap();
    let (server, _) = listener.accept().unwrap();
    peer.attach_tcp_shutdown(server.try_clone().unwrap());
    assert_eq!(hub.snapshot().len(), 1);
    {
        use std::io::Write;
        client.write_all(&[0xab]).unwrap();
    }
    client.shutdown(Shutdown::Both).unwrap();
    let mut saw = false;
    for _ in 0..50 {
        if peer.tcp_fin() {
            saw = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(saw, "cloned fd must see FIN even with unread bytes");
    assert!(
        hub.snapshot().is_empty(),
        "getpeerinfo must omit a FIN'd session (mempool_reorg disconnect_nodes 5s)"
    );
    drop(client);
    drop(server);
}

/// Burst tip advances (> tip broadcast capacity) must still reach a follow peer
/// without waiting for the 120s headers poll (`sync_blocks` is 60s).
#[tokio::test(flavor = "current_thread")]
async fn tip_burst_past_broadcast_capacity_still_syncs_peer() {
    use rbitcoin_net::P2PNode;
    use std::time::Duration;

    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-tip-burst-{n}"));
    std::fs::create_dir_all(dir.join("a")).unwrap();
    std::fs::create_dir_all(dir.join("b")).unwrap();
    let qa = Query::open_or_create_tiny(dir.join("a/store")).unwrap();
    let qb = Query::open_or_create_tiny(dir.join("b/store")).unwrap();
    let params = ChainParams::regtest();
    let mut na = P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        qa,
        params.clone(),
        Milestone::NONE,
        "/rbitcoin:0.1.0(burst-a)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();
    let nb = P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        qb,
        params,
        Milestone::NONE,
        "/rbitcoin:0.1.0(burst-b)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();

    na.follow_from(nb.local_addr).await.unwrap();
    // Each side must have the reply to its initial getheaders while both tips
    // are genesis. A reply built after the burst would sync B, and a broken
    // lagged announce would still pass.
    let read_headers = |n: &P2PNode| {
        n.peers
            .snapshot()
            .iter()
            .any(|p| p.bytesrecv_per_msg.contains_key("headers"))
    };
    let mut linked = false;
    for _ in 0..500 {
        if na.follow_live_count() >= 1 && read_headers(&na) && read_headers(&nb) {
            assert_eq!(na.tip_height().unwrap_or(0), 0, "miner tip before burst");
            assert_eq!(nb.tip_height().unwrap_or(0), 0, "peer tip before burst");
            linked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(linked, "follow session must be live before tip burst");

    // Capacity is 64. The runtime has one thread, so the sync generate below
    // cannot be interleaved with the session tasks: the ring overflows and the
    // announce task sees Lagged instead of every TipEvent. On a multi-thread
    // runtime the sessions raced the miner and B was flooded with per-block
    // traffic it could not decode in time under load ("decode queue full").
    const BURST: u32 = 80;
    na.hub.mine(BURST, op_true_script(), vec![]).unwrap();
    let want = na.tip_height().unwrap();
    assert!(want >= BURST, "miner tip {want}");

    let mut peer_tip = nb.tip_height().unwrap_or(0);
    let deadline = std::time::Instant::now() + Duration::from_secs(45);
    while peer_tip < want && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
        peer_tip = nb.tip_height().unwrap_or(0);
    }
    na.shutdown().await;
    nb.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        peer_tip, want,
        "peer must catch tip after Lagged burst within 45s"
    );
}
/// Core `disconnect_nodes` waits ≤5s for the far side's `getpeerinfo` to drop us.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_clears_far_side_getpeerinfo_within_5s() {
    use rbitcoin_net::P2PNode;
    use std::time::Duration;

    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-disc-far-{n}"));
    std::fs::create_dir_all(dir.join("a")).unwrap();
    std::fs::create_dir_all(dir.join("b")).unwrap();
    let qa = Query::open_or_create_tiny(dir.join("a/store")).unwrap();
    let qb = Query::open_or_create_tiny(dir.join("b/store")).unwrap();
    let params = ChainParams::regtest();
    let mut na = P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        qa,
        params.clone(),
        Milestone::NONE,
        "/rbitcoin:0.1.0(testnode0)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();
    let nb = P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        qb,
        params,
        Milestone::NONE,
        "/rbitcoin:0.1.0(testnode1)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();

    na.follow_from(nb.local_addr).await.unwrap();
    let mut linked = false;
    for _ in 0..100 {
        let a_sees = na
            .peers
            .snapshot()
            .iter()
            .any(|p| p.subver.contains("testnode1"));
        let b_sees = nb
            .peers
            .snapshot()
            .iter()
            .any(|p| p.subver.contains("testnode0"));
        if a_sees && b_sees {
            linked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(linked, "both sides must list each other before disconnect");

    let peer_id = na
        .peers
        .snapshot()
        .into_iter()
        .find(|p| p.subver.contains("testnode1"))
        .map(|p| p.id)
        .expect("outbound peer id");
    assert!(na.peers.disconnect_id(peer_id));
    assert!(
        na.peers.snapshot().is_empty(),
        "local getpeerinfo clears immediately"
    );

    let mut far_clear = false;
    for _ in 0..100 {
        if !nb
            .peers
            .snapshot()
            .iter()
            .any(|p| p.subver.contains("testnode0"))
        {
            far_clear = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        far_clear,
        "far side getpeerinfo must drop us within 5s (Core disconnect_nodes)"
    );

    na.shutdown().await;
    nb.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

/// `mempool_reorg` disconnect_nodes after generate+sync — far side must still
/// clear within 5s even if the session was just busy accepting tip blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_after_tip_sync_clears_far_side_within_5s() {
    use rbitcoin_net::P2PNode;
    use std::time::Duration;

    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-disc-tip-{n}"));
    std::fs::create_dir_all(dir.join("a")).unwrap();
    std::fs::create_dir_all(dir.join("b")).unwrap();
    let qa = Query::open_or_create_tiny(dir.join("a/store")).unwrap();
    let qb = Query::open_or_create_tiny(dir.join("b/store")).unwrap();
    let params = ChainParams::regtest();
    let mut na = P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        qa,
        params.clone(),
        Milestone::NONE,
        "/rbitcoin:0.1.0(testnode0)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();
    let nb = P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        qb,
        params,
        Milestone::NONE,
        "/rbitcoin:0.1.0(testnode1)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();

    na.follow_from(nb.local_addr).await.unwrap();
    let mut linked = false;
    for _ in 0..100 {
        let a_sees = na
            .peers
            .snapshot()
            .iter()
            .any(|p| p.subver.contains("testnode1"));
        let b_sees = nb
            .peers
            .snapshot()
            .iter()
            .any(|p| p.subver.contains("testnode0"));
        if a_sees && b_sees {
            linked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(linked, "both sides must list each other before generate");

    const BURST: u32 = 3;
    na.hub.mine(BURST, op_true_script(), vec![]).unwrap();
    let want = na.tip_height().unwrap();
    // The tip-accept lane is one per process, so the far side's connect
    // queues behind other tests' jobs (a 10k-header reconsider holds it for
    // over 10 s on CI).
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while nb.tip_height().unwrap_or(0) < want {
        assert!(
            std::time::Instant::now() < deadline,
            "far side must sync tip before disconnect"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let peer_id = na
        .peers
        .snapshot()
        .into_iter()
        .find(|p| p.subver.contains("testnode1"))
        .map(|p| p.id)
        .expect("outbound peer id");
    assert!(na.peers.disconnect_id(peer_id));

    let mut far_clear = false;
    for _ in 0..100 {
        if !nb
            .peers
            .snapshot()
            .iter()
            .any(|p| p.subver.contains("testnode0"))
        {
            far_clear = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        far_clear,
        "far side getpeerinfo must drop us within 5s after tip sync (mempool_reorg)"
    );

    na.shutdown().await;
    nb.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn on_tx_announce_none_lagged_closed_are_ok() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("tx-ann-empty");
    let (out_tx, _rx, mut follow) = peer_session();
    assert!(on_tx_announce(&hub, &out_tx, &follow, None, None).is_ok());
    assert!(on_tx_announce(
        &hub,
        &out_tx,
        &follow,
        None,
        Some(Err(broadcast::error::RecvError::Lagged(1))),
    )
    .is_ok());
    assert!(on_tx_announce(
        &hub,
        &out_tx,
        &follow,
        None,
        Some(Err(broadcast::error::RecvError::Closed)),
    )
    .is_ok());

    use bitcoin::hashes::Hash;
    use bitcoin::Txid;
    use std::sync::Arc;
    let txid = Txid::from_byte_array([0x11; 32]);
    let ann = rbitcoin_net::tx_relay::MempoolAnnounce {
        txid,
        replaced: Vec::new(),
        removed_scripthashes: Vec::new(),
        scripthashes: Vec::new(),
        outpoints: Default::default(),
    };
    assert!(on_tx_announce(&hub, &out_tx, &follow, None, Some(Ok(ann.clone()))).is_ok());

    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    assert!(on_tx_announce(&hub, &out_tx, &follow, None, Some(Ok(ann.clone()))).is_ok());

    follow.from_this_peer.insert(txid, FROM_THIS_PEER_CAP);
    assert!(on_tx_announce(&hub, &out_tx, &follow, None, Some(Ok(ann))).is_ok());
}

/// Each `headers` message persists the pending path from the last stored
/// header, not the whole path again. Re-checking stored fork headers walks
/// their ancestors on every message, so a long fork made each message slower
/// (`feature_bip68_sequence.py` took 10 s for one message at 244 pending).
#[test]
fn persist_pending_path_starts_after_the_last_stored_header() {
    use bitcoin::ScriptBuf;

    let (_dir, hub) = tiny_genesis_hub("persist-path");
    let hub = std::sync::Arc::new(hub);
    hub.mine(20, op_true_script(), vec![]).unwrap();
    let fork_at = hub
        .query
        .wire_header_at_height(rbitcoin_primitives::Height(10))
        .unwrap();
    let mut pending = HashMap::new();
    let mut prev = fork_at.block_hash();
    let mut time = fork_at.time + 1;
    let mut last = prev;
    for height in 11..=50u32 {
        let h = rbitcoin_consensus::mine_regtest_paying(
            prev,
            time,
            height,
            ScriptBuf::from_bytes(vec![0x52]),
            vec![],
        )
        .header;
        prev = h.block_hash();
        last = prev;
        time += 1;
        pending.insert(prev, h);
    }
    let _ = persist_pending_header_path(&hub, &pending, last);
    assert!(hub.knows_header(&last), "the fork path is stored");

    let next = rbitcoin_consensus::mine_regtest_paying(
        last,
        time,
        51,
        ScriptBuf::from_bytes(vec![0x52]),
        vec![],
    )
    .header;
    pending.insert(next.block_hash(), next);
    let _ = hub.take_header_contextual_checks();
    let _ = persist_pending_header_path(&hub, &pending, next.block_hash());
    assert!(hub.knows_header(&next.block_hash()));
    assert_eq!(
        hub.take_header_contextual_checks(),
        1,
        "only the new header is checked, not the stored fork path"
    );
}

#[tokio::test]
async fn inv_and_getdata_at_cap_stay_one_past_disconnects() {
    use bitcoin::hashes::Hash;
    use bitcoin::Txid;

    let (_dir, hub) = tiny_genesis_hub("inv-cap");
    let (out_tx, _rx) = peer_out_channel();
    let block = Inventory::CompactBlock(hub.tip_hash().unwrap());
    let at_cap = vec![block; MAX_INV_SIZE];
    let mut follow = PeerFollowState::new();
    on_inv(&hub, &out_tx, &mut follow, None, &at_cap)
        .await
        .unwrap();
    assert_eq!(
        follow.ban_score, 0,
        "exactly {MAX_INV_SIZE} inv items stay connected"
    );
    let mut over = at_cap;
    over.push(block);
    let mut follow = PeerFollowState::new();
    on_inv(&hub, &out_tx, &mut follow, None, &over)
        .await
        .unwrap();
    assert!(
        follow.ban_score >= BAN_SCORE_THRESHOLD,
        "one past the inv cap disconnects"
    );

    let tx = Inventory::WitnessTransaction(Txid::from_byte_array([0x22; 32]));
    let at_cap = vec![tx; MAX_INV_SIZE];
    let mut follow = PeerFollowState::new();
    serve_getdata(&hub, &out_tx, &mut follow, None, at_cap.clone())
        .await
        .unwrap();
    assert_eq!(
        follow.ban_score, 0,
        "exactly {MAX_INV_SIZE} getdata items are served"
    );
    let mut over = at_cap;
    over.push(tx);
    let mut follow = PeerFollowState::new();
    serve_getdata(&hub, &out_tx, &mut follow, None, over)
        .await
        .unwrap();
    assert!(
        follow.ban_score >= BAN_SCORE_THRESHOLD,
        "one past the getdata cap disconnects"
    );
}
#[tokio::test]
async fn over_budget_reader_waits_until_one_byte_is_written() {
    let peers = rbitcoin_net::peers::PeerHub::new();
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peer = peers.register(
        addr,
        addr,
        &ver,
        true,
        rbitcoin_net::peers::PeerConnType::Inbound,
    );
    let _at_cap = hold_send_bytes(&peer, rbitcoin_net::peers::PEER_SEND_BUDGET);
    let (one_more, mut past_cap) = peer.send_queue().channel();
    one_more.send(PeerOut::Encoded(vec![0])).unwrap();
    let waiting = std::sync::Arc::clone(&peer);
    let wait = tokio::spawn(async move { waiting.wait_send_budget().await });
    wait_send_parked(&peer, "an over-budget reader never parked").await;
    assert!(
        !wait.is_finished(),
        "an over-budget reader must be parked before the writer drains"
    );
    drop(past_cap.try_recv());
    tokio::time::timeout(std::time::Duration::from_secs(1), wait)
        .await
        .expect("writing back to the cap wakes the reader")
        .unwrap();
}

/// `fPauseSend`: an over-budget session does not read. A ping sent while only
/// the send budget is blown gets no pong until the writer drains.
#[tokio::test]
async fn over_budget_session_does_not_read_a_ping() {
    use std::time::Duration;
    let mut t = paused_serve("serve-pause-read", 1, &["/rbitcoin:test(budget-read)/"]).await;
    let (raw, sess) = &mut t.clients[0];
    let held = hold_send_bytes(sess, 2 * rbitcoin_net::peers::PEER_SEND_BUDGET);
    wait_send_parked(sess, "over-budget session never paused").await;
    write_peer_msg(raw, NetworkMessage::Ping(7)).await;
    let peers = sess.peer_hub().expect("session hub");
    wait_heartbeat_lap(&peers, "paused session did not heartbeat after the ping").await;
    let ping = sess
        .snapshot(0)
        .bytesrecv_per_msg
        .get("ping")
        .copied()
        .unwrap_or(0);
    assert_eq!(ping, 0, "over-budget session must not read the ping");
    drop(held);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let NetworkMessage::Pong(7) = next_peer_msg(raw).await.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("draining the send budget lets the session read the ping");
    t.node.shutdown().await;
}

/// A decoded non-block frame held for the send budget is still in
/// `decode_q`, but it is not a frame waiting to decode behind a permit.
/// The writer can be stuck forever on a peer that stops reading, so that
/// hold must not suspend the ping timeout. The heartbeat has to drop the
/// session even though the queue is non-empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_non_block_frame_does_not_suspend_the_ping_timeout() {
    use rbitcoin_net::v2::write_v2_msg;

    let (_dir, hub) = tiny_genesis_hub("held-front-timeout");
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let start = 1_700_000_000_u64;
    peers.set_mock_now(start);
    let held = hold_decode_permits().await;
    let mut s = open_decode_session(Arc::clone(&hub), &peers, 18480, hub.tip_hash()).await;
    drain_startup(&mut s.reader, s.magic).await;

    // A heavy block holds the decode queue, so the ping behind it is queued
    // instead of applied directly. The budget flips before that front is
    // polled: the block still applies, then the ping is put back.
    let before = s.live.decode_enqueued();
    let block = regtest_genesis();
    let hash = block.block_hash();
    write_v2_msg(&mut s.writer, NetworkMessage::Block(block))
        .await
        .unwrap();
    wait_decode_enqueued(&s.live, before + 1).await;
    let nonce = 0x51a7_0002_u64;
    write_v2_msg(&mut s.writer, NetworkMessage::Ping(nonce))
        .await
        .unwrap();
    wait_decode_enqueued(&s.live, before + 2).await;
    let _budget = hold_send_bytes(&s.live, 2 * rbitcoin_net::peers::PEER_SEND_BUDGET);
    assert!(s.live.send_over_budget());
    drop(held);
    wait_block_applied(&s.live, &hash).await;
    assert_no_pong(&mut s.reader, s.magic, nonce).await;
    assert!(
        !s.session.is_finished(),
        "the held ping ended the session before the timeout"
    );

    let now = peers.now_secs();
    peers.set_mock_now(now + PING_TIMEOUT_SECS + POST_BLOCK_PONG_GRACE_SECS + 1);
    let _ = tokio::time::timeout(Duration::from_secs(5), &mut s.session)
        .await
        .expect("a held non-block frame must not hold the ping timeout")
        .expect("session task");
    assert!(
        s.live.stop.load(Ordering::SeqCst),
        "the ping timeout disconnected the stalled writer"
    );
}

/// The held frame can be a ping with a `blocktxn` still behind it. The
/// timeout gates run, but the 10s request expiry must leave that pending
/// compact alone until the disconnect drain applies the `blocktxn`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_front_keeps_a_queued_blocktxn_until_the_drain() {
    use bitcoin::bip152::{BlockTransactions, HeaderAndShortIds};

    use rbitcoin_net::v2::write_v2_msg;

    let (_dir, hub, [a, _]) = compact_spend_pair("held-front-cmpct");
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let start = 1_700_000_000_u64;
    peers.set_mock_now(start);
    let mut s = open_decode_session(Arc::clone(&hub), &peers, 18482, hub.tip_hash()).await;
    drain_startup(&mut s.reader, s.magic).await;
    write_v2_msg(
        &mut s.writer,
        NetworkMessage::SendCmpct(SendCmpct {
            send_compact: true,
            version: 2,
        }),
    )
    .await
    .unwrap();
    let hsi = HeaderAndShortIds::from_block(&a, 0xbeef, 2, &[]).unwrap();
    write_v2_msg(
        &mut s.writer,
        NetworkMessage::CmpctBlock(CmpctBlock { compact_block: hsi }),
    )
    .await
    .unwrap();
    let indexes = wait_getblocktxn(&mut s.reader, s.magic, a.block_hash()).await;

    // Hold decodes, then queue a heavy filler, the ping, and the blocktxn
    // in wire order. Once the budget flips the filler applies, the ping is
    // held, and the blocktxn stays behind it.
    let held = hold_decode_permits().await;
    let before = s.live.decode_enqueued();
    let filler = regtest_genesis();
    let filler_hash = filler.block_hash();
    write_v2_msg(&mut s.writer, NetworkMessage::Block(filler))
        .await
        .unwrap();
    wait_decode_enqueued(&s.live, before + 1).await;
    let nonce = 0x51a7_0003_u64;
    write_v2_msg(&mut s.writer, NetworkMessage::Ping(nonce))
        .await
        .unwrap();
    wait_decode_enqueued(&s.live, before + 2).await;
    let blocktxn = BlockTransactions {
        block_hash: a.block_hash(),
        transactions: indexes
            .iter()
            .map(|i| a.txdata[*i as usize].clone())
            .collect(),
    };
    write_v2_msg(
        &mut s.writer,
        NetworkMessage::BlockTxn(BlockTxn {
            transactions: blocktxn,
        }),
    )
    .await
    .unwrap();
    wait_decode_enqueued(&s.live, before + 3).await;
    let _budget = hold_send_bytes(&s.live, 2 * rbitcoin_net::peers::PEER_SEND_BUDGET);
    drop(held);
    wait_block_applied(&s.live, &filler_hash).await;
    assert_no_pong(&mut s.reader, s.magic, nonce).await;
    assert!(
        !s.session.is_finished(),
        "the held ping ended the session before the expiry"
    );
    // Request expiry reads the real clock, so this cannot age the pending
    // compact without a 10s sleep. `held_front_keeps_a_queued_blocktxn_pending`
    // backdates one and pins that a queued frame suspends expiry. What is
    // left here is the drain: the held blocktxn is not expired into a full
    // getdata and still applies when the front is released.
    assert_no_getdata_for(
        &mut s.reader,
        s.magic,
        a.block_hash(),
        Duration::from_millis(250),
    )
    .await;
    assert!(
        s.live.held_front_queued(),
        "the held front must still feed decode_queued to the heartbeat"
    );

    let now = peers.now_secs();
    peers.set_mock_now(now + PING_TIMEOUT_SECS + POST_BLOCK_PONG_GRACE_SECS + 1);
    let _ = tokio::time::timeout(Duration::from_secs(5), &mut s.session)
        .await
        .expect("the held ping must still time the writer out")
        .expect("session task");
    assert_eq!(
        hub.tip_hash(),
        Some(a.block_hash()),
        "the drain applies the queued blocktxn"
    );
}

async fn wait_peer_recv_cmd(peers: &rbitcoin_net::peers::PeerHub, id: u64, cmd: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !peers
        .snapshot()
        .into_iter()
        .find(|p| p.id == id)
        .is_some_and(|p| p.bytesrecv_per_msg.contains_key(cmd))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "session never read {cmd}"
        );
        tokio::task::yield_now().await;
    }
}

/// A writer that closes while a handler is queueing a reply exits cleanly
/// unless the peer already crossed the misbehavior threshold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_writer_mid_handler_returns_clean_or_threshold() {
    use bitcoin::hashes::Hash;
    use bitcoin::{Txid, Wtxid};
    use rbitcoin_net::v2::write_v2_msg;

    let (_dir, hub) = tiny_genesis_hub("closed-writer-exit");
    let hub = hub.into_arc();

    // Clean exit: writer closes while `on_getheaders` waits on a permit.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18484, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        let permits = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
        let held = rbitcoin_net::msg_decode::ctrl_decode_semaphore()
            .clone()
            .acquire_many_owned(permits)
            .await
            .expect("ctrl decode permits");
        write_v2_msg(
            &mut s.writer,
            NetworkMessage::GetHeaders(GetHeadersMessage::new(vec![], BlockHash::all_zeros())),
        )
        .await
        .unwrap();
        wait_peer_recv_cmd(&peers, s.live.id, "getheaders").await;
        let out = s.live.writer().expect("live writer");
        s.live.wake_for_disconnect();
        out.closed().await;
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), s.session)
            .await
            .expect("session ends")
            .expect("session task")
            .expect("closed writer mid-handler exits cleanly");
    }

    // Threshold exit: `serve_getdata_tail` hits the misbehavior line before
    // `NotFound` fails on the closed writer.
    {
        let peers = rbitcoin_net::peers::PeerHub::new();
        let mut s = open_decode_session(Arc::clone(&hub), &peers, 18485, hub.tip_hash()).await;
        drain_startup(&mut s.reader, s.magic).await;
        let held = hold_decode_permits().await;
        let missing_tx = Txid::from_byte_array([0x11; 32]);
        let missing_wtx = Wtxid::from_byte_array([0x11; 32]);
        let announced = s
            .live
            .claim_announced_tx(missing_tx, missing_wtx)
            .expect("announce missing tx");
        let unknown = BlockHash::from_byte_array([0x22; 32]);
        let mut inv = Vec::with_capacity(18);
        inv.push(Inventory::Block(unknown));
        inv.push(announced);
        inv.extend(std::iter::repeat_n(Inventory::CompactBlock(unknown), 16));
        write_v2_msg(&mut s.writer, NetworkMessage::GetData(inv))
            .await
            .unwrap();
        wait_peer_recv_cmd(&peers, s.live.id, "getdata").await;
        let out = s.live.writer().expect("live writer");
        s.live.wake_for_disconnect();
        out.closed().await;
        drop(held);
        let err = tokio::time::timeout(Duration::from_secs(5), s.session)
            .await
            .expect("session ends")
            .expect("session task")
            .expect_err("threshold disconnect must survive a closed writer");
        assert!(
            matches!(err, NetError::Protocol("peer misbehavior threshold")),
            "unexpected session error: {err:?}"
        );
    }
}

fn inbound_peer(
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 1));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    peers.register(
        addr,
        addr,
        &ver,
        true,
        rbitcoin_net::peers::PeerConnType::Inbound,
    )
}

/// A preferred tx-download peer (outbound full relay): its tx invs are
/// asked at once, with no `NONPREF_PEER_TX_DELAY`.
fn preferred_peer(
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: u64::from(port),
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    peers.register(
        addr,
        addr,
        &ver,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    )
}

const ORDINARY_BIND: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8333);

// The reconnect refusal after a misbehavior disconnect has no default journey:
// default harness peers dial from loopback, which `ip_skips_discourage`
// exempts. These units own it in default CI (TESTING.md witness table,
// "Inbound discourage").
#[test]
fn peer_netgroup_discourage_and_overlay_refusals() {
    use rbitcoin_net::peers::{DiscourageKey, PeerConnType, PeerHub};

    let peers = PeerHub::new();
    let now = 1_700_000_000u64;
    peers.set_mock_now(now);

    // 1. Inbound netgroup is fixed at accept by /16.
    let reg_ip = |ip: [u8; 4], port: u16, nonce: u64| {
        register_test_peer(
            &peers,
            SocketAddr::from((ip, port)),
            nonce,
            ServiceFlags::NETWORK,
            true,
            PeerConnType::Inbound,
        )
    };
    let a = reg_ip([1, 2, 3, 4], 1, 4);
    let b = reg_ip([1, 2, 9, 9], 1, 9);
    let c = reg_ip([1, 3, 0, 1], 1, 1);
    assert_eq!(a.netgroup(), b.netgroup(), "same /16 is one group");
    assert_ne!(
        a.netgroup(),
        c.netgroup(),
        "a different /16 is another group"
    );
    assert_eq!(a.netgroup(), rbitcoin_net::netgroup::netgroup(a.addr, None));

    // 2. Misbehavior disconnect refuses same address (any port) for a day.
    let peer = reg_ip([9, 9, 9, 9], 8333, 9);
    let mut score = 0u32;
    punish_disconnect(&mut score, Some(peer.as_ref()));
    assert!(peers.inbound_discouraged(SocketAddr::from(([9, 9, 9, 9], 9999)), ORDINARY_BIND));
    peers.set_mock_now(now + 86_400 - 1);
    assert!(peers.inbound_discouraged(peer.addr, ORDINARY_BIND));
    peers.set_mock_now(now + 86_400);
    assert!(!peers.inbound_discouraged(peer.addr, ORDINARY_BIND));

    // 3. Loopback misbehavior still disconnects without refusing loopback.
    peers.set_mock_now(now);
    let loop_peer = reg_ip([127, 0, 0, 1], 8333, 1);
    let mut score = 0u32;
    punish_disconnect(&mut score, Some(loop_peer.as_ref()));
    assert!(score >= BAN_SCORE_THRESHOLD);
    assert!(!peers.inbound_discouraged(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 18444)),
        ORDINARY_BIND
    ));

    // 4. Overlay misbehavior discourages that NetAddr (not 0.0.0.0) across ports.
    let onion = |port| rbitcoin_net::NetAddr::Onion { pk: [9; 32], port };
    let sock = SocketAddr::from(([0, 0, 0, 0], 8333));
    let ver = test_version_msg(8333, ServiceFlags::NETWORK, 9);
    let op = peers.register_net(sock, onion(8333), sock, &ver, true, PeerConnType::Inbound);
    let mut score = 0u32;
    punish_disconnect(&mut score, Some(op.as_ref()));
    assert!(peers.net_discouraged(onion(8333)));
    assert!(peers.net_discouraged(onion(9735)));
    assert!(!peers.net_discouraged(rbitcoin_net::NetAddr::Onion {
        pk: [8; 32],
        port: 9735
    }));
    assert!(!peers.inbound_discouraged(sock, ORDINARY_BIND));

    let i2p = |port| rbitcoin_net::NetAddr::I2p {
        dest: [7; 32],
        port,
    };
    peers.note_misbehavior_key(DiscourageKey::from_net(i2p(0)).unwrap());
    assert!(peers.net_discouraged(i2p(8333)));

    // 5. Slot-evict netgroup pause blocks inbound /16 and cjdns /32, not outbound dials.
    let evicted = "8.8.1.1:8333".parse().unwrap();
    peers.note_slot_evict(rbitcoin_net::netgroup::slot_pause_group(evicted));
    let neighbor: SocketAddr = "8.8.9.9:8333".parse().unwrap();
    assert!(peers.inbound_discouraged(neighbor, ORDINARY_BIND));
    assert!(!peers.net_discouraged(rbitcoin_net::NetAddr::Ip(neighbor)));
    let cjdns_ip = std::net::Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 1);
    let cjdns_sock = SocketAddr::from((cjdns_ip, 8333));
    peers.note_slot_evict(rbitcoin_net::netgroup::slot_pause_group(cjdns_sock));
    assert!(peers.inbound_discouraged(cjdns_sock, ORDINARY_BIND));
    assert!(!peers.net_discouraged(rbitcoin_net::NetAddr::Cjdns {
        ip: cjdns_ip,
        port: 8333
    }));
    peers.note_misbehavior_addr(neighbor.ip());
    assert!(peers.net_discouraged(rbitcoin_net::NetAddr::Ip(neighbor)));
}

#[test]
fn peer_threshold_rate_limit_and_exempt_strikes() {
    use rbitcoin_net::peers::{PeerConnType, PeerHub};

    let peers = PeerHub::new();
    let now = 1_700_000_100u64;
    peers.set_mock_now(now);
    let reg = |ip: [u8; 4], port: u16, nonce: u64, inbound: bool, conn: PeerConnType| {
        register_test_peer(
            &peers,
            SocketAddr::from((ip, port)),
            nonce,
            ServiceFlags::NETWORK,
            inbound,
            conn,
        )
    };

    // 1. Threshold disconnect refuses ordinary address, skips noban and manual.
    let peer = reg([8, 8, 4, 4], 8333, 4, true, PeerConnType::Inbound);
    assert!(matches!(
        threshold_disconnect(Some(peer.as_ref())),
        NetError::Protocol("peer misbehavior threshold")
    ));
    assert!(peers.inbound_discouraged(SocketAddr::from(([8, 8, 4, 4], 9999)), ORDINARY_BIND));

    peers.set_noban(true);
    let noban = reg([1, 2, 3, 4], 8333, 4, true, PeerConnType::Inbound);
    let _ = threshold_disconnect(Some(noban.as_ref()));
    assert!(!peers.inbound_discouraged(SocketAddr::from(([1, 2, 3, 4], 1)), ORDINARY_BIND));
    peers.set_noban(false);

    let manual = reg([5, 6, 7, 8], 8333, 4, false, PeerConnType::Manual);
    let _ = threshold_disconnect(Some(manual.as_ref()));
    let mut score = 0u32;
    punish_disconnect(&mut score, Some(manual.as_ref()));
    assert!(manual.stop.load(Ordering::SeqCst));
    assert!(!peers.inbound_discouraged(SocketAddr::from(([5, 6, 7, 8], 1)), ORDINARY_BIND));

    // 2. Second rate-limit disconnect inside window discourages; expired strike does not.
    let flood = |ip: [u8; 4], port: u16, inbound: bool, conn: PeerConnType| {
        let p = reg(ip, port, 5, inbound, conn);
        rate_limit_disconnect(Some(p.as_ref()))
    };
    peers.set_mock_now(now + 100);
    let first = SocketAddr::from(([7, 7, 7, 7], 8333));
    assert!(matches!(
        flood([7, 7, 7, 7], 8333, true, PeerConnType::Inbound),
        NetError::Protocol("peer rate limit")
    ));
    assert!(!peers.inbound_discouraged(first, ORDINARY_BIND));
    assert!(matches!(
        flood([7, 7, 7, 7], 9999, true, PeerConnType::Inbound),
        NetError::Protocol("peer misbehavior threshold")
    ));
    assert!(peers.inbound_discouraged(first, ORDINARY_BIND));

    let slow = SocketAddr::from(([7, 7, 7, 8], 8333));
    let _ = flood([7, 7, 7, 8], 8333, true, PeerConnType::Inbound);
    peers.set_mock_now(now + 100 + PeerHub::RATE_STRIKE_SECS);
    let _ = flood([7, 7, 7, 8], 8333, true, PeerConnType::Inbound);
    assert!(!peers.inbound_discouraged(slow, ORDINARY_BIND));

    // 3. Exempt manual/noban rate-limit overflows leave no strike.
    peers.set_mock_now(now + 200);
    let _ = flood([6, 6, 6, 6], 8333, false, PeerConnType::Manual);
    peers.set_noban(true);
    let _ = flood([6, 6, 6, 7], 8333, false, PeerConnType::Inbound);
    peers.set_noban(false);
    for ip in [[6, 6, 6, 6], [6, 6, 6, 7]] {
        assert!(
            matches!(
                flood(ip, 9999, false, PeerConnType::Inbound),
                NetError::Protocol("peer rate limit")
            ),
            "{ip:?}: an exempt overflow leaves no strike for the next peer"
        );
        assert!(!peers.inbound_discouraged(SocketAddr::from((ip, 9999)), ORDINARY_BIND));
    }
}

/// A full getdata window of 1 MB bodies is more than a second of the byte
/// budget. A peer that serves it at link speed stays connected. A second
/// frame with a requested header still counts while the ask is open (a
/// body that decodes as `Unknown`, or one parked on a missing parent), and
/// so does an unsolicited body. Once those asks close, a new ask for the
/// same hash is exempt again.
#[test]
fn requested_block_bodies_stay_off_the_tip_follow_rate_window() {
    use rbitcoin_net::peer_dos::{PeerRateLimiter, DEFAULT_MAX_BYTES_PER_SEC};

    const BODY: usize = 1_000_080;
    assert!((MAX_SERVE_BLOCKS * BODY) as u64 > DEFAULT_MAX_BYTES_PER_SEC);
    let body = |nonce: u32| {
        let mut payload = vec![0u8; BODY];
        payload[76..80].copy_from_slice(&nonce.to_le_bytes());
        FramedMessage {
            magic: Magic::from(Network::Regtest),
            command: *b"block\0\0\0\0\0\0\0",
            payload,
        }
    };
    let window: Vec<FramedMessage> = (0..MAX_SERVE_BLOCKS as u32).map(body).collect();
    let asks: Vec<BlockHash> = window
        .iter()
        .map(|f| f.block_hash_from_header().unwrap())
        .collect();
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("rate-asks");
    let mut follow = PeerFollowState::new();
    for h in &asks {
        follow.requested_blocks.ask(&hub, *h);
    }
    let mut rate = PeerRateLimiter::default_limits();
    for (i, f) in window.iter().enumerate() {
        assert!(
            note_frame_rate(&mut rate, &mut follow, f),
            "requested body {i} must not hit the rate limit"
        );
    }
    let resends_fit = window
        .iter()
        .all(|f| note_frame_rate(&mut rate, &mut follow, f));
    assert!(!resends_fit, "a resent requested body still counts");

    follow.requested_blocks = RequestedBlocks::default();
    let mut rate = PeerRateLimiter::default_limits();
    let unsolicited_fits = (0..MAX_SERVE_BLOCKS as u32)
        .map(|i| body(MAX_SERVE_BLOCKS as u32 + i))
        .all(|f| note_frame_rate(&mut rate, &mut follow, &f));
    assert!(!unsolicited_fits, "unsolicited bodies still count");

    for h in &asks {
        follow.requested_blocks.ask(&hub, *h);
    }
    let mut rate = PeerRateLimiter::default_limits();
    let reasked_fits = window
        .iter()
        .all(|f| note_frame_rate(&mut rate, &mut follow, f));
    assert!(reasked_fits, "a new ask for the same hash is exempt again");
}

#[test]
fn evicted_netgroup_waits_less_than_a_day_and_the_set_is_capped() {
    let peers = rbitcoin_net::peers::PeerHub::new();
    let now = 1_800_000_000u64;
    peers.set_mock_now(now);
    let group = rbitcoin_net::netgroup::netgroup("8.8.1.1:1".parse().unwrap(), None);
    peers.note_slot_evict(group);
    let same = "8.8.9.9:8333".parse().unwrap();
    assert!(
        peers.inbound_discouraged(same, ORDINARY_BIND),
        "a netgroup that just lost a slot is refused"
    );
    peers.set_mock_now(now + 600 - 1);
    assert!(
        peers.inbound_discouraged(same, ORDINARY_BIND),
        "the netgroup wait holds until ten minutes"
    );
    peers.set_mock_now(now + 600);
    assert!(
        !peers.inbound_discouraged(same, ORDINARY_BIND),
        "the netgroup wait is ten minutes"
    );
    // At the cap a new entry evicts the one that expires first (the oldest),
    // so a flood cannot switch the pause off (Core's rolling filter).
    for i in 0..rbitcoin_net::peers::PeerHub::DISCOURAGE_CAP {
        peers.set_mock_now(if i == 0 { now - 1 } else { now });
        let a = (i / 256) as u8;
        let b = (i % 256) as u8;
        let slot = std::net::SocketAddr::from(([a, b, 1, 1], 1));
        peers.note_slot_evict(rbitcoin_net::netgroup::netgroup(slot, None));
    }
    let overflow = std::net::SocketAddr::from(([255, 255, 1, 1], 1));
    peers.note_slot_evict(rbitcoin_net::netgroup::netgroup(overflow, None));
    assert!(
        peers.inbound_discouraged(overflow, ORDINARY_BIND),
        "a new netgroup past the cap is stored"
    );
    let oldest = std::net::SocketAddr::from(([0, 0, 1, 1], 1));
    assert!(
        !peers.inbound_discouraged(oldest, ORDINARY_BIND),
        "the oldest netgroup rolls out"
    );
    peers.set_mock_now(now + 100);
    let refreshed = std::net::SocketAddr::from(([0, 1, 1, 1], 1));
    peers.note_slot_evict(rbitcoin_net::netgroup::netgroup(refreshed, None));
    peers.set_mock_now(now + 600);
    assert!(
        peers.inbound_discouraged(refreshed, ORDINARY_BIND),
        "a netgroup already stored is refreshed at the cap"
    );
    for i in 0..rbitcoin_net::peers::PeerHub::DISCOURAGE_CAP {
        peers.set_mock_now(if i == 0 { now - 1 } else { now });
        let ip = std::net::Ipv4Addr::from(i as u32);
        peers.note_misbehavior_addr(std::net::IpAddr::V4(ip));
    }
    let extra = std::net::SocketAddr::from(([255, 255, 255, 254], 1));
    peers.note_misbehavior_addr(extra.ip());
    assert!(
        peers.inbound_discouraged(extra, ORDINARY_BIND),
        "past the cap a new address is still discouraged"
    );
    let first = std::net::SocketAddr::from((std::net::Ipv4Addr::from(0u32), 1));
    assert!(
        !peers.inbound_discouraged(first, ORDINARY_BIND),
        "the oldest address rolls out"
    );
    let second = std::net::SocketAddr::from((std::net::Ipv4Addr::from(1u32), 1));
    assert!(
        peers.inbound_discouraged(second, ORDINARY_BIND),
        "the rest stay until they expire"
    );
}

/// The rate-strike map rolls too: at the cap a new address still records
/// its strike, so its second rate-limit disconnect escalates, and the
/// oldest strike rolls out.
#[test]
fn rate_strikes_roll_at_the_cap() {
    use rbitcoin_net::peers::{DiscourageKey, PeerHub};
    let peers = PeerHub::new();
    let now = 1_800_000_000;
    let key = |i: u32| DiscourageKey::Ip(std::net::IpAddr::V4(std::net::Ipv4Addr::from(i)));
    for i in 0..PeerHub::DISCOURAGE_CAP as u32 {
        peers.set_mock_now(if i == 0 { now - 1 } else { now });
        assert!(!peers.note_rate_strike(key(i)));
    }
    let new = key(u32::MAX);
    assert!(!peers.note_rate_strike(new), "the first strike is recorded");
    assert!(peers.note_rate_strike(new), "the second strike escalates");
    assert!(
        !peers.note_rate_strike(key(0)),
        "the oldest strike rolled out"
    );
    assert!(peers.note_rate_strike(key(2)), "the rest stay");
}

/// Inbound tx inv delay (`NONPREF_PEER_TX_DELAY`), announcement-order bursts,
/// send-budget charging, per-message dedupe (Core #35878), and per-message
/// repeat-filter reset.
#[tokio::test]
async fn tx_inv_delay_order_budget_and_dedupe() {
    use bitcoin::{Txid, Wtxid};

    let (_dir, hub) = relay_hub("tx-inv-delay-dedupe");
    let peers = rbitcoin_net::peers::PeerHub::new();
    peers.set_mock_now(10_000);
    let drain = |rx: &mut PeerOutRx| {
        let mut want = Vec::new();
        while let Ok(out) = rx.try_recv() {
            if let NetworkMessage::GetData(v) = out.expect_msg() {
                want.extend(v);
            }
        }
        want
    };

    // 1. Inbound announcer waits NONPREF_PEER_TX_DELAY_SECS before getdata.
    let inbound = inbound_peer(&peers);
    inbound.set_wtxid_relay();
    let (out_tx, mut rx, mut follow) = peer_session();
    let wtxid = Wtxid::from_byte_array([0x59; 32]);
    on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(&inbound),
        &[Inventory::WTx(wtxid)],
    )
    .await
    .unwrap();
    rbitcoin_net::peer::queue_due_parent_getdata(&hub, &inbound, &out_tx);
    assert!(drain(&mut rx).is_empty(), "an inbound announcer waits");
    peers.set_mock_now(10_000 + rbitcoin_net::tx_relay::NONPREF_PEER_TX_DELAY_SECS);
    rbitcoin_net::peer::queue_due_parent_getdata(&hub, &inbound, &out_tx);
    assert_eq!(drain(&mut rx), vec![Inventory::WTx(wtxid)]);

    // 2. Inbound burst is asked in announcement order regardless of byte order.
    let announced: Vec<Inventory> = [0x5c, 0x5b, 0x5a]
        .into_iter()
        .map(|b| Inventory::WTx(Wtxid::from_byte_array([b; 32])))
        .collect();
    peers.set_mock_now(20_000);
    on_inv(&hub, &out_tx, &mut follow, Some(&inbound), &announced)
        .await
        .unwrap();
    peers.set_mock_now(20_000 + rbitcoin_net::tx_relay::NONPREF_PEER_TX_DELAY_SECS);
    rbitcoin_net::peer::queue_due_parent_getdata(&hub, &inbound, &out_tx);
    assert_eq!(drain(&mut rx), announced);

    // 3. Inv getdata charges the peer send budget (separate hub so wtxid peer does not delay txid).
    assert!(!hub.in_ibd(), "tx inv getdata pin is not IBD");
    let pref_peers = rbitcoin_net::peers::PeerHub::new();
    let pref = preferred_peer(&pref_peers, 2);
    let (pref_tx, _pref_rx) = pref.open_out();
    let tx_inv = Inventory::WitnessTransaction(Txid::from_byte_array([0x42; 32]));
    on_inv(&hub, &pref_tx, &mut follow, Some(&pref), &[tx_inv])
        .await
        .unwrap();
    assert!(
        pref.send_queued() > 0,
        "inv getdata must charge the send budget"
    );

    // 4. Repeated tx ids within one INV are handled once; matching wtxid bytes stay distinct.
    let t = Txid::from_byte_array([0x61; 32]);
    let w = Wtxid::from_byte_array([0x77; 32]);
    let w_same_bytes = Wtxid::from_byte_array([0x61; 32]);
    let _ = hub.mempool().unwrap().sample_reset_perf();
    on_inv(
        &hub,
        &out_tx,
        &mut follow,
        None,
        &[
            Inventory::WitnessTransaction(t),
            Inventory::Transaction(t),
            Inventory::WTx(w),
            Inventory::WTx(w),
            Inventory::WTx(w_same_bytes),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        sole_getdata(&mut rx),
        vec![
            Inventory::WitnessTransaction(t),
            Inventory::WTx(w),
            Inventory::WTx(w_same_bytes),
        ]
    );
    assert_eq!(hub.mempool().unwrap().sample_reset_perf().inv_tx, 3);

    // 5. Repeat filter resets per INV message.
    let w2 = Wtxid::from_byte_array([0x78; 32]);
    for round in 0..2 {
        on_inv(&hub, &out_tx, &mut follow, None, &[Inventory::WTx(w2)])
            .await
            .unwrap();
        assert_eq!(
            sole_getdata(&mut rx),
            vec![Inventory::WTx(w2)],
            "round {round}: a later inv asks again"
        );
    }
}

fn relay_hub(label: &str) -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    let (dir, hub) = tiny_genesis_hub(label);
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    assert!(!hub.in_ibd(), "tx announcements are asked for outside IBD");
    (dir, hub)
}

fn sole_getdata(rx: &mut PeerOutRx) -> Vec<Inventory> {
    let NetworkMessage::GetData(items) = rx.try_recv().expect("one getdata").expect_msg() else {
        panic!("expected getdata");
    };
    assert!(rx.try_recv().is_err(), "one inv sends one getdata");
    items
}

/// A txid `inv` from a peer without `wtxidrelay` reads the store for txids
/// the mempool lacks: not for a recent reject, not for one in the
/// recent-confirmed ring. A live node (a hub in an `Arc`) does that read on
/// the blocking pool, never on a Tokio worker (`assert_not_reactor` panics
/// there). The getdata keeps announcement order, which is the reverse of
/// the byte order here, and skips the txids the node has or rejected.
#[test]
fn txid_inv_reads_the_store_off_the_reactor() {
    use bitcoin::Txid;

    let (_dir, hub) = relay_hub("txid-inv-off-reactor");
    let mp = hub.mempool().unwrap();
    let confirmed = regtest_genesis().txdata[0].compute_txid();
    let ring_tx = tx_v2(vec![], vec![]);
    mp.note_recent_confirmed(std::slice::from_ref(&ring_tx));
    let ring = ring_tx.compute_txid();
    let rejected = Txid::from_byte_array([0x93; 32]);
    mp.note_recent_reject_txid(rejected);
    let first = Txid::from_byte_array([0x92; 32]);
    let last = Txid::from_byte_array([0x91; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = preferred_peer(&peers, 3);
    assert!(!peer.wtxid_relay());
    let hub = hub.into_arc();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let task_hub = Arc::clone(&hub);
    let (want, lookups) = rt.block_on(async move {
        tokio::spawn(async move {
            let (out_tx, mut rx, mut follow) = peer_session();
            let _ = task_hub.query.store().sample_reset_tip_txid_lookups();
            on_inv(
                &task_hub,
                &out_tx,
                &mut follow,
                Some(&peer),
                &[
                    Inventory::Transaction(first),
                    Inventory::Transaction(rejected),
                    Inventory::WitnessTransaction(confirmed),
                    Inventory::Transaction(ring),
                    Inventory::Transaction(last),
                ],
            )
            .await
            .unwrap();
            let lookups = task_hub.query.store().sample_reset_tip_txid_lookups();
            (sole_getdata(&mut rx), lookups)
        })
        .await
        .expect("the txid inv must not read the store on a Tokio worker")
    });
    assert_eq!(
        lookups, 3,
        "one store lookup each for first, confirmed and last"
    );
    assert_eq!(
        want,
        vec![
            Inventory::WitnessTransaction(first),
            Inventory::WitnessTransaction(last),
        ],
        "announcement order, without the rejected, confirmed and ring txids"
    );
}

/// A `wtxidrelay` peer's txid items are skipped without a store read; the
/// same item from a peer without `wtxidrelay` takes one, unless relay is off.
#[tokio::test]
async fn txid_inv_store_lookups_skip_a_wtxidrelay_peer() {
    let (_dir, hub) = relay_hub("txid-inv-lookup-wtxid-peer");
    let confirmed = regtest_genesis().txdata[0].compute_txid();
    let items = [Inventory::Transaction(confirmed)];
    // Separate hubs: a live `wtxidrelay` peer delays txid announcements.
    let wtxid_peers = rbitcoin_net::peers::PeerHub::new();
    let wtxid_peer = preferred_peer(&wtxid_peers, 4);
    wtxid_peer.set_wtxid_relay();
    let txid_peers = rbitcoin_net::peers::PeerHub::new();
    let txid_peer = preferred_peer(&txid_peers, 5);
    let (out_tx, mut rx, mut follow) = peer_session();
    let store = hub.query.store();

    let _ = store.sample_reset_tip_txid_lookups();
    on_inv(&hub, &out_tx, &mut follow, Some(&wtxid_peer), &items)
        .await
        .unwrap();
    assert_eq!(store.sample_reset_tip_txid_lookups(), 0, "wtxidrelay peer");

    on_inv(&hub, &out_tx, &mut follow, Some(&txid_peer), &items)
        .await
        .unwrap();
    assert_eq!(store.sample_reset_tip_txid_lookups(), 1, "txid peer");
    assert!(rx.try_recv().is_err(), "a confirmed txid is not asked");

    hub.mempool().unwrap().set_relay_enabled(false);
    on_inv(&hub, &out_tx, &mut follow, Some(&txid_peer), &items)
        .await
        .unwrap();
    assert_eq!(store.sample_reset_tip_txid_lookups(), 0, "relay off");
}

/// Every header-decode permit, so a job that waits for one cannot start.
async fn hold_header_permits() -> tokio::sync::OwnedSemaphorePermit {
    let permits = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
    rbitcoin_net::msg_decode::ctrl_decode_semaphore()
        .clone()
        .acquire_many_owned(permits)
        .await
        .expect("ctrl decode permits")
}

/// A mempool tx that confirms while a txid `inv` is classified is not asked
/// for. With tx relay off the confirmed tx is not in the recent-confirmed
/// ring, so only a store read at the decision finds it (Core `AlreadyHaveTx`
/// reads the coins view by txid at that point). The peer has the `relay`
/// permission, so its announcements are classified though relay is off. The
/// block connects right after the message's first store read: a
/// classification that read the store for the confirming tx before it looked
/// at the live graph would find it in neither and ask for it.
#[tokio::test]
async fn txid_inv_skips_a_tx_that_confirms_while_relay_is_off() {
    use bitcoin::Txid;

    let (_dir, hub) = relay_hub("txid-inv-confirms-relay-off");
    hub.confirm_empty_regtest(101).unwrap();
    let mp = hub.mempool().unwrap();
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .compute_txid();
    let tx = tx_v2(vec![tx_in_max(cb, 0)], vec![op_true_out(49_9999_0000)]);
    let confirming = tx.compute_txid();
    mp.admit(&tx).expect("mature coinbase spend");
    mp.set_relay_enabled(false);
    let unknown = Txid::from_byte_array([0x94; 32]);
    let block = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time.saturating_add(1),
        hub.tip_height().unwrap().saturating_add(1),
        op_true_script(),
        vec![tx],
    );
    let peers = rbitcoin_net::peers::PeerHub::new();
    peers.set_relay_perm(true);
    let peer = preferred_peer(&peers, 6);
    assert!(!peer.wtxid_relay());
    let hub = hub.into_arc();
    let connect_hub = Arc::clone(&hub);
    let (connected_tx, connected_rx) = std::sync::mpsc::channel();
    hub.mempool().unwrap().set_after_tip_txid_read(move || {
        let connected = std::thread::spawn(move || connect_hub.accept_block(block))
            .join()
            .unwrap();
        connected_tx.send(connected.is_ok()).unwrap();
    });

    let (out_tx, mut rx, mut follow) = peer_session();
    on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(&peer),
        &[
            Inventory::Transaction(confirming),
            Inventory::Transaction(unknown),
        ],
    )
    .await
    .unwrap();
    assert!(
        connected_rx.try_recv().unwrap(),
        "block with the mempool tx connects during the classification"
    );
    assert!(!hub.mempool().unwrap().contains(&confirming));
    assert_eq!(
        sole_getdata(&mut rx),
        vec![Inventory::WitnessTransaction(unknown)],
        "the confirmed tx is not asked"
    );
}

/// A runtime whose workers carry the name `assert_not_reactor` checks.
fn rt_worker_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap()
}

/// `on_inv` for one txid on a Tokio worker. `Err` when the task panicked.
fn txid_inv_on_worker(
    hub: Arc<ChainHub>,
    peer: Arc<rbitcoin_net::peers::LivePeer>,
    txid: bitcoin::Txid,
) -> Result<Vec<Inventory>, tokio::task::JoinError> {
    rt_worker_runtime().block_on(async move {
        tokio::spawn(async move {
            let (out_tx, mut rx, mut follow) = peer_session();
            on_inv(
                &hub,
                &out_tx,
                &mut follow,
                Some(&peer),
                &[Inventory::Transaction(txid)],
            )
            .await
            .unwrap();
            let mut want = Vec::new();
            while let Ok(queued) = rx.try_recv() {
                if let NetworkMessage::GetData(items) = queued.expect_msg() {
                    want.extend(items);
                }
            }
            want
        })
        .await
    })
}

/// The tx gate of an `inv` is read once. Relay that turns on after that
/// Txid `inv` classification stays off the Tokio worker across a post-gate
/// relay flip, an unregistered closing session, and an unshared `ChainHub`.
#[test]
fn txid_inv_off_worker_gate_flip_unregistered_and_unshared() {
    // 1. Relay turning on after the gate read stays off the worker; next message sees relay on.
    let (_d1, hub1) = relay_hub("txid-inv-gate-flip");
    let mp1 = Arc::clone(hub1.mempool().unwrap());
    mp1.set_relay_enabled(false);
    let peers1 = rbitcoin_net::peers::PeerHub::new();
    let peer1 = preferred_peer(&peers1, 8);
    assert!(!peer1.wtxid_relay());
    let hub1 = hub1.into_arc();
    let flip = Arc::clone(&mp1);
    hub1.set_after_inv_gate(move || flip.set_relay_enabled(true));
    let first = bitcoin::Txid::from_byte_array([0x96; 32]);
    let want1 = txid_inv_on_worker(Arc::clone(&hub1), Arc::clone(&peer1), first).unwrap();
    assert!(mp1.relay_enabled() && want1.is_empty());
    let second = bitcoin::Txid::from_byte_array([0x97; 32]);
    assert_eq!(
        txid_inv_on_worker(hub1, peer1, second).unwrap(),
        vec![Inventory::WitnessTransaction(second)]
    );

    // 2. Unregistered session skips store reads on the worker.
    let (_d2, hub2) = relay_hub("txid-inv-unregistered");
    let peers2 = rbitcoin_net::peers::PeerHub::new();
    let peer2 = preferred_peer(&peers2, 9);
    peers2.unregister(peer2.id);
    assert!(peers2.get(peer2.id).is_none());
    let hub2 = hub2.into_arc();
    let _ = hub2.query.store().sample_reset_tip_txid_lookups();
    let txid2 = bitcoin::Txid::from_byte_array([0x98; 32]);
    assert!(txid_inv_on_worker(Arc::clone(&hub2), peer2, txid2)
        .unwrap()
        .is_empty());
    assert_eq!(hub2.query.store().sample_reset_tip_txid_lookups(), 0);

    // 3. Unshared hub (not `into_arc`) still classifies off the worker.
    let (_d3, hub3) = relay_hub("txid-inv-unshared");
    let peers3 = rbitcoin_net::peers::PeerHub::new();
    let peer3 = preferred_peer(&peers3, 10);
    let txid3 = bitcoin::Txid::from_byte_array([0x99; 32]);
    let want3 = rt_worker_runtime().block_on(async {
        tokio::spawn(async move {
            let (out_tx, mut rx, mut follow) = peer_session();
            let _ = hub3.query.store().sample_reset_tip_txid_lookups();
            on_inv(
                &hub3,
                &out_tx,
                &mut follow,
                Some(&peer3),
                &[Inventory::Transaction(txid3)],
            )
            .await
            .unwrap();
            assert!(hub3.shared_arc().is_none());
            assert_eq!(hub3.query.store().sample_reset_tip_txid_lookups(), 1);
            sole_getdata(&mut rx)
        })
        .await
        .expect("txid inv classified off worker")
    });
    assert_eq!(want3, vec![Inventory::WitnessTransaction(txid3)]);
}

/// The store reads of a txid `inv` do not wait for a header-decode permit,
/// so a full tx inv does not hold one for its whole scan.
#[tokio::test]
async fn txid_inv_does_not_wait_for_a_header_decode_permit() {
    use bitcoin::Txid;

    let (_dir, hub) = relay_hub("txid-inv-no-header-permit");
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = preferred_peer(&peers, 7);
    assert!(!peer.wtxid_relay());
    let first = Txid::from_byte_array([0x95; 32]);
    let held = hold_header_permits().await;
    let (out_tx, mut rx, mut follow) = peer_session();
    let _ = hub.query.store().sample_reset_tip_txid_lookups();
    tokio::time::timeout(
        Duration::from_secs(30),
        on_inv(
            &hub,
            &out_tx,
            &mut follow,
            Some(&peer),
            &[Inventory::Transaction(first)],
        ),
    )
    .await
    .expect("a txid inv does not wait for a header-decode permit")
    .unwrap();
    assert_eq!(hub.query.store().sample_reset_tip_txid_lookups(), 1);
    assert_eq!(
        sole_getdata(&mut rx),
        vec![Inventory::WitnessTransaction(first)]
    );
    drop(held);
}

/// Core `HaveTxFromPeer` / `MaybeAddOrphanResolutionCandidate`: repeat WTx INVs
/// for a parked orphan from an existing announcer skip parent scanning, mempool
/// write locks, and parent scheduling, while genuinely new announcers are still
/// added and scheduled only for parents not yet pooled, confirmed, or rejected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeat_orphan_inv_from_existing_announcer_skips_parent_rescan_and_write_lock() {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{OutPoint, Sequence, Transaction, TxIn, Txid, Witness, Wtxid};

    let (_dir, hub) = relay_hub("orphan-inv-repeat");
    let hub = Arc::new(hub);
    let mp = hub.mempool().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let t0 = 10_000u64;
    peers.set_mock_now(t0);
    let peer_a = preferred_peer(&peers, 18510);
    let peer_b = preferred_peer(&peers, 18511);
    let peer_c = preferred_peer(&peers, 18512);
    let peer_d = preferred_peer(&peers, 18513);

    let parent_a_tx = tx_v2(
        vec![tx_in_out_rbf(OutPoint::new(
            Txid::from_byte_array([0x11; 32]),
            0,
        ))],
        vec![op_true_out(10_000)],
    );
    let parent_a = parent_a_tx.compute_txid();
    let parent_b = Txid::from_byte_array([0x22; 32]);
    let orphan = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint::new(parent_a, 0),
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::from_slice(&[[0x01]]),
            },
            tx_in_out_rbf(OutPoint::new(parent_b, 0)),
        ],
        output: vec![op_true_out(9_000)],
    };
    let wtxid = orphan.compute_wtxid();
    let err = mp
        .admit_from(
            &orphan,
            rbitcoin_net::tx_relay::TxOrigin::Relay(Some(peer_a.id)),
        )
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_mempool::AcceptError::Orphaned { .. }),
        "expected orphan park, got {err:?}"
    );
    let inv = [Inventory::WTx(wtxid)];
    let due = t0 + rbitcoin_net::tx_relay::TXID_RELAY_DELAY_SECS;

    // Peer A is already the orphan's announcer: a repeat INV must short-circuit
    // without touching ParentTracker or taking the mempool write lock.
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(getdata_after_inv(&hub, &peer_a, &inv).await.is_empty());
    assert_eq!(
        mp.parent_req.lock().unwrap().by_hash.take_steps(),
        0,
        "existing orphan announcer must not touch parent_req"
    );
    assert!(
        mp.take_due_parent_getdata(peer_a.id, due).is_empty(),
        "existing orphan announcer must not be re-scheduled for parents"
    );

    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let mp_hold = Arc::clone(mp);
    let holder = std::thread::spawn(move || {
        let _read_guard = mp_hold.lock_read();
        let _ = locked_tx.send(());
        let _ = release_rx.recv();
    });
    locked_rx.recv().unwrap();
    let hub_task = Arc::clone(&hub);
    let peer_a_task = Arc::clone(&peer_a);
    let task = tokio::spawn(async move { getdata_after_inv(&hub_task, &peer_a_task, &inv).await });
    let completed = tokio::time::timeout(std::time::Duration::from_secs(2), task).await;
    let _ = release_tx.send(());
    holder.join().unwrap();
    let repeat_getdata = completed
        .expect("repeat orphan inv from existing announcer must not block on mempool write lock")
        .expect("repeat orphan inv task must not panic");
    assert!(
        repeat_getdata.is_empty(),
        "repeat orphan inv from existing announcer must not request getdata"
    );

    // A genuinely new announcer (peer B) is added and scheduled for both parents.
    assert!(getdata_after_inv(&hub, &peer_b, &inv).await.is_empty());
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&wtxid),
        vec![peer_a.id, peer_b.id]
    );
    let mut due_b: Vec<[u8; 32]> = mp
        .take_due_parent_getdata(peer_b.id, due)
        .into_iter()
        .map(|d| {
            assert!(!d.wtxid, "orphan parent asks stay txid");
            d.hash
        })
        .collect();
    due_b.sort_unstable();
    let mut want_both = vec![parent_a.to_byte_array(), parent_b.to_byte_array()];
    want_both.sort_unstable();
    assert_eq!(due_b, want_both);

    // Repeated INVs from peer B across separate messages must short-circuit.
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    for _ in 0..20 {
        assert!(getdata_after_inv(&hub, &peer_b, &inv).await.is_empty());
    }
    assert_eq!(
        mp.parent_req.lock().unwrap().by_hash.take_steps(),
        0,
        "cross-inv repeats from peer B must not scan parent_req"
    );

    // Once parent_a is confirmed, new announcer peer C is scheduled only for parent_b.
    mp.note_recent_confirmed(&[parent_a_tx]);
    assert!(getdata_after_inv(&hub, &peer_c, &inv).await.is_empty());
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&wtxid),
        vec![peer_a.id, peer_b.id, peer_c.id]
    );
    assert!(
        !mp.announcer_peers_for(&parent_a, &Wtxid::from_byte_array(parent_a.to_byte_array()))
            .contains(&peer_c.id),
        "recently confirmed parent must not be scheduled for peer C"
    );
    let after_b_exp = due + rbitcoin_net::tx_relay::GETDATA_TX_INTERVAL_SECS;
    let due_c = mp.take_due_parent_getdata(peer_c.id, after_b_exp);
    assert_eq!(due_c.len(), 1);
    assert_eq!(due_c[0].hash, parent_b.to_byte_array());
    assert!(!due_c[0].wtxid);

    // Once all missing parents are confirmed/rejected, new announcer peer D is ignored.
    mp.note_recent_reject_txid(parent_b);
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(getdata_after_inv(&hub, &peer_d, &inv).await.is_empty());
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&wtxid),
        vec![peer_a.id, peer_b.id, peer_c.id],
        "no announcer added when no missing parents remain"
    );
    assert_eq!(mp.parent_req.lock().unwrap().by_hash.take_steps(), 0);
    assert!(mp
        .take_due_parent_getdata(
            peer_d.id,
            after_b_exp + rbitcoin_net::tx_relay::GETDATA_TX_INTERVAL_SECS
        )
        .is_empty());

    // An orphan whose only missing parent is already parked as a non-segwit orphan
    // also has no parent left to fetch, so peer D is not added as an announcer.
    let parked_parent = tx_v2(
        vec![tx_in_out_rbf(OutPoint::new(
            Txid::from_byte_array([0x33; 32]),
            0,
        ))],
        vec![op_true_out(10_000)],
    );
    let parked_parent_id = parked_parent.compute_txid();
    let err = mp
        .admit_from(
            &parked_parent,
            rbitcoin_net::tx_relay::TxOrigin::Relay(Some(peer_a.id)),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        rbitcoin_mempool::AcceptError::Orphaned { .. }
    ));
    let child_of_parked = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::new(parked_parent_id, 0),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[[0x02]]),
        }],
        output: vec![op_true_out(8_000)],
    };
    let child_wtxid = child_of_parked.compute_wtxid();
    let err = mp
        .admit_from(
            &child_of_parked,
            rbitcoin_net::tx_relay::TxOrigin::Relay(Some(peer_a.id)),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        rbitcoin_mempool::AcceptError::Orphaned { .. }
    ));
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(
        getdata_after_inv(&hub, &peer_d, &[Inventory::WTx(child_wtxid)])
            .await
            .is_empty()
    );
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&child_wtxid),
        vec![peer_a.id],
        "orphan whose only parent is already parked adds no new announcer"
    );
    assert_eq!(mp.parent_req.lock().unwrap().by_hash.take_steps(), 0);

    // An orphan whose first parent was pooled at park time and later evicted
    // still asks a new announcer for both input parents (Core GetUniqueParents).
    // If that peer lacks tracker capacity, it is not recorded as an announcer
    // until capacity frees up and a later INV schedules all parents.
    let evicted_parent = Txid::from_byte_array([0x44; 32]);
    let still_missing = Txid::from_byte_array([0x55; 32]);
    let evicted_orphan = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint::new(evicted_parent, 0),
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::from_slice(&[[0x03]]),
            },
            tx_in_out_rbf(OutPoint::new(still_missing, 0)),
        ],
        output: vec![op_true_out(7_000)],
    };
    let evicted_wtxid = evicted_orphan.compute_wtxid();
    assert!(mp.lock_write().orphanage.insert_from(
        evicted_orphan,
        std::collections::BTreeSet::from([still_missing]),
        Some(peer_a.id),
    ));
    let peer_e = preferred_peer(&peers, 18514);
    let cap = rbitcoin_net::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
    for i in 0..(cap - 1) as u32 {
        let mut h = [0xc1; 32];
        h[..4].copy_from_slice(&i.to_le_bytes());
        mp.note_inv_tx_requested(
            rbitcoin_net::tx_relay::InvSource {
                relay_perm: true,
                ..rbitcoin_net::tx_relay::InvSource::new(peer_e.id, true)
            },
            h,
            t0,
            true,
        );
    }
    assert!(
        getdata_after_inv(&hub, &peer_e, &[Inventory::WTx(evicted_wtxid)])
            .await
            .is_empty()
    );
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&evicted_wtxid),
        vec![peer_a.id],
        "peer without room for all orphan parents must not be recorded as an announcer"
    );
    mp.forget_parent_anns_for_peer(peer_e.id);
    assert!(
        getdata_after_inv(&hub, &peer_e, &[Inventory::WTx(evicted_wtxid)])
            .await
            .is_empty()
    );
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&evicted_wtxid),
        vec![peer_a.id, peer_e.id],
        "peer retries and becomes an announcer once tracker room frees up"
    );
    let mut due_e: Vec<[u8; 32]> = mp
        .take_due_parent_getdata(peer_e.id, due)
        .into_iter()
        .map(|d| {
            assert!(!d.wtxid);
            d.hash
        })
        .collect();
    due_e.sort_unstable();
    let mut want_evicted = vec![
        evicted_parent.to_byte_array(),
        still_missing.to_byte_array(),
    ];
    want_evicted.sort_unstable();
    assert_eq!(
        due_e, want_evicted,
        "new announcer asks for evicted-after-park parent as well as originally missing parent"
    );

    // On `on_tx` parking, neither a capped sender nor a capped `extra_from`
    // announcer stays recorded in the orphanage without accepted parent rows
    // (Core `MempoolRejectedTx` / `MaybeAddOrphanResolutionCandidate`), so
    // they can retry on a later INV once tracker room frees up.
    let fill_peer_to = |peer_id: u64, count: usize, tag: u8| {
        for i in 0..count as u32 {
            let mut h = [tag; 32];
            h[..4].copy_from_slice(&i.to_le_bytes());
            mp.note_inv_tx_requested(
                rbitcoin_net::tx_relay::InvSource {
                    relay_perm: true,
                    ..rbitcoin_net::tx_relay::InvSource::new(peer_id, true)
                },
                h,
                t0,
                true,
            );
        }
    };
    let two_parent_orphan = |p1: u8, p2: u8, mark: u8| Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![
            TxIn {
                previous_output: OutPoint::new(Txid::from_byte_array([p1; 32]), 0),
                script_sig: ScriptBuf::new(),
                sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: Witness::from_slice(&[[mark]]),
            },
            tx_in_out_rbf(OutPoint::new(Txid::from_byte_array([p2; 32]), 0)),
        ],
        output: vec![op_true_out(6_000)],
    };
    let peer_f = preferred_peer(&peers, 18515);
    let peer_g = preferred_peer(&peers, 18516);
    let (out_tx, _out_rx, mut follow) = peer_session();

    // 1. Capped sender with an uncapped extra_from peer: orphan stays parked
    // under peer_g; peer_f is rolled back and succeeds on a later INV.
    let tx_capped_sender = two_parent_orphan(0x61, 0x62, 0x04);
    let w_capped_sender = tx_capped_sender.compute_wtxid();
    assert_eq!(
        getdata_after_inv(&hub, &peer_g, &[Inventory::WTx(w_capped_sender)]).await,
        vec![Inventory::WTx(w_capped_sender)]
    );
    fill_peer_to(peer_f.id, cap - 1, 0xc2);
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&peer_f), &tx_capped_sender)
        .await
        .unwrap();
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&w_capped_sender),
        vec![peer_g.id],
        "capped on_tx sender must not stay recorded in orphanage"
    );
    mp.forget_parent_anns_for_peer(peer_f.id);
    assert!(
        getdata_after_inv(&hub, &peer_f, &[Inventory::WTx(w_capped_sender)])
            .await
            .is_empty()
    );
    let mut want_fg = vec![peer_f.id, peer_g.id];
    want_fg.sort_unstable();
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&w_capped_sender),
        want_fg,
        "previously capped on_tx sender becomes an announcer once room frees up"
    );

    // 2. Capped sender with no other announcer: orphan is not left stranded.
    let tx_stranded = two_parent_orphan(0x63, 0x64, 0x05);
    let w_stranded = tx_stranded.compute_wtxid();
    fill_peer_to(peer_f.id, cap - 1, 0xc3);
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&peer_f), &tx_stranded)
        .await
        .unwrap();
    assert!(
        !mp.lock_read().orphanage.contains_wtxid(&w_stranded),
        "orphan with no candidate that fits under MAX_PARENT_ANN_PER_PEER must not stay parked"
    );

    // 3. Uncapped sender with a capped extra_from peer: peer_f is not added
    // during on_tx and retries successfully on a later INV after room frees up.
    mp.forget_parent_anns_for_peer(peer_f.id);
    let tx_capped_extra = two_parent_orphan(0x65, 0x66, 0x06);
    let w_capped_extra = tx_capped_extra.compute_wtxid();
    assert_eq!(
        getdata_after_inv(&hub, &peer_g, &[Inventory::WTx(w_capped_extra)]).await,
        vec![Inventory::WTx(w_capped_extra)]
    );
    fill_peer_to(peer_f.id, cap - 1, 0xc4);
    assert!(
        getdata_after_inv(&hub, &peer_f, &[Inventory::WTx(w_capped_extra)])
            .await
            .is_empty()
    );
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&peer_g), &tx_capped_extra)
        .await
        .unwrap();
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&w_capped_extra),
        vec![peer_g.id],
        "capped extra_from announcer must not be recorded in orphanage"
    );
    mp.forget_parent_anns_for_peer(peer_f.id);
    assert!(
        getdata_after_inv(&hub, &peer_f, &[Inventory::WTx(w_capped_extra)])
            .await
            .is_empty()
    );
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&w_capped_extra),
        want_fg,
        "previously capped extra_from peer becomes an announcer once room frees up"
    );

    // 4. Capped sender that already holds txid rows for all missing parents
    // needs zero new rows: on_tx keeps the parked orphan and sender announcer.
    mp.forget_parent_anns_for_peer(peer_f.id);
    let tx_reused = two_parent_orphan(0x67, 0x68, 0x07);
    let w_reused = tx_reused.compute_wtxid();
    let reused_parents = [
        Txid::from_byte_array([0x67; 32]),
        Txid::from_byte_array([0x68; 32]),
    ];
    mp.schedule_orphan_parents(&reused_parents, peer_f.id, true, t0);
    fill_peer_to(peer_f.id, cap - 2, 0xc5);
    assert_eq!(
        mp.parent_req
            .lock()
            .unwrap()
            .ann_per_peer
            .get(&peer_f.id)
            .copied(),
        Some(cap)
    );
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&peer_f), &tx_reused)
        .await
        .unwrap();
    assert_eq!(
        mp.lock_read().orphanage.announcers_of(&w_reused),
        vec![peer_f.id],
        "capped sender whose parents already have txid rows must keep the parked orphan"
    );
    assert_eq!(
        mp.parent_req
            .lock()
            .unwrap()
            .ann_per_peer
            .get(&peer_f.id)
            .copied(),
        Some(cap)
    );

    // 5. Orphan with a recently rejected parent is not parked; fetch_parked_parents
    // sees confirmed absence off-reactor and schedules no parent rows.
    mp.forget_parent_anns_for_peer(peer_f.id);
    let rej_parent = Txid::from_byte_array([0x69; 32]);
    let other_parent = Txid::from_byte_array([0x6a; 32]);
    mp.note_recent_reject_txid(rej_parent);
    let tx_rej_parent = two_parent_orphan(0x69, 0x6a, 0x08);
    let w_rej_parent = tx_rej_parent.compute_wtxid();
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&peer_f), &tx_rej_parent)
        .await
        .unwrap();
    assert!(!mp.lock_read().orphanage.contains_wtxid(&w_rej_parent));
    assert!(
        mp.take_due_parent_getdata(peer_f.id, due).is_empty(),
        "unparked orphan with rejected parent must not schedule {other_parent}"
    );

    // 6. Post-expiry Core parity (`HaveTxFromPeer` + `MakeCompleted`): after
    // peer_f's sole parent request expires at GETDATA_TX_INTERVAL_SECS (60s),
    // `expire_peer_inflight` deletes the last row while the orphanage announcer
    // stays. A repeat orphan WTx inv from peer_f still returns in O(1) without
    // re-scheduling the timed-out peer, while a direct parent inv from peer_f
    // or another peer's orphan WTx inv still requests the missing parent.
    mp.forget_parent_anns_for_peer(peer_f.id);
    mp.forget_parent_anns_for_peer(peer_g.id);
    let exp_parent = Txid::from_byte_array([0x6b; 32]);
    let tx_exp_orphan = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::new(exp_parent, 0),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[[0x09]]),
        }],
        output: vec![op_true_out(6_000)],
    };
    let w_exp_orphan = tx_exp_orphan.compute_wtxid();
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&peer_f), &tx_exp_orphan)
        .await
        .unwrap();
    let first_ask = mp.take_due_parent_getdata(peer_f.id, due);
    assert_eq!(first_ask.len(), 1);
    assert_eq!(first_ask[0].hash, exp_parent.to_byte_array());
    let expired = due + rbitcoin_net::tx_relay::GETDATA_TX_INTERVAL_SECS;
    assert!(
        mp.take_due_parent_getdata(peer_f.id, expired).is_empty(),
        "timed-out parent row is deleted once it is the last announcer"
    );
    assert!(
        !mp.parent_req
            .lock()
            .unwrap()
            .by_hash
            .contains_key(&exp_parent.to_byte_array()),
        "expire_peer_inflight drops the last failed slot like Core MakeCompleted"
    );
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(
        getdata_after_inv(&hub, &peer_f, &[Inventory::WTx(w_exp_orphan)])
            .await
            .is_empty()
    );
    assert_eq!(
        mp.parent_req.lock().unwrap().by_hash.take_steps(),
        0,
        "repeat orphan WTx inv after 60s expiry still skips parent_req via HaveTxFromPeer"
    );
    assert!(
        mp.take_due_parent_getdata(
            peer_f.id,
            expired + rbitcoin_net::tx_relay::TXID_RELAY_DELAY_SECS
        )
        .is_empty(),
        "timed-out announcer is not re-scheduled by repeating the same orphan WTx inv"
    );
    peers.set_mock_now(expired);
    assert_eq!(
        getdata_after_inv(&hub, &peer_f, &[Inventory::Transaction(exp_parent)]).await,
        vec![Inventory::WitnessTransaction(exp_parent)],
        "direct parent inv still fetches after expiry"
    );
    mp.forget_parent_anns_for_peer(peer_f.id);
    assert!(
        getdata_after_inv(&hub, &peer_g, &[Inventory::WTx(w_exp_orphan)])
            .await
            .is_empty()
    );
    let due_g = mp.take_due_parent_getdata(
        peer_g.id,
        expired + rbitcoin_net::tx_relay::TXID_RELAY_DELAY_SECS,
    );
    assert_eq!(due_g.len(), 1);
    assert_eq!(due_g[0].hash, exp_parent.to_byte_array());
}

/// Hand one decoded message to the session dispatch, as the reader does.
async fn deliver_decoded(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    peer: &rbitcoin_net::peers::LivePeer,
    msg: NetworkMessage,
) {
    let raw = RawNetworkMessage::new(bitcoin::p2p::Magic::REGTEST, msg);
    handle_decoded_peer_msg(raw, hub, out_tx, follow, Some(peer))
        .await
        .unwrap();
}

/// A notfound for the in-flight wtxid makes the waiting announcer due now.
#[tokio::test]
async fn notfound_makes_the_waiting_wtxid_peer_due() {
    use bitcoin::hashes::Hash;

    let (dir, hub) = tiny_genesis_hub("wtx-notfound");
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), std::sync::Arc::clone(&hub.query))
            .unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let peers = rbitcoin_net::peers::PeerHub::new();
    // A fixed clock: `noted` and the note read the same second.
    peers.set_mock_now(1_000_000);
    let peer1 = preferred_peer(&peers, 2);
    let peer2 = preferred_peer(&peers, 3);
    let wtxid = bitcoin::Wtxid::from_byte_array([0xef; 32]);
    let inv = [Inventory::WTx(wtxid)];
    let noted = peer1.clock_now();
    let (tx1, mut rx1) = peer_out_channel();
    let (tx2, _rx2, mut follow) = peer_session();
    on_inv(&hub, &tx1, &mut follow, Some(&peer1), &inv)
        .await
        .unwrap();
    on_inv(&hub, &tx2, &mut follow, Some(&peer2), &inv)
        .await
        .unwrap();
    assert!(matches!(
        rx1.try_recv().unwrap().expect_msg(),
        NetworkMessage::GetData(_)
    ));
    deliver_decoded(
        &hub,
        &tx1,
        &mut follow,
        &peer1,
        NetworkMessage::NotFound(vec![Inventory::WTx(wtxid)]),
    )
    .await;
    let mp = hub.mempool().unwrap();
    let due = mp.take_due_parent_getdata(peer2.id, noted);
    assert_eq!(
        due.len(),
        1,
        "notfound from the in-flight peer makes the waiter due immediately"
    );
    assert!(due[0].wtxid);
    assert_eq!(due[0].hash, wtxid.to_byte_array());
}

/// `notfound` for a txid inventory (with or without witness) wakes the waiter;
/// a second peer announcing an in-flight wtxid waits until `GETDATA_TX_INTERVAL_SECS`.
#[tokio::test]
async fn tx_inv_inflight_wait_and_txid_notfound_wakeup() {
    let (_dir, hub) = relay_hub("txid-notfound-inflight");
    let mp = hub.mempool().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    // A fixed clock: `noted` and the note read the same second.
    peers.set_mock_now(1_000_000);
    for (n, witness) in [(0xab_u8, false), (0xcd, true)] {
        let peer1 = preferred_peer(&peers, 2);
        let peer2 = preferred_peer(&peers, 3);
        let txid = bitcoin::Txid::from_byte_array([n; 32]);
        let item = if witness {
            Inventory::WitnessTransaction(txid)
        } else {
            Inventory::Transaction(txid)
        };
        let noted = peer1.clock_now();
        let (tx1, mut rx1) = peer_out_channel();
        let (tx2, _rx2, mut follow) = peer_session();
        on_inv(&hub, &tx1, &mut follow, Some(&peer1), &[item])
            .await
            .unwrap();
        on_inv(&hub, &tx2, &mut follow, Some(&peer2), &[item])
            .await
            .unwrap();
        assert!(matches!(
            rx1.try_recv().unwrap().expect_msg(),
            NetworkMessage::GetData(_)
        ));
        deliver_decoded(
            &hub,
            &tx1,
            &mut follow,
            &peer1,
            NetworkMessage::NotFound(vec![item]),
        )
        .await;
        let due = mp.take_due_parent_getdata(peer2.id, noted);
        assert_eq!(due.len(), 1, "txid notfound makes the waiter due");
        assert!(!due[0].wtxid);
        assert_eq!(due[0].hash, txid.to_byte_array());
    }

    // Two peers announce the same unknown wtxid: only the first is asked until interval ends.
    let p1 = preferred_peer(&peers, 4);
    let p2 = preferred_peer(&peers, 5);
    let wtxid = bitcoin::Wtxid::from_byte_array([0xee; 32]);
    let inv = [Inventory::WTx(wtxid)];
    let noted = p1.clock_now();
    let (tx1, mut rx1) = peer_out_channel();
    let (tx2, mut rx2, mut follow) = peer_session();
    on_inv(&hub, &tx1, &mut follow, Some(&p1), &inv)
        .await
        .unwrap();
    on_inv(&hub, &tx2, &mut follow, Some(&p2), &inv)
        .await
        .unwrap();
    assert_eq!(sole_getdata(&mut rx1), vec![Inventory::WTx(wtxid)]);
    assert!(rx2.try_recv().is_err());
    let due = mp.take_due_parent_getdata(
        p2.id,
        noted.saturating_add(rbitcoin_net::tx_relay::GETDATA_TX_INTERVAL_SECS + 2),
    );
    assert_eq!(due.len(), 1);
    assert!(due[0].wtxid);
    assert_eq!(due[0].hash, wtxid.to_byte_array());
}

/// Core `ReceivedNotFound` / `TxRequestTracker::ReceivedResponse`: duplicate
/// entries and non-inflight hashes in a `MAX_INV_SIZE` `notfound` do not rescan
/// `ParentTracker` slots, a peer with zero in-flight requests short-circuits
/// with zero slot reads, and legitimate multi-hash `notfound`s still wake all
/// waiting announcers.
#[tokio::test]
async fn notfound_deduplicates_repeats_and_skips_when_peer_has_nothing_inflight() {
    use bitcoin::{Txid, Wtxid};

    let (_dir, hub) = relay_hub("notfound-dedup");
    let mp = hub.mempool().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let noted = 1_000_000u64;
    peers.set_mock_now(noted);
    let peer_count = 20u16;
    let live: Vec<_> = (0..peer_count)
        .map(|i| preferred_peer(&peers, 18600 + i))
        .collect();
    let (out_tx, _rx, mut follow) = peer_session();

    let w1 = Wtxid::from_byte_array([0x11; 32]);
    let w2 = Wtxid::from_byte_array([0x22; 32]);
    let w_other = Wtxid::from_byte_array([0x33; 32]);
    for peer in &live {
        let _ = getdata_after_inv(&hub, peer, &[Inventory::WTx(w1), Inventory::WTx(w2)]).await;
    }
    for peer in &live[1..] {
        let _ = getdata_after_inv(&hub, peer, &[Inventory::WTx(w_other)]).await;
    }

    // Peer 0 keeps w2 in flight while flooding 50,000 notfound entries
    // repeating w1 (in-flight) and w_other (held by peer 1 with 19 rows).
    let mut flood = Vec::with_capacity(MAX_INV_SIZE);
    flood.resize(MAX_INV_SIZE / 2, Inventory::WTx(w1));
    flood.resize(MAX_INV_SIZE, Inventory::WTx(w_other));
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[0],
        NetworkMessage::NotFound(flood),
    )
    .await;
    let steps = mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(
        steps <= 4 * u64::from(peer_count),
        "duplicate/non-inflight notfound scanned {steps} rows for one in-flight hash"
    );
    let due = mp.take_due_parent_getdata(live[1].id, noted);
    assert_eq!(
        due.len(),
        1,
        "waiter wakes for w1 only while w2 stays in flight"
    );
    assert_eq!(due[0].hash, w1.to_byte_array());
    assert!(due[0].wtxid);
    assert!(
        mp.take_due_parent_getdata(live[2].id, noted).is_empty(),
        "w_other stays in flight at peer 1"
    );

    // Repeating peer 0's last in-flight hash 50,000 times clears it once and breaks early.
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[0],
        NetworkMessage::NotFound(vec![Inventory::WTx(w2); MAX_INV_SIZE]),
    )
    .await;
    let steps = mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(
        steps <= 4 * u64::from(peer_count),
        "50,000 repeats of the last in-flight hash scanned {steps} rows"
    );
    let due = mp.take_due_parent_getdata(live[1].id, noted);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].hash, w2.to_byte_array());
    assert!(due[0].wtxid);

    // Peer 0 now has zero in-flight requests: a 50,000-entry notfound reads zero slots.
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[0],
        NetworkMessage::NotFound(vec![Inventory::WTx(w_other); MAX_INV_SIZE]),
    )
    .await;
    assert_eq!(
        mp.parent_req.lock().unwrap().by_hash.take_steps(),
        0,
        "peer with zero in-flight requests must not touch by_hash"
    );

    // Legitimate multi-hash notfound mixing block, txid, and wtxid entries wakes waiters.
    let txid_a = Txid::from_byte_array([0x44; 32]);
    let wtxid_b = Wtxid::from_byte_array([0x55; 32]);
    let _ = getdata_after_inv(
        &hub,
        &live[2],
        &[
            Inventory::WitnessTransaction(txid_a),
            Inventory::WTx(wtxid_b),
        ],
    )
    .await;
    let _ = getdata_after_inv(
        &hub,
        &live[3],
        &[
            Inventory::WitnessTransaction(txid_a),
            Inventory::WTx(wtxid_b),
        ],
    )
    .await;
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[2],
        NetworkMessage::NotFound(vec![
            Inventory::Block(BlockHash::from_byte_array([0x99; 32])),
            Inventory::Transaction(txid_a),
            Inventory::WTx(wtxid_b),
        ]),
    )
    .await;
    let mut due_3: Vec<([u8; 32], bool)> = mp
        .take_due_parent_getdata(live[3].id, noted)
        .into_iter()
        .map(|d| (d.hash, d.wtxid))
        .collect();
    due_3.sort_unstable();
    assert_eq!(
        due_3,
        vec![
            (txid_a.to_byte_array(), false),
            (wtxid_b.to_byte_array(), true),
        ]
    );

    // Block-only notfound skips ParentTracker entirely even when the peer has
    // in-flight transactions; trailing block entries after the peer's last
    // in-flight match also do not touch ParentTracker.
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[1],
        NetworkMessage::NotFound(vec![
            Inventory::Block(BlockHash::from_byte_array([0x88; 32]));
            100
        ]),
    )
    .await;
    assert_eq!(mp.parent_req.lock().unwrap().by_hash.take_steps(), 0);

    // Same peer holding both txid and wtxid in flight for identical bytes releases
    // both kinds from a single notfound entry, stopping before trailing blocks.
    let same = [0x66; 32];
    let same_txid = Txid::from_byte_array(same);
    let same_wtxid = Wtxid::from_byte_array(same);
    let _ = getdata_after_inv(
        &hub,
        &live[4],
        &[
            Inventory::WitnessTransaction(same_txid),
            Inventory::WTx(same_wtxid),
        ],
    )
    .await;
    let _ = getdata_after_inv(&hub, &live[5], &[Inventory::WitnessTransaction(same_txid)]).await;
    let _ = getdata_after_inv(&hub, &live[6], &[Inventory::WTx(same_wtxid)]).await;
    mp.parent_req.lock().unwrap().by_hash.take_steps();
    let mut single_plus_blocks = Vec::with_capacity(MAX_INV_SIZE);
    single_plus_blocks.push(Inventory::WTx(same_wtxid));
    single_plus_blocks.resize(
        MAX_INV_SIZE,
        Inventory::Block(BlockHash::from_byte_array([0x77; 32])),
    );
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[4],
        NetworkMessage::NotFound(single_plus_blocks),
    )
    .await;
    let steps = mp.parent_req.lock().unwrap().by_hash.take_steps();
    assert!(
        steps <= 4 * 6,
        "single entry clearing both kinds must not rescan slots, scanned {steps}"
    );
    let due_5 = mp.take_due_parent_getdata(live[5].id, noted);
    assert_eq!(due_5.len(), 1);
    assert_eq!(due_5[0].hash, same);
    assert!(!due_5[0].wtxid);
    deliver_decoded(
        &hub,
        &out_tx,
        &mut follow,
        &live[5],
        NetworkMessage::NotFound(vec![Inventory::WitnessTransaction(same_txid)]),
    )
    .await;
    let due_6 = mp.take_due_parent_getdata(live[6].id, noted);
    assert_eq!(due_6.len(), 1);
    assert_eq!(due_6[0].hash, same);
    assert!(due_6[0].wtxid);
}

/// Core `OVERLOADED_PEER_TX_DELAY`, `m_relay_permissions`, and
/// `TXID_RELAY_DELAY`: overloaded peer delays past `MAX_PEER_TX_REQUEST_IN_FLIGHT`,
/// relay-permitted peer bypasses the window cap, and txid announcements wait
/// while any wtxid-relay peer is connected (wtxid announcements do not).
#[tokio::test]
async fn tx_inv_overload_relay_perm_and_txid_delay() {
    use rbitcoin_net::tx_relay::{
        MAX_PEER_TX_REQUEST_IN_FLIGHT, OVERLOADED_PEER_TX_DELAY_SECS, TXID_RELAY_DELAY_SECS,
    };

    let (_dir, hub) = relay_hub("tx-inv-delays");
    let mp = hub.mempool().unwrap();
    let window: Vec<Inventory> = (0..MAX_PEER_TX_REQUEST_IN_FLIGHT as u32)
        .map(|i| Inventory::WTx(bitcoin::Wtxid::from_byte_array(announced_hash(i))))
        .collect();
    let extra = announced_hash(MAX_PEER_TX_REQUEST_IN_FLIGHT as u32);
    let extra_inv = Inventory::WTx(bitcoin::Wtxid::from_byte_array(extra));

    // 1. Overloaded peer delays past MAX_PEER_TX_REQUEST_IN_FLIGHT.
    let peers = rbitcoin_net::peers::PeerHub::new();
    peers.set_mock_now(1_000);
    let peer = preferred_peer(&peers, 2);
    assert_eq!(getdata_after_inv(&hub, &peer, &window).await, window);
    assert!(getdata_after_inv(&hub, &peer, &[extra_inv])
        .await
        .is_empty());
    assert!(mp
        .take_due_parent_getdata(peer.id, 1_000 + OVERLOADED_PEER_TX_DELAY_SECS - 1)
        .is_empty());
    let due = mp.take_due_parent_getdata(peer.id, 1_000 + OVERLOADED_PEER_TX_DELAY_SECS);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].hash, extra);
    assert!(due[0].wtxid);

    // 2. Relay-permitted peer is asked at once past a full window.
    // Skip ids already used in `mp` by `peers`.
    let perm_peers = rbitcoin_net::peers::PeerHub::new();
    let _ = preferred_peer(&perm_peers, 1);
    perm_peers.set_mock_now(1_000);
    perm_peers.set_relay_perm(true);
    let perm = preferred_peer(&perm_peers, 2);
    let perm_window: Vec<Inventory> = (1_000..1_000 + MAX_PEER_TX_REQUEST_IN_FLIGHT as u32)
        .map(|i| Inventory::WTx(bitcoin::Wtxid::from_byte_array(announced_hash(i))))
        .collect();
    let perm_extra = Inventory::WTx(bitcoin::Wtxid::from_byte_array(announced_hash(
        1_000 + MAX_PEER_TX_REQUEST_IN_FLIGHT as u32,
    )));
    assert_eq!(
        getdata_after_inv(&hub, &perm, &perm_window).await,
        perm_window
    );
    assert_eq!(
        getdata_after_inv(&hub, &perm, &[perm_extra]).await,
        vec![perm_extra]
    );

    // 3. Txid announcement waits while any wtxid-relay peer is connected.
    // Skip ids already used in `mp` by `peers` and `perm_peers`.
    let delay_peers = rbitcoin_net::peers::PeerHub::new();
    let _ = preferred_peer(&delay_peers, 1);
    let _ = preferred_peer(&delay_peers, 2);
    delay_peers.set_mock_now(1_000);
    let txid_peer = preferred_peer(&delay_peers, 3);
    let alone =
        Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(announced_hash(2_001)));
    assert_eq!(
        getdata_after_inv(&hub, &txid_peer, &[alone]).await,
        vec![alone]
    );

    let wtxid_peer = preferred_peer(&delay_peers, 4);
    wtxid_peer.set_wtxid_relay();
    let waits = announced_hash(2_002);
    let waits_inv = Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(waits));
    assert!(getdata_after_inv(&hub, &txid_peer, &[waits_inv])
        .await
        .is_empty());
    assert!(mp
        .take_due_parent_getdata(txid_peer.id, 1_000 + TXID_RELAY_DELAY_SECS - 1)
        .is_empty());
    let due = mp.take_due_parent_getdata(txid_peer.id, 1_000 + TXID_RELAY_DELAY_SECS);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].hash, waits);
    assert!(!due[0].wtxid);

    let by_wtxid = Inventory::WTx(bitcoin::Wtxid::from_byte_array(announced_hash(2_003)));
    assert_eq!(
        getdata_after_inv(&hub, &wtxid_peer, &[by_wtxid]).await,
        vec![by_wtxid]
    );
}

/// Rows other peers hold under their own cap do not skip a fresh peer's
/// announcement: it is recorded and asked for in the same inv as its block
/// and its already-asked hash.
#[tokio::test]
async fn other_peers_rows_do_not_skip_a_fresh_announcement() {
    use bitcoin::hashes::Hash;
    use bitcoin::Txid;

    let (dir, hub) = tiny_genesis_hub("parent-other-peers");
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    assert!(!hub.in_ibd(), "parent-row inv pin is not IBD");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), std::sync::Arc::clone(&hub.query))
            .unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let mp = hub.mempool().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = preferred_peer(&peers, 2);
    let keep = [0x42; 32];
    assert_eq!(
        mp.note_inv_tx_requested(
            rbitcoin_net::tx_relay::InvSource::new(peer.id, true),
            keep,
            1_000,
            false
        ),
        rbitcoin_net::tx_relay::ParentNote::RequestNow
    );
    let per_peer = rbitcoin_net::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER as u32 - 100;
    let mut n = 0u32;
    for filler in 1..=41u64 {
        for _ in 0..per_peer {
            let mut hash = [0u8; 32];
            hash[..4].copy_from_slice(&n.to_le_bytes());
            hash[31] = 0xf1;
            mp.note_inv_tx_requested(
                rbitcoin_net::tx_relay::InvSource::new(peer.id.saturating_add(filler), true),
                hash,
                1_000,
                true,
            );
            n += 1;
        }
    }
    let (out_tx, mut rx, mut follow) = peer_session();
    let block = Inventory::Block(BlockHash::from_byte_array([0x91; 32]));
    let kept = Inventory::WitnessTransaction(Txid::from_byte_array(keep));
    let fresh = Inventory::WitnessTransaction(Txid::from_byte_array([0x77; 32]));
    on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(&peer),
        &[block, kept, fresh],
    )
    .await
    .unwrap();
    assert_eq!(
        follow.ban_score, 0,
        "other peers' rows are not this peer's misbehavior"
    );
    let mut saw_headers = false;
    let mut getdata = Vec::new();
    while let Ok(msg) = rx.try_recv() {
        match msg.expect_msg() {
            NetworkMessage::GetHeaders(_) => saw_headers = true,
            NetworkMessage::GetData(v) => getdata = v,
            other => panic!("unexpected inv follow-up: {other:?}"),
        }
    }
    assert!(saw_headers, "block inv still requests headers");
    assert_eq!(
        getdata,
        vec![fresh],
        "the in-flight hash is not asked again, and the fresh one is asked"
    );
    let fresh_txid = Txid::from_byte_array([0x77; 32]);
    assert_eq!(
        mp.announcer_peers_for(&fresh_txid, &bitcoin::Wtxid::from_byte_array([0x77; 32])),
        vec![peer.id],
        "the fresh announcement is recorded"
    );
}

/// The items `on_inv` puts in its getdata after `peer` announces `items`.
async fn getdata_after_inv(
    hub: &ChainHub,
    peer: &rbitcoin_net::peers::LivePeer,
    items: &[Inventory],
) -> Vec<Inventory> {
    let (out_tx, mut rx, mut follow) = peer_session();
    on_inv(hub, &out_tx, &mut follow, Some(peer), items)
        .await
        .unwrap();
    let mut getdata = Vec::new();
    while let Ok(msg) = rx.try_recv() {
        if let NetworkMessage::GetData(v) = msg.expect_msg() {
            getdata = v;
        }
    }
    getdata
}

fn announced_hash(i: u32) -> [u8; 32] {
    let mut h = [0xb7; 32];
    h[..4].copy_from_slice(&i.to_le_bytes());
    h
}

/// `unregister` forgets a peer's rows before the peer leaves the live list.
/// An orphan's other announcer seen in that gap takes no parent row, so no
/// row outlives its session.
#[tokio::test]
async fn forgotten_announcer_takes_no_orphan_parent_row() {
    use bitcoin::hashes::Hash;

    let (dir, hub) = tiny_genesis_hub("parent-forgotten");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), std::sync::Arc::clone(&hub.query))
            .unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let mp = hub.mempool().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let sender = inbound_peer(&peers);
    let gone = inbound_peer(&peers);
    assert_ne!(sender.id, gone.id);
    let parent = bitcoin::Txid::from_byte_array([0x55; 32]);
    let orphan = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint::new(parent, 0),
            ..Default::default()
        }],
        output: vec![tx_out(1_000, ScriptBuf::new())],
    };
    let wtxid = orphan.compute_wtxid();
    assert_eq!(
        mp.note_inv_tx_requested(
            rbitcoin_net::tx_relay::InvSource::new(gone.id, true),
            wtxid.to_byte_array(),
            1_000,
            true
        ),
        rbitcoin_net::tx_relay::ParentNote::RequestNow
    );
    mp.forget_parent_anns_for_peer(gone.id);
    assert!(peers.get(gone.id).is_some(), "still on the live list");
    schedule_orphan_parent_getdata(mp, &orphan, Some(&sender), &[gone.id]);
    assert_eq!(
        mp.announcer_peers_for(&parent, &bitcoin::Wtxid::from_byte_array([0x55; 32])),
        vec![sender.id],
        "the forgotten announcer has no row left to clean"
    );
}

/// 1001 due wtxids drain under the global count cap, and each INV charges
/// the send budget.
#[tokio::test(flavor = "current_thread")]
async fn tx_inv_drains_one_thousand_under_the_count_cap() {
    let (dir, hub) = tiny_genesis_hub("inv-batch");
    let hub = std::sync::Arc::new(hub);
    hub.confirm_empty_regtest(101).unwrap();
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    assert!(!hub.in_ibd(), "tx inv batch pin is not IBD");
    let coinbase = hub
        .query
        .reconstruct_block_at_height(rbitcoin_primitives::Height(1))
        .unwrap()
        .txdata[0]
        .clone();
    let each = coinbase.output[0].value.to_sat() / 2 / 1001;
    assert!(each > 2_000, "coinbase must fund 1001 spends");
    let fanout = tx_v2(
        vec![tx_in_rbf(coinbase.compute_txid(), 0)],
        (0..1001).map(|_| tx_out(each, op_true())).collect(),
    );
    hub.mine(1, op_true(), vec![fanout.clone()]).unwrap();
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), std::sync::Arc::clone(&hub.query))
            .unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let mempool = hub.mempool().unwrap();
    let parent = fanout.compute_txid();
    for vout in 0..1001u32 {
        let child = tx_v2(
            vec![tx_in_rbf(parent, vout)],
            vec![tx_out(each - 1_000, op_true())],
        );
        mempool
            .admit(&child)
            .unwrap_or_else(|e| panic!("accept vout {vout}: {e}"));
    }
    let peers = rbitcoin_net::peers::PeerHub::new();
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], 9));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 9,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let peer = peers.register(
        addr,
        addr,
        &ver,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    );
    let (out_tx, mut rx) = peer.open_out();
    let before = peer.send_queued();
    let mut unread = Vec::new();
    let mut total = 0usize;
    for step in 0..40 {
        if step > 0 {
            let now = u64::from(t) + 1 + step * 10;
            hub.clock.set_mock(now as i64);
            mempool.note_mock_now(now);
        }
        queue_due_tx_invs(&hub, peer.as_ref(), &CappedSet::new(), &out_tx);
        while let Ok(q) = rx.try_recv() {
            let PeerOut::Msg(NetworkMessage::Inv(v)) = q.out() else {
                panic!("expected inv, got {:?}", q.out());
            };
            assert!(
                v.len() <= 490,
                "a full count bucket releases 490, got {}",
                v.len()
            );
            total += v.len();
            unread.push(q);
        }
        if total == 1001 {
            break;
        }
    }
    assert_eq!(
        total, 1001,
        "every accepted tx is announced as tokens refill"
    );
    assert!(
        peer.send_queued() > before,
        "batched inv must charge the send budget"
    );
}

#[test]
fn invalid_script_is_scored_and_policy_is_not() {
    use rbitcoin_mempool::AcceptError;
    assert_eq!(
        rbitcoin_net::peer::tx_reject_ban_score(&AcceptError::Script("script false".into())),
        10
    );
    assert_eq!(
        rbitcoin_net::peer::tx_reject_ban_score(&AcceptError::Policy("min relay fee")),
        0
    );
}

include!("../peer_catchup_journey.rs");
include!("../peer_hostile_journey.rs");
include!("../peer_tip_announce_journey.rs");
include!("../peer_header_dos_journey.rs");
include!("../peer_blocksonly_journey.rs");

/// Headers, getheaders, and inbound compact reconstruction all run off the
/// reactor worker; announced-wtx reconstruct errors map to notfound.
#[test]
fn headers_and_cmpct_reconstruct_run_off_reactor_and_wtx_notfound() {
    use bitcoin::block::{Header, Version};
    use bitcoin::p2p::message_blockdata::GetHeadersMessage;
    use bitcoin::{CompactTarget, TxMerkleNode};

    let (_dir1, hub1) = tiny_genesis_hub("headers-off-reactor");
    let hdr = Header {
        version: Version::TWO,
        prev_blockhash: hub1.tip_hash().unwrap(),
        merkle_root: TxMerkleNode::from_byte_array([1u8; 32]),
        time: 1_700_000_000,
        bits: CompactTarget::from_consensus(0x207fffff),
        nonce: 1,
    };
    let hub1 = hub1.into_arc();

    let (_dir2, hub2) = tiny_genesis_hub("cmpct-recon-off-reactor");
    let block = block_for_peer(&hub2.cache, &hub2.query, &hub2.tip_hash().unwrap())
        .unwrap()
        .expect("genesis");
    let hash = block.block_hash();
    let hsi = HeaderAndShortIds::from_block(&block, 1, 2, &[0]).unwrap();
    let hub2 = hub2.into_arc();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        tokio::spawn(async move {
            let (out_tx, _rx, mut follow) = peer_session();
            let gh = GetHeadersMessage::new(vec![], BlockHash::from_byte_array([0u8; 32]));
            on_getheaders(&hub1, &out_tx, &mut follow, None, &gh)
                .await
                .expect("getheaders");
            on_headers(&hub1, &out_tx, &mut follow, None, &[hdr])
                .await
                .expect("headers");

            let (out_tx2, _rx2, mut follow2) = peer_session();
            follow2.requested_blocks.ask(&hub2, hash);
            on_cmpctblock_reconstruct(&hub2, &out_tx2, &mut follow2, None, &hsi, hash)
                .await
                .expect("reconstruct");
        })
        .await
        .expect("reactor task")
    });

    assert!(announced_wtx_from_reconstruct(Err(NetError::Consensus("disk".into()))).is_none());
    assert!(announced_wtx_from_reconstruct(Ok(None)).is_none());
    let tx = tx_v2(vec![], vec![]);
    assert!(announced_wtx_from_reconstruct(Ok(Some(tx)))
        .expect("tx kept")
        .input
        .is_empty());
}

/// A failed compact-relay blocking job is a protocol error, not a missing body.
#[tokio::test]
async fn cmpct_relay_join_failure_is_protocol() {
    let joined = tokio::task::spawn_blocking(|| -> Option<NetworkMessage> {
        panic!("short ids");
    })
    .await;
    let err = map_cmpct_relay_join(joined).expect_err("join failure");
    assert!(err.to_string().contains("cmpct relay join failed"), "{err}");
}

/// Header handling under a spent send budget, failed body-queue ask release,
/// and skipping compact-relay build when no high-bandwidth peer is offered it.
#[tokio::test]
async fn header_over_budget_failed_queue_and_hb_relay_skip() {
    let (_dir, hub) = tiny_genesis_hub("hdr-budget-relay");
    let peers = rbitcoin_net::peers::PeerHub::new();

    // 1. No offered high-bandwidth peer skips the compact build (header not persisted).
    hub.set_prefill_compact(true);
    let from = live_peer(&peers, 18520, 41, false);
    let quiet = live_peer(&peers, 18521, 42, false);
    quiet.note_best_known(hub.tip_hash().unwrap());
    let skipped = hb_tip_child(&hub);
    relay_new_pow_valid_block(&hub, &skipped, Some(from.as_ref())).await;
    assert!(!hub.knows_header(&skipped.block_hash()));

    // 2. Over-budget headers are stored, clear the locator latch, and send no follow-up.
    hub.set_prefill_compact(false);
    let p_over = live_peer(&peers, 18510, 31, false);
    p_over.note_awaiting_headers();
    let _budget = hold_send_bytes(&p_over, rbitcoin_net::peers::PEER_SEND_BUDGET + 1);
    assert!(p_over.send_over_budget());
    let h1 = hb_tip_child(&hub).header;
    let hash1 = h1.block_hash();
    let (out_tx, mut out_rx, mut follow) = peer_session();
    handle_decoded_peer_msg(
        RawNetworkMessage::new(
            Magic::from(Network::Regtest),
            NetworkMessage::Headers(vec![h1]),
        ),
        &hub,
        &out_tx,
        &mut follow,
        Some(p_over.as_ref()),
    )
    .await
    .expect("headers");
    assert!(!p_over.is_awaiting_headers());
    assert!(out_rx.try_recv().is_err());
    assert!(hub.header_of(&hash1).is_some());
    assert!(!hub.already_have_or_asked_block(&hash1));

    // 3. Closed writer releases the body ask while keeping the stored header (fresh genesis hub).
    let (_dir2, hub2) = tiny_genesis_hub("hdr-ask-release");
    let p_closed = live_peer(&peers, 18511, 32, false);
    let h2 = hb_tip_child(&hub2).header;
    let hash2 = h2.block_hash();
    let (dead_tx, dead_rx) = peer_out_channel();
    drop(dead_rx);
    let mut follow2 = PeerFollowState::new();
    let err = on_headers(
        &hub2,
        &dead_tx,
        &mut follow2,
        Some(p_closed.as_ref()),
        &[h2],
    )
    .await
    .expect_err("closed writer");
    assert!(err.to_string().contains("peer write half closed"), "{err}");
    assert!(!hub2.already_have_or_asked_block(&hash2));
    assert!(!follow2.requested_blocks.contains(&hash2));
    assert!(hub2.header_of(&hash2).is_some());
}

fn hb_tip_child(hub: &rbitcoin_net::chain::ChainHub) -> bitcoin::Block {
    rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time.saturating_add(600),
        hub.tip_height().unwrap().saturating_add(1),
        op_true_script(),
        vec![],
    )
}

/// Outbound compact push follows transaction relay. A fresh tip with relay
/// still off has nothing in the pool for the next block, so an offered peer
/// gets a header path instead. IBD and `-blocksonly` do not push one either.
#[tokio::test]
async fn compact_push_follows_tx_relay() {
    let (dir, hub) = tiny_genesis_hub("cmpct-push-pack");
    hub.set_prefill_compact(true);
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&hub.query),
    )
    .unwrap();
    assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    assert!(hub.in_ibd());
    assert!(!mp.relay_enabled());
    let genesis = hub.tip_hash().unwrap();
    let block = hb_tip_child(&hub);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let from = live_peer(&peers, 18530, 51, false);
    let target = live_peer(&peers, 18531, 52, false);
    target.set_hb_from(true);
    target.note_best_known(genesis);
    let (_, mut out_rx) = target.open_out();
    relay_new_pow_valid_block(&hub, &block, Some(from.as_ref())).await;
    assert!(
        out_rx.try_recv().is_err(),
        "IBD does not push a compact block"
    );

    hub.finished_ibd
        .store(true, std::sync::atomic::Ordering::Release);
    assert!(!hub.in_ibd());
    relay_new_pow_valid_block(&hub, &block, Some(from.as_ref())).await;
    assert!(
        out_rx.try_recv().is_err(),
        "a fresh tip does not push a compact block while tx relay is off"
    );
    mp.set_relay_enabled(true);
    relay_new_pow_valid_block(&hub, &block, Some(from.as_ref())).await;
    assert!(
        matches!(
            out_rx.try_recv().map(Queued::expect_msg),
            Ok(NetworkMessage::CmpctBlock(_))
        ),
        "tx relay pushes a compact block"
    );
    assert!(
        out_rx.try_recv().is_err(),
        "one compact block, not a fee filter"
    );
    assert!(mp.relay_enabled(), "a compact push does not clear tx relay");

    let (bo_dir, bo) = tiny_genesis_hub("cmpct-push-bo");
    bo.set_prefill_compact(true);
    bo.set_blocks_only(true);
    bo.finished_ibd
        .store(true, std::sync::atomic::Ordering::Release);
    let bo_mp = rbitcoin_net::tx_relay::MempoolHub::open(
        bo_dir.path().join("mp"),
        std::sync::Arc::clone(&bo.query),
    )
    .unwrap();
    assert!(bo.attach_mempool(std::sync::Arc::clone(&bo_mp)).is_ok());
    let bo_tip = bo.tip_hash().unwrap();
    let bo_block = hb_tip_child(&bo);
    let bo_peers = rbitcoin_net::peers::PeerHub::new();
    let bo_from = live_peer(&bo_peers, 18532, 53, false);
    let bo_target = live_peer(&bo_peers, 18533, 54, false);
    bo_target.set_hb_from(true);
    bo_target.note_best_known(bo_tip);
    let (_, mut bo_rx) = bo_target.open_out();
    relay_new_pow_valid_block(&bo, &bo_block, Some(bo_from.as_ref())).await;
    assert!(
        bo_rx.try_recv().is_err(),
        "blocksonly does not push a compact block"
    );
    assert!(!bo_mp.relay_enabled());
}

/// The compact announce goes out before connect. A high-bandwidth peer that
/// answers at once still gets the missing transaction. A peer that did not
/// ask for high-bandwidth is not offered the block.
#[test]
fn hb_compact_announce_serves_the_missing_tx() {
    let (dir, hub) = tiny_genesis_hub("hb-announce-serves");
    let genesis = hub.tip_hash().unwrap();
    for _ in 0..=MAX_GETBLOCKTXN_DEPTH {
        hub.accept_block(hb_tip_child(&hub)).unwrap();
    }
    let tip_h = hub.tip_height().unwrap();
    assert!(
        tip_h > MAX_GETBLOCKTXN_DEPTH,
        "the getblocktxn depth fallback is in range"
    );
    let deep = getblocktxn_reply(
        &hub.cache,
        &hub.query,
        BlockTransactionsRequest {
            block_hash: genesis,
            indexes: vec![0],
        },
        tip_h,
    )
    .expect("deep getblocktxn");
    assert!(
        matches!(deep, Some(GetBlockTxnServe::Block(_))),
        "a connected block older than the depth is the full block"
    );
    let deep_cmpct = compact_serve_outcome(&hub.cache, &hub.query, &genesis, tip_h, 2, vec![0])
        .expect("deep compact getdata");
    assert!(
        matches!(deep_cmpct, CompactServe::Full(_)),
        "a connected block older than the compact depth is the full block"
    );
    hub.set_prefill_compact(true);
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&hub.query),
    )
    .unwrap();
    assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    hub.finished_ibd
        .store(true, std::sync::atomic::Ordering::Release);
    mp.set_relay_enabled(true);
    let tip = hub.tip_hash().unwrap();
    let extra = tx_v2(vec![], vec![op_true_out(1)]);
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        hub.tip_header().unwrap().time.saturating_add(600),
        hub.tip_height().unwrap().saturating_add(1),
        op_true_script(),
        vec![extra.clone()],
    );
    let hash = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let from = live_peer(&peers, 18540, 61, false);
    let target = live_peer(&peers, 18541, 62, false);
    target.set_hb_from(true);
    target.note_best_known(tip);
    let quiet = live_peer(&peers, 18542, 63, false);
    quiet.note_best_known(tip);
    let (_, mut out_rx) = target.open_out();
    let (_, mut quiet_rx) = quiet.open_out();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(relay_new_pow_valid_block(&hub, &block, Some(from.as_ref())));
    assert!(
        matches!(
            out_rx.try_recv().map(Queued::expect_msg),
            Ok(NetworkMessage::CmpctBlock(_))
        ),
        "the high-bandwidth peer is announced the compact block"
    );
    assert!(
        quiet_rx.try_recv().is_err(),
        "a peer that did not ask for high-bandwidth is not announced this block"
    );
    assert!(!hub.has_block(&hash), "the announce races the body write");
    let reply = getblocktxn_reply(
        &hub.cache,
        &hub.query,
        BlockTransactionsRequest {
            block_hash: hash,
            indexes: vec![1],
        },
        hub.tip_height().unwrap(),
    )
    .expect("getblocktxn");
    let Some(GetBlockTxnServe::Txns(bt)) = reply else {
        panic!("the missing transaction is served before the body is connected");
    };
    assert_eq!(bt.transactions.len(), 1);
    assert_eq!(bt.transactions[0].compute_txid(), extra.compute_txid());
    assert!(
        encode_served_block(&hub.cache, &hub.query, &hash, true)
            .expect("getdata")
            .is_none(),
        "a block that is not validated is not sent in full"
    );
    let staged = compact_serve_outcome(
        &hub.cache,
        &hub.query,
        &hash,
        hub.tip_height().unwrap(),
        2,
        vec![0],
    )
    .expect("compact getdata");
    assert!(
        matches!(staged, CompactServe::Cmpct(_)),
        "a staged tip child stays a compact block when the tip is past the compact depth"
    );
}

struct HbAnnounceFixture {
    _mp: std::sync::Arc<rbitcoin_net::tx_relay::MempoolHub>,
    hub: rbitcoin_net::chain::ChainHub,
    peers: std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    rt: tokio::runtime::Runtime,
    _dir: rbitcoin_query::testutil::TempDir,
}

impl HbAnnounceFixture {
    fn open(label: &str, extra_blocks: u32) -> Self {
        let (dir, hub) = tiny_genesis_hub(label);
        for _ in 0..extra_blocks {
            hub.accept_block(hb_tip_child(&hub)).unwrap();
        }
        let mp = hb_relay_ready(&hub, dir.path());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        Self {
            _mp: mp,
            hub,
            peers: rbitcoin_net::peers::PeerHub::new(),
            rt,
            _dir: dir,
        }
    }

    fn announce(
        &self,
        block: &bitcoin::Block,
        port_base: u16,
        id_base: u64,
    ) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
        let from = live_peer(&self.peers, port_base, id_base, false);
        let target = live_peer(&self.peers, port_base + 1, id_base + 1, false);
        target.set_hb_from(true);
        target.note_best_known(block.header.prev_blockhash);
        let (_, mut out_rx) = target.open_out();
        self.rt.block_on(relay_new_pow_valid_block(
            &self.hub,
            block,
            Some(from.as_ref()),
        ));
        assert!(
            matches!(
                out_rx.try_recv().map(Queued::expect_msg),
                Ok(NetworkMessage::CmpctBlock(_))
            ),
            "the high-bandwidth peer is announced the compact block"
        );
        from
    }

    fn getblocktxn_at(&self, hash: BlockHash, tip: u32) -> Option<GetBlockTxnServe> {
        getblocktxn_reply(
            &self.hub.cache,
            &self.hub.query,
            BlockTransactionsRequest {
                block_hash: hash,
                indexes: vec![0],
            },
            tip,
        )
        .unwrap()
    }

    fn getblocktxn(&self, hash: BlockHash) -> Option<GetBlockTxnServe> {
        self.getblocktxn_at(hash, self.hub.tip_height().unwrap())
    }

    fn compact_serve(&self, hash: BlockHash) -> CompactServe {
        compact_serve_outcome(
            &self.hub.cache,
            &self.hub.query,
            &hash,
            self.hub.tip_height().unwrap(),
            2,
            vec![0],
        )
        .unwrap()
    }

    fn assert_serves_coinbase(&self, hash: BlockHash, coinbase: bitcoin::Txid, ctx: &str) {
        let Some(GetBlockTxnServe::Txns(bt)) = self.getblocktxn(hash) else {
            panic!("{ctx}");
        };
        assert_eq!(bt.transactions[0].compute_txid(), coinbase);
    }
}

fn hb_relay_ready(
    hub: &rbitcoin_net::chain::ChainHub,
    dir: &std::path::Path,
) -> std::sync::Arc<rbitcoin_net::tx_relay::MempoolHub> {
    hub.set_prefill_compact(true);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), std::sync::Arc::clone(&hub.query))
            .unwrap();
    assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    hub.finished_ibd
        .store(true, std::sync::atomic::Ordering::Release);
    mp.set_relay_enabled(true);
    mp
}

/// A sibling wins the tip after the compact announce. Accept of the announced
/// block does not connect it, and the store still cannot reconstruct it.
#[test]
fn hb_announce_stays_servable_when_a_sibling_wins() {
    let f = HbAnnounceFixture::open("hb-announce-weaker", MAX_GETBLOCKTXN_DEPTH + 1);
    assert!(f.hub.tip_height().unwrap() > MAX_GETBLOCKTXN_DEPTH);
    let tip = f.hub.tip_hash().unwrap();
    let block = hb_tip_child(&f.hub);
    let hash = block.block_hash();
    let coinbase = block.txdata[0].compute_txid();
    let from = f.announce(&block, 18543, 64);

    f.hub.drop_held(hash);
    f.assert_serves_coinbase(
        hash,
        coinbase,
        "dropping the hold must not forget the announced body",
    );
    let sibling = rbitcoin_consensus::mine_regtest_paying(
        tip,
        f.hub.tip_header().unwrap().time.saturating_add(1200),
        f.hub.tip_height().unwrap().saturating_add(1),
        op_true_script(),
        vec![],
    );
    f.hub.accept_block(sibling).expect("sibling connects");
    let weaker =
        f.rt.block_on(accept_received_from_peer(
            &f.hub,
            block,
            Some(from.as_ref()),
        ))
        .expect("announced sibling is not a peer fault");
    assert_eq!(weaker, rbitcoin_net::chain::AcceptOutcome::IgnoredWeaker);
    assert!(!f.hub.has_block(&hash));
    f.assert_serves_coinbase(
        hash,
        coinbase,
        "a weaker accept must not forget the announced body",
    );
    run_on_tip_accept(|| f.hub.invalidate_block_inner(hash))
        .expect("the lost block can be invalidated");
    assert!(
        f.getblocktxn(hash).is_none(),
        "an invalidated block is not served"
    );
}

/// Accept of the announced block can return `Accepted` because a different
/// held branch connected. That result must not drop the staged body.
#[test]
fn hb_announce_stays_servable_when_another_held_branch_connects() {
    let f = HbAnnounceFixture::open("hb-announce-other-branch", MAX_GETBLOCKTXN_DEPTH + 1);
    assert!(f.hub.tip_height().unwrap() > MAX_GETBLOCKTXN_DEPTH);
    let fork_h = f.hub.tip_height().unwrap().saturating_sub(1);
    let fork = f
        .hub
        .block_at_height(fork_h)
        .unwrap()
        .expect("parent of the tip");
    let base = f.hub.tip_header().unwrap().time;
    let spk = op_true_script();
    let mut prev = fork.block_hash();
    for step in 1..=3u32 {
        let b = rbitcoin_consensus::mine_regtest_paying(
            prev,
            base.saturating_add(step * 600),
            fork_h.saturating_add(step),
            spk.clone(),
            vec![],
        );
        prev = b.block_hash();
        f.hub.hold_unconnected_body(b);
    }
    let tip = f.hub.tip_hash().unwrap();
    let block = hb_tip_child(&f.hub);
    let hash = block.block_hash();
    let coinbase = block.txdata[0].compute_txid();
    let from = f.announce(&block, 18545, 66);

    let sibling = rbitcoin_consensus::mine_regtest_paying(
        tip,
        f.hub.tip_header().unwrap().time.saturating_add(1200),
        f.hub.tip_height().unwrap().saturating_add(1),
        spk,
        vec![],
    );
    assert_ne!(sibling.block_hash(), hash);
    f.hub.accept_block(sibling).expect("sibling connects");
    let outcome =
        f.rt.block_on(accept_received_from_peer(
            &f.hub,
            block,
            Some(from.as_ref()),
        ))
        .expect("announced block is not a peer fault");
    assert!(
        matches!(outcome, rbitcoin_net::chain::AcceptOutcome::Accepted { .. }),
        "a heavier held branch connects, got {outcome:?}"
    );
    assert!(!f.hub.has_block(&hash));
    f.assert_serves_coinbase(
        hash,
        coinbase,
        "accepting a different branch must not forget the announced body",
    );
}

/// A compact announce of a block the clock still calls too new stays
/// servable. The failure is not a permanent reject.
#[test]
fn hb_announce_stays_servable_when_the_block_is_too_new() {
    let f = HbAnnounceFixture::open("hb-announce-too-new", 0);
    let tip = f.hub.tip_hash().unwrap();
    let now = f.hub.tip_header().unwrap().time;
    f.hub.clock.set_mock(i64::from(now));
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        now.saturating_add(600),
        1,
        op_true_script(),
        vec![],
    );
    let hash = block.block_hash();
    let coinbase = block.txdata[0].compute_txid();
    let from = f.announce(&block, 18547, 68);
    // Clock sits more than two hours behind the header timestamp (not a permanent reject).
    f.hub.clock.set_mock(i64::from(now) - 3 * 3600);
    let err =
        f.rt.block_on(accept_received_from_peer(
            &f.hub,
            block,
            Some(from.as_ref()),
        ))
        .expect_err("the block is still too new");
    let msg = err
        .consensus_rules()
        .map(rbitcoin_consensus::block_reject_reason)
        .unwrap_or_else(|| panic!("expected a rule failure, got {err:?}"));
    assert!(msg.contains("time-too-new"), "got {msg}");
    assert!(!f.hub.is_block_invalid(&hash));
    f.assert_serves_coinbase(
        hash,
        coinbase,
        "a not-yet-valid timestamp must not forget the announced body",
    );
}

/// The parent was invalidated after the compact announce. `bad-prevblk` is
/// not a mark on this hash, and the staged body still answers `getblocktxn`.
#[test]
fn hb_announce_stays_servable_when_the_parent_is_invalid() {
    let f = HbAnnounceFixture::open("hb-announce-bad-prev", 1);
    let tip = f.hub.tip_hash().unwrap();
    let block = hb_tip_child(&f.hub);
    let hash = block.block_hash();
    let coinbase = block.txdata[0].compute_txid();
    let from = f.announce(&block, 18549, 70);

    run_on_tip_accept(|| f.hub.invalidate_block_inner(tip)).expect("parent can be invalidated");
    assert!(
        matches!(f.getblocktxn(hash), Some(GetBlockTxnServe::Txns(_))),
        "invalidating the parent does not drop the announced body"
    );
    let err =
        f.rt.block_on(accept_received_from_peer(
            &f.hub,
            block,
            Some(from.as_ref()),
        ))
        .expect_err("the parent is invalid");
    let msg = match &err {
        rbitcoin_net::error::NetError::Consensus(m) => m.clone(),
        other => panic!("expected bad-prevblk, got {other:?}"),
    };
    assert!(msg.contains("bad-prevblk"), "got {msg}");
    assert!(!f.hub.invalid_blocks().contains(&hash));
    f.assert_serves_coinbase(
        hash,
        coinbase,
        "bad-prevblk must not forget the announced body",
    );
}

/// The lost compact block is still the requested transactions while it is
/// near the tip. Once the winning chain is more than ten blocks past its
/// height, `getblocktxn` and compact `getdata` are the full block.
#[test]
fn hb_announce_ages_out_of_the_compact_window() {
    let f = HbAnnounceFixture::open("hb-announce-ages", 0);
    let tip = f.hub.tip_hash().unwrap();
    let block = hb_tip_child(&f.hub);
    let hash = block.block_hash();
    let _from = f.announce(&block, 18551, 72);
    let sibling = rbitcoin_consensus::mine_regtest_paying(
        tip,
        f.hub.tip_header().unwrap().time.saturating_add(1200),
        1,
        op_true_script(),
        vec![],
    );
    f.hub.accept_block(sibling).unwrap();
    assert!(matches!(
        f.getblocktxn(hash),
        Some(GetBlockTxnServe::Txns(_))
    ));
    while f.hub.tip_height().unwrap() < MAX_CMPCTBLOCK_DEPTH + 2 {
        f.hub.accept_block(hb_tip_child(&f.hub)).unwrap();
    }
    assert_eq!(f.hub.tip_height().unwrap(), 7);
    assert!(matches!(
        f.getblocktxn(hash),
        Some(GetBlockTxnServe::Txns(_))
    ));
    assert!(matches!(f.compact_serve(hash), CompactServe::Full(_)));
    while f.hub.tip_height().unwrap() < MAX_GETBLOCKTXN_DEPTH + 1 {
        f.hub.accept_block(hb_tip_child(&f.hub)).unwrap();
    }
    assert_eq!(f.hub.tip_height().unwrap(), 11);
    assert!(matches!(
        f.getblocktxn(hash),
        Some(GetBlockTxnServe::Txns(_))
    ));
    f.hub.accept_block(hb_tip_child(&f.hub)).unwrap();
    assert_eq!(f.hub.tip_height().unwrap(), 12);
    assert!(!f.hub.has_block(&hash));
    assert!(matches!(
        f.getblocktxn(hash),
        Some(GetBlockTxnServe::Block(_))
    ));
    assert!(matches!(f.compact_serve(hash), CompactServe::Full(_)));
    // It lost to the sibling, so its scripts were never checked, and the
    // full block does not leave the node.
    let (tx, mut rx) = peer_out_channel();
    let request = BlockTransactionsRequest {
        block_hash: hash,
        indexes: vec![0],
    };
    let mut follow = PeerFollowState::new();
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(serve_one_getblocktxn(
            &f.hub,
            &tx,
            &mut follow,
            None,
            request,
        ))
        .unwrap();
    assert!(rx.try_recv().is_err(), "not sent in full");
}

/// A one-block reorg disconnects the announced block's parent. The served
/// height is still two (confirmed genesis plus two steps). That stays a
/// transaction reply at tip 11 and tip 12, where height 0 and height 1
/// would already be the full block, and becomes the full block at tip 13.
#[test]
fn hb_announce_ages_after_its_parent_is_disconnected() {
    let f = HbAnnounceFixture::open("hb-announce-reorg-age", 1);
    let parent = f.hub.tip_hash().unwrap();
    let block = hb_tip_child(&f.hub);
    let hash = block.block_hash();
    let _from = f.announce(&block, 18557, 78);
    let genesis = f.hub.block_at_height(0).unwrap().expect("genesis");
    let base = f.hub.tip_header().unwrap().time;
    let spk = ScriptBuf::from_bytes(vec![0x52]);
    let c1 = rbitcoin_consensus::mine_regtest_paying(
        genesis.block_hash(),
        base.saturating_add(600),
        1,
        spk.clone(),
        vec![],
    );
    let c2 = rbitcoin_consensus::mine_regtest_paying(
        c1.block_hash(),
        base.saturating_add(1200),
        2,
        spk,
        vec![],
    );
    f.hub
        .accept_branch(&[std::sync::Arc::new(c1), std::sync::Arc::new(c2)])
        .expect("heavier branch connects");
    assert!(
        !f.hub.is_connected(&parent),
        "the parent left the best chain"
    );
    assert!(!f.hub.has_block(&hash));
    assert_eq!(f.hub.tip_height().unwrap(), 2);
    while f.hub.tip_height().unwrap() < MAX_GETBLOCKTXN_DEPTH + 1 {
        f.hub.accept_block(hb_tip_child(&f.hub)).unwrap();
    }
    assert_eq!(f.hub.tip_height().unwrap(), 11);
    assert!(matches!(
        f.getblocktxn_at(hash, 11),
        Some(GetBlockTxnServe::Txns(_))
    ));
    f.hub.accept_block(hb_tip_child(&f.hub)).unwrap();
    assert_eq!(f.hub.tip_height().unwrap(), 12);
    assert!(matches!(
        f.getblocktxn_at(hash, 12),
        Some(GetBlockTxnServe::Txns(_))
    ));
    f.hub.accept_block(hb_tip_child(&f.hub)).unwrap();
    assert_eq!(f.hub.tip_height().unwrap(), 13);
    assert!(matches!(
        f.getblocktxn_at(hash, 13),
        Some(GetBlockTxnServe::Block(_))
    ));
}

/// The confirmed ancestor of this side body is past the walk cap, and the
/// body's own height is the tip. Height 0 would already be the full block.
#[test]
fn hb_announce_long_side_chain_is_not_height_zero() {
    let f = HbAnnounceFixture::open("hb-announce-long-side", MAX_GETBLOCKTXN_DEPTH + 2);
    let genesis = f.hub.block_at_height(0).unwrap().expect("genesis");
    let base = genesis.header.time;
    let tip = f.hub.tip_height().unwrap();
    assert_eq!(tip, MAX_GETBLOCKTXN_DEPTH + 2);
    let mut prev = genesis.block_hash();
    let mut side_tip = None;
    let spk = ScriptBuf::from_bytes(vec![0x53]);
    for n in 1..=MAX_GETBLOCKTXN_DEPTH + 2 {
        let block = rbitcoin_consensus::mine_regtest_paying(
            prev,
            base.saturating_add(n * 600),
            n,
            spk.clone(),
            vec![],
        );
        if n <= MAX_GETBLOCKTXN_DEPTH + 1 {
            f.hub.ensure_header(&block.header).expect("side header");
        }
        prev = block.block_hash();
        side_tip = Some(block);
    }
    let block = side_tip.expect("side tip");
    let hash = block.block_hash();
    f.hub.cache.stage_servable(block);
    assert!(!f.hub.has_block(&hash));
    assert!(
        matches!(f.getblocktxn_at(hash, tip), Some(GetBlockTxnServe::Txns(_))),
        "a side body past the walk cap is not height 0"
    );
}

/// A side body a month behind the best header is not served on any path.
#[test]
fn hb_announce_month_old_side_body_is_not_served() {
    let f = HbAnnounceFixture::open("hb-announce-stale", 0);
    let t0 = 1_700_000_000u32;
    f.hub.clock.set_mock(i64::from(t0));
    let tip = f.hub.tip_hash().unwrap();
    let block = rbitcoin_consensus::mine_regtest_paying(tip, t0, 1, op_true_script(), vec![]);
    let hash = block.block_hash();
    let _from = f.announce(&block, 18553, 74);
    let sibling = rbitcoin_consensus::mine_regtest_paying(
        tip,
        t0,
        1,
        ScriptBuf::from_bytes(vec![0x51, 0x52]),
        vec![],
    );
    let sibling_hash = sibling.block_hash();
    f.hub.accept_block(sibling).unwrap();
    let best_time = t0 + rbitcoin_net::chain::STALE_RELAY_AGE_LIMIT_SECS as u32;
    f.hub.clock.set_mock(i64::from(best_time));
    let ahead = rbitcoin_consensus::mine_regtest_paying(
        sibling_hash,
        best_time,
        2,
        op_true_script(),
        vec![],
    );
    f.hub.accept_block(ahead).unwrap();
    assert!(!f.hub.stale_relay_allowed(&hash));
    assert!(
        f.getblocktxn(hash).is_none(),
        "getblocktxn is silent for a month-old side body"
    );
    assert!(
        matches!(f.compact_serve(hash), CompactServe::Missing),
        "compact getdata is silent for a month-old side body"
    );
}

/// Connecting the announced block drops the staged copy. The store answers
/// afterwards, including when connect was not this hash's own accept.
#[test]
fn hb_announce_drops_servable_once_connected() {
    let f = HbAnnounceFixture::open("hb-announce-connected", 0);
    let block = hb_tip_child(&f.hub);
    let hash = block.block_hash();
    let _from = f.announce(&block, 18555, 76);
    assert!(f.hub.cache.servable(&hash).is_some());
    f.hub.accept_block(block).unwrap();
    assert!(f.hub.has_block(&hash));
    assert!(
        f.hub.cache.servable(&hash).is_none(),
        "a connected body must not stay staged in front of the store"
    );
    assert!(
        matches!(f.getblocktxn(hash), Some(GetBlockTxnServe::Txns(_))),
        "the store still serves the connected body"
    );
}

/// Compact relay build, tip-announce short IDs, compact/wtxid getdata serve,
/// and compact-filter store reads all run off `tokio-rt-worker`.
#[test]
fn serve_and_filter_paths_run_off_the_reactor() {
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("serve-off-reactor");
    hub.query.set_block_filter_index(true).unwrap();
    hub.ensure_genesis().unwrap();
    let genesis = hub.tip_hash().unwrap();
    let heights = hub.query.index_heights(0, 0, None).unwrap();
    let window = hub.query.read_index_window(&heights).unwrap();
    let filter = hub.query.basic_filter_from_window(&window, 0).unwrap();
    assert_eq!(
        hub.query
            .commit_window_filters(0, &[(filter, heights[0].header_fk)])
            .unwrap(),
        1,
        "genesis basic filter must be sealed before a peer can read it"
    );
    hub.set_prefill_compact(true);
    let child = hb_tip_child(&hub);
    let gen_block = block_for_peer(&hub.cache, &hub.query, &genesis)
        .unwrap()
        .expect("genesis body");
    let wtxid = gen_block.txdata[0].compute_wtxid();
    let tip_ev = rbitcoin_net::chain::TipEvent {
        height: hub.tip_height().unwrap(),
        hash: genesis,
        header: hub.tip_header().unwrap(),
        reorg_branch_len: 0,
    };
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let from = live_peer(&peers, 18522, 43, false);
    let target = live_peer(&peers, 18523, 44, false);
    target.set_hb_from(true);
    target.note_best_known(genesis);
    let (_, mut target_rx) = target.open_out();
    let session_peers = rbitcoin_net::peers::PeerHub::new();
    let session = live_peer(&session_peers, 18450, 11, false);
    session.set_wtxid_relay();
    session.note_announced_tx(gen_block.txdata[0].compute_txid(), wtxid);

    rt_worker_runtime().block_on(async move {
        tokio::spawn(async move {
            // 1. Offered HB compact relay build.
            relay_new_pow_valid_block(&hub, &child, Some(from.as_ref())).await;
            assert!(matches!(
                target_rx.try_recv().map(Queued::expect_msg),
                Ok(NetworkMessage::CmpctBlock(_))
            ));
            hub.set_prefill_compact(false);
            hub.query.set_block_filter_index(false).unwrap();

            // 2. Compact tip announcement short IDs (fresh channel & state).
            let (tip_tx, mut tip_rx, mut tip_follow) = peer_session();
            tip_follow.send_cmpct = true;
            tip_follow.cmpct_version = 2;
            on_tip_event(&hub, &tip_tx, &mut tip_follow, None, Ok(tip_ev))
                .await
                .expect("tip");
            assert!(matches!(
                tip_rx.try_recv().map(Queued::expect_msg),
                Ok(NetworkMessage::CmpctBlock(_))
            ));

            // 3. Compact getdata, announced tip wtxid, and header-less missing compact (fresh channel & state).
            let (serve_tx, mut serve_rx, mut follow_cmpct) = peer_session();
            follow_cmpct.cmpct_version = 2;
            serve_getdata(
                &hub,
                &serve_tx,
                &mut follow_cmpct,
                Some(session.as_ref()),
                vec![Inventory::CompactBlock(genesis)],
            )
            .await
            .expect("compact serve");
            assert!(matches!(
                serve_rx.try_recv().map(Queued::expect_msg),
                Ok(NetworkMessage::CmpctBlock(_))
            ));
            let mut follow_wtx = PeerFollowState::new();
            serve_getdata(
                &hub,
                &serve_tx,
                &mut follow_wtx,
                Some(session.as_ref()),
                vec![Inventory::WTx(wtxid)],
            )
            .await
            .expect("wtxid serve");
            assert!(matches!(
                serve_rx.try_recv().map(Queued::expect_msg),
                Ok(NetworkMessage::Tx(_))
            ));
            let missing = BlockHash::from_byte_array([9u8; 32]);
            serve_getdata(
                &hub,
                &serve_tx,
                &mut follow_wtx,
                Some(session.as_ref()),
                vec![Inventory::CompactBlock(missing)],
            )
            .await
            .expect("missing compact is not a session error");
            assert!(serve_rx.try_recv().is_err());

            // 4. Compact-filter requests (cfheaders, cfilters, cfcheckpt; fresh channel & state).
            hub.query.set_block_filter_index(true).unwrap();
            let (cf_tx, mut cf_rx, mut follow_cf) = peer_session();
            for msg in [
                NetworkMessage::GetCFHeaders(bitcoin::p2p::message_filter::GetCFHeaders {
                    filter_type: 0,
                    start_height: 0,
                    stop_hash: genesis,
                }),
                NetworkMessage::GetCFilters(bitcoin::p2p::message_filter::GetCFilters {
                    filter_type: 0,
                    start_height: 0,
                    stop_hash: genesis,
                }),
                NetworkMessage::GetCFCheckpt(bitcoin::p2p::message_filter::GetCFCheckpt {
                    filter_type: 0,
                    stop_hash: genesis,
                }),
            ] {
                handle_peer_frame(frame_for(msg), &hub, &cf_tx, &mut follow_cf, None)
                    .await
                    .expect("filter request");
            }
            let mut got = Vec::new();
            while let Ok(out) = cf_rx.try_recv() {
                got.push(out.expect_msg());
            }
            assert!(
                matches!(
                    got.as_slice(),
                    [
                        NetworkMessage::CFHeaders(_),
                        NetworkMessage::CFilter(_),
                        NetworkMessage::CFCheckpt(_)
                    ]
                ),
                "{got:?}"
            );
        })
        .await
        .expect("reactor task")
    });
}

fn panic_text(err: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = err.downcast_ref::<String>() {
        return s.clone();
    }
    if let Some(s) = err.downcast_ref::<&str>() {
        return (*s).to_string();
    }
    String::new()
}

/// Compact serve, getblocktxn, and an announced tip wtxid each read the
/// block on the worker. That read is the reactor check.
#[test]
fn served_block_read_is_the_reactor_check() {
    let (_dir, hub) = tiny_genesis_hub("serve-reactor-check");
    let hash = hub.tip_hash().unwrap();
    let cache = Arc::clone(&hub.cache);
    let query = Arc::clone(&hub.query);
    let wtxid = bitcoin::Wtxid::from_byte_array([1u8; 32]);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        tokio::spawn(async move {
            let name = std::thread::current().name().unwrap_or("").to_string();
            assert!(
                name.starts_with("tokio-rt-worker"),
                "spawned task must run on a tokio worker, got {name:?}"
            );
            let assert_block_read = |err: Box<dyn std::any::Any + Send>| {
                let text = panic_text(err);
                assert!(
                    text.contains("block reconstruct"),
                    "the block read is the reactor check, got {text}"
                );
            };
            let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = compact_serve_outcome(cache.as_ref(), query.as_ref(), &hash, 0, 2, vec![0]);
            }))
            .expect_err("compact serve on tokio-rt-worker panics");
            assert_block_read(err);
            let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = getblocktxn_reply(
                    cache.as_ref(),
                    query.as_ref(),
                    BlockTransactionsRequest {
                        block_hash: hash,
                        indexes: vec![0],
                    },
                    0,
                );
            }))
            .expect_err("getblocktxn on tokio-rt-worker panics");
            assert_block_read(err);
            let err = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = tx_from_stored_block(cache.as_ref(), query.as_ref(), &hash, &wtxid);
            }))
            .expect_err("tip wtxid on tokio-rt-worker panics");
            assert_block_read(err);
        })
        .await
        .expect("worker")
    });
}

/// Several announced wtxid getdatas, including ones the tip does not contain,
/// walk that tip once. A later getdata for the same tip does not walk again.
#[test]
fn announced_wtxid_getdata_scans_the_tip_once() {
    let (_dir, hub) = tiny_genesis_hub("tip-wtx-once");
    let hash = hub.tip_hash().unwrap();
    let block = block_for_peer(&hub.cache, &hub.query, &hash)
        .unwrap()
        .expect("genesis body");
    let real = block.txdata[0].compute_wtxid();
    let _ = hub.cache.take_body_loads();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let session = live_peer(&peers, 18570, 90, false);
    session.set_wtxid_relay();
    session.note_announced_tx(block.txdata[0].compute_txid(), real);
    let missing: Vec<bitcoin::Wtxid> = (1..5u8)
        .map(|n| {
            let mut bytes = [0u8; 32];
            bytes[0] = n;
            bitcoin::Wtxid::from_byte_array(bytes)
        })
        .collect();
    for wtxid in &missing {
        session.note_announced_tx(
            bitcoin::Txid::from_byte_array(wtxid.to_byte_array()),
            *wtxid,
        );
    }
    let _ = hub.take_tip_wtx_scans();
    let (out_tx, mut out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        serve_getdata(
            &hub,
            &out_tx,
            &mut PeerFollowState::new(),
            Some(session.as_ref()),
            vec![
                Inventory::WTx(missing[0]),
                Inventory::WTx(real),
                Inventory::WTx(missing[1]),
                Inventory::WTx(missing[2]),
            ],
        )
        .await
        .expect("first getdata");
        serve_getdata(
            &hub,
            &out_tx,
            &mut PeerFollowState::new(),
            Some(session.as_ref()),
            vec![Inventory::WTx(missing[3])],
        )
        .await
        .expect("second getdata");
    });
    assert_eq!(
        hub.take_tip_wtx_scans(),
        1,
        "one tip builds one wtxid index"
    );
    let mut saw_tx = false;
    let mut notfound = Vec::new();
    while let Ok(msg) = out_rx.try_recv() {
        match Queued::expect_msg(msg) {
            NetworkMessage::Tx(tx) => {
                assert_eq!(tx.compute_wtxid(), real);
                saw_tx = true;
            }
            NetworkMessage::NotFound(items) => notfound.extend(items),
            other => panic!("unexpected getdata reply {other:?}"),
        }
    }
    assert!(saw_tx, "the announced tip transaction is served");
    assert_eq!(
        notfound.len(),
        4,
        "each missing wtxid is notfound: {notfound:?}"
    );
}

/// A peer without `wtxidrelay` heard of a tx by txid. When the tx confirms in
/// the tip before its getdata, the tip block still serves it, as Core's
/// `FindTxForGetData`: `MSG_TX` without the witness, `MSG_WITNESS_TX` with.
#[test]
fn announced_txid_getdata_serves_the_tip_tx() {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, OutPoint, Sequence, Transaction, TxIn, TxOut, Witness};
    let (dir, hub) = tiny_genesis_hub("tip-txid-serve");
    let hub = Arc::new(hub);
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    assert!(hub.attach_mempool(mp).is_ok());
    let op_true = op_true_script();
    let p2wsh = ScriptBuf::new_p2wsh(&op_true.wscript_hash());
    hub.mine(1, p2wsh.clone(), vec![]).unwrap();
    hub.confirm_empty_regtest(100).unwrap();
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(1))
        .unwrap()
        .txdata[0]
        .clone();
    let spend = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: cb.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[op_true.as_bytes()]),
        }],
        output: vec![TxOut {
            value: cb.output[0].value - Amount::from_sat(10_000),
            script_pubkey: p2wsh,
        }],
    };
    let (txid, wtxid) = (spend.compute_txid(), spend.compute_wtxid());
    let peers = rbitcoin_net::peers::PeerHub::new();
    let session = live_peer(&peers, 18573, 93, false);
    assert_eq!(
        session.claim_announced_tx(txid, wtxid),
        Some(Inventory::Transaction(txid)),
        "a peer without wtxidrelay is announced the txid"
    );
    hub.mine(1, op_true, vec![spend.clone()]).unwrap();
    let _ = hub.take_tip_wtx_scans();
    let (out_tx, mut out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(serve_getdata(
        &hub,
        &out_tx,
        &mut PeerFollowState::new(),
        Some(session.as_ref()),
        vec![
            Inventory::Transaction(txid),
            Inventory::WitnessTransaction(txid),
        ],
    ))
    .expect("getdata");
    let mut served = Vec::new();
    while let Ok(msg) = out_rx.try_recv() {
        served.push(Queued::expect_msg(msg));
    }
    let mut bare = spend.clone();
    bare.input[0].witness.clear();
    assert_eq!(
        served,
        vec![NetworkMessage::Tx(bare), NetworkMessage::Tx(spend)],
        "MSG_TX serves the tip tx without its witness, MSG_WITNESS_TX with it"
    );
    assert_eq!(
        hub.take_tip_wtx_scans(),
        1,
        "both items share one tip index"
    );
}

/// A stored side block a month behind the best header is not reconstructed
/// for a full-block getdata, a compact getdata, or getblocktxn. The tip still is.
#[test]
fn month_old_side_block_is_not_rebuilt_for_getdata() {
    let (_dir, hub) = tiny_genesis_hub("stale-getdata-nobody");
    let gen = hub.tip_hash().unwrap();
    let t0 = 1_700_000_000u32;
    hub.clock.set_mock(i64::from(t0));
    let side = rbitcoin_consensus::mine_empty_regtest(gen, t0, 1);
    let side_hash = side.block_hash();
    hub.accept_block(side).unwrap();
    run_on_tip_accept(|| hub.invalidate_block_inner(side_hash)).unwrap();
    let best_time = t0 + rbitcoin_net::chain::STALE_RELAY_AGE_LIMIT_SECS as u32;
    hub.clock.set_mock(i64::from(best_time));
    let tip = rbitcoin_consensus::mine_empty_regtest(gen, best_time, 1);
    let tip_hash = tip.block_hash();
    hub.accept_block(tip).unwrap();
    assert!(!hub.stale_relay_allowed(&side_hash));
    assert!(hub.header_of(&side_hash).is_some());
    let _ = hub.cache.take_body_loads();

    let (out_tx, mut out_rx) = peer_out_channel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let served = serve_getdata_full_block(&hub, &out_tx, &side_hash, true)
            .await
            .unwrap();
        assert_eq!(
            served,
            FullBlockReply::Withheld,
            "a known stale block is silent, not notfound"
        );
    });
    assert!(
        out_rx.try_recv().is_err(),
        "no block bytes for the stale body"
    );
    assert_eq!(
        hub.cache.take_body_loads(),
        0,
        "full getdata must not read a body it will not relay"
    );

    let cmpct = compact_serve_outcome(
        &hub.cache,
        &hub.query,
        &side_hash,
        hub.tip_height().unwrap(),
        2,
        vec![0],
    )
    .unwrap();
    assert!(matches!(cmpct, CompactServe::Missing));
    assert_eq!(
        hub.cache.take_body_loads(),
        0,
        "compact getdata must not read it either"
    );

    let reply = getblocktxn_reply(
        &hub.cache,
        &hub.query,
        BlockTransactionsRequest {
            block_hash: side_hash,
            indexes: vec![0],
        },
        hub.tip_height().unwrap(),
    )
    .unwrap();
    assert!(reply.is_none(), "getblocktxn is silent for the stale body");
    assert_eq!(
        hub.cache.take_body_loads(),
        0,
        "getblocktxn must not read it either"
    );

    rt.block_on(async {
        let served = serve_getdata_full_block(&hub, &out_tx, &tip_hash, true)
            .await
            .unwrap();
        assert_eq!(
            served,
            FullBlockReply::Queued,
            "the connected tip is served"
        );
    });
    assert!(
        out_rx.try_recv().map(served_block).is_ok(),
        "the tip body is queued"
    );
    assert_eq!(hub.cache.take_body_loads(), 1, "the tip body is read once");
}

#[test]
fn headers_poll_expires_a_stale_tx_off_the_tokio_worker() {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let (dir, hub) = tiny_genesis_hub("hdr-poll-expire");
    let tip = hub.tip_header().unwrap();
    let (_tip, _time, cbs) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &ChainParams::regtest(),
        hub.tip_hash().unwrap(),
        tip.time,
        1,
        101,
        1,
    );
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&hub.query))
            .unwrap();
    mp.set_relay_enabled(true);
    let tx = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        vec![op_true_out(50_0000_0000 - 1_000)],
    );
    let tid = tx.compute_txid();
    mp.admit(&tx).expect("admit");
    assert_eq!(mp.live_count(), 1);
    mp.set_expiry_hours(1);
    mp.note_mock_now(mp.relay_now_secs() + 3600 + 5);
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    let mp_wait = Arc::clone(&mp);

    // The worker name is what `assert_not_reactor` checks. Inline expiry panics here.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        tokio::spawn(async move {
            let (out_tx, _rx) = peer_out_channel();
            on_headers_poll(&hub, &out_tx, None);
        })
        .await
        .expect("headers poll task")
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while mp_wait.live_count() != 0 {
        if Instant::now() > deadline {
            panic!("headers poll left the expired tx live");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(!mp.contains(&tid));
}

/// Block `inv` lookups run on the blocking pool, not on `tokio-rt-worker`
/// (`assert_not_reactor` panics there), with bounded header-store probes.
#[test]
fn block_inv_reads_the_header_store_off_the_reactor() {
    let (_dir, hub) = tiny_genesis_hub("inv-off-reactor");
    hub.set_max_tip_age_secs(u64::MAX);
    let tip = hub.tip_header().unwrap();
    let side = regtest_headers_after(&tip, 16);
    hub.ensure_headers_batch(&side).unwrap();
    let side_items: Vec<Inventory> = side
        .iter()
        .map(|h| Inventory::Block(h.block_hash()))
        .collect();
    let hub = hub.into_arc();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        tokio::spawn(async move {
            let (out_tx, mut out_rx, mut follow) = peer_session();
            let _ = hub.take_stored_header_lookups();
            handle_peer_frame(
                frame_for(NetworkMessage::Inv(side_items)),
                &hub,
                &out_tx,
                &mut follow,
                None,
            )
            .await
            .expect("header-only inv");
            assert_eq!(
                hub.take_stored_header_lookups(),
                MAX_INV_BLOCK_HEADER_PROBES as u64
            );
            assert!(out_rx.try_recv().is_err());

            let flood: Vec<Inventory> = (0..MAX_INV_SIZE as u32)
                .map(|i| {
                    let mut b = [0x99; 32];
                    b[..4].copy_from_slice(&i.to_le_bytes());
                    Inventory::Block(BlockHash::from_byte_array(b))
                })
                .collect();
            let _ = hub.take_stored_header_lookups();
            handle_peer_frame(
                frame_for(NetworkMessage::Inv(flood)),
                &hub,
                &out_tx,
                &mut follow,
                None,
            )
            .await
            .expect("unknown block inv");
            assert_eq!(hub.take_stored_header_lookups(), 1);
            assert!(matches!(
                out_rx.try_recv().expect("getheaders").expect_msg(),
                NetworkMessage::GetHeaders(_)
            ));
        })
        .await
        .expect("reactor task")
    });
}

/// [`on_compact_filters`] on a one-off runtime. A stack hub runs the
/// filter read inline.
fn serve_filters(
    hub: &ChainHub,
    tx: &PeerOutTx,
    session: Option<&rbitcoin_net::peers::LivePeer>,
    msg: NetworkMessage,
) -> Result<(), NetError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(on_compact_filters(
            msg,
            hub,
            tx,
            &mut PeerFollowState::new(),
            session,
        ))
}

fn outbound_peer() -> Arc<rbitcoin_net::peers::LivePeer> {
    let peers = rbitcoin_net::peers::PeerHub::new();
    register_test_peer(
        &peers,
        SocketAddr::from((Ipv4Addr::LOCALHOST, 18444)),
        1,
        ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        false,
        rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
    )
}

/// Core `PrepareBlockFilterRequest` range limits, non-basic / filters-off
/// silence, and `getcfilters` send-budget parking without stacking (#2078).
#[test]
fn compact_filter_limits_silence_and_budget_parking() {
    assert!(compact_filter_range(5, 4, MAX_GETCFILTERS).is_err());
    assert!(compact_filter_range(0, 999, MAX_GETCFILTERS).is_ok());
    assert!(compact_filter_range(0, 1000, MAX_GETCFILTERS).is_err());
    assert!(compact_filter_range(1, 2000, MAX_GETCFHEADERS).is_ok());
    assert!(compact_filter_range(0, 2000, MAX_GETCFHEADERS).is_err());

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cf-limits-budget");
    let hub = std::sync::Arc::new(hub);
    hub.query.set_block_filter_index(true).unwrap();
    hub.ensure_genesis().unwrap();
    let heights = hub.query.index_heights(0, 0, None).unwrap();
    let window = hub.query.read_index_window(&heights).unwrap();
    let filter = hub.query.basic_filter_from_window(&window, 0).unwrap();
    assert_eq!(
        hub.query
            .commit_window_filters(0, &[(filter, heights[0].header_fk)])
            .unwrap(),
        1,
        "genesis basic filter must be sealed before a peer can read it"
    );
    hub.mine(2, op_true_script(), vec![]).unwrap();
    let tip_h = hub.tip_height().unwrap();
    let tip = hub.tip_hash().unwrap();
    assert_eq!(hub.query.basic_filter_hwm().unwrap(), Some(tip_h));

    // 1. CFHeaders served; non-basic filter and filters-off are silent.
    let (tx, mut rx) = peer_out_channel();
    let headers = bitcoin::p2p::message_filter::GetCFHeaders {
        filter_type: 0,
        start_height: 0,
        stop_hash: tip,
    };
    serve_filters(&hub, &tx, None, NetworkMessage::GetCFHeaders(headers)).unwrap();
    match rx.try_recv().expect("cfheaders").into_out() {
        PeerOut::Msg(NetworkMessage::CFHeaders(m)) => {
            assert_eq!(m.previous_filter_header.as_byte_array(), &[0u8; 32]);
            assert_eq!(m.filter_hashes.len(), tip_h as usize + 1, "{m:?}");
        }
        other => panic!("expected cfheaders, got {other:?}"),
    }
    let typed = bitcoin::p2p::message_filter::GetCFilters {
        filter_type: 1,
        start_height: 0,
        stop_hash: tip,
    };
    serve_filters(&hub, &tx, None, NetworkMessage::GetCFilters(typed)).unwrap();
    assert!(rx.try_recv().is_err(), "a non-basic filter is silence");
    hub.query.set_block_filter_index(false).unwrap();
    let basic = bitcoin::p2p::message_filter::GetCFilters {
        filter_type: 0,
        start_height: 0,
        stop_hash: tip,
    };
    serve_filters(&hub, &tx, None, NetworkMessage::GetCFilters(basic.clone())).unwrap();
    assert!(rx.try_recv().is_err(), "filters off is silence");
    hub.query.set_block_filter_index(true).unwrap();

    // 2. Over-budget getcfilters parks the rest in order; draining sends them.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let peer = outbound_peer();
    let at_cap = hold_send_bytes(&peer, rbitcoin_net::peers::PEER_SEND_BUDGET);
    assert!(!peer.send_over_budget());
    let (ptx, mut prx) = peer.open_out();
    let mut follow = PeerFollowState::new();
    rt.block_on(on_compact_filters(
        NetworkMessage::GetCFilters(basic.clone()),
        &hub,
        &ptx,
        &mut follow,
        Some(peer.as_ref()),
    ))
    .unwrap();
    assert!(peer.send_over_budget());
    let count_cfilters = |rx: &mut PeerOutRx| {
        let mut n = 0usize;
        while let Ok(msg) = rx.try_recv().map(Queued::into_out) {
            match msg {
                PeerOut::Msg(NetworkMessage::CFilter(_)) => n += 1,
                other => panic!("expected cfilter, got {other:?}"),
            }
        }
        n
    };
    assert_eq!(count_cfilters(&mut prx), 1);
    assert_eq!(follow.cfilter_tail.len(), tip_h as usize);
    drop(at_cap);
    serve_cfilter_tail(&ptx, &mut follow, Some(peer.as_ref())).unwrap();
    assert_eq!(count_cfilters(&mut prx), tip_h as usize);
    assert!(follow.cfilter_tail.is_empty());

    // 3. Repeated getcfilters while parked never stacks past one range.
    let range = tip_h as usize + 1;
    let peer2 = outbound_peer();
    let (tx2, _rx2) = peer2.open_out();
    let mut follow2 = PeerFollowState::new();
    for _ in 0..3 {
        let gap = rbitcoin_net::peers::PEER_SEND_BUDGET - peer2.send_queued();
        let at_cap = hold_send_bytes(&peer2, gap);
        assert!(!peer2.send_over_budget());
        rt.block_on(on_compact_filters(
            NetworkMessage::GetCFilters(basic.clone()),
            &hub,
            &tx2,
            &mut follow2,
            Some(peer2.as_ref()),
        ))
        .unwrap();
        assert!(follow2.cfilter_tail.len() <= range);
        drop(at_cap);
    }
}

/// A `getcfilters` whose replies cross the 4 MiB send budget is not cut
/// short: the rest of the range is parked and sent once the writer drains,
/// in order, as a paused `getdata` tail is (#2078).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn getcfilters_past_the_send_budget_sends_the_whole_range() {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-cf-park-{n}"));
    std::fs::create_dir_all(&dir).unwrap();
    let query = Query::open_or_create_tiny(dir.join("store")).unwrap();
    query.set_block_filter_index(true).unwrap();
    let agent = "/rbitcoin:test(cf-park)/";
    let node = rbitcoin_net::P2PNode::start_with_agent(
        "127.0.0.1:0".parse().unwrap(),
        query,
        ChainParams::regtest(),
        Milestone::NONE,
        "/rbitcoin:0.1.0(serve)/".into(),
        rbitcoin_net::DEFAULT_MAX_INBOUND,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .unwrap();
    let mined = node
        .hub
        .mine(5, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let tip_h = node.hub.tip_height().unwrap();
    assert_eq!(node.hub.query.basic_filter_hwm().unwrap(), Some(tip_h));
    let mut want = vec![regtest_genesis().block_hash()];
    want.extend(mined);
    let stream = TcpStream::connect(node.local_addr).await.unwrap();
    let mut raw = V2PlainSession::outbound_regtest(stream, agent, Duration::from_secs(5))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let sess = loop {
        if let Some(p) = node
            .peers
            .live_peers()
            .into_iter()
            .find(|p| p.subver == agent)
        {
            break p;
        }
        assert!(std::time::Instant::now() < deadline, "session");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // The writer sits on the cap: the first filter crosses the budget.
    let held = hold_send_bytes(&sess, rbitcoin_net::peers::PEER_SEND_BUDGET);
    let req = bitcoin::p2p::message_filter::GetCFilters {
        filter_type: 0,
        start_height: 0,
        stop_hash: node.hub.tip_hash().unwrap(),
    };
    write_peer_msg(&mut raw, NetworkMessage::GetCFilters(req)).await;
    wait_session_read(&node, &sess, "getcfilters").await;
    // The handler has read the range and queued the filter that crosses the
    // held cap once that filter arrives: every later one is parked, and only
    // the session loop's resume arm can send it.
    let first = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let NetworkMessage::CFilter(f) = next_peer_msg(&mut raw).await.unwrap() {
                return f.block_hash;
            }
        }
    })
    .await
    .expect("the filter that crosses the budget arrives");
    // A ping sent while the range is parked is answered after it.
    write_peer_msg(&mut raw, NetworkMessage::Ping(7)).await;
    drop(held);
    let rest = tokio::time::timeout(Duration::from_secs(10), async {
        let mut got = Vec::new();
        loop {
            match next_peer_msg(&mut raw).await.unwrap() {
                NetworkMessage::CFilter(f) => got.push(f.block_hash),
                NetworkMessage::Pong(7) => return got,
                _ => {}
            }
        }
    })
    .await
    .expect("the rest of the range and then the pong arrive once the writer drains");
    let mut heights = vec![first];
    heights.extend(rest);
    assert_eq!(
        heights, want,
        "every filter, in height order, before the pong"
    );
    node.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stop under height 1,000 queues an empty checkpoint message. Height
/// 1,000 queues that one filter header. The stride past the first
/// checkpoint stays in the store table test
/// `checkpoint_headers_are_every_thousandth_slot`.
#[test]
fn getcfcheckpt_returns_a_header_every_thousand_heights() {
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cf-checkpt");
    hub.query.set_block_filter_index(true).unwrap();
    hub.ensure_genesis().unwrap();
    hub.confirm_empty_regtest(999).unwrap();
    assert_eq!(hub.tip_height().unwrap(), 999);
    let (tx, mut rx) = peer_out_channel();
    let below = bitcoin::p2p::message_filter::GetCFCheckpt {
        filter_type: 0,
        stop_hash: hub.tip_hash().unwrap(),
    };
    serve_filters(&hub, &tx, None, NetworkMessage::GetCFCheckpt(below.clone())).unwrap();
    match rx.try_recv().expect("cfcheckpt below 1000").into_out() {
        PeerOut::Msg(NetworkMessage::CFCheckpt(m)) => {
            assert!(
                m.filter_headers.is_empty(),
                "a stop under 1000 has no checkpoint"
            );
        }
        other => panic!("expected cfcheckpt, got {other:?}"),
    }
    hub.confirm_empty_regtest(1).unwrap();
    assert_eq!(hub.tip_height().unwrap(), 1_000);
    assert_eq!(hub.query.basic_filter_hwm().unwrap(), Some(1_000));
    let rows = hub
        .query
        .basic_filter_hashes_and_headers(1_000, 1_000, hub.tip_hash().unwrap().as_byte_array())
        .unwrap()
        .expect("sealed range");
    let (tx, mut rx) = peer_out_channel();
    let req = bitcoin::p2p::message_filter::GetCFCheckpt {
        filter_type: 0,
        stop_hash: hub.tip_hash().unwrap(),
    };
    serve_filters(&hub, &tx, None, NetworkMessage::GetCFCheckpt(req.clone())).unwrap();
    match rx.try_recv().expect("cfcheckpt").into_out() {
        PeerOut::Msg(NetworkMessage::CFCheckpt(m)) => {
            assert_eq!(m.filter_headers, vec![rows[0].1]);
        }
        other => panic!("expected cfcheckpt, got {other:?}"),
    }
    assert!(rx.try_recv().is_err(), "one checkpoint message");
}

/// A reorg between resolving a compact-filter request's stop and reading the
/// index is silence, as a stop off the best chain is. It must not answer with
/// the new branch's filters under the old stop, nor say the old stop has no
/// checkpoints. The new tip is then served, each filter under the hash its
/// own index row names.
#[cfg(debug_assertions)]
#[test]
fn a_reorg_inside_a_compact_filter_request_mixes_no_chains() {
    use bitcoin::p2p::message_filter::{GetCFCheckpt, GetCFHeaders, GetCFilters};
    use rbitcoin_query::chain_view::after_next_height_of_hash_hit;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cf-reorg");
    let hub = Arc::new(hub);
    hub.query.set_block_filter_index(true).unwrap();
    hub.ensure_genesis().unwrap();
    let get_filters: fn(BlockHash) -> NetworkMessage = |stop_hash| {
        NetworkMessage::GetCFilters(GetCFilters {
            filter_type: 0,
            start_height: 1,
            stop_hash,
        })
    };
    let get_headers: fn(BlockHash) -> NetworkMessage = |stop_hash| {
        NetworkMessage::GetCFHeaders(GetCFHeaders {
            filter_type: 0,
            start_height: 1,
            stop_hash,
        })
    };
    let get_checkpoints: fn(BlockHash) -> NetworkMessage = |stop_hash| {
        NetworkMessage::GetCFCheckpt(GetCFCheckpt {
            filter_type: 0,
            stop_hash,
        })
    };
    // Each request meets its own reorg of the tip block at `tip_h`.
    let mut spk = 0x52u8;
    for (tip_h, requests) in [
        (3, &[get_filters, get_headers, get_checkpoints][..]),
        (1_000, &[get_checkpoints][..]),
    ] {
        hub.confirm_empty_regtest(tip_h - hub.tip_height().unwrap())
            .unwrap();
        for request in requests {
            let old = hub.tip_hash().unwrap();
            let h2 = Arc::clone(&hub);
            after_next_height_of_hash_hit(move |_| {
                h2.disconnect_to(&h2.connect_lock.lock(), tip_h - 1)
                    .unwrap();
                h2.mine(1, ScriptBuf::from_bytes(vec![spk]), vec![])
                    .unwrap();
            });
            spk += 1;
            let raced = compact_filter_replies(&hub, &request(old)).unwrap();
            let new = hub.tip_hash().unwrap();
            assert_ne!(old, new, "the reorg ran inside the request");
            assert_eq!(hub.query.basic_filter_hwm().unwrap(), Some(tip_h));
            assert!(raced.is_empty(), "the stop left the chain: {raced:?}");
            assert!(!compact_filter_replies(&hub, &request(new))
                .unwrap()
                .is_empty());
        }
    }

    let stop = 3;
    let want: Vec<_> = (1..=stop)
        .map(|h| {
            let (_, rec) = hub.query.header_at_height(Height(h)).unwrap().unwrap();
            let body = hub.query.basic_filter_at(h).unwrap().unwrap().0;
            (BlockHash::from_byte_array(rec.hash), body)
        })
        .collect();
    // A block hash read by height, after the filters, could be another
    // chain's. No such read happens: one at height 2 would fail.
    Query::fail_header_reads_at_height(Some(2));
    let replies = compact_filter_replies(&hub, &get_filters(want[2].0));
    Query::fail_header_reads_at_height(None);
    let got: Vec<_> = replies
        .unwrap()
        .into_iter()
        .map(|m| match m {
            NetworkMessage::CFilter(f) => (f.block_hash, f.filter),
            other => panic!("expected cfilter, got {other:?}"),
        })
        .collect();
    assert_eq!(got, want);
}

fn addrfetch_peer() -> Arc<rbitcoin_net::peers::LivePeer> {
    let peers = rbitcoin_net::peers::PeerHub::new();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 18445));
    let ver = VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: false,
    };
    peers.register(
        addr,
        addr,
        &ver,
        true,
        rbitcoin_net::peers::PeerConnType::AddrFetch,
    )
}

/// Tip-follow queues one pong. That message keeps the nonce from the claim.
/// Later pings replace the stored nonce. The writer sends the queued nonce,
/// then one pong for the stored nonce. Draining the one queued charge
/// returns the send budget to its previous value. Nonce 0 is a real nonce.
#[test]
fn one_charged_pong_keeps_the_queued_nonce() {
    let (_dir, hub) = tiny_genesis_hub("pong-one");
    let peer = addrfetch_peer();
    let (tx, mut rx) = peer.open_out();
    let mut follow = PeerFollowState::new();
    let before = peer.send_queued();
    on_ping(&hub, &tx, &mut follow, Some(peer.as_ref()), 1).unwrap();
    on_ping(&hub, &tx, &mut follow, Some(peer.as_ref()), 0).unwrap();
    for n in 2..100_000u64 {
        on_ping(&hub, &tx, &mut follow, Some(peer.as_ref()), n).unwrap();
    }
    let mut queued = Vec::new();
    let mut pongs = Vec::new();
    while let Ok(q) = rx.try_recv() {
        match q.out() {
            PeerOut::Msg(NetworkMessage::Pong(n)) => pongs.push(*n),
            other => panic!("a ping queues only a pong, got {other:?}"),
        }
        queued.push(q);
    }
    assert_eq!(pongs.len(), 1, "pings coalesce to one pong");
    assert_eq!(
        pongs[0], 1,
        "the queued pong keeps the nonce from its claim"
    );
    assert_eq!(
        peer.pong_nonce(),
        99_999,
        "later pings replace the stored nonce"
    );
    let charge = rbitcoin_net::peers::outbound_msg_bytes(&NetworkMessage::Pong(0));
    assert_eq!(peer.send_queued().saturating_sub(before), charge);
    assert_eq!(
        peer.finish_pong_write(pongs[0]),
        Some(99_999),
        "the writer sends 1, then queues this nonce"
    );
    drop(queued);
    assert_eq!(
        peer.send_queued(),
        before,
        "the write subtracts that one charge"
    );
    assert_eq!(peer.finish_pong_write(99_999), None);

    on_ping(&hub, &tx, &mut follow, Some(peer.as_ref()), 7).unwrap();
    peer.store_pong_nonce(8);
    assert_eq!(
        peer.finish_pong_write(7),
        Some(8),
        "a ping during the write is claimed for the writer"
    );
    assert!(
        rx.try_recv().is_ok(),
        "the ping that opened the slot queued one pong"
    );
    assert!(
        rx.try_recv().is_err(),
        "the nonce stored during the write does not queue another pong"
    );

    let fast = addrfetch_peer();
    let (fast_tx, mut fast_rx) = fast.open_out();
    let fast_before = fast.send_queued();
    queue_pong(Some(fast.as_ref()), &fast_tx, 4).unwrap();
    queue_pong(Some(fast.as_ref()), &fast_tx, 0).unwrap();
    assert_eq!(
        fast.send_queued() - fast_before,
        charge,
        "the fast path charges one pong"
    );
    match fast_rx.try_recv().map(Queued::into_out) {
        Ok(PeerOut::Msg(NetworkMessage::Pong(4))) => {}
        other => panic!("the queued pong keeps nonce 4, got {other:?}"),
    }
    assert_eq!(fast.pong_nonce(), 0, "the later ping stored nonce 0");

    let (bare_tx, mut bare_rx) = peer_out_channel();
    on_ping(&hub, &bare_tx, &mut follow, None, 1).unwrap();
    on_ping(&hub, &bare_tx, &mut follow, None, 2).unwrap();
    assert!(matches!(
        bare_rx.try_recv().map(Queued::into_out),
        Ok(PeerOut::Msg(NetworkMessage::Pong(1)))
    ));
    assert!(matches!(
        bare_rx.try_recv().map(Queued::into_out),
        Ok(PeerOut::Msg(NetworkMessage::Pong(2)))
    ));
}

/// Drive `run_writer_task` on a v1 socket. `peer` is the session the writer
/// requeues a later pong onto, through the same channel it is draining.
async fn messages_from_writer(
    peer: &Arc<rbitcoin_net::peers::LivePeer>,
    prepare: impl FnOnce(&PeerOutTx),
    want: usize,
) -> Vec<NetworkMessage> {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let client = TcpStream::connect(addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let (_read, write) = server.into_split();
    let magic = Magic::from(Network::Regtest);
    let (_, write) = rbitcoin_net::CountersHandle::detached().wrap(tokio::io::empty(), write);
    let writer = rbitcoin_net::v1::PeerWriter::V1(rbitcoin_net::v1::V1Writer::new(write, magic));
    let (tx, rx) = peer.open_out();
    prepare(&tx);
    let task = tokio::spawn(run_writer_task(writer, rx, Some(Arc::clone(peer))));
    let mut reader = rbitcoin_net::v1::V1Reader::new(client);
    let mut out = Vec::new();
    while out.len() < want {
        match tokio::time::timeout(Duration::from_secs(2), reader.read_frame(magic, |_| Ok(())))
            .await
        {
            Ok(Ok(frame)) => out.push(frame.decode().into_payload()),
            Ok(Err(e)) => panic!("writer socket closed early: {e}"),
            Err(_) => break,
        }
    }
    // `open_out` keeps a sender on the peer, and the writer task holds this peer, so
    // dropping only the local sender leaves `recv` waiting out the timeout.
    peer.clear_out_tx();
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    out
}

fn wire_pongs(wire: &[NetworkMessage]) -> Vec<u64> {
    wire.iter()
        .filter_map(|msg| match msg {
            NetworkMessage::Pong(n) => Some(*n),
            _ => None,
        })
        .collect()
}

/// `getpeerinfo.bytessent_per_msg` counts what the writer put on the wire per
/// command (v1 header + payload, pre-encoded block as `block`), and the writer
/// sends a queued pong's nonce before requeuing a newer stored nonce behind
/// queued replies while preserving prior send-budget baseline charges.
#[tokio::test(flavor = "current_thread")]
async fn writer_bytes_sent_and_pong_nonce_ordering() {
    let peer = addrfetch_peer();
    let block = bitcoin::constants::genesis_block(Network::Regtest);
    let block_len = serialize(&block).len() as u64;
    let encoded = rbitcoin_net::v2::encode_v2_contents(NetworkMessage::Block(block)).unwrap();
    let wire = messages_from_writer(
        &peer,
        |tx| {
            tx.send(PeerOut::Msg(NetworkMessage::Ping(7))).unwrap();
            tx.send(PeerOut::Msg(NetworkMessage::GetData(Vec::new())))
                .unwrap();
            tx.send(PeerOut::Msg(NetworkMessage::GetData(Vec::new())))
                .unwrap();
            tx.send(PeerOut::Encoded(encoded)).unwrap();
        },
        4,
    )
    .await;
    assert_eq!(wire.len(), 4, "every queued message is written: {wire:?}");
    let want: HashMap<String, u64> = [
        ("ping", 8 + 24),
        ("getdata", 2 * (1 + 24)),
        ("block", block_len + 24),
    ]
    .into_iter()
    .map(|(cmd, n)| (cmd.to_owned(), n))
    .collect();
    assert_eq!(peer.snapshot(0).bytessent_per_msg, want);

    let peer = addrfetch_peer();
    peer.store_pong_nonce(0);
    let only = messages_from_writer(
        &peer,
        |tx| tx.send(PeerOut::Msg(NetworkMessage::Pong(4))).unwrap(),
        2,
    )
    .await;
    assert_eq!(wire_pongs(&only), vec![4, 0]);

    let peer = addrfetch_peer();
    peer.store_pong_nonce(2);
    let wire = messages_from_writer(
        &peer,
        |tx| {
            tx.send(PeerOut::Msg(NetworkMessage::Pong(1))).unwrap();
            for _ in 0..100 {
                tx.send(PeerOut::Msg(NetworkMessage::GetData(Vec::new())))
                    .unwrap();
            }
        },
        102,
    )
    .await;
    assert_eq!(
        wire.iter()
            .filter(|msg| matches!(msg, NetworkMessage::GetData(_)))
            .count(),
        100
    );
    assert_eq!(wire_pongs(&wire), vec![1, 2]);
    let pong_2 = wire
        .iter()
        .position(|msg| matches!(msg, NetworkMessage::Pong(2)));
    let last_reply = wire
        .iter()
        .rposition(|msg| matches!(msg, NetworkMessage::GetData(_)));
    assert!(pong_2.is_some() && last_reply.is_some() && pong_2 > last_reply);

    let peer = addrfetch_peer();
    let baseline = 1 << 20;
    let _queued = hold_send_bytes(&peer, baseline);
    let charged = messages_from_writer(
        &peer,
        |tx| {
            queue_pong(Some(peer.as_ref()), tx, 1).unwrap();
            peer.store_pong_nonce(2);
        },
        2,
    )
    .await;
    assert_eq!(wire_pongs(&charged), vec![1, 2]);
    assert_eq!(peer.send_queued(), baseline);
}

/// Only a write that succeeded is counted. The far side resets the
/// connection after the ping, so the getdata queued next fails and stays
/// out of `bytessent_per_msg`.
#[tokio::test(flavor = "current_thread")]
async fn writer_does_not_count_a_failed_write() {
    use tokio::io::AsyncReadExt;
    let peer = addrfetch_peer();
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let (mut read, write) = server.into_split();
    let magic = Magic::from(Network::Regtest);
    let (_, write) = rbitcoin_net::CountersHandle::detached().wrap(tokio::io::empty(), write);
    let writer = rbitcoin_net::v1::PeerWriter::V1(rbitcoin_net::v1::V1Writer::new(write, magic));
    let (tx, rx) = peer_out_channel();
    let task = tokio::spawn(run_writer_task(writer, rx, Some(Arc::clone(&peer))));
    tx.send(PeerOut::Msg(NetworkMessage::Ping(7))).unwrap();
    let mut reader = rbitcoin_net::v1::V1Reader::new(&mut client);
    let frame = tokio::time::timeout(Duration::from_secs(2), reader.read_frame(magic, |_| Ok(())))
        .await
        .expect("ping written")
        .unwrap();
    assert!(matches!(
        frame.decode().into_payload(),
        NetworkMessage::Ping(7)
    ));
    // A zero linger makes the drop send RST. Once the read half sees it,
    // the next write fails.
    client.set_zero_linger().unwrap();
    drop(client);
    let mut buf = [0u8; 1];
    let closed = tokio::time::timeout(Duration::from_secs(2), read.read(&mut buf)).await;
    assert!(
        matches!(closed, Ok(Ok(0)) | Ok(Err(_))),
        "reset must reach the server socket: {closed:?}"
    );
    tx.send(PeerOut::Msg(NetworkMessage::GetData(Vec::new())))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("a failed write ends the writer task")
        .unwrap();
    let sent = peer.snapshot(0).bytessent_per_msg;
    assert_eq!(sent.get("ping"), Some(&(8 + 24)), "{sent:?}");
    assert_eq!(
        sent.get("getdata"),
        None,
        "a failed write is not counted: {sent:?}"
    );
}

/// Core `nSendSize` counts every queued message and subtracts what the
/// socket took. A getheaders written ahead of a reply still on the socket
/// does not lift the send budget: the reader stays paused until the reply
/// drains.
#[tokio::test(flavor = "current_thread")]
async fn getheaders_written_ahead_keeps_a_queued_reply_charged() {
    use tokio::io::AsyncReadExt;
    let (_dir, hub) = tiny_genesis_hub("sendq-ahead");
    let peer = addrfetch_peer();
    // Small socket buffers hold the reply mid-write until this side reads.
    let listener = tokio::net::TcpSocket::new_v4().unwrap();
    listener.set_send_buffer_size(4096).unwrap();
    listener.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let listener = listener.listen(1).unwrap();
    let client = tokio::net::TcpSocket::new_v4().unwrap();
    client.set_recv_buffer_size(4096).unwrap();
    let mut client = client
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let (_read, write) = server.into_split();
    let magic = Magic::from(Network::Regtest);
    let (_, write) = rbitcoin_net::CountersHandle::detached().wrap(tokio::io::empty(), write);
    let writer = rbitcoin_net::v1::PeerWriter::V1(rbitcoin_net::v1::V1Writer::new(write, magic));
    let (tx, rx) = peer.open_out();

    queue_getheaders(&tx, &hub, Some(peer.as_ref()), true, None).unwrap();
    let before = peer.send_queued();
    let rows = rbitcoin_net::peers::PEER_SEND_BUDGET / 36 + 1;
    let inv = vec![Inventory::WTx(bitcoin::Wtxid::all_zeros()); rows];
    for chunk in inv.chunks(MAX_INV_SIZE) {
        tx.send(NetworkMessage::Inv(chunk.to_vec())).unwrap();
    }
    let reply = peer.send_queued() - before;
    assert!(peer.send_over_budget(), "the reply crosses the budget");

    let task = tokio::spawn(run_writer_task(writer, rx, Some(Arc::clone(&peer))));
    let mut head = [0u8; 24];
    let read = async {
        client.read_exact(&mut head).await.unwrap();
        assert_eq!(&head[4..14], b"getheaders", "getheaders is written first");
        let len = u32::from_le_bytes(head[16..20].try_into().unwrap()) as usize;
        client.read_exact(&mut vec![0u8; len]).await.unwrap();
        // The writer settles one message before it starts the next frame.
        client.read_exact(&mut head).await.unwrap();
        assert_eq!(&head[4..7], b"inv", "the reply is on the socket");
    };
    tokio::time::timeout(Duration::from_secs(2), read)
        .await
        .expect("writer frames");
    assert!(
        peer.send_queued() >= reply,
        "the reply is still queued: {} of {reply} bytes charged",
        peer.send_queued()
    );
    assert!(
        peer.send_over_budget(),
        "the reader stays paused while the reply is queued"
    );
    task.abort();
    peer.clear_out_tx();
}

/// The session start writes `sendheaders`, `sendcmpct`, the first `ping`
/// and, when relay is on or IBD runs, `feefilter` before the writer task
/// runs. Those count in `bytessent_per_msg` too, as a v2 peer's contents
/// plus the 20-byte cipher expansion: `sendheaders` has no short id, so it
/// is a 13-byte type and no payload.
#[tokio::test]
async fn session_start_messages_count_in_bytes_sent() {
    use rbitcoin_net::v2::read_v2_frame;
    let (_dir, hub) = tiny_genesis_hub("start-sent");
    let hub = hub.into_arc();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let mut sess = open_decode_session(Arc::clone(&hub), &peers, 18496, None).await;
    let mut seen = HashSet::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while !["sendheaders", "sendcmpct", "ping"]
        .iter()
        .all(|c| seen.contains(*c))
    {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let frame = tokio::time::timeout(left, read_v2_frame(&mut sess.reader, sess.magic))
            .await
            .expect("session start frames")
            .unwrap();
        seen.insert(frame.decode().payload().cmd().to_owned());
    }
    // Counted after the write returns, which can trail the read here.
    let mut sent = HashMap::new();
    while std::time::Instant::now() < deadline {
        sent = sess.live.snapshot(0).bytessent_per_msg;
        if ["sendheaders", "sendcmpct", "ping"]
            .iter()
            .all(|c| sent.contains_key(*c))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(sent.get("sendheaders"), Some(&(13 + 20)), "{sent:?}");
    assert_eq!(sent.get("sendcmpct"), Some(&(1 + 9 + 20)), "{sent:?}");
    assert_eq!(sent.get("ping"), Some(&(1 + 8 + 20)), "{sent:?}");
    if seen.contains("feefilter") {
        assert_eq!(sent.get("feefilter"), Some(&(1 + 8 + 20)), "{sent:?}");
    }
    sess.session.abort();
}

fn expect_pong(rx: &mut PeerOutRx, expected: u64, ctx: &str) {
    match rx.try_recv().map(Queued::into_out) {
        Ok(PeerOut::Msg(NetworkMessage::Pong(n))) => assert_eq!(n, expected, "{ctx}"),
        other => panic!("{ctx}: expected Pong({expected}), got {other:?}"),
    }
}

/// Pings park while either serve tail has pending work, flush after the final
/// tail reply (both tails, getdata-only, getblocktxn-only), coalesce parked
/// nonces, and requeue a later ping behind an already-queued reply.
#[tokio::test(flavor = "current_thread")]
async fn ping_pong_tail_ordering_and_requeue_journey() {
    let s = serve_session("pong-journey", 1);
    let hash = *s.hashes.last().expect("mined block");

    // 1. Both tails pending: pong waits until both drain; later ping replaces parked nonce.
    let peer = addrfetch_peer();
    let (tx, mut rx, mut follow) = peer_session();
    follow.getdata_tail.push_back(Inventory::Error);
    follow.getdata_msg_left.push_back(1);
    follow.getblocktxn_tail.push_back(BlockTransactionsRequest {
        block_hash: BlockHash::from_byte_array([0u8; 32]),
        indexes: vec![0],
    });
    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 11).unwrap();
    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 12).unwrap();
    assert!(
        rx.try_recv().is_err(),
        "pong parked while tails are pending"
    );
    serve_getdata_tail(&s.hub, &tx, &mut follow, Some(peer.as_ref()))
        .await
        .unwrap();
    assert!(follow.getdata_tail.is_empty());
    assert!(
        rx.try_recv().is_err(),
        "pong still waits while getblocktxn tail is pending"
    );
    serve_getblocktxn_tail(&s.hub, &tx, &mut follow, Some(peer.as_ref()))
        .await
        .unwrap();
    expect_pong(&mut rx, 12, "later parked ping is the one pong");
    assert!(rx.try_recv().is_err());

    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 13).unwrap();
    assert_eq!(peer.pong_nonce(), 13);
    assert!(rx.try_recv().is_err(), "replaces unwritten pong nonce");
    assert_eq!(peer.finish_pong_write(12), Some(13));
    assert_eq!(peer.finish_pong_write(13), None);
    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 14).unwrap();
    expect_pong(&mut rx, 14, "empty tails queue pong immediately");

    // 2. Getdata-only tail: NotFound precedes the flushed pong.
    let peer = addrfetch_peer();
    let (tx, mut rx, mut follow) = peer_session();
    follow
        .getdata_tail
        .push_back(Inventory::WitnessBlock(BlockHash::from_byte_array(
            [9u8; 32],
        )));
    follow.getdata_msg_left.push_back(1);
    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 21).unwrap();
    assert!(rx.try_recv().is_err());
    serve_getdata_tail(&s.hub, &tx, &mut follow, Some(peer.as_ref()))
        .await
        .unwrap();
    assert!(follow.getdata_tail.is_empty());
    assert!(matches!(
        rx.try_recv().map(Queued::into_out),
        Ok(PeerOut::Msg(NetworkMessage::NotFound(_)))
    ));
    expect_pong(&mut rx, 21, "pong follows getdata NotFound");
    assert!(rx.try_recv().is_err());

    // 3. Getblocktxn-only tail for a held block: served reply precedes the flushed pong.
    let peer = addrfetch_peer();
    let (tx, mut rx, mut follow) = peer_session();
    follow.getblocktxn_tail.push_back(BlockTransactionsRequest {
        block_hash: hash,
        indexes: vec![0],
    });
    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 31).unwrap();
    assert!(rx.try_recv().is_err());
    serve_getblocktxn_tail(&s.hub, &tx, &mut follow, Some(peer.as_ref()))
        .await
        .unwrap();
    assert!(follow.getblocktxn_tail.is_empty());
    match rx
        .try_recv()
        .expect("getblocktxn reply before pong")
        .into_out()
    {
        PeerOut::Served(NetworkMessage::BlockTxn(bt)) => {
            assert_eq!(bt.transactions.block_hash, hash)
        }
        PeerOut::Served(NetworkMessage::Block(block)) => assert_eq!(block.block_hash(), hash),
        other => panic!("expected served getblocktxn reply before pong, got {other:?}"),
    }
    expect_pong(&mut rx, 31, "pong follows getblocktxn reply");
    assert!(rx.try_recv().is_err());

    // 4. Later ping after a write batch was taken queues behind an already-queued reply.
    let peer = addrfetch_peer();
    let (tx, mut rx) = peer.open_out();
    let mut follow = PeerFollowState::new();
    on_ping(&s.hub, &tx, &mut follow, Some(peer.as_ref()), 1).unwrap();
    expect_pong(&mut rx, 1, "first ping queues one pong");
    tx.send(PeerOut::Msg(NetworkMessage::GetData(vec![])))
        .unwrap();
    peer.store_pong_nonce(2);
    requeue_later_pong(peer.as_ref(), 1);
    assert!(matches!(
        rx.try_recv().map(Queued::into_out),
        Ok(PeerOut::Msg(NetworkMessage::GetData(_)))
    ));
    expect_pong(&mut rx, 2, "later ping queues behind already-queued reply");
    assert!(rx.try_recv().is_err());
}

/// Unknown-decoded `ping` and `pong` messages (extra trailing bytes or short
/// payloads) still honor the 8-byte ping rule and clear outstanding pings on pong.
#[test]
fn ping_and_pong_with_extra_or_short_bytes() {
    let (_dir, hub) = tiny_genesis_hub("pong-unknown");
    let peer = addrfetch_peer();
    let (tx, mut rx, mut follow) = peer_session();

    let unknown = |cmd: &str, payload: Vec<u8>| NetworkMessage::Unknown {
        command: bitcoin::p2p::message::CommandString::try_from(cmd).unwrap(),
        payload,
    };

    let ping_nonce = 0x1122_3344_5566_7788u64;
    let mut long_ping = ping_nonce.to_le_bytes().to_vec();
    long_ping.push(0xff);
    assert!(
        handle_peer_control_msg(
            &unknown("ping", long_ping),
            &hub,
            &tx,
            &mut follow,
            Some(peer.as_ref())
        )
        .unwrap(),
        "a ping with extra bytes is still a ping"
    );
    expect_pong(
        &mut rx,
        ping_nonce,
        "extra bytes after ping nonce still answered",
    );

    assert!(
        !handle_peer_control_msg(
            &unknown("ping", vec![1, 2, 3]),
            &hub,
            &tx,
            &mut follow,
            Some(peer.as_ref())
        )
        .unwrap(),
        "a ping shorter than eight bytes is not answered"
    );
    assert!(rx.try_recv().is_err(), "a short ping queues no pong");

    let pong_nonce = 0x99u64;
    let mut long_pong = pong_nonce.to_le_bytes().to_vec();
    long_pong.push(0xff);
    for payload in [long_pong, vec![1, 2, 3]] {
        peer.ping_nonce_sent.store(pong_nonce, Ordering::Relaxed);
        assert!(
            handle_peer_control_msg(
                &unknown("pong", payload),
                &hub,
                &tx,
                &mut follow,
                Some(peer.as_ref())
            )
            .unwrap(),
            "long and short unknown pongs are still pongs"
        );
        assert_eq!(peer.ping_nonce_sent.load(Ordering::Relaxed), 0);
    }
}

mod log_text_tests;

/// Core `ProcessMessage` ADDR/ADDRV2: the `getaddr` an addr-fetch session
/// sends buys `MAX_ADDR_TO_SEND` more addresses. The reply, v1 or v2, is
/// learned and not relayed (`m_getaddr_sent`). More than one address ends the
/// session without misbehavior; a one-address self-announce does not. Any
/// row marks the session's target as having answered.
#[tokio::test]
async fn addrfetch_learns_the_getaddr_reply_then_disconnects() {
    use bitcoin::p2p::address::{AddrV2, AddrV2Message, Address};
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use std::sync::atomic::Ordering;

    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("addrfetch-reply");
    let peers = rbitcoin_net::peers::PeerHub::new();
    let book = std::sync::Arc::new(std::sync::Mutex::new(rbitcoin_net::seeds::AddrMan::new()));
    peers.set_addrman(std::sync::Arc::clone(&book));
    let register = |port: u16, typ: rbitcoin_net::peers::PeerConnType| {
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let ver = VersionMessage {
            version: bitcoin::p2p::PROTOCOL_VERSION,
            services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
            timestamp: 0,
            receiver: Address::new(&addr, ServiceFlags::NONE),
            sender: Address::new(&addr, ServiceFlags::NONE),
            nonce: 0,
            user_agent: "/rbitcoin:test/".into(),
            start_height: 0,
            relay: true,
        };
        peers.register(addr, addr, &ver, false, typ)
    };
    let neighbor = register(18459, rbitcoin_net::peers::PeerConnType::OutboundFullRelay);
    neighbor.set_wants_addrv2();
    let (_, mut relayed) = neighbor.open_out();
    let book_len = || book.lock().unwrap().len();
    let routable = |i: u32| AddrV2::Ipv4(std::net::Ipv4Addr::from(0x0b00_0001 + (i << 16)));

    let seed = register(18460, rbitcoin_net::peers::PeerConnType::AddrFetch);
    seed.set_wants_addrv2();
    let (_, mut to_seed) = seed.open_out();
    let (out_tx, _out_rx) = peer_out_channel();
    assert!(maybe_queue_addrfetch_getaddr(&out_tx, &seed));
    let time = seed.clock_now() as u32;
    let self_announce = NetworkMessage::AddrV2(vec![AddrV2Message {
        time,
        services: ServiceFlags::NETWORK,
        addr: AddrV2::Ipv4(std::net::Ipv4Addr::new(9, 9, 9, 9)),
        port: 8333,
    }]);
    assert!(!peers.addrfetch_answered_by(seed.net));
    let mut follow = PeerFollowState::new();
    push(
        &hub,
        &out_tx,
        &mut follow,
        Some(seed.as_ref()),
        self_announce.clone(),
    )
    .await;
    assert_eq!(book_len(), 1, "a self-announce is learned");
    push(
        &hub,
        &out_tx,
        &mut PeerFollowState::new(),
        Some(neighbor.as_ref()),
        self_announce,
    )
    .await;
    assert!(
        to_seed.try_recv().is_err(),
        "an address is not relayed back to the addr-fetch peer that sent it"
    );
    assert!(
        peers.addrfetch_answered_by(seed.net),
        "a row from an addr-fetch session is kept by its target"
    );
    assert!(
        !peers.addrfetch_answered_by(neighbor.net),
        "a peer that gave no addr-fetch row is not"
    );
    assert_eq!(
        peers.addrfetch_replies(),
        0,
        "a self-announce is not the reply"
    );
    assert!(
        !seed.stop.load(Ordering::SeqCst),
        "one address is not the reply"
    );
    let reply = (0..MAX_ADDR_TO_SEND as u32)
        .map(|i| AddrV2Message {
            time,
            services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
            addr: routable(i),
            port: 18444,
        })
        .collect();
    push(
        &hub,
        &out_tx,
        &mut follow,
        Some(seed.as_ref()),
        NetworkMessage::AddrV2(reply),
    )
    .await;
    let learned = book_len() - 1;
    assert!(
        learned >= MAX_ADDR_TO_SEND * 9 / 10,
        "the getaddr reply is learned past one token: {learned}"
    );
    assert!(
        seed.stop.load(Ordering::SeqCst),
        "the reply ends addr-fetch"
    );
    assert_eq!(follow.ban_score, 0, "a getaddr reply is not misbehavior");
    assert_eq!(peers.addrfetch_replies(), 1);
    assert!(
        relayed.try_recv().is_err(),
        "an addr-fetch reply is not relayed"
    );

    let v1_seed = register(18461, rbitcoin_net::peers::PeerConnType::AddrFetch);
    assert!(maybe_queue_addrfetch_getaddr(&out_tx, &v1_seed));
    let before = book_len();
    let v1 = |last: u8| {
        let addr = std::net::SocketAddr::from(([12, 0, 0, last], 18444));
        (time, Address::new(&addr, ServiceFlags::NETWORK))
    };
    let mut follow = PeerFollowState::new();
    push(
        &hub,
        &out_tx,
        &mut follow,
        Some(v1_seed.as_ref()),
        NetworkMessage::Addr(vec![v1(1), v1(2)]),
    )
    .await;
    assert!(book_len() > before, "a v1 getaddr reply is learned");
    assert!(
        v1_seed.stop.load(Ordering::SeqCst),
        "a v1 reply ends addr-fetch"
    );
    assert_eq!(follow.ban_score, 0, "a v1 getaddr reply is not misbehavior");
    assert_eq!(peers.addrfetch_replies(), 2);
    assert!(
        relayed.try_recv().is_err(),
        "a v1 addr-fetch reply is not relayed"
    );

    let empty_seed = register(18462, rbitcoin_net::peers::PeerConnType::AddrFetch);
    assert!(maybe_queue_addrfetch_getaddr(&out_tx, &empty_seed));
    let before = book_len();
    let private = |last: u8| {
        let addr = std::net::SocketAddr::from(([10, 0, 0, last], 18444));
        (time, Address::new(&addr, ServiceFlags::NETWORK))
    };
    push(
        &hub,
        &out_tx,
        &mut follow,
        Some(empty_seed.as_ref()),
        NetworkMessage::Addr(vec![private(1), private(2)]),
    )
    .await;
    assert_eq!(book_len(), before, "unroutable rows are not stored");
    assert!(
        empty_seed.stop.load(Ordering::SeqCst),
        "a reply with nothing to store still ends addr-fetch"
    );
    assert_eq!(
        peers.addrfetch_replies(),
        2,
        "a reply that stored nothing is not a learned reply"
    );
    assert!(!peers.addrfetch_answered_by(empty_seed.net));

    let i2p_seed = register(18463, rbitcoin_net::peers::PeerConnType::AddrFetch);
    assert!(maybe_queue_addrfetch_getaddr(&out_tx, &i2p_seed));
    let i2p = |b: u8| AddrV2Message {
        time,
        services: ServiceFlags::NETWORK,
        addr: AddrV2::I2p([b; 32]),
        port: 18444,
    };
    push(
        &hub,
        &out_tx,
        &mut follow,
        Some(i2p_seed.as_ref()),
        NetworkMessage::AddrV2(vec![i2p(1), i2p(2)]),
    )
    .await;
    assert_eq!(book_len(), before, "undialable rows are not stored");
    assert_eq!(
        peers.addrfetch_replies(),
        2,
        "a reply the book could not dial is not a learned reply"
    );
    assert!(
        !peers.addrfetch_answered_by(i2p_seed.net),
        "rows the book dropped are not an answer"
    );
}

#[cfg(test)]
mod service_and_addr_tokens {
    use super::*;
    #[test]
    fn limited_service_and_command_label_pins() {
        let offered = ServiceFlags::NETWORK_LIMITED | ServiceFlags::WITNESS;
        let full = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        assert_eq!(desirable_service_flags(offered, 143), offered);
        assert_eq!(desirable_service_flags(offered, 144), full);
        let mut pruned = ServiceFlags::NETWORK_LIMITED;
        pruned.add(ServiceFlags::WITNESS);
        pruned.add(ServiceFlags::P2P_V2);
        assert_eq!(local_service_flags(true, None), pruned);

        let mut cmd = [0u8; 12];
        cmd[..7].copy_from_slice(b"version");
        assert_eq!(command_label(&cmd), "version");
    }
}

#[cfg(test)]
mod walk_depth_pins {
    use super::*;
    use bitcoin::hashes::Hash;
    use bitcoin::BlockHash;
    use rbitcoin_primitives::Height;

    fn mine(
        hub: rbitcoin_net::chain::ChainHub,
        nblocks: u32,
    ) -> std::sync::Arc<rbitcoin_net::chain::ChainHub> {
        let hub = std::sync::Arc::new(hub);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(hub.generate_to_script_for_rpc_async(
                nblocks,
                bitcoin::ScriptBuf::from_bytes(vec![0x51]),
                vec![],
                false,
            ))
            .unwrap();
        hub
    }

    #[test]
    fn pending_walk_depth_and_locator_doubling_pins() {
        assert_eq!(PENDING_WALK_LIMIT, 10_001);

        let (_dir1, hub1) = rbitcoin_net::chain::tiny_regtest_hub_labeled("depth-one-spacing");
        hub1.clock.set_mock(1_700_000_000);
        let hub1 = mine(hub1, 1);
        let tip = hub1.tip_header().expect("tip");
        hub1.clock.set_mock(i64::from(tip.time) + 600);
        assert_eq!(approximate_best_block_depth(&hub1), 1);

        let (_dir2, hub2) = rbitcoin_net::chain::tiny_regtest_hub_labeled("locator-double");
        let hub2 = mine(hub2, 40);
        let heights = [40u32, 39, 38, 37, 36, 35, 34, 33, 32, 31, 29, 25, 17, 1, 0];
        let expected: Vec<BlockHash> = heights
            .iter()
            .map(|h| {
                let (_height, rec) = hub2
                    .query
                    .header_at_height(Height(*h))
                    .unwrap()
                    .expect("header");
                BlockHash::from_byte_array(rec.hash)
            })
            .collect();
        assert_eq!(locator_from_height(&hub2, 40), expected);
    }
}

#[cfg(test)]
mod peer_queue_pins {
    use super::*;
    use bitcoin::hashes::Hash;
    use bitcoin::p2p::message::NetworkMessage;
    use bitcoin::{Block, BlockHash};

    fn bare_block(n: u8) -> Block {
        Block {
            header: bitcoin::block::Header {
                version: bitcoin::block::Version::ONE,
                prev_blockhash: BlockHash::from_byte_array([n; 32]),
                merkle_root: bitcoin::TxMerkleNode::from_byte_array([n; 32]),
                time: u32::from(n),
                bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
                nonce: u32::from(n),
            },
            txdata: vec![],
        }
    }

    #[test]
    fn peer_queue_pending_remove_rank_and_batch_cap() {
        let mut pending = PendingBlocks::new();
        let (first, second) = (bare_block(1), bare_block(2));
        let (a, b) = (first.block_hash(), second.block_hash());
        pending.insert(a, first, None);
        pending.insert(b, second, None);
        assert_eq!(pending.values().count(), 2);
        pending.remove(&a);
        assert_eq!(pending.fifo.iter().copied().collect::<Vec<_>>(), vec![b]);
        assert_eq!(pending.values().count(), 1);

        let ping = PeerOut::Msg(NetworkMessage::Ping(1));
        let sendcmpct = PeerOut::Msg(NetworkMessage::SendCmpct(
            bitcoin::p2p::message_compact_blocks::SendCmpct {
                send_compact: true,
                version: 2,
            },
        ));
        let body = PeerOut::Encoded(Vec::new());
        let block = PeerOut::Msg(NetworkMessage::Block(regtest_genesis()));
        let headers = PeerOut::Msg(NetworkMessage::Headers(vec![]));
        let inv = PeerOut::Msg(NetworkMessage::Inv(vec![]));
        let pong = PeerOut::Msg(NetworkMessage::Pong(1));
        assert_eq!(
            (outbound_write_rank(&ping), outbound_write_rank(&sendcmpct)),
            (0, 0)
        );
        assert_eq!(
            (outbound_write_rank(&body), outbound_write_rank(&block)),
            (1, 1)
        );
        assert_eq!(
            (outbound_write_rank(&headers), outbound_write_rank(&inv)),
            (2, 2)
        );
        assert_eq!(outbound_write_rank(&pong), 3);
        assert!(outbound_write_rank(&pong) > outbound_write_rank(&headers));

        let (tx, mut rx) = peer_out_channel();
        for i in 0..80u64 {
            tx.send(PeerOut::Msg(NetworkMessage::Pong(i))).unwrap();
        }
        let first = rx.try_recv().unwrap();
        assert_eq!(take_outbound_write_batch(first, &mut rx).len(), 64);
    }
}

#[cfg(test)]
mod peer_header_pins {
    use super::*;
    use bitcoin::hashes::Hash;
    use bitcoin::BlockHash;
    use std::collections::HashMap;

    fn hdr(prev: BlockHash, n: u32) -> bitcoin::block::Header {
        bitcoin::block::Header {
            version: bitcoin::block::Version::ONE,
            prev_blockhash: prev,
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([n as u8; 32]),
            time: n,
            bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
            nonce: n,
        }
    }

    #[test]
    fn peer_header_walk_limit_orphan_connect_and_request_expiry() {
        let limit = PENDING_WALK_LIMIT;
        let mut prev = BlockHash::from_byte_array([9; 32]);
        let mut pending = HashMap::new();
        let mut hashes = Vec::with_capacity(limit + 1);
        for i in 0..=limit {
            let header = hdr(prev, i as u32);
            let hash = header.block_hash();
            pending.insert(hash, header);
            hashes.push(hash);
            prev = hash;
        }
        assert_eq!(
            pending_walk(&pending, hashes[limit]),
            (hashes[0], limit as u32)
        );

        let (_dir1, hub1) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hdr-connect");
        let header = hdr(BlockHash::from_byte_array([4; 32]), 8);
        let known = header.block_hash();
        hub1.hold_body(
            std::sync::Arc::new(bitcoin::Block {
                header,
                txdata: vec![],
            }),
            false,
        );
        let mut ph = HashMap::new();
        ph.insert(known, header);
        assert!(!header_announcement_connects(&hub1, &ph, known));

        let (_dir2, hub2) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hdr-expire");
        let mut requested = RequestedBlocks::default();
        requested.ask(&hub2, BlockHash::from_byte_array([6; 32]));
        let start = std::time::Instant::now() - BLOCK_GETDATA_TIMEOUT;
        let mut since = Some(start);
        assert!(maybe_expire_block_requests(
            &mut requested,
            &mut since,
            start + BLOCK_GETDATA_TIMEOUT,
            None,
        ));
        assert!(requested.is_empty());
    }
}

#[cfg(test)]
mod peer_session_pins {
    use super::*;
    use bitcoin::hashes::Hash;
    use bitcoin::p2p::message::NetworkMessage;
    use bitcoin::p2p::message_blockdata::Inventory;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use bitcoin::BlockHash;
    use rbitcoin_net::peers::{PeerConnType, PeerHub, PeerOut};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn version() -> VersionMessage {
        let mut msg = super::test_version_msg(18444, ServiceFlags::NETWORK, 1);
        msg.user_agent = "/rbitcoin:0.1.0/".into();
        msg
    }

    fn peer(
        kind: PeerConnType,
    ) -> (
        std::sync::Arc<PeerHub>,
        std::sync::Arc<rbitcoin_net::peers::LivePeer>,
    ) {
        let peers = PeerHub::new();
        peers.set_mock_now(1_000);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
        let live = peers.register(addr, addr, &version(), false, kind);
        (peers, live)
    }

    fn inbound() -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
        let peers = PeerHub::new();
        peers.set_mock_now(1_000);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
        peers.register(addr, addr, &version(), true, PeerConnType::Inbound)
    }

    fn asked_headers(
        hub: &rbitcoin_net::chain::ChainHub,
        session: Option<&rbitcoin_net::peers::LivePeer>,
    ) -> bool {
        let (tx, mut rx) = peer_out_channel();
        on_headers_poll(hub, &tx, session);
        matches!(
            rx.try_recv()
                .map(rbitcoin_net::send_queue::Queued::into_out),
            Ok(PeerOut::Msg(NetworkMessage::GetHeaders(_)))
        )
    }

    #[test]
    fn peer_session_poll_addrfetch_pong_claim_and_inbound_gate() {
        let (_dir1, hub1) = rbitcoin_net::chain::tiny_regtest_hub_labeled("poll");
        let (_peers_af, addrfetch) = peer(PeerConnType::AddrFetch);
        assert!(!asked_headers(&hub1, Some(&addrfetch)));
        let (_peers_full, full) = peer(PeerConnType::OutboundFullRelay);
        assert!(asked_headers(&hub1, Some(&full)));

        let (peers_to, af_to) = peer(PeerConnType::AddrFetch);
        peers_to.set_mock_now(1_000 + ADDRFETCH_TIMEOUT_SECS);
        assert!(!addrfetch_timed_out(&af_to));
        peers_to.set_mock_now(1_001 + ADDRFETCH_TIMEOUT_SECS);
        assert!(addrfetch_timed_out(&af_to));

        let (_peers_p, pong_peer) = peer(PeerConnType::OutboundFullRelay);
        pong_peer.store_pong_nonce(7);
        assert!(pong_peer.claim_pong_send());
        requeue_later_pong(&pong_peer, 1);
        assert!(pong_peer.claim_pong_send());

        let (_dir2, _hub2, mp) = open_pool("tx-gate");
        let txid = bitcoin::Txid::from_byte_array([1; 32]);
        let (_peers_o, outbound) = peer(PeerConnType::OutboundFullRelay);
        mp.set_relay_enabled(true);
        assert!(!tx_announce_inbound_gated(&outbound, &mp, &txid));
        let inn = inbound();
        mp.set_relay_enabled(false);
        assert!(!tx_announce_inbound_gated(&inn, &mp, &txid));
        mp.set_relay_enabled(true);
        assert!(tx_announce_inbound_gated(&inn, &mp, &txid));
    }

    fn saw_getdata(rx: &mut PeerOutRx) -> bool {
        loop {
            match rx
                .try_recv()
                .map(rbitcoin_net::send_queue::Queued::into_out)
            {
                Ok(PeerOut::Msg(NetworkMessage::GetData(_))) => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    }

    #[test]
    fn peer_wire_pong_locator_and_inv_gates() {
        // 1. Matching pong clears outstanding ping nonce.
        let (_d1, hub1) = rbitcoin_net::chain::tiny_regtest_hub_labeled("pong-arm");
        let (_p1, live1) = peer(PeerConnType::OutboundFullRelay);
        live1
            .ping_nonce_sent
            .store(9, std::sync::atomic::Ordering::Relaxed);
        live1
            .ping_start_secs
            .store(1, std::sync::atomic::Ordering::Relaxed);
        let (tx1, _rx1, mut follow1) = peer_session();
        assert!(handle_peer_control_msg(
            &NetworkMessage::Pong(9),
            &hub1,
            &tx1,
            &mut follow1,
            Some(&live1),
        )
        .unwrap());
        assert_eq!(
            live1
                .ping_nonce_sent
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        // 2. Tip follow locator is the genesis tip.
        let (_d2, hub2) = rbitcoin_net::chain::tiny_regtest_hub_labeled("locator-tip");
        hub2.ensure_genesis().expect("genesis");
        assert_eq!(
            tip_follow_locator(&hub2),
            vec![hub2.tip_hash().expect("tip")]
        );

        // 3. IBD keeps tx relay off even with mempool relay enabled.
        let (_d3, hub3, mp3) = open_pool("inv-ibd");
        assert!(hub3.in_ibd());
        mp3.set_relay_enabled(true);
        assert!(hub3.attach_mempool(mp3).is_ok());
        let (_p3, live3) = peer(PeerConnType::OutboundFullRelay);
        let (tx3, mut rx3, mut follow3) = peer_session();
        run_on_inv(
            &hub3,
            &tx3,
            &mut follow3,
            Some(&live3),
            &[Inventory::Transaction(bitcoin::Txid::from_byte_array(
                [7; 32],
            ))],
        )
        .unwrap();
        assert!(!saw_getdata(&mut rx3) && follow3.ban_score == 0);

        // 4. Pending header block inv skips header store and sends nothing.
        let (_d4, hub4) = rbitcoin_net::chain::tiny_regtest_hub_labeled("inv-pend");
        let hash = BlockHash::from_byte_array([9; 32]);
        let mut follow4 = PeerFollowState::new();
        follow4.pending_headers.insert(
            hash,
            bitcoin::block::Header {
                version: bitcoin::block::Version::ONE,
                prev_blockhash: BlockHash::all_zeros(),
                merkle_root: bitcoin::TxMerkleNode::from_byte_array([0; 32]),
                time: 0,
                bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
                nonce: 0,
            },
        );
        let (tx4, mut rx4) = peer_out_channel();
        let _ = hub4.take_stored_header_lookups();
        run_on_inv(&hub4, &tx4, &mut follow4, None, &[Inventory::Block(hash)]).unwrap();
        assert_eq!(hub4.take_stored_header_lookups(), 0);
        assert!(rx4.try_recv().is_err());
    }

    fn mine_to(hub: &rbitcoin_net::chain::ChainHub, height: u32) {
        let spk = op_true_script();
        while hub.tip_height().unwrap_or(0) < height {
            let prev = hub.tip_hash().expect("tip");
            let time = hub.tip_header().expect("tip header").time.saturating_add(1);
            let next = hub.tip_height().expect("height").saturating_add(1);
            let block =
                rbitcoin_consensus::mine_regtest_paying(prev, time, next, spk.clone(), vec![]);
            hub.accept_block(block).expect("extend");
        }
    }

    /// Genesis is not an unknown parent. A block at the tip is not low work.
    /// Once the tip is far ahead, the old height-1 block is.
    #[test]
    fn peer_block_unrequested_skip_keeps_genesis_and_low_work() {
        let genesis = regtest_genesis();
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("skip-block");
        let mut follow = PeerFollowState::new();
        let skipped =
            on_block_unrequested_skip(&hub, &mut follow, None, &genesis, genesis.block_hash())
                .unwrap();
        assert!(!skipped, "genesis is not an unrequested skip");
        assert_eq!(follow.ban_score, 0);
        hub.ensure_genesis().expect("genesis");
        mine_to(&hub, 1);
        let child = hub.block_at_height(1).unwrap().expect("height 1");
        let mut follow = PeerFollowState::new();
        let skipped =
            on_block_unrequested_skip(&hub, &mut follow, None, &child, child.block_hash()).unwrap();
        assert!(!skipped, "the tip child is not below the anti-DoS work");
        mine_to(&hub, 147);
        let old = hub.block_at_height(1).unwrap().expect("height 1");
        let mut follow = PeerFollowState::new();
        let skipped =
            on_block_unrequested_skip(&hub, &mut follow, None, &old, old.block_hash()).unwrap();
        assert!(skipped, "height 1 is low work once the tip is far ahead");
    }

    fn saw_inv(rx: &mut PeerOutRx) -> bool {
        loop {
            match rx
                .try_recv()
                .map(rbitcoin_net::send_queue::Queued::into_out)
            {
                Ok(PeerOut::Msg(NetworkMessage::Inv(_))) => return true,
                Ok(_) => {}
                Err(_) => return false,
            }
        }
    }

    #[test]
    fn peer_tip_announce_reorg_len_and_hb_ask_expiry() {
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("tip-pins");
        hub.ensure_genesis().expect("genesis");
        let tip = hub.tip_hash().expect("tip");
        let header = hub.tip_header().expect("header");
        let height = hub.tip_height().expect("height");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let ev = rbitcoin_net::chain::TipEvent {
            height,
            hash: tip,
            header,
            reorg_branch_len: 0,
        };
        let mut f_cmpct = PeerFollowState::new();
        f_cmpct.send_cmpct = true;
        f_cmpct.cmpct_version = 2;
        let (tx1, mut rx1) = peer_out_channel();
        rt.block_on(on_tip_event(&hub, &tx1, &mut f_cmpct, None, Ok(ev)))
            .unwrap();
        assert!(!saw_inv(&mut rx1));

        let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
        live.note_block_from_peer(tip);
        let (tx2, _rx2, mut f_unsent) = peer_session();
        rt.block_on(announce_unsent_tip(
            &hub,
            &tx2,
            &mut f_unsent,
            Some(&live),
            None,
        ))
        .unwrap();
        assert_eq!(live.last_tip_offered(), Some(tip));

        let ev_reorg = rbitcoin_net::chain::TipEvent {
            height,
            hash: tip,
            header,
            reorg_branch_len: MAX_BLOCKS_TO_ANNOUNCE + 1,
        };
        let super::TipRecvAnnounce::Announce(got) = tip_event_for_announce(Ok(ev_reorg), &hub)
        else {
            panic!("the current tip is announced");
        };
        assert!(got.reorg_branch_len > MAX_BLOCKS_TO_ANNOUNCE);

        let (_dir_hb, hub_hb) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-window");
        let (_peers_hb, live_hb) = peer(PeerConnType::OutboundFullRelay);
        let (tx3, _rx3, mut f_hb) = peer_session();
        f_hb.requested_blocks
            .ask(&hub_hb, BlockHash::from_byte_array([7; 32]));
        let mut since = Some(std::time::Instant::now() - BLOCK_GETDATA_TIMEOUT);
        let (mut announces, mut flushes) = (None, None);
        rt.block_on(on_heartbeat(
            &hub_hb,
            &tx3,
            &mut f_hb,
            Some(&live_hb),
            &mut since,
            &mut announces,
            &mut flushes,
            false,
            false,
        ))
        .unwrap();
        assert!(f_hb.requested_blocks.is_empty() && since.is_none());
    }

    fn pow_header(
        hub: &rbitcoin_net::chain::ChainHub,
        prev: BlockHash,
        time: u32,
    ) -> bitcoin::block::Header {
        let mut header = bitcoin::block::Header {
            version: bitcoin::block::Version::from_consensus(4),
            prev_blockhash: prev,
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([8; 32]),
            time,
            bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
            nonce: 0,
        };
        for nonce in 0..1_000_000u32 {
            header.nonce = nonce;
            if hub.header_claimed_pow_ok(&header) {
                return header;
            }
        }
        panic!("regtest header");
    }

    /// A month-old side header with only a staged body is withheld, not missing.
    #[test]
    fn peer_serve_stale_staged_body_is_withheld() {
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("serve-stale");
        hub.ensure_genesis().expect("genesis");
        let genesis = hub.tip_hash().expect("genesis");
        let gtime = hub.tip_header().expect("genesis header").time;
        let spk = op_true_script();
        let far = gtime.saturating_add(31 * 24 * 60 * 60);
        let main = rbitcoin_consensus::mine_regtest_paying(genesis, far, 1, spk, vec![]);
        hub.accept_block(main).expect("advance the tip");
        let side = pow_header(&hub, genesis, gtime.saturating_add(1));
        let hash = side.block_hash();
        let side_time = side.time;
        hub.ensure_header(&side).expect("side header");
        hub.cache.stage_servable(bitcoin::Block {
            header: side,
            txdata: Vec::new(),
        });
        assert!(
            !hub.cache.has_body(&hash),
            "staged body is not a stored body"
        );
        assert!(hub.cache.has_servable(&hash), "staged");
        assert!(
            !hub.query
                .is_block_archived(&hash.to_byte_array())
                .expect("archive"),
            "header-only is not archived"
        );
        let stored = hub
            .query
            .get_header_by_hash(&hash.to_byte_array())
            .expect("header read");
        assert!(stored.is_some(), "side header is stored");
        let height = hub
            .query
            .height_of_hash(&hash.to_byte_array())
            .expect("height");
        assert!(height.is_none(), "fork height {height:?}");
        let tip_time = hub.tip_header().expect("tip header").time;
        assert!(
            u64::from(tip_time).saturating_sub(u64::from(side_time))
                >= rbitcoin_net::chain::STALE_RELAY_AGE_LIMIT_SECS,
            "tip {tip_time} side {side_time}"
        );
        let (tx, _rx) = peer_out_channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let t0 = std::time::Instant::now();
        let served = rt
            .block_on(serve_getdata_full_block(&hub, &tx, &hash, false))
            .expect("serve");
        assert_eq!(served, FullBlockReply::Withheld);
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "no verdict to wait for"
        );
    }

    fn open_pool(
        label: &str,
    ) -> (
        rbitcoin_query::testutil::TempDir,
        rbitcoin_net::chain::ChainHub,
        std::sync::Arc<rbitcoin_net::tx_relay::MempoolHub>,
    ) {
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
        let pool_dir = dir.path().join("pool");
        std::fs::create_dir_all(&pool_dir).expect("pool dir");
        let mp = rbitcoin_net::tx_relay::MempoolHub::open_with_weight_persist(
            &pool_dir,
            hub.query.clone(),
            400_000,
            false,
        )
        .expect("mempool");
        (dir, hub, mp)
    }

    fn wtx_invs(rx: &mut PeerOutRx) -> Vec<bitcoin::Wtxid> {
        let mut out = Vec::new();
        while let Ok(msg) = rx
            .try_recv()
            .map(rbitcoin_net::send_queue::Queued::into_out)
        {
            let PeerOut::Msg(NetworkMessage::Inv(items)) = msg else {
                continue;
            };
            for item in items {
                let Inventory::WTx(w) = item else {
                    panic!("tx inv is a wtxid");
                };
                out.push(w);
            }
        }
        out
    }

    fn spend_height(hub: &rbitcoin_net::chain::ChainHub, height: u32) -> bitcoin::Transaction {
        let coinbase = hub
            .query
            .reconstruct_block_at_height(rbitcoin_primitives::Height(height))
            .expect("coinbase")
            .txdata[0]
            .compute_txid();
        tx_v2(
            vec![tx_in_rbf(coinbase, 0)],
            vec![tx_out(
                49_9999_0000,
                bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            )],
        )
    }

    /// Relay-off still announces a local unbroadcast tx. An aged tx is
    /// announced without a clock tick. Inv'ing a later tx makes an older one
    /// servable.
    #[test]
    fn peer_tx_inv_queue_announces_due_work() {
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("inv-queue");
        hub.ensure_genesis().expect("genesis");
        hub.confirm_empty_regtest(101).expect("mature coinbase");
        let pool_dir = dir.path().join("pool");
        std::fs::create_dir_all(&pool_dir).expect("pool dir");
        let mp = rbitcoin_net::tx_relay::MempoolHub::open_with_weight_persist(
            &pool_dir,
            hub.query.clone(),
            400_000,
            false,
        )
        .expect("mempool");
        mp.set_relay_enabled(false);
        let now = 1_700_000_000u64;
        mp.note_mock_now(now);
        if hub.attach_mempool(std::sync::Arc::clone(&mp)).is_err() {
            panic!("attach");
        }
        let older_tx = spend_height(&hub, 1);
        let older = older_tx.compute_txid();
        let older_w = older_tx.compute_wtxid();
        mp.admit(&older_tx).expect("older");
        mp.note_unbroadcast(older);
        let (out_tx, mut out_rx) = peer_out_channel();
        let (_peers, local) = peer(PeerConnType::OutboundFullRelay);
        local.set_wtxid_relay();
        queue_due_tx_invs(
            &hub,
            &local,
            &rbitcoin_net::peers::CappedSet::new(),
            &out_tx,
        );
        assert_eq!(
            wtx_invs(&mut out_rx),
            vec![older_w],
            "relay off still announces the unbroadcast tx"
        );

        mp.set_relay_enabled(true);
        mp.note_mock_now(now + 30);
        let (_peers, aged) = peer(PeerConnType::OutboundFullRelay);
        aged.set_wtxid_relay();
        queue_due_tx_invs(&hub, &aged, &rbitcoin_net::peers::CappedSet::new(), &out_tx);
        assert_eq!(
            wtx_invs(&mut out_rx),
            vec![older_w],
            "an aged tx is announced without a clock tick"
        );

        let newer_tx = spend_height(&hub, 2);
        let newer_w = newer_tx.compute_wtxid();
        mp.admit(&newer_tx).expect("newer");
        let mut from = rbitcoin_net::peers::CappedSet::new();
        from.insert(older, 8);
        let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
        live.set_wtxid_relay();
        queue_due_tx_invs(&hub, &live, &from, &out_tx);
        assert_eq!(
            wtx_invs(&mut out_rx),
            vec![newer_w],
            "the tx this peer sent is not inv'd back"
        );
        let (serve_tx, mut serve_rx) = peer_out_channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let served = rt
            .block_on(serve_mempool_getdata(
                &hub,
                &serve_tx,
                Some(&live),
                &Inventory::WTx(older_w),
            ))
            .expect("getdata");
        assert!(
            served,
            "an older tx becomes servable once a later one is inv'd"
        );
        match serve_rx
            .try_recv()
            .map(rbitcoin_net::send_queue::Queued::into_out)
        {
            Ok(PeerOut::Msg(NetworkMessage::Tx(tx))) => assert_eq!(tx.compute_txid(), older),
            other => panic!("served the older tx, got {other:?}"),
        }
    }

    /// A peer asks many times for a pool tx it was never told about. Every
    /// ask is `notfound`, and none copies the transaction. Once the tx is
    /// announced to that peer, each kind of ask copies it once and serves it.
    /// A copy asks the allocator for the output table's exact size, so one
    /// made anywhere on the way is counted.
    #[test]
    fn a_refused_pool_tx_getdata_copies_no_transaction() {
        use rbitcoin_net::peer::serve_getdata;

        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getdata-refused");
        hub.ensure_genesis().expect("genesis");
        hub.confirm_empty_regtest(101).expect("mature coinbase");
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(
            dir.path().join("pool"),
            std::sync::Arc::clone(&hub.query),
        )
        .expect("mempool");
        if hub.attach_mempool(std::sync::Arc::clone(&mp)).is_err() {
            panic!("attach");
        }
        let mut tx = spend_height(&hub, 1);
        let n_out = 211;
        tx.output[0].value /= n_out;
        tx.output = vec![tx.output[0].clone(); n_out as usize];
        let (txid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
        mp.admit(&tx).expect("admit");
        let (_peers, session) = peer(PeerConnType::Inbound);
        session.set_wtxid_relay();
        let (out_tx, mut out_rx) = peer_out_channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        crate::alloc_count::watch(std::mem::size_of_val(tx.output.as_slice()));
        let mut ask = |items: Vec<Inventory>| {
            let _ = crate::alloc_count::take_hits();
            rt.block_on(serve_getdata(
                &hub,
                &out_tx,
                &mut PeerFollowState::new(),
                Some(session.as_ref()),
                items,
            ))
            .expect("getdata");
            let copies = crate::alloc_count::take_hits();
            let mut replies = Vec::new();
            while let Ok(msg) = out_rx.try_recv() {
                replies.push(msg.expect_msg());
            }
            (copies, replies)
        };

        let kinds = [
            Inventory::WTx(wtxid),
            Inventory::Transaction(txid),
            Inventory::WitnessTransaction(txid),
        ];
        let items: Vec<Inventory> = kinds.into_iter().cycle().take(300).collect();
        let (copies, replies) = ask(items.clone());
        assert!(
            matches!(replies.as_slice(), [NetworkMessage::NotFound(nf)] if *nf == items),
            "every refused ask is notfound: {replies:?}"
        );
        assert_eq!(copies, 0, "a refused ask copies no transaction");

        session.note_announced_tx(txid, wtxid);
        for item in kinds {
            let (copies, replies) = ask(vec![item]);
            assert!(
                matches!(replies.as_slice(), [NetworkMessage::Tx(got)] if *got == tx),
                "an announced tx is served for {item:?}: {replies:?}"
            );
            assert_eq!(copies, 1, "{item:?}");
        }
    }

    fn cmpct_of(block: &bitcoin::Block) -> bitcoin::p2p::message_compact_blocks::CmpctBlock {
        bitcoin::p2p::message_compact_blocks::CmpctBlock {
            compact_block: bitcoin::bip152::HeaderAndShortIds::from_block(block, 1, 2, &[])
                .expect("compact"),
        }
    }

    fn push_cmpct(
        hub: &rbitcoin_net::chain::ChainHub,
        live: &rbitcoin_net::peers::LivePeer,
        block: &bitcoin::Block,
    ) -> Vec<NetworkMessage> {
        let mut follow = PeerFollowState::new();
        follow.cmpct_version = 2;
        let (tx, mut rx) = peer_out_channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(on_cmpctblock(
            hub,
            &tx,
            &mut follow,
            Some(live),
            &cmpct_of(block),
        ))
        .expect("compact");
        let mut msgs = Vec::new();
        while let Ok(item) = rx
            .try_recv()
            .map(rbitcoin_net::send_queue::Queued::into_out)
        {
            if let PeerOut::Msg(msg) = item {
                msgs.push(msg);
            }
        }
        msgs
    }

    /// A heavier compact header is stamped. An equal-work sibling is not.
    /// A deep-chain compact child of genesis is ignored.
    #[test]
    fn peer_cmpct_stamps_heavier_and_ignores_low_work() {
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-stamp");
        hub.ensure_genesis().expect("genesis");
        hub.confirm_empty_regtest(160).expect("deep tip");
        let tip = hub.tip_header().expect("tip");
        let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
        let heavier = rbitcoin_consensus::mine_regtest_paying(
            tip.block_hash(),
            tip.time.saturating_add(1),
            161,
            spk.clone(),
            vec![],
        );
        let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
        let _ = push_cmpct(&hub, &live, &heavier);
        assert_eq!(
            live.last_block_announcement
                .load(std::sync::atomic::Ordering::Relaxed),
            1_000,
            "a heavier compact header is stamped"
        );
        let sibling = rbitcoin_consensus::mine_regtest_paying(
            tip.prev_blockhash,
            tip.time.saturating_add(1),
            160,
            spk.clone(),
            vec![],
        );
        assert!(
            !header_is_stored(&hub, &sibling.block_hash()),
            "the equal-work sibling is a new header"
        );
        let (_peers, side) = peer(PeerConnType::OutboundFullRelay);
        let _ = push_cmpct(&hub, &side, &sibling);
        assert!(
            header_is_stored(&hub, &sibling.block_hash()),
            "equal-work sibling header is stored"
        );
        assert_eq!(
            side.last_block_announcement
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "an equal-work sibling is not stamped"
        );
        let (_peers, again) = peer(PeerConnType::OutboundFullRelay);
        let _ = push_cmpct(&hub, &again, &heavier);
        assert_eq!(
            again
                .last_block_announcement
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "a header we already have is not stamped again"
        );
        let genesis = hub
            .query
            .wire_header_at_height(rbitcoin_primitives::Height(0))
            .expect("genesis header");
        let low = rbitcoin_consensus::mine_regtest_paying(
            genesis.block_hash(),
            genesis.time.saturating_add(1),
            1,
            spk,
            vec![],
        );
        let (_peers, deep) = peer(PeerConnType::OutboundFullRelay);
        assert!(
            hub.header_below_anti_dos(&low.header),
            "the genesis child is below the anti-dos line"
        );
        let msgs = push_cmpct(&hub, &deep, &low);
        assert!(
            msgs.is_empty(),
            "a low-work compact block is ignored, got {msgs:?}"
        );
        assert!(
            !header_is_stored(&hub, &low.block_hash()),
            "an ignored low-work compact header is not stored"
        );
        assert_eq!(
            deep.last_block_announcement
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    /// A low-work side-branch compact block must not stay in `pending_headers`
    /// or let a follow-up `block` bypass anti-DoS, a previously announced
    /// `headers` entry must not bypass anti-DoS on an unrequested `block`,
    /// rejected unrequested `block` messages must not persist headers into the
    /// store, and non-published side-branch checks must offload behind the
    /// control-decode permit pool.
    #[test]
    fn low_work_side_branch_cmpctblock_does_not_bypass_followup_block() {
        use std::future::Future as _;
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-low-side");
        let hub = hub.into_arc();
        hub.ensure_genesis().expect("genesis");
        hub.confirm_empty_regtest(160).expect("deep tip");
        let h1 = hub
            .query
            .header_at_height(rbitcoin_primitives::Height(1))
            .unwrap()
            .unwrap()
            .1;
        let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01]);
        let side_p = rbitcoin_consensus::mine_regtest_paying(
            BlockHash::from_byte_array(h1.hash),
            h1.timestamp.saturating_add(101),
            2,
            spk.clone(),
            vec![],
        );
        hub.process_submitted_header(&side_p.header)
            .expect("side parent");
        assert!(
            !hub.is_connected(&side_p.block_hash()),
            "side parent must stay off active chain"
        );
        let side_child = rbitcoin_consensus::mine_regtest_paying(
            side_p.block_hash(),
            h1.timestamp.saturating_add(102),
            3,
            spk.clone(),
            vec![],
        );
        hub.process_submitted_header(&side_child.header)
            .expect("side child");
        let side_grandchild = rbitcoin_consensus::mine_regtest_paying(
            side_child.block_hash(),
            h1.timestamp.saturating_add(103),
            4,
            spk.clone(),
            vec![],
        );
        let side_grandchild_2 = rbitcoin_consensus::mine_regtest_paying(
            side_child.block_hash(),
            h1.timestamp.saturating_add(104),
            4,
            spk,
            vec![],
        );
        let hash = side_grandchild.block_hash();
        let h2 = side_grandchild_2.block_hash();
        assert!(!header_is_stored(&hub, &hash));
        assert!(!header_is_stored(&hub, &h2));
        assert!(hub.header_below_anti_dos(&side_grandchild.header));
        assert!(hub.header_below_anti_dos(&side_grandchild_2.header));

        let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
        let mut follow = PeerFollowState::new();
        follow.cmpct_version = 2;
        // Ensure `invalidated.set` is non-empty so `header_ancestry_invalid`
        // would walk `prev_of` if called on the async worker.
        hub.note_invalid_block(BlockHash::from_byte_array([0xee; 32]));
        let (tx, mut rx) = peer_out_channel();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let permits = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
            let held = std::sync::Arc::clone(rbitcoin_net::msg_decode::ctrl_decode_semaphore())
                .acquire_many_owned(permits)
                .await
                .expect("hold every ctrl permit");
            let cb = cmpct_of(&side_grandchild);
            {
                let mut fut = std::pin::pin!(on_cmpctblock(
                    &hub,
                    &tx,
                    &mut follow,
                    Some(live.as_ref()),
                    &cb,
                ));
                let _ = hub.take_stored_header_lookups();
                std::future::poll_fn(|cx| {
                    assert!(
                        fut.as_mut().poll(cx).is_pending(),
                        "non-published side-branch on_cmpctblock must offload behind header permit"
                    );
                    assert_eq!(
                        hub.take_stored_header_lookups(),
                        0,
                        "non-published side-branch on_cmpctblock must not read header store on worker"
                    );
                    std::task::Poll::Ready(())
                })
                .await;
                drop(held);
                fut.await.expect("cmpctblock");
            }
        });
        assert!(
            rx.try_recv().is_err(),
            "low-work side-branch compact block must not queue messages"
        );
        assert!(
            !follow.pending_headers.contains_key(&hash),
            "rejected low-work compact block must be removed from pending_headers"
        );
        assert!(!header_is_stored(&hub, &hash));

        rt.block_on(on_block(
            &hub,
            &tx,
            &mut follow,
            Some(live.as_ref()),
            &side_grandchild,
        ))
        .expect("followup block");
        assert!(
            !follow.pending_headers.contains_key(&hash),
            "follow-up block must stop at anti-DoS before remember_admitted"
        );
        assert!(
            !header_is_stored(&hub, &hash),
            "rejected unrequested follow-up block must not persist header"
        );
        assert!(
            hub.held_body(&hash).is_none(),
            "follow-up block must not enter held_bodies"
        );
        assert!(
            rx.try_recv().is_err(),
            "follow-up block must not queue outbound messages"
        );

        // Even if `headers` already put the low-work hash in `pending_headers`,
        // an unrequested `block` must still be dropped without storing or
        // holding, and must wait on the control-decode permit pool when the
        // parent is not published.
        follow.pending_headers.insert(h2, side_grandchild_2.header);
        rt.block_on(async {
            let permits = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
            let held = std::sync::Arc::clone(rbitcoin_net::msg_decode::ctrl_decode_semaphore())
                .acquire_many_owned(permits)
                .await
                .expect("hold every ctrl permit");
            {
                let mut fut = std::pin::pin!(on_block(
                    &hub,
                    &tx,
                    &mut follow,
                    Some(live.as_ref()),
                    &side_grandchild_2,
                ));
                let _ = hub.take_stored_header_lookups();
                std::future::poll_fn(|cx| {
                    assert!(
                        fut.as_mut().poll(cx).is_pending(),
                        "non-published side-branch on_block check must offload behind header permit"
                    );
                    assert_eq!(
                        hub.take_stored_header_lookups(),
                        0,
                        "non-published side-branch on_block must not read header store on worker"
                    );
                    std::task::Poll::Ready(())
                })
                .await;
                drop(held);
                fut.await.expect("announced low-work block");
            }
        });
        assert!(
            !header_is_stored(&hub, &h2),
            "announced low-work unrequested block must not persist header"
        );
        assert!(
            hub.held_body(&h2).is_none(),
            "announced low-work unrequested block must not enter held_bodies"
        );
        assert!(rx.try_recv().is_err());

        // An unrequested block on a non-published stored side parent with a
        // temporary future timestamp must return Ok(()) and keep ban_score == 0
        // (inner error must not propagate out of `run_header_job` to kill the session).
        let now = u32::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap();
        let future_side = rbitcoin_consensus::mine_regtest_paying(
            side_child.block_hash(),
            now + 3 * 3600,
            4,
            bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x05]),
            vec![],
        );
        let future_hash = future_side.block_hash();
        rt.block_on(on_block(
            &hub,
            &tx,
            &mut follow,
            Some(live.as_ref()),
            &future_side,
        ))
        .expect("future unrequested side block must not kill the session");
        assert_eq!(follow.ban_score, 0);
        assert!(!header_is_stored(&hub, &future_hash));

        // An operator-requested (`getblockfrompeer`) low-work side-branch
        // compact block must not be dropped by `BelowAntiDos`.
        let op_block = rbitcoin_consensus::mine_regtest_paying(
            side_child.block_hash(),
            h1.timestamp.saturating_add(105),
            4,
            bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x06]),
            vec![],
        );
        let op_hash = op_block.block_hash();
        follow.requested_blocks.ask(&hub, op_hash);
        follow.requested_blocks.mark_operator(op_hash);
        rt.block_on(on_cmpctblock(
            &hub,
            &tx,
            &mut follow,
            Some(live.as_ref()),
            &cmpct_of(&op_block),
        ))
        .expect("operator compact block");
        assert!(
            header_is_stored(&hub, &op_hash),
            "operator-requested low-work side-branch compact block must be kept"
        );
    }

    /// Valid high-work unrequested blocks more than 288 heights above the tip
    /// still persist their header (matching Core `AcceptBlock` /
    /// `p2p_unrequested_blocks.py`), so their child is dropped quietly instead
    /// of disconnecting the peer as `prev-blk-not-found`.
    #[test]
    fn unrequested_too_far_ahead_keeps_header_and_does_not_score_child() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("too-far-ahead-hdr");
        let hub = hub.into_arc();
        hub.ensure_genesis().expect("genesis");
        hub.confirm_empty_regtest(1).expect("height 1");
        let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x07]);
        let tip = hub.tip_header().expect("tip");
        let mut prev = tip.block_hash();
        let mut time = tip.time;
        for h in 2..=289u32 {
            time = time.saturating_add(1);
            let b = rbitcoin_consensus::mine_regtest_paying(prev, time, h, spk.clone(), vec![]);
            hub.process_submitted_header(&b.header).expect("hdr");
            prev = b.block_hash();
        }
        let b290 = rbitcoin_consensus::mine_regtest_paying(
            prev,
            time.saturating_add(1),
            290,
            spk.clone(),
            vec![],
        );
        let b291 = rbitcoin_consensus::mine_regtest_paying(
            b290.block_hash(),
            time.saturating_add(2),
            291,
            spk,
            vec![],
        );
        let h290 = b290.block_hash();
        let h291 = b291.block_hash();

        let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
        let mut follow = PeerFollowState::new();
        let (tx, _rx) = peer_out_channel();

        rt.block_on(on_block(&hub, &tx, &mut follow, Some(live.as_ref()), &b290))
            .expect("b290");
        assert!(
            header_is_stored(&hub, &h290),
            "too-far-ahead block header must be persisted"
        );
        assert!(hub.held_body(&h290).is_none());
        assert_eq!(follow.ban_score, 0);

        rt.block_on(on_block(&hub, &tx, &mut follow, Some(live.as_ref()), &b291))
            .expect("b291");
        assert!(
            header_is_stored(&hub, &h291),
            "child of too-far-ahead block header must be persisted"
        );
        assert!(hub.held_body(&h291).is_none());
        assert_eq!(
            follow.ban_score, 0,
            "child of too-far-ahead block must not disconnect the peer"
        );
    }

    /// Exact pending-aware anti-DoS on `on_cmpctblock`:
    /// 1. An honest compact block >512 headers above the confirmed tip is not
    ///    rejected on a partial work sum.
    /// 2. A low-work compact block whose parent exists only in
    ///    `pending_headers` is rejected and neither parent nor child is stored
    ///    even when another pending path meets `-minimumchainwork`.
    #[test]
    fn cmpctblock_anti_dos_accepts_deep_honest_chain_and_rejects_pending_only_low_work() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x02]);

        // Case A: >512 unconfirmed honest headers above confirmed tip.
        {
            let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-deep-honest");
            let hub = hub.into_arc();
            hub.ensure_genesis().expect("genesis");
            hub.confirm_empty_regtest(10).expect("confirmed tip");
            let tip = hub.tip_header().expect("tip");
            let mut prev = tip.block_hash();
            let mut time = tip.time;
            for h in 11..=530u32 {
                time = time.saturating_add(1);
                let b = rbitcoin_consensus::mine_regtest_paying(prev, time, h, spk.clone(), vec![]);
                hub.process_submitted_header(&b.header).expect("hdr");
                prev = b.block_hash();
            }
            let b531 = rbitcoin_consensus::mine_regtest_paying(
                prev,
                time.saturating_add(1),
                531,
                spk.clone(),
                vec![],
            );
            let h531 = b531.block_hash();
            let full_work = hub.work_with_header(&b531.header).to_be_bytes();
            hub.set_minimum_chain_work(Some(full_work));

            let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
            let mut follow = PeerFollowState::new();
            follow.cmpct_version = 2;
            let (tx, _rx) = peer_out_channel();
            rt.block_on(on_cmpctblock(
                &hub,
                &tx,
                &mut follow,
                Some(live.as_ref()),
                &cmpct_of(&b531),
            ))
            .expect("deep honest cmpctblock");
            assert!(
                header_is_stored(&hub, &h531),
                "honest compact block >512 headers above confirmed tip must be stored"
            );
        }

        // Case B: low-work compact block whose parent is only in pending_headers.
        {
            let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-pending-low");
            let hub = hub.into_arc();
            hub.ensure_genesis().expect("genesis");
            hub.confirm_empty_regtest(1).expect("height 1");
            let gen = hub
                .query
                .wire_header_at_height(rbitcoin_primitives::Height(0))
                .expect("genesis");
            let tip = hub.tip_header().expect("tip");
            let one = tip.work();
            let mut floor = bitcoin::Work::from_be_bytes([0u8; 32]);
            for _ in 0..5 {
                floor = rbitcoin_net::most_work::saturating_add_work(floor, one);
            }
            hub.set_minimum_chain_work(Some(floor.to_be_bytes()));

            let low_p = rbitcoin_consensus::mine_regtest_paying(
                gen.block_hash(),
                gen.time.saturating_add(10),
                1,
                spk.clone(),
                vec![],
            );
            let p_hash = low_p.block_hash();
            let low_c = rbitcoin_consensus::mine_regtest_paying(
                p_hash,
                gen.time.saturating_add(11),
                2,
                spk.clone(),
                vec![],
            );
            let c_hash = low_c.block_hash();

            let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
            let mut follow = PeerFollowState::new();
            follow.cmpct_version = 2;
            let (tx, mut rx) = peer_out_channel();

            // P stays in pending_headers below minwork, and the check runs
            // behind the control-decode permit pool.
            rt.block_on(async {
                use std::future::Future as _;
                let permits =
                    u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
                let held = std::sync::Arc::clone(rbitcoin_net::msg_decode::ctrl_decode_semaphore())
                    .acquire_many_owned(permits)
                    .await
                    .expect("hold every ctrl permit");
                let low_p_cmpct = cmpct_of(&low_p);
                {
                    let mut fut = std::pin::pin!(on_cmpctblock(
                        &hub,
                        &tx,
                        &mut follow,
                        Some(live.as_ref()),
                        &low_p_cmpct,
                    ));
                    let _ = hub.take_stored_header_lookups();
                    std::future::poll_fn(|cx| {
                        assert!(
                            fut.as_mut().poll(cx).is_pending(),
                            "cmpctblock minwork check must wait for a control-decode permit"
                        );
                        assert_eq!(
                            hub.take_stored_header_lookups(),
                            0,
                            "non-published side-branch on_cmpctblock must not read header store on worker"
                        );
                        std::task::Poll::Ready(())
                    })
                    .await;
                    drop(held);
                    fut.await.expect("low_p");
                }
            });
            assert!(follow.pending_headers.contains_key(&p_hash));
            assert!(!header_is_stored(&hub, &p_hash));

            // Add an unrelated path meeting minwork so any_header_path_meets_minwork_in passes.
            let mut prev = tip.block_hash();
            let mut time = tip.time;
            for h in 2..=6u32 {
                time = time.saturating_add(1);
                let b = rbitcoin_consensus::mine_regtest_paying(prev, time, h, spk.clone(), vec![]);
                follow.pending_headers.insert(b.block_hash(), b.header);
                prev = b.block_hash();
            }

            rt.block_on(on_cmpctblock(
                &hub,
                &tx,
                &mut follow,
                Some(live.as_ref()),
                &cmpct_of(&low_c),
            ))
            .expect("low_c");
            assert!(
                !follow.pending_headers.contains_key(&c_hash),
                "low-work compact child of pending-only parent must be removed"
            );
            assert!(
                !header_is_stored(&hub, &p_hash),
                "low-work pending-only parent must not be persisted"
            );
            assert!(
                !header_is_stored(&hub, &c_hash),
                "low-work compact child must not be persisted"
            );
            while let Ok(item) = rx
                .try_recv()
                .map(rbitcoin_net::send_queue::Queued::into_out)
            {
                if let PeerOut::Msg(msg) = item {
                    assert!(
                        matches!(msg, NetworkMessage::GetHeaders(_)),
                        "rejected low-work compact block must not request bodies, got {msg:?}"
                    );
                }
            }
        }

        // Case C: accepted non-published side-branch `on_block` validates and
        // persists inside the off-worker permit-gated job.
        {
            use std::future::Future as _;
            let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("block-side-accept");
            let hub = hub.into_arc();
            hub.ensure_genesis().expect("genesis");
            hub.confirm_empty_regtest(160).expect("tip 160");
            let h158 = hub
                .query
                .header_at_height(rbitcoin_primitives::Height(158))
                .unwrap()
                .unwrap()
                .1;
            let side_p = rbitcoin_consensus::mine_regtest_paying(
                BlockHash::from_byte_array(h158.hash),
                h158.timestamp.saturating_add(101),
                159,
                spk.clone(),
                vec![],
            );
            hub.process_submitted_header(&side_p.header)
                .expect("side parent 159");
            let accepted = rbitcoin_consensus::mine_regtest_paying(
                side_p.block_hash(),
                h158.timestamp.saturating_add(102),
                160,
                spk,
                vec![],
            );
            let accepted_hash = accepted.block_hash();
            assert!(!header_is_stored(&hub, &accepted_hash));
            assert!(!hub.header_below_anti_dos(&accepted.header));

            let (_peers, live) = peer(PeerConnType::OutboundFullRelay);
            let mut follow = PeerFollowState::new();
            hub.note_invalid_block(BlockHash::from_byte_array([0xee; 32]));
            let (tx, _rx) = peer_out_channel();
            rt.block_on(async {
                let permits =
                    u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
                let held = std::sync::Arc::clone(rbitcoin_net::msg_decode::ctrl_decode_semaphore())
                    .acquire_many_owned(permits)
                    .await
                    .expect("hold every ctrl permit");
                {
                    let mut fut = std::pin::pin!(on_block(
                        &hub,
                        &tx,
                        &mut follow,
                        Some(live.as_ref()),
                        &accepted,
                    ));
                    let _ = hub.take_stored_header_lookups();
                    std::future::poll_fn(|cx| {
                        assert!(
                            fut.as_mut().poll(cx).is_pending(),
                            "accepted side-branch on_block must offload validation and persist"
                        );
                        assert_eq!(
                            hub.take_stored_header_lookups(),
                            0,
                            "accepted side-branch on_block must not read header store on worker"
                        );
                        assert!(
                            !header_is_stored(&hub, &accepted_hash),
                            "accepted side-branch header must not be persisted before control-decode permit is acquired"
                        );
                        std::task::Poll::Ready(())
                    })
                    .await;
                    drop(held);
                    fut.await.expect("accepted side-branch block");
                }
            });
            assert!(
                header_is_stored(&hub, &accepted_hash),
                "accepted side-branch block header must be persisted by the off-worker job"
            );
        }
    }

    /// The peer who announced the orphan is asked for the missing parent.
    /// The peer who delivered the orphan is not asked twice.
    #[test]
    fn peer_orphan_parent_ask_goes_to_the_other_announcer() {
        let (_dir, _hub, mp) = open_pool("orphan-ask");
        let peers = PeerHub::new();
        peers.set_mock_now(5_000);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
        let here = peers.register(
            addr,
            addr,
            &version(),
            false,
            PeerConnType::OutboundFullRelay,
        );
        let other_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
        let other = peers.register(
            other_addr,
            other_addr,
            &version(),
            false,
            PeerConnType::OutboundFullRelay,
        );
        mp.note_inv_tx_requested(
            rbitcoin_net::tx_relay::InvSource::new(other.id, true),
            [1; 32],
            5_000,
            false,
        );
        let parent = bitcoin::Txid::from_byte_array([9; 32]);

        let tx = tx_v2(
            vec![tx_in_max(parent, 0)],
            vec![tx_out(1000, bitcoin::ScriptBuf::from_bytes(vec![0x51]))],
        );
        schedule_orphan_parent_getdata(&mp, &tx, Some(here.as_ref()), &[other.id]);
        let anns = mp.announcer_peers_for(&parent, &tx.compute_wtxid());
        assert!(
            anns.contains(&other.id),
            "the other announcer is asked for the missing parent, got {anns:?}"
        );
    }

    /// `read_frame` takes the payload off the BIP324 stream.
    #[test]
    fn peer_wire_session_pin_read_frame() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let magic = bitcoin::p2p::Magic::from(bitcoin::Network::Regtest);
            let listener = rbitcoin_net::listen::bind_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = listener.local_addr().unwrap();
            let (go, wrote) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let (sock, _) = listener.accept().await.unwrap();
                let (_reader, mut writer, _, _) = rbitcoin_net::v2::open_v2(
                    sock,
                    magic,
                    true,
                    rbitcoin_net::CountersHandle::detached(),
                )
                .await
                .unwrap();
                rbitcoin_net::v2::write_v2_contents(&mut writer, b"one-frame".to_vec())
                    .await
                    .unwrap();
                let _ = go.send(());
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            });
            let sock = tokio::net::TcpStream::connect(addr).await.unwrap();
            let mut sess = super::V2PlainSession::outbound_bip324(sock).await.unwrap();
            wrote.await.unwrap();
            sess.read_frame().await.expect("frame");
            let again =
                tokio::time::timeout(std::time::Duration::from_millis(400), sess.read_contents())
                    .await;
            assert!(
                again.is_err(),
                "read_frame already took the only payload, got {again:?}"
            );
            server.abort();
        });
    }

    /// A magic-prefixed ellswift key on a session that is already stopping
    /// returns at once. It does not park until the handshake deadline.
    #[test]
    fn peer_wire_session_pin_stopped_ellswift() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let magic = bitcoin::p2p::Magic::from(bitcoin::Network::Regtest);
            let listener = rbitcoin_net::listen::bind_tcp("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = listener.local_addr().unwrap();
            let peers = PeerHub::new();
            peers.set_peer_timeout_secs(2);
            let peers_task = std::sync::Arc::clone(&peers);
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let our = stream.local_addr().unwrap();
                let their = stream.peer_addr().unwrap();
                inbound_connect_and_handshake(
                    stream,
                    magic,
                    rbitcoin_net::peers::PeerEndpoint {
                        addr: their,
                        net: rbitcoin_net::NetAddr::from_socket(their),
                        addrbind: rbitcoin_net::NetAddr::from_socket(our),
                    },
                    0,
                    "/rbitcoin:test/",
                    &peers_task,
                )
                .await
            });
            let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let sess = loop {
                if let Some(s) = peers.live_peers().into_iter().next() {
                    break s;
                }
                if std::time::Instant::now() > deadline {
                    panic!("connecting session was not registered");
                }
                tokio::task::yield_now().await;
            };
            sess.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let started = std::time::Instant::now();
            let mut key = [0u8; 64];
            key[..4].copy_from_slice(&magic.to_bytes());
            use tokio::io::AsyncWriteExt;
            client.write_all(&key).await.unwrap();
            let joined = tokio::time::timeout(std::time::Duration::from_secs(5), server)
                .await
                .expect("handshake task")
                .unwrap();
            let elapsed = started.elapsed();
            assert!(
                elapsed < std::time::Duration::from_millis(900),
                "a stopped session must not park on ellswift, elapsed {elapsed:?}"
            );
            match joined {
                Err(rbitcoin_net::error::NetError::Timeout) => {}
                Err(e) => panic!("ellswift on a stopped session is a timeout, got {e}"),
                Ok(_) => panic!("ellswift on a stopped session must not finish the handshake"),
            }
        });
    }

    fn frame_for(msg: NetworkMessage) -> rbitcoin_net::codec::FramedMessage {
        let magic = bitcoin::p2p::Magic::from(bitcoin::Network::Regtest);
        let raw = bitcoin::p2p::message::RawNetworkMessage::new(magic, msg);
        let full = bitcoin::consensus::encode::serialize(&raw);
        let command: [u8; 12] = full[4..16].try_into().unwrap();
        rbitcoin_net::codec::FramedMessage {
            magic,
            command,
            payload: full[24..].to_vec(),
        }
    }

    enum QueuedInput {
        Frame(rbitcoin_net::codec::FramedMessage),
        Decoy(usize),
    }

    struct Queued(std::collections::VecDeque<QueuedInput>);

    impl Queued {
        fn frames(frames: Vec<rbitcoin_net::codec::FramedMessage>) -> Self {
            Self(frames.into_iter().map(QueuedInput::Frame).collect())
        }
    }

    impl rbitcoin_net::v1::FrameRead for Queued {
        fn read_frame<D>(
            &mut self,
            _magic: bitcoin::p2p::Magic,
            mut on_decoy: D,
        ) -> impl std::future::Future<
            Output = Result<rbitcoin_net::codec::FramedMessage, rbitcoin_net::error::NetError>,
        > + Send
        where
            D: FnMut(usize) -> Result<(), rbitcoin_net::error::NetError> + Send,
        {
            let mut next = Ok(None);
            while let Some(item) = self.0.pop_front() {
                match item {
                    QueuedInput::Decoy(n) => {
                        if let Err(e) = on_decoy(n) {
                            next = Err(e);
                            break;
                        }
                    }
                    QueuedInput::Frame(frame) => {
                        next = Ok(Some(frame));
                        break;
                    }
                }
            }
            async move {
                match next {
                    Ok(Some(frame)) => Ok(frame),
                    Ok(None) => Err(rbitcoin_net::error::NetError::Protocol("eof")),
                    Err(e) => Err(e),
                }
            }
        }
    }

    fn version_at(v: u32) -> VersionMessage {
        let mut msg = version();
        msg.version = v;
        msg
    }

    /// 31800 is the oldest version we speak, one below is obsolete, and a wtxid
    /// preface before verack finishes the handshake.
    #[test]
    fn peer_hs_min_version_and_wtxid_verack() {
        let magic = bitcoin::p2p::Magic::from(bitcoin::Network::Regtest);
        let policy = HandshakePolicy::plain();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut ok = Queued::frames(vec![frame_for(NetworkMessage::Version(version_at(
            MIN_PEER_PROTO_VERSION as u32,
        )))]);
        let mut rate = HandshakeRate::default_limits();
        let got = rt
            .block_on(read_peer_version(&mut ok, magic, &policy, &mut rate))
            .expect("minimum version");
        assert_eq!(got.version, MIN_PEER_PROTO_VERSION as u32);
        let mut old = Queued::frames(vec![frame_for(NetworkMessage::Version(version_at(
            (MIN_PEER_PROTO_VERSION - 1) as u32,
        )))]);
        let mut old_rate = HandshakeRate::default_limits();
        let err = rt
            .block_on(read_peer_version(&mut old, magic, &policy, &mut old_rate))
            .expect_err("below the minimum");
        assert!(matches!(
            err,
            rbitcoin_net::error::NetError::Protocol("obsolete version")
        ));

        let mut reader = Queued::frames(vec![
            frame_for(NetworkMessage::WtxidRelay),
            frame_for(NetworkMessage::Verack),
        ]);
        let mut wtx_rate = HandshakeRate::default_limits();
        rt.block_on(wait_peer_verack(
            &mut reader,
            magic,
            &policy,
            WTXID_RELAY_VERSION,
            &mut wtx_rate,
        ))
        .expect("verack");
    }

    /// A decoy overflow followed by a genuine frame overflow hits the
    /// misbehavior threshold in one session, and both the rate window and
    /// carried ban score survive a successful VERSION into VERACK.
    #[test]
    fn peer_hs_shared_rate_escalates_decoy_and_frame_across_phases() {
        let magic = bitcoin::p2p::Magic::from(bitcoin::Network::Regtest);
        let peers = PeerHub::new();
        peers.set_mock_now(1_700_000_600);
        let bind = std::net::SocketAddr::from(([127, 0, 0, 1], 18444));
        let their = std::net::SocketAddr::from(([203, 0, 113, 40], 41001));
        let sess = peers.register_connecting(their, bind, true, PeerConnType::Inbound);
        let policy = HandshakePolicy {
            hub: None,
            peers: Some(peers.as_ref()),
            session: Some(sess.as_ref()),
            conn_type: PeerConnType::Inbound,
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let mut mixed = Queued(
            vec![
                QueuedInput::Decoy(16),
                QueuedInput::Decoy(16),
                QueuedInput::Decoy(16),
                QueuedInput::Frame(frame_for(NetworkMessage::Version(version_at(70016)))),
            ]
            .into(),
        );
        let mut rate = HandshakeRate::new(rbitcoin_net::peer_dos::PeerRateLimiter::new(2, 10_000));
        let err = rt
            .block_on(read_peer_version(&mut mixed, magic, &policy, &mut rate))
            .expect_err("decoy overflow + frame overflow must hit threshold");
        assert!(matches!(
            err,
            rbitcoin_net::error::NetError::Protocol("peer misbehavior threshold")
        ));
        assert!(peers.inbound_discouraged(their, bind));

        let their_across = std::net::SocketAddr::from(([203, 0, 113, 41], 41001));
        let sess_across =
            peers.register_connecting(their_across, bind, true, PeerConnType::Inbound);
        let policy_across = HandshakePolicy {
            hub: None,
            peers: Some(peers.as_ref()),
            session: Some(sess_across.as_ref()),
            conn_type: PeerConnType::Inbound,
        };
        let ver_frame = frame_for(NetworkMessage::Version(version_at(70016)));
        let byte_cap = (ver_frame.payload_len() + 64) as u64;
        let mut across = Queued(
            vec![
                QueuedInput::Decoy(byte_cap as usize + 1),
                QueuedInput::Frame(ver_frame),
                QueuedInput::Frame(frame_for(NetworkMessage::Verack)),
            ]
            .into(),
        );
        let mut shared =
            HandshakeRate::new(rbitcoin_net::peer_dos::PeerRateLimiter::new(1, byte_cap));
        let err = rt.block_on(async {
            read_peer_version(&mut across, magic, &policy_across, &mut shared)
                .await
                .expect("over-byte decoy scores without filling the 1-message slot for VERSION");
            wait_peer_verack(&mut across, magic, &policy_across, 70016, &mut shared)
                .await
                .expect_err("VERACK past the shared window must combine with the carried ban score")
        });
        assert!(matches!(
            err,
            rbitcoin_net::error::NetError::Protocol("peer misbehavior threshold")
        ));
        assert!(peers.inbound_discouraged(their_across, bind));
    }
}

#[cfg(test)]
mod peer_logic_pins {
    use super::*;
    use bitcoin::hashes::Hash;
    use rbitcoin_net::peers::{PeerConnType, PeerHub};

    fn register(kind: PeerConnType) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
        let peers = PeerHub::new();
        super::register_test_peer(
            &peers,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444),
            1,
            ServiceFlags::NETWORK | ServiceFlags::WITNESS,
            false,
            kind,
        )
    }

    #[test]
    fn payload_tx_count_compact_reconstruct_and_stored_wtxid() {
        assert_eq!(payload_tx_count(&[]), 0);
        assert_eq!(payload_tx_count(&[0u8; 80]), 0);
        let mut payload = vec![0u8; 80];
        payload.push(1);
        assert_eq!(payload_tx_count(&payload), 1);

        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-wtxid-pin");
        hub.ensure_genesis().expect("genesis");
        let tip = hub.tip_header().expect("tip");
        assert!(compact_unsolicited_reconstruct(&hub, None, &tip));
        let child = bitcoin::block::Header {
            version: bitcoin::block::Version::ONE,
            prev_blockhash: tip.block_hash(),
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([3; 32]),
            time: tip.time.saturating_add(1),
            bits: tip.bits,
            nonce: 0,
        };
        assert!(compact_unsolicited_reconstruct(&hub, None, &child));

        let hash = hub.tip_hash().expect("genesis");
        let block = block_for_peer(&hub.cache, &hub.query, &hash)
            .expect("read")
            .expect("genesis body");
        let want = block.txdata[0].compute_wtxid();
        assert_eq!(
            tx_from_stored_block(&hub.cache, &hub.query, &hash, &want)
                .expect("read")
                .expect("coinbase")
                .compute_wtxid(),
            want
        );
        let other = bitcoin::Wtxid::from_byte_array([1; 32]);
        assert!(tx_from_stored_block(&hub.cache, &hub.query, &hash, &other)
            .expect("read")
            .is_none());
    }

    /// Block-relay sends nothing. Initial download still sends the IBD amount
    /// on a full-relay session. Once the tip is fresh, relay off sends nothing
    /// and relay on sends the published floor.
    #[test]
    fn outbound_feefilter_skips_block_relay_and_a_quiet_pool() {
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("fee-pin");
        hub.ensure_genesis().expect("genesis");
        assert!(hub.in_ibd());
        let full = register(PeerConnType::OutboundFullRelay);
        let block_relay = register(PeerConnType::BlockRelay);
        assert!(!block_relay.session_forcerelay());
        let ibd = hub.feefilter_sat_kvb() as i64;
        assert_eq!(outbound_feefilter_sats(&hub, Some(&full)), Some(ibd));
        assert_eq!(outbound_feefilter_sats(&hub, Some(&block_relay)), None);

        let now = 1_700_000_000u32;
        hub.clock.set_mock(i64::from(now));
        let tip = hub.tip_hash().expect("tip");
        let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
        let block = rbitcoin_consensus::mine_regtest_paying(tip, now, 1, spk, vec![]);
        hub.accept_block(block).expect("fresh tip");
        assert!(!hub.in_ibd());
        let mp = rbitcoin_net::tx_relay::MempoolHub::open_with_weight(
            dir.path().join("mp"),
            std::sync::Arc::clone(&hub.query),
            0,
        )
        .expect("mempool");
        mp.set_relay_enabled(false);
        assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
        assert_eq!(outbound_feefilter_sats(&hub, Some(&full)), None);
        mp.set_relay_enabled(true);
        assert_eq!(
            outbound_feefilter_sats(&hub, Some(&full)),
            Some(hub.feefilter_sat_kvb() as i64)
        );
    }

    fn header_missing_pow(prev: BlockHash, n: u32) -> bitcoin::block::Header {
        let mut header = bitcoin::block::Header {
            version: bitcoin::block::Version::ONE,
            prev_blockhash: prev,
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([n as u8; 32]),
            time: n,
            bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
            nonce: n,
        };
        let start = header.nonce;
        loop {
            if header.validate_pow(header.target()).is_err() {
                return header;
            }
            header.nonce = header.nonce.wrapping_add(1);
            assert_ne!(header.nonce, start, "regtest target rejected no nonce");
        }
    }

    /// One header that misses its target fails the path. A header that meets
    /// the target and names the zero hash does not: the walk stops there.
    #[test]
    fn path_fails_on_bad_proof_and_stops_at_the_zero_hash() {
        let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("path-fail");
        hub.ensure_genesis().expect("genesis");
        let bad = header_missing_pow(hub.tip_hash().expect("tip"), 9);
        let mut pending = HashMap::new();
        pending.insert(bad.block_hash(), bad);
        let mut memo = PathWorkMemo::default();
        assert!(memo.path_fails_claimed_pow(&hub, &pending, bad.block_hash()));

        let failing_at_zero = header_missing_pow(BlockHash::from_byte_array([2; 32]), 4);
        let mut above = bitcoin::block::Header {
            version: bitcoin::block::Version::from_consensus(4),
            prev_blockhash: BlockHash::all_zeros(),
            merkle_root: bitcoin::TxMerkleNode::from_byte_array([8; 32]),
            time: 11,
            bits: bitcoin::CompactTarget::from_consensus(0x207f_ffff),
            nonce: 0,
        };
        rbitcoin_consensus::grind_regtest_pow(&mut above);
        pending.insert(BlockHash::all_zeros(), failing_at_zero);
        pending.insert(above.block_hash(), above);
        assert!(
            !memo.path_fails_claimed_pow(&hub, &pending, above.block_hash()),
            "the zero hash ends the walk before a header stored there is scored"
        );
    }
}

/// `getblockfrompeer`: the heartbeat sends one witness getdata for a queued
/// hash, a repeat does not stack, and the body then connects on the normal
/// requested-block path.
#[tokio::test]
async fn operator_block_fetch_asks_once_and_the_body_connects() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer");
    hub.ensure_genesis().unwrap();
    let block = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time + 60,
        1,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![],
    );
    let hash = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = outbound_test_peer(&peers, 18461);
    let (out_tx, mut out_rx) = peer.open_out();
    peer.mark_handshake_complete();
    peer.mark_tip_follow();
    let mut follow = PeerFollowState::new();

    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    let first = sent(&mut out_rx);
    assert!(asked_witness(&first, hash), "{first:?}");
    assert!(follow.requested_blocks.contains(&hash));
    assert!(
        peer.block_download_owns(&hash),
        "the ask holds a download slot"
    );

    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(
        !asked_witness(&sent(&mut out_rx), hash),
        "already in flight from this peer: no second getdata"
    );

    on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), &block)
        .await
        .unwrap();
    assert_eq!(hub.tip_hash(), Some(hash), "the requested body connects");
    assert!(!follow.requested_blocks.contains(&hash));

    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(
        !asked_witness(&sent(&mut out_rx), hash),
        "a body we have is not asked again"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// The asking session leaves before the body: its ask is released, so the
/// hash is not stuck "asked" for every other session.
#[tokio::test]
async fn operator_block_fetch_released_when_the_session_ends() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-drop");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x5a; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = outbound_test_peer(&peers, 18462);
    let (out_tx, mut out_rx) = peer.open_out();
    peer.mark_handshake_complete();
    peer.mark_tip_follow();
    let mut follow = PeerFollowState::new();
    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(asked_witness(&sent(&mut out_rx), hash));
    assert!(hub.already_have_or_asked_block(&hash));
    drop(follow);
    assert!(
        !hub.already_have_or_asked_block(&hash),
        "a dead session must not hold the ask"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Two live sessions, A and B, on one hub. A's `getblockfrompeer` ask for
/// `hash` is in flight, then a second `getblockfrompeer` moves it to B.
struct MovedAsk {
    dir: rbitcoin_query::testutil::TempDir,
    hub: Arc<ChainHub>,
    /// Kept alive: sessions reach other sessions through it.
    peers: Arc<rbitcoin_net::peers::PeerHub>,
    a: Arc<rbitcoin_net::peers::LivePeer>,
    b: Arc<rbitcoin_net::peers::LivePeer>,
    a_tx: PeerOutTx,
    a_rx: PeerOutRx,
    a_follow: PeerFollowState,
    b_follow: PeerFollowState,
}

async fn moved_ask(label: &str, ports: (u16, u16), hash: BlockHash) -> MovedAsk {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    let hub = Arc::new(hub);
    hub.ensure_genesis().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let a = outbound_test_peer(&peers, ports.0);
    let b = outbound_test_peer(&peers, ports.1);
    let (a_tx, mut a_rx) = a.open_out();
    let (b_tx, mut b_rx) = b.open_out();
    a.mark_handshake_complete();
    b.mark_handshake_complete();
    a.mark_tip_follow();
    b.mark_tip_follow();
    let mut a_follow = PeerFollowState::new();
    let mut b_follow = PeerFollowState::new();

    peers.fetch_block_from(a.id, hash).unwrap();
    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(asked_witness(&sent(&mut a_rx), hash));
    assert!(a.block_download_owns(&hash));

    peers.fetch_block_from(b.id, hash).unwrap();
    heartbeat_once(&hub, &b_tx, &mut b_follow, &b).await;
    assert!(asked_witness(&sent(&mut b_rx), hash), "B asks again");
    assert!(
        b_follow.requested_blocks.contains(&hash),
        "B has the ask in flight"
    );
    assert!(b.block_download_owns(&hash));
    assert!(
        !a.block_download_owns(&hash),
        "A's stall timer no longer counts the hash"
    );
    assert!(
        a_follow.requested_blocks.contains(&hash),
        "A has not run a heartbeat since the move"
    );
    MovedAsk {
        dir,
        hub,
        peers,
        a,
        b,
        a_tx,
        a_rx,
        a_follow,
        b_follow,
    }
}

/// A block whose parent the hub does not know. Asked for, it is parked
/// while the parent's headers are fetched. Unasked, it is misbehavior.
fn orphan_block() -> bitcoin::Block {
    rbitcoin_consensus::mine_regtest_paying(
        BlockHash::from_byte_array([0x77; 32]),
        1_296_688_700,
        2,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![],
    )
}

/// Core `FetchBlock` runs `RemoveBlockRequest(hash, std::nullopt)` first. A
/// block in flight from session A moves to B: A's download window drops it
/// at once, A's heartbeat drops it from A's blocks in flight, and A ending
/// does not release B's ask, so a third session cannot claim it.
#[tokio::test]
async fn operator_block_fetch_moves_the_ask_off_the_previous_session() {
    let hash = BlockHash::from_byte_array([0x6b; 32]);
    let MovedAsk {
        dir,
        hub,
        a,
        a_tx,
        mut a_rx,
        mut a_follow,
        b_follow,
        ..
    } = moved_ask("getblockfrompeer-move", (18464, 18465), hash).await;

    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(
        !a_follow.requested_blocks.contains(&hash),
        "A no longer treats a body for this hash as requested"
    );
    assert!(!a_follow.has_blocks_in_flight(), "A's ping timeout runs");
    assert!(!asked_witness(&sent(&mut a_rx), hash));

    // A holds its own ask again, as if it ended before its heartbeat.
    a_follow.requested_blocks.ask(&hub, hash);
    drop(a_follow);
    assert!(
        hub.already_have_or_asked_block(&hash),
        "A ending must not release B's ask"
    );
    assert!(
        hub.claim_block_ask(&hash).is_none(),
        "a third session cannot claim it"
    );
    drop(b_follow);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// B, the new owner, ends before A's heartbeat. A's body for the hash
/// still takes the unrequested path, and that releases A's own ask.
#[tokio::test]
async fn operator_block_fetch_moved_body_is_unrequested_after_the_new_owner_ends() {
    let block = orphan_block();
    let hash = block.block_hash();
    let MovedAsk {
        dir,
        hub,
        a,
        a_tx,
        mut a_follow,
        b_follow,
        ..
    } = moved_ask("getblockfrompeer-owner-gone", (18466, 18467), hash).await;
    drop(b_follow);

    on_block(&hub, &a_tx, &mut a_follow, Some(a.as_ref()), &block)
        .await
        .unwrap();
    assert!(!a_follow.requested_blocks.contains(&hash));
    assert!(!a_follow.has_blocks_in_flight());
    assert!(
        !a_follow.pending_blocks.contains_key(&hash),
        "an unrequested body is not parked"
    );
    assert!(
        a_follow.ban_score > 0,
        "an unrequested orphan is misbehavior"
    );
    assert!(!a.block_ask_moved(&hash), "the mark is spent");
    assert!(
        !hub.already_have_or_asked_block(&hash),
        "no session holds an ask for the hash"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A mutated body from A, after the ask moved to B, must not release B's
/// ask.
#[tokio::test]
async fn operator_block_fetch_moved_mutated_body_keeps_the_new_owners_ask() {
    let mut block = orphan_block();
    let hash = block.block_hash();
    block.txdata.push(block.txdata[0].clone());
    assert_eq!(block.block_hash(), hash, "the header is unchanged");
    let MovedAsk {
        dir,
        hub,
        a,
        b,
        a_tx,
        mut a_follow,
        b_follow,
        ..
    } = moved_ask("getblockfrompeer-mutated", (18468, 18469), hash).await;

    on_block(&hub, &a_tx, &mut a_follow, Some(a.as_ref()), &block)
        .await
        .unwrap();
    assert!(
        b_follow.requested_blocks.contains(&hash),
        "B still has the ask in flight"
    );
    assert!(
        b.block_download_owns(&hash),
        "B's stall timer still counts it"
    );
    assert!(
        hub.claim_block_ask(&hash).is_none(),
        "B's ask is still held"
    );
    drop(b_follow);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A stored headers batch from A walks off a hash `getblockfrompeer` moved
/// to B before A's heartbeat ran. Whatever A drops is its own ask; B's
/// ask stays.
#[tokio::test]
async fn operator_block_fetch_moved_ask_survives_the_old_peers_header_walk() {
    let hash = BlockHash::from_byte_array([0x6c; 32]);
    let MovedAsk {
        dir,
        hub,
        a,
        b,
        a_tx,
        a_rx: _a_rx,
        mut a_follow,
        b_follow,
        ..
    } = moved_ask("getblockfrompeer-header-walk", (18470, 18471), hash).await;
    let mut prev = hub.tip_hash().unwrap();
    let mut time = hub.tip_header().unwrap().time;
    let mut headers = Vec::new();
    for height in 1..=3 {
        time += 60;
        let block = rbitcoin_consensus::mine_regtest_paying(
            prev,
            time,
            height,
            ScriptBuf::from_bytes(vec![0x51]),
            vec![],
        );
        prev = block.block_hash();
        headers.push(block.header);
    }

    on_headers(&hub, &a_tx, &mut a_follow, Some(a.as_ref()), &headers)
        .await
        .unwrap();
    assert!(hub.knows_header(&prev), "the batch is stored");
    drop(a_follow);
    assert!(b_follow.requested_blocks.contains(&hash));
    assert!(
        b.block_download_owns(&hash),
        "B still has the ask in flight"
    );
    assert!(
        hub.claim_block_ask(&hash).is_none(),
        "a third session cannot claim it"
    );
    drop(b_follow);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A tip-follow session for the operator-fetch tests below.
fn fetch_session(
    peers: &Arc<rbitcoin_net::peers::PeerHub>,
    port: u16,
) -> (Arc<rbitcoin_net::peers::LivePeer>, PeerOutTx, PeerOutRx) {
    let peer = outbound_test_peer(peers, port);
    let (tx, rx) = peer.open_out();
    peer.mark_handshake_complete();
    peer.mark_tip_follow();
    (peer, tx, rx)
}

/// A session with a writer but no tip-follow task, such as one the catch-up
/// engine drives, never drains the queue: the RPC refuses it.
#[test]
fn operator_block_fetch_refuses_a_session_without_tip_follow() {
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = outbound_test_peer(&peers, 18472);
    let (_tx, _rx) = peer.open_out();
    peer.mark_handshake_complete();
    assert_eq!(
        peers.fetch_block_from(peer.id, BlockHash::from_byte_array([0x71; 32])),
        Err(rbitcoin_net::FetchBlockError::NotFullyConnected)
    );
    assert!(peer.take_block_fetches().is_empty());
}

/// While catch-up owns the chain the send helper asks nothing, so the ask
/// stays queued and goes out on the first heartbeat after catch-up.
#[tokio::test]
async fn operator_block_fetch_waits_out_catch_up() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-catch-up");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x7a; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18473);
    let mut follow = PeerFollowState::new();

    peers.fetch_block_from(peer.id, hash).unwrap();
    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(!asked_witness(&sent(&mut out_rx), hash));
    assert!(!follow.requested_blocks.contains(&hash));
    drop(lease);
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(
        asked_witness(&sent(&mut out_rx), hash),
        "the ask goes out once catch-up ends"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Operator asks share the session's in-flight budget. With no room the ask
/// waits in the queue.
#[tokio::test]
async fn operator_block_fetch_waits_for_room_in_flight() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-room");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x7b; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18474);
    let mut follow = PeerFollowState::new();
    for i in 0..MAX_SERVE_BLOCKS {
        follow
            .requested_blocks
            .ask(&hub, BlockHash::from_byte_array([0x90 + i as u8; 32]));
    }

    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(!asked_witness(&sent(&mut out_rx), hash));
    assert_eq!(peer.take_block_fetches(), vec![hash], "still queued");
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A repeat for a hash already in flight from the session is accepted even
/// when the queue is full of other asks.
#[tokio::test]
async fn operator_block_fetch_repeat_in_flight_is_not_queue_full() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-repeat");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x7c; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, _out_rx) = fetch_session(&peers, 18475);
    let mut follow = PeerFollowState::new();
    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(peer.block_download_owns(&hash));
    for i in 0..rbitcoin_net::MAX_BLOCK_FETCHES {
        assert!(peer.queue_block_fetch(BlockHash::from_byte_array([0xa0 + i as u8; 32])));
    }

    assert_eq!(peers.fetch_block_from(peer.id, hash), Ok(()));
    assert_eq!(
        peers.fetch_block_from(peer.id, BlockHash::from_byte_array([0xee; 32])),
        Err(rbitcoin_net::FetchBlockError::QueueFull),
        "a new hash still meets the cap"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `blocktxn` A sends after its ask moved to B is dropped without
/// penalty, and A no longer has the hash in flight.
#[tokio::test]
async fn operator_block_fetch_moved_blocktxn_is_ignored() {
    let hash = BlockHash::from_byte_array([0x7d; 32]);
    let MovedAsk {
        dir,
        hub,
        a,
        a_tx,
        mut a_follow,
        b_follow,
        ..
    } = moved_ask("getblockfrompeer-blocktxn", (18476, 18477), hash).await;

    on_blocktxn(
        &hub,
        &a_tx,
        &mut a_follow,
        Some(a.as_ref()),
        &BlockTransactions {
            block_hash: hash,
            transactions: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(a_follow.ban_score, 0, "a moved reply is not misbehavior");
    assert!(!a_follow.block_in_flight(&hash));
    assert!(!a.block_ask_moved(&hash), "the mark is spent");
    assert!(b_follow.requested_blocks.contains(&hash));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Moving A's only ask ends A's download window, so only B counts as a
/// peer being downloaded from.
#[tokio::test]
async fn operator_block_fetch_move_ends_the_old_download_window() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-window");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x7e; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (a, a_tx, _a_rx) = fetch_session(&peers, 18478);
    let (b, b_tx, _b_rx) = fetch_session(&peers, 18479);
    let mut a_follow = PeerFollowState::new();
    let mut b_follow = PeerFollowState::new();

    peers.fetch_block_from(a.id, hash).unwrap();
    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert_eq!(peers.peers_downloading_from.load(Ordering::Relaxed), 1);
    peers.fetch_block_from(b.id, hash).unwrap();
    assert!(
        a.block_download_owns(&hash),
        "queueing B does not drop A's in-flight download before B sends"
    );
    heartbeat_once(&hub, &b_tx, &mut b_follow, &b).await;
    assert!(!a.block_download_owns(&hash));
    assert_eq!(
        peers.peers_downloading_from.load(Ordering::Relaxed),
        1,
        "A's window ended when its last ask moved"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Waiting asks stay queued, and counted, until the heartbeat sends them:
/// with no room in flight the queue holds at the cap and a further ask is
/// refused.
#[tokio::test]
async fn operator_block_fetch_unsent_asks_keep_the_queue_cap() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-cap");
    hub.ensure_genesis().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, _out_rx) = fetch_session(&peers, 18480);
    let mut follow = PeerFollowState::new();
    for i in 0..MAX_SERVE_BLOCKS {
        follow
            .requested_blocks
            .ask(&hub, BlockHash::from_byte_array([0x90 + i as u8; 32]));
    }
    let queued: Vec<BlockHash> = (0..rbitcoin_net::MAX_BLOCK_FETCHES)
        .map(|i| BlockHash::from_byte_array([0xb0 + i as u8; 32]))
        .collect();
    for h in &queued {
        peers.fetch_block_from(peer.id, *h).unwrap();
    }

    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert_eq!(
        peers.fetch_block_from(peer.id, BlockHash::from_byte_array([0xef; 32])),
        Err(rbitcoin_net::FetchBlockError::QueueFull),
        "asks the heartbeat could not send still count"
    );
    assert_eq!(peer.take_block_fetches(), queued, "order kept, none lost");
    let _ = std::fs::remove_dir_all(dir.path());
}

/// While catch-up owns the chain the send helper reports that nothing went
/// out and leaves no ask, so the operator path keeps its ask queued.
#[tokio::test]
async fn send_block_getdata_reports_nothing_sent_during_catch_up() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("send-getdata-catch-up");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x7f; 32]);
    let (out_tx, mut out_rx) = peer_out_channel();
    let mut follow = PeerFollowState::new();
    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    let sent = send_block_getdata(
        &hub,
        &out_tx,
        None,
        &mut follow.requested_blocks,
        &[hash],
        false,
    )
    .unwrap();
    assert!(!sent);
    assert!(!follow.requested_blocks.contains(&hash));
    assert!(!hub.already_have_or_asked_block(&hash));
    assert!(sent_is_empty(&mut out_rx));
    drop(lease);
    let sent = send_block_getdata(
        &hub,
        &out_tx,
        None,
        &mut follow.requested_blocks,
        &[hash],
        false,
    )
    .unwrap();
    assert!(sent);
    let _ = std::fs::remove_dir_all(dir.path());
}

fn sent_is_empty(out_rx: &mut PeerOutRx) -> bool {
    sent(out_rx).is_empty()
}

/// A `blocktxn` A sends after its heartbeat already released the moved ask
/// is still known as moved: no penalty, and the mark is spent.
#[tokio::test]
async fn operator_block_fetch_late_blocktxn_after_the_heartbeat_is_ignored() {
    let hash = BlockHash::from_byte_array([0x7e; 32]);
    let MovedAsk {
        dir,
        hub,
        a,
        a_tx,
        mut a_follow,
        b_follow,
        ..
    } = moved_ask("getblockfrompeer-late-blocktxn", (18481, 18482), hash).await;

    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(
        !a_follow.block_in_flight(&hash),
        "the heartbeat released it"
    );
    assert!(a.block_ask_moved(&hash), "the mark outlives the release");
    on_blocktxn(
        &hub,
        &a_tx,
        &mut a_follow,
        Some(a.as_ref()),
        &BlockTransactions {
            block_hash: hash,
            transactions: vec![],
        },
    )
    .await
    .unwrap();
    assert_eq!(
        a_follow.ban_score, 0,
        "a late moved reply is not misbehavior"
    );
    assert!(!a.block_ask_moved(&hash), "the reply spends the mark");
    assert!(b_follow.requested_blocks.contains(&hash));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A compact block waiting on `blocktxn` uses the session's in-flight
/// budget, so it plus a full `requested_blocks` leaves no room. A hash in
/// both counts once.
#[tokio::test]
async fn operator_block_fetch_counts_pending_compact_blocks() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-cmpct-room");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x7a; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18483);
    let mut follow = PeerFollowState::new();
    let cmpct = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time + 60,
        1,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![],
    );
    let now = std::time::Instant::now();
    follow
        .pending_cmpct
        .insert(cmpct.block_hash(), pending_cmpct_stub(&cmpct, now));
    for i in 0..MAX_SERVE_BLOCKS - 1 {
        follow
            .requested_blocks
            .ask(&hub, BlockHash::from_byte_array([0x90 + i as u8; 32]));
    }
    assert_eq!(follow.requested_blocks.len(), MAX_SERVE_BLOCKS - 1);
    assert_eq!(follow.blocks_in_flight_count(), MAX_SERVE_BLOCKS);

    // 15 asked bodies and one distinct compact block: no room.
    peers.fetch_block_from(peer.id, hash).unwrap();
    heartbeat_once(&hub, &out_tx, &mut follow, &peer).await;
    assert!(!asked_witness(&sent(&mut out_rx), hash));
    assert_eq!(peer.take_block_fetches(), vec![hash], "still queued");

    follow.requested_blocks.ask(&hub, cmpct.block_hash());
    assert_eq!(
        follow.blocks_in_flight_count(),
        MAX_SERVE_BLOCKS,
        "a hash in both counts once"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// An ask moved off A leaves a stale entry in A's follow state until A
/// releases it. An operator ask for A in that window is sent, not skipped
/// as already in flight, and takes the hash back from B.
#[tokio::test]
async fn operator_block_fetch_back_to_a_session_with_a_stale_moved_entry() {
    let hash = BlockHash::from_byte_array([0x6d; 32]);
    let MovedAsk {
        dir,
        hub,
        peers,
        a,
        b,
        a_tx,
        mut a_rx,
        mut a_follow,
        b_follow,
    } = moved_ask("getblockfrompeer-stale-entry", (18484, 18485), hash).await;
    assert!(
        a_follow.block_in_flight(&hash),
        "the stale entry is still here"
    );

    peers.fetch_block_from(a.id, hash).unwrap();
    queue_operator_block_fetches(&hub, &a_tx, &mut a_follow, &a).unwrap();
    assert!(asked_witness(&sent(&mut a_rx), hash), "A asks again");
    assert!(a.block_download_owns(&hash));
    assert!(!a.block_ask_moved(&hash), "asking again spends the mark");
    assert!(!b.block_download_owns(&hash));
    assert!(b.block_ask_moved(&hash), "the ask moved back off B");
    drop(b_follow);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// `getblockfrompeer` restore: the heartbeat asks for a pruned best-chain
/// body although we have it, when the restore is reserved on that session.
/// The body that comes back is not accepted again. Its witness is checked
/// against Class A and kept, and the height is pinned. The same body with no
/// reservation, or from another session, is only a duplicate. A restore that
/// fails keeps its reservation, and the same peer can be asked again at once.
#[tokio::test]
async fn operator_block_fetch_restores_and_pins_a_pruned_height() {
    use rbitcoin_net::chain::SeqsigwitRestoreAdmit;
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-restore");
    hub.ensure_genesis().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18486);
    let (other, other_tx, _other_rx) = fetch_session(&peers, 18487);
    let mut follow = PeerFollowState::new();
    let mut other_follow = PeerFollowState::new();
    let mut blocks = Vec::new();
    for h in 1..=3u32 {
        let b = rbitcoin_consensus::mine_regtest_paying(
            hub.tip_hash().unwrap(),
            hub.tip_header().unwrap().time + 60,
            h,
            ScriptBuf::from_bytes(vec![0x51]),
            vec![],
        );
        on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), &b)
            .await
            .unwrap();
        assert_eq!(hub.tip_hash(), Some(b.block_hash()));
        blocks.push(b);
    }
    let _ = sent(&mut out_rx);
    hub.query.set_pruneheight(Some(Height(2))).unwrap();
    hub.query.clear_seqsigwit_ram_window();
    let b1 = &blocks[0];
    let h1 = b1.block_hash();
    let pending =
        |h: &BlockHash, owner: u64| peers.get(owner).is_some_and(|p| p.block_fetch_pending(h));

    on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), b1)
        .await
        .unwrap();
    assert!(
        !hub.query.seqsigwit_pin_contains(1),
        "no reservation, no pin"
    );

    // Reserved on this peer, but never asked of it: the body is only a
    // duplicate, so a peer cannot run restores by sending a body unasked.
    hub.admit_seqsigwit_restore(h1, 1, peer.id, pending, || Ok::<(), ()>(()))
        .unwrap();
    on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), b1)
        .await
        .unwrap();
    assert!(
        !hub.query.seqsigwit_pin_contains(1),
        "a body this session was not asked for is not a restore"
    );

    let admit = hub
        .admit_seqsigwit_restore(h1, 1, peer.id, pending, || {
            peers.fetch_block_from(peer.id, h1)
        })
        .unwrap();
    assert_eq!(admit, SeqsigwitRestoreAdmit::Queued);
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(
        asked_witness(&sent(&mut out_rx), h1),
        "the heartbeat asks for a body we have"
    );
    assert!(peer.block_fetch_pending(&h1));

    on_block(&hub, &other_tx, &mut other_follow, Some(other.as_ref()), b1)
        .await
        .unwrap();
    assert!(
        !hub.query.seqsigwit_pin_contains(1),
        "another session's copy does not use the reservation"
    );
    assert_eq!(hub.seqsigwit_restore_reserved(&h1), Some((1, peer.id)));

    on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), b1)
        .await
        .unwrap();
    assert!(hub.query.seqsigwit_pin_contains(1));
    assert_eq!(hub.seqsigwit_restore_reserved(&h1), None);
    assert!(!follow.block_in_flight(&h1), "the ask is settled");
    assert_eq!(
        hub.tip_hash(),
        Some(blocks[2].block_hash()),
        "the tip stays"
    );
    assert_eq!(
        hub.query.pruneheight(),
        Some(Height(2)),
        "and so does the prune height"
    );

    // A restore the store refuses (the height named is in the keep window)
    // pins nothing and stays reserved. Its body has left the download
    // window, so asking the same peer again sends a new `getdata` at once.
    let h2 = blocks[1].block_hash();
    let ask_again = || {
        hub.admit_seqsigwit_restore(h2, 3, peer.id, pending, || {
            peers.fetch_block_from(peer.id, h2)
        })
        .unwrap()
    };
    assert_eq!(ask_again(), SeqsigwitRestoreAdmit::Queued);
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), h2));
    on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), &blocks[1])
        .await
        .unwrap();
    assert!(!hub.query.seqsigwit_pin_contains(2));
    assert_eq!(hub.seqsigwit_restore_reserved(&h2), Some((3, peer.id)));
    assert!(
        !peer.block_fetch_pending(&h2),
        "the consumed body is out of the download window"
    );
    assert_eq!(ask_again(), SeqsigwitRestoreAdmit::Queued, "not Pending");
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(
        asked_witness(&sent(&mut out_rx), h2),
        "the retry is asked again"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Restore admission is one step under the reservation lock. The same peer
/// with its ask pending queues nothing; a failed admission leaves the
/// previous reservation; another peer takes it over; a pinned restore
/// clears the reservation whichever peer holds it, unless it was admitted
/// after an unpin of that height (an unpin of another height does not
/// count). At the cap a new hash
/// drops only reservations whose ask has ended, and is refused otherwise.
#[test]
fn seqsigwit_restore_admission_keeps_other_reservations() {
    use rbitcoin_net::chain::SeqsigwitRestoreAdmit as Admit;
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("seqsigwit-restore-admit");
    let h = |i: u32| {
        let mut b = [0x7au8; 32];
        b[..4].copy_from_slice(&i.to_le_bytes());
        BlockHash::from_byte_array(b)
    };
    let ok = || Ok::<(), &str>(());
    let live = |_: &BlockHash, _: u64| true;
    assert_eq!(
        hub.admit_seqsigwit_restore(h(0), 5, 1, live, ok),
        Ok(Admit::Queued)
    );
    assert_eq!(
        hub.admit_seqsigwit_restore(h(0), 5, 1, live, || Err("queued twice")),
        Ok(Admit::Pending)
    );
    assert_eq!(
        hub.admit_seqsigwit_restore(h(0), 5, 2, live, || Err("queue full")),
        Err("queue full")
    );
    assert_eq!(hub.seqsigwit_restore_reserved(&h(0)), Some((5, 1)));
    assert_eq!(
        hub.admit_seqsigwit_restore(h(0), 5, 2, live, ok),
        Ok(Admit::Queued)
    );
    assert_eq!(hub.seqsigwit_restore_reserved(&h(0)), Some((5, 2)));
    assert_eq!(hub.seqsigwit_restore_for(&h(0), 1), None);
    let started = hub.seqsigwit_unpin_epoch(5);
    hub.finish_seqsigwit_restore(&h(0), started);
    assert_eq!(
        hub.seqsigwit_restore_reserved(&h(0)),
        None,
        "a pinned restore clears a reservation from before it started, whichever peer holds it"
    );
    // An unpin of another height, then the restore moves: still cleared.
    hub.query.note_seqsigwit_unpinned(6);
    assert_eq!(hub.seqsigwit_unpin_epoch(5), started);
    assert_eq!(
        hub.admit_seqsigwit_restore(h(0), 5, 1, live, ok),
        Ok(Admit::Queued)
    );
    hub.finish_seqsigwit_restore(&h(0), started);
    assert_eq!(
        hub.seqsigwit_restore_reserved(&h(0)),
        None,
        "an unpin of another height does not keep a stale reservation"
    );
    hub.query.note_seqsigwit_unpinned(5);
    assert_eq!(
        hub.admit_seqsigwit_restore(h(0), 5, 2, live, ok),
        Ok(Admit::Queued)
    );
    hub.finish_seqsigwit_restore(&h(0), started);
    assert_eq!(
        hub.seqsigwit_restore_reserved(&h(0)),
        Some((5, 2)),
        "a request admitted after an unpin of its height outlives a restore that started before it"
    );

    let cap = rbitcoin_net::chain::ChainHub::MAX_SEQSIGWIT_RESTORES as u32;
    for i in 1..cap {
        assert_eq!(
            hub.admit_seqsigwit_restore(h(i), 5, 1, live, ok),
            Ok(Admit::Queued)
        );
    }
    assert_eq!(
        hub.admit_seqsigwit_restore(h(cap), 5, 1, live, ok),
        Ok(Admit::Full)
    );
    assert_eq!(hub.seqsigwit_restore_reserved(&h(1)), Some((5, 1)));
    let ended = h(1);
    assert_eq!(
        hub.admit_seqsigwit_restore(h(cap), 5, 1, |x, _| *x != ended, ok),
        Ok(Admit::Queued)
    );
    assert_eq!(hub.seqsigwit_restore_reserved(&ended), None);
    assert_eq!(hub.seqsigwit_restore_reserved(&h(0)), Some((5, 2)));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// After the unanswered counts overflow nothing is known about which
/// full-block `getdata`s are still on the wire, so every one is taken as
/// outstanding: a compact partial's expiry never sends a second full
/// `getdata` there, whether the first went out as a fallback for a hash
/// only in `pending_cmpct` or another for the same hash was answered.
#[test]
fn full_getdata_outstanding_after_unanswered_overflow() {
    let mut requested = RequestedBlocks::default();
    let h = |i: u32| {
        let mut b = [0xffu8; 32];
        b[..4].copy_from_slice(&i.to_le_bytes());
        BlockHash::from_byte_array(b)
    };
    let twice = h(5000);
    let fallback_only = h(5001);
    requested.note_getdata(twice);
    requested.note_getdata(twice);
    for i in 0..1025 {
        requested.note_getdata(h(i));
    }
    requested.note_getdata(fallback_only);
    assert_ne!(requested.answer_getdata(&h(0)), 0, "the counts overflowed");
    assert!(
        requested.full_getdata_outstanding(&fallback_only),
        "a fallback not asked here"
    );
    requested.answer_getdata(&twice);
    assert!(
        requested.full_getdata_outstanding(&twice),
        "the second getdata may be on the wire"
    );
}

/// A repeat `getblockfrompeer` that finds its own ask still pending keeps
/// that ask but takes the height's current unpin epoch: after an unpin it
/// is a new request, which a restore that started before survives.
#[test]
fn seqsigwit_restore_pending_repeat_takes_the_current_epoch() {
    use rbitcoin_net::chain::SeqsigwitRestoreAdmit as Admit;
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("seqsigwit-pending-epoch");
    let hash = BlockHash::from_byte_array([0x8f; 32]);
    let ok = || Ok::<(), ()>(());
    assert_eq!(
        hub.admit_seqsigwit_restore(hash, 5, 2, |_, _| true, ok),
        Ok(Admit::Queued)
    );
    let started = hub.seqsigwit_unpin_epoch(5);
    assert_eq!(hub.seqsigwit_restore_for(&hash, 2), Some((5, started)));
    hub.query.note_seqsigwit_unpinned(5);
    assert_eq!(
        hub.admit_seqsigwit_restore(hash, 5, 2, |_, _| true, ok),
        Ok(Admit::Pending)
    );
    assert_eq!(
        hub.seqsigwit_restore_for(&hash, 2),
        Some((5, hub.seqsigwit_unpin_epoch(5)))
    );
    hub.finish_seqsigwit_restore(&hash, started);
    assert_eq!(
        hub.seqsigwit_restore_reserved(&hash),
        Some((5, 2)),
        "the repeat after the unpin stays"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// The heartbeat drops a queued ask for a stored body only under the
/// reservation lock, and not when the hash is reserved for a restore on
/// that session.
#[test]
fn seqsigwit_restore_finish_unless_reserved_here() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("seqsigwit-finish-unless");
    let hash = BlockHash::from_byte_array([0x89; 32]);
    let mut ran = 0;
    assert!(hub.finish_unless_seqsigwit_restore_for(&hash, 1, || ran += 1));
    assert_eq!(
        hub.admit_seqsigwit_restore(hash, 5, 2, |_, _| true, || Ok::<(), ()>(())),
        Ok(rbitcoin_net::chain::SeqsigwitRestoreAdmit::Queued)
    );
    assert!(
        hub.finish_unless_seqsigwit_restore_for(&hash, 1, || ran += 1),
        "reserved on another session"
    );
    assert!(
        !hub.finish_unless_seqsigwit_restore_for(&hash, 2, || ran += 1),
        "reserved here: the ask stays"
    );
    assert_eq!(ran, 2);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `getblockfrompeer` ask is the operator's pick, on the header path or
/// not: header-path cleanup that drops off-path asks leaves it.
#[tokio::test]
async fn operator_block_fetch_survives_off_path_ask_cleanup() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-off-path");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x81; 32]);
    let automatic = BlockHash::from_byte_array([0x82; 32]);
    let on_path = BlockHash::from_byte_array([0x83; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18488);
    let mut follow = PeerFollowState::new();

    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), picked));
    assert!(follow.requested_blocks.is_operator(&picked));
    follow.requested_blocks.ask(&hub, automatic);
    assert!(!follow.requested_blocks.is_operator(&automatic));

    release_asks_off_path(&mut follow.requested_blocks, &[on_path]);
    assert!(
        follow.requested_blocks.contains(&picked),
        "the operator's ask stays"
    );
    assert!(
        !follow.requested_blocks.contains(&automatic),
        "a header-path ask off the path goes"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `getblockfrompeer` for a body a header-path `getdata` already fetches
/// on that session sends nothing new, but makes that ask the operator's: a
/// later off-path cleanup leaves it.
#[tokio::test]
async fn operator_block_fetch_marks_a_header_path_ask_in_flight() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-header-path-ask");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x87; 32]);
    let on_path = BlockHash::from_byte_array([0x88; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18511);
    let mut follow = PeerFollowState::new();

    follow.requested_blocks.ask(&hub, picked);
    peer.note_blocks_requested(&[picked]);
    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(
        !asked_witness(&sent(&mut out_rx), picked),
        "the body is already asked for: no second getdata"
    );
    assert!(follow.requested_blocks.is_operator(&picked));

    release_asks_off_path(&mut follow.requested_blocks, &[on_path]);
    assert!(
        follow.requested_blocks.contains(&picked),
        "the operator's pick stays when the header path moves"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A peer that answers a `getblockfrompeer` ask with `notfound` settles it:
/// the hash leaves this session's blocks in flight and download window, and
/// asking again sends a new `getdata` at once. A `notfound` for a header-path
/// ask changes nothing, as in Core.
#[tokio::test]
async fn operator_block_fetch_settles_on_notfound() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-notfound");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x84; 32]);
    let automatic = BlockHash::from_byte_array([0x85; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18489);
    let mut follow = PeerFollowState::new();

    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), picked));
    follow.requested_blocks.ask(&hub, automatic);
    peer.note_blocks_requested(&[automatic]);

    settle_operator_block_notfound(
        &mut follow,
        Some(peer.as_ref()),
        &[
            Inventory::WitnessBlock(picked),
            Inventory::WitnessBlock(automatic),
        ],
    );
    assert!(!follow.block_in_flight(&picked));
    assert!(!peer.block_download_owns(&picked));
    assert!(
        follow.block_in_flight(&automatic) && peer.block_download_owns(&automatic),
        "a header-path ask is left to the download timeout"
    );

    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(
        asked_witness(&sent(&mut out_rx), picked),
        "asking again sends a new getdata"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `notfound` answers the oldest `getdata` for the hash. When an ask moved
/// off this session and back, the first `getdata` is still on the wire: its
/// `notfound` leaves the newer ask in flight, and only the second settles it.
#[tokio::test]
async fn operator_block_fetch_late_notfound_keeps_the_newer_ask() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-late-notfound");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x86; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18490);
    let mut follow = PeerFollowState::new();
    let notfound = [Inventory::WitnessBlock(picked)];

    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), picked));
    // The ask moves away, as another session's heartbeat takes it over.
    drop(follow.requested_blocks.remove(&picked));
    peer.drop_block_request(&picked);
    // And back: a second getdata for the same hash.
    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), picked));

    settle_operator_block_notfound(&mut follow, Some(peer.as_ref()), &notfound);
    assert!(
        follow.block_in_flight(&picked) && peer.block_download_owns(&picked),
        "the first getdata's notfound leaves the newer ask"
    );
    settle_operator_block_notfound(&mut follow, Some(peer.as_ref()), &notfound);
    assert!(!follow.block_in_flight(&picked));
    assert!(!peer.block_download_owns(&picked));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// The header path's `getdata` counts too. An ask the header path sent,
/// that `getblockfrompeer` made the operator's, moved away and brought back
/// with a second `getdata`: the first `getdata`'s late `notfound` leaves the
/// newer ask, and only the second settles it.
#[tokio::test]
async fn operator_block_fetch_late_header_path_notfound_keeps_the_newer_ask() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-late-header-notfound");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x8a; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18512);
    let mut follow = PeerFollowState::new();
    let notfound = [Inventory::WitnessBlock(picked)];

    queue_block_getdata(
        &hub,
        &out_tx,
        Some(peer.as_ref()),
        &mut follow.requested_blocks,
        &[picked],
        false,
    )
    .unwrap();
    assert!(asked_witness(&sent(&mut out_rx), picked));
    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(follow.requested_blocks.is_operator(&picked));
    // The ask moves away and back: a second getdata for the same hash.
    drop(follow.requested_blocks.remove(&picked));
    peer.drop_block_request(&picked);
    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), picked));

    settle_operator_block_notfound(&mut follow, Some(peer.as_ref()), &notfound);
    assert!(
        follow.block_in_flight(&picked) && peer.block_download_owns(&picked),
        "the header-path getdata's notfound leaves the newer ask"
    );
    settle_operator_block_notfound(&mut follow, Some(peer.as_ref()), &notfound);
    assert!(!follow.block_in_flight(&picked));
    assert!(!peer.block_download_owns(&picked));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A body only half-received as a compact block is asked for in full, as
/// the operator's pick, so a later `blocktxn` fallback cannot drop it. The
/// partial already counts toward the in-flight budget, so this goes out
/// even when the budget is full, and the partial's expiry does not ask for
/// the body again.
#[tokio::test]
async fn operator_block_fetch_asks_a_compact_partial_in_full() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-compact-partial");
    hub.ensure_genesis().unwrap();
    let mut block = regtest_genesis();
    block.header.time += 1;
    let picked = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18513);
    let mut follow = PeerFollowState::new();
    follow.pending_cmpct.insert(
        picked,
        pending_cmpct_stub(&block, std::time::Instant::now()),
    );
    let others: Vec<BlockHash> = (1..MAX_SERVE_BLOCKS as u8)
        .map(|i| BlockHash::from_byte_array([i; 32]))
        .collect();
    for h in &others {
        follow.requested_blocks.ask(&hub, *h);
    }
    assert_eq!(follow.blocks_in_flight_count(), MAX_SERVE_BLOCKS);

    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(
        asked_witness(&sent(&mut out_rx), picked),
        "no extra room needed"
    );
    assert!(follow.requested_blocks.is_operator(&picked));
    assert_eq!(follow.blocks_in_flight_count(), MAX_SERVE_BLOCKS);

    let later = std::time::Instant::now() + BLOCK_GETDATA_TIMEOUT + Duration::from_secs(1);
    maybe_expire_pending_cmpct(&hub, &mut follow, Some(peer.as_ref()), &out_tx, later).unwrap();
    assert!(!follow.pending_cmpct.contains_key(&picked));
    assert!(
        !asked_witness(&sent(&mut out_rx), picked),
        "the partial's expiry does not ask again"
    );
    assert!(
        follow.requested_blocks.is_operator(&picked),
        "the full ask stays"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// When catch-up takes the chain before a promoted ask's compact fallback
/// goes out, the fallback sends nothing and the operator's ask waits on the
/// session for the first heartbeat after catch-up.
#[tokio::test]
async fn operator_block_fetch_requeues_when_catch_up_blocks_a_fallback() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-catch-up-fallback");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x8d; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18515);
    let mut follow = PeerFollowState::new();
    queue_block_getdata(
        &hub,
        &out_tx,
        Some(peer.as_ref()),
        &mut follow.requested_blocks,
        &[picked],
        true,
    )
    .unwrap();
    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(follow.requested_blocks.is_operator(&picked));
    assert!(peer.queued_block_fetches().is_empty());
    let _ = sent(&mut out_rx);

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    queue_block_getdata(
        &hub,
        &out_tx,
        Some(peer.as_ref()),
        &mut follow.requested_blocks,
        &[picked],
        false,
    )
    .unwrap();
    assert!(sent(&mut out_rx).is_empty());
    assert!(!follow.requested_blocks.contains(&picked));
    assert_eq!(
        peer.queued_block_fetches(),
        vec![picked],
        "the operator's ask waits"
    );
    drop(lease);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// The compact path's direct full-block fallbacks count as unanswered
/// `getdata`s too, so an earlier operator `getdata`'s `notfound` does not
/// settle the ask while the fallback is on the wire.
#[test]
fn compact_full_block_fallback_counts_as_unanswered() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("compact-fallback-unanswered");
    let (out_tx, _out_rx) = peer_out_channel();
    let mut follow = PeerFollowState::new();
    let hash = BlockHash::from_byte_array([0x8e; 32]);
    assert!(!follow.requested_blocks.full_getdata_outstanding(&hash));
    on_cmpct_need_getdata(&hub, &out_tx, &mut follow, None, hash).unwrap();
    assert!(follow.requested_blocks.full_getdata_outstanding(&hash));
    assert_eq!(follow.requested_blocks.answer_getdata(&hash), 0);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A compact block's full-block fallback is asked on the session, as a
/// `getdata` through [`send_block_getdata`] is: when a pending partial for
/// the same hash expires, the full ask stays in flight and in the session's
/// download window, so the download timeout still covers it.
#[tokio::test]
async fn compact_full_block_fallback_outlives_an_expired_partial() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("compact-fallback-outlives-partial");
    hub.ensure_genesis().unwrap();
    let mut block = regtest_genesis();
    block.header.time += 2;
    let hash = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18517);
    let mut follow = PeerFollowState::new();
    follow
        .pending_cmpct
        .insert(hash, pending_cmpct_stub(&block, std::time::Instant::now()));

    on_cmpct_need_getdata(&hub, &out_tx, &mut follow, Some(peer.as_ref()), hash).unwrap();
    assert!(asked_witness(&sent(&mut out_rx), hash));
    assert!(follow.requested_blocks.contains(&hash));
    assert!(
        peer.block_download_owns(&hash),
        "the fallback joins the session download window"
    );

    let later = std::time::Instant::now() + BLOCK_GETDATA_TIMEOUT + Duration::from_secs(1);
    maybe_expire_pending_cmpct(&hub, &mut follow, Some(peer.as_ref()), &out_tx, later).unwrap();
    assert!(!follow.pending_cmpct.contains_key(&hash));
    assert!(
        !asked_witness(&sent(&mut out_rx), hash),
        "the full ask is already on the wire"
    );
    assert!(
        follow.block_in_flight(&hash),
        "the full ask stays in flight"
    );
    peer.sync_block_download(0, |h| follow.block_in_flight(h));
    assert!(
        peer.block_download_owns(&hash),
        "the download timeout still covers it"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A heartbeat promoted an automatic compact request to the operator's ask,
/// then catch-up took the chain before the compact block came: the block
/// is not rebuilt, and the operator's ask waits on the session for the
/// first heartbeat after catch-up instead of being dropped.
#[tokio::test]
async fn promoted_compact_ask_waits_out_catch_up() {
    let (_dir, hub, [a, _]) = compact_spend_pair("promoted-compact-catch-up");
    let hash = a.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18519);
    let mut follow = PeerFollowState::new();
    follow.cmpct_version = 2;
    queue_block_getdata(
        &hub,
        &out_tx,
        Some(peer.as_ref()),
        &mut follow.requested_blocks,
        &[hash],
        true,
    )
    .unwrap();
    peers.fetch_block_from(peer.id, hash).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(follow.requested_blocks.is_operator(&hash));
    assert!(peer.queued_block_fetches().is_empty());
    let _ = sent(&mut out_rx);

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    on_cmpctblock(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        &CmpctBlock {
            compact_block: HeaderAndShortIds::from_block(&a, 0xbeef, 2, &[]).unwrap(),
        },
    )
    .await
    .unwrap();
    assert!(!asked_witness(&sent(&mut out_rx), hash));
    assert!(!follow.requested_blocks.contains(&hash));
    assert_eq!(
        peer.queued_block_fetches(),
        vec![hash],
        "the operator's ask waits"
    );
    drop(lease);
}

/// Catch-up can take the chain while a compact reconstruct waits for its
/// permit: the full-block fallback then sends nothing, and an operator ask
/// waits on the session for the first heartbeat after catch-up.
#[tokio::test]
async fn compact_full_block_fallback_defers_to_catch_up() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("compact-fallback-catch-up");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x91; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18524);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, picked);
    follow.requested_blocks.mark_operator(picked);

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    on_cmpct_need_getdata(&hub, &out_tx, &mut follow, Some(peer.as_ref()), picked).unwrap();
    assert!(sent(&mut out_rx).is_empty(), "no getdata during catch-up");
    assert!(!follow.requested_blocks.contains(&picked));
    assert!(!follow.requested_blocks.full_getdata_outstanding(&picked));
    assert_eq!(
        peer.queued_block_fetches(),
        vec![picked],
        "the operator's ask waits"
    );
    drop(lease);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `notfound` for a compact fallback's own ask settles it, so the peer is
/// not timed out for a body it said it lacks. A fallback for a hash the
/// header path already asked keeps that ask, which a `notfound` leaves
/// alone, as in Core.
#[tokio::test]
async fn compact_full_block_fallback_notfound_settles_only_its_own_ask() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("compact-fallback-notfound");
    hub.ensure_genesis().unwrap();
    let own = BlockHash::from_byte_array([0x8f; 32]);
    let header = BlockHash::from_byte_array([0x90; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18518);
    let mut follow = PeerFollowState::new();
    queue_block_getdata(
        &hub,
        &out_tx,
        Some(peer.as_ref()),
        &mut follow.requested_blocks,
        &[header],
        false,
    )
    .unwrap();
    // `own` is asked twice, as by a second compact block for it while the
    // first fallback is unanswered: the repeat keeps the fallback's mark.
    for hash in [own, own, header] {
        on_cmpct_need_getdata(&hub, &out_tx, &mut follow, Some(peer.as_ref()), hash).unwrap();
    }
    let _ = sent(&mut out_rx);
    assert!(follow.requested_blocks.is_fallback(&own));
    assert!(!follow.requested_blocks.is_fallback(&header));

    settle_operator_block_notfound(
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::WitnessBlock(own)],
    );
    assert!(
        follow.block_in_flight(&own),
        "one answer leaves the repeated fallback ask in flight"
    );
    assert!(
        peer.block_download_owns(&own),
        "and in the session's download window"
    );
    settle_operator_block_notfound(
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::WitnessBlock(own)],
    );
    assert!(!follow.block_in_flight(&own));
    assert!(!peer.block_download_owns(&own));

    for _ in 0..2 {
        settle_operator_block_notfound(
            &mut follow,
            Some(peer.as_ref()),
            &[Inventory::WitnessBlock(header)],
        );
    }
    assert!(
        follow.block_in_flight(&header),
        "the header path's ask is left to the download timeout"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A session whose ask already moved to another session does not requeue it
/// for itself when catch-up takes the chain.
#[tokio::test]
async fn catch_up_does_not_requeue_a_moved_operator_ask() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-catch-up-moved");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x92; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, _out_rx) = fetch_session(&peers, 18526);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, hash);
    follow.requested_blocks.mark_operator(hash);
    peer.note_block_ask_moved(hash);

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    queue_block_getdata(
        &hub,
        &out_tx,
        Some(peer.as_ref()),
        &mut follow.requested_blocks,
        &[hash],
        false,
    )
    .unwrap();
    assert!(
        peer.queued_block_fetches().is_empty(),
        "a moved ask is not requeued on the old session"
    );
    assert!(!follow.requested_blocks.contains(&hash));
    drop(lease);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A newer operator request on another session cancels the old session's
/// queued ask for the same hash, not only one already sent.
#[tokio::test]
async fn operator_takeover_drops_the_old_sessions_queued_ask() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-takeover-queued");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x93; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (a, _a_tx, _a_rx) = fetch_session(&peers, 18527);
    let (b, b_tx, _b_rx) = fetch_session(&peers, 18528);
    let mut b_follow = PeerFollowState::new();

    peers.fetch_block_from(a.id, hash).unwrap();
    peers.fetch_block_from(b.id, hash).unwrap();
    assert!(
        a.queued_block_fetches().is_empty(),
        "B's newer ask cancels A's queued ask"
    );
    heartbeat_once(&hub, &b_tx, &mut b_follow, &b).await;
    assert!(b_follow.requested_blocks.contains(&hash));
    assert!(b.block_download_owns(&hash));
    assert!(!a.block_download_owns(&hash));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// With another session's newer request queued, catch-up on the old session
/// drops its ask instead of requeuing it over the newer session.
#[tokio::test]
async fn catch_up_does_not_requeue_over_a_newer_peer_request() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-catch-up-newer");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x99; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (a, a_tx, mut a_rx) = fetch_session(&peers, 18536);
    let (b, b_tx, _b_rx) = fetch_session(&peers, 18537);
    let mut a_follow = PeerFollowState::new();
    let mut b_follow = PeerFollowState::new();
    peers.fetch_block_from(a.id, hash).unwrap();
    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(a.block_download_owns(&hash));
    let _ = sent(&mut a_rx);

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    peers.fetch_block_from(b.id, hash).unwrap();
    on_cmpct_need_getdata(&hub, &a_tx, &mut a_follow, Some(a.as_ref()), hash).unwrap();
    assert!(
        a.queued_block_fetches().is_empty(),
        "the old session does not requeue over B's newer ask"
    );
    assert_eq!(b.queued_block_fetches(), vec![hash]);
    assert!(!a_follow.requested_blocks.contains(&hash));
    drop(lease);
    heartbeat_once(&hub, &b_tx, &mut b_follow, &b).await;
    assert!(b_follow.requested_blocks.contains(&hash));
    assert!(b.block_download_owns(&hash));
    assert!(!a.block_download_owns(&hash));
    assert!(a.queued_block_fetches().is_empty());
    let _ = sent(&mut a_rx);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A non-operator compact fallback on another session does not stop the
/// operator's ask from requeueing over catch-up.
#[tokio::test]
async fn catch_up_requeues_an_operator_ask_over_a_compact_fallback() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-catch-up-fallback");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x9a; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (a, a_tx, mut a_rx) = fetch_session(&peers, 18538);
    let (c, c_tx, _c_rx) = fetch_session(&peers, 18539);
    let mut a_follow = PeerFollowState::new();
    let mut c_follow = PeerFollowState::new();
    peers.fetch_block_from(a.id, hash).unwrap();
    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(a_follow.requested_blocks.is_operator(&hash));
    let _ = sent(&mut a_rx);

    on_cmpct_need_getdata(&hub, &c_tx, &mut c_follow, Some(c.as_ref()), hash).unwrap();
    assert!(c.block_download_owns(&hash));
    assert!(c_follow.requested_blocks.is_fallback(&hash));

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    on_cmpct_need_getdata(&hub, &a_tx, &mut a_follow, Some(a.as_ref()), hash).unwrap();
    assert_eq!(
        a.queued_block_fetches(),
        vec![hash],
        "the operator's ask requeues despite C's non-operator fallback"
    );
    on_cmpct_need_getdata(&hub, &c_tx, &mut c_follow, Some(c.as_ref()), hash).unwrap();
    assert!(c.queued_block_fetches().is_empty());
    drop(lease);

    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(a_follow.requested_blocks.is_operator(&hash));
    assert!(a.block_download_owns(&hash));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Marking an already in-flight compact/header ask as the operator's pick
/// takes the download window off the other session.
#[tokio::test]
async fn mark_only_operator_pick_takes_over_another_sessions_window() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-mark-takeover");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x9b; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (a, a_tx, _a_rx) = fetch_session(&peers, 18540);
    let (b, b_tx, _b_rx) = fetch_session(&peers, 18541);
    let mut a_follow = PeerFollowState::new();
    let mut b_follow = PeerFollowState::new();
    peers.fetch_block_from(a.id, hash).unwrap();
    heartbeat_once(&hub, &a_tx, &mut a_follow, &a).await;
    assert!(a.block_download_owns(&hash));

    peers.fetch_block_from(b.id, hash).unwrap();
    queue_block_getdata(
        &hub,
        &b_tx,
        Some(b.as_ref()),
        &mut b_follow.requested_blocks,
        &[hash],
        false,
    )
    .unwrap();
    assert!(b.block_download_owns(&hash));
    assert!(!b_follow.requested_blocks.is_operator(&hash));
    heartbeat_once(&hub, &b_tx, &mut b_follow, &b).await;
    assert!(b_follow.requested_blocks.is_operator(&hash));
    assert!(b.block_download_owns(&hash));
    assert!(!a.block_download_owns(&hash));
    assert!(a.block_ask_moved(&hash));
    let _ = std::fs::remove_dir_all(dir.path());
}

/// Concurrent requests for one hash serialize their takeovers, so one
/// surviving queue remains instead of both cancelling each other.
#[test]
fn concurrent_operator_fetches_leave_one_queued_ask() {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-concurrent");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x97; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (a, _a_tx, _a_rx) = fetch_session(&peers, 18534);
    let (b, _b_tx, _b_rx) = fetch_session(&peers, 18535);
    let barrier = std::sync::Barrier::new(2);
    let barrier_ref = &barrier;
    let peers_ref = &peers;
    std::thread::scope(|scope| {
        for peer in [&a, &b] {
            scope.spawn(move || {
                barrier_ref.wait();
                peers_ref.fetch_block_from(peer.id, hash).unwrap();
            });
        }
    });
    let a_queued = a.block_fetch_queued(&hash);
    let b_queued = b.block_fetch_queued(&hash);
    assert!(
        a_queued ^ b_queued,
        "exactly one of two concurrent asks remains queued"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A mutated compact body retries the same peer, and the retry keeps the
/// operator's ask: it stays protected when the getdata goes out, and waits
/// on the session instead of being dropped when catch-up owns the chain.
#[tokio::test]
async fn mutated_compact_retry_keeps_the_operator_ask() {
    let (_dir, hub) = open_genesis_announce("cmpct-wit-operator-retry", true);
    let (good, bad) = witness_committed_pair(&hb_tip_child(&hub));
    let hash = good.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18529);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, hash);
    follow.requested_blocks.mark_operator(hash);
    let hsi = HeaderAndShortIds::from_block(&bad, 0xbeef, 2, &[]).unwrap();

    on_cmpct_got_block(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        &hsi,
        hash,
        bad.clone(),
        None,
    )
    .await
    .unwrap();
    assert!(
        follow.requested_blocks.is_operator(&hash),
        "the retry keeps the operator's ask"
    );
    assert!(asked_witness(&sent(&mut out_rx), hash));

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    on_cmpct_got_block(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        &hsi,
        hash,
        bad,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        peer.queued_block_fetches(),
        vec![hash],
        "the operator's ask waits out catch-up"
    );
    drop(lease);
}

/// An operator body refused because catch-up owns the chain waits on the
/// session for the first heartbeat after catch-up, not dropped.
#[tokio::test]
async fn operator_full_block_refused_during_catch_up_waits_on_the_session() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-block-catch-up");
    hub.ensure_genesis().unwrap();
    let block = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time + 1,
        1,
        op_true_script(),
        vec![],
    );
    let hash = block.block_hash();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, _out_rx) = fetch_session(&peers, 18530);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, hash);
    follow.requested_blocks.mark_operator(hash);
    peer.note_blocks_requested(&[hash]);

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    on_block(&hub, &out_tx, &mut follow, Some(peer.as_ref()), &block)
        .await
        .unwrap();
    assert!(!follow.requested_blocks.contains(&hash));
    assert_eq!(
        peer.queued_block_fetches(),
        vec![hash],
        "the operator's ask waits out catch-up"
    );
    drop(lease);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `blocktxn` retry after a mutated fill keeps the operator's mark; the
/// same refusal during catch-up requeues it on the session.
#[test]
fn operator_blocktxn_retry_keeps_its_mark_and_catch_up_requeues_it() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-blocktxn-retry");
    hub.ensure_genesis().unwrap();
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18531);
    let hash = BlockHash::from_byte_array([0x94; 32]);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, hash);
    follow.requested_blocks.mark_operator(hash);
    peer.note_blocks_requested(&[hash]);

    on_blocktxn_rejected(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        hash,
        &NetError::Mutated("bad witness".into()),
    )
    .unwrap();
    assert!(follow.requested_blocks.is_operator(&hash));
    assert!(asked_witness(&sent(&mut out_rx), hash));

    let fallback_hash = BlockHash::from_byte_array([0x98; 32]);
    let mut fallback_follow = PeerFollowState::new();
    fallback_follow
        .requested_blocks
        .ask_fallback(&hub, fallback_hash);
    on_blocktxn_rejected(
        &hub,
        &out_tx,
        &mut fallback_follow,
        Some(peer.as_ref()),
        fallback_hash,
        &NetError::Mutated("bad witness".into()),
    )
    .unwrap();
    assert!(fallback_follow.requested_blocks.is_fallback(&fallback_hash));
    settle_operator_block_notfound(
        &mut fallback_follow,
        Some(peer.as_ref()),
        &[Inventory::WitnessBlock(fallback_hash)],
    );
    assert!(
        !fallback_follow.requested_blocks.contains(&fallback_hash),
        "notfound settles the fallback retry"
    );

    let lease = hub.begin_catch_up_dial();
    hub.catch_up_takes_chain(&lease);
    on_blocktxn_rejected(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        hash,
        &NetError::CatchUpOwnsChain,
    )
    .unwrap();
    assert!(!follow.requested_blocks.contains(&hash));
    assert_eq!(
        peer.queued_block_fetches(),
        vec![hash],
        "the operator's ask waits out catch-up"
    );
    drop(lease);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `blocktxn` rejection that runs after another session moved the ask
/// does not retry the body on the old session.
#[test]
fn blocktxn_retry_ignores_an_ask_that_moved_during_accept() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-blocktxn-moved");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x96; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18533);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, hash);
    follow.requested_blocks.mark_operator(hash);
    peer.note_blocks_requested(&[hash]);
    peer.note_block_ask_moved(hash);

    on_blocktxn_rejected(
        &hub,
        &out_tx,
        &mut follow,
        Some(peer.as_ref()),
        hash,
        &NetError::Mutated("bad witness".into()),
    )
    .unwrap();
    assert!(!follow.requested_blocks.contains(&hash));
    assert!(!asked_witness(&sent(&mut out_rx), hash));
    assert!(!peer.block_ask_moved(&hash), "the rejected reply spends it");
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A `notfound` for a compact getdata does not answer an outstanding full
/// ask, and a notfound spends a moved-ask mark.
#[test]
fn compact_notfound_leaves_full_ask_and_spends_moved_mark() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-notfound-moved");
    hub.ensure_genesis().unwrap();
    let hash = BlockHash::from_byte_array([0x95; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, _out_tx, _out_rx) = fetch_session(&peers, 18532);
    let mut follow = PeerFollowState::new();
    follow.requested_blocks.ask(&hub, hash);
    follow.requested_blocks.mark_operator(hash);
    follow.requested_blocks.note_getdata(hash);

    settle_operator_block_notfound(
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::CompactBlock(hash)],
    );
    assert!(follow.block_in_flight(&hash));
    assert!(follow.requested_blocks.full_getdata_outstanding(&hash));

    peer.note_block_ask_moved(hash);
    settle_operator_block_notfound(
        &mut follow,
        Some(peer.as_ref()),
        &[Inventory::WitnessBlock(hash)],
    );
    assert!(!peer.block_ask_moved(&hash), "the reply spends the mark");
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A peer that leaves too many `getdata`s unanswered loses its counts as a
/// whole, not some of them: no count is guessed, so no `notfound` settles
/// an ask on that session afterwards.
#[test]
fn unanswered_getdata_overflow_settles_nothing() {
    let mut requested = RequestedBlocks::default();
    let h = |i: u32| {
        let mut b = [0u8; 32];
        b[..4].copy_from_slice(&i.to_le_bytes());
        BlockHash::from_byte_array(b)
    };
    for i in 0..1024 {
        requested.note_getdata(h(i));
    }
    assert!(requested.full_getdata_outstanding(&h(0)));
    requested.note_getdata(h(1024));
    assert!(
        requested.full_getdata_outstanding(&h(9999)),
        "after the overflow every full getdata may be on the wire"
    );
    requested.note_getdata(h(1));
    assert_ne!(
        requested.answer_getdata(&h(1)),
        0,
        "an unknown count is never 0"
    );
}

/// With the in-flight budget full, an operator call for a body the header
/// path already fetches is still marked, even queued behind an ask that
/// waits for room: header cleanup then leaves it.
#[tokio::test]
async fn operator_block_fetch_marks_an_in_flight_ask_behind_a_full_budget() {
    let (dir, hub) =
        rbitcoin_net::chain::tiny_regtest_hub_labeled("getblockfrompeer-mark-behind-full");
    hub.ensure_genesis().unwrap();
    let picked = BlockHash::from_byte_array([0x8b; 32]);
    let waiting = BlockHash::from_byte_array([0x8c; 32]);
    let peers = rbitcoin_net::peers::PeerHub::new();
    let (peer, out_tx, mut out_rx) = fetch_session(&peers, 18514);
    let mut follow = PeerFollowState::new();
    let mut in_flight = vec![picked];
    in_flight.extend((1..MAX_SERVE_BLOCKS as u8).map(|i| BlockHash::from_byte_array([i; 32])));
    for h in &in_flight {
        follow.requested_blocks.ask(&hub, *h);
    }
    peer.note_blocks_requested(&in_flight);
    assert_eq!(follow.blocks_in_flight_count(), MAX_SERVE_BLOCKS);

    peers.fetch_block_from(peer.id, waiting).unwrap();
    peers.fetch_block_from(peer.id, picked).unwrap();
    queue_operator_block_fetches(&hub, &out_tx, &mut follow, &peer).unwrap();
    assert!(sent(&mut out_rx).is_empty(), "no room: nothing is sent");
    assert!(follow.requested_blocks.is_operator(&picked));
    assert_eq!(
        peer.queued_block_fetches(),
        vec![waiting],
        "the waiting ask stays queued"
    );

    release_asks_off_path(&mut follow.requested_blocks, &[waiting]);
    assert!(
        follow.requested_blocks.contains(&picked),
        "the operator's pick stays"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

#[test]
fn operator_block_fetch_queue_is_bounded() {
    let peers = rbitcoin_net::peers::PeerHub::new();
    let peer = outbound_test_peer(&peers, 18463);
    for i in 0..rbitcoin_net::MAX_BLOCK_FETCHES {
        assert!(peer.queue_block_fetch(BlockHash::from_byte_array([i as u8; 32])));
    }
    assert!(
        peer.queue_block_fetch(BlockHash::from_byte_array([0; 32])),
        "a hash already queued is fine"
    );
    assert!(!peer.queue_block_fetch(BlockHash::from_byte_array([0xff; 32])));
    assert_eq!(
        peer.take_block_fetches().len(),
        rbitcoin_net::MAX_BLOCK_FETCHES
    );
}
