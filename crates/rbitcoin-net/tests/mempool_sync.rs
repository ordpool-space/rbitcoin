use std::net::SocketAddr;
use std::sync::Arc;

use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::peer::{on_heartbeat, on_inv, PeerFollowState};
use rbitcoin_net::peers::{LivePeer, PeerConnType, PeerHub};
use rbitcoin_net::send_queue::{PeerOutRx, PeerOutTx};
use rbitcoin_net::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
use rbitcoin_net::tx_relay::MempoolHub;

const T0: u64 = 10_000;

fn sync_hub(label: &str, flag: bool) -> (rbitcoin_query::testutil::TempDir, ChainHub) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let mp = MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    hub.set_peer_mempool_sync(flag);
    (dir, hub)
}

fn peer(peers: &Arc<PeerHub>, port: u16, conn: PeerConnType, relay: bool) -> Arc<LivePeer> {
    let p = txid_peer(peers, port, conn, relay);
    p.set_wtxid_relay();
    p
}

/// A peer that did not negotiate BIP339 and announces by txid.
fn txid_peer(peers: &Arc<PeerHub>, port: u16, conn: PeerConnType, relay: bool) -> Arc<LivePeer> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: u64::from(port),
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay,
    };
    peers.register(addr, addr, &ver, conn == PeerConnType::Inbound, conn)
}

async fn heartbeat(hub: &ChainHub, out_tx: &PeerOutTx, follow: &mut PeerFollowState, p: &LivePeer) {
    on_heartbeat(
        hub,
        out_tx,
        follow,
        Some(p),
        &mut None,
        &mut None,
        &mut None,
        false,
        false,
    )
    .await
    .unwrap();
}

fn drain(rx: &mut PeerOutRx) -> Vec<NetworkMessage> {
    let mut out = Vec::new();
    while let Ok(m) = rx.try_recv() {
        out.push(m.expect_msg());
    }
    out
}

fn mempool_requests(msgs: &[NetworkMessage]) -> usize {
    msgs.iter()
        .filter(|m| matches!(m, NetworkMessage::MemPool))
        .count()
}

fn asked(msgs: &[NetworkMessage]) -> Vec<[u8; 32]> {
    msgs.iter()
        .filter_map(|m| match m {
            NetworkMessage::GetData(v) => Some(v),
            _ => None,
        })
        .flatten()
        .filter_map(|i| match i {
            Inventory::WTx(w) => Some(w.to_byte_array()),
            Inventory::WitnessTransaction(t) => Some(t.to_byte_array()),
            _ => None,
        })
        .collect()
}

fn asked_txids(msgs: &[NetworkMessage]) -> Vec<[u8; 32]> {
    msgs.iter()
        .filter_map(|m| match m {
            NetworkMessage::GetData(v) => Some(v),
            _ => None,
        })
        .flatten()
        .filter_map(|i| match i {
            Inventory::WitnessTransaction(t) => Some(t.to_byte_array()),
            _ => None,
        })
        .collect()
}

/// Hashes whose byte order is the reverse of their announcement order, so
/// asking by hash cannot pass for asking in announcement order.
fn reply(n: u32) -> Vec<[u8; 32]> {
    (0..n)
        .map(|i| {
            let mut h = [0x77; 32];
            h[..4].copy_from_slice(&(u32::MAX - i).to_be_bytes());
            h
        })
        .collect()
}

fn inv(hashes: &[[u8; 32]]) -> Vec<Inventory> {
    hashes
        .iter()
        .map(|h| Inventory::WTx(bitcoin::Wtxid::from_byte_array(*h)))
        .collect()
}

#[tokio::test]
async fn one_peer_gets_one_mempool_request_after_relay_turns_on() {
    let (_dir, hub) = sync_hub("mempool-sync-one", true);
    let mp = hub.mempool().unwrap();
    mp.set_relay_enabled(false);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(
        mempool_requests(&drain(&mut rx)),
        0,
        "no request while tx relay is off"
    );
    mp.set_relay_enabled(true);
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1);
}

#[tokio::test]
async fn flag_off_sends_no_mempool_request() {
    let (_dir, hub) = sync_hub("mempool-sync-off", false);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 0);
}

#[tokio::test]
async fn each_outbound_tx_relay_peer_gets_one_mempool_request() {
    let (_dir, hub) = sync_hub("mempool-sync-many", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let cases = [
        (peer(&peers, 1, PeerConnType::OutboundFullRelay, true), 1),
        (peer(&peers, 2, PeerConnType::OutboundFullRelay, true), 1),
        (peer(&peers, 3, PeerConnType::Manual, true), 1),
        (peer(&peers, 4, PeerConnType::Inbound, true), 0),
        (peer(&peers, 5, PeerConnType::BlockRelay, false), 0),
        (peer(&peers, 6, PeerConnType::OutboundFullRelay, false), 0),
        (peer(&peers, 7, PeerConnType::Feeler, true), 0),
    ];
    for (p, want) in &cases {
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        let mut sent = 0;
        for _ in 0..3 {
            heartbeat(&hub, &out_tx, &mut follow, p).await;
            sent += mempool_requests(&drain(&mut rx));
        }
        assert_eq!(sent, *want, "{:?}", p.conn_type);
    }
}

/// Core answers `mempool` with its whole pool, up to 50,000 entries per inv.
/// Entries over the tracker cap wait and are asked in announcement order as
/// the tracker's rows are answered.
#[tokio::test]
async fn mempool_reply_over_the_cap_is_asked_in_announcement_order() {
    let (_dir, hub) = sync_hub("mempool-sync-reply", true);
    let mp = hub.mempool().unwrap();
    let peers = PeerHub::new();
    let mut now = T0;
    peers.set_mock_now(now);
    let p = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);

    let total = 3 * MAX_PARENT_ANN_PER_PEER as u32 + 123;
    let hashes = reply(total);
    let (first, second) = hashes.split_at(2 * MAX_PARENT_ANN_PER_PEER);
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(first))
        .await
        .unwrap();
    assert!(!p.disconnect_requested(), "the peer we asked stays");

    let mut order = Vec::new();
    let mut second = Some(second);
    for _ in 0..10_000 {
        let got = asked(&drain(&mut rx));
        for h in &got {
            mp.resolve_tx_request(
                &bitcoin::Txid::from_byte_array(*h),
                &bitcoin::Wtxid::from_byte_array(*h),
                true,
            );
        }
        order.extend(got);
        // The second inv arrives while the tracker has room and the first
        // inv's excess still waits.
        if let Some(rest) = second.take() {
            on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(rest))
                .await
                .unwrap();
        }
        if order.len() >= hashes.len() {
            break;
        }
        now += 1;
        peers.set_mock_now(now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
    }
    assert!(!p.disconnect_requested());
    assert_eq!(order.len(), hashes.len(), "every entry is asked once");
    assert!(
        order == hashes,
        "asked in announcement order; first difference at {:?}",
        order.iter().zip(&hashes).position(|(a, b)| a != b)
    );
}

/// The peer stays live: it answers our pings, only not our getdata.
fn answer_pings(p: &LivePeer, msgs: &[NetworkMessage], now: u64) {
    for m in msgs {
        if let NetworkMessage::Ping(nonce) = m {
            assert!(p.on_pong(&nonce.to_le_bytes(), now).is_none());
        }
    }
}

/// How a peer answers a getdata in [`reply_asked_in_order_when_unanswered`].
#[derive(Clone, Copy)]
enum Unanswered {
    /// `notfound` for every hash asked (Core: the tx left its pool).
    NotFound,
    /// No answer; the request expires after `GETDATA_TX_INTERVAL_SECS`.
    Expired,
}

/// The peer we sent `mempool` is the only announcer of its reply. When it
/// cannot deliver what we asked, each hash completes (Core `MakeCompleted`,
/// `src/txrequest.cpp:457-478`, v30.2, from `ReceivedResponse` and from expiry in
/// `SetTimePoint`), its charge against the peer's cap goes with it, and the
/// backlog is still asked in announcement order.
async fn reply_asked_in_order_when_unanswered(label: &str, answer: Unanswered) {
    let (_dir, hub) = sync_hub(label, true);
    let peers = PeerHub::new();
    let mut now = T0;
    peers.set_mock_now(now);
    let p = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let msgs = drain(&mut rx);
    assert_eq!(mempool_requests(&msgs), 1);
    answer_pings(&p, &msgs, now);

    let hashes = reply(2 * MAX_PARENT_ANN_PER_PEER as u32 + 77);
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&hashes))
        .await
        .unwrap();
    assert!(!p.disconnect_requested());
    assert!(!p.mempool_sync.backlog().is_empty());

    let step = match answer {
        Unanswered::NotFound => 1,
        Unanswered::Expired => rbitcoin_net::tx_relay::GETDATA_TX_INTERVAL_SECS + 1,
    };
    let mut order = Vec::new();
    for _ in 0..200 {
        let msgs = drain(&mut rx);
        answer_pings(&p, &msgs, now);
        let got = asked(&msgs);
        if matches!(answer, Unanswered::NotFound) && !got.is_empty() {
            rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&got));
        }
        order.extend(got);
        if order.len() >= hashes.len() {
            break;
        }
        now += step;
        peers.set_mock_now(now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
    }
    assert!(!p.disconnect_requested());
    assert_eq!(order.len(), hashes.len(), "every entry is asked once");
    assert!(
        order == hashes,
        "asked in announcement order; first difference at {:?}",
        order.iter().zip(&hashes).position(|(a, b)| a != b)
    );
    assert!(p.mempool_sync.backlog().is_empty());
}

#[tokio::test]
async fn notfound_from_the_only_announcer_keeps_the_backlog_moving() {
    reply_asked_in_order_when_unanswered("mempool-sync-notfound", Unanswered::NotFound).await;
}

#[tokio::test]
async fn expired_requests_to_the_only_announcer_keep_the_backlog_moving() {
    reply_asked_in_order_when_unanswered("mempool-sync-expired", Unanswered::Expired).await;
}

#[tokio::test]
async fn inv_over_the_cap_from_a_peer_not_asked_disconnects() {
    let (_dir, hub) = sync_hub("mempool-sync-unsolicited", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let asked_peer = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let other = peer(&peers, 2, PeerConnType::Inbound, true);
    let (out_tx, _rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &asked_peer).await;
    assert!(asked_peer.mempool_sync.sent());
    let over = inv(&reply(MAX_PARENT_ANN_PER_PEER as u32 + 1));
    let mut other_follow = PeerFollowState::new();
    on_inv(&hub, &out_tx, &mut other_follow, Some(&other), &over)
        .await
        .unwrap();
    assert!(other.disconnect_requested());
    on_inv(&hub, &out_tx, &mut follow, Some(&asked_peer), &over)
        .await
        .unwrap();
    assert!(!asked_peer.disconnect_requested());
}

#[tokio::test]
async fn reply_backlog_is_capped() {
    let (_dir, hub) = sync_hub("mempool-sync-cap", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, _rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    hub.set_peer_mempool_max_mb(1);
    let cap = hub.peer_mempool_backlog_cap();
    assert_eq!(cap, 1_712, "1,000,000 / 584");
    let total = (MAX_PARENT_ANN_PER_PEER + cap + 7) as u32;
    let hashes = reply(total);
    for chunk in hashes.chunks(50_000) {
        on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(chunk))
            .await
            .unwrap();
    }
    assert!(!p.disconnect_requested());
    {
        let mut backlog = p.mempool_sync.backlog();
        assert_eq!(backlog.len(), cap);
        assert!(backlog.capacity() <= cap, "allocation stays within the cap");
        assert_eq!(backlog.take_dropped(), 7);
    }
    hub.mempool().unwrap().set_relay_enabled(false);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(
        p.mempool_sync.backlog().is_empty(),
        "a backlog is not kept while tx relay is off"
    );
}

#[tokio::test]
async fn txid_reply_over_the_cap_waits_and_is_asked() {
    let (_dir, hub) = sync_hub("mempool-sync-txid", true);
    let mp = hub.mempool().unwrap();
    let peers = PeerHub::new();
    let mut now = T0;
    peers.set_mock_now(now);
    let p = txid_peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    let hashes = reply(MAX_PARENT_ANN_PER_PEER as u32 + 1);
    let items: Vec<Inventory> = hashes
        .iter()
        .map(|h| Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(*h)))
        .collect();
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &items)
        .await
        .unwrap();
    assert!(!p.disconnect_requested());
    assert_eq!(p.mempool_sync.backlog().len(), 1);
    let mut order = Vec::new();
    for _ in 0..1_000 {
        let msgs = drain(&mut rx);
        assert!(
            asked_txids(&msgs).len() == asked(&msgs).len(),
            "a txid announcement is asked by txid"
        );
        let got = asked_txids(&msgs);
        for h in &got {
            mp.resolve_tx_request(
                &bitcoin::Txid::from_byte_array(*h),
                &bitcoin::Wtxid::from_byte_array(*h),
                true,
            );
        }
        order.extend(got);
        if order.len() >= hashes.len() {
            break;
        }
        now += 1;
        peers.set_mock_now(now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
    }
    assert!(order == hashes, "every txid asked, in announcement order");
}

/// A txid inv that arrives while older entries wait in the backlog queues
/// behind them, though the tracker has room again.
#[tokio::test]
async fn txid_inv_behind_a_waiting_backlog_is_asked_in_announcement_order() {
    let (_dir, hub) = sync_hub("mempool-sync-txid-two-invs", true);
    let mp = hub.mempool().unwrap();
    let peers = PeerHub::new();
    let mut now = T0;
    peers.set_mock_now(now);
    let p = txid_peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    let txids = |hashes: &[[u8; 32]]| -> Vec<Inventory> {
        hashes
            .iter()
            .map(|h| Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(*h)))
            .collect()
    };
    let hashes = reply(MAX_PARENT_ANN_PER_PEER as u32 + 40);
    let (first, second) = hashes.split_at(MAX_PARENT_ANN_PER_PEER + 20);
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &txids(first))
        .await
        .unwrap();
    assert_eq!(p.mempool_sync.backlog().len(), 20);
    let mut order = Vec::new();
    let mut second = Some(second);
    for _ in 0..1_000 {
        let got = asked_txids(&drain(&mut rx));
        for h in &got {
            mp.resolve_tx_request(
                &bitcoin::Txid::from_byte_array(*h),
                &bitcoin::Wtxid::from_byte_array(*h),
                true,
            );
        }
        order.extend(got);
        if let Some(rest) = second.take() {
            on_inv(&hub, &out_tx, &mut follow, Some(&p), &txids(rest))
                .await
                .unwrap();
        }
        if order.len() >= hashes.len() {
            break;
        }
        now += 1;
        peers.set_mock_now(now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
    }
    assert!(!p.disconnect_requested());
    assert_eq!(order.len(), hashes.len(), "every entry is asked once");
    assert!(
        order == hashes,
        "asked in announcement order; first difference at {:?}",
        order.iter().zip(&hashes).position(|(a, b)| a != b)
    );
}

/// Only the txid announcements of a peer we sent `mempool` wait for the
/// blocking pool. A txid peer we did not send it is still disconnected when
/// it overruns the tracker cap, and a peer we sent it is not asked for
/// anything while tx relay is off.
#[tokio::test]
async fn txid_inv_waits_only_for_a_peer_sent_mempool_while_relay_is_on() {
    let (_dir, hub) = sync_hub("mempool-sync-txid-scope", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let asked_peer = txid_peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let other = txid_peer(&peers, 2, PeerConnType::Inbound, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &asked_peer).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    let items: Vec<Inventory> = reply(MAX_PARENT_ANN_PER_PEER as u32 + 1)
        .iter()
        .map(|h| Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(*h)))
        .collect();
    let mut other_follow = PeerFollowState::new();
    on_inv(&hub, &out_tx, &mut other_follow, Some(&other), &items)
        .await
        .unwrap();
    assert!(other.disconnect_requested());
    assert!(other.mempool_sync.backlog().is_empty());
    let _ = drain(&mut rx);

    hub.mempool().unwrap().set_relay_enabled(false);
    on_inv(&hub, &out_tx, &mut follow, Some(&asked_peer), &items[..3])
        .await
        .unwrap();
    assert_eq!(asked_txids(&drain(&mut rx)), Vec::<[u8; 32]>::new());
    assert!(asked_peer.mempool_sync.backlog().is_empty());
}

/// Core's default `-maxmempool` of 300 MB holds at most 300,000,000 / 584
/// transactions on a 64-bit peer (`rbitcoin_net::mempool_sync::CORE_MIN_MEMPOOL_ENTRY_BYTES`).
#[test]
fn default_backlog_cap_covers_a_full_core_mempool() {
    let (_dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("mempool-sync-default-cap");
    assert_eq!(hub.peer_mempool_backlog_cap(), 513_698);
}

/// A txid entry can read the store, so a live node (a hub in an `Arc`) moves
/// backlog entries on the blocking pool, never on a Tokio worker.
#[test]
fn backlog_moves_off_the_reactor() {
    let (_dir, hub) = sync_hub("mempool-sync-off-reactor", true);
    let hub = hub.into_arc();
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = txid_peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let task_hub = Arc::clone(&hub);
    let task_peer = Arc::clone(&p);
    let asked_last = rt.block_on(async move {
        tokio::spawn(async move {
            let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
            let mut follow = PeerFollowState::new();
            heartbeat(&task_hub, &out_tx, &mut follow, &task_peer).await;
            assert_eq!(mempool_requests(&drain(&mut rx)), 1);
            let hashes = reply(MAX_PARENT_ANN_PER_PEER as u32 + 1);
            let items: Vec<Inventory> = hashes
                .iter()
                .map(|h| Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(*h)))
                .collect();
            on_inv(&task_hub, &out_tx, &mut follow, Some(&task_peer), &items)
                .await
                .unwrap();
            assert_eq!(task_peer.mempool_sync.backlog().len(), 1);
            let _ = drain(&mut rx);
            task_hub
                .mempool()
                .unwrap()
                .forget_parent_anns_for_peer(task_peer.id);
            heartbeat(&task_hub, &out_tx, &mut follow, &task_peer).await;
            let last = hashes[hashes.len() - 1];
            asked_txids(&drain(&mut rx)).contains(&last)
        })
        .await
    });
    assert!(
        asked_last.expect("the heartbeat must not read the store on a Tokio worker"),
        "the backlog entry is asked"
    );
    assert!(p.mempool_sync.backlog().is_empty());
}

/// A txid entry can read the store, so the txid announcements of a peer we
/// sent `mempool` are classified on the blocking pool from the first one on,
/// including those under the tracker cap, and asked in announcement order.
#[test]
fn txid_reply_is_classified_off_the_reactor() {
    let (_dir, hub) = sync_hub("mempool-sync-txid-off-reactor", true);
    let hub = hub.into_arc();
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = txid_peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let hashes = reply(3);
    let task_hub = Arc::clone(&hub);
    let task_peer = Arc::clone(&p);
    let task_hashes = hashes.clone();
    let (got, lookups) = rt.block_on(async move {
        tokio::spawn(async move {
            let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
            let mut follow = PeerFollowState::new();
            heartbeat(&task_hub, &out_tx, &mut follow, &task_peer).await;
            assert_eq!(mempool_requests(&drain(&mut rx)), 1);
            let items: Vec<Inventory> = task_hashes
                .iter()
                .map(|h| Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(*h)))
                .collect();
            let _ = task_hub.query.store().sample_reset_tip_txid_lookups();
            on_inv(&task_hub, &out_tx, &mut follow, Some(&task_peer), &items)
                .await
                .unwrap();
            let lookups = task_hub.query.store().sample_reset_tip_txid_lookups();
            (asked_txids(&drain(&mut rx)), lookups)
        })
        .await
        .expect("a txid inv must not read the store on a Tokio worker")
    });
    assert_eq!(lookups, 3, "one store lookup per txid");
    assert_eq!(got, hashes, "asked in announcement order");
    assert!(!p.disconnect_requested());
    assert!(p.mempool_sync.backlog().is_empty());
}

/// The request is per session. When the peer restarts and the same address
/// connects again, the new session gets exactly one `mempool` request, so
/// the transactions it took in while we were apart reach us.
#[tokio::test]
async fn reconnected_peer_gets_one_mempool_request_again() {
    let (_dir, hub) = sync_hub("mempool-sync-reconnect", true);
    let mp = hub.mempool().unwrap();
    let peers = PeerHub::new();
    peers.attach_mempool(mp);
    peers.set_mock_now(T0);
    let mut follow = PeerFollowState::new();

    let old = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &old).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1, "first session");
    peers.unregister(old.id);

    let new = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    assert_ne!(new.id, old.id);
    assert_eq!(new.addr, old.addr);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &new).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1, "the reconnected session asks once more");
}

/// A session that ends while its reply backlog still waits takes the
/// backlog with it: the tracker forgets its rows, and the next session of
/// the same peer starts with an empty backlog and asks for nothing of the
/// old reply before its own `mempool` request.
#[tokio::test]
async fn reconnect_drops_the_old_backlog() {
    let (_dir, hub) = sync_hub("mempool-sync-reconnect-backlog", true);
    let mp = hub.mempool().unwrap();
    let peers = PeerHub::new();
    peers.attach_mempool(mp);
    peers.set_mock_now(T0);
    let mut follow = PeerFollowState::new();

    let old = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    heartbeat(&hub, &out_tx, &mut follow, &old).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    let hashes = reply(2 * MAX_PARENT_ANN_PER_PEER as u32 + 77);
    on_inv(&hub, &out_tx, &mut follow, Some(&old), &inv(&hashes))
        .await
        .unwrap();
    assert!(!old.disconnect_requested());
    assert!(
        !old.mempool_sync.backlog().is_empty(),
        "the excess waits in the backlog"
    );
    assert!(mp.peer_has_waiting_tx_requests(old.id));
    peers.unregister(old.id);
    assert!(
        !mp.peer_has_waiting_tx_requests(old.id),
        "the tracker forgets the old session's rows"
    );

    let new = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    assert!(!new.mempool_sync.sent());
    assert!(new.mempool_sync.backlog().is_empty());
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &new).await;
    let msgs = drain(&mut rx);
    assert_eq!(mempool_requests(&msgs), 1);
    assert_eq!(asked(&msgs), Vec::<[u8; 32]>::new());
    assert!(!mp.peer_has_waiting_tx_requests(new.id));
    assert!(new.mempool_sync.backlog().is_empty());
}
