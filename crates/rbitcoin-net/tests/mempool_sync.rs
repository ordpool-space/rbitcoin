use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::peer::{on_heartbeat, on_inv, PeerFollowState};
use rbitcoin_net::peers::{DialTarget, LivePeer, PeerConnType, PeerHub};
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

fn add_connect_addr(peers: &Arc<PeerHub>, port: u16) {
    peers
        .connect_addrs
        .lock()
        .unwrap()
        .push(rbitcoin_net::NetAddr::Ip(SocketAddr::from((
            [127, 0, 0, 1],
            port,
        ))));
}

/// A manual session dialled by name through a proxy, as `--proxy` does for
/// a `--connect` or `addnode` hostname.
fn named_peer(peers: &Arc<PeerHub>, id: u16, host: &str, port: u16) -> Arc<LivePeer> {
    let addr = SocketAddr::from(([127, 0, 0, 1], id));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: u64::from(id),
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let net = rbitcoin_net::NetAddr::name(host, port).unwrap();
    let p = peers.register_net(addr, net, addr, &ver, false, PeerConnType::Manual);
    p.set_wtxid_relay();
    p
}

/// A `--connect` peer: a manual connection to an address `--connect` names.
fn connect_peer(peers: &Arc<PeerHub>, port: u16) -> Arc<LivePeer> {
    add_connect_addr(peers, port);
    peer(peers, port, PeerConnType::Manual, true)
}

/// A `--connect` peer that did not negotiate BIP339.
fn connect_txid_peer(peers: &Arc<PeerHub>, port: u16) -> Arc<LivePeer> {
    add_connect_addr(peers, port);
    txid_peer(peers, port, PeerConnType::Manual, true)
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
    let p = connect_peer(&peers, 1);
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
    let p = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 0);
}

/// Only a peer the operator named with `--connect` or `--trust-peer` is sent
/// `mempool`: Core disconnects a requester it has not granted `mempool` (or
/// `noban`) unless it advertises `NODE_BLOOM` (`src/net_processing.cpp:4704-4715`,
/// v30.2). Addrman outbound, `addnode`-only, block-relay-only, feeler and
/// inbound peers are never asked, nor is a named peer that does not relay
/// transactions.
#[tokio::test]
async fn only_connect_and_trust_peers_get_one_mempool_request() {
    let (_dir, hub) = sync_hub("mempool-sync-kinds", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let (dial_tx, _dial_rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(dial_tx);
    let connect_addr = connect_peer(&peers, 1);
    peers.set_connect_hosts(vec!["peer.example:2".into()], 18444);
    peers.redial_remembered_with(|_| Ok(DialTarget::Socket(SocketAddr::from(([127, 0, 0, 1], 2)))));
    let connect_host = peer(&peers, 2, PeerConnType::Manual, true);
    let addnode_only = peer(&peers, 3, PeerConnType::Manual, true);
    peers
        .addnode(SocketAddr::from(([127, 0, 0, 1], 3)), "add")
        .unwrap();
    let not_relaying = {
        let p = txid_peer(&peers, 4, PeerConnType::Manual, false);
        add_connect_addr(&peers, 4);
        p
    };
    // Same endpoint as a `--connect` address, but not a manual connection.
    add_connect_addr(&peers, 5);
    let feeler_at_connect_addr = peer(&peers, 5, PeerConnType::Feeler, true);

    // `--trust-peer` by address and by name, sealed into `--connect` as the
    // node config does (`NodeConfig::seal_trust_peer`).
    let trust_addr_peers = PeerHub::new();
    let trusted = SocketAddr::from(([127, 0, 0, 1], 6));
    trust_addr_peers.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(trusted)), None);
    trust_addr_peers.set_connect_addrs(vec![rbitcoin_net::NetAddr::Ip(trusted)]);
    let trust_by_addr = peer(&trust_addr_peers, 6, PeerConnType::Manual, true);
    let trust_host_peers = PeerHub::new();
    trust_host_peers.set_trust_peer(None, Some("trusted.example:7".into()));
    trust_host_peers.set_connect_hosts(vec!["trusted.example:7".into()], 18444);
    trust_host_peers.note_trust_resolved(SocketAddr::from(([127, 0, 0, 1], 7)));
    let trust_by_name = peer(&trust_host_peers, 7, PeerConnType::Manual, true);

    let cases = [
        ("connect address", connect_addr, 1),
        ("connect hostname", connect_host, 1),
        ("trust-peer address", trust_by_addr, 1),
        ("trust-peer hostname", trust_by_name, 1),
        (
            "addrman outbound",
            peer(&peers, 8, PeerConnType::OutboundFullRelay, true),
            0,
        ),
        ("addnode only", addnode_only, 0),
        ("inbound", peer(&peers, 9, PeerConnType::Inbound, true), 0),
        (
            "block-relay-only",
            peer(&peers, 10, PeerConnType::BlockRelay, false),
            0,
        ),
        ("feeler at a connect address", feeler_at_connect_addr, 0),
        ("connect peer without tx relay", not_relaying, 0),
    ];
    for (what, p, want) in &cases {
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        let mut sent = 0;
        for _ in 0..3 {
            heartbeat(&hub, &out_tx, &mut follow, p).await;
            sent += mempool_requests(&drain(&mut rx));
        }
        assert_eq!(sent, *want, "{what}");
    }
}

/// Under `--proxy` a `--connect` hostname is dialled by name, so the session
/// carries the name rather than a socket. It still gets one request; a name
/// given only to `addnode` gets none.
#[tokio::test]
async fn proxied_connect_name_gets_one_mempool_request() {
    let (_dir, hub) = sync_hub("mempool-sync-proxied-name", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    peers.set_connect_hosts(vec!["Peer.Example".into()], 18444);
    peers
        .manual_hosts
        .lock()
        .unwrap()
        .insert("other.example:18444".into());
    let connect_name = named_peer(&peers, 1, "peer.example", 18444);
    let addnode_name = named_peer(&peers, 2, "other.example", 18444);
    let other_port = named_peer(&peers, 3, "peer.example", 8333);
    let cases = [
        ("proxied connect name", connect_name, 1),
        ("proxied addnode name", addnode_name, 0),
        ("connect name on another port", other_port, 0),
    ];
    for (what, p, want) in &cases {
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        let mut sent = 0;
        for _ in 0..3 {
            heartbeat(&hub, &out_tx, &mut follow, p).await;
            sent += mempool_requests(&drain(&mut rx));
        }
        assert_eq!(sent, *want, "{what}");
    }
}

/// A `--connect` hostname whose port is spelled with a leading zero dials
/// that port as a number, so the proxied session still gets one request.
/// Another port on the same name gets none.
#[tokio::test]
async fn proxied_connect_name_matches_the_numeric_port() {
    let (_dir, hub) = sync_hub("mempool-sync-padded-port", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    peers.set_connect_hosts(vec!["Padded.Example:018444".into()], 18444);
    let cases = [
        (
            "port 18444",
            named_peer(&peers, 1, "padded.example", 18444),
            1,
        ),
        (
            "port 8444",
            named_peer(&peers, 2, "padded.example", 8444),
            0,
        ),
    ];
    for (what, p, want) in &cases {
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        let mut sent = 0;
        for _ in 0..3 {
            heartbeat(&hub, &out_tx, &mut follow, p).await;
            sent += mempool_requests(&drain(&mut rx));
        }
        assert_eq!(sent, *want, "{what}");
    }
}

/// The eligibility check of a proxied `--connect` name does not wait for the
/// process-wide name table: while another thread holds it, the heartbeat
/// sends nothing and returns, and the next heartbeat sends the request.
#[test]
fn busy_name_table_defers_the_mempool_request() {
    let (_dir, hub) = sync_hub("mempool-sync-busy-names", true);
    let hub = Arc::new(hub);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    peers.set_connect_hosts(vec!["busy.example:18444".into()], 18444);
    let p = named_peer(&peers, 1, "busy.example", 18444);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();

    let held = rbitcoin_net::netaddr::hold_name_table();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker = {
        let hub = Arc::clone(&hub);
        let p = Arc::clone(&p);
        let out_tx = out_tx.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut follow = PeerFollowState::new();
            rt.block_on(heartbeat(&hub, &out_tx, &mut follow, &p));
            done_tx.send(follow).unwrap();
        })
    };
    // A deadline for a heartbeat that waits on the name table, not a pause:
    // a heartbeat that does not wait returns at once.
    let returned = done_rx.recv_timeout(Duration::from_secs(30));
    drop(held);
    worker.join().unwrap();
    let mut follow = returned.expect("the heartbeat returns while the name table is held");
    assert_eq!(mempool_requests(&drain(&mut rx)), 0);
    assert!(!p.mempool_sync.sent());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut sent = 0;
    for _ in 0..3 {
        rt.block_on(heartbeat(&hub, &out_tx, &mut follow, &p));
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1);
}

/// The eligibility check never waits on the peer table's locks: while the
/// `--connect` list is held, the heartbeat sends nothing and asks again on
/// the next one.
#[tokio::test]
async fn busy_connect_list_defers_the_mempool_request() {
    let (_dir, hub) = sync_hub("mempool-sync-busy-connect", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    // Another thread holds the `--connect` list until the heartbeat is done.
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = {
        let peers = Arc::clone(&peers);
        std::thread::spawn(move || {
            let _held = peers.connect_addrs.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
    };
    held_rx.recv().unwrap();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 0);
    assert!(!p.mempool_sync.sent());
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1);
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
    let p = connect_peer(&peers, 1);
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
    let p = connect_peer(&peers, 1);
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
    let asked_peer = connect_peer(&peers, 1);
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
    let p = connect_peer(&peers, 1);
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
    let p = connect_txid_peer(&peers, 1);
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
    let p = connect_txid_peer(&peers, 1);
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
    let asked_peer = connect_txid_peer(&peers, 1);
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
    let p = connect_txid_peer(&peers, 1);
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
    let p = connect_txid_peer(&peers, 1);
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

    let old = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &old).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1, "first session");
    peers.unregister(old.id);

    let new = connect_peer(&peers, 1);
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

    let old = connect_peer(&peers, 1);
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

    let new = connect_peer(&peers, 1);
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

/// One input spending `prev`, one `OP_TRUE` output.
fn pool_tx(prev: bitcoin::OutPoint) -> bitcoin::Transaction {
    bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: prev,
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(1_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

/// A regtest hub with `n` mature coinbases paying `OP_TRUE`.
fn coin_hub(
    label: &str,
    n: u32,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    Vec<bitcoin::OutPoint>,
) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let (_tip, _t, cbs) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        n + params.coinbase_maturity(),
        n,
    );
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let coins = cbs
        .into_iter()
        .map(|txid| bitcoin::OutPoint { txid, vout: 0 })
        .collect();
    (dir, hub, coins)
}

/// Write `txs` as the saved pool of `hub`, each with its accept second,
/// then open and attach it as a restart does.
fn load_pool(
    dir: &rbitcoin_query::testutil::TempDir,
    hub: &ChainHub,
    txs: &[(&bitcoin::Transaction, u64)],
    now: u64,
) {
    {
        let mut pool = rbitcoin_mempool::Mempool::open_or_create(dir.join("mp")).unwrap();
        for (tx, at) in txs {
            let vins: Vec<rbitcoin_mempool::VinAux> = tx
                .input
                .iter()
                .map(|i| rbitcoin_mempool::VinAux {
                    prev_txid: i.previous_output.txid,
                    vout: i.previous_output.vout,
                    script_hash: None,
                    create_fk: None,
                })
                .collect();
            pool.append_live_tx(
                tx,
                &tx.compute_txid(),
                &tx.compute_wtxid(),
                1_000,
                tx.weight().to_wu(),
                0,
                *at,
                &vins,
            )
            .unwrap();
        }
        pool.flush().unwrap();
    }
    let mp = MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.mock_now.store(now, std::sync::atomic::Ordering::Relaxed);
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let mp = hub.mempool().unwrap();
    for (tx, _) in txs {
        assert!(
            mp.contains(&tx.compute_txid()),
            "loaded from disk; removed {:?}",
            mp.removed_rows()
                .rows
                .iter()
                .map(|r| r.reason.as_str())
                .collect::<Vec<_>>()
        );
    }
    hub.set_peer_mempool_sync(true);
}

fn wtx(tx: &bitcoin::Transaction) -> [u8; 32] {
    tx.compute_wtxid().to_byte_array()
}

/// The wall clock: a pool opens against it, before a test mocks the hub's
/// clock, and drops what is already past expiry.
fn wall_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn set_now(mp: &MempoolHub, now: u64) {
    mp.mock_now.store(now, std::sync::atomic::Ordering::Relaxed);
}

/// Core removes a tx without telling its peers (expiry, size limit, a
/// dropped parent, a failed reload of its own saved pool), also while this
/// node is down and its saved pool waits on disk. The reply to `mempool`
/// lists the peer's pool; a pooled tx older than the request that the reply
/// left out is asked for. Core also answers `notfound` for a tx it took
/// after its last `inv` round to us, so one `notfound` only strikes; the
/// second ask, after the recheck gap, removes the tx with its descendants.
/// A listed tx is not asked, a tx the peer delivers stays, a tx taken after
/// the request is not compared, and the loaded pool counts as checked once
/// the comparison settles.
#[tokio::test]
async fn loaded_tx_the_peer_no_longer_has_leaves_after_two_notfounds() {
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    let now0 = wall_secs();
    let old = now0 - 10_000;
    let mut now = now0;
    let (dir, hub, coins) = coin_hub("mempool-liveness", 4);
    let gone = pool_tx(coins[0]);
    let child = pool_tx(bitcoin::OutPoint {
        txid: gone.compute_txid(),
        vout: 0,
    });
    let listed = pool_tx(coins[1]);
    let racing = pool_tx(coins[2]);
    let later = pool_tx(coins[3]);
    load_pool(
        &dir,
        &hub,
        &[
            (&gone, old),
            (&child, old),
            (&listed, old),
            (&racing, old),
            (&later, now + 5),
        ],
        now,
    );
    let mp = Arc::clone(hub.mempool().unwrap());
    assert!(
        hub.mempool_peer_check_pending(),
        "a loaded pool starts unchecked"
    );
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();

    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let msgs = drain(&mut rx);
    assert_eq!(mempool_requests(&msgs), 1);
    assert!(asked(&msgs).is_empty(), "nothing asked before the reply");
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[wtx(&listed)]))
        .await
        .unwrap();

    now += LIVENESS_REPLY_WAIT_SECS - 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(asked(&drain(&mut rx)).is_empty(), "the reply wait holds");

    now += 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let mut first = asked(&drain(&mut rx));
    first.sort_unstable();
    let mut want = vec![wtx(&gone), wtx(&child), wtx(&racing)];
    want.sort_unstable();
    assert_eq!(first, want, "pooled before the request and not listed");

    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&want));
    for tx in [&gone, &child, &listed, &racing, &later] {
        assert!(mp.contains(&tx.compute_txid()), "one notfound only strikes");
    }

    now += LIVENESS_RECHECK_SECS - 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(
        asked(&drain(&mut rx)).is_empty(),
        "no second ask before the gap"
    );
    assert!(hub.mempool_peer_check_pending(), "strikes still open");

    now += 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let mut second = asked(&drain(&mut rx));
    second.sort_unstable();
    assert_eq!(second, want, "struck txs asked again");

    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&p), &racing)
        .await
        .unwrap();
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&gone)]));
    assert!(
        !mp.contains(&gone.compute_txid()),
        "second notfound removes"
    );
    assert!(
        !mp.contains(&child.compute_txid()),
        "its descendant goes with it"
    );
    for tx in [&listed, &racing, &later] {
        assert!(
            mp.contains(&tx.compute_txid()),
            "listed, delivered or newer than the request"
        );
    }
    let reasons: Vec<_> = mp
        .removed_rows()
        .rows
        .iter()
        .map(|r| (r.txid, r.reason.as_str()))
        .collect();
    assert!(reasons.contains(&(gone.compute_txid(), "peerdropped")));
    assert!(reasons.contains(&(child.compute_txid(), "peerdropped")));

    // The child's late notfound answers its open ask.
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&child)]));
    now += 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(
        !hub.mempool_peer_check_pending(),
        "the comparison and its strikes settled"
    );
}

/// With a second peer that relays transactions, a `notfound` from one says
/// nothing about the pool, so nothing is asked.
#[tokio::test]
async fn no_liveness_asks_with_a_second_tx_source() {
    let now0 = wall_secs();
    let old = now0 - 10_000;
    let mut now = now0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-two", 1);
    let tx = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&tx, old)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let other = peer(&peers, 2, PeerConnType::OutboundFullRelay, true);
    other.mark_handshake_complete();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    now += 10 * rbitcoin_net::mempool_sync::LIVENESS_REPLY_WAIT_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(asked(&drain(&mut rx)).is_empty());
    assert!(hub.mempool_peer_check_pending());
    // An unchecked pool holds readiness only for a bounded time, counted
    // from the open on the wall clock (a minute either side of the bound
    // covers the seconds the open itself takes).
    set_now(&mp, now0 + rbitcoin_net::tx_relay::PEER_CHECK_MAX_SECS - 60);
    assert!(hub.mempool_peer_check_pending());
    set_now(&mp, now0 + rbitcoin_net::tx_relay::PEER_CHECK_MAX_SECS + 60);
    assert!(!hub.mempool_peer_check_pending());
    hub.set_peer_mempool_sync(false);
    set_now(&mp, now0);
    assert!(!hub.mempool_peer_check_pending(), "only with the flag");
}

/// Ask one pooled tx of a trusted sole peer twice: a reply that lists the
/// rest of the pool, the reply wait, a first `notfound` that strikes, the
/// recheck gap, and the second ask. Returns with the second ask open.
async fn ask_twice(
    hub: &ChainHub,
    mp: &MempoolHub,
    now: &mut u64,
    p: &LivePeer,
    tx: &bitcoin::Transaction,
    listed: &[[u8; 32]],
) {
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(hub, &out_tx, &mut follow, p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    on_inv(hub, &out_tx, &mut follow, Some(p), &inv(listed))
        .await
        .unwrap();
    drain(&mut rx);
    *now += LIVENESS_REPLY_WAIT_SECS;
    set_now(mp, *now);
    heartbeat(hub, &out_tx, &mut follow, p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(tx)], "first ask");
    rbitcoin_net::peer::on_notfound(hub, Some(p), &inv(&[wtx(tx)]));
    assert_eq!(
        p.mempool_sync.liveness().strikes(),
        1,
        "first notfound strikes"
    );
    *now += LIVENESS_RECHECK_SECS;
    set_now(mp, *now);
    heartbeat(hub, &out_tx, &mut follow, p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(tx)], "second ask");
    assert_eq!(p.mempool_sync.liveness().outstanding(), 1);
}

/// Only a `--connect` or `--trust-peer` peer that is the node's only tx
/// source is trusted to say a tx is gone, because a `notfound` from any
/// other peer could evict honest transactions. The conditions hold at the
/// ask and again at the `notfound`:
///
/// - an outbound full-relay peer the operator did not name, even as the
///   only tx source, gets no `mempool` request and no ask, and its
///   `notfound` answers, 120 s apart, remove nothing;
/// - a second tx source that connects after the second ask went out makes
///   the trusted peer's second `notfound` remove nothing and drops its asks
///   and strikes;
/// - so does the flag turning off after the second ask went out.
///
/// One chain serves all three cases: building it is the slow part, and the
/// cases share nothing but the pool.
#[tokio::test]
async fn notfound_removes_only_from_a_trusted_sole_source() {
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    let now0 = wall_secs();
    let old = now0 - 10_000;
    let mut now = now0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-trust", 3);
    let untrusted_tx = pool_tx(coins[0]);
    let second_tx = pool_tx(coins[1]);
    let flag_tx = pool_tx(coins[2]);
    load_pool(
        &dir,
        &hub,
        &[(&untrusted_tx, old), (&second_tx, old), (&flag_tx, old)],
        now,
    );
    let mp = Arc::clone(hub.mempool().unwrap());

    // An untrusted sole peer.
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = peer(&peers, 1, PeerConnType::OutboundFullRelay, true);
    p.mark_handshake_complete();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    now += LIVENESS_REPLY_WAIT_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&untrusted_tx)]));
    now += LIVENESS_RECHECK_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&untrusted_tx)]));
    let msgs = drain(&mut rx);
    assert_eq!(mempool_requests(&msgs), 0, "untrusted: no mempool request");
    assert!(asked(&msgs).is_empty(), "untrusted: no liveness ask");
    assert!(
        mp.contains(&untrusted_tx.compute_txid()),
        "untrusted: nothing removed"
    );
    drop(p);
    drop(peers);

    // A second tx source between the second ask and its notfound.
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    ask_twice(
        &hub,
        &mp,
        &mut now,
        &p,
        &second_tx,
        &[wtx(&untrusted_tx), wtx(&flag_tx)],
    )
    .await;
    let other = peer(&peers, 2, PeerConnType::OutboundFullRelay, true);
    other.mark_handshake_complete();
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&second_tx)]));
    assert!(
        mp.contains(&second_tx.compute_txid()),
        "second source: nothing removed"
    );
    {
        let l = p.mempool_sync.liveness();
        assert_eq!(l.outstanding(), 0, "second source: asks dropped");
        assert_eq!(l.strikes(), 0, "second source: strikes dropped");
    }
    drop(other);
    drop(p);
    drop(peers);

    // The flag off between the second ask and its notfound.
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    ask_twice(
        &hub,
        &mp,
        &mut now,
        &p,
        &flag_tx,
        &[wtx(&untrusted_tx), wtx(&second_tx)],
    )
    .await;
    hub.set_peer_mempool_sync(false);
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&flag_tx)]));
    assert!(
        mp.contains(&flag_tx.compute_txid()),
        "flag off: nothing removed"
    );
    assert_eq!(
        p.mempool_sync.liveness().strikes(),
        0,
        "flag off: strikes dropped"
    );

    assert!(mp.removed_rows().rows.is_empty(), "no removal at all");
}
