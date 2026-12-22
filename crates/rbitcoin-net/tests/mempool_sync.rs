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

fn sync_hub(label: &str, flag: bool) -> (rbitcoin_query::testutil::TempDir, Arc<ChainHub>) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let mp = MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    hub.set_peer_mempool_sync(flag);
    (dir, hub.into_arc())
}

fn peer(peers: &Arc<PeerHub>, port: u16, conn: PeerConnType, relay: bool) -> Arc<LivePeer> {
    let p = txid_peer(peers, port, conn, relay);
    p.set_wtxid_relay();
    p
}

/// A peer that did not negotiate BIP339 and announces by txid.
fn txid_peer(peers: &Arc<PeerHub>, port: u16, conn: PeerConnType, relay: bool) -> Arc<LivePeer> {
    txid_peer_at(peers, SocketAddr::from(([127, 0, 0, 1], port)), conn, relay)
}

fn txid_peer_at(
    peers: &Arc<PeerHub>,
    addr: SocketAddr,
    conn: PeerConnType,
    relay: bool,
) -> Arc<LivePeer> {
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: u64::from(addr.port()),
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay,
    };
    peers.register(addr, addr, &ver, conn == PeerConnType::Inbound, conn)
}

/// A second session of the `--connect` address on `port`, as the redial
/// opens it while the first is still registered.
fn redialled_peer(peers: &Arc<PeerHub>, port: u16) -> Arc<LivePeer> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: u64::from(port) + 1000,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let p = peers.register(addr, addr, &ver, false, PeerConnType::Manual);
    p.set_wtxid_relay();
    p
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

/// Take everything queued, as the session's writer does, and count the
/// `mempool` requests in it.
fn taken_requests(rx: &mut PeerOutRx, p: &LivePeer) -> usize {
    let n = mempool_requests(&drain(rx));
    for _ in 0..n {
        p.mempool_sync.note_request_taken();
    }
    n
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

/// The eligibility check of a `--connect` name, proxied or resolved by the
/// node, does not wait for the process-wide name table: while another thread holds it, the heartbeat
/// sends nothing and returns, and the next heartbeat sends the request.
#[test]
fn busy_name_table_defers_the_mempool_request() {
    for proxied in [true, false] {
        busy_name_table_defers(proxied);
    }
}

fn busy_name_table_defers(proxied: bool) {
    let (_dir, hub) = sync_hub("mempool-sync-busy-names", true);
    let hub = hub;
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    peers.set_connect_hosts(vec!["busy.example:18444".into()], 18444);
    let p = if proxied {
        named_peer(&peers, 1, "busy.example", 18444)
    } else {
        let resolved = SocketAddr::from(([127, 0, 0, 1], 1));
        peers.redial_remembered_with(|_| Ok(DialTarget::Socket(resolved)));
        peer(&peers, 1, PeerConnType::Manual, true)
    };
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

/// A tx relay pause discards the reply backlog of a peer we sent `mempool`,
/// and the peer's announcements during the pause are not classified. When
/// relay is back the session asks once more, so the peer's whole mempool is
/// announced again.
#[tokio::test]
async fn relay_pause_asks_for_the_mempool_again() {
    let (_dir, hub) = sync_hub("mempool-sync-pause", true);
    let mp = hub.mempool().unwrap();
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    let hashes = reply(MAX_PARENT_ANN_PER_PEER as u32 + 9);
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&hashes))
        .await
        .unwrap();
    assert_eq!(p.mempool_sync.backlog().len(), 9);
    let _ = drain(&mut rx);

    mp.set_relay_enabled(false);
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 0, "no request while tx relay is off");
    assert!(p.mempool_sync.backlog().is_empty());

    mp.set_relay_enabled(true);
    let mut sent = 0;
    for _ in 0..3 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
    }
    assert_eq!(sent, 1, "one more request after the pause");
    assert!(p.mempool_sync.sent());
    assert!(!p.disconnect_requested());
}

/// Without a pause the session never asks again.
#[tokio::test]
async fn relay_without_a_pause_asks_once() {
    let (_dir, hub) = sync_hub("mempool-sync-no-pause", true);
    let peers = PeerHub::new();
    peers.set_mock_now(T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    let hashes = reply(MAX_PARENT_ANN_PER_PEER as u32 + 9);
    let mut sent = 0;
    for i in 0..5 {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        sent += mempool_requests(&drain(&mut rx));
        if i == 0 {
            on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&hashes))
                .await
                .unwrap();
        }
    }
    assert_eq!(sent, 1);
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

fn set_now(mp: &MempoolHub, now: u64) {
    mp.mock_now.store(now, std::sync::atomic::Ordering::Relaxed);
}

/// The peer of `p` closes the connection now, on the pool clock.
fn closed(hub: &Arc<ChainHub>, p: &LivePeer) {
    use rbitcoin_net::mempool_sync::{note_closed_by_peer, peer_close_at};
    let close = peer_close_at(hub, Some(p)).expect("the peer closed, not us");
    note_closed_by_peer(hub, p, &close);
}

/// The session drains its queued frames after it saw the close, and the
/// writer can take the waiting request meanwhile. The peer closed without
/// it, so the close refuses nothing.
#[tokio::test]
async fn request_taken_after_the_close_is_no_refusal() {
    use rbitcoin_net::mempool_sync::{note_closed_by_peer, peer_close_at};
    let (_dir, hub) = sync_hub("mempool-sync-refusal-taken-late", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let close = peer_close_at(&hub, Some(&p)).expect("the peer closed, not us");
    assert_eq!(taken_requests(&mut rx, &p), 1, "taken during the drain");
    note_closed_by_peer(&hub, &p, &close);
    assert_eq!(hub.mempool_refusals().snapshot(T0), Vec::new());
}

/// The reader can see the close before the write of a taken request fails.
/// The peer never got that request, so the close refuses nothing.
#[tokio::test]
async fn request_whose_write_fails_after_the_close_is_no_refusal() {
    use rbitcoin_net::mempool_sync::{note_closed_by_peer, peer_close_at};
    let (_dir, hub) = sync_hub("mempool-sync-refusal-fails-late", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, _rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let before = p.mempool_sync.note_request_taken();
    let close = peer_close_at(&hub, Some(&p)).expect("the peer closed, not us");
    p.mempool_sync.request_write_failed(before);
    note_closed_by_peer(&hub, &p, &close);
    assert_eq!(hub.mempool_refusals().snapshot(T0), Vec::new());
}

/// `--connect` names take their name table slots when they are configured,
/// so names added later cannot leave one keyed by its resolved IP.
#[test]
fn connect_hosts_are_in_the_name_table_from_the_start() {
    let peers = PeerHub::new();
    peers.set_connect_hosts(
        vec!["Early-Slot.example".into(), "early-slot2.example:7".into()],
        18444,
    );
    for (host, port) in [("early-slot.example", 18444), ("early-slot2.example", 7)] {
        assert!(
            rbitcoin_net::NetAddr::known_name(host, port).is_some(),
            "{host} has no slot"
        );
    }
}

/// Core closes the connection on `mempool` when it neither advertises
/// `NODE_BLOOM` nor grants the `mempool` permission
/// (`src/net_processing.cpp:4704-4715`, v30.2), and the `--connect` redial
/// reconnects within seconds under a new session id. The address is asked
/// again only once its wait has passed; the wait doubles with each refusal
/// up to [`MEMPOOL_REFUSAL_MAX_WAIT_SECS`].
///
/// [`MEMPOOL_REFUSAL_MAX_WAIT_SECS`]: rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_MAX_WAIT_SECS
#[tokio::test]
async fn refusing_peer_is_asked_again_only_after_the_backoff() {
    use rbitcoin_net::mempool_sync::{
        MEMPOOL_REFUSAL_FIRST_WAIT_SECS, MEMPOOL_REFUSAL_MAX_WAIT_SECS,
    };
    let (_dir, hub) = sync_hub("mempool-sync-refusal-backoff", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    add_connect_addr(&peers, 1);
    // A redial every 2 s, each a new session. The window reaches past the
    // cap, so capped and uncapped waits differ.
    let window = 4 * MEMPOOL_REFUSAL_MAX_WAIT_SECS;
    let mut asked_at = Vec::new();
    let mut last_id = None;
    let mut t = 0;
    while t <= window {
        set_now(&mp, T0 + t);
        let p = peer(&peers, 1, PeerConnType::Manual, true);
        assert_ne!(Some(p.id), last_id, "a new session id per reconnect");
        last_id = Some(p.id);
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        match taken_requests(&mut rx, &p) {
            0 => {}
            1 => asked_at.push(t),
            n => panic!("{n} requests on one session"),
        }
        closed(&hub, &p);
        peers.unregister(p.id);
        t += 2;
    }
    let mut want = vec![0];
    let mut wait = MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    while want[want.len() - 1] + wait <= window {
        want.push(want[want.len() - 1] + wait);
        wait = (wait * 2).min(MEMPOOL_REFUSAL_MAX_WAIT_SECS);
    }
    assert_eq!(asked_at, want, "requests follow the backoff");
    assert_eq!(
        hub.mempool_refusals().snapshot(T0 + window).len(),
        1,
        "one entry for the address"
    );
}

/// The refusal names the address and what the peer must grant, and says
/// when it is asked again.
#[tokio::test]
async fn refusal_warns_with_the_address_and_the_retry() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    let (_dir, hub) = sync_hub("mempool-sync-refusal-warn", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(taken_requests(&mut rx, &p), 1);
    rbitcoin_log::capture_logs(true);
    closed(&hub, &p);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let want = format!(
        "p2p: peer 127.0.0.1:1 closed the connection on mempool; it needs whitelist=mempool@<our address> (Core) or NODE_BLOOM; asking again in {MEMPOOL_REFUSAL_FIRST_WAIT_SECS} s"
    );
    let warns: Vec<&String> = logs
        .iter()
        .filter(|(l, _)| *l == rbitcoin_log::Level::Warn)
        .map(|(_, m)| m)
        .collect();
    assert_eq!(warns, vec![&want], "{logs:?}");
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)]
    );
}

/// After its wait a refusing address is asked again on the live session. A
/// peer that now answers (it announces a tx) leaves the refusals, and a later
/// close of that session is no refusal.
#[tokio::test]
async fn peer_that_answers_after_the_backoff_leaves_the_refusals() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    let (_dir, hub) = sync_hub("mempool-sync-refusal-recovers", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    let mut now = T0;
    set_now(&mp, now);
    let refused = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &refused).await;
    assert_eq!(taken_requests(&mut rx, &refused), 1);
    closed(&hub, &refused);
    peers.unregister(refused.id);

    now += MEMPOOL_REFUSAL_FIRST_WAIT_SECS - 1;
    set_now(&mp, now);
    let p = peer(&peers, 1, PeerConnType::Manual, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(taken_requests(&mut rx, &p), 0, "inside the wait");

    now += 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(
        taken_requests(&mut rx, &p),
        1,
        "asked on the live session once the wait passed"
    );
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[[7u8; 32]]))
        .await
        .unwrap();
    drain(&mut rx);
    assert!(
        hub.mempool_refusals().snapshot(now).is_empty(),
        "the answer clears the refusal"
    );
    closed(&hub, &p);
    assert!(
        hub.mempool_refusals().snapshot(now).is_empty(),
        "a close after an answer is no refusal"
    );
}

/// A peer with the permission and an empty pool answers `mempool` with
/// nothing. A close more than [`MEMPOOL_REFUSAL_CLOSE_SECS`] after the
/// request is no refusal: the next session asks. A close at that bound is
/// one.
///
/// [`MEMPOOL_REFUSAL_CLOSE_SECS`]: rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_CLOSE_SECS
#[tokio::test]
async fn close_after_the_refusal_window_is_no_refusal() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_CLOSE_SECS;
    for (after, refused) in [
        (MEMPOOL_REFUSAL_CLOSE_SECS, true),
        (MEMPOOL_REFUSAL_CLOSE_SECS + 1, false),
    ] {
        let (_dir, hub) = sync_hub("mempool-sync-late-close", true);
        let mp = Arc::clone(hub.mempool().unwrap());
        let peers = PeerHub::new();
        peers.attach_mempool(&mp);
        peers.set_mock_now(T0);
        set_now(&mp, T0);
        let p = connect_peer(&peers, 1);
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(taken_requests(&mut rx, &p), 1);
        set_now(&mp, T0 + after);
        closed(&hub, &p);
        peers.unregister(p.id);
        assert_eq!(
            hub.mempool_refusals().snapshot(T0 + after).is_empty(),
            !refused,
            "close {after} s after the request"
        );
        let again = peer(&peers, 1, PeerConnType::Manual, true);
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        heartbeat(&hub, &out_tx, &mut follow, &again).await;
        assert_eq!(
            taken_requests(&mut rx, &again),
            usize::from(!refused),
            "next session after a close {after} s after the request"
        );
    }
}

/// A `--connect` session dialled by name through `--proxy` carries the
/// placeholder socket `0.0.0.0:<port>` (`DialTarget::version_socket`), as
/// every other proxied name on that port does.
fn proxied_peer(peers: &Arc<PeerHub>, nonce: u64, host: &str, port: u16) -> Arc<LivePeer> {
    let target = DialTarget::Domain {
        host: host.into(),
        port,
    };
    let addr = target.version_socket();
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::address::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let net = rbitcoin_net::NetAddr::name(host, port).unwrap();
    let p = peers.register_net(addr, net, addr, &ver, false, PeerConnType::Manual);
    p.set_wtxid_relay();
    p
}

/// Two proxied `--connect` names on one port share the placeholder socket.
/// A refusal by one holds off only that name, an answer from the other
/// leaves the refusal in place, and the WARN names the peer as dialled.
#[tokio::test]
async fn proxied_connect_names_on_one_port_back_off_apart() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    let (_dir, hub) = sync_hub("mempool-sync-refusal-names", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    peers.set_connect_hosts(
        vec!["refuses.example".into(), "answers.example".into()],
        18444,
    );
    let refuses = proxied_peer(&peers, 1, "refuses.example", 18444);
    let answers = proxied_peer(&peers, 2, "answers.example", 18444);
    assert_eq!(refuses.addr, answers.addr, "one placeholder socket");

    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &refuses).await;
    assert_eq!(taken_requests(&mut rx, &refuses), 1);
    rbitcoin_log::capture_logs(true);
    closed(&hub, &refuses);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    peers.unregister(refuses.id);
    let want = format!(
        "p2p: peer refuses.example:18444 closed the connection on mempool; it needs whitelist=mempool@<our address> (Core) or NODE_BLOOM; asking again in {MEMPOOL_REFUSAL_FIRST_WAIT_SECS} s"
    );
    let warns: Vec<&String> = logs
        .iter()
        .filter(|(l, _)| *l == rbitcoin_log::Level::Warn)
        .map(|(_, m)| m)
        .collect();
    assert_eq!(warns, vec![&want], "{logs:?}");

    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &answers).await;
    assert_eq!(
        taken_requests(&mut rx, &answers),
        1,
        "the other name is asked"
    );
    on_inv(
        &hub,
        &out_tx,
        &mut follow,
        Some(&answers),
        &inv(&[[7u8; 32]]),
    )
    .await
    .unwrap();
    drain(&mut rx);
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(refuses.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)],
        "the other name's answer leaves the refusal"
    );

    let again = proxied_peer(&peers, 3, "refuses.example", 18444);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &again).await;
    assert_eq!(
        taken_requests(&mut rx, &again),
        0,
        "the refusing name is held off on its redial"
    );
}

/// A `--connect` DNS name the node resolves itself carries the resolved IP
/// as its socket, and the next dial can resolve to another one. The refusal
/// follows the name.
#[tokio::test]
async fn resolved_connect_name_keeps_its_backoff_across_ips() {
    let (_dir, hub) = sync_hub("mempool-sync-refusal-resolved", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    peers.set_connect_hosts(vec!["peer.example".into()], 18444);
    let first = named_peer(&peers, 1, "peer.example", 18444);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &first).await;
    assert_eq!(taken_requests(&mut rx, &first), 1);
    closed(&hub, &first);
    peers.unregister(first.id);

    let second = named_peer(&peers, 2, "peer.example", 18444);
    assert_ne!(first.addr, second.addr, "another resolved address");
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &second).await;
    assert_eq!(
        taken_requests(&mut rx, &second),
        0,
        "held off at the new address"
    );
}

/// Without `--proxy` the node resolves a `--connect` name itself and the
/// session carries only the socket. The refusal still follows the name when
/// the next lookup gives another address, and the WARN names it.
#[tokio::test]
async fn directly_resolved_connect_name_keeps_its_backoff_across_ips() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    let (_dir, hub) = sync_hub("mempool-sync-refusal-direct-name", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    peers.set_connect_hosts(vec!["direct.example".into()], 18444);
    let redialled = |host: u8| {
        let resolved = SocketAddr::from(([127, 0, 0, host], 18444));
        peers.redial_remembered_with(|_| Ok(DialTarget::Socket(resolved)));
        let p = txid_peer_at(&peers, resolved, PeerConnType::Manual, true);
        p.set_wtxid_relay();
        p
    };

    let first = redialled(1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &first).await;
    assert_eq!(taken_requests(&mut rx, &first), 1);
    closed(&hub, &first);
    peers.unregister(first.id);
    let name = rbitcoin_net::NetAddr::name("direct.example", 18444).unwrap();
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(name, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)],
        "the refusal is kept for the name"
    );

    let second = redialled(2);
    assert_ne!(first.net, second.net, "another resolved address");
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &second).await;
    assert_eq!(
        taken_requests(&mut rx, &second),
        0,
        "held off at the new address"
    );
    set_now(&mp, T0 + MEMPOOL_REFUSAL_FIRST_WAIT_SECS);
    heartbeat(&hub, &out_tx, &mut follow, &second).await;
    assert_eq!(taken_requests(&mut rx, &second), 1, "asked after the wait");
}

/// While the request waits on the writer channel the peer has not seen it:
/// a tx `inv` then answers nothing, so a close after the writer took the
/// request is a refusal, and a close before that is none.
#[tokio::test]
async fn request_waiting_for_the_writer_is_not_yet_asked() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    for taken in [true, false] {
        let (_dir, hub) = sync_hub("mempool-sync-refusal-waiting", true);
        let mp = Arc::clone(hub.mempool().unwrap());
        let peers = PeerHub::new();
        peers.attach_mempool(&mp);
        peers.set_mock_now(T0);
        set_now(&mp, T0);
        let p = connect_peer(&peers, 1);
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert!(p.mempool_sync.sent(), "the request is queued");
        on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[[7u8; 32]]))
            .await
            .unwrap();
        if taken {
            assert_eq!(taken_requests(&mut rx, &p), 1);
        }
        closed(&hub, &p);
        let want = if taken {
            vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)]
        } else {
            Vec::new()
        };
        assert_eq!(hub.mempool_refusals().snapshot(T0), want, "taken: {taken}");
    }
}

/// A `mempool` request whose write fails never reached the peer, so the
/// close that ends the session is no refusal of it.
#[tokio::test]
async fn request_whose_write_failed_is_no_refusal() {
    use rbitcoin_net::peer::write_queued_peer_out;
    let (_dir, hub) = sync_hub("mempool-sync-refusal-write-failed", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (_reader, writer, far_reader, far_writer, far_tcp) = v2_pair().await;
    let mut writer = writer.into();
    let _ = far_tcp.shutdown(std::net::Shutdown::Both);
    drop((far_reader, far_writer, far_tcp));
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            out_tx.send(NetworkMessage::Ping(1)).unwrap();
            let ping = rx.try_recv().unwrap();
            if write_queued_peer_out(&mut writer, Some(&p), ping)
                .await
                .is_err()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("writes to the closed connection fail");

    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let mut requests = 0;
    while let Ok(queued) = rx.try_recv() {
        let request = matches!(
            queued.out(),
            rbitcoin_net::peers::PeerOut::Msg(NetworkMessage::MemPool)
        );
        let res = write_queued_peer_out(&mut writer, Some(&p), queued).await;
        if request {
            requests += 1;
            assert!(res.is_err(), "the write of the request fails");
        }
    }
    assert_eq!(requests, 1);
    closed(&hub, &p);
    assert!(
        hub.mempool_refusals().snapshot(T0).is_empty(),
        "a request that was never written is no refusal"
    );
}

/// Both ends of one v2 connection on loopback: the session's halves, then
/// the far side's halves and its socket.
async fn v2_pair() -> (
    rbitcoin_net::v2::V2Reader,
    rbitcoin_net::v2::V2Writer,
    rbitcoin_net::v2::V2Reader,
    rbitcoin_net::v2::V2Writer,
    std::net::TcpStream,
) {
    use rbitcoin_net::v2::open_v2;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let far = tokio::spawn(async move {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        open_v2(
            stream,
            bitcoin::p2p::Magic::REGTEST,
            false,
            rbitcoin_net::CountersHandle::detached(),
        )
        .await
        .unwrap()
    });
    let (stream, _) = listener.accept().await.unwrap();
    let (reader, writer, _counters, _tcp) = open_v2(
        stream,
        bitcoin::p2p::Magic::REGTEST,
        true,
        rbitcoin_net::CountersHandle::detached(),
    )
    .await
    .unwrap();
    let (far_reader, far_writer, _counters, far_tcp) = far.await.unwrap();
    (reader, writer, far_reader, far_writer, far_tcp)
}

/// The peer closes the connection on `mempool` while the session's read
/// side stays open, so the session sees the close only when a write to the
/// peer fails and its writer task exits. Through the real session loop that
/// close is a refusal like a read error is. The session reads from one
/// loopback connection and writes to another; the test closes the second
/// and makes the session write by sending pings on the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_close_seen_by_the_writer_is_a_refusal() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    use rbitcoin_net::peer::{peer_session_with, FollowSessionMeta};
    let (_dir, hub) = sync_hub("mempool-sync-refusal-writer", true);
    let hub = hub;
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);

    let (read_half, _unused_writer, _far_reader, mut pinger, _far_read_tcp) = v2_pair().await;
    let (_unused_reader, write_half, mut far_reader, far_writer, far_write_tcp) = v2_pair().await;
    let session = tokio::spawn(peer_session_with(
        read_half.into(),
        write_half.into(),
        bitcoin::p2p::Magic::REGTEST,
        Arc::clone(&hub),
        hub.subscribe_tips(),
        FollowSessionMeta {
            peer: Some(p.addr),
            live: None,
            session: Some(Arc::clone(&p)),
            tip_at_handshake: hub.tip_hash(),
        },
    ));

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let frame =
                rbitcoin_net::v2::read_v2_frame(&mut far_reader, bitcoin::p2p::Magic::REGTEST)
                    .await
                    .expect("frame");
            let msg = rbitcoin_net::msg_decode::decode_framed_offload(frame)
                .await
                .unwrap()
                .into_payload();
            if matches!(msg, NetworkMessage::MemPool) {
                break;
            }
        }
    })
    .await
    .expect("the session sends mempool");
    let _ = far_write_tcp.shutdown(std::net::Shutdown::Both);
    drop((far_reader, far_writer, far_write_tcp));

    // Each ping makes the session write a pong to the closed connection.
    let mut nonce = 0u64;
    let ended = tokio::time::timeout(Duration::from_secs(30), async {
        while !session.is_finished() {
            nonce += 1;
            let _ = rbitcoin_net::v2::write_v2_msg(&mut pinger, NetworkMessage::Ping(nonce)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        session.await.unwrap()
    })
    .await
    .expect("the session ends on the failed write");
    assert!(ended.is_ok(), "{ended:?}");
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)],
        "the close is recorded as a refusal"
    );
}

/// A `mempool` request the writer never took (it had exited on a write
/// error) is no request: the close that ends the session is no refusal of
/// it, and the next session asks.
#[tokio::test]
async fn request_the_writer_never_took_is_no_refusal() {
    let (_dir, hub) = sync_hub("mempool-sync-refusal-no-writer", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (out_tx, rx) = rbitcoin_net::send_queue::peer_out_channel();
    drop(rx);
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    closed(&hub, &p);
    peers.unregister(p.id);
    assert!(
        hub.mempool_refusals().snapshot(T0).is_empty(),
        "a request the writer never took is no refusal"
    );

    let again = peer(&peers, 1, PeerConnType::Manual, true);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &again).await;
    assert_eq!(taken_requests(&mut rx, &again), 1, "the next session asks");
}

/// A session on one loopback v2 connection, asked `mempool` by its
/// `--connect` peer. While every control decode permit is held, the peer
/// sends `inv` with `items` (more than the inline decode takes, so it waits
/// for a permit) and closes the connection at pool second `close_at`. The
/// session sees the close before that `inv` decodes, and its drain of the
/// queued frames waits on the permit; the pool clock moves to `cleanup_at`
/// before the permits are released. Returns once the session has ended.
async fn close_with_a_decoding_inv(
    label: &str,
    items: Vec<Inventory>,
    close_at: u64,
    cleanup_at: u64,
) -> (
    rbitcoin_query::testutil::TempDir,
    Arc<ChainHub>,
    Arc<LivePeer>,
) {
    let closing = close_holding_a_decoding_inv(label, items, close_at).await;
    closing.finish(cleanup_at).await
}

/// A session that saw its peer close after our `mempool` request and now
/// drains a queued `inv` whose decode waits on the held permits.
struct DrainingClose {
    dir: rbitcoin_query::testutil::TempDir,
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    p: Arc<LivePeer>,
    session: tokio::task::JoinHandle<Result<(), rbitcoin_net::NetError>>,
    held: tokio::sync::OwnedSemaphorePermit,
}

impl DrainingClose {
    /// Release the permits at node second `cleanup_at` and wait for the
    /// session end.
    async fn finish(
        self,
        cleanup_at: u64,
    ) -> (
        rbitcoin_query::testutil::TempDir,
        Arc<ChainHub>,
        Arc<LivePeer>,
    ) {
        set_now(self.hub.mempool().unwrap(), cleanup_at);
        drop(self.held);
        let ended = tokio::time::timeout(Duration::from_secs(30), self.session)
            .await
            .expect("the session ends")
            .unwrap();
        assert!(ended.is_ok(), "{ended:?}");
        (self.dir, self.hub, self.p)
    }
}

async fn close_holding_a_decoding_inv(
    label: &str,
    items: Vec<Inventory>,
    close_at: u64,
) -> DrainingClose {
    use rbitcoin_net::peer::{peer_session_with, FollowSessionMeta};
    let (dir, hub) = sync_hub(label, true);
    let hub = hub;
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (reader, writer, mut far_reader, mut far_writer, far_tcp) = v2_pair().await;
    let session = tokio::spawn(peer_session_with(
        reader.into(),
        writer.into(),
        bitcoin::p2p::Magic::REGTEST,
        Arc::clone(&hub),
        hub.subscribe_tips(),
        FollowSessionMeta {
            peer: Some(p.addr),
            live: None,
            session: Some(Arc::clone(&p)),
            tip_at_handshake: hub.tip_hash(),
        },
    ));
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let frame =
                rbitcoin_net::v2::read_v2_frame(&mut far_reader, bitcoin::p2p::Magic::REGTEST)
                    .await
                    .expect("frame");
            let msg = rbitcoin_net::msg_decode::decode_framed_offload(frame)
                .await
                .unwrap()
                .into_payload();
            if matches!(msg, NetworkMessage::MemPool) {
                break;
            }
        }
    })
    .await
    .expect("the session sends mempool");

    let permits = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
    let held = Arc::clone(rbitcoin_net::msg_decode::ctrl_decode_semaphore())
        .acquire_many_owned(permits)
        .await
        .expect("hold every control decode permit");
    set_now(&mp, close_at);
    rbitcoin_net::v2::write_v2_msg(&mut far_writer, NetworkMessage::Inv(items))
        .await
        .unwrap();
    let _ = far_tcp.shutdown(std::net::Shutdown::Both);
    drop((far_reader, far_writer, far_tcp));
    // The drain of the queued frames requests the disconnect first and
    // then waits on the held permit.
    tokio::time::timeout(Duration::from_secs(30), async {
        while !p.disconnect_requested() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the session sees the close");
    assert!(!session.is_finished(), "the drain waits on the inv decode");
    DrainingClose {
        dir,
        hub,
        peers,
        p,
        session,
        held,
    }
}

/// More announcements than one `inv` decodes inline.
fn decoding_inv(item: fn(u32) -> Inventory) -> Vec<Inventory> {
    (0..100).map(item).collect()
}

/// A tx `inv` the peer sent before it closed the connection answers the
/// `mempool` request even when it was still waiting to decode at the close:
/// the drain that discards it still reads its tx entries, and the close is
/// no refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tx_inv_still_decoding_at_the_close_is_an_answer() {
    let (_dir, hub, _p) = close_with_a_decoding_inv(
        "mempool-sync-refusal-queued-inv",
        decoding_inv(|i| Inventory::WTx(bitcoin::Wtxid::from_byte_array(hash_of(i)))),
        T0,
        T0,
    )
    .await;
    assert!(
        hub.mempool_refusals().snapshot(T0).is_empty(),
        "the queued tx inv is an answer"
    );
}

/// The refusal window is measured where the session sees the close, not
/// after the drain of queued frames: a close at the window's bound whose
/// drain ends a second later is a refusal, and its wait runs from the close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusal_window_is_measured_at_the_close() {
    use rbitcoin_net::mempool_sync::{MEMPOOL_REFUSAL_CLOSE_SECS, MEMPOOL_REFUSAL_FIRST_WAIT_SECS};
    let close_at = T0 + MEMPOOL_REFUSAL_CLOSE_SECS;
    let (_dir, hub, p) = close_with_a_decoding_inv(
        "mempool-sync-refusal-close-time",
        decoding_inv(|i| Inventory::Block(bitcoin::BlockHash::from_byte_array(hash_of(i)))),
        close_at,
        close_at + 1,
    )
    .await;
    assert_eq!(
        hub.mempool_refusals().snapshot(close_at + 1),
        vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS - 1)],
        "a refusal whose wait runs from the close"
    );
}

fn hash_of(i: u32) -> [u8; 32] {
    let mut h = [0u8; 32];
    h[..4].copy_from_slice(&i.to_le_bytes());
    h[31] = 0x5a;
    h
}

/// The writer did not take this session's `mempool` request (it had
/// exited), so a tx `inv` on the session answers nothing: the refusal from
/// the address's earlier session stays.
#[tokio::test]
async fn tx_inv_without_a_taken_request_keeps_the_refusal() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    let (_dir, hub) = sync_hub("mempool-sync-refusal-unsent-answer", true);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let refused = connect_peer(&peers, 1);
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &refused).await;
    assert_eq!(taken_requests(&mut rx, &refused), 1);
    closed(&hub, &refused);
    peers.unregister(refused.id);

    let after_wait = T0 + MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    set_now(&mp, after_wait);
    let p = peer(&peers, 1, PeerConnType::Manual, true);
    let (out_tx, rx) = rbitcoin_net::send_queue::peer_out_channel();
    drop(rx);
    let mut follow = PeerFollowState::new();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(p.mempool_sync.sent(), "the session tried to ask");
    let res = on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[[7u8; 32]])).await;
    assert!(
        matches!(
            &res,
            Err(rbitcoin_net::NetError::Protocol("peer write half closed"))
        ),
        "{res:?}"
    );
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)],
        "the refusal stays"
    );
}

/// A tx `inv` the peer sent before our `mempool` request, still queued for
/// decode when the request went out, answers nothing, so the close after
/// the request is a refusal. With `applied_live` the `inv` applies on the
/// live session (a ping behind it is answered) before the close; otherwise
/// the drain at the close discards it.
async fn early_tx_inv_then_close(label: &str, applied_live: bool) {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    use rbitcoin_net::peer::{peer_session_with, FollowSessionMeta};
    let (_dir, hub) = sync_hub(label, false);
    let hub = hub;
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.attach_mempool(&mp);
    peers.set_mock_now(T0);
    set_now(&mp, T0);
    let p = connect_peer(&peers, 1);
    let (reader, writer, mut far_reader, mut far_writer, far_tcp) = v2_pair().await;
    let session = tokio::spawn(peer_session_with(
        reader.into(),
        writer.into(),
        bitcoin::p2p::Magic::REGTEST,
        Arc::clone(&hub),
        hub.subscribe_tips(),
        FollowSessionMeta {
            peer: Some(p.addr),
            live: None,
            session: Some(Arc::clone(&p)),
            tip_at_handshake: hub.tip_hash(),
        },
    ));
    let permits = u32::try_from(rbitcoin_net::msg_decode::ctrl_decode_permits()).unwrap();
    let held = Arc::clone(rbitcoin_net::msg_decode::ctrl_decode_semaphore())
        .acquire_many_owned(permits)
        .await
        .expect("hold every control decode permit");
    let queued = p.decode_enqueued();
    rbitcoin_net::v2::write_v2_msg(
        &mut far_writer,
        NetworkMessage::Inv(decoding_inv(|i| {
            Inventory::WTx(bitcoin::Wtxid::from_byte_array(hash_of(i)))
        })),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while p.decode_enqueued() <= queued {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the inv is queued for decode");
    hub.set_peer_mempool_sync(true);
    let mut held = Some(held);
    let mut asked = false;
    let mut ponged = !applied_live;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !asked || !ponged {
            let frame =
                rbitcoin_net::v2::read_v2_frame(&mut far_reader, bitcoin::p2p::Magic::REGTEST)
                    .await
                    .expect("frame");
            match rbitcoin_net::msg_decode::decode_framed_offload(frame)
                .await
                .unwrap()
                .into_payload()
            {
                NetworkMessage::MemPool if applied_live => {
                    asked = true;
                    drop(held.take());
                    rbitcoin_net::v2::write_v2_msg(&mut far_writer, NetworkMessage::Ping(9))
                        .await
                        .unwrap();
                }
                NetworkMessage::MemPool => asked = true,
                NetworkMessage::Pong(9) => ponged = true,
                _ => {}
            }
        }
    })
    .await
    .expect("the session sends mempool");
    assert!(p.mempool_sync.sent(), "the session asked");
    let _ = far_tcp.shutdown(std::net::Shutdown::Both);
    drop((far_reader, far_writer, far_tcp));
    tokio::time::timeout(Duration::from_secs(30), async {
        while !p.disconnect_requested() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the session sees the close");
    drop(held);
    let ended = tokio::time::timeout(Duration::from_secs(30), session)
        .await
        .expect("the session ends")
        .unwrap();
    assert!(ended.is_ok(), "{ended:?}");
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)],
        "an inv read before the request answers nothing"
    );
}

#[tokio::test]
async fn tx_inv_read_before_the_request_and_drained_is_no_answer() {
    early_tx_inv_then_close("mempool-sync-refusal-early-inv-drained", false).await;
}

#[tokio::test]
async fn tx_inv_read_before_the_request_and_applied_is_no_answer() {
    early_tx_inv_then_close("mempool-sync-refusal-early-inv-applied", true).await;
}

/// The redial can open the next session of an address while the closed
/// one still drains its queued frames. That session does not ask before
/// the closed one has recorded the refusal, and then waits it out.
#[tokio::test]
async fn next_session_waits_for_the_draining_close() {
    use rbitcoin_net::mempool_sync::MEMPOOL_REFUSAL_FIRST_WAIT_SECS;
    let closing = close_holding_a_decoding_inv(
        "mempool-sync-refusal-redial-while-draining",
        decoding_inv(|i| Inventory::Block(bitcoin::BlockHash::from_byte_array(hash_of(i)))),
        T0,
    )
    .await;
    // The sessions reach their `PeerHub` through a weak handle.
    let peers = Arc::clone(&closing.peers);
    let next = redialled_peer(&peers, 1);
    assert_eq!(next.net, closing.p.net, "the redial dials the same address");
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    heartbeat(&closing.hub, &out_tx, &mut follow, &next).await;
    assert_eq!(
        taken_requests(&mut rx, &next),
        0,
        "no request while the closed session drains"
    );
    let (_dir, hub, p) = closing.finish(T0).await;
    assert_eq!(
        hub.mempool_refusals().snapshot(T0),
        vec![(p.net, MEMPOOL_REFUSAL_FIRST_WAIT_SECS)]
    );
    heartbeat(&hub, &out_tx, &mut follow, &next).await;
    assert_eq!(taken_requests(&mut rx, &next), 0, "the wait holds");
    set_now(hub.mempool().unwrap(), T0 + MEMPOOL_REFUSAL_FIRST_WAIT_SECS);
    heartbeat(&hub, &out_tx, &mut follow, &next).await;
    assert_eq!(taken_requests(&mut rx, &next), 1, "asked after the wait");
}
