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

pub(crate) fn peer(
    peers: &Arc<PeerHub>,
    port: u16,
    conn: PeerConnType,
    relay: bool,
) -> Arc<LivePeer> {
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
pub(crate) fn named_peer(peers: &Arc<PeerHub>, id: u16, host: &str, port: u16) -> Arc<LivePeer> {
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
pub(crate) fn connect_peer(peers: &Arc<PeerHub>, port: u16) -> Arc<LivePeer> {
    add_connect_addr(peers, port);
    peer(peers, port, PeerConnType::Manual, true)
}

/// A `--connect` peer that did not negotiate BIP339.
fn connect_txid_peer(peers: &Arc<PeerHub>, port: u16) -> Arc<LivePeer> {
    add_connect_addr(peers, port);
    txid_peer(peers, port, PeerConnType::Manual, true)
}

pub(crate) async fn heartbeat(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    p: &LivePeer,
) {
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

pub(crate) fn drain(rx: &mut PeerOutRx) -> Vec<NetworkMessage> {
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

pub(crate) fn asked_txids(msgs: &[NetworkMessage]) -> Vec<[u8; 32]> {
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
                Some(p.id),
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
                Some(p.id),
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
                Some(p.id),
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
/// then open and attach it as a restart does, with the pool clock at `now`.
/// Each pays 1,000 sat.
fn load_pool(
    dir: &rbitcoin_query::testutil::TempDir,
    hub: &ChainHub,
    txs: &[(&bitcoin::Transaction, u64)],
    now: u64,
) {
    let paying: Vec<_> = txs.iter().map(|(tx, at)| (*tx, *at, 1_000)).collect();
    load_paying_pool(dir, hub, &paying, now);
}

/// [`load_pool`] with the fee of each tx in sat.
fn load_paying_pool(
    dir: &rbitcoin_query::testutil::TempDir,
    hub: &ChainHub,
    txs: &[(&bitcoin::Transaction, u64, u64)],
    now: u64,
) {
    {
        let mut pool = rbitcoin_mempool::Mempool::open_or_create(dir.join("mp")).unwrap();
        for (tx, at, fee) in txs {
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
                *fee,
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
    set_now(&mp, now);
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let mp = hub.mempool().unwrap();
    for (tx, _, _) in txs {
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

/// Pool clock second a loaded pool starts at ([`load_pool`]).
const POOL_T0: u64 = 1_700_000_000;

fn set_now(mp: &MempoolHub, now: u64) {
    mp.mock_now.store(now, std::sync::atomic::Ordering::Relaxed);
}

/// Core removes a tx without telling its peers (expiry, size limit, a
/// dropped parent, a failed reload of its own saved pool), also while this
/// node is down and its saved pool waits on disk. The reply to `mempool`
/// lists the peer's pool; a pooled tx older than the request that the reply
/// left out is asked for. Core also answers `notfound` for a tx it took
/// after its last `inv` round to us, so one `notfound` only strikes; the
/// second ask, after the recheck gap, removes the tx with its descendants
/// and announces their scripthashes and outpoints.
/// A listed tx is not asked, a tx the peer delivers stays, a tx taken after
/// the request is not compared, and the loaded pool counts as checked once
/// the comparison settles.
#[tokio::test]
async fn loaded_tx_the_peer_no_longer_has_leaves_after_two_notfounds() {
    use rbitcoin_net::mempool_sync::{LIVENESS_QUIET_SECS, LIVENESS_RECHECK_SECS};
    let now0 = POOL_T0;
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

    now += LIVENESS_QUIET_SECS - 1;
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

    assert!(hub.mempool_peer_check_pending(), "until the next heartbeat");

    now += LIVENESS_RECHECK_SECS - 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(
        asked(&drain(&mut rx)).is_empty(),
        "no second ask before the gap"
    );
    assert!(
        !hub.mempool_peer_check_pending(),
        "each was asked once and few wait for the second ask"
    );

    now += 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let mut second = asked(&drain(&mut rx));
    second.sort_unstable();
    assert_eq!(second, want, "struck txs asked again");

    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&p), &racing)
        .await
        .unwrap();
    let mut announces = mp.subscribe_announces();
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&gone)]));
    let ann = announces.try_recv().expect("the removal is announced");
    let paid = rbitcoin_store::script_hash(&gone.output[0].script_pubkey.to_bytes());
    // One entry for each of the two txs, which pay the same script.
    assert_eq!(ann.removed_scripthashes, [paid, paid]);
    let mut touched = [&gone, &child]
        .map(|t| bitcoin::OutPoint::new(t.compute_txid(), 0))
        .to_vec();
    touched.push(coins[0]);
    touched.sort_unstable();
    assert_eq!(ann.outpoints[..], touched[..]);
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
    let l = p.mempool_sync.liveness();
    assert_eq!((l.outstanding(), l.strikes()), (0, 0), "settled");
}

/// A loaded pool that is never checked holds readiness from the first time it
/// is asked, for [`PEER_CHECK_MAX_SECS`] to the second. A pool with nothing
/// loaded holds nothing.
///
/// [`PEER_CHECK_MAX_SECS`]: rbitcoin_net::tx_relay::PEER_CHECK_MAX_SECS
#[test]
fn unchecked_pool_holds_readiness_for_a_bounded_time() {
    use rbitcoin_net::tx_relay::PEER_CHECK_MAX_SECS;
    let (_dir, empty) = sync_hub("mempool-hold-empty", true);
    assert!(!empty.mempool_peer_check_pending(), "nothing was loaded");
    let (dir, hub, coins) = coin_hub("mempool-hold-clock", 1);
    let tx = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], POOL_T0);
    let mp = Arc::clone(hub.mempool().unwrap());
    let asked = std::time::Instant::now();
    let at = |secs| mp.peer_check_pending_at(asked + std::time::Duration::from_secs(secs));
    assert!(at(0), "held once asked");
    assert!(at(PEER_CHECK_MAX_SECS - 1), "held to the last second");
    set_now(&mp, POOL_T0 - 3_600);
    assert!(
        !at(PEER_CHECK_MAX_SECS),
        "released at the bound, also after the node clock was set back"
    );
    assert!(hub.mempool_peer_check_pending(), "still in the bound");
    hub.set_peer_mempool_sync(false);
    assert!(!hub.mempool_peer_check_pending(), "only with the flag");
}

/// The bound on the readiness hold starts after IBD: tx relay is off until
/// then, so no check can run. A poll during IBD does not start it.
#[test]
fn ibd_does_not_use_up_the_readiness_hold() {
    use rbitcoin_net::tx_relay::PEER_CHECK_MAX_SECS;
    let (dir, hub, coins) = coin_hub("mempool-hold-ibd", 1);
    let tip = i64::from(hub.tip_header().unwrap().time);
    hub.clock.set_mock(tip + 365 * 24 * 60 * 60);
    let tx = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], POOL_T0);
    let mp = Arc::clone(hub.mempool().unwrap());
    assert!(hub.in_ibd());
    let polled = std::time::Instant::now();
    assert!(!hub.mempool_peer_check_pending(), "not asked during IBD");
    let after_ibd = polled + Duration::from_secs(PEER_CHECK_MAX_SECS + 60);
    assert!(
        mp.peer_check_pending_at(after_ibd),
        "the bound starts with the first poll after IBD"
    );
    hub.clock.set_mock(tip + 1);
    assert!(!hub.in_ibd());
    assert!(hub.mempool_peer_check_pending(), "held once IBD is over");
}

/// With a second peer that can send transactions, a `notfound` from one says
/// nothing about the pool, so nothing is asked. A peer that asked for no tx
/// relay can still send them. A block-relay-only session cannot, so the
/// followed peer stays the only source beside one.
#[tokio::test]
async fn no_liveness_asks_with_a_second_tx_source() {
    for (label, conn, relay, asks) in [
        ("relaying", PeerConnType::OutboundFullRelay, true, false),
        ("not-relaying", PeerConnType::Inbound, false, false),
        ("block-relay", PeerConnType::BlockRelay, false, true),
    ] {
        let mut now = POOL_T0;
        let (dir, hub, coins) = coin_hub(&format!("mempool-liveness-two-{label}"), 1);
        let tx = pool_tx(coins[0]);
        load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], now);
        let mp = Arc::clone(hub.mempool().unwrap());
        let peers = PeerHub::new();
        peers.set_mock_now(now);
        let p = connect_peer(&peers, 1);
        p.mark_handshake_complete();
        let other = peer(&peers, 2, conn, relay);
        other.mark_handshake_complete();
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(mempool_requests(&drain(&mut rx)), 1, "{label}");
        now += rbitcoin_net::mempool_sync::LIVENESS_REPLY_WAIT_SECS;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(!asked(&drain(&mut rx)).is_empty(), asks, "{label}");
        assert!(hub.mempool_peer_check_pending(), "{label}");
        assert!(mp.contains(&tx.compute_txid()), "{label}");
    }
}

/// A second tx source ends the open check: what the followed peer listed so
/// far and the asks in flight no longer count, and the pool stays unchecked.
/// Once the peer is alone again, a request of its own starts the next check,
/// so no tx is asked on the word of a reply nobody collected.
#[tokio::test]
async fn second_tx_source_restarts_the_check_with_a_new_request() {
    use rbitcoin_net::mempool_sync::{LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS};
    // The second source connects before the first check opens, while the
    // reply is collected, and while an ask is struck.
    for joins in ["before", "listing", "struck"] {
        let mut now = POOL_T0;
        let (dir, hub, coins) = coin_hub(&format!("mempool-liveness-{joins}"), 1);
        let tx = pool_tx(coins[0]);
        load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], now);
        let mp = Arc::clone(hub.mempool().unwrap());
        let peers = PeerHub::new();
        peers.set_mock_now(now);
        let p = connect_peer(&peers, 1);
        p.mark_handshake_complete();
        let second = || {
            let other = peer(&peers, 2, PeerConnType::OutboundFullRelay, true);
            other.mark_handshake_complete();
            other
        };
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        let early = (joins == "before").then(second);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(mempool_requests(&drain(&mut rx)), 1, "{joins}");
        if joins == "struck" {
            now += LIVENESS_REPLY_WAIT_SECS;
            set_now(&mp, now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            assert_eq!(asked(&drain(&mut rx)), [wtx(&tx)], "{joins}");
            rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&tx)]));
            assert_eq!(p.mempool_sync.liveness().strikes(), 1, "{joins}");
        }
        let other = early.unwrap_or_else(second);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        peers.unregister(other.id);

        now += LIVENESS_REPLY_WAIT_SECS;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        let mut msgs = drain(&mut rx);
        // No check has opened yet: its request goes out at once. A check cut
        // short waits for the next sweep.
        if joins != "before" {
            assert_eq!(mempool_requests(&msgs), 0, "{joins}: not before its time");
            now = POOL_T0 + LIVENESS_SWEEP_SECS;
            set_now(&mp, now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            msgs.extend(drain(&mut rx));
        }
        assert_eq!(mempool_requests(&msgs), 1, "{joins}: a request of its own");
        assert!(asked(&msgs).is_empty(), "{joins}: nothing asked before it");
        assert!(hub.mempool_peer_check_pending(), "{joins}: still unchecked");

        // The new reply lists the tx, so the check settles without an ask.
        on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[wtx(&tx)]))
            .await
            .unwrap();
        now += LIVENESS_REPLY_WAIT_SECS;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert!(asked(&drain(&mut rx)).is_empty(), "{joins}");
        assert!(!hub.mempool_peer_check_pending(), "{joins}: checked");
        assert!(mp.contains(&tx.compute_txid()), "{joins}");
    }
}

/// The check never waits on the `--connect` list. While that list is held,
/// nobody knows whether the pool follows the peer: a heartbeat leaves the
/// open check as it is, and a `notfound` neither strikes nor removes. With
/// the list free again the same check runs to its end.
#[tokio::test]
async fn busy_connect_list_pauses_the_check_and_drops_nothing() {
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    let mut now = POOL_T0;
    let old = POOL_T0 - 10_000;
    let (dir, hub, coins) = coin_hub("mempool-liveness-busy", 2);
    let gone = pool_tx(coins[0]);
    let kept = pool_tx(coins[1]);
    load_pool(&dir, &hub, &[(&gone, old), (&kept, old)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    // Another thread holds the `--connect` list until the guard is dropped.
    let hold = || {
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let table = Arc::clone(&peers);
        let holder = std::thread::spawn(move || {
            let _held = table.connect_addrs.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        held_rx.recv().unwrap();
        move || {
            release_tx.send(()).unwrap();
            holder.join().unwrap();
        }
    };
    let open = || {
        let l = p.mempool_sync.liveness();
        (l.outstanding(), l.strikes())
    };
    let answer = || rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&gone)]));

    // While the reply is collected.
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[wtx(&kept)]))
        .await
        .unwrap();
    let release = hold();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    release();
    now += LIVENESS_REPLY_WAIT_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), [wtx(&gone)], "the listing survives");

    // At the first answer.
    let release = hold();
    answer();
    assert_eq!(open(), (1, 0), "no strike, the ask stays open");
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    release();
    assert_eq!(open(), (1, 0), "the ask survives a heartbeat");
    answer();
    assert_eq!(open(), (0, 1), "the same ask, answered");

    // While the tx waits for its second ask.
    let release = hold();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    release();
    assert_eq!(open(), (0, 1), "the strike survives");
    assert!(hub.mempool_peer_check_pending(), "nothing is known");
    now += LIVENESS_RECHECK_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), [wtx(&gone)], "second ask");

    // At the second answer.
    let release = hold();
    answer();
    release();
    assert!(mp.contains(&gone.compute_txid()), "nothing removed");
    assert_eq!(open(), (1, 1), "the ask and the strike stay");
    answer();
    assert!(!mp.contains(&gone.compute_txid()), "removed");
    assert!(mp.contains(&kept.compute_txid()));
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(!hub.mempool_peer_check_pending(), "checked");
}

/// Feed one decoded message to the session dispatcher, as a live session
/// does after reading a frame.
async fn deliver(
    hub: &ChainHub,
    out_tx: &PeerOutTx,
    follow: &mut PeerFollowState,
    p: &LivePeer,
    msg: NetworkMessage,
) {
    let raw = bitcoin::p2p::message::RawNetworkMessage::new(bitcoin::p2p::Magic::REGTEST, msg);
    rbitcoin_net::peer::handle_decoded_peer_msg(raw, hub, out_tx, follow, Some(p))
        .await
        .unwrap();
}

/// The pool check reads and changes the pool, so a live node (a hub in an
/// `Arc`, sessions on Tokio workers) runs that work on the blocking pool:
/// the reply comparison, the first and second asks and the next sweep on
/// the heartbeat, the strike and the removal on a `notfound`, and the check
/// of a delivered tx. The reply's `inv` goes through the dispatcher too.
#[test]
fn pool_check_runs_off_the_reactor() {
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    let (dir, hub, coins) = coin_hub("mempool-liveness-off-reactor", 2);
    let gone = pool_tx(coins[0]);
    let racing = pool_tx(coins[1]);
    let old = POOL_T0 - 10_000;
    load_pool(&dir, &hub, &[(&gone, old), (&racing, old)], POOL_T0);
    let hub = hub.into_arc();
    let peers = PeerHub::new();
    peers.set_mock_now(POOL_T0);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let task_hub = Arc::clone(&hub);
    let task_peer = Arc::clone(&p);
    let (gone_t, racing_t) = (gone.clone(), racing.clone());
    let ran = rt.block_on(async move {
        tokio::spawn(async move {
            let (hub, p) = (task_hub, task_peer);
            let mp = Arc::clone(hub.mempool().unwrap());
            let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
            let mut follow = PeerFollowState::new();
            let mut now = POOL_T0;
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            assert_eq!(mempool_requests(&drain(&mut rx)), 1);
            now += LIVENESS_REPLY_WAIT_SECS;
            set_now(&mp, now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            let mut first = asked(&drain(&mut rx));
            first.sort_unstable();
            let mut want = vec![wtx(&gone_t), wtx(&racing_t)];
            want.sort_unstable();
            assert_eq!(first, want, "both asked");
            deliver(
                &hub,
                &out_tx,
                &mut follow,
                &p,
                NetworkMessage::NotFound(inv(&want)),
            )
            .await;
            now += LIVENESS_RECHECK_SECS;
            set_now(&mp, now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            let mut second = asked(&drain(&mut rx));
            second.sort_unstable();
            assert_eq!(second, want, "struck txs asked again");
            deliver(
                &hub,
                &out_tx,
                &mut follow,
                &p,
                NetworkMessage::Tx(racing_t.clone()),
            )
            .await;
            deliver(
                &hub,
                &out_tx,
                &mut follow,
                &p,
                NetworkMessage::NotFound(inv(&[wtx(&gone_t)])),
            )
            .await;
            // The next sweep: a new request, its reply through the
            // dispatcher, and the comparison, which finds nothing to ask.
            now += rbitcoin_net::mempool_sync::LIVENESS_SWEEP_SECS;
            set_now(&mp, now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            assert_eq!(mempool_requests(&drain(&mut rx)), 1, "next sweep");
            deliver(
                &hub,
                &out_tx,
                &mut follow,
                &p,
                NetworkMessage::Inv(inv(&[wtx(&racing_t)])),
            )
            .await;
            now += LIVENESS_REPLY_WAIT_SECS;
            set_now(&mp, now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            assert!(
                asked(&drain(&mut rx)).is_empty(),
                "the listed tx is not asked"
            );
        })
        .await
    });
    assert!(
        ran.is_ok(),
        "the pool check must not lock the pool on a Tokio worker: {ran:?}"
    );
    let mp = hub.mempool().unwrap();
    assert!(
        !mp.contains(&gone.compute_txid()),
        "second notfound removes"
    );
    assert!(mp.contains(&racing.compute_txid()), "delivered tx stays");
}

/// A heartbeat with nothing due starts no job on the blocking pool: while
/// the reply is collected, while an ask is unanswered, while a struck tx
/// waits for its second ask, and between two sweeps. The runtime has one
/// blocking thread and the test holds it, so a job would never finish.
#[test]
fn heartbeat_with_nothing_due_starts_no_blocking_job() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let (dir, hub, coins) = coin_hub("mempool-liveness-idle", 1);
    let gone = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&gone, POOL_T0 - 10_000)], POOL_T0);
    let hub = hub.into_arc();
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(POOL_T0);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut follow = PeerFollowState::new();
        // Whether a heartbeat ends while the blocking pool is held.
        let idle = async |out_tx: &PeerOutTx, follow: &mut PeerFollowState| {
            let (release, held) = std::sync::mpsc::channel::<()>();
            let holder = tokio::task::spawn_blocking(move || held.recv());
            let beat = heartbeat(&hub, out_tx, follow, &p);
            let done = tokio::time::timeout(Duration::from_millis(200), beat).await;
            release.send(()).unwrap();
            holder.await.unwrap().unwrap();
            done.is_ok()
        };
        let nf = inv(&[wtx(&gone)]);

        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(mempool_requests(&drain(&mut rx)), 1);
        assert!(idle(&out_tx, &mut follow).await, "reply collected");
        let mut now = POOL_T0 + LIVENESS_REPLY_WAIT_SECS;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(asked(&drain(&mut rx)), [wtx(&gone)], "first ask");
        now += 2;
        set_now(&mp, now);
        assert!(idle(&out_tx, &mut follow).await, "ask unanswered");

        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
        let struck_at = now;
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        now = struck_at + LIVENESS_RECHECK_SECS - 1;
        set_now(&mp, now);
        assert!(idle(&out_tx, &mut follow).await, "strike waits");
        now += 1;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(asked(&drain(&mut rx)), [wtx(&gone)], "second ask");
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
        assert!(!mp.contains(&gone.compute_txid()), "removed");
        now += 1;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert!(!hub.mempool_peer_check_pending(), "settled");

        now = POOL_T0 + LIVENESS_SWEEP_SECS - 1;
        set_now(&mp, now);
        assert!(idle(&out_tx, &mut follow).await, "between two sweeps");
        set_now(&mp, now + 1);
        assert!(!idle(&out_tx, &mut follow).await, "the next sweep is a job");
    });
}

/// A peer that did not negotiate BIP339 lists its pool by txid, is asked by
/// txid and answers by txid. A listed tx is not asked, a delivered one
/// stays, and one with two `notfound`s leaves.
#[tokio::test]
async fn txid_peer_is_compared_asked_and_answers_by_txid() {
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    let old = POOL_T0 - 10_000;
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-txid", 3);
    // Each spends a P2WSH output, so its txid and wtxid differ.
    let script = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    let funding = [coins[0], coins[1], coins[2]].map(|coin| {
        let mut tx = pool_tx(coin);
        tx.output[0].value = bitcoin::Amount::from_sat(10_000);
        tx.output[0].script_pubkey = script.to_p2wsh();
        tx
    });
    let [gone, listed, racing] = [0, 1, 2].map(|i: usize| {
        let mut tx = pool_tx(bitcoin::OutPoint::new(funding[i].compute_txid(), 0));
        tx.input[0].witness = bitcoin::Witness::from_slice(&[script.as_bytes()]);
        tx
    });
    let pool: Vec<_> = funding
        .iter()
        .chain([&gone, &listed, &racing])
        .map(|tx| (tx, old))
        .collect();
    load_pool(&dir, &hub, &pool, now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_txid_peer(&peers, 1);
    p.mark_handshake_complete();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    let txid = |tx: &bitcoin::Transaction| tx.compute_txid().to_byte_array();

    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    let reply: Vec<_> = funding
        .iter()
        .chain([&listed])
        .map(|tx| Inventory::Transaction(tx.compute_txid()))
        .collect();
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &reply)
        .await
        .unwrap();
    // A listed tx may be asked for while the reload check holds the pool.
    drain(&mut rx);
    let mut want = vec![txid(&gone), txid(&racing)];
    want.sort_unstable();
    let not_found = [&gone, &racing].map(|t| Inventory::WitnessTransaction(t.compute_txid()));
    for (wait, ask) in [
        (LIVENESS_REPLY_WAIT_SECS, "first ask"),
        (LIVENESS_RECHECK_SECS, "second ask"),
    ] {
        now += wait;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        let mut got = asked_txids(&drain(&mut rx));
        got.sort_unstable();
        assert_eq!(got, want, "{ask}");
        if ask == "first ask" {
            rbitcoin_net::peer::on_notfound(&hub, Some(&p), &not_found);
            assert_eq!(p.mempool_sync.liveness().strikes(), 2);
        }
    }
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&p), &racing)
        .await
        .unwrap();
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &not_found[..1]);
    assert!(!mp.contains(&gone.compute_txid()), "second notfound");
    assert!(mp.contains(&racing.compute_txid()), "delivered");
    assert!(mp.contains(&listed.compute_txid()), "listed");
    let l = p.mempool_sync.liveness();
    assert_eq!((l.outstanding(), l.strikes()), (0, 0));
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
    let now0 = POOL_T0;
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

/// Ask one pooled tx with the reply wait over: a session that was sent
/// `mempool` and listed nothing. Returns the session's channel.
async fn ask_unlisted(
    hub: &ChainHub,
    mp: &MempoolHub,
    now: &mut u64,
    p: &LivePeer,
    follow: &mut PeerFollowState,
) -> (PeerOutTx, PeerOutRx) {
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    heartbeat(hub, &out_tx, follow, p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
    *now += rbitcoin_net::mempool_sync::LIVENESS_REPLY_WAIT_SECS;
    set_now(mp, *now);
    (out_tx, rx)
}

/// Only `notfound` answers to two `getdata`s sent at least
/// [`LIVENESS_RECHECK_SECS`] apart remove a tx. Two `notfound`s that
/// answer one ask (a repeat, or a late copy that arrives after the gap but
/// before the second ask) only strike.
///
/// [`LIVENESS_RECHECK_SECS`]: rbitcoin_net::mempool_sync::LIVENESS_RECHECK_SECS
#[tokio::test]
async fn two_notfounds_answering_one_ask_remove_nothing() {
    use rbitcoin_net::mempool_sync::LIVENESS_RECHECK_SECS;
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-one-ask", 1);
    let gone = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&gone, POOL_T0 - 10_000)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&gone)], "first ask");
    let first_ask_at = now;

    let nf = inv(&[wtx(&gone)]);
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
    assert!(mp.contains(&gone.compute_txid()), "a repeat only strikes");
    now += LIVENESS_RECHECK_SECS;
    set_now(&mp, now);
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
    assert!(
        mp.contains(&gone.compute_txid()),
        "a late copy before the second ask only strikes"
    );

    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&gone)], "second ask");
    assert!(now - first_ask_at >= LIVENESS_RECHECK_SECS);
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
    assert!(
        !mp.contains(&gone.compute_txid()),
        "the answer to the second ask removes"
    );
}

/// Core drops the txs a new block confirms or conflicts, and answers
/// `notfound` for them, before this node has connected that block. While
/// the peer's best header is ahead of the tip, a second `notfound` removes
/// nothing and drops the strike; once the block is connected, the next
/// sweep removes a tx the peer still lacks after two `notfound`s.
#[tokio::test]
async fn notfound_while_the_peer_is_a_block_ahead_removes_nothing() {
    use rbitcoin_net::mempool_sync::LIVENESS_SWEEP_SECS;
    for reports in [false, true] {
        let mut now = POOL_T0;
        let (dir, hub, coins) = coin_hub(&format!("mempool-liveness-peer-ahead-{reports}"), 1);
        let gone = pool_tx(coins[0]);
        load_pool(&dir, &hub, &[(&gone, POOL_T0 - 10_000)], now);
        let mp = Arc::clone(hub.mempool().unwrap());
        mp.core_reports.set_live(reports);
        let peers = PeerHub::new();
        peers.set_mock_now(now);
        let p = connect_peer(&peers, 1);
        p.mark_handshake_complete();
        let block = rbitcoin_consensus::mine_regtest_paying(
            hub.tip_hash().unwrap(),
            hub.tip_header().unwrap().time + 1,
            hub.tip_height().unwrap() + 1,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            Vec::new(),
        );
        p.note_best_known_with_work(block.block_hash(), block.header.work());
        assert!(!hub.is_connected(&block.block_hash()));

        ask_twice(&hub, &mp, &mut now, &p, &gone, &[]).await;
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&gone)]));
        assert!(
            mp.contains(&gone.compute_txid()),
            "the peer is a block ahead: nothing removed"
        );
        assert_eq!(
            p.mempool_sync.liveness().strikes(),
            0,
            "the next sweep decides again"
        );

        hub.accept_block(block.clone()).unwrap();
        assert!(hub.is_connected(&block.block_hash()));
        now = POOL_T0 + LIVENESS_SWEEP_SECS;
        set_now(&mp, now);
        ask_twice(&hub, &mp, &mut now, &p, &gone, &[]).await;
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&gone)]));
        assert!(
            !mp.contains(&gone.compute_txid()),
            "with the block connected, the second notfound removes"
        );
    }
}

/// Core leaves a tx below the feefilter it was sent out of its `mempool`
/// reply (`src/net_processing.cpp:5742-5744`, v30.2) but serves it on
/// `getdata`. A parent that pays nothing and the child that pays for it:
///
/// - The peer holds both and lists the child. The parent is asked for, and
///   the peer's answer keeps both, also when a `notfound` came first.
/// - The peer restarted and did not load the pair again, as Core refuses the
///   parent on its own. Both are asked for and leave on two `notfound`s.
#[tokio::test]
async fn parent_below_the_feefilter_stays_only_while_the_peer_has_it() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-feefilter", 1);
    let parent = pool_tx(coins[0]);
    let child = pool_tx(bitcoin::OutPoint {
        txid: parent.compute_txid(),
        vout: 0,
    });
    let at = POOL_T0 - 10_000;
    load_paying_pool(&dir, &hub, &[(&parent, at, 0), (&child, at, 1_000)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    // The heartbeat sends the node's floor to the peer as its feefilter.
    mp.set_min_relay_sat_kvb(1_000);
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
    assert_eq!(p.sent_feefilter_sat_kvb(), 1_000, "above the parent");
    on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&[wtx(&child)]))
        .await
        .unwrap();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&parent)], "not listed");
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&parent)]));
    now += LIVENESS_RECHECK_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&parent)], "second ask");
    let answer = NetworkMessage::Tx(parent.clone());
    deliver(&hub, &out_tx, &mut follow, &p, answer).await;
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    drain(&mut rx);
    {
        let l = p.mempool_sync.liveness();
        assert_eq!((l.outstanding(), l.strikes()), (0, 0), "answered");
    }
    assert!(mp.contains(&parent.compute_txid()));
    assert!(mp.contains(&child.compute_txid()));

    // The next sweep: the peer's reply is empty.
    now += LIVENESS_SWEEP_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1, "next sweep");
    let pair = [wtx(&parent), wtx(&child)];
    for wait in [LIVENESS_REPLY_WAIT_SECS, LIVENESS_RECHECK_SECS] {
        assert!(mp.contains(&parent.compute_txid()));
        assert!(mp.contains(&child.compute_txid()));
        now += wait;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        let mut got = asked(&drain(&mut rx));
        got.sort_by_key(|h| *h != pair[0]);
        assert_eq!(got, pair, "both asked");
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&pair));
    }
    assert!(!mp.contains(&parent.compute_txid()));
    assert!(!mp.contains(&child.compute_txid()));
}

/// A regtest hub whose tip holds one tx paying `n` `OP_TRUE` outputs, and
/// `n` txs, one spending each output, to load as a pool.
fn fanout_hub(
    label: &str,
    n: usize,
) -> (
    rbitcoin_query::testutil::TempDir,
    ChainHub,
    Vec<bitcoin::Transaction>,
) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let last = 1 + params.coinbase_maturity();
    let (tip, tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        last,
        1,
    );
    let mut fan = pool_tx(bitcoin::OutPoint {
        txid: cbs[0],
        vout: 0,
    });
    fan.output = vec![
        bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(2_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        };
        n
    ];
    let fan_txid = fan.compute_txid();
    let height = last + 1;
    let time = tip_time + 600;
    let bits = rbitcoin_query::expected_next_bits(
        &hub.query,
        &params,
        rbitcoin_primitives::Height(height),
        time,
    )
    .unwrap();
    let block = rbitcoin_consensus::regtest_pad::mine_regtest_paying_bits(
        tip,
        time,
        height,
        bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        vec![fan],
        bits,
    );
    rbitcoin_query::accept_and_connect_block(
        &hub.query,
        &params,
        rbitcoin_primitives::Height(height),
        &block,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
    hub.query.apply_sh_pending().unwrap();
    hub.clock.set_mock(i64::from(time) + 1);
    let txs = (0..n)
        .map(|vout| {
            pool_tx(bitcoin::OutPoint {
                txid: fan_txid,
                vout: vout as u32,
            })
        })
        .collect();
    (dir, hub, txs)
}

/// A pool larger than two asks, its followed peer, and the session.
struct Fan {
    _dir: rbitcoin_query::testutil::TempDir,
    hub: ChainHub,
    mp: Arc<MempoolHub>,
    hashes: Vec<[u8; 32]>,
    _peers: Arc<PeerHub>,
    p: Arc<LivePeer>,
    follow: PeerFollowState,
    out_tx: PeerOutTx,
    rx: PeerOutRx,
    now: u64,
}

impl Fan {
    /// `n` pooled txs, the `mempool` request sent.
    async fn new(label: &str, n: usize) -> Self {
        Self::with_low(label, n, 0).await
    }

    /// [`Self::new`], and `low` more txs below the feefilter the peer is sent.
    async fn with_low(label: &str, n: usize, low: usize) -> Self {
        let (dir, hub, mut txs) = fanout_hub(label, n + low);
        for tx in &mut txs[n..] {
            tx.output[0].script_pubkey = bitcoin::ScriptBuf::from_bytes(vec![0x51; 2_000]);
        }
        let loaded: Vec<(&bitcoin::Transaction, u64)> =
            txs.iter().map(|t| (t, POOL_T0 - 10_000)).collect();
        load_pool(&dir, &hub, &loaded, POOL_T0);
        let mp = Arc::clone(hub.mempool().unwrap());
        mp.set_min_relay_sat_kvb(1_000);
        let peers = PeerHub::new();
        peers.set_mock_now(POOL_T0);
        let p = connect_peer(&peers, 1);
        p.mark_handshake_complete();
        let (out_tx, rx) = rbitcoin_net::send_queue::peer_out_channel();
        let mut fan = Self {
            _dir: dir,
            hub,
            mp,
            hashes: txs.iter().map(wtx).collect(),
            _peers: peers,
            p,
            follow: PeerFollowState::new(),
            out_tx,
            rx,
            now: POOL_T0,
        };
        assert_eq!(mempool_requests(&fan.beat(0).await), 1);
        fan
    }

    /// Advance the pool clock, run one heartbeat, return what it sent.
    async fn beat(&mut self, secs: u64) -> Vec<NetworkMessage> {
        self.now += secs;
        set_now(&self.mp, self.now);
        heartbeat(&self.hub, &self.out_tx, &mut self.follow, &self.p).await;
        drain(&mut self.rx)
    }

    /// The peer lists `range` of the pool.
    async fn list(&mut self, range: std::ops::Range<usize>) {
        let items = inv(&self.hashes[range]);
        on_inv(
            &self.hub,
            &self.out_tx,
            &mut self.follow,
            Some(&self.p),
            &items,
        )
        .await
        .unwrap();
        assert!(
            asked(&drain(&mut self.rx)).is_empty(),
            "listed txs are pooled"
        );
    }
}

/// Core sends no end marker after its `mempool` reply
/// (`src/net_processing.cpp:5749-5753`, v30.2), and may answer none of our
/// asks. The part of the pool the first `inv` left out is asked, at most
/// [`LIVENESS_BATCH`] per `getdata`, an ask with no answer strikes nothing,
/// and nothing is removed, however long the peer stays silent.
///
/// [`LIVENESS_BATCH`]: rbitcoin_net::mempool_sync::LIVENESS_BATCH
#[tokio::test]
async fn peer_that_answers_no_ask_removes_nothing() {
    use rbitcoin_net::mempool_sync::LIVENESS_BATCH;
    let missing = LIVENESS_BATCH + 20;
    let listed = missing + 20;
    let mut f = Fan::new("mempool-liveness-silent", listed + missing).await;
    f.list(0..listed).await;
    let mut seen = Vec::new();
    for _ in 0..40 {
        let msgs = f.beat(30).await;
        if mempool_requests(&msgs) > 0 {
            f.list(0..listed).await;
        }
        for m in msgs {
            let batch = asked(&[m]);
            assert!(batch.len() <= LIVENESS_BATCH, "batch of {}", batch.len());
            seen.extend(batch);
        }
        assert_eq!(f.p.mempool_sync.liveness().strikes(), 0);
    }
    let seen: std::collections::HashSet<_> = seen.into_iter().collect();
    let rest: std::collections::HashSet<_> = f.hashes[listed..].iter().copied().collect();
    assert_eq!(seen, rest, "every unlisted tx asked, no listed one");
    assert_eq!(f.mp.live_count(), listed + missing);
    assert!(f.mp.removed_rows().rows.is_empty());
}

/// A Core that has just restarted answers `mempool` and `getdata` from what
/// it has loaded of its saved pool so far: nothing at first, then a part.
/// Such a reply leaves out more than half of this node's pool. Nothing is
/// asked, so its `notfound`s cannot empty the pool, the loaded pool stays
/// unchecked, and when a repeated request brings no more, the next sweep
/// decides again: once the peer lists its pool, the one tx it really dropped is asked and leaves.
#[tokio::test]
async fn peer_still_loading_its_pool_removes_nothing() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_BATCH, LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let n = 2 * LIVENESS_BATCH + 2;
    let mut f = Fan::new("mempool-liveness-loading", n).await;
    // Nothing loaded yet, then one tx short of half of the pool.
    for listed in [0, n / 2 - 1] {
        // The second reply lists no more, so the third request waits.
        for again in [1, 0] {
            if listed > 0 {
                f.list(0..listed).await;
            }
            let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
            assert!(asked(&msgs).is_empty(), "{listed} of {n} listed: no ask");
            assert_eq!(mempool_requests(&msgs), again, "{listed} of {n} listed");
        }
        assert!(f.hub.mempool_peer_check_pending(), "still unchecked");
        let msgs = f.beat(LIVENESS_SWEEP_SECS - LIVENESS_REPLY_WAIT_SECS).await;
        assert_eq!(mempool_requests(&msgs), 1, "asked for the list again");
        assert!(asked(&msgs).is_empty());
    }
    assert_eq!(f.mp.live_count(), n);

    f.list(0..n - 1).await;
    let gone = vec![f.hashes[n - 1]];
    assert_eq!(asked(&f.beat(LIVENESS_REPLY_WAIT_SECS).await), gone);
    rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&gone));
    assert_eq!(asked(&f.beat(LIVENESS_RECHECK_SECS).await), gone);
    rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&gone));
    assert_eq!(f.mp.live_count(), n - 1, "only the dropped tx leaves");
    f.beat(1).await;
    assert!(!f.hub.mempool_peer_check_pending(), "checked");
}

/// The reply is compared a short while after its last long `inv`. Regular
/// `inv` rounds keep coming while the peer relays and do not extend the wait,
/// and long ones extend it only up to [`LIVENESS_REPLY_WAIT_SECS`].
///
/// [`LIVENESS_REPLY_WAIT_SECS`]: rbitcoin_net::mempool_sync::LIVENESS_REPLY_WAIT_SECS
#[tokio::test]
async fn reply_is_compared_once_its_long_invs_stop() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_QUIET_SECS, LIVENESS_REPLY_WAIT_SECS, REGULAR_INV_MAX,
    };
    let long = REGULAR_INV_MAX + 1;
    let regular = REGULAR_INV_MAX;
    /// Second and length of an `inv`.
    type Sent = (u64, usize);
    let every_9s: Vec<Sent> = (0..7).map(|i| (i * 9, long)).collect();
    // With the second of the comparison.
    let cases: [(&str, &[Sent], u64); 5] = [
        ("no-inv", &[], LIVENESS_REPLY_WAIT_SECS),
        ("one", &[(3, long)], 3 + LIVENESS_QUIET_SECS),
        ("two-long", &[(3, long), (9, long)], 9 + LIVENESS_QUIET_SECS),
        (
            "then-regular",
            &[(3, long), (6, regular), (9, regular), (12, regular)],
            3 + LIVENESS_QUIET_SECS,
        ),
        ("endless", &every_9s, LIVENESS_REPLY_WAIT_SECS),
    ];
    for (label, invs, due) in cases {
        let n = long + 1;
        let mut f = Fan::new(&format!("mempool-liveness-quiet-{label}"), n).await;
        for sec in 0..due {
            assert!(f.beat(u64::from(sec > 0)).await.is_empty(), "{label} {sec}");
            for (_, len) in invs.iter().filter(|(at, _)| *at == sec) {
                f.list(0..*len).await;
            }
        }
        let msgs = f.beat(1).await;
        if invs.is_empty() {
            assert_eq!(mempool_requests(&msgs), 1, "{label}: nothing listed");
        } else {
            assert_eq!(asked(&msgs), vec![f.hashes[n - 1]], "{label}");
        }
    }
}

/// While the loaded pool is unchecked, a reply that leaves out more than one
/// `getdata` asks for is requested again at once, whether it lists more or
/// less than half of the pool, as long as each one leaves out
/// [`LIVENESS_RELIST_FALL`] fewer than the one before. The full list then
/// leaves only the tx the peer really dropped to ask.
///
/// [`LIVENESS_RELIST_FALL`]: rbitcoin_net::mempool_sync::LIVENESS_RELIST_FALL
#[tokio::test]
async fn list_of_a_peer_loading_its_pool_is_requested_again() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_BATCH, LIVENESS_QUIET_SECS, LIVENESS_RECHECK_SECS, LIVENESS_RELIST_FALL,
    };
    let n = LIVENESS_BATCH + 3 * LIVENESS_RELIST_FALL;
    let mut f = Fan::new("mempool-relist-loading", n).await;
    let first = LIVENESS_BATCH - 1;
    for listed in [first, first + LIVENESS_RELIST_FALL] {
        f.list(0..listed).await;
        let msgs = f.beat(LIVENESS_QUIET_SECS).await;
        assert_eq!(mempool_requests(&msgs), 1, "{listed} of {n} listed");
        assert!(asked(&msgs).is_empty(), "{listed} of {n} listed");
        assert!(f.hub.mempool_peer_check_pending());
    }
    f.list(0..n - 1).await;
    let gone = vec![f.hashes[n - 1]];
    assert_eq!(asked(&f.beat(LIVENESS_QUIET_SECS).await), gone);
    rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&gone));
    assert!(f.beat(1).await.is_empty());
    assert!(!f.hub.mempool_peer_check_pending(), "asked once each");
    assert_eq!(f.mp.live_count(), n, "one notfound removes nothing");
    assert_eq!(asked(&f.beat(LIVENESS_RECHECK_SECS).await), gone);
    rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&gone));
    assert_eq!(f.mp.live_count(), n - 1, "the second one does");
}

/// The repeated requests end when a reply leaves out hardly fewer txs than
/// the one before, and after [`LIVENESS_RELIST_MAX`] of them in any case.
/// The last reply is then compared as it is. A checked pool does not repeat
/// a request at all.
///
/// [`LIVENESS_RELIST_MAX`]: rbitcoin_net::mempool_sync::LIVENESS_RELIST_MAX
#[tokio::test]
async fn repeated_list_requests_end() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_BATCH, LIVENESS_QUIET_SECS, LIVENESS_RELIST_FALL, LIVENESS_RELIST_MAX,
        LIVENESS_SWEEP_SECS,
    };
    let max = LIVENESS_RELIST_MAX as usize;
    let more = 2 * LIVENESS_BATCH;
    let n = more + (max + 1) * LIVENESS_RELIST_FALL + LIVENESS_BATCH;
    let mut f = Fan::new("mempool-relist-end", n).await;
    for round in 0..max {
        f.list(0..more + round * LIVENESS_RELIST_FALL).await;
        let msgs = f.beat(LIVENESS_QUIET_SECS).await;
        assert_eq!(mempool_requests(&msgs), 1, "round {round}");
    }
    f.list(0..more + max * LIVENESS_RELIST_FALL).await;
    let msgs = f.beat(LIVENESS_QUIET_SECS).await;
    assert_eq!(mempool_requests(&msgs), 0, "the bound");
    assert_eq!(asked(&msgs).len(), LIVENESS_BATCH, "compared as it is");

    let n = 4 * LIVENESS_BATCH;
    let half = n / 2;
    let mut f = Fan::new("mempool-relist-still", n).await;
    f.list(0..half).await;
    let msgs = f.beat(LIVENESS_QUIET_SECS).await;
    assert_eq!(mempool_requests(&msgs), 1);
    f.list(0..half + LIVENESS_RELIST_FALL - 1).await;
    let msgs = f.beat(LIVENESS_QUIET_SECS).await;
    assert_eq!(mempool_requests(&msgs), 0, "one short of the fall");
    assert_eq!(asked(&msgs).len(), LIVENESS_BATCH);

    let mut f = Fan::new("mempool-relist-checked", n).await;
    f.compare_whole().await;
    assert_eq!(mempool_requests(&f.beat(LIVENESS_SWEEP_SECS).await), 1);
    f.list(0..half).await;
    let msgs = f.beat(LIVENESS_QUIET_SECS).await;
    assert_eq!(mempool_requests(&msgs), 0, "a checked pool");
    assert_eq!(asked(&msgs).len(), LIVENESS_BATCH);
}

/// Readiness waits until every tx the reply left out was asked once and at
/// most [`LIVENESS_BATCH`] of them wait for their second ask.
///
/// [`LIVENESS_BATCH`]: rbitcoin_net::mempool_sync::LIVENESS_BATCH
#[tokio::test]
async fn readiness_waits_for_the_first_asks_and_all_but_500_second_ones() {
    use rbitcoin_net::mempool_sync::{LIVENESS_BATCH, LIVENESS_QUIET_SECS, LIVENESS_RECHECK_SECS};
    for missing in [LIVENESS_BATCH, LIVENESS_BATCH + 1] {
        let over = missing > LIVENESS_BATCH;
        let listed = LIVENESS_BATCH + 2;
        let n = listed + missing;
        let mut f = Fan::new(&format!("mempool-ready-{missing}"), n).await;
        f.list(0..listed).await;
        let mut msgs = f.beat(LIVENESS_QUIET_SECS).await;
        if over {
            assert_eq!(mempool_requests(&msgs), 1);
            f.list(0..listed).await;
            msgs = f.beat(LIVENESS_QUIET_SECS).await;
        }
        let first = asked(&msgs);
        assert_eq!(first.len(), LIVENESS_BATCH);
        assert!(f.hub.mempool_peer_check_pending(), "asked, not answered");
        rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&first));
        let next = asked(&f.beat(1).await);
        assert_eq!(f.p.mempool_sync.liveness().strikes(), LIVENESS_BATCH);
        if !over {
            assert!(next.is_empty());
            assert!(!f.hub.mempool_peer_check_pending(), "500 wait");
            continue;
        }
        assert_eq!(next.len(), 1);
        assert!(f.hub.mempool_peer_check_pending(), "one never asked");
        rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&next));
        assert!(f.beat(1).await.is_empty());
        assert_eq!(f.p.mempool_sync.liveness().strikes(), missing);
        assert!(f.hub.mempool_peer_check_pending(), "501 wait");

        let second = asked(&f.beat(LIVENESS_RECHECK_SECS).await);
        assert_eq!(second.len(), LIVENESS_BATCH);
        rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&second));
        assert_eq!(f.mp.live_count(), n - LIVENESS_BATCH);
        f.beat(1).await;
        rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&f.hashes[listed..]));
        f.beat(1).await;
        assert!(!f.hub.mempool_peer_check_pending(), "settled");
        assert_eq!(f.mp.live_count(), listed);
    }
}

/// Exactly half of the pool missing is still compared: the bound is more
/// than half. Txs below the feefilter count on neither side, because no
/// reply lists them.
#[tokio::test]
async fn reply_listing_half_of_the_pool_is_compared() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_BATCH, LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let n = 2 * LIVENESS_BATCH + 2;
    let mut f = Fan::with_low("mempool-liveness-half", n, 10).await;
    for again in [1, 0] {
        f.list(0..n / 2 - 1).await;
        let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
        assert!(asked(&msgs).is_empty(), "one short of half");
        assert_eq!(mempool_requests(&msgs), again);
    }
    let msgs = f.beat(LIVENESS_SWEEP_SECS - LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(mempool_requests(&msgs), 1);
    f.list(0..n / 2).await;
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(mempool_requests(&msgs), 1);
    f.list(0..n / 2).await;
    assert_eq!(
        asked(&f.beat(LIVENESS_REPLY_WAIT_SECS).await).len(),
        LIVENESS_BATCH
    );
}

/// Core judges its pool again when a reorg disconnects a block, and drops
/// txs this node keeps. Until this node is on the peer's new chain nothing
/// is removed; on it, a tx the peer dropped leaves after two `notfound`s
/// and one the peer kept stays.
#[tokio::test]
async fn tx_the_peer_dropped_in_a_reorg_leaves_once_the_new_chain_is_connected() {
    use rbitcoin_net::mempool_sync::LIVENESS_SWEEP_SECS;
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-reorg", 2);
    let dropped = pool_tx(coins[0]);
    let kept = pool_tx(coins[1]);
    let old = POOL_T0 - 10_000;
    load_pool(&dir, &hub, &[(&dropped, old), (&kept, old)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let fork = (
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time,
        hub.tip_height().unwrap(),
    );
    let mine = |prev, time, height, tag: u8| {
        rbitcoin_consensus::mine_regtest_paying(
            prev,
            time,
            height,
            bitcoin::ScriptBuf::from_bytes(vec![0x51, tag]),
            Vec::new(),
        )
    };
    let a1 = mine(fork.0, fork.1 + 1, fork.2 + 1, 0x51);
    let b1 = mine(fork.0, fork.1 + 2, fork.2 + 1, 0x52);
    let b2 = mine(b1.block_hash(), fork.1 + 3, fork.2 + 2, 0x52);
    hub.accept_block(a1.clone()).unwrap();

    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    p.note_best_known_with_work(b2.block_hash(), b2.header.work());
    let nf = inv(&[wtx(&dropped)]);
    ask_twice(&hub, &mp, &mut now, &p, &dropped, &[wtx(&kept)]).await;
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
    assert!(
        mp.contains(&dropped.compute_txid()),
        "still on the old chain"
    );

    hub.accept_branch(&[Arc::new(b1), Arc::new(b2.clone())])
        .unwrap();
    assert_eq!(hub.tip_hash(), Some(b2.block_hash()), "reorged");
    assert!(!hub.is_connected(&a1.block_hash()));
    now = POOL_T0 + LIVENESS_SWEEP_SECS;
    set_now(&mp, now);
    ask_twice(&hub, &mp, &mut now, &p, &dropped, &[wtx(&kept)]).await;
    rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
    assert!(!mp.contains(&dropped.compute_txid()), "left with the reorg");
    assert!(mp.contains(&kept.compute_txid()));
}

/// A local tx in isolated broadcast is not announced to anyone but the peers
/// the broadcast picks. The followed peer's reply cannot list it, and asking
/// for it would tell that peer the hash, so it is never asked. Neither is a
/// local tx no peer has requested yet: the peer missing it says nothing.
#[tokio::test]
async fn local_tx_the_peer_cannot_know_is_never_asked() {
    use rbitcoin_net::mempool_sync::LIVENESS_REPLY_WAIT_SECS;
    let (dir, hub, coins) = coin_hub("mempool-liveness-local", 3);
    let shown = pool_tx(coins[0]);
    let own = pool_tx(coins[1]);
    let unsent = pool_tx(coins[2]);
    load_pool(
        &dir,
        &hub,
        &[&shown, &own, &unsent].map(|t| (t, POOL_T0 - 10_000)),
        POOL_T0,
    );
    let mp = Arc::clone(hub.mempool().unwrap());
    mp.set_isolated_broadcast(true);
    mp.queue_isolated(own.compute_txid());
    mp.unbroadcast
        .lock()
        .unwrap()
        .live
        .insert(unsent.compute_txid());
    let mut now = POOL_T0;
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
    assert_eq!(now, POOL_T0 + LIVENESS_REPLY_WAIT_SECS);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&shown)]);
}

/// Core's pool, and so its `mempool` reply, holds at most
/// `peer_mempool_backlog_cap` txs. A peer that lists more gets no
/// comparison, so the hashes kept for one stay bounded, and the next request
/// decides again.
#[tokio::test]
async fn reply_listing_more_than_a_full_pool_is_not_compared() {
    use rbitcoin_net::mempool_sync::{LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS};
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-overfull", 1);
    let gone = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&gone, POOL_T0 - 10_000)], now);
    hub.set_peer_mempool_max_mb(1);
    let cap = hub.peer_mempool_backlog_cap() as u32;
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    for (listed, compared) in [(cap + 1, false), (cap, true)] {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(mempool_requests(&drain(&mut rx)), 1);
        on_inv(&hub, &out_tx, &mut follow, Some(&p), &inv(&reply(listed)))
            .await
            .unwrap();
        now += LIVENESS_REPLY_WAIT_SECS;
        set_now(&mp, now);
        drain(&mut rx);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(
            asked(&drain(&mut rx)).contains(&wtx(&gone)),
            compared,
            "{listed} listed"
        );
        now += LIVENESS_SWEEP_SECS - LIVENESS_REPLY_WAIT_SECS;
        set_now(&mp, now);
    }
}

/// A peer that answers the first ask with `notfound` and then stops
/// answering does not hold the check open: the unanswered second ask clears
/// the strike, nothing is removed, and the next `mempool` request goes out.
#[tokio::test]
async fn unanswered_second_ask_lets_the_next_request_out() {
    use rbitcoin_net::mempool_sync::{LIVENESS_REPLY_TIMEOUT_SECS, LIVENESS_SWEEP_SECS};
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-unanswered", 1);
    let gone = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&gone, POOL_T0 - 10_000)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    ask_twice(&hub, &mp, &mut now, &p, &gone, &[]).await;
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    now += LIVENESS_REPLY_TIMEOUT_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(asked(&drain(&mut rx)).is_empty(), "not asked again at once");
    assert_eq!(p.mempool_sync.liveness().strikes(), 0);
    assert!(mp.contains(&gone.compute_txid()));
    set_now(&mp, POOL_T0 + LIVENESS_SWEEP_SECS);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(mempool_requests(&drain(&mut rx)), 1);
}

/// A standard-sized spend of the regtest coinbase `prev` (50 BTC) that pays a
/// normal fee, so it passes admission.
fn client_tx(prev: bitcoin::OutPoint) -> bitcoin::Transaction {
    let mut tx = pool_tx(prev);
    let mut change = tx.output[0].clone();
    change.value = bitcoin::Amount::from_sat(50 * 100_000_000 - 3_000);
    tx.output.push(change);
    tx
}

/// A tx that left the pool and came back since the comparison is a new
/// entry the peer was never compared with. It is not asked while it waits
/// as a candidate or for its second ask, and a second `notfound` that was
/// already on its way does not remove it. An import that keeps the accept
/// time of the first entry makes no difference.
#[tokio::test]
async fn tx_resubmitted_since_the_comparison_is_left_alone() {
    use rbitcoin_net::mempool_sync::LIVENESS_RECHECK_SECS;
    for (case, second_ask_out, saved_time) in [
        ("struck", false, false),
        ("asked", true, false),
        ("struck-import", false, true),
        ("asked-import", true, true),
    ] {
        let mut now = POOL_T0;
        let (dir, hub, coins) = coin_hub(&format!("mempool-liveness-again-{case}"), 1);
        let tx = client_tx(coins[0]);
        let txid = tx.compute_txid();
        load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], now);
        let mp = Arc::clone(hub.mempool().unwrap());
        let peers = PeerHub::new();
        peers.set_mock_now(now);
        let p = connect_peer(&peers, 1);
        p.mark_handshake_complete();
        let mut follow = PeerFollowState::new();
        let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(asked(&drain(&mut rx)), vec![wtx(&tx)], "{case}: first ask");
        let nf = inv(&[wtx(&tx)]);
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
        now += LIVENESS_RECHECK_SECS;
        set_now(&mp, now);
        if second_ask_out {
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            assert_eq!(asked(&drain(&mut rx)), vec![wtx(&tx)], "{case}: second ask");
        }
        assert_eq!(mp.remove_expired_roots(&[txid]), 1);
        if saved_time {
            let (mp, tx) = (Arc::clone(&mp), tx.clone());
            tokio::task::spawn_blocking(move || {
                let _g = rbitcoin_net::reactor::BlockingRegion::enter();
                mp.import_tx(&tx, POOL_T0 - 10_000).map(drop)
            })
            .await
            .unwrap()
            .unwrap();
        } else {
            mp.broadcast_client_async(tx.clone()).await.unwrap();
        }
        if second_ask_out {
            rbitcoin_net::peer::on_notfound(&hub, Some(&p), &nf);
        } else {
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            assert!(asked(&drain(&mut rx)).is_empty(), "{case}: not asked");
        }
        assert!(mp.contains(&txid), "{case}: the new entry stays");
        assert_eq!(p.mempool_sync.liveness().strikes(), 0, "{case}");
    }
}

/// As above for a tx still queued behind the first batch.
#[tokio::test]
async fn candidate_resubmitted_before_its_ask_is_not_asked() {
    use rbitcoin_net::mempool_sync::{LIVENESS_BATCH, LIVENESS_REPLY_WAIT_SECS};
    let missing = LIVENESS_BATCH + 2;
    let listed = missing + 2;
    let mut f = Fan::new("mempool-liveness-again-queued", listed + missing).await;
    f.list(0..listed).await;
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(mempool_requests(&msgs), 1, "more than one getdata");
    f.list(0..listed).await;
    let first = asked(&f.beat(LIVENESS_REPLY_WAIT_SECS).await);
    assert_eq!(first.len(), LIVENESS_BATCH);
    let queued: Vec<[u8; 32]> = f.hashes[listed..]
        .iter()
        .filter(|h| !first.contains(h))
        .copied()
        .collect();
    assert_eq!(queued.len(), 2);
    let txid =
        f.mp.list_live_wtxids()
            .into_iter()
            .find(|(_, w)| w.to_byte_array() == queued[0])
            .unwrap()
            .0;
    f.mp.unbroadcast.lock().unwrap().live.insert(txid);
    rbitcoin_net::peer::on_notfound(&f.hub, Some(&f.p), &inv(&first));
    assert_eq!(asked(&f.beat(1).await), vec![queued[1]]);
}

/// A single tx from an Esplora or Electrum client is not in the unbroadcast
/// set and is not offered again after its first announcement, so one the
/// only peer does not hold is asked for like any other and leaves after two
/// `notfound`s.
#[tokio::test]
async fn client_tx_the_peer_does_not_hold_is_asked_and_leaves() {
    use rbitcoin_net::mempool_sync::LIVENESS_RECHECK_SECS;
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-client", 1);
    let tx = client_tx(coins[0]);
    load_pool(&dir, &hub, &[], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    mp.broadcast_client_async(tx.clone()).await.unwrap();
    now += 10;
    set_now(&mp, now);
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
    for round in ["first", "second"] {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(asked(&drain(&mut rx)), vec![wtx(&tx)], "{round} ask");
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&tx)]));
        now += LIVENESS_RECHECK_SECS;
        set_now(&mp, now);
    }
    assert!(!mp.contains(&tx.compute_txid()));
}

/// The peer delivers an asked tx that meanwhile left the pool and came back
/// as a private broadcast: the delivery ends that broadcast, as it does
/// without an open ask.
#[tokio::test]
async fn delivered_tx_ends_its_private_broadcast_while_an_ask_is_open() {
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-returned", 1);
    let tx = client_tx(coins[0]);
    let txid = tx.compute_txid();
    load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&tx)]);
    assert_eq!(mp.remove_expired_roots(&[txid]), 1);
    mp.set_isolated_broadcast(true);
    mp.accept_tx_from_async(tx.clone(), rbitcoin_net::TxOrigin::Local)
        .await
        .unwrap();
    assert_eq!(mp.next_isolated().await.0, txid);
    mp.isolated_sent(&txid, mp.isolated_turn(&txid).unwrap());
    assert!(mp.is_local_origin(&txid), "sent but not back yet");
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&p), &tx)
        .await
        .unwrap();
    assert!(!mp.is_local_origin(&txid));
    assert!(mp.contains(&txid));
}

/// Tx relay goes off while an ask is open: the answer was asked for, so the
/// peer is not punished for it. The same tx once more is unsolicited.
#[tokio::test]
async fn asked_tx_is_not_unsolicited_when_relay_goes_off() {
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-liveness-relay-off", 1);
    let tx = pool_tx(coins[0]);
    load_pool(&dir, &hub, &[(&tx, POOL_T0 - 10_000)], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = ask_unlisted(&hub, &mp, &mut now, &p, &mut follow).await;
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert_eq!(asked(&drain(&mut rx)), vec![wtx(&tx)]);
    mp.set_relay_enabled(false);
    for score in [0, rbitcoin_net::peer::BAN_SCORE_THRESHOLD] {
        rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&p), &tx)
            .await
            .unwrap();
        assert_eq!(follow.ban_score, score);
    }
}

impl Fan {
    /// Core reports the pool's changes from here on.
    fn reports_arrive(&self) {
        self.mp.core_reports.follow();
        self.mp.core_reports.set_live(true);
    }

    /// The reply lists the whole pool and the comparison ends.
    async fn compare_whole(&mut self) {
        use rbitcoin_net::mempool_sync::LIVENESS_REPLY_WAIT_SECS;
        self.list(0..self.hashes.len()).await;
        assert!(self.beat(LIVENESS_REPLY_WAIT_SECS).await.is_empty());
        assert!(self.beat(1).await.is_empty());
        assert!(!self.hub.mempool_peer_check_pending(), "checked");
    }
}

/// While Core reports removals, a comparison needs a reason: a gap in the
/// reports, at the earliest [`LIVENESS_SWEEP_SECS`] after the last one and
/// once for several gaps, or a day without any. Once the reports stop, the
/// comparisons repeat.
///
/// [`LIVENESS_SWEEP_SECS`]: rbitcoin_net::mempool_sync::LIVENESS_SWEEP_SECS
#[tokio::test]
async fn reported_pool_is_compared_after_a_gap_and_once_a_day() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_IDLE_SWEEP_SECS, LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let compared = LIVENESS_REPLY_WAIT_SECS + 1;
    let mut f = Fan::new("mempool-reports-gap", 3).await;
    f.reports_arrive();
    f.compare_whole().await;
    assert!(f.beat(LIVENESS_SWEEP_SECS).await.is_empty(), "no reason");

    f.mp.core_reports.note_gap();
    assert_eq!(mempool_requests(&f.beat(1).await), 1, "after a gap");
    f.compare_whole().await;
    f.mp.core_reports.note_gap();
    f.mp.core_reports.note_gap();
    let left = LIVENESS_SWEEP_SECS - compared;
    assert!(f.beat(left - 1).await.is_empty(), "the least gap holds");
    assert_eq!(mempool_requests(&f.beat(1).await), 1, "one for two gaps");
    f.compare_whole().await;

    let left = LIVENESS_IDLE_SWEEP_SECS - compared;
    assert!(f.beat(left - 1).await.is_empty(), "less than a day");
    assert_eq!(mempool_requests(&f.beat(1).await), 1, "a day");
    f.compare_whole().await;

    f.mp.core_reports.set_live(false);
    let left = LIVENESS_SWEEP_SECS - compared;
    assert_eq!(mempool_requests(&f.beat(left).await), 1, "reports stopped");
}

/// A gap during a comparison is not covered by it: another one follows.
#[tokio::test]
async fn gap_during_a_comparison_brings_one_more() {
    use rbitcoin_net::mempool_sync::LIVENESS_SWEEP_SECS;
    let mut f = Fan::new("mempool-reports-gap-open", 3).await;
    f.reports_arrive();
    f.mp.core_reports.note_gap();
    f.compare_whole().await;
    assert_eq!(mempool_requests(&f.beat(LIVENESS_SWEEP_SECS).await), 1);
    f.compare_whole().await;
    assert!(f.beat(LIVENESS_SWEEP_SECS).await.is_empty());
}

/// A comparison that did not run to its end is repeated although Core
/// reports removals: a partial reply, and an ask the peer did not answer.
#[tokio::test]
async fn unfinished_comparison_is_repeated_while_reports_arrive() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_BATCH, LIVENESS_IDLE_SWEEP_SECS, LIVENESS_REPLY_TIMEOUT_SECS,
        LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let n = 2 * LIVENESS_BATCH + 2;
    let mut f = Fan::new("mempool-reports-unfinished", n).await;
    f.reports_arrive();
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(mempool_requests(&msgs), 1, "once more at once");
    assert!(f.beat(LIVENESS_REPLY_WAIT_SECS).await.is_empty(), "partial");
    let left = LIVENESS_SWEEP_SECS - LIVENESS_REPLY_WAIT_SECS;
    assert_eq!(mempool_requests(&f.beat(left).await), 1, "after a part");

    f.list(0..n - 1).await;
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(asked(&msgs), vec![f.hashes[n - 1]]);
    assert!(f.beat(LIVENESS_REPLY_TIMEOUT_SECS).await.is_empty());
    let left = left - LIVENESS_REPLY_TIMEOUT_SECS;
    assert_eq!(mempool_requests(&f.beat(left).await), 1, "after silence");

    // A part again after a comparison that ran to its end, with no gap.
    f.compare_whole().await;
    assert_eq!(mempool_requests(&f.beat(LIVENESS_IDLE_SWEEP_SECS).await), 1);
    assert!(f.beat(LIVENESS_REPLY_WAIT_SECS).await.is_empty(), "partial");
    let left = LIVENESS_SWEEP_SECS - LIVENESS_REPLY_WAIT_SECS;
    assert_eq!(mempool_requests(&f.beat(left).await), 1, "after a part");
}

/// With a follower the least gap between two comparisons holds across
/// sessions, and a session that begins within it compares once it is over.
#[tokio::test]
async fn reconnecting_peer_does_not_repeat_the_comparison() {
    use rbitcoin_net::mempool_sync::{LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS};
    let mut f = Fan::new("mempool-reports-reconnect", 3).await;
    f.reports_arrive();
    f.compare_whole().await;
    f._peers = PeerHub::new();
    f._peers.set_mock_now(f.now);
    f.p = connect_peer(&f._peers, 1);
    f.p.mark_handshake_complete();
    f.follow = PeerFollowState::new();
    assert_eq!(
        mempool_requests(&f.beat(0).await),
        1,
        "the request to fetch"
    );
    // Nothing listed: a comparison now would ask for the whole pool.
    let left = LIVENESS_SWEEP_SECS - 1;
    assert!(f.beat(left - 1).await.is_empty(), "compared a moment ago");
    assert_eq!(mempool_requests(&f.beat(1).await), 1);
    f.list(1..3).await;
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(asked(&msgs), vec![f.hashes[0]]);
}

/// A session that ends while the list is requested again has compared
/// nothing: the next one goes on at once, also with a follower.
#[tokio::test]
async fn reconnect_between_repeated_list_requests_goes_on_at_once() {
    use rbitcoin_net::mempool_sync::{LIVENESS_BATCH, LIVENESS_QUIET_SECS};
    let listed = LIVENESS_BATCH + 2;
    let n = listed + LIVENESS_BATCH + 1;
    let mut f = Fan::new("mempool-relist-reconnect", n).await;
    f.reports_arrive();
    f.list(0..listed).await;
    assert_eq!(mempool_requests(&f.beat(LIVENESS_QUIET_SECS).await), 1);
    f._peers = PeerHub::new();
    f._peers.set_mock_now(f.now);
    f.p = connect_peer(&f._peers, 1);
    f.p.mark_handshake_complete();
    f.follow = PeerFollowState::new();
    assert_eq!(mempool_requests(&f.beat(0).await), 1);
    f.list(0..n - 1).await;
    let msgs = f.beat(LIVENESS_QUIET_SECS).await;
    assert_eq!(asked(&msgs), vec![f.hashes[n - 1]]);
}

/// Core may refuse a tx this node's client sent, and reports nothing then.
/// One it has not reported after [`UNREPORTED_ASK_SECS`] is asked for and
/// leaves after two `notfound`s. A reported one is not asked, one this node
/// is still broadcasting waits another turn, and without reports nothing is
/// asked between two comparisons.
///
/// [`UNREPORTED_ASK_SECS`]: rbitcoin_net::mempool_sync::UNREPORTED_ASK_SECS
#[tokio::test]
async fn client_tx_core_never_reported_is_asked_and_leaves() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS, UNREPORTED_ASK_SECS,
    };
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-reports-client", 3);
    let txs = [0, 1, 2].map(|i| client_tx(coins[i]));
    let [refused, reported, unsent] = txs.each_ref();
    load_pool(&dir, &hub, &[], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    mp.core_reports.follow();
    mp.core_reports.set_live(true);
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    for wait in [LIVENESS_REPLY_WAIT_SECS, 1] {
        now += wait;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
    }
    assert_eq!(mempool_requests(&drain(&mut rx)), 1, "one comparison");

    for tx in &txs {
        mp.broadcast_client_async(tx.clone()).await.unwrap();
    }
    mp.core_reports.note_reported(&reported.compute_txid());
    let unsent_txid = unsent.compute_txid();
    mp.unbroadcast.lock().unwrap().live.insert(unsent_txid);
    now += UNREPORTED_ASK_SECS - 1;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    assert!(
        asked(&drain(&mut rx)).is_empty(),
        "Core may still report it"
    );
    now += 1;
    set_now(&mp, now);
    for round in ["first", "second"] {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(asked(&drain(&mut rx)), vec![wtx(refused)], "{round} ask");
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(refused)]));
        now += LIVENESS_RECHECK_SECS;
        set_now(&mp, now);
    }
    assert!(!mp.contains(&refused.compute_txid()));
    assert!(mp.contains(&reported.compute_txid()));
    assert!(mp.contains(&unsent_txid));

    // The broadcast is over, and its next turn comes.
    mp.unbroadcast.lock().unwrap().live.remove(&unsent_txid);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    now += UNREPORTED_ASK_SECS - 2 * LIVENESS_RECHECK_SECS;
    set_now(&mp, now);
    heartbeat(&hub, &out_tx, &mut follow, &p).await;
    let msgs = drain(&mut rx);
    assert_eq!(asked(&msgs), vec![wtx(unsent)]);
    assert_eq!(mempool_requests(&msgs), 0, "no comparison for it");
}

/// A comparison leaves out a tx this node is still broadcasting. The tx keeps
/// waiting for a report: Core may refuse it once it is sent.
#[tokio::test]
async fn tx_broadcast_across_a_comparison_is_still_asked_for() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS, UNREPORTED_ASK_SECS,
    };
    let mut now = POOL_T0;
    let (dir, hub, coins) = coin_hub("mempool-reports-broadcast", 1);
    let own = client_tx(coins[0]);
    let txid = own.compute_txid();
    load_pool(&dir, &hub, &[], now);
    let mp = Arc::clone(hub.mempool().unwrap());
    mp.core_reports.follow();
    mp.core_reports.set_live(true);
    mp.broadcast_client_async(own.clone()).await.unwrap();
    mp.unbroadcast.lock().unwrap().live.insert(txid);
    let peers = PeerHub::new();
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let mut follow = PeerFollowState::new();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    for wait in [1, LIVENESS_REPLY_WAIT_SECS, 1] {
        now += wait;
        set_now(&mp, now);
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
    }
    assert!(!hub.mempool_peer_check_pending(), "compared");
    assert!(asked(&drain(&mut rx)).is_empty(), "still broadcasting");

    mp.unbroadcast.lock().unwrap().live.remove(&txid);
    now = POOL_T0 + UNREPORTED_ASK_SECS;
    set_now(&mp, now);
    for round in ["first", "second"] {
        heartbeat(&hub, &out_tx, &mut follow, &p).await;
        assert_eq!(asked(&drain(&mut rx)), vec![wtx(&own)], "{round} ask");
        rbitcoin_net::peer::on_notfound(&hub, Some(&p), &inv(&[wtx(&own)]));
        now += LIVENESS_RECHECK_SECS;
        set_now(&mp, now);
    }
    assert!(!mp.contains(&txid));
}

/// Only a tx that did not come from a peer waits for a report, and only
/// while it is pooled.
#[tokio::test]
async fn only_a_pooled_tx_from_this_node_waits_for_a_report() {
    let (dir, hub, coins) = coin_hub("mempool-reports-waiting", 2);
    let own = client_tx(coins[0]);
    let relayed = client_tx(coins[1]);
    load_pool(&dir, &hub, &[], POOL_T0);
    let mp = Arc::clone(hub.mempool().unwrap());
    mp.core_reports.follow();
    let peers = PeerHub::new();
    peers.set_mock_now(POOL_T0);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let (out_tx, _rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = PeerFollowState::new();
    rbitcoin_net::peer::on_tx(&hub, &out_tx, &mut follow, Some(&p), &relayed)
        .await
        .unwrap();
    assert!(mp.contains(&relayed.compute_txid()));
    assert_eq!(mp.core_reports.waiting(), 0);
    mp.broadcast_client_async(own.clone()).await.unwrap();
    assert_eq!(mp.core_reports.waiting(), 1);
    assert_eq!(mp.remove_expired_roots(&[own.compute_txid()]), 1);
    assert_eq!(mp.core_reports.waiting(), 0);
}

/// The asks for unreported txs are no comparison: a loaded pool the peer
/// answered only in part, twice, stays unchecked after them.
#[tokio::test]
async fn asks_for_unreported_txs_do_not_end_the_wait_for_a_comparison() {
    use rbitcoin_net::mempool_sync::{
        LIVENESS_BATCH, LIVENESS_REPLY_WAIT_SECS, LIVENESS_SWEEP_SECS,
    };
    let mut f = Fan::new("mempool-reports-readiness", 2 * LIVENESS_BATCH + 2).await;
    f.reports_arrive();
    let own = f.mp.list_live_wtxids()[0];
    f.mp.core_reports
        .note_taken(own.0, POOL_T0 - LIVENESS_SWEEP_SECS);
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(mempool_requests(&msgs), 1);
    let msgs = f.beat(LIVENESS_REPLY_WAIT_SECS).await;
    assert_eq!(asked(&msgs), vec![own.1.to_byte_array()], "partial reply");
    rbitcoin_net::peer::on_tx(
        &f.hub,
        &f.out_tx,
        &mut f.follow,
        Some(&f.p),
        &f.mp.get_tx(&own.0).unwrap(),
    )
    .await
    .unwrap();
    f.beat(1).await;
    f.beat(1).await;
    assert_eq!(f.p.mempool_sync.liveness().outstanding(), 0);
    assert!(f.hub.mempool_peer_check_pending(), "still unchecked");
}
