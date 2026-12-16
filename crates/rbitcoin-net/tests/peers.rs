use bitcoin::hashes::Hash;
use bitcoin::p2p::address::{AddrV2Message, Address};
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use bitcoin::p2p::message_network::VersionMessage;
use bitcoin::p2p::ServiceFlags;
use bitcoin::{BlockHash, Txid, Wtxid};
pub use rbitcoin_net::peers::*;
use rbitcoin_net::send_queue::PeerOutRx;
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

use std::net::Ipv4Addr;

fn ver(ua: &str) -> VersionMessage {
    VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS | ServiceFlags::P2P_V2,
        timestamp: 0,
        receiver: Address::new(
            &SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
            ServiceFlags::NONE,
        ),
        sender: Address::new(
            &SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2),
            ServiceFlags::NONE,
        ),
        nonce: 1,
        user_agent: ua.into(),
        start_height: 0,
        relay: true,
    }
}

/// `can_serve_blocks` is true for NETWORK alone and for NETWORK_LIMITED
/// alone. Witness-only is not a block peer. Deleting either side fails.
#[test]
fn can_serve_blocks_network_or_limited() {
    let hub = PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let mut msg = ver("serve");
    msg.services = ServiceFlags::NETWORK;
    let peer = hub.register(addr, addr, &msg, false, PeerConnType::OutboundFullRelay);
    assert!(peer.can_serve_blocks());
    msg.services = ServiceFlags::NETWORK_LIMITED;
    let limited = hub.register(addr, addr, &msg, false, PeerConnType::OutboundFullRelay);
    assert!(limited.can_serve_blocks());
    msg.services = ServiceFlags::WITNESS;
    let witness = hub.register(addr, addr, &msg, false, PeerConnType::OutboundFullRelay);
    assert!(!witness.can_serve_blocks());
}

#[test]
fn pending_sendcmpct_from_u8_maps_wire_payload() {
    assert_eq!(PendingSendCmpct::from_u8(0), PendingSendCmpct::None);
    assert_eq!(PendingSendCmpct::from_u8(1), PendingSendCmpct::Lb);
    assert_eq!(PendingSendCmpct::from_u8(2), PendingSendCmpct::Hb);
    assert_eq!(PendingSendCmpct::from_u8(3), PendingSendCmpct::None);
    assert_eq!(PendingSendCmpct::from_u8(255), PendingSendCmpct::None);
    assert_eq!(PendingSendCmpct::None as u8, 0);
    assert_eq!(PendingSendCmpct::Lb as u8, 1);
    assert_eq!(PendingSendCmpct::Hb as u8, 2);
}

#[test]
fn trying_connection_log_is_p2p_not_v1() {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(25, 0, 0, 1)), 8333);
    assert_eq!(
        trying_connection_log(PeerConnType::OutboundFullRelay, addr),
        "trying connection (outbound-full-relay) to 25.0.0.1:8333"
    );
    assert_eq!(
        trying_connection_log(PeerConnType::AddrFetch, addr),
        "trying connection (addr-fetch) to 25.0.0.1:8333"
    );
}

#[test]
fn snapshot_hides_fin_completed_keeps_connecting() {
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let local = std::net::TcpStream::connect(addr).unwrap();
    let (far, _) = listener.accept().unwrap();
    drop(far);
    let _ = local.shutdown(std::net::Shutdown::Both);

    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let connecting = hub.register_connecting(a, a, true, PeerConnType::Inbound);
    connecting.attach_tcp_shutdown(local.try_clone().unwrap());
    assert_eq!(
        hub.snapshot().len(),
        1,
        "connecting peer stays in getpeerinfo during v2 handshake"
    );

    let done = hub.register(a, a, &ver("/rbitcoin:test/"), false, PeerConnType::Inbound);
    assert_eq!(
        done.sent_feefilter_sat_kvb(),
        -1,
        "registration has not sent a feefilter"
    );
    done.attach_tcp_shutdown(local);
    assert!(
        hub.snapshot().iter().all(|p| p.id != done.id),
        "completed FIN'd peer must not appear in getpeerinfo"
    );
    connecting.request_disconnect();
    assert!(
        hub.snapshot().iter().all(|p| p.id != connecting.id),
        "stopped connecting peer is omitted"
    );
}

/// The handshake swap keeps the peer id, and the provisional row never
/// relayed a tx. A mempool locked during the swap must leave no orphan erase
/// queued for that id: an orphan the handshaken peer sends next stays parked.
#[test]
fn handshake_swap_leaves_no_orphan_erase_queued() {
    use crate::Admit;
    use rbitcoin_net::tx_relay::{MempoolHub, TxOrigin};
    use rbitcoin_net::NetAddr;

    let (store_dir, mp_dir) = (crate::tx_relay::tmp(), crate::tx_relay::tmp());
    let q = rbitcoin_query::Query::open_or_create_tiny(&store_dir).unwrap();
    let mp = MempoolHub::open(&mp_dir, Arc::new(q)).unwrap();
    mp.set_relay_enabled(true);
    let hub = PeerHub::new();
    hub.attach_mempool(&mp);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1)), 8333);
    let net = NetAddr::Ip(addr);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let connecting =
        hub.register_connecting_net(addr, net, bind, false, PeerConnType::OutboundFullRelay);
    let counters = connecting.open_socket().counters();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();

    // Hold `rbtc-off-pool` so a queued erase cannot run before the orphan parks.
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let held = rt.spawn(rbitcoin_net::reactor::off_pool(move || {
        started_tx.send(()).unwrap();
        let _ = release_rx.recv();
    }));
    started_rx.recv().unwrap();

    let writing = mp.lock_write();
    let swap_hub = Arc::clone(&hub);
    let peer = rt
        .block_on(rt.spawn(async move {
            swap_hub.register_handshaken_net(
                &connecting,
                PeerEndpoint {
                    addr,
                    net,
                    addrbind: NetAddr::from_socket(bind),
                },
                &ver("/a/"),
                PeerConnType::OutboundFullRelay,
                counters,
            )
        }))
        .expect("handshake task")
        .expect("endpoint is not banned");
    drop(writing);
    let err = mp
        .admit_from(
            &crate::tx_relay::parked_orphan_tx(),
            TxOrigin::Relay(Some(peer.id)),
        )
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_net::AcceptError::Orphaned { .. }),
        "{err}"
    );
    release_tx.send(()).unwrap();
    rt.block_on(held).expect("off-pool hold");
    rt.block_on(rbitcoin_net::reactor::off_pool(|| ()));
    assert_eq!(mp.orphan_count(), 1);
    let _ = std::fs::remove_dir_all(&mp_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

fn net_bytes(recv: u64, sent: u64) -> rbitcoin_net::net_totals::NetBytes {
    rbitcoin_net::net_totals::NetBytes { recv, sent }
}

/// Counted halves of a test socket. Reads return zeros and writes go
/// nowhere.
type Halves = (
    rbitcoin_net::net_totals::CountRead<tokio::io::Repeat>,
    rbitcoin_net::net_totals::CountWrite<tokio::io::Sink>,
);

fn halves(counters: rbitcoin_net::CountersHandle) -> Halves {
    counters.wrap(tokio::io::repeat(0), tokio::io::sink())
}

/// Reads `recv` bytes and writes `sent` bytes through `halves`.
fn move_bytes(rt: &tokio::runtime::Runtime, halves: &mut Halves, recv: usize, sent: usize) {
    rt.block_on(async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (read, write) = halves;
        read.read_exact(&mut vec![0u8; recv]).await.unwrap();
        write.write_all(&vec![0u8; sent]).await.unwrap();
    })
}

fn current_thread_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// The byte totals must not drop when a peer disconnects. Prometheus
/// `increase()` treats a drop as a counter reset.
#[test]
fn byte_totals_keep_bytes_of_disconnected_peers() {
    use rbitcoin_net::NetAddr;

    let rt = current_thread_rt();
    let hub = PeerHub::new();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);

    let a_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1)), 8333);
    let a_net = NetAddr::Ip(a_addr);
    let connecting =
        hub.register_connecting_net(a_addr, a_net, bind, false, PeerConnType::OutboundFullRelay);
    let a_counters_handle = connecting.open_socket();
    let a_counters = a_counters_handle.counters();
    let mut a_halves = halves(a_counters_handle);
    move_bytes(&rt, &mut a_halves, 300, 200);
    let a = hub
        .register_handshaken_net(
            &connecting,
            PeerEndpoint {
                addr: a_addr,
                net: a_net,
                addrbind: NetAddr::from_socket(bind),
            },
            &ver("/a/"),
            PeerConnType::OutboundFullRelay,
            a_counters,
        )
        .expect("endpoint is not banned");
    assert_eq!(
        hub.byte_totals(),
        net_bytes(300, 200),
        "handshake bytes are counted once"
    );
    move_bytes(&rt, &mut a_halves, 1_000, 500);

    let b = hold_session(
        &hub,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2)), 8333),
    );
    let mut b_halves = halves(b.open_socket());
    move_bytes(&rt, &mut b_halves, 40, 30);
    assert_eq!(hub.byte_totals(), net_bytes(1_340, 730));

    hub.unregister(a.id);
    assert_eq!(
        hub.byte_totals(),
        net_bytes(1_340, 730),
        "totals keep a disconnected peer's bytes"
    );

    // `disconnect_id` removes a peer that is still handshaking, but its task
    // can still use the socket. Those bytes must count.
    move_bytes(&rt, &mut a_halves, 7, 3);
    assert_eq!(hub.byte_totals(), net_bytes(1_347, 733));

    hub.unregister(b.id);
    assert_eq!(
        hub.byte_totals(),
        net_bytes(1_347, 733),
        "totals keep all bytes after the last peer disconnects"
    );

    drop((connecting, a, a_halves, b, b_halves));
    assert_eq!(
        hub.byte_totals(),
        net_bytes(1_347, 733),
        "totals keep a socket's bytes after its counters are dropped"
    );
}

/// `totals()` sweeps all closed sockets in one call. A second call changes
/// nothing.
#[test]
fn net_totals_sweep_closed_sockets_once() {
    let rt = current_thread_rt();
    let net_totals = rbitcoin_net::net_totals::NetTotals::new(Arc::default());
    let mut sockets = [(); 4].map(|_| halves(net_totals.open_socket()));
    for (i, socket) in sockets.iter_mut().enumerate() {
        move_bytes(&rt, socket, 10 << i, 1 << i);
    }
    let [c0, c1, c2, c3] = sockets;
    drop((c0, c1, c3));
    assert_eq!(net_totals.open_sockets(), 4, "not swept before a read");

    assert_eq!(net_totals.totals(), net_bytes(150, 15));
    assert_eq!(net_totals.open_sockets(), 1, "only the open socket stays");
    assert_eq!(net_totals.totals(), net_bytes(150, 15));
    assert_eq!(net_totals.open_sockets(), 1);

    drop(c2);
    assert_eq!(net_totals.totals(), net_bytes(150, 15));
    assert_eq!(net_totals.open_sockets(), 0);
}

/// `open_socket()` also sweeps closed sockets.
#[test]
fn net_totals_open_socket_sweeps_closed_sockets() {
    let rt = current_thread_rt();
    let net_totals = rbitcoin_net::net_totals::NetTotals::new(Arc::default());
    let mut sockets = [(); 3].map(|_| halves(net_totals.open_socket()));
    for socket in &mut sockets {
        move_bytes(&rt, socket, 5, 2);
    }
    drop(sockets);
    assert_eq!(net_totals.open_sockets(), 3);

    let mut socket = halves(net_totals.open_socket());
    assert_eq!(
        net_totals.open_sockets(),
        1,
        "`open_socket` swept the closed sockets"
    );
    move_bytes(&rt, &mut socket, 1, 1);
    assert_eq!(net_totals.totals(), net_bytes(16, 7));
}

/// A socket stays open while either adapter holds its counters. Bytes
/// counted after the other adapter is dropped still reach the totals.
#[test]
fn net_totals_count_bytes_of_a_kept_adapter() {
    use tokio::io::AsyncReadExt;

    let rt = current_thread_rt();
    let net_totals = rbitcoin_net::net_totals::NetTotals::new(Arc::default());
    let (mut reader, writer) = halves(net_totals.open_socket());
    drop(writer);

    let mut buf = [0u8; 24];
    rt.block_on(reader.read_exact(&mut buf)).unwrap();
    assert_eq!(net_totals.totals(), net_bytes(24, 0));
    assert_eq!(
        net_totals.open_sockets(),
        1,
        "an adapter still holds the counters"
    );

    rt.block_on(reader.read_exact(&mut buf)).unwrap();
    drop(reader);
    assert_eq!(net_totals.totals(), net_bytes(48, 0));
    assert_eq!(net_totals.open_sockets(), 0);
}

/// A reader task and a writer task on different threads count every byte.
#[test]
fn net_totals_count_reads_and_writes_on_two_threads() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let net_totals = rbitcoin_net::net_totals::NetTotals::new(Arc::default());
    let counters_handle = net_totals.open_socket();
    let counters = counters_handle.counters();
    let (mut read, mut write) = halves(counters_handle);
    rt.block_on(async {
        let reader = tokio::spawn(async move {
            for _ in 0..1_000 {
                read.read_exact(&mut [0u8; 7]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        let writer = tokio::spawn(async move {
            for _ in 0..1_000 {
                write.write_all(&[0u8; 5]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        reader.await.unwrap();
        writer.await.unwrap();
    });
    assert_eq!((counters.recv(), counters.sent()), (7_000, 5_000));
    drop(counters);
    assert_eq!(net_totals.totals(), net_bytes(7_000, 5_000));
    assert_eq!(net_totals.open_sockets(), 0);
}

#[test]
fn disconnect_id_shuts_down_tcp_so_far_side_sees_eof() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    for disconnect_first in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut local = std::net::TcpStream::connect(addr).unwrap();
        let (mut far, _) = listener.accept().unwrap();
        far.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();

        let hub = PeerHub::new();
        let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
        let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
        let p = hub.register(
            a,
            b,
            &ver("/rbitcoin:0.1.0(testnode0)/"),
            false,
            PeerConnType::OutboundFullRelay,
        );
        let killer = local.try_clone().unwrap();
        if disconnect_first {
            assert!(hub.disconnect_id(0));
        }
        p.attach_tcp_shutdown(killer);
        if !disconnect_first {
            assert!(hub.disconnect_id(0));
        }

        let start = Instant::now();
        let mut buf = [0u8; 1];
        let n = far.read(&mut buf);
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "far side must observe close promptly, took {:?}",
            start.elapsed()
        );
        match n {
            Ok(0) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::UnexpectedEof
                ) => {}
            other => panic!("expected EOF/reset after disconnect_id, got {other:?}"),
        }
        let _ = local.write(&[1]);
    }
}

#[test]
fn connecting_peer_v2_timeout_log_before_transport() {
    rbitcoin_log::capture_logs(true);
    let hub = PeerHub::new();
    hub.set_peer_timeout_secs(3);
    hub.set_mock_now(1_700_000_000);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let p = hub.register_connecting(a, a, true, PeerConnType::Inbound);
    assert!(!p.handshake_complete());
    hub.set_mock_now(1_700_000_002);
    assert!(!p.stop.load(Ordering::SeqCst), "still inside peertimeout");
    hub.set_mock_now(1_700_000_003);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        p.stop.load(Ordering::SeqCst),
        "peertimeout must disconnect pre-verack"
    );
    assert!(
        hub.get(p.id).is_none(),
        "timed-out connecting peer is dropped"
    );
    assert!(
        logs.iter()
            .any(|(_, m)| m.contains("v2 handshake timed out, disconnecting peer=0")),
        "expected a native v2 handshake timeout, got {logs:?}"
    );
}

#[test]
fn p2p_timeouts_v2_logs_all_three_connecting_peer_ids() {
    rbitcoin_log::capture_logs(true);
    let hub = PeerHub::new();
    hub.set_peer_timeout_secs(3);
    hub.set_mock_now(1_700_000_000);
    let addr = |p| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), p);
    let peers: Vec<_> = (1..=3)
        .map(|p| {
            let s = hub.register_connecting(addr(p), addr(p), true, PeerConnType::Inbound);
            s.mark_v2_transport_ready();
            s
        })
        .collect();
    assert_eq!(peers.iter().map(|p| p.id).collect::<Vec<_>>(), [0, 1, 2]);
    hub.set_mock_now(1_700_000_003);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let got: Vec<u64> = logs
        .iter()
        .filter_map(|(_, m)| {
            [0u64, 1, 2].into_iter().find(|id| {
                m.contains(&format!(
                    "version handshake timeout, disconnecting peer={id}"
                ))
            })
        })
        .collect();
    assert_eq!(
        got,
        vec![0, 1, 2],
        "timeout needles before TCP close, id order, got {logs:?}"
    );
}

#[test]
fn handshake_timeout_tick_logs_when_stop_already_set() {
    rbitcoin_log::capture_logs(true);
    let hub = PeerHub::new();
    hub.set_peer_timeout_secs(3);
    hub.set_mock_now(1_700_000_000);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let p = hub.register_connecting(a, a, true, PeerConnType::Inbound);
    p.mark_v2_transport_ready();
    p.request_disconnect();
    let _ = rbitcoin_log::take_logs();
    hub.mock_now.store(1_700_000_003, Ordering::Release);
    let policy = rbitcoin_net::peer::HandshakePolicy {
        hub: None,
        peers: Some(&hub),
        session: Some(p.as_ref()),
        conn_type: PeerConnType::Inbound,
    };
    let err = rbitcoin_net::peer::fail_if_handshake_timed_out(&policy);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        matches!(err, Err(rbitcoin_net::error::NetError::Timeout)),
        "got {err:?}"
    );
    assert!(
        logs.iter()
            .any(|(_, m)| m.contains("version handshake timeout, disconnecting peer=0")),
        "pre-verack ping vs mocktime must still log the needle, got {logs:?}"
    );
}

/// One PeerHub while peers come and go: compact high-bandwidth
/// selection and its evictions, compact fill slots, per-peer block and
/// header marks, the single initial headers-sync peer, and each peer's
/// announced-wtxid set.
#[allow(clippy::cognitive_complexity)] // one hub, many peer-state arms
#[test]
fn peerhub_hb_select() {
    let hub = PeerHub::new();
    let join = |port: u16, inbound: bool| {
        let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        let conn = if inbound {
            PeerConnType::Inbound
        } else {
            PeerConnType::OutboundFullRelay
        };
        hub.register(a, a, &ver("/rbitcoin:0.1.0(testnode0)/"), inbound, conn)
    };
    let hb = |p: &LivePeer| p.hb_to.load(Ordering::Relaxed);
    let pending = |p: &LivePeer| p.pending_sendcmpct.load(Ordering::Relaxed);
    let sendcmpct = |rx: &mut PeerOutRx| match rx.try_recv().expect("sendcmpct").expect_msg() {
        NetworkMessage::SendCmpct(sc) => {
            assert_eq!(sc.version, 2);
            sc.send_compact
        }
        other => panic!("expected sendcmpct, got {other:?}"),
    };

    // An unknown id is ignored. A lone outbound is selected first.
    hub.maybe_select_hb(9_999);
    let out = join(18444, false);
    hub.maybe_select_hb(out.id);
    assert!(hb(&out));

    // Without a writer the HB choice waits as pending; with one it goes
    // out as sendcmpct at once.
    let a = join(18445, true);
    hub.maybe_select_hb(a.id);
    hub.maybe_select_hb(a.id);
    assert!(hb(&a));
    assert_eq!(pending(&a), PendingSendCmpct::Hb as u8);
    let b = join(18446, true);
    let (_, mut b_rx) = b.open_out();
    hub.maybe_select_hb(b.id);
    assert!(hb(&b) && sendcmpct(&mut b_rx));
    assert_eq!(pending(&b), 0);

    // A third inbound evicts the oldest inbound and keeps the lone
    // outbound. The evicted peer's LB choice waits as pending.
    let c = join(18447, true);
    hub.maybe_select_hb(c.id);
    assert!(hb(&out) && hb(&b) && hb(&c));
    assert!(
        !hb(&a),
        "lone outbound stays; first inbound is the eviction"
    );
    assert_eq!(pending(&a), PendingSendCmpct::Lb as u8);

    // Re-selecting b refreshes it (Core LRU), so the next inbound evicts c.
    hub.maybe_select_hb(b.id);
    let d = join(18448, true);
    hub.maybe_select_hb(d.id);
    assert!(hb(&b), "re-selected inbound stays HB");
    assert!(!hb(&c), "oldest unrefreshed inbound is evicted");
    assert!(hb(&d));

    // d leaves. Its slot is free, so e does not evict a live HB peer.
    hub.unregister(d.id);
    let e = join(18449, true);
    hub.maybe_select_hb(e.id);
    assert!(hb(&out) && hb(&b) && hb(&e));

    // The outbound leaves too. With no outbound the oldest HB peer, b,
    // is evicted, and its writer gets sendcmpct LB.
    hub.unregister(out.id);
    let f = join(18450, true);
    hub.maybe_select_hb(f.id);
    let g = join(18451, true);
    hub.maybe_select_hb(g.id);
    assert!(!hb(&b) && !sendcmpct(&mut b_rx));
    assert_eq!(pending(&b), 0);
    assert!(hb(&e) && hb(&f) && hb(&g));

    // Two compact fill slots per block. A release frees one; a peer that
    // leaves releases its slot.
    let blk = BlockHash::from_byte_array([0x11; 32]);
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(!hub.try_cmpct_fill_slot(blk, true));
    hub.release_cmpct_fill(blk, true);
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(!hub.try_cmpct_fill_slot(blk, true));
    hub.release_cmpct_fill(blk, true);
    hub.release_cmpct_fill(blk, true);
    let blk = BlockHash::from_byte_array([0x22; 32]);
    assert!(g.try_cmpct_fill(blk));
    hub.unregister(g.id);
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(!hub.try_cmpct_fill_slot(blk, true));

    // A block e sent is not announced back to e, once. Header marks.
    let blk = BlockHash::from_byte_array([0xab; 32]);
    assert!(!e.take_block_from_peer(&blk));
    e.note_block_from_peer(blk);
    assert!(e.take_block_from_peer(&blk));
    assert!(!e.take_block_from_peer(&blk));
    assert!(e.try_ask_headers_for_inv());
    assert!(!e.try_ask_headers_for_inv());
    e.note_best_header_sent(blk);
    e.note_best_known(blk);
    assert_eq!(e.header_marks(), (Some(blk), Some(blk)));
    assert!(e.advertises_network());

    // With an old tip only one peer runs initial headers sync. Inv adds
    // at most one extra getheaders peer per hash. When the sync peer
    // leaves, another may start.
    let now = 1_700_000_000;
    let genesis_time = 1_231_006_505;
    assert!(hub.try_start_headers_sync(&a, now, genesis_time));
    assert!(a.is_sync_started());
    assert!(!hub.try_start_headers_sync(&c, now, genesis_time));
    assert!(!c.is_sync_started());
    let (h1, h2) = (
        BlockHash::from_byte_array([1u8; 32]),
        BlockHash::from_byte_array([2u8; 32]),
    );
    assert!(hub.should_getheaders_for_inv(&a, h1));
    assert!(hub.should_getheaders_for_inv(&c, h1));
    assert!(!hub.should_getheaders_for_inv(&f, h1));
    assert!(hub.should_getheaders_for_inv(&f, h2));
    // Releasing an older pre-sync claim on a hash must not clear a newer peer's
    // claim on the same hash after an intervening hash replaced it (ABA).
    let p_a = join(18452, true);
    let p_b = join(18453, true);
    let p_c = join(18454, true);
    let p_d = join(18455, true);
    let h_x = BlockHash::from_byte_array([3u8; 32]);
    let h_y = BlockHash::from_byte_array([4u8; 32]);
    let rbitcoin_net::peers::InvHeadersGrant::PreSyncClaim(claim_a) =
        hub.grant_inv_headers_sync(&p_a, h_x)
    else {
        panic!("first pre-sync peer must claim h_x");
    };
    assert!(hub.should_getheaders_for_inv(&p_b, h_y));
    assert!(hub.should_getheaders_for_inv(&p_c, h_x));
    hub.release_inv_headers_sync(&p_a, h_x, claim_a);
    assert!(!p_a
        .inv_asked_headers
        .load(std::sync::atomic::Ordering::Relaxed));
    assert!(
        !hub.should_getheaders_for_inv(&p_d, h_x),
        "releasing an older claim must not clear p_c's claim on h_x"
    );
    hub.unregister(p_a.id);
    hub.unregister(p_b.id);
    hub.unregister(p_c.id);
    hub.unregister(p_d.id);
    hub.unregister(a.id);
    assert!(!a.is_sync_started());
    assert!(hub.try_start_headers_sync(&c, now, genesis_time));

    // Announced txs are per peer, by the hash the INV carried, and roll the
    // oldest at the cap.
    let tx_n = |i: u32| {
        let mut t = [0u8; 32];
        t[..4].copy_from_slice(&i.to_le_bytes());
        let mut w = t;
        w[31] = 1;
        (Txid::from_byte_array(t), Wtxid::from_byte_array(w))
    };
    let txid_inv = |i: u32| Inventory::Transaction(tx_n(i).0);
    e.note_announced_tx(tx_n(0).0, tx_n(0).1);
    assert!(e.has_announced(&txid_inv(0)));
    assert!(e.has_announced(&Inventory::WitnessTransaction(tx_n(0).0)));
    assert!(
        !e.has_announced(&Inventory::WTx(tx_n(0).1)),
        "a peer without wtxidrelay was sent the txid"
    );
    assert!(!e.has_announced(&txid_inv(1)));
    assert!(!f.has_announced(&txid_inv(0)));
    for i in 1..=50_000 {
        e.note_announced_tx(tx_n(i).0, tx_n(i).1);
    }
    assert!(!e.has_announced(&txid_inv(0)));
    assert!(e.has_announced(&txid_inv(1)));
    assert!(e.has_announced(&txid_inv(50_000)));
}

#[test]
fn session_heartbeat_replaces_stalled_headers_sync_peer_only_with_another_preferred() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let outbound = hub.register(
        a,
        a,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let wall = hub.now_secs();
    let start = wall.saturating_sub(16 * 60);
    assert!(hub.try_start_headers_sync(&outbound, start, start));
    hub.on_session_heartbeat();
    assert!(
        !outbound.stop.load(Ordering::SeqCst),
        "must not disconnect the only preferred download peer"
    );
    assert!(outbound.is_sync_started());

    // An addnode / --connect peer is `manual`. Core counts it as a
    // preferred download peer, so the stalled sync peer can go.
    let _manual = hub.register(b, b, &ver("/rbitcoin:0.1.0/"), false, PeerConnType::Manual);
    hub.on_session_heartbeat();
    assert!(
        outbound.stop.load(Ordering::SeqCst),
        "a live manual peer must let the stalled headers-sync peer be replaced"
    );
}

#[test]
fn noban_headers_timeout_clears_awaiting_so_a_new_getheaders_can_send() {
    pin_noban_headers_timeout_keep(true);
    pin_noban_headers_timeout_keep(false);
}

fn pin_noban_headers_timeout_keep(via_cidr: bool) {
    let hub = PeerHub::new();
    if via_cidr {
        let mut t = rbitcoin_net::NetPermTable::default();
        t.whitelist
            .push(rbitcoin_net::parse_whitelist("noban@127.0.0.1").unwrap());
        hub.set_net_perms(t);
    } else {
        hub.set_noban(true);
    }
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let inbound = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let _outbound = hub.register(
        b,
        b,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    if via_cidr {
        assert!(!hub.is_noban(), "CIDR noban must not set hub --trusted");
        assert!(inbound.session_noban());
    }
    let now = 1_700_000_000u64;
    let best = 1_231_006_505u64;
    assert!(hub.try_start_headers_sync(&inbound, now, best));
    inbound.note_awaiting_headers();
    assert!(inbound.is_awaiting_headers());
    let deadline = rbitcoin_net::chain::headers_download_timeout_secs(now, best);
    hub.set_mock_now(deadline + 1);
    assert!(
        !inbound.stop.load(Ordering::SeqCst),
        "noban stall must keep the TCP session (via_cidr={via_cidr})"
    );
    assert!(
        !inbound.is_sync_started(),
        "noban timeout must end the stalling sync (via_cidr={via_cidr})"
    );
    assert!(
        !inbound.is_awaiting_headers(),
        "in-flight getheaders must be released so a replacement can send"
    );
    assert!(
        hub.try_start_headers_sync(&inbound, deadline + 1, best),
        "after timeout another getheaders start must be allowed"
    );
}

/// The session, `flush_tx_invs`, and `force_announce_txid` update one
/// peer's INV count and sequence from different threads. No count is lost
/// and the sequence ends at the highest value any of them noted. Parking
/// cannot force these windows, so this pin races the calls instead.
#[test]
fn concurrent_tx_inv_updates_keep_every_count_and_the_max_sequence() {
    const THREADS: u64 = 8;
    const ITERS: u64 = 20_000;
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let peer = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let start = std::sync::Barrier::new(THREADS as usize);
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (peer, start) = (&peer, &start);
            s.spawn(move || {
                start.wait();
                for i in 0..ITERS {
                    peer.count_tx_inv_to_send();
                    peer.note_tx_inv_seq_at_least(2 + i * THREADS + t);
                }
            });
        }
    });
    let info = peer.snapshot(0);
    assert_eq!(
        u64::from(info.inv_to_send),
        THREADS * ITERS,
        "every count survives"
    );
    assert_eq!(
        info.last_inv_sequence,
        2 + (ITERS - 1) * THREADS + (THREADS - 1),
        "the sequence ends at the highest value noted"
    );
}

/// Two sessions' heartbeats can time out one noban headers sync at once.
/// Both read the sync as started under the `live` read guard, then park on
/// the CIDR table in their noban check, which this test holds. The slot is
/// released once, so a new sync can start.
///
/// Linux only: the test waits until `/proc` shows each heartbeat asleep in
/// the kernel, which before the table lock it never is.
#[cfg(target_os = "linux")]
#[test]
fn concurrent_noban_headers_timeouts_release_the_slot_once() {
    let hub = PeerHub::new();
    let mut t = rbitcoin_net::NetPermTable::default();
    t.whitelist
        .push(rbitcoin_net::parse_whitelist("noban@127.0.0.1").unwrap());
    hub.set_net_perms(t);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let inbound = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let _outbound = hub.register(
        b,
        b,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let now = 1_700_000_000u64;
    let best = 1_231_006_505u64;
    assert!(hub.try_start_headers_sync(&inbound, now, best));
    assert_eq!(hub.headers_sync_peers.load(Ordering::Relaxed), 1);
    let deadline = rbitcoin_net::chain::headers_download_timeout_secs(now, best);
    let hub = &hub;
    std::thread::scope(|s| {
        let perms = hub.net_perms.lock().unwrap();
        let heartbeats: Vec<_> = (0..2)
            .map(|_| {
                let (tx, rx) = std::sync::mpsc::channel();
                let heartbeat = s.spawn(move || {
                    tx.send(std::fs::read_link("/proc/thread-self").unwrap())
                        .unwrap();
                    hub.check_headers_sync_timeouts(deadline + 1);
                });
                (heartbeat, rx.recv().unwrap())
            })
            .collect();
        for (_, task) in &heartbeats {
            wait_until_asleep(task);
        }
        drop(perms);
        for (heartbeat, _) in heartbeats {
            heartbeat.join().unwrap();
        }
    });
    assert_eq!(
        hub.headers_sync_peers.load(Ordering::Relaxed),
        0,
        "one started sync must release its slot once"
    );
    assert!(
        hub.try_start_headers_sync(&inbound, deadline + 1, best),
        "the released slot must let a new headers sync start"
    );
}

/// A heartbeat that read an expired deadline, then parked on the CIDR table,
/// must not end a sync that started after it read. The test stands in for the
/// heartbeat that timed the sync out and for the peer restarting its sync,
/// then lets the parked heartbeat run.
///
/// Linux only, as above.
#[cfg(target_os = "linux")]
#[test]
fn parked_noban_headers_timeout_leaves_a_restarted_sync_alone() {
    let hub = PeerHub::new();
    let mut t = rbitcoin_net::NetPermTable::default();
    t.whitelist
        .push(rbitcoin_net::parse_whitelist("noban@127.0.0.1").unwrap());
    hub.set_net_perms(t);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let inbound = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let _outbound = hub.register(
        b,
        b,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let now = 1_700_000_000u64;
    let best = 1_231_006_505u64;
    assert!(hub.try_start_headers_sync(&inbound, now, best));
    let deadline = rbitcoin_net::chain::headers_download_timeout_secs(now, best);
    let restarted = rbitcoin_net::chain::headers_download_timeout_secs(deadline + 1, best);
    let hub = &hub;
    let inbound = &inbound;
    std::thread::scope(|s| {
        let perms = hub.net_perms.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let heartbeat = s.spawn(move || {
            tx.send(std::fs::read_link("/proc/thread-self").unwrap())
                .unwrap();
            hub.check_headers_sync_timeouts(deadline + 1);
        });
        wait_until_asleep(&rx.recv().unwrap());
        assert!(hub.end_headers_sync(inbound));
        assert!(hub.try_start_headers_sync(inbound, deadline + 1, best));
        inbound.note_awaiting_headers();
        drop(perms);
        heartbeat.join().unwrap();
    });
    assert!(
        inbound.is_sync_started(),
        "a stale timeout ended the restarted sync"
    );
    assert_eq!(
        inbound.headers_sync_timeout.load(Ordering::Relaxed),
        restarted
    );
    assert!(inbound.is_awaiting_headers());
    assert_eq!(hub.headers_sync_peers.load(Ordering::Relaxed), 1);
}

/// Wait until the thread at `/proc/<task>` is asleep (`S`), with a deadline.
#[cfg(target_os = "linux")]
pub(crate) fn wait_until_asleep(task: &std::path::Path) {
    let stat = std::path::Path::new("/proc").join(task).join("stat");
    let t0 = std::time::Instant::now();
    loop {
        let line = std::fs::read_to_string(&stat).unwrap();
        // The state follows the parenthesized command name.
        let state = line.rsplit_once(") ").map(|(_, rest)| &rest[..1]);
        if state == Some("S") {
            return;
        }
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(10),
            "{} never parked: {line}",
            stat.display()
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[test]
fn snapshot_permissions_are_cidr_table_not_hub_noban() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    hub.register(
        a,
        bind,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    hub.set_noban(true);
    assert!(
        hub.snapshot()[0].permissions.is_empty(),
        "hub --trusted is a DoS bypass, not getpeerinfo.permissions"
    );
    let mut t = rbitcoin_net::NetPermTable::default();
    t.whitelist
        .push(rbitcoin_net::parse_whitelist("noban,out@127.0.0.1").unwrap());
    hub.set_net_perms(t);
    assert_eq!(hub.snapshot()[0].permissions, ["noban", "download"]);
}

#[test]
fn cidr_noban_is_per_peer_not_hub_wide() {
    let hub = PeerHub::new();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let local = hub.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444),
        bind,
        &ver("/rbitcoin:0.1.0/"),
        true,
        PeerConnType::Inbound,
    );
    let other = hub.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 18444),
        bind,
        &ver("/rbitcoin:0.1.0/"),
        true,
        PeerConnType::Inbound,
    );
    let mut t = rbitcoin_net::NetPermTable::default();
    t.whitelist
        .push(rbitcoin_net::parse_whitelist("noban@127.0.0.1").unwrap());
    hub.set_net_perms(t);
    assert!(!hub.is_noban(), "a CIDR grant must not set hub --trusted");
    assert!(local.session_noban());
    assert!(
        !other.session_noban(),
        "non-matching inbound must not inherit CIDR noban"
    );
    hub.set_noban(true);
    assert!(
        other.session_noban(),
        "operator --trusted still covers every session"
    );
}

#[test]
fn trust_peer_addnode_refused() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    let trusted: SocketAddr = "192.0.2.1:8333".parse().unwrap();
    hub.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(trusted)), None);
    let other: SocketAddr = "192.0.2.2:8333".parse().unwrap();
    let err = hub.addnode(other, "add").unwrap_err();
    assert!(err.contains("trust-peer"), "{err}");
    assert!(err.contains("192.0.2.1:8333"), "{err}");
    assert!(take_dials(&mut rx).is_empty());
    hub.addnode(trusted, "add").unwrap();
    assert_eq!(take_dials(&mut rx).len(), 1);
    let err = hub
        .addconnection(other, PeerConnType::OutboundFullRelay)
        .unwrap_err();
    assert!(err.contains("192.0.2.1:8333"), "{err}");
    let err = hub
        .addnode_host("192.0.2.9:8333", "onetry", 8333)
        .unwrap_err();
    assert!(err.contains("trust-peer"), "{err}");
    hub.addnode_host("192.0.2.1:8333", "onetry", 8333).unwrap();
    hub.set_trust_peer(None, Some("seed.example:8333".into()));
    let err = hub.addnode(other, "remove").unwrap_err();
    assert!(err.contains("seed.example:8333"), "{err}");
    hub.addnode_host("seed.example:8333", "add", 8333).unwrap();
    let err = hub.addnode_host("other.example", "add", 8333).unwrap_err();
    assert!(err.contains("seed.example:8333"), "{err}");
}

/// A hostname trust peer allows the socket it resolves to, and no other socket.
#[test]
fn trust_peer_resolved_host_is_dialable() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_trust_peer(None, Some("localhost:8333".into()));
    hub.set_connect_hosts(vec!["localhost:8333".into()], 8333);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "resolved trust host must dial: {got:?}");
    assert!(
        matches!(got[0].target, DialTarget::Socket(addr) if addr.ip().is_loopback() && addr.port() == 8333),
        "{got:?}"
    );
    let other: SocketAddr = "192.0.2.9:8333".parse().unwrap();
    let err = hub
        .dial_manual_target(DialTarget::Socket(other))
        .unwrap_err();
    assert!(err.contains("localhost:8333"), "{err}");
    assert!(take_dials(&mut rx).is_empty());
}

/// Relay on: the trusted session is not a BIP152 high-bandwidth peer.
/// The same helper still selects a session when the mode is off.
#[test]
fn trust_peer_skips_high_bandwidth() {
    use rbitcoin_net::peer::{maybe_select_hb_if_relay, note_accepted_hb};

    let (_dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled("trust-hb");
    let addr: SocketAddr = "1.2.3.4:8333".parse().unwrap();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let join = |hub: &Arc<PeerHub>| {
        hub.register(
            addr,
            bind,
            &ver("/rbitcoin:0.1.0/"),
            false,
            PeerConnType::OutboundFullRelay,
        )
    };

    let trusted_hub = PeerHub::new();
    trusted_hub.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(addr)), None);
    let trusted = join(&trusted_hub);
    maybe_select_hb_if_relay(&chain, Some(&trusted));
    note_accepted_hb(true, &Some((Arc::clone(&trusted_hub), trusted.id)));
    assert!(
        !trusted.hb_to.load(Ordering::Relaxed),
        "trusted session stays low-bandwidth"
    );
    assert!(!trusted_hub
        .hb_selected
        .lock()
        .unwrap()
        .contains(&trusted.id));

    let open = PeerHub::new();
    let peer = join(&open);
    maybe_select_hb_if_relay(&chain, Some(&peer));
    assert!(
        peer.hb_to.load(Ordering::Relaxed),
        "flag off still selects high-bandwidth"
    );
}

/// A fresh tip with transaction relay still off has an empty pool and is
/// not receiving the transactions a compact block would need. Selection
/// waits for that relay bit. `-blocksonly` never selects.
#[test]
fn hb_selects_when_tx_relay_starts() {
    use rbitcoin_net::peer::maybe_select_hb_if_relay;

    let (dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-before-relay");
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&chain.query),
    )
    .unwrap();
    assert!(chain.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    assert!(chain.in_ibd(), "regtest genesis is older than 24h");
    assert!(!mp.relay_enabled());

    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let join = |hub: &Arc<PeerHub>, addr: SocketAddr| {
        hub.register(
            addr,
            bind,
            &ver("/rbitcoin:0.1.0/"),
            true,
            PeerConnType::Inbound,
        )
    };
    let during = PeerHub::new();
    let ibd_peer = join(&during, "1.2.3.4:8333".parse().unwrap());
    maybe_select_hb_if_relay(&chain, Some(&ibd_peer));
    assert!(
        !ibd_peer.hb_to.load(Ordering::Relaxed),
        "IBD must not select a high-bandwidth peer"
    );

    chain.finished_ibd.store(true, Ordering::Release);
    assert!(!chain.in_ibd());
    assert!(
        !mp.relay_enabled(),
        "peer tx relay stays off through the pack"
    );
    maybe_select_hb_if_relay(&chain, Some(&ibd_peer));
    assert!(
        !ibd_peer.hb_to.load(Ordering::Relaxed),
        "a fresh tip does not select high-bandwidth while tx relay is off"
    );
    mp.set_relay_enabled(true);
    maybe_select_hb_if_relay(&chain, Some(&ibd_peer));
    assert!(
        ibd_peer.hb_to.load(Ordering::Relaxed),
        "tx relay selects a high-bandwidth peer"
    );

    chain.set_blocks_only(true);
    let quiet = PeerHub::new();
    let blocked = join(&quiet, "1.2.3.5:8333".parse().unwrap());
    maybe_select_hb_if_relay(&chain, Some(&blocked));
    assert!(
        !blocked.hb_to.load(Ordering::Relaxed),
        "blocksonly must not select a high-bandwidth peer"
    );
}

/// Compact getdata follows transaction relay. A hub with no mempool already
/// asks during IBD. `-blocksonly` never does.
#[test]
fn compact_getdata_follows_tx_relay() {
    use rbitcoin_net::peer::getdata_use_compact;

    let (dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-getdata");
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&chain.query),
    )
    .unwrap();
    assert!(chain.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    assert!(chain.in_ibd());
    assert!(!mp.relay_enabled());
    assert!(!getdata_use_compact(&chain, 2), "IBD asks for a full block");
    assert!(!getdata_use_compact(&chain, 1));

    chain.finished_ibd.store(true, Ordering::Release);
    assert!(!chain.in_ibd());
    assert!(
        !getdata_use_compact(&chain, 2),
        "a fresh tip asks for a full block while tx relay is off"
    );
    mp.set_relay_enabled(true);
    assert!(
        getdata_use_compact(&chain, 2),
        "tx relay asks for a compact block"
    );
    assert!(
        !getdata_use_compact(&chain, 1),
        "compact v1 is not a getdata request"
    );
    chain.set_blocks_only(true);
    assert!(
        !getdata_use_compact(&chain, 2),
        "blocksonly keeps a full-block getdata"
    );

    let (_bare_dir, bare) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-getdata-bare");
    assert!(bare.in_ibd());
    assert!(
        getdata_use_compact(&bare, 2),
        "a hub with no mempool already uses compact getdata"
    );
}

/// After the scripthash pack the index is in tip mode. The block that
/// leaves IBD turns transaction relay on, sends the fee filter, and selects
/// the peer. During the pack (direct mode) that block does neither. A stale
/// accept and `-blocksonly` do not select.
#[tokio::test]
async fn leaving_ibd_starts_tx_relay_and_high_bandwidth_in_tip_mode() {
    use rbitcoin_net::chain::AcceptOutcome;
    use rbitcoin_net::peer::accept_received_from_peer;

    let (dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-leaving");
    chain.ensure_genesis().unwrap();
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&chain.query),
    )
    .unwrap();
    assert!(chain.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    assert!(chain.in_ibd());
    assert!(!mp.relay_enabled());

    let peers = PeerHub::new();
    let peer = peers.register(
        "1.2.3.4:8333".parse().unwrap(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let (_, mut out_rx) = peer.open_out();
    let now = chain.clock.now_secs() as u32;
    let block = rbitcoin_consensus::mine_empty_regtest(chain.tip_hash().unwrap(), now, 1);
    let got = accept_received_from_peer(&chain, block, Some(&peer))
        .await
        .expect("fresh tip connects");
    assert!(matches!(got, AcceptOutcome::Accepted { .. }));
    assert!(!chain.in_ibd());
    assert!(
        mp.relay_enabled(),
        "a tip-mode block that leaves IBD enables tx relay"
    );
    assert!(
        peer.hb_to.load(Ordering::Relaxed),
        "that peer is high-bandwidth once relay is on"
    );
    assert!(
        mp.take_fee_backfill_due(),
        "the relay edge owes fee-history preload"
    );
    let mut saw_fee = false;
    while let Ok(out) = out_rx.try_recv() {
        if matches!(out.expect_msg(), NetworkMessage::FeeFilter(_)) {
            saw_fee = true;
        }
    }
    assert!(saw_fee, "the relay edge sends one fee filter");

    let (dir_direct, direct) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-leaving-direct");
    direct.ensure_genesis().unwrap();
    direct
        .query
        .enter_direct_index_mode()
        .expect("direct mode is the pack");
    let direct_mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir_direct.path().join("mp"),
        std::sync::Arc::clone(&direct.query),
    )
    .unwrap();
    assert!(direct
        .attach_mempool(std::sync::Arc::clone(&direct_mp))
        .is_ok());
    let direct_peers = PeerHub::new();
    let direct_peer = direct_peers.register(
        "1.2.3.7:8333".parse().unwrap(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let direct_now = direct.clock.now_secs() as u32;
    let direct_block =
        rbitcoin_consensus::mine_empty_regtest(direct.tip_hash().unwrap(), direct_now, 1);
    accept_received_from_peer(&direct, direct_block, Some(&direct_peer))
        .await
        .expect("pack-window tip connects");
    assert!(!direct.in_ibd());
    assert!(
        !direct_mp.relay_enabled(),
        "the pack does not enable tx relay"
    );
    assert!(!direct_peer.hb_to.load(Ordering::Relaxed));
    assert!(!direct_mp.take_fee_backfill_due());

    let (dir_old, old) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-leaving-stale");
    old.ensure_genesis().unwrap();
    let old_mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir_old.path().join("mp"),
        std::sync::Arc::clone(&old.query),
    )
    .unwrap();
    assert!(old.attach_mempool(std::sync::Arc::clone(&old_mp)).is_ok());
    let old_peers = PeerHub::new();
    let old_peer = old_peers.register(
        "1.2.3.5:8333".parse().unwrap(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let stale = old.clock.now_secs() as u32 - 2 * 24 * 3600;
    let stale_block = rbitcoin_consensus::mine_empty_regtest(old.tip_hash().unwrap(), stale, 1);
    accept_received_from_peer(&old, stale_block, Some(&old_peer))
        .await
        .expect("stale tip connects");
    assert!(old.in_ibd());
    assert!(!old_peer.hb_to.load(Ordering::Relaxed));
    assert!(!old_mp.relay_enabled());

    let (dir_bo, bo) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-leaving-bo");
    bo.ensure_genesis().unwrap();
    bo.set_blocks_only(true);
    let bo_mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir_bo.path().join("mp"),
        std::sync::Arc::clone(&bo.query),
    )
    .unwrap();
    assert!(bo.attach_mempool(std::sync::Arc::clone(&bo_mp)).is_ok());
    let bo_peers = PeerHub::new();
    let bo_peer = bo_peers.register(
        "1.2.3.6:8333".parse().unwrap(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let bo_now = bo.clock.now_secs() as u32;
    let bo_block = rbitcoin_consensus::mine_empty_regtest(bo.tip_hash().unwrap(), bo_now, 1);
    accept_received_from_peer(&bo, bo_block, Some(&bo_peer))
        .await
        .expect("blocksonly tip connects");
    assert!(!bo.in_ibd());
    assert!(
        !bo_peer.hb_to.load(Ordering::Relaxed),
        "blocksonly does not select a high-bandwidth peer"
    );
    assert!(!bo_mp.relay_enabled());
    assert!(!bo_mp.pool_maintained());
}

fn hold_session(hub: &Arc<PeerHub>, addr: SocketAddr) -> Arc<LivePeer> {
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    hub.register(
        addr,
        bind,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    )
}

fn dial_socket(req: &DialRequest) -> SocketAddr {
    match req.target {
        DialTarget::Socket(addr) => addr,
        DialTarget::Domain { ref host, port } => panic!("expected a socket, got {host}:{port}"),
    }
}

/// `--trust-peer seed.example` keeps one socket. A later answer disconnects
/// the previous one and `addnode` of that socket fails.
#[test]
fn trust_peer_resolve_replaces_socket() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_trust_peer(None, Some("seed.example:8333".into()));
    hub.set_connect_hosts(vec!["seed.example:8333".into()], 8333);
    let first: SocketAddr = "1.2.3.4:8333".parse().unwrap();
    let second: SocketAddr = "5.6.7.8:8333".parse().unwrap();
    assert!(
        !rbitcoin_net::netaddr::clearnet_unroutable(second.ip()),
        "replacement address must not be an unroutable-gossip address"
    );
    let generation = std::cell::Cell::new(0u8);
    let resolve = |host: &str| {
        assert!(host.contains("seed.example"), "resolver saw {host}");
        let addr = if generation.get() == 0 { first } else { second };
        Ok(DialTarget::Socket(addr))
    };
    hub.redial_remembered_with(resolve);
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "first resolution dials once: {got:?}");
    assert_eq!(dial_socket(&got[0]), first);

    let old = hold_session(&hub, first);
    generation.set(1);
    hub.redial_remembered_with(resolve);
    assert!(
        hub.get(old.id)
            .is_some_and(|p| p.stop.load(Ordering::Relaxed)),
        "previous trust socket is disconnecting; the row stays until its session returns"
    );
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "new socket is dialed: {got:?}");
    assert_eq!(dial_socket(&got[0]), second);
    let err = hub.addnode(first, "add").unwrap_err();
    assert!(err.contains("seed.example"), "{err}");

    let live = hold_session(&hub, second);
    hub.redial_remembered_with(resolve);
    assert!(hub.get(live.id).is_some(), "same socket stays up");
    assert!(
        take_dials(&mut rx).is_empty(),
        "a live resolution opens no second session"
    );
}

/// `--connect` hostnames replace one socket each. A shared socket stays
/// while any current name still uses it. An IP literal is not re-resolved.
#[test]
fn connect_resolve_replaces_socket() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_connect_hosts(vec!["a.example:8333".into(), "b.example:8333".into()], 8333);
    let literal: SocketAddr = "8.8.8.8:8333".parse().unwrap();
    hub.set_connect_addrs(vec![rbitcoin_net::NetAddr::Ip(literal)]);
    let shared: SocketAddr = "1.2.3.4:8333".parse().unwrap();
    let moved: SocketAddr = "5.6.7.8:8333".parse().unwrap();
    let phase = std::cell::Cell::new(0u8);
    let asked = std::cell::RefCell::new(Vec::new());
    let resolve = |host: &str| {
        asked.borrow_mut().push(host.to_string());
        let addr = if host.starts_with("a.") {
            if phase.get() == 0 {
                shared
            } else {
                moved
            }
        } else if host.starts_with("b.") {
            if phase.get() < 2 {
                shared
            } else {
                moved
            }
        } else {
            panic!("resolved an address that is not a connect hostname: {host}");
        };
        Ok(DialTarget::Socket(addr))
    };
    hub.redial_remembered_with(resolve);
    assert!(
        asked.borrow().iter().all(|h| !h.contains("8.8.8.8")),
        "an IP literal is not re-resolved: {:?}",
        asked.borrow()
    );
    let got = take_dials(&mut rx);
    let ips: Vec<SocketAddr> = got.iter().map(dial_socket).collect();
    assert!(ips.contains(&shared), "{ips:?}");
    assert!(ips.contains(&literal), "{ips:?}");

    let shared_peer = hold_session(&hub, shared);
    let literal_peer = hold_session(&hub, literal);
    phase.set(1);
    hub.redial_remembered_with(resolve);
    assert!(
        hub.get(shared_peer.id).is_some(),
        "a socket still used by b.example stays connected"
    );
    assert!(
        hub.get(literal_peer.id).is_some(),
        "the other connect peer stays"
    );
    let got = take_dials(&mut rx);
    assert!(
        got.iter().any(|d| dial_socket(d) == moved),
        "a.example dials its new socket: {got:?}"
    );

    let moved_peer = hold_session(&hub, moved);
    phase.set(2);
    hub.redial_remembered_with(resolve);
    assert!(
        hub.get(shared_peer.id)
            .is_some_and(|p| p.stop.load(Ordering::Relaxed)),
        "the shared socket is disconnecting once neither name still uses it"
    );
    assert!(hub.get(literal_peer.id).is_some());
    assert!(
        hub.get(moved_peer.id).is_some(),
        "resolving to the live socket opens no second session"
    );
    assert!(
        take_dials(&mut rx).iter().all(|d| dial_socket(d) != moved),
        "no second dial to the live socket"
    );
}

#[test]
fn addnode_unknown_command() {
    let hub = PeerHub::new();
    let (tx, _rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let err = hub.addnode(a, "nope").unwrap_err();
    assert!(err.contains("unknown addnode command"), "{err}");
}

#[test]
fn addnode_net_without_a_dialer_errors() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    for cmd in ["add", "onetry", "remove"] {
        let err = hub.addnode(a, cmd).unwrap_err();
        assert!(err.contains("no dialer"), "{cmd}: {err}");
    }
    assert!(
        hub.added
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "a refused add must not be remembered"
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.redial_remembered();
    assert!(
        take_dials(&mut rx).is_empty(),
        "a refused add must not stay on the redial list"
    );
}

fn take_dials(rx: &mut mpsc::UnboundedReceiver<DialRequest>) -> Vec<DialRequest> {
    let mut out = Vec::new();
    while let Ok(req) = rx.try_recv() {
        out.push(req);
    }
    out
}

#[test]
fn parse_peer_addr_localhost_and_default_port() {
    let with_port = parse_peer_addr_with_port("localhost:18444", None).expect("localhost:port");
    assert!(with_port.is_ipv4());
    assert_eq!(with_port.port(), 18444);
    let bare = parse_peer_addr_with_port("localhost", Some(18444)).expect("localhost default");
    assert!(bare.is_ipv4());
    assert_eq!(bare.port(), 18444);
    let lit = "127.0.0.1:18444".parse::<SocketAddr>().unwrap();
    assert_eq!(
        parse_peer_addr_with_port("127.0.0.1:18444", None).unwrap(),
        lit
    );
    assert!(parse_peer_addr_with_port("not-a-real-host.invalid", Some(18444)).is_err());
}

#[test]
fn bare_i2p_manual_targets_use_zero_without_changing_other_default_ports() {
    use rbitcoin_net::NetAddr;

    let i2p = NetAddr::I2p {
        dest: [29; 32],
        port: 0,
    };
    let host = i2p.host_str();
    let expected = DialTarget::from_net(i2p);
    for command in ["add", "onetry"] {
        let hub = PeerHub::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        hub.set_dialer(tx);
        hub.addnode_host(&host, command, 18444).unwrap();
        let got = take_dials(&mut rx);
        assert_eq!(got.len(), 1, "addnode {command} queues the I2P target");
        assert_eq!(
            got[0].target, expected,
            "addnode {command} uses I2P port zero"
        );
        drop(got);
        hub.redial_remembered();
        let retried = take_dials(&mut rx);
        if command == "add" {
            assert_eq!(retried.len(), 1, "addnode add remains remembered");
            assert_eq!(
                retried[0].target, expected,
                "remembered redial keeps port zero"
            );
        } else {
            assert!(retried.is_empty(), "onetry is not remembered");
        }
    }

    let pinned = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    pinned.set_dialer(tx);
    pinned.set_trust_peer(Some(i2p), None);
    for spec in [host.clone(), i2p.to_string()] {
        pinned.addnode_host(&spec, "onetry", 18444).unwrap();
        let dial = take_dials(&mut rx);
        assert_eq!(dial.len(), 1, "the pinned I2P spelling is allowed: {spec}");
        assert_eq!(dial[0].target, expected);
        drop(dial);
    }
    let foreign = NetAddr::I2p {
        dest: [28; 32],
        port: 0,
    };
    for spec in [foreign.host_str(), format!("{host}:8333")] {
        assert!(pinned.addnode_host(&spec, "onetry", 18444).is_err());
        assert!(take_dials(&mut rx).is_empty());
    }

    let hub = PeerHub::new();
    assert_eq!(
        hub.host_dial_target(&host).unwrap(),
        expected,
        "no network default is needed for I2P"
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_connect_hosts(vec![host.clone()], 18444);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "a bare remembered --connect target dials");
    assert_eq!(got[0].target, expected);
    assert_eq!(
        hub.host_dial_target(&host).unwrap(),
        expected,
        "the Bitcoin default does not replace I2P port zero"
    );
    assert_eq!(
        hub.host_dial_target(&format!("{host}:8333")).unwrap(),
        DialTarget::Domain {
            host: host.clone(),
            port: 8333
        },
        "an explicit nonzero I2P port is left for the native dialer to reject"
    );

    hub.set_proxies(rbitcoin_net::NetProxies {
        dialer: rbitcoin_net::Dialer::socks("127.0.0.1:9050".parse().unwrap(), true),
        i2p_sam: None,
    });
    let onion = NetAddr::Onion {
        pk: [30; 32],
        port: 18444,
    };
    assert_eq!(
        hub.host_dial_target(&onion.host_str()).unwrap(),
        DialTarget::from_net(onion),
        "Tor keeps the Bitcoin default port"
    );
    assert_eq!(
        hub.host_dial_target("1.1.1.1").unwrap(),
        DialTarget::Socket("1.1.1.1:18444".parse().unwrap()),
        "TCP keeps the Bitcoin default port"
    );
    assert_eq!(
        hub.host_dial_target("i2p-port-control.invalid").unwrap(),
        DialTarget::Domain {
            host: "i2p-port-control.invalid".into(),
            port: 18444
        },
        "proxied DNS keeps the Bitcoin default port"
    );
}

#[test]
fn addnode_add_keeps_unresolved_host_for_redial() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.addnode_host("not-a-real-host.invalid", "add", 18444)
        .expect("unresolved add is remembered");
    assert!(take_dials(&mut rx).is_empty());
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9);
    hub.redial_remembered_with(|_| Ok(DialTarget::Socket(addr)));
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "later resolve must dial: {got:?}");
    assert!(matches!(got[0].target, DialTarget::Socket(a) if a == addr));
    assert!(hub
        .addnode_host("not-a-real-host.invalid", "onetry", 18444)
        .is_err());
}

#[test]
fn redial_same_endpoint_in_addnode_and_connect_dials_once() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.addnode_host("127.0.0.1:18444", "add", 18444).unwrap();
    assert_eq!(take_dials(&mut rx).len(), 1);
    hub.set_connect_hosts(vec!["127.0.0.1:18444".into()], 18444);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(
        got.len(),
        1,
        "addnode and --connect of one endpoint share one dial per pass: {got:?}"
    );
    assert!(matches!(got[0].typ, PeerConnType::Manual));

    // A --connect host on its own redials as `manual` too (Core `-connect`).
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_connect_hosts(vec!["127.0.0.1:18445".into()], 18444);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(matches!(got[0].typ, PeerConnType::Manual), "{got:?}");
    // A queued request counts as in flight; dropping it ends that dial.
    drop(got);

    // A --connect address (IP or overlay) redials in the same pass. One
    // that meets a hostname at an endpoint shares its dial, and a live
    // session is not dialled again.
    let ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    hub.set_connect_addrs(vec![rbitcoin_net::NetAddr::Ip(ip), onion]);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got.iter().all(|d| d.typ == PeerConnType::Manual), "{got:?}");
    assert_eq!(got[0].target, DialTarget::Socket(ip), "{got:?}");
    assert_eq!(got[1].target, DialTarget::from_net(onion), "{got:?}");
    drop(got);
    let _live = hub.register(
        ip,
        ip,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::Manual,
    );
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "only the onion has no live session: {got:?}");
    assert_eq!(got[0].target, DialTarget::from_net(onion), "{got:?}");
}

#[test]
fn addnode_skips_an_endpoint_that_is_connected_or_dialling() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    let ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18446);
    let live = hub.register(
        ip,
        ip,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    // Core `AlreadyConnectedToHost` / `AlreadyConnectedToAddressPort`.
    hub.addnode_host("127.0.0.1:18446", "onetry", 18444)
        .unwrap();
    hub.addnode_host("127.0.0.1:18446", "add", 18444).unwrap();
    hub.addnode(ip, "onetry").unwrap();
    let got = take_dials(&mut rx);
    assert!(
        got.is_empty(),
        "a connected endpoint is not dialled again: {got:?}"
    );

    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    let dialing = hub.dial_in_flight(&DialTarget::from_net(onion));
    hub.addnode_host(&onion.to_string(), "onetry", 18444)
        .unwrap();
    let got = take_dials(&mut rx);
    assert!(got.is_empty(), "nor is one still dialling: {got:?}");
    drop(dialing);
    // A dial counts from the moment it is queued, before the dial task
    // picks it up: `onetry`, `add` and a redial pass right behind it
    // queue nothing more.
    hub.addnode_host(&onion.to_string(), "onetry", 18444)
        .unwrap();
    hub.addnode_host(&onion.to_string(), "add", 18444).unwrap();
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "a queued dial is not queued again: {got:?}");
    assert_eq!(got[0].target, DialTarget::from_net(onion), "{got:?}");

    live.request_disconnect();
    hub.addnode_host("127.0.0.1:18446", "onetry", 18444)
        .unwrap();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1, "once the session ends, onetry dials: {got:?}");
    assert_eq!(got[0].target, DialTarget::Socket(ip), "{got:?}");
    assert_eq!(got[0].typ, PeerConnType::Manual, "{got:?}");
}

#[test]
fn a_queued_feeler_does_not_hold_off_a_manual_dial() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    let ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18447);
    // A feeler's probe has no connect deadline. Counted in flight, a
    // stuck one would keep `addnode` and the redial pass off this
    // endpoint until it ended.
    hub.addconnection(ip, PeerConnType::Feeler).unwrap();
    let feeler = take_dials(&mut rx);
    assert_eq!(feeler.len(), 1, "{feeler:?}");
    assert_eq!(feeler[0].typ, PeerConnType::Feeler, "{feeler:?}");
    hub.addnode(ip, "onetry").unwrap();
    let got = take_dials(&mut rx);
    assert_eq!(
        got.len(),
        1,
        "a queued feeler does not block addnode: {got:?}"
    );
    assert_eq!(got[0].typ, PeerConnType::Manual, "{got:?}");
    drop(feeler);
}

/// A private-broadcast type would run the bland VERSION and then a full
/// peer session, so `addconnection` refuses it like `Inbound`.
#[test]
fn addconnection_refuses_types_it_cannot_open() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    let ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18448);
    for typ in [PeerConnType::Inbound, PeerConnType::PrivateBroadcast] {
        let err = hub.addconnection(ip, typ).unwrap_err();
        assert!(err.contains(typ.as_str()), "{typ:?}: {err}");
    }
    let got = take_dials(&mut rx);
    assert!(got.is_empty(), "a refused type was dialed: {got:?}");
}

#[tokio::test]
async fn slow_redial_resolve_does_not_stall_runtime() {
    let hub = PeerHub::new();
    hub.set_connect_hosts(vec!["slow.example".into()], 18444);
    let flag = Arc::new(AtomicBool::new(false));
    let flag2 = Arc::clone(&flag);
    let progress = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        flag2.store(true, Ordering::SeqCst);
    });
    let hub2 = Arc::clone(&hub);
    let slow = tokio::task::spawn_blocking(move || {
        hub2.redial_remembered_with(|_| {
            std::thread::sleep(std::time::Duration::from_millis(150));
            Err("slow".into())
        });
    });
    progress.await.unwrap();
    assert!(
        flag.load(Ordering::SeqCst),
        "a blocking resolve must not stall other Tokio tasks"
    );
    slow.await.unwrap();
}

/// Core's block download window (`BlockRequested`, `RemoveBlockRequest`,
/// the `SendMessages` timeout): one block interval plus half of one per
/// other downloading peer, restarted when the oldest block in flight
/// leaves, ended when none is left. Our 10 s re-ask of a block already in
/// flight keeps its place and does not restart the window.
#[test]
fn block_download_window_follows_the_oldest_block_in_flight() {
    const INTERVAL: u64 = 600;
    let hub = PeerHub::new();
    let t = 1_700_000_000;
    hub.set_mock_now(t);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18460);
    let p = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let [x, y, z] = [1u8, 2, 3].map(|b| BlockHash::from_byte_array([b; 32]));

    p.note_blocks_requested(&[x, y]);
    assert_eq!(hub.peers_downloading_from.load(Ordering::Relaxed), 1);
    assert_eq!(p.block_download_timed_out(t + INTERVAL, INTERVAL), None);
    assert_eq!(
        p.block_download_timed_out(t + INTERVAL + 1, INTERVAL),
        Some(x)
    );

    hub.set_mock_now(t + 300);
    p.note_blocks_requested(&[x, z]);
    p.sync_block_download(t + 300, |h| [x, y, z].contains(h));
    assert_eq!(
        p.block_download_timed_out(t + INTERVAL + 1, INTERVAL),
        Some(x),
        "a re-ask of a block in flight restarted the window"
    );
    p.sync_block_download(t + 400, |h| [x, z].contains(h));
    assert_eq!(
        p.block_download_timed_out(t + INTERVAL + 1, INTERVAL),
        Some(x),
        "a newer block leaving restarted the window"
    );
    p.sync_block_download(t + 500, |h| *h == z);
    assert_eq!(
        p.block_download_timed_out(t + 500 + INTERVAL, INTERVAL),
        None
    );
    assert_eq!(
        p.block_download_timed_out(t + 500 + INTERVAL + 1, INTERVAL),
        Some(z),
        "the oldest block leaving restarts the window at that time"
    );

    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18461);
    let q = hub.register(b, b, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    q.note_blocks_requested(&[x]);
    assert_eq!(hub.peers_downloading_from.load(Ordering::Relaxed), 2);
    assert_eq!(
        p.block_download_timed_out(t + 500 + INTERVAL * 3 / 2, INTERVAL),
        None,
        "each other downloading peer adds half an interval"
    );
    assert_eq!(
        p.block_download_timed_out(t + 500 + INTERVAL * 3 / 2 + 1, INTERVAL),
        Some(z)
    );

    p.sync_block_download(t + 600, |_| false);
    assert_eq!(hub.peers_downloading_from.load(Ordering::Relaxed), 1);
    assert_eq!(
        p.block_download_timed_out(t + 100 * INTERVAL, INTERVAL),
        None
    );
    hub.unregister(q.id);
    assert_eq!(
        hub.peers_downloading_from.load(Ordering::Relaxed),
        0,
        "a dropped session still counted as downloading"
    );
}

/// Core runs the ping timeout only once `-peertimeout` has passed since
/// connect. Core's functional framework sets `peertimeout=999999999` so a
/// `setmocktime` jump cannot drop peers (`feature_bip68_sequence.py`).
#[test]
fn ping_timeout_waits_for_the_peer_timeout() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let p = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let now = hub.now_secs();
    assert!(p.take_ping_send(now).is_some(), "expected send");
    hub.set_peer_timeout_secs(999_999_999);
    assert!(
        p.ping_timeout(now + 6_000).is_none(),
        "inside the peer timeout the ping does not time out"
    );
    hub.set_peer_timeout_secs(60);
    assert!(
        p.ping_timeout(now + 20 * 60).is_none(),
        "the ping timeout starts the second after twenty minutes"
    );
    assert!(p.ping_timeout(now + 20 * 60 + 1).is_some());

    let late = hub.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445),
        &ver("/rbitcoin:0.1.0/"),
        true,
        PeerConnType::Inbound,
    );
    assert!(late.take_ping_send(now).is_some(), "expected send");
    hub.set_peer_timeout_secs(2_000);
    assert!(
        late.ping_timeout(now + 2_000).is_none(),
        "inactivity checks start the second after the peer timeout"
    );
    assert!(late.ping_timeout(now + 2_001).is_some());
}

#[test]
fn pick_stale_follow_evict_none_on_empty() {
    assert!(pick_stale_follow_evict(&[], 7, &[]).is_none());
}

#[test]
fn pick_stale_follow_evict_picks_only_from_candidates() {
    let ids = [3u64, 9, 12];
    let groups = [1u64, 2, 3];
    for salt in 0..16u64 {
        let got = pick_stale_follow_evict(&ids, salt, &groups).unwrap();
        assert!(ids.contains(&got), "salt={salt} got={got}");
    }
    assert_eq!(pick_stale_follow_evict(&ids, 0, &groups), Some(3));
    assert_eq!(pick_stale_follow_evict(&ids, 1, &groups), Some(9));
    assert_eq!(pick_stale_follow_evict(&ids, 2, &groups), Some(12));
    assert_eq!(pick_stale_follow_evict(&ids, 3, &groups), Some(3));
}

#[test]
fn pick_stale_follow_evict_prefers_duplicate_group() {
    let ids = [1u64, 2, 3];
    let groups = [10u64, 10, 20];
    assert_eq!(pick_stale_follow_evict(&ids, 0, &groups), Some(1));
    assert_eq!(pick_stale_follow_evict(&ids, 1, &groups), Some(2));
    for salt in 0..16u64 {
        let got = pick_stale_follow_evict(&ids, salt, &groups).unwrap();
        assert!(got == 1 || got == 2, "salt={salt} got={got}");
    }
}

/// An outbound onion or I2P session keys `addr` as `0.0.0.0:<port>`. Stale
/// rotation groups by net, so two overlay peers are not one duplicate group
/// that it evicts ahead of every clearnet peer (#1511).
#[test]
fn stale_follow_groups_overlay_peers_apart() {
    use rbitcoin_net::{netgroup_net, NetAddr};
    let hub = PeerHub::new();
    let placeholder: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let mut live = Vec::new();
    for onion in [
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333",
        "vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd.onion:8333",
    ] {
        let net: NetAddr = onion.parse().unwrap();
        live.push(hub.register_net(
            placeholder,
            net,
            placeholder,
            &ver("/rbitcoin:0.1.0/"),
            false,
            PeerConnType::OutboundFullRelay,
        ));
    }
    let clear: SocketAddr = "45.1.0.1:8333".parse().unwrap();
    let clear = hub.register(
        clear,
        clear,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let rows = hub.outbound_full_relay_rows();
    let ids: Vec<u64> = rows.iter().map(|(id, _)| *id).collect();
    let groups: Vec<u64> = rows
        .iter()
        .map(|(_, net)| netgroup_net(*net, None))
        .collect();
    let picked: HashSet<u64> = (0..16u64)
        .filter_map(|salt| pick_stale_follow_evict(&ids, salt, &groups))
        .collect();
    assert!(
        picked.contains(&clear.id),
        "two onion peers must not share one group: groups={groups:?}"
    );
}

#[test]
fn outbound_full_relay_ids_skips_inbound_and_noban() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let c = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3);
    let _in = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let out = hub.register(
        b,
        b,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let _br = hub.register(
        c,
        c,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::BlockRelay,
    );
    let ids = hub.outbound_full_relay_ids();
    assert_eq!(ids, vec![out.id]);
    hub.set_noban(true);
    assert!(
        hub.outbound_full_relay_ids().is_empty(),
        "noban hub must not offer rotate victims"
    );
}

/// Core's `GetFullOutboundConnCount` counts every outbound full-relay
/// session. Catch-up sessions are not hub rows, so catch-up reports its
/// count and the hub adds it. Inbound, block-relay, and `noban` do not
/// change that sum.
#[test]
fn full_outbound_count_adds_catch_up_sessions() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let c = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3);
    assert_eq!(hub.full_outbound_count(), 0);
    let _in = hub.register(a, a, &ver("/rbitcoin:0.1.0/"), true, PeerConnType::Inbound);
    let _out = hub.register(
        b,
        b,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let _br = hub.register(
        c,
        c,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::BlockRelay,
    );
    let e = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5);
    let _br2 = hub.register(
        e,
        e,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::BlockRelay,
    );
    // Core `GetFullOutboundConnCount` counts only `fSuccessfullyConnected`.
    let d = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4);
    let _connecting = hub.register_connecting_net(
        d,
        rbitcoin_net::NetAddr::from_socket(d),
        d,
        false,
        PeerConnType::OutboundFullRelay,
    );
    assert_eq!(
        hub.full_outbound_count(),
        1,
        "VERSION not done: not counted"
    );
    hub.set_catch_up_full_outbound(2);
    assert_eq!(hub.full_outbound_count(), 3);
    hub.set_noban(true);
    assert_eq!(hub.full_outbound_count(), 3, "noban sessions still count");
    hub.set_catch_up_full_outbound(0);
    assert_eq!(hub.full_outbound_count(), 1);
}

fn fill_addrman(n: usize) -> rbitcoin_net::seeds::AddrMan {
    let mut am = rbitcoin_net::seeds::AddrMan::new();
    for i in 0..n {
        let a = (i >> 8) as u8;
        let b = (i & 0xff) as u8;
        am.add_with_flags(
            SocketAddr::from(([a, b, 1, 1], 8333)),
            rbitcoin_net::seeds::PeerFlags::empty(),
        );
    }
    am
}

fn addr_ips(v: &[(u32, Address)]) -> Vec<IpAddr> {
    v.iter()
        .filter_map(|(_, a)| a.socket_addr().ok().map(|s| s.ip()))
        .collect()
}

#[test]
fn getaddr_cache_bind_key_and_ttl() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    hub.set_addrman(Arc::new(Mutex::new(fill_addrman(5_000))));
    let a = addr_ips(&hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444))));
    let b = addr_ips(&hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18445))));
    let c = addr_ips(&hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18446))));
    let mapped = addr_ips(&hub.addr_response_for_bind(SocketAddr::from((
        Ipv4Addr::new(127, 0, 0, 1).to_ipv6_mapped(),
        18444,
    ))));
    assert_eq!(a.len(), 1000);
    assert_eq!(b.len(), 1000);
    assert_eq!(c.len(), 1000);
    assert_eq!(
        a, mapped,
        "IPv4-mapped IPv6 must share the clearnet cache key"
    );
    assert_ne!(a, b);
    assert_ne!(a, c);
    assert_ne!(b, c);
    hub.set_mock_now(1_700_000_000 + 24 * 60 * 60);
    let expired = addr_ips(&hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444))));
    assert_eq!(expired.len(), 1000);
    assert_ne!(a, expired);
}

#[test]
fn getaddr_omits_unroutable_clearnet() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    let mut am = rbitcoin_net::seeds::AddrMan::new();
    for addr in ["10.0.0.1:8333", "100.64.0.1:8333", "127.0.0.1:8333"] {
        let addr: SocketAddr = addr.parse().unwrap();
        assert!(am.add_learned(addr, addr, 64));
    }
    hub.set_addrman(Arc::new(Mutex::new(am)));
    let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert!(
        got.is_empty(),
        "getaddr must not advertise unroutable clearnet: {got:?}"
    );
}

/// A `getaddr` reply carries the time the row was learned. Stamping the
/// reply time makes a dead row look freshly seen to the receiver, which keeps
/// it in that node's book and on the wire: addr stamping.
#[test]
fn getaddr_reply_keeps_the_learned_time() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
    let source = rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333)));
    let learned_at = 1_699_000_000;
    hub.learn_addrv2(
        source,
        &[AddrV2Message {
            time: learned_at,
            services: ServiceFlags::NETWORK,
            addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
            port: 8333,
        }],
        1_700_000_000,
    );
    let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        got[0].0,
        learned_at - 2 * 60 * 60,
        "reply must not restamp the row, and gossip is discounted"
    );
}

/// A row with no learned time (seed, `peers` file, `addnode`) is reported as
/// Core backdates an untrusted time: five days old, never `now`.
#[test]
fn getaddr_reply_backdates_a_row_with_no_time() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    let mut am = rbitcoin_net::seeds::AddrMan::new();
    am.add(SocketAddr::from(([9, 9, 9, 9], 8333)));
    hub.set_addrman(Arc::new(Mutex::new(am)));
    let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, 1_700_000_000 - 5 * 24 * 60 * 60);
}

/// A gossiped time outside Core's trust window (before 1973, or more than ten
/// minutes ahead) is dropped: the row keeps no time instead of a fresh one.
#[test]
fn getaddr_reply_drops_an_insane_gossiped_time() {
    let now = 1_700_000_000u64;
    for time in [0u32, now as u32 + 3_600] {
        let hub = PeerHub::new();
        hub.set_mock_now(now);
        hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
        hub.learn_addrv2(
            rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333))),
            &[AddrV2Message {
                time,
                services: ServiceFlags::NETWORK,
                addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
                port: 8333,
            }],
            now,
        );
        let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(
            got[0].0,
            now as u32 - 5 * 24 * 60 * 60 - 2 * 60 * 60,
            "gossiped time {time} is outside Core's window"
        );
    }
}

/// Re-gossip of a held row cannot move its time forward: otherwise a spammer
/// keeps a dead row fresh by repeating it.
#[test]
fn getaddr_reply_does_not_refresh_a_held_row() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
    let source = rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333)));
    let row = |time: u32| AddrV2Message {
        time,
        services: ServiceFlags::NETWORK,
        addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
        port: 8333,
    };
    hub.learn_addrv2(source, &[row(1_699_996_400)], 1_700_000_000);
    hub.learn_addrv2(source, &[row(1_700_000_000)], 1_700_000_000);
    let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, 1_699_996_400 - 2 * 60 * 60);
}

/// Core `ProcessAddrs` charges a source's gossip two hours, so the row we
/// report is not fresher than Core's book would hold.
#[test]
fn getaddr_reply_discounts_gossip_by_two_hours() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
    hub.learn_addrv2(
        rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333))),
        &[AddrV2Message {
            time: 1_699_996_400,
            services: ServiceFlags::NETWORK,
            addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
            port: 8333,
        }],
        1_700_000_000,
    );
    let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, 1_699_996_400 - 2 * 60 * 60);
}

/// A held row moves to newer gossip after Core's interval, so a peer that
/// keeps vouching for a live row does not let it age out.
#[test]
fn getaddr_reply_refreshes_a_held_row_after_the_interval() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
    let source = rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333)));
    let row = |time: u32| AddrV2Message {
        time,
        services: ServiceFlags::NETWORK,
        addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
        port: 8333,
    };
    hub.learn_addrv2(source, &[row(1_699_996_400)], 1_700_000_000);
    // Now, one hour later: after the two-hour penalty the claim is older, so
    // the held row keeps its time.
    hub.learn_addrv2(source, &[row(1_700_000_000)], 1_700_000_000);
    let first = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(first[0].0, 1_699_996_400 - 2 * 60 * 60);
    // Six hours later the claim is four hours newer and past the interval.
    hub.set_mock_now(1_700_021_600);
    hub.learn_addrv2(source, &[row(1_700_021_600)], 1_700_021_600);
    let later = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18445)));
    assert_eq!(later[0].0, 1_700_021_600 - 2 * 60 * 60);
}

/// The refresh interval uses the peer's claim, not the two-hour discounted
/// time: a 23-hour-old third-party claim is still inside Core's one-hour
/// band, even though the stored time is 27 hours old.
#[test]
fn getaddr_reply_selects_the_interval_before_the_gossip_penalty() {
    let now = 1_700_000_000u64;
    let hub = PeerHub::new();
    hub.set_mock_now(now);
    hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
    let source = rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333)));
    let row = |time: u32| AddrV2Message {
        time,
        services: ServiceFlags::NETWORK,
        addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
        port: 8333,
    };
    // Claim now-25h: stored now-27h after the penalty.
    hub.learn_addrv2(source, &[row((now - 25 * 3_600) as u32)], now);
    // Claim now-23h: online, discounted to now-25h, one hour past stored+1h.
    hub.learn_addrv2(source, &[row((now - 23 * 3_600) as u32)], now);
    let got = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, (now - 25 * 3_600) as u32);
}

/// A row no peer taught a time is backdated once, on its first serve, and
/// ages from there instead of looking five days old on every reply.
#[test]
fn a_row_with_no_time_ages_from_its_first_reply() {
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    let mut am = rbitcoin_net::seeds::AddrMan::new();
    am.add(SocketAddr::from(([9, 9, 9, 9], 8333)));
    hub.set_addrman(Arc::new(Mutex::new(am)));
    let first = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)));
    assert_eq!(first[0].0, 1_700_000_000 - 5 * 24 * 60 * 60);
    hub.set_mock_now(1_700_000_000 + 10 * 24 * 60 * 60);
    let later = hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18445)));
    assert_eq!(
        later[0].0,
        1_700_000_000 - 5 * 24 * 60 * 60,
        "the backdate is fixed once, not recomputed"
    );
}

include!("overlay_addrman_journey.rs");

#[test]
fn external_ip_uses_the_clearnet_bogon_filter() {
    let blocked = [
        IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
        IpAddr::V4(Ipv4Addr::new(198, 18, 0, 1)),
        IpAddr::V6(std::net::Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1)),
        IpAddr::V6(std::net::Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 1)),
    ];
    for ip in blocked {
        assert!(
            !ip_is_advertisable(&ip, true),
            "{ip} must not be self-announced"
        );
    }
    assert!(ip_is_advertisable(
        &IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)),
        false
    ));
}

/// Tx-relaying newcomers finish their handshakes at the same moment. Each
/// check evicts its own peer: none is closed while an unprotected resident
/// is left, and the tx-relay share still holds once every check returns.
/// TCP handshakes cannot finish this close together, so the checks run on
/// threads against one hub.
#[test]
fn concurrent_tx_relay_newcomers_keep_the_inbound_share() {
    const MAX_INBOUND: usize = 60;
    let share = MAX_INBOUND / 2;
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8333);
    for round in 0..300 {
        let hub = PeerHub::new();
        for i in 0..share {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8 + 1)), 8333);
            hub.register(addr, bind, &ver("/resident/"), true, PeerConnType::Inbound);
        }
        let newcomers: Vec<_> = (11..19)
            .map(|net| {
                let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(net, 0, 0, 1)), 8333);
                hub.register(addr, bind, &ver("/newcomer/"), true, PeerConnType::Inbound)
            })
            .collect();
        let go = AtomicBool::new(false);
        let closed = std::thread::scope(|s| {
            let checks: Vec<_> = newcomers
                .iter()
                .map(|newcomer| {
                    let (hub, go) = (&hub, &go);
                    s.spawn(move || {
                        while !go.load(Ordering::Acquire) {
                            std::hint::spin_loop();
                        }
                        let stays = hub.make_room_for_tx_relay_inbound(newcomer, MAX_INBOUND);
                        if !stays {
                            hub.disconnect_id(newcomer.id);
                        }
                        stays
                    })
                })
                .collect();
            go.store(true, Ordering::Release);
            checks
                .into_iter()
                .map(|c| c.join().unwrap())
                .filter(|stays| !stays)
                .count()
        });
        let tx_relay = hub
            .snapshot()
            .iter()
            .filter(|p| p.inbound && p.relay)
            .count();
        assert_eq!(
            closed, 0,
            "round {round}: a newcomer closed with residents to evict"
        );
        assert_eq!(
            tx_relay, share,
            "round {round}: tx-relaying inbounds after the checks"
        );
    }
}

#[test]
fn second_dial_of_the_same_target_stacks() {
    let hub = PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 8333);
    let target = DialTarget::Socket(addr);
    let first = hub.dial_in_flight(&target);
    let second = hub.dial_in_flight(&target);
    let n = first
        .counts
        .lock()
        .unwrap()
        .get(&first.key)
        .expect("in flight")
        .n;
    assert_eq!(n, 2, "two guards on one target count two dials");
    drop((first, second));
}

#[test]
fn try_evict_inbound_disconnects_one_peer() {
    let hub = PeerHub::new();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8333);
    for i in 0..30u8 {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(i + 1, 1, 0, 1)), 8333);
        hub.register_connecting(addr, bind, true, PeerConnType::Inbound);
    }
    let before = hub.snapshot().len();
    assert!(hub.try_evict_inbound(), "an inbound peer is evicted");
    assert_eq!(
        hub.snapshot().len(),
        before - 1,
        "eviction disconnects that peer"
    );
}

#[test]
fn native_i2p_eviction_groups_remote_destinations_but_pauses_only_the_victim() {
    use rbitcoin_net::NetAddr;
    let hub = PeerHub::new();
    let local = NetAddr::I2p {
        dest: [0x11; 32],
        port: 0,
    };
    let mut endpoints = Vec::new();
    let mut group = None;
    for n in 0..30u8 {
        let mut dest = [0x22; 32];
        dest[31] = n;
        let endpoint = PeerEndpoint {
            addr: SocketAddr::from(([0, 0, 0, 0], 0)),
            net: NetAddr::I2p { dest, port: 0 },
            addrbind: local,
        };
        let peer = hub.register_connecting_endpoint(endpoint.clone(), true, PeerConnType::Inbound);
        assert_eq!(
            *group.get_or_insert(peer.netgroup()),
            peer.netgroup(),
            "Core groups I2P peers by the remote destination's high nibble"
        );
        assert_ne!(
            peer.netgroup(),
            rbitcoin_net::netgroup::netgroup_net(local, None),
            "the local SAM destination is not the remote peer's eviction group"
        );
        endpoints.push((peer.id, endpoint));
    }
    assert!(hub.try_evict_inbound());
    assert_eq!(hub.snapshot().len(), 29);
    let (_, victim) = endpoints
        .iter()
        .find(|(id, _)| hub.get(*id).is_none())
        .unwrap();
    assert!(hub.inbound_endpoint_discouraged(victim));
    assert!(
        endpoints
            .iter()
            .filter(|(id, _)| hub.get(*id).is_some())
            .all(|(_, endpoint)| !hub.inbound_endpoint_discouraged(endpoint)),
        "slot eviction does not pause other destinations sharing the router or I2P group"
    );
}

/// The netgroup protect orders peers by this hub's secret key, not by the
/// raw group: 24 inbound peers, each alone in a /16 that rises with its id.
/// By raw group the newest peer is always among the four protected; keyed,
/// it is left to evict in most hubs.
#[test]
fn eviction_orders_netgroups_by_the_hub_key() {
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8333);
    let mut newest_evicted = 0;
    for _ in 0..32 {
        let hub = PeerHub::new();
        let mut newest = None;
        for i in 0..24u8 {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(i + 1, 1, 0, 1)), 8333);
            newest = Some(
                hub.register_connecting(addr, bind, true, PeerConnType::Inbound)
                    .id,
            );
        }
        assert!(hub.try_evict_inbound(), "an inbound peer is evicted");
        let newest = newest.unwrap();
        if !hub.snapshot().iter().any(|p| p.id == newest) {
            newest_evicted += 1;
        }
    }
    assert!(
        newest_evicted > 0,
        "the newest peer's raw /16 is the highest, and a keyed order leaves it unprotected"
    );
}

#[test]
fn onion_bind_eviction_skips_the_forwarder_group() {
    for (local, evicted_source, next_source, marked) in [
        ([127, 0, 0, 1], [127, 0, 0, 1], [127, 0, 0, 1], false),
        ([127, 0, 0, 1], [127, 0, 0, 1], [127, 0, 0, 1], true),
        ([10, 0, 3, 2], [10, 0, 3, 1], [10, 0, 3, 1], false),
        ([10, 0, 3, 2], [10, 0, 3, 1], [10, 0, 3, 1], true),
        ([10, 0, 3, 2], [10, 0, 4, 9], [10, 0, 3, 1], false),
    ] {
        let ordinary = SocketAddr::from((local, 8333));
        let onion = SocketAddr::from((local, 8334));
        let bind = if marked { onion } else { ordinary };
        let hub = PeerHub::new();
        hub.set_net_perms(rbitcoin_net::net_permissions::NetPermTable {
            onion_bind: Some(onion),
            ..Default::default()
        });
        for port in 40000..40030 {
            hub.register_connecting(
                SocketAddr::from((evicted_source, port)),
                bind,
                true,
                PeerConnType::Inbound,
            );
        }
        assert!(hub.try_evict_inbound(), "an inbound session is evicted");
        assert_eq!(hub.snapshot().len(), 29);
        let next = SocketAddr::from((next_source, 40030));
        assert_eq!(
            hub.inbound_discouraged(next, ordinary),
            !marked,
            "unexpected refusal state for eviction on {bind}"
        );
        assert!(
            !hub.inbound_discouraged(next, onion),
            "the marked listener skips the group cooldown for {next}"
        );
    }
}

#[test]
fn onion_bind_disconnects_are_session_local() {
    use rbitcoin_net::error::NetError::Protocol;
    use rbitcoin_net::peer::{punish_disconnect, rate_limit_disconnect, BAN_SCORE_THRESHOLD};

    let hub = PeerHub::new();
    let ordinary = "10.0.3.2:8333".parse().unwrap();
    let onion = "10.0.3.2:8334".parse().unwrap();
    let source = |port| SocketAddr::from(([10, 0, 3, 1], port));
    hub.set_net_perms(rbitcoin_net::net_permissions::NetPermTable {
        onion_bind: Some(onion),
        ..Default::default()
    });
    let register =
        |port, bind| hub.register_connecting(source(port), bind, true, PeerConnType::Inbound);
    let mut score = 0;
    punish_disconnect(&mut score, Some(&register(40000, onion)));
    assert!(score >= BAN_SCORE_THRESHOLD);
    assert!(hub.snapshot().is_empty());
    assert!(!hub.inbound_discouraged(source(40001), ordinary));

    for (port, bind) in [(40001, onion), (40002, ordinary), (40003, onion)] {
        assert!(matches!(
            rate_limit_disconnect(Some(&register(port, bind))),
            Protocol("peer rate limit")
        ));
    }
    assert!(matches!(
        rate_limit_disconnect(Some(&register(40004, ordinary))),
        Protocol("peer misbehavior threshold")
    ));
    for bind in [ordinary, onion] {
        assert!(
            hub.inbound_discouraged(source(40005), bind),
            "an ordinary session's IP refusal still applies at admission on {bind}"
        );
    }
}

/// Thirty CJDNS inbound peers share one four-bit eviction group and sit in
/// thirty `/32`s. The pause after a slot eviction refuses the evicted
/// peer's `/32` only, not the sixteenth of CJDNS its group covers.
#[test]
fn slot_eviction_pauses_a_cjdns_slash32_not_its_group() {
    use std::net::Ipv6Addr;
    let hub = PeerHub::new();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8333);
    let cjdns = |net: u16, host: u16| {
        SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0xfc10, net, 0, 0, 0, 0, 0, host)),
            8333,
        )
    };
    for net in 1..=30u16 {
        hub.register_connecting(cjdns(net, 1), bind, true, PeerConnType::Inbound);
    }
    assert!(hub.try_evict_inbound(), "an inbound peer is evicted");
    let paused = (1..=30u16)
        .filter(|net| hub.inbound_discouraged(cjdns(*net, 2), bind))
        .count();
    assert_eq!(paused, 1, "only the evicted peer's /32 waits");
    assert!(!hub.inbound_discouraged(cjdns(0xffff, 1), bind));
}

#[test]
fn tx_relay_room_ignores_outbound_and_non_relay() {
    let hub = PeerHub::new();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8333);
    let newcomer = hub.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 0, 0, 1)), 8333),
        bind,
        &ver("/new/"),
        true,
        PeerConnType::Inbound,
    );
    hub.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(2, 0, 0, 1)), 8333),
        bind,
        &ver("/out/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let mut quiet = ver("/quiet/");
    quiet.relay = false;
    hub.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(3, 0, 0, 1)), 8333),
        bind,
        &quiet,
        true,
        PeerConnType::Inbound,
    );
    assert!(
        hub.make_room_for_tx_relay_inbound(&newcomer, 2),
        "outbound relay and a non-relaying inbound are outside the tx-relay cap"
    );
}

/// A `--proxy --connect name` session carries the proxy link like a proxied IP
/// does, so the peer is told the onion address we listen on.
#[test]
fn a_proxied_name_session_is_told_the_onion_we_listen_on() {
    let (hub, _rx) = proxied_hub();
    hub.set_discover(true);
    hub.set_p2p_onion(
        "24yjwaf2ni6wz44pmqpw3jyjhksoko7wxzelp6uyep2pdlgb5epbnoqd.onion".into(),
        8333,
    );
    let target = hub.host_dial_target("peer.invalid:8333").unwrap();
    let session = hub.register_connecting_net(
        target.version_socket(),
        target.net_addr(),
        target.version_socket(),
        false,
        PeerConnType::Manual,
    );
    session.set_wants_addrv2();
    match session.take_self_announce_msg() {
        Some(NetworkMessage::AddrV2(v)) => {
            assert!(
                v.iter()
                    .any(|m| matches!(m.addr, bitcoin::p2p::address::AddrV2::TorV3(_))),
                "{v:?}"
            );
        }
        other => panic!("expected the onion in an AddrV2, got {other:?}"),
    }
}

/// With 1024 names interned, a new name has no key of its own. The dial is
/// refused, not keyed `0.0.0.0:port` where it would share a key with every
/// other overflow name. Runs in its own process: the interner is global.
#[test]
fn a_full_interner_refuses_a_name_dial_instead_of_sharing_one_key() {
    const CHILD: &str = "RBTC_NAME_CAP_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let out = std::process::Command::new(std::env::current_exe().expect("test exe"))
            .args([
                "--exact",
                "peers::a_full_interner_refuses_a_name_dial_instead_of_sharing_one_key",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .expect("spawn");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
        return;
    }
    for i in 0..1024 {
        assert!(rbitcoin_net::NetAddr::name(&format!("fill-{i}.example"), 1).is_some());
    }
    assert!(rbitcoin_net::NetAddr::name("over.example", 8333).is_none());
    let (hub, _rx) = proxied_hub();
    let target = DialTarget::Domain {
        host: "over.example".into(),
        port: 8333,
    };
    let err = hub.dial_manual_target(target).unwrap_err();
    assert!(err.contains("too many distinct"), "{err}");
}

/// Asking about a name nobody added (a live check, `addnode remove`) must not
/// spend one of the interner's slots, or a flood of removes fills it for good.
#[test]
fn asking_about_unknown_names_leaves_the_interner_alone() {
    let hub = PeerHub::new();
    for i in 0..2000 {
        let target = DialTarget::Domain {
            host: format!("never-added-{i}.example"),
            port: 8333,
        };
        assert!(!hub.is_target_live(&target));
        assert!(!hub.disconnect_target(&target));
    }
    assert!(rbitcoin_net::NetAddr::name("added-after.example", 8333).is_some());
}

/// With `--proxy`, a `--connect` or `addnode` name goes to the proxy as a
/// domain (SOCKS address type 3). The node never asks the OS resolver, so
/// the unresolvable `.invalid` name still produces a dial.
#[test]
fn proxy_dials_connect_host_by_name() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_proxies(rbitcoin_net::NetProxies {
        dialer: rbitcoin_net::Dialer::socks("127.0.0.1:9050".parse().unwrap(), true),
        i2p_sam: None,
    });
    hub.set_connect_hosts(vec!["peer.invalid:8333".into()], 8333);
    hub.redial_remembered();
    hub.addnode_host("other.invalid", "onetry", 8333).unwrap();
    let got = take_dials(&mut rx);
    let names: Vec<_> = got
        .iter()
        .map(|d| match &d.target {
            DialTarget::Domain { host, port } => format!("{host}:{port}"),
            DialTarget::Socket(a) => panic!("resolved locally to {a}"),
        })
        .collect();
    assert_eq!(names, ["peer.invalid:8333", "other.invalid:8333"]);
}

/// An IPv6 literal needs no lookup. Under `--proxy` it stays a socket target,
/// not a domain cut at its last colon.
#[test]
fn proxy_keeps_ipv6_literals_as_sockets() {
    let hub = PeerHub::new();
    hub.set_proxies(rbitcoin_net::NetProxies {
        dialer: rbitcoin_net::Dialer::socks("127.0.0.1:9050".parse().unwrap(), true),
        i2p_sam: None,
    });
    hub.note_default_port(8333);
    for literal in ["::1", "2001:db8::1"] {
        match hub.host_dial_target(literal).unwrap() {
            DialTarget::Socket(addr) => assert_eq!(addr.port(), 8333),
            DialTarget::Domain { host, .. } => panic!("{literal} became domain {host}"),
        }
    }
}

fn proxied_hub() -> (
    std::sync::Arc<PeerHub>,
    mpsc::UnboundedReceiver<DialRequest>,
) {
    let hub = PeerHub::new();
    let (tx, rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.set_proxies(rbitcoin_net::NetProxies {
        dialer: rbitcoin_net::Dialer::socks("127.0.0.1:9050".parse().unwrap(), true),
        i2p_sam: None,
    });
    (hub, rx)
}

/// A `--proxy` name is the live key of its session. A redial pass while the
/// session is up opens no second one, and two names on one port stay apart.
#[test]
fn proxy_names_are_the_live_key_of_their_sessions() {
    let (hub, mut rx) = proxied_hub();
    hub.set_connect_hosts(vec!["a.invalid:8333".into(), "b.invalid:8333".into()], 8333);
    hub.redial_remembered();
    let first = take_dials(&mut rx);
    assert_eq!(first.len(), 2);
    let a = first
        .iter()
        .find(|d| matches!(&d.target, DialTarget::Domain { host, .. } if host == "a.invalid"))
        .unwrap();
    let _session = hub.register_connecting_net(
        a.target.version_socket(),
        a.target.net_addr(),
        a.target.version_socket(),
        false,
        PeerConnType::Manual,
    );
    drop(first);
    hub.redial_remembered();
    let again: Vec<_> = take_dials(&mut rx)
        .into_iter()
        .map(|d| match d.target {
            DialTarget::Domain { host, .. } => host,
            DialTarget::Socket(a) => panic!("resolved locally to {a}"),
        })
        .collect();
    assert_eq!(
        again,
        ["b.invalid"],
        "a.invalid is live; only b.invalid is dialed"
    );
}

/// The session of the `--trust-peer` hostname is the trusted session, so the
/// block and tx waiver applies to it.
#[test]
fn proxied_trust_peer_hostname_is_the_trusted_session() {
    let (hub, _rx) = proxied_hub();
    hub.set_trust_peer(None, Some("trusted.invalid".into()));
    let target = hub.host_dial_target("trusted.invalid:8333").unwrap();
    let trusted = hub.register_connecting_net(
        target.version_socket(),
        target.net_addr(),
        target.version_socket(),
        false,
        PeerConnType::Manual,
    );
    assert!(hub.session_is_trusted_peer(&trusted));
    let other = hub.host_dial_target("other.invalid:8333").unwrap();
    let stranger = hub.register_connecting_net(
        other.version_socket(),
        other.net_addr(),
        other.version_socket(),
        false,
        PeerConnType::Manual,
    );
    assert!(!hub.session_is_trusted_peer(&stranger));
}

/// Filter replies and a served compact block take their consensus payload
/// on the send budget. A 2,000-hash `cfheaders` is far past the 64-byte
/// fallback, and a prefilled transaction past 1 KiB is not the compact-block stub.
#[test]
fn filter_and_compact_block_replies_charge_their_consensus_payload() {
    use bitcoin::bip152::HeaderAndShortIds;
    use bitcoin::bip158::{FilterHash, FilterHeader};
    use bitcoin::consensus::encode::serialize;
    use bitcoin::p2p::message_compact_blocks::CmpctBlock;
    use bitcoin::p2p::message_filter::{CFCheckpt, CFHeaders, CFilter};

    let zero = [0u8; 32];
    let block_hash = BlockHash::from_byte_array(zero);
    let cfilter = CFilter {
        filter_type: 0,
        block_hash,
        filter: vec![0x11; 200],
    };
    let cfilter_n = serialize(&cfilter).len();
    assert!(cfilter_n > 64, "a filter body is not the fallback size");
    assert_eq!(
        outbound_msg_bytes(&NetworkMessage::CFilter(cfilter)),
        cfilter_n
    );

    let cfheaders = CFHeaders {
        filter_type: 0,
        stop_hash: block_hash,
        previous_filter_header: FilterHeader::from_byte_array(zero),
        filter_hashes: vec![FilterHash::from_byte_array(zero); 2_000],
    };
    let cfheaders_n = serialize(&cfheaders).len();
    assert!(
        cfheaders_n >= 64_000,
        "two thousand filter hashes are not the fallback size"
    );
    assert_eq!(
        outbound_msg_bytes(&NetworkMessage::CFHeaders(cfheaders)),
        cfheaders_n
    );

    let checkpoints = 3;
    let cfcheckpt = CFCheckpt {
        filter_type: 0,
        stop_hash: block_hash,
        filter_headers: vec![FilterHeader::from_byte_array(zero); checkpoints],
    };
    let cfcheckpt_n = serialize(&cfcheckpt).len();
    assert!(cfcheckpt_n >= 32 * checkpoints);
    assert_eq!(
        outbound_msg_bytes(&NetworkMessage::CFCheckpt(cfcheckpt)),
        cfcheckpt_n
    );

    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let fat = bitcoin::Transaction {
        version: bitcoin::transaction::Version::ONE,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::ZERO,
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x6a; 1_500]),
        }],
    };
    let block = bitcoin::Block {
        header: genesis.header,
        txdata: vec![fat],
    };
    let hsi = HeaderAndShortIds::from_block(&block, 1, 1, &[0]).expect("prefilled coinbase");
    let compact_n = serialize(&hsi).len();
    assert!(
        compact_n > 1_024,
        "a prefilled fat transaction is not the compact-block stub"
    );
    let served = NetworkMessage::CmpctBlock(CmpctBlock { compact_block: hsi });
    assert_eq!(outbound_msg_bytes(&served), compact_n);
    assert_eq!(
        outbound_queued_bytes(&PeerOut::Served(served)),
        compact_n,
        "a served compact block uses the same payload charge"
    );
}

/// No message kind is charged less than its payload on the send budget.
/// Only a kind counted by its rows leaves out the row count, nine bytes at
/// most.
#[test]
fn every_message_kind_is_charged_its_payload() {
    use bitcoin::bip152::{BlockTransactions, BlockTransactionsRequest, HeaderAndShortIds};
    use bitcoin::bip158::{FilterHash, FilterHeader};
    use bitcoin::consensus::encode::serialize;
    use bitcoin::p2p::message::{CommandString, RawNetworkMessage};
    use bitcoin::p2p::message_blockdata::{GetBlocksMessage, GetHeadersMessage};
    use bitcoin::p2p::message_bloom::{BloomFlags, FilterAdd, FilterLoad};
    use bitcoin::p2p::message_compact_blocks::{BlockTxn, CmpctBlock, GetBlockTxn, SendCmpct};
    use bitcoin::p2p::message_filter::{
        CFCheckpt, CFHeaders, CFilter, GetCFCheckpt, GetCFHeaders, GetCFilters,
    };
    use bitcoin::p2p::message_network::{Reject, RejectReason};

    const ROW_COUNT_MAX: usize = 9;
    const WIRE_HEADER: usize = 24;

    let block = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let hash = block.block_hash();
    let tx = block.txdata[0].clone();
    let mut fat = block.clone();
    fat.txdata[0].output[0].script_pubkey = bitcoin::ScriptBuf::from_bytes(vec![0x6a; 1_500]);
    let locator = vec![hash; 101];
    let inv = vec![Inventory::Block(hash); 100];
    let peer_addr = Address::new(
        &SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1),
        ServiceFlags::NONE,
    );
    let filter_type = 0;
    let samples = vec![
        NetworkMessage::Version(ver(&"a".repeat(256))),
        NetworkMessage::Verack,
        NetworkMessage::Addr(vec![(1, peer_addr); 100]),
        NetworkMessage::Inv(inv.clone()),
        NetworkMessage::GetData(inv.clone()),
        NetworkMessage::NotFound(inv),
        NetworkMessage::GetBlocks(GetBlocksMessage::new(locator.clone(), hash)),
        NetworkMessage::GetHeaders(GetHeadersMessage::new(locator, hash)),
        NetworkMessage::MemPool,
        NetworkMessage::Tx(tx.clone()),
        NetworkMessage::Block(block.clone()),
        NetworkMessage::Headers(vec![block.header; 2_000]),
        NetworkMessage::SendHeaders,
        NetworkMessage::GetAddr,
        NetworkMessage::Ping(1),
        NetworkMessage::Pong(1),
        NetworkMessage::MerkleBlock(bitcoin::MerkleBlock::from_block_with_predicate(
            &block,
            |_| true,
        )),
        NetworkMessage::FilterLoad(FilterLoad {
            filter: vec![0; 1_000],
            hash_funcs: 1,
            tweak: 0,
            flags: BloomFlags::None,
        }),
        NetworkMessage::FilterAdd(FilterAdd { data: vec![0; 520] }),
        NetworkMessage::FilterClear,
        NetworkMessage::GetCFilters(GetCFilters {
            filter_type,
            start_height: 0,
            stop_hash: hash,
        }),
        NetworkMessage::CFilter(CFilter {
            filter_type,
            block_hash: hash,
            filter: vec![0; 200],
        }),
        NetworkMessage::GetCFHeaders(GetCFHeaders {
            filter_type,
            start_height: 0,
            stop_hash: hash,
        }),
        NetworkMessage::CFHeaders(CFHeaders {
            filter_type,
            stop_hash: hash,
            previous_filter_header: FilterHeader::all_zeros(),
            filter_hashes: vec![FilterHash::all_zeros(); 2_000],
        }),
        NetworkMessage::GetCFCheckpt(GetCFCheckpt {
            filter_type,
            stop_hash: hash,
        }),
        NetworkMessage::CFCheckpt(CFCheckpt {
            filter_type,
            stop_hash: hash,
            filter_headers: vec![FilterHeader::all_zeros(); 3],
        }),
        NetworkMessage::SendCmpct(SendCmpct {
            send_compact: true,
            version: 2,
        }),
        NetworkMessage::CmpctBlock(CmpctBlock {
            compact_block: HeaderAndShortIds::from_block(&fat, 1, 1, &[0])
                .expect("prefilled coinbase"),
        }),
        NetworkMessage::GetBlockTxn(GetBlockTxn {
            txs_request: BlockTransactionsRequest {
                block_hash: hash,
                indexes: (0..200).map(|i| i * 300).collect(),
            },
        }),
        NetworkMessage::BlockTxn(BlockTxn {
            transactions: BlockTransactions {
                block_hash: hash,
                transactions: vec![tx; 3],
            },
        }),
        NetworkMessage::Alert(vec![0; 300]),
        NetworkMessage::Reject(Reject {
            message: "tx".into(),
            ccode: RejectReason::Invalid,
            reason: "r".repeat(111).into(),
            hash: bitcoin::hashes::sha256d::Hash::all_zeros(),
        }),
        NetworkMessage::FeeFilter(1_000),
        NetworkMessage::WtxidRelay,
        NetworkMessage::AddrV2(vec![
            AddrV2Message {
                time: 1,
                services: ServiceFlags::NONE,
                addr: bitcoin::p2p::address::AddrV2::Ipv4(Ipv4Addr::LOCALHOST),
                port: 1,
            };
            100
        ]),
        NetworkMessage::SendAddrV2,
        NetworkMessage::Unknown {
            command: CommandString::try_from_static("sendtxrcncl").expect("command"),
            payload: vec![0; 500],
        },
    ];
    let undercharged: Vec<String> = samples
        .into_iter()
        .filter_map(|msg| {
            let charged = outbound_msg_bytes(&msg);
            let cmd = msg.cmd();
            let row_count = match msg {
                NetworkMessage::Headers(_)
                | NetworkMessage::Inv(_)
                | NetworkMessage::GetData(_)
                | NetworkMessage::NotFound(_)
                | NetworkMessage::Addr(_)
                | NetworkMessage::AddrV2(_) => ROW_COUNT_MAX,
                _ => 0,
            };
            let wire = serialize(&RawNetworkMessage::new(bitcoin::p2p::Magic::REGTEST, msg));
            let payload = wire.len() - WIRE_HEADER;
            (charged + row_count < payload)
                .then(|| format!("{cmd} is charged {charged} for a {payload}-byte payload"))
        })
        .collect();
    assert_eq!(undercharged, Vec::<String>::new());
}

#[test]
fn pong_reads_eight_byte_nonce_and_rejects_short() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let p = hub.register(a, a, &ver("/rbitcoin:test/"), false, PeerConnType::Inbound);
    let nonce = p.take_ping_send(10_000).expect("ping due");
    assert!(p.on_pong(&nonce.to_le_bytes(), 10_001).is_none());
    let short = p.on_pong(&[1, 2, 3], 10_002).expect("short pong");
    assert!(short.contains("Short payload"), "{short}");
    let nonce = p.take_ping_send(10_200).expect("next ping");
    let mut wrong = nonce.to_le_bytes();
    wrong[0] ^= 0xff;
    let mismatch = p.on_pong(&wrong, 10_201).expect("mismatched pong");
    assert!(mismatch.contains("Nonce mismatch"), "{mismatch}");
}

/// An externally forwarded onion without its own bind delivers peers
/// from loopback onto the ordinary listener. They share
/// the forwarder's address, so as on the marked onion bind they skip the
/// per-address handshake budget and the slot-eviction group cooldown there.
/// Without forwarding, loopback is an ordinary source and keeps both.
#[test]
fn forwarded_loopback_skips_the_address_budget_and_group_cooldown() {
    use rbitcoin_net::peers::MAX_INCOMPLETE_INBOUND_PER_ADDR;
    let ordinary: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let lo = std::net::IpAddr::from([127, 0, 0, 1]);
    for forward in [true, false] {
        let hub = PeerHub::new();
        if forward {
            hub.set_external_endpoints(vec![
                "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
                    .parse()
                    .unwrap(),
            ]);
        }
        let held: Vec<_> = (0..MAX_INCOMPLETE_INBOUND_PER_ADDR)
            .map(|_| hub.try_reserve_incomplete(lo, ordinary).unwrap())
            .collect();
        assert_eq!(
            hub.try_reserve_incomplete(lo, ordinary).is_some(),
            forward,
            "a further unfinished loopback handshake, forward={forward}"
        );
        drop(held);

        for port in 40000..40030 {
            hub.register_connecting(
                SocketAddr::from(([127, 0, 0, 1], port)),
                ordinary,
                true,
                PeerConnType::Inbound,
            );
        }
        assert!(hub.try_evict_inbound(), "an inbound session is evicted");
        assert_eq!(
            hub.inbound_discouraged(SocketAddr::from(([127, 0, 0, 1], 40030)), ordinary),
            !forward,
            "loopback group cooldown, forward={forward}"
        );
    }
}

/// Forwarding is also an operator's hidden service with no marked bind: the
/// node only knows its onion from `--external-ip`. The exemption stays off
/// a clearnet source and off a `v1` wallet bind, which forwarders never
/// reach.
#[test]
fn forwarded_loopback_exemption_follows_the_forwarder_only() {
    use rbitcoin_net::net_permissions::{parse_whitebind, NetPermTable};
    use rbitcoin_net::peers::MAX_INCOMPLETE_INBOUND_PER_ADDR;
    let ordinary: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let wallet: SocketAddr = "127.0.0.1:8335".parse().unwrap();
    let lo = std::net::IpAddr::from([127, 0, 0, 1]);
    let clear = std::net::IpAddr::from([10, 0, 3, 1]);
    let hub = PeerHub::new();
    let mut t = NetPermTable::default();
    t.whitebind
        .push(parse_whitebind("v1,noban@127.0.0.1:8335").unwrap());
    hub.set_net_perms(t);
    hub.set_external_endpoints(vec![
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion"
            .parse()
            .unwrap(),
    ]);
    let capped = |ip, bind| {
        let held: Vec<_> = (0..MAX_INCOMPLETE_INBOUND_PER_ADDR)
            .map(|_| hub.try_reserve_incomplete(ip, bind).unwrap())
            .collect();
        let over = hub.try_reserve_incomplete(ip, bind).is_none();
        drop(held);
        over
    };
    assert!(
        !capped(lo, ordinary),
        "an external onion forwards from loopback"
    );
    assert!(capped(lo, wallet), "the v1 wallet bind keeps its cap");
    assert!(capped(clear, ordinary), "a clearnet source keeps its cap");
    assert!(capped(lo, wallet), "forwarding does not reach the v1 bind");
    assert!(
        capped(clear, ordinary),
        "forwarding does not exempt clearnet"
    );
}

#[test]
fn native_i2p_handshake_budget_uses_remote_destination() {
    use rbitcoin_net::NetAddr;
    let hub = PeerHub::new();
    let local = NetAddr::I2p {
        dest: [0x11; 32],
        port: 0,
    };
    let remote = NetAddr::I2p {
        dest: [0x22; 32],
        port: 0,
    };
    let other = NetAddr::I2p {
        dest: [0x33; 32],
        port: 0,
    };
    let mut held: Vec<_> = (0..MAX_INCOMPLETE_INBOUND_PER_ADDR)
        .map(|_| {
            hub.try_reserve_incomplete_net(remote, local)
                .expect("source slot")
        })
        .collect();
    assert!(
        hub.try_reserve_incomplete_net(remote, local).is_none(),
        "one destination exhausts its unfinished-handshake budget"
    );
    assert!(
        hub.try_reserve_incomplete_net(other, local).is_some(),
        "another destination sharing SAM keeps its budget"
    );
    held.pop();
    assert!(
        hub.try_reserve_incomplete_net(remote, local).is_some(),
        "closing a handshake releases its destination slot"
    );
}

#[test]
fn address_learning_keeps_other_ports_on_our_ip_without_relaying_our_ip() {
    use rbitcoin_net::netaddr::ExternalEndpoint;
    use rbitcoin_net::NetAddr;

    let ipv4 = SocketAddr::from(([8, 8, 4, 4], 8333));
    let mapped = SocketAddr::new(Ipv4Addr::new(8, 8, 4, 4).to_ipv6_mapped().into(), 8333);
    let cjdns: SocketAddr = "[fc00::1]:8333".parse().unwrap();
    let foreign = NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333)));
    let cases = [
        (ExternalEndpoint::Explicit(NetAddr::Ip(ipv4)), ipv4),
        (ExternalEndpoint::BareIp(ipv4.ip()), ipv4),
        (ExternalEndpoint::Explicit(NetAddr::Ip(mapped)), ipv4),
        (
            ExternalEndpoint::Explicit(NetAddr::Ip(SocketAddr::new(ipv4.ip(), 18444))),
            SocketAddr::new(ipv4.ip(), 18444),
        ),
        (
            ExternalEndpoint::Explicit(NetAddr::from_socket(cjdns)),
            cjdns,
        ),
        (ExternalEndpoint::BareIp(cjdns.ip()), cjdns),
    ];
    for (external, own_socket) in cases {
        let hub = PeerHub::new();
        let now = 1_700_000_000;
        hub.set_mock_now(now);
        hub.set_listen_port(8333);
        hub.set_external_endpoints(vec![external]);
        let mut addrman = rbitcoin_net::seeds::AddrMan::new();
        addrman.set_cjdns_reachable(true);
        let book = Arc::new(Mutex::new(addrman));
        hub.set_addrman(book.clone());
        let own = NetAddr::from_socket(own_socket);
        let other_port = NetAddr::from_socket(SocketAddr::new(own_socket.ip(), 28333));
        let rows = [own, other_port, foreign]
            .into_iter()
            .map(|addr| AddrV2Message {
                time: now as u32,
                services: ServiceFlags::NETWORK | ServiceFlags::P2P_V2,
                addr: addr.to_addrv2(),
                port: addr.port(),
            })
            .collect::<Vec<_>>();
        hub.learn_addrv2(
            NetAddr::Ip(SocketAddr::from(([1, 1, 1, 1], 8333))),
            &rows,
            now,
        );
        let learned: HashSet<_> = book.lock().unwrap().dial_order().iter().copied().collect();
        assert_eq!(
            learned,
            HashSet::from([other_port, foreign]),
            "only our exact advertised socket is excluded from learning: {own_socket}"
        );
        assert!(
            hub.is_own_address(other_port),
            "relay filtering still protects the whole configured IP: {other_port}"
        );
        let reply = hub.addr_response_net("127.0.0.1:18444".parse().unwrap(), true);
        assert_eq!(
            reply.into_iter().map(|(_, addr)| addr).collect::<Vec<_>>(),
            vec![foreign],
            "GETADDR isolation is unchanged for {own_socket}"
        );
    }
}

#[test]
fn i2p_recycled_own_addresses_are_not_learned() {
    use bitcoin::p2p::address::AddrV2Message;
    use rbitcoin_net::NetAddr;

    let hub = PeerHub::new();
    let own = NetAddr::I2p {
        dest: [17; 32],
        port: 0,
    };
    let own_other_port = NetAddr::I2p {
        dest: [17; 32],
        port: 8333,
    };
    let other = NetAddr::I2p {
        dest: [18; 32],
        port: 0,
    };
    let other_nonzero_port = NetAddr::I2p {
        dest: [18; 32],
        port: 8333,
    };
    let source = NetAddr::I2p {
        dest: [19; 32],
        port: 0,
    };
    hub.set_p2p_i2p(own);
    hub.set_p2p_i2p_down(true);
    hub.set_i2p_reachable(true);
    let book = Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new()));
    hub.set_addrman(book.clone());
    let now = 1_700_000_000;
    let rows = [own, own_other_port, other, other_nonzero_port]
        .into_iter()
        .map(|addr| AddrV2Message {
            time: now as u32,
            services: ServiceFlags::NETWORK | ServiceFlags::P2P_V2,
            addr: addr.to_addrv2(),
            port: addr.port(),
        })
        .collect::<Vec<_>>();
    hub.learn_addrv2(source, &rows, now);
    assert_eq!(
        book.lock().unwrap().dial_order(),
        vec![other],
        "only foreign destinations with a SAM 3.1 port enter the dial book"
    );
    assert!(!book.lock().unwrap().dialable(other_nonzero_port));
}

/// Neighborhood of `is_pruned`, `is_relay_perm`, `ensure_host_port`,
/// `note_default_port`, Alert byte charge, and compact short-id length.
#[test]
fn peer_hub_flags_host_port_and_charge_neighborhood() {
    let hub = PeerHub::new();
    assert!(!hub.is_pruned());
    hub.set_pruned(true);
    assert!(hub.is_pruned());
    hub.set_pruned(false);
    assert!(!hub.is_pruned());

    assert!(!hub.is_relay_perm());
    hub.set_relay_perm(true);
    assert!(hub.is_relay_perm());
    hub.set_relay_perm(false);
    assert!(!hub.is_relay_perm());

    assert_eq!(
        ensure_host_port("127.0.0.1:8333", None).unwrap(),
        "127.0.0.1:8333"
    );
    assert_eq!(
        ensure_host_port("127.0.0.1", Some(8333)).unwrap(),
        "127.0.0.1:8333"
    );
    assert_eq!(
        ensure_host_port("example.com:8333", Some(1)).unwrap(),
        "example.com:8333"
    );
    assert_eq!(
        ensure_host_port(":8333", Some(1)).unwrap(),
        ":8333:1",
        "an empty host is not a host:port pair"
    );
    assert_eq!(
        ensure_host_port("[foo:8333", Some(9)).unwrap(),
        "[foo:8333:9",
        "a leading bracket is not a host:port pair"
    );
    assert!(ensure_host_port("", Some(1)).is_err());
    assert!(ensure_host_port("host name", Some(1)).is_err());

    assert_eq!(hub.default_port_opt(), None);
    hub.note_default_port(0);
    assert_eq!(hub.default_port_opt(), None, "port 0 does not stick");
    hub.note_default_port(8333);
    assert_eq!(hub.default_port_opt(), Some(8333));
    hub.note_default_port(18444);
    assert_eq!(
        hub.default_port_opt(),
        Some(8333),
        "a later nonzero port does not replace the first"
    );

    let alert = NetworkMessage::Alert(vec![0xab; 300]);
    let varint = bitcoin::consensus::encode::VarInt(300).size();
    assert_eq!(outbound_msg_bytes(&alert), varint + 300);

    use bitcoin::bip152::HeaderAndShortIds;
    use bitcoin::p2p::message_compact_blocks::CmpctBlock;
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let extra = bitcoin::Transaction {
        version: bitcoin::transaction::Version::ONE,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::ZERO,
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let mut two = genesis.clone();
    two.txdata.push(extra);
    let hsi = HeaderAndShortIds::from_block(&two, 1, 1, &[0]).expect("prefilled coinbase");
    assert_eq!(hsi.short_ids.len(), 1);
    let compact = NetworkMessage::CmpctBlock(CmpctBlock { compact_block: hsi });
    let one_short = outbound_msg_bytes(&compact);
    let hsi0 = HeaderAndShortIds::from_block(&genesis, 1, 1, &[0]).expect("coinbase only");
    assert!(hsi0.short_ids.is_empty());
    let compact0 = NetworkMessage::CmpctBlock(CmpctBlock {
        compact_block: hsi0,
    });
    let zero_short = outbound_msg_bytes(&compact0);
    assert_eq!(one_short, zero_short + 6);
}

#[test]
fn try_start_headers_sync_refuses_stopped_or_already_started() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let stopped = hub.register(
        a,
        a,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let now = 1_700_000_000u64;
    let genesis_time = 1_231_006_505u64;
    stopped.request_disconnect();
    assert!(
        !hub.try_start_headers_sync(&stopped, now, genesis_time),
        "a peer already leaving must not take the headers-sync slot"
    );
    let live = hub.register(
        b,
        b,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    assert!(hub.try_start_headers_sync(&live, now, genesis_time));
    // Caught up: the slot exchange is not consulted, so only `sync_started`
    // can refuse this call. A not-caught-up retry fails the exchange either way.
    assert!(
        !hub.try_start_headers_sync(&live, now, now),
        "a peer that already started must not start again once the tip is caught up"
    );
}

#[test]
fn release_cmpct_fill_keeps_row_while_either_side_holds() {
    let hub = PeerHub::new();
    let blk = BlockHash::from_byte_array([0x33; 32]);
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(hub.try_cmpct_fill_slot(blk, true));
    hub.release_cmpct_fill(blk, false);
    assert!(
        !hub.try_cmpct_fill_slot(blk, true),
        "two inbound fills still occupy the row after a no-op outbound release"
    );
    hub.release_cmpct_fill(blk, true);
    hub.release_cmpct_fill(blk, true);
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(hub.try_cmpct_fill_slot(blk, false));
    hub.release_cmpct_fill(blk, true);
    assert!(
        !hub.try_cmpct_fill_slot(blk, false),
        "an outbound fill keeps the row after the inbound side is gone"
    );
    hub.release_cmpct_fill(blk, false);
    assert!(
        hub.try_cmpct_fill_slot(blk, false),
        "the row is gone when inbound and outbound are both zero"
    );
}

#[test]
fn queue_feefilter_all_skips_block_relay_and_forcerelay() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let b = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);
    let c = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3);
    let inbound = hub.register(a, a, &ver("/rbitcoin:test/"), true, PeerConnType::Inbound);
    let block_relay = hub.register(
        b,
        b,
        &ver("/rbitcoin:test/"),
        false,
        PeerConnType::BlockRelay,
    );
    let forced = hub.register(c, c, &ver("/rbitcoin:test/"), true, PeerConnType::Inbound);
    let (_in_tx, _in_rx) = inbound.open_out();
    let (_br_tx, _br_rx) = block_relay.open_out();
    let (_forced_tx, _forced_rx) = forced.open_out();
    hub.queue_feefilter_all(1_000);
    assert_eq!(inbound.sent_feefilter_sat_kvb(), 1_000);
    assert_eq!(
        block_relay.sent_feefilter_sat_kvb(),
        -1,
        "block-relay must not get a feefilter"
    );
    assert_eq!(forced.sent_feefilter_sat_kvb(), 1_000);
    hub.set_forcerelay_perm(true);
    hub.queue_feefilter_all(2_000);
    assert_eq!(
        inbound.sent_feefilter_sat_kvb(),
        1_000,
        "forcerelay must not get a later feefilter"
    );
    assert_eq!(forced.sent_feefilter_sat_kvb(), 1_000);
    assert_eq!(block_relay.sent_feefilter_sat_kvb(), -1);
}
