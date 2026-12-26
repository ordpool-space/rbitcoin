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

#[test]
fn peer_service_sendcmpct_and_trying_log_helpers() {
    let hub = PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    for (services, want) in [
        (ServiceFlags::NETWORK, true),
        (ServiceFlags::NETWORK_LIMITED, true),
        (ServiceFlags::WITNESS, false),
    ] {
        let mut msg = ver("serve");
        msg.services = services;
        let peer = hub.register(addr, addr, &msg, false, PeerConnType::OutboundFullRelay);
        assert_eq!(peer.can_serve_blocks(), want);
    }

    assert_eq!(PendingSendCmpct::from_u8(0), PendingSendCmpct::None);
    assert_eq!(PendingSendCmpct::from_u8(1), PendingSendCmpct::Lb);
    assert_eq!(PendingSendCmpct::from_u8(2), PendingSendCmpct::Hb);
    assert_eq!(PendingSendCmpct::from_u8(3), PendingSendCmpct::None);
    assert_eq!(PendingSendCmpct::from_u8(255), PendingSendCmpct::None);
    assert_eq!(
        (
            PendingSendCmpct::None as u8,
            PendingSendCmpct::Lb as u8,
            PendingSendCmpct::Hb as u8
        ),
        (0, 1, 2)
    );

    let remote = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(25, 0, 0, 1)), 8333);
    assert_eq!(
        trying_connection_log(PeerConnType::OutboundFullRelay, remote),
        "trying connection (outbound-full-relay) to 25.0.0.1:8333"
    );
    assert_eq!(
        trying_connection_log(PeerConnType::AddrFetch, remote),
        "trying connection (addr-fetch) to 25.0.0.1:8333"
    );
}

#[test]
fn snapshot_hides_fin_completed_keeps_connecting() {
    let (listener, addr) = rbitcoin_net::testutil::bind_std_loopback();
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
    let connecting_id = connecting.id;
    let counters = connecting.open_socket().counters();
    // Park the orphan before holding `rbtc-off-pool`: `admit_from` runs on the
    // async admit path and dispatches through `off_pool`. `register_handshaken_net`
    // preserves `connecting.id`, so the queued erase targets the same peer id.
    let err = mp
        .admit_from(
            &crate::tx_relay::parked_orphan_tx(),
            TxOrigin::Relay(Some(connecting.id)),
        )
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_net::AcceptError::Orphaned { .. }),
        "{err}"
    );
    assert_eq!(mp.orphan_count(), 1);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();

    // Hold `rbtc-off-pool` so a queued erase cannot run before the assertion.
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
    assert_eq!(peer.id, connecting_id);
    drop(writing);
    release_tx.send(()).unwrap();
    rt.block_on(held).expect("off-pool hold");
    rt.block_on(rbitcoin_net::reactor::off_pool(|| ()));
    assert_eq!(mp.orphan_count(), 1);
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

/// Byte totals survive peer disconnect, closed-socket sweeps run once, and
/// concurrent reader/writer tasks count every byte.
#[test]
fn net_totals_disconnected_sweep_and_two_threads() {
    use rbitcoin_net::net_totals::NetTotals;
    use rbitcoin_net::NetAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
    assert_eq!(hub.byte_totals(), net_bytes(300, 200));
    move_bytes(&rt, &mut a_halves, 1_000, 500);
    let b = hold_session(
        &hub,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2)), 8333),
    );
    let mut b_halves = halves(b.open_socket());
    move_bytes(&rt, &mut b_halves, 40, 30);
    assert_eq!(hub.byte_totals(), net_bytes(1_340, 730));
    hub.unregister(a.id);
    assert_eq!(hub.byte_totals(), net_bytes(1_340, 730));
    move_bytes(&rt, &mut a_halves, 7, 3);
    assert_eq!(hub.byte_totals(), net_bytes(1_347, 733));
    hub.unregister(b.id);
    assert_eq!(hub.byte_totals(), net_bytes(1_347, 733));
    drop((connecting, a, a_halves, b, b_halves));
    assert_eq!(hub.byte_totals(), net_bytes(1_347, 733));

    // Closed-socket sweep + kept reader half.
    let nt1 = NetTotals::new(Arc::default());
    let mut sockets = [(); 4].map(|_| halves(nt1.open_socket()));
    for (i, socket) in sockets.iter_mut().enumerate() {
        move_bytes(&rt, socket, 10 << i, 1 << i);
    }
    let [c0, c1, c2, c3] = sockets;
    drop((c0, c1, c3));
    assert_eq!(nt1.open_sockets(), 4);
    assert_eq!((nt1.totals(), nt1.open_sockets()), (net_bytes(150, 15), 1));
    assert_eq!((nt1.totals(), nt1.open_sockets()), (net_bytes(150, 15), 1));
    drop(c2);
    assert_eq!((nt1.totals(), nt1.open_sockets()), (net_bytes(150, 15), 0));

    let nt2 = NetTotals::new(Arc::default());
    let mut s3 = [(); 3].map(|_| halves(nt2.open_socket()));
    for socket in &mut s3 {
        move_bytes(&rt, socket, 5, 2);
    }
    drop(s3);
    assert_eq!(nt2.open_sockets(), 3);
    let mut fresh = halves(nt2.open_socket());
    assert_eq!(nt2.open_sockets(), 1);
    move_bytes(&rt, &mut fresh, 1, 1);
    assert_eq!(nt2.totals(), net_bytes(16, 7));

    let nt3 = NetTotals::new(Arc::default());
    let (mut reader, writer) = halves(nt3.open_socket());
    drop(writer);
    let mut buf = [0u8; 24];
    rt.block_on(reader.read_exact(&mut buf)).unwrap();
    assert_eq!((nt3.totals(), nt3.open_sockets()), (net_bytes(24, 0), 1));
    rt.block_on(reader.read_exact(&mut buf)).unwrap();
    drop(reader);
    assert_eq!((nt3.totals(), nt3.open_sockets()), (net_bytes(48, 0), 0));

    // Reader and writer on two threads count every byte.
    let mt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let nt4 = NetTotals::new(Arc::default());
    let h = nt4.open_socket();
    let counters = h.counters();
    let (mut read, mut write) = halves(h);
    mt.block_on(async {
        let r = tokio::spawn(async move {
            for _ in 0..1_000 {
                read.read_exact(&mut [0u8; 7]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        let w = tokio::spawn(async move {
            for _ in 0..1_000 {
                write.write_all(&[0u8; 5]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        r.await.unwrap();
        w.await.unwrap();
    });
    assert_eq!((counters.recv(), counters.sent()), (7_000, 5_000));
    drop(counters);
    assert_eq!(
        (nt4.totals(), nt4.open_sockets()),
        (net_bytes(7_000, 5_000), 0)
    );
}

#[test]
fn disconnect_id_shuts_down_tcp_so_far_side_sees_eof() {
    use std::io::{Read, Write};

    use std::time::{Duration, Instant};

    for disconnect_first in [false, true] {
        let (listener, addr) = rbitcoin_net::testutil::bind_std_loopback();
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
fn connecting_peer_v2_and_version_handshake_timeout_logs() {
    struct CaptureGuard;
    impl Drop for CaptureGuard {
        fn drop(&mut self) {
            rbitcoin_log::capture_logs(false);
        }
    }
    let _guard = CaptureGuard;

    // 1. Pre-transport v2 timeout disconnects and logs peer=0.
    rbitcoin_log::capture_logs(true);
    let hub1 = PeerHub::new();
    hub1.set_peer_timeout_secs(3);
    hub1.set_mock_now(1_700_000_000);
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    let p = hub1.register_connecting(a, a, true, PeerConnType::Inbound);
    assert!(!p.handshake_complete());
    hub1.set_mock_now(1_700_000_002);
    assert!(!p.stop.load(Ordering::SeqCst));
    hub1.set_mock_now(1_700_000_003);
    let logs1 = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(p.stop.load(Ordering::SeqCst) && hub1.get(p.id).is_none());
    assert!(
        logs1
            .iter()
            .any(|(_, m)| m.contains("v2 handshake timed out, disconnecting peer=0")),
        "{logs1:?}"
    );

    // 2. Post-transport v2 timeout logs all three connecting peer IDs in order.
    rbitcoin_log::capture_logs(true);
    let hub2 = PeerHub::new();
    hub2.set_peer_timeout_secs(3);
    hub2.set_mock_now(1_700_000_000);
    let addr = |port| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let peers: Vec<_> = (1..=3)
        .map(|port| {
            let s = hub2.register_connecting(addr(port), addr(port), true, PeerConnType::Inbound);
            s.mark_v2_transport_ready();
            s
        })
        .collect();
    assert_eq!(peers.iter().map(|p| p.id).collect::<Vec<_>>(), [0, 1, 2]);
    hub2.set_mock_now(1_700_000_003);
    let logs2 = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let got: Vec<u64> = logs2
        .iter()
        .filter_map(|(_, m)| {
            [0u64, 1, 2].into_iter().find(|id| {
                m.contains(&format!(
                    "version handshake timeout, disconnecting peer={id}"
                ))
            })
        })
        .collect();
    assert_eq!(got, vec![0, 1, 2], "{logs2:?}");

    // 3. Handshake timeout tick still logs when stop is already set.
    rbitcoin_log::capture_logs(true);
    let hub3 = PeerHub::new();
    hub3.set_peer_timeout_secs(3);
    hub3.set_mock_now(1_700_000_000);
    let p3 = hub3.register_connecting(a, a, true, PeerConnType::Inbound);
    p3.mark_v2_transport_ready();
    p3.request_disconnect();
    let _ = rbitcoin_log::take_logs();
    hub3.mock_now.store(1_700_000_003, Ordering::Release);
    let policy = rbitcoin_net::peer::HandshakePolicy {
        hub: None,
        peers: Some(&hub3),
        session: Some(p3.as_ref()),
        conn_type: PeerConnType::Inbound,
    };
    let err = rbitcoin_net::peer::fail_if_handshake_timed_out(&policy);
    let logs3 = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(matches!(err, Err(rbitcoin_net::error::NetError::Timeout)));
    assert!(
        logs3
            .iter()
            .any(|(_, m)| m.contains("version handshake timeout, disconnecting peer=0")),
        "{logs3:?}"
    );

    // 4. The accept-side deadline names the same phase: a client that sends
    // no key never got past the v2 handshake.
    rbitcoin_log::capture_logs(true);
    let hub4 = PeerHub::new();
    hub4.set_peer_timeout_secs(1);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let err = rt.block_on(async {
        let (listener, bind) = rbitcoin_net::testutil::bind_loopback().await;
        let _silent = tokio::net::TcpStream::connect(bind).await.unwrap();
        let (stream, from) = listener.accept().await.unwrap();
        let endpoint = PeerEndpoint {
            addr: from,
            net: rbitcoin_net::NetAddr::from_socket(from),
            addrbind: rbitcoin_net::NetAddr::from_socket(bind),
        };
        let magic = bitcoin::p2p::Magic::REGTEST;
        rbitcoin_net::peer::inbound_connect_and_handshake(
            stream,
            magic,
            endpoint,
            0,
            "/rbitcoin:test/",
            &hub4,
        )
        .await
        .map(|_| ())
    });
    let logs4 = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(matches!(err, Err(rbitcoin_net::error::NetError::Timeout)));
    assert!(
        logs4
            .iter()
            .any(|(_, m)| m.contains("v2 handshake timed out, disconnecting peer=0")),
        "{logs4:?}"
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
    hub.release_cmpct_fill(blk, false);
    assert!(!hub.try_cmpct_fill_slot(blk, true));
    hub.release_cmpct_fill(blk, true);
    hub.release_cmpct_fill(blk, true);
    assert!(hub.try_cmpct_fill_slot(blk, true));
    assert!(hub.try_cmpct_fill_slot(blk, false));
    hub.release_cmpct_fill(blk, true);
    assert!(!hub.try_cmpct_fill_slot(blk, false));
    hub.release_cmpct_fill(blk, false);
    assert!(hub.try_cmpct_fill_slot(blk, false));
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

/// A heartbeat that began before `setmocktime` moved the clock back judges
/// a connecting peer by the clock it has now, not by the later time it
/// started with.
#[cfg(debug_assertions)]
#[test]
fn a_heartbeat_across_a_clock_set_back_keeps_a_connecting_peer() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    hub.set_mock_now(1_700_000_000);
    let p = hub.register_connecting(a, a, true, PeerConnType::Inbound);
    let clock = Arc::clone(&hub.mock_now);
    let set_back = Arc::new(AtomicBool::new(false));
    let ran = Arc::clone(&set_back);
    hub.set_before_handshake_list(move || {
        clock.store(1_700_000_000, Ordering::Release);
        ran.store(true, Ordering::Release);
    });
    hub.mock_now.store(1_700_001_000, Ordering::Release);
    hub.on_session_heartbeat();
    assert!(set_back.load(Ordering::Acquire), "set back during the beat");
    assert!(!p.stop.load(Ordering::SeqCst));
    assert!(hub.get(p.id).is_some());
    hub.set_mock_now(1_700_001_000);
    assert!(p.stop.load(Ordering::SeqCst), "the timeout still applies");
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
fn cidr_noban_is_per_peer_and_separate_from_hub_trusted() {
    let hub1 = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    hub1.register(
        a,
        bind,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    hub1.set_noban(true);
    assert!(hub1.snapshot()[0].permissions.is_empty());
    let mut t1 = rbitcoin_net::NetPermTable::default();
    t1.whitelist
        .push(rbitcoin_net::parse_whitelist("noban,out@127.0.0.1").unwrap());
    hub1.set_net_perms(t1);
    // Core gives an `out` grant to manual connections only.
    hub1.register(
        a,
        bind,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::Manual,
    );
    let granted: Vec<_> = hub1
        .snapshot()
        .into_iter()
        .map(|p| (p.conn_type, p.permissions))
        .collect();
    assert_eq!(granted[0], (PeerConnType::OutboundFullRelay, vec![]));
    assert_eq!(
        granted[1],
        (
            PeerConnType::Manual,
            vec!["noban".to_string(), "download".to_string()]
        )
    );

    let hub2 = PeerHub::new();
    let local = hub2.register(
        a,
        bind,
        &ver("/rbitcoin:0.1.0/"),
        true,
        PeerConnType::Inbound,
    );
    let other = hub2.register(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 18444),
        bind,
        &ver("/rbitcoin:0.1.0/"),
        true,
        PeerConnType::Inbound,
    );
    let mut t2 = rbitcoin_net::NetPermTable::default();
    t2.whitelist
        .push(rbitcoin_net::parse_whitelist("noban@127.0.0.1").unwrap());
    hub2.set_net_perms(t2);
    assert!(!hub2.is_noban() && local.session_noban() && !other.session_noban());
    hub2.set_noban(true);
    assert!(other.session_noban());
}

#[test]
fn trust_peer_enforces_addnode_and_resolved_host_dialing() {
    let hub = PeerHub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    let trusted: SocketAddr = "192.0.2.1:8333".parse().unwrap();
    let other: SocketAddr = "192.0.2.2:8333".parse().unwrap();
    hub.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(trusted)), None);
    let err = hub.addnode(other, "add").unwrap_err();
    assert!(err.contains("trust-peer") && err.contains("192.0.2.1:8333"));
    assert!(take_dials(&mut rx).is_empty());
    hub.addnode(trusted, "add").unwrap();
    assert_eq!(take_dials(&mut rx).len(), 1);
    assert!(hub
        .addconnection(other, PeerConnType::OutboundFullRelay)
        .unwrap_err()
        .contains("192.0.2.1:8333"));
    assert!(hub
        .addnode_host("192.0.2.9:8333", "onetry", 8333)
        .unwrap_err()
        .contains("trust-peer"));
    hub.addnode_host("192.0.2.1:8333", "onetry", 8333).unwrap();
    hub.set_trust_peer(None, Some("seed.example:8333".into()));
    assert!(hub
        .addnode(other, "remove")
        .unwrap_err()
        .contains("seed.example:8333"));
    hub.addnode_host("seed.example:8333", "add", 8333).unwrap();
    assert!(hub
        .addnode_host("other.example", "add", 8333)
        .unwrap_err()
        .contains("seed.example:8333"));

    let hub2 = PeerHub::new();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    hub2.set_dialer(tx2);
    hub2.set_trust_peer(None, Some("localhost:8333".into()));
    hub2.set_connect_hosts(vec!["localhost:8333".into()], 8333);
    hub2.redial_remembered();
    let got = take_dials(&mut rx2);
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(matches!(
        got[0].target,
        DialTarget::Socket(addr) if addr.ip().is_loopback() && addr.port() == 8333
    ));
    let other2: SocketAddr = "192.0.2.9:8333".parse().unwrap();
    assert!(hub2
        .dial_manual_target(DialTarget::Socket(other2))
        .unwrap_err()
        .contains("localhost:8333"));
    assert!(take_dials(&mut rx2).is_empty());
}

/// High-bandwidth selection waits for tx relay (skipped for trusted peers and
/// `-blocksonly`); compact `getdata` tracks tx relay except when no mempool is attached.
#[test]
fn high_bandwidth_and_compact_getdata_follow_tx_relay() {
    use rbitcoin_net::peer::{getdata_use_compact, maybe_select_hb_if_relay, note_accepted_hb};

    let (dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled("hb-cmpct-relay");
    let mp =
        rbitcoin_net::tx_relay::MempoolHub::open(dir.path().join("mp"), Arc::clone(&chain.query))
            .unwrap();
    assert!(chain.attach_mempool(Arc::clone(&mp)).is_ok());
    assert!(chain.in_ibd() && !mp.relay_enabled());
    assert!(!getdata_use_compact(&chain, 2) && !getdata_use_compact(&chain, 1));

    let addr: SocketAddr = "1.2.3.4:8333".parse().unwrap();
    let bind = SocketAddr::from(([127, 0, 0, 1], 1));
    let join = |hub: &Arc<PeerHub>, a: SocketAddr, inbound: bool, typ: PeerConnType| {
        hub.register(a, bind, &ver("/rbitcoin:0.1.0/"), inbound, typ)
    };

    let during = PeerHub::new();
    let ibd_peer = join(&during, addr, true, PeerConnType::Inbound);
    maybe_select_hb_if_relay(&chain, Some(&ibd_peer));
    assert!(!ibd_peer.hb_to.load(Ordering::Relaxed));

    chain.finished_ibd.store(true, Ordering::Release);
    assert!(!chain.in_ibd() && !mp.relay_enabled());
    maybe_select_hb_if_relay(&chain, Some(&ibd_peer));
    assert!(!ibd_peer.hb_to.load(Ordering::Relaxed));
    assert!(!getdata_use_compact(&chain, 2));

    mp.set_relay_enabled(true);
    assert!(getdata_use_compact(&chain, 2) && !getdata_use_compact(&chain, 1));
    maybe_select_hb_if_relay(&chain, Some(&ibd_peer));
    assert!(ibd_peer.hb_to.load(Ordering::Relaxed));

    // Trusted session stays low-bandwidth even with relay enabled.
    let trusted_hub = PeerHub::new();
    trusted_hub.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(addr)), None);
    let trusted = join(&trusted_hub, addr, false, PeerConnType::OutboundFullRelay);
    maybe_select_hb_if_relay(&chain, Some(&trusted));
    note_accepted_hb(true, &Some((Arc::clone(&trusted_hub), trusted.id)));
    assert!(!trusted.hb_to.load(Ordering::Relaxed));
    assert!(!trusted_hub
        .hb_selected
        .lock()
        .unwrap()
        .contains(&trusted.id));

    let open = PeerHub::new();
    let peer = join(&open, addr, false, PeerConnType::OutboundFullRelay);
    maybe_select_hb_if_relay(&chain, Some(&peer));
    assert!(peer.hb_to.load(Ordering::Relaxed));

    // -blocksonly suppresses both HB selection and compact getdata.
    chain.set_blocks_only(true);
    assert!(!getdata_use_compact(&chain, 2));
    let quiet = PeerHub::new();
    let blocked = join(
        &quiet,
        "1.2.3.5:8333".parse().unwrap(),
        true,
        PeerConnType::Inbound,
    );
    maybe_select_hb_if_relay(&chain, Some(&blocked));
    assert!(!blocked.hb_to.load(Ordering::Relaxed));

    // A hub with no mempool already uses compact getdata and selects HB during IBD.
    let (_bare_dir, bare) = rbitcoin_net::chain::tiny_regtest_hub_labeled("cmpct-getdata-bare");
    assert!(bare.in_ibd() && getdata_use_compact(&bare, 2));
    let bare_hub = PeerHub::new();
    let bare_peer = join(&bare_hub, addr, false, PeerConnType::OutboundFullRelay);
    maybe_select_hb_if_relay(&bare, Some(&bare_peer));
    assert!(bare_peer.hb_to.load(Ordering::Relaxed));
    let bare_trusted_hub = PeerHub::new();
    bare_trusted_hub.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(addr)), None);
    let bare_trusted = join(
        &bare_trusted_hub,
        addr,
        false,
        PeerConnType::OutboundFullRelay,
    );
    maybe_select_hb_if_relay(&bare, Some(&bare_trusted));
    note_accepted_hb(
        true,
        &Some((Arc::clone(&bare_trusted_hub), bare_trusted.id)),
    );
    assert!(!bare_trusted.hb_to.load(Ordering::Relaxed));
    assert!(!bare_trusted_hub
        .hb_selected
        .lock()
        .unwrap()
        .contains(&bare_trusted.id));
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

fn hub_with_dialer() -> (Arc<PeerHub>, mpsc::UnboundedReceiver<DialRequest>) {
    let hub = PeerHub::new();
    let (tx, rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    (hub, rx)
}

fn check_resolve_replaces_socket() {
    // `--trust-peer` hostname replaces its single socket.
    let (hub, mut rx) = hub_with_dialer();
    hub.set_trust_peer(None, Some("seed.example:8333".into()));
    hub.set_connect_hosts(vec!["seed.example:8333".into()], 8333);
    let (first, second): (SocketAddr, SocketAddr) = (
        "1.2.3.4:8333".parse().unwrap(),
        "5.6.7.8:8333".parse().unwrap(),
    );
    assert!(!rbitcoin_net::netaddr::clearnet_unroutable(second.ip()));
    let generation = std::cell::Cell::new(0u8);
    let resolve = |host: &str| {
        assert!(host.contains("seed.example"), "resolver saw {host}");
        Ok(DialTarget::Socket(if generation.get() == 0 {
            first
        } else {
            second
        }))
    };
    hub.redial_remembered_with(resolve);
    let got = take_dials(&mut rx);
    assert_eq!((got.len(), dial_socket(&got[0])), (1, first));
    let old = hold_session(&hub, first);
    generation.set(1);
    hub.redial_remembered_with(resolve);
    assert!(hub
        .get(old.id)
        .is_some_and(|p| p.stop.load(Ordering::Relaxed)));
    let got = take_dials(&mut rx);
    assert_eq!((got.len(), dial_socket(&got[0])), (1, second));
    assert!(hub
        .addnode(first, "add")
        .unwrap_err()
        .contains("seed.example"));
    let live = hold_session(&hub, second);
    hub.redial_remembered_with(resolve);
    assert!(hub.get(live.id).is_some() && take_dials(&mut rx).is_empty());

    // `--connect` hostnames keep shared sockets and skip IP literals.
    let (hub, mut rx) = hub_with_dialer();
    hub.set_connect_hosts(vec!["a.example:8333".into(), "b.example:8333".into()], 8333);
    let literal: SocketAddr = "8.8.8.8:8333".parse().unwrap();
    hub.set_connect_addrs(vec![rbitcoin_net::NetAddr::Ip(literal)]);
    let (shared, moved): (SocketAddr, SocketAddr) = (first, second);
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
            panic!("resolved unexpected host: {host}");
        };
        Ok(DialTarget::Socket(addr))
    };
    hub.redial_remembered_with(resolve);
    assert!(asked.borrow().iter().all(|h| !h.contains("8.8.8.8")));
    let ips: Vec<SocketAddr> = take_dials(&mut rx).iter().map(dial_socket).collect();
    assert!(ips.contains(&shared) && ips.contains(&literal));
    let (shared_peer, literal_peer) = (hold_session(&hub, shared), hold_session(&hub, literal));
    phase.set(1);
    hub.redial_remembered_with(resolve);
    assert!(hub.get(shared_peer.id).is_some() && hub.get(literal_peer.id).is_some());
    assert!(take_dials(&mut rx).iter().any(|d| dial_socket(d) == moved));
    let moved_peer = hold_session(&hub, moved);
    phase.set(2);
    hub.redial_remembered_with(resolve);
    assert!(hub
        .get(shared_peer.id)
        .is_some_and(|p| p.stop.load(Ordering::Relaxed)));
    assert!(hub.get(literal_peer.id).is_some() && hub.get(moved_peer.id).is_some());
    assert!(take_dials(&mut rx).iter().all(|d| dial_socket(d) != moved));
}

fn check_bare_i2p_default_ports() {
    use rbitcoin_net::NetAddr;
    let i2p = NetAddr::I2p {
        dest: [29; 32],
        port: 0,
    };
    let host = i2p.host_str();
    let expected = DialTarget::from_net(i2p);
    for command in ["add", "onetry"] {
        let (hub, mut rx) = hub_with_dialer();
        hub.addnode_host(&host, command, 18444).unwrap();
        let got = take_dials(&mut rx);
        assert_eq!((got.len(), got[0].target.clone()), (1, expected.clone()));
        drop(got);
        hub.redial_remembered();
        let retried = take_dials(&mut rx);
        if command == "add" {
            assert_eq!(
                (retried.len(), retried[0].target.clone()),
                (1, expected.clone())
            );
        } else {
            assert!(retried.is_empty());
        }
    }
    let (pinned, mut rx) = hub_with_dialer();
    pinned.set_trust_peer(Some(i2p), None);
    for spec in [host.clone(), i2p.to_string()] {
        pinned.addnode_host(&spec, "onetry", 18444).unwrap();
        let dial = take_dials(&mut rx);
        assert_eq!((dial.len(), dial[0].target.clone()), (1, expected.clone()));
    }
    let foreign = NetAddr::I2p {
        dest: [28; 32],
        port: 0,
    };
    for spec in [foreign.host_str(), format!("{host}:8333")] {
        assert!(pinned.addnode_host(&spec, "onetry", 18444).is_err());
        assert!(take_dials(&mut rx).is_empty());
    }
    let (hub, mut rx) = hub_with_dialer();
    assert_eq!(hub.host_dial_target(&host).unwrap(), expected);
    hub.set_connect_hosts(vec![host.clone()], 18444);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!((got.len(), got[0].target.clone()), (1, expected.clone()));
    assert_eq!(hub.host_dial_target(&host).unwrap(), expected);
    assert_eq!(
        hub.host_dial_target(&format!("{host}:8333")).unwrap(),
        DialTarget::Domain { host, port: 8333 }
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
        DialTarget::from_net(onion)
    );
    assert_eq!(
        hub.host_dial_target("1.1.1.1").unwrap(),
        DialTarget::Socket("1.1.1.1:18444".parse().unwrap())
    );
    assert_eq!(
        hub.host_dial_target("i2p-port-control.invalid").unwrap(),
        DialTarget::Domain {
            host: "i2p-port-control.invalid".into(),
            port: 18444
        }
    );
}

fn check_addnode_dedup_and_addconnection() {
    let hub = PeerHub::new();
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
    for cmd in ["add", "onetry", "remove"] {
        assert!(hub.addnode(a, cmd).unwrap_err().contains("no dialer"));
    }
    assert!(hub
        .added
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_empty());
    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.set_dialer(tx);
    hub.redial_remembered();
    assert!(take_dials(&mut rx).is_empty());
    assert!(hub
        .addnode(a, "nope")
        .unwrap_err()
        .contains("unknown addnode command"));
    let with_port = parse_peer_addr_with_port("localhost:18444", None).expect("localhost:port");
    assert!(with_port.is_ipv4() && with_port.port() == 18444);
    let bare = parse_peer_addr_with_port("localhost", Some(18444)).expect("localhost default");
    assert!(bare.is_ipv4() && bare.port() == 18444);
    let lit: SocketAddr = "127.0.0.1:18444".parse().unwrap();
    assert_eq!(
        parse_peer_addr_with_port("127.0.0.1:18444", None).unwrap(),
        lit
    );
    assert!(parse_peer_addr_with_port("not-a-real-host.invalid", Some(18444)).is_err());
    hub.addnode_host("not-a-real-host.invalid", "add", 18444)
        .unwrap();
    assert!(take_dials(&mut rx).is_empty());
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9);
    hub.redial_remembered_with(|_| Ok(DialTarget::Socket(addr)));
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 1);
    assert!(matches!(got[0].target, DialTarget::Socket(x) if x == addr));
    assert!(hub
        .addnode_host("not-a-real-host.invalid", "onetry", 18444)
        .is_err());

    // Redial deduplicates addnode + connect; connect hosts and addrs share one dial.
    check_redial_dedup_and_addconnection();
}

fn check_redial_dedup_and_addconnection() {
    let (hub, mut rx) = hub_with_dialer();
    hub.addnode_host("127.0.0.1:18444", "add", 18444).unwrap();
    assert_eq!(take_dials(&mut rx).len(), 1);
    hub.set_connect_hosts(vec!["127.0.0.1:18444".into()], 18444);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!((got.len(), got[0].typ), (1, PeerConnType::Manual));
    let (hub, mut rx) = hub_with_dialer();
    hub.set_connect_hosts(vec!["127.0.0.1:18445".into()], 18444);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!((got.len(), got[0].typ), (1, PeerConnType::Manual));
    drop(got);
    let ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    hub.set_connect_addrs(vec![rbitcoin_net::NetAddr::Ip(ip), onion]);
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|d| d.typ == PeerConnType::Manual));
    assert_eq!(got[0].target, DialTarget::Socket(ip));
    assert_eq!(got[1].target, DialTarget::from_net(onion));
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
    assert_eq!(
        (got.len(), got[0].target.clone()),
        (1, DialTarget::from_net(onion))
    );

    // Skips connected/dialling endpoints; addconnection refuses inbound/private_broadcast.
    let (hub, mut rx) = hub_with_dialer();
    let ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18446);
    let live = hub.register(
        ip,
        ip,
        &ver("/rbitcoin:0.1.0/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    hub.addnode_host("127.0.0.1:18446", "onetry", 18444)
        .unwrap();
    hub.addnode_host("127.0.0.1:18446", "add", 18444).unwrap();
    hub.addnode(ip, "onetry").unwrap();
    assert!(take_dials(&mut rx).is_empty());
    let dialing = hub.dial_in_flight(&DialTarget::from_net(onion));
    hub.addnode_host(&onion.to_string(), "onetry", 18444)
        .unwrap();
    assert!(take_dials(&mut rx).is_empty());
    drop(dialing);
    hub.addnode_host(&onion.to_string(), "onetry", 18444)
        .unwrap();
    hub.addnode_host(&onion.to_string(), "add", 18444).unwrap();
    hub.redial_remembered();
    let got = take_dials(&mut rx);
    assert_eq!(
        (got.len(), got[0].target.clone()),
        (1, DialTarget::from_net(onion))
    );
    live.request_disconnect();
    hub.addnode_host("127.0.0.1:18446", "onetry", 18444)
        .unwrap();
    let got = take_dials(&mut rx);
    assert_eq!(
        (got.len(), got[0].target.clone(), got[0].typ),
        (1, DialTarget::Socket(ip), PeerConnType::Manual)
    );

    let ip_refuse = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18448);
    for typ in [PeerConnType::Inbound, PeerConnType::PrivateBroadcast] {
        assert!(hub
            .addconnection(ip_refuse, typ)
            .unwrap_err()
            .contains(typ.as_str()));
    }
    assert!(take_dials(&mut rx).is_empty());
    let ip_feeler = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18447);
    hub.addconnection(ip_feeler, PeerConnType::Feeler).unwrap();
    let feeler = take_dials(&mut rx);
    assert_eq!((feeler.len(), feeler[0].typ), (1, PeerConnType::Feeler));
    hub.addnode(ip_feeler, "onetry").unwrap();
    let got = take_dials(&mut rx);
    assert_eq!((got.len(), got[0].typ), (1, PeerConnType::Manual));
}

#[test]
fn dial_resolve_addnode_and_addconnection_contracts() {
    check_resolve_replaces_socket();
    check_bare_i2p_default_ports();
    check_addnode_dedup_and_addconnection();
}

fn take_dials(rx: &mut mpsc::UnboundedReceiver<DialRequest>) -> Vec<DialRequest> {
    let mut out = Vec::new();
    while let Ok(req) = rx.try_recv() {
        out.push(req);
    }
    out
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
fn stale_follow_evict_selection_and_outbound_full_relay_ids() {
    assert!(pick_stale_follow_evict(&[], 7, &[]).is_none());
    let ids = [3u64, 9, 12];
    let groups = [1u64, 2, 3];
    for salt in 0..16u64 {
        assert!(ids.contains(&pick_stale_follow_evict(&ids, salt, &groups).unwrap()));
    }
    assert_eq!(pick_stale_follow_evict(&ids, 0, &groups), Some(3));
    assert_eq!(pick_stale_follow_evict(&ids, 1, &groups), Some(9));
    assert_eq!(pick_stale_follow_evict(&ids, 2, &groups), Some(12));
    assert_eq!(pick_stale_follow_evict(&ids, 3, &groups), Some(3));

    let dup_ids = [1u64, 2, 3];
    let dup_groups = [10u64, 10, 20];
    assert_eq!(pick_stale_follow_evict(&dup_ids, 0, &dup_groups), Some(1));
    assert_eq!(pick_stale_follow_evict(&dup_ids, 1, &dup_groups), Some(2));
    for salt in 0..16u64 {
        let got = pick_stale_follow_evict(&dup_ids, salt, &dup_groups).unwrap();
        assert!(got == 1 || got == 2);
    }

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
    assert_eq!(hub.outbound_full_relay_ids(), vec![out.id]);
    hub.set_noban(true);
    assert!(hub.outbound_full_relay_ids().is_empty());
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

fn gossip_row(time: u32) -> AddrV2Message {
    AddrV2Message {
        time,
        services: ServiceFlags::NETWORK,
        addr: rbitcoin_net::NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333))).to_addrv2(),
        port: 8333,
    }
}

#[test]
fn getaddr_cache_bind_ttl_unroutable_and_bogon_filter() {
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
    assert_eq!((a.len(), b.len(), c.len()), (1000, 1000, 1000));
    assert_eq!(a, mapped);
    assert!(a != b && a != c && b != c);
    hub.set_mock_now(1_700_000_000 + 24 * 60 * 60);
    let expired = addr_ips(&hub.addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444))));
    assert_eq!(expired.len(), 1000);
    assert_ne!(a, expired);

    let hub_unr = PeerHub::new();
    hub_unr.set_mock_now(1_700_000_000);
    let mut am = rbitcoin_net::seeds::AddrMan::new();
    for addr in ["10.0.0.1:8333", "100.64.0.1:8333", "127.0.0.1:8333"] {
        let addr: SocketAddr = addr.parse().unwrap();
        assert!(am.add_learned(addr, addr, 64));
    }
    hub_unr.set_addrman(Arc::new(Mutex::new(am)));
    assert!(hub_unr
        .addr_response_for_bind(SocketAddr::from(([127, 0, 0, 1], 18444)))
        .is_empty());

    for ip in [
        IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
        IpAddr::V4(Ipv4Addr::new(198, 18, 0, 1)),
        IpAddr::V6(std::net::Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1)),
        IpAddr::V6(std::net::Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 1)),
    ] {
        assert!(!ip_is_advertisable(&ip, true), "{ip}");
    }
    assert!(ip_is_advertisable(
        &IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)),
        false
    ));
}

#[test]
fn getaddr_reply_time_discount_refresh_and_interval() {
    let now = 1_700_000_000u64;
    let source = rbitcoin_net::NetAddr::Ip(SocketAddr::from(([198, 51, 100, 7], 8333)));
    let bind0 = SocketAddr::from(([127, 0, 0, 1], 18444));
    let bind1 = SocketAddr::from(([127, 0, 0, 1], 18445));
    let fresh_hub = || {
        let hub = PeerHub::new();
        hub.set_mock_now(now);
        hub.set_addrman(Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new())));
        hub
    };
    for (learned_at, want) in [
        (1_699_000_000u32, 1_699_000_000 - 2 * 3_600),
        (1_699_996_400, 1_699_996_400 - 2 * 3_600),
        (0, now as u32 - 5 * 24 * 3_600 - 2 * 3_600),
        (now as u32 + 3_600, now as u32 - 5 * 24 * 3_600 - 2 * 3_600),
    ] {
        let hub = fresh_hub();
        hub.learn_addrv2(source, &[gossip_row(learned_at)], now);
        let got = hub.addr_response_for_bind(bind0);
        assert_eq!((got.len(), got[0].0), (1, want));
    }

    let hub_no_time = PeerHub::new();
    hub_no_time.set_mock_now(now);
    let mut am = rbitcoin_net::seeds::AddrMan::new();
    am.add(SocketAddr::from(([9, 9, 9, 9], 8333)));
    hub_no_time.set_addrman(Arc::new(Mutex::new(am)));
    assert_eq!(
        (
            hub_no_time.addr_response_for_bind(bind0).len(),
            hub_no_time.addr_response_for_bind(bind0)[0].0
        ),
        (1, now as u32 - 5 * 24 * 3_600)
    );
    hub_no_time.set_mock_now(now + 10 * 24 * 3_600);
    assert_eq!(
        hub_no_time.addr_response_for_bind(bind1)[0].0,
        now as u32 - 5 * 24 * 3_600
    );

    // Held-row refresh and 24h interval selection.
    let hub = fresh_hub();
    hub.learn_addrv2(source, &[gossip_row(1_699_996_400)], now);
    hub.learn_addrv2(source, &[gossip_row(1_700_000_000)], now);
    let first = hub.addr_response_for_bind(bind0);
    assert_eq!((first.len(), first[0].0), (1, 1_699_996_400 - 2 * 3_600));
    hub.set_mock_now(1_700_021_600);
    hub.learn_addrv2(source, &[gossip_row(1_700_021_600)], 1_700_021_600);
    assert_eq!(
        hub.addr_response_for_bind(bind1)[0].0,
        1_700_021_600 - 2 * 3_600
    );

    let hub2 = fresh_hub();
    hub2.learn_addrv2(source, &[gossip_row((now - 25 * 3_600) as u32)], now);
    hub2.learn_addrv2(source, &[gossip_row((now - 23 * 3_600) as u32)], now);
    let got = hub2.addr_response_for_bind(bind0);
    assert_eq!((got.len(), got[0].0), (1, (now - 25 * 3_600) as u32));
}

include!("overlay_addrman_journey.rs");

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

fn check_eviction_dial_stack_i2p_and_keyed_netgroup() {
    use rbitcoin_net::NetAddr;
    let hub = PeerHub::new();
    let target = DialTarget::Socket(SocketAddr::from(([1, 2, 3, 4], 8333)));
    let (first, second) = (hub.dial_in_flight(&target), hub.dial_in_flight(&target));
    assert_eq!(first.counts.lock().unwrap().get(&first.key).unwrap().n, 2);
    drop((first, second));
    let bind = SocketAddr::from(([127, 0, 0, 1], 8333));
    for i in 0..30u8 {
        hub.register_connecting(
            SocketAddr::from(([i + 1, 1, 0, 1], 8333)),
            bind,
            true,
            PeerConnType::Inbound,
        );
    }
    let before = hub.snapshot().len();
    assert!(hub.try_evict_inbound() && hub.snapshot().len() == before - 1);

    // Native I2P eviction groups remote destinations, pauses only the victim.
    let hub = PeerHub::new();
    let local = NetAddr::I2p {
        dest: [0x11; 32],
        port: 0,
    };
    let (mut endpoints, mut group) = (Vec::new(), None);
    for n in 0..30u8 {
        let mut dest = [0x22; 32];
        dest[31] = n;
        let endpoint = PeerEndpoint {
            addr: SocketAddr::from(([0, 0, 0, 0], 0)),
            net: NetAddr::I2p { dest, port: 0 },
            addrbind: local,
        };
        let peer = hub.register_connecting_endpoint(endpoint.clone(), true, PeerConnType::Inbound);
        assert_eq!(*group.get_or_insert(peer.netgroup()), peer.netgroup());
        assert_ne!(
            peer.netgroup(),
            rbitcoin_net::netgroup::netgroup_net(local, None)
        );
        endpoints.push((peer.id, endpoint));
    }
    assert!(hub.try_evict_inbound() && hub.snapshot().len() == 29);
    let (_, victim) = endpoints
        .iter()
        .find(|(id, _)| hub.get(*id).is_none())
        .unwrap();
    assert!(hub.inbound_endpoint_discouraged(victim));
    assert!(endpoints
        .iter()
        .filter(|(id, _)| hub.get(*id).is_some())
        .all(|(_, ep)| !hub.inbound_endpoint_discouraged(ep)));

    // Keyed netgroup protect leaves the highest raw /16 evicted on some hubs.
    let mut newest_evicted = 0;
    for _ in 0..32 {
        let hub = PeerHub::new();
        let mut newest = None;
        for i in 0..24u8 {
            newest = Some(
                hub.register_connecting(
                    SocketAddr::from(([i + 1, 1, 0, 1], 8333)),
                    bind,
                    true,
                    PeerConnType::Inbound,
                )
                .id,
            );
        }
        assert!(hub.try_evict_inbound());
        if !hub.snapshot().iter().any(|p| p.id == newest.unwrap()) {
            newest_evicted += 1;
        }
    }
    assert!(newest_evicted > 0);
}

#[test]
fn eviction_dial_stack_i2p_netgroup_onion_and_cjdns() {
    use rbitcoin_net::error::NetError::Protocol;
    use rbitcoin_net::peer::{punish_disconnect, rate_limit_disconnect, BAN_SCORE_THRESHOLD};
    use std::net::Ipv6Addr;

    check_eviction_dial_stack_i2p_and_keyed_netgroup();

    // Onion bind eviction skips forwarder group.
    for (local, evicted_source, next_source, marked) in [
        ([127, 0, 0, 1], [127, 0, 0, 1], [127, 0, 0, 1], false),
        ([127, 0, 0, 1], [127, 0, 0, 1], [127, 0, 0, 1], true),
        ([10, 0, 3, 2], [10, 0, 3, 1], [10, 0, 3, 1], false),
        ([10, 0, 3, 2], [10, 0, 3, 1], [10, 0, 3, 1], true),
        ([10, 0, 3, 2], [10, 0, 4, 9], [10, 0, 3, 1], false),
    ] {
        let (ordinary, onion) = (
            SocketAddr::from((local, 8333)),
            SocketAddr::from((local, 8334)),
        );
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
        assert!(hub.try_evict_inbound() && hub.snapshot().len() == 29);
        let next = SocketAddr::from((next_source, 40030));
        assert_eq!(hub.inbound_discouraged(next, ordinary), !marked);
        assert!(!hub.inbound_discouraged(next, onion));
    }

    // Onion bind disconnects are session-local.
    let hub = PeerHub::new();
    let (ordinary, onion): (SocketAddr, SocketAddr) = (
        "10.0.3.2:8333".parse().unwrap(),
        "10.0.3.2:8334".parse().unwrap(),
    );
    let source = |port| SocketAddr::from(([10, 0, 3, 1], port));
    hub.set_net_perms(rbitcoin_net::net_permissions::NetPermTable {
        onion_bind: Some(onion),
        ..Default::default()
    });
    let register =
        |port, bind| hub.register_connecting(source(port), bind, true, PeerConnType::Inbound);
    let mut score = 0;
    punish_disconnect(&mut score, Some(&register(40000, onion)));
    assert!(score >= BAN_SCORE_THRESHOLD && hub.snapshot().is_empty());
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
        assert!(hub.inbound_discouraged(source(40005), bind));
    }

    // CJDNS /32 slot eviction and tx-relay room.
    let hub1 = PeerHub::new();
    let bind = SocketAddr::from(([127, 0, 0, 1], 8333));
    let cjdns = |net: u16, host: u16| {
        SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0xfc10, net, 0, 0, 0, 0, 0, host)),
            8333,
        )
    };
    for net in 1..=30u16 {
        hub1.register_connecting(cjdns(net, 1), bind, true, PeerConnType::Inbound);
    }
    assert!(hub1.try_evict_inbound());
    assert_eq!(
        (1..=30u16)
            .filter(|net| hub1.inbound_discouraged(cjdns(*net, 2), bind))
            .count(),
        1
    );
    assert!(!hub1.inbound_discouraged(cjdns(0xffff, 1), bind));

    let hub2 = PeerHub::new();
    let newcomer = hub2.register(
        SocketAddr::from(([1, 0, 0, 1], 8333)),
        bind,
        &ver("/new/"),
        true,
        PeerConnType::Inbound,
    );
    hub2.register(
        SocketAddr::from(([2, 0, 0, 1], 8333)),
        bind,
        &ver("/out/"),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let mut quiet = ver("/quiet/");
    quiet.relay = false;
    hub2.register(
        SocketAddr::from(([3, 0, 0, 1], 8333)),
        bind,
        &quiet,
        true,
        PeerConnType::Inbound,
    );
    assert!(hub2.make_room_for_tx_relay_inbound(&newcomer, 2));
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

#[test]
fn proxy_name_dialing_ipv6_literals_and_interner_lookup() {
    let hub_int = PeerHub::new();
    for i in 0..2000 {
        let target = DialTarget::Domain {
            host: format!("never-added-{i}.example"),
            port: 8333,
        };
        assert!(!hub_int.is_target_live(&target) && !hub_int.disconnect_target(&target));
    }
    assert!(rbitcoin_net::NetAddr::name("added-after.example", 8333).is_some());

    let (hub, mut rx) = proxied_hub();
    hub.set_connect_hosts(vec!["peer.invalid:8333".into()], 8333);
    hub.redial_remembered();
    hub.addnode_host("other.invalid", "onetry", 8333).unwrap();
    let names: Vec<_> = take_dials(&mut rx)
        .into_iter()
        .map(|d| match d.target {
            DialTarget::Domain { host, port } => format!("{host}:{port}"),
            DialTarget::Socket(a) => panic!("resolved locally to {a}"),
        })
        .collect();
    assert_eq!(names, ["peer.invalid:8333", "other.invalid:8333"]);

    let (hub_v6, _rx6) = proxied_hub();
    hub_v6.note_default_port(8333);
    for literal in ["::1", "2001:db8::1"] {
        match hub_v6.host_dial_target(literal).unwrap() {
            DialTarget::Socket(addr) => assert_eq!(addr.port(), 8333),
            DialTarget::Domain { host, .. } => panic!("{literal} became domain {host}"),
        }
    }
}

#[test]
fn proxy_name_live_keys_onion_announce_and_trust_peer() {
    let (hub1, _rx1) = proxied_hub();
    hub1.set_discover(true);
    hub1.set_p2p_onion(
        "24yjwaf2ni6wz44pmqpw3jyjhksoko7wxzelp6uyep2pdlgb5epbnoqd.onion".into(),
        8333,
    );
    let target1 = hub1.host_dial_target("peer.invalid:8333").unwrap();
    let session = hub1.register_connecting_net(
        target1.version_socket(),
        target1.net_addr(),
        target1.version_socket(),
        false,
        PeerConnType::Manual,
    );
    session.set_wants_addrv2();
    match session.take_self_announce_msg() {
        Some(NetworkMessage::AddrV2(v)) => {
            assert!(v
                .iter()
                .any(|m| matches!(m.addr, bitcoin::p2p::address::AddrV2::TorV3(_))));
        }
        other => panic!("expected the onion in an AddrV2, got {other:?}"),
    }

    let (hub2, mut rx2) = proxied_hub();
    hub2.set_connect_hosts(vec!["a.invalid:8333".into(), "b.invalid:8333".into()], 8333);
    hub2.redial_remembered();
    let first = take_dials(&mut rx2);
    assert_eq!(first.len(), 2);
    let a = first
        .iter()
        .find(|d| matches!(&d.target, DialTarget::Domain { host, .. } if host == "a.invalid"))
        .unwrap();
    let _session = hub2.register_connecting_net(
        a.target.version_socket(),
        a.target.net_addr(),
        a.target.version_socket(),
        false,
        PeerConnType::Manual,
    );
    drop(first);
    hub2.redial_remembered();
    let again: Vec<_> = take_dials(&mut rx2)
        .into_iter()
        .map(|d| match d.target {
            DialTarget::Domain { host, .. } => host,
            DialTarget::Socket(a) => panic!("resolved locally to {a}"),
        })
        .collect();
    assert_eq!(again, ["b.invalid"]);

    let (hub3, _rx3) = proxied_hub();
    hub3.set_trust_peer(None, Some("trusted.invalid".into()));
    let t_ok = hub3.host_dial_target("trusted.invalid:8333").unwrap();
    let trusted = hub3.register_connecting_net(
        t_ok.version_socket(),
        t_ok.net_addr(),
        t_ok.version_socket(),
        false,
        PeerConnType::Manual,
    );
    assert!(hub3.session_is_trusted_peer(&trusted));
    let t_other = hub3.host_dial_target("other.invalid:8333").unwrap();
    let stranger = hub3.register_connecting_net(
        t_other.version_socket(),
        t_other.net_addr(),
        t_other.version_socket(),
        false,
        PeerConnType::Manual,
    );
    assert!(!hub3.session_is_trusted_peer(&stranger));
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

    let genesis = rbitcoin_consensus::testutil::regtest_genesis();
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

    let block = rbitcoin_consensus::testutil::regtest_genesis();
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

#[test]
fn forwarded_loopback_i2p_budget_and_own_address_learning() {
    use rbitcoin_net::net_permissions::{parse_whitebind, NetPermTable};
    use rbitcoin_net::netaddr::ExternalEndpoint;
    use rbitcoin_net::peers::MAX_INCOMPLETE_INBOUND_PER_ADDR;
    use rbitcoin_net::NetAddr;

    // 1. Forwarded onion loopback skips budget and group cooldown.
    let ordinary: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let lo = IpAddr::from([127, 0, 0, 1]);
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
        assert_eq!(hub.try_reserve_incomplete(lo, ordinary).is_some(), forward);
        drop(held);
        for port in 40000..40030 {
            hub.register_connecting(
                SocketAddr::from(([127, 0, 0, 1], port)),
                ordinary,
                true,
                PeerConnType::Inbound,
            );
        }
        assert!(hub.try_evict_inbound());
        assert_eq!(
            hub.inbound_discouraged(SocketAddr::from(([127, 0, 0, 1], 40030)), ordinary),
            !forward
        );
    }

    // 2. Exemption stays off clearnet and v1 wallet bind.
    let wallet: SocketAddr = "127.0.0.1:8335".parse().unwrap();
    let clear = IpAddr::from([10, 0, 3, 1]);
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
    assert!(!capped(lo, ordinary) && capped(lo, wallet) && capped(clear, ordinary));

    // 3. Native I2P handshake budget tracks remote destination.
    let hub = PeerHub::new();
    let (local, remote, other) = (
        NetAddr::I2p {
            dest: [0x11; 32],
            port: 0,
        },
        NetAddr::I2p {
            dest: [0x22; 32],
            port: 0,
        },
        NetAddr::I2p {
            dest: [0x33; 32],
            port: 0,
        },
    );
    let mut held: Vec<_> = (0..MAX_INCOMPLETE_INBOUND_PER_ADDR)
        .map(|_| hub.try_reserve_incomplete_net(remote, local).unwrap())
        .collect();
    assert!(hub.try_reserve_incomplete_net(remote, local).is_none());
    assert!(hub.try_reserve_incomplete_net(other, local).is_some());
    held.pop();
    assert!(hub.try_reserve_incomplete_net(remote, local).is_some());

    // 4. Own IP learning keeps other ports without relaying our IP; recycled I2P skipped.
    let ipv4 = SocketAddr::from(([8, 8, 4, 4], 8333));
    let mapped = SocketAddr::new(Ipv4Addr::new(8, 8, 4, 4).to_ipv6_mapped().into(), 8333);
    let cjdns: SocketAddr = "[fc00::1]:8333".parse().unwrap();
    let foreign = NetAddr::Ip(SocketAddr::from(([9, 9, 9, 9], 8333)));
    let now = 1_700_000_000;
    let to_row = |addr: NetAddr| AddrV2Message {
        time: now as u32,
        services: ServiceFlags::NETWORK | ServiceFlags::P2P_V2,
        addr: addr.to_addrv2(),
        port: addr.port(),
    };
    for (external, own_socket) in [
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
    ] {
        let hub = PeerHub::new();
        hub.set_mock_now(now);
        hub.set_listen_port(8333);
        hub.set_external_endpoints(vec![external]);
        let mut addrman = rbitcoin_net::seeds::AddrMan::new();
        addrman.set_cjdns_reachable(true);
        let book = Arc::new(Mutex::new(addrman));
        hub.set_addrman(book.clone());
        let (own, other_port) = (
            NetAddr::from_socket(own_socket),
            NetAddr::from_socket(SocketAddr::new(own_socket.ip(), 28333)),
        );
        hub.learn_addrv2(
            NetAddr::Ip(SocketAddr::from(([1, 1, 1, 1], 8333))),
            &[to_row(own), to_row(other_port), to_row(foreign)],
            now,
        );
        assert_eq!(
            book.lock()
                .unwrap()
                .dial_order()
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            HashSet::from([other_port, foreign])
        );
        assert!(hub.is_own_address(other_port));
        assert_eq!(
            hub.addr_response_net("127.0.0.1:18444".parse().unwrap(), true)
                .into_iter()
                .map(|(_, a)| a)
                .collect::<Vec<_>>(),
            vec![foreign]
        );
    }
    let hub = PeerHub::new();
    let (own, own_p, other_i, other_p, src) = (
        NetAddr::I2p {
            dest: [17; 32],
            port: 0,
        },
        NetAddr::I2p {
            dest: [17; 32],
            port: 8333,
        },
        NetAddr::I2p {
            dest: [18; 32],
            port: 0,
        },
        NetAddr::I2p {
            dest: [18; 32],
            port: 8333,
        },
        NetAddr::I2p {
            dest: [19; 32],
            port: 0,
        },
    );
    hub.set_p2p_i2p(own);
    hub.set_p2p_i2p_down(true);
    hub.set_i2p_reachable(true);
    let book = Arc::new(Mutex::new(rbitcoin_net::seeds::AddrMan::new()));
    hub.set_addrman(book.clone());
    hub.learn_addrv2(
        src,
        &[to_row(own), to_row(own_p), to_row(other_i), to_row(other_p)],
        now,
    );
    assert_eq!(book.lock().unwrap().dial_order(), vec![other_i]);
    assert!(!book.lock().unwrap().dialable(other_p));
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
    let genesis = rbitcoin_consensus::testutil::regtest_genesis();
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

#[test]
fn forwarded_eviction_skips_loopback_pause_and_noban_bypasses_discouragement() {
    use rbitcoin_net::ban::parse_ban_target;
    use rbitcoin_net::net_permissions::{parse_whitebind, parse_whitelist, NetPermTable};
    use rbitcoin_net::peers::{DiscourageKey, PeerEndpoint};
    use rbitcoin_net::NetAddr;

    let endpoint = |addr: SocketAddr, bind: SocketAddr| PeerEndpoint {
        addr,
        net: NetAddr::from_socket(addr),
        addrbind: NetAddr::from_socket(bind),
    };
    let ordinary: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let ordinary_v6: SocketAddr = "[::]:8333".parse().unwrap();
    let wallet: SocketAddr = "127.0.0.1:8335".parse().unwrap();
    let lo_sock = SocketAddr::from(([127, 0, 0, 1], 40030));
    let mapped_lo = IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped());

    // 1. Forwarded loopback (v4 and IPv4-mapped v6) eviction skips slot pause so
    //    a v1 wallet bind without noban is not paused for 10 min.
    for (src_ip, bind) in [
        (IpAddr::V4(Ipv4Addr::LOCALHOST), ordinary),
        (mapped_lo, ordinary_v6),
    ] {
        let hub = PeerHub::new();
        let mut t = NetPermTable::default();
        t.whitebind
            .push(parse_whitebind("v1@127.0.0.1:8335").unwrap());
        hub.set_net_perms(t);
        hub.set_external_endpoints(vec![
            "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
                .parse()
                .unwrap(),
        ]);
        for port in 40000..40030 {
            hub.register_connecting(
                SocketAddr::new(src_ip, port),
                bind,
                true,
                PeerConnType::Inbound,
            );
        }
        assert!(hub.try_evict_inbound());
        assert!(
            hub.discouraged_groups.lock().unwrap().is_empty(),
            "evicting forwarded {src_ip} on {bind} must not pause loopback netgroup"
        );
        assert!(!hub.inbound_discouraged(lo_sock, wallet));
        assert!(!hub.inbound_endpoint_discouraged(&endpoint(lo_sock, wallet)));
    }

    // 2. noban via whitebind, whitelist, or hub-wide set_noban bypasses exact-IP
    //    discouragement and slot-pause; negative pin keeps whitelist noban off
    //    forwarded ordinary Tor ingress; manual ban still blocks noban.
    let clear: SocketAddr = "10.0.3.1:40030".parse().unwrap();
    let other: SocketAddr = "10.0.4.1:40030".parse().unwrap();
    let hub = PeerHub::new();
    let mut t = NetPermTable::default();
    t.whitebind
        .push(parse_whitebind("v1,noban@127.0.0.1:8335").unwrap());
    t.whitelist.push(parse_whitelist("noban@10.0.3.1").unwrap());
    t.whitelist
        .push(parse_whitelist("noban@127.0.0.1").unwrap());
    hub.set_net_perms(t);
    hub.set_external_endpoints(vec![
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap(),
    ]);
    hub.note_misbehavior_key(DiscourageKey::Ip(lo_sock.ip()));
    hub.note_misbehavior_key(DiscourageKey::Ip(clear.ip()));
    hub.note_misbehavior_key(DiscourageKey::Ip(other.ip()));
    hub.note_slot_evict(rbitcoin_net::netgroup::slot_pause_group(lo_sock));
    hub.note_slot_evict(rbitcoin_net::netgroup::slot_pause_group(clear));
    hub.note_slot_evict(rbitcoin_net::netgroup::slot_pause_group(other));

    assert!(!hub.inbound_discouraged(lo_sock, wallet));
    assert!(!hub.inbound_endpoint_discouraged(&endpoint(lo_sock, wallet)));
    assert!(!hub.inbound_discouraged(clear, ordinary));
    assert!(!hub.inbound_endpoint_discouraged(&endpoint(clear, ordinary)));
    // Negative pin: forwarded Tor peer on ordinary ignores whitelist noban@127.0.0.1.
    assert!(hub.inbound_discouraged(lo_sock, ordinary));
    assert!(hub.inbound_endpoint_discouraged(&endpoint(lo_sock, ordinary)));
    // Non-noban peer stays discouraged until hub-wide set_noban(true).
    assert!(hub.inbound_discouraged(other, ordinary));
    let i2p_ep = PeerEndpoint {
        addr: other,
        net: NetAddr::I2p {
            dest: [0x42; 32],
            port: 0,
        },
        addrbind: NetAddr::I2p {
            dest: [0x43; 32],
            port: 0,
        },
    };
    hub.note_misbehavior_key(DiscourageKey::from_net(i2p_ep.net).unwrap());
    assert!(hub.inbound_endpoint_discouraged(&i2p_ep));
    hub.set_noban(true);
    assert!(!hub.inbound_discouraged(other, ordinary));
    assert!(!hub.inbound_endpoint_discouraged(&endpoint(other, ordinary)));
    assert!(!hub.inbound_endpoint_discouraged(&i2p_ep));

    // Manual ban still blocks even noban peers.
    let target = parse_ban_target("10.0.3.1").unwrap();
    hub.ban_add_relative(target, 3_600, true).unwrap();
    assert!(hub.inbound_endpoint_banned(&endpoint(clear, ordinary)));
}
