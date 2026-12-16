use rbitcoin_net::send_queue::{PeerOutRx, Queued};
use rbitcoin_net::{AddrMan, Dialer, PeerConnType, TipEvent};
use rbitcoin_node::config::{parse_btc_to_sat, NodeConfig, NodeEnv};
use rbitcoin_node::run::*;
use rbitcoin_query::Query;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
fn tiny_regtest(dir: impl AsRef<std::path::Path>) -> NodeConfig {
    NodeConfig::default()
        .with_datadir(dir.as_ref())
        .with_network(rbitcoin_primitives::Network::Regtest)
        .with_tiny_heads()
}

/// The index read happens after the work floor, and never when the index is off.
#[test]
fn scripthash_read_waits_until_min_chain_work() {
    let mut reads = 0;
    assert!(!wallet_listeners_ready(false, true, || {
        reads += 1;
        true
    }));
    assert_eq!(reads, 0);
    assert!(!wallet_listeners_ready(true, true, || {
        reads += 1;
        false
    }));
    assert_eq!(reads, 1);
    assert!(wallet_listeners_ready(true, false, || {
        reads += 1;
        false
    }));
    assert_eq!(reads, 1);
}

/// `--sh-index` off still binds Electrum/Esplora. Address methods fail
/// closed inside the servers; the listeners themselves are not the gate.
#[test]
fn listeners_ready_without_sh_index() {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-shoff-listen-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let gates = enter_tip_mode(&q, None, false);
    assert!(gates.tip_follow_ready);
    assert!(
        gates.sh_tip_ready,
        "Electrum/Esplora bind when --sh-index is off"
    );
    assert!(!q.sh_index_enabled());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stale_follow_needs_room_at_max_outbound() {
    assert!(!stale_follow_needs_room(0, 16));
    assert!(!stale_follow_needs_room(15, 16));
    assert!(stale_follow_needs_room(16, 16));
    assert!(stale_follow_needs_room(31, 16));
    assert!(stale_follow_needs_room(1, 1));
    assert!(!stale_follow_needs_room(0, 1));
}

/// `--proxy` or `--onion` with `--trust-peer` must not turn on isolated
/// broadcast. This node's own txs go out on the standing session.
#[test]
fn review_trust_proxy_uses_standing_relay() {
    let mut cfg = NodeConfig::default();
    assert!(!proxy_or_onion_without_trust(&cfg));
    let socks: SocketAddr = "127.0.0.1:9050".parse().unwrap();
    cfg.listen.proxy = Some(socks);
    assert!(proxy_or_onion_without_trust(&cfg));
    cfg.listen.proxy = None;
    cfg.listen.onion = Some(socks);
    assert!(proxy_or_onion_without_trust(&cfg));
    cfg.trust_peer = Some(rbitcoin_net::NetAddr::Ip("192.0.2.1:8333".parse().unwrap()));
    assert!(!proxy_or_onion_without_trust(&cfg));
    cfg.listen.onion = None;
    cfg.listen.proxy = Some(socks);
    assert!(!proxy_or_onion_without_trust(&cfg));
}

#[test]
fn trust_peer_dials_only_that_peer() {
    use rbitcoin_node::cli::{operator_config_from_args, OperatorArgs};
    use rbitcoin_node::config::P2pListen;
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-trust-dial-{n}"));
    let addr = "192.0.2.1:8333";
    let cfg = match operator_config_from_args(
        [
            "rbitcoin-node",
            "--datadir",
            dir.to_str().unwrap(),
            "--network",
            "regtest",
            "--trust-peer",
            addr,
        ],
        &NodeEnv::default(),
    ) {
        Ok(OperatorArgs::Ready { config, .. }) => config,
        other => panic!("expected config, got {other:?}"),
    };
    assert!(cfg.trust_peer_set());
    assert!(matches!(cfg.listen.p2p, P2pListen::Off));
    assert_eq!(cfg.listen.max_inbound, 0);
    assert!(!cfg.listen.use_seeds);
    assert!(!should_resolve_default_seeds(&cfg));
    assert!(!seednodes_allowed(&cfg.listen));
    let mut book = AddrMan::new();
    book.add("198.51.100.9:8333".parse().unwrap());
    book.add(addr.parse().unwrap());
    let got = outbound_dial_targets(true, &cfg.listen.connect, &book, 8, &[]);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].to_string(), addr);
    let unresolved = outbound_dial_targets(true, &[], &book, 8, &[]);
    assert!(
        unresolved.is_empty(),
        "unresolved trust-peer must not dial the peers file"
    );
    let open = follow_dial_targets(&[], &book, 8, &[], &[]);
    assert!(
        !open.is_empty(),
        "the peers file is still a dial target when trust-peer is off"
    );
    let shared = std::sync::Arc::new(std::sync::Mutex::new(book));
    let pinned = rbitcoin_net::NetAddr::Ip(addr.parse().unwrap());
    let trust_book = rbitcoin_ibd::PeerBookSession::new(ibd_shared_peers(true, &shared), &[pinned]);
    let trust_cands = trust_book
        .book()
        .take_dial_candidates_net(8, &Default::default(), &[], &[]);
    assert_eq!(trust_cands, vec![pinned], "{trust_cands:?}");
    let open_book = rbitcoin_ibd::PeerBookSession::new(ibd_shared_peers(false, &shared), &[]);
    let open_cands = open_book
        .book()
        .take_dial_candidates_net(8, &Default::default(), &[], &[]);
    assert!(
        open_cands
            .iter()
            .any(|a| a.to_string() == "198.51.100.9:8333"),
        "flag off still dials the peers file: {open_cands:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn follow_dial_targets_connect_bypasses_diversity() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    let mut am = AddrMan::new();
    am.add(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 0, 1)), 8333));
    am.add(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(9, 9, 0, 1)), 8333));
    let connect = vec![rbitcoin_net::NetAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
        8333,
    ))];
    let occupied = vec![rbitcoin_net::NetAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(1, 2, 0, 9)),
        8333,
    ))];
    let want = vec![rbitcoin_net::NetAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
        8333,
    ))];
    assert_eq!(follow_dial_targets(&connect, &am, 8, &occupied, &[]), want);
    // Core reports `-connect` peers as `manual`; addrman picks are full relay.
    assert_eq!(follow_dial_type(&connect), PeerConnType::Manual);
    assert_eq!(follow_dial_type(&[]), PeerConnType::OutboundFullRelay);
}

#[test]
fn seednode_window_ignores_the_catchup_dial() {
    let clock = rbitcoin_consensus::clock::NodeClock::new();
    clock.set_mock(1_700_000_000);
    clock.note_connection_attempt();
    let catch_up = clock.connection_attempt_at();
    clock.set_mock((catch_up + 11) as i64);
    assert!(
        seednode_delay_elapsed(catch_up, clock.now_secs()),
        "a catch-up dial is already 11s old when follow starts"
    );
    arm_seednode_follow_wait(&clock, 1);
    assert!(
        seednode_window_start(clock.connection_attempt_at()).is_none(),
        "arming the follow wait drops the catch-up sample"
    );
    clock.note_connection_attempt();
    let follow = seednode_window_start(clock.connection_attempt_at()).expect("follow dial");
    assert_ne!(follow, catch_up);
    assert!(
        !seednode_delay_elapsed(follow, clock.now_secs()),
        "the follow dial is the new sample, so the old jump must not add seeds"
    );
    clock.set_mock((follow + 11) as i64);
    assert_eq!(
        seednode_window_start(clock.connection_attempt_at()),
        Some(follow),
        "setmocktime during the follow hold must not move that sample"
    );
    assert!(seednode_delay_elapsed(follow, clock.now_secs()));
}

#[test]
fn seednode_window_opens_at_arm_when_follow_queues_no_dial() {
    let clock = rbitcoin_consensus::clock::NodeClock::new();
    clock.set_mock(1_700_000_000);
    clock.note_connection_attempt();
    let catch_up = clock.connection_attempt_at();
    clock.set_mock((catch_up + 11) as i64);
    assert!(
        seednode_delay_elapsed(catch_up, clock.now_secs()),
        "the catch-up dial is already old when follow has nothing to dial"
    );
    arm_seednode_follow_wait(&clock, 0);
    let started = seednode_window_start(clock.connection_attempt_at())
        .expect("no follow dial opens the window at arm time");
    assert_ne!(started, catch_up);
    assert_eq!(started, clock.now_secs());
    assert!(
        !seednode_delay_elapsed(started, clock.now_secs()),
        "arm time itself is not already 10s old"
    );
    clock.set_mock((started + 11) as i64);
    assert_eq!(
        seednode_window_start(clock.connection_attempt_at()),
        Some(started),
        "setmocktime must not move the arm sample"
    );
    assert!(seednode_delay_elapsed(started, clock.now_secs()));
}

#[test]
fn seednode_window_stays_on_the_dial_when_mock_jumps() {
    let clock = rbitcoin_consensus::clock::NodeClock::new();
    clock.set_mock(1_700_000_000);
    assert!(
        seednode_window_start(clock.connection_attempt_at()).is_none(),
        "no dial yet"
    );
    clock.note_connection_attempt();
    let started = seednode_window_start(clock.connection_attempt_at()).expect("dial sample");
    clock.set_mock((started + 11) as i64);
    assert_eq!(
        seednode_window_start(clock.connection_attempt_at()),
        Some(started),
        "setmocktime must not move the dial sample"
    );
    assert!(
        seednode_delay_elapsed(started, clock.now_secs()),
        "setmocktime(now+11) after the dial opens the seednode window"
    );
    assert!(
        !seednode_delay_elapsed(clock.now_secs(), clock.now_secs()),
        "sampling the clock after the jump starts the wait at the mock"
    );
}

#[test]
fn seednode_delay_starts_at_the_first_dial() {
    assert!(
        !seednode_delay_elapsed(0, 1_700_000_011),
        "no dial yet, so a clock jump must not add the seednode"
    );
    let started = 1_700_000_000u64;
    assert!(
        !seednode_delay_elapsed(started, started),
        "the dial itself must not add the seednode"
    );
    assert!(
        !seednode_delay_elapsed(started, started + 9),
        "nine seconds is still inside the addrman window"
    );
    assert!(
        seednode_delay_elapsed(started, started + 11),
        "setmocktime(now+11) after the dial must open the window"
    );
}

#[test]
fn seednodes_are_off_under_connect() {
    let mut listen = NodeConfig::default().listen;
    assert!(!seednodes_allowed(&listen), "no seednodes");
    listen.seednodes = vec!["127.0.0.1:18444".into()];
    assert!(seednodes_allowed(&listen));
    listen.connect = vec![rbitcoin_net::NetAddr::Ip(
        "127.0.0.1:18445".parse().unwrap(),
    )];
    assert!(
        !seednodes_allowed(&listen),
        "Core skips seednodes under -connect"
    );
    listen.connect.clear();
    listen.connect_dns = vec!["localhost:18445".into()];
    assert!(!seednodes_allowed(&listen), "a --connect hostname pins too");
}

/// `--seed-node` looks up a hostname. A bare name takes the chain port. An
/// IP literal does not go through DNS. Under `--proxy` the name is kept for
/// the proxy, which is the same pin as `--connect`.
#[test]
fn seednode_hostname_resolves_with_the_default_port() {
    let network = rbitcoin_primitives::Network::Regtest;
    let addr = resolve_seednode("localhost", network, false).expect("localhost is a seednode");
    let sock = addr.socket_addr().expect("looked-up socket");
    assert!(sock.ip().is_loopback(), "{sock}");
    assert_eq!(sock.port(), network.default_p2p_port());

    let literal = resolve_seednode("127.0.0.1", network, false).expect("ip literal");
    assert_eq!(
        literal.socket_addr().expect("literal socket").port(),
        network.default_p2p_port()
    );

    let proxied = resolve_seednode("seed.invalid:18333", network, true).expect("proxy seednode");
    assert!(proxied.socket_addr().is_none(), "{proxied}");
    assert_eq!(proxied.to_string(), "seed.invalid:18333");
}

/// An empty book dials the looked-up `--seed-node` hostname.
#[tokio::test]
async fn hostname_seednode_is_dialed_from_an_empty_book() {
    let dir = rbitcoin_store::testutil::TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = tiny_regtest(dir.path());
    cfg.apply_kv("milestone", "0").unwrap();
    cfg.apply_kv("listen", "0").unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    cfg.apply_kv("seed_node", &format!("localhost:{port}"))
        .unwrap();
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(2);
    cfg.validate().unwrap();

    let accepted = tokio::spawn(async move { listener.accept().await.unwrap().1 });
    tokio::time::timeout(Duration::from_secs(45), run_p2p(cfg))
        .await
        .expect("seednode run must stop")
        .unwrap();
    let peer = tokio::time::timeout(Duration::from_secs(1), accepted)
        .await
        .expect("hostname seednode must dial")
        .unwrap();
    assert!(peer.ip().is_loopback(), "{peer}");
}

/// An empty address book dials the operator onion seednode through SOCKS.
/// The 10s wait before a populated book falls back is
/// [`seednode_delay_elapsed`], not a second live run.
#[tokio::test]
async fn onion_seednode_reaches_socks_from_operator_config() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = rbitcoin_store::testutil::TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = listener.local_addr().unwrap();
    let onion = "vqfiycyhxoh44hciaznjyeasgevc7n3ht6sbo5ifbdazxyflq6xoidid.onion";
    let mut cfg = tiny_regtest(dir.path());
    cfg.apply_kv("milestone", "0").unwrap();
    cfg.apply_kv("listen", "0").unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    cfg.apply_kv("only_net", "onion").unwrap();
    cfg.apply_kv("onion", &proxy.to_string()).unwrap();
    cfg.apply_kv("seed_node", &format!("{onion}:8333")).unwrap();
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(2);
    cfg.validate().unwrap();

    let capture = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut greeting = [0; 2];
        socket.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting[0], 5);
        let mut methods = vec![0; greeting[1] as usize];
        socket.read_exact(&mut methods).await.unwrap();
        assert!(
            methods.contains(&2),
            "addrfetch uses isolated SOCKS credentials"
        );
        socket.write_all(&[5, 2]).await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), 1);
        let username_len = socket.read_u8().await.unwrap();
        let mut username = vec![0; username_len as usize];
        socket.read_exact(&mut username).await.unwrap();
        let password_len = socket.read_u8().await.unwrap();
        let mut password = vec![0; password_len as usize];
        socket.read_exact(&mut password).await.unwrap();
        assert!(!username.is_empty() && !password.is_empty());
        socket.write_all(&[1, 0]).await.unwrap();
        let mut header = [0; 5];
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!(&header[..4], &[5, 1, 0, 3]);
        let mut host = vec![0; header[4] as usize];
        socket.read_exact(&mut host).await.unwrap();
        let port = socket.read_u16().await.unwrap();
        socket
            .write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        assert_eq!(port, 8333, "empty book dials the operator seednode");
        (String::from_utf8(host).unwrap(), port)
    });
    tokio::time::timeout(Duration::from_secs(45), run_p2p(cfg))
        .await
        .expect("seednode run must stop")
        .unwrap();
    let captured = tokio::time::timeout(Duration::from_secs(1), capture).await;
    assert_eq!(
        captured
            .expect("onion seednode must reach SOCKS CONNECT")
            .unwrap(),
        (onion.to_string(), 8333)
    );
}

/// A task that fails once the node is running stops it through the shutdown
/// tail, so the store flush still syncs a dirty scripthash index. Returning
/// early skipped it and the next start was refused (#2138). The first
/// mempool task is the one tip entry runs; the second is the first perf tick
/// in the tip-follow loop. A failed run binds no SV2 listener.
#[tokio::test]
async fn a_failed_task_mid_run_still_runs_the_shutdown_tail() {
    for (skip, in_loop) in [(0, false), (1, true)] {
        let dir = rbitcoin_store::testutil::TempDir::new().unwrap();
        let mut cfg = tiny_regtest(dir.path());
        cfg.apply_kv("milestone", "0").unwrap();
        cfg.apply_kv("listen", "0").unwrap();
        cfg.apply_kv("max_inbound", "0").unwrap();
        cfg.listen.use_seeds = false;
        cfg.max_run_secs = Some(30);
        cfg.tip_perf_every = Duration::from_millis(50);
        cfg.apply_kv("sv2_tp_listen", "127.0.0.1:0").unwrap();
        cfg.apply_kv(
            "sv2_tp_authority_sec",
            "zmBEmPhqo3A92FkiLVvyCz6htc3e53ph3ZbD4ASqGaLjwnFLi",
        )
        .unwrap();
        cfg.validate().unwrap();
        arm_fail_mempool_task(skip);
        rbitcoin_log::capture_logs(true);
        let ran = tokio::time::timeout(Duration::from_secs(45), run_p2p(cfg))
            .await
            .expect("the failed task stops the run");
        let lines = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let err = ran.expect_err("the failed task is the exit error");
        assert!(err.to_string().contains("armed"), "skip={skip}: {err}");
        let logged = |text: &str| lines.iter().any(|(_, l)| l.contains(text));
        assert_eq!(
            logged("catch-up complete"),
            in_loop,
            "skip={skip}: {lines:?}"
        );
        assert!(
            logged("node: store flushed") || logged("node: flush warning"),
            "skip={skip}: no store flush in {lines:?}"
        );
        assert!(
            logged("node: shutdown steps"),
            "skip={skip}: no tail in {lines:?}"
        );
        assert_eq!(
            logged("sv2 TP on"),
            in_loop,
            "skip={skip}: SV2 binds only on a run that reached the loop: {lines:?}"
        );
    }
}

#[test]
fn follow_dial_targets_keeps_i2p_connect() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    let mut am = AddrMan::new();
    am.add(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 0, 1)), 8333));
    let i2p = rbitcoin_net::NetAddr::I2p {
        dest: [7u8; 32],
        port: 8333,
    };
    let connect = vec![i2p];
    let got = follow_dial_targets(&connect, &am, 8, &[], &[]);
    assert_eq!(got, vec![i2p]);
}

#[test]
fn follow_dial_targets_skips_occupied_group() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    let mut am = AddrMan::new();
    let same = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 0, 1)), 8333);
    let other = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 3, 0, 1)), 8333);
    am.add(same);
    am.add(other);
    let occupied = vec![rbitcoin_net::NetAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(1, 2, 0, 9)),
        8333,
    ))];
    let got = follow_dial_targets(&[], &am, 1, &occupied, &[]);
    assert_eq!(got, vec![rbitcoin_net::NetAddr::Ip(other)]);
}

#[test]
fn follow_dial_targets_picks_addrman_onion() {
    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    let mut am = AddrMan::new();
    am.set_onion_reachable(true);
    am.set_only_net(vec![rbitcoin_net::OnlyNet::Onion]);
    am.add_addr(onion);
    assert_eq!(follow_dial_targets(&[], &am, 1, &[], &[]), vec![onion]);
    assert!(
        follow_dial_targets(&[], &am, 1, &[onion], &[onion]).is_empty(),
        "live onion net must not be re-dialed via 0.0.0.0 hint"
    );
}

#[test]
fn tip_follow_checks_stale_on_perf_and_rpc_stop() {
    assert!(
        tip_follow_checks_stale(TipFollowWakeKind::Perf),
        "5s tip:perf tick must still consider a stale extra outbound"
    );
    assert!(
        tip_follow_checks_stale(TipFollowWakeKind::RpcStop),
        "RPC-stop tick must still consider a stale extra outbound"
    );
    assert!(tip_follow_checks_stale(TipFollowWakeKind::Poll));
    assert!(tip_follow_checks_stale(TipFollowWakeKind::TipSame));
    assert!(!tip_follow_checks_stale(TipFollowWakeKind::TipChanged));
    assert!(!tip_follow_checks_stale(TipFollowWakeKind::Refill));
    assert!(!tip_follow_checks_stale(TipFollowWakeKind::Stop));
}

/// Neighborhood of tip-follow classification and Electrum reorg height.
#[test]
fn tip_follow_wake_and_electrum_reorg_height() {
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let ev = TipEvent {
        height: 5,
        hash: genesis.block_hash(),
        header: genesis.header,
        reorg_branch_len: 0,
    };
    let notify = electrum_tip_notify(ev.clone()).expect("header encodes");
    assert_eq!(notify.height, 5);
    assert!(notify.reorg_from_height.is_none());
    let reorg = TipEvent {
        reorg_branch_len: 1,
        ..ev.clone()
    };
    assert_eq!(
        electrum_tip_notify(reorg).unwrap().reorg_from_height,
        Some(4)
    );
    assert_eq!(
        tip_follow_wake_kind(&TipFollowWake::Tip(ev.clone()), 5),
        TipFollowWakeKind::TipSame
    );
    assert_eq!(
        tip_follow_wake_kind(&TipFollowWake::Tip(ev), 4),
        TipFollowWakeKind::TipChanged
    );
}

#[test]
fn parse_blockmintxfee_btc_to_sat() {
    assert_eq!(parse_btc_to_sat("0.00000001"), Ok(1));
    assert_eq!(parse_btc_to_sat("0"), Ok(0));
    assert_eq!(parse_btc_to_sat("0.025"), Ok(2_500_000));
    assert_eq!(parse_btc_to_sat("0.00000005"), Ok(5));
    assert_eq!(parse_btc_to_sat("-0.0001"), Err("must be non-negative"));
    assert_eq!(parse_btc_to_sat("nope"), Err("invalid"));
    assert_eq!(
        parse_btc_to_sat("0.123456789"),
        Ok(12_345_678),
        "a ninth frac digit is truncated, not parsed as 123456789"
    );
    assert_eq!(parse_btc_to_sat("0.12345678"), Ok(12_345_678));
}

/// Persistent stale interval must complete even when a faster perf tick
/// is in the same biased `select!` (the old one-shot sleep never did).
#[tokio::test]
async fn stale_interval_fires_alongside_faster_perf_tick() {
    let mut perf = tokio::time::interval(Duration::from_millis(15));
    perf.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    perf.tick().await;
    let mut stale = tokio::time::interval(Duration::from_millis(50));
    stale.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    stale.tick().await;
    let mut refill = tokio::time::interval(Duration::from_secs(30));
    refill.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    refill.tick().await;
    let learned = tokio::sync::Notify::new();
    let (_tx, mut tip_rx) = broadcast::channel::<TipEvent>(8);
    let start = Instant::now();
    let mut saw_poll = false;
    while start.elapsed() < Duration::from_millis(200) {
        let w = tokio::time::timeout(
            Duration::from_millis(250),
            tip_follow_next_wake(
                std::future::pending(),
                None,
                &mut perf,
                &mut tip_rx,
                &mut stale,
                &mut refill,
                &learned,
                None,
            ),
        )
        .await
        .expect("supervisor wake");
        if matches!(w, TipFollowWake::Poll) {
            saw_poll = true;
            break;
        }
    }
    assert!(
        saw_poll,
        "stale interval must produce Poll while perf ticks every 15ms"
    );
}

#[test]
fn catch_up_ok_genesis_zero_accepts_is_incomplete() {
    assert_eq!(catch_up_after_ok(0, false, 0, false), CatchUp::Incomplete);
    assert_eq!(catch_up_after_ok(3, false, 3, true), CatchUp::Incomplete);
}

/// IBD that caught up at genesis (a peer whose chain is genesis alone) is
/// complete with or without `--connect`; cancelled, it is not.
#[test]
fn catch_up_ok_caught_up_at_genesis_is_complete() {
    let done = catch_up_after_ok(0, true, 0, false);
    assert_eq!(
        done,
        CatchUp::Complete {
            dial_failed_all: false
        }
    );
    assert_eq!(catch_up_with_connect(done, false, false, 0), done);
    assert_eq!(catch_up_with_connect(done, true, false, 0), done);
    assert_eq!(catch_up_after_ok(0, true, 0, true), CatchUp::Incomplete);
}

#[test]
fn catch_up_ok_with_blocks_is_complete() {
    assert_eq!(
        catch_up_after_ok(3, false, 3, false),
        CatchUp::Complete {
            dial_failed_all: false
        }
    );
    assert_eq!(
        catch_up_after_ok(0, false, 1, false),
        CatchUp::Complete {
            dial_failed_all: false
        }
    );
    assert!(CatchUp::complete().is_complete());
    assert!(!CatchUp::complete().dial_failed_all());
    assert!(!CatchUp::Incomplete.is_complete());
}

#[test]
fn empty_targets_stay_open_until_a_dialable_address_exists() {
    assert!(catch_up_without_targets(false).is_complete());
    assert!(
        !catch_up_without_targets(true).is_complete(),
        "a swept or seed-pending book is not caught up"
    );
}

#[test]
fn catch_up_err_with_tip_indexes_dials_failed() {
    let shutdown = Shutdown::new();
    let err = rbitcoin_net::NetError::Disconnected;
    assert_eq!(
        catch_up_after_err(&err, 10, true, &shutdown),
        CatchUp::Complete {
            dial_failed_all: true
        }
    );
    assert!(CatchUp::complete_dial_failed().dial_failed_all());
    assert_eq!(
        catch_up_after_err(&err, 10, false, &shutdown),
        CatchUp::Incomplete
    );
    assert_eq!(
        catch_up_after_err(&err, 0, true, &shutdown),
        CatchUp::Incomplete
    );
    assert!(!shutdown.requested());
    shutdown.request();
    assert_eq!(
        catch_up_after_err(&err, 10, true, &shutdown),
        CatchUp::Incomplete
    );
    shutdown.result().unwrap();
}

#[test]
fn received_drain_failure_cannot_use_indexed_or_pinned_follow() {
    let err = rbitcoin_net::NetError::IbdUndrained;
    for tip in [0, 10] {
        let shutdown = Shutdown::new();
        let catch_up = catch_up_after_err(&err, tip, true, &shutdown);
        assert_eq!(catch_up, CatchUp::Incomplete);
        assert_eq!(
            catch_up_with_connect(catch_up, true, shutdown.requested(), tip),
            CatchUp::Incomplete
        );
        assert!(shutdown.requested());
        assert!(shutdown.result().is_err());
    }

    // A cooperative stop racing teardown keeps its normal exit status.
    let shutdown = Shutdown::new();
    shutdown.request();
    assert_eq!(
        catch_up_after_err(&err, 10, true, &shutdown),
        CatchUp::Incomplete
    );
    shutdown.result().unwrap();
}

#[test]
fn incomplete_catch_up_exits_non_zero_unless_the_run_is_capped() {
    let shutdown = Shutdown::new();
    end_incomplete_catch_up(Some(406), None, &shutdown);
    assert!(
        shutdown.result().is_err(),
        "an unfinished catch-up exited 0, so Restart=on-failure leaves the node down"
    );

    let capped = Shutdown::new();
    end_incomplete_catch_up(Some(406), Some(60), &capped);
    capped.result().unwrap();
}

#[test]
fn connect_genesis_incomplete_enters_tip_follow() {
    assert_eq!(
        catch_up_with_connect(CatchUp::Incomplete, true, false, 0),
        CatchUp::complete_dial_failed()
    );
    assert_eq!(
        catch_up_with_connect(CatchUp::Incomplete, false, false, 0),
        CatchUp::Incomplete
    );
    assert_eq!(
        catch_up_with_connect(CatchUp::Incomplete, true, true, 0),
        CatchUp::Incomplete
    );
    assert!(catch_up_with_connect(CatchUp::complete(), true, false, 0).is_complete());
}

#[test]
fn connect_nongenesis_incomplete_stays_in_ibd() {
    assert_eq!(
        catch_up_with_connect(CatchUp::Incomplete, true, false, 50),
        CatchUp::Incomplete
    );
}

/// Catch-up can leave a full-relay peer connected. When indexing finishes
/// on a tip that is already fresh, that peer must get one fee filter as
/// relay turns on, and fee-history preload is taken once. A second pass,
/// `-blocksonly`, and a stale tip send nothing.
#[tokio::test]
async fn indexing_finished_sends_feefilter_once_when_the_tip_is_fresh() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message::NetworkMessage;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_net::{Dialer, MempoolHub, P2PNode, PeerConnType, PeerOut};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    struct Edge {
        node: P2PNode,
        mempool: Arc<MempoolHub>,
        config: NodeConfig,
        rx: PeerOutRx,
        floor: i64,
    }

    async fn world(blocksonly: bool, fresh: bool) -> Edge {
        let dir = scratch_dir(if fresh && !blocksonly {
            "index-fee"
        } else if blocksonly {
            "index-fee-bo"
        } else {
            "index-fee-stale"
        });
        let mut config = tiny_regtest(&dir);
        config.mempool.blocksonly = blocksonly;
        let node = P2PNode::start_outbound_only(
            Query::open_or_create_tiny(dir.join("store")).unwrap(),
            ChainParams::regtest(),
            Milestone::NONE,
            "/rbitcoin:test/".into(),
            0,
            Dialer::Direct,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        if fresh {
            node.hub.finished_ibd.store(true, Ordering::Release);
        }
        let mempool = MempoolHub::open(dir.join("mempool"), Arc::clone(&node.query)).unwrap();
        assert!(
            node.hub.attach_mempool(Arc::clone(&mempool)).is_ok(),
            "mempool attaches once"
        );
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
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
        let peer = node
            .peers
            .register(addr, addr, &ver, false, PeerConnType::OutboundFullRelay);
        let (_, rx) = peer.open_out();
        let floor = node.hub.feefilter_sat_kvb() as i64;
        Edge {
            node,
            mempool,
            config,
            rx,
            floor,
        }
    }

    async fn run_edge(edge: &Edge) {
        sync_tx_relay(&edge.node, &edge.config, &edge.mempool)
            .await
            .unwrap();
    }

    let mut fresh = world(false, true).await;
    assert!(
        !fresh.node.hub.in_ibd() && !fresh.mempool.relay_enabled(),
        "the tip is fresh and relay has not flipped"
    );
    run_edge(&fresh).await;
    match fresh.rx.try_recv().map(Queued::into_out) {
        Ok(PeerOut::Msg(NetworkMessage::FeeFilter(fee))) => {
            assert_eq!(fee, fresh.floor, "the filter is the post-IBD floor");
        }
        other => panic!("indexing finished must queue one feefilter, got {other:?}"),
    }
    assert!(fresh.rx.try_recv().is_err(), "one filter, not a burst");
    assert!(fresh.mempool.relay_enabled());
    assert!(
        !fresh.mempool.take_fee_backfill_due(),
        "preload is taken on that same edge"
    );
    run_edge(&fresh).await;
    assert!(
        fresh.rx.try_recv().is_err(),
        "a second pass does not send another filter"
    );
    assert!(!fresh.mempool.take_fee_backfill_due());
    fresh.node.shutdown().await;

    let mut blocks = world(true, true).await;
    run_edge(&blocks).await;
    assert!(blocks.rx.try_recv().is_err(), "-blocksonly sends no filter");
    assert!(!blocks.mempool.relay_enabled());
    blocks.node.shutdown().await;

    let mut stale = world(false, false).await;
    assert!(stale.node.hub.in_ibd(), "regtest genesis is still IBD");
    run_edge(&stale).await;
    assert!(stale.rx.try_recv().is_err(), "a stale tip sends no filter");
    assert!(!stale.mempool.relay_enabled());
    stale.node.shutdown().await;
}

/// A tip-mode accept owes fee-history preload. The default node has no RPC
/// server, and the tip-follow wake is what takes that bit.
#[tokio::test]
async fn tip_follow_wake_preloads_fees_without_rpc() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_net::{Dialer, MempoolHub, P2PNode};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let dir = scratch_dir("tip-follow-fee");
    let config = tiny_regtest(&dir);
    let node = P2PNode::start_outbound_only(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        ChainParams::regtest(),
        Milestone::NONE,
        "/rbitcoin:test/".into(),
        0,
        Dialer::Direct,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    node.hub.finished_ibd.store(true, Ordering::Release);
    let mempool = MempoolHub::open(dir.join("mempool"), Arc::clone(&node.query)).unwrap();
    assert!(node.hub.attach_mempool(Arc::clone(&mempool)).is_ok());
    mempool.set_relay_enabled(true);
    assert!(mempool.relay_enabled());
    assert!(!node.hub.in_ibd());
    let stop = finish_tip_follow_wake(
        &node,
        &config,
        &mempool,
        None,
        &TipFollowWake::Perf,
        &Shutdown::new(),
    )
    .await
    .unwrap();
    assert!(!stop, "a perf wake keeps the loop running");
    assert!(
        !mempool.take_fee_backfill_due(),
        "a tip-follow wake with no RPC server still consumes fee preload"
    );
    node.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn relay_requires_min_chain_work_even_when_following() {
    assert!(!relay_while_following(false, false, false));
    assert!(relay_while_following(true, false, false));
    assert!(!relay_while_following(true, true, false));
    assert!(!relay_while_following(true, false, true));
    let mut cfg = NodeConfig::default();
    assert!(cfg.meets_minimum_chain_work([0; 32]));
    cfg.minimum_chain_work = Some([0xff; 32]);
    assert!(
        !cfg.meets_minimum_chain_work([0; 32]),
        "a non-genesis tip under --min-chain-work follows, but relay stays gated"
    );
}

#[test]
fn discover_from_peers_needs_a_reachable_bind() {
    let on = |bind: &str| discover_from_peers_on(true, bind.parse().unwrap());
    assert!(!on("127.0.0.1:8333"), "the default bind is loopback");
    assert!(!on("127.0.0.1:0"), "the onion listener alone is loopback");
    assert!(!on("[::1]:8333"));
    assert!(!on("[::ffff:127.0.0.1]:8333"));
    assert!(on("0.0.0.0:8333"));
    assert!(on("[::]:8333"));
    assert!(on("192.168.1.5:8333"), "behind NAT, forwarded");
    let any: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    assert!(!discover_from_peers_on(false, any));
}

#[test]
fn cjdns_listen_is_advertised_without_external_ip() {
    use rbitcoin_net::netaddr::ExternalEndpoint;
    use std::net::{IpAddr, Ipv6Addr};
    let fc = Ipv6Addr::new(0xfc00, 1, 2, 3, 4, 5, 6, 7);
    let bind = SocketAddr::from((fc, 8333));
    let got = external_endpoints_with_cjdns_bind(&[], bind, true);
    assert_eq!(got, vec![ExternalEndpoint::BareIp(IpAddr::V6(fc))]);
    assert!(
        external_endpoints_with_cjdns_bind(&[], bind, false).is_empty(),
        "fc00 stays unroutable until --cjdns-reachable"
    );
    let v4 = SocketAddr::from(([1, 2, 3, 4], 8333));
    assert!(external_endpoints_with_cjdns_bind(&[], v4, true).is_empty());
    let ula = SocketAddr::from((Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1), 8333));
    assert!(
        external_endpoints_with_cjdns_bind(&[], ula, true).is_empty(),
        "fd00::/8 is not CJDNS"
    );
    let configured = [format!("[{fc}]:28333").parse().unwrap()];
    assert_eq!(
        external_endpoints_with_cjdns_bind(&configured, bind, true),
        configured
    );
}

#[test]
fn follow_connect_timeout_i2p_is_longer_than_clearnet() {
    let i2p = rbitcoin_net::NetAddr::I2p {
        dest: [0u8; 32],
        port: 1,
    };
    let ip: rbitcoin_net::NetAddr = "127.0.0.1:1".parse().unwrap();
    assert_eq!(
        follow_connect_timeout(&Dialer::Direct, ip),
        Duration::from_secs(FOLLOW_CONNECT_SECS)
    );
    assert_eq!(
        follow_connect_timeout(&Dialer::Direct, i2p),
        Duration::from_secs(420)
    );
}

#[test]
fn startup_catch_up_waits_for_peers_only_when_a_give_up_would_exit() {
    assert_eq!(
        main_catch_up_peerless(false, None),
        rbitcoin_ibd::Peerless::Redial {
            cap: rbitcoin_ibd::PEERLESS_REDIAL_CAP
        },
        "a give-up with catch-up indexes would end the process"
    );
    assert_eq!(
        main_catch_up_peerless(true, None),
        rbitcoin_ibd::Peerless::GiveUp,
        "a give-up with tip indexes enters tip follow"
    );
    assert_eq!(
        main_catch_up_peerless(false, Some(0)),
        rbitcoin_ibd::Peerless::GiveUp,
        "a capped run returns to its caller"
    );
}

#[test]
fn follow_targets_refresh_after_catch_up_learns_peers() {
    let shared = Arc::new(std::sync::Mutex::new(AddrMan::new()));
    let mut addrman = AddrMan::new();
    assert!(
        refresh_follow_targets(false, &[], &shared, &mut addrman, 2, &[]).is_empty(),
        "empty book has no follow targets"
    );
    shared
        .lock()
        .unwrap()
        .add_addr(rbitcoin_net::NetAddr::Ip("127.0.0.1:1".parse().unwrap()));
    assert_eq!(
        refresh_follow_targets(false, &[], &shared, &mut addrman, 2, &[]).len(),
        1,
        "tip follow must see a peer learned during catch-up"
    );
    assert!(
        refresh_follow_targets(true, &[], &shared, &mut addrman, 2, &[]).is_empty(),
        "trust-peer does not follow a peer the book learned"
    );
}

#[tokio::test]
async fn empty_book_waits_for_a_discovered_target() {
    let shared = Arc::new(std::sync::Mutex::new(AddrMan::new()));
    let shutdown = Shutdown::new();
    let peers = Arc::new(rbitcoin_net::PeerHub::new());
    let parked = peers.dial_parked().notified();
    tokio::pin!(parked);
    let shared_task = Arc::clone(&shared);
    let shutdown_task = Arc::clone(&shutdown);
    let peers_task = Arc::clone(&peers);
    let task = tokio::spawn(async move {
        let mut book = AddrMan::new();
        wait_for_dialable_targets(
            &peers_task,
            &shared_task,
            &mut book,
            &[],
            2,
            &[],
            &shutdown_task,
            false,
            rbitcoin_primitives::Network::Regtest,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), parked)
        .await
        .expect("empty book parks before a discovered address");
    assert!(
        !task.is_finished(),
        "an empty book with discovery in flight must stay in catch-up"
    );
    let started = Instant::now();
    shared
        .lock()
        .unwrap()
        .add_addr(rbitcoin_net::NetAddr::Ip("127.0.0.1:1".parse().unwrap()));
    let found = tokio::time::timeout(Duration::from_millis(50), task)
        .await
        .expect("learned target wakes catch-up within 50ms")
        .expect("wait task");
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "join took {:?}",
        started.elapsed()
    );
    assert_eq!(found.expect("dial targets").len(), 1);

    let shutdown = Shutdown::new();
    shutdown.request();
    let peers = Arc::new(rbitcoin_net::PeerHub::new());
    let shared = Arc::new(std::sync::Mutex::new(AddrMan::new()));
    let mut book = AddrMan::new();
    assert!(
        wait_for_dialable_targets(
            &peers,
            &shared,
            &mut book,
            &[],
            2,
            &[],
            &shutdown,
            false,
            rbitcoin_primitives::Network::Regtest,
        )
        .await
        .is_none(),
        "shutdown ends the empty-book wait"
    );
}

#[test]
fn custom_signet_does_not_use_default_signet_seeds() {
    let mut cfg = NodeConfig::default().with_network(rbitcoin_primitives::Network::Signet);
    assert!(should_resolve_default_seeds(&cfg));
    cfg.signet_challenge = Some(bitcoin::ScriptBuf::from_bytes(vec![0x51]));
    assert!(!should_resolve_default_seeds(&cfg));
}

#[test]
fn dns_seeds_not_resolved_locally_when_proxy() {
    let mut cfg = NodeConfig::default();
    assert!(should_resolve_default_seeds(&cfg));
    cfg.listen.proxy = Some("127.0.0.1:9050".parse().unwrap());
    assert!(
        !should_resolve_default_seeds(&cfg),
        "proxy path must not ToSocketAddrs DNS/fixed seeds"
    );
}

/// `--only-net onion` has no IPv4 or IPv6 to reach. A DNS seed lookup, local
/// or through `--proxy`, would tell a clearnet resolver or seed that this
/// host runs a node. Only the fixed onion seeds apply.
#[test]
fn only_net_without_clearnet_asks_no_dns_seed() {
    use rbitcoin_net::OnlyNet;
    let mut cfg = NodeConfig::default();
    cfg.listen.onion = Some("127.0.0.1:9050".parse().unwrap());
    cfg.listen.only_net = vec![OnlyNet::Onion];
    assert!(should_resolve_default_seeds(&cfg), "fixed onion seeds stay");
    assert!(!should_resolve_dns_seeds(&cfg));
    cfg.listen.only_net = vec![OnlyNet::Onion, OnlyNet::Ipv4];
    assert!(should_resolve_dns_seeds(&cfg));
    cfg.listen.only_net.clear();
    assert!(should_resolve_dns_seeds(&cfg));

    let mut proxied = NodeConfig::default();
    proxied.listen.proxy = Some("127.0.0.1:9050".parse().unwrap());
    assert!(should_queue_proxy_seeds(&proxied));
    proxied.listen.only_net = vec![OnlyNet::Onion];
    assert!(!should_queue_proxy_seeds(&proxied));
}

#[test]
fn proxy_seeds_follow_the_local_seed_rules() {
    use rbitcoin_primitives::Network;
    let proxied = |network| {
        let mut cfg = NodeConfig::default().with_network(network);
        cfg.listen.proxy = Some("127.0.0.1:9050".parse().unwrap());
        cfg
    };
    assert!(should_queue_proxy_seeds(&proxied(Network::Signet)));
    assert!(!should_queue_proxy_seeds(&NodeConfig::default()));
    assert!(
        !should_queue_proxy_seeds(&proxied(Network::Regtest)),
        "regtest has no seed to ask"
    );

    let mut connect = proxied(Network::Signet);
    connect.listen.connect = vec![rbitcoin_net::NetAddr::from_socket(
        "127.0.0.1:38333".parse().unwrap(),
    )];
    assert!(
        !should_queue_proxy_seeds(&connect),
        "--connect pins the peers"
    );

    let mut named = proxied(Network::Signet);
    named.listen.connect_dns = vec!["node.example:38333".into()];
    assert!(!should_queue_proxy_seeds(&named));

    let mut custom = proxied(Network::Signet);
    custom.signet_challenge = Some(bitcoin::ScriptBuf::from_bytes(vec![0x51]));
    assert!(
        !should_queue_proxy_seeds(&custom),
        "default signet seeds serve another chain"
    );

    let mut no_seeds = proxied(Network::Signet);
    no_seeds.listen.use_seeds = false;
    assert!(!should_queue_proxy_seeds(&no_seeds));

    let mut trusted = proxied(Network::Signet);
    trusted.trust_peer = Some(rbitcoin_net::NetAddr::from_socket(
        "127.0.0.1:38333".parse().unwrap(),
    ));
    assert!(
        !should_queue_proxy_seeds(&trusted),
        "--trust-peer pins one peer"
    );
}

#[test]
fn seeds_allowed_needs_every_gate() {
    let mut cfg = NodeConfig::default();
    assert!(seeds_allowed(&cfg));
    cfg.listen.use_seeds = false;
    assert!(!seeds_allowed(&cfg));
}

#[test]
fn dns_seeds_need_default_seeds_and_clearnet() {
    let mut cfg = NodeConfig::default();
    assert!(should_resolve_dns_seeds(&cfg));
    cfg.listen.use_seeds = false;
    assert!(!should_resolve_dns_seeds(&cfg));
}

#[test]
fn default_seeds_need_seeds_allowed_and_no_proxy() {
    let mut cfg = NodeConfig::default();
    assert!(should_resolve_default_seeds(&cfg));
    cfg.listen.use_seeds = false;
    assert!(!should_resolve_default_seeds(&cfg));
}

#[test]
fn fixed_seeds_behind_proxy_need_seeds_proxy_and_no_clearnet() {
    use rbitcoin_net::OnlyNet;
    let socks: SocketAddr = "127.0.0.1:9050".parse().unwrap();
    let mut cfg = NodeConfig::default();
    cfg.listen.proxy = Some(socks);
    cfg.listen.only_net = vec![OnlyNet::Onion];
    assert!(should_add_fixed_seeds_behind_proxy(&cfg));
    cfg.listen.use_seeds = false;
    assert!(!should_add_fixed_seeds_behind_proxy(&cfg));
}

#[test]
fn proxy_seed_queue_needs_seeds_proxy_clearnet_and_dests() {
    let mut cfg = NodeConfig::default().with_network(rbitcoin_primitives::Network::Signet);
    cfg.listen.proxy = Some("127.0.0.1:9050".parse().unwrap());
    assert!(should_queue_proxy_seeds(&cfg));
    cfg.listen.use_seeds = false;
    assert!(!should_queue_proxy_seeds(&cfg));
}

#[tokio::test]
async fn regtest_proxy_start_does_not_wait_for_seeds() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-regtest-proxy-seeds-{nanos}"));
    let proxy_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut cfg = tiny_regtest(&dir).with_p2p_listen("127.0.0.1:0".parse().unwrap());
    cfg.listen.proxy = Some(proxy_l.local_addr().unwrap());
    cfg.max_run_secs = Some(0);
    let result = tokio::time::timeout(Duration::from_secs(5), run_p2p(cfg)).await;
    let _ = std::fs::remove_dir_all(&dir);
    result
        .expect("regtest has no seed answer to wait for")
        .unwrap();
}

/// A P2P port another process holds is Core's bind InitError, not a log line
/// (bitcoin/bitcoin#36305, `feature_port.py`). The primary and an extra
/// listen fail the same way.
#[tokio::test]
async fn held_p2p_port_is_the_core_bind_init_error() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = held.local_addr().unwrap();
    let want = format!(
        "Error: Unable to bind to {taken} on this computer. rbitcoin is probably already running."
    );

    let dir = std::env::temp_dir().join(format!("rbitcoin-held-p2p-{nanos}"));
    let cfg = tiny_regtest(&dir).with_p2p_listen(taken);
    let err = run_p2p(cfg).await.expect_err("held port");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(matches!(err, rbitcoin_node::NodeError::Init(_)), "{err:?}");
    assert_eq!(err.to_string(), want);

    let dir = std::env::temp_dir().join(format!("rbitcoin-held-p2p-extra-{nanos}"));
    let mut cfg = tiny_regtest(&dir).with_p2p_listen("127.0.0.1:0".parse().unwrap());
    cfg.listen.p2p_extra.push(taken);
    let err = run_p2p(cfg).await.expect_err("held extra port");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(matches!(err, rbitcoin_node::NodeError::Init(_)), "{err:?}");
    assert_eq!(err.to_string(), want);
}

/// Any other bind failure is Core's second bind InitError, with the OS text as
/// `NetworkErrorString` gives it: `<strerror> (<errno>)`, not Rust's
/// `(os error N)`. 192.0.2.1 (TEST-NET-1) is never a local address, so `bind`
/// fails without root.
#[tokio::test]
async fn unassignable_p2p_address_is_the_core_bind_error_text() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let addr: std::net::SocketAddr = "192.0.2.1:0".parse().unwrap();
    let dir = std::env::temp_dir().join(format!("rbitcoin-unassignable-p2p-{nanos}"));
    let cfg = tiny_regtest(&dir).with_p2p_listen(addr);
    let err = run_p2p(cfg).await.expect_err("unassignable address");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(matches!(err, rbitcoin_node::NodeError::Init(_)), "{err:?}");
    let msg = err.to_string();
    let head = format!("Error: Unable to bind to {addr} on this computer (bind returned error ");
    assert!(!msg.contains("os error"), "{msg}");
    let os = msg
        .strip_prefix(&head)
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or_else(|| panic!("{msg}"));
    let (text, code) = os.rsplit_once(" (").unwrap_or_else(|| panic!("{msg}"));
    let code: i32 = code
        .strip_suffix(')')
        .and_then(|c| c.parse().ok())
        .unwrap_or_else(|| panic!("{msg}"));
    assert_eq!(
        text,
        std::io::Error::from_raw_os_error(code)
            .to_string()
            .trim_end_matches(&format!(" (os error {code})")),
        "{msg}"
    );
}

/// `--proxy --only-net onion` reaches no clearnet seed, so the fixed onion
/// seeds are the only way to a first peer. The node dials one through SOCKS.
#[tokio::test]
async fn proxy_only_net_onion_dials_a_fixed_onion_seed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = rbitcoin_store::testutil::TempDir::new().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = NodeConfig::default()
        .with_datadir(dir.path())
        .with_network(rbitcoin_primitives::Network::Signet)
        .with_tiny_heads();
    cfg.apply_kv("milestone", "0").unwrap();
    cfg.apply_kv("listen", "0").unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    cfg.apply_kv("only_net", "onion").unwrap();
    cfg.apply_kv("proxy", &listener.local_addr().unwrap().to_string())
        .unwrap();
    cfg.max_run_secs = Some(0);
    cfg.validate().unwrap();

    let capture = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut greeting = [0; 2];
        socket.read_exact(&mut greeting).await.unwrap();
        let mut methods = vec![0; greeting[1] as usize];
        socket.read_exact(&mut methods).await.unwrap();
        if methods.contains(&2) {
            socket.write_all(&[5, 2]).await.unwrap();
            assert_eq!(socket.read_u8().await.unwrap(), 1);
            for _ in 0..2 {
                let len = socket.read_u8().await.unwrap();
                let mut field = vec![0; len as usize];
                socket.read_exact(&mut field).await.unwrap();
            }
            socket.write_all(&[1, 0]).await.unwrap();
        } else {
            socket.write_all(&[5, 0]).await.unwrap();
        }
        let mut header = [0; 5];
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!(&header[..4], &[5, 1, 0, 3]);
        let mut host = vec![0; header[4] as usize];
        socket.read_exact(&mut host).await.unwrap();
        socket
            .write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        String::from_utf8(host).unwrap()
    });
    tokio::time::timeout(Duration::from_secs(45), run_p2p(cfg))
        .await
        .expect("run must stop")
        .unwrap();
    let host = tokio::time::timeout(Duration::from_secs(1), capture)
        .await
        .expect("a fixed onion seed must reach SOCKS CONNECT")
        .unwrap();
    assert!(host.ends_with(".onion"), "dialed {host}");
}

/// Under `--proxy` a `--connect` hostname is pinned by name: catch-up and the
/// follow dial hand that name to SOCKS, and `--trust-peer` sees a pin. A bare
/// IPv6 literal needs no lookup and stays a socket at the default port.
#[test]
fn proxy_pins_the_connect_hostname_for_the_follow_dial() {
    let pinned = proxied_connect_names(
        &[
            "peer.example:8444".to_string(),
            "bare.example".to_string(),
            "2001:db8::1".to_string(),
        ],
        rbitcoin_primitives::Network::Regtest,
    );
    let dialed: Vec<_> = outbound_dial_targets(true, &pinned, &AddrMan::default(), 8, &[])
        .into_iter()
        .map(rbitcoin_net::DialTarget::from_net)
        .collect();
    let want = |host: &str, port| rbitcoin_net::DialTarget::Domain {
        host: host.into(),
        port,
    };
    assert_eq!(
        dialed,
        [
            want("peer.example", 8444),
            want(
                "bare.example",
                rbitcoin_primitives::Network::Regtest.default_p2p_port()
            ),
            rbitcoin_net::DialTarget::Socket(std::net::SocketAddr::new(
                "2001:db8::1".parse().unwrap(),
                rbitcoin_primitives::Network::Regtest.default_p2p_port()
            ))
        ]
    );
}

#[test]
fn proxy_seed_bootstrap_queues_domain_addrfetch() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<rbitcoin_net::DialRequest>();
    peers.set_dialer(tx);
    let n = queue_proxy_seed_addrfetch(&peers, rbitcoin_primitives::Network::Signet);
    assert_eq!(n, 2, "signet has two default DNS seeds");
    for want in [
        "seed.signet.bitcoin.sprovoost.nl.",
        "seed.signet.achownodes.org.",
    ] {
        let req = rx.try_recv().expect("queued dial request");
        assert_eq!(req.typ, PeerConnType::AddrFetch);
        match req.target {
            rbitcoin_net::DialTarget::Domain { host, port } => {
                assert_eq!(host, want);
                assert_eq!(port, 38333);
            }
            other => panic!("expected domain target, got {other:?}"),
        }
    }
    assert!(rx.try_recv().is_err(), "no third seed dial");
}

#[test]
fn shutdown_flag_and_node_handle_smoke() {
    let sd = Shutdown::new();
    assert!(!sd.requested());
    sd.request();
    assert!(sd.requested());
    assert!(
        sd.result().is_ok(),
        "SIGTERM and RPC stop stay a clean exit"
    );
    sd.request();
    assert!(sd.requested());
    let failed = Shutdown::new();
    failed.fail(rbitcoin_node::NodeError::Init("first".into()));
    failed.fail(rbitcoin_node::NodeError::Init("second".into()));
    assert!(failed.requested());
    assert_eq!(failed.result().unwrap_err().to_string(), "Error: first");
    // A write-behind thread stores the shared flag, then fails the node.
    let halted = Shutdown::new();
    assert_eq!(halted.since_requested(), Duration::ZERO);
    halted.flag.store(true, std::sync::atomic::Ordering::SeqCst);
    halted.fail(rbitcoin_node::NodeError::Init("write-behind".into()));
    std::thread::sleep(Duration::from_millis(2));
    assert!(
        halted.since_requested() > Duration::ZERO,
        "the stop time is recorded after the flag was already set"
    );

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-run-node-{nanos}"));
    let cfg = tiny_regtest(&dir);
    let handle = run_node(cfg).expect("run_node");
    assert_eq!(handle.network_name(), "regtest");
    assert_eq!(
        handle.query.store().headers.head_target_slots(),
        64,
        "tiny_regtest must create Tiny header heads"
    );
    let _ = format!("{:?}", handle);
    handle.shutdown().expect("shutdown flush");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cancelled_completes_after_request() {
    let sd = Shutdown::new();
    // Already-requested path returns immediately.
    sd.request();
    sd.cancelled().await;

    let sd2 = Shutdown::new();
    let s2 = Arc::clone(&sd2);
    let j = tokio::spawn(async move {
        s2.cancelled().await;
    });
    // Give the task a chance to park on notify.
    tokio::task::yield_now().await;
    sd2.request();
    j.await.unwrap();
}

/// SIGHUP, SIGUSR1, and SIGUSR2 take the same shutdown as SIGTERM, including
/// the spend-durable flush. The pin is that file, not a log line.
///
/// The node is a child process. A signal in this process would also hit every
/// other test the suite is running.
#[cfg(unix)]
#[tokio::test]
async fn termination_signals_run_the_shutdown_flush() {
    // Re-exec of this test. The parent sends the signal after tip follow.
    if std::env::var("RBTC_TEST_TERM_SIGNAL").is_ok() {
        let dir = std::env::var("RBTC_TEST_TERM_DIR").expect("term datadir");
        let mut cfg = tiny_regtest(&dir);
        cfg.listen.use_seeds = false;
        cfg.apply_kv("listen", "127.0.0.1:0")
            .expect("ephemeral listen");
        run_p2p(cfg).await.expect("signal shutdown");
        return;
    }

    for sig in [libc::SIGHUP, libc::SIGUSR1, libc::SIGUSR2] {
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rbitcoin-sig-{sig}-{n}"));
        let _ = std::fs::remove_dir_all(&dir);
        let mut child = std::process::Command::new(std::env::current_exe().expect("test exe"))
            .env("RBTC_TEST_TERM_SIGNAL", sig.to_string())
            .env("RBTC_TEST_TERM_DIR", &dir)
            .arg("--exact")
            .arg("run::termination_signals_run_the_shutdown_flush")
            .arg("--test-threads=1")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn node");
        let (tx, rx) = std::sync::mpsc::channel();
        fn forward(pipe: impl std::io::Read + Send + 'static, tx: std::sync::mpsc::Sender<String>) {
            std::thread::spawn(move || {
                let reader = std::io::BufReader::new(pipe);
                for line in std::io::BufRead::lines(reader) {
                    if tx.send(line.unwrap_or_default()).is_err() {
                        break;
                    }
                }
            });
        }
        forward(child.stdout.take().expect("stdout"), tx.clone());
        forward(child.stderr.take().expect("stderr"), tx.clone());
        drop(tx);
        let mut saw_follow = false;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(40) {
            match rx.recv_timeout(Duration::from_millis(200)) {
                Ok(line) if line.contains("catch-up complete") => {
                    saw_follow = true;
                    break;
                }
                Ok(_) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(status) = child.try_wait().expect("try_wait") {
                        panic!("signal {sig} child exited before tip follow: {status}");
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        assert!(saw_follow, "signal {sig} child never reached tip follow");
        // The handler is installed before that log. Park it, then signal.
        std::thread::sleep(Duration::from_millis(50));
        // SAFETY: `child` is the node process this test spawned. `sig` is
        // SIGHUP, SIGUSR1, or SIGUSR2, and the child installs a handler for it.
        let rc = unsafe { libc::kill(child.id() as i32, sig) };
        assert_eq!(rc, 0, "signal {sig} kill");
        let status = {
            let start = Instant::now();
            loop {
                if let Some(status) = child.try_wait().expect("try_wait") {
                    break status;
                }
                if start.elapsed() > Duration::from_secs(30) {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("signal {sig} did not finish shutdown");
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        assert!(
            status.success(),
            "signal {sig} must shut down cleanly, status {status}"
        );
        let marker = dir.join("store").join("spend_durable");
        assert!(
            marker.is_file(),
            "signal {sig} must run the spend-durable flush, missing {}",
            marker.display()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// SIGTERM while the start waits on a Tor control port ends the process
/// cleanly at once, through the shutdown tail, not after the 20 s control
/// timeout: first while AUTHENTICATE waits, then, with `--listen-onion`, while
/// ADD_ONION waits after a good AUTHENTICATE. The start skips what it would
/// still block on: `--i2p-sam` names a closed port, which is 16 s of retries.
///
/// The node is a child process, as in the test above. This process owns the
/// control port and signals once the child has sent the command it then holds.
#[cfg(unix)]
#[tokio::test]
async fn sigterm_ends_a_start_waiting_on_tor_control() {
    if let Ok(dir) = std::env::var("RBTC_TEST_TOR_WAIT_DIR") {
        let mut cfg = tiny_regtest(&dir);
        cfg.listen.use_seeds = false;
        cfg.apply_kv("listen", "127.0.0.1:0")
            .expect("ephemeral listen");
        cfg.tor.control = Some(
            std::env::var("RBTC_TEST_TOR_WAIT_ADDR")
                .expect("control addr")
                .parse()
                .expect("control addr"),
        );
        cfg.tor.password = Some("pw".into());
        cfg.listen.listen_onion = std::env::var("RBTC_TEST_TOR_WAIT_ONION").is_ok();
        let closed_sam = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("a free port");
        cfg.listen.i2p_sam = Some(closed_sam);
        run_p2p(cfg).await.expect("SIGTERM during the tor step");
        return;
    }

    for held in ["AUTHENTICATE ", "ADD_ONION "] {
        let port = std::net::TcpListener::bind("127.0.0.1:0").expect("control port");
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rbitcoin-torwait-{n}"));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cmd = std::process::Command::new(std::env::current_exe().expect("test exe"));
        cmd.env("RBTC_TEST_TOR_WAIT_DIR", &dir)
            .env(
                "RBTC_TEST_TOR_WAIT_ADDR",
                port.local_addr().unwrap().to_string(),
            )
            .arg("--exact")
            .arg("run::sigterm_ends_a_start_waiting_on_tor_control")
            .arg("--test-threads=1")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        if held == "ADD_ONION " {
            cmd.env("RBTC_TEST_TOR_WAIT_ONION", "1");
        }
        let mut child = cmd.spawn().expect("spawn node");
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        for pipe in [
            Box::new(child.stdout.take().expect("stdout")) as Box<dyn std::io::Read + Send>,
            Box::new(child.stderr.take().expect("stderr")),
        ] {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for line in std::io::BufRead::lines(std::io::BufReader::new(pipe)) {
                    if tx.send(line.unwrap_or_default()).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);
        let control = std::thread::spawn(move || {
            let (s, _) = port.accept().expect("the child dials the control port");
            let mut lines = std::io::BufReader::new(s.try_clone().expect("clone"));
            let mut w = s;
            loop {
                let mut line = String::new();
                std::io::BufRead::read_line(&mut lines, &mut line).expect("control command");
                if line.starts_with(held) {
                    return (w, line);
                }
                let reply: &[u8] = if line.starts_with("GETINFO version") {
                    b"250-version=0.4.8.10\r\n250 OK\r\n"
                } else {
                    b"250 OK\r\n"
                };
                std::io::Write::write_all(&mut w, reply).expect("control reply");
            }
        });
        let start = Instant::now();
        while !control.is_finished() {
            if let Some(status) = child.try_wait().expect("try_wait") {
                panic!("{held}: child exited before it held the command: {status}");
            }
            assert!(
                start.elapsed() < Duration::from_secs(40),
                "{held}: child never sent the command"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let (_held_open, line) = control.join().unwrap();
        assert!(line.starts_with(held), "{line:?}");
        // The handler is a spawned task; the child is parked on the reply now.
        std::thread::sleep(Duration::from_millis(50));
        // SAFETY: `child` is the node process this test spawned, and it installs
        // a SIGTERM handler before it dials the control port.
        let rc = unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
        assert_eq!(rc, 0, "SIGTERM kill");
        let signalled = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            if signalled.elapsed() > Duration::from_secs(5) {
                let _ = child.kill();
                let _ = child.wait();
                let _ = std::fs::remove_dir_all(&dir);
                panic!("{held}: SIGTERM did not end a start waiting on the control port");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        let _ = std::fs::remove_dir_all(&dir);
        let out: Vec<String> = rx.iter().collect();
        assert!(
            status.success(),
            "{held}: SIGTERM must exit cleanly, status {status}"
        );
        assert!(
            out.iter().any(|l| l.contains("node: clean exit")),
            "{held}: SIGTERM must run the shutdown tail: {out:?}"
        );
        let steps = out
            .iter()
            .find(|l| l.contains("node: shutdown steps"))
            .unwrap_or_else(|| panic!("{held}: no shutdown step timing: {out:?}"));
        for step in [
            "since_request=",
            "tail=",
            "listeners=",
            "writebehind=",
            "tip_accept=",
            "spend_checkpoint=",
            "store_flush=",
            "mempool_flush=",
            "peers=",
        ] {
            assert!(steps.contains(step), "{held}: {step} missing: {steps}");
        }
        assert!(
            !steps.contains("since_request=0ns"),
            "{held}: the SIGTERM time was not recorded: {steps}"
        );
    }
}

/// The `IbdConfig` literal in `run_ibd_or_skip` is not built by the config
/// journey, so this drives `run_p2p`. A refused connect must flush a fail
/// mark into the saved book, and the SOCKS proxy must be the socket dialed.
#[tokio::test]
async fn run_p2p_refused_connect_flushes_book_and_dials_proxy() {
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicBool, Ordering};

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-run-p2p-proxy-{nanos}"));
    let proxy_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy = proxy_l.local_addr().unwrap();
    let target_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let connect = target_l.local_addr().unwrap();
    let proxy_hit = Arc::new(AtomicBool::new(false));
    let target_hit = Arc::new(AtomicBool::new(false));
    let proxy_flag = Arc::clone(&proxy_hit);
    let target_flag = Arc::clone(&target_hit);
    std::thread::spawn(move || {
        while let Ok((mut sock, _)) = proxy_l.accept() {
            proxy_flag.store(true, Ordering::SeqCst);
            let _ = sock.set_read_timeout(Some(Duration::from_millis(200)));
            let mut buf = [0u8; 16];
            let _ = sock.read(&mut buf);
            // No acceptable SOCKS method: the dial fails before CONNECT.
            let _ = sock.write_all(&[0x05, 0xFF]);
        }
    });
    std::thread::spawn(move || {
        while target_l.accept().is_ok() {
            target_flag.store(true, Ordering::SeqCst);
        }
    });

    let mut cfg = tiny_regtest(&dir).with_p2p_listen("127.0.0.1:0".parse().unwrap());
    cfg.listen.use_seeds = false;
    cfg.listen.connect = vec![rbitcoin_net::NetAddr::from_socket(connect)];
    cfg.listen.proxy = Some(proxy);
    cfg.max_run_secs = Some(0);
    let result = tokio::time::timeout(Duration::from_secs(20), run_p2p(cfg)).await;
    assert!(result.is_ok(), "run_p2p timed out");
    let _ = result.unwrap();

    assert!(
        proxy_hit.load(Ordering::SeqCst),
        "IBD must dial the configured SOCKS proxy"
    );
    assert!(
        !target_hit.load(Ordering::SeqCst),
        "SOCKS dial must not open a direct TCP connection to the target"
    );
    let peers_path = dir.join("peers");
    let text = std::fs::read_to_string(&peers_path).expect("peers saved");
    let row = text
        .lines()
        .find(|line| line.starts_with(&format!("{connect} ")))
        .unwrap_or_else(|| {
            panic!("IBD must flush the dial failure into the saved peer book\n{text}")
        });
    let flags = row
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.strip_prefix("0x"))
        .and_then(|hex| u8::from_str_radix(hex, 16).ok())
        .unwrap_or(0);
    assert!(
        flags & rbitcoin_net::PeerFlags::FAILED_LAST_CONNECT != 0,
        "IBD must flush the dial failure into the saved peer book, row {row}"
    );
    let book = AddrMan::load(&peers_path).expect("peers saved");
    assert!(
        book.entry_of(&rbitcoin_net::NetAddr::from_socket(connect))
            .is_none(),
        "loopback is not restored from the peers file"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn scratch_dir(label: &str) -> std::path::PathBuf {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-{label}-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn startup_sets_datadir_hdd_on_the_store() {
    let dir = scratch_dir("datadir-hdd");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    assert!(!q.store().datadir_hdd());
    let mut cfg = NodeConfig::default();
    cfg.datadir_hdd = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(q.store().datadir_hdd());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The store-read budget is split across the API surfaces this config
/// turns on. A surface that is off has no minimum, so one surface alone may
/// use the whole budget; with fewer permits than surfaces each still has a
/// minimum of one.
#[test]
fn startup_splits_the_store_read_budget_across_enabled_surfaces() {
    use rbitcoin_query::ApiSurface::{Electrum, Esplora, Rest, Rpc};

    let addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    /// One config: its budget, and the surfaces it turns on with each one's
    /// expected minimum and ceiling.
    struct Case {
        label: &'static str,
        budget: usize,
        on: &'static [(rbitcoin_query::ApiSurface, (usize, usize))],
    }
    let cases = [
        Case {
            label: "only-electrum",
            budget: 6,
            on: &[(Electrum, (6, 6))],
        },
        Case {
            label: "electrum-esplora",
            budget: 6,
            on: &[(Esplora, (3, 5)), (Electrum, (3, 5))],
        },
        Case {
            label: "all-four",
            budget: 7,
            on: &[
                (Rpc, (2, 6)),
                (Rest, (2, 6)),
                (Esplora, (2, 6)),
                (Electrum, (1, 6)),
            ],
        },
        Case {
            label: "rpc-electrum-hdd",
            budget: 1,
            on: &[(Rpc, (1, 1)), (Electrum, (1, 1))],
        },
    ];
    for Case { label, budget, on } in cases {
        let has = |s| on.iter().any(|(x, _)| *x == s);
        let dir = scratch_dir(&format!("read-shares-{label}"));
        let q = Query::open_or_create_tiny(&dir).unwrap();
        let mut cfg = NodeConfig::default();
        cfg.store_read_budget = Some(budget);
        cfg.rpc.listen = has(Rpc).then_some(addr);
        cfg.rpc.rest = has(Rest);
        cfg.listen.electrum = has(Electrum).then_some(addr);
        cfg.listen.esplora = has(Esplora).then_some(rbitcoin_esplora::EsploraListen::Tcp(addr));
        apply_startup_index_mode(&q, &cfg, 0).unwrap();
        let b = q.api_read_budget();
        for (surface, limits) in on {
            assert_eq!(
                (b.min(*surface), b.ceil(*surface)),
                *limits,
                "{label}: {surface:?}"
            );
        }
        for surface in rbitcoin_query::ALL_API_SURFACES
            .into_iter()
            .filter(|s| !has(*s))
        {
            assert_eq!(b.min(surface), 0, "{label}: {surface:?} is off");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn rest_surface_needs_rpc_and_rest() {
    use rbitcoin_query::ApiSurface::Rest;

    let addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let dir = scratch_dir("rest-no-rpc");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let mut cfg = NodeConfig::default();
    cfg.store_read_budget = Some(4);
    cfg.rpc.rest = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert_eq!(q.api_read_budget().min(Rest), 0);
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);

    let dir = scratch_dir("rest-with-rpc");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let mut cfg = NodeConfig::default();
    cfg.store_read_budget = Some(4);
    cfg.rpc.listen = Some(addr);
    cfg.rpc.rest = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(q.api_read_budget().min(Rest) >= 1);
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn startup_names_the_genesis_coinbase_on_the_query() {
    let dir = scratch_dir("genesis-coinbase");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let cfg = NodeConfig::default();
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    let want = cfg.chain_params().unwrap().genesis_coinbase_txid;
    assert_eq!(q.genesis_coinbase_txid.get(), Some(&want));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn startup_sets_sh_force_rebuild_on_the_query() {
    let dir = scratch_dir("sh-force-rebuild");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    assert!(!q.sh_force_rebuild());
    let mut cfg = NodeConfig::default();
    cfg.sh_force_rebuild = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(q.sh_force_rebuild());
    let _ = std::fs::remove_dir_all(&dir);
}

/// `RBITCOIN_SH_FORCE_REBUILD` requests the rebuild before the store opens,
/// so open discards a scripthash index that does not decode instead of
/// failing on it (issue 2354). The store holds a chain, so open does not
/// treat the failure as an unfinished first creation.
#[test]
fn sh_force_rebuild_opens_past_an_index_that_does_not_decode() {
    let dir = scratch_dir("sh-force-rebuild-open");
    plant_regtest_genesis(&dir);
    let mut cfg = tiny_regtest(&dir);
    let store = cfg.store_layout().dir;
    let shard = rbitcoin_store::scripthash::ShFiles::CREATES.shard_body(&store, 0);
    // Keep the table header; zero the SHAL page under it.
    let mut raw = std::fs::read(&shard).unwrap();
    raw[rbitcoin_store::file::FILE_HEADER_LEN..].fill(0);
    std::fs::write(&shard, &raw).unwrap();
    assert!(run_node(cfg.clone()).is_err(), "the index does not decode");
    cfg.sh_force_rebuild = true;
    let handle = run_node(cfg).expect("the forced rebuild opens");
    assert!(rbitcoin_store::scripthash::sh_rebuild_marked(&store));
    handle.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// `NodeConfig::sh_auto_rebuild` (from `RBITCOIN_SH_AUTO_REBUILD`) reaches the
/// query the supervisor reads. On by default.
#[test]
fn startup_sets_sh_auto_rebuild_on_the_query() {
    let dir = scratch_dir("sh-auto-rebuild");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    assert!(q.sh_auto_rebuild(), "default on");
    let mut cfg = NodeConfig::default();
    assert!(cfg.sh_auto_rebuild);
    cfg.sh_auto_rebuild = false;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(!q.sh_auto_rebuild());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A degraded marker left by a previous run makes startup wipe the SH head
/// before write-behind starts. The marker stays: the cold rebuild at tip
/// entry has not sealed a replacement head yet.
#[test]
fn startup_wipes_a_degraded_sh_head_and_keeps_the_marker() {
    let dir = scratch_dir("sh-degraded-marker");
    {
        let q = Query::open_or_create_tiny(&dir).unwrap();
        q.mark_sh_degraded("test fault");
        assert!(q.sh_degraded_marker_present());
    }
    let q = Query::open_or_create_tiny(&dir).unwrap();
    assert!(q.sh_degraded_marker_present(), "marker survives the reopen");
    let mut cfg = NodeConfig::default();
    cfg.shindex = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(
        q.sh_degraded_marker_present(),
        "kept until the head is sealed"
    );
    assert!(!q.sh_degraded());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A pruned datadir does not start when this process omitted the flag.
/// The witness files are already the only copy.
#[test]
fn pruned_datadir_without_the_flag_does_not_start() {
    let dir = scratch_dir("prune-flag-off");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let cfg = NodeConfig::default();
    let err = apply_startup_index_mode(&q, &cfg, 0).unwrap_err();
    assert!(
        err.to_string().contains("restart with --prune-seqsigwit"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `--sh-index` on a store with no scripthash head stays in Direct mode.
/// Confirm still defers Class B until the head exists.
#[test]
fn startup_with_shindex_stays_direct_without_a_durable_head() {
    let dir = scratch_dir("sh-direct");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let mut cfg = NodeConfig::default();
    cfg.shindex = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(q.index_mode().unwrap().is_direct());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A pack-marked head is already the scripthash index. Startup resumes Tip
/// mode instead of collecting Class A again.
#[test]
fn startup_resumes_tip_mode_when_the_scripthash_head_is_durable() {
    let dir = scratch_dir("sh-tip");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let bump = q.store().scripthash.alloc_bump();
    let session = q.store().scripthash.pack_shard_session(0).unwrap();
    let pack = session.finish_pack().unwrap();
    assert_eq!(pack.bump, bump);
    q.store().scripthash.publish_packed_shard(0, pack).unwrap();
    let mut cfg = NodeConfig::default();
    cfg.shindex = true;
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert!(q.index_mode().unwrap().is_tip());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The tweak watermark is behind the tip and the keep file is gone.
/// Startup has to say the repair failed. It must not advance prune height.
#[test]
fn startup_reports_a_tweak_repair_that_cannot_read_the_keep_file() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::testutil::FixtureChain;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let dir = scratch_dir("tweak-repair-miss");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut script = rbitcoin_primitives::P2TR_PREFIX.to_vec();
    script.extend_from_slice(&[0x11; 32]);
    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(
            u32::MAX,
            vec![0x04, 1],
            vec![vec![0x22]],
        )],
        outputs: vec![OutputRecord::unspent(50_0000_0000, script)],
    };
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207f_ffff,
        nonce: 0,
        merkle_root: txid,
        hash: txid,
        size: 0,
        weight: 0,
    };
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.clear_seqsigwit_ram_window();
    let spill = q.store().path().join("seqsigwit.keep/0.ssw");
    assert!(spill.is_file());
    std::fs::remove_file(&spill).unwrap();
    let mut cfg = NodeConfig::default();
    cfg.prune_seqsigwit = true;
    cfg.sptweaks = true;
    let err = apply_startup_index_mode(&q, &cfg, 0).unwrap_err();
    assert!(
        err.to_string().contains("index startup repair failed"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Tweak-file metadata is not part of an unpruned start. A prune start that
/// would cut the stem without `--sp-tweaks` still has to read it, and a
/// stat error there stays fatal.
#[cfg(unix)]
#[test]
fn startup_ignores_unreadable_tweak_metadata_unless_it_would_cut() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::testutil::FixtureChain;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    // A self-referencing `meta` makes `stat` return ELOOP for every uid,
    // including a runner that ignores mode 000.
    let hide = |dir: &std::path::Path| {
        let idx = dir.join("sp_tweaks.idx");
        std::fs::create_dir_all(&idx).unwrap();
        std::os::unix::fs::symlink("meta", idx.join("meta")).unwrap();
        idx
    };

    let dir = scratch_dir("tweak-meta-unused");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    hide(&dir);
    apply_startup_index_mode(&q, &NodeConfig::default(), 0).unwrap();
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);

    let dir = scratch_dir("tweak-meta-cut");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let mut txid = [0u8; 32];
    txid[31] = 0xcd;
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(
            u32::MAX,
            vec![0x04, 1],
            vec![vec![0x22]],
        )],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207f_ffff,
        nonce: 0,
        merkle_root: txid,
        hash: txid,
        size: 0,
        weight: 0,
    };
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    assert!(q.store().txs.seqsigwit_loc.count() > 0);
    let body = dir.join("seqsigwit.body");
    let before = std::fs::metadata(&body).unwrap().len();
    hide(&dir);
    let mut cfg = NodeConfig::default();
    cfg.prune_seqsigwit = true;
    let err = apply_startup_index_mode(&q, &cfg, 0).unwrap_err();
    assert!(
        err.to_string().contains("sp_tweaks.idx"),
        "the cut has to know whether the index is there: {err}"
    );
    assert_eq!(
        std::fs::metadata(&body).unwrap().len(),
        before,
        "a stat error cut the witness stem"
    );
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store flush that fails at exit fails the stop, so the process exits
/// non-zero and a service manager sees it (#2144 review).
#[test]
fn a_failed_store_flush_at_exit_is_the_exit_error() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::testutil::FixtureChain;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let dir = scratch_dir("exit-flush-fails");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut txid = [0u8; 32];
    txid[31] = 0xcc;
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(
            u32::MAX,
            vec![0x04, 1],
            vec![vec![0x22]],
        )],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207f_ffff,
        nonce: 0,
        merkle_root: txid,
        hash: txid,
        size: 0,
        weight: 0,
    };
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    let tx = q.get_tx(fk).unwrap();
    let inp = q.tx_input_at_fk(fk, &tx, 0).unwrap();
    q.clear_seqsigwit_ram_window();
    // Connect already flushed height 0. Seal it again so the exit flush still
    // has that height pending, then remove the file it has to stat.
    q.persist_seqsigwit_spill_height(Height(0), &[(fk, std::slice::from_ref(&inp))])
        .unwrap();
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/0.ssw")).unwrap();

    let shutdown = Shutdown::new();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    flush_store_for_exit(&hub, &shutdown);
    assert!(shutdown.result().is_err(), "a failed store flush exited 0");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A pack-marked head whose inclusion floor is behind the tip must not open
/// Electrum. Tip follow still starts so write-behind can catch up.
#[test]
fn enter_tip_mode_does_not_ready_electrum_when_inclusion_lags() {
    let dir = scratch_dir("tip-gate");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    let bump = q.store().scripthash.alloc_bump();
    let session = q.store().scripthash.pack_shard_session(0).unwrap();
    let pack = session.finish_pack().unwrap();
    assert_eq!(pack.bump, bump);
    q.store().scripthash.publish_packed_shard(0, pack).unwrap();
    assert!(q.store().scripthash.has_durable_index());
    assert!(q.sh_use_writebehind());
    assert!(
        !q.sh_is_tip_ready(),
        "empty tip is not an inclusion-complete scripthash head"
    );
    let gates = enter_tip_mode(&q, None, true);
    assert!(gates.tip_follow_ready);
    assert!(
        !gates.sh_tip_ready,
        "lagging inclusion must not start Electrum"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A tip-mode query whose heavy key was torn and then degraded by an append.
fn degraded_heavy_query(label: &str) -> (rbitcoin_query::testutil::TempDir, Arc<Query>, [u8; 32]) {
    let (dir, q, key) = rbitcoin_query::testutil::heavy_sh_extent_query(label, 0);
    let q = Arc::new(q);
    rbitcoin_query::testutil::tear_sh_extent_head(&q, &key);
    connect_heavy_pay(&q, 1);
    assert!(q.sh_degraded(), "the append hit the torn key");
    (dir, q, key)
}

/// One more block paying the heavy script on top of the tip.
fn connect_heavy_pay(q: &Query, nonce: u32) {
    use rbitcoin_query::testutil::{fixture_header, fixture_pay, FixtureChain, SH_HEAVY_SCRIPT};
    let tip = q.tip_height().unwrap();
    let (fk, rec) = q.header_at_height(tip).unwrap().unwrap();
    let txs = vec![fixture_pay(50_000 + nonce, SH_HEAVY_SCRIPT)];
    let h = fixture_header(tip.0 + 1, nonce, fk, Some(rec.hash), &txs);
    q.connect_block(rbitcoin_primitives::Height(tip.0 + 1), &h, &txs)
        .unwrap();
}

/// Tip entry and the in-place rebuild must not both own the scripthash build.
/// The rebuild has wiped the index and parks; tip entry then runs. It has to
/// wait for the rebuild instead of starting its own cold build on the same
/// files, and once the rebuild is done the node is in Tip with a head that
/// still takes appends.
#[test]
fn enter_tip_mode_waits_for_an_in_flight_sh_rebuild() {
    use std::sync::mpsc;
    enum Ev {
        Wiped,
        TipEntryWaits,
        TipEntryDone(bool),
    }
    let (_dir, q, key) = degraded_heavy_query("tip-owner");
    let (tx, rx) = mpsc::channel::<Ev>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let rebuild = {
        let (q, tx) = (Arc::clone(&q), tx.clone());
        std::thread::spawn(move || {
            rbitcoin_query::set_sh_rebuild_hook_for_test(Some(Box::new(move |stage, _| {
                if stage == "after_wipe" {
                    tx.send(Ev::Wiped).unwrap();
                    let _ = release_rx.recv();
                }
                Ok(())
            })));
            q.rebuild_sh_if_degraded(None)
        })
    };
    assert!(matches!(rx.recv().unwrap(), Ev::Wiped));
    let tip_entry = {
        let (q, tx) = (Arc::clone(&q), tx.clone());
        std::thread::spawn(move || {
            let tx2 = tx.clone();
            rbitcoin_query::set_sh_rebuild_hook_for_test(Some(Box::new(move |stage, _| {
                if stage == "build_wait" {
                    tx2.send(Ev::TipEntryWaits).unwrap();
                }
                Ok(())
            })));
            let gates = enter_tip_mode(&q, None, true);
            tx.send(Ev::TipEntryDone(gates.sh_tip_ready)).unwrap();
        })
    };
    match rx.recv_timeout(Duration::from_secs(20)).unwrap() {
        Ev::TipEntryWaits => {}
        Ev::TipEntryDone(_) => panic!("tip entry ran its own build while the rebuild owned it"),
        Ev::Wiped => unreachable!(),
    }
    release_tx.send(()).unwrap();
    assert!(rebuild.join().unwrap().unwrap(), "rebuild finished");
    tip_entry.join().unwrap();
    let Ev::TipEntryDone(ready) = rx.recv().unwrap() else {
        panic!("tip entry did not finish");
    };
    assert!(ready, "tip entry saw the rebuilt head");
    assert!(!q.sh_degraded());
    assert!(!q.index_mode().unwrap().is_direct(), "node is in Tip");
    let before = q.scripthash_create_count(&key).unwrap();
    connect_heavy_pay(&q, 2);
    assert_eq!(
        q.scripthash_create_count(&key).unwrap(),
        before + 1,
        "the head still takes appends"
    );
}

/// A degraded index at tip entry is the supervisor's to rebuild: tip entry
/// must not wipe it or start a cold build, only follow the tip. After the
/// rebuild a second entry sees a ready head.
#[test]
fn enter_tip_mode_leaves_a_degraded_index_to_the_supervisor() {
    let (_dir, q, _key) = degraded_heavy_query("tip-degraded");
    let gates = enter_tip_mode(&q, None, true);
    assert!(gates.tip_follow_ready);
    assert!(!gates.sh_tip_ready, "address routes stay closed");
    assert!(
        q.sh_degraded(),
        "tip entry did not touch the degraded index"
    );
    assert!(!q.index_mode().unwrap().is_direct());
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    assert!(enter_tip_mode(&q, None, true).sh_tip_ready);
}

/// The wait for the build owner ends at shutdown.
#[test]
fn enter_tip_mode_cancel_ends_the_wait_for_the_build_owner() {
    let (_dir, q, _key) = degraded_heavy_query("tip-cancel-owner");
    let _owner = q.sh_build_acquire(None).unwrap();
    let cancel = Arc::new(AtomicBool::new(true));
    let gates = enter_tip_mode(&q, Some(cancel), true);
    assert!(gates.tip_follow_ready);
    assert!(!gates.sh_tip_ready);
}

/// Cancel before any extract file exists must not tell the operator to
/// resume from `scripthash.cold_progress`.
#[test]
fn enter_tip_mode_cancel_does_not_name_missing_cold_progress() {
    let dir = scratch_dir("tip-cancel");
    let q = Query::open_or_create_tiny(&dir).unwrap();
    assert!(!q.store().path().join("scripthash.cold_progress").is_file());
    assert!(!q.store().path().join("scripthash.unsorted").is_dir());
    let cancel = Arc::new(AtomicBool::new(true));
    rbitcoin_log::capture_logs(true);
    let gates = enter_tip_mode(&q, Some(cancel), true);
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(gates.tip_follow_ready);
    assert!(!gates.sh_tip_ready);
    let joined = lines
        .iter()
        .map(|(_, line)| line.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !joined.contains("scripthash.cold_progress"),
        "cancel warn named a resume file that is not on disk:\n{joined}"
    );
    assert!(
        joined.contains("cancelled before a durable scripthash extract"),
        "cancel warn should name the phase that actually exists:\n{joined}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Materialize holds the worker for the whole extract. A reactor thread
/// must not be that worker.
#[test]
fn enter_tip_mode_refuses_a_reactor_worker() {
    let dir = scratch_dir("tip-reactor");
    let query = Arc::new(Query::open_or_create_tiny(&dir).unwrap());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let on_worker = Arc::clone(&query);
    let panicked = rt.block_on(async move {
        tokio::spawn(async move {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                enter_tip_mode(&on_worker, None, false);
            }))
            .is_err()
        })
        .await
        .expect("reactor task")
    });
    assert!(panicked, "enter_tip_mode must not run on a tokio-rt-worker");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same call is the blocking-pool job `run_p2p` uses after catch-up.
#[test]
fn enter_tip_mode_runs_in_a_blocking_region() {
    let dir = scratch_dir("tip-blocking");
    let query = Arc::new(Query::open_or_create_tiny(&dir).unwrap());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("tokio-rt-worker")
        .enable_all()
        .build()
        .unwrap();
    let on_pool = Arc::clone(&query);
    rt.block_on(async move {
        tokio::task::spawn_blocking(move || {
            let _region = rbitcoin_net::BlockingRegion::enter();
            enter_tip_mode(&on_pool, None, false);
        })
        .await
        .expect("blocking tip entry")
    });
    assert!(!query.enqueues_sh_writebehind());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Direct catch-up, a failed materialize, and `--sh-index` off do not start
/// the appender. A durable Tip head starts one `rbtc-sh-wb`. A second start
/// does not spawn another.
#[test]
fn sh_writebehind_starts_only_after_tip_entry() {
    let dir = scratch_dir("sh-wb-gate");
    let query = Arc::new(Query::open_or_create_tiny(&dir).unwrap());
    query.enter_direct_index_mode_sh(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut slot = None;
    ensure_sh_writebehind(&mut slot, Arc::clone(&query), Arc::clone(&stop), || {});
    assert!(slot.is_none(), "direct catch-up does not start rbtc-sh-wb");

    let cancel = Arc::new(AtomicBool::new(true));
    let gates = enter_tip_mode(&query, Some(cancel), true);
    assert!(gates.tip_follow_ready);
    assert!(!gates.sh_tip_ready);
    assert!(query.index_mode().unwrap().is_direct());
    ensure_sh_writebehind(&mut slot, Arc::clone(&query), Arc::clone(&stop), || {});
    assert!(
        slot.is_none(),
        "cancelled materialize stays Direct and does not start rbtc-sh-wb"
    );

    let gates = enter_tip_mode(&query, None, false);
    assert!(gates.sh_tip_ready);
    ensure_sh_writebehind(&mut slot, Arc::clone(&query), Arc::clone(&stop), || {});
    assert!(slot.is_none(), "shindex off does not start rbtc-sh-wb");

    query.set_sh_index_enabled(true);
    query.enter_tip_index_mode();
    ensure_sh_writebehind(&mut slot, Arc::clone(&query), Arc::clone(&stop), || {});
    let first = slot.as_ref().expect("durable tip").thread().id();
    ensure_sh_writebehind(&mut slot, Arc::clone(&query), Arc::clone(&stop), || {});
    assert_eq!(
        slot.as_ref().expect("same appender").thread().id(),
        first,
        "a second start must not replace rbtc-sh-wb"
    );
    #[cfg(target_os = "linux")]
    {
        let tid = slot
            .as_ref()
            .expect("durable tip")
            .wait_published(Duration::from_secs(1))
            .expect("rbtc-sh-wb published its tid");
        let comm =
            std::fs::read_to_string(format!("/proc/self/task/{tid}/comm")).unwrap_or_default();
        assert_eq!(comm.trim_end_matches('\n'), "rbtc-sh-wb");
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    slot.take().expect("rbtc-sh-wb").join().expect("rbtc-sh-wb");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn max_run_deadline_wakes_without_the_perf_tick() {
    let mut perf = tokio::time::interval(Duration::from_secs(30));
    perf.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    perf.tick().await;
    let mut stale = tokio::time::interval(Duration::from_secs(30));
    stale.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    stale.tick().await;
    let mut refill = tokio::time::interval(Duration::from_secs(30));
    refill.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    refill.tick().await;
    let learned = tokio::sync::Notify::new();
    let (_tx, mut tip_rx) = broadcast::channel::<TipEvent>(8);
    let start = Instant::now();
    let wake = tokio::time::timeout(
        Duration::from_millis(500),
        tip_follow_next_wake(
            std::future::pending(),
            None,
            &mut perf,
            &mut tip_rx,
            &mut stale,
            &mut refill,
            &learned,
            Some(Instant::now() + Duration::from_millis(40)),
        ),
    )
    .await
    .expect("deadline must wake before the perf tick");
    assert!(matches!(wake, TipFollowWake::Stop));
    assert!(start.elapsed() < Duration::from_millis(200));
}

/// A fresh `--proxy` datadir has no targets until a seed's `getaddr`
/// reply is learned. The wait re-queues the seeds while no addr-fetch
/// session is live, ignores a book filled only by a self-announce, and
/// ends on that reply, shutdown, or its deadline.
///
/// The clock is paused. Polls still happen before the 400 ms deadline, so
/// a self-announce cannot pass as a reply, and that wait is not wall time.
#[tokio::test(start_paused = true)]
async fn proxy_seed_wait_ends_on_a_learned_reply_shutdown_or_deadline() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<rbitcoin_net::DialRequest>();
    peers.set_dialer(tx);
    let signet = rbitcoin_primitives::Network::Signet;
    let shared = Arc::new(std::sync::Mutex::new(AddrMan::new()));
    let announced: rbitcoin_net::NetAddr = "1.2.3.4:38333".parse().unwrap();
    shared.lock().unwrap().add_addr(announced);
    let replies = Arc::new(AtomicU64::new(0));
    let sd = Shutdown::new();
    let short = Duration::from_millis(50);

    let at = std::net::SocketAddr::from(([127, 0, 0, 1], 38333));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&at, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&at, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: "/seed:0/".into(),
        start_height: 0,
        relay: true,
    };
    let answering = peers.register(at, at, &ver, false, PeerConnType::AddrFetch);
    let counted = Arc::clone(&replies);
    let timed_out = await_seed_book(
        &shared,
        &sd,
        {
            let since = replies.load(Ordering::SeqCst);
            move || counted.load(Ordering::SeqCst) > since
        },
        short,
        Duration::from_millis(400),
        || requeue_proxy_seeds(&peers, signet),
    )
    .await;
    assert!(
        timed_out.is_none(),
        "a self-announce alone is not the reply"
    );
    assert!(
        rx.try_recv().is_err(),
        "a live addr-fetch session is not re-queued"
    );
    peers.unregister(answering.id);

    let seed = {
        let (shared, replies) = (Arc::clone(&shared), Arc::clone(&replies));
        tokio::spawn(async move {
            let req = rx.recv().await.expect("seed addr-fetch re-queued");
            assert_eq!(req.typ, PeerConnType::AddrFetch);
            shared
                .lock()
                .unwrap()
                .add_addr("5.6.7.8:38333".parse().unwrap());
            replies.fetch_add(1, Ordering::SeqCst);
        })
    };
    let counted = Arc::clone(&replies);
    let book = tokio::time::timeout(
        Duration::from_secs(5),
        await_seed_book(
            &shared,
            &sd,
            {
                let since = replies.load(Ordering::SeqCst);
                move || counted.load(Ordering::SeqCst) > since
            },
            short,
            Duration::from_secs(60),
            || requeue_proxy_seeds(&peers, signet),
        ),
    )
    .await
    .expect("the wait ends once a reply is learned")
    .expect("no shutdown and no deadline");
    seed.await.unwrap();
    assert_eq!(book.len(), 2);

    sd.request();
    let counted = Arc::clone(&replies);
    let book = await_seed_book(
        &shared,
        &sd,
        {
            let since = replies.load(Ordering::SeqCst);
            move || counted.load(Ordering::SeqCst) > since
        },
        Duration::from_secs(60),
        Duration::from_secs(60),
        || requeue_proxy_seeds(&peers, signet),
    )
    .await;
    assert!(book.is_none(), "shutdown ends the wait with no book");
}

/// A live addr-fetch session to another target, such as a DNS seed that
/// sent only its self-announce, does not hold back the seed node retry.
#[tokio::test(start_paused = true)]
async fn seed_node_retry_runs_while_another_addrfetch_is_live() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<rbitcoin_net::DialRequest>();
    peers.set_dialer(tx);
    let shared = Arc::new(std::sync::Mutex::new(AddrMan::new()));
    let at = SocketAddr::from(([127, 0, 0, 1], 38333));
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&at, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&at, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: "/dnsseed:0/".into(),
        start_height: 0,
        relay: true,
    };
    let _dns_seed = peers.register(at, at, &ver, false, PeerConnType::AddrFetch);
    let seed: rbitcoin_net::NetAddr = "1.2.3.4:38333".parse().unwrap();
    let book = await_seed_book(
        &shared,
        &Shutdown::new(),
        || false,
        Duration::from_millis(50),
        Duration::from_millis(400),
        || redial_seed_nodes(&peers, &[seed]),
    )
    .await;
    assert!(book.is_none());
    let req = rx.try_recv().expect("the seed node is asked again");
    assert_eq!(req.typ, PeerConnType::AddrFetch);
    assert_eq!(req.target, rbitcoin_net::DialTarget::from_net(seed));
    assert!(rx.try_recv().is_err(), "a seed in flight is not stacked");
}

/// The seed node retry asks a seed again only when no dial of it is queued,
/// connecting, or live. A seed still connecting at the retry tick is not
/// dialed a second time.
#[test]
fn seed_node_retry_skips_a_seed_already_dialing() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<rbitcoin_net::DialRequest>();
    peers.set_dialer(tx);
    let seed: rbitcoin_net::NetAddr = "1.2.3.4:38333".parse().unwrap();
    let connecting = peers
        .claim_dial(&rbitcoin_net::peers::DialTarget::from_net(seed))
        .expect("first dial of the seed");
    assert_eq!(redial_seed_nodes(&peers, &[seed]), 0);
    assert!(
        rx.try_recv().is_err(),
        "a connecting seed is not dialed again"
    );
    drop(connecting);
    assert_eq!(redial_seed_nodes(&peers, &[seed]), 1);
    let req = rx.try_recv().expect("a seed with no dial is asked again");
    assert_eq!(req.typ, PeerConnType::AddrFetch);
}

/// A `--proxy` seed wait on an empty book also asks the seed nodes, so the
/// seed node wait does not run after it: one 180 s wait, not two.
#[test]
fn seed_node_wait_is_skipped_after_a_proxy_seed_wait() {
    let seeds: Vec<rbitcoin_net::NetAddr> = vec!["1.2.3.4:38333".parse().unwrap()];
    let redial = rbitcoin_ibd::Peerless::Redial {
        cap: Duration::from_secs(60),
    };
    assert!(seed_nodes_wait(&seeds, redial, false));
    assert!(!seed_nodes_wait(&seeds, redial, true));
    assert!(!seed_nodes_wait(
        &seeds,
        rbitcoin_ibd::Peerless::GiveUp,
        false
    ));
    assert!(!seed_nodes_wait(&[], redial, false));
}

/// A seed wait ends on a `--seed-node`'s own answer. A row from an
/// inbound peer, or a one-row self-announce from a DNS seed's addr-fetch
/// session, is in the book but is not that answer.
#[tokio::test]
async fn seed_wait_ends_on_a_seed_node_row_only() {
    use bitcoin::p2p::address::{AddrV2, AddrV2Message, Address};
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_net::peer::{on_addrv2, PeerFollowState};

    let peers = Arc::new(rbitcoin_net::PeerHub::new());
    let book = Arc::new(std::sync::Mutex::new(AddrMan::new()));
    peers.set_addrman(Arc::clone(&book));
    let register = |last: u8, inbound: bool, typ: PeerConnType| {
        let at = SocketAddr::from(([11, 0, 0, last], 38333));
        let ver = VersionMessage {
            version: bitcoin::p2p::PROTOCOL_VERSION,
            services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
            timestamp: 0,
            receiver: Address::new(&at, ServiceFlags::NONE),
            sender: Address::new(&at, ServiceFlags::NONE),
            nonce: 0,
            user_agent: "/seed:0/".into(),
            start_height: 0,
            relay: true,
        };
        peers.register(at, at, &ver, inbound, typ)
    };
    let one_row = |peer: &rbitcoin_net::LivePeer, last: u8| {
        let row = AddrV2Message {
            time: peer.clock_now() as u32,
            services: ServiceFlags::NETWORK,
            addr: AddrV2::Ipv4(std::net::Ipv4Addr::new(9, 9, 9, last)),
            port: 38333,
        };
        on_addrv2(&mut PeerFollowState::new(), Some(peer), &[row]).unwrap();
    };
    let seed_node = register(1, false, PeerConnType::AddrFetch);
    let seeds = [seed_node.net];
    let before = peers.addrfetch_replies();

    one_row(&register(2, true, PeerConnType::Inbound), 2);
    assert_eq!(book.lock().unwrap().len(), 1);
    assert!(
        !seed_book_answered(&peers, &seeds, before),
        "an inbound peer's row is not the seed node's answer"
    );
    one_row(&register(3, false, PeerConnType::AddrFetch), 3);
    assert_eq!(book.lock().unwrap().len(), 2);
    assert!(
        !seed_book_answered(&peers, &seeds, before),
        "a DNS seed's self-announce is not the seed node's answer"
    );
    one_row(&seed_node, 1);
    assert!(
        seed_book_answered(&peers, &seeds, before),
        "one row from the seed node is its answer"
    );
}

/// Core's `ThreadDNSAddressSeed`: an empty book asks the DNS seeds at
/// once. A known book waits 11 s (5 min past 1,000 rows, rechecked every
/// 11 s) and skips the seeds once two outbound full-relay peers are up.
/// Short of that, the seeds are asked after the wait.
///
/// The clock is paused, so the waits are not wall time.
#[tokio::test(start_paused = true)]
async fn dns_seeds_wait_for_known_peers_first() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let seed: SocketAddr = "1.2.3.4:8333".parse().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let resolver = |asked: &Arc<AtomicUsize>| {
        let asked = Arc::clone(asked);
        move || {
            asked.fetch_add(1, Ordering::SeqCst);
            vec![seed]
        }
    };
    let sd = Shutdown::new();
    assert_eq!(DNSSEEDS_DELAY_FEW_PEERS, Duration::from_secs(11));
    assert_eq!(DNSSEEDS_DELAY_MANY_PEERS, Duration::from_secs(300));

    // Empty book: no wait.
    let t0 = tokio::time::Instant::now();
    let got = dns_seeds_when_needed(0, || 0, &sd, resolver(&asked)).await;
    assert_eq!(got, Some(vec![seed]));
    assert_eq!(t0.elapsed(), Duration::ZERO);
    assert_eq!(asked.swap(0, Ordering::SeqCst), 1);

    // Known book with two outbound peers up: the seeds are not asked.
    let t0 = tokio::time::Instant::now();
    let got = dns_seeds_when_needed(50, || 2, &sd, resolver(&asked)).await;
    assert_eq!(got, None);
    assert_eq!(t0.elapsed(), DNSSEEDS_DELAY_FEW_PEERS);
    assert_eq!(asked.load(Ordering::SeqCst), 0);

    // Known book, one peer up: the seeds are asked after the wait.
    let t0 = tokio::time::Instant::now();
    let got = dns_seeds_when_needed(50, || 1, &sd, resolver(&asked)).await;
    assert_eq!(got, Some(vec![seed]));
    assert_eq!(t0.elapsed(), DNSSEEDS_DELAY_FEW_PEERS);
    assert_eq!(asked.swap(0, Ordering::SeqCst), 1);

    // A large book waits longer and stops at the first check with peers up.
    let t0 = tokio::time::Instant::now();
    let up_at = t0 + 2 * DNSSEEDS_DELAY_FEW_PEERS;
    let outbound = move || usize::from(tokio::time::Instant::now() >= up_at) * 2;
    let got = dns_seeds_when_needed(
        DNSSEEDS_DELAY_PEER_THRESHOLD,
        outbound,
        &sd,
        resolver(&asked),
    )
    .await;
    assert_eq!(got, None);
    assert_eq!(t0.elapsed(), 2 * DNSSEEDS_DELAY_FEW_PEERS);
    assert_eq!(asked.load(Ordering::SeqCst), 0);

    let t0 = tokio::time::Instant::now();
    let got =
        dns_seeds_when_needed(DNSSEEDS_DELAY_PEER_THRESHOLD, || 0, &sd, resolver(&asked)).await;
    assert_eq!(got, Some(vec![seed]));
    assert_eq!(t0.elapsed(), DNSSEEDS_DELAY_MANY_PEERS);
    assert_eq!(asked.swap(0, Ordering::SeqCst), 1);

    // Shutdown during the wait: nothing is asked.
    sd.request();
    let got = dns_seeds_when_needed(50, || 0, &sd, resolver(&asked)).await;
    assert_eq!(got, None);
    assert_eq!(asked.load(Ordering::SeqCst), 0);
}

/// `--esplora-max-inflight` reaches the listener: with a limit of one, a
/// request held in its handler makes the next request wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_esplora_applies_max_inflight() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_esplora::server::EsploraListen;
    use rbitcoin_net::{ChainHub, MempoolHub};
    use rbitcoin_primitives::Network;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let dir = scratch_dir("esplora-max-inflight");
    let hub = Arc::new(ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        ChainParams::regtest(),
        Milestone::NONE,
    ));
    let mp = MempoolHub::open(dir.join("mempool"), Arc::clone(&hub.query)).unwrap();
    // The stalled request takes the slot, then waits on the one store
    // permit held here. A stalled body would not: it is read first.
    hub.query.set_api_read_budget(1);
    let store = hub
        .query
        .api_read_budget()
        .acquire(rbitcoin_query::ApiSurface::Rpc)
        .await;
    let shutdown = Shutdown::new();
    let handles = start_esplora_if_ready(
        true,
        Some(EsploraListen::Tcp("127.0.0.1:0".parse().unwrap())),
        Network::Regtest,
        None,
        1,
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
        rbitcoin_esplora::ESPLORA_REPLY_BYTES,
        &shutdown,
        Arc::clone(&hub),
        &mp,
    )
    .await
    .unwrap();
    let addr = handles[0].local_addr;
    let admit = Arc::clone(&handles[0].admit);

    let get = |addr| async move {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /blocks/tip/height HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut out = Vec::new();
        s.read_to_end(&mut out).await.unwrap();
        out
    };
    let mut stall = TcpStream::connect(addr).await.unwrap();
    stall
        .write_all(b"GET /blocks HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    // The stall may not hold the slot yet. Wait until this GET is counted
    // as waiting, and retry if it was served before the slot filled.
    let mut waiting = None;
    for _ in 0..20 {
        let before = admit.waiting();
        let g = tokio::spawn(get(addr));
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let notified = admit.notified();
            if !g.is_finished() && admit.waiting() > before {
                waiting = Some(g);
                break;
            }
            if g.is_finished() {
                break;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "a limit of one did not queue the request");
            if tokio::time::timeout(left, notified).await.is_err() {
                panic!("a limit of one did not queue the request");
            }
        }
        if waiting.is_some() {
            break;
        }
    }
    let waiting = waiting.expect("a limit of one makes the second request wait");
    drop(store);
    let out = tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the freed slot serves the waiting GET")
        .unwrap();
    assert!(
        out.starts_with(b"HTTP/1.1 "),
        "{}",
        String::from_utf8_lossy(&out)
    );
    for h in handles {
        h.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn electrum_stays_unbound_until_sh_tip_and_not_shutting_down() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_net::{ChainHub, MempoolHub};
    use std::sync::atomic::AtomicU8;

    let dir = scratch_dir("electrum-sh-tip-gate");
    let hub = ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        ChainParams::regtest(),
        Milestone::NONE,
    );
    let mp = MempoolHub::open(dir.join("mempool"), Arc::clone(&hub.query)).unwrap();
    let addr = Some("127.0.0.1:0".parse().unwrap());
    let listen = Arc::new(AtomicU8::new(0));
    let params = ChainParams::regtest();

    let shutdown = Shutdown::new();
    let (handles, bridge, _) = start_electrum_if_ready(
        false,
        addr,
        0,
        1,
        1,
        Duration::from_secs(60),
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        &shutdown,
        &hub,
        &params,
        &mp,
        &listen,
    )
    .await
    .unwrap();
    assert!(handles.is_empty());
    assert!(bridge.is_none());

    let shutdown = Shutdown::new();
    shutdown.request();
    let (handles, bridge, _) = start_electrum_if_ready(
        true,
        addr,
        0,
        1,
        1,
        Duration::from_secs(60),
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        &shutdown,
        &hub,
        &params,
        &mp,
        &listen,
    )
    .await
    .unwrap();
    assert!(handles.is_empty());
    assert!(bridge.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

/// `--esplora-reply-bytes` is the budget the listener serves under.
#[tokio::test]
async fn esplora_serves_under_the_reply_bytes_it_was_given() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_esplora::server::EsploraListen;
    use rbitcoin_net::{ChainHub, MempoolHub};
    use rbitcoin_primitives::Network;

    let dir = scratch_dir("esplora-reply-bytes");
    let hub = Arc::new(ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        ChainParams::regtest(),
        Milestone::NONE,
    ));
    let mp = MempoolHub::open(dir.join("mempool"), Arc::clone(&hub.query)).unwrap();
    let shutdown = Shutdown::new();
    let budget = rbitcoin_esplora::ESPLORA_REPLY_BYTES / 4 + 3;
    let handles = start_esplora_if_ready(
        true,
        Some(EsploraListen::Tcp("127.0.0.1:0".parse().unwrap())),
        Network::Regtest,
        None,
        1,
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
        budget,
        &shutdown,
        Arc::clone(&hub),
        &mp,
    )
    .await
    .unwrap();
    assert_eq!(handles.len(), 1);
    assert_eq!(handles[0].reply_bytes.available(), budget);
    for h in handles {
        h.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn esplora_stays_unbound_until_sh_tip_and_not_shutting_down() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_esplora::server::EsploraListen;
    use rbitcoin_net::{ChainHub, MempoolHub};
    use rbitcoin_primitives::Network;

    let dir = scratch_dir("esplora-sh-tip-gate");
    let hub = Arc::new(ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        ChainParams::regtest(),
        Milestone::NONE,
    ));
    let mp = MempoolHub::open(dir.join("mempool"), Arc::clone(&hub.query)).unwrap();
    let listen = Some(EsploraListen::Tcp("127.0.0.1:0".parse().unwrap()));

    let shutdown = Shutdown::new();
    let handles = start_esplora_if_ready(
        false,
        listen.clone(),
        Network::Regtest,
        None,
        1,
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
        rbitcoin_esplora::ESPLORA_REPLY_BYTES,
        &shutdown,
        Arc::clone(&hub),
        &mp,
    )
    .await
    .unwrap();
    assert!(handles.is_empty());

    let shutdown = Shutdown::new();
    shutdown.request();
    let handles = start_esplora_if_ready(
        true,
        listen,
        Network::Regtest,
        None,
        1,
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
        rbitcoin_esplora::ESPLORA_REPLY_BYTES,
        &shutdown,
        Arc::clone(&hub),
        &mp,
    )
    .await
    .unwrap();
    assert!(handles.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

fn dial_sockets(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<rbitcoin_net::DialRequest>,
) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    while let Ok(req) = rx.try_recv() {
        assert_eq!(req.typ, PeerConnType::OutboundFullRelay);
        match req.target {
            rbitcoin_net::DialTarget::Socket(addr) => out.push(addr),
            other => panic!("expected a socket dial, got {other}"),
        }
    }
    out
}

fn book_of(addrs: &[SocketAddr]) -> Arc<std::sync::Mutex<AddrMan>> {
    let mut book = AddrMan::new();
    for addr in addrs {
        book.add(*addr);
    }
    Arc::new(std::sync::Mutex::new(book))
}

/// A live inbound (or any non-quota session) on the first book row must not
/// consume the only open outbound slot forever.
#[test]
fn refill_skips_an_address_that_is_already_live() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let taken: SocketAddr = "45.1.0.1:18444".parse().unwrap();
    let next: SocketAddr = "45.2.0.1:18444".parse().unwrap();
    let later: SocketAddr = "45.3.0.1:18444".parse().unwrap();
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NONE,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&taken, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&taken, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: String::new(),
        start_height: 0,
        relay: false,
    };
    let _inbound = peers.register(taken, taken, &ver, true, PeerConnType::Inbound);
    let shared = book_of(&[taken, next, later]);
    let cfg = NodeConfig::default();
    refill_outbound_full_relay(&cfg, &peers, &shared, 1);
    let got = dial_sockets(&mut rx);
    assert_eq!(
        got,
        vec![next],
        "the live inbound address must not be the only candidate for the open slot"
    );
}

fn version_for(addr: SocketAddr) -> bitcoin::p2p::message_network::VersionMessage {
    bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NONE,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: String::new(),
        start_height: 0,
        relay: false,
    }
}

/// Eclipse F2: a book whose rows sit in two /16s filled all sixteen
/// outbound slots with them. Core opens one automatic outbound per /16 and
/// leaves the other slots empty.
#[test]
fn refill_opens_one_outbound_per_slash16() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let mut rows = Vec::new();
    for host in 1..=8u8 {
        rows.push(SocketAddr::from(([44, 1, 0, host], 18444)));
        rows.push(SocketAddr::from(([44, 2, 0, host], 18444)));
    }
    let shared = book_of(&rows);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
    // Hold the requests: each keeps its dial in flight until dropped.
    let held: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    let dialed: Vec<String> = held.iter().map(|r| r.target.to_string()).collect();
    assert_eq!(dialed, vec![rows[0].to_string(), rows[1].to_string()]);
    // An in-flight dial holds its /16: the next pass adds none.
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
    assert!(dial_sockets(&mut rx).is_empty());
    drop(held);
}

/// Core counts manual, full-relay and block-relay peers toward the group
/// rule, and not inbound peers, which anyone can open.
#[test]
fn refill_group_is_held_by_manual_not_inbound() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let inbound: SocketAddr = "45.1.0.1:18444".parse().unwrap();
    let manual: SocketAddr = "45.2.0.1:18444".parse().unwrap();
    let _in = peers.register(
        inbound,
        inbound,
        &version_for(inbound),
        true,
        PeerConnType::Inbound,
    );
    let _manual = peers.register(
        manual,
        manual,
        &version_for(manual),
        false,
        PeerConnType::Manual,
    );
    let beside_inbound: SocketAddr = "45.1.0.2:18444".parse().unwrap();
    let beside_manual: SocketAddr = "45.2.0.2:18444".parse().unwrap();
    let shared = book_of(&[beside_manual, beside_inbound]);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 4);
    assert_eq!(dial_sockets(&mut rx), vec![beside_inbound]);
}

/// The stale-tip replacement is an automatic outbound too: it never shares a
/// /16 with a live outbound peer, the evicted one included (Core opens its
/// extra outbound while every peer is still connected).
#[test]
fn stale_rotation_replacement_skips_occupied_groups() {
    let peers = rbitcoin_net::PeerHub::new();
    let a: SocketAddr = "45.1.0.1:8333".parse().unwrap();
    let b: SocketAddr = "45.2.0.1:8333".parse().unwrap();
    let evicted = peers.register(
        a,
        a,
        &version_for(a),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let _b = peers.register(
        b,
        b,
        &version_for(b),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let shared = book_of(&[
        "45.2.0.2:8333".parse().unwrap(),
        "45.1.0.2:8333".parse().unwrap(),
    ]);
    assert!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2).is_empty(),
        "every book row shares a /16 with a live outbound peer"
    );
    let free: SocketAddr = "45.3.0.1:8333".parse().unwrap();
    shared.lock().unwrap().add(free);
    assert_eq!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2),
        vec![rbitcoin_net::NetAddr::Ip(free)]
    );
}

/// A manually banned candidate is no replacement: rotation runs the
/// eviction before the dial, so a banned-only book must leave the
/// current peer in place, and an eligible row behind the banned one
/// is picked instead of being crowded out by it.
#[test]
fn stale_rotation_replacement_skips_banned_candidates() {
    let peers = rbitcoin_net::PeerHub::new();
    let a: SocketAddr = "45.1.0.1:8333".parse().unwrap();
    let evicted = peers.register(
        a,
        a,
        &version_for(a),
        false,
        PeerConnType::OutboundFullRelay,
    );
    let banned: SocketAddr = "45.3.0.1:8333".parse().unwrap();
    let shared = book_of(&[banned]);
    let target = rbitcoin_net::ban::parse_ban_target("45.3.0.1").unwrap();
    peers
        .ban_add(target, peers.now_secs() + 3600, false)
        .unwrap();
    assert!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2).is_empty(),
        "the only candidate is banned, so the current peer stays"
    );
    let free: SocketAddr = "45.4.0.1:8333".parse().unwrap();
    shared.lock().unwrap().add(free);
    assert_eq!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2),
        vec![rbitcoin_net::NetAddr::Ip(free)],
        "the eligible row behind the banned one is the replacement"
    );
}

fn onion_book(
    clearnet: &[SocketAddr],
    onion: rbitcoin_net::NetAddr,
) -> Arc<std::sync::Mutex<AddrMan>> {
    let mut book = AddrMan::new();
    book.set_onion_reachable(true);
    for addr in clearnet {
        book.add(*addr);
    }
    book.add_addr(onion);
    Arc::new(std::sync::Mutex::new(book))
}

fn dial_strings(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<rbitcoin_net::DialRequest>,
) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(req) = rx.try_recv() {
        assert_eq!(req.typ, PeerConnType::OutboundFullRelay);
        out.push(req.target.to_string());
    }
    out
}

/// With 15 live IPv4 peers, the last normal slot goes to the missing onion
/// network rather than another IPv4 peer, replacing the lost onion (#1511).
#[test]
fn single_slot_refill_replaces_a_lost_onion_peer() {
    let (peers, rows) = diversity_table();
    peers.unregister(rows[15].id);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    let a: SocketAddr = "46.6.0.1:8333".parse().unwrap();
    let b: SocketAddr = "46.7.0.1:8333".parse().unwrap();
    let shared = onion_book(&[a, b], onion);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
    assert_eq!(
        dial_strings(&mut rx),
        vec![onion.to_string()],
        "with no live overlay outbound, one open slot goes to the onion row"
    );
}

/// With an outbound onion peer already live, a one-slot refill stays on
/// clearnet.
#[test]
fn single_slot_refill_stays_clearnet_while_an_onion_peer_is_live() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let live: rbitcoin_net::NetAddr =
        "vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd.onion:8333"
            .parse()
            .unwrap();
    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    let placeholder: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NONE,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&placeholder, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&placeholder, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: String::new(),
        start_height: 0,
        relay: false,
    };
    let _live = peers.register_net(
        placeholder,
        live,
        placeholder,
        &ver,
        false,
        PeerConnType::OutboundFullRelay,
    );
    let a: SocketAddr = "45.6.0.1:8333".parse().unwrap();
    let shared = onion_book(&[a], onion);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 2);
    assert_eq!(
        dial_strings(&mut rx),
        vec![a.to_string()],
        "a live onion outbound keeps the single slot on clearnet"
    );
}

/// Tor and inbound I2P must not satisfy the automatic I2P objective.
#[test]
fn refill_gives_i2p_its_own_network_opportunity() {
    use rbitcoin_net::NetAddr;
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let sock: SocketAddr = "45.6.0.1:8333".parse().unwrap();
    let tor = NetAddr::Onion {
        pk: [51; 32],
        port: 8333,
    };
    let incoming = NetAddr::I2p {
        dest: [52; 32],
        port: 0,
    };
    let i2p = NetAddr::I2p {
        dest: [53; 32],
        port: 0,
    };
    peers.register(
        sock,
        sock,
        &version_for(sock),
        false,
        PeerConnType::OutboundFullRelay,
    );
    peers.register_net(
        sock,
        tor,
        sock,
        &version_for(sock),
        false,
        PeerConnType::OutboundFullRelay,
    );
    peers.register_net(
        sock,
        incoming,
        sock,
        &version_for(sock),
        true,
        PeerConnType::Inbound,
    );
    let shared = book_of(&["45.7.0.1:8333".parse().unwrap()]);
    {
        let mut book = shared.lock().unwrap();
        book.set_i2p_reachable(true);
        book.add_addr(i2p);
    }
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    let held = rx
        .try_recv()
        .expect("missing I2P must receive the free slot");
    assert_eq!(held.target.to_string(), i2p.to_string());
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    assert!(rx.try_recv().is_err(), "pending I2P owns its slot");
    drop(held);

    let manual = peers.register_net(
        sock,
        i2p,
        sock,
        &version_for(sock),
        false,
        PeerConnType::Manual,
    );
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    assert_eq!(dial_strings(&mut rx), vec!["45.7.0.1:8333"]);
    peers.unregister(manual.id);
    {
        let mut book = shared.lock().unwrap();
        book.set_only_net(vec![rbitcoin_net::OnlyNet::Ipv4]);
    }
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    assert_eq!(dial_strings(&mut rx), vec!["45.7.0.1:8333"]);
}

/// Stale rotation picks its replacement before it disconnects the evicted
/// peer. When that peer is the only onion session, the replacement may be
/// an overlay row, and the evicted onion is not dialed again.
#[test]
fn stale_rotation_replaces_the_only_onion_peer_with_an_overlay() {
    let peers = rbitcoin_net::PeerHub::new();
    let live: rbitcoin_net::NetAddr =
        "vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd.onion:8333"
            .parse()
            .unwrap();
    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    let placeholder: SocketAddr = "0.0.0.0:8333".parse().unwrap();
    let clear: SocketAddr = "45.8.0.1:8333".parse().unwrap();
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NONE,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&placeholder, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&placeholder, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: String::new(),
        start_height: 0,
        relay: false,
    };
    let evicted = peers.register_net(
        placeholder,
        live,
        placeholder,
        &ver,
        false,
        PeerConnType::OutboundFullRelay,
    );
    let _clear = peers.register(clear, clear, &ver, false, PeerConnType::OutboundFullRelay);
    let mut book = AddrMan::new();
    book.set_onion_reachable(true);
    book.add("45.9.0.1:8333".parse().unwrap());
    book.add_addr(live);
    book.add_addr(onion);
    let shared = Arc::new(std::sync::Mutex::new(book));
    assert_eq!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2),
        vec![onion],
        "evicting the only onion peer frees the overlay slot, not its address"
    );
}

/// `--trusted` sets noban. Stale rotation still skips that hub. The book
/// fill does not: an empty noban hub dials up to `--max-outbound`, and a
/// hub already at the cap does not queue another wave.
#[test]
fn trusted_noban_fills_to_max_outbound_and_stops() {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    peers.set_noban(true);
    let a: SocketAddr = "45.4.0.1:18444".parse().unwrap();
    let b: SocketAddr = "45.5.0.1:18444".parse().unwrap();
    let shared = book_of(&[a, b]);
    let cfg = NodeConfig::default();
    refill_outbound_full_relay(&cfg, &peers, &shared, 2);
    let got = dial_sockets(&mut rx);
    assert_eq!(got.len(), 2, "--trusted must still dial the book");

    drop(got);
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NONE,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&a, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&a, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: String::new(),
        start_height: 0,
        relay: false,
    };
    let _a = peers.register(a, a, &ver, false, PeerConnType::OutboundFullRelay);
    let _b = peers.register(b, b, &ver, false, PeerConnType::OutboundFullRelay);
    refill_outbound_full_relay(&cfg, &peers, &shared, 2);
    assert!(
        dial_sockets(&mut rx).is_empty(),
        "a noban hub already at --max-outbound must not queue another wave"
    );
}

/// Publishing the listener file wakes a waiter that is already parked.
#[tokio::test]
async fn publish_listener_addr_wakes_the_waiter() {
    tokio::time::pause();
    let dir = std::env::temp_dir().join(format!("rbitcoin-listener-wake-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let dir_wait = dir.clone();
    let wait = tokio::spawn(async move {
        wait_published_listener(&dir_wait, "rpc", Duration::from_secs(2)).await
    });
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    let addr: SocketAddr = "127.0.0.1:18444".parse().unwrap();
    publish_listener_addr(&dir, "rpc", addr);
    tokio::task::yield_now().await;
    let got = tokio::time::timeout(Duration::ZERO, wait).await;
    tokio::time::resume();
    let got = got
        .expect("publish left the waiter on the file poll")
        .expect("waiter");
    assert_eq!(got, addr);
    let _ = std::fs::remove_dir_all(&dir);
}

fn plant_regtest_genesis(dir: &std::path::Path) {
    let cfg = tiny_regtest(dir);
    let q = Query::open_or_create_layout(cfg.store_layout()).unwrap();
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    rbitcoin_query::accept_and_connect_block(
        &q,
        &params,
        rbitcoin_primitives::Height::GENESIS,
        &genesis,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
}

fn quiet_run(dir: &std::path::Path, network: rbitcoin_primitives::Network) -> NodeConfig {
    let mut cfg = NodeConfig::default()
        .with_datadir(dir)
        .with_network(network)
        .with_tiny_heads();
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(0);
    cfg
}

/// No block 0 yet: mainnet still starts.
#[tokio::test]
async fn empty_datadir_opens_on_mainnet() {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-empty-main-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = quiet_run(&dir, rbitcoin_primitives::Network::Mainnet);
    tokio::time::timeout(Duration::from_secs(60), run_p2p(cfg))
        .await
        .expect("empty datadir must open")
        .expect("empty datadir must open");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The stored genesis matches the started chain.
#[tokio::test]
async fn matching_regtest_datadir_opens() {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-match-regtest-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    plant_regtest_genesis(&dir);
    let cfg = quiet_run(&dir, rbitcoin_primitives::Network::Regtest);
    tokio::time::timeout(Duration::from_secs(60), run_p2p(cfg))
        .await
        .expect("matching network must open")
        .expect("matching network must open");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A regtest genesis opened as mainnet stops before peers, the peers file,
/// and RPC.
#[tokio::test]
async fn regtest_datadir_refuses_mainnet_before_peers_and_rpc() {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-wrong-net-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    plant_regtest_genesis(&dir);
    let p2p_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let rpc_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let p2p = p2p_l.local_addr().unwrap();
    let rpc = rpc_l.local_addr().unwrap();
    drop(p2p_l);
    drop(rpc_l);
    let mut cfg = NodeConfig::default()
        .with_datadir(&dir)
        .with_network(rbitcoin_primitives::Network::Mainnet)
        .with_tiny_heads()
        .with_p2p_listen(p2p);
    cfg.rpc.listen = Some(rpc);
    cfg.rpc.socket = true;
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(0);
    let err = tokio::time::timeout(Duration::from_secs(60), run_p2p(cfg))
        .await
        .expect("wrong datadir must refuse before the run cap")
        .expect_err("wrong datadir must refuse");
    let msg = err.to_string();
    assert!(msg.contains("Wrong datadir for network"), "{msg}");
    let stored = rbitcoin_consensus::ChainParams::regtest()
        .genesis_hash
        .to_string();
    assert!(msg.contains(&stored), "{msg}");
    assert!(!dir.join("peers").exists(), "peers file written");
    assert!(!dir.join("rpc.sock").exists(), "rpc socket created");
    assert!(!dir.join("rpc.token").exists(), "rpc token created");
    assert!(
        std::net::TcpStream::connect_timeout(&p2p, Duration::from_millis(200)).is_err(),
        "p2p accepted a connection"
    );
    assert!(
        std::net::TcpStream::connect_timeout(&rpc, Duration::from_millis(200)).is_err(),
        "rpc accepted a connection"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn tiny_signet(dir: &std::path::Path, challenge: Option<&str>) -> NodeConfig {
    let mut cfg = NodeConfig::default()
        .with_datadir(dir)
        .with_network(rbitcoin_primitives::Network::Signet)
        .with_tiny_heads();
    cfg.signet_challenge =
        challenge.map(|c| rbitcoin_node::config::parse_signet_challenge(c).unwrap());
    cfg
}

fn open_and_close(cfg: NodeConfig) -> Result<(), rbitcoin_node::NodeError> {
    run_node(cfg)?.shutdown()
}

/// Every signet shares one genesis, so only the recorded message start tells
/// two signets' datadirs apart.
#[test]
fn datadir_reopens_under_the_signet_it_was_created_for() {
    let dir = scratch_dir("net-same");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("same challenge reopens");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn datadir_refuses_a_different_signet_challenge() {
    let dir = scratch_dir("net-other");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    let err = open_and_close(tiny_signet(&dir, Some("52"))).unwrap_err();
    let started = rbitcoin_consensus::signet_magic(
        rbitcoin_node::config::parse_signet_challenge("52")
            .unwrap()
            .as_script(),
    );
    let stored = rbitcoin_consensus::signet_magic(
        rbitcoin_node::config::parse_signet_challenge("51")
            .unwrap()
            .as_script(),
    );
    let text = err.to_string();
    assert!(text.contains("Wrong datadir for network?"), "{text}");
    assert!(
        text.contains(&format!(
            "stored network signet {}",
            bitcoin::p2p::Magic::from_bytes(stored)
        )),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "started network signet {}",
            bitcoin::p2p::Magic::from_bytes(started)
        )),
        "{text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn datadir_refuses_a_custom_challenge_after_the_default_signet() {
    let dir = scratch_dir("net-default");
    open_and_close(tiny_signet(&dir, None)).expect("default signet opens");
    let err = open_and_close(tiny_signet(&dir, Some("51"))).unwrap_err();
    assert!(
        err.to_string().contains("stored network signet 0a03cf40"),
        "{err}"
    );
    let err = open_and_close(tiny_signet(&dir, Some(""))).unwrap_err();
    assert!(
        err.to_string().contains("Wrong datadir for network?"),
        "{err}"
    );
    open_and_close(tiny_signet(&dir, None)).expect("default signet reopens");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A datadir from before the marker has no record of its network. The node
/// adopts the started one, says so, and refuses a different one afterwards.
#[test]
fn datadir_without_a_marker_adopts_the_started_network() {
    let dir = scratch_dir("net-legacy");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    std::fs::remove_file(dir.join(NETWORK_MARKER)).expect("marker written on create");
    rbitcoin_log::capture_logs(true);
    let reopened = open_and_close(tiny_signet(&dir, Some("51")));
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    reopened.expect("legacy datadir opens");
    assert!(
        lines
            .iter()
            .any(|(_, l)| l.contains("no network marker") && l.contains("adopting signet")),
        "no adopt line in {lines:?}"
    );
    assert!(open_and_close(tiny_signet(&dir, Some("52"))).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A refused start leaves no marker, so the datadir still opens on its own
/// network.
#[test]
fn foreign_genesis_refusal_does_not_adopt_the_started_network() {
    let dir = scratch_dir("net-no-adopt");
    plant_regtest_genesis(&dir);
    let mainnet = tiny_regtest(&dir).with_network(rbitcoin_primitives::Network::Mainnet);
    assert!(open_and_close(mainnet).is_err());
    assert!(!dir.join(NETWORK_MARKER).exists());
    open_and_close(tiny_regtest(&dir)).expect("regtest datadir still opens");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every signet shares one genesis, so a datadir from before the marker
/// takes whichever challenge its first start passes. The other one is then
/// refused, including the challenge the datadir was really made for.
#[test]
fn legacy_signet_datadir_adopts_the_first_challenge_it_is_started_with() {
    let dir = scratch_dir("net-legacy-first");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    std::fs::remove_file(dir.join(NETWORK_MARKER)).expect("marker written on create");
    open_and_close(tiny_signet(&dir, Some("52"))).expect("legacy datadir adopts 52");
    let err = open_and_close(tiny_signet(&dir, Some("51"))).unwrap_err();
    assert!(
        err.to_string().contains("Wrong datadir for network?"),
        "{err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A torn marker write leaves an empty file. That adopts, like a missing
/// marker, instead of locking the datadir out on every later start.
#[test]
fn empty_marker_adopts_the_started_network() {
    let dir = scratch_dir("net-empty");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    std::fs::write(dir.join(NETWORK_MARKER), "").unwrap();
    rbitcoin_log::capture_logs(true);
    let reopened = open_and_close(tiny_signet(&dir, Some("51")));
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    reopened.expect("empty marker adopts");
    assert!(
        lines.iter().any(|(_, l)| l.contains("adopting signet")),
        "no adopt line in {lines:?}"
    );
    assert!(open_and_close(tiny_signet(&dir, Some("52"))).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The marker write is synced: the datadir entry for the renamed file is
/// fsynced before the store opens for work.
#[cfg(all(unix, debug_assertions))]
#[test]
fn marker_write_syncs_the_datadir() {
    let dir = scratch_dir("net-sync");
    rbitcoin_store::file::arm_fsync_dir_trace();
    let opened = open_and_close(tiny_signet(&dir, Some("51")));
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    opened.expect("first open");
    assert!(synced.contains(&dir), "datadir not fsynced: {synced:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A symlinked temp file is not followed: its target keeps its bytes.
#[cfg(unix)]
#[test]
fn marker_write_does_not_follow_a_temp_symlink() {
    let dir = scratch_dir("net-tmp-link");
    let victim = dir.join("victim");
    std::fs::write(&victim, "keep me\n").unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    std::os::unix::fs::symlink(&victim, dir.join(format!("{NETWORK_MARKER}.tmp"))).unwrap();
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "keep me\n");
    assert!(!std::fs::symlink_metadata(dir.join(NETWORK_MARKER))
        .unwrap()
        .file_type()
        .is_symlink());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A huge or symlinked marker is refused without loading it into the error.
#[cfg(unix)]
#[test]
fn oversized_or_symlinked_marker_refuses_with_a_short_error() {
    let dir = scratch_dir("net-huge");
    open_and_close(tiny_signet(&dir, Some("51"))).expect("first open");
    let huge = "x".repeat(1 << 20);
    std::fs::write(dir.join(NETWORK_MARKER), &huge).unwrap();
    let err = open_and_close(tiny_signet(&dir, Some("51"))).unwrap_err();
    assert!(
        err.to_string().len() < 512,
        "error carries the file: {} bytes",
        err.to_string().len()
    );
    assert!(err.to_string().contains("longer than 64 bytes"), "{err}");

    std::fs::write(dir.join(NETWORK_MARKER), "x".repeat(64)).unwrap();
    let err = open_and_close(tiny_signet(&dir, Some("51"))).unwrap_err();
    assert!(
        !err.to_string().contains("longer than 64 bytes"),
        "64 bytes is a wrong network, not an oversized marker: {err}"
    );
    std::fs::write(dir.join(NETWORK_MARKER), "x".repeat(65)).unwrap();
    let err = open_and_close(tiny_signet(&dir, Some("51"))).unwrap_err();
    assert!(err.to_string().contains("longer than 64 bytes"), "{err}");

    let target = dir.join("elsewhere");
    std::fs::write(&target, &huge).unwrap();
    std::fs::remove_file(dir.join(NETWORK_MARKER)).unwrap();
    std::os::unix::fs::symlink(&target, dir.join(NETWORK_MARKER)).unwrap();
    let err = open_and_close(tiny_signet(&dir, Some("51"))).unwrap_err();
    assert!(
        err.to_string().len() < 512,
        "error carries the file: {} bytes",
        err.to_string().len()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A failed Class A sync stops the node with an error, so it exits
/// non-zero instead of failing every later block. `run_p2p` takes its
/// shutdown from [`node_shutdown`].
#[tokio::test]
async fn class_a_sync_failure_stops_the_node() {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-class-a-stop-{n}"));
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let shutdown = node_shutdown(&q);
    let spent = q.store().txs.spent.body.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(spent, 1);
    assert!(q.store().txs.sync_class_a_data().is_err());
    rbitcoin_store::io_handle::disarm_sync(spent);
    assert!(
        shutdown.requested(),
        "a failed Class A sync left the node running"
    );
    assert!(shutdown.result().is_err(), "the stop must exit non-zero");
    let _ = std::fs::remove_dir_all(&dir);
}

fn diversity_table() -> (
    Arc<rbitcoin_net::PeerHub>,
    Vec<Arc<rbitcoin_net::peers::LivePeer>>,
) {
    let peers = rbitcoin_net::PeerHub::new();
    peers.set_mock_now(1_700_000_000);
    let mut rows = Vec::new();
    for i in 1..=15 {
        let addr: SocketAddr = format!("45.{i}.0.1:8333").parse().unwrap();
        rows.push(peers.register(
            addr,
            addr,
            &version_for(addr),
            false,
            PeerConnType::OutboundFullRelay,
        ));
    }
    let sock = "0.0.0.0:8333".parse().unwrap();
    rows.push(peers.register_net(
        sock,
        rbitcoin_net::NetAddr::Onion {
            pk: [51; 32],
            port: 8333,
        },
        sock,
        &version_for(sock),
        false,
        PeerConnType::OutboundFullRelay,
    ));
    (peers, rows)
}

/// With one free slot, missing IPv6, onion and I2P each get an opportunity.
/// Both refill and stale rotation use the shipped selector.
#[test]
fn single_slot_refill_and_stale_rotation_offer_all_missing_networks() {
    use rbitcoin_net::{NetAddr, OnlyNet};
    use std::collections::HashSet;
    let mut observed = Vec::new();
    for stale in [false, true] {
        let (peers, rows) = diversity_table();
        peers.unregister(rows[15].id);
        if stale {
            let addr = "45.16.0.1:8333".parse().unwrap();
            peers.register(
                addr,
                addr,
                &version_for(addr),
                false,
                PeerConnType::OutboundFullRelay,
            );
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        let shared = book_of(&["[2606:4700::1111]:8333".parse().unwrap()]);
        {
            let mut book = shared.lock().unwrap();
            book.set_i2p_reachable(true);
            book.set_onion_reachable(true);
            // Same family order and count as fixed seeds, with every
            // selected failure kept on cooldown rather than sleeping.
            for onion in [false, true] {
                for i in 0..512u16 {
                    let mut key = [64; 32];
                    key[..2].copy_from_slice(&i.to_le_bytes());
                    book.add_addr(if onion {
                        NetAddr::Onion {
                            pk: key,
                            port: 8333,
                        }
                    } else {
                        NetAddr::I2p { dest: key, port: 0 }
                    });
                }
            }
        }
        let mut seen = HashSet::new();
        for _ in 0..128 {
            let (picked, held) = if stale {
                let picked = stale_follow_replacement(&peers, &shared, rows[0].id, 16);
                assert_eq!(picked.len(), 1);
                (picked[0], None)
            } else {
                refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
                let held = rx.try_recv().expect("one free slot must be filled");
                let pending = peers.in_flight_nets();
                assert_eq!(pending.len(), 1);
                (pending[0], Some(held))
            };
            seen.insert(OnlyNet::of(picked));
            let mut book = shared.lock().unwrap();
            book.note_attempt_addr(picked);
            book.note_connect_failed_addr(picked, false);
            drop(book);
            drop(held);
        }
        observed.push((stale, seen));
    }
    for (stale, seen) in &observed {
        assert_eq!(
            seen,
            &HashSet::from([OnlyNet::Ipv6, OnlyNet::Onion, OnlyNet::I2p]),
            "stale={stale}: all missing networks need an opportunity; observed={observed:?}"
        );
    }
}

/// A dial remains capacity-owned while another thread registers its row.
/// Both pre-verack and completed handoffs run against the shipped refill.
#[test]
fn diversity_capacity_survives_concurrent_registration() {
    use rbitcoin_net::NetAddr;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{mpsc, Barrier};

    for completed in [true, false] {
        let (peers, rows) = diversity_table();
        for p in &rows {
            p.inflight.lock().unwrap().push(1);
        }
        let i2p = NetAddr::I2p {
            dest: [61; 32],
            port: 0,
        };
        let ipv6: NetAddr = "[2606:4700::1111]:8333".parse().unwrap();
        let shared = book_of(&[]);
        shared.lock().unwrap().add_addr(ipv6);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        let cfg = NodeConfig::default();
        refill_outbound_full_relay(&cfg, &peers, &shared, 16);
        let start = Arc::new(Barrier::new(2));
        let registered = Arc::new(Barrier::new(2));
        let cleaned = Arc::new(Barrier::new(2));
        let extra_id = Arc::new(AtomicU64::new(0));
        let (handoff_tx, handoff_rx) = mpsc::channel::<rbitcoin_net::DialRequest>();
        let worker = {
            let peers = Arc::clone(&peers);
            let start = Arc::clone(&start);
            let registered = Arc::clone(&registered);
            let cleaned = Arc::clone(&cleaned);
            let extra_id = Arc::clone(&extra_id);
            std::thread::spawn(move || {
                while let Ok(request) = handoff_rx.recv() {
                    start.wait();
                    let sock = "0.0.0.0:8333".parse().unwrap();
                    let extra = peers.register_connecting_net(
                        sock,
                        i2p,
                        sock,
                        false,
                        PeerConnType::OutboundFullRelay,
                    );
                    extra_id.store(extra.id, Ordering::Relaxed);
                    let held = if completed {
                        peers.register_handshaken_net(
                            &extra,
                            rbitcoin_net::peers::PeerEndpoint {
                                addr: sock,
                                net: i2p,
                                addrbind: NetAddr::Ip(sock),
                            },
                            &version_for(sock),
                            PeerConnType::OutboundFullRelay,
                            std::sync::Arc::default(),
                        );
                        drop(request);
                        None
                    } else {
                        Some(request)
                    };
                    registered.wait();
                    drop(held);
                    cleaned.wait();
                }
            })
        };
        let mut violation = None;
        for iteration in 0..10_000 {
            assert!(peers.dial_once(i2p, PeerConnType::OutboundFullRelay));
            handoff_tx.send(rx.try_recv().unwrap()).unwrap();
            peers.set_mock_now(peers.now_secs() + 86_400);
            start.wait();
            refill_outbound_full_relay(&cfg, &peers, &shared, 16);
            registered.wait();
            let second = rx.try_recv().ok();
            let occupancy =
                peers.live_outbound_full_relay_nets().len() + usize::from(second.is_some());
            if occupancy > 17 {
                violation = Some((iteration, occupancy));
            }
            peers.unregister(extra_id.load(Ordering::Relaxed));
            drop(second);
            cleaned.wait();
            if violation.is_some() {
                break;
            }
        }
        drop(handoff_tx);
        worker.join().unwrap();
        assert_eq!(
            violation, None,
            "completed={completed}: registration granted a second extra"
        );

        peers.set_mock_now(peers.now_secs() + 86_400);
        refill_outbound_full_relay(&cfg, &peers, &shared, 16);
        assert_eq!(
            rx.try_recv().unwrap().target.to_string(),
            ipv6.to_string(),
            "a released allowance must still permit a real probe"
        );
    }
}

/// The shipped refill pass must create room by connecting first. Held setup,
/// failed setup and a held Bitcoin handshake each leave the old table intact.
#[test]
fn full_table_diversity_connects_before_pruning_and_bounds_attempts() {
    use rbitcoin_net::NetAddr;
    use std::sync::atomic::Ordering;
    let (peers, rows) = diversity_table();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let shared = book_of(&[]);
    let cfg = NodeConfig::default();
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(rx.try_recv().is_err());
    let invalid_port = NetAddr::I2p {
        dest: [50; 32],
        port: 8333,
    };
    {
        let mut book = shared.lock().unwrap();
        book.set_i2p_reachable(true);
        book.add_addr(invalid_port);
    }
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(
        rx.try_recv().is_err(),
        "a maintenance probe must skip an I2P port rejected by SAM"
    );
    // Addresses learned after every normal slot is occupied still get a probe.
    let failed = NetAddr::I2p {
        dest: [52; 32],
        port: 0,
    };
    {
        let mut book = shared.lock().unwrap();
        book.set_i2p_reachable(true);
        book.add_addr(failed);
    }
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    let held = rx
        .try_recv()
        .expect("full healthy table must try missing I2P");
    assert_eq!(held.target.to_string(), failed.to_string());
    let stale_candidate = "46.1.0.1:8333".parse().unwrap();
    let stale_book = book_of(&[stale_candidate]);
    assert!(
        stale_follow_replacement(&peers, &stale_book, rows[0].id, 16).is_empty(),
        "stale rotation shares the temporary allowance"
    );
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(
        rx.try_recv().is_err(),
        "one held setup owns the temporary allowance"
    );
    assert!(rows.iter().all(|p| !p.stop.load(Ordering::Relaxed)));
    drop(held);
    assert!(
        peers.in_flight_nets().is_empty(),
        "cancellation releases the dial guard"
    );
    assert_eq!(
        stale_follow_replacement(&peers, &stale_book, rows[0].id, 16),
        vec![NetAddr::from_socket(stale_candidate)],
        "releasing the allowance permits the otherwise eligible stale replacement"
    );
    shared
        .lock()
        .unwrap()
        .note_connect_failed_addr(failed, false);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(rx.try_recv().is_err(), "failure does not bypass pacing");

    let recovered = NetAddr::I2p {
        dest: [53; 32],
        port: 0,
    };
    shared.lock().unwrap().add_addr(recovered);
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    let held = rx
        .try_recv()
        .expect("a later eligible I2P candidate gets a retry");
    assert_eq!(held.target.to_string(), recovered.to_string());
    let sock = "0.0.0.0:8333".parse().unwrap();
    let extra = peers.register_connecting_net(
        sock,
        recovered,
        sock,
        false,
        PeerConnType::OutboundFullRelay,
    );
    peers.set_mock_now(peers.now_secs() + 31);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(
        rows.iter().all(|p| !p.stop.load(Ordering::Relaxed)),
        "setup is not a successful surplus"
    );
    assert!(rx.try_recv().is_err());
    peers.disconnect_id(extra.id);
    drop(held);
    assert!(
        rows.iter().all(|p| !p.stop.load(Ordering::Relaxed)),
        "a failed Bitcoin handshake leaves healthy peers connected"
    );
    assert!(peers.in_flight_nets().is_empty());
    let accepted = NetAddr::I2p {
        dest: [58; 32],
        port: 0,
    };
    shared.lock().unwrap().add_addr(accepted);
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    let held = rx.try_recv().expect("a later probe may succeed");
    assert_eq!(held.target.to_string(), accepted.to_string());
    let extra =
        peers.register_connecting_net(sock, accepted, sock, false, PeerConnType::OutboundFullRelay);
    extra.mark_handshake_complete();
    peers.set_mock_now(peers.now_secs() + 45);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(
        rows[14].stop.load(Ordering::Relaxed),
        "newest tied redundant IPv4 loses"
    );
    assert!(!rows[15].stop.load(Ordering::Relaxed), "sole onion stays");
    assert!(!extra.stop.load(Ordering::Relaxed), "sole I2P stays");
    assert_eq!(
        rows.iter()
            .filter(|p| p.stop.load(Ordering::Relaxed))
            .count(),
        1
    );
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    assert!(
        rx.try_recv().is_err(),
        "a departing row still occupies the hard bound"
    );
    drop(held);
    peers.unregister(rows[14].id);
    assert_eq!(peers.live_outbound_full_relay_nets().len(), 16);
}

/// Representation is about outbound full-relay/manual destination identities,
/// not inbound or block-only service, and permissions still gate the probe.
#[test]
fn diversity_representation_permissions_and_small_budgets() {
    use rbitcoin_net::{NetAddr, OnlyNet};
    for typ in [
        PeerConnType::Inbound,
        PeerConnType::BlockRelay,
        PeerConnType::AddrFetch,
        PeerConnType::Feeler,
        PeerConnType::Manual,
    ] {
        let (peers, _) = diversity_table();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        let sock = "0.0.0.0:8333".parse().unwrap();
        let other = NetAddr::I2p {
            dest: [54; 32],
            port: 0,
        };
        peers.register_net(
            sock,
            other,
            sock,
            &version_for(sock),
            typ == PeerConnType::Inbound,
            typ,
        );
        let candidate = NetAddr::I2p {
            dest: [55; 32],
            port: 0,
        };
        let shared = book_of(&[]);
        let cfg = NodeConfig::default();
        {
            let mut book = shared.lock().unwrap();
            book.set_i2p_reachable(true);
            book.add_addr(candidate);
        }
        refill_outbound_full_relay(&cfg, &peers, &shared, 16);
        peers.set_mock_now(peers.now_secs() + 86_400);
        refill_outbound_full_relay(&cfg, &peers, &shared, 16);
        assert_eq!(
            rx.try_recv().is_ok(),
            typ != PeerConnType::Manual,
            "{typ:?}"
        );
    }
    for mode in [
        "only-net",
        "unreachable",
        "small",
        "connect",
        "trust",
        "noban",
        "recent",
        "incompatible",
    ] {
        let (peers, rows) = diversity_table();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        let candidate = NetAddr::I2p {
            dest: [56; 32],
            port: 0,
        };
        let shared = book_of(&[]);
        let mut cfg = NodeConfig::default();
        {
            let mut book = shared.lock().unwrap();
            book.set_i2p_reachable(true);
            book.add_addr(candidate);
            match mode {
                "only-net" => book.set_only_net(vec![OnlyNet::Ipv4, OnlyNet::Onion]),
                "unreachable" => book.set_i2p_reachable(false),
                "recent" => book.note_attempt_addr(candidate),
                "incompatible" => book.note_connect_failed_addr(candidate, true),
                _ => {}
            }
        }
        match mode {
            "connect" => cfg.listen.connect.push(rows[0].net),
            "trust" => cfg.trust_peer = Some(rows[0].net),
            "noban" => peers.set_noban(true),
            "small" => peers.unregister(rows[0].id),
            _ => {}
        }
        let target = if mode == "small" { 15 } else { 16 };
        refill_outbound_full_relay(&cfg, &peers, &shared, target);
        peers.set_mock_now(peers.now_secs() + 86_400);
        refill_outbound_full_relay(&cfg, &peers, &shared, target);
        assert!(rx.try_recv().is_err(), "{mode} must not create an extra");
        assert!(
            rows.iter()
                .all(|p| !p.stop.load(std::sync::atomic::Ordering::Relaxed)),
            "{mode}"
        );
    }
}

/// Neighboring victim protections for the surplus reached by the full-table
/// journey. An unsafe best-ranked victim defers pruning rather than taking
/// the second-best peer; other protected classes are never candidates.
#[test]
fn diversity_pruning_protects_networks_sync_age_and_downloads() {
    use bitcoin::hashes::Hash;
    use rbitcoin_net::NetAddr;
    use std::sync::atomic::Ordering;
    for protection in [
        "sole-networks",
        "manual",
        "headers",
        "young",
        "download",
        "inflight",
        "useful",
    ] {
        let (peers, rows) = diversity_table();
        let shared = book_of(&[]);
        let cfg = NodeConfig::default();
        let sock = "0.0.0.0:8333".parse().unwrap();
        let i2p = NetAddr::I2p {
            dest: [57; 32],
            port: 0,
        };
        let extra = peers.register_net(
            sock,
            i2p,
            sock,
            &version_for(sock),
            false,
            PeerConnType::OutboundFullRelay,
        );
        // Make IPv6 and CJDNS sole representatives, too.
        for (index, net) in [(12, "[2606:4700::1111]:8333"), (13, "[fc00::1234]:8333")] {
            peers.unregister(rows[index].id);
            let addr: NetAddr = net.parse().unwrap();
            peers.register_net(
                sock,
                addr,
                sock,
                &version_for(sock),
                false,
                PeerConnType::OutboundFullRelay,
            );
        }
        refill_outbound_full_relay(&cfg, &peers, &shared, 16);
        peers.set_mock_now(peers.now_secs() + 86_400);
        let best = &rows[14];
        match protection {
            "headers" => {
                best.sync_started.store(true, Ordering::Relaxed);
                best.note_awaiting_headers();
            }
            "young" => best
                .conntime
                .store(peers.now_secs() - 30, Ordering::Relaxed),
            "download" => {
                best.note_blocks_requested(&[bitcoin::BlockHash::from_byte_array([1; 32])])
            }
            "inflight" => best.inflight.lock().unwrap().push(1),
            "useful" => best.note_last_block_announcement(),
            "manual" => {
                peers.unregister(best.id);
                peers.register_net(
                    sock,
                    best.net,
                    sock,
                    &version_for(sock),
                    false,
                    PeerConnType::Manual,
                );
                // Restore a successful surplus using a redundant IPv4, so the
                // manual peer's low announcement score is still challenged.
                let a: SocketAddr = "45.99.0.1:8333".parse().unwrap();
                let replacement = peers.register(
                    a,
                    a,
                    &version_for(a),
                    false,
                    PeerConnType::OutboundFullRelay,
                );
                replacement
                    .conntime
                    .store(peers.now_secs() - 100, Ordering::Relaxed);
            }
            _ => {}
        }
        refill_outbound_full_relay(&cfg, &peers, &shared, 16);
        let stopped: Vec<_> = peers
            .live_peers()
            .into_iter()
            .filter(|p| p.stop.load(Ordering::Relaxed))
            .collect();
        if ["young", "download", "inflight"].contains(&protection) {
            assert!(
                stopped.is_empty(),
                "{protection}: defer the unsafe best-ranked victim"
            );
            best.conntime
                .store(peers.now_secs() - 31, Ordering::Relaxed);
            best.end_block_download();
            best.inflight.lock().unwrap().clear();
            peers.set_mock_now(peers.now_secs() + 45);
            refill_outbound_full_relay(&cfg, &peers, &shared, 16);
            assert!(
                best.stop.load(Ordering::Relaxed),
                "{protection}: prune after protection ends"
            );
        } else {
            assert_eq!(stopped.len(), 1, "{protection}");
            if ["headers", "useful"].contains(&protection) {
                assert_eq!(
                    stopped[0].id, rows[11].id,
                    "{protection}: preserve useful/sync peer"
                );
            }
        }
        assert!(
            !extra.stop.load(Ordering::Relaxed),
            "{protection}: sole I2P stays"
        );
        assert!(
            !rows[15].stop.load(Ordering::Relaxed),
            "{protection}: sole onion stays"
        );
        assert!(
            peers
                .live_peers()
                .iter()
                .filter(|p| matches!(p.net, NetAddr::Cjdns { .. })
                    || p.net.network_label() == "ipv6"
                    || p.conn_type == PeerConnType::Manual)
                .all(|p| !p.stop.load(Ordering::Relaxed)),
            "{protection}: sole IPv6/CJDNS and manual peers stay"
        );
    }
}

async fn http_get_body(addr: SocketAddr, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    tokio::time::timeout(Duration::from_secs(10), async {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();
        text.split_once("\r\n\r\n")
            .map(|(_, body)| body.to_string())
            .unwrap_or(text)
    })
    .await
    .unwrap_or_else(|_| panic!("HTTP GET {path} to {addr} timed out"))
}

async fn rpc_post(addr: SocketAddr, token: &str, body: &str) -> serde_json::Value {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    tokio::time::timeout(Duration::from_secs(10), async {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        s.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw);
        let (_, payload) = text.split_once("\r\n\r\n").expect("http response");
        serde_json::from_str(payload).expect("jsonrpc body")
    })
    .await
    .unwrap_or_else(|_| panic!("RPC POST to {addr} timed out: {body}"))
}

/// A node entering tip-follow below `--min-chain-work` keeps Electrum and
/// Esplora unbound (with `--sh-index` off or on), then binds both automatically
/// once new blocks raise tip work to the floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_p2p_defers_wallet_listeners_until_tip_meets_min_chain_work() {
    use bitcoin::hashes::{sha256, Hash};
    use rbitcoin_esplora::server::EsploraListen;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;

    let electrum_sh = rbitcoin_electrum::electrum_scripthash_hex(&[0x51]);
    let esplora_sh = rbitcoin_primitives::hex_encode(sha256::Hash::hash(&[0x51]).as_byte_array());
    for shindex in [false, true] {
        let dir = scratch_dir(&format!("wallet-minwork-sh-{shindex}"));
        plant_regtest_genesis(&dir);
        let mut floor = [0u8; 32];
        floor[31] = 8;

        let mut cfg = tiny_regtest(&dir);
        cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
        cfg.listen.use_seeds = false;
        cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
        cfg.listen.electrum = Some("127.0.0.1:0".parse().unwrap());
        cfg.listen.esplora = Some(EsploraListen::Tcp("127.0.0.1:0".parse().unwrap()));
        cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
        cfg.shindex = shindex;
        cfg.minimum_chain_work = Some(floor);

        let task = tokio::spawn(run_p2p(cfg));
        let health = wait_published_listener(&dir, "health", Duration::from_secs(15)).await;
        let rpc = wait_published_listener(&dir, "rpc", Duration::from_secs(15)).await;
        let token = std::fs::read_to_string(dir.join("rpc.token"))
            .unwrap()
            .trim()
            .to_string();

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let body = http_get_body(health, "/progress").await;
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            if v["phase"].as_str() == Some("following") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "shindex={shindex}: node never reached following phase: {v}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let _ = rpc_post(
            rpc,
            &token,
            r#"{"id":1,"method":"generatetodescriptor","params":[2,"raw(51)"]}"#,
        )
        .await;
        if shindex {
            let deadline = Instant::now() + Duration::from_secs(15);
            loop {
                let idx = rpc_post(
                    rpc,
                    &token,
                    r#"{"id":20,"method":"getindexinfo","params":[]}"#,
                )
                .await;
                if idx["result"]["scripthashindex"]["synced"].as_bool() == Some(true)
                    && idx["result"]["scripthashindex"]["best_block_height"].as_u64() == Some(2)
                {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "scripthashindex never synced to height 2: {idx}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        // Let at least two 50 ms tip-follow wakes run after tip 2 + SH sync so
        // an ungated deferred bind would have bound before the negative check.
        tokio::time::sleep(Duration::from_millis(120)).await;
        let info = rpc_post(
            rpc,
            &token,
            r#"{"id":2,"method":"getblockchaininfo","params":[]}"#,
        )
        .await;
        assert_eq!(info["result"]["blocks"].as_u64(), Some(2));
        assert_eq!(info["result"]["initialblockdownload"].as_bool(), Some(true));
        let readyz_below = http_get_body(health, "/readyz").await;
        assert!(
            readyz_below.contains("initial block download"),
            "shindex={shindex}: /readyz should report initial block download below min-chain-work: {readyz_below}"
        );
        assert!(
            !dir.join("run/electrum.addr").exists(),
            "shindex={shindex}: electrum bound while tip work (6) is below --min-chain-work (8)"
        );
        assert!(
            !dir.join("run/esplora.addr").exists(),
            "shindex={shindex}: esplora bound while tip work (6) is below --min-chain-work (8)"
        );

        let _ = rpc_post(
            rpc,
            &token,
            r#"{"id":3,"method":"generatetodescriptor","params":[1,"raw(51)"]}"#,
        )
        .await;
        let electrum = wait_published_listener(&dir, "electrum", Duration::from_secs(15)).await;
        let esplora = wait_published_listener(&dir, "esplora", Duration::from_secs(15)).await;

        let mut el = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(electrum))
            .await
            .expect("electrum connect timed out")
            .unwrap();
        el.write_all(br#"{"id":1,"method":"server.version","params":["wallet-gate","1.4"]}"#)
            .await
            .unwrap();
        el.write_all(b"\n").await.unwrap();
        let mut line = String::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            BufReader::new(&mut el).read_line(&mut line),
        )
        .await
        .expect("electrum server.version timed out")
        .unwrap();
        let el_reply: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert!(
            el_reply["result"].is_array(),
            "shindex={shindex}: electrum server.version failed: {el_reply}"
        );

        let tip_body = http_get_body(esplora, "/blocks/tip/height").await;
        assert_eq!(
            tip_body.trim(),
            "3",
            "shindex={shindex}: esplora tip height mismatch"
        );
        if shindex {
            let hist_req = format!(
                "{{\"id\":2,\"method\":\"blockchain.scripthash.get_history\",\"params\":[\"{electrum_sh}\"]}}\n"
            );
            el.write_all(hist_req.as_bytes()).await.unwrap();
            let mut hist_line = String::new();
            tokio::time::timeout(
                Duration::from_secs(10),
                BufReader::new(&mut el).read_line(&mut hist_line),
            )
            .await
            .expect("electrum get_history timed out")
            .unwrap();
            let hist_reply: serde_json::Value = serde_json::from_str(&hist_line).unwrap();
            assert_eq!(
                hist_reply["result"].as_array().map(Vec::len),
                Some(3),
                "electrum scripthash history must cover all 3 confirmed blocks once bound: {hist_reply}"
            );
            let sh_body = http_get_body(esplora, &format!("/scripthash/{esplora_sh}")).await;
            let stats: serde_json::Value = serde_json::from_str(&sh_body).unwrap();
            assert_eq!(
                stats["chain_stats"]["tx_count"].as_u64(),
                Some(3),
                "esplora scripthash stats must cover all 3 confirmed blocks once bound: {stats}"
            );
        }

        let _ = rpc_post(rpc, &token, r#"{"id":4,"method":"stop","params":[]}"#).await;
        tokio::time::timeout(Duration::from_secs(15), task)
            .await
            .expect("run_p2p stop timeout")
            .expect("run_p2p join")
            .expect("run_p2p exit ok");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// SIGTERM cancels a deferred wallet I2P `STREAM FORWARD` setup that blocks on
/// a stalled SAM bridge after tip work crosses `--min-chain-work`, and local
/// Electrum and Esplora listeners bind and publish before that forward runs.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_ends_deferred_wallet_i2p_forward() {
    use rbitcoin_esplora::server::EsploraListen;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    if let Ok(raw_dir) = std::env::var("RBTC_TEST_I2P_WAIT_DIR") {
        let dir = std::path::PathBuf::from(raw_dir);
        let sam: SocketAddr = std::env::var("RBTC_TEST_I2P_WAIT_SAM")
            .expect("sam addr")
            .parse()
            .expect("sam addr");
        let mut floor = [0u8; 32];
        floor[31] = 8;
        let mut cfg = tiny_regtest(&dir);
        cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
        cfg.listen.use_seeds = false;
        cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
        cfg.listen.electrum = Some("127.0.0.1:0".parse().unwrap());
        cfg.listen.esplora = Some(EsploraListen::Tcp("127.0.0.1:0".parse().unwrap()));
        cfg.electrum_i2p = true;
        cfg.listen.i2p_sam = Some(sam);
        cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
        cfg.shindex = false;
        cfg.minimum_chain_work = Some(floor);
        run_p2p(cfg)
            .await
            .expect("SIGTERM during deferred wallet I2P setup");
        return;
    }

    let dir = scratch_dir("sigterm-deferred-wallet-i2p");
    plant_regtest_genesis(&dir);
    let sam_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sam_addr = sam_listener.local_addr().unwrap();
    let (forward_tx, mut forward_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let sam_task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        while let Ok((stream, _)) = sam_listener.accept().await {
            let tx = forward_tx.clone();
            conns.spawn(async move {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    if line.starts_with("HELLO VERSION") {
                        let _ = reader
                            .get_mut()
                            .write_all(b"HELLO REPLY RESULT=OK VERSION=3.1\n")
                            .await;
                    } else if line.starts_with("SESSION CREATE") {
                        let _ = reader
                            .get_mut()
                            .write_all(b"SESSION STATUS RESULT=OK DESTINATION=TESTDEST\n")
                            .await;
                        std::future::pending::<()>().await;
                    } else if line.starts_with("STREAM FORWARD") {
                        let _ = tx.send(line.trim().to_string());
                        std::future::pending::<()>().await;
                    }
                    line.clear();
                }
            });
        }
    });

    struct ChildGuard {
        child: Option<std::process::Child>,
        sam_task: tokio::task::JoinHandle<()>,
        dir: std::path::PathBuf,
    }
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
            self.sam_task.abort();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    let child = std::process::Command::new(std::env::current_exe().expect("test exe"))
        .env("RBTC_TEST_I2P_WAIT_DIR", &dir)
        .env("RBTC_TEST_I2P_WAIT_SAM", sam_addr.to_string())
        .arg("--exact")
        .arg("run::sigterm_ends_deferred_wallet_i2p_forward")
        .arg("--test-threads=1")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn child");
    let mut guard = ChildGuard {
        child: Some(child),
        sam_task,
        dir: dir.clone(),
    };

    let health = wait_published_listener(&dir, "health", Duration::from_secs(15)).await;
    let rpc = wait_published_listener(&dir, "rpc", Duration::from_secs(15)).await;
    let token = std::fs::read_to_string(dir.join("rpc.token"))
        .unwrap()
        .trim()
        .to_string();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let body = http_get_body(health, "/progress").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        if v["phase"].as_str() == Some("following") {
            break;
        }
        assert!(Instant::now() < deadline, "never entered following: {v}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let _ = rpc_post(
        rpc,
        &token,
        r#"{"id":1,"method":"generatetodescriptor","params":[3,"raw(51)"]}"#,
    )
    .await;
    let forward_cmd = tokio::time::timeout(Duration::from_secs(10), forward_rx.recv())
        .await
        .expect("deferred wallet I2P forward must send STREAM FORWARD once min-chain-work is met")
        .expect("SAM mock channel open");
    assert!(
        dir.join("run/electrum.addr").exists(),
        "electrum listener must publish before awaiting wallet I2P forwarding"
    );
    assert!(
        dir.join("run/esplora.addr").exists(),
        "esplora listener must bind and publish before awaiting electrum I2P forwarding"
    );
    let electrum_addr: SocketAddr = std::fs::read_to_string(dir.join("run/electrum.addr"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        forward_cmd.contains(&format!("PORT={}", electrum_addr.port())),
        "STREAM FORWARD must target the published electrum port: {forward_cmd}"
    );

    let child = guard.child.as_mut().expect("child still running");
    // SAFETY: `child` is the node process spawned above with SIGTERM installed.
    let rc = unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    assert_eq!(rc, 0, "SIGTERM kill");
    let signalled = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            break status;
        }
        assert!(
            signalled.elapsed() <= Duration::from_secs(3),
            "SIGTERM did not cancel deferred wallet I2P SAM setup"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    guard.child = None;
    drop(guard);
    assert!(
        status.success(),
        "SIGTERM during deferred wallet I2P forward must exit cleanly: {status}"
    );
}

#[test]
fn sh_spend_thread_scans_once_then_backfills_until_stopped() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-scan");
    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let mut config = NodeConfig::default();
    assert!(
        spawn_sh_spend_scan(&q, &config, &stop).is_none(),
        "no flag, no thread"
    );
    config.sh_spend_index = true;
    q.set_sh_index_enabled(true);
    q.set_sh_indexed_through_height(None);
    q.set_sh_spend_index(true).unwrap();
    let waiting = spawn_sh_spend_scan(&q, &config, &stop).expect("the flag starts the scan");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    waiting.join().unwrap();
    assert!(
        !q.sh_spend.snapshot().unwrap().scan_done,
        "no watermark yet: the scan waits, and a stop ends the wait"
    );
    stop.store(false, std::sync::atomic::Ordering::SeqCst);
    let scan = spawn_sh_spend_scan(&q, &config, &stop).expect("the flag starts the scan");
    // Two of the thread's 500 ms polls: it still waits for a watermark.
    std::thread::sleep(Duration::from_millis(1100));
    assert!(!scan.is_finished(), "the scan waits for a watermark");
    q.set_sh_indexed_through_height(Some(0));
    let t0 = std::time::Instant::now();
    while !q.sh_spend.snapshot().expect("on").scan_done {
        assert!(t0.elapsed() < Duration::from_secs(30), "the scan ends");
        std::thread::sleep(Duration::from_millis(10));
    }
    // After the scan the thread runs backfill rounds until the stop.
    std::thread::sleep(Duration::from_millis(600));
    assert!(!scan.is_finished(), "the backfill keeps the thread");
    // Between rounds the thread keeps the progress beat in the wait phase:
    // a wait line now falls inside the ten minutes of its own.
    use rbitcoin_query::sh_spend_index::{ShSpendPhase, ShSpendPosition};
    let wait = |phase| ShSpendPosition {
        phase,
        at_bytes: None,
        read_bytes: None,
        scan: None,
    };
    let now = std::time::Instant::now();
    assert_eq!(q.sh_spend_progress(wait(ShSpendPhase::Wait), now), None);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    scan.join().unwrap();
    let keys = q.sh_spend.snapshot().expect("on");
    assert!(keys.scan_done && keys.keys.is_empty(), "{keys:?}");
    // A start after the scan goes straight to the backfill rounds.
    stop.store(false, std::sync::atomic::Ordering::SeqCst);
    let again = spawn_sh_spend_scan(&q, &config, &stop)
        .expect("after the scan the flag starts the backfill thread");
    std::thread::sleep(Duration::from_millis(600));
    assert!(!again.is_finished(), "the backfill keeps the thread");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    again.join().unwrap();
    assert_eq!(q.sh_spend.snapshot().expect("on"), keys, "no second scan");
    drop(q);
    drop(dir);
}

/// `--sh-unspent` starts one seeder thread, none without it. The thread
/// takes each queued script off the queue and ends at the stop.
#[test]
fn sh_unspent_seeder_runs_only_with_the_flag_and_drains_the_queue() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-unspent-seed");
    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let mut config = NodeConfig::default();
    assert!(
        spawn_sh_unspent_seeder(&q, &config, &stop).is_none(),
        "no flag, no thread"
    );
    config.sh_unspent = true;
    let seeder = spawn_sh_unspent_seeder(&q, &config, &stop).expect("the flag starts the seeder");
    assert_eq!(seeder.thread().name(), Some("sh-unspent-seed"));
    for i in 0..3u8 {
        assert!(q.sh_unspent.queue_seed(&[i; 32]));
    }
    let t0 = Instant::now();
    while q.sh_unspent.seeds_pending() > 0 {
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "the seeder drains the queue"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !seeder.is_finished(),
        "the seeder waits for the next script"
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    seeder.join().unwrap();
    drop(q);
    drop(dir);
}

/// `--sh-totals` starts one seeder thread, none without it. The thread
/// takes each queued script off the queue and ends at the stop.
#[test]
fn sh_totals_seeder_runs_only_with_the_flag_and_drains_the_queue() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-totals-seed");
    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let mut config = NodeConfig::default();
    assert!(
        spawn_sh_totals_seeder(&q, &config, &stop).is_none(),
        "no flag, no thread"
    );
    config.sh_totals = true;
    let seeder = spawn_sh_totals_seeder(&q, &config, &stop).expect("the flag starts the seeder");
    for i in 0..3u8 {
        assert!(q.sh_totals.queue_seed(&[i; 32]));
    }
    let t0 = Instant::now();
    while q.sh_totals.seeds_pending() > 0 {
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "the seeder drains the queue"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !seeder.is_finished(),
        "the seeder waits for the next script"
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    seeder.join().unwrap();
    drop(q);
    drop(dir);
}

/// `--sh-totals`: with nothing queued the seeder thread seeds every
/// tracked script above `--max-sh-creates` on its own, and the kept totals
/// equal the uncapped join.
#[test]
fn sh_totals_seeder_seeds_tracked_scripts_unasked() {
    use rbitcoin_query::testutil::{fixture_header, fixture_pay, FixtureChain};
    use rbitcoin_query::ScriptHashChainStats;
    const PAID: &[u8] = &[0x52];
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-totals-pass");
    let mut prev: Option<(rbitcoin_primitives::Fk, [u8; 32])> = None;
    for h in 0..=3u32 {
        let paid: &[u8] = if h == 0 { &[0x53] } else { PAID };
        let txs = vec![fixture_pay(70_000 + h, paid)];
        let header = fixture_header(
            h,
            0,
            prev.map_or(rbitcoin_primitives::Fk::NULL, |p| p.0),
            prev.map(|p| p.1),
            &txs,
        );
        let fk = q
            .connect_block(rbitcoin_primitives::Height(h), &header, &txs)
            .unwrap();
        prev = Some((fk, header.hash));
    }
    q.set_max_sh_creates(2);
    q.set_sh_spend_index(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    q.sh_spend_activate(Default::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    let sh = rbitcoin_store::script_hash(PAID);
    assert_eq!(q.sh_spend.history_complete(&sh), Some(true), "tracked");
    q.set_sh_totals(true);
    let q = Arc::new(q);
    let mut config = NodeConfig::default();
    config.sh_totals = true;
    let seeder = spawn_sh_totals_seeder(&q, &config, &stop).expect("the flag starts the seeder");
    let t0 = Instant::now();
    let kept = loop {
        if let Some(kept) = q.sh_totals.snapshot().records.get(&sh).cloned() {
            break kept;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "the seeder seeds unasked"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(q.sh_totals.seeds_pending(), 0, "nothing was queued");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    seeder.join().unwrap();
    q.set_sh_totals(false);
    q.set_max_sh_creates(0);
    let joined: ScriptHashChainStats = q.scripthash_chain_stats(&sh).unwrap();
    assert_eq!(kept, joined);
    assert_eq!((joined.funded_txo_count, joined.funded_txo_sum), (3, 3));
    drop(q);
    drop(dir);
}

#[test]
fn the_outputs_probe_runs_with_its_flag_after_the_backfill_probes() {
    use rbitcoin_query::sh_spend_backfill::ShSpendProbe;
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-outputs-probe");
    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let mut config = NodeConfig::default();
    config.sh_outputs_probe = true;
    let lines = spawn_sh_spend_probes(&q, &config, &stop)
        .expect("the outputs probe flag starts the thread")
        .join()
        .unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with(
            "sh-outputs probe: done cap=10000 last_fk=0 creates=0 outputs=0 entries=0 extra=0 "
        ),
        "{}",
        lines[0]
    );
    config
        .sh_spend_backfill_probes
        .push(ShSpendProbe::first(1, 5));
    let lines = spawn_sh_spend_probes(&q, &config, &stop)
        .expect("both flags start the thread")
        .join()
        .unwrap();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(
        lines[0].starts_with("sh-spend-backfill probe: census "),
        "{}",
        lines[0]
    );
    assert!(
        lines[2].starts_with("sh-outputs probe: done "),
        "{}",
        lines[2]
    );
    drop(q);
    drop(dir);
}

#[test]
fn sh_spend_probes_run_only_with_the_flag() {
    use rbitcoin_query::sh_spend_backfill::ShSpendProbe;
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-probe");
    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let mut config = NodeConfig::default();
    assert!(
        spawn_sh_spend_probes(&q, &config, &stop).is_none(),
        "no probe flag, no thread"
    );
    config
        .sh_spend_backfill_probes
        .push(ShSpendProbe::first(1, 5));
    let lines = spawn_sh_spend_probes(&q, &config, &stop)
        .expect("a probe flag starts the thread")
        .join()
        .unwrap();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines[0].starts_with("sh-spend-backfill probe: census keys_above=0 min_creates=10000 "),
        "{}",
        lines[0]
    );
    assert_eq!(
        lines[1],
        "sh-spend-backfill probe 1:5 failed: rank 1 of 0 keys"
    );
    drop(q);
    drop(dir);
}

#[test]
fn trim_prealloc_at_tip_releases_slab_headroom() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("node-tip-trim").unwrap();
    let q = Query::open_or_create_tiny(dir.path().join("store")).unwrap();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let four = 4 * 1024 * 1024u64;
    hub.query
        .store()
        .txs
        .body
        .body
        .ensure_capacity_grow(four)
        .unwrap();
    trim_prealloc_at_tip(&hub, true);
    let len = std::fs::metadata(dir.path().join("store/txout.body"))
        .unwrap()
        .len();
    assert!(len < 64 * 1024, "txout.body not trimmed: {len}");
    // Second call with nothing to trim is a no-op.
    trim_prealloc_at_tip(&hub, true);
}
