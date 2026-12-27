use rbitcoin_net::send_queue::{PeerOutRx, Queued};
use rbitcoin_net::{AddrMan, Dialer, NetAddr, PeerConnType, TipEvent};
use rbitcoin_node::config::{parse_btc_to_sat, NodeConfig, NodeEnv};
use rbitcoin_node::run::*;
use rbitcoin_primitives::{Fk, Height, Network};
use rbitcoin_query::Query;
use rbitcoin_store::testutil::TempDir;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

fn tiny_regtest(dir: impl AsRef<Path>) -> NodeConfig {
    NodeConfig::default()
        .with_datadir(dir.as_ref())
        .with_network(Network::Regtest)
        .with_tiny_heads()
}

fn scratch(label: &str) -> TempDir {
    TempDir::labeled(label).unwrap()
}

fn headless_node_cfg(dir: &Path, network: Network) -> NodeConfig {
    let mut cfg = NodeConfig::default()
        .with_datadir(dir)
        .with_network(network)
        .with_tiny_heads();
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(0);
    cfg
}

fn capture_logs_during<R>(f: impl FnOnce() -> R) -> (R, Vec<(rbitcoin_log::Level, String)>) {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            rbitcoin_log::capture_logs(false);
        }
    }
    rbitcoin_log::capture_logs(true);
    let _guard = Guard;
    let out = f();
    let lines = rbitcoin_log::take_logs();
    (out, lines)
}

async fn primed_interval(d: Duration) -> tokio::time::Interval {
    let mut iv = tokio::time::interval(d);
    iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    iv.tick().await;
    iv
}

fn version_msg(addr: SocketAddr, relay: bool) -> bitcoin::p2p::message_network::VersionMessage {
    bitcoin::p2p::message_network::VersionMessage {
        version: bitcoin::p2p::PROTOCOL_VERSION,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        sender: bitcoin::p2p::Address::new(&addr, bitcoin::p2p::ServiceFlags::NONE),
        nonce: 0,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay,
    }
}

fn placeholder_sock() -> SocketAddr {
    "0.0.0.0:8333".parse().unwrap()
}

fn i2p_addr(tag: u8) -> NetAddr {
    NetAddr::I2p {
        dest: [tag; 32],
        port: 0,
    }
}

fn onion_addr(tag: u8) -> NetAddr {
    NetAddr::Onion {
        pk: [tag; 32],
        port: 8333,
    }
}

fn book_with(addrs: &[SocketAddr], onion: &[NetAddr], i2p: &[NetAddr]) -> Arc<Mutex<AddrMan>> {
    let mut book = AddrMan::new();
    if !onion.is_empty() {
        book.set_onion_reachable(true);
    }
    if !i2p.is_empty() {
        book.set_i2p_reachable(true);
    }
    for addr in addrs {
        book.add(*addr);
    }
    for addr in onion.iter().chain(i2p.iter()) {
        book.add_addr(*addr);
    }
    Arc::new(Mutex::new(book))
}

fn peer_hub_with_dialer() -> (
    Arc<rbitcoin_net::PeerHub>,
    tokio::sync::mpsc::UnboundedReceiver<rbitcoin_net::DialRequest>,
) {
    let peers = rbitcoin_net::PeerHub::new();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    (peers, rx)
}

fn register_peer(
    peers: &Arc<rbitcoin_net::PeerHub>,
    net: NetAddr,
    typ: PeerConnType,
) -> Arc<rbitcoin_net::LivePeer> {
    let sock = net.socket_addr().unwrap_or_else(placeholder_sock);
    peers.register_net(
        sock,
        net,
        sock,
        &version_msg(sock, false),
        typ == PeerConnType::Inbound,
        typ,
    )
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

fn diversity_hub() -> (
    Arc<rbitcoin_net::PeerHub>,
    Vec<Arc<rbitcoin_net::peers::LivePeer>>,
) {
    let peers = rbitcoin_net::PeerHub::new();
    peers.set_mock_now(1_700_000_000);
    let mut rows = Vec::new();
    for i in 1..=15 {
        let addr: SocketAddr = format!("45.{i}.0.1:8333").parse().unwrap();
        rows.push(register_peer(
            &peers,
            NetAddr::Ip(addr),
            PeerConnType::OutboundFullRelay,
        ));
    }
    rows.push(register_peer(
        &peers,
        onion_addr(51),
        PeerConnType::OutboundFullRelay,
    ));
    (peers, rows)
}

struct OutboundRegtestNode {
    _dir: TempDir,
    node: rbitcoin_net::P2PNode,
    mempool: Arc<rbitcoin_net::MempoolHub>,
    config: NodeConfig,
}

async fn outbound_regtest_node(label: &str, blocksonly: bool, fresh: bool) -> OutboundRegtestNode {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_net::{MempoolHub, P2PNode};

    let dir = scratch(label);
    let mut config = tiny_regtest(dir.path());
    config.mempool.blocksonly = blocksonly;
    let node = P2PNode::start_outbound_only(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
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
    let mempool = MempoolHub::open(dir.path().join("mempool"), Arc::clone(&node.query)).unwrap();
    assert!(
        node.hub.attach_mempool(Arc::clone(&mempool)).is_ok(),
        "mempool attaches once"
    );
    OutboundRegtestNode {
        _dir: dir,
        node,
        mempool,
        config,
    }
}

async fn accept_socks5_domain_connect(
    listener: tokio::net::TcpListener,
    require_auth: bool,
) -> (String, u16) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (mut socket, _) = listener.accept().await.unwrap();
    let mut greeting = [0; 2];
    socket.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting[0], 5);
    let mut methods = vec![0; greeting[1] as usize];
    socket.read_exact(&mut methods).await.unwrap();
    if require_auth {
        assert!(
            methods.contains(&2),
            "addrfetch uses isolated SOCKS credentials"
        );
    }
    if methods.contains(&2) {
        socket.write_all(&[5, 2]).await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), 1);
        let username_len = socket.read_u8().await.unwrap();
        let mut username = vec![0; username_len as usize];
        socket.read_exact(&mut username).await.unwrap();
        let password_len = socket.read_u8().await.unwrap();
        let mut password = vec![0; password_len as usize];
        socket.read_exact(&mut password).await.unwrap();
        if require_auth {
            assert!(!username.is_empty() && !password.is_empty());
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
    let port = socket.read_u16().await.unwrap();
    socket
        .write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    (String::from_utf8(host).unwrap(), port)
}

fn connect_coinbase_block0(q: &Query, txid_tag: u8, output_script: Vec<u8>) {
    use rbitcoin_query::testutil::{fixture_coinbase_tx, fixture_header, FixtureChain};

    let mut txid = [0u8; 32];
    txid[31] = txid_tag;
    let mut ta = fixture_coinbase_tx(txid, 1, vec![0x04, 1], 50_0000_0000, output_script);
    ta.inputs[0].witness = vec![vec![0x22]];
    let header = fixture_header(0, 0, Fk::NULL, None, std::slice::from_ref(&ta));
    q.connect_block(Height(0), &header, &[ta]).unwrap();
}

fn publish_empty_packed_sh_shard(q: &Query) {
    let bump = q.store().scripthash.alloc_bump();
    let session = q.store().scripthash.pack_shard_session(0).unwrap();
    let pack = session.finish_pack().unwrap();
    assert_eq!(pack.alloc.bump, bump);
    q.store().scripthash.publish_packed_shard(0, pack).unwrap();
}

fn open_signet_err(dir: &Path, challenge: Option<&str>) -> String {
    open_and_close(tiny_signet(dir, challenge))
        .unwrap_err()
        .to_string()
}

#[cfg(unix)]
struct TestChild {
    child: Option<std::process::Child>,
    rx: Option<std::sync::mpsc::Receiver<String>>,
}

#[cfg(unix)]
impl TestChild {
    fn spawn(test_name: &str, envs: &[(&str, &str)], pipe_output: bool) -> Self {
        let mut cmd = std::process::Command::new(std::env::current_exe().expect("test exe"));
        for (k, v) in envs {
            cmd.env(k, v);
        }
        cmd.arg("--exact").arg(test_name).arg("--test-threads=1");
        if pipe_output {
            cmd.stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
        } else {
            cmd.stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
        }
        let mut child = cmd.spawn().expect("spawn node");
        let rx = pipe_output.then(|| {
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
            rx
        });
        Self {
            child: Some(child),
            rx,
        }
    }

    fn try_wait(&mut self) -> Option<std::process::ExitStatus> {
        self.child.as_mut()?.try_wait().expect("try_wait")
    }

    fn signal_and_wait(
        &mut self,
        sig: libc::c_int,
        timeout: Duration,
        ctx: &str,
    ) -> (std::process::ExitStatus, Vec<String>) {
        let child = self.child.as_mut().expect("child still running");
        // SAFETY: `child` is the node process this test spawned with a handler
        // installed for `sig` (SIGTERM, SIGHUP, SIGUSR1, or SIGUSR2).
        let rc = unsafe { libc::kill(child.id() as i32, sig) };
        assert_eq!(rc, 0, "{ctx}: kill({sig})");
        let signalled = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            assert!(
                signalled.elapsed() <= timeout,
                "{ctx}: signal {sig} did not finish shutdown within {timeout:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        self.child = None;
        let out = self
            .rx
            .take()
            .map(|rx| rx.iter().collect())
            .unwrap_or_default();
        (status, out)
    }
}

#[cfg(unix)]
impl Drop for TestChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

async fn wait_node_following(health: SocketAddr, ctx: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let body = http_get_body(health, "/progress").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        if v["phase"].as_str() == Some("following") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{ctx}: node never reached following phase: {v}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn deferred_wallet_cfg(dir: &Path, shindex: bool) -> NodeConfig {
    let mut floor = [0u8; 32];
    floor[31] = 8;
    let mut cfg = tiny_regtest(dir);
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
    cfg.listen.electrum = Some("127.0.0.1:0".parse().unwrap());
    cfg.listen.esplora = Some(rbitcoin_esplora::server::EsploraListen::Tcp(
        "127.0.0.1:0".parse().unwrap(),
    ));
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    cfg.shindex = shindex;
    cfg.minimum_chain_work = Some(floor);
    cfg
}

async fn electrum_call(
    reader: &mut tokio::io::BufReader<tokio::net::TcpStream>,
    req: &str,
) -> serde_json::Value {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    reader.get_mut().write_all(req.as_bytes()).await.unwrap();
    reader.get_mut().write_all(b"\n").await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut line))
        .await
        .expect("electrum reply timed out")
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

/// Wallet listener gating, stale-follow headroom, and standing relay when
/// `--trust-peer` is combined with `--proxy`/`--onion`.
#[test]
fn wallet_listener_gates_stale_room_and_trust_proxy_relay() {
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

    let dir = scratch("shoff-listen");
    let q = Query::open_or_create_tiny(dir.path().join("store")).unwrap();
    let gates = enter_tip_mode(&q, None, false);
    assert!(gates.tip_follow_ready && gates.sh_tip_ready && !q.sh_index_enabled());

    for (outbound, max, want) in [
        (0, 16, false),
        (15, 16, false),
        (16, 16, true),
        (31, 16, true),
        (1, 1, true),
        (0, 1, false),
    ] {
        assert_eq!(
            stale_follow_needs_room(outbound, max),
            want,
            "{outbound}/{max}"
        );
    }

    let mut cfg = NodeConfig::default();
    assert!(!proxy_or_onion_without_trust(&cfg));
    let socks: SocketAddr = "127.0.0.1:9050".parse().unwrap();
    cfg.listen.proxy = Some(socks);
    assert!(proxy_or_onion_without_trust(&cfg));
    cfg.listen.proxy = None;
    cfg.listen.onion = Some(socks);
    assert!(proxy_or_onion_without_trust(&cfg));
    cfg.trust_peer = Some(NetAddr::Ip("192.0.2.1:8333".parse().unwrap()));
    assert!(!proxy_or_onion_without_trust(&cfg));
    cfg.listen.onion = None;
    cfg.listen.proxy = Some(socks);
    assert!(!proxy_or_onion_without_trust(&cfg));
}

#[test]
fn trust_peer_dials_only_that_peer() {
    use rbitcoin_node::cli::{operator_config_from_args, OperatorArgs};
    use rbitcoin_node::config::P2pListen;
    let dir = scratch("trust-dial");
    let addr = "192.0.2.1:8333";
    let cfg = match operator_config_from_args(
        [
            "rbitcoin-node",
            "--datadir",
            dir.path().to_str().unwrap(),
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
    assert!(!follow_dial_targets(None, &book, 8, &[]).is_empty());
    // Names that did not resolve leave no target, not the peers file.
    assert!(follow_dial_targets(Some(&[]), &book, 8, &[]).is_empty());
    let got = follow_dial_targets(Some(&cfg.listen.connect), &book, 8, &[]);
    assert_eq!(got, cfg.listen.connect);
    assert_eq!(got[0].to_string(), addr);
}

/// A `--connect` name is looked up again until it resolves. A start that
/// gives up without a peer, and a shutdown, end the wait with no address.
#[tokio::test]
async fn unresolved_connect_names_are_looked_up_again() {
    let n = outbound_regtest_node("connect-dns", false, false).await;
    let redial = rbitcoin_ibd::Peerless::Redial {
        cap: Duration::from_millis(5),
    };
    let found = NetAddr::Ip("198.51.100.7:18444".parse().unwrap());
    let lookups = std::cell::Cell::new(0);
    let sd = Shutdown::new();
    let resolve = || {
        lookups.set(lookups.get() + 1);
        std::future::ready(if lookups.get() == 3 {
            vec![found]
        } else {
            vec![]
        })
    };
    let got = await_connect_dns(&n.node.hub, &sd, redial, resolve).await;
    assert_eq!((got, lookups.get()), (vec![found], 3));
    let give_up = rbitcoin_ibd::Peerless::GiveUp;
    let got = await_connect_dns(&n.node.hub, &sd, give_up, resolve).await;
    assert_eq!((got, lookups.get()), (vec![], 3));
    // A lookup that never answers does not hold a shutdown up.
    let slow = || {
        sd.request();
        std::future::pending()
    };
    let wait = await_connect_dns(&n.node.hub, &sd, redial, slow);
    let got = tokio::time::timeout(Duration::from_secs(20), wait).await;
    assert_eq!(got.expect("shutdown ends the lookup"), vec![]);
    let got = await_connect_dns(&n.node.hub, &sd, redial, resolve).await;
    assert_eq!((got, lookups.get()), (vec![], 3));
}

/// Catch-up dials the socket a `--trust-peer` name resolved to, so each
/// lookup tells the hub which one that is.
#[tokio::test]
async fn a_resolved_trust_peer_name_may_be_dialed() {
    let mut cfg = NodeConfig::default();
    cfg.trust_peer_host = Some("localhost:18444".into());
    cfg.listen.connect_dns = vec!["localhost:18444".into()];
    let (peers, _rx) = peer_hub_with_dialer();
    peers.set_connect_hosts(cfg.listen.connect_dns.clone(), 18444);
    peers.set_trust_peer(None, cfg.trust_peer_host.clone());
    let found = resolve_connect_dns(&cfg, &peers).await;
    let dial = |addr| peers.dial_net(addr, PeerConnType::Manual);
    assert_eq!(found.len(), 1);
    dial(found[0]).expect("the resolved address");
    let other = NetAddr::Ip("198.51.100.7:18444".parse().unwrap());
    assert!(dial(other).is_err());
}

#[test]
fn seednode_window_and_delay_timing() {
    let started = 1_700_000_000u64;
    for (start, now, want) in [
        (0, 1_700_000_011, false),
        (started, started, false),
        (started, started + 9, false),
        (started, started + 11, true),
    ] {
        assert_eq!(seednode_delay_elapsed(start, now), want, "{start}->{now}");
    }

    // Arming with queued follow dials drops the stale catch-up sample.
    let clock = rbitcoin_consensus::clock::NodeClock::new();
    clock.set_mock(started as i64);
    clock.note_connection_attempt();
    let catch_up = clock.connection_attempt_at();
    clock.set_mock((catch_up + 11) as i64);
    assert!(seednode_delay_elapsed(catch_up, clock.now_secs()));
    arm_seednode_follow_wait(&clock, 1);
    assert!(seednode_window_start(clock.connection_attempt_at()).is_none());
    clock.note_connection_attempt();
    let follow = seednode_window_start(clock.connection_attempt_at()).expect("follow dial");
    assert_ne!(follow, catch_up);
    assert!(!seednode_delay_elapsed(follow, clock.now_secs()));
    clock.set_mock((follow + 11) as i64);
    assert_eq!(
        seednode_window_start(clock.connection_attempt_at()),
        Some(follow)
    );
    assert!(seednode_delay_elapsed(follow, clock.now_secs()));

    // Arming with zero queued follow dials opens the window at arm time.
    let clock = rbitcoin_consensus::clock::NodeClock::new();
    clock.set_mock(started as i64);
    clock.note_connection_attempt();
    let catch_up = clock.connection_attempt_at();
    clock.set_mock((catch_up + 11) as i64);
    assert!(seednode_delay_elapsed(catch_up, clock.now_secs()));
    arm_seednode_follow_wait(&clock, 0);
    let arm = seednode_window_start(clock.connection_attempt_at()).expect("arm time");
    assert!(arm != catch_up && arm == clock.now_secs());
    assert!(!seednode_delay_elapsed(arm, clock.now_secs()));
    clock.set_mock((arm + 11) as i64);
    assert_eq!(
        seednode_window_start(clock.connection_attempt_at()),
        Some(arm)
    );
    assert!(seednode_delay_elapsed(arm, clock.now_secs()));

    // Without catch-up, the window stays anchored on the dial across mock jumps.
    let clock = rbitcoin_consensus::clock::NodeClock::new();
    clock.set_mock(started as i64);
    assert!(seednode_window_start(clock.connection_attempt_at()).is_none());
    clock.note_connection_attempt();
    let dial = seednode_window_start(clock.connection_attempt_at()).expect("dial sample");
    clock.set_mock((dial + 11) as i64);
    assert_eq!(
        seednode_window_start(clock.connection_attempt_at()),
        Some(dial)
    );
    assert!(seednode_delay_elapsed(dial, clock.now_secs()));
    assert!(!seednode_delay_elapsed(clock.now_secs(), clock.now_secs()));
}

#[test]
fn seednodes_connect_pinning_and_hostname_resolution() {
    let mut listen = NodeConfig::default().listen;
    assert!(!seednodes_allowed(&listen), "no seednodes");
    listen.seednodes = vec!["127.0.0.1:18444".into()];
    assert!(seednodes_allowed(&listen));
    listen.connect = vec![NetAddr::Ip("127.0.0.1:18445".parse().unwrap())];
    assert!(
        !seednodes_allowed(&listen),
        "Core skips seednodes under -connect"
    );
    listen.connect.clear();
    listen.connect_dns = vec!["localhost:18445".into()];
    assert!(!seednodes_allowed(&listen), "a --connect hostname pins too");

    let network = Network::Regtest;
    let addr = resolve_seednode("localhost", network, false).expect("localhost is a seednode");
    let sock = addr.socket_addr().expect("looked-up socket");
    assert!(sock.ip().is_loopback() && sock.port() == network.default_p2p_port());

    let literal = resolve_seednode("127.0.0.1", network, false).expect("ip literal");
    assert_eq!(
        literal.socket_addr().expect("literal socket").port(),
        network.default_p2p_port()
    );

    let proxied = resolve_seednode("seed.invalid:18333", network, true).expect("proxy seednode");
    assert!(proxied.socket_addr().is_none());
    assert_eq!(proxied.to_string(), "seed.invalid:18333");
}

/// An empty book dials the looked-up `--seed-node` hostname.
#[tokio::test]
async fn hostname_seednode_is_dialed_from_an_empty_book() {
    let dir = scratch("host-seednode");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg = headless_node_cfg(dir.path(), Network::Regtest);
    cfg.apply_kv("milestone", "0").unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    cfg.apply_kv("seed_node", &format!("localhost:{port}"))
        .unwrap();
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    cfg.max_run_secs = Some(45);
    cfg.validate().unwrap();

    let accepted = tokio::spawn(async move { listener.accept().await.unwrap().1 });
    let node = tokio::spawn(run_p2p(cfg));
    let peer = tokio::time::timeout(Duration::from_secs(15), accepted)
        .await
        .expect("hostname seednode must dial")
        .unwrap();
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    let token = std::fs::read_to_string(dir.path().join("rpc.token")).unwrap();
    let _ = rpc_post(rpc, token.trim(), r#"{"id":1,"method":"stop","params":[]}"#).await;
    tokio::time::timeout(Duration::from_secs(15), node)
        .await
        .expect("seednode run must stop")
        .unwrap()
        .unwrap();
    assert!(peer.ip().is_loopback(), "{peer}");
}

/// An empty address book dials the operator onion seednode through SOCKS.
/// The 10s wait before a populated book falls back is
/// [`seednode_delay_elapsed`], not a second live run.
#[tokio::test]
async fn onion_seednode_reaches_socks_from_operator_config() {
    let dir = scratch("onion-seednode");
    let (listener, proxy) = rbitcoin_net::testutil::bind_loopback().await;
    let onion = "vqfiycyhxoh44hciaznjyeasgevc7n3ht6sbo5ifbdazxyflq6xoidid.onion";
    let mut cfg = headless_node_cfg(dir.path(), Network::Regtest);
    cfg.apply_kv("milestone", "0").unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    cfg.apply_kv("only_net", "onion").unwrap();
    cfg.apply_kv("onion", &proxy.to_string()).unwrap();
    cfg.apply_kv("seed_node", &format!("{onion}:8333")).unwrap();
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    cfg.max_run_secs = Some(45);
    cfg.validate().unwrap();

    let capture = tokio::spawn(accept_socks5_domain_connect(listener, true));
    let node = tokio::spawn(run_p2p(cfg));
    let (host, port) = tokio::time::timeout(Duration::from_secs(15), capture)
        .await
        .expect("onion seednode must reach SOCKS CONNECT")
        .unwrap();
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    let token = std::fs::read_to_string(dir.path().join("rpc.token")).unwrap();
    let _ = rpc_post(rpc, token.trim(), r#"{"id":1,"method":"stop","params":[]}"#).await;
    tokio::time::timeout(Duration::from_secs(15), node)
        .await
        .expect("seednode run must stop")
        .unwrap()
        .unwrap();
    assert_eq!(port, 8333, "empty book dials the operator seednode");
    assert_eq!(host, onion);
}

/// A task that fails once the node is running stops it through the shutdown
/// tail, so the store flush still syncs a dirty scripthash index. Returning
/// early skipped it and the next start was refused (#2138). The first
/// mempool task is the one tip entry runs; the second is the first perf tick
/// in the tip-follow loop. A failed run binds no SV2 listener.
#[tokio::test]
async fn a_failed_task_mid_run_still_runs_the_shutdown_tail() {
    for (skip, in_loop) in [(0, false), (1, true)] {
        let dir = scratch(&format!("failed-task-{skip}"));
        let mut cfg = headless_node_cfg(dir.path(), Network::Regtest);
        cfg.apply_kv("milestone", "0").unwrap();
        cfg.apply_kv("max_inbound", "0").unwrap();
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
        let fut = run_p2p(cfg);
        struct LogGuard;
        impl Drop for LogGuard {
            fn drop(&mut self) {
                rbitcoin_log::capture_logs(false);
            }
        }
        rbitcoin_log::capture_logs(true);
        let guard = LogGuard;
        let ran = tokio::time::timeout(Duration::from_secs(45), fut)
            .await
            .expect("the failed task stops the run");
        let lines = rbitcoin_log::take_logs();
        drop(guard);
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

/// An armed mempool failure fires on the next blocking call and then is gone.
/// A skip of one lets the first call through.
#[cfg(debug_assertions)]
#[tokio::test]
async fn armed_mempool_failure_is_one_shot() {
    let dir = scratch("mempool-arm-once");
    let query = Arc::new(Query::open_or_create_tiny(dir.path().join("store")).unwrap());
    let mp = rbitcoin_net::MempoolHub::open(dir.path().join("mempool"), query).unwrap();
    arm_fail_mempool_task(0);
    let err = mempool_blocking(&mp, |_| ()).await.unwrap_err();
    assert!(err.to_string().contains("armed"), "{err}");
    mempool_blocking(&mp, |_| ())
        .await
        .expect("the arm fires once");
    arm_fail_mempool_task(1);
    mempool_blocking(&mp, |_| ())
        .await
        .expect("one call is skipped");
    let err = mempool_blocking(&mp, |_| ()).await.unwrap_err();
    assert!(err.to_string().contains("armed"), "{err}");
    mempool_blocking(&mp, |_| ())
        .await
        .expect("the arm fires once");
}

#[test]
fn follow_dial_targets_diversity_i2p_and_onion() {
    use std::net::{IpAddr, Ipv4Addr};
    let mut am = AddrMan::new();
    let same = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 0, 1)), 8333);
    let other = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 3, 0, 1)), 8333);
    am.add(same);
    am.add(other);
    let connect = vec![NetAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
        8333,
    ))];
    let occupied = vec![NetAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(1, 2, 0, 9)),
        8333,
    ))];
    assert_eq!(
        follow_dial_targets(Some(&connect), &am, 8, &occupied),
        connect
    );
    assert_eq!(
        (follow_dial_type(Some(&connect)), follow_dial_type(None)),
        (PeerConnType::Manual, PeerConnType::OutboundFullRelay)
    );
    assert_eq!(
        follow_dial_targets(None, &am, 1, &occupied),
        vec![NetAddr::Ip(other)]
    );

    let i2p = NetAddr::I2p {
        dest: [7u8; 32],
        port: 8333,
    };
    assert_eq!(follow_dial_targets(Some(&[i2p]), &am, 8, &[]), vec![i2p]);

    let onion: NetAddr = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
        .parse()
        .unwrap();
    let mut onion_am = AddrMan::new();
    onion_am.set_onion_reachable(true);
    onion_am.set_only_net(vec![rbitcoin_net::OnlyNet::Onion]);
    onion_am.add_addr(onion);
    assert_eq!(follow_dial_targets(None, &onion_am, 1, &[]), vec![onion]);
    assert!(
        follow_dial_targets(None, &onion_am, 1, &[onion]).is_empty(),
        "live onion net must not be re-dialed via 0.0.0.0 hint"
    );
}

#[test]
fn tip_follow_wake_stale_reorg_and_blockmintxfee() {
    for (kind, want) in [
        (TipFollowWakeKind::Perf, true),
        (TipFollowWakeKind::RpcStop, true),
        (TipFollowWakeKind::Poll, true),
        (TipFollowWakeKind::TipSame, true),
        (TipFollowWakeKind::TipChanged, false),
        (TipFollowWakeKind::Refill, false),
        (TipFollowWakeKind::Stop, false),
    ] {
        assert_eq!(tip_follow_checks_stale(kind), want, "{kind:?}");
    }

    let genesis = rbitcoin_consensus::testutil::regtest_genesis();
    let ev = TipEvent {
        height: 5,
        hash: genesis.block_hash(),
        header: genesis.header,
        reorg_branch_len: 0,
    };
    let notify = electrum_tip_notify(ev.clone()).expect("header encodes");
    assert_eq!((notify.height, notify.reorg_from_height), (5, None));
    let reorg = TipEvent {
        reorg_branch_len: 1,
        ..ev.clone()
    };
    assert_eq!(
        electrum_tip_notify(reorg).unwrap().reorg_from_height,
        Some(4)
    );
    assert_eq!(
        (
            tip_follow_wake_kind(&TipFollowWake::Tip(ev.clone()), 5),
            tip_follow_wake_kind(&TipFollowWake::Tip(ev), 4),
        ),
        (TipFollowWakeKind::TipSame, TipFollowWakeKind::TipChanged)
    );

    for (raw, want) in [
        ("0.00000001", Ok(1)),
        ("0", Ok(0)),
        ("0.025", Ok(2_500_000)),
        ("0.00000005", Ok(5)),
        ("1.", Ok(100_000_000)),
        (".5", Ok(50_000_000)),
        ("0.00001000", Ok(1_000)),
        ("21000000", Ok(2_100_000_000_000_000)),
        ("-0.0001", Err("must be non-negative")),
        ("nope", Err("invalid")),
        ("0.123456789", Err("invalid")),
        ("0.12345678", Ok(12_345_678)),
        ("0.00001000abc", Err("invalid")),
        ("0.000000009", Err("invalid")),
        ("0.000000000", Err("invalid")),
        ("0.1.2", Err("invalid")),
        ("+1", Err("invalid")),
        ("0.+1", Err("invalid")),
        (".", Err("invalid")),
        ("", Err("empty")),
        ("21000000.00000001", Err("invalid")),
        ("99999999999999999999", Err("invalid")),
    ] {
        assert_eq!(parse_btc_to_sat(raw), want, "{raw}");
    }
}

/// Persistent stale interval must complete even when a faster perf tick
/// is in the same biased `select!` (the old one-shot sleep never did).
#[tokio::test]
async fn stale_interval_fires_alongside_faster_perf_tick() {
    let mut perf = primed_interval(Duration::from_millis(15)).await;
    let mut stale = primed_interval(Duration::from_millis(50)).await;
    let mut refill = primed_interval(Duration::from_secs(30)).await;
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
fn catch_up_completion_and_connect_follow_transitions() {
    let ok = CatchUp::Complete {
        dial_failed_all: false,
    };
    for (accepted, caught_up, tip, cancelled, want) in [
        (0, false, 0, false, CatchUp::Incomplete),
        (3, false, 3, true, CatchUp::Incomplete),
        (0, true, 0, false, ok),
        (0, true, 0, true, CatchUp::Incomplete),
        (3, false, 3, false, ok),
        (0, false, 1, false, ok),
    ] {
        assert_eq!(
            catch_up_after_ok(accepted, caught_up, tip, cancelled),
            want,
            "({accepted}, {caught_up}, {tip}, {cancelled})"
        );
    }
    assert!(
        CatchUp::complete().is_complete()
            && !CatchUp::complete().dial_failed_all()
            && !CatchUp::Incomplete.is_complete()
    );
    assert!(catch_up_without_targets(false).is_complete());
    assert!(
        !catch_up_without_targets(true).is_complete(),
        "a swept or seed-pending book is not caught up"
    );
    for (state, pinned, cancelled, tip, want) in [
        (ok, false, false, 0, ok),
        (ok, true, false, 0, ok),
        (
            CatchUp::Incomplete,
            true,
            false,
            0,
            CatchUp::complete_dial_failed(),
        ),
        (CatchUp::Incomplete, false, false, 0, CatchUp::Incomplete),
        (CatchUp::Incomplete, true, true, 0, CatchUp::Incomplete),
        (CatchUp::Incomplete, true, false, 50, CatchUp::Incomplete),
    ] {
        assert_eq!(
            catch_up_with_connect(state, pinned, cancelled, tip),
            want,
            "({state:?}, {pinned}, {cancelled}, {tip})"
        );
    }
}

#[test]
fn catch_up_error_drain_failure_and_incomplete_exit_status() {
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
        (
            catch_up_after_err(&err, 10, false, &shutdown),
            catch_up_after_err(&err, 0, true, &shutdown),
            shutdown.requested(),
        ),
        (CatchUp::Incomplete, CatchUp::Incomplete, false)
    );
    shutdown.request();
    assert_eq!(
        catch_up_after_err(&err, 10, true, &shutdown),
        CatchUp::Incomplete
    );
    shutdown.result().unwrap();

    let undrained = rbitcoin_net::NetError::IbdUndrained;
    for tip in [0, 10] {
        let sd = Shutdown::new();
        let catch_up = catch_up_after_err(&undrained, tip, true, &sd);
        assert_eq!(catch_up, CatchUp::Incomplete);
        assert_eq!(
            catch_up_with_connect(catch_up, true, sd.requested(), tip),
            CatchUp::Incomplete
        );
        assert!(sd.requested() && sd.result().is_err());
    }
    let raced = Shutdown::new();
    raced.request();
    assert_eq!(
        catch_up_after_err(&undrained, 10, true, &raced),
        CatchUp::Incomplete
    );
    raced.result().unwrap();

    let unfinished = Shutdown::new();
    end_incomplete_catch_up(Some(406), None, &unfinished);
    assert!(unfinished.result().is_err());
    let capped = Shutdown::new();
    end_incomplete_catch_up(Some(406), Some(60), &capped);
    capped.result().unwrap();
}

/// Catch-up can leave a full-relay peer connected. When indexing finishes
/// on a tip that is already fresh, that peer must get one fee filter as
/// relay turns on, and fee-history preload is taken once. A second pass,
/// `-blocksonly`, and a stale tip send nothing.
#[tokio::test]
async fn indexing_finished_sends_feefilter_once_when_the_tip_is_fresh() {
    use bitcoin::p2p::message::NetworkMessage;
    use rbitcoin_net::PeerOut;
    use std::net::{IpAddr, Ipv4Addr};

    async fn world(
        label: &str,
        blocksonly: bool,
        fresh: bool,
    ) -> (OutboundRegtestNode, PeerOutRx, i64) {
        let env = outbound_regtest_node(label, blocksonly, fresh).await;
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
        let peer = env.node.peers.register(
            addr,
            addr,
            &version_msg(addr, true),
            false,
            PeerConnType::OutboundFullRelay,
        );
        let (_, rx) = peer.open_out();
        let floor = env.node.hub.feefilter_sat_kvb() as i64;
        (env, rx, floor)
    }

    let (fresh, mut fresh_rx, floor) = world("index-fee", false, true).await;
    assert!(
        !fresh.node.hub.in_ibd() && !fresh.mempool.relay_enabled(),
        "the tip is fresh and relay has not flipped"
    );
    sync_tx_relay(&fresh.node, &fresh.config, &fresh.mempool)
        .await
        .unwrap();
    match fresh_rx.try_recv().map(Queued::into_out) {
        Ok(PeerOut::Msg(NetworkMessage::FeeFilter(fee))) => {
            assert_eq!(fee, floor, "the filter is the post-IBD floor");
        }
        other => panic!("indexing finished must queue one feefilter, got {other:?}"),
    }
    assert!(fresh_rx.try_recv().is_err(), "one filter, not a burst");
    assert!(fresh.mempool.relay_enabled());
    assert!(
        !fresh.mempool.take_fee_backfill_due(),
        "preload is taken on that same edge"
    );
    sync_tx_relay(&fresh.node, &fresh.config, &fresh.mempool)
        .await
        .unwrap();
    assert!(
        fresh_rx.try_recv().is_err(),
        "a second pass does not send another filter"
    );
    assert!(!fresh.mempool.take_fee_backfill_due());
    fresh.node.shutdown().await;

    let (blocks, mut blocks_rx, _) = world("index-fee-bo", true, true).await;
    sync_tx_relay(&blocks.node, &blocks.config, &blocks.mempool)
        .await
        .unwrap();
    assert!(blocks_rx.try_recv().is_err(), "-blocksonly sends no filter");
    assert!(!blocks.mempool.relay_enabled());
    blocks.node.shutdown().await;

    let (stale, mut stale_rx, _) = world("index-fee-stale", false, false).await;
    assert!(stale.node.hub.in_ibd(), "regtest genesis is still IBD");
    sync_tx_relay(&stale.node, &stale.config, &stale.mempool)
        .await
        .unwrap();
    assert!(stale_rx.try_recv().is_err(), "a stale tip sends no filter");
    assert!(!stale.mempool.relay_enabled());
    stale.node.shutdown().await;
}

/// A tip-mode accept owes fee-history preload. The default node has no RPC
/// server, and the tip-follow wake is what takes that bit.
#[tokio::test]
async fn tip_follow_wake_preloads_fees_without_rpc() {
    let env = outbound_regtest_node("tip-follow-fee", false, true).await;
    env.mempool.set_relay_enabled(true);
    assert!(env.mempool.relay_enabled());
    assert!(!env.node.hub.in_ibd());
    let stop = finish_tip_follow_wake(
        &env.node,
        &env.config,
        &env.mempool,
        None,
        &TipFollowWake::Perf,
        &Shutdown::new(),
    )
    .await
    .unwrap();
    assert!(!stop, "a perf wake keeps the loop running");
    assert!(
        !env.mempool.take_fee_backfill_due(),
        "a tip-follow wake with no RPC server still consumes fee preload"
    );
    env.node.shutdown().await;
}

#[test]
fn relay_min_work_discover_bind_and_cjdns_advertisement() {
    use rbitcoin_net::netaddr::ExternalEndpoint;
    use std::net::{IpAddr, Ipv6Addr};

    for (a, b, c, want) in [
        (false, false, false, false),
        (true, false, false, true),
        (true, true, false, false),
        (true, false, true, false),
    ] {
        assert_eq!(relay_while_following(a, b, c), want);
    }
    let mut cfg = NodeConfig::default();
    assert!(cfg.meets_minimum_chain_work([0; 32]));
    cfg.minimum_chain_work = Some([0xff; 32]);
    assert!(!cfg.meets_minimum_chain_work([0; 32]));

    for (enabled, bind, want) in [
        (true, "127.0.0.1:8333", false),
        (true, "127.0.0.1:0", false),
        (true, "[::1]:8333", false),
        (true, "[::ffff:127.0.0.1]:8333", false),
        (true, "0.0.0.0:8333", true),
        (true, "[::]:8333", true),
        (true, "192.168.1.5:8333", true),
        (false, "0.0.0.0:8333", false),
    ] {
        assert_eq!(
            discover_from_peers_on(enabled, bind.parse().unwrap()),
            want,
            "{enabled} {bind}"
        );
    }

    let fc = Ipv6Addr::new(0xfc00, 1, 2, 3, 4, 5, 6, 7);
    let bind = SocketAddr::from((fc, 8333));
    assert_eq!(
        external_endpoints_with_cjdns_bind(&[], bind, true),
        vec![ExternalEndpoint::BareIp(IpAddr::V6(fc))]
    );
    assert!(external_endpoints_with_cjdns_bind(&[], bind, false).is_empty());
    let v4 = SocketAddr::from(([1, 2, 3, 4], 8333));
    let ula = SocketAddr::from((Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1), 8333));
    assert!(
        external_endpoints_with_cjdns_bind(&[], v4, true).is_empty()
            && external_endpoints_with_cjdns_bind(&[], ula, true).is_empty()
    );
    let configured = [format!("[{fc}]:28333").parse().unwrap()];
    assert_eq!(
        external_endpoints_with_cjdns_bind(&configured, bind, true),
        configured
    );
}

#[test]
fn follow_timeout_peerless_policy_and_target_refresh() {
    let i2p = NetAddr::I2p {
        dest: [0u8; 32],
        port: 1,
    };
    let ip: NetAddr = "127.0.0.1:1".parse().unwrap();
    assert_eq!(
        (
            follow_connect_timeout(&Dialer::Direct, ip),
            follow_connect_timeout(&Dialer::Direct, i2p),
        ),
        (
            Duration::from_secs(FOLLOW_CONNECT_SECS),
            Duration::from_secs(420),
        )
    );
    assert_eq!(
        (
            main_catch_up_peerless(false, None),
            main_catch_up_peerless(true, None),
            main_catch_up_peerless(false, Some(0)),
        ),
        (
            rbitcoin_ibd::Peerless::Redial {
                cap: rbitcoin_ibd::PEERLESS_REDIAL_CAP
            },
            rbitcoin_ibd::Peerless::GiveUp,
            rbitcoin_ibd::Peerless::GiveUp,
        )
    );

    let shared = Arc::new(Mutex::new(AddrMan::new()));
    let mut addrman = AddrMan::new();
    assert!(refresh_follow_targets(None, &shared, &mut addrman, 2, &[]).is_empty());
    shared
        .lock()
        .unwrap()
        .add_addr(NetAddr::Ip("127.0.0.1:1".parse().unwrap()));
    assert_eq!(
        refresh_follow_targets(None, &shared, &mut addrman, 2, &[]).len(),
        1
    );
    assert!(refresh_follow_targets(Some(&[]), &shared, &mut addrman, 2, &[]).is_empty());
}

#[tokio::test]
async fn empty_book_waits_for_a_discovered_target() {
    let shared = Arc::new(Mutex::new(AddrMan::new()));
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
            2,
            &[],
            &shutdown_task,
            false,
            Network::Regtest,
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
        .add_addr(NetAddr::Ip("127.0.0.1:1".parse().unwrap()));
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
    let shared = Arc::new(Mutex::new(AddrMan::new()));
    let mut book = AddrMan::new();
    assert!(
        wait_for_dialable_targets(
            &peers,
            &shared,
            &mut book,
            2,
            &[],
            &shutdown,
            false,
            Network::Regtest,
        )
        .await
        .is_none(),
        "shutdown ends the empty-book wait"
    );
}

/// Pure seed selection rules: default/DNS/proxy gating, proxied `--connect`
/// pinning, seed addr-fetch queueing, in-flight retry skipping, and rejecting
/// inbound or DNS self-announce rows as a `--seed-node` answer.
#[test]
fn seed_selection_proxy_pin_retry_and_answer_rules() {
    check_default_and_proxy_seed_gates();
    check_proxied_connect_pin_and_retry();
}

fn check_default_and_proxy_seed_gates() {
    use rbitcoin_net::OnlyNet;

    let mut signet = NodeConfig::default().with_network(Network::Signet);
    assert!(should_resolve_default_seeds(&signet));
    signet.signet_challenge = Some(bitcoin::ScriptBuf::from_bytes(vec![0x51]));
    assert!(!should_resolve_default_seeds(&signet));

    let mut local_proxy = NodeConfig::default();
    assert!(should_resolve_default_seeds(&local_proxy));
    local_proxy.listen.proxy = Some("127.0.0.1:9050".parse().unwrap());
    assert!(!should_resolve_default_seeds(&local_proxy));

    let mut onion = NodeConfig::default();
    onion.listen.onion = Some("127.0.0.1:9050".parse().unwrap());
    onion.listen.only_net = vec![OnlyNet::Onion];
    assert!(should_resolve_default_seeds(&onion) && !should_resolve_dns_seeds(&onion));
    onion.listen.only_net = vec![OnlyNet::Onion, OnlyNet::Ipv4];
    assert!(should_resolve_dns_seeds(&onion));
    onion.listen.only_net.clear();
    assert!(should_resolve_dns_seeds(&onion));

    let proxied = |network| {
        let mut cfg = NodeConfig::default().with_network(network);
        cfg.listen.proxy = Some("127.0.0.1:9050".parse().unwrap());
        cfg
    };
    let mut main_proxied = proxied(Network::Mainnet);
    assert!(
        should_queue_proxy_seeds(&main_proxied)
            && !should_add_fixed_seeds_behind_proxy(&main_proxied)
    );
    main_proxied.listen.only_net = vec![OnlyNet::Onion];
    assert!(
        !should_queue_proxy_seeds(&main_proxied)
            && should_add_fixed_seeds_behind_proxy(&main_proxied)
    );

    assert!(should_queue_proxy_seeds(&proxied(Network::Signet)));
    assert!(
        !should_queue_proxy_seeds(&NodeConfig::default())
            && !should_queue_proxy_seeds(&proxied(Network::Regtest))
    );
    let mut connect = proxied(Network::Signet);
    connect.listen.connect = vec![NetAddr::from_socket("127.0.0.1:38333".parse().unwrap())];
    let mut named = proxied(Network::Signet);
    named.listen.connect_dns = vec!["node.example:38333".into()];
    let mut custom = proxied(Network::Signet);
    custom.signet_challenge = Some(bitcoin::ScriptBuf::from_bytes(vec![0x51]));
    let mut no_seeds = proxied(Network::Signet);
    no_seeds.listen.use_seeds = false;
    let mut trusted = proxied(Network::Signet);
    trusted.trust_peer = Some(NetAddr::from_socket("127.0.0.1:38333".parse().unwrap()));
    for cfg in [&connect, &named, &custom, &no_seeds, &trusted] {
        assert!(!should_queue_proxy_seeds(cfg));
    }
}

fn check_proxied_connect_pin_and_retry() {
    use bitcoin::p2p::address::{AddrV2, AddrV2Message};
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_net::peer::{on_addrv2, PeerFollowState};

    let regtest_port = Network::Regtest.default_p2p_port();
    let pinned = proxied_connect_names(
        &[
            "peer.example:8444".to_string(),
            "bare.example".to_string(),
            "2001:db8::1".to_string(),
        ],
        Network::Regtest,
    );
    let dialed: Vec<_> = follow_dial_targets(Some(&pinned), &AddrMan::default(), 8, &[])
        .into_iter()
        .map(rbitcoin_net::DialTarget::from_net)
        .collect();
    let domain = |host: &str, port| rbitcoin_net::DialTarget::Domain {
        host: host.into(),
        port,
    };
    assert_eq!(
        dialed,
        [
            domain("peer.example", 8444),
            domain("bare.example", regtest_port),
            rbitcoin_net::DialTarget::Socket(SocketAddr::new(
                "2001:db8::1".parse().unwrap(),
                regtest_port,
            )),
        ]
    );

    let (peers, mut rx) = peer_hub_with_dialer();
    assert_eq!(
        queue_proxy_seed_addrfetch(&peers, Network::Signet),
        2,
        "signet has two default DNS seeds"
    );
    for host_want in [
        "seed.signet.bitcoin.sprovoost.nl.",
        "seed.signet.achownodes.org.",
    ] {
        let req = rx.try_recv().expect("queued dial request");
        assert_eq!(req.typ, PeerConnType::AddrFetch);
        assert_eq!(req.target, domain(host_want, 38333));
    }
    assert!(rx.try_recv().is_err(), "no third seed dial");

    // In-flight retry skip and standalone seed wait gate.
    let (peers, mut rx) = peer_hub_with_dialer();
    let seed: NetAddr = "1.2.3.4:38333".parse().unwrap();
    let connecting = peers
        .claim_dial(&rbitcoin_net::peers::DialTarget::from_net(seed))
        .expect("first dial of the seed");
    assert_eq!(redial_seed_nodes(&peers, &[seed]), 0);
    assert!(rx.try_recv().is_err());
    drop(connecting);
    assert_eq!(redial_seed_nodes(&peers, &[seed]), 1);
    assert_eq!(
        rx.try_recv().expect("retry dial").typ,
        PeerConnType::AddrFetch
    );
    let redial = rbitcoin_ibd::Peerless::Redial {
        cap: Duration::from_secs(60),
    };
    assert!(seed_nodes_wait(&[seed], redial, false));
    assert!(!seed_nodes_wait(&[seed], redial, true));
    assert!(!seed_nodes_wait(
        &[seed],
        rbitcoin_ibd::Peerless::GiveUp,
        false
    ));
    assert!(!seed_nodes_wait(&[], redial, false));

    // Only the seed node's own row ends the seed wait.
    let peers = rbitcoin_net::PeerHub::new();
    let book = Arc::new(Mutex::new(AddrMan::new()));
    peers.set_addrman(Arc::clone(&book));
    let reg = |last: u8, typ: PeerConnType| {
        register_peer(
            &peers,
            NetAddr::Ip(SocketAddr::from(([11, 0, 0, last], 38333))),
            typ,
        )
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
    let seed_node = reg(1, PeerConnType::AddrFetch);
    let seeds = [seed_node.net];
    let before = peers.addrfetch_replies();
    one_row(&reg(2, PeerConnType::Inbound), 2);
    assert_eq!(book.lock().unwrap().len(), 1);
    assert!(
        !seed_book_answered(&peers, &seeds, before),
        "an inbound peer's row is not the seed node's answer"
    );
    one_row(&reg(3, PeerConnType::AddrFetch), 3);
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

#[tokio::test]
async fn regtest_proxy_start_does_not_wait_for_seeds() {
    let dir = scratch("regtest-proxy-seeds");
    let proxy_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut cfg = tiny_regtest(dir.path()).with_p2p_listen("127.0.0.1:0".parse().unwrap());
    cfg.listen.proxy = Some(proxy_l.local_addr().unwrap());
    cfg.max_run_secs = Some(0);
    tokio::time::timeout(Duration::from_secs(5), run_p2p(cfg))
        .await
        .expect("regtest has no seed answer to wait for")
        .unwrap();
}

/// Held P2P primary/extra ports and unassignable bind addresses match Core's
/// `InitError` bind messages (`feature_port.py`, `NetworkErrorString`).
#[tokio::test]
async fn p2p_bind_errors_match_core_init_error_text() {
    let (_held, taken) = rbitcoin_net::testutil::bind_std_loopback();
    let want = format!(
        "Error: Unable to bind to {taken} on this computer. rbitcoin is probably already running."
    );

    let dir = scratch("held-p2p");
    let err = run_p2p(tiny_regtest(dir.path()).with_p2p_listen(taken))
        .await
        .expect_err("held port");
    assert!(matches!(err, rbitcoin_node::NodeError::Init(_)), "{err:?}");
    assert_eq!(err.to_string(), want);

    let dir = scratch("held-p2p-extra");
    let mut cfg = tiny_regtest(dir.path()).with_p2p_listen("127.0.0.1:0".parse().unwrap());
    cfg.listen.p2p_extra.push(taken);
    let err = run_p2p(cfg).await.expect_err("held extra port");
    assert!(matches!(err, rbitcoin_node::NodeError::Init(_)), "{err:?}");
    assert_eq!(err.to_string(), want);

    let addr: SocketAddr = "192.0.2.1:0".parse().unwrap();
    let dir = scratch("unassignable-p2p");
    let err = run_p2p(tiny_regtest(dir.path()).with_p2p_listen(addr))
        .await
        .expect_err("unassignable address");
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
    let dir = scratch("proxy-only-onion");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = headless_node_cfg(dir.path(), Network::Signet);
    cfg.apply_kv("milestone", "0").unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    cfg.apply_kv("only_net", "onion").unwrap();
    cfg.apply_kv("proxy", &listener.local_addr().unwrap().to_string())
        .unwrap();
    cfg.listen.use_seeds = true;
    cfg.validate().unwrap();

    let capture = tokio::spawn(accept_socks5_domain_connect(listener, false));
    tokio::time::timeout(Duration::from_secs(45), run_p2p(cfg))
        .await
        .expect("run must stop")
        .unwrap();
    let (host, _) = tokio::time::timeout(Duration::from_secs(1), capture)
        .await
        .expect("a fixed onion seed must reach SOCKS CONNECT")
        .unwrap();
    assert!(host.ends_with(".onion"), "dialed {host}");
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
    halted.flag.store(true, Ordering::SeqCst);
    halted.fail(rbitcoin_node::NodeError::Init("write-behind".into()));
    std::thread::sleep(Duration::from_millis(2));
    assert!(
        halted.since_requested() > Duration::ZERO,
        "the stop time is recorded after the flag was already set"
    );

    let dir = scratch("run-node");
    let handle = run_node(tiny_regtest(dir.path())).expect("run_node");
    assert_eq!(handle.network_name(), "regtest");
    assert_eq!(
        handle.query.store().headers.head_target_slots(),
        64,
        "tiny_regtest must create Tiny header heads"
    );
    let _ = format!("{:?}", handle);
    handle.shutdown().expect("shutdown flush");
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
        let dir = scratch(&format!("sig-{sig}"));
        let mut child = TestChild::spawn(
            "run::termination_signals_run_the_shutdown_flush",
            &[
                ("RBTC_TEST_TERM_SIGNAL", &sig.to_string()),
                ("RBTC_TEST_TERM_DIR", dir.path().to_str().unwrap()),
            ],
            true,
        );
        let rx = child.rx.take().expect("piped output");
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
                    if let Some(status) = child.try_wait() {
                        panic!("signal {sig} child exited before tip follow: {status}");
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        assert!(saw_follow, "signal {sig} child never reached tip follow");
        child.rx = Some(rx);
        // The handler is installed before that log. Park it, then signal.
        std::thread::sleep(Duration::from_millis(50));
        let (status, _) =
            child.signal_and_wait(sig, Duration::from_secs(30), &format!("signal {sig}"));
        assert!(
            status.success(),
            "signal {sig} must shut down cleanly, status {status}"
        );
        let marker = dir.path().join("store").join("spend_durable");
        assert!(
            marker.is_file(),
            "signal {sig} must run the spend-durable flush, missing {}",
            marker.display()
        );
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
        let dir = scratch("torwait");
        let addr = port.local_addr().unwrap().to_string();
        let mut envs = vec![
            ("RBTC_TEST_TOR_WAIT_DIR", dir.path().to_str().unwrap()),
            ("RBTC_TEST_TOR_WAIT_ADDR", addr.as_str()),
        ];
        if held == "ADD_ONION " {
            envs.push(("RBTC_TEST_TOR_WAIT_ONION", "1"));
        }
        let mut child = TestChild::spawn(
            "run::sigterm_ends_a_start_waiting_on_tor_control",
            &envs,
            true,
        );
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
            if let Some(status) = child.try_wait() {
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
        let (status, out) = child.signal_and_wait(libc::SIGTERM, Duration::from_secs(5), held);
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

    let dir = scratch("run-p2p-proxy");
    let (proxy_l, proxy) = rbitcoin_net::testutil::bind_std_loopback();
    let (target_l, connect) = rbitcoin_net::testutil::bind_std_loopback();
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

    let mut cfg = tiny_regtest(dir.path()).with_p2p_listen("127.0.0.1:0".parse().unwrap());
    cfg.listen.use_seeds = false;
    cfg.listen.connect = vec![NetAddr::from_socket(connect)];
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
    let peers_path = dir.path().join("peers");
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
        book.entry_of(&NetAddr::from_socket(connect)).is_none(),
        "loopback is not restored from the peers file"
    );
}

/// An address learned after catch-up takes an old row's place in a full book.
/// The save at shutdown keeps that trade.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_book_saves_the_rows_learned_while_following() {
    let dir = scratch("full-book-save");
    plant_regtest_genesis(dir.path());
    let peers_path = dir.path().join("peers");
    let row = |i: usize| SocketAddr::from(([11, 0, (i >> 8) as u8, i as u8], 18444));
    let mut book = AddrMan::new();
    for i in 0..rbitcoin_net::MAX_ADDR_MAN {
        book.add(row(i));
    }
    book.save(&peers_path).unwrap();

    let mut cfg = tiny_regtest(dir.path());
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    // A pinned peer that refuses and a capped run: catch-up gives up, and the
    // node follows without dialing the book.
    cfg.max_run_secs = Some(60);
    let (refused, pin) = rbitcoin_net::testutil::bind_std_loopback();
    drop(refused);
    cfg.listen.connect = vec![NetAddr::from_socket(pin)];
    cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    let task = tokio::spawn(run_p2p(cfg));
    let health = wait_published_listener(dir.path(), "health", Duration::from_secs(15)).await;
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    wait_node_following(health, "full book").await;
    let token = std::fs::read_to_string(dir.path().join("rpc.token")).unwrap();
    let learned = rpc_post(
        rpc,
        token.trim(),
        r#"{"id":1,"method":"addpeeraddress","params":["12.0.0.1",18444]}"#,
    )
    .await;
    assert_eq!(learned["result"]["success"], true, "{learned}");
    let _ = rpc_post(rpc, token.trim(), r#"{"id":2,"method":"stop","params":[]}"#).await;
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .expect("run_p2p stop timeout")
        .expect("run_p2p join")
        .expect("run_p2p exit ok");

    let saved = AddrMan::load(&peers_path).unwrap();
    let held = |addr: SocketAddr| saved.entry_of(&NetAddr::from_socket(addr)).is_some();
    assert_eq!(saved.len(), rbitcoin_net::MAX_ADDR_MAN);
    assert!(held(SocketAddr::from(([12, 0, 0, 1], 18444))));
    assert!(!held(row(0)), "the evicted row does not come back");
}

/// `--core-zmq-sequence` connects the running node to that Core publisher,
/// and a stop does not wait for it. The first bytes are the ZMTP greeting's
/// signature.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_zmq_sequence_connects_the_running_node() {
    use tokio::io::AsyncReadExt;
    let dir = scratch("core-zmq-sequence");
    plant_regtest_genesis(dir.path());
    let core = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = tiny_regtest(dir.path());
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(60);
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    cfg.core_zmq_sequence = Some(core.local_addr().unwrap());
    let task = tokio::spawn(run_p2p(cfg));
    let (mut conn, _) = tokio::time::timeout(Duration::from_secs(15), core.accept())
        .await
        .expect("the node connects")
        .unwrap();
    let mut signature = [0u8; 10];
    conn.read_exact(&mut signature).await.unwrap();
    assert_eq!((signature[0], signature[9]), (0xff, 0x7f));
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    let token = std::fs::read_to_string(dir.path().join("rpc.token")).unwrap();
    let _ = rpc_post(rpc, token.trim(), r#"{"id":1,"method":"stop","params":[]}"#).await;
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .expect("run_p2p stop timeout")
        .expect("run_p2p join")
        .expect("run_p2p exit ok");
}

/// A start that fails after the subscriber was started takes it down too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_start_ends_the_core_zmq_subscriber() {
    use tokio::io::AsyncReadExt;
    let dir = scratch("core-zmq-failed-start");
    plant_regtest_genesis(dir.path());
    let core = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tor = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = tiny_regtest(dir.path());
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(60);
    cfg.core_zmq_sequence = Some(core.local_addr().unwrap());
    cfg.tor.control = Some(tor.local_addr().unwrap());
    let task = tokio::spawn(run_p2p(cfg));
    let (mut conn, _) = tokio::time::timeout(Duration::from_secs(15), core.accept())
        .await
        .expect("the subscriber connects")
        .unwrap();
    let (control, _) = tor.accept().await.unwrap();
    drop(control);
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .expect("run_p2p returns")
        .expect("run_p2p join")
        .expect_err("Tor control went away");
    tokio::time::timeout(Duration::from_secs(5), conn.read_to_end(&mut Vec::new()))
        .await
        .expect("the subscriber closed its connection")
        .unwrap();
}

/// A capped run whose catch-up did not finish exits without following. It
/// serves no miner and does not say the node is ready. A run that cannot have
/// the datadir leaves the running node's published address alone.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_never_follows_announces_nothing() {
    let dir = scratch("incomplete-capped");
    plant_regtest_genesis(dir.path());
    // No proxy, so the only known peer cannot be dialed.
    let book = book_with(&[], &[onion_addr(7)], &[]);
    book.lock()
        .unwrap()
        .save(&dir.path().join("peers"))
        .unwrap();
    let (held, sv2) = rbitcoin_net::testutil::bind_std_loopback();
    let notified = dir.path().join("notified");
    let mut cfg = headless_node_cfg(dir.path(), Network::Regtest);
    cfg.max_run_secs = Some(1);
    cfg.sv2_tp_listen = Some(sv2);
    cfg.apply_kv("sv2_tp_authority_sec", &"07".repeat(32))
        .unwrap();
    cfg.startup_notify = Some(format!("touch '{}'", notified.display()));
    run_p2p(cfg.clone())
        .await
        .expect("the taken SV2 port is never bound");
    drop(held);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!notified.exists(), "--startup-notify ran");

    let _running = rbitcoin_node::lock::lock_node_dirs(&cfg).unwrap();
    let published = dir.path().join("run").join("health.addr");
    std::fs::create_dir_all(published.parent().unwrap()).unwrap();
    std::fs::write(&published, "127.0.0.1:9\n").unwrap();
    cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
    run_p2p(cfg).await.expect_err("the datadir is locked");
    assert_eq!(
        std::fs::read_to_string(&published).unwrap(),
        "127.0.0.1:9\n"
    );
}

/// `--alert-notify` runs when the block that activates an unknown rule is
/// connected, with no RPC call to list the warning, and runs once. The node
/// goes on while the command does.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alert_notify_runs_once_when_the_warning_appears() {
    const PERIOD: u32 = 144;
    let dir = scratch("alert-notify");
    let signalling = |prev: &bitcoin::block::Header, height: u32| {
        let mut block = rbitcoin_consensus::mine_regtest_paying(
            prev.block_hash(),
            prev.time + 1,
            height,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            vec![],
        );
        block.header.version = bitcoin::block::Version::from_consensus(0x2000_0008);
        while block.header.validate_pow(block.header.target()).is_err() {
            block.header.nonce += 1;
        }
        block
    };
    // The first period signals, so the bit is active from the third. The
    // node starts with the first two, one block short of that.
    plant_regtest_genesis(dir.path());
    let mut tip = rbitcoin_consensus::testutil::regtest_genesis().header;
    {
        let q = Query::open_or_create_layout(tiny_regtest(dir.path()).store_layout()).unwrap();
        let params = rbitcoin_consensus::ChainParams::regtest();
        for height in 1..2 * PERIOD {
            let block = signalling(&tip, height);
            rbitcoin_query::accept_and_connect_block(
                &q,
                &params,
                Height(height),
                &block,
                rbitcoin_consensus::Milestone::NONE,
            )
            .unwrap();
            tip = block.header;
        }
    }

    let alerts = dir.path().join("alerts");
    let ran = || std::fs::read_to_string(&alerts).unwrap_or_default();
    let mut cfg = tiny_regtest(dir.path());
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Off;
    cfg.listen.use_seeds = false;
    cfg.max_run_secs = Some(60);
    cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    cfg.alert_notify = Some(format!("echo %s >> {}; sleep 2", alerts.display()));
    let task = tokio::spawn(run_p2p(cfg));
    let health = wait_published_listener(dir.path(), "health", Duration::from_secs(15)).await;
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    wait_node_following(health, "alert").await;
    let token = std::fs::read_to_string(dir.path().join("rpc.token")).unwrap();
    assert_eq!(ran(), "");

    for height in 2 * PERIOD..2 * PERIOD + 3 {
        let block = signalling(&tip, height);
        tip = block.header;
        let hex = bitcoin::consensus::encode::serialize_hex(&block);
        let body = format!(r#"{{"id":1,"method":"submitblock","params":["{hex}"]}}"#);
        let reply = rpc_post(rpc, token.trim(), &body).await;
        assert!(reply["result"].is_null(), "{reply}");
        assert!(reply["error"].is_null(), "{reply}");
        let deadline = Instant::now() + Duration::from_secs(10);
        while ran().is_empty() {
            assert!(Instant::now() < deadline, "no alert at height {height}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let t0 = Instant::now();
    let info = rpc_post(
        rpc,
        token.trim(),
        r#"{"id":2,"method":"getblockchaininfo","params":[]}"#,
    )
    .await;
    let warning = "Unknown new rules activated (versionbit 3)";
    assert_eq!(info["result"]["warnings"][0], warning, "{info}");
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "the RPC waited for the command"
    );
    let _ = rpc_post(rpc, token.trim(), r#"{"id":3,"method":"stop","params":[]}"#).await;
    tokio::time::timeout(Duration::from_secs(15), task)
        .await
        .expect("run_p2p stop timeout")
        .expect("run_p2p join")
        .expect("run_p2p exit ok");
    assert_eq!(ran(), format!("{warning}\n"), "once");
}

#[test]
fn startup_index_mode_query_flags_and_prune_guard() {
    let run_fresh = |label: &str, cfg: &NodeConfig, check: fn(&Query, &NodeConfig)| {
        let dir = scratch(label);
        let q = Query::open_or_create_tiny(dir.path()).unwrap();
        assert!(!q.store().datadir_hdd() && !q.sh_force_rebuild() && q.sh_auto_rebuild());
        apply_startup_index_mode(&q, cfg, 0).unwrap();
        check(&q, cfg);
    };

    let def = NodeConfig::default();
    assert!(def.sh_auto_rebuild);
    run_fresh("genesis-coinbase", &def, |q, cfg| {
        let want = cfg.chain_params().unwrap().genesis_coinbase_txid;
        assert_eq!(q.genesis_coinbase_txid.get(), Some(&want));
    });

    let mut hdd = NodeConfig::default();
    hdd.datadir_hdd = true;
    run_fresh("datadir-hdd", &hdd, |q, _| assert!(q.store().datadir_hdd()));

    let mut force = NodeConfig::default();
    force.sh_force_rebuild = true;
    run_fresh("sh-force-rebuild", &force, |q, _| {
        assert!(q.sh_force_rebuild())
    });

    let mut no_auto = NodeConfig::default();
    no_auto.sh_auto_rebuild = false;
    run_fresh("sh-auto-rebuild", &no_auto, |q, _| {
        assert!(!q.sh_auto_rebuild())
    });

    let prune_dir = scratch("prune-flag-off");
    let pq = Query::open_or_create_tiny(prune_dir.path()).unwrap();
    pq.set_prune_seqsigwit(true).unwrap();
    let err = apply_startup_index_mode(&pq, &NodeConfig::default(), 0).unwrap_err();
    assert!(
        err.to_string().contains("restart with --prune-seqsigwit"),
        "{err}"
    );
}

/// `--sh-spend-index` is optional: when its files cannot be opened or
/// written the node starts with a warning and without the index.
#[test]
fn a_spend_index_that_does_not_open_does_not_stop_the_start() {
    let dir = scratch("sh-spend-start-io");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let blocked = dir
        .path()
        .join(rbitcoin_query::sh_spend_index::SH_SPEND_KEYS_NAME);
    std::fs::create_dir(&blocked).unwrap();
    std::fs::write(blocked.join("blocker"), b"x").unwrap();
    let mut cfg = NodeConfig::default();
    cfg.shindex = true;
    cfg.sh_spend_index = true;
    rbitcoin_log::capture_logs(true);
    let started = apply_startup_index_mode(&q, &cfg, 0);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    started.unwrap();
    assert!(!q.sh_spend_index_enabled());
    assert!(
        logs.iter()
            .any(|(l, m)| *l == rbitcoin_log::Level::Warn && m.contains("sh-spend-index")),
        "{logs:?}"
    );
}

/// The store-read budget is split across the API surfaces this config
/// turns on. A surface that is off has no minimum, so one surface alone may
/// use the whole budget; with fewer permits than surfaces each still has a
/// minimum of one.
#[test]
fn startup_splits_the_store_read_budget_across_enabled_surfaces() {
    use rbitcoin_query::ApiSurface::{Electrum, Esplora, Rest, Rpc};

    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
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
        let dir = scratch(&format!("read-shares-{label}"));
        let q = Query::open_or_create_tiny(dir.path()).unwrap();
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
    }
}

#[test]
fn startup_index_mode_sh_head_degraded_direct_and_tip() {
    // Degraded marker survives reopen; startup wipes the degraded head while keeping the marker.
    let degraded_dir = scratch("sh-degraded-marker");
    {
        let q = Query::open_or_create_tiny(degraded_dir.path()).unwrap();
        q.mark_sh_degraded("test fault");
        assert!(q.sh_degraded_marker_present());
    }
    let q = Query::open_or_create_tiny(degraded_dir.path()).unwrap();
    assert!(q.sh_degraded_marker_present(), "marker survives the reopen");
    let mut sh_cfg = NodeConfig::default();
    sh_cfg.shindex = true;
    apply_startup_index_mode(&q, &sh_cfg, 0).unwrap();
    assert!(q.sh_degraded_marker_present() && !q.sh_degraded());

    // Without a durable head, --sh-index stays Direct; with a pack-marked head, it resumes Tip.
    let direct_dir = scratch("sh-direct-and-tip");
    let q = Query::open_or_create_tiny(direct_dir.path()).unwrap();
    apply_startup_index_mode(&q, &sh_cfg, 0).unwrap();
    assert!(q.index_mode().unwrap().is_direct());
    publish_empty_packed_sh_shard(&q);
    apply_startup_index_mode(&q, &sh_cfg, 0).unwrap();
    assert!(q.index_mode().unwrap().is_tip());
}

/// `RBITCOIN_SH_FORCE_REBUILD` requests the rebuild before the store opens,
/// so open discards a scripthash index that does not decode instead of
/// failing on it (issue 2354). The store holds a chain, so open does not
/// treat the failure as an unfinished first creation. A first start with the
/// flag creates the store, and one refused for foreign files writes nothing.
#[test]
fn sh_force_rebuild_opens_past_an_index_that_does_not_decode() {
    let dir = scratch("sh-force-rebuild-open");
    plant_regtest_genesis(dir.path());
    let mut cfg = tiny_regtest(dir.path());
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

    let dir = scratch("sh-force-rebuild-first-start");
    let mut cfg = tiny_regtest(dir.path());
    cfg.sh_force_rebuild = true;
    let handle = run_node(cfg).expect("a first start has nothing to rebuild");
    handle.shutdown().unwrap();

    let dir = scratch("sh-force-rebuild-foreign");
    let mut cfg = tiny_regtest(dir.path());
    cfg.sh_force_rebuild = true;
    let store = cfg.store_layout().dir;
    std::fs::create_dir_all(&store).unwrap();
    for name in ["meta", "scripthash.rebuild"] {
        std::fs::write(store.join(name), b"a file of something else").unwrap();
    }
    assert!(run_node(cfg).is_err());
    assert_eq!(std::fs::read_dir(&store).unwrap().count(), 2);
    assert_eq!(
        std::fs::read(store.join("scripthash.rebuild")).unwrap(),
        b"a file of something else"
    );
}

/// The tweak watermark is behind the tip and the keep file is gone.
/// Startup has to say the repair failed. It must not advance prune height.
#[test]
fn startup_reports_a_tweak_repair_that_cannot_read_the_keep_file() {
    let dir = scratch("tweak-repair-miss");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut script = rbitcoin_primitives::P2TR_PREFIX.to_vec();
    script.extend_from_slice(&[0x11; 32]);
    connect_coinbase_block0(&q, 0xcb, script);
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
}

/// Tweak-file metadata is not part of an unpruned start. A prune start that
/// would cut the stem without `--sp-tweaks` still has to read it, and a
/// stat error there stays fatal.
#[cfg(unix)]
#[test]
fn startup_ignores_unreadable_tweak_metadata_unless_it_would_cut() {
    // A self-referencing `meta` makes `stat` return ELOOP for every uid,
    // including a runner that ignores mode 000.
    let hide = |dir: &Path| {
        let idx = dir.join("sp_tweaks.idx");
        std::fs::create_dir_all(&idx).unwrap();
        std::os::unix::fs::symlink("meta", idx.join("meta")).unwrap();
    };

    let dir = scratch("tweak-meta-unused");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    hide(dir.path());
    apply_startup_index_mode(&q, &NodeConfig::default(), 0).unwrap();

    let dir = scratch("tweak-meta-cut");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    connect_coinbase_block0(&q, 0xcd, vec![0x51]);
    assert!(q.store().txs.seqsigwit_loc.count() > 0);
    let body = dir.path().join("seqsigwit.body");
    let before = std::fs::metadata(&body).unwrap().len();
    hide(dir.path());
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
}

/// A store flush that fails at exit fails the stop, so the process exits
/// non-zero and a service manager sees it (#2144 review).
#[test]
fn a_failed_store_flush_at_exit_is_the_exit_error() {
    let dir = scratch("exit-flush-fails");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    connect_coinbase_block0(&q, 0xcc, vec![0x51]);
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
    let hub = rbitcoin_net::testutil::regtest_hub(q);
    flush_store_for_exit(&hub, &shutdown);
    assert!(shutdown.result().is_err(), "a failed store flush exited 0");
}

/// A full disk at tip connect stops the process and logs the file and the OS
/// error. The file refuses writes until it is reopened, so a node that stayed
/// up would serve the old tip for good. Freed space and a restart follow the
/// chain again (#2915). `refused` is a file that failed under catch-up, which
/// does not go through the hub: the first tip connect after it stops the node.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_full_disk_at_tip_connect_stops_the_node() {
    use rbitcoin_store::io_handle::{arm_fail_hwm_pwrites, arm_fallocate_limit, FaultGuard};
    for (table, logged) in [
        ("header", "os error 28"),
        ("header alone", "os error 28"),
        ("header batch", "os error 28"),
        ("tx", "os error 28"),
        ("tx write", "a Class A header write failed"),
        ("refused", "reopen"),
    ] {
        let dir = scratch(&format!("disk-full-{}", table.replace(' ', "-")));
        let q = Query::open_or_create_tiny(dir.path()).unwrap();
        let hub = rbitcoin_net::testutil::regtest_hub(q);
        hub.confirm_empty_regtest(1).unwrap();
        let shutdown = node_shutdown(&hub.query);
        stop_on_store_fault(&hub, &shutdown);
        let block = rbitcoin_consensus::mine_empty_regtest(
            hub.tip_hash().unwrap(),
            hub.tip_header().unwrap().time + 1,
            2,
        );
        let next =
            rbitcoin_consensus::mine_empty_regtest(block.block_hash(), block.header.time + 1, 3)
                .header;

        let store = hub.query.store();
        let file = match table {
            "header" | "header alone" | "header batch" | "refused" => &store.headers.body,
            _ => &store.txs.body.body,
        };
        let armed = [file.write_handle(), file.io_handle()].map(FaultGuard::handle);
        match table {
            "tx write" => arm_fail_hwm_pwrites(file.io_handle(), 8),
            "refused" => file.poison(),
            _ => {
                // No room past the bytes in use.
                let used = file.logical_len();
                file.release_to_len(used).unwrap();
                arm_fallocate_limit(file.write_handle(), used, false);
            }
        }
        // Logs are captured per thread, so on the thread that connects.
        let (err, lines) = rbitcoin_net::tip_accept::run_on_tip_accept(|| {
            capture_logs_during(|| {
                match table {
                    "header alone" => hub.ensure_header(&block.header),
                    "header batch" => hub.ensure_headers_batch(&[block.header, next]).map(drop),
                    _ => hub.accept_received_on_lane(block.clone(), false).map(drop),
                }
                .unwrap_err()
            })
        });
        assert!(err.is_local_fault(), "{table}: {err}");
        assert!(!hub.is_block_invalid(&block.block_hash()));
        assert!(shutdown.requested(), "{table}: the node keeps running");
        let errors: Vec<_> = lines
            .iter()
            .filter(|(level, _)| *level == rbitcoin_log::Level::Error)
            .collect();
        assert_eq!(errors.len(), 1, "{table}: {errors:?}");
        assert!(errors[0].1.contains(logged), "{table}: {errors:?}");

        // The shutdown flush ends, and the exit stays an error.
        flush_store_for_exit(&hub, &shutdown);
        shutdown.result().unwrap_err();
        drop(armed);
        drop(hub);

        let q = Query::open_or_create_tiny(dir.path()).unwrap();
        let hub = rbitcoin_net::testutil::regtest_hub(q);
        hub.accept_received_block(block.clone()).unwrap();
        assert_eq!(hub.tip_hash(), Some(block.block_hash()), "{table}");
    }
}

/// Catch-up can end on a store that already failed. The next tip move can be
/// a reorg, which meets the failure before it writes anything.
#[cfg(unix)]
#[tokio::test]
async fn a_reorg_on_a_failed_store_stops_the_node() {
    use bitcoin::hashes::Hash;
    use rbitcoin_store::io_handle::{arm_fail_pwrite, FaultGuard};
    for (failed, reorg) in [
        ("tip flush", "branch"),
        ("tip flush", "invalidate"),
        ("tip flush", "rewind"),
        ("block index", "branch"),
        ("block index", "invalidate"),
        ("block index", "rewind"),
        ("block index", "reconsider"),
    ] {
        let name = format!("{failed} {reorg}");
        let dir = scratch(&format!("failed-store-{}", name.replace(' ', "-")));
        let open = || {
            let q = Query::open_or_create_tiny(dir.path()).unwrap();
            rbitcoin_net::testutil::regtest_hub(q)
        };
        let hub = open();
        hub.confirm_empty_regtest(1).unwrap();
        hub.flush_for_shutdown().unwrap();
        drop(hub);
        // Reopened so that the tip is only in the store, with the index read
        // from its files, as on a long chain.
        let hub = rbitcoin_store::array_table::with_class_c_inram_max_bytes(0, open);
        let shutdown = node_shutdown(&hub.query);
        stop_on_store_fault(&hub, &shutdown);
        let tip = hub.tip_hash().unwrap();
        let genesis = hub.header_of(&tip).unwrap().prev_blockhash;
        let time = hub.tip_header().unwrap().time;
        let side = rbitcoin_consensus::mine_empty_regtest(genesis, time + 1, 1);
        let child = rbitcoin_consensus::mine_empty_regtest(side.block_hash(), time + 2, 2);
        hub.accept_received_block(side.clone()).unwrap();
        if reorg == "reconsider" {
            let hub = &hub;
            rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.invalidate_block_inner(tip))
                .unwrap();
        }
        let before = hub.tip_hash();

        if failed == "tip flush" {
            *hub.query.tip_flush.lock().unwrap() = rbitcoin_query::connect::TipFlush::Failed;
        } else {
            let index = &hub.query.store().header_txs;
            let _armed = FaultGuard::handle(index.first.file.io_handle());
            arm_fail_pwrite(index.first.file.io_handle(), 1);
            let (fk, _) = hub
                .query
                .get_header_by_hash(&tip.to_byte_array())
                .unwrap()
                .unwrap();
            let (first, count) = index.get_range(fk).unwrap().unwrap();
            index
                .put_range(&rbitcoin_store::ClassCWrite::new(), fk, first, count)
                .unwrap_err();
        }
        let moved = rbitcoin_net::tip_accept::run_on_tip_accept(|| match reorg {
            "branch" => hub.accept_received_on_lane(child, false).map(drop),
            "invalidate" => hub.invalidate_block_inner(tip),
            "reconsider" => hub.reconsider_block_inner(tip),
            _ => hub.rewind_to_height_inner(0, true).map(drop),
        });
        // `reconsiderblock` only drops the mark when no branch can be read.
        match moved {
            Err(e) => assert!(e.is_local_fault(), "{name}: {e}"),
            Ok(()) => assert_eq!(reorg, "reconsider"),
        }
        assert!(shutdown.requested(), "{name}: the node keeps running");
        assert_eq!(hub.tip_hash(), before, "{name}");
    }
}

/// A pack-marked head whose inclusion floor is behind the tip must not open
/// Electrum. Tip follow still starts so write-behind can catch up.
#[test]
fn enter_tip_mode_does_not_ready_electrum_when_inclusion_lags() {
    let dir = scratch("tip-gate");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    publish_empty_packed_sh_shard(&q);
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
    q.connect_block(Height(tip.0 + 1), &h, &txs).unwrap();
}

/// Tip entry and the in-place rebuild must not both own the scripthash build.
/// The rebuild has wiped the index and parks; tip entry then runs. It has to
/// wait for the rebuild instead of starting its own cold build on the same
/// files, and once the rebuild is done the node is in Tip with a head that
/// still takes appends.
#[test]
fn enter_tip_mode_waits_for_an_in_flight_sh_rebuild() {
    use std::sync::mpsc;
    let (_dir, q, key) = degraded_heavy_query("tip-owner");
    let (tx, rx) = mpsc::channel::<bool>();
    let rebuild = q.begin_sh_rebuild(None).unwrap().expect("degraded rebuild");
    rebuild.drain_and_wipe(None).unwrap();
    let tip_entry = {
        let q = Arc::clone(&q);
        std::thread::spawn(move || {
            let gates = enter_tip_mode(&q, None, true);
            tx.send(gates.sh_tip_ready).unwrap();
        })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while q.sh_build_waiters() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "tip entry ran its own build while the rebuild owned it"
        );
        std::thread::yield_now();
    }
    assert!(
        rx.try_recv().is_err(),
        "tip entry finished while the rebuild still held ownership"
    );
    rebuild.collect(None).unwrap();
    rebuild.publish().unwrap();
    tip_entry.join().unwrap();
    let ready = rx.recv().unwrap();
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

/// Tip entry leaves a degraded index to the supervisor, ends the build-owner
/// wait on cancel, and avoids naming `scripthash.cold_progress` when cancelled
/// before any extract exists.
#[test]
fn enter_tip_mode_degraded_and_cancel_paths() {
    let (_dir, q, _key) = degraded_heavy_query("tip-degraded");
    let gates = enter_tip_mode(&q, None, true);
    assert!(
        gates.tip_follow_ready
            && !gates.sh_tip_ready
            && q.sh_degraded()
            && !q.index_mode().unwrap().is_direct()
    );
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    assert!(enter_tip_mode(&q, None, true).sh_tip_ready);

    let (_dir2, q2, _key2) = degraded_heavy_query("tip-cancel-owner");
    let _owner = q2.sh_build_acquire(None).unwrap();
    let gates = enter_tip_mode(&q2, Some(Arc::new(AtomicBool::new(true))), true);
    assert!(gates.tip_follow_ready && !gates.sh_tip_ready);

    let dir = scratch("tip-cancel");
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(
        !q.store().path().join("scripthash.cold_progress").is_file()
            && !q.store().path().join("scripthash.unsorted").is_dir()
    );
    let (gates, lines) =
        capture_logs_during(|| enter_tip_mode(&q, Some(Arc::new(AtomicBool::new(true))), true));
    assert!(gates.tip_follow_ready && !gates.sh_tip_ready);
    let joined = lines
        .iter()
        .map(|(_, line)| line.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !joined.contains("scripthash.cold_progress")
            && joined.contains("cancelled before a durable scripthash extract"),
        "unexpected cancel warn:\n{joined}"
    );
}

/// `enter_tip_mode` panics on a Tokio reactor worker thread and runs cleanly
/// inside `spawn_blocking` with a `BlockingRegion`.
#[test]
fn enter_tip_mode_requires_blocking_region_off_reactor() {
    let dir = scratch("tip-reactor-blocking");
    let query = Arc::new(Query::open_or_create_tiny(dir.path()).unwrap());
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
}

/// Direct catch-up, a failed materialize, and `--sh-index` off do not start
/// the appender. A durable Tip head starts one `rbtc-sh-wb`. A second start
/// does not spawn another.
#[test]
fn sh_writebehind_starts_only_after_tip_entry() {
    let dir = scratch("sh-wb-gate");
    let query = Arc::new(Query::open_or_create_tiny(dir.path()).unwrap());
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
    stop.store(true, Ordering::SeqCst);
    slot.take().expect("rbtc-sh-wb").join().expect("rbtc-sh-wb");
}

#[tokio::test]
async fn max_run_deadline_wakes_without_the_perf_tick() {
    let mut perf = primed_interval(Duration::from_secs(30)).await;
    let mut stale = primed_interval(Duration::from_secs(30)).await;
    let mut refill = primed_interval(Duration::from_secs(30)).await;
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

/// Paused-clock `await_seed_book` journeys: proxy seed wait ignores a
/// self-announce and ends on a learned reply, shutdown, or deadline, while seed
/// node retry continues even when another addr-fetch session is live.
#[tokio::test(start_paused = true)]
async fn await_seed_book_reply_retry_shutdown_and_deadline() {
    use std::sync::atomic::AtomicU64;

    let (peers, mut rx) = peer_hub_with_dialer();
    let signet = Network::Signet;
    let shared = Arc::new(Mutex::new(AddrMan::new()));
    shared
        .lock()
        .unwrap()
        .add_addr("1.2.3.4:38333".parse().unwrap());
    let replies = Arc::new(AtomicU64::new(0));
    let sd = Shutdown::new();
    let short = Duration::from_millis(50);

    let at: SocketAddr = "127.0.0.1:38333".parse().unwrap();
    let answering = register_peer(&peers, NetAddr::Ip(at), PeerConnType::AddrFetch);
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

    // Seed node retry continues while another addr-fetch session is live.
    let (peers, mut rx) = peer_hub_with_dialer();
    let shared = Arc::new(Mutex::new(AddrMan::new()));
    let _dns_seed = register_peer(&peers, NetAddr::Ip(at), PeerConnType::AddrFetch);
    let seed_addr: NetAddr = "1.2.3.4:38333".parse().unwrap();
    let book = await_seed_book(
        &shared,
        &Shutdown::new(),
        || false,
        short,
        Duration::from_millis(400),
        || redial_seed_nodes(&peers, &[seed_addr]),
    )
    .await;
    assert!(book.is_none());
    let req = rx.try_recv().expect("the seed node is asked again");
    assert_eq!(req.typ, PeerConnType::AddrFetch);
    assert_eq!(req.target, rbitcoin_net::DialTarget::from_net(seed_addr));
    assert!(rx.try_recv().is_err(), "a seed in flight is not stacked");
}

/// Core's `ThreadDNSAddressSeed`: an empty book asks the DNS seeds at
/// once. A known book waits 11 s (5 min past 1,000 rows, rechecked every
/// 11 s) and skips the seeds once two outbound full-relay peers are up.
/// Short of that, the seeds are asked after the wait.
///
/// The clock is paused, so the waits are not wall time.
#[tokio::test(start_paused = true)]
async fn dns_seeds_wait_for_known_peers_first() {
    use std::sync::atomic::AtomicUsize;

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
    use rbitcoin_esplora::server::EsploraListen;
    use rbitcoin_net::MempoolHub;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let dir = scratch("esplora-max-inflight");
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
    ));
    let mp = MempoolHub::open(dir.path().join("mempool"), Arc::clone(&hub.query)).unwrap();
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
}

#[tokio::test]
async fn wallet_listeners_stay_unbound_when_not_ready() {
    use rbitcoin_consensus::ChainParams;
    use rbitcoin_esplora::server::EsploraListen;
    use rbitcoin_net::MempoolHub;
    use std::sync::atomic::AtomicU8;

    let dir = scratch("wallet-listeners-gate");
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
    ));
    let mp = MempoolHub::open(dir.path().join("mempool"), Arc::clone(&hub.query)).unwrap();
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listen = Arc::new(AtomicU8::new(0));
    let params = ChainParams::regtest();
    let shutdown = Shutdown::new();

    let (handles, bridge, _) = start_electrum_if_ready(
        false,
        Some(addr),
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
    assert!(handles.is_empty() && bridge.is_none());

    let handles = start_esplora_if_ready(
        false,
        Some(EsploraListen::Tcp(addr)),
        Network::Regtest,
        None,
        1,
        rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
        Vec::new(),
        rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
        &shutdown,
        Arc::clone(&hub),
        &mp,
    )
    .await
    .unwrap();
    assert!(handles.is_empty());
}

/// Outbound refill rules: skips live addresses, enforces one automatic
/// outbound per `/16` (including in-flight dials and manual peers, excluding
/// inbound), grants onion and I2P slots when missing, and fills noban hubs up
/// to `--max-outbound`.
#[test]
fn refill_outbound_groups_noban_and_overlay_opportunities() {
    // Live inbound address is skipped without blocking the open slot.
    let (peers, mut rx) = peer_hub_with_dialer();
    let taken: SocketAddr = "45.1.0.1:18444".parse().unwrap();
    let next: SocketAddr = "45.2.0.1:18444".parse().unwrap();
    let later: SocketAddr = "45.3.0.1:18444".parse().unwrap();
    let _inbound = register_peer(&peers, NetAddr::Ip(taken), PeerConnType::Inbound);
    refill_outbound_full_relay(
        &NodeConfig::default(),
        &peers,
        &book_with(&[taken, next, later], &[], &[]),
        1,
    );
    assert_eq!(dial_sockets(&mut rx), vec![next]);

    // Eclipse F2: one outbound per /16, and in-flight dials hold their /16.
    let (peers, mut rx) = peer_hub_with_dialer();
    let mut rows = Vec::new();
    for host in 1..=8u8 {
        rows.push(SocketAddr::from(([44, 1, 0, host], 18444)));
        rows.push(SocketAddr::from(([44, 2, 0, host], 18444)));
    }
    let shared = book_with(&rows, &[], &[]);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
    let held: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    let dialed: Vec<String> = held.iter().map(|r| r.target.to_string()).collect();
    assert_eq!(dialed, vec![rows[0].to_string(), rows[1].to_string()]);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
    assert!(dial_sockets(&mut rx).is_empty());
    drop(held);

    // An IPv4-only host: every IPv6 dial ends at once. The last slot goes to
    // an IPv4 row after three of them (#2787).
    let (peers, mut rx) = peer_hub_with_dialer();
    let live = NetAddr::Ip("45.1.0.1:18444".parse().unwrap());
    let _live = register_peer(&peers, live, PeerConnType::OutboundFullRelay);
    let v4: SocketAddr = "45.2.0.1:18444".parse().unwrap();
    let mut rows: Vec<SocketAddr> = (1..=6)
        .map(|i| format!("[2606:470{i}::1]:18444").parse().unwrap())
        .collect();
    rows.push(v4);
    let shared = book_with(&rows, &[], &[]);
    let dialed: Vec<SocketAddr> = (0..4)
        .flat_map(|_| {
            refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 2);
            dial_sockets(&mut rx)
        })
        .collect();
    assert_eq!(dialed.len(), 4, "{dialed:?}");
    assert!(dialed[..3].iter().all(SocketAddr::is_ipv6), "{dialed:?}");
    assert_eq!(dialed[3], v4);

    // Manual peers hold their /16; inbound peers do not.
    let (peers, mut rx) = peer_hub_with_dialer();
    let _in = register_peer(
        &peers,
        NetAddr::Ip("45.1.0.1:18444".parse().unwrap()),
        PeerConnType::Inbound,
    );
    let _manual = register_peer(
        &peers,
        NetAddr::Ip("45.2.0.1:18444".parse().unwrap()),
        PeerConnType::Manual,
    );
    let beside_inbound: SocketAddr = "45.1.0.2:18444".parse().unwrap();
    let beside_manual: SocketAddr = "45.2.0.2:18444".parse().unwrap();
    refill_outbound_full_relay(
        &NodeConfig::default(),
        &peers,
        &book_with(&[beside_manual, beside_inbound], &[], &[]),
        4,
    );
    assert_eq!(dial_sockets(&mut rx), vec![beside_inbound]);

    // Single open slot picks onion when no overlay outbound is live (#1511),
    // and stays clearnet when an outbound onion peer is already live.
    let onion: NetAddr = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
        .parse()
        .unwrap();
    let (peers, rows) = diversity_hub();
    peers.unregister(rows[15].id);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let shared = book_with(
        &[
            "46.6.0.1:8333".parse().unwrap(),
            "46.7.0.1:8333".parse().unwrap(),
        ],
        &[onion],
        &[],
    );
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 16);
    assert_eq!(dial_strings(&mut rx), vec![onion.to_string()]);

    let (peers, mut rx) = peer_hub_with_dialer();
    let live: NetAddr = "vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd.onion:8333"
        .parse()
        .unwrap();
    let _live = register_peer(&peers, live, PeerConnType::OutboundFullRelay);
    let a: SocketAddr = "45.6.0.1:8333".parse().unwrap();
    refill_outbound_full_relay(
        &NodeConfig::default(),
        &peers,
        &book_with(&[a], &[onion], &[]),
        2,
    );
    assert_eq!(dial_strings(&mut rx), vec![a.to_string()]);

    // Tor and inbound I2P must not satisfy the automatic I2P objective.
    let (peers, mut rx) = peer_hub_with_dialer();
    let sock: SocketAddr = "45.6.0.1:8333".parse().unwrap();
    let i2p = i2p_addr(53);
    register_peer(&peers, NetAddr::Ip(sock), PeerConnType::OutboundFullRelay);
    register_peer(&peers, onion_addr(51), PeerConnType::OutboundFullRelay);
    register_peer(&peers, i2p_addr(52), PeerConnType::Inbound);
    let shared = book_with(&["45.7.0.1:8333".parse().unwrap()], &[], &[i2p]);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    let held = rx
        .try_recv()
        .expect("missing I2P must receive the free slot");
    assert_eq!(held.target.to_string(), i2p.to_string());
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    assert!(rx.try_recv().is_err(), "pending I2P owns its slot");
    drop(held);

    let manual = register_peer(&peers, i2p, PeerConnType::Manual);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    assert_eq!(dial_strings(&mut rx), vec!["45.7.0.1:8333"]);
    peers.unregister(manual.id);
    shared
        .lock()
        .unwrap()
        .set_only_net(vec![rbitcoin_net::OnlyNet::Ipv4]);
    refill_outbound_full_relay(&NodeConfig::default(), &peers, &shared, 3);
    assert_eq!(dial_strings(&mut rx), vec!["45.7.0.1:8333"]);

    // `--trusted` sets noban: empty hub dials to max-outbound and stops once full.
    let (peers, mut rx) = peer_hub_with_dialer();
    peers.set_noban(true);
    let a: SocketAddr = "45.4.0.1:18444".parse().unwrap();
    let b: SocketAddr = "45.5.0.1:18444".parse().unwrap();
    let shared = book_with(&[a, b], &[], &[]);
    let cfg = NodeConfig::default();
    refill_outbound_full_relay(&cfg, &peers, &shared, 2);
    assert_eq!(
        dial_sockets(&mut rx).len(),
        2,
        "--trusted must still dial the book"
    );
    let _a = register_peer(&peers, NetAddr::Ip(a), PeerConnType::OutboundFullRelay);
    let _b = register_peer(&peers, NetAddr::Ip(b), PeerConnType::OutboundFullRelay);
    refill_outbound_full_relay(&cfg, &peers, &shared, 2);
    assert!(
        dial_sockets(&mut rx).is_empty(),
        "a noban hub already at --max-outbound must not queue another wave"
    );
}

/// Stale-tip replacement skips occupied `/16` groups and banned candidates,
/// and replaces a sole evicted onion peer with another overlay address.
#[test]
fn stale_rotation_skips_occupied_banned_and_replaces_sole_onion() {
    let peers = rbitcoin_net::PeerHub::new();
    let a: SocketAddr = "45.1.0.1:8333".parse().unwrap();
    let b: SocketAddr = "45.2.0.1:8333".parse().unwrap();
    let evicted = register_peer(&peers, NetAddr::Ip(a), PeerConnType::OutboundFullRelay);
    let _b = register_peer(&peers, NetAddr::Ip(b), PeerConnType::OutboundFullRelay);
    let shared = book_with(
        &[
            "45.2.0.2:8333".parse().unwrap(),
            "45.1.0.2:8333".parse().unwrap(),
        ],
        &[],
        &[],
    );
    assert!(stale_follow_replacement(&peers, &shared, evicted.id, 2).is_empty());
    let free: SocketAddr = "45.3.0.1:8333".parse().unwrap();
    shared.lock().unwrap().add(free);
    assert_eq!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2),
        vec![NetAddr::Ip(free)]
    );

    let peers = rbitcoin_net::PeerHub::new();
    let evicted = register_peer(&peers, NetAddr::Ip(a), PeerConnType::OutboundFullRelay);
    let banned: SocketAddr = "45.3.0.1:8333".parse().unwrap();
    let shared = book_with(&[banned], &[], &[]);
    let target = rbitcoin_net::ban::parse_ban_target("45.3.0.1").unwrap();
    peers
        .ban_add(target, peers.now_secs() + 3600, false)
        .unwrap();
    assert!(stale_follow_replacement(&peers, &shared, evicted.id, 2).is_empty());
    let free: SocketAddr = "45.4.0.1:8333".parse().unwrap();
    shared.lock().unwrap().add(free);
    assert_eq!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2),
        vec![NetAddr::Ip(free)]
    );

    let peers = rbitcoin_net::PeerHub::new();
    let live: NetAddr = "vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd.onion:8333"
        .parse()
        .unwrap();
    let onion: NetAddr = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
        .parse()
        .unwrap();
    let evicted = register_peer(&peers, live, PeerConnType::OutboundFullRelay);
    let _clear = register_peer(
        &peers,
        NetAddr::Ip("45.8.0.1:8333".parse().unwrap()),
        PeerConnType::OutboundFullRelay,
    );
    let shared = book_with(&["45.9.0.1:8333".parse().unwrap()], &[live, onion], &[]);
    assert_eq!(
        stale_follow_replacement(&peers, &shared, evicted.id, 2),
        vec![onion],
        "evicting the only onion peer frees the overlay slot, not its address"
    );
}

/// Publishing the listener file wakes a waiter that is already parked.
#[tokio::test]
async fn publish_listener_addr_wakes_the_waiter() {
    tokio::time::pause();
    let dir = scratch("listener-wake");
    let dir_wait = dir.path().to_path_buf();
    let wait = tokio::spawn(async move {
        wait_published_listener(&dir_wait, "rpc", Duration::from_secs(2)).await
    });
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    let addr: SocketAddr = "127.0.0.1:18444".parse().unwrap();
    publish_listener_addr(dir.path(), "rpc", addr);
    tokio::task::yield_now().await;
    let got = tokio::time::timeout(Duration::ZERO, wait).await;
    tokio::time::resume();
    let got = got
        .expect("publish left the waiter on the file poll")
        .expect("waiter");
    assert_eq!(got, addr);
}

fn plant_regtest_genesis(dir: &Path) {
    let cfg = tiny_regtest(dir);
    let q = Query::open_or_create_layout(cfg.store_layout()).unwrap();
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = rbitcoin_consensus::genesis_block(&params);
    rbitcoin_query::accept_and_connect_block(
        &q,
        &params,
        Height::GENESIS,
        &genesis,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
}

/// Empty datadirs open on mainnet, matching regtest genesis opens, and a
/// regtest datadir opened as mainnet refuses before touching peers or RPC.
#[tokio::test]
async fn datadir_open_matches_network_and_refuses_foreign_genesis_early() {
    let empty_dir = scratch("empty-main");
    tokio::time::timeout(
        Duration::from_secs(60),
        run_p2p(headless_node_cfg(empty_dir.path(), Network::Mainnet)),
    )
    .await
    .expect("empty datadir must open")
    .expect("empty datadir must open");

    let reg_dir = scratch("match-regtest");
    plant_regtest_genesis(reg_dir.path());
    tokio::time::timeout(
        Duration::from_secs(60),
        run_p2p(headless_node_cfg(reg_dir.path(), Network::Regtest)),
    )
    .await
    .expect("matching network must open")
    .expect("matching network must open");

    let wrong_dir = scratch("wrong-net");
    plant_regtest_genesis(wrong_dir.path());
    let p2p_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let rpc_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (p2p, rpc) = (p2p_l.local_addr().unwrap(), rpc_l.local_addr().unwrap());
    drop((p2p_l, rpc_l));
    let mut cfg = headless_node_cfg(wrong_dir.path(), Network::Mainnet).with_p2p_listen(p2p);
    cfg.rpc.listen = Some(rpc);
    cfg.rpc.socket = true;
    let msg = tokio::time::timeout(Duration::from_secs(60), run_p2p(cfg))
        .await
        .expect("wrong datadir must refuse before the run cap")
        .expect_err("wrong datadir must refuse")
        .to_string();
    let stored = rbitcoin_consensus::ChainParams::regtest()
        .genesis_hash
        .to_string();
    assert!(
        msg.contains("Wrong datadir for network") && msg.contains(&stored),
        "{msg}"
    );
    assert!(
        !wrong_dir.path().join("peers").exists()
            && !wrong_dir.path().join("rpc.sock").exists()
            && !wrong_dir.path().join("rpc.token").exists()
    );
    assert!(
        std::net::TcpStream::connect_timeout(&p2p, Duration::from_millis(200)).is_err()
            && std::net::TcpStream::connect_timeout(&rpc, Duration::from_millis(200)).is_err()
    );
}

fn tiny_signet(dir: &Path, challenge: Option<&str>) -> NodeConfig {
    let mut cfg = NodeConfig::default()
        .with_datadir(dir)
        .with_network(Network::Signet)
        .with_tiny_heads();
    cfg.signet_challenge =
        challenge.map(|c| rbitcoin_node::config::parse_signet_challenge(c).unwrap());
    cfg
}

fn open_and_close(cfg: NodeConfig) -> Result<(), rbitcoin_node::NodeError> {
    run_node(cfg)?.shutdown()
}

/// Signet datadirs reopen under their own challenge and refuse a different
/// custom or default signet challenge with the stored/started magic bytes.
#[test]
fn datadir_signet_challenge_reopen_and_mismatch_refusal() {
    let dir = scratch("net-signet-custom");
    open_and_close(tiny_signet(dir.path(), Some("51"))).expect("first open");
    open_and_close(tiny_signet(dir.path(), Some("51"))).expect("same challenge reopens");
    let text = open_signet_err(dir.path(), Some("52"));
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
    assert!(
        text.contains("Wrong datadir for network?")
            && text.contains(&format!(
                "stored network signet {}",
                bitcoin::p2p::Magic::from_bytes(stored)
            ))
            && text.contains(&format!(
                "started network signet {}",
                bitcoin::p2p::Magic::from_bytes(started)
            )),
        "{text}"
    );

    let def_dir = scratch("net-default");
    open_and_close(tiny_signet(def_dir.path(), None)).expect("default signet opens");
    let err1 = open_signet_err(def_dir.path(), Some("51"));
    assert!(err1.contains("stored network signet 0a03cf40"), "{err1}");
    let err2 = open_signet_err(def_dir.path(), Some(""));
    assert!(err2.contains("Wrong datadir for network?"), "{err2}");
    open_and_close(tiny_signet(def_dir.path(), None)).expect("default signet reopens");
}

/// Missing or empty markers adopt the started network (including legacy signet
/// adopting the first challenge passed), whereas foreign genesis refusal writes
/// no marker.
#[test]
fn datadir_network_marker_adoption_and_foreign_refusal() {
    let dir = scratch("net-legacy");
    open_and_close(tiny_signet(dir.path(), Some("51"))).expect("first open");
    std::fs::remove_file(dir.path().join(NETWORK_MARKER)).expect("marker written on create");
    let (reopened, lines) =
        capture_logs_during(|| open_and_close(tiny_signet(dir.path(), Some("51"))));
    reopened.expect("legacy datadir opens");
    assert!(
        lines
            .iter()
            .any(|(_, l)| l.contains("no network marker") && l.contains("adopting signet")),
        "no adopt line in {lines:?}"
    );
    assert!(open_and_close(tiny_signet(dir.path(), Some("52"))).is_err());

    let no_adopt = scratch("net-no-adopt");
    plant_regtest_genesis(no_adopt.path());
    let mainnet = tiny_regtest(no_adopt.path()).with_network(Network::Mainnet);
    assert!(open_and_close(mainnet).is_err() && !no_adopt.path().join(NETWORK_MARKER).exists());
    open_and_close(tiny_regtest(no_adopt.path())).expect("regtest datadir still opens");

    let first = scratch("net-legacy-first");
    open_and_close(tiny_signet(first.path(), Some("51"))).expect("first open");
    std::fs::remove_file(first.path().join(NETWORK_MARKER)).expect("marker written on create");
    open_and_close(tiny_signet(first.path(), Some("52"))).expect("legacy datadir adopts 52");
    assert!(open_signet_err(first.path(), Some("51")).contains("Wrong datadir for network?"));

    let empty = scratch("net-empty");
    open_and_close(tiny_signet(empty.path(), Some("51"))).expect("first open");
    std::fs::write(empty.path().join(NETWORK_MARKER), "").unwrap();
    let (reopened, lines) =
        capture_logs_during(|| open_and_close(tiny_signet(empty.path(), Some("51"))));
    reopened.expect("empty marker adopts");
    assert!(lines.iter().any(|(_, l)| l.contains("adopting signet")));
    assert!(open_and_close(tiny_signet(empty.path(), Some("52"))).is_err());
}

/// The marker write is synced: the datadir entry for the renamed file is
/// fsynced before the store opens for work.
#[cfg(all(unix, debug_assertions))]
#[test]
fn marker_write_syncs_the_datadir() {
    let dir = scratch("net-sync");
    rbitcoin_store::file::arm_fsync_dir_trace();
    let opened = open_and_close(tiny_signet(dir.path(), Some("51")));
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    opened.expect("first open");
    assert!(
        synced.contains(&dir.path().to_path_buf()),
        "datadir not fsynced: {synced:?}"
    );
}

/// Marker writes ignore a symlinked temp file, and oversized or symlinked
/// markers fail with a short bounded error.
#[cfg(unix)]
#[test]
fn marker_refuses_oversized_and_symlink_paths() {
    let link_dir = scratch("net-tmp-link");
    let victim = link_dir.path().join("victim");
    std::fs::write(&victim, "keep me\n").unwrap();
    std::os::unix::fs::symlink(
        &victim,
        link_dir.path().join(format!("{NETWORK_MARKER}.tmp")),
    )
    .unwrap();
    open_and_close(tiny_signet(link_dir.path(), Some("51"))).expect("first open");
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "keep me\n");
    assert!(
        !std::fs::symlink_metadata(link_dir.path().join(NETWORK_MARKER))
            .unwrap()
            .file_type()
            .is_symlink()
    );

    let dir = scratch("net-huge");
    open_and_close(tiny_signet(dir.path(), Some("51"))).expect("first open");
    let huge = "x".repeat(1 << 20);
    std::fs::write(dir.path().join(NETWORK_MARKER), &huge).unwrap();
    let msg = open_signet_err(dir.path(), Some("51"));
    assert!(
        msg.len() < 512 && msg.contains("longer than 64 bytes"),
        "{msg}"
    );

    std::fs::write(dir.path().join(NETWORK_MARKER), "x".repeat(64)).unwrap();
    let msg64 = open_signet_err(dir.path(), Some("51"));
    assert!(!msg64.contains("longer than 64 bytes"), "{msg64}");

    std::fs::write(dir.path().join(NETWORK_MARKER), "x".repeat(65)).unwrap();
    let msg65 = open_signet_err(dir.path(), Some("51"));
    assert!(msg65.contains("longer than 64 bytes"), "{msg65}");

    let target = dir.path().join("elsewhere");
    std::fs::write(&target, &huge).unwrap();
    std::fs::remove_file(dir.path().join(NETWORK_MARKER)).unwrap();
    std::os::unix::fs::symlink(&target, dir.path().join(NETWORK_MARKER)).unwrap();
    let link_msg = open_signet_err(dir.path(), Some("51"));
    assert!(
        link_msg.len() < 512,
        "error carries the file: {} bytes",
        link_msg.len()
    );
}

/// A failed Class A sync stops the node with an error, so it exits
/// non-zero instead of failing every later block. `run_p2p` takes its
/// shutdown from [`node_shutdown`].
#[tokio::test]
async fn class_a_sync_failure_stops_the_node() {
    let dir = scratch("class-a-stop");
    let q = Query::open_or_create_tiny(dir.path().join("store")).unwrap();
    let shutdown = node_shutdown(&q);
    let spent = q.store().txs.spent.body.io_handle();
    rbitcoin_store::io_handle::arm_fail_sync(spent, 1);
    assert!(q.store().txs.sync_class_a_data().is_err());
    rbitcoin_store::io_handle::disarm_handle(spent);
    assert!(
        shutdown.requested(),
        "a failed Class A sync left the node running"
    );
    assert!(shutdown.result().is_err(), "the stop must exit non-zero");
}

/// With one free slot, missing IPv6, onion and I2P each get an opportunity.
/// Both refill and stale rotation use the shipped selector.
#[test]
fn single_slot_refill_and_stale_rotation_offer_all_missing_networks() {
    use rbitcoin_net::OnlyNet;
    use std::collections::HashSet;
    let mut observed = Vec::new();
    for stale in [false, true] {
        let (peers, rows) = diversity_hub();
        peers.unregister(rows[15].id);
        if stale {
            register_peer(
                &peers,
                NetAddr::Ip("45.16.0.1:8333".parse().unwrap()),
                PeerConnType::OutboundFullRelay,
            );
        }
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        let shared = book_with(&["[2606:4700::1111]:8333".parse().unwrap()], &[], &[]);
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
    use std::sync::atomic::AtomicU64;
    use std::sync::{mpsc, Barrier};

    for completed in [true, false] {
        let (peers, rows) = diversity_hub();
        for p in &rows {
            p.inflight.lock().unwrap().push(1);
        }
        let i2p = i2p_addr(61);
        let ipv6: NetAddr = "[2606:4700::1111]:8333".parse().unwrap();
        let shared = book_with(&[], &[], &[]);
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
                    let sock = placeholder_sock();
                    let extra = peers.register_connecting_net(
                        sock,
                        i2p,
                        sock,
                        false,
                        PeerConnType::OutboundFullRelay,
                    );
                    extra_id.store(extra.id, Ordering::Relaxed);
                    let held = if completed {
                        peers
                            .register_handshaken_net(
                                &extra,
                                rbitcoin_net::peers::PeerEndpoint {
                                    addr: sock,
                                    net: i2p,
                                    addrbind: NetAddr::Ip(sock),
                                },
                                &version_msg(sock, false),
                                PeerConnType::OutboundFullRelay,
                                Arc::default(),
                            )
                            .unwrap();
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
        for iteration in 0..3_000 {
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
    let (peers, rows) = diversity_hub();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    peers.set_dialer(tx);
    let shared = book_with(&[], &[], &[]);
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
    let failed = i2p_addr(52);
    shared.lock().unwrap().add_addr(failed);
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    let held = rx
        .try_recv()
        .expect("full healthy table must try missing I2P");
    assert_eq!(held.target.to_string(), failed.to_string());
    let stale_candidate = "46.1.0.1:8333".parse().unwrap();
    let stale_book = book_with(&[stale_candidate], &[], &[]);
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

    let recovered = i2p_addr(53);
    shared.lock().unwrap().add_addr(recovered);
    peers.set_mock_now(peers.now_secs() + 86_400);
    refill_outbound_full_relay(&cfg, &peers, &shared, 16);
    let held = rx
        .try_recv()
        .expect("a later eligible I2P candidate gets a retry");
    assert_eq!(held.target.to_string(), recovered.to_string());
    let sock = placeholder_sock();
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
    let accepted = i2p_addr(58);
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
    use rbitcoin_net::OnlyNet;
    for typ in [
        PeerConnType::Inbound,
        PeerConnType::BlockRelay,
        PeerConnType::AddrFetch,
        PeerConnType::Feeler,
        PeerConnType::Manual,
    ] {
        let (peers, _) = diversity_hub();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        register_peer(&peers, i2p_addr(54), typ);
        let shared = book_with(&[], &[], &[i2p_addr(55)]);
        let cfg = NodeConfig::default();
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
        let (peers, rows) = diversity_hub();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        peers.set_dialer(tx);
        let candidate = i2p_addr(56);
        let shared = book_with(&[], &[], &[candidate]);
        let mut cfg = NodeConfig::default();
        {
            let mut book = shared.lock().unwrap();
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
            rows.iter().all(|p| !p.stop.load(Ordering::Relaxed)),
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
    for protection in [
        "sole-networks",
        "manual",
        "headers",
        "young",
        "download",
        "inflight",
        "useful",
    ] {
        let (peers, rows) = diversity_hub();
        let shared = book_with(&[], &[], &[]);
        let cfg = NodeConfig::default();
        let extra = register_peer(&peers, i2p_addr(57), PeerConnType::OutboundFullRelay);
        // Make IPv6 and CJDNS sole representatives, too.
        for (index, net) in [(12, "[2606:4700::1111]:8333"), (13, "[fc00::1234]:8333")] {
            peers.unregister(rows[index].id);
            register_peer(
                &peers,
                net.parse().unwrap(),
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
                register_peer(&peers, best.net, PeerConnType::Manual);
                // Restore a successful surplus using a redundant IPv4, so the
                // manual peer's low announcement score is still challenged.
                let replacement = register_peer(
                    &peers,
                    NetAddr::Ip("45.99.0.1:8333".parse().unwrap()),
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
    use tokio::net::TcpStream;

    let electrum_sh = rbitcoin_electrum::electrum_scripthash_hex(&[0x51]);
    let esplora_sh = rbitcoin_primitives::hex_encode(sha256::Hash::hash(&[0x51]).as_byte_array());
    for shindex in [false, true] {
        let dir = scratch(&format!("wallet-minwork-sh-{shindex}"));
        plant_regtest_genesis(dir.path());
        let cfg = deferred_wallet_cfg(dir.path(), shindex);

        let task = tokio::spawn(run_p2p(cfg));
        let health = wait_published_listener(dir.path(), "health", Duration::from_secs(15)).await;
        let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
        let token = std::fs::read_to_string(dir.path().join("rpc.token"))
            .unwrap()
            .trim()
            .to_string();

        wait_node_following(health, &format!("shindex={shindex}")).await;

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
            !dir.path().join("run/electrum.addr").exists(),
            "shindex={shindex}: electrum bound while tip work (6) is below --min-chain-work (8)"
        );
        assert!(
            !dir.path().join("run/esplora.addr").exists(),
            "shindex={shindex}: esplora bound while tip work (6) is below --min-chain-work (8)"
        );

        let _ = rpc_post(
            rpc,
            &token,
            r#"{"id":3,"method":"generatetodescriptor","params":[1,"raw(51)"]}"#,
        )
        .await;
        let electrum =
            wait_published_listener(dir.path(), "electrum", Duration::from_secs(15)).await;
        let esplora = wait_published_listener(dir.path(), "esplora", Duration::from_secs(15)).await;

        let mut el = tokio::io::BufReader::new(
            tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(electrum))
                .await
                .expect("electrum connect timed out")
                .unwrap(),
        );
        let el_reply = electrum_call(
            &mut el,
            r#"{"id":1,"method":"server.version","params":["wallet-gate","1.4"]}"#,
        )
        .await;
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
                "{{\"id\":2,\"method\":\"blockchain.scripthash.get_history\",\"params\":[\"{electrum_sh}\"]}}"
            );
            let hist_reply = electrum_call(&mut el, &hist_req).await;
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
    }
}

/// SIGTERM cancels a deferred wallet I2P `STREAM FORWARD` setup that blocks on
/// a stalled SAM bridge after tip work crosses `--min-chain-work`, and local
/// Electrum and Esplora listeners bind and publish before that forward runs.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_ends_deferred_wallet_i2p_forward() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    if let Ok(raw_dir) = std::env::var("RBTC_TEST_I2P_WAIT_DIR") {
        let sam: SocketAddr = std::env::var("RBTC_TEST_I2P_WAIT_SAM")
            .expect("sam addr")
            .parse()
            .expect("sam addr");
        let mut cfg = deferred_wallet_cfg(&PathBuf::from(raw_dir), false);
        cfg.electrum_i2p = true;
        cfg.listen.i2p_sam = Some(sam);
        run_p2p(cfg)
            .await
            .expect("SIGTERM during deferred wallet I2P setup");
        return;
    }

    let dir = scratch("sigterm-deferred-wallet-i2p");
    plant_regtest_genesis(dir.path());
    let (sam_listener, sam_addr) = rbitcoin_net::testutil::bind_loopback().await;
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
    struct AbortGuard(tokio::task::JoinHandle<()>);
    impl Drop for AbortGuard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _sam_guard = AbortGuard(sam_task);

    let mut child = TestChild::spawn(
        "run::sigterm_ends_deferred_wallet_i2p_forward",
        &[
            ("RBTC_TEST_I2P_WAIT_DIR", dir.path().to_str().unwrap()),
            ("RBTC_TEST_I2P_WAIT_SAM", &sam_addr.to_string()),
        ],
        false,
    );

    let health = wait_published_listener(dir.path(), "health", Duration::from_secs(15)).await;
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    let token = std::fs::read_to_string(dir.path().join("rpc.token"))
        .unwrap()
        .trim()
        .to_string();
    wait_node_following(health, "sigterm-deferred-wallet-i2p").await;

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
        dir.path().join("run/electrum.addr").exists(),
        "electrum listener must publish before awaiting wallet I2P forwarding"
    );
    assert!(
        dir.path().join("run/esplora.addr").exists(),
        "esplora listener must bind and publish before awaiting electrum I2P forwarding"
    );
    let electrum_addr: SocketAddr = std::fs::read_to_string(dir.path().join("run/electrum.addr"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(
        forward_cmd.contains(&format!("PORT={}", electrum_addr.port())),
        "STREAM FORWARD must target the published electrum port: {forward_cmd}"
    );

    let (status, _) = child.signal_and_wait(
        libc::SIGTERM,
        Duration::from_secs(3),
        "deferred wallet I2P SAM setup",
    );
    assert!(
        status.success(),
        "SIGTERM during deferred wallet I2P forward must exit cleanly: {status}"
    );
}

/// A `--startup-notify` command that stays alive must not block entering
/// `Phase::Following`, answering `/readyz` with 200, or handling RPC `stop`.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_notify_does_not_block_readyz_or_rpc_stop() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    struct ReleaseGuard {
        started: PathBuf,
        release: PathBuf,
        done: PathBuf,
    }
    impl Drop for ReleaseGuard {
        fn drop(&mut self) {
            let _ = std::fs::write(&self.release, b"go\n");
            if self.started.exists() {
                let deadline = Instant::now() + Duration::from_secs(2);
                while !self.done.exists() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

    let dir = scratch("startup-notify-detach");
    plant_regtest_genesis(dir.path());
    let started = dir.path().join("notify.started");
    let release = dir.path().join("notify.release");
    let done = dir.path().join("notify.done");
    let _guard = ReleaseGuard {
        started: started.clone(),
        release: release.clone(),
        done: done.clone(),
    };

    let mut cfg = tiny_regtest(dir.path());
    cfg.listen.p2p = rbitcoin_node::config::P2pListen::Socket("127.0.0.1:0".parse().unwrap());
    cfg.listen.use_seeds = false;
    cfg.listen.health = Some("127.0.0.1:0".parse().unwrap());
    cfg.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    cfg.minimum_chain_work = Some([0u8; 32]);
    cfg.max_tip_age_secs = Some(i64::MAX as u64);
    // Longer than the clock can hold: no deadline.
    cfg.max_run_secs = Some(u64::MAX);
    cfg.startup_notify = Some(format!(
        "touch '{}'; n=0; while [ -d '{}' ] && [ ! -f '{}' ] && [ $n -lt 400 ]; do sleep 0.05; n=$((n+1)); done; touch '{}'",
        started.display(),
        dir.path().display(),
        release.display(),
        done.display()
    ));

    let task = tokio::spawn(run_p2p(cfg));
    let health = wait_published_listener(dir.path(), "health", Duration::from_secs(15)).await;
    let rpc = wait_published_listener(dir.path(), "rpc", Duration::from_secs(15)).await;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !started.exists() {
        assert!(
            Instant::now() < deadline,
            "startup-notify never started within 15s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !release.exists(),
        "release marker must stay absent while probing"
    );

    let ready_deadline = Instant::now() + Duration::from_secs(3);
    let mut ready_resp = String::new();
    let ready_ok = loop {
        let resp = tokio::time::timeout(Duration::from_secs(2), async {
            let mut s = TcpStream::connect(health).await.unwrap();
            s.write_all(b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut raw = Vec::new();
            s.read_to_end(&mut raw).await.unwrap();
            String::from_utf8_lossy(&raw).into_owned()
        })
        .await
        .unwrap_or_default();
        if resp.starts_with("HTTP/1.1 200 OK") && resp.ends_with("\r\n\r\nok\n") {
            break true;
        }
        ready_resp = resp;
        if Instant::now() >= ready_deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(
        ready_ok,
        "/readyz must return 200 while startup-notify is still running, got: {ready_resp:?}"
    );

    let token = std::fs::read_to_string(dir.path().join("rpc.token"))
        .unwrap()
        .trim()
        .to_string();
    let stop_resp = rpc_post(rpc, &token, r#"{"id":1,"method":"stop","params":[]}"#).await;
    assert!(
        stop_resp["error"].is_null() && stop_resp["result"].is_string(),
        "stop RPC failed: {stop_resp}"
    );
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("RPC stop must complete while startup-notify is still running")
        .expect("run_p2p join")
        .expect("run_p2p exit ok");
    assert!(!release.exists(), "node exited before release was written");
    assert!(
        !done.exists(),
        "startup-notify hook must still be blocked when run_p2p exits"
    );
}

#[test]
fn trim_prealloc_at_tip_releases_slab_headroom() {
    let dir = scratch("node-tip-trim");
    let q = Query::open_or_create_tiny(dir.path().join("store")).unwrap();
    let hub = rbitcoin_net::testutil::regtest_hub(q);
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

/// `shutdown_rpc_listener` (called in `run_p2p`'s shutdown tail, covering
/// catch-up, the 50 ms stop watcher, and `finish_tip_follow_wake`) must drain
/// in-flight RPC calls before shutting down when `h.stop` is set, and return
/// immediately when `h.stop` is false.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_stop_drains_in_flight_calls_before_shutdown_tail() {
    let mut env = outbound_regtest_node("rpc-stop-drain-tail", false, true).await;
    env.config.rpc.listen = Some("127.0.0.1:0".parse().unwrap());
    let shared_peers = Arc::new(std::sync::Mutex::new(AddrMan::new()));

    // With stop=true, shutdown_rpc_listener waits until active drains to 0
    // before setting shutdown=true.
    let h = start_rpc_listener(&env.config, &env.node, &env.mempool, &shared_peers)
        .await
        .unwrap()
        .expect("rpc listener");
    let id = h.active.lock().unwrap().enter("waitfornewblock");
    h.stop.store(true, Ordering::SeqCst);
    let active = Arc::clone(&h.active);
    let shutdown_flag = Arc::clone(&h.shutdown);
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            !shutdown_flag.load(Ordering::SeqCst),
            "RPC listener must stay up until active calls drain"
        );
        active.lock().unwrap().leave(id);
    });
    let t0 = Instant::now();
    shutdown_rpc_listener(h).await;
    let elapsed = t0.elapsed();
    releaser.await.expect("releaser join");
    assert!(
        elapsed >= Duration::from_millis(200),
        "shutdown_rpc_listener returned in {elapsed:?} before active call drained"
    );

    // With stop=false, shutdown_rpc_listener skips the drain wait.
    let h2 = start_rpc_listener(&env.config, &env.node, &env.mempool, &shared_peers)
        .await
        .unwrap()
        .expect("rpc listener 2");
    let _id2 = h2.active.lock().unwrap().enter("longpoll");
    let t1 = Instant::now();
    shutdown_rpc_listener(h2).await;
    assert!(
        t1.elapsed() < Duration::from_millis(200),
        "non-stop shutdown must not wait for active drain"
    );
    env.node.shutdown().await;
}

/// Without its background thread the spend index is off for the run, with
/// the reason in its status, and its files stay for the next start.
#[test]
fn a_spend_scan_without_a_thread_turns_the_index_off() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-no-thread");
    q.set_sh_index_enabled(true);
    q.set_sh_spend_index(true).unwrap();
    let files = || {
        let mut names: Vec<_> = std::fs::read_dir(q.store().path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with("scripthash_spend"))
            .collect();
        names.sort();
        names
    };
    let before = files();
    assert!(!before.is_empty());
    let refused = std::io::Error::other("no more threads");
    assert!(sh_spend_scan_or_off(&q, Err(refused)).is_none());
    assert!(!q.sh_spend_index_enabled());
    let status = q.sh_spend_status().expect("asked for");
    assert_eq!(
        status.disabled_reason.as_deref(),
        Some("thread start: no more threads")
    );
    assert_eq!(files(), before);
    drop(q);
    drop(dir);
}

#[test]
fn sh_spend_thread_scans_once_then_backfills_until_stopped() {
    use rbitcoin_query::testutil::FixtureChain;
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-scan");
    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let mut config = NodeConfig::default();
    assert!(
        spawn_sh_spend_scan(&q, &config, &stop).is_none(),
        "no flag, no thread"
    );
    config.sh_spend_index = true;
    let txs = vec![rbitcoin_query::testutil::fixture_pay(1, &[0x52])];
    let null = rbitcoin_primitives::Fk::NULL;
    let header = rbitcoin_query::testutil::fixture_header(0, 0, null, None, &txs);
    q.connect_block(rbitcoin_primitives::Height(0), &header, &txs)
        .unwrap();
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
    q.set_sh_indexed_through_height(Some(0));
    let t0 = std::time::Instant::now();
    while !q.sh_spend.snapshot().expect("on").scan_done {
        assert!(t0.elapsed() < Duration::from_secs(30), "the scan ends");
        std::thread::sleep(Duration::from_millis(10));
    }
    // After the scan the thread runs backfill rounds until the stop.
    // Between rounds it keeps the progress beat in the wait phase: a wait
    // line now falls inside the ten minutes of its own.
    let waits = || {
        let t0 = std::time::Instant::now();
        while q.sh_spend_status().expect("on").phase != Some("wait") {
            assert!(t0.elapsed() < Duration::from_secs(30), "a round ends");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    waits();
    assert!(!scan.is_finished(), "the backfill keeps the thread");
    use rbitcoin_query::sh_spend_index::{ShSpendPhase, ShSpendPosition};
    let wait = |phase| ShSpendPosition {
        phase,
        at_bytes: None,
        read_bytes: None,
        scan: None,
    };
    // The thread names the phase before it keeps the time of the line, so
    // the check waits for its end.
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    scan.join().unwrap();
    let now = std::time::Instant::now();
    assert_eq!(q.sh_spend_progress(wait(ShSpendPhase::Wait), now), None);
    let keys = q.sh_spend.snapshot().expect("on");
    assert!(keys.scan_done && keys.keys.is_empty(), "{keys:?}");
    // A start after the scan goes straight to the backfill rounds.
    q.sh_spend_progress(wait(ShSpendPhase::Scan), now);
    stop.store(false, std::sync::atomic::Ordering::SeqCst);
    let again = spawn_sh_spend_scan(&q, &config, &stop)
        .expect("after the scan the flag starts the backfill thread");
    waits();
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
    let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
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

/// Without its thread nothing seeds the scripts a read queues, so the
/// totals are off for the run: a read is not told to come back for them.
#[test]
fn totals_without_a_seeder_thread_are_off() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-totals-no-thread");
    q.set_sh_totals(true);
    assert!(q.sh_totals_enabled());
    let refused = std::io::Error::other("no more threads");
    assert!(seeder_or_off(SH_TOTALS_SEEDER, &q, Err(refused)).is_none());
    assert!(!q.sh_totals_enabled());
}

/// The same for the unspent sets.
#[test]
fn unspent_sets_without_a_seeder_thread_are_off() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-unspent-no-thread");
    q.set_sh_index_enabled(true);
    q.set_sh_spend_index(true).unwrap();
    q.set_sh_unspent(true, u64::MAX);
    assert!(q.sh_unspent_enabled());
    let refused = std::io::Error::other("no more threads");
    assert!(seeder_or_off(SH_UNSPENT_SEEDER, &q, Err(refused)).is_none());
    assert!(!q.sh_unspent_enabled());
}

/// A seeder whose error lasts waits between two tries, longer each time,
/// and still ends at the stop.
#[test]
fn a_seeder_whose_error_lasts_waits_between_tries() {
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
    static TRIES: AtomicU32 = AtomicU32::new(0);
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-seed-error");
    let stop = AtomicBool::new(false);
    let seeder = Seeder {
        name: "test",
        wait: |_, _| true,
        next: |_, _, _| {
            TRIES.fetch_add(1, SeqCst);
            Err(rbitcoin_query::QueryError::Corrupt("test"))
        },
        off: |_| (),
        retry: Duration::from_millis(40),
    };
    std::thread::scope(|s| {
        let t0 = Instant::now();
        let seeds = s.spawn(|| seed_loop(seeder, &q, Default::default(), &stop));
        while TRIES.load(SeqCst) < 3 && t0.elapsed() < Duration::from_secs(30) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let waited = t0.elapsed();
        stop.store(true, SeqCst);
        seeds.join().unwrap();
        assert!(TRIES.load(SeqCst) >= 3, "it tries again");
        assert!(waited >= Duration::from_millis(40 + 80), "{waited:?}");
    });
    drop(q);
    drop(dir);
}
