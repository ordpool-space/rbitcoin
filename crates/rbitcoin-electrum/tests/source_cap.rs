use rbitcoin_consensus::ChainParams;
use rbitcoin_electrum::server::{ElectrumHandle, ServeLimits, DEFAULT_MAX_CONNECTIONS_PER_SOURCE};
use rbitcoin_electrum::{run_electrum, ElectrumConfig};
use rbitcoin_query::testutil::tiny_query_labeled;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

async fn start(cfg: ElectrumConfig) -> (ElectrumHandle, rbitcoin_query::testutil::TempDir) {
    let (dir, q) = tiny_query_labeled("electrum-source-cap");
    let (tip_tx, _) = tokio::sync::broadcast::channel(4);
    let handle = run_electrum(cfg, Arc::new(q), ChainParams::regtest(), tip_tx, None)
        .await
        .expect("electrum");
    (handle, dir)
}

async fn ping(stream: &mut TcpStream) -> bool {
    let line = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"server.ping\",\"params\":[]}\n";
    if stream.write_all(line).await.is_err() {
        return false;
    }
    let mut buf = String::new();
    let read = tokio::time::timeout(
        Duration::from_millis(500),
        BufReader::new(&mut *stream).read_line(&mut buf),
    )
    .await;
    matches!(read, Ok(Ok(n)) if n > 0 && buf.contains("\"result\":null"))
}

async fn wait_until_ping(addr: SocketAddr) -> TcpStream {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        if ping(&mut stream).await {
            return stream;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no slot returned within 2s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[test]
fn serve_limits_per_source_defaults_and_exemptions() {
    let mut limits = ServeLimits::default();
    assert_eq!(DEFAULT_MAX_CONNECTIONS_PER_SOURCE, 16);
    assert_eq!(
        limits.max_connections_per_source,
        DEFAULT_MAX_CONNECTIONS_PER_SOURCE
    );
    assert!(limits.exempt_loopback);
    limits.max_connections_per_source = 4;
    assert!(!limits.source_capped(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    assert!(!limits.source_capped("::1".parse().unwrap()));
    assert!(!limits.source_capped("::ffff:127.0.0.1".parse().unwrap()));
    assert!(limits.source_capped("203.0.113.7".parse().unwrap()));
    limits.exempt_loopback = false;
    assert!(limits.source_capped(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    limits.trusted_proxies = vec!["203.0.113.7".parse().unwrap()];
    assert!(!limits.source_capped("203.0.113.7".parse().unwrap()));
    assert!(limits.source_capped("198.51.100.1".parse().unwrap()));
    limits.max_connections_per_source = 0;
    assert!(!limits.source_capped("198.51.100.1".parse().unwrap()));
}

#[tokio::test(flavor = "current_thread")]
async fn electrum_caps_one_source_and_serves_another() {
    if !matches!(rbitcoin_net::listen::ipv6_wildcard_accepts_ipv4(), Ok(true)) {
        return;
    }
    let mut cfg = ElectrumConfig::for_params("[::]:0".parse().unwrap(), &ChainParams::regtest());
    cfg.limits.max_connections = 16;
    cfg.limits.max_connections_per_source = 2;
    cfg.limits.exempt_loopback = false;
    let (handle, _dir) = start(cfg).await;
    let port = handle.local_addr.port();
    let v4 = SocketAddr::from(([127, 0, 0, 1], port));
    let v6 = SocketAddr::from((Ipv6Addr::LOCALHOST, port));

    let mut held = Vec::new();
    for _ in 0..2 {
        let mut stream = TcpStream::connect(v4).await.unwrap();
        assert!(ping(&mut stream).await, "under the per-source cap");
        held.push(stream);
    }

    rbitcoin_log::reset_repeated_info();
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    let started = tokio::time::Instant::now();
    let mut refused = 0;
    for _ in 0..5 {
        let mut stream = TcpStream::connect(v4).await.unwrap();
        if !ping(&mut stream).await {
            refused += 1;
        }
    }
    let elapsed = started.elapsed();
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(
        refused, 5,
        "every connection past the per-source cap is refused"
    );
    let hits = lines
        .iter()
        .filter(|(_, msg)| msg.contains("electrum: reject"))
        .count();
    assert!(
        hits >= 1 && hits <= 1 + elapsed.as_secs() as usize,
        "refusals are logged at most once per second: {hits} in {elapsed:?}: {lines:?}"
    );

    let mut other = TcpStream::connect(v6).await.unwrap();
    assert!(ping(&mut other).await, "another source still gets a slot");

    drop(held.pop().unwrap());
    let _freed = wait_until_ping(v4).await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn electrum_loopback_is_exempt_from_the_per_source_cap() {
    let mut cfg =
        ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    cfg.limits.max_connections = 16;
    cfg.limits.max_connections_per_source = 2;
    let (handle, _dir) = start(cfg).await;
    let mut held = Vec::new();
    for _ in 0..5 {
        let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
        assert!(ping(&mut stream).await, "loopback is exempt from the cap");
        held.push(stream);
    }
    handle.shutdown().await;
}
