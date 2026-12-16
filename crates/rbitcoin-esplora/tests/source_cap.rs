use bitcoin::Network;
use rbitcoin_esplora::server::{run_esplora, EsploraConfig, EsploraListen};
use rbitcoin_query::testutil::tiny_query_labeled;
use std::net::{Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn http_status(addr: SocketAddr, path: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.ok()?;
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), stream.read_to_end(&mut buf))
        .await
        .ok()?
        .ok()?;
    let text = String::from_utf8_lossy(&buf);
    text.lines().next()?.split_whitespace().nth(1)?.parse().ok()
}

async fn hold(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream
        .write_all(b"GET / HTTP/1.1\r\n")
        .await
        .expect("partial header");
    stream
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn esplora_caps_one_source_and_serves_another() {
    if !matches!(rbitcoin_net::listen::ipv6_wildcard_accepts_ipv4(), Ok(true)) {
        return;
    }
    let (_dir, q) = tiny_query_labeled("esplora-source-cap");
    let mut cfg = EsploraConfig::with_network("[::]:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = 4;
    cfg.limits.max_connections_per_source = 2;
    cfg.limits.exempt_loopback = false;
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let port = handle.local_addr.port();
    let v4 = SocketAddr::from(([127, 0, 0, 1], port));
    let v6 = SocketAddr::from((Ipv6Addr::LOCALHOST, port));

    let mut held = vec![hold(v4).await, hold(v4).await];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while http_status(v4, "/blocks/tip/height").await.is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the third connection from one source was never refused"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        http_status(v6, "/blocks/tip/height").await.is_some(),
        "another source is still served"
    );
    drop(held.pop().unwrap());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if http_status(v4, "/blocks/tip/height").await.is_some() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "a closed connection returned no slot"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn esplora_unix_listener_has_no_per_source_cap() {
    use tokio::net::UnixStream;
    let sock = std::path::PathBuf::from(format!("/tmp/rbtc-es-cap-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock);
    let (_dir, q) = tiny_query_labeled("esplora-source-cap-unix");
    let mut cfg = EsploraConfig::with_listen(EsploraListen::Unix(sock.clone()), Network::Regtest);
    cfg.limits.max_connections = 4;
    cfg.limits.max_connections_per_source = 1;
    cfg.limits.exempt_loopback = false;
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let mut held = Vec::new();
    for _ in 0..4 {
        let mut stream = UnixStream::connect(&sock).await.expect("unix connect");
        stream
            .write_all(b"GET / HTTP/1.1\r\n")
            .await
            .expect("partial header");
        held.push(stream);
    }
    let mut stream = UnixStream::connect(&sock).await.expect("unix connect");
    stream
        .write_all(b"GET /blocks/tip/height HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut buf))
        .await
        .expect("unix response")
        .unwrap();
    assert!(
        String::from_utf8_lossy(&buf).starts_with("HTTP/1.1"),
        "unix listen is served past the per-source cap"
    );
    handle.shutdown().await;
    let _ = std::fs::remove_file(&sock);
}
