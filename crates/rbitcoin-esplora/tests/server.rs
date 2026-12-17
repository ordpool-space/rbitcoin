use crate::Admit;
use axum::body::Bytes;
use axum::extract::ConnectInfo;
use axum::extract::Query as AxumQuery;
use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware::{self};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use bitcoin::Network;
use rbitcoin_electrum::ServeLimits;
use rbitcoin_esplora::handlers;
use rbitcoin_esplora::server::*;
use rbitcoin_esplora::tx_json::tx_status_json;
use rbitcoin_primitives::hex_encode;
use rbitcoin_primitives::Fk;
use rbitcoin_primitives::Height;
use rbitcoin_query::Query;
use rbitcoin_query::TxApply;
use rbitcoin_store::script_hash;
use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use rbitcoin_query::testutil::FixtureChain;

#[test]
fn esplora_accept_cap_stays_inside_the_semaphore() {
    let max = tokio::sync::Semaphore::MAX_PERMITS;
    assert_eq!(esplora_accept_cap(4), 32);
    assert!(
        esplora_accept_cap(max) <= max,
        "accept cap {} exceeds the semaphore",
        esplora_accept_cap(max)
    );
}

/// A client that stops reading a response cannot hold the connection. The
/// write deadline cancels the response once it makes no progress. A duplex
/// stream with a small buffer stalls the write without a large body.
#[tokio::test]
async fn stalled_response_write_is_cancelled() {
    let (server, mut client) = tokio::io::duplex(64);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let app = Router::new().route("/", get(|| async { "ok" }));
    let task = tokio::spawn(serve_http_connection(
        server,
        app,
        Duration::from_secs(30),
        Duration::from_millis(50),
        1 << 20,
    ));
    let joined = tokio::time::timeout(Duration::from_secs(2), task).await;
    assert!(
        joined.is_ok(),
        "a response write that made no progress held the connection"
    );
}

/// A stall followed by a client that starts reading is not cut off by the
/// first stall's deadline. The write deadline resets when a write progresses.
/// The pipe is in memory and every wait is a tokio timer, so the clock is
/// paused and advances to each one.
#[tokio::test(start_paused = true)]
async fn response_write_deadline_resets_after_progress() {
    const BODY: usize = 64 * 1024;
    let (server, mut client) = tokio::io::duplex(128);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let app = Router::new().route("/", get(|| async { vec![0u8; BODY] }));
    let server_task = tokio::spawn(serve_http_connection(
        server,
        app,
        Duration::from_secs(30),
        Duration::from_millis(500),
        16 * 1024,
    ));
    let reader = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut total = 0usize;
        let mut buf = [0u8; 1024];
        loop {
            match client.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    total += n;
                    if total > BODY {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }
        total
    });
    let total = tokio::time::timeout(Duration::from_secs(5), reader)
        .await
        .expect("reader")
        .expect("read task");
    let joined = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    assert!(
        joined.is_ok(),
        "a write that made progress still hit the first stall's deadline"
    );
    assert!(
        total > BODY,
        "the response was cut after a stall: {total} bytes"
    );
}

/// Read one HTTP/1.1 response and return its body length, asserting it is
/// `body` bytes.
async fn read_http_response<S: tokio::io::AsyncRead + Unpin>(stream: &mut S, body: usize) -> usize {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("response headers")
            .unwrap();
        assert!(n > 0, "connection closed before the response headers");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let len: usize = header_value(&head, "content-length")
        .expect("content-length")
        .parse()
        .expect("content-length number");
    assert_eq!(len, body, "unexpected content-length");
    while buf.len() < head_end + len {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("response body")
            .unwrap();
        assert!(n > 0, "connection closed before the whole body");
        buf.extend_from_slice(&chunk[..n]);
    }
    assert_eq!(buf.len(), head_end + len, "extra bytes after the body");
    len
}

/// A reader that accepts a little before each deadline keeps the no-progress
/// timer moving but drains far below the minimum rate. The response is
/// cancelled anyway. The pipe is in memory and every wait is a tokio timer,
/// so the clock is paused and each 5 ms read pause is exact.
#[tokio::test(start_paused = true)]
async fn trickled_response_write_hits_the_minimum_drain_rate() {
    const BODY: usize = 16 * 1024;
    let (server, mut client) = tokio::io::duplex(128);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let app = Router::new().route("/", get(|| async { vec![0u8; BODY] }));
    let server_task = tokio::spawn(serve_http_connection(
        server,
        app,
        Duration::from_secs(30),
        Duration::from_millis(200),
        64 * 1024,
    ));
    let reader = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buf = [0u8; 64];
        loop {
            match client.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    total += n;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        total
    });
    let total = tokio::time::timeout(Duration::from_secs(5), reader)
        .await
        .expect("reader")
        .expect("read task");
    let joined = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    assert!(
        joined.is_ok(),
        "a response draining below the minimum rate held the connection"
    );
    assert!(
        total < BODY,
        "the trickled response was not cut: {total} bytes"
    );
}

/// The same trickle is served when it meets the configured minimum rate. The
/// clock is paused as above.
#[tokio::test(start_paused = true)]
async fn trickled_response_write_survives_a_lower_minimum_rate() {
    const BODY: usize = 16 * 1024;
    let (server, mut client) = tokio::io::duplex(128);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let app = Router::new().route("/", get(|| async { vec![0u8; BODY] }));
    let server_task = tokio::spawn(serve_http_connection(
        server,
        app,
        Duration::from_secs(30),
        Duration::from_millis(200),
        4 * 1024,
    ));
    let reader = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buf = [0u8; 64];
        loop {
            match client.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    total += n;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        total
    });
    let total = tokio::time::timeout(Duration::from_secs(10), reader)
        .await
        .expect("reader")
        .expect("read task");
    let joined = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    assert!(
        joined.is_ok(),
        "a response that met the minimum rate was cut"
    );
    assert!(total > BODY, "the response was cut: {total} bytes");
}

/// A keep-alive connection starts a new budget at each response. Three
/// responses that each stall less than the grace are served; a budget that
/// carried the stalls over would close the second one. The pipe is in memory
/// and every wait is a tokio timer, so the clock is paused: each response
/// stalls exactly the client's 300 ms, and the 64-byte writes after it add
/// no time a slow runner could push past the grace.
#[tokio::test(start_paused = true)]
async fn response_budget_restarts_on_each_keep_alive_response() {
    const BODY: usize = 128 * 1024;
    let (server, mut client) = tokio::io::duplex(64);
    let app = Router::new().route("/", get(|| async { vec![0u8; BODY] }));
    let server_task = tokio::spawn(serve_http_connection(
        server,
        app,
        Duration::from_secs(30),
        Duration::from_millis(500),
        1 << 30,
    ));
    for _ in 0..3 {
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(read_http_response(&mut client, BODY).await, BODY);
    }
    client.shutdown().await.unwrap();
    let joined = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    assert!(
        joined.is_ok(),
        "a keep-alive connection was cut by an earlier response's stall"
    );
}

/// One unix-listener block of 50 txs with 4 KB scripts, and a connected
/// client that has already asked for the block's tx list. The response is
/// larger than the socket buffers, so a reader decides how fast it drains.
#[cfg(unix)]
async fn block_txs_listener(
    label: &str,
    idle: Duration,
    min_drain_rate: u64,
) -> (
    EsploraHandle,
    tokio::net::UnixStream,
    rbitcoin_query::testutil::TempDir,
    std::path::PathBuf,
) {
    const TXS: u32 = 50;
    const SCRIPT: usize = 4_000;
    let (dir, q) = temp_query(label);
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut txs = vec![cb0];
    for i in 0..TXS {
        let mut pay = pay_height(0, bitcoin::ScriptBuf::from_bytes(vec![0x51; SCRIPT]));
        pay.tx.txid[0..4].copy_from_slice(&i.to_le_bytes());
        pay.tx.txid[31] = 0xaa;
        txs.push(pay);
    }
    q.connect_block(Height(0), &h0, &txs).unwrap();

    let short = std::path::PathBuf::from(format!("/tmp/rbtc-es-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&short);
    std::fs::create_dir_all(&short).unwrap();
    let sock = short.join("s.sock");
    let mut cfg = EsploraConfig::with_listen(EsploraListen::Unix(sock), Network::Regtest);
    cfg.limits.idle_timeout = idle;
    cfg.min_drain_rate = min_drain_rate;
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let path = handle.socket_path.clone().expect("unix socket");
    let mut stream = tokio::net::UnixStream::connect(&path)
        .await
        .expect("connect");
    let req = format!(
        "GET /internal/block/{}/txs HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        block_hash_hex(&h0.hash)
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    (handle, stream, dir, short)
}

/// Split a complete response into its head and body.
fn response_head_and_body(buf: &[u8]) -> (String, &[u8]) {
    let text = std::str::from_utf8(buf).expect("utf8 response");
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text, ""));
    (head.to_string(), body.as_bytes())
}

/// The real listener cancels a stalled response write. A client asks for a
/// body larger than the socket buffers and never reads; after the request
/// timeout the connection is closed with only part of the body sent. Without
/// the deadline the client drains the whole response once it starts reading.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_response_write_closes_the_esplora_listener() {
    let (handle, mut stream, dir, short) =
        block_txs_listener("write-stall", Duration::from_secs(1), 1 << 20).await;

    tokio::time::sleep(Duration::from_millis(2000)).await;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        }
    })
    .await;
    handle.shutdown().await;

    let (head, body) = response_head_and_body(&buf);
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let len: usize = header_value(&head, "content-length")
        .expect("content-length")
        .parse()
        .expect("content-length number");
    assert!(
        body.len() < len,
        "stalled response sent {body_len} of {len} bytes",
        body_len = body.len()
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&short);
}

/// The configured minimum drain rate reaches the real listener: a client that
/// accepts a little before each read hangs up is cut even though every write
/// makes progress. Without the budget the client drains the whole response.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trickled_response_write_closes_the_esplora_listener() {
    let (handle, mut stream, dir, short) =
        block_txs_listener("write-trickle", Duration::from_secs(1), 4 << 20).await;

    // 64 KiB per 100 ms is 640 KiB/s, below the 4 MiB/s floor.
    let mut buf = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    let mut closed = false;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(20) {
        match tokio::time::timeout(Duration::from_secs(3), stream.read(&mut chunk)).await {
            Ok(Ok(0)) | Ok(Err(_)) => {
                closed = true;
                break;
            }
            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    handle.shutdown().await;
    assert!(
        closed,
        "the listener did not close a response draining below the minimum rate"
    );

    let (head, body) = response_head_and_body(&buf);
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let len: usize = header_value(&head, "content-length")
        .expect("content-length")
        .parse()
        .expect("content-length number");
    assert!(
        body.len() < len,
        "trickled response sent {body_len} of {len} bytes",
        body_len = body.len()
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&short);
}

/// Esplora caps accepted TCP sockets, not only in-flight requests, and closes
/// a connection that never sends headers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listener_cap_esplora_idle_tcp_is_closed() {
    let (_dir, q) = temp_query("esplora-idle-tcp");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = 4;
    cfg.limits.idle_timeout = Duration::from_millis(300);
    let cap = rbitcoin_esplora::server::esplora_accept_cap(4);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let addr = handle.local_addr;

    let mut opened = Vec::new();
    for _ in 0..(cap + 16) {
        opened.push(TcpStream::connect(addr).await.expect("connect"));
    }
    let mut still = accepted_within(opened, cap).await;
    assert!(
        !still.is_empty() && still.len() <= cap,
        "esplora held {} idle TCP connections; cap is {cap}",
        still.len()
    );
    let mut idle = still.pop().expect("accepted idle client");
    drop(still);
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        let mut buf = [0u8; 8];
        loop {
            match idle.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "an esplora connection that sent no headers was still open after 2s"
    );
    handle.shutdown().await;
}

/// Shutdown closes an accepted idle socket. The header timer is not what
/// closes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listener_cap_esplora_shutdown_closes_idle_tcp() {
    let (_dir, q) = temp_query("esplora-shutdown-idle");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = 1;
    cfg.limits.idle_timeout = Duration::from_secs(30);
    let cap = rbitcoin_esplora::server::esplora_accept_cap(1);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let addr = handle.local_addr;

    let mut opened = Vec::new();
    for _ in 0..(cap + 16) {
        opened.push(TcpStream::connect(addr).await.expect("connect"));
    }
    let mut still = accepted_within(opened, cap).await;
    assert!(
        !still.is_empty() && still.len() <= cap,
        "esplora held {} idle TCP connections before shutdown; cap is {cap}",
        still.len()
    );
    let mut idle = still.pop().expect("accepted idle client");
    drop(still);
    handle.shutdown().await;
    let closed = tokio::time::timeout(Duration::from_secs(1), async {
        let mut buf = [0u8; 8];
        loop {
            match idle.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "shutdown left an idle esplora socket open");
}

/// `store(true)` ends the serve task without waiting out the shutdown poll.
#[tokio::test]
async fn esplora_shutdown_wakes_without_the_fifty_ms_poll() {
    tokio::time::pause();
    let (_dir, q) = temp_query("esplora-stop-wake");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let mut handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    handle.shutdown.store(true);
    tokio::task::yield_now().await;
    let joined = tokio::time::timeout(Duration::ZERO, &mut handle.task).await;
    tokio::time::resume();
    joined
        .expect("esplora stayed in the 50 ms shutdown poll")
        .expect("serve task");
}

/// Probe until the accept loop has refused down to `cap`, or the deadline.
async fn accepted_within(mut opened: Vec<TcpStream>, cap: usize) -> Vec<TcpStream> {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut probes = tokio::task::JoinSet::new();
        for mut sock in opened {
            probes.spawn(async move {
                let mut buf = [0u8; 1];
                let open = match tokio::time::timeout(
                    Duration::from_millis(20),
                    sock.read(&mut buf),
                )
                .await
                {
                    Err(_) => true,
                    Ok(Ok(0)) | Ok(Err(_)) => false,
                    Ok(Ok(_)) => true,
                };
                (sock, open)
            });
        }
        let mut still = Vec::new();
        while let Some(joined) = probes.join_next().await {
            let (sock, open) = joined.expect("probe");
            if open {
                still.push(sock);
            }
        }
        if !still.is_empty() && still.len() <= cap {
            return still;
        }
        if std::time::Instant::now() >= deadline {
            return still;
        }
        opened = still;
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn unix_listen_creates_a_missing_parent_dir() {
    let (_dir, q) = temp_query("esplora-unix-parent");
    // A store path is too long for `sockaddr_un`. The socket path stays short.
    let short = std::path::PathBuf::from(format!("/tmp/rbtc-es-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&short);
    std::fs::create_dir_all(&short).unwrap();
    let sock = short.join("m").join("s.sock");
    let cfg = EsploraConfig::with_listen(EsploraListen::Unix(sock.clone()), Network::Regtest);
    let mut handle = run_esplora(cfg, Arc::new(q), None)
        .await
        .expect("nested socket parent is created");
    assert!(sock.exists(), "bind did not create {}", sock.display());
    handle.shutdown.store(true);
    tokio::time::timeout(Duration::from_secs(2), &mut handle.task)
        .await
        .expect("esplora shutdown")
        .expect("serve task");
    let _ = std::fs::remove_dir_all(&short);
}

fn temp_query(label: &str) -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled(label)
}

fn coinbase(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> (HeaderRecord, TxApply) {
    let version = 1;
    let timestamp = h + 1;
    let bits = 0x207fffff;
    let nonce = h;
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = 0xcb;
    // One coinbase, so the header root is that txid. A proof built from the
    // stored header then matches `extract_matches`.
    let merkle = rbitcoin_store::merkle_root_from_txids(&[txid]);
    let hash = match parent_hash {
        None => merkle,
        Some(ph) => {
            rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
        }
    };
    let header = HeaderRecord {
        prev_fk: prev,
        version,
        timestamp,
        bits,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![h as u8],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    (header, ta)
}

#[tokio::test]
async fn merkleblock_proof_keeps_a_stored_root_that_does_not_match() {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::hashes::Hash;
    use bitcoin::MerkleBlock;

    let (_dir, q) = temp_query("mb-bad-root");
    let (mut header, ta) = coinbase(0, Fk::NULL, None);
    header.merkle_root = [0xab; 32];
    header.hash = [0xab; 32];
    let txid = ta.tx.txid;
    q.connect_block(Height(0), &header, std::slice::from_ref(&ta))
        .unwrap();
    let q = Arc::new(q);
    let st = join_only_state(
        Arc::clone(&q),
        Arc::new(Mutex::new(rbitcoin_esplora::server::JoinCache::default())),
    );
    let resp = handlers::tx_merkleblock_proof_sync(st, block_hash_hex(&txid));
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    let mb: MerkleBlock =
        deserialize(&rbitcoin_primitives::hex_decode(body.trim()).unwrap()).unwrap();
    assert_eq!(mb.header.merkle_root.to_byte_array(), [0xab; 32]);
    let mut matches = Vec::new();
    let mut indexes = Vec::new();
    assert!(mb.extract_matches(&mut matches, &mut indexes).is_err());
}

/// A reorg that replaces the block while its proof is built does not pair
/// the new block's header with the old block's txids.
#[cfg(debug_assertions)]
#[tokio::test]
async fn merkleblock_proof_header_and_txids_are_one_block_across_a_reorg() {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::hashes::Hash;
    use bitcoin::MerkleBlock;

    let (_dir, q) = temp_query("mb-reorg");
    let (genesis, genesis_cb) = coinbase(0, Fk::NULL, None);
    let genesis_fk = q.connect_block(Height(0), &genesis, &[genesis_cb]).unwrap();
    let (old, old_cb) = coinbase(1, genesis_fk, Some(genesis.hash));
    let txid = old_cb.tx.txid;
    q.connect_block(Height(1), &old, &[old_cb]).unwrap();
    let (new, new_cb) = coinbase(2, genesis_fk, Some(genesis.hash));
    let new_hash = new.hash;
    let q = Arc::new(q);
    let st = join_only_state(
        Arc::clone(&q),
        Arc::new(Mutex::new(rbitcoin_esplora::server::JoinCache::default())),
    );
    let reorg = Arc::clone(&q);
    handlers::after_next_merkleblock_block_read(move || {
        reorg.disconnect_tip().unwrap();
        reorg.connect_block(Height(1), &new, &[new_cb]).unwrap();
    });

    let resp = handlers::tx_merkleblock_proof_sync(st, block_hash_hex(&txid));
    assert_eq!(
        q.header_at_height(Height(1)).unwrap().unwrap().1.hash,
        new_hash,
        "the reorg landed inside the proof"
    );
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    let mb: MerkleBlock =
        deserialize(&rbitcoin_primitives::hex_decode(body.trim()).unwrap()).unwrap();
    assert_eq!(mb.header.block_hash().to_byte_array(), old.hash);
    let mut matches = Vec::new();
    let mut indexes = Vec::new();
    mb.extract_matches(&mut matches, &mut indexes)
        .expect("the header root is the root of the proof's txids");
    assert_eq!(matches, vec![bitcoin::Txid::from_byte_array(txid)]);
}

fn header_value(text: &str, name: &str) -> Option<String> {
    let want = name.to_ascii_lowercase();
    text.split("\r\n\r\n")
        .next()
        .unwrap_or("")
        .lines()
        .skip(1)
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case(&want))
        .map(|(_, v)| v.trim().to_string())
}

async fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    let (status, _hdrs, body) = http_get_raw(addr, path).await;
    (status, body)
}

async fn http_get_raw(addr: SocketAddr, path: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text
        .split("\r\n\r\n")
        .nth(1)
        .unwrap_or("")
        .trim()
        .to_string();
    (status, text, body)
}

async fn http_post(addr: SocketAddr, path: &str, body: &[u8]) -> (u16, String) {
    let (status, _hdrs, body) = http_post_raw(addr, path, body).await;
    (status, body)
}

async fn http_post_raw(addr: SocketAddr, path: &str, body: &[u8]) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    // One write: a handler that answers without reading the body closes the
    // socket, and on macOS a body that arrives after that resets the
    // connection before the answer is read.
    let mut msg = req.into_bytes();
    msg.extend_from_slice(body);
    stream.write_all(&msg).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text
        .split("\r\n\r\n")
        .nth(1)
        .unwrap_or("")
        .trim()
        .to_string();
    (status, text, body)
}

#[test]
fn esplora_listen_parse_tcp_and_path() {
    assert!(matches!(
        EsploraListen::parse("127.0.0.1:3000", 3000).unwrap(),
        EsploraListen::Tcp(_)
    ));
    assert!(matches!(
        EsploraListen::parse("", 3000).unwrap(),
        EsploraListen::Tcp(a) if a.port() == 3000
    ));
    #[cfg(unix)]
    {
        assert!(matches!(
            EsploraListen::parse("/run/rbitcoin/esplora.sock", 3000).unwrap(),
            EsploraListen::Unix(_)
        ));
        assert!(matches!(
            EsploraListen::parse("./esplora.sock", 3000).unwrap(),
            EsploraListen::Unix(_)
        ));
        // One path arm each: a leading dot, a slash, a `.sock` suffix.
        assert!(matches!(
            EsploraListen::parse(".hidden", 3000).unwrap(),
            EsploraListen::Unix(_)
        ));
        assert!(matches!(
            EsploraListen::parse("foo/bar", 3000).unwrap(),
            EsploraListen::Unix(_)
        ));
        assert!(matches!(
            EsploraListen::parse("esplora.sock", 3000).unwrap(),
            EsploraListen::Unix(_)
        ));
    }
    assert!(EsploraListen::parse("not-an-addr", 3000).is_err());
}

#[test]
fn join_idle_evicts_after_ttl() {
    let mut map = HashMap::new();
    let now = Instant::now();
    map.insert(
        "stale".into(),
        ClientJoins {
            last_req: now.checked_sub(JOIN_IDLE + Duration::from_secs(1)).unwrap(),
            ..ClientJoins::default()
        },
    );
    map.insert(
        "fresh".into(),
        ClientJoins {
            last_req: now,
            ..ClientJoins::default()
        },
    );
    sweep_clients(&mut map, now);
    assert!(!map.contains_key("stale"));
    assert!(map.contains_key("fresh"));
}

#[test]
fn join_idle_at_the_ttl_is_gone_and_the_client_cap_keeps_256() {
    let mut map = HashMap::new();
    let now = Instant::now();
    map.insert(
        "edge".into(),
        ClientJoins {
            last_req: now.checked_sub(JOIN_IDLE).unwrap(),
            ..ClientJoins::default()
        },
    );
    map.insert(
        "inside".into(),
        ClientJoins {
            last_req: now
                .checked_sub(JOIN_IDLE - Duration::from_nanos(1))
                .unwrap(),
            ..ClientJoins::default()
        },
    );
    sweep_clients(&mut map, now);
    assert!(!map.contains_key("edge"));
    assert!(map.contains_key("inside"));

    let mut full = HashMap::new();
    for i in 0..JOIN_MAX_CLIENTS {
        full.insert(
            format!("c{i}"),
            ClientJoins {
                last_req: now,
                ..ClientJoins::default()
            },
        );
    }
    sweep_clients(&mut full, now);
    assert_eq!(full.len(), JOIN_MAX_CLIENTS);

    full.insert(
        "oldest".into(),
        ClientJoins {
            last_req: now.checked_sub(Duration::from_secs(1)).unwrap(),
            ..ClientJoins::default()
        },
    );
    sweep_clients(&mut full, now);
    assert_eq!(full.len(), JOIN_MAX_CLIENTS);
    assert!(!full.contains_key("oldest"));
}

#[test]
fn join_bulk_cap_is_16_mib_and_keeps_a_two_mib_slot() {
    assert_eq!(JOIN_BULK_CAP, 16_777_216);
    let two_mib = rbitcoin_query::ShJoinSlot::with_spender_fk_count((2 * 1024 * 1024 - 144) / 8);
    assert!(two_mib.packed_bytes() > 1_048_576);
    assert!(two_mib.packed_bytes() < JOIN_BULK_CAP);
    let mut c = ClientJoins {
        last_bulk: HashMap::from([([1u8; 32], two_mib)]),
        ..ClientJoins::default()
    };
    cap_bulk(&mut c);
    assert_eq!(c.last_bulk.len(), 1);
}

#[test]
fn cap_bulk_keeps_the_cap_and_drops_one_byte_over() {
    let exact = rbitcoin_query::ShJoinSlot::with_spender_fk_count((JOIN_BULK_CAP - 144) / 8);
    assert_eq!(exact.packed_bytes(), JOIN_BULK_CAP);
    let mut at = ClientJoins {
        last_bulk: HashMap::from([([2u8; 32], Arc::clone(&exact))]),
        ..ClientJoins::default()
    };
    cap_bulk(&mut at);
    assert_eq!(at.last_bulk.len(), 1);

    let over = rbitcoin_query::testutil::sh_join_slot_over_16mib();
    let mut c = ClientJoins {
        last_bulk: HashMap::from([([3u8; 32], over)]),
        ..ClientJoins::default()
    };
    cap_bulk(&mut c);
    assert!(c.last_bulk.is_empty());
}

#[test]
fn retain_join_budget_keeps_a_last_sh_at_the_cap() {
    let exact = rbitcoin_query::ShJoinSlot::with_spender_fk_count((JOIN_BULK_CAP - 144) / 8);
    let mut c = ClientJoins {
        last_sh: Some(([4u8; 32], exact, 1)),
        ..ClientJoins::default()
    };
    retain_join_budget(&mut c);
    assert!(c.last_sh.is_some());
}

#[test]
fn named_join_client_drops_only_an_empty_id() {
    assert_eq!(named_join_client(None), None);
    assert_eq!(named_join_client(Some("")), None);
    assert_eq!(named_join_client(Some("c1")), Some("c1"));
}

#[test]
fn esplora_stop_load_follows_store() {
    let stop = EsploraStop::new(false);
    assert!(!stop.load());
    stop.store(true);
    assert!(stop.load());
}

#[test]
fn blindbit_default_inflight_is_half_the_pool() {
    let pool = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(4)
        .max(4);
    assert_eq!(rbitcoin_esplora::blindbit::default_max_inflight(), pool / 2);
    assert!(rbitcoin_esplora::blindbit::default_max_inflight() >= 2);
}

#[test]
fn esplora_perf_window_resets_and_totals_keep_the_note() {
    const NOTE: u64 = 1_000_000_000;
    let _ = sample_reset_perf();
    let before = perf_totals();
    METER.note(NOTE);
    let window = sample_reset_perf();
    let after = perf_totals();
    assert!(window.0 >= 1 && window.1 >= NOTE && window.2 >= NOTE);
    assert!(after.0 > before.0);
    assert!(after.1 >= before.1.saturating_add(NOTE));
}

fn join_only_state(q: Arc<Query>, cache: Arc<Mutex<JoinCache>>) -> AppState {
    AppState {
        query: q,
        network: Network::Regtest,
        mempool: None,
        max_body: 1 << 20,
        sh_join: cache,
        join_header_trusted: true,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    }
}

#[test]
fn with_sh_join_empty_slot_unblocks_waiter() {
    let (_dir, q) = temp_query("join-empty-waiter");
    let st = Arc::new(join_only_state(
        Arc::new(q),
        Arc::new(Mutex::new(JoinCache::default())),
    ));
    let sh = [0x11u8; 32];
    let (leader_in, leader_in_rx) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let st_l = Arc::clone(&st);
    let leader = std::thread::spawn(move || {
        st_l.with_sh_join(Some("c1"), &sh, |slot| {
            *slot = None;
            let _ = leader_in.send(());
            let _ = release_rx.recv();
        });
    });
    leader_in_rx.recv().expect("leader entered f");
    let inf = st
        .sh_join
        .lock()
        .unwrap()
        .clients
        .get("c1")
        .and_then(|c| c.inflight.get(&sh).cloned())
        .expect("leader inflight");
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let st_w = Arc::clone(&st);
    let waiter = std::thread::spawn(move || {
        st_w.with_sh_join(Some("c1"), &sh, |slot| {
            let _ = done_tx.send(slot.is_none());
        });
    });
    assert!(
        inf.wait_queued(Duration::from_secs(2)),
        "waiter did not queue on the empty join"
    );
    let _ = release.send(());
    leader.join().expect("leader");
    let empty = done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter unblocked after empty join");
    assert!(empty, "finished empty slot");
    waiter.join().expect("waiter");
}

#[test]
fn with_sh_join_leader_panic_unblocks_waiter() {
    let (_dir, q) = temp_query("join-panic-waiter");
    let st = Arc::new(join_only_state(
        Arc::new(q),
        Arc::new(Mutex::new(JoinCache::default())),
    ));
    let sh = [0x22u8; 32];
    let (leader_in, leader_in_rx) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let st_l = Arc::clone(&st);
    let leader = std::thread::spawn(move || {
        st_l.with_sh_join(Some("c1"), &sh, |_slot| {
            let _ = leader_in.send(());
            let _ = release_rx.recv();
            panic!("join leader unwind");
        });
    });
    leader_in_rx.recv().expect("leader entered f");
    let inf = st
        .sh_join
        .lock()
        .unwrap()
        .clients
        .get("c1")
        .and_then(|c| c.inflight.get(&sh).cloned())
        .expect("leader inflight");
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let st_w = Arc::clone(&st);
    let waiter = std::thread::spawn(move || {
        st_w.with_sh_join(Some("c1"), &sh, |_slot| {
            let _ = done_tx.send(());
        });
    });
    assert!(
        inf.wait_queued(Duration::from_secs(2)),
        "waiter did not queue before the leader unwound"
    );
    let _ = release.send(());
    let _ = leader.join();
    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter unblocked after leader panic");
    waiter.join().expect("waiter");
}

#[tokio::test]
async fn with_sh_join_last1_clone_visible_to_overlapping_get() {
    use rbitcoin_store::script_hash;

    let (_a1, spk1) = regtest_p2wpkh();
    let (_dir, q) = temp_query("join-last1-clone");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    q.connect_block(Height(1), &h1, &[cb1, two_script_pay(0x11, spk1.clone())])
        .unwrap();
    let q = Arc::new(q);
    let sh1 = script_hash(spk1.as_bytes());
    let h1hex = hex_encode(sh1);
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let app = app_with_join(Arc::clone(&q), Arc::clone(&cache), true);
    let (st, body) =
        oneshot_http(&app, get_with_client(&format!("/scripthash/{h1hex}"), "c1")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(cache.lock().unwrap().last_sh_key("c1"), Some(sh1));

    let st = Arc::new(join_only_state(Arc::clone(&q), Arc::clone(&cache)));
    let (holder_in, holder_in_rx) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let st_a = Arc::clone(&st);
    let holder = std::thread::spawn(move || {
        st_a.with_sh_join(Some("c1"), &sh1, |slot| {
            assert!(slot.is_some(), "holder must see warm last-1");
            let _ = holder_in.send(());
            let _ = release_rx.recv();
        });
    });
    holder_in_rx.recv().expect("holder entered f");
    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
    let st_b = Arc::clone(&st);
    let overlap = std::thread::spawn(move || {
        st_b.with_sh_join(Some("c1"), &sh1, |slot| {
            let _ = seen_tx.send(slot.is_some());
        });
    });
    let saw = seen_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("overlap entered f");
    assert!(
        saw,
        "overlapping same-sh GET must clone last-1, not take it"
    );
    let _ = release.send(());
    holder.join().expect("holder");
    overlap.join().expect("overlap");
}

#[test]
fn with_sh_join_drops_last_sh_over_bulk_cap() {
    let (_dir, q) = temp_query("join-oversize-last-sh");
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let st = join_only_state(Arc::new(q), Arc::clone(&cache));
    let sh = [0x33u8; 32];
    let slot = rbitcoin_query::testutil::sh_join_slot_over_16mib();
    assert!(
        slot.packed_bytes() > JOIN_BULK_CAP,
        "fixture must exceed 16 MiB packed"
    );
    st.with_sh_join(Some("c1"), &sh, |s| {
        *s = Some(Arc::clone(&slot));
    });
    assert!(
        cache.lock().unwrap().last_sh_key("c1").is_none(),
        "oversize last-1 is used then not retained"
    );
}

#[test]
fn late_waiter_keeps_a_newer_last_sh() {
    let (_dir, q) = temp_query("join-late-waiter-last-sh");
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let st = Arc::new(join_only_state(Arc::new(q), Arc::clone(&cache)));
    let sh_old = [0x11u8; 32];
    let sh_new = [0x22u8; 32];
    let slot = rbitcoin_query::testutil::sh_join_slot_small();
    let (leader_in, leader_in_rx) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let st_l = Arc::clone(&st);
    let slot_l = Arc::clone(&slot);
    let leader = std::thread::spawn(move || {
        st_l.with_sh_join(Some("c1"), &sh_old, |s| {
            *s = Some(slot_l);
            let _ = leader_in.send(());
            let _ = release_rx.recv();
        });
    });
    leader_in_rx.recv().expect("leader entered f");
    let slot_b = Arc::clone(&slot);
    st.with_sh_join(Some("c1"), &sh_new, |n| {
        *n = Some(slot_b);
    });
    assert_eq!(
        cache.lock().unwrap().last_sh_key("c1"),
        Some(sh_new),
        "a newer script that finishes while the older leader is inside f is last-1"
    );
    let (waiter_in, waiter_in_rx) = std::sync::mpsc::channel::<()>();
    let (waiter_go, waiter_go_rx) = std::sync::mpsc::channel::<()>();
    let st_w = Arc::clone(&st);
    let slot_w = Arc::clone(&slot);
    let waiter = std::thread::spawn(move || {
        st_w.with_sh_join(Some("c1"), &sh_old, |s| {
            *s = Some(slot_w);
            let _ = waiter_in.send(());
            let _ = waiter_go_rx.recv();
        });
    });
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        waiter_in_rx.try_recv().is_err(),
        "waiter must block on the leader, not run the join itself"
    );
    let _ = release.send(());
    leader.join().expect("leader");
    assert_eq!(
        cache.lock().unwrap().last_sh_key("c1"),
        Some(sh_new),
        "an older leader that finishes after a newer script must not replace last-1"
    );
    waiter_in_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter entered f after the leader finished");
    let _ = waiter_go.send(());
    waiter.join().expect("waiter");
    assert_eq!(
        cache.lock().unwrap().last_sh_key("c1"),
        Some(sh_new),
        "a late waiter must not put the old scripthash back over a newer last-1"
    );
}

#[cfg(unix)]
#[cfg(unix)]
#[tokio::test]
async fn bind_unix_socket_does_not_strip_dir_search() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    extern "C" {
        fn umask(mask: u32) -> u32;
    }
    // SAFETY: `umask` is process-global. This test restores `old` before return.
    let old = unsafe { umask(0o022) };
    let stop = Arc::new(AtomicBool::new(false));
    let bare = Arc::new(AtomicBool::new(false));
    let worker = {
        let stop = Arc::clone(&stop);
        let bare = Arc::clone(&bare);
        std::thread::spawn(move || {
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let path = std::env::temp_dir().join(format!(
                    "rbitcoin-umask-probe-esplora-{}-{}",
                    std::process::id(),
                    n
                ));
                n += 1;
                if std::fs::create_dir(&path).is_err() {
                    continue;
                }
                let mode = std::fs::metadata(&path).map(|m| m.permissions().mode() & 0o111);
                let _ = std::fs::remove_dir(&path);
                if mode.is_ok_and(|m| m == 0) {
                    bare.store(true, Ordering::Relaxed);
                    break;
                }
            }
        })
    };
    let dir = rbitcoin_query::testutil::TempDir::for_socket().expect("temp dir");
    for i in 0..200 {
        let sock = dir.path().join(format!("s{i}.sock"));
        let listener = rbitcoin_esplora::server::bind_unix_mode(&sock, 0o660).expect("bind");
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o660, "socket mode");
        drop(listener);
        let _ = std::fs::remove_file(&sock);
        if bare.load(Ordering::Relaxed) {
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    let _ = worker.join();
    // SAFETY: restores the umask saved at the start of this test.
    unsafe { umask(old) };
    assert!(
        !bare.load(Ordering::Relaxed),
        "unix bind changed umask and a temp dir lost search permission"
    );
}

fn two_script_pay(tag: u8, spk: bitcoin::ScriptBuf) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0] = tag;
    txid[31] = 0xaa;
    TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1_0000_0000, spk.to_bytes())],
    }
}

fn app_with_join(q: Arc<Query>, cache: Arc<Mutex<JoinCache>>, trusted: bool) -> Router {
    let state = AppState {
        query: q,
        network: Network::Regtest,
        mempool: None,
        max_body: 1 << 20,
        sh_join: cache,
        join_header_trusted: trusted,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    Router::new()
        .route("/scripthash/{hash}", get(handlers::scripthash_info))
        .route("/scripthash/{hash}/utxo", get(handlers::scripthash_utxo))
        .route("/scripthash/{hash}/txs", get(handlers::scripthash_txs))
        .route(
            "/scripthash/{hash}/txs/chain",
            get(handlers::scripthash_txs_chain),
        )
        .route(
            "/scripthash/{hash}/txs/summary",
            get(handlers::scripthash_txs_summary),
        )
        .route("/address/{addr}/utxo", get(handlers::address_utxo))
        .route("/scripthashes/txs", post(handlers::post_scripthashes_txs))
        .route(
            "/scripthashes/txs/summary",
            post(handlers::post_scripthashes_txs_summary),
        )
        .with_state(state)
}

async fn oneshot_http(app: &Router, req: axum::http::Request<axum::body::Body>) -> (u16, String) {
    use tower::ServiceExt;
    let resp = app.clone().oneshot(req).await.expect("oneshot");
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn get_with_client(path: &str, client: &str) -> axum::http::Request<axum::body::Body> {
    axum::http::Request::builder()
        .uri(path)
        .header("X-Rbitcoin-Client", client)
        .body(axum::body::Body::empty())
        .unwrap()
}

/// Five coinbase blocks paying `0x51`, and a one-create-per-wave walk over
/// that script at the tip.
#[cfg(unix)]
fn five_block_history(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    Arc<Query>,
    rbitcoin_query::scripthash::ShHistoryWalk,
) {
    let (dir, q) = temp_query(label);
    let mut prev = Fk::NULL;
    let mut parent = None;
    for h in 0..5 {
        let (header, cb) = coinbase(h, prev, parent);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[cb]).unwrap();
    }
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let walk = rbitcoin_query::scripthash::ShHistoryWalk::new(&script_hash(&[0x51]), &view, 1);
    (dir, Arc::new(q), walk)
}

/// A reader that leaves a history body unread past the stall limit ends the
/// walk, and what it then reads is not a complete body.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn stalled_history_reader_ends_the_walk() {
    use rbitcoin_esplora::internal::{write_history, ChunkBody};
    let (_dir, q, walk) = five_block_history("esplora-history-stall");
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let (start, started) = tokio::sync::oneshot::channel();
    start.send(()).unwrap();
    write_history(q, walk, tx, Duration::from_secs(120), started).await;
    let body = axum::body::Body::new(ChunkBody::new(rx, tokio::sync::oneshot::channel().0));
    assert!(axum::body::to_bytes(body, 1 << 20).await.is_err());
}

/// The walk reads nothing until its body is first polled, so the create scan
/// never runs while the response is still inside the middleware and the
/// request timeout. A body dropped unpolled ends the walk with no rows.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn history_walk_waits_for_the_first_body_poll() {
    use rbitcoin_esplora::internal::{write_history, ChunkBody};
    let (_dir, q, walk) = five_block_history("esplora-history-unpolled");
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    let (start, started) = tokio::sync::oneshot::channel::<()>();
    drop(start);
    write_history(q, walk, tx, Duration::from_secs(120), started).await;
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));

    let (_dir, q, walk) = five_block_history("esplora-history-polled");
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let (start, started) = tokio::sync::oneshot::channel();
    let producer = tokio::spawn(write_history(
        q,
        walk,
        tx,
        Duration::from_secs(120),
        started,
    ));
    let body = axum::body::Body::new(ChunkBody::new(rx, start));
    let bytes = axum::body::to_bytes(body, 1 << 20)
        .await
        .expect("whole body");
    let rows: Vec<Value> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(rows.len(), 5);
    producer.await.unwrap();
}

/// TCP mounts no `/internal` route, so with the SH index off an internal
/// stats path is still the unknown-path 404 while the public twin is 503.
#[tokio::test]
async fn tcp_internal_stats_path_is_404_without_sh_index() {
    let (_dir, q) = temp_query("esplora-internal-sh-off");
    q.set_sh_index_enabled(false);
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let zeros = "00".repeat(32);
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{zeros}")).await;
    assert_eq!(st, 503, "{body}");
    for p in [
        format!("/internal/scripthash/{zeros}"),
        format!("/internal/address/bcrt1q?asof={zeros}"),
    ] {
        let (st, body) = http_get(handle.local_addr, &p).await;
        assert_eq!((st, body.as_str()), (404, "Not Found"), "{p}");
    }
    handle.shutdown().await;
}

#[tokio::test]
async fn address_without_sh_index_is_503_disabled() {
    let (_dir, q) = temp_query("esplora-sh-off");
    q.set_sh_index_enabled(false);
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let state = AppState {
        query: Arc::new(q),
        network: Network::Regtest,
        mempool: None,
        max_body: 1024,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    let app = Router::new()
        .route("/address/{addr}/utxo", get(handlers::address_utxo))
        .route("/addresses/txs", post(handlers::post_addresses_txs))
        .route("/scripthashes/txs", post(handlers::post_scripthashes_txs))
        .route("/blocks/tip/height", get(tip_height))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            stamp_chain_view_mw,
        ))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let dummy = "bcrt1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqz8z5y2";
    let (st, body) = http_get(addr, &format!("/address/{dummy}/utxo")).await;
    assert_eq!(st, 503, "{body}");
    assert_eq!(body, rbitcoin_query::SCRIPTHASH_INDEX_DISABLED);
    let (st, body) = http_get(addr, "/blocks/tip/height").await;
    assert_eq!(st, 200, "tip must work without SH: {body}");
    let (st, body) = http_post(addr, "/addresses/txs", b"[]").await;
    assert_eq!(st, 503, "{body}");
    assert_eq!(body, rbitcoin_query::SCRIPTHASH_INDEX_DISABLED);
    let (st, body) = http_post(addr, "/scripthashes/txs", b"[]").await;
    assert_eq!(st, 503, "{body}");
    assert_eq!(body, rbitcoin_query::SCRIPTHASH_INDEX_DISABLED);
}

#[tokio::test]
async fn http_503_chain_view_moved_omits_tip_header() {
    let (_dir, q) = temp_query("http-503-moved");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let state = AppState {
        query: Arc::new(q),
        network: Network::Regtest,
        mempool: None,
        max_body: 1024,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    async fn die_tip(State(st): State<AppState>) -> &'static str {
        st.query.disconnect_tip().unwrap();
        "ok"
    }
    let app = Router::new()
        .route("/blocks/tip/hash", get(die_tip))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            stamp_chain_view_mw,
        ))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let (st, raw, body) = http_get_raw(addr, "/blocks/tip/hash").await;
    assert_eq!(st, 503, "body={body}");
    assert!(
        body.contains("chain view moved"),
        "503 body must name the move: {body}"
    );
    assert!(
        header_value(&raw, HDR_CHAIN_TIP).is_none(),
        "503 must not stamp a fork tip"
    );
}

#[test]
fn pin_or_reject_without_asof_on_an_empty_chain() {
    let (_dir, q) = temp_query("pin-empty");
    match pin_or_reject(&q, rbitcoin_query::ChainViewKind::Tip, None) {
        Ok(None) => {}
        Ok(Some(_)) => panic!("empty chain pinned a view"),
        Err(r) => panic!("status {}", r.status()),
    }
}

#[tokio::test]
async fn asof_of_a_moved_view_is_404() {
    let (_dir, q) = temp_query("asof-moved");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    let hash = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let state = AppState {
        query: Arc::new(q),
        network: Network::Regtest,
        mempool: None,
        max_body: 1024,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    async fn pin_then_move(State(st): State<AppState>, AsOf(asof): AsOf) -> Response {
        let view = match pin_or_reject(&st.query, rbitcoin_query::ChainViewKind::Tip, asof) {
            Ok(v) => v,
            Err(r) => return r,
        };
        st.query.disconnect_tip().unwrap();
        maybe_attach_view("ok".into_response(), view)
    }
    let app = Router::new()
        .route("/tx/{txid}/status", get(pin_then_move))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            stamp_chain_view_mw,
        ))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let (st, body) = http_get(
        addr,
        &format!("/tx/ab/status?asof={}", block_hash_hex(&hash)),
    )
    .await;
    assert_eq!(st, 404, "{body}");
    assert!(!body.contains("chain view moved"), "{body}");
}

/// The bulk outspends reply carries the view its slots were read on, so the
/// middleware checks that view, not its own earlier pin, after the body is
/// built.
#[test]
fn bulk_outspends_reply_carries_its_view() {
    let (_dir, q) = temp_query("outspends-view");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let q = Arc::new(q);
    let st = join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())));
    let resp = rbitcoin_esplora::internal::outspends_for_txid_opts(&st, vec![Some([0xab; 32])]);
    assert_eq!(resp.status(), StatusCode::OK);
    let tip = q.pin_chain_view().unwrap().expect("tip view");
    assert_eq!(
        resp.extensions().get::<rbitcoin_query::ChainView>(),
        Some(&tip)
    );
}

#[tokio::test]
async fn body_at_max_is_not_413_and_300_slots_fit() {
    // Body length against `max_body`, and the 300-element outs list. The routes call these checks.
    let (dir, q) = temp_query("body-max");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let q = Arc::new(q);
    let mp = dir.join("mp");
    std::fs::create_dir_all(&mp).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp, Arc::clone(&q)).unwrap();
    let state = |max_body: usize, mempool: bool| AppState {
        query: Arc::clone(&q),
        network: Network::Regtest,
        mempool: mempool.then(|| Arc::clone(&hub)),
        max_body,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    let at = Bytes::new();
    let over = Bytes::from_static(b"x");
    let codes = |name: &str, at_max: Response, too_big: Response| {
        assert_ne!(at_max.status(), StatusCode::PAYLOAD_TOO_LARGE, "{name}");
        assert_eq!(too_big.status(), StatusCode::PAYLOAD_TOO_LARGE, "{name}");
    };
    codes(
        "post_block_height_outs",
        handlers::post_block_height_outs(State(state(0, false)), AsOf(None), at.clone()).await,
        handlers::post_block_height_outs(State(state(0, false)), AsOf(None), over.clone()).await,
    );
    codes(
        "post_scripthashes_txs",
        handlers::post_scripthashes_txs(
            State(state(0, false)),
            JoinClient(None),
            AxumQuery(handlers::AfterTxidQuery::default()),
            at.clone(),
        )
        .await,
        handlers::post_scripthashes_txs(
            State(state(0, false)),
            JoinClient(None),
            AxumQuery(handlers::AfterTxidQuery::default()),
            over.clone(),
        )
        .await,
    );
    codes(
        "post_txs_test",
        handlers::post_txs_test(
            State(state(0, false)),
            AxumQuery(handlers::MaxFeeQuery::default()),
            at.clone(),
        )
        .await,
        handlers::post_txs_test(
            State(state(0, false)),
            AxumQuery(handlers::MaxFeeQuery::default()),
            over.clone(),
        )
        .await,
    );
    codes(
        "post_tx",
        handlers::post_tx(State(state(0, true)), at.clone()).await,
        handlers::post_tx(State(state(0, true)), over.clone()).await,
    );
    codes(
        "post_tx_package",
        handlers::post_tx_package(
            State(state(0, true)),
            AxumQuery(handlers::PackageQuery::default()),
            at.clone(),
        )
        .await,
        handlers::post_tx_package(
            State(state(0, true)),
            AxumQuery(handlers::PackageQuery::default()),
            over.clone(),
        )
        .await,
    );
    #[cfg(unix)]
    {
        codes(
            "post_internal_txs",
            rbitcoin_esplora::internal::post_internal_txs(State(state(0, false)), at.clone()).await,
            rbitcoin_esplora::internal::post_internal_txs(State(state(0, false)), over.clone())
                .await,
        );
        codes(
            "post_outspends_by_txid",
            rbitcoin_esplora::internal::post_outspends_by_txid(State(state(0, false)), at.clone())
                .await,
            rbitcoin_esplora::internal::post_outspends_by_txid(
                State(state(0, false)),
                over.clone(),
            )
            .await,
        );
        codes(
            "post_outspends_by_outpoint",
            rbitcoin_esplora::internal::post_outspends_by_outpoint(
                State(state(0, false)),
                at.clone(),
            )
            .await,
            rbitcoin_esplora::internal::post_outspends_by_outpoint(
                State(state(0, false)),
                over.clone(),
            )
            .await,
        );
    }
    let slots = Bytes::from(serde_json::to_vec(&vec![[0u32, 0, 0]; 300]).unwrap());
    let resp =
        handlers::post_block_height_outs(State(state(slots.len(), false)), AsOf(None), slots).await;
    assert_ne!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_ne!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[test]
fn output_by_position_paths_accept_asof() {
    assert!(path_accepts_asof("/block-height/1/tx/0"));
    assert!(path_accepts_asof("/block-height/1/tx/0/out/0"));
    assert!(path_accepts_asof("/tx/ab/out/0"));
    assert!(path_accepts_asof("/block-heights/txs/outs"));
    assert!(!path_accepts_asof("/block-height/1"));
    assert!(!path_accepts_asof("/tx/ab"));
    assert!(!path_accepts_asof("/block/ab/tx/0"));
}

#[test]
fn config_defaults_use_public_proxy_limits() {
    let cfg = EsploraConfig::new("0.0.0.0:3000".parse().unwrap());
    assert_eq!(cfg.limits, ServeLimits::for_public_proxy());
}

/// The socket's uncapped stats twins pin and accept `?asof=` like `/address/:a`.
#[test]
fn internal_stats_paths_pin_the_sh_view() {
    for internal in ["/internal/address/bcrt1q", "/internal/scripthash/ab"] {
        assert!(path_accepts_asof(internal), "{internal}");
        assert!(path_uses_sh_view(internal), "{internal}");
    }
    assert!(!path_accepts_asof("/internal/block/ab/txs"));
    assert!(!path_uses_sh_view("/internal/block/ab/txs"));
}

#[test]
fn asof_query_is_gated_to_documented_routes() {
    assert!(path_accepts_asof("/tx/ab/status"));
    assert!(path_accepts_asof("/tx/ab/outspends"));
    assert!(path_accepts_asof("/tx/ab/outspend/0"));
    assert!(path_accepts_asof("/scripthash/ab/utxo"));
    assert!(path_accepts_asof("/address/bcrt1q/txs/chain/cd"));
    assert!(path_accepts_asof("/address/bcrt1q/txs/summary"));
    assert!(path_accepts_asof("/scripthash/ab/txs/summary/cd"));
    assert!(!path_accepts_asof("/address/bcrt1q/txs/mempool"));
    assert!(!path_accepts_asof("/tx/ab"));
    assert!(!path_accepts_asof("/block-height/1"));
    assert!(!path_accepts_asof("/mempool"));
    assert!(!path_accepts_asof("/scripthash/ab/txs/mempool"));
    assert!(path_never_pins("/mempool"));
    assert!(path_never_pins("/mempool/txids"));
    assert!(path_never_pins("/mempool/removed"));
    assert!(path_never_pins("/fee-estimates"));
    assert!(path_never_pins("/tx"));
    assert!(!path_never_pins("/tx/ab"));
    assert!(parse_asof_param(&AsOfQuery { asof: None })
        .unwrap()
        .is_none());
    assert!(parse_asof_param(&AsOfQuery {
        asof: Some(String::new())
    })
    .is_err());
    assert!(parse_asof_param(&AsOfQuery {
        asof: Some("zz".into())
    })
    .is_err());
    assert!(parse_hash32("aa").is_err());
    assert!(parse_hash32("zz".repeat(32).as_str()).is_err());
}

/// No-hub Esplora: empty mempool, no fee estimates, POST /tx is 503.
/// Live `esplora_broadcast` always has a hub.
#[tokio::test]
async fn remaining_routes_fixture() {
    let (_dir, q) = temp_query("remain");
    let (header, ta) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    let (st, body) = http_get(addr, "/mempool").await;
    assert_eq!(st, 200, "{body}");
    let mem: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(mem["count"], 0);

    // No mempool, no estimate. Regtest returns an empty map so a client can
    // apply its own fallback. It must not invent a sat/vB.
    let (st, raw, body) = http_get_raw(addr, "/fee-estimates").await;
    assert_eq!(st, 200, "{body}");
    let estimates: Value = serde_json::from_str(&body).expect("fee-estimates json");
    assert_eq!(
        estimates,
        json!({}),
        "an empty estimator must not invent a target: {body}"
    );
    // electrs sends every 200 here, `{}` included, with TTL_SHORT.
    assert_eq!(
        header_value(&raw, "cache-control").as_deref(),
        Some("public, max-age=10"),
        "{raw}"
    );

    let main_cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Bitcoin);
    let main_handle = run_esplora(main_cfg, Arc::clone(&q), None)
        .await
        .expect("mainnet listen");
    let (st, raw, body) = http_get_raw(main_handle.local_addr, "/fee-estimates").await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains("fee estimates unavailable"), "{body}");
    // A 503 carries no freshness, so no cache keeps it.
    assert_eq!(header_value(&raw, "cache-control"), None, "{raw}");

    // mempool.space's tiers are its backend's /api/v1 surface, not Esplora's.
    for path in ["/fees/recommended", "/v1/fees/recommended"] {
        let (st, body) = http_get(addr, path).await;
        assert_eq!(st, 404, "{path}: {body}");
    }

    // mempool.space's websocket is its backend's /api/v1/ws, not Esplora's.
    for path in ["/ws", "/v1/ws"] {
        let (st, body) = http_get(addr, path).await;
        assert_eq!(st, 404, "{path}: {body}");
    }

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req =
        "POST /tx HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2\r\nConnection: close\r\n\r\nab";
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(
        text.contains("503") || text.contains("mempool"),
        "expected 503 without hub: {text}"
    );

    handle.shutdown().await;
}

/// Reconstruct meters + no-hub empty mempool lists (HTTP JSON/raw/status ride
/// `esplora_broadcast_visible_in_rpc_and_electrum`).
#[allow(clippy::cognitive_complexity)] // meters + leftover header/height/status needles
#[tokio::test]
async fn block_raw_summary_status_and_mempool_routes() {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::hashes::Hash;
    use bitcoin::{Block, MerkleBlock};

    let (_dir, q) = temp_query("p0-block");
    let mut prev = Fk::NULL;
    let mut parent_hash: Option<[u8; 32]> = None;
    let mut hashes = Vec::new();
    let mut coinbase_txids = Vec::new();
    for h in 0..3u32 {
        let (header, ta) = coinbase(h, prev, parent_hash);
        parent_hash = Some(header.hash);
        hashes.push(header.hash);
        coinbase_txids.push(ta.tx.txid);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    let _ = q.sample_reset_reconstruct_archived();
    let h1 = block_hash_hex(&hashes[1]);
    let (st, body) = http_get(addr, &format!("/block/{h1}")).await;
    assert_eq!(st, 200, "block json {body}");
    assert_eq!(
        q.sample_reset_reconstruct_archived(),
        0,
        "/block JSON uses stamped size/weight"
    );

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req =
        format!("GET /block/{h1}/raw HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let sep = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http headers");
    let raw = &buf[sep + 4..];
    assert!(
        String::from_utf8_lossy(&buf[..sep]).contains("200"),
        "raw status"
    );
    let block: Block = deserialize(raw).expect("decode raw block");
    assert_eq!(block.txdata.len(), 1);
    assert!(
        q.sample_reset_reconstruct_archived() >= 1,
        "/block/:hash/raw must reconstruct wire"
    );

    let _ = q.sample_reset_reconstruct_archived();
    let (st, _) = http_get(addr, "/blocks").await;
    assert_eq!(st, 200);
    assert_eq!(
        q.sample_reset_reconstruct_archived(),
        0,
        "/blocks summaries use stamped size/weight"
    );

    let txid0 = block_hash_hex(&coinbase_txids[0]);
    let _ = q.sample_reset_reconstruct_archived();
    let (st, body) = http_get(addr, &format!("/tx/{txid0}/merkleblock-proof")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        q.sample_reset_reconstruct_archived(),
        0,
        "merkleblock-proof uses txid.body + header, not full reconstruct"
    );
    let mb_bytes = rbitcoin_primitives::hex_decode(&body).unwrap();
    let mb: MerkleBlock = deserialize(&mb_bytes).expect("merkleblock");
    let mut matches = Vec::new();
    let mut indexes = Vec::new();
    mb.extract_matches(&mut matches, &mut indexes).unwrap();
    assert_eq!(indexes, vec![0]);
    assert_eq!(matches.len(), 1);
    assert_eq!(
        matches[0],
        bitcoin::Txid::from_byte_array(coinbase_txids[0])
    );
    let stored = q.wire_header_at_height(Height(0)).unwrap();
    assert_eq!(
        mb.header, stored,
        "merkleblock proof header is the stored block"
    );

    let (st, body) = http_get(addr, "/mempool/txids").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body, "[]");
    let (st, body) = http_get(addr, "/mempool/recent").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body, "[]");
    let (st, body) = http_get(addr, "/mempool/removed").await;
    assert_eq!(st, 200, "no mempool, no rows: {body}");
    assert_eq!(body, r#"{"oldest":1,"removed":[]}"#);

    let sh_hex = hex_encode(rbitcoin_store::script_hash(&[0x51]));
    let (st, body) = http_get(addr, &format!("/scripthash/{sh_hex}/txs/mempool")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body, "[]");

    let (st, body) = http_get(addr, "/block-height/1").await;
    assert_eq!(st, 200, "block-height body={body}");
    assert_eq!(body, block_hash_hex(&hashes[1]));
    let (st, _) = http_get(addr, "/block-height/99").await;
    assert_eq!(st, 404);

    let hash_disp = block_hash_hex(&hashes[1]);
    let (st, body) = http_get(addr, &format!("/block/{hash_disp}/header")).await;
    assert_eq!(st, 200, "header body len={}", body.len());
    assert_eq!(body.len(), 160);
    let wire = q.wire_header_at_height(Height(1)).unwrap();
    let expected = encode_header_hex(&wire).unwrap();
    assert_eq!(body, expected);
    let miss = "ff".repeat(32);
    let (st, _) = http_get(addr, &format!("/block/{miss}/header")).await;
    assert_eq!(st, 404);

    let (fk, _) = q.get_tx_by_txid(&coinbase_txids[0]).unwrap().unwrap();
    let st_json = tx_status_json(&q, fk).unwrap();
    assert_eq!(st_json["confirmed"], true);
    assert_eq!(st_json["block_height"], 0);

    handle.shutdown().await;
}

/// Regtest P2WPKH address + scriptPubKey.
fn regtest_p2wpkh() -> (String, bitcoin::ScriptBuf) {
    regtest_p2wpkh_sk(7)
}

fn regtest_p2wpkh_sk(fill: u8) -> (String, bitcoin::ScriptBuf) {
    use bitcoin::key::CompressedPublicKey;
    use bitcoin::secp256k1::{Secp256k1, SecretKey};
    use bitcoin::{Address, Network, PrivateKey};
    let secp = Secp256k1::new();
    let sk = SecretKey::from_slice(&[fill; 32]).expect("sk");
    let pk = PrivateKey::new(sk, Network::Regtest);
    let cpk = CompressedPublicKey::from_private_key(&secp, &pk).expect("cpk");
    let addr = Address::p2wpkh(&cpk, Network::Regtest);
    let spk = addr.script_pubkey();
    (addr.to_string(), spk)
}

fn display_txid(txid: bitcoin::Txid) -> String {
    txid.to_string()
}

/// electrs: a start index at or past the last tx is 404, not an empty page.
#[tokio::test]
async fn block_txs_past_end_is_not_found() {
    let (_dir, q) = temp_query("txs-range");
    let (header, ta) = coinbase(0, Fk::NULL, None);
    let hash = header.hash;
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let h = block_hash_hex(&hash);
    let (st, body) = http_get(handle.local_addr, &format!("/block/{h}/txs/0")).await;
    assert_eq!(st, 200, "{body}");
    let rows: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rows.as_array().map(|a| a.len()), Some(1), "{body}");
    let (st, body) = http_get(handle.local_addr, &format!("/block/{h}/txs/25")).await;
    assert_eq!(st, 404, "{body}");
    assert!(body.contains("start index out of range"), "{body}");
    let (st, body) = http_get(handle.local_addr, &format!("/block/{h}/txs/1")).await;
    assert_eq!(st, 400, "{body}");
    handle.shutdown().await;
}

/// Spend of `prev:vout` with the given outputs; `wit` adds a witness stack.
fn summary_spend(tag: u8, prev: [u8; 32], vout: u32, outs: &[u64], wit: bool) -> TxApply {
    let mut txid = [tag; 32];
    txid[31] = 0x5a;
    TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: outs.len() as u32,
        },
        inputs: vec![InputRecord {
            prev_txid: prev,
            parent: rbitcoin_store::InputParent::Unlinked { vout },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: if wit {
                vec![vec![0x30; 71], vec![0x02; 33]]
            } else {
                vec![]
            },
        }],
        outputs: outs
            .iter()
            .map(|&v| OutputRecord::unspent(v, vec![0x51]))
            .collect(),
    }
}

async fn assert_block_routes_not_found(addr: SocketAddr, hash: &str, reason: &str) {
    for suffix in [
        "",
        "/status",
        "/header",
        "/raw",
        "/txids",
        "/txid/0",
        "/txs",
        "/txs/0",
        "/txs/summary",
    ] {
        let (st, _, _) = http_get_raw(addr, &format!("/block/{hash}{suffix}")).await;
        assert_eq!(st, 404, "{reason}: {suffix}");
    }
}

/// `/block/:hash/txs/summary`: one `[txid, fee, weight, value]` row per tx in
/// `/txids` order, coinbase first with fee 0, the same chain-tip stamp, and
/// the same archive eligibility as `/txids`, including current-process reorgs.
#[tokio::test]
async fn block_txs_summary_rows_and_misses() {
    let (_dir, q) = temp_query("blk-txs-summary");
    let mut prev = Fk::NULL;
    let mut parent_hash = None;
    let mut cbs = Vec::new();
    for h in 0..3u32 {
        let (header, ta) = coinbase(h, prev, parent_hash);
        parent_hash = Some(header.hash);
        cbs.push(ta.tx.txid);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    let cb_value = 50_0000_0000u64;
    let a_outs = [20_0000_0000, 0, 29_9999_0000];
    let a = summary_spend(0xa1, cbs[0], 0, &a_outs, true);
    let b = summary_spend(0xb2, cbs[1], 0, &[cb_value - 2_500], false);
    let c = summary_spend(0xc3, a.tx.txid, 2, &[29_9998_0000, 0], true);
    let prevout_value = [cb_value, cb_value, a_outs[2]];
    let (h3, cb3) = coinbase(3, prev, parent_hash);
    let applies = vec![cb3, a, b, c];
    q.connect_block(Height(3), &h3, &applies).unwrap();
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;
    let hash = block_hash_hex(&h3.hash);

    let (st, raw, body) = http_get_raw(addr, &format!("/block/{hash}/txs/summary")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(hash.as_str())
    );
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    let (st, ids) = http_get(addr, &format!("/block/{hash}/txids")).await;
    assert_eq!(st, 200, "{ids}");
    let ids: Vec<String> = serde_json::from_str(&ids).unwrap();
    assert_eq!(rows.len(), applies.len(), "{body}");
    for (i, (row, ta)) in rows.iter().zip(&applies).enumerate() {
        let tx = rbitcoin_query::testutil::tx_apply_to_tx(ta);
        let out_sum: u64 = tx.output.iter().map(|o| o.value.to_sat()).sum();
        let fee = if i == 0 {
            0
        } else {
            prevout_value[i - 1] - out_sum
        };
        let want = json!([ids[i], fee, tx.weight().to_wu(), out_sum]);
        assert_eq!(row, &want, "row {i}");
    }
    assert_eq!(rows[3][1], 1_0000, "{body}");

    let unknown = "ff".repeat(32);
    for (path, want) in [
        (format!("/block/{unknown}/txs/summary"), 404),
        ("/block/zz/txs/summary".to_string(), 404),
        (format!("/block/{hash}/txs/0"), 200),
    ] {
        let (st, body) = http_get(addr, &path).await;
        assert_eq!(st, want, "{path}: {body}");
    }

    let parent_fk = q.header_at_height(Height(3)).unwrap().unwrap().0;
    let (header_only, header_only_cb) = coinbase(4, parent_fk, Some(h3.hash));
    q.put_header(&header_only).unwrap();
    let header_only_hex = block_hash_hex(&header_only.hash);
    assert_block_routes_not_found(addr, &header_only_hex, "header without an archived body").await;

    q.commit_class_a_only(&header_only, &[header_only_cb])
        .unwrap();
    assert_block_routes_not_found(addr, &header_only_hex, "archived body that never connected")
        .await;

    q.disconnect_tip().unwrap();
    let (mut alt, alt_cb) = coinbase(3, prev, parent_hash);
    alt.nonce += 1;
    alt.hash = rbitcoin_store::block_header_hash(
        alt.version,
        &parent_hash.unwrap(),
        &alt.merkle_root,
        alt.timestamp,
        alt.bits,
        alt.nonce,
    );
    q.connect_block(Height(3), &alt, &[alt_cb]).unwrap();
    let (st_ids, stale_ids) = http_get(addr, &format!("/block/{hash}/txids")).await;
    let (st, body) = http_get(addr, &format!("/block/{hash}/txs/summary")).await;
    assert_eq!((st, st_ids), (200, 200), "reorged out: {body}");
    assert_eq!(serde_json::from_str::<Vec<Value>>(&body).unwrap(), rows);
    assert_eq!(
        serde_json::from_str::<Vec<String>>(&stale_ids).unwrap(),
        ids
    );
    let alt_hex = block_hash_hex(&alt.hash);
    let (st, body) = http_get(addr, &format!("/block/{alt_hex}/txs/summary")).await;
    assert_eq!(st, 200, "{body}");
    let alt_rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(alt_rows.len(), 1, "{body}");

    let first = q
        .store()
        .header_txs
        .get_range(parent_fk)
        .unwrap()
        .unwrap()
        .0;
    q.store()
        .write_txstat_row(
            first,
            &rbitcoin_store::TxStatRow {
                fee_sat: 0,
                base: 0,
                wit_extra: 0,
            },
        )
        .unwrap();
    let rebuilds_before = q.reconstruct_archived.load(Ordering::Relaxed);
    for suffix in ["", "/txs/summary"] {
        let (st, _, _) = http_get_raw(addr, &format!("/block/{hash}{suffix}")).await;
        assert_eq!(
            st, 404,
            "unstamped stale summary must not reconstruct: {suffix}"
        );
    }

    assert_eq!(
        q.reconstruct_archived.load(Ordering::Relaxed),
        rebuilds_before,
        "summary requests must not reconstruct an unstamped stale block"
    );

    handle.shutdown().await;
}

struct ScriptHold {
    gate: Arc<(Mutex<bool>, std::sync::Condvar)>,
    _serial: std::sync::MutexGuard<'static, ()>,
}

impl ScriptHold {
    fn all() -> Self {
        static SERIAL: Mutex<()> = Mutex::new(());
        let serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let n = rbitcoin_consensus::script_pool::worker_spawn_count();
        assert!(n >= 1, "script pool did not start");
        let hold = Self {
            gate: Arc::new((Mutex::new(false), std::sync::Condvar::new())),
            _serial: serial,
        };
        let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let parked = Arc::new((Mutex::new(()), std::sync::Condvar::new()));
        for _ in 0..n {
            let entered = Arc::clone(&entered);
            let gate = Arc::clone(&hold.gate);
            let parked = Arc::clone(&parked);
            rbitcoin_consensus::script_pool::spawn_detached(move || {
                {
                    let _g = parked.0.lock().unwrap_or_else(|p| p.into_inner());
                    entered.fetch_add(1, Ordering::SeqCst);
                    parked.1.notify_all();
                }
                let (lock, cv) = &*gate;
                let mut g = lock.lock().unwrap_or_else(|p| p.into_inner());
                while !*g {
                    g = cv.wait(g).unwrap_or_else(|p| p.into_inner());
                }
            });
        }
        let start = Instant::now();
        let (lock, cv) = &*parked;
        let mut g = lock.lock().unwrap_or_else(|p| p.into_inner());
        while entered.load(Ordering::SeqCst) < n {
            let left = Duration::from_secs(2).saturating_sub(start.elapsed());
            assert!(!left.is_zero(), "script workers did not park");
            let (next, _timeout) = cv.wait_timeout(g, left).unwrap_or_else(|p| p.into_inner());
            g = next;
        }
        hold
    }
}

impl Drop for ScriptHold {
    fn drop(&mut self) {
        let (lock, cv) = &*self.gate;
        *lock.lock().unwrap_or_else(|p| p.into_inner()) = true;
        cv.notify_all();
    }
}

/// A heavy JSON reply at 4 KiB does not encode until a script worker is free.
#[test]
fn heavy_json_reply_encode_waits_for_a_script_worker() {
    use std::future::Future;
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;

    let chars = rbitcoin_electrum::JSON_CPU_MIN - 2;
    let body = Value::String("a".repeat(chars));
    assert!(rbitcoin_electrum::json_is_cpu_heavy(&body));
    let hold = ScriptHold::all();
    let resp = json_reply_here(body.clone());

    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut pending = Box::pin(ensure_json(resp));
    assert!(
        matches!(pending.as_mut().poll(&mut cx), Poll::Pending),
        "a heavy reply at 4 KiB encoded while script workers were held"
    );
    drop(hold);
    let start = Instant::now();
    let ready = loop {
        match pending.as_mut().poll(&mut cx) {
            Poll::Ready(resp) => break resp,
            Poll::Pending => {
                assert!(start.elapsed() < Duration::from_secs(2));
                thread::park_timeout(Duration::from_millis(10));
            }
        }
    };
    assert_eq!(ready.status(), axum::http::StatusCode::OK);
    let mut body_fut = Box::pin(axum::body::to_bytes(ready.into_body(), usize::MAX));
    let bytes = loop {
        match body_fut.as_mut().poll(&mut cx) {
            Poll::Ready(bytes) => break bytes.expect("heavy json body"),
            Poll::Pending => {
                assert!(start.elapsed() < Duration::from_secs(2));
                thread::park_timeout(Duration::from_millis(10));
            }
        }
    };
    assert_eq!(bytes.as_ref(), serde_json::to_vec(&body).unwrap());
}

/// Poll `fut` once with a no-op waker.
fn poll_once<F: std::future::Future>(fut: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    fut.poll(&mut cx)
}

/// A `/utxo` body under 4 KiB, here the empty array, encodes on the
/// handler's thread: it is ready on the first poll without a runtime, so no
/// heavy-encode job ran, and it takes no reply-budget share.
#[test]
fn light_utxo_body_encodes_on_the_handler_thread() {
    let (_dir, q) = temp_query("esplora-utxo-light");
    let st = join_only_state(Arc::new(q), Arc::new(Mutex::new(JoinCache::default())));
    let body = rbitcoin_esplora::tx_json::utxo_list_body(&st.query, Vec::new()).expect("body");
    let bound = body.len_bound();
    let resp = json_body_reply(&st, body, bound);
    let mut pending = Box::pin(ensure_json(resp));
    let std::task::Poll::Ready(ready) = poll_once(pending.as_mut()) else {
        panic!("a light /utxo body waited for a heavy encode");
    };
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(st.reply_bytes.available(), ESPLORA_REPLY_BYTES);
    let mut bytes = Box::pin(axum::body::to_bytes(ready.into_body(), usize::MAX));
    let std::task::Poll::Ready(bytes) = poll_once(bytes.as_mut()) else {
        panic!("a light /utxo body is not in the response");
    };
    assert_eq!(bytes.expect("utxo body").as_ref(), b"[]");
}

/// A self-serializing body at 4 KiB encodes through `heavy_encode`: it
/// holds a reply-budget share until its bytes are dropped, and encodes whole.
#[test]
fn heavy_body_reply_encodes_under_a_reply_budget_share() {
    let (_dir, q) = temp_query("esplora-body-heavy");
    let st = join_only_state(Arc::new(q), Arc::new(Mutex::new(JoinCache::default())));
    let body = "a".repeat(rbitcoin_electrum::JSON_CPU_MIN - 2);
    let bound = body.len() + 2;
    let resp = json_body_reply(&st, body.clone(), bound);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let ready = rt.block_on(ensure_json(resp));
    assert_eq!(ready.status(), StatusCode::OK);
    assert!(
        st.reply_bytes.available() < ESPLORA_REPLY_BYTES,
        "a body at 4 KiB encoded without a reply-budget share"
    );
    let bytes = rt
        .block_on(axum::body::to_bytes(ready.into_body(), usize::MAX))
        .expect("heavy body");
    assert_eq!(bytes.as_ref(), serde_json::to_vec(&body).unwrap());
    drop(bytes);
    assert_eq!(st.reply_bytes.available(), ESPLORA_REPLY_BYTES);
}

fn queued_join() -> InflightJoin {
    InflightJoin {
        done: Mutex::new(None),
        cv: std::sync::Condvar::new(),
        seq: 1,
        queued: Mutex::new(false),
        queued_cv: std::sync::Condvar::new(),
    }
}

#[test]
fn a_flag_set_before_the_waiter_arms_is_still_visible() {
    let inf = queued_join();
    {
        let mut queued = inf.queued.lock().unwrap_or_else(|p| p.into_inner());
        *queued = true;
        inf.queued_cv.notify_all();
    }
    assert!(
        inf.wait_queued(Duration::from_millis(20)),
        "a notify with no waiter must still be visible on the flag"
    );
}

#[test]
fn a_waiter_that_locks_first_wakes_when_the_flag_is_stored() {
    let inf = Arc::new(queued_join());
    let waiting = Arc::clone(&inf);
    let waiter = std::thread::spawn(move || waiting.wait_queued(Duration::from_secs(2)));
    {
        let mut queued = inf.queued.lock().unwrap_or_else(|p| p.into_inner());
        *queued = true;
        inf.queued_cv.notify_all();
    }
    assert!(
        waiter.join().expect("waiter"),
        "the queued flag is under the mutex the waiter holds"
    );
}

/// `/blocks` takes the shared store budget. A held permit stalls the GET.
/// Releasing it lets the handler finish. The route uses `spawn_join`.
#[tokio::test]
async fn esplora_blocks_waits_on_the_store_budget() {
    let (_dir, q) = temp_query("esplora-budget");
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let hold = q
        .api_read_budget()
        .acquire(rbitcoin_query::ApiSurface::Rpc)
        .await;
    let addr = handle.local_addr;
    let stalled = tokio::spawn(async move { http_get(addr, "/blocks").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !stalled.is_finished(),
        "GET /blocks ran while the only store permit was held"
    );
    drop(hold);
    let (st, body) = tokio::time::timeout(Duration::from_secs(5), stalled)
        .await
        .expect("GET finishes after the permit")
        .expect("join");
    assert_eq!(st, 200, "{body}");
    handle.shutdown().await;
}

/// Esplora reads count against Esplora's ceiling of the store budget. With
/// a budget of two and the other surfaces on, Esplora may hold one permit:
/// with it held, `/blocks` waits although the budget has room, so Esplora
/// and BlindBit clients alone cannot hold every permit; it answers once the
/// permit is free.
#[tokio::test]
async fn esplora_blocks_waits_at_its_ceiling_of_the_store_budget() {
    let (_dir, q) = temp_query("esplora-share");
    q.set_api_read_budget(2);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let budget = q.api_read_budget();
    assert_eq!(
        budget.ceil(rbitcoin_query::ApiSurface::Esplora),
        1,
        "one short of a budget of two"
    );
    let hold = budget.acquire(rbitcoin_query::ApiSurface::Esplora).await;
    let addr = handle.local_addr;
    let stalled = tokio::spawn(async move { http_get(addr, "/blocks").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !stalled.is_finished(),
        "GET /blocks ran at Esplora's ceiling"
    );
    assert_eq!(budget.available(), 1, "the budget has room");
    drop(hold);
    let (st, body) = tokio::time::timeout(Duration::from_secs(5), stalled)
        .await
        .expect("GET finishes once Esplora holds a permit less")
        .expect("join");
    assert_eq!(st, 200, "{body}");
    handle.shutdown().await;
}

/// Core `getblocktemplate` reuse: on the same tip, a template at least 5 s
/// old is rebuilt for a mempool change within the 15 s TTL. The journey
/// `template_build_is_shared_and_keeps_through_pool_churn` covers the
/// younger template that survives one.
#[tokio::test]
async fn block_template_rebuilds_for_pool_churn_after_5s() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("gbt-5s").expect("dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.path().join("store")).unwrap());
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mp = rbitcoin_net::MempoolHub::open(dir.path().join("mempool"), Arc::clone(&q)).unwrap();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let st = AppState {
        query: Arc::clone(&q),
        network: Network::Regtest,
        mempool: Some(Arc::clone(&mp)),
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            calls_fn.fetch_add(1, Ordering::Relaxed);
            Ok(json!({"height": 1}))
        }))),
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    let gbt_cache = Arc::clone(&st.gbt_cache);
    let app = Router::new()
        .route("/block-template", get(handlers::block_template))
        .with_state(st);
    let (status, body) = oneshot_http(&app, get_with_client("/block-template", "c1")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    mp.note_template_update();
    gbt_cache.lock().unwrap().as_mut().expect("seeded cache").at =
        std::time::Instant::now() - Duration::from_secs(6);
    let (status, body) = oneshot_http(&app, get_with_client("/block-template", "c1")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        2,
        "a 6 s old template after a pool change"
    );
}

/// The 15s cache mutex is not held while `template_prev` waits on connect.
#[tokio::test]
async fn block_template_does_not_lock_the_cache_across_template_prev() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("gbt-cache-hold").expect("dir");
    let hub = rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let q = Arc::clone(&hub.query);
    let mp = rbitcoin_net::MempoolHub::open_with_weight(
        dir.path().join("mempool"),
        Arc::clone(&q),
        300_000_000,
    )
    .unwrap();
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let mp_hold = Arc::clone(&mp);
    let holder = std::thread::spawn(move || {
        let hold = mp_hold.template_hold();
        held_tx.send(()).unwrap();
        let _ = release_rx.recv();
        drop(hold);
    });
    held_rx.recv().unwrap();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let mp_fn = Arc::clone(&mp);
    let st = AppState {
        query: q,
        network: Network::Regtest,
        mempool: Some(mp),
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            let _ = mp_fn.template_prev();
            calls_fn.fetch_add(1, Ordering::Relaxed);
            Ok(json!({"height": 1}))
        }))),
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };
    let cache = Arc::clone(&st.gbt_cache);
    let task = tokio::spawn(async move { handlers::block_template(State(st)).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !task.is_finished(),
        "block-template returned while template_prev was held"
    );
    assert!(
        cache.try_lock().is_ok(),
        "gbt cache held across template_prev"
    );
    release_tx.send(()).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("block-template finishes after the hold")
        .expect("join");
    assert_eq!(response.status(), 200);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    holder.join().unwrap();
}

/// A heavy (`>= 4 KiB`) `/block-template` encodes on `rbtc-scripts-*` once on
/// the miss and caches the encoded bytes so subsequent cache hits do not wait
/// on script workers or re-serialize per request.
#[tokio::test]
async fn block_template_caches_encoded_bytes_without_reencoding_on_hit() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("gbt-bytes-hit").expect("dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.path().join("store")).unwrap());
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let pad = "a".repeat(rbitcoin_electrum::JSON_CPU_MIN);
    let pad_first = pad.clone();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let st = AppState {
        query: q,
        network: Network::Regtest,
        mempool: None,
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            calls_fn.fetch_add(1, Ordering::Relaxed);
            Ok(json!({"height": 1, "pad": pad_first}))
        }))),
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    };

    let hold = ScriptHold::all();
    let first = {
        let st = st.clone();
        tokio::spawn(async move { handlers::block_template(State(st)).await })
    };
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !first.is_finished(),
        "first heavy /block-template encoded while script workers were held"
    );
    drop(hold);
    let resp = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("first /block-template finishes")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(axum::http::header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let body1 = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();

    let hold_again = ScriptHold::all();
    let hit = tokio::time::timeout(
        Duration::from_millis(300),
        handlers::block_template(State(st.clone())),
    )
    .await
    .expect(
        "cached /block-template hit must serve pre-encoded bytes without waiting on script workers",
    );
    assert_eq!(hit.status(), StatusCode::OK);
    assert_eq!(
        hit.headers()
            .get(axum::http::header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let body2 = axum::body::to_bytes(hit.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body2, body1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(hold_again);

    block_template_reserves_budget_before_encoding(&st.query, &pad).await;
    block_template_timeout_shares_503_with_concurrent_waiters(&st.query, &pad).await;
    block_template_cancel_during_run_cpu_keeps_holds(&st.query, &pad).await;
    block_template_publish_unpinned_when_waiter_queued(&st.query, &pad).await;
    block_template_cache_age_starts_at_selection(&st.query, &pad).await;
}

fn gbt_test_state(
    q: &Arc<Query>,
    budget: usize,
    wait: Duration,
    f: impl Fn() -> Result<serde_json::Value, String> + Send + Sync + 'static,
) -> AppState {
    AppState {
        query: Arc::clone(q),
        network: Network::Regtest,
        mempool: None,
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: Some(BlockTemplateFn(Arc::new(f))),
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::with_wait(budget, wait),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    }
}

async fn block_template_reserves_budget_before_encoding(q: &Arc<Query>, pad: &str) {
    let val = json!({"height": 1, "pad": pad});
    let exact = serde_json::to_vec(&val).unwrap().len();
    assert_eq!(handlers::json_encoded_len_bound(&val), exact);
    let pad_owned = pad.to_string();
    let st = gbt_test_state(q, exact, Duration::from_millis(60), move || {
        Ok(json!({"height": 1, "pad": pad_owned}))
    });
    let blocker = st.reply_bytes.try_take(exact).expect("fill budget");
    let hold = ScriptHold::all();
    let resp = tokio::time::timeout(
        Duration::from_millis(500),
        handlers::block_template(State(st.clone())),
    )
    .await
    .expect("503 on exhausted budget must not wait for script workers to encode");
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), b"reply budget exceeded");
    drop(hold);
    drop(blocker);
    assert_eq!(st.reply_bytes.available(), exact);
}

async fn block_template_timeout_shares_503_with_concurrent_waiters(q: &Arc<Query>, pad: &str) {
    const WAIT: Duration = Duration::from_secs(10);
    let val = json!({"height": 1, "pad": pad});
    let exact = serde_json::to_vec(&val).unwrap().len();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let pad_owned = pad.to_string();
    tokio::time::pause();
    let _resume = ResumeTime;
    let st = gbt_test_state(q, exact, WAIT, move || {
        calls_fn.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"height": 1, "pad": pad_owned}))
    });
    let blocker = st.reply_bytes.try_take(exact).expect("fill budget");
    let started = tokio::time::Instant::now();
    let waiters: Vec<_> = (0..3)
        .map(|_| {
            let st = st.clone();
            tokio::spawn(async move { handlers::block_template(State(st)).await })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let ready = st.reply_bytes.wait_count() == 1 && st.gbt_build.followers_joined() == 2;
        #[cfg(not(debug_assertions))]
        let ready = calls.load(Ordering::SeqCst) == 1;
        if ready {
            break;
        }
        assert!(Instant::now() < deadline, "gbt waiters did not coalesce");
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
    #[cfg(not(debug_assertions))]
    {
        std::thread::sleep(Duration::from_millis(20));
        tokio::task::yield_now().await;
    }
    tokio::time::advance(WAIT + Duration::from_millis(1)).await;
    for w in waiters {
        let resp = w.await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"reply budget exceeded");
    }
    assert!(
        started.elapsed() < WAIT + Duration::from_secs(5),
        "concurrent gbt misses must share one budget timeout"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "shared refusal must not repeat template selection"
    );
    #[cfg(debug_assertions)]
    {
        assert_eq!(st.reply_bytes.wait_count(), 1);
        assert_eq!(st.gbt_build.followers_joined(), 2);
    }

    // Later callers retry with a fresh build once budget frees, and hits stay cached.
    drop(blocker);
    let ok = handlers::block_template(State(st.clone())).await;
    assert_eq!(ok.status(), StatusCode::OK);
    drop(ok);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let hit = handlers::block_template(State(st.clone())).await;
    assert_eq!(hit.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

async fn block_template_cancel_during_run_cpu_keeps_holds(q: &Arc<Query>, pad: &str) {
    let val = json!({"height": 1, "pad": pad});
    let exact = serde_json::to_vec(&val).unwrap().len();
    let budget = exact * 2;
    let pad_owned = pad.to_string();
    let st = gbt_test_state(q, budget, Duration::from_secs(5), move || {
        Ok(json!({"height": 1, "pad": pad_owned}))
    });
    let hold = ScriptHold::all();
    let task = tokio::spawn({
        let st = st.clone();
        async move { handlers::block_template(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.reply_bytes.available() == budget {
        assert!(Instant::now() < deadline, "gbt never took budget");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    task.abort();
    let _ = task.await;
    assert_eq!(
        st.reply_bytes.available(),
        budget - exact,
        "cancelling heavy /block-template mid-run_cpu must keep ReplyBytes held"
    );
    #[cfg(debug_assertions)]
    assert!(
        st.gbt_build.in_flight(),
        "cancelling heavy /block-template mid-run_cpu must keep gbt_build held"
    );
    drop(hold);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let released = st.reply_bytes.available() == budget && !st.gbt_build.in_flight();
        #[cfg(not(debug_assertions))]
        let released = st.reply_bytes.available() == budget;
        if released {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "detached /block-template encode never released holds"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn block_template_publish_unpinned_when_waiter_queued(q: &Arc<Query>, pad: &str) {
    let val = json!({"height": 1, "pad": pad});
    let exact = serde_json::to_vec(&val).unwrap().len();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let pad_owned = pad.to_string();
    let st = gbt_test_state(q, exact, Duration::from_secs(5), move || {
        calls_fn.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"height": 1, "pad": pad_owned}))
    });
    let hold = ScriptHold::all();
    let build = tokio::spawn({
        let st = st.clone();
        async move { handlers::block_template(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.reply_bytes.available() > 0 {
        assert!(Instant::now() < deadline, "gbt never took full budget");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let follower = tokio::spawn({
        let st = st.clone();
        async move { handlers::block_template(State(st)).await }
    });
    let waiter = tokio::spawn({
        let rb = st.reply_bytes.clone();
        async move { rb.body(vec![0u8; 64]).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let ready = st.reply_bytes.wait_count() == 1 && st.gbt_build.followers_joined() == 1;
        #[cfg(not(debug_assertions))]
        let ready = true;
        if ready {
            break;
        }
        assert!(Instant::now() < deadline, "waiter/follower never queued");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    #[cfg(not(debug_assertions))]
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(hold);
    let resp = tokio::time::timeout(Duration::from_secs(5), build)
        .await
        .expect("gbt finishes")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    drop(resp);
    let follower_resp = tokio::time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("joined follower receives leader's reply directly even when published unpinned")
        .unwrap();
    assert_eq!(follower_resp.status(), StatusCode::OK);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "joined follower must not rebuild an unpinned template"
    );
    drop(follower_resp);
    let body = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("queued waiter must wake once gbt responses drop")
        .unwrap();
    assert!(
        body.is_some(),
        "gbt cache published while waiter was queued must stay unpinned"
    );
}

async fn block_template_cache_age_starts_at_selection(q: &Arc<Query>, pad: &str) {
    let pad_owned = pad.to_string();
    let selected = Arc::new(AtomicU64::new(0));
    let selected_fn = Arc::clone(&selected);
    let st = gbt_test_state(q, ESPLORA_REPLY_BYTES, Duration::from_secs(5), move || {
        let v = json!({"height": 1, "pad": pad_owned});
        selected_fn.fetch_add(1, Ordering::SeqCst);
        Ok(v)
    });
    let hold = ScriptHold::all();
    let build = tokio::spawn({
        let st = st.clone();
        async move { handlers::block_template(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while selected.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "selection never ran");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let before_publish = Instant::now();
    drop(hold);
    let resp = tokio::time::timeout(Duration::from_secs(5), build)
        .await
        .expect("gbt finishes")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cached_at = st
        .gbt_cache
        .lock()
        .unwrap()
        .as_ref()
        .expect("gbt cached")
        .at;
    assert!(
        cached_at < before_publish,
        "GbtCache.at must record selection completion, not post-encode publication"
    );
}

#[test]
fn json_encoded_len_bound_never_underestimates_and_matches_templates() {
    let samples = [
        json!(null),
        json!(true),
        json!(false),
        json!(0u64),
        json!(1u64),
        json!(u64::MAX),
        json!(-1i64),
        json!(i64::MIN),
        json!(0.0f64),
        json!(-1.7976931348623157e308f64),
        json!(""),
        json!("plain ascii hex 0123456789abcdef"),
        json!("quote\"backslash\\ctrl\n\t\u{0000}\u{001f}utf8-é-🚀"),
        json!([]),
        json!([1, "two", null, true, false, -42, 3.5]),
        json!({}),
        json!({"a\"b": "\u{0001}", "nested": [1, {"k": "v"}]}),
    ];
    for v in &samples {
        let actual = serde_json::to_vec(v).unwrap().len();
        let bound = handlers::json_encoded_len_bound(v);
        assert!(bound >= actual, "bound {bound} < actual {actual} for {v:?}");
    }
    let gbt = json!({
        "version": 536870912,
        "previousblockhash": "0".repeat(64),
        "transactions": [
            {"data": "aa".repeat(120), "txid": "1".repeat(64), "hash": "2".repeat(64), "depends": [], "fee": 1200, "sigops": 4, "weight": 888}
        ],
        "coinbasevalue": 5000001200u64,
        "bits": "207fffff",
        "height": 101,
        "mintime": 1700000000u64,
        "curtime": 1700000600u64,
        "mutable": ["time", "transactions", "prevblock"]
    });
    assert_eq!(
        handlers::json_encoded_len_bound(&gbt),
        serde_json::to_vec(&gbt).unwrap().len(),
        "typical GBT JSON bound must match encoded byte length exactly"
    );
}

/// A POST keeps its upload permit until it is answered, not just while
/// its body is read, so bodies waiting for a slot stay under
/// `max_conn * max_body`. The POST takes the only slot and waits on the
/// store permit the test holds.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answered_upload_holds_its_permit_until_the_response() {
    let (_dir, q) = temp_query("upload-held");
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = 1;
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let store = q
        .api_read_budget()
        .acquire(rbitcoin_query::ApiSurface::Rpc)
        .await;
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let body = br#"{"addresses":[]}"#;
    let mut post = TcpStream::connect(handle.local_addr).await.unwrap();
    post.write_all(
        format!(
            "POST /addresses/txs HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    post.write_all(body).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = handle.admit.notified();
        if handle.admit.holding() >= 1 {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "the POST did not take the listener slot");
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("the POST did not take the listener slot");
        }
    }
    assert_eq!(
        handle.uploads.held(),
        1,
        "a read body gave its upload permit back before its answer"
    );
    drop(store);
    drop(post);
    handle.shutdown().await;
}

/// A POST whose body has not arrived holds an upload permit, not a
/// listener slot. With every slot's worth of stalled uploads open, a
/// bodiless request is still served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_request_bodies_do_not_hold_listener_slots() {
    const SLOTS: usize = 2;
    let (_dir, q) = temp_query("stalled-bodies");
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = SLOTS;
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let addr = handle.local_addr;
    let mut held = Vec::new();
    for _ in 0..SLOTS {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"POST /tx HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 64\r\n\r\n")
            .await
            .unwrap();
        held.push(stream);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut get = TcpStream::connect(addr).await.unwrap();
    get.write_all(b"GET /no-such-route HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), get.read_to_end(&mut reply))
        .await
        .expect("a bodiless request is served while uploads stall")
        .unwrap();
    assert!(
        String::from_utf8_lossy(&reply).starts_with("HTTP/1.1 404"),
        "{}",
        String::from_utf8_lossy(&reply)
    );
    assert_eq!(handle.admit.holding(), 0, "stalled uploads hold no slot");
    drop(held);
    handle.shutdown().await;
}

/// POST `head` plus `body` and read the reply, which must come within 3 s.
async fn post_raw(addr: SocketAddr, head: &str, body: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut reply))
        .await
        .unwrap_or_else(|_| panic!("no answer within 3 s to {head:?}"))
        .unwrap();
    String::from_utf8_lossy(&reply).into_owned()
}

/// The body read before admission keeps `max_request_bytes`, while every
/// listener slot is held: a declared length past it is `413` before any
/// byte is read, and so is a chunked body once it passes it. After the
/// slot frees, a body at the limit reaches the handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn body_read_before_admission_keeps_the_size_limit() {
    const MAX: usize = 64;
    let (_dir, q) = temp_query("body-limit-wire");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let store = q
        .api_read_budget()
        .acquire(rbitcoin_query::ApiSurface::Rpc)
        .await;
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_request_bytes = MAX;
    cfg.limits.max_connections = 1;
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;
    let mut held = TcpStream::connect(addr).await.unwrap();
    held.write_all(b"GET /blocks HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while handle.admit.holding() < 1 {
        assert!(Instant::now() < deadline, "the GET did not take the slot");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let declared = format!(
        "POST /tx HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        MAX + 1
    );
    // Unread request bytes at close make the kernel send RST, and the client
    // reads ECONNRESET instead of the answer. So the client sends no byte
    // the server stops before: no declared body, and a chunk that ends at
    // the byte past the limit.
    let reply = post_raw(addr, &declared, b"").await;
    assert!(reply.starts_with("HTTP/1.1 413"), "declared: {reply}");
    let chunk = format!("{:x}\r\n{}", MAX + 1, "0".repeat(MAX + 1));
    let reply = post_raw(
        addr,
        "POST /tx HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n",
        chunk.as_bytes(),
    )
    .await;
    assert!(reply.starts_with("HTTP/1.1 413"), "chunked: {reply}");
    assert_eq!(handle.admit.holding(), 1, "the GET still holds the slot");
    drop(store);
    drop(held);
    let at_limit = format!(
        "POST /tx HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: {MAX}\r\n\r\n"
    );
    let reply = post_raw(addr, &at_limit, &[b'0'; MAX]).await;
    assert!(!reply.starts_with("HTTP/1.1 413"), "at the limit: {reply}");
    handle.shutdown().await;
}

fn spend_mempool_cb(cb: bitcoin::Txid, fee: u64, tag: u8) -> bitcoin::Transaction {
    bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint { txid: cb, vout: 0 },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50_0000_0000 - fee),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01, tag]),
        }],
    }
}

fn regtest_mempool_pad(
    label: &str,
    n_cb: u32,
) -> (
    rbitcoin_query::testutil::TempDir,
    Arc<Query>,
    Arc<rbitcoin_net::MempoolHub>,
    Vec<bitcoin::Txid>,
) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
    rbitcoin_query::accept_and_connect_block(
        &q,
        &params,
        Height::GENESIS,
        &genesis,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
    let (_tip, _time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        100 + n_cb,
        n_cb,
    );
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    (dir, q, hub, cbs)
}

/// `GET /mempool/txids` returns the exact live txid array without calling
/// `list_live_meta`, updates when `mempool_sequence` advances (admit, replace,
/// block removal), and returns `[]` once the pool empties.
#[tokio::test]
async fn mempool_txids_serves_live_set_without_list_live_meta_and_tracks_sequence() {
    let (dir, q, hub, cbs) = regtest_mempool_pad("mempool-txids-seq", 3);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&hub)))
        .await
        .expect("listen");
    let addr = handle.local_addr;

    let (st, raw, body) = http_get_raw(addr, "/mempool/txids").await;
    assert_eq!(st, 200, "{body}");
    assert!(
        raw.to_ascii_lowercase()
            .contains("content-type: application/json"),
        "{raw}"
    );
    assert_eq!(body, "[]");

    let tx0 = spend_mempool_cb(cbs[0], 1_000, 1);
    let tx1 = spend_mempool_cb(cbs[1], 1_000, 2);
    let tx2 = spend_mempool_cb(cbs[2], 1_000, 3);
    hub.admit(&tx0).expect("admit tx0");
    hub.admit(&tx1).expect("admit tx1");
    let id0 = tx0.compute_txid().to_string();
    let id1 = tx1.compute_txid().to_string();
    let id2 = tx2.compute_txid().to_string();

    hub.meter_list_live_meta.store(0, Ordering::Relaxed);
    let mut tasks = Vec::new();
    for _ in 0..4 {
        tasks.push(tokio::spawn(async move {
            http_get(addr, "/mempool/txids").await
        }));
    }
    let expect_two: std::collections::HashSet<String> = [id0.clone(), id1.clone()].into();
    for t in tasks {
        let (st, body) = t.await.unwrap();
        assert_eq!(st, 200, "{body}");
        let got: Vec<String> = serde_json::from_str(&body).unwrap();
        assert_eq!(got.len(), 2, "{body}");
        let set: std::collections::HashSet<String> = got.into_iter().collect();
        assert_eq!(set, expect_two, "{body}");
    }
    assert_eq!(
        hub.meter_list_live_meta.load(Ordering::Relaxed),
        0,
        "/mempool/txids must not scan live fee/weight metadata via list_live_meta"
    );

    hub.admit(&tx2).expect("admit tx2");
    let (st, body) = http_get(addr, "/mempool/txids").await;
    assert_eq!(st, 200, "{body}");
    let got: std::collections::HashSet<String> = serde_json::from_str::<Vec<String>>(&body)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        got,
        [id0.clone(), id1.clone(), id2.clone()].into(),
        "new tx advances mempool_sequence and invalidates cached txids"
    );

    let tx0_rbf = spend_mempool_cb(cbs[0], 5_000, 4);
    hub.admit(&tx0_rbf).expect("rbf tx0");
    let id0_rbf = tx0_rbf.compute_txid().to_string();
    let (st, body) = http_get(addr, "/mempool/txids").await;
    assert_eq!(st, 200, "{body}");
    let got: std::collections::HashSet<String> = serde_json::from_str::<Vec<String>>(&body)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        got,
        [id0_rbf.clone(), id1.clone(), id2.clone()].into(),
        "RBF replacement advances mempool_sequence"
    );

    hub.remove_for_block(&[
        tx0_rbf.compute_txid(),
        tx1.compute_txid(),
        tx2.compute_txid(),
    ]);
    let (st, body) = http_get(addr, "/mempool/txids").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body, "[]", "emptying the mempool clears cached txids");

    handle.shutdown().await;

    mempool_txids_singleflight_and_budget_scenarios(&q, &hub, &cbs).await;
    mempool_txids_heavy_encode_uses_script_workers_once(&q, &hub, &cbs).await;

    let _ = std::fs::remove_dir_all(&dir);
}

fn mempool_txids_state(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    budget: usize,
    wait: Duration,
) -> AppState {
    AppState {
        query: Arc::clone(q),
        network: Network::Regtest,
        mempool: Some(Arc::clone(hub)),
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::with_wait(budget, wait),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    }
}

async fn mempool_txids_singleflight_and_budget_scenarios(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    cbs: &[bitcoin::Txid],
) {
    let tx0 = spend_mempool_cb(cbs[0], 1_000, 10);
    let tx1 = spend_mempool_cb(cbs[1], 1_000, 11);
    let tx2 = spend_mempool_cb(cbs[2], 1_000, 12);
    hub.admit(&tx0).expect("admit tx0");
    hub.admit(&tx1).expect("admit tx1");
    let two_len = handlers::encoded_txids_len(2);
    assert_eq!(two_len, 135);
    assert_eq!(handlers::encoded_txids_len(3), 202);

    mempool_txids_singleflight_coalesces(q, hub, two_len).await;
    mempool_txids_timeout_broadcasts_503(q, hub).await;
    mempool_txids_newer_seq_follower_retries_after_refusal(q, hub, &tx1).await;
    #[cfg(debug_assertions)]
    mempool_txids_follower_recovers_after_leader_abort(q, hub).await;
    mempool_txids_growth_past_permit_checks_budget_before_collect(q, hub, &tx2).await;
    reply_bytes_unpins_idle_caches_and_keeps_weak_sharing(q, hub).await;
    mempool_txids_slow_reader_caps_churn_and_shares_oversized(q, hub, &tx0, &tx1, &tx2).await;
    mempool_txids_older_sequence_preserves_newer_cache(q, hub, &tx0, &tx1).await;
}

async fn reply_bytes_unpins_idle_caches_and_keeps_weak_sharing(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
) {
    const BUDGET: usize = 200;
    let gbt_fn = BlockTemplateFn(Arc::new(|| Ok(json!({"height": 1, "pad": "x".repeat(80)}))));
    let mut st = mempool_txids_state(q, hub, BUDGET, Duration::from_secs(5));
    st.block_template = Some(gbt_fn.clone());

    // Populate /mempool/txids (135 B) and finish reading it so the cache is idle.
    let resp = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(resp.status(), StatusCode::OK);
    drop(resp);
    assert_eq!(st.reply_bytes.available(), BUDGET - 135);

    // /block-template (~102 B) needs more than the remaining 65 B; unpinning
    // the idle /mempool/txids cache frees its share immediately.
    let gbt = handlers::block_template(State(st.clone())).await;
    assert_eq!(gbt.status(), StatusCode::OK);
    drop(gbt);
    assert!(st.reply_bytes.available() < 135);

    // Next /mempool/txids unpins the idle /block-template cache and stays active.
    let active_txids = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(active_txids.status(), StatusCode::OK);
    assert_eq!(st.reply_bytes.available(), BUDGET - 135);
    #[cfg(debug_assertions)]
    let builds_before = st.mempool_txids_flight.builds();

    // /block-template unpins /mempool/txids's strong pin, then waits because
    // `active_txids` still owns the bytes.
    let gbt_wait = {
        let st = st.clone();
        tokio::spawn(async move { handlers::block_template(State(st)).await })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.reply_bytes.available() > 0 {
        assert!(Instant::now() < deadline, "gbt never waited on ReplyBytes");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // While unpinned and active, another /mempool/txids at the same sequence
    // still hits the Weak fallback without rebuilding or waiting.
    let weak_hit = tokio::time::timeout(
        Duration::from_millis(300),
        handlers::mempool_txids(State(st.clone())),
    )
    .await
    .expect("weak cache hit must not wait");
    assert_eq!(weak_hit.status(), StatusCode::OK);
    #[cfg(debug_assertions)]
    assert_eq!(st.mempool_txids_flight.builds(), builds_before);

    drop(active_txids);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !gbt_wait.is_finished(),
        "gbt woke while weak_hit still held the shared snapshot"
    );
    drop(weak_hit);
    let gbt = tokio::time::timeout(Duration::from_secs(5), gbt_wait)
        .await
        .expect("gbt wakes once last active reader drops")
        .unwrap();
    assert_eq!(gbt.status(), StatusCode::OK);
    drop(gbt);

    // /block-template answers 503 when ReplyBytes stays spent past its wait.
    let mut st_full = mempool_txids_state(q, hub, BUDGET, Duration::from_millis(60));
    st_full.block_template = Some(gbt_fn);
    let blocker = st_full.reply_bytes.try_take(150).expect("hold budget");
    let refused = handlers::block_template(State(st_full.clone())).await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(refused.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), b"reply budget exceeded");
    drop(blocker);
    assert_eq!(st_full.reply_bytes.available(), BUDGET);
}

async fn mempool_txids_singleflight_coalesces(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    two_len: usize,
) {
    const BUDGET: usize = 200;
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
    let st = mempool_txids_state(q, hub, BUDGET, Duration::from_secs(5));
    let blocker = st.reply_bytes.try_take(100).expect("hold budget");
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let st = st.clone();
            tokio::spawn(async move { handlers::mempool_txids(State(st)).await })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.reply_bytes.available() > 0 {
        assert!(Instant::now() < deadline, "leader never waited on budget");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    #[cfg(debug_assertions)]
    {
        assert_eq!(
            hub.meter_live_txids_collect.load(Ordering::Relaxed),
            0,
            "no txid collection before reply budget is granted"
        );
        assert_eq!(
            st.mempool_txids_flight.builds(),
            0,
            "no mempool scan before reply budget is granted"
        );
    }
    drop(blocker);
    let mut responses = Vec::new();
    for t in tasks {
        let resp = tokio::time::timeout(Duration::from_secs(5), t)
            .await
            .expect("coalesced response")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        responses.push(resp);
    }
    #[cfg(debug_assertions)]
    assert_eq!(
        st.mempool_txids_flight.builds(),
        1,
        "concurrent misses share one build"
    );
    assert_eq!(
        st.reply_bytes.available(),
        BUDGET - two_len,
        "four live responses plus cache charge one backing buffer"
    );
    for resp in responses {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(bytes.len(), two_len);
    }
}

struct ResumeTime;

impl Drop for ResumeTime {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}

async fn mempool_txids_timeout_broadcasts_503(q: &Arc<Query>, hub: &Arc<rbitcoin_net::MempoolHub>) {
    const BUDGET: usize = 200;
    const WAIT: Duration = Duration::from_secs(10);
    tokio::time::pause();
    let _resume = ResumeTime;
    let st_timeout = mempool_txids_state(q, hub, BUDGET, WAIT);
    let blocker = st_timeout.reply_bytes.try_take(100).expect("hold budget");
    let started = tokio::time::Instant::now();
    let waiters: Vec<_> = (0..3)
        .map(|_| {
            let st = st_timeout.clone();
            tokio::spawn(async move { handlers::mempool_txids(State(st)).await })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let ready = st_timeout.reply_bytes.wait_count() == 1
            && st_timeout.mempool_txids_flight.followers_joined() == 2;
        #[cfg(not(debug_assertions))]
        let ready = st_timeout.reply_bytes.available() == 0;
        if ready {
            break;
        }
        assert!(Instant::now() < deadline, "waiters did not coalesce");
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
    #[cfg(not(debug_assertions))]
    {
        std::thread::sleep(Duration::from_millis(20));
        tokio::task::yield_now().await;
    }
    tokio::time::advance(WAIT + Duration::from_millis(1)).await;
    for w in waiters {
        let resp = w.await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"reply budget exceeded");
    }
    assert!(
        started.elapsed() < WAIT + Duration::from_secs(5),
        "waiters must share one budget timeout instead of timing out serially"
    );
    #[cfg(debug_assertions)]
    {
        assert_eq!(st_timeout.reply_bytes.wait_count(), 1);
        assert_eq!(st_timeout.mempool_txids_flight.followers_joined(), 2);
        assert_eq!(st_timeout.mempool_txids_flight.builds(), 0);
    }
    drop(blocker);
    assert_eq!(st_timeout.reply_bytes.available(), BUDGET);
}

async fn mempool_txids_newer_seq_follower_retries_after_refusal(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    tx1: &bitcoin::Transaction,
) {
    const BUDGET: usize = 200;
    const WAIT: Duration = Duration::from_secs(10);
    tokio::time::pause();
    let _resume = ResumeTime;
    let st = mempool_txids_state(q, hub, BUDGET, WAIT);
    let blocker = st.reply_bytes.try_take(100).expect("hold 100");
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let queued = st.reply_bytes.wait_count() == 1;
        #[cfg(not(debug_assertions))]
        let queued = st.reply_bytes.available() == 0;
        if queued {
            break;
        }
        assert!(Instant::now() < deadline, "leader never queued for 135 B");
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
    // Pool shrinks from 2 txs (135 B) to 1 tx (68 B <= 100 B free).
    hub.remove_for_block(&[tx1.compute_txid()]);
    let follower = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let joined = st.mempool_txids_flight.followers_joined() == 1;
        #[cfg(not(debug_assertions))]
        let joined = true;
        if joined {
            break;
        }
        assert!(Instant::now() < deadline, "follower never joined flight");
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
    #[cfg(not(debug_assertions))]
    {
        std::thread::sleep(Duration::from_millis(20));
        tokio::task::yield_now().await;
    }
    tokio::time::advance(WAIT + Duration::from_millis(1)).await;
    let leader_resp = leader.await.unwrap();
    assert_eq!(leader_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let follower_resp = follower.await.unwrap();
    assert_eq!(
        follower_resp.status(),
        StatusCode::OK,
        "follower with newer sequence whose smaller reply fits must retry after refusal"
    );
    let body = axum::body::to_bytes(follower_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.len(), handlers::encoded_txids_len(1));
    drop(body);
    drop(blocker);
    hub.admit(tx1).expect("restore tx1");
}

#[cfg(debug_assertions)]
async fn mempool_txids_follower_recovers_after_leader_abort(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
) {
    const BUDGET: usize = 200;
    let st_cancel = mempool_txids_state(q, hub, BUDGET, Duration::from_secs(5));
    let blocker = st_cancel.reply_bytes.try_take(100).expect("hold budget");
    let leader = {
        let st = st_cancel.clone();
        tokio::spawn(async move { handlers::mempool_txids(State(st)).await })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while st_cancel.reply_bytes.available() > 0 {
        assert!(Instant::now() < deadline, "leader never queued");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let follower = {
        let st = st_cancel.clone();
        tokio::spawn(async move { handlers::mempool_txids(State(st)).await })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while st_cancel.mempool_txids_flight.followers_joined() < 1 {
        assert!(Instant::now() < deadline, "follower never joined flight");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    leader.abort();
    let _ = leader.await;
    drop(blocker);
    let resp = tokio::time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("follower recovers after leader abort")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    drop(resp);
}

async fn mempool_txids_growth_refusal_waits_for_second_acquisition(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    tx2: &bitcoin::Transaction,
) {
    // Pool has 2 txs (135 B). Leader queues for 135 B, pool grows to 3 txs (202 B)
    // before the 135 B permit is granted, then try_live_txids_and_sequence rejects
    // and adjust queues a second wait (for 200 B) that times out with 503 and
    // zero txid collections.
    const TIGHT: usize = 200;
    const WAIT: Duration = Duration::from_secs(10);
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
    tokio::time::pause();
    let _resume = ResumeTime;
    let st = mempool_txids_state(q, hub, TIGHT, WAIT);
    let blocker_keep = st.reply_bytes.try_take(65).expect("hold 65");
    let blocker_drop = st.reply_bytes.try_take(35).expect("hold 35");
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let first_wait = st.reply_bytes.wait_count() == 1;
        #[cfg(not(debug_assertions))]
        let first_wait = st.reply_bytes.available() == 0;
        if first_wait {
            break;
        }
        assert!(Instant::now() < deadline, "leader never waited for 135 B");
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
    // Consume half the single budget deadline during wait 1, then admit tx2 and
    // release blocker_drop; adjust enters wait 2 and must time out after only
    // the remaining half of that same deadline.
    tokio::time::advance(WAIT / 2).await;
    hub.admit(tx2).expect("admit tx2 during budget wait");
    drop(blocker_drop);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let second_wait = st.reply_bytes.wait_count() == 2;
        #[cfg(not(debug_assertions))]
        let second_wait = st.reply_bytes.available() == 0;
        if second_wait {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "adjust never entered second budget wait after pool growth"
        );
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
    #[cfg(not(debug_assertions))]
    {
        std::thread::sleep(Duration::from_millis(20));
        tokio::task::yield_now().await;
    }
    tokio::time::advance(WAIT / 2 + Duration::from_millis(1)).await;
    let resp = leader.await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    #[cfg(debug_assertions)]
    {
        assert_eq!(st.reply_bytes.wait_count(), 2);
        assert_eq!(
            hub.meter_live_txids_collect.load(Ordering::Relaxed),
            0,
            "growth refusal must not collect txid vector before budget adjustment"
        );
        assert_eq!(st.mempool_txids_flight.builds(), 0);
    }
    drop(blocker_keep);
    assert_eq!(st.reply_bytes.available(), TIGHT);
}

async fn mempool_txids_growth_past_permit_checks_budget_before_collect(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    tx2: &bitcoin::Transaction,
) {
    mempool_txids_growth_refusal_waits_for_second_acquisition(q, hub, tx2).await;

    // When room exists, growing the permit after try_live_txids_and_sequence
    // rejects retries the scan and serves the grown 3-tx snapshot.
    hub.remove_for_block(&[tx2.compute_txid()]);
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
    const ROOMY: usize = 300;
    let st_grow = mempool_txids_state(q, hub, ROOMY, Duration::from_secs(5));
    let blocker = st_grow.reply_bytes.try_take(200).expect("hold 200");
    let leader = tokio::spawn({
        let st = st_grow.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while st_grow.reply_bytes.available() > 0 {
        assert!(Instant::now() < deadline, "leader never waited for 135 B");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    hub.admit(tx2).expect("admit tx2 before permit release");
    drop(blocker);
    let resp = tokio::time::timeout(Duration::from_secs(5), leader)
        .await
        .expect("grown response")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    #[cfg(debug_assertions)]
    assert_eq!(
        hub.meter_live_txids_collect.load(Ordering::Relaxed),
        1,
        "successful growth retry must collect txid vector exactly once"
    );
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.len(), handlers::encoded_txids_len(3));
    drop(body);
    hub.remove_for_block(&[tx2.compute_txid()]);
}

async fn mempool_txids_slow_reader_caps_churn_and_shares_oversized(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    tx0: &bitcoin::Transaction,
    tx1: &bitcoin::Transaction,
    tx2: &bitcoin::Transaction,
) {
    const BUDGET: usize = 200;
    let two_len = handlers::encoded_txids_len(2);
    let st_slow = mempool_txids_state(q, hub, BUDGET, Duration::from_millis(120));
    let app = Router::new()
        .route("/mempool/txids", get(handlers::mempool_txids))
        .with_state(st_slow.clone());
    let (server_io, mut slow_client) = tokio::io::duplex(64);
    let slow_task = tokio::spawn(serve_http_connection(
        server_io,
        app.clone(),
        Duration::from_secs(30),
        Duration::from_secs(30),
        16 * 1024,
    ));
    slow_client
        .write_all(b"GET /mempool/txids HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while st_slow.reply_bytes.available() != BUDGET - two_len {
        assert!(
            Instant::now() < deadline,
            "slow reader never took snapshot share (avail={})",
            st_slow.reply_bytes.available()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (status, same_seq_body) = oneshot_http(
        &app,
        axum::http::Request::get("/mempool/txids")
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, 200, "same-seq hit shares slow reader's snapshot");
    assert_eq!(same_seq_body.len(), two_len);
    #[cfg(debug_assertions)]
    assert_eq!(st_slow.mempool_txids_flight.builds(), 1);

    // Advance mempool_sequence while the slow reader still holds the old snapshot.
    hub.admit(tx2).expect("admit tx2 for churn");
    #[cfg(debug_assertions)]
    let collects_before = hub.meter_live_txids_collect.load(Ordering::Relaxed);
    let (status, churn_body) = oneshot_http(
        &app,
        axum::http::Request::get("/mempool/txids")
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        status, 503,
        "churn must not stack a second snapshot past ReplyBytes: {churn_body}"
    );
    #[cfg(debug_assertions)]
    {
        assert_eq!(
            hub.meter_live_txids_collect.load(Ordering::Relaxed),
            collects_before,
            "refused churn request must not collect txid vector"
        );
        assert_eq!(
            st_slow.mempool_txids_flight.builds(),
            1,
            "refused churn request must not scan or allocate"
        );
    }

    // Closing the stalled reader returns its snapshot's share to ReplyBytes.
    drop(slow_client);
    tokio::time::timeout(Duration::from_secs(5), slow_task)
        .await
        .expect("slow reader task exits")
        .unwrap();
    assert_eq!(st_slow.reply_bytes.available(), BUDGET);

    mempool_txids_oversized_and_empty_cache_release(&st_slow, hub, tx0, tx1, tx2, BUDGET).await;
}

async fn mempool_txids_oversized_and_empty_cache_release(
    st: &AppState,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    tx0: &bitcoin::Transaction,
    tx1: &bitcoin::Transaction,
    tx2: &bitcoin::Transaction,
    budget: usize,
) {
    let three_len = handlers::encoded_txids_len(3);
    // The 3-tx snapshot (202 B > 200 B budget) takes the whole budget and still
    // serves 200 OK; a concurrent same-seq hit also succeeds while held.
    let held_oversized = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(held_oversized.status(), StatusCode::OK);
    assert_eq!(st.reply_bytes.available(), 0);
    let concurrent_oversized = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(
        concurrent_oversized.status(),
        StatusCode::OK,
        "same-seq hit on oversized snapshot shares backing buffer at 0 extra cost"
    );
    let bytes = axum::body::to_bytes(concurrent_oversized.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(bytes.len(), three_len);
    drop(bytes);
    drop(held_oversized);

    // Emptying the mempool clears the stale cached snapshot and returns all bytes.
    hub.remove_for_block(&[tx0.compute_txid(), tx1.compute_txid(), tx2.compute_txid()]);
    let empty = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(empty.status(), StatusCode::OK);
    let body = axum::body::to_bytes(empty.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), b"[]");
    assert_eq!(
        st.reply_bytes.available(),
        budget,
        "empty mempool drops stale cached snapshot and returns its budget"
    );
}

async fn mempool_txids_older_sequence_preserves_newer_cache(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    tx0: &bitcoin::Transaction,
    tx1: &bitcoin::Transaction,
) {
    hub.admit(tx0).expect("admit tx0");
    hub.admit(tx1).expect("admit tx1");
    let st = mempool_txids_state(q, hub, 4096, Duration::from_secs(5));
    let first = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(first.status(), StatusCode::OK);
    drop(first);
    let newer_seq = {
        let mut g = st.mempool_txids_cache.lock().unwrap();
        let entry = g.as_mut().expect("cache populated");
        entry.seq += 10;
        entry.seq
    };

    // An older empty-pool sequence must not evict the newer cache entry.
    hub.remove_for_block(&[tx0.compute_txid(), tx1.compute_txid()]);
    let empty = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(empty.status(), StatusCode::OK);
    assert_eq!(
        st.mempool_txids_cache
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.seq),
        Some(newer_seq),
        "older empty-pool sample must not evict a newer cached sequence"
    );

    // An older non-empty build must not overwrite the newer cache entry.
    hub.admit(tx0).expect("re-admit tx0");
    let rebuilt = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(rebuilt.status(), StatusCode::OK);
    drop(rebuilt);
    assert_eq!(
        st.mempool_txids_cache
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.seq),
        Some(newer_seq),
        "older build must not overwrite a newer cached sequence"
    );
    hub.remove_for_block(&[tx0.compute_txid()]);
}

async fn mempool_txids_heavy_encode_uses_script_workers_once(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    cbs: &[bitcoin::Txid],
) {
    use bitcoin::hashes::Hash;
    const N: usize = 64;
    let fan = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: (0..N)
            .map(|_| bitcoin::TxOut {
                value: bitcoin::Amount::from_sat(100_000),
                script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            })
            .collect(),
    };
    let fan_txid = fan.compute_txid();
    let params = rbitcoin_consensus::ChainParams::regtest();
    let tip_h = q.tip_height().unwrap().0;
    let rec = q.get_header(q.tip_header_fk().unwrap().unwrap()).unwrap();
    let time = rec.timestamp + 600;
    let h = tip_h + 1;
    let bits = rbitcoin_query::expected_next_bits(q, &params, Height(h), time).unwrap();
    let blk = rbitcoin_consensus::mine_regtest_paying_bits(
        bitcoin::BlockHash::from_byte_array(rec.hash),
        time,
        h,
        bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        vec![fan],
        bits,
    );
    rbitcoin_query::accept_and_connect_block(
        q,
        &params,
        Height(h),
        &blk,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
    let mut ids = Vec::with_capacity(N);
    for vout in 0..N as u32 {
        let tx = bitcoin::Transaction {
            version: bitcoin::transaction::Version::TWO,
            lock_time: bitcoin::absolute::LockTime::ZERO,
            input: vec![bitcoin::TxIn {
                previous_output: bitcoin::OutPoint {
                    txid: fan_txid,
                    vout,
                },
                script_sig: bitcoin::ScriptBuf::new(),
                sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
                witness: bitcoin::Witness::new(),
            }],
            output: vec![bitcoin::TxOut {
                value: bitcoin::Amount::from_sat(99_000),
                script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            }],
        };
        ids.push(tx.compute_txid());
        hub.admit(&tx).expect("admit fan spend");
    }
    assert!(
        handlers::encoded_txids_len(N) >= rbitcoin_electrum::JSON_CPU_MIN,
        "fixture must exceed JSON_CPU_MIN"
    );

    let st = mempool_txids_state(q, hub, ESPLORA_REPLY_BYTES, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let build = {
        let st = st.clone();
        tokio::spawn(async move { handlers::mempool_txids(State(st)).await })
    };
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !build.is_finished(),
        "heavy /mempool/txids encoded while script workers were held"
    );
    drop(hold);
    let resp = tokio::time::timeout(Duration::from_secs(5), build)
        .await
        .expect("heavy /mempool/txids finishes after workers free")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.len(), handlers::encoded_txids_len(N));

    let hold_again = ScriptHold::all();
    let hit = tokio::time::timeout(
        Duration::from_millis(500),
        handlers::mempool_txids(State(st.clone())),
    )
    .await
    .expect("cached /mempool/txids hit must not wait for script workers");
    assert_eq!(hit.status(), StatusCode::OK);
    let hit_body = axum::body::to_bytes(hit.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(hit_body, body);
    drop(hold_again);
    #[cfg(debug_assertions)]
    assert_eq!(st.mempool_txids_flight.builds(), 1);

    let heavy_len = handlers::encoded_txids_len(N);
    #[cfg(debug_assertions)]
    mempool_txids_cancel_during_run_cpu_keeps_holds(q, hub, heavy_len).await;
    mempool_txids_publish_unpinned_when_waiter_queued(q, hub, heavy_len).await;
    mempool_txids_follower_rejects_stale_leader_sequence(q, hub, heavy_len, ids[0]).await;
    mempool_txids_empty_pool_blocks_stale_leader_repin(q, hub, &ids[1..]).await;
}

async fn mempool_txids_empty_pool_blocks_stale_leader_repin(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    remaining: &[bitcoin::Txid],
) {
    let budget = handlers::encoded_txids_len(remaining.len()) * 2;
    let st = mempool_txids_state(q, hub, budget, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let scanned = st.mempool_txids_flight.builds() == 1;
        #[cfg(not(debug_assertions))]
        let scanned = st.reply_bytes.available() < budget;
        if scanned {
            break;
        }
        assert!(Instant::now() < deadline, "leader never reached run_cpu");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Pool empties while the leader is parked in run_cpu; a newer empty-pool
    // response records S+1 so the leader must not repin its stale S snapshot.
    hub.remove_for_block(remaining);
    let empty = handlers::mempool_txids(State(st.clone())).await;
    assert_eq!(empty.status(), StatusCode::OK);
    let empty_body = axum::body::to_bytes(empty.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(empty_body.as_ref(), b"[]");
    drop(hold);
    let resp = tokio::time::timeout(Duration::from_secs(5), leader)
        .await
        .expect("leader finishes its own response")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    drop(resp);
    assert_eq!(
        st.reply_bytes.available(),
        budget,
        "stale leader must not repin snapshot after a newer empty-pool response"
    );
    assert!(
        st.mempool_txids_cache
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|c| c.body.is_none()),
        "cache high-water mark must stay empty after stale leader completes"
    );
}

#[cfg(debug_assertions)]
async fn mempool_txids_cancel_during_run_cpu_keeps_holds(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    heavy_len: usize,
) {
    let budget = heavy_len * 2;
    let st = mempool_txids_state(q, hub, budget, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.mempool_txids_flight.builds() < 1 {
        assert!(Instant::now() < deadline, "leader never reached run_cpu");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    leader.abort();
    let _ = leader.await;
    assert_eq!(
        st.reply_bytes.available(),
        budget - heavy_len,
        "cancelling leader mid-run_cpu must keep ReplyBytes held until worker exits"
    );
    assert!(
        st.mempool_txids_flight.in_flight(),
        "cancelling leader mid-run_cpu must keep singleflight slot held until worker exits"
    );
    drop(hold);
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.reply_bytes.available() != budget || st.mempool_txids_flight.in_flight() {
        assert!(Instant::now() < deadline, "detached job never freed holds");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn mempool_txids_publish_unpinned_when_waiter_queued(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    heavy_len: usize,
) {
    let st = mempool_txids_state(q, hub, heavy_len, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let build = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.reply_bytes.available() > 0 {
        assert!(Instant::now() < deadline, "builder never took full budget");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let waiter = tokio::spawn({
        let rb = st.reply_bytes.clone();
        async move { rb.body(vec![0u8; 64]).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let queued = st.reply_bytes.wait_count() == 1;
        #[cfg(not(debug_assertions))]
        let queued = true;
        if queued {
            break;
        }
        assert!(Instant::now() < deadline, "waiter never queued");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    #[cfg(not(debug_assertions))]
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(hold);
    let resp = tokio::time::timeout(Duration::from_secs(5), build)
        .await
        .expect("builder finishes")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    drop(resp);
    let body = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("queued waiter must wake once builder's response drops")
        .unwrap();
    assert!(
        body.is_some(),
        "cache published while waiter was queued must stay unpinned"
    );
}

async fn mempool_txids_follower_rejects_stale_leader_sequence(
    q: &Arc<Query>,
    hub: &Arc<rbitcoin_net::MempoolHub>,
    heavy_len: usize,
    drop_txid: bitcoin::Txid,
) {
    let budget = heavy_len * 4;
    let st = mempool_txids_state(q, hub, budget, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let scanning_done = st.mempool_txids_flight.builds() == 1;
        #[cfg(not(debug_assertions))]
        let scanning_done = st.reply_bytes.available() == budget - heavy_len;
        if scanning_done {
            break;
        }
        assert!(Instant::now() < deadline, "leader never reached run_cpu");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    #[cfg(not(debug_assertions))]
    tokio::time::sleep(Duration::from_millis(30)).await;
    hub.remove_for_block(&[drop_txid]);
    let follower = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let joined = st.mempool_txids_flight.followers_joined() == 1;
        #[cfg(not(debug_assertions))]
        let joined = true;
        if joined {
            break;
        }
        assert!(Instant::now() < deadline, "follower never joined flight");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    #[cfg(not(debug_assertions))]
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(hold);
    let leader_resp = tokio::time::timeout(Duration::from_secs(5), leader)
        .await
        .expect("leader finishes")
        .unwrap();
    let follower_resp = tokio::time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("follower retries for newer seq")
        .unwrap();
    assert_eq!(leader_resp.status(), StatusCode::OK);
    assert_eq!(follower_resp.status(), StatusCode::OK);
    let leader_bytes = axum::body::to_bytes(leader_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let follower_bytes = axum::body::to_bytes(follower_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(leader_bytes.len(), heavy_len);
    assert_eq!(follower_bytes.len(), handlers::encoded_txids_len(63));
}

/// Hyper drops the body once it has queued the last slice, while that slice can
/// still sit in its write queue on a slow connection. The budget covers the
/// reply's memory, so it comes back only when the body and every slice drop.
#[tokio::test]
async fn esplora_multi_slice_reply_keeps_its_bytes_while_any_slice_lives() {
    use hyper::body::Body as _;
    let len = 2 * ESPLORA_REPLY_CHUNK + 137;
    let budget = ReplyBytes::new(4 * ESPLORA_REPLY_CHUNK);
    let total = budget.available();
    let reply: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let mut body = budget.body(reply.clone()).await.expect("budget free");
    assert_eq!(total - budget.available(), len);
    assert_eq!(body.size_hint().exact(), Some(len as u64));
    let mut slices = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
    {
        let chunk = frame.expect("infallible").into_data().expect("data frame");
        assert!(chunk.len() <= ESPLORA_REPLY_CHUNK);
        slices.push(chunk);
    }
    assert!(slices.len() >= 3);
    assert!(body.is_end_stream());
    drop(body);
    assert_eq!(
        total - budget.available(),
        len,
        "dropping the body returned bytes while slices still live"
    );
    let last = slices.pop().expect("last slice");
    let mut assembled = Vec::with_capacity(len);
    for slice in slices {
        assembled.extend_from_slice(&slice);
    }
    assert_eq!(
        total - budget.available(),
        len,
        "dropping earlier slices returned bytes while the last slice still lives"
    );
    assembled.extend_from_slice(&last);
    assert_eq!(assembled, reply);
    drop(last);
    assert_eq!(budget.available(), total);
}

/// A reply whose share stays held past the wait is dropped and returns any
/// partial permits it had reserved.
#[tokio::test(start_paused = true)]
async fn esplora_reply_bytes_timeout_and_adjust_neighborhood() {
    let budget = ReplyBytes::with_wait(16, Duration::from_secs(30));
    let held = budget.body(vec![0; 4]).await.expect("budget free");
    assert!(budget.body(vec![0; 32]).await.is_none(), "waited forever");
    assert_eq!(budget.available(), 12);
    drop(held);
    assert_eq!(budget.available(), 16);

    // Equal, shrink, immediate grow, and drop-before-wait grow.
    let p = budget.try_take(8).expect("8");
    let p = budget.adjust(p, 8, || {}).await.expect("equal");
    assert_eq!(budget.available(), 8);
    let p = budget.adjust(p, 5, || {}).await.expect("shrink");
    assert_eq!(budget.available(), 11);
    let p = budget.adjust(p, 10, || {}).await.expect("grow immediate");
    assert_eq!(budget.available(), 6);
    // Drop-before-wait: hold 10 of 16, another waiter holds 6 -> wanting 14
    // must drop the 10 before waiting so it does not hold-and-wait deadlock.
    let other = budget.try_take(6).expect("6");
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let budget_c = budget.clone();
    let grow = tokio::spawn(async move {
        let rb = budget_c.clone();
        budget_c
            .adjust(p, 14, move || {
                let _ = seen_tx.send(rb.available());
            })
            .await
    });
    let seen_free = seen_rx.await.expect("on_pressure ran");
    assert!(
        !grow.is_finished(),
        "grow must stay pending while other holds 6 permits"
    );
    assert_eq!(
        seen_free, 10,
        "adjust must drop its original 10 permits before calling on_pressure and waiting"
    );
    drop(other);
    let p = grow.await.unwrap().expect("grow after other drops");
    assert_eq!(budget.available(), 2);
    drop(p);
    assert_eq!(budget.available(), 16);
}

include!("esplora_sh_journey.rs");
include!("esplora_http_journey.rs");
include!("blindbit_journey.rs");

/// `POST /txs/package` reads `maxfeerate` as bitcoind `submitpackage` does,
/// at sat/kvB precision: 0.000015 BTC/kvB is 1500 sat/kvB, not 2000.
#[test]
fn package_maxfeerate_keeps_sat_per_kvb_precision() {
    let ok = |s: Option<&str>| handlers::parse_package_maxfeerate(s.map(str::to_string)).ok();
    let status = |s: &str| {
        handlers::parse_package_maxfeerate(Some(s.to_string()))
            .err()
            .map(|r| r.status())
    };
    assert_eq!(ok(Some("0.000015")), Some(1500));
    assert_eq!(ok(Some("0.00001501")), Some(1501));
    assert_eq!(ok(Some("0.1")), Some(10_000_000));
    assert_eq!(ok(None), Some(10_000_000));
    assert_eq!(ok(Some("")), Some(10_000_000));
    assert_eq!(ok(Some("0")), Some(0));
    assert_eq!(status("1"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("0.000000015"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("-1"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("x"), Some(StatusCode::BAD_REQUEST));
}

/// `POST /txs/test` reads `maxfeerate` as bitcoind `testmempoolaccept` does,
/// at sat/kvB precision: 0.000015 BTC/kvB is 1500 sat/kvB, not 2000. A value
/// bitcoind refuses (more than 8 decimals, 1 BTC/kvB or more) is 400.
#[test]
fn txs_test_maxfeerate_keeps_sat_per_kvb_precision() {
    let parse = |s: Option<&str>| {
        handlers::parse_maxfeerate_btc_kvb(handlers::MaxFeeQuery {
            maxfeerate: s.map(str::to_string),
        })
    };
    let ok = |s: Option<&str>| parse(s).ok();
    let status = |s: &str| parse(Some(s)).err().map(|r| r.status());
    assert_eq!(ok(Some("0.000015")), Some(1500));
    assert_eq!(ok(Some("0.00001501")), Some(1501));
    assert_eq!(ok(Some("0.00000001")), Some(1));
    assert_eq!(ok(Some("0.99999999")), Some(99_999_999));
    assert_eq!(ok(Some("0.1")), Some(10_000_000));
    assert_eq!(ok(None), Some(10_000_000));
    assert_eq!(ok(Some("")), Some(10_000_000));
    assert_eq!(ok(Some("0")), Some(0));
    assert_eq!(status("1"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("0.000000015"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("-1"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("x"), Some(StatusCode::BAD_REQUEST));
}

/// `POST /txs/package` reads `maxburnamount` as bitcoind `submitpackage` does,
/// at satoshi precision: a fraction of a satoshi is refused, not rounded.
#[test]
fn package_maxburnamount_keeps_satoshi_precision() {
    let ok = |s: Option<&str>| handlers::parse_maxburnamount_btc(s.map(str::to_string)).ok();
    let status = |s: &str| {
        handlers::parse_maxburnamount_btc(Some(s.to_string()))
            .err()
            .map(|r| r.status())
    };
    assert_eq!(ok(None), Some(0));
    assert_eq!(ok(Some("")), Some(0));
    assert_eq!(ok(Some("0")), Some(0));
    assert_eq!(ok(Some("0.00000001")), Some(1));
    assert_eq!(ok(Some("0.5")), Some(50_000_000));
    assert_eq!(status("0.000000006"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("-1"), Some(StatusCode::BAD_REQUEST));
    assert_eq!(status("x"), Some(StatusCode::BAD_REQUEST));
}
