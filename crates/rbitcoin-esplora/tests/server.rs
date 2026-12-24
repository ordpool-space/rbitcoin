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
use rbitcoin_consensus::testutil::{regtest_genesis, tx_in_rbf, tx_out, tx_v2};
use rbitcoin_electrum::ServeLimits;
use rbitcoin_esplora::blindbit::{blindbit_permit_mw, blindbit_routes, BlindbitLimit};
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
use tokio::net::TcpStream;

use rbitcoin_query::testutil::FixtureChain;

fn connect_genesis(q: &Query) {
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
}

async fn wait_until(msg: &str, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pred() {
        assert!(Instant::now() < deadline, "{msg}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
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

async fn open_capped_idle_tcp(
    label: &str,
    max_connections: usize,
    idle_timeout: Duration,
) -> (rbitcoin_query::testutil::TempDir, EsploraHandle, TcpStream) {
    let (dir, q) = temp_query(label);
    connect_genesis(&q);
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = max_connections;
    cfg.limits.idle_timeout = idle_timeout;
    let cap = rbitcoin_esplora::server::esplora_accept_cap(max_connections);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let mut opened = Vec::new();
    for _ in 0..(cap + 16) {
        opened.push(
            TcpStream::connect(handle.local_addr)
                .await
                .expect("connect"),
        );
    }
    let mut still = accepted_within(opened, cap).await;
    assert!(
        !still.is_empty() && still.len() <= cap,
        "{label}: esplora held {} idle TCP connections; cap is {cap}",
        still.len()
    );
    let idle = still.pop().expect("accepted idle client");
    drop(still);
    (dir, handle, idle)
}

async fn assert_tcp_closes(mut stream: TcpStream, wait: Duration, msg: &str) {
    let closed = tokio::time::timeout(wait, async {
        let mut buf = [0u8; 8];
        while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
    })
    .await;
    assert!(closed.is_ok(), "{msg}");
}

/// Esplora caps accepted TCP sockets and closes an accepted idle socket both on
/// header idle timeout and on explicit shutdown (even with a 30 s idle window).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listener_cap_esplora_idle_and_shutdown_close_tcp() {
    let (_dir1, handle1, idle1) =
        open_capped_idle_tcp("esplora-idle-tcp", 4, Duration::from_millis(300)).await;
    assert_tcp_closes(
        idle1,
        Duration::from_secs(2),
        "an esplora connection that sent no headers was still open after 2s",
    )
    .await;
    handle1.shutdown().await;

    let (_dir2, handle2, idle2) =
        open_capped_idle_tcp("esplora-shutdown-idle", 1, Duration::from_secs(30)).await;
    handle2.shutdown().await;
    assert_tcp_closes(
        idle2,
        Duration::from_secs(1),
        "shutdown left an idle esplora socket open",
    )
    .await;
}

/// `store(true)` ends the serve task without waiting out the shutdown poll.
#[tokio::test]
async fn esplora_shutdown_wakes_without_the_fifty_ms_poll() {
    tokio::time::pause();
    let (_dir, q) = temp_query("esplora-stop-wake");
    connect_genesis(&q);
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
    let q = Arc::new(q);
    let start = || {
        let cfg = EsploraConfig::with_listen(EsploraListen::Unix(sock.clone()), Network::Regtest);
        run_esplora(cfg, Arc::clone(&q), None)
    };
    let mut handle = start().await.expect("nested socket parent is created");
    assert!(sock.exists(), "bind did not create {}", sock.display());
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777,
            0o660
        );
    }
    handle.shutdown.store(true);
    tokio::time::timeout(Duration::from_secs(2), &mut handle.task)
        .await
        .expect("esplora shutdown")
        .expect("serve task");

    // The next start replaces the socket file this one left, and no other file.
    drop(start().await.expect("a stale socket is replaced"));
    std::fs::remove_file(&sock).unwrap();
    std::fs::write(&sock, b"notes").unwrap();
    let err = start().await.err().expect("an ordinary file is in the way");
    assert!(err.to_string().contains(sock.to_str().unwrap()), "{err}");
    assert_eq!(std::fs::read(&sock).unwrap(), b"notes");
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
fn esplora_config_listen_stop_and_perf_helpers() {
    let max = tokio::sync::Semaphore::MAX_PERMITS;
    assert_eq!(esplora_accept_cap(4), 32);
    assert!(esplora_accept_cap(max) <= max);

    let cfg = EsploraConfig::new("0.0.0.0:3000".parse().unwrap());
    assert_eq!(cfg.limits, ServeLimits::for_public_proxy());

    assert!(matches!(
        EsploraListen::parse("127.0.0.1:3000", 3000).unwrap(),
        EsploraListen::Tcp(_)
    ));
    assert!(matches!(
        EsploraListen::parse("", 3000).unwrap(),
        EsploraListen::Tcp(a) if a.port() == 3000
    ));
    #[cfg(unix)]
    for path in [
        "/run/rbitcoin/esplora.sock",
        "./esplora.sock",
        ".hidden",
        "foo/bar",
        "esplora.sock",
    ] {
        assert!(
            matches!(
                EsploraListen::parse(path, 3000).unwrap(),
                EsploraListen::Unix(_)
            ),
            "{path}"
        );
    }
    assert!(EsploraListen::parse("not-an-addr", 3000).is_err());

    assert_eq!(named_join_client(None), None);
    assert_eq!(named_join_client(Some("")), None);
    assert_eq!(named_join_client(Some("c1")), Some("c1"));

    let stop = EsploraStop::new(false);
    assert!(!stop.load());
    stop.store(true);
    assert!(stop.load());

    let pool = std::thread::available_parallelism()
        .map(|p| p.get())
        .unwrap_or(4)
        .max(4);
    assert_eq!(rbitcoin_esplora::blindbit::default_max_inflight(), pool / 2);
    assert!(rbitcoin_esplora::blindbit::default_max_inflight() >= 2);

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

#[test]
fn join_cache_idle_eviction_and_bulk_caps() {
    let now = Instant::now();
    let entry = |age: Duration| ClientJoins {
        last_req: now.checked_sub(age).unwrap(),
        ..ClientJoins::default()
    };
    let mut map = HashMap::from([
        ("stale".into(), entry(JOIN_IDLE + Duration::from_secs(1))),
        ("edge".into(), entry(JOIN_IDLE)),
        ("inside".into(), entry(JOIN_IDLE - Duration::from_nanos(1))),
        ("fresh".into(), entry(Duration::ZERO)),
    ]);
    sweep_clients(&mut map, now);
    assert!(!map.contains_key("stale"));
    assert!(!map.contains_key("edge"));
    assert!(map.contains_key("inside"));
    assert!(map.contains_key("fresh"));

    let mut full: HashMap<String, ClientJoins> = (0..JOIN_MAX_CLIENTS)
        .map(|i| (format!("c{i}"), entry(Duration::ZERO)))
        .collect();
    sweep_clients(&mut full, now);
    assert_eq!(full.len(), JOIN_MAX_CLIENTS);
    full.insert("oldest".into(), entry(Duration::from_secs(1)));
    sweep_clients(&mut full, now);
    assert_eq!(full.len(), JOIN_MAX_CLIENTS);
    assert!(!full.contains_key("oldest"));

    assert_eq!(JOIN_BULK_CAP, 16_777_216);
    let two_mib = rbitcoin_query::ShJoinSlot::with_spender_fk_count((2 * 1024 * 1024 - 144) / 8);
    assert!(two_mib.packed_bytes() > 1_048_576 && two_mib.packed_bytes() < JOIN_BULK_CAP);
    let exact = rbitcoin_query::ShJoinSlot::with_spender_fk_count((JOIN_BULK_CAP - 144) / 8);
    assert_eq!(exact.packed_bytes(), JOIN_BULK_CAP);
    let over = rbitcoin_query::testutil::sh_join_slot_over_16mib();
    for (key, slot, want_len) in [
        ([1u8; 32], two_mib, 1),
        ([2u8; 32], Arc::clone(&exact), 1),
        ([3u8; 32], over, 0),
    ] {
        let mut c = ClientJoins {
            last_bulk: HashMap::from([(key, slot)]),
            ..ClientJoins::default()
        };
        cap_bulk(&mut c);
        assert_eq!(c.last_bulk.len(), want_len);
    }

    let mut at_sh_cap = ClientJoins {
        last_sh: Some(([4u8; 32], exact, 1)),
        ..ClientJoins::default()
    };
    retain_join_budget(&mut at_sh_cap);
    assert!(at_sh_cap.last_sh.is_some());
}

fn test_app_state(q: Arc<Query>) -> AppState {
    AppState {
        query: q,
        network: Network::Regtest,
        mempool: None,
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        outspends_reply_bytes: ReplyBytes::new(ESPLORA_OUTSPENDS_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    }
}

fn join_only_state(q: Arc<Query>, cache: Arc<Mutex<JoinCache>>) -> AppState {
    AppState {
        sh_join: cache,
        join_header_trusted: true,
        ..test_app_state(q)
    }
}

#[test]
fn with_sh_join_empty_panic_and_oversize_last_sh() {
    fn wait_after_leader(label: &str, sh: [u8; 32], panic_leader: bool) -> bool {
        let (_dir, q) = temp_query(label);
        let st = Arc::new(join_only_state(
            Arc::new(q),
            Arc::new(Mutex::new(JoinCache::default())),
        ));
        let (leader_in, leader_in_rx) = std::sync::mpsc::channel::<()>();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let st_l = Arc::clone(&st);
        let leader = std::thread::spawn(move || {
            st_l.with_sh_join(Some("c1"), &sh, |slot| {
                if !panic_leader {
                    *slot = None;
                }
                let _ = leader_in.send(());
                let _ = release_rx.recv();
                if panic_leader {
                    panic!("join leader unwind");
                }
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
            "{label}: waiter did not queue"
        );
        let _ = release.send(());
        if panic_leader {
            let _ = leader.join();
        } else {
            leader.join().expect("leader");
        }
        let empty = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("waiter unblocked");
        waiter.join().expect("waiter");
        empty
    }

    assert!(
        wait_after_leader("join-empty-waiter", [0x11u8; 32], false),
        "finished empty slot"
    );
    let _ = wait_after_leader("join-panic-waiter", [0x22u8; 32], true);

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
        sh_join: cache,
        join_header_trusted: trusted,
        ..test_app_state(q)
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

/// History walk body gating under paused timers: a reader that stalls past
/// the limit ends the walk with an incomplete body, an unpolled body ends the
/// walk with no rows, and a polled body returns all five rows.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn history_walk_poll_gate_and_stall_cutoff() {
    use rbitcoin_esplora::internal::{write_history, ChunkBody};

    let (_dir, q, walk) = five_block_history("esplora-history-stall");
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let (start, started) = tokio::sync::oneshot::channel();
    start.send(()).unwrap();
    write_history(q, walk, tx, Duration::from_secs(120), started).await;
    let body = axum::body::Body::new(ChunkBody::new(rx, tokio::sync::oneshot::channel().0));
    assert!(axum::body::to_bytes(body, 1 << 20).await.is_err());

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

    // An unlink batch is rewriting keys while the walk reads them.
    let (_dir, q, walk) = five_block_history("esplora-history-frozen");
    let freeze = q.freeze_sh_readers();
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let (start, started) = tokio::sync::oneshot::channel();
    start.send(()).unwrap();
    write_history(Arc::clone(&q), walk, tx, Duration::from_secs(120), started).await;
    drop(freeze);
    let body = axum::body::Body::new(ChunkBody::new(rx, tokio::sync::oneshot::channel().0));
    assert!(axum::body::to_bytes(body, 1 << 20).await.is_err());
}

/// A block connects after the middleware pinned the tip and before the
/// handler reads. The body and the tip headers name the same chain.
#[tokio::test]
async fn a_block_connected_before_the_handler_reads_is_in_the_tip_headers() {
    let (_dir, q) = temp_query("esplora-tip-headers");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    connect_genesis(&q);
    q.put_sp_tweaks_block(
        Height(0),
        q.pin_chain_view().unwrap().unwrap().header_fk,
        &[None],
    )
    .unwrap();
    let q = Arc::new(q);
    type Next = Arc<Mutex<Option<(HeaderRecord, TxApply)>>>;
    let next: Next = Next::default();
    // The block one `/block-template` build connects before it reads the tip.
    let in_build: Next = Next::default();
    let connect_from = |slot: &Next| {
        let (q, slot) = (Arc::clone(&q), Arc::clone(slot));
        move || {
            if let Some((header, cb)) = slot.lock().unwrap().take() {
                let at = Height(q.tip_height().unwrap().0 + 1);
                let fk = q.connect_block(at, &header, &[cb]).unwrap();
                q.put_sp_tweaks_block(at, fk, &[None]).unwrap();
            }
        }
    };
    let connect_next = connect_from(&next);
    let connect = middleware::from_fn(
        move |req: axum::extract::Request, run: axum::middleware::Next| {
            connect_next();
            run.run(req)
        },
    );
    let q_gbt = Arc::clone(&q);
    let connect_in_build = connect_from(&in_build);
    let state = AppState {
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            connect_in_build();
            let tip = q_gbt.pin_chain_view().unwrap().unwrap();
            Ok(json!({"previousblockhash": block_hash_hex(&tip.hash)}))
        }))),
        ..test_app_state(Arc::clone(&q))
    };
    let app = Router::new()
        .route("/blocks/tip/height", get(tip_height))
        .route("/blocks/tip/hash", get(tip_hash))
        .route("/block-height/{height}", get(block_height))
        .route("/blocks", get(handlers::blocks_tip))
        .route("/block-template", get(handlers::block_template))
        .route("/block/{hash}/txs", get(handlers::block_txs_0))
        .route("/tx/{txid}", get(tx_full))
        .route("/tx/{txid}/hex", get(tx_hex))
        .route("/tx/{txid}/raw", get(handlers::tx_raw))
        .route("/tx/{txid}/merkle-proof", get(handlers::tx_merkle_proof))
        .route(
            "/tx/{txid}/merkleblock-proof",
            get(handlers::tx_merkleblock_proof),
        )
        .route("/block/{hash}/status", get(handlers::block_status));
    #[cfg(unix)]
    let app = app
        .route(
            "/internal-txs/{txid}",
            get(|st: State<AppState>, id: axum::extract::Path<String>| {
                let ids = serde_json::to_vec(&json!([id.0])).unwrap();
                rbitcoin_esplora::internal::post_internal_txs(st, Bytes::from(ids))
            }),
        )
        .route(
            "/internal-block/{hash}/txs",
            get(rbitcoin_esplora::internal::get_internal_block_txs),
        );
    let blindbit = blindbit_routes().layer(middleware::from_fn_with_state(
        BlindbitLimit::new(1),
        blindbit_permit_mw,
    ));
    let app = app
        .merge(blindbit)
        .route_layer(connect)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            stamp_chain_view_mw,
        ))
        .with_state(state);
    let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    for route in [
        "/blocks/tip/height",
        "/blocks/tip/hash",
        "/block-height/H",
        "/blocks",
        "/block-template",
        "/block/B/txs",
        "/tx/T",
        "/tx/T/merkle-proof",
        "/tx/T/merkleblock-proof",
        "/tx/T/hex",
        "/tx/T/raw",
        "/block/B/status",
        #[cfg(unix)]
        "/internal-txs/T",
        #[cfg(unix)]
        "/internal-block/B/txs",
        "/blindbit/v1/info",
        "/blindbit/v1/block-height",
        "/blindbit/v1/block-hash/H",
        "/blindbit/v1/utxos/H",
    ] {
        let tip = q.pin_chain_view().unwrap().unwrap();
        let (header, cb) = coinbase(tip.height.0 + 1, tip.header_fk, Some(tip.hash));
        let path = route
            .replace('H', &(tip.height.0 + 1).to_string())
            .replace('B', &block_hash_hex(&header.hash))
            .replace('T', &block_hash_hex(&cb.tx.txid));
        *next.lock().unwrap() = Some((header, cb));
        let (st, raw, body) = http_get_raw(addr, &path).await;
        assert!(
            next.lock().unwrap().is_none(),
            "{path}: the block connected"
        );
        let stamp = header_value(&raw, HDR_CHAIN_TIP).expect("tip hash header");
        let (_, at) = q
            .get_header_by_hash(&parse_hash32(&stamp).unwrap())
            .unwrap()
            .expect("stamped block");
        let at = q.height_of_hash(&at.hash).unwrap().unwrap().0;
        let json = |ptr: &str| {
            let v: Value = serde_json::from_str(&body).unwrap_or_else(|e| panic!("{e}: {body}"));
            v.pointer(ptr).cloned().unwrap_or_default()
        };
        match route {
            "/blocks/tip/height" => assert_eq!(body, at.to_string(), "{path}"),
            "/blocks/tip/hash" => assert_eq!(body, stamp, "{path}"),
            "/block-height/H" => assert_eq!(st == 200, at > tip.height.0, "{path}: {body}"),
            "/blocks" => assert_eq!(json("/0/id"), stamp, "{path}"),
            "/block-template" => assert_eq!(json("/previousblockhash"), stamp, "{path}"),
            "/block/B/txs" | "/internal-txs/T" | "/internal-block/B/txs" => {
                assert_eq!(json("/0/status/block_height"), at, "{path}");
            }
            // The body is the block's or the transaction's: no height in it.
            "/tx/T/merkleblock-proof" | "/tx/T/hex" | "/tx/T/raw" => {
                assert_eq!((st, at), (200, tip.height.0 + 1), "{path}");
            }
            "/block/B/status" => {
                assert_eq!(json("/in_best_chain"), true, "{path}");
                assert_eq!(json("/height"), at, "{path}");
            }
            "/tx/T" => assert_eq!(json("/status/block_height"), at, "{path}"),
            "/blindbit/v1/info" => assert_eq!(json("/height"), at, "{path}"),
            "/blindbit/v1/block-hash/H" => assert_eq!(json("/block_hash"), stamp, "{path}"),
            "/blindbit/v1/utxos/H" => {
                assert_eq!((st, at), (200, tip.height.0 + 1), "{path}: {body}");
            }
            _ => assert_eq!(json("/block_height"), at, "{path}"),
        }
    }

    // The template was built on a block that connected during the build.
    let tip = q.pin_chain_view().unwrap().unwrap();
    *in_build.lock().unwrap() = Some(coinbase(tip.height.0 + 1, tip.header_fk, Some(tip.hash)));
    let (_, raw, body) = http_get_raw(addr, "/block-template").await;
    let built: Value = serde_json::from_str(&body).unwrap();
    let on = q.pin_chain_view().unwrap().unwrap().hash;
    assert_ne!(on, tip.hash);
    assert_eq!(built["previousblockhash"], block_hash_hex(&on));
    let stamp = header_value(&raw, HDR_CHAIN_TIP);
    assert_eq!(stamp, Some(block_hash_hex(&on)));
}

/// With the SH index off, TCP leaves `/internal` unmounted (404), public
/// address/scripthash routes answer 503 disabled, and tip serves 200; plus
/// chain-view middleware empty pin, mid-handler tip disconnect (503 without
/// `HDR_CHAIN_TIP`), moved `?asof=` (404), and bulk outspends view attachment.
#[tokio::test]
async fn sh_off_and_chain_view_middleware() {
    let (_dir, q) = temp_query("esplora-sh-off");
    q.set_sh_index_enabled(false);
    connect_genesis(&q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let addr = handle.local_addr;
    let zeros = "00".repeat(32);
    let dummy = "bcrt1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqz8z5y2";

    for path in [
        format!("/scripthash/{zeros}"),
        format!("/address/{dummy}/utxo"),
    ] {
        let (st, body) = http_get(addr, &path).await;
        assert_eq!(st, 503, "{path}: {body}");
        assert_eq!(body, rbitcoin_query::SCRIPTHASH_INDEX_DISABLED, "{path}");
    }
    for path in ["/addresses/txs", "/scripthashes/txs"] {
        let (st, body) = http_post(addr, path, b"[]").await;
        assert_eq!(st, 503, "{path}: {body}");
        assert_eq!(body, rbitcoin_query::SCRIPTHASH_INDEX_DISABLED, "{path}");
    }
    let (st, body) = http_get(addr, "/blocks/tip/height").await;
    assert_eq!(st, 200, "tip must work without SH: {body}");
    for p in [
        format!("/internal/scripthash/{zeros}"),
        format!("/internal/address/bcrt1q?asof={zeros}"),
    ] {
        let (st, body) = http_get(addr, &p).await;
        assert_eq!((st, body.as_str()), (404, "Not Found"), "{p}");
    }
    handle.shutdown().await;

    let (_empty_dir, empty_q) = temp_query("pin-empty");
    assert!(
        pin_or_reject(&empty_q, rbitcoin_query::ChainViewKind::Tip, None)
            .expect("empty chain pin")
            .is_none(),
        "empty chain pinned a view"
    );

    let (_dir, q) = temp_query("chain-view-mw");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    let hash = h0.hash;
    q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let q = Arc::new(q);

    let join_st = join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())));
    let resp =
        rbitcoin_esplora::internal::outspends_for_txid_opts(&join_st, vec![Some([0xab; 32])]).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let tip = q.pin_chain_view().unwrap().expect("tip view");
    assert_eq!(
        resp.extensions().get::<rbitcoin_query::ChainView>(),
        Some(&tip)
    );

    #[cfg(unix)]
    {
        let resp = rbitcoin_esplora::internal::post_outspends_by_outpoint(
            State(join_st.clone()),
            Bytes::from_static(b"[]"),
        )
        .await;
        assert_eq!(
            resp.extensions().get::<rbitcoin_query::ChainView>(),
            Some(&tip)
        );
    }

    async fn die_tip(State(st): State<AppState>) -> &'static str {
        st.query.disconnect_tip().unwrap();
        "ok"
    }
    async fn pin_then_move(State(st): State<AppState>, AsOf(asof): AsOf) -> Response {
        let view = match pin_or_reject(&st.query, rbitcoin_query::ChainViewKind::Tip, asof) {
            Ok(v) => v,
            Err(r) => return r,
        };
        st.query.disconnect_tip().unwrap();
        maybe_attach_view("ok".into_response(), view)
    }
    let state = AppState {
        max_body: 1024,
        ..test_app_state(Arc::clone(&q))
    };
    let app = Router::new()
        .route("/blocks/tip/hash", get(die_tip))
        .route("/tx/{txid}/status", get(pin_then_move))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            stamp_chain_view_mw,
        ))
        .with_state(state);
    let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let (st, raw, body) = http_get_raw(addr, "/blocks/tip/hash").await;
    assert_eq!(st, 503, "body={body}");
    assert!(
        body.contains("chain view moved"),
        "503 body must name the move: {body}"
    );
    assert_eq!(
        header_value(&raw, "retry-after").as_deref(),
        Some("1"),
        "a moved view found after the handler says when to retry"
    );
    assert!(
        header_value(&raw, HDR_CHAIN_TIP).is_none(),
        "503 must not stamp a fork tip"
    );

    let (h0_again, t0_again) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0_again, &[t0_again]).unwrap();
    let (st, body) = http_get(
        addr,
        &format!("/tx/ab/status?asof={}", block_hash_hex(&hash)),
    )
    .await;
    assert_eq!(st, 404, "{body}");
    assert!(!body.contains("chain view moved"), "{body}");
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
        mempool: mempool.then(|| Arc::clone(&hub)),
        max_body,
        ..test_app_state(Arc::clone(&q))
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

fn assert_route_asof_and_chain_view_gates() {
    for path in [
        "/block-height/1/tx/0",
        "/block-height/1/tx/0/out/0",
        "/tx/ab/out/0",
        "/block-heights/txs/outs",
        "/tx/ab/status",
        "/tx/ab/outspends",
        "/tx/ab/outspend/0",
        "/scripthash/ab/utxo",
        "/address/bcrt1q/txs/chain/cd",
        "/address/bcrt1q/txs/summary",
        "/scripthash/ab/txs/summary/cd",
    ] {
        assert!(path_accepts_asof(path), "expected asof: {path}");
    }
    for path in [
        "/block-height/1",
        "/tx/ab",
        "/block/ab/tx/0",
        "/address/bcrt1q/txs/mempool",
        "/mempool",
        "/scripthash/ab/txs/mempool",
        "/internal/block/ab/txs",
    ] {
        assert!(!path_accepts_asof(path), "unexpected asof: {path}");
    }
    for internal in ["/internal/address/bcrt1q", "/internal/scripthash/ab"] {
        assert!(path_accepts_asof(internal), "{internal}");
        assert!(path_uses_sh_view(internal), "{internal}");
    }
    assert!(!path_uses_sh_view("/internal/block/ab/txs"));
    for path in [
        "/mempool",
        "/mempool/txids",
        "/mempool/removed",
        "/fee-estimates",
        "/tx",
        "/blindbit/v1/forward-tx",
    ] {
        assert!(path_never_pins(path), "expected never-pin: {path}");
    }
    assert!(!path_never_pins("/tx/ab"));

    assert!(parse_asof_param(&AsOfQuery { asof: None })
        .unwrap()
        .is_none());
    for bad in ["", "zz"] {
        assert!(parse_asof_param(&AsOfQuery {
            asof: Some(bad.into())
        })
        .is_err());
    }
    assert!(parse_hash32("aa").is_err());
    assert!(parse_hash32("zz".repeat(32).as_str()).is_err());
}

async fn assert_no_hub_mempool_and_fees(addr: std::net::SocketAddr, q: Arc<Query>) {
    let (st, body) = http_get(addr, "/mempool").await;
    assert_eq!(st, 200, "{body}");
    let mem: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(mem["count"], 0);

    let (st, raw, body) = http_get_raw(addr, "/fee-estimates").await;
    assert_eq!(st, 200, "{body}");
    let estimates: Value = serde_json::from_str(&body).expect("fee-estimates json");
    assert_eq!(
        estimates,
        json!({}),
        "an empty estimator must not invent a target: {body}"
    );
    assert_eq!(
        header_value(&raw, "cache-control").as_deref(),
        Some("public, max-age=10"),
        "{raw}"
    );

    let main_cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Bitcoin);
    let main_handle = run_esplora(main_cfg, q, None)
        .await
        .expect("mainnet listen");
    let (st, raw, body) = http_get_raw(main_handle.local_addr, "/fee-estimates").await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains("fee estimates unavailable"), "{body}");
    assert_eq!(header_value(&raw, "cache-control"), None, "{raw}");
    main_handle.shutdown().await;

    for path in ["/fees/recommended", "/v1/fees/recommended", "/ws", "/v1/ws"] {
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

    let sh_hex = hex_encode(rbitcoin_store::script_hash(&[0x51]));
    for (path, want) in [
        ("/mempool/txids", "[]"),
        ("/mempool/recent", "[]"),
        ("/mempool/removed", r#"{"oldest":1,"removed":[]}"#),
        (&format!("/scripthash/{sh_hex}/txs/mempool"), "[]"),
    ] {
        let (st, body) = http_get(addr, path).await;
        assert_eq!(st, 200, "{path}: {body}");
        assert_eq!(body, want, "{path}");
    }
}

async fn assert_merkleblock_and_headers(
    addr: std::net::SocketAddr,
    q: &Query,
    h1: &str,
    coinbase_txid0: &[u8; 32],
) {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::hashes::Hash;
    use bitcoin::MerkleBlock;

    let txid0 = block_hash_hex(coinbase_txid0);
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
    assert_eq!(matches[0], bitcoin::Txid::from_byte_array(*coinbase_txid0));
    assert_eq!(
        mb.header,
        q.wire_header_at_height(Height(0)).unwrap(),
        "merkleblock proof header is the stored block"
    );

    let (st, body) = http_get(addr, "/block-height/1").await;
    assert_eq!(st, 200, "block-height body={body}");
    assert_eq!(body, h1);
    assert_eq!(http_get(addr, "/block-height/99").await.0, 404);

    let (st, body) = http_get(addr, &format!("/block/{h1}/header")).await;
    assert_eq!(st, 200, "header body len={}", body.len());
    assert_eq!(body.len(), 160);
    assert_eq!(
        body,
        encode_header_hex(&q.wire_header_at_height(Height(1)).unwrap()).unwrap()
    );
    assert_eq!(
        http_get(addr, &format!("/block/{}/header", "ff".repeat(32)))
            .await
            .0,
        404
    );

    let (fk, _) = q.get_tx_by_txid(coinbase_txid0).unwrap().unwrap();
    let st_json = tx_status_json(q, fk).unwrap();
    assert_eq!(st_json["confirmed"], true);
    assert_eq!(st_json["block_height"], 0);
}

async fn assert_block_meters_and_proofs(
    addr: std::net::SocketAddr,
    q: &Query,
    hashes: &[[u8; 32]],
    coinbase_txids: &[[u8; 32]],
) {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::Block;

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

    assert_merkleblock_and_headers(addr, q, &h1, &coinbase_txids[0]).await;
}

/// `/block-height/:h` and `/block/:hash/header` read the store off the async
/// worker, through `spawn_join`: with the one Esplora store permit held, each
/// waits for it, and answers once it is free.
#[cfg(debug_assertions)]
async fn header_reads_wait_for_the_store_budget(q: Arc<Query>, h1: &[u8; 32]) {
    use axum::extract::{Extension, Path};
    use rbitcoin_query::{ApiReadBudget, ApiSurface};
    use std::sync::atomic::AtomicUsize;

    let view = q.pin_chain_view().unwrap().expect("a tip");
    let st = test_app_state(Arc::clone(&q));
    let budget = ApiReadBudget::new(1, &[ApiSurface::Esplora]);
    let hex = block_hash_hex(h1);
    let want_header = encode_header_hex(&q.wire_header_at_height(Height(1)).unwrap()).unwrap();
    for route in ["block-height", "header"] {
        let held = budget
            .try_acquire(ApiSurface::Esplora)
            .expect("the one permit");
        let waiters = Arc::new(AtomicUsize::new(0));
        let reply: std::pin::Pin<Box<dyn std::future::Future<Output = Response> + Send>> =
            match route {
                "block-height" => Box::pin(block_height(
                    State(st.clone()),
                    Some(Extension(view)),
                    Path(1),
                )),
                _ => Box::pin(block_header(State(st.clone()), Path(hex.clone()))),
            };
        let task = tokio::spawn(rbitcoin_net::with_store_budget_waiters(
            Arc::clone(&waiters),
            rbitcoin_net::with_store_budget(Arc::clone(&budget), ApiSurface::Esplora, reply),
        ));
        let deadline = Instant::now() + Duration::from_secs(5);
        while waiters.load(Ordering::SeqCst) == 0 {
            assert!(
                !task.is_finished(),
                "{route} answered with the store permit held"
            );
            assert!(
                Instant::now() < deadline,
                "{route} did not wait for the store permit"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(held);
        let resp = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("answers once the permit is free")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{route}");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let want = if route == "header" {
            &want_header
        } else {
            &hex
        };
        assert_eq!(std::str::from_utf8(&body).unwrap(), want, "{route}");
    }
}

/// No-hub Esplora routes: empty mempool/fee-estimates (regtest 200 + TTL,
/// mainnet 503 without Cache-Control), 404 mempool.space paths, POST /tx 503,
/// reconstruct meters, merkleblock proof, headers, status, and `/txs/{start}` bounds.
#[tokio::test]
async fn no_hub_block_and_mempool_routes() {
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

    assert_no_hub_mempool_and_fees(addr, Arc::clone(&q)).await;
    assert_block_meters_and_proofs(addr, &q, &hashes, &coinbase_txids).await;
    #[cfg(debug_assertions)]
    header_reads_wait_for_the_store_budget(Arc::clone(&q), &hashes[1]).await;

    let h0 = block_hash_hex(&hashes[0]);
    let (st, body) = http_get(addr, &format!("/block/{h0}/txs/0")).await;
    assert_eq!(st, 200, "{body}");
    let rows: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rows.as_array().map(|a| a.len()), Some(1), "{body}");
    let (st, body) = http_get(addr, &format!("/block/{h0}/txs/25")).await;
    assert_eq!(st, 404, "{body}");
    assert!(body.contains("start index out of range"), "{body}");
    let (st, body) = http_get(addr, &format!("/block/{h0}/txs/1")).await;
    assert_eq!(st, 400, "{body}");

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

    // A header beside the chain is off it, wherever this node learned that.
    let (fork_fk, fork) = q.header_at_height(Height(1)).unwrap().unwrap();
    let mut beside = coinbase(2, fork_fk, Some(fork.hash)).0;
    beside.nonce += 1;
    beside.hash = rbitcoin_store::block_header_hash(
        beside.version,
        &fork.hash,
        &beside.merkle_root,
        beside.timestamp,
        beside.bits,
        beside.nonce,
    );
    q.put_header(&beside).unwrap();
    let beside_hex = block_hash_hex(&beside.hash);
    let (st, body) = http_get(addr, &format!("/block/{beside_hex}/status")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({"in_best_chain": false, "height": 2, "next_best": null})
    );
    let (st, _) = http_get(addr, &format!("/block/{beside_hex}")).await;
    assert_eq!(st, 404, "no body, no summary");

    // The next blocks of this chain are not off it: a client told so would
    // take their transactions for reorged out.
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
            let left = Duration::from_secs(30).saturating_sub(start.elapsed());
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

/// Poll `fut` once with a no-op waker.
fn poll_once<F: std::future::Future>(fut: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    fut.poll(&mut cx)
}

fn assert_json_reply_encode_script_worker_gating() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");

    // Light `/utxo` body (< 4 KiB) finishes immediately with all workers held.
    let (_dir, q) = temp_query("esplora-utxo-light");
    let utxo = rbitcoin_esplora::tx_json::utxo_list_body(&q, Vec::new()).expect("body");
    {
        let _hold = ScriptHold::all();
        let mut pending = Box::pin(ensure_json(json_body_reply(utxo)));
        let std::task::Poll::Ready(ready) = poll_once(pending.as_mut()) else {
            panic!("a light /utxo body waited for a script worker");
        };
        assert_eq!(ready.status(), StatusCode::OK);
        let mut bytes = Box::pin(axum::body::to_bytes(ready.into_body(), usize::MAX));
        let std::task::Poll::Ready(bytes) = poll_once(bytes.as_mut()) else {
            panic!("a light /utxo body is not in the response");
        };
        assert_eq!(bytes.expect("utxo body").as_ref(), b"[]");
    }

    // Heavy `Value` (`json_reply_here`) and heavy body (`json_body_reply`) wait for a worker.
    let heavy_str = "a".repeat(rbitcoin_electrum::JSON_CPU_MIN - 2);
    let heavy_val = Value::String(heavy_str.clone());
    assert!(rbitcoin_electrum::json_is_cpu_heavy(&heavy_val));
    let expected = serde_json::to_vec(&heavy_val).unwrap();
    for (label, resp) in [
        ("json_reply_here", json_reply_here(heavy_val)),
        ("json_body_reply", json_body_reply(heavy_str)),
    ] {
        let hold = ScriptHold::all();
        let mut pending = Box::pin(ensure_json(resp));
        assert!(
            poll_once(pending.as_mut()).is_pending(),
            "{label} encoded while script workers were held"
        );
        drop(hold);
        let ready = rt
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), pending).await })
            .expect(label);
        assert_eq!(ready.status(), StatusCode::OK, "{label}");
        let bytes = rt
            .block_on(axum::body::to_bytes(ready.into_body(), usize::MAX))
            .expect(label);
        assert_eq!(bytes.as_ref(), expected.as_slice(), "{label}");
    }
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

fn assert_inflight_join_wait_queued_before_and_after_lock() {
    let set_queued = |inf: &InflightJoin| {
        let mut queued = inf.queued.lock().unwrap_or_else(|p| p.into_inner());
        *queued = true;
        inf.queued_cv.notify_all();
    };

    let pre = queued_join();
    set_queued(&pre);
    assert!(
        pre.wait_queued(Duration::from_millis(20)),
        "a notify with no waiter must still be visible on the flag"
    );

    let post = Arc::new(queued_join());
    let waiting = Arc::clone(&post);
    let waiter = std::thread::spawn(move || waiting.wait_queued(Duration::from_secs(2)));
    set_queued(&post);
    assert!(
        waiter.join().expect("waiter"),
        "the queued flag is under the mutex the waiter holds"
    );
}

/// `/blocks` takes the shared store budget (stalling when the only permit is
/// held by RPC) and respects Esplora's per-surface ceiling (stalling at 1 of 2
/// permits even while one permit remains for other surfaces).
#[tokio::test]
async fn esplora_blocks_waits_on_store_budget_and_surface_ceiling() {
    use rbitcoin_query::ApiSurface::{Esplora, Rpc};

    let (_dir, q) = temp_query("esplora-budget");
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    for (budget_cap, holder_surface, want_avail) in [(1, Rpc, 0), (2, Esplora, 1)] {
        q.set_api_read_budget(budget_cap);
        let budget = q.api_read_budget();
        if budget_cap == 2 {
            assert_eq!(budget.ceil(Esplora), 1, "one short of a budget of two");
        }
        let hold = budget.acquire(holder_surface).await;
        let stalled = tokio::spawn(async move { http_get(addr, "/blocks").await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !stalled.is_finished(),
            "GET /blocks ran under cap={budget_cap} holder={holder_surface:?}"
        );
        assert_eq!(budget.available(), want_avail);
        drop(hold);
        let (st, body) = tokio::time::timeout(Duration::from_secs(5), stalled)
            .await
            .expect("GET finishes after release")
            .expect("join");
        assert_eq!(st, 200, "{body}");
    }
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
    connect_genesis(&q);
    let mp = rbitcoin_net::MempoolHub::open(dir.path().join("mempool"), Arc::clone(&q)).unwrap();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let st = AppState {
        mempool: Some(Arc::clone(&mp)),
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            calls_fn.fetch_add(1, Ordering::Relaxed);
            Ok(json!({"height": 1}))
        }))),
        ..test_app_state(Arc::clone(&q))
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
    let hub = rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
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
        mempool: Some(mp),
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            let _ = mp_fn.template_prev();
            calls_fn.fetch_add(1, Ordering::Relaxed);
            Ok(json!({"height": 1}))
        }))),
        ..test_app_state(q)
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
    connect_genesis(&q);
    let pad = "a".repeat(rbitcoin_electrum::JSON_CPU_MIN);
    let pad_first = pad.clone();
    let calls = Arc::new(AtomicU64::new(0));
    let calls_fn = Arc::clone(&calls);
    let st = AppState {
        block_template: Some(BlockTemplateFn(Arc::new(move || {
            calls_fn.fetch_add(1, Ordering::Relaxed);
            Ok(json!({"height": 1, "pad": pad_first}))
        }))),
        ..test_app_state(q)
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
        block_template: Some(BlockTemplateFn(Arc::new(f))),
        reply_bytes: ReplyBytes::with_wait(budget, wait),
        ..test_app_state(Arc::clone(q))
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

/// A build for the old tip still waits for reply budget when a block
/// connects. A request that arrives after the block is not answered with it,
/// with or without a pool that keeps a template tip.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_template_waiter_gets_the_tip_it_asked_on() {
    template_waiter_gets_the_tip_it_asked_on(true).await;
    template_waiter_gets_the_tip_it_asked_on(false).await;
}

#[cfg(debug_assertions)]
async fn template_waiter_gets_the_tip_it_asked_on(pool: bool) {
    let dir = rbitcoin_store::testutil::TempDir::labeled("gbt-old-tip").expect("dir");
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
    ));
    hub.ensure_genesis().unwrap();
    let hub_fn = Arc::clone(&hub);
    let budget = 4096;
    let mut st = gbt_test_state(&hub.query, budget, Duration::from_secs(20), move || {
        let prev = hub_fn.tip_hash().unwrap().to_string();
        Ok(json!({"height": 1, "previousblockhash": prev}))
    });
    if pool {
        let mp = rbitcoin_net::MempoolHub::open(dir.path().join("mempool"), Arc::clone(&hub.query))
            .unwrap();
        hub.attach_mempool(Arc::clone(&mp)).ok().unwrap();
        assert!(mp.begin_pool_maintenance());
        st.mempool = Some(mp);
    }
    let ask = |st: &AppState| {
        let st = st.clone();
        tokio::spawn(async move {
            let resp = handlers::block_template(State(st)).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            body["previousblockhash"].as_str().unwrap().to_string()
        })
    };
    let old = hub.tip_hash().unwrap().to_string();
    let blocker = st.reply_bytes.try_take(budget).expect("fill budget");
    let first = ask(&st);
    wait_until("the first build waits for budget", || {
        st.reply_bytes.wait_count() == 1
    })
    .await;
    let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
    let mined = hub.generate_pool_for_rpc_async(1, spk).await.unwrap();
    let second = ask(&st);
    wait_until("the second joins it", || {
        st.gbt_build.followers_joined() == 1
    })
    .await;
    drop(blocker);
    assert_eq!(first.await.unwrap(), old);
    assert_eq!(second.await.unwrap(), mined[0].to_string());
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
    wait_until("gbt never took budget", || {
        !(st.reply_bytes.available() == budget)
    })
    .await;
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
    wait_until("gbt never took full budget", || {
        !(st.reply_bytes.available() > 0)
    })
    .await;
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
    wait_until("selection never ran", || {
        !(selected.load(Ordering::SeqCst) == 0)
    })
    .await;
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

fn assert_json_encoded_len_bound() {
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
    connect_genesis(&q);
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
    tx_v2(
        vec![tx_in_rbf(cb, 0)],
        vec![tx_out(
            50_0000_0000 - fee,
            bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01, tag]),
        )],
    )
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
    let genesis = regtest_genesis();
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
        mempool: Some(Arc::clone(hub)),
        reply_bytes: ReplyBytes::with_wait(budget, wait),
        ..test_app_state(Arc::clone(q))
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
    let collects_before = hub.meter_live_txids_collect.load(Ordering::Relaxed);

    // /block-template unpins /mempool/txids's strong pin, then waits because
    // `active_txids` still owns the bytes.
    let gbt_wait = {
        let st = st.clone();
        tokio::spawn(async move { handlers::block_template(State(st)).await })
    };
    wait_until("gbt never waited on ReplyBytes", || {
        !(st.reply_bytes.available() > 0)
    })
    .await;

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
    assert_eq!(
        hub.meter_live_txids_collect.load(Ordering::Relaxed),
        collects_before
    );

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
    wait_until("leader never waited on budget", || {
        !(st.reply_bytes.available() > 0)
    })
    .await;
    #[cfg(debug_assertions)]
    assert_eq!(
        hub.meter_live_txids_collect.load(Ordering::Relaxed),
        0,
        "no txid collection before reply budget is granted"
    );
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
        hub.meter_live_txids_collect.load(Ordering::Relaxed),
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

    // Leader abort releases the flight slot so a joined follower retries and returns 200.
    #[cfg(debug_assertions)]
    {
        let st_cancel = mempool_txids_state(q, hub, BUDGET, Duration::from_secs(5));
        let blocker = st_cancel.reply_bytes.try_take(100).expect("hold budget");
        let leader = tokio::spawn({
            let st = st_cancel.clone();
            async move { handlers::mempool_txids(State(st)).await }
        });
        wait_until("leader never queued", || {
            !(st_cancel.reply_bytes.available() > 0)
        })
        .await;
        let follower = tokio::spawn({
            let st = st_cancel.clone();
            async move { handlers::mempool_txids(State(st)).await }
        });
        wait_until("follower never joined flight", || {
            !(st_cancel.mempool_txids_flight.followers_joined() < 1)
        })
        .await;
        leader.abort();
        let _ = leader.await;
        drop(blocker);
        let resp = tokio::time::timeout(Duration::from_secs(5), follower)
            .await
            .expect("follower recovers after leader abort")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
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
    #[cfg(debug_assertions)]
    let collects_before = hub.meter_live_txids_collect.load(Ordering::Relaxed);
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
        assert_eq!(
            hub.meter_live_txids_collect.load(Ordering::Relaxed),
            collects_before
        );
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
    wait_until("leader never waited for 135 B", || {
        !(st_grow.reply_bytes.available() > 0)
    })
    .await;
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
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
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
        None,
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
    assert_eq!(hub.meter_live_txids_collect.load(Ordering::Relaxed), 1);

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
    assert_eq!(
        hub.meter_live_txids_collect.load(Ordering::Relaxed),
        collects_before,
        "refused churn request must not collect txid vector"
    );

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
    let fan = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        (0..N)
            .map(|_| tx_out(100_000, bitcoin::ScriptBuf::from_bytes(vec![0x51])))
            .collect(),
    );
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
        let tx = tx_v2(
            vec![tx_in_rbf(fan_txid, vout)],
            vec![tx_out(99_000, bitcoin::ScriptBuf::from_bytes(vec![0x51]))],
        );
        ids.push(tx.compute_txid());
        hub.admit(&tx).expect("admit fan spend");
    }
    assert!(
        handlers::encoded_txids_len(N) >= rbitcoin_electrum::JSON_CPU_MIN,
        "fixture must exceed JSON_CPU_MIN"
    );

    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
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
    assert_eq!(hub.meter_live_txids_collect.load(Ordering::Relaxed), 1);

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
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
    let st = mempool_txids_state(q, hub, budget, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let scanned = hub.meter_live_txids_collect.load(Ordering::Relaxed) == 1;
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
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
    let st = mempool_txids_state(q, hub, budget, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    wait_until("leader never reached run_cpu", || {
        !(hub.meter_live_txids_collect.load(Ordering::Relaxed) < 1)
    })
    .await;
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
    wait_until("detached job never freed holds", || {
        !(st.reply_bytes.available() != budget || st.mempool_txids_flight.in_flight())
    })
    .await;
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
    wait_until("builder never took full budget", || {
        !(st.reply_bytes.available() > 0)
    })
    .await;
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
    #[cfg(debug_assertions)]
    hub.meter_live_txids_collect.store(0, Ordering::Relaxed);
    let st = mempool_txids_state(q, hub, budget, Duration::from_secs(5));
    let hold = ScriptHold::all();
    let leader = tokio::spawn({
        let st = st.clone();
        async move { handlers::mempool_txids(State(st)).await }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        #[cfg(debug_assertions)]
        let scanning_done = hub.meter_live_txids_collect.load(Ordering::Relaxed) == 1;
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

/// Coalescing, post-finish re-entry, and drop-on-abort release on
/// `Singleflight<T>`.
#[tokio::test]
async fn singleflight_coalesces_retries_and_releases_on_abort() {
    let sf: Arc<Singleflight<u32>> = Arc::new(Singleflight::default());
    let FlightSlot::Lead(g1) = sf.enter() else {
        panic!("first caller must lead");
    };
    let FlightSlot::Wait(w1) = sf.enter() else {
        panic!("second caller must wait");
    };
    let waiter = tokio::spawn(w1.wait());
    g1.finish(7);
    assert_eq!(waiter.await.unwrap(), Some(7));
    #[cfg(debug_assertions)]
    assert!(!sf.in_flight());

    // Dropping the leader guard without finish clears the slot and wakes waiters with None.
    let FlightSlot::Lead(g2) = sf.enter() else {
        panic!("caller after finish must lead");
    };
    let FlightSlot::Wait(w2) = sf.enter() else {
        panic!("second caller must wait");
    };
    let waiter2 = tokio::spawn(w2.wait());
    drop(g2);
    assert_eq!(waiter2.await.unwrap(), None);
    #[cfg(debug_assertions)]
    assert!(!sf.in_flight());
    let FlightSlot::Lead(_) = sf.enter() else {
        panic!("caller after abort must lead");
    };
}

include!("esplora_sh_journey.rs");
include!("esplora_http_journey.rs");
include!("blindbit_journey.rs");

/// Pure route, JSON encoding/bound, `InflightJoin`, and fee/burn parser checks.
#[test]
fn pure_route_json_and_fee_helpers() {
    assert_route_asof_and_chain_view_gates();
    assert_json_reply_encode_script_worker_gating();
    assert_inflight_join_wait_queued_before_and_after_lock();
    assert_json_encoded_len_bound();

    let fee_cases = [
        (Some("0.000015"), 1_500u64),
        (Some("0.00001501"), 1_501),
        (Some("0.00000001"), 1),
        (Some("0.99999999"), 99_999_999),
        (Some("0.1"), 10_000_000),
        (None, 10_000_000),
        (Some(""), 10_000_000),
        (Some("0"), 0),
    ];
    for (raw, want) in fee_cases {
        assert_eq!(
            handlers::parse_package_maxfeerate(raw.map(str::to_string)).ok(),
            Some(want),
            "package maxfeerate {raw:?}"
        );
        assert_eq!(
            handlers::parse_maxfeerate_btc_kvb(handlers::MaxFeeQuery {
                maxfeerate: raw.map(str::to_string),
            })
            .ok(),
            Some(want),
            "txs/test maxfeerate {raw:?}"
        );
    }
    for bad in ["1", "0.000000015", "-1", "x"] {
        assert_eq!(
            handlers::parse_package_maxfeerate(Some(bad.into()))
                .err()
                .map(|r| r.status()),
            Some(StatusCode::BAD_REQUEST),
            "package bad {bad}"
        );
        assert_eq!(
            handlers::parse_maxfeerate_btc_kvb(handlers::MaxFeeQuery {
                maxfeerate: Some(bad.into()),
            })
            .err()
            .map(|r| r.status()),
            Some(StatusCode::BAD_REQUEST),
            "txs/test bad {bad}"
        );
    }

    for (raw, want) in [
        (None, 0u64),
        (Some(""), 0),
        (Some("0"), 0),
        (Some("0.00000001"), 1),
        (Some("0.5"), 50_000_000),
    ] {
        assert_eq!(
            handlers::parse_maxburnamount_btc(raw.map(str::to_string)).ok(),
            Some(want),
            "burn {raw:?}"
        );
    }
    for bad in ["0.000000006", "-1", "x"] {
        assert_eq!(
            handlers::parse_maxburnamount_btc(Some(bad.into()))
                .err()
                .map(|r| r.status()),
            Some(StatusCode::BAD_REQUEST),
            "burn bad {bad}"
        );
    }
}

/// The index changed state while a client's read ran. The request is answered
/// 503, and what it read is not kept for that client, nor handed to a request
/// that waited for it: after a rebuild at the same tip it would be served as
/// whole. A read the index stayed still under is kept.
#[cfg(debug_assertions)]
#[test]
fn a_read_the_index_changed_under_is_not_kept_for_the_client() {
    let (_dir, q) = temp_query("join-index-changed");
    let mut prev = Fk::NULL;
    let mut parent = None;
    for h in 0..2 {
        let (header, cb) = coinbase(h, prev, parent);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[cb]).unwrap();
    }
    let q = Arc::new(q);
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let st = Arc::new(join_only_state(Arc::clone(&q), Arc::clone(&cache)));
    let sh = script_hash(&[0x51]);
    // The leader's read spans an unlink batch while a second request waits.
    let (entered, entered_rx) = std::sync::mpsc::channel();
    let (go, go_rx) = std::sync::mpsc::channel::<()>();
    let (st_l, q_l) = (Arc::clone(&st), Arc::clone(&q));
    let leader = std::thread::spawn(move || {
        st_l.with_sh_join(Some("c1"), &sh, |s| {
            q_l.scripthash_balance_slot(&sh, s).unwrap();
            assert!(s.is_some());
            entered.send(()).unwrap();
            go_rx.recv().unwrap();
            drop(q_l.freeze_sh_readers());
        });
    });
    entered_rx.recv().unwrap();
    let inf = cache.lock().unwrap().clients["c1"].inflight[&sh].clone();
    let st_w = Arc::clone(&st);
    let waiter = std::thread::spawn(move || st_w.with_sh_join(Some("c1"), &sh, |s| s.is_some()));
    assert!(inf.wait_queued(Duration::from_secs(5)));
    go.send(()).unwrap();
    leader.join().unwrap();
    assert!(!waiter.join().unwrap(), "the waiter was handed the read");
    assert!(cache.lock().unwrap().last_sh_key("c1").is_none());

    // The dropped freeze left the index degraded. Rebuilt, a read is kept.
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    st.with_sh_join(Some("c1"), &sh, |s| {
        q.scripthash_balance_slot(&sh, s).unwrap();
    });
    assert_eq!(cache.lock().unwrap().last_sh_key("c1"), Some(sh));
}

fn fanout_tx(cb: bitcoin::Txid, n_outs: usize, tag: u8) -> bitcoin::Transaction {
    let change = 50_0000_0000u64 - 5_000 - (n_outs as u64 - 1) * 100_000;
    tx_v2(
        vec![tx_in_rbf(cb, 0)],
        (0..n_outs)
            .map(|i| {
                tx_out(
                    if i == 0 { change } else { 100_000 },
                    bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01, tag]),
                )
            })
            .collect(),
    )
}

fn spend_all_tx(prev: bitcoin::Txid, n_outs: usize) -> bitcoin::Transaction {
    tx_v2(
        (0..n_outs as u32).map(|v| tx_in_rbf(prev, v)).collect(),
        vec![tx_out(
            50_0000_0000u64 - 5_000 - 10_000,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        )],
    )
}

#[tokio::test]
async fn outspends_enforce_dedicated_reply_bytes_budget() {
    use axum::body::Body;
    use bitcoin::hashes::Hash as _;
    use tokio::io::AsyncWriteExt;

    const N_OUTS: usize = 300;
    const INITIAL: usize = N_OUTS * 264 + 5;
    const BUDGET: usize = 128 * 1024;
    let (_dir, q, hub, cbs) = regtest_mempool_pad("outspends-budget", 3);
    let params = rbitcoin_consensus::ChainParams::regtest();
    let tip_fk = q.tip_header_fk().unwrap().unwrap();
    let tip_hdr = q.get_header(tip_fk).unwrap();
    let big_tx = fanout_tx(cbs[0], N_OUTS, 0xaa);
    let big_txid = big_tx.compute_txid();
    let big_hex = big_txid.to_string();
    let spend_big = spend_all_tx(big_txid, N_OUTS);
    let b1 = rbitcoin_consensus::mine_regtest_paying(
        bitcoin::BlockHash::from_byte_array(tip_hdr.hash),
        tip_hdr.timestamp + 1,
        q.tip_height().unwrap().0 + 1,
        bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01, 0x01]),
        vec![big_tx, spend_big],
    );
    rbitcoin_query::accept_and_connect_block(
        &q,
        &params,
        Height(q.tip_height().unwrap().0 + 1),
        &b1,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
    let small_hex = cbs[1].to_string();

    let st = AppState {
        mempool: Some(Arc::clone(&hub)),
        outspends_reply_bytes: ReplyBytes::with_wait(BUDGET, Duration::from_millis(80)),
        ..test_app_state(Arc::clone(&q))
    };
    let app = Router::new()
        .route("/tx/{txid}/outspends", get(handlers::tx_outspends))
        .route("/txs/outspends", get(handlers::get_txs_outspends));
    #[cfg(unix)]
    let app = app
        .route(
            "/internal/txs/outspends/by-txid",
            axum::routing::post(rbitcoin_esplora::internal::post_outspends_by_txid),
        )
        .route(
            "/internal/txs/outspends/by-outpoint",
            axum::routing::post(rbitcoin_esplora::internal::post_outspends_by_outpoint),
        );
    let app = app.with_state(st.clone());

    let outpoint_body = serde_json::to_string(
        &(0..N_OUTS)
            .map(|v| format!("{big_hex}:{v}"))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let mk_large_reqs = || {
        let mut reqs = vec![
            (
                "tx_outspends",
                axum::http::Request::get(format!("/tx/{big_hex}/outspends"))
                    .body(Body::empty())
                    .unwrap(),
            ),
            (
                "get_txs_outspends",
                axum::http::Request::get(format!("/txs/outspends?txids={big_hex}"))
                    .body(Body::empty())
                    .unwrap(),
            ),
        ];
        #[cfg(unix)]
        reqs.push((
            "post_outspends_by_txid",
            axum::http::Request::post("/internal/txs/outspends/by-txid")
                .header("content-type", "application/json")
                .body(Body::from(format!("[\"{big_hex}\"]")))
                .unwrap(),
        ));
        #[cfg(unix)]
        reqs.push((
            "post_outspends_by_outpoint",
            axum::http::Request::post("/internal/txs/outspends/by-outpoint")
                .header("content-type", "application/json")
                .body(Body::from(outpoint_body.clone()))
                .unwrap(),
        ));
        reqs
    };

    // 1. Full outspends budget blocker: large routes 503, small (<= 64 KiB) bypasses.
    let blocker = st
        .outspends_reply_bytes
        .try_take(BUDGET)
        .expect("fill budget");
    let waits_before = st.outspends_reply_bytes.wait_count();
    let (small_st, small_body) = oneshot_http(
        &app,
        axum::http::Request::get(format!("/tx/{small_hex}/outspends"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        small_st, 200,
        "small outspends must skip budget: {small_body}"
    );
    #[cfg(unix)]
    {
        let (small_op_st, small_op_body) = oneshot_http(
            &app,
            axum::http::Request::post("/internal/txs/outspends/by-outpoint")
                .header("content-type", "application/json")
                .body(Body::from(format!("[\"{small_hex}:0\"]")))
                .unwrap(),
        )
        .await;
        assert_eq!(
            small_op_st, 200,
            "small by-outpoint must skip budget: {small_op_body}"
        );
    }
    assert_eq!(st.outspends_reply_bytes.wait_count(), waits_before);
    for (name, req) in mk_large_reqs() {
        let (status, body) = oneshot_http(&app, req).await;
        assert_eq!(
            status, 503,
            "{name} must return 503 when outspends budget is full: {body}"
        );
        assert_eq!(body, "reply budget exceeded", "{name}");
    }
    drop(blocker);
    assert_eq!(st.outspends_reply_bytes.available(), BUDGET);

    // 2. Only 60 KiB free (< INITIAL upper bound) -> 503 before build.
    const PARTIAL_FREE: usize = 60 * 1024;
    const { assert!(PARTIAL_FREE < INITIAL) };
    let partial = st
        .outspends_reply_bytes
        .try_take(BUDGET - PARTIAL_FREE)
        .expect("leave 60 KiB");
    for (name, req) in mk_large_reqs() {
        let (status, body) = oneshot_http(&app, req).await;
        assert_eq!(
            status, 503,
            "{name} must return 503 when upper-bound estimate exceeds free budget: {body}"
        );
        assert_eq!(body, "reply budget exceeded", "{name}");
        assert_eq!(st.outspends_reply_bytes.available(), PARTIAL_FREE, "{name}");
    }
    drop(partial);
    assert_eq!(st.outspends_reply_bytes.available(), BUDGET);

    // 3. Direct responses shrink from the upper bound to exact body.len(), hold
    //    permits on outspends_reply_bytes, and leave st.reply_bytes untouched.
    let mut expected_single_len = 0usize;
    #[cfg(unix)]
    let names = [
        "tx_outspends",
        "get_txs_outspends",
        "post_outspends_by_txid",
        "post_outspends_by_outpoint",
    ];
    #[cfg(not(unix))]
    let names = ["tx_outspends", "get_txs_outspends"];
    for name in names {
        let resp = match name {
            "tx_outspends" => {
                handlers::tx_outspends(
                    State(st.clone()),
                    axum::extract::Path(big_hex.clone()),
                    rbitcoin_esplora::server::AsOf(None),
                    axum::extract::Query(handlers::OutspendsPageQuery { start_index: None }),
                )
                .await
            }
            "get_txs_outspends" => {
                handlers::get_txs_outspends(
                    State(st.clone()),
                    axum::extract::Query(handlers::TxidsQuery {
                        txids: Some(big_hex.clone()),
                    }),
                )
                .await
            }
            #[cfg(unix)]
            "post_outspends_by_txid" => {
                rbitcoin_esplora::internal::post_outspends_by_txid(
                    State(st.clone()),
                    axum::body::Bytes::from(format!("[\"{big_hex}\"]")),
                )
                .await
            }
            #[cfg(unix)]
            _ => {
                rbitcoin_esplora::internal::post_outspends_by_outpoint(
                    State(st.clone()),
                    axum::body::Bytes::from(outpoint_body.clone()),
                )
                .await
            }
            #[cfg(not(unix))]
            _ => unreachable!(),
        };
        assert_eq!(resp.status(), StatusCode::OK, "{name}");
        assert_eq!(st.reply_bytes.available(), st.reply_bytes.total(), "{name}");
        let held = BUDGET - st.outspends_reply_bytes.available();
        let bytes = axum::body::to_bytes(resp.into_body(), BUDGET)
            .await
            .unwrap();
        assert!(
            bytes.len() > handlers::OUTSPENDS_BUDGET_SKIP_MAX,
            "{name} fixture must exceed skip threshold (len={})",
            bytes.len()
        );
        assert_eq!(
            held,
            bytes.len(),
            "{name} held permits must equal exact body.len() after shrink"
        );
        if name == "tx_outspends" {
            expected_single_len = bytes.len();
        }
        drop(bytes);
        assert_eq!(
            st.outspends_reply_bytes.available(),
            BUDGET,
            "{name} must return permits once drained"
        );
    }

    // 4. Slow TCP reader holds exact body.len() on outspends_reply_bytes.
    let (server_io, mut slow_client) = tokio::io::duplex(32);
    let slow_task = tokio::spawn(serve_http_connection(
        server_io,
        app.clone(),
        Duration::from_secs(30),
        Duration::from_secs(30),
        16 * 1024,
        None,
    ));
    slow_client
        .write_all(
            format!("GET /tx/{big_hex}/outspends HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.outspends_reply_bytes.available() != BUDGET - expected_single_len {
        assert!(
            Instant::now() < deadline,
            "slow reader never reached exact held share (avail={}, want={})",
            st.outspends_reply_bytes.available(),
            BUDGET - expected_single_len
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(st.reply_bytes.available(), st.reply_bytes.total());
    drop(slow_client);
    tokio::time::timeout(Duration::from_secs(5), slow_task)
        .await
        .expect("slow task exits")
        .unwrap();
    assert_eq!(st.outspends_reply_bytes.available(), BUDGET);
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn outspends_replan_across_reply_budget_wait() {
    use bitcoin::hashes::Hash as _;
    let (_dir, q, hub, cbs) = regtest_mempool_pad("outspends-replan", 4);
    let params = rbitcoin_consensus::ChainParams::regtest();
    let tip_fk = q.tip_header_fk().unwrap().unwrap();
    let tip_hdr = q.get_header(tip_fk).unwrap();
    let mut tip_hash = bitcoin::BlockHash::from_byte_array(tip_hdr.hash);
    let mut tip_h = q.tip_height().unwrap().0 + 1;
    let mut tip_time = tip_hdr.timestamp;

    let mine_with =
        |prev: bitcoin::BlockHash, time: u32, h: u32, txs: Vec<bitcoin::Transaction>| {
            let b = rbitcoin_consensus::mine_regtest_paying(
                prev,
                time,
                h,
                bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01, (h & 0xff) as u8]),
                txs,
            );
            rbitcoin_query::accept_and_connect_block(
                &q,
                &params,
                Height(h),
                &b,
                rbitcoin_consensus::Milestone::NONE,
            )
            .unwrap();
            b
        };

    const N_OUTS: usize = 300;
    const BUDGET: usize = 256 * 1024;
    let big_tx = fanout_tx(cbs[0], N_OUTS, 0x01);
    let big_id = big_tx.compute_txid().to_byte_array();
    let big_hex = big_tx.compute_txid().to_string();
    let spend_big = spend_all_tx(big_tx.compute_txid(), N_OUTS);
    tip_time += 1;
    let b0 = mine_with(tip_hash, tip_time, tip_h, vec![big_tx, spend_big]);
    tip_hash = b0.block_hash();
    tip_h += 1;

    let st = AppState {
        mempool: Some(Arc::clone(&hub)),
        outspends_reply_bytes: ReplyBytes::with_wait(BUDGET, Duration::from_secs(5)),
        ..test_app_state(Arc::clone(&q))
    };
    let app = Router::new()
        .route("/tx/{txid}/outspends", get(handlers::tx_outspends))
        .route("/txs/outspends", get(handlers::get_txs_outspends))
        .layer(axum::middleware::from_fn_with_state(
            st.clone(),
            rbitcoin_esplora::server::stamp_chain_view_mw,
        ))
        .with_state(st.clone());

    let wait_for_queued = |rb: ReplyBytes, before: usize| async move {
        let deadline = Instant::now() + Duration::from_secs(5);
        while rb.wait_count() == before {
            assert!(
                Instant::now() < deadline,
                "request never queued on outspends_reply_bytes"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };

    // 1. Block connects under template_hold (bumping pool_settle) while large
    //    tx_outspends waits on outspends_reply_bytes -> fresh settle0, returns 200 OK.
    let blocker = st.outspends_reply_bytes.try_take(BUDGET).unwrap();
    let before = st.outspends_reply_bytes.wait_count();
    let app_req = app.clone();
    let req_task = tokio::spawn(async move {
        oneshot_http(
            &app_req,
            axum::http::Request::get(format!("/tx/{big_hex}/outspends"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
    });
    wait_for_queued(st.outspends_reply_bytes.clone(), before).await;
    tip_time += 1;
    let hold = hub.template_hold();
    let b1 = mine_with(tip_hash, tip_time, tip_h, vec![]);
    drop(hold);
    tip_hash = b1.block_hash();
    tip_h += 1;
    drop(blocker);
    let (status, body) = req_task.await.unwrap();
    assert_eq!(status, 200, "fresh settle0 after wait: {body}");
    let parsed: Vec<Value> = serde_json::from_slice(body.as_bytes()).unwrap();
    assert_eq!(parsed.len(), N_OUTS);

    // 2. Large mempool-only tx is evicted AND tip advances while tx_outspends waits
    //    through stamp_chain_view_mw -> 404 (not phantom 200 or stale 503).
    let mp_tx = fanout_tx(cbs[1], N_OUTS, 0xbb);
    let mp_txid = mp_tx.compute_txid();
    let mp_hex = mp_txid.to_string();
    hub.admit(&mp_tx).unwrap();
    let blocker = st.outspends_reply_bytes.try_take(BUDGET).unwrap();
    let before = st.outspends_reply_bytes.wait_count();
    let app_req = app.clone();
    let req_task = tokio::spawn(async move {
        oneshot_http(
            &app_req,
            axum::http::Request::get(format!("/tx/{mp_hex}/outspends"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
    });
    wait_for_queued(st.outspends_reply_bytes.clone(), before).await;
    let conflict = spend_mempool_cb(cbs[1], 10_000, 0xcc);
    hub.admit(&conflict).expect("RBF replaces mp_tx");
    assert!(!hub.contains(&mp_txid));
    tip_time += 1;
    let hold = hub.template_hold();
    let b2 = mine_with(tip_hash, tip_time, tip_h, vec![]);
    drop(hold);
    tip_hash = b2.block_hash();
    tip_h += 1;
    drop(blocker);
    let (status, body) = req_task.await.unwrap();
    assert_eq!(
        status, 404,
        "evicted mempool tx after wait + tip move must return 404 (not phantom 200 or 503): {body}"
    );

    // 3. Previously unknown tx confirms while bulk outspends waits on big_id ->
    //    returns its actual slot array (not stale `[]`) and holds exact body.len().
    let late_tx = fanout_tx(cbs[2], N_OUTS, 0xdd);
    let late_id = late_tx.compute_txid().to_byte_array();
    let blocker = st.outspends_reply_bytes.try_take(BUDGET).unwrap();
    let before = st.outspends_reply_bytes.wait_count();
    let st_req = st.clone();
    let req_task = tokio::spawn(async move {
        rbitcoin_esplora::internal::outspends_for_txid_opts(
            &st_req,
            vec![Some(big_id), Some(late_id)],
        )
        .await
    });
    wait_for_queued(st.outspends_reply_bytes.clone(), before).await;
    tip_time += 1;
    let hold = hub.template_hold();
    let b3 = mine_with(tip_hash, tip_time, tip_h, vec![late_tx]);
    drop(hold);
    tip_hash = b3.block_hash();
    tip_h += 1;
    drop(blocker);
    let resp = req_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let held = BUDGET - st.outspends_reply_bytes.available();
    let bytes = axum::body::to_bytes(resp.into_body(), BUDGET)
        .await
        .unwrap();
    let rows: Vec<Vec<Value>> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].len(), N_OUTS);
    assert_eq!(
        rows[1].len(),
        N_OUTS,
        "tx confirmed during wait must not answer stale []"
    );
    assert_eq!(held, bytes.len());
    drop(bytes);
    assert_eq!(st.outspends_reply_bytes.available(), BUDGET);

    // 4. Re-plan growth past the initial reservation must resize to the
    //    post-replan upper bound (2 * 79 KiB) BEFORE encoding; releasing only
    //    100 KiB (above the initial 79 KiB wait and final ~79 KiB body, below
    //    the grown 158 KiB bound) must 503.
    let late2_tx = fanout_tx(cbs[3], N_OUTS, 0xee);
    let late2_id = late2_tx.compute_txid().to_byte_array();
    let st_tight = AppState {
        mempool: Some(Arc::clone(&hub)),
        outspends_reply_bytes: ReplyBytes::with_wait(BUDGET, Duration::from_secs(2)),
        ..test_app_state(Arc::clone(&q))
    };
    let mut blocker = st_tight.outspends_reply_bytes.try_take(BUDGET).unwrap();
    let before = st_tight.outspends_reply_bytes.wait_count();
    let st_req = st_tight.clone();
    let req_task = tokio::spawn(async move {
        rbitcoin_esplora::internal::outspends_for_txid_opts(
            &st_req,
            vec![Some(big_id), Some(late2_id)],
        )
        .await
    });
    wait_for_queued(st_tight.outspends_reply_bytes.clone(), before).await;
    tip_time += 1;
    let hold = hub.template_hold();
    mine_with(tip_hash, tip_time, tip_h, vec![late2_tx]);
    drop(hold);
    drop(blocker.split(100 * 1024).expect("100 KiB split"));
    let resp = req_task.await.unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "bulk replan growth must refuse to build past its reserved upper bound"
    );
    assert!(
        st_tight.outspends_reply_bytes.wait_count() >= before + 2,
        "request must wait once for the initial bound and again for the post-replan resize (before={before}, after={})",
        st_tight.outspends_reply_bytes.wait_count()
    );
    drop(blocker);
    assert_eq!(st_tight.outspends_reply_bytes.available(), BUDGET);
}

#[cfg(unix)]
#[tokio::test]
async fn outspends_by_outpoint_enforces_cap_and_heavy_turn() {
    let (_dir, q) = temp_query("by-outpoint-cap");
    let q = Arc::new(q);
    let st = test_app_state(Arc::clone(&q));

    // 250,001 short malformed entries fit under 1 MiB max_body and must 400.
    let mut over = Vec::with_capacity(250_001 * 3 + 2);
    over.push(b'[');
    for i in 0..250_001 {
        if i > 0 {
            over.push(b',');
        }
        over.extend_from_slice(br#""""#);
    }
    over.push(b']');
    assert!(over.len() <= st.max_body);
    let resp = rbitcoin_esplora::internal::post_outspends_by_outpoint(
        State(st.clone()),
        axum::body::Bytes::from(over),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(resp.into_body(), 128).await.unwrap();
    assert_eq!(&body[..], b"Too many outputs requested");

    // 10,001 entries wait on the heavy turn when it is held.
    // The refusal counter is debug-only.
    #[cfg(debug_assertions)]
    {
        let mut big = Vec::with_capacity(10_001 * 3 + 2);
        big.push(b'[');
        for i in 0..10_001 {
            if i > 0 {
                big.push(b',');
            }
            big.extend_from_slice(br#""""#);
        }
        big.push(b']');
        let turn = Arc::clone(&q.heavy_sh_join)
            .try_acquire_owned()
            .expect("turn free");
        let refused_before = q
            .heavy_turn_refusals
            .load(std::sync::atomic::Ordering::SeqCst);
        let task = tokio::spawn(rbitcoin_net::with_heavy_turn(
            Arc::clone(&q.heavy_sh_join),
            rbitcoin_esplora::internal::post_outspends_by_outpoint(
                State(st.clone()),
                axum::body::Bytes::from(big),
            ),
        ));
        let deadline = Instant::now() + Duration::from_secs(5);
        while q
            .heavy_turn_refusals
            .load(std::sync::atomic::Ordering::SeqCst)
            == refused_before
        {
            assert!(
                Instant::now() < deadline,
                "by-outpoint > 10,000 entries never waited on heavy turn"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while st.outspends_reply_bytes.available() != st.outspends_reply_bytes.total() {
            assert!(
                Instant::now() < deadline,
                "heavy-turn waiter never released outspends_reply_bytes permit while queued"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !task.is_finished(),
            "by-outpoint > 10,000 entries answered while heavy turn was held"
        );
        drop(turn);
        let resp = task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
            .await
            .unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        assert_eq!(rows.len(), 10_001);
    }
}

#[cfg(all(unix, debug_assertions))]
#[tokio::test]
async fn outspends_heavy_turn_retry_releases_turn_on_odd_settle_gen() {
    let (_dir, q, hub, _cbs) = regtest_mempool_pad("by-outpoint-settle", 1);
    let st = AppState {
        mempool: Some(Arc::clone(&hub)),
        ..test_app_state(Arc::clone(&q))
    };
    let mut big = Vec::with_capacity(10_001 * 3 + 2);
    big.push(b'[');
    for i in 0..10_001 {
        if i > 0 {
            big.push(b',');
        }
        big.extend_from_slice(br#""""#);
    }
    big.push(b']');
    let turn = Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    let refused_before = q
        .heavy_turn_refusals
        .load(std::sync::atomic::Ordering::SeqCst);
    let budget = rbitcoin_query::ApiReadBudget::new(1, &[rbitcoin_query::ApiSurface::Esplora]);
    let task = tokio::spawn(rbitcoin_net::with_store_budget(
        Arc::clone(&budget),
        rbitcoin_query::ApiSurface::Esplora,
        rbitcoin_net::with_heavy_turn(
            Arc::clone(&q.heavy_sh_join),
            rbitcoin_esplora::internal::post_outspends_by_outpoint(
                State(st.clone()),
                axum::body::Bytes::from(big),
            ),
        ),
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    while q
        .heavy_turn_refusals
        .load(std::sync::atomic::Ordering::SeqCst)
        == refused_before
        || st.outspends_reply_bytes.available() != st.outspends_reply_bytes.total()
    {
        assert!(
            Instant::now() < deadline,
            "by-outpoint retry did not queue on heavy turn and release outspends_reply_bytes"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Hold settle generation odd as the heavy turn is granted to the retry.
    let hold = hub.template_hold();
    drop(turn);
    let deadline = Instant::now() + Duration::from_secs(5);
    while q.heavy_sh_join.available_permits() != 1
        || st.outspends_reply_bytes.available() != st.outspends_reply_bytes.total()
        || budget
            .try_acquire(rbitcoin_query::ApiSurface::Esplora)
            .is_some()
    {
        assert!(
            Instant::now() < deadline,
            "heavy-turn retry must release heavy_sh_join and outspends_reply_bytes while holding the armed store permit in NeedSettle"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !task.is_finished(),
        "by-outpoint retry finished while settle hold was active"
    );
    drop(hold);
    let resp = task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn outspends_slow_large_reply_does_not_starve_small_or_mempool_txids() {
    use bitcoin::hashes::Hash as _;
    use tokio::io::AsyncWriteExt;

    const N_OUTS: usize = 300;
    const BUDGET: usize = 70 * 1024;
    let (_dir, q, hub, cbs) = regtest_mempool_pad("outspends-isolate", 3);
    let params = rbitcoin_consensus::ChainParams::regtest();
    let tip_fk = q.tip_header_fk().unwrap().unwrap();
    let tip_hdr = q.get_header(tip_fk).unwrap();
    let mut tip_hash = bitcoin::BlockHash::from_byte_array(tip_hdr.hash);
    let mut tip_h = q.tip_height().unwrap().0 + 1;
    let mut tip_time = tip_hdr.timestamp;

    let mine_with = |prev, time, h, txs| {
        let b = rbitcoin_consensus::mine_regtest_paying(
            prev,
            time,
            h,
            bitcoin::ScriptBuf::from_bytes(vec![0x51, 0x01, (h & 0xff) as u8]),
            txs,
        );
        rbitcoin_query::accept_and_connect_block(
            &q,
            &params,
            Height(h),
            &b,
            rbitcoin_consensus::Milestone::NONE,
        )
        .unwrap();
        b
    };

    let big_tx = tx_v2(
        vec![tx_in_rbf(cbs[0], 0)],
        (0..N_OUTS)
            .map(|_| tx_out(100_000, bitcoin::ScriptBuf::from_bytes(vec![0x51])))
            .collect(),
    );
    let big_txid = big_tx.compute_txid();
    let big_hex = big_txid.to_string();
    let spend_big = tx_v2(
        (0..N_OUTS as u32).map(|v| tx_in_rbf(big_txid, v)).collect(),
        vec![tx_out(
            (N_OUTS as u64) * 100_000 - 10_000,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        )],
    );
    let b1 = mine_with(tip_hash, tip_time + 1, tip_h, vec![big_tx, spend_big]);
    tip_hash = b1.block_hash();
    tip_h += 1;
    tip_time += 1;
    let _ = (tip_hash, tip_h, tip_time);

    let mp_tx = spend_mempool_cb(cbs[2], 1_000, 0x77);
    hub.admit(&mp_tx).unwrap();
    let small_hex = cbs[1].to_string();

    let st = AppState {
        mempool: Some(Arc::clone(&hub)),
        reply_bytes: ReplyBytes::with_wait(64 * 1024, Duration::from_millis(120)),
        outspends_reply_bytes: ReplyBytes::with_wait(BUDGET, Duration::from_millis(120)),
        ..test_app_state(Arc::clone(&q))
    };
    let app = Router::new()
        .route("/tx/{txid}/outspends", get(handlers::tx_outspends))
        .route("/mempool/txids", get(handlers::mempool_txids))
        .layer(axum::middleware::from_fn_with_state(
            st.clone(),
            rbitcoin_esplora::server::stamp_chain_view_mw,
        ))
        .with_state(st.clone());

    let (server_io, mut slow_client) = tokio::io::duplex(32);
    let slow_task = tokio::spawn(serve_http_connection(
        server_io,
        app.clone(),
        Duration::from_secs(30),
        Duration::from_secs(30),
        16 * 1024,
        None,
    ));
    slow_client
        .write_all(
            format!("GET /tx/{big_hex}/outspends HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while st.outspends_reply_bytes.available() != 0 {
        assert!(
            Instant::now() < deadline,
            "slow large outspends never saturated budget (avail={})",
            st.outspends_reply_bytes.available()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (small_status, small_body) = oneshot_http(
        &app,
        axum::http::Request::get(format!("/tx/{small_hex}/outspends"))
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        small_status, 200,
        "small outspends must succeed while large outspends is held undrained: {small_body}"
    );

    let (mp_status, mp_body) = oneshot_http(
        &app,
        axum::http::Request::get("/mempool/txids")
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        mp_status, 200,
        "/mempool/txids must succeed while large outspends is held undrained: {mp_body}"
    );

    let (big2_status, big2_body) = oneshot_http(
        &app,
        axum::http::Request::get(format!("/tx/{big_hex}/outspends"))
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        big2_status, 503,
        "second large outspends must 503 while budget is saturated: {big2_body}"
    );
    assert_eq!(big2_body, "reply budget exceeded");

    drop(slow_client);
    tokio::time::timeout(Duration::from_secs(5), slow_task)
        .await
        .expect("slow task exits")
        .unwrap();
    assert_eq!(st.outspends_reply_bytes.available(), BUDGET);
    // `/mempool/txids` stays cached (not unpinned by outspends); dropping it releases all reply_bytes.
    assert!(st.reply_bytes.available() < 64 * 1024);
    st.mempool_txids_cache.lock().unwrap().take();
    assert_eq!(st.reply_bytes.available(), 64 * 1024);
}

#[tokio::test]
async fn esplora_api_log_records_peer_and_caps_long_path() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("esplora-api-peer");
    let q = Arc::new(q);
    let log_path = dir.path().join("esplora-api.jsonl");
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let tcp_handle = run_esplora(cfg, Arc::clone(&q), None).await.unwrap();

    #[cfg(unix)]
    let sock_dir = rbitcoin_query::testutil::TempDir::for_socket().unwrap();
    #[cfg(unix)]
    let sock_path = sock_dir.path().join("esplora.sock");
    #[cfg(unix)]
    let unix_handle = run_esplora(
        EsploraConfig {
            listen: rbitcoin_esplora::server::EsploraListen::Unix(sock_path.clone()),
            ..EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest)
        },
        Arc::clone(&q),
        None,
    )
    .await
    .unwrap();

    rbitcoin_log::init_api_log(&log_path).unwrap();

    let mut tcp = tokio::net::TcpStream::connect(tcp_handle.local_addr)
        .await
        .unwrap();
    let tcp_local = tcp.local_addr().unwrap();
    let long_q = "q".repeat(rbitcoin_log::PARAMS_MAX + 120);
    let req = format!(
        "GET /blocks/tip/height?pad={long_q} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    );
    tcp.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    tcp.read_to_end(&mut resp).await.unwrap();

    #[cfg(unix)]
    {
        let mut unix = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
        let req = "GET /blocks/tip/height HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
        unix.write_all(req.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        unix.read_to_end(&mut resp).await.unwrap();
    }

    rbitcoin_log::close_api_log();
    tcp_handle.shutdown().await;
    #[cfg(unix)]
    unix_handle.shutdown().await;

    let logged = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        logged.contains(&format!("\"peer\":\"{tcp_local}\"")),
        "expected TCP peer {tcp_local} in esplora api log: {logged}"
    );
    assert!(
        !logged.contains(&"q".repeat(rbitcoin_log::PARAMS_MAX)),
        "expected long esplora path to be truncated: {logged}"
    );
    #[cfg(unix)]
    assert!(
        logged.contains("\"peer\":\"unix\""),
        "expected unix peer in esplora api log: {logged}"
    );
}

/// A colon and a space within a YAML value need quotes: without them no
/// OpenAPI tool loads the document.
#[test]
fn the_openapi_texts_with_a_colon_are_quoted() {
    let doc = include_str!("../../../docs/esplora-openapi.yaml");
    // Column of the key whose `|` or `>` block is open: its lines are text.
    let mut block: Option<usize> = None;
    for (n, line) in doc.lines().enumerate() {
        let text = line.trim_start().trim_start_matches("- ");
        let column = line.len() - text.len();
        if text.is_empty() || block.is_some_and(|key| column > key) {
            continue;
        }
        block = text
            .split_once(": ")
            .filter(|(_, v)| v.starts_with(['|', '>']))
            .map(|_| column);
        let Some(text) = text
            .strip_prefix("description: ")
            .or_else(|| text.strip_prefix("summary: "))
        else {
            continue;
        };
        assert!(
            text.starts_with(['"', '\'']) || !text.contains(": "),
            "line {}: {line}",
            n + 1
        );
    }
}
