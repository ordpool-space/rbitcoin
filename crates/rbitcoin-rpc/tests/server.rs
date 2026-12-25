use crate::Mine;
use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use rbitcoin_net::MempoolHub;
use rbitcoin_primitives::Network;
use rbitcoin_query::Query;
use rbitcoin_rpc::auth::{RpcAuth, RpcCookiePerms};
use rbitcoin_rpc::server::*;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use tokio::time::timeout;

async fn start_rpc(
    cfg: RpcConfig,
    query: Arc<Query>,
    mempool: Option<Arc<MempoolHub>>,
    regtest: Option<Arc<dyn rbitcoin_rpc::RpcRegtest>>,
    peers: Option<Arc<rbitcoin_net::PeerHub>>,
    chain: Option<Arc<rbitcoin_net::ChainHub>>,
    addrman: Option<Arc<std::sync::Mutex<rbitcoin_net::AddrMan>>>,
) -> Result<RpcHandle, String> {
    let chain = chain.unwrap_or_else(|| {
        let query = Arc::try_unwrap(query)
            .unwrap_or_else(|_| panic!("start_rpc without chain needs unique Query"));
        Arc::new(rbitcoin_net::ChainHub::new(
            query,
            rbitcoin_consensus::ChainParams::for_network(cfg.network),
            rbitcoin_consensus::Milestone::NONE,
        ))
    });
    let mempool = mempool.unwrap_or_else(|| {
        let mp = MempoolHub::open_with_weight(
            cfg.datadir.join("mempool-auto"),
            Arc::clone(&chain.query),
            300_000_000,
        )
        .unwrap();
        mp.set_relay_enabled(true);
        mp
    });
    let peers = peers.unwrap_or_else(rbitcoin_net::PeerHub::new);
    let addrman = addrman
        .unwrap_or_else(|| Arc::new(std::sync::Mutex::new(rbitcoin_net::AddrMan::default())));
    run_rpc(cfg, mempool, regtest, peers, chain, addrman).await
}

fn open_regtest_hub(path: &std::path::Path) -> rbitcoin_net::ChainHub {
    rbitcoin_net::testutil::regtest_hub(Query::open_or_create_tiny(path).unwrap())
}

async fn start_basic_rpc(dir: &std::path::Path) -> RpcHandle {
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let cfg = regtest_rpc(dir);
    start_rpc(cfg, q, None, None, None, None, None)
        .await
        .unwrap()
}

fn op_true_script() -> bitcoin::ScriptBuf {
    bitcoin::ScriptBuf::from_bytes(vec![0x51])
}

fn auth_header(auth: &RpcAuth) -> String {
    format!("Bearer {}", auth.token)
}

fn tcp_addr(handle: &RpcHandle) -> SocketAddr {
    handle.local_addr.expect("tcp listen")
}

fn regtest_rpc(dir: &std::path::Path) -> RpcConfig {
    RpcConfig {
        listen: Some("127.0.0.1:0".parse().unwrap()),
        socket_path: None,
        socket_shared: false,
        datadir: dir.to_path_buf(),
        network: Network::Regtest,
        token_path: None,
        cookie_path: None,
        cookie_perms: RpcCookiePerms::Owner,
        subversion: None,
        work_queue: None,
        rest: false,
        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    }
}

/// `run_rpc` stores the bound address before the accept task is polled.
async fn connect_tcp(addr: SocketAddr) -> tokio::net::TcpStream {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(err) => {
                assert!(Instant::now() < deadline, "connect {addr}: {err}");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}

async fn wait_for_store_budget(ctx: &rbitcoin_rpc::methods::RpcContext) {
    let waiters = {
        let active = ctx.active.lock().unwrap_or_else(|err| err.into_inner());
        Arc::clone(&active.store_budget_waiters)
    };
    timeout(Duration::from_secs(2), async {
        while waiters.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a caller blocked on the store budget");
}

/// Lets a new tip wait through the two store reads that precede its sleep, the
/// tip it starts from and the check that nothing changed. `hold` is the only
/// permit, so getting it back means the read is over. This side queues before
/// it lets go, or both reads could pass while it holds no place in the queue.
/// A tip that moves earlier may be the one these reads see.
pub(crate) async fn pass_first_tip_reads(
    ctx: &rbitcoin_rpc::methods::RpcContext,
    mut hold: rbitcoin_query::StorePermit,
) {
    let surface = rbitcoin_query::ApiSurface::Rpc;
    let budget = ctx.query.api_read_budget();
    for _ in 0..2 {
        timeout(Duration::from_secs(10), async {
            while budget.waiting(surface) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("a tip read queued for the store budget");
        let (next, ()) = tokio::join!(biased; budget.acquire(surface), async move { drop(hold) });
        hold = next;
    }
}

async fn wait_for_template_prev(mp: &MempoolHub) {
    timeout(Duration::from_secs(2), async {
        while mp.template_prev_waiters() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a reader blocked on template_prev");
}

async fn read_keepalive_reply<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("HTTP/1.1 200"), "{line}");
    let mut len = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            len = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut body = vec![0; len.expect("content-length")];
    reader.read_exact(&mut body).await.unwrap();
    let reply: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(reply["result"], 0, "{reply}");
    assert!(reply["error"].is_null(), "{reply}");
}

async fn post_rpc(
    addr: SocketAddr,
    auth: &RpcAuth,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let body = serde_json::json!({
        "jsonrpc": "1.0",
        "id": "test",
        "method": method,
        "params": params,
    });
    let body_s = body.to_string();
    let auth_h = auth_header(auth);
    let req = format!(
        "POST / HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {auth_h}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_s}",
        body_s.len()
    );
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("write: {e}"))?;
    let mut buf = Vec::new();
    stream
        .read_to_end(&mut buf)
        .await
        .map_err(|e| format!("read: {e}"))?;
    let text = String::from_utf8_lossy(&buf);
    let body_start = text.find("\r\n\r\n").ok_or("no HTTP body")? + 4;
    let json_body = &text[body_start..];
    serde_json::from_str(json_body).map_err(|e| format!("json: {e} body={json_body}"))
}

/// A unix socket path exceeding `SUN_LEN` keeps the TCP listener (and its stop
/// flag) up when TCP is configured, and surfaces the unix bind error when TCP
/// is disabled.
#[tokio::test]
async fn long_socket_path_fallback_and_bind_error() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-long-sock").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let sock = dir.path().join(format!("{}.sock", "s".repeat(200)));
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = Some(sock.clone());
    let handle = start_rpc(cfg, q, None, None, None, None, None)
        .await
        .expect("tcp listener stays up when the unix path exceeds SUN_LEN");
    assert!(handle.socket_path.is_none());
    assert!(handle.local_addr.is_some());
    let stopped = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "stop",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    assert!(stopped["error"].is_null(), "{stopped}");
    assert!(handle.stop.load(Ordering::SeqCst));
    handle.shutdown().await;

    #[cfg(unix)]
    {
        let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
        let mut cfg = regtest_rpc(dir.path());
        cfg.listen = None;
        cfg.socket_path = Some(sock);
        let err = match start_rpc(cfg, q, None, None, None, None, None).await {
            Ok(_) => panic!("no TCP listener means the unix bind error is the result"),
            Err(e) => e,
        };
        assert!(err.contains("rpc unix bind"), "{err}");
    }
}

/// Smoke-tests TCP RPC (`getblockcount`, `help`, `getmempoolinfo`,
/// `getblockchaininfo`), 401 auth gates, and `--rest` on vs off (200 vs 404).
#[tokio::test]
async fn rpc_smoke_tcp_auth_and_rest_gates() {
    let send_raw = |addr: SocketAddr, raw: Vec<u8>| async move {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream.write_all(&raw).await.unwrap();
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await.unwrap();
        String::from_utf8_lossy(&answer).into_owned()
    };

    // 1. --rest on: authed RPC smoke, unauthed 401, and REST 200.
    {
        let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-srv").expect("temp dir");
        let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
        let mut cfg = regtest_rpc(dir.path());
        cfg.rest = true;
        let handle = start_rpc(cfg, q, None, None, None, None, None)
            .await
            .unwrap();
        let addr = tcp_addr(&handle);
        for (method, check) in [
            (
                "getblockcount",
                Box::new(|v: &serde_json::Value| assert_eq!(v["result"], 0))
                    as Box<dyn Fn(&serde_json::Value)>,
            ),
            (
                "help",
                Box::new(|v| assert!(v["result"].as_str().unwrap().contains("getblockchaininfo"))),
            ),
            (
                "getmempoolinfo",
                Box::new(|v| assert_eq!(v["result"]["size"], 0)),
            ),
            (
                "getblockchaininfo",
                Box::new(|v| assert_eq!(v["result"]["chain"], "regtest")),
            ),
        ] {
            let reply = post_rpc(addr, &handle.auth, method, serde_json::json!([]))
                .await
                .unwrap();
            assert!(reply["error"].is_null(), "{method}: {reply}");
            check(&reply);
        }
        let text = send_raw(
            addr,
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                .to_vec(),
        )
        .await;
        assert!(
            text.contains("401") || text.contains("Unauthorized"),
            "{text}"
        );
        let rest_text = send_raw(
            addr,
            b"GET /rest/chaininfo.json HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".to_vec(),
        )
        .await;
        assert!(
            rest_text.contains("200") && rest_text.contains("regtest"),
            "{rest_text}"
        );
        handle.shutdown().await;
    }

    // 2. --rest off: unauthenticated gettxoutsetinfo gets 401 before dispatch, REST gets 404.
    {
        let dir =
            rbitcoin_store::testutil::TempDir::labeled("rpc-auth-rest-off").expect("temp dir");
        let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
        let handle = start_rpc(regtest_rpc(dir.path()), q, None, None, None, None, None)
            .await
            .unwrap();
        let addr = tcp_addr(&handle);
        let body = br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":[]}"#;
        let mut req = format!(
            "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        req.extend_from_slice(body);
        let auth_text = send_raw(addr, req).await;
        assert!(
            auth_text.contains("401") || auth_text.contains("Unauthorized"),
            "{auth_text}"
        );
        let rest_text = send_raw(
            addr,
            b"GET /rest/chaininfo.json HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".to_vec(),
        )
        .await;
        assert!(
            rest_text.contains("404"),
            "REST is off unless --rest: {rest_text}"
        );
        handle.shutdown().await;
    }
}

async fn post_rpc_bytes(state: &AppState, body: &[u8]) -> (StatusCode, Vec<u8>) {
    let resp = rpc_post(
        State(state.clone()),
        axum::extract::Request::new(Body::from(body.to_vec())),
    )
    .await;
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 8192).await.unwrap();
    (status, bytes.to_vec())
}

async fn post_rpc_json_body(
    state: &AppState,
    req: &serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let (status, bytes) = post_rpc_bytes(state, req.to_string().as_bytes()).await;
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// While a `gettxoutsetinfo` scan holds `scan_gate`, malformed params still
/// fail envelope validation first (HTTP 200 in v2, HTTP 400 in v1) and a valid
/// second scan is refused with `-32603` before touching the store read budget.
#[tokio::test]
async fn busy_txoutsetinfo_rejects_before_store_budget_and_after_param_check() {
    let (ctx, _dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(1);
    let budget = ctx.query.api_read_budget();
    let _store = budget.acquire(rbitcoin_query::ApiSurface::Rpc).await;
    let state = gbt_app(Arc::clone(&ctx));
    let _scan = state
        .scan_gate
        .clone()
        .try_acquire_owned()
        .expect("a fresh scan gate");

    // 1. Direct handler checks with store budget exhausted.
    let (st, bytes) = post_rpc_bytes(
        &state,
        br#"{"jsonrpc":"2.0","method":"gettxoutsetinfo","params":1}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        serde_json::json!({
            "jsonrpc": "2.0",
            "error": {"code": -32600, "message": "Params must be an array or object"},
            "id": null,
        })
    );
    let (st, bytes) = post_rpc_bytes(
        &state,
        br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":1}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        serde_json::json!({
            "result": null,
            "error": {"code": -32600, "message": "Params must be an array or object"},
            "id": 1,
        })
    );
    let (_, bytes) = timeout(
        Duration::from_secs(2),
        post_rpc_bytes(
            &state,
            br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":[]}"#,
        ),
    )
    .await
    .expect("a busy scan waited for the store budget");
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains("already running"), "{text}");

    // 2. Full HTTP/1.1 framing over duplex connection.
    let app = rpc_app(state);
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(());
    for (body, status, error) in [
        (
            &br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":[]}"#[..],
            "500 Internal Server Error",
            r#""error":{"code":-32603,"message":"gettxoutsetinfo already running"}"#,
        ),
        (
            br#"{"jsonrpc":"2.0","method":"gettxoutsetinfo","params":1}"#,
            "200 OK",
            r#""error":{"code":-32600,"message":"Params must be an array or object"},"id":null"#,
        ),
    ] {
        let (server, mut client) = tokio::io::duplex(4096);
        tokio::spawn(serve_rpc_connection(
            server,
            app.clone(),
            RPC_WRITE_TIMEOUT,
            RPC_MIN_DRAIN_RATE,
            stop_rx.clone(),
        ));
        let head = format!(
            "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut answer = Vec::new();
        client.read_to_end(&mut answer).await.unwrap();
        let text = String::from_utf8_lossy(&answer);
        assert!(text.starts_with(&format!("HTTP/1.1 {status}")), "{text}");
        assert!(text.contains(error), "{text}");
    }
}

async fn post_raw(
    addr: SocketAddr,
    auth: &RpcAuth,
    body: &[u8],
) -> (u16, Option<serde_json::Value>) {
    let auth_h = auth_header(auth);
    let req = format!(
        "POST / HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {auth_h}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = connect_tcp(addr).await;
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    let status: u16 = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body_start = text.find("\r\n\r\n").map(|i| i + 4).unwrap_or(text.len());
    let json_body = text[body_start..].trim();
    let parsed = if json_body.is_empty() {
        None
    } else {
        Some(serde_json::from_str(json_body).unwrap_or(serde_json::json!(json_body)))
    };
    (status, parsed)
}

async fn exchange_rpc(addr: SocketAddr, auth: &RpcAuth, body: &[u8]) -> (u16, String, Vec<u8>) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let auth_h = auth_header(auth);
    let req = format!(
        "POST / HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {auth_h}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = connect_tcp(addr).await;
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let status: u16 = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    let mut content_type = String::new();
    let mut len = None;
    loop {
        line.clear();
        let n = reader.read_line(&mut line).await.unwrap();
        assert_ne!(n, 0, "response headers ended early");
        if line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("content-type:") {
            content_type = value.trim().to_string();
        }
        if let Some(value) = lower.strip_prefix("content-length:") {
            len = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    let mut raw = vec![0; len.unwrap_or(0)];
    if !raw.is_empty() {
        reader.read_exact(&mut raw).await.unwrap();
    }
    (status, content_type, raw)
}

fn assert_json_line(raw: &[u8], expect: &str) {
    let text = std::str::from_utf8(raw).unwrap_or("not utf-8");
    assert_eq!(text, expect);
}

#[tokio::test]
async fn jsonrpc_http_body_matches_core_line() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-nl").expect("temp dir");
    let handle = start_basic_rpc(dir.path()).await;
    let addr = tcp_addr(&handle);
    let auth = &handle.auth;

    let (st, ct, raw) = exchange_rpc(
        addr,
        auth,
        br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount","params":[]}"#,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
    assert!(ct.starts_with("application/json"), "content-type {ct}");
    assert_json_line(&raw, "{\"result\":0,\"error\":null,\"id\":1}\n");

    let (st, _, raw) = exchange_rpc(
        addr,
        auth,
        br#"{"jsonrpc":"1.0","id":9,"method":"no-such-method","params":[]}"#,
    )
    .await;
    assert_eq!(st, 404);
    assert_json_line(
        &raw,
        "{\"result\":null,\"error\":{\"code\":-32601,\"message\":\"Method not found\"},\"id\":9}\n",
    );

    let (st, _, raw) = exchange_rpc(addr, auth, b"").await;
    assert_eq!(st, 500);
    assert_json_line(
        &raw,
        "{\"result\":null,\"error\":{\"code\":-32700,\"message\":\"Parse error\"},\"id\":null}\n",
    );

    let (st, _, raw) = exchange_rpc(addr, auth, b"true").await;
    assert_eq!(st, 500);
    assert_json_line(
        &raw,
        "{\"result\":null,\"error\":{\"code\":-32700,\"message\":\"Parse error\"},\"id\":null}\n",
    );

    let (st, _, raw) = exchange_rpc(
        addr,
        auth,
        br#"{"jsonrpc":2,"id":7,"method":"getblockcount"}"#,
    )
    .await;
    assert_eq!(st, 400);
    assert_json_line(
        &raw,
        "{\"result\":null,\"error\":{\"code\":-32600,\"message\":\"jsonrpc field must be a string\"},\"id\":7}\n",
    );

    let (st, _, raw) = exchange_rpc(
        addr,
        auth,
        br#"[{"jsonrpc":"2.0","id":1,"method":"getblockcount"},{"jsonrpc":"2.0","id":2,"method":"no-such-method"},{"jsonrpc":2,"id":4,"method":"getblockcount"}]"#,
    )
    .await;
    assert_eq!(st, 200);
    assert_json_line(
        &raw,
        "[{\"jsonrpc\":\"2.0\",\"result\":0,\"id\":1},{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32601,\"message\":\"Method not found\"},\"id\":2},{\"result\":null,\"error\":{\"code\":-32600,\"message\":\"jsonrpc field must be a string\"},\"id\":4}]\n",
    );

    let (st, _, raw) = exchange_rpc(addr, auth, b"[]").await;
    assert_eq!(st, 200);
    assert_json_line(&raw, "[]\n");

    let (st, _, raw) =
        exchange_rpc(addr, auth, br#"{"jsonrpc":"2.0","method":"getblockcount"}"#).await;
    assert_eq!(st, 204);
    assert!(raw.is_empty(), "{}", String::from_utf8_lossy(&raw));

    // A malformed 2.0 request without an id is not a notification.
    let missing = "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32600,\"message\":\"Missing method\"},\"id\":null}";
    let not_string = "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32600,\"message\":\"Method must be a string\"},\"id\":null}";
    let params = "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32600,\"message\":\"Params must be an array or object\"},\"id\":null}";
    for (body, expect) in [
        (&br#"{"jsonrpc":"2.0","params":[]}"#[..], missing),
        (br#"{"jsonrpc":"2.0","method":1}"#, not_string),
        (
            br#"{"jsonrpc":"2.0","method":"getblockcount","params":1}"#,
            params,
        ),
    ] {
        let (st, _, raw) = exchange_rpc(addr, auth, body).await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
        assert_json_line(&raw, &format!("{expect}\n"));
    }
    let (st, _, raw) = exchange_rpc(
        addr,
        auth,
        br#"[{"jsonrpc":"2.0","method":"getblockcount"},{"jsonrpc":"2.0","params":[]}]"#,
    )
    .await;
    assert_eq!(st, 200);
    assert_json_line(&raw, &format!("[{missing}]\n"));

    handle.shutdown().await;
}

#[tokio::test]
async fn jsonrpc_v2_batch_and_http_codes() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-v2").expect("temp dir");
    let handle = start_basic_rpc(dir.path()).await;

    let batch = serde_json::json!([
        {"jsonrpc":"2.0","id":1,"method":"getblockcount"},
        {"jsonrpc":"2.0","id":2,"method":"invalidmethod"},
        {"jsonrpc":"2.0","id":4,"pizza":"sausage"}
    ]);
    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        batch.to_string().as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "{body:?}");
    let arr = body.unwrap();
    assert_eq!(arr[0]["jsonrpc"], "2.0");
    assert_eq!(arr[0]["result"], 0);
    assert!(arr[0].get("error").is_none());
    assert_eq!(arr[1]["error"]["code"], -32601);
    assert_eq!(arr[1]["error"]["message"], "Method not found");
    assert_eq!(arr[2]["error"]["message"], "Missing method");

    // A non-object element answers on its own, whatever came before it.
    let invalid = serde_json::json!({
        "result": null,
        "error": {"code": -32600, "message": "Invalid Request object"},
        "id": null,
    });
    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"[{"jsonrpc":"2.0","method":"getblockcount","id":"X"},"not an object"]"#,
    )
    .await;
    assert_eq!(st, 200, "{body:?}");
    assert_eq!(
        body.unwrap(),
        serde_json::json!([{"jsonrpc":"2.0","result":0,"id":"X"}, invalid])
    );
    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"[{"jsonrpc":"2.0","method":"getblockcount"},"not an object"]"#,
    )
    .await;
    assert_eq!(st, 200, "{body:?}");
    assert_eq!(body.unwrap(), serde_json::json!([invalid]));

    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"{"jsonrpc":"2.0","method":"getblockcount"}"#,
    )
    .await;
    assert_eq!(st, 204, "{body:?}");
    assert!(body.is_none());

    let (st, body) = post_raw(tcp_addr(&handle), &handle.auth, b"").await;
    assert_eq!(st, 500);
    assert_eq!(body.unwrap()["error"]["message"], "Parse error");

    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"{"jsonrpc":2,"method":"getblockcount"}"#,
    )
    .await;
    assert_eq!(st, 400);
    assert_eq!(
        body.unwrap()["error"]["message"],
        "jsonrpc field must be a string"
    );

    let (st, _) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"{"jsonrpc":"1.1","id":1,"method":"invalidmethod"}"#,
    )
    .await;
    assert_eq!(st, 404);

    handle.shutdown().await;
}

#[tokio::test]
async fn unread_body_is_read_before_the_answer_up_to_the_cap() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-unread-body").expect("temp dir");
    let handle = start_basic_rpc(dir.path()).await;
    let addr = tcp_addr(&handle);
    let good = auth_header(&handle.auth);

    // Unread request bytes at close make the kernel send RST, and the client
    // reads ECONNRESET instead of the answer. A body the handler never read is
    // read up to UNREAD_BODY_MAX, whatever the path.
    for (verb, path, auth, status) in [
        ("POST", "/", "Bearer wrong", "401 Unauthorized"),
        ("POST", "/not-rpc", good.as_str(), "404 Not Found"),
        ("GET", "/", good.as_str(), "405 Method Not Allowed"),
        (
            "POST",
            "/rest/chaininfo.json",
            good.as_str(),
            "404 Not Found",
        ),
    ] {
        let mut late =
            br#"{"jsonrpc":"1.0","id":"1","method":"getblockcount","params":[]}"#.to_vec();
        late.resize(UNREAD_BODY_MAX, b' ');
        let answer =
            request_body_after(addr, verb, path, auth, &late, Duration::from_millis(100)).await;
        assert!(answer.contains(status), "{verb} {path}: {answer}");
    }

    // A refused chunk of exactly UNREAD_BODY_MAX is read to its end before the
    // answer. One byte more is answered at once and the connection closes. The
    // client stalls after its last byte, so nothing is left unread either way.
    {
        let refused = |len: usize, close: &str| {
            let mut req = format!(
                "POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer wrong\r\nTransfer-Encoding: chunked\r\n{close}\r\n{len:x}\r\n"
            )
            .into_bytes();
            req.resize(req.len() + len, b' ');
            req
        };
        let mut at_cap = tokio::net::TcpStream::connect(addr).await.unwrap();
        at_cap
            .write_all(&refused(UNREAD_BODY_MAX, "Connection: close\r\n"))
            .await
            .unwrap();
        let mut early = [0u8; 1];
        let before_end = timeout(Duration::from_millis(300), at_cap.read(&mut early)).await;
        assert!(before_end.is_err(), "answered before the body ended");
        at_cap.write_all(b"\r\n0\r\n\r\n").await.unwrap();
        let answer = read_answer(&mut at_cap).await;
        assert!(
            answer.starts_with("HTTP/1.1 401"),
            "chunked at the cap: {answer}"
        );

        let mut over = tokio::net::TcpStream::connect(addr).await.unwrap();
        over.write_all(&refused(UNREAD_BODY_MAX + 1, ""))
            .await
            .unwrap();
        let answer = read_answer(&mut over).await;
        assert!(
            answer.starts_with("HTTP/1.1 401"),
            "chunked past the cap: {answer}"
        );
        assert!(
            answer.to_ascii_lowercase().contains("connection: close"),
            "{answer}"
        );
    }

    // A declared body past UNREAD_BODY_MAX is answered at once and not read.
    let declared = answer_before_body(
        addr,
        &format!(
            "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
            UNREAD_BODY_MAX + 1
        ),
    )
    .await;
    assert!(declared.starts_with("HTTP/1.1 401"), "{declared}");
    assert!(
        declared.to_ascii_lowercase().contains("connection: close"),
        "{declared}"
    );

    // A client waiting on 100 Continue gets the answer and never uploads. The
    // body stays unread, so the answer says the connection closes.
    let expect = answer_before_body(
        addr,
        &format!(
            "POST / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: {UNREAD_BODY_MAX}\r\n\r\n"
        ),
    )
    .await;
    assert!(expect.starts_with("HTTP/1.1 401"), "{expect}");
    assert!(
        expect.to_ascii_lowercase().contains("connection: close"),
        "{expect}"
    );

    // A handler that stopped reading answers at once and closes, even if the
    // client stalls after the byte that crossed the handler's cap.
    {
        use tokio::io::AsyncWriteExt;

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut over = format!(
            "POST / HTTP/1.1\r\nHost: x\r\nAuthorization: {good}\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            RPC_MAX_HTTP_BODY + 1
        )
        .into_bytes();
        over.resize(over.len() + RPC_MAX_HTTP_BODY + 1, b' ');
        stream.write_all(&over).await.unwrap();
        let answer = read_answer(&mut stream).await;
        assert!(answer.starts_with("HTTP/1.1 413"), "{answer}");
        assert!(
            answer.to_ascii_lowercase().contains("connection: close"),
            "{answer}"
        );
    }

    // A broken body is 400 and a stalled one is 408, the status an authorized
    // request gets, whatever the handler answered.
    {
        let mut bad_chunk = tokio::net::TcpStream::connect(addr).await.unwrap();
        bad_chunk
            .write_all(b"POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer wrong\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nhello\r\n0\r\n\r\n")
            .await
            .unwrap();
        let answer = read_answer(&mut bad_chunk).await;
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");

        let mut authorized = tokio::net::TcpStream::connect(addr).await.unwrap();
        authorized
            .write_all(format!("POST / HTTP/1.1\r\nHost: x\r\nAuthorization: {good}\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nhello\r\n0\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let answer = read_answer(&mut authorized).await;
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");
        assert!(
            answer.to_ascii_lowercase().contains("connection: close"),
            "{answer}"
        );

        let mut short = tokio::net::TcpStream::connect(addr).await.unwrap();
        short
            .write_all(
                b"POST /not-rpc HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{\"short\":1}",
            )
            .await
            .unwrap();
        short.shutdown().await.unwrap();
        let answer = read_answer(&mut short).await;
        assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");

        // The stall goes over an in-memory pipe into the listener's
        // connection code. A paused clock moves once every task waits, and
        // loopback bytes still in flight look like waiting, so over a socket
        // the clock could pass the client's timeout before the server read
        // the head. Over the pipe the request is already buffered when the
        // client parks on the answer, so the server task is runnable and the
        // clock holds until it has parked on the body with its deadline set.
        let (ctx, _ctx_dir) = http_wait_ctx();
        let app = rpc_app(AppState {
            ctx,
            auth: RpcAuth::new("test-token"),
            cookie: None,
            work_queue: Arc::new(Semaphore::new(DEFAULT_RPC_WORK_QUEUE)),
            scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
            received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
            rest_queue: Arc::new(Semaphore::new(DEFAULT_RPC_WORK_QUEUE)),
            rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
            rest: false,
            require_auth: true,
            #[cfg(debug_assertions)]
            rest_dispatch_hook: None,
        });
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(());
        let (server, mut stalled) = tokio::io::duplex(1024);
        tokio::time::pause();
        tokio::spawn(serve_rpc_connection(
            server,
            app,
            RPC_WRITE_TIMEOUT,
            RPC_MIN_DRAIN_RATE,
            stop_rx,
        ));
        stalled
            .write_all(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{")
            .await
            .unwrap();
        let mut answer = Vec::new();
        timeout(Duration::from_secs(60), stalled.read_to_end(&mut answer))
            .await
            .expect("408 at the deadline")
            .expect("read answer");
        tokio::time::resume();
        let answer = String::from_utf8_lossy(&answer);
        assert!(answer.starts_with("HTTP/1.1 408"), "{answer}");
    }
    handle.shutdown().await;
}

/// The whole answer, read until the server closes.
async fn read_answer(stream: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut answer = Vec::new();
    timeout(Duration::from_secs(2), stream.read_to_end(&mut answer))
        .await
        .expect("answer")
        .expect("read answer");
    String::from_utf8_lossy(&answer).into_owned()
}

/// The first response bytes, read before any body is sent.
async fn answer_before_body(addr: SocketAddr, head: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut buf = vec![0u8; 512];
    let n = timeout(Duration::from_millis(400), stream.read(&mut buf))
        .await
        .expect("answer before any body bytes")
        .unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

#[tokio::test]
async fn oversized_bearer_body_is_413_and_small_body_still_runs() {
    use tokio::time::{timeout, Duration};
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-body-cap").expect("temp dir");
    let handle = start_basic_rpc(dir.path()).await;
    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
    )
    .await;
    assert_eq!(st, 200, "{body:?}");
    assert_eq!(body.unwrap()["result"], 0);

    let mut payload = br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#.to_vec();
    payload.resize(RPC_MAX_HTTP_BODY + 1, b' ');
    let mut stream = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    let headers = format!(
        "POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        handle.auth.token,
        payload.len()
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    let mut buf = Vec::new();
    timeout(Duration::from_secs(2), stream.read_to_end(&mut buf))
        .await
        .expect("413 for a body over RPC_MAX_HTTP_BODY")
        .unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(text.contains("413"), "{text}");
    assert!(
        !text.contains("\"result\""),
        "oversized getblockcount must not run: {text}"
    );
    handle.shutdown().await;
}

/// Witness v0 counts opcodes above `OP_16`. 201 `OP_DROP`s plus `OP_TRUE`
/// is the largest clean script, so each input's 520-byte stack is the
/// padding that pushes a block past 1 MiB without passing 4M weight.
fn witness_pad_script() -> bitcoin::ScriptBuf {
    let mut bytes = vec![0x75u8; 201];
    bytes.push(0x51);
    bitcoin::ScriptBuf::from_bytes(bytes)
}

fn over_one_mebibyte_block(hub: &Arc<rbitcoin_net::ChainHub>) -> bitcoin::Block {
    use bitcoin::absolute::LockTime;
    use bitcoin::block::{Header, Version};
    use bitcoin::hashes::Hash;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{
        Amount, CompactTarget, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxMerkleNode,
        TxOut, Witness,
    };
    use rbitcoin_consensus::regtest_pad::{
        grind_regtest_pow, mine_regtest_paying, regtest_coinbase, REGTEST_POW_BITS,
    };

    let script = witness_pad_script();
    let spk = ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(script.as_bytes()));
    let subsidy =
        rbitcoin_consensus::block_subsidy(1, &rbitcoin_consensus::ChainParams::regtest()) as u64;
    let n = 11u64;
    let each = subsidy / n;
    let outputs: Vec<TxOut> = (0..n)
        .map(|i| {
            let value = if i + 1 == n {
                subsidy - each * (n - 1)
            } else {
                each
            };
            rbitcoin_consensus::testutil::tx_out(value, spk.clone())
        })
        .collect();
    let mut coinbase = regtest_coinbase(1, Amount::from_sat(subsidy), spk);
    coinbase.output = outputs;
    let mut funding = bitcoin::Block {
        header: Header {
            version: Version::from_consensus(4),
            prev_blockhash: hub.tip_hash().expect("genesis"),
            merkle_root: TxMerkleNode::from_byte_array([0u8; 32]),
            time: hub
                .tip_header()
                .expect("genesis header")
                .time
                .saturating_add(1),
            bits: CompactTarget::from_consensus(REGTEST_POW_BITS),
            nonce: 0,
        },
        txdata: vec![coinbase],
    };
    rbitcoin_consensus::testutil::seal_merkle(&mut funding);
    grind_regtest_pow(&mut funding.header);
    let txid = funding.txdata[0].compute_txid();
    hub.accept_block(funding).expect("fund the padded spends");
    hub.mine(99, op_true_script(), Vec::new())
        .expect("mature the coinbase");
    assert_eq!(
        hub.tip_height(),
        Some(100),
        "height-1 coinbase spends at 101"
    );

    let item = vec![0u8; 520];
    let mut stack: Vec<Vec<u8>> = (0..201).map(|_| item.clone()).collect();
    stack.push(script.into_bytes());
    let refs: Vec<&[u8]> = stack.iter().map(Vec::as_slice).collect();
    let witness = Witness::from_slice(&refs);
    let spend = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: (0..n)
            .map(|vout| TxIn {
                previous_output: OutPoint {
                    txid,
                    vout: vout as u32,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: witness.clone(),
            })
            .collect(),
        output: vec![rbitcoin_consensus::testutil::op_true_out(subsidy)],
    };
    let block = mine_regtest_paying(
        hub.tip_hash().expect("mature tip"),
        hub.tip_header()
            .expect("mature header")
            .time
            .saturating_add(1),
        101,
        op_true_script(),
        vec![spend],
    );
    let raw_len = bitcoin::consensus::encode::serialize(&block).len();
    assert!(
        raw_len > 1024 * 1024,
        "block must be over 1 MiB, got {raw_len}"
    );
    assert!(
        block.weight().to_wu() <= 4_000_000,
        "weight {}",
        block.weight()
    );
    block
}

fn http_status(text: &str) -> u16 {
    text.split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

fn http_json(text: &str) -> serde_json::Value {
    let body = text
        .find("\r\n\r\n")
        .map(|i| text[i + 4..].trim())
        .unwrap_or("");
    if body.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_str(body).unwrap_or(serde_json::Value::String(body.to_string()))
    }
}

async fn write_http<S>(stream: &mut S, head: &str, body: &[u8]) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    stream.write_all(head.as_bytes()).await.expect("write head");
    stream.write_all(body).await.expect("write body");
    let mut buf = Vec::new();
    timeout(Duration::from_secs(60), stream.read_to_end(&mut buf))
        .await
        .expect("HTTP reply")
        .expect("read reply");
    String::from_utf8_lossy(&buf).into_owned()
}

async fn post_authed<S>(mut stream: S, bearer: &str, body: &[u8]) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let head = format!(
        "POST / HTTP/1.1\r\nHost: rpc\r\nAuthorization: Bearer {bearer}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    write_http(&mut stream, &head, body).await
}

/// `submitblock` and a proposal of one block past 1 MiB, on TCP and the unix
/// socket. A body past the cap, a bad credential, and REST stay rejected.
#[tokio::test]
async fn large_block_submit_and_proposal_clear_http_413() {
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("temp dir");
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
    ));
    hub.ensure_genesis().unwrap();
    let block = over_one_mebibyte_block(&hub);
    let want_hash = block.block_hash().to_string();
    let hex = rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&block));
    let submit = serde_json::to_vec(&serde_json::json!({
        "jsonrpc": "1.0",
        "id": 1,
        "method": "submitblock",
        "params": [hex],
    }))
    .unwrap();
    let proposal = serde_json::to_vec(&serde_json::json!({
        "jsonrpc": "1.0",
        "id": 1,
        "method": "getblocktemplate",
        "params": [{"mode": "proposal", "data": hex, "rules": ["segwit"]}],
    }))
    .unwrap();
    let two_mib = 2 * 1024 * 1024;
    let max_size = 32 * 1024 * 1024;
    assert!(
        submit.len() > two_mib && submit.len() <= max_size,
        "submit body {}",
        submit.len()
    );
    assert!(
        proposal.len() > two_mib && proposal.len() <= max_size,
        "proposal body {}",
        proposal.len()
    );

    let query = Arc::clone(&hub.query);
    let socket_path = cfg!(unix).then(|| dir.join("rpc.sock"));
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = socket_path.clone();
    cfg.rest = true;
    let handle = start_rpc(cfg, query, None, None, None, Some(hub), None)
        .await
        .unwrap();
    let token = handle.auth.token.clone();

    let proposal_tcp = post_authed(
        tokio::net::TcpStream::connect(tcp_addr(&handle))
            .await
            .unwrap(),
        &token,
        &proposal,
    )
    .await;
    println!("PROPOSAL_TCP {proposal_tcp}");
    let proposal_json = http_json(&proposal_tcp);
    assert_eq!(
        http_status(&proposal_tcp),
        200,
        "proposal must not be HTTP 413: {proposal_json}"
    );
    assert!(
        proposal_json["result"].is_null() && proposal_json["error"].is_null(),
        "proposal {proposal_json}"
    );

    #[cfg(unix)]
    {
        let proposal_unix = post_authed(
            tokio::net::UnixStream::connect(socket_path.as_ref().unwrap())
                .await
                .unwrap(),
            &token,
            &proposal,
        )
        .await;
        println!("PROPOSAL_UNIX {proposal_unix}");
        let unix_json = http_json(&proposal_unix);
        assert_eq!(
            http_status(&proposal_unix),
            200,
            "unix proposal {unix_json}"
        );
        assert!(
            unix_json["result"].is_null() && unix_json["error"].is_null(),
            "unix proposal {unix_json}"
        );
    }

    let submit_tcp = post_authed(
        tokio::net::TcpStream::connect(tcp_addr(&handle))
            .await
            .unwrap(),
        &token,
        &submit,
    )
    .await;
    println!("SUBMIT {submit_tcp}");
    let submit_json = http_json(&submit_tcp);
    assert_eq!(
        http_status(&submit_tcp),
        200,
        "submitblock must not be HTTP 413: {submit_json}"
    );
    assert!(
        submit_json["result"].is_null() && submit_json["error"].is_null(),
        "submitblock {submit_json}"
    );
    let count = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "getblockcount",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    let best = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "getbestblockhash",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    println!("TIP count={count} best={best}");
    assert_eq!(count["result"], 101, "new tip {count}");
    assert_eq!(best["result"], want_hash, "new tip {best}");

    let mut over = br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#.to_vec();
    over.resize(max_size + 1, b' ');
    let over_tcp = post_authed(
        tokio::net::TcpStream::connect(tcp_addr(&handle))
            .await
            .unwrap(),
        &token,
        &over,
    )
    .await;
    println!("OVER_CAP {over_tcp}");
    assert_eq!(http_status(&over_tcp), 413, "{over_tcp}");
    assert!(
        !over_tcp.contains("\"result\""),
        "a body over the cap must not run: {over_tcp}"
    );

    let rest_body = vec![b'{'; two_mib + 1];
    let mut rest = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    let rest_head = format!(
        "POST /rest/block/aa.json HTTP/1.1\r\nHost: rpc\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        rest_body.len()
    );
    let rest_text = write_http(&mut rest, &rest_head, &rest_body).await;
    println!("REST {rest_text}");
    assert_eq!(
        http_status(&rest_text),
        413,
        "REST must stay at 2 MiB: {rest_text}"
    );
    assert!(
        !rest_text.contains("\"result\""),
        "REST over the cap must not run: {rest_text}"
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn waitforblock_positional_hash_returns_current_tip() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-pos").expect("dir");
    let hub = open_regtest_hub(&dir.join("store"));
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let query = Arc::clone(&hub.query);
    let cfg = regtest_rpc(dir.path());
    let handle = start_rpc(cfg, query, None, None, None, Some(Arc::clone(&hub)), None)
        .await
        .unwrap();
    let (st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        br#"{"jsonrpc":"1.0","id":1,"method":"getbestblockhash"}"#,
    )
    .await;
    assert_eq!(st, 200, "{body:?}");
    let hash = body.unwrap()["result"].as_str().expect("hash").to_string();
    let req = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 2,
        "method": "waitforblock",
        "params": [hash.to_uppercase()]
    });
    let t0 = Instant::now();
    let (st, body) = post_raw(tcp_addr(&handle), &handle.auth, req.to_string().as_bytes()).await;
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json");
    assert!(
        body.get("error").is_none() || body["error"].is_null(),
        "{body}"
    );
    assert_eq!(body["result"]["hash"], hash, "{body}");
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "positional waitforblock slept {:?}",
        t0.elapsed()
    );
    // What is not a hash can never be the tip.
    for bad in ["nope", &hash[1..], &"zz".repeat(32)] {
        let req = serde_json::json!({
            "jsonrpc": "1.0", "id": 30, "method": "waitforblock", "params": [bad, 60_000]
        });
        let reply = timeout(
            Duration::from_secs(5),
            post_raw(tcp_addr(&handle), &handle.auth, req.to_string().as_bytes()),
        )
        .await
        .expect("a bad hash must not wait");
        assert_eq!(reply.1.expect("json")["error"]["code"], -32602, "{bad}");
    }
    let named = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 3,
        "method": "waitfornewblock",
        "params": [50]
    });
    let t1 = Instant::now();
    let (st, body) = timeout(
        Duration::from_secs(2),
        post_raw(
            tcp_addr(&handle),
            &handle.auth,
            named.to_string().as_bytes(),
        ),
    )
    .await
    .expect("waitfornewblock must hit its deadline");
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json");
    assert_eq!(body["result"]["hash"], hash, "{body}");
    assert!(
        t1.elapsed() < Duration::from_secs(1),
        "waitfornewblock with a 50 ms timeout slept {:?}",
        t1.elapsed()
    );
    let missing = "00".repeat(32);
    let short = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 4,
        "method": "waitforblock",
        "params": [missing, 50]
    });
    let t2 = Instant::now();
    let (st, body) = timeout(
        Duration::from_secs(2),
        post_raw(
            tcp_addr(&handle),
            &handle.auth,
            short.to_string().as_bytes(),
        ),
    )
    .await
    .expect("short waitforblock must hit its deadline");
    assert_eq!(st, 200, "{body:?}");
    assert!(
        t2.elapsed() < Duration::from_secs(1),
        "missing-hash waitforblock ignored the deadline: {:?}",
        t2.elapsed()
    );
    let gbt = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 5,
        "method": "getblocktemplate",
        "params": [{"rules": ["segwit"], "longpollid": "0000000000000000000000000000000000000000000000000000000000000000"}]
    });
    let t3 = Instant::now();
    let (st, body) = timeout(
        Duration::from_secs(2),
        post_raw(tcp_addr(&handle), &handle.auth, gbt.to_string().as_bytes()),
    )
    .await
    .expect("stale longpollid must not wait");
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json");
    assert!(body["result"]["height"].is_number(), "{body}");
    assert!(
        t3.elapsed() < Duration::from_secs(1),
        "stale getblocktemplate longpoll slept {:?}",
        t3.elapsed()
    );
    // `waitforblockheight`: met height (0 and negative Core int) returns at once;
    // past i32::MAX returns JSON integer out of range without sleeping; unmet
    // height and same-tip waitfornewblock sleep for their timeout.
    for (id, height) in [(6, serde_json::json!(0)), (7, serde_json::json!(-1))] {
        let req = serde_json::json!({"jsonrpc": "1.0", "id": id, "method": "waitforblockheight", "params": [height, 2_000]});
        let t = Instant::now();
        let (st, body) =
            post_raw(tcp_addr(&handle), &handle.auth, req.to_string().as_bytes()).await;
        assert_eq!(st, 200, "{body:?}");
        assert_eq!(body.unwrap()["result"]["height"], 0);
        assert!(
            t.elapsed() < Duration::from_secs(1),
            "met height {height} slept {:?}",
            t.elapsed()
        );
    }
    let over_i32 = serde_json::json!({"jsonrpc": "1.0", "id": 8, "method": "waitforblockheight", "params": [4_294_967_296_u64, 2_000]});
    let t_over = Instant::now();
    let (_st, body) = post_raw(
        tcp_addr(&handle),
        &handle.auth,
        over_i32.to_string().as_bytes(),
    )
    .await;
    let body = body.expect("json");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("out of range"),
        "{body}"
    );
    assert!(t_over.elapsed() < Duration::from_secs(1));

    for (label, req) in [
        (
            "unmet height",
            serde_json::json!({"jsonrpc": "1.0", "id": 9, "method": "waitforblockheight", "params": [1, 160]}),
        ),
        (
            "same tip",
            serde_json::json!({"jsonrpc": "1.0", "id": 10, "method": "waitfornewblock", "params": [160]}),
        ),
    ] {
        let t = Instant::now();
        let (st, body) =
            post_raw(tcp_addr(&handle), &handle.auth, req.to_string().as_bytes()).await;
        let dt = t.elapsed();
        assert_eq!(st, 200, "{label}: {body:?}");
        assert!(
            dt >= Duration::from_millis(100),
            "{label} returned early: {dt:?}"
        );
    }
    published_tip_wakes_waitfornewblock(&handle, &hub).await;
    handle.shutdown().await;
}

/// Wrong-type or unknown `waitfor*` parameters and malformed request
/// envelopes fail before the HTTP wait arms. An unknown parameter on
/// `waitfornewblock` used to sleep the default 30-second timeout before
/// dispatch rejected it.
#[tokio::test]
async fn waitfor_bad_requests_fail_before_waiting() {
    let (ctx, _dir) = http_wait_ctx();
    let state = gbt_app(ctx);
    let missing = "00".repeat(32);
    for (method, params) in [
        (
            "waitforblock",
            serde_json::json!({
                "blockhash": missing,
                "timeout": 5_000,
                "not_a_real_rpc_param": 1
            }),
        ),
        (
            "waitforblockheight",
            serde_json::json!({"height": 99, "timeout": 5_000, "not_a_real_rpc_param": 1}),
        ),
        (
            "waitfornewblock",
            serde_json::json!({"timeout": 5_000, "not_a_real_rpc_param": 1}),
        ),
    ] {
        let req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        });
        let t0 = Instant::now();
        let (st, body) = timeout(Duration::from_secs(2), post_rpc_json_body(&state, &req))
            .await
            .unwrap_or_else(|_| panic!("{method} waited on its timeout"));
        assert_eq!(st, StatusCode::OK, "{method}: {body}");
        assert_eq!(body["error"]["code"], -8, "{method}: {body}");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("Unknown named parameter not_a_real_rpc_param"),
            "{method}: {body}"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(1),
            "{method} slept after rejecting its params: {:?}",
            t0.elapsed()
        );
    }
    for (label, req, want_status) in [
        (
            "scalar params",
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "waitfornewblock",
                "params": 1
            }),
            StatusCode::OK,
        ),
        (
            "bad jsonrpc version",
            serde_json::json!({
                "jsonrpc": "3.0",
                "id": 1,
                "method": "waitfornewblock",
                "params": [5_000]
            }),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let t0 = Instant::now();
        let (st, body) = timeout(Duration::from_secs(2), post_rpc_json_body(&state, &req))
            .await
            .unwrap_or_else(|_| panic!("{label} waited on its timeout"));
        assert_eq!(st, want_status, "{label}: {body}");
        assert_eq!(body["error"]["code"], -32600, "{label}: {body}");
        assert!(
            t0.elapsed() < Duration::from_secs(1),
            "{label} slept before the request error: {:?}",
            t0.elapsed()
        );
    }
}

/// A short deadline still returns the JSON-RPC tip, not an empty 408.
/// The two-minute numeric cap is `wait_timeout_ms_caps_at_two_minutes`.
#[tokio::test]
async fn long_poll_deadline_returns_the_tip() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-cap").expect("dir");
    let hub = open_regtest_hub(&dir.join("store"));
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let query = Arc::clone(&hub.query);
    let cfg = regtest_rpc(dir.path());
    let handle = start_rpc(cfg, query, None, None, None, Some(Arc::clone(&hub)), None)
        .await
        .unwrap();
    let missing = "00".repeat(32);
    // Long enough that a 50 ms sleep slice cannot return early, short
    // enough that the suite does not sleep the two-minute cap.
    let timeout_ms = 200u64;
    let req = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 1,
        "method": "waitforblock",
        "params": [missing, timeout_ms]
    });
    let started = Instant::now();
    let (st, body) = timeout(
        Duration::from_secs(3),
        post_raw(tcp_addr(&handle), &handle.auth, req.to_string().as_bytes()),
    )
    .await
    .expect("deadline must return");
    let elapsed = started.elapsed();
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json-rpc body");
    assert!(
        body.get("result").is_some_and(|r| !r.is_null()),
        "deadline returns the tip, got {body}"
    );
    assert!(
        elapsed >= Duration::from_millis(100),
        "waitforblock returned before its deadline: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "waitforblock slept past a short deadline: {elapsed:?}"
    );
    let addr = tcp_addr(&handle);
    let auth = handle.auth.clone();
    let waiter = tokio::spawn(async move {
        post_rpc(
            addr,
            &auth,
            "waitforblock",
            serde_json::json!([missing, 60_000]),
        )
        .await
    });
    timeout(Duration::from_secs(2), async {
        loop {
            let info = post_rpc(addr, &handle.auth, "getrpcinfo", serde_json::json!([]))
                .await
                .unwrap();
            if info["result"]["active_commands"]
                .as_array()
                .unwrap()
                .iter()
                .any(|cmd| cmd["method"] == "waitforblock")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("long-poll starts");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "read timeout interrupted a complete RPC request"
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();
    let reply = timeout(Duration::from_secs(2), waiter)
        .await
        .expect("long-poll deadline returns")
        .unwrap()
        .unwrap();
    assert_eq!(reply["result"]["height"], 0, "{reply}");
    assert!(reply["error"].is_null(), "{reply}");
    published_tip_wakes_waitfornewblock(&handle, &hub).await;
    handle.shutdown().await;
}

/// The tip, not the deadline, ends the wait: the deadline is a minute out.
async fn published_tip_wakes_waitfornewblock(
    handle: &RpcHandle,
    hub: &Arc<rbitcoin_net::ChainHub>,
) {
    let addr = tcp_addr(handle);
    let auth = handle.auth.clone();
    let waiter = tokio::spawn(async move {
        post_rpc(addr, &auth, "waitfornewblock", serde_json::json!([60_000])).await
    });
    timeout(Duration::from_secs(2), async {
        loop {
            let info = post_rpc(addr, &handle.auth, "getrpcinfo", serde_json::json!([]))
                .await
                .unwrap();
            if info["result"]["active_commands"]
                .as_array()
                .unwrap()
                .iter()
                .any(|cmd| cmd["method"] == "waitfornewblock")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("waitfornewblock parks before the tip");
    hub.mine(1, op_true_script(), Vec::new())
        .expect("publish a tip");
    let body = timeout(Duration::from_secs(10), waiter)
        .await
        .expect("published tip wakes waitfornewblock before its deadline")
        .unwrap()
        .unwrap();
    assert!(body["result"]["height"].as_u64().unwrap() >= 1, "{body}");
}

/// A node whose tip has already moved past the hash its caller last saw, which
/// is the state Core's `current_tip` argument exists for: the caller names the
/// block it has seen, so a block that landed while it was reacting still ends
/// the wait instead of being absorbed into the baseline.
struct StaleTip {
    _dir: rbitcoin_store::testutil::TempDir,
    handle: RpcHandle,
    /// The tip before the block was published: what the caller last saw.
    last_seen: String,
    /// The tip now.
    tip: String,
}

/// Regtest, genesis published, then one block on top.
async fn stale_tip_node(label: &str) -> StaleTip {
    let dir = rbitcoin_store::testutil::TempDir::labeled(label).expect("dir");
    let hub = open_regtest_hub(&dir.join("store"));
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let query = Arc::clone(&hub.query);
    let handle = start_rpc(
        regtest_rpc(dir.path()),
        query,
        None,
        None,
        None,
        Some(Arc::clone(&hub)),
        None,
    )
    .await
    .unwrap();
    let last_seen = tip_hash(&handle).await;
    hub.mine(1, op_true_script(), Vec::new())
        .expect("publish a tip");
    let tip = tip_hash(&handle).await;
    StaleTip {
        _dir: dir,
        handle,
        last_seen,
        tip,
    }
}

async fn tip_hash(handle: &RpcHandle) -> String {
    let reply = post_rpc(
        tcp_addr(handle),
        &handle.auth,
        "getbestblockhash",
        serde_json::json!([]),
    )
    .await
    .expect("getbestblockhash");
    reply["result"].as_str().expect("tip hash").to_string()
}

#[tokio::test]
async fn waitfornewblock_current_tip_cases() {
    let node = stale_tip_node("rpc-wait-ct").await;
    let addr = tcp_addr(&node.handle);
    for (label, params) in [
        (
            "positional stale",
            serde_json::json!([2_000, &node.last_seen]),
        ),
        (
            "named stale",
            serde_json::json!({"timeout": 2_000, "current_tip": &node.last_seen}),
        ),
        ("unknown hash", serde_json::json!([2_000, "11".repeat(32)])),
    ] {
        let start = Instant::now();
        let reply = post_rpc(addr, &node.handle.auth, "waitfornewblock", params)
            .await
            .expect(label);
        assert!(reply["error"].is_null(), "{label}: {reply}");
        assert_eq!(reply["result"]["hash"], node.tip, "{label}: {reply}");
        assert_eq!(reply["result"]["height"], 1, "{label}: {reply}");
        assert!(
            start.elapsed() < Duration::from_millis(1_000),
            "{label} slept {:?}",
            start.elapsed()
        );
    }

    // Uppercase hash naming the current tip still parks until deadline.
    let auth = node.handle.auth.clone();
    let want = node.tip.clone();
    let waiter = tokio::spawn(async move {
        post_rpc(
            addr,
            &auth,
            "waitfornewblock",
            serde_json::json!([60_000, want.to_uppercase()]),
        )
        .await
    });
    timeout(Duration::from_secs(2), async {
        loop {
            let info = post_rpc(addr, &node.handle.auth, "getrpcinfo", serde_json::json!([]))
                .await
                .unwrap();
            if info["result"]["active_commands"]
                .as_array()
                .unwrap()
                .iter()
                .any(|cmd| cmd["method"] == "waitfornewblock")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("an uppercase current_tip naming the tip parks the wait");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "an uppercase current_tip naming the tip returned before the deadline"
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    let reply = timeout(Duration::from_secs(2), waiter)
        .await
        .expect("the deadline returns the tip")
        .unwrap()
        .unwrap();
    assert!(reply["error"].is_null(), "{reply}");
    assert_eq!(reply["result"]["hash"], node.tip, "{reply}");
    node.handle.shutdown().await;
}

/// A 401 closes its connection, so an unauthenticated client does not keep
/// a connection slot with keep-alive.
#[tokio::test]
async fn unauthorized_reply_closes_the_connection() {
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("dir");
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let handle = start_rpc(
        regtest_rpc(dir.path()),
        Arc::new(q),
        None,
        None,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let request = br#"{"jsonrpc":"1.0","id":1,"method":"uptime"}"#;
    let mut denied = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    denied
        .write_all(
            format!(
                "POST / HTTP/1.1\r\nHost: rpc\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                request.len(),
                std::str::from_utf8(request).unwrap()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut reply = Vec::new();
    timeout(Duration::from_secs(5), denied.read_to_end(&mut reply))
        .await
        .expect("a 401 closes the connection")
        .unwrap();
    let reply = String::from_utf8_lossy(&reply);
    assert!(reply.starts_with("HTTP/1.1 401"), "{reply}");
    handle.shutdown().await;
}

fn spawn_duplex_http(
    buf_cap: usize,
    body_len: usize,
    stall: Duration,
    min_drain_rate: u64,
) -> (
    tokio::io::DuplexStream,
    tokio::task::JoinHandle<()>,
    tokio::sync::watch::Sender<()>,
) {
    let (server, client) = tokio::io::duplex(buf_cap);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(());
    let app = axum::Router::new().route(
        "/",
        axum::routing::get(move || async move { vec![0u8; body_len] }),
    );
    let task = tokio::spawn(serve_rpc_connection(
        server,
        app,
        stall,
        min_drain_rate,
        stop_rx,
    ));
    (client, task, stop_tx)
}

async fn read_http_response<S: tokio::io::AsyncRead + Unpin>(stream: &mut S, body: usize) -> usize {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        let n = timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("response headers")
            .unwrap();
        assert!(n > 0, "connection closed before the response headers");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]);
    let len: usize = head
        .lines()
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| val.trim().parse().expect("content-length number"))
        })
        .expect("content-length");
    assert_eq!(len, body, "unexpected content-length");
    while buf.len() < head_end + len {
        let n = timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("response body")
            .unwrap();
        assert!(n > 0, "connection closed before the whole body");
        buf.extend_from_slice(&chunk[..n]);
    }
    assert_eq!(buf.len(), head_end + len, "extra bytes after the body");
    len
}

/// Shared HTTP/1 response write budget behavior under paused Tokio timers:
/// an unread reply hits the write deadline, a stall followed by reading
/// resets it, trickle below `min_drain_rate` is cut while a lower floor
/// survives, and keep-alive restarts the stall budget on each response.
#[tokio::test(start_paused = true)]
async fn response_write_reset_trickle_and_keep_alive() {
    // 0. A write that makes no progress starts answering 200 and hits the stall deadline.
    let stall = Duration::from_millis(50);
    let (mut client, server_task, _stop_tx) = spawn_duplex_http(64, 64 * 1024, stall, 1 << 20);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: rpc\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut head = [0u8; 12];
    client.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"HTTP/1.1 200", "the reply started");
    let started = tokio::time::Instant::now();
    timeout(Duration::from_secs(2), server_task)
        .await
        .expect("a response write that made no progress held the connection")
        .expect("the server task did not panic");
    assert!(
        started.elapsed() >= stall,
        "unread reply closed before the stall deadline: {:?}",
        started.elapsed()
    );
    drop((client, _stop_tx));

    // 1. Stall followed by reading resets the write deadline and delivers the full body.
    const RESET_BODY: usize = 64 * 1024;
    let (mut client, server_task, _stop_tx) =
        spawn_duplex_http(128, RESET_BODY, Duration::from_millis(500), 16 * 1024);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: rpc\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let reader = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            match client.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }
        buf
    });
    let buf = timeout(Duration::from_secs(5), reader)
        .await
        .expect("reader")
        .expect("read task");
    timeout(Duration::from_secs(5), server_task)
        .await
        .expect("a write that made progress still hit the first stall's deadline")
        .expect("the server task did not panic");
    let head_end = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("response headers")
        + 4;
    assert_eq!(
        buf.len() - head_end,
        RESET_BODY,
        "the response body was truncated after a stall"
    );

    // 2. Reader draining below `min_drain_rate` is cut; slower floor delivers the full body.
    const TRICKLE_BODY: usize = 16 * 1024;
    async fn run_trickle(min_drain_rate: u64) -> Vec<u8> {
        let (mut client, server_task, _stop_tx) = spawn_duplex_http(
            128,
            TRICKLE_BODY,
            Duration::from_millis(200),
            min_drain_rate,
        );
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: rpc\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let reader = tokio::spawn(async move {
            let mut buf = Vec::new();
            let mut chunk = [0u8; 64];
            loop {
                match client.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&chunk[..n]);
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            }
            buf
        });
        let buf = timeout(Duration::from_secs(10), reader)
            .await
            .expect("reader")
            .expect("read task");
        timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server task hung for min_drain_rate")
            .expect("the server task did not panic");
        buf
    }
    let cut = run_trickle(64 * 1024).await;
    let cut_head_end = cut
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("cut response headers")
        + 4;
    let cut_body = cut.len() - cut_head_end;
    assert!(
        cut_body > 0 && cut_body < TRICKLE_BODY,
        "the trickled response was not cut mid-way: {cut_body} bytes"
    );
    let full = run_trickle(4 * 1024).await;
    let full_head_end = full
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("full response headers")
        + 4;
    assert_eq!(
        full.len() - full_head_end,
        TRICKLE_BODY,
        "the slower-floor response was truncated"
    );

    // 3. Keep-alive restarts the stall budget on each response.
    const KA_BODY: usize = 128 * 1024;
    let (mut client, server_task, _stop_tx) =
        spawn_duplex_http(64, KA_BODY, Duration::from_millis(500), 1 << 30);
    for _ in 0..3 {
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: rpc\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(read_http_response(&mut client, KA_BODY).await, KA_BODY);
    }
    client.shutdown().await.unwrap();
    timeout(Duration::from_secs(5), server_task)
        .await
        .expect("a keep-alive connection was cut by an earlier response's stall")
        .expect("the server task did not panic");
}

#[tokio::test]
async fn stalled_rpc_connections_expire_and_free_capacity() {
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("dir");
    let hub = open_regtest_hub(&dir.join("store"));
    hub.ensure_genesis().unwrap();
    let query = Arc::clone(&hub.query);
    let socket_path = cfg!(unix).then(|| dir.join("rpc.sock"));
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = socket_path.clone();
    cfg.rest = true;
    let handle = start_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
        .await
        .unwrap();
    let addr = tcp_addr(&handle);
    let request = br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#;
    let keepalive = format!(
        "POST / HTTP/1.1\r\nHost: rpc\r\nAuthorization: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        auth_header(&handle.auth), request.len(), std::str::from_utf8(request).unwrap()
    );
    let mut held = Vec::with_capacity(RPC_MAX_CONNECTIONS);
    for i in 0..RPC_MAX_CONNECTIONS {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let prefix = match i % 4 {
            0 => String::new(),
            1 => "POST / HTTP/1.1\r\nHost:".into(),
            2 => format!(
                "POST / HTTP/1.1\r\nHost: rpc\r\nAuthorization: {}\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{{",
                auth_header(&handle.auth)
            ),
            _ => "POST /rest/getutxos.json HTTP/1.1\r\nHost: rpc\r\nContent-Length: 100\r\n\r\n{".into(),
        };
        stream.write_all(prefix.as_bytes()).await.unwrap();
        if i == 0 {
            stream.write_all(keepalive.as_bytes()).await.unwrap();
            read_keepalive_reply(&mut stream).await;
        }
        held.push(stream);
    }
    let mut extra = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 8];
    let read = timeout(Duration::from_secs(2), extra.read(&mut buf)).await;
    assert!(
        matches!(read, Ok(Ok(0)) | Ok(Err(_))),
        "an accept past the cap must be dropped, got {read:?}"
    );
    drop(extra);
    // Every TCP slot is held. The unix socket has its own and still answers.
    #[cfg(unix)]
    {
        let mut socket = tokio::net::UnixStream::connect(socket_path.as_ref().unwrap())
            .await
            .unwrap();
        socket
            .write_all(
                format!(
                    "POST / HTTP/1.1\r\nHost: rpc\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                    request.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(request).await.unwrap();
        timeout(Duration::from_secs(5), read_keepalive_reply(&mut socket))
            .await
            .expect("the unix socket answers while TCP is full");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    for (i, stream) in held.iter_mut().enumerate() {
        let mut response = Vec::new();
        timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
            .await
            .unwrap_or_else(|_| panic!("stalled connection {i} did not expire"))
            .expect("expired connection closes cleanly");
        if i % 4 >= 2 {
            assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 408"));
        }
    }
    let (st, body) = post_raw(
        addr,
        &handle.auth,
        br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
    )
    .await;
    assert_eq!(st, 200, "{body:?}");
    #[cfg(unix)]
    {
        let mut socket = tokio::net::UnixStream::connect(socket_path.unwrap())
            .await
            .unwrap();
        socket.write_all(format!(
            "POST / HTTP/1.1\r\nHost: rpc\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            request.len()
        ).as_bytes()).await.unwrap();
        socket.write_all(request).await.unwrap();
        read_keepalive_reply(&mut socket).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        let read = timeout(Duration::from_secs(2), socket.read(&mut buf))
            .await
            .expect("unix keep-alive expires")
            .unwrap();
        assert_eq!(read, 0);
    }
    handle.shutdown().await;
}

#[test]
fn waitfor_does_not_hold_the_blocking_pool() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
            let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-pool").expect("dir");
        let hub = open_regtest_hub(&dir.join("store"));
        hub.ensure_genesis().unwrap();
        let query = Arc::clone(&hub.query);
        let cfg = regtest_rpc(dir.path());
        let handle = start_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
            .await
            .unwrap();
            let addr = tcp_addr(&handle);
        let auth = handle.auth.clone();
        let waiter = tokio::spawn(async move {
            let body = serde_json::json!({
                "jsonrpc": "1.0",
                "id": "w",
                "method": "waitforblock",
                "params": {
                    "blockhash": "00".repeat(32),
                    "timeout": 2000
                }
            })
            .to_string();
            let req = format!(
                "POST / HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                auth.token,
                body.len()
            );
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            let _ = stream.read_to_end(&mut buf).await;
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let parked = handle
                .active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .snapshot()
                .iter()
                .any(|(method, _)| method == "waitforblock");
            if parked {
                break;
            }
            assert!(
                !waiter.is_finished() && Instant::now() < deadline,
                "waitforblock never reached the server"
            );
            tokio::task::yield_now().await;
        }
        let t0 = Instant::now();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(400),
            "named waitforblock held the blocking pool for {:?}",
            t0.elapsed()
        );
        assert!(
            !waiter.is_finished(),
            "named waitforblock returned before the pool probe"
        );
        waiter.abort();
        handle.shutdown().await;
    });
}

#[cfg(unix)]
#[tokio::test]
async fn received_tip_wait_is_local_to_a_listener_and_ends_on_disconnect() {
    use tokio::io::AsyncWriteExt;

    let dir = rbitcoin_store::testutil::TempDir::for_socket().unwrap();
    let (ctx, _store) = http_wait_ctx();
    let hub = &ctx.chain;
    hub.enable_rpc_wait_received_blocks();
    let readers = hub.register_ibd_tip_readers().unwrap();
    let socket = dir.join("rpc.sock");
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = Some(socket.clone());
    cfg.work_queue = Some(1);
    let handle = start_rpc(
        cfg,
        Arc::clone(&hub.query),
        None,
        None,
        None,
        Some(Arc::clone(hub)),
        None,
    )
    .await
    .unwrap();
    let addr = tcp_addr(&handle);
    let count = br#"{"jsonrpc":"2.0","method":"getblockcount","id":1}"#;
    let token = &handle.auth.token;
    let request = format!(
        "POST / HTTP/1.1\r\nHost: rpc\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\n\r\n",
        count.len()
    );
    let deadline = Duration::from_secs(5);
    let mut tcp = connect_tcp(addr).await;
    tcp.write_all(request.as_bytes()).await.unwrap();
    tcp.write_all(count).await.unwrap();
    timeout(deadline, readers.requested()).await.unwrap();

    let local = tokio::net::UnixStream::connect(socket).await.unwrap();
    let unix = tokio::spawn(async move { post_authed(local, "", count).await });
    timeout(deadline, readers.requested())
        .await
        .expect("Unix read can park beside TCP");
    drop(tcp);
    timeout(deadline, async {
        while handle.active.lock().unwrap().cmds.len() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("disconnected TCP read released its slot");
    assert!(!unix.is_finished());
    let replacement = connect_tcp(addr).await;
    let token = token.clone();
    let retry = tokio::spawn(async move { post_authed(replacement, &token, count).await });
    timeout(deadline, readers.requested())
        .await
        .expect("new TCP read can park");
    readers.finish();
    for task in [unix, retry] {
        let reply = timeout(deadline, task).await.unwrap().unwrap();
        assert_eq!(http_status(&reply), 200);
        assert_eq!(http_json(&reply)["result"], 0);
    }
    handle.shutdown().await;
}

#[tokio::test]
async fn received_tip_wait_fail_closed_and_concurrent_clients() {
    use serde_json::json;

    // 1. Fails closed without a published tip; recovers once seeded.
    {
        let (ctx, _dir) = http_wait_ctx();
        let hub = &ctx.chain;
        hub.enable_rpc_wait_received_blocks();
        hub.mine(1, op_true_script(), vec![]).unwrap();
        ctx.query.clear_published_tip();
        assert_eq!(ctx.query.tip_height().unwrap().0, 1);
        let methods = ["getblockcount", "getbestblockhash"];
        let batch = json!([
            {"jsonrpc":"2.0", "method":methods[0], "id":1},
            {"jsonrpc":"2.0", "method":methods[1], "id":2},
            {"jsonrpc":"2.0", "method":"uptime", "id":3},
        ]);
        let (_, replies) = post_rpc_json_body(&gbt_app(Arc::clone(&ctx)), &batch).await;
        for (i, method) in methods.iter().enumerate() {
            assert_eq!(replies[i]["error"]["code"], -1, "{replies}");
            assert!(replies[i].get("result").is_none());
            let err = rbitcoin_rpc::methods::dispatch(&ctx, method, vec![]).unwrap_err();
            assert_eq!(err["code"], -1);
        }
        assert!(replies[2]["result"].is_number());
        ctx.query.seed_published_tip().unwrap();
        assert_eq!(
            rbitcoin_rpc::methods::dispatch(&ctx, methods[0], vec![]).unwrap(),
            1
        );
    }

    // 2. Allows concurrent waiting clients on one listener without holding work_queue.
    {
        let (ctx, _dir, readers) = http_wait_readers();
        let mut app = gbt_app(Arc::clone(&ctx));
        app.work_queue = Arc::new(Semaphore::new(1));
        let deadline = Duration::from_secs(5);
        let mut tasks = Vec::new();
        for method in ["getblockcount", "getbestblockhash", "getblockcount"] {
            let req = json!({"jsonrpc":"2.0", "method":method, "id":1});
            let mut read = tokio::spawn(rpc_post(
                State(app.clone()),
                axum::extract::Request::new(Body::from(req.to_string())),
            ));
            tokio::select! {
                res = &mut read => panic!("read completed before IBD was idle: {}", res.unwrap().status()),
                res = timeout(deadline, readers.requested()) => res.unwrap(),
            }
            tasks.push(read);
        }
        assert_eq!(app.work_queue.available_permits(), 1);
        readers.release_if_idle(|| true);
        for task in tasks {
            assert_eq!(
                timeout(deadline, task).await.unwrap().unwrap().status(),
                StatusCode::OK
            );
        }
        readers.finish();
    }

    // 3. Does not serialize concurrent reads after IBD finishes.
    {
        let (ctx, _dir) = http_wait_ctx();
        let hub = &ctx.chain;
        hub.enable_rpc_wait_received_blocks();
        hub.register_ibd_tip_readers().unwrap().finish();
        let app = gbt_app(Arc::clone(&ctx));
        let post = || {
            rpc_post(
                State(app.clone()),
                axum::extract::Request::new(Body::from(
                    r#"{"jsonrpc":"2.0","method":"getblockcount","id":1}"#,
                )),
            )
        };
        let held = rbitcoin_net::tip_accept::default_lane().enter_job();
        let a = tokio::spawn(post());
        let b = tokio::spawn(post());
        let deadline = Duration::from_secs(5);
        timeout(deadline, async {
            while ctx.active.lock().unwrap().cmds.len() != 2 {
                assert!(
                    !a.is_finished() && !b.is_finished(),
                    "a concurrent tip read was refused"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(held);
        for task in [a, b] {
            assert_eq!(
                timeout(deadline, task).await.unwrap().unwrap().status(),
                StatusCode::OK
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn received_tip_wait_deadline_includes_sampling_and_readmission() {
    use tokio::time::{advance, timeout};

    for stall in ["tip-accept", "work", "store"] {
        let (ctx, _dir, readers) = http_wait_readers();
        ctx.query.set_api_read_budget(1);
        let budget = ctx.query.api_read_budget();
        let mut app = gbt_app(Arc::clone(&ctx));
        app.work_queue = Arc::new(Semaphore::new(1));
        let method = if stall == "store" {
            "getbestblockhash"
        } else {
            "getblockcount"
        };
        let req = serde_json::json!({"jsonrpc":"2.0", "method":method, "id":7});
        let task = tokio::spawn(rpc_post(
            State(app.clone()),
            axum::extract::Request::new(Body::from(req.to_string())),
        ));
        timeout(Duration::from_secs(5), readers.requested())
            .await
            .unwrap();

        // Spend most of the request budget in IBD. A fresh timeout at each
        // later stage would allow this request to outlive its deadline.
        advance(Duration::from_secs(100)).await;
        let lane =
            (stall == "tip-accept").then(|| rbitcoin_net::tip_accept::default_lane().enter_job());
        let work = (stall == "work").then(|| app.work_queue.try_acquire().unwrap());
        let disk = if stall == "store" {
            Some(budget.acquire(rbitcoin_query::ApiSurface::Rpc).await)
        } else {
            None
        };
        readers.finish();
        // Other tests can briefly hold the process-wide lane. Let it drain
        // on real time before advancing to the admission deadline.
        tokio::time::resume();
        if stall == "store" {
            wait_for_store_budget(&ctx).await;
        } else if stall == "work" {
            wait_for_active_call(&ctx.active, method, false).await;
        } else {
            tokio::task::yield_now().await;
            assert_eq!(
                app.received_tip_waits.available_permits(),
                RPC_MAX_CONNECTIONS
            );
        }
        tokio::time::pause();
        assert!(!task.is_finished(), "premature completion at {stall}");
        advance(Duration::from_secs(21)).await;
        let response = timeout(Duration::from_secs(1), task)
            .await
            .unwrap_or_else(|_| panic!("tip read exceeded deadline at {stall}"))
            .unwrap();
        drop((lane, work, disk));
        let reply = resp_json(response, 8192).await;
        assert_eq!(reply["id"], 7);
        assert_eq!(reply["error"]["code"], -1);
        assert_eq!(
            reply["error"]["message"],
            "waiting for received blocks: timeout"
        );
        assert!(ctx.active.lock().unwrap().cmds.is_empty());
        assert_eq!(app.work_queue.available_permits(), 1);
    }
}

#[tokio::test]
async fn received_tip_wait_preserves_snapshot_across_work_and_store_admission() {
    let (ctx, _dir) = http_wait_ctx();
    let hub = &ctx.chain;
    let old_tip = hub.mine(1, op_true_script(), vec![]).unwrap()[0];
    hub.enable_rpc_wait_received_blocks();
    ctx.query.set_api_read_budget(1);
    let budget = ctx.query.api_read_budget();
    let disk = budget.acquire(rbitcoin_query::ApiSurface::Rpc).await;
    let mut app = gbt_app(Arc::clone(&ctx));
    app.work_queue = Arc::new(Semaphore::new(2));
    let post = |method| {
        let request = serde_json::json!({"jsonrpc":"2.0", "method":method, "id":1});
        tokio::spawn(rpc_post(
            State(app.clone()),
            axum::extract::Request::new(Body::from(request.to_string())),
        ))
    };
    let deadline = Duration::from_secs(5);
    let best = post("getbestblockhash");
    wait_for_store_budget(&ctx).await;

    // The count needs no disk permit. Hold its work slot while it is parked
    // at the coordinator, then let it finish observing the stable tip.
    let readers = hub.register_ibd_tip_readers().unwrap();
    let count = post("getblockcount");
    timeout(deadline, readers.requested()).await.unwrap();
    let work = app.work_queue.try_acquire().unwrap();
    readers.finish();
    wait_for_active_call(&ctx.active, "getblockcount", false).await;
    assert!(!best.is_finished() && !count.is_finished());

    // Between disconnecting the old branch and connecting its replacement,
    // the published tip is the fork point. Neither call may expose it.
    let _reorg = rbitcoin_net::tip_accept::default_lane().enter_job();
    ctx.query.disconnect_tip().unwrap();
    assert_eq!(ctx.query.tip_height().unwrap().0, 0);
    drop(disk);
    drop(work);
    let mut results = Vec::new();
    for request in [best, count] {
        let response = timeout(deadline, request).await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let reply = resp_json(response, 8192).await;
        results.push(reply["result"].clone());
    }
    assert_eq!(
        results,
        [serde_json::json!(old_tip.to_string()), serde_json::json!(1)]
    );
}

#[tokio::test]
async fn received_tip_wait_leaves_one_slot_rpc_queue_and_store_budget_available() {
    use serde_json::json;

    let (ctx, _dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(1);
    let hub = &ctx.chain;
    hub.enable_rpc_wait_received_blocks();
    let mut app = gbt_app(Arc::clone(&ctx));
    app.work_queue = Arc::new(Semaphore::new(1));
    // Fill all but the last listener slot. The parked call takes the last one.
    let _others = app
        .received_tip_waits
        .try_acquire_many((RPC_MAX_CONNECTIONS - 1) as u32)
        .unwrap();
    let post = |req: serde_json::Value| {
        rpc_post(
            State(app.clone()),
            axum::extract::Request::new(Body::from(req.to_string())),
        )
    };
    let count = json!({"jsonrpc":"2.0", "method":"getblockcount", "id":1});
    let best = json!({"jsonrpc":"2.0", "method":"getbestblockhash", "id":2});
    let info = json!({"jsonrpc":"2.0", "method":"getrpcinfo", "id":3});
    let batch = json!([info, best, count]);
    let deadline = Duration::from_secs(5);
    for req in [count.clone(), batch] {
        let readers = hub.register_ibd_tip_readers().unwrap();
        let full = app.work_queue.try_acquire().unwrap();
        assert_eq!(
            timeout(deadline, post(req.clone())).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(full);
        let read = tokio::spawn(post(req.clone()));
        timeout(deadline, readers.requested()).await.unwrap();
        let admin = timeout(deadline, post(info.clone())).await.unwrap();
        assert_eq!(
            admin.status(),
            StatusCode::OK,
            "parked read blocked getrpcinfo"
        );
        assert_eq!(ctx.query.api_read_budget().available(), 1);
        assert_eq!(
            timeout(deadline, post(count.clone()))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "concurrent waits must be bounded"
        );
        assert!(!read.is_finished());
        readers.release_if_idle(|| true);
        if req.is_array() {
            timeout(deadline, readers.requested()).await.unwrap();
            readers.release_if_idle(|| true);
        }
        let response = timeout(deadline, read).await.unwrap().unwrap();
        readers.finish();
        assert_eq!(response.status(), StatusCode::OK);
        let reply = resp_json(response, 8192).await;
        if req.is_array() {
            assert_eq!(reply[0]["id"], 3);
            assert_eq!(reply[1]["id"], 2);
            assert_eq!(reply[1]["result"].as_str().unwrap().len(), 64);
            assert_eq!(reply[2]["result"], 0);
        } else {
            assert_eq!(reply["result"], 0);
        }
    }
}

#[tokio::test]
async fn received_tip_wait_batch_busy_errors_and_notifications() {
    use serde_json::json;
    let deadline = Duration::from_secs(5);

    // 1. Busy listener refuses only the contended batch items; notifications stay 204.
    {
        let (ctx, _dir, readers) = http_wait_readers();
        let mut app = gbt_app(Arc::clone(&ctx));
        app.work_queue = Arc::new(Semaphore::new(1));
        let _others = app
            .received_tip_waits
            .try_acquire_many((RPC_MAX_CONNECTIONS - 1) as u32)
            .unwrap();
        let post = |req: serde_json::Value| {
            rpc_post(
                State(app.clone()),
                axum::extract::Request::new(Body::from(req.to_string())),
            )
        };
        let count = json!({"jsonrpc":"2.0", "method":"getblockcount", "id":1});
        let best = json!({"jsonrpc":"2.0", "method":"getbestblockhash", "id":2});
        let notify = json!({"jsonrpc":"2.0", "method":"getblockcount"});
        let admin = json!({"jsonrpc":"2.0", "method":"getrpcinfo", "id":3});
        let parked = tokio::spawn(post(count.clone()));
        timeout(deadline, readers.requested()).await.unwrap();

        let batch =
            json!([count, admin, notify, best, {"jsonrpc":"2.0", "method":"uptime", "id":4}]);
        let (st, reply) = timeout(deadline, post_rpc_json_body(&app, &batch))
            .await
            .unwrap();
        assert_eq!(st, StatusCode::OK);
        assert_eq!(reply.as_array().unwrap().len(), 4);
        assert_eq!(reply[0]["id"], 1);
        assert_eq!(reply[0]["error"]["code"], -32603);
        assert!(reply[1]["result"]["active_commands"].is_array());
        assert_eq!(reply[2]["id"], 2);
        assert_eq!(reply[2]["error"]["code"], -32603);
        assert!(reply[3]["result"].is_number());
        let silent = timeout(deadline, post(json!([notify]))).await.unwrap();
        assert_eq!(silent.status(), StatusCode::NO_CONTENT);
        assert!(!parked.is_finished());
        readers.finish();
        assert_eq!(parked.await.unwrap().status(), StatusCode::OK);
    }

    // 2. Aborted wait preserves batch parameter errors, notifications, and unaffected siblings.
    {
        let (ctx, _dir, readers) = http_wait_readers();
        let batch = json!([
            {"jsonrpc":"2.0", "method":"getblockcount", "params":{"unknown":true}, "id":1},
            {"jsonrpc":"2.0", "method":"getbestblockhash", "id":2},
            {"jsonrpc":"2.0", "method":"getblockcount"},
            {"jsonrpc":"2.0", "method":"getblockcount", "params":1},
            {"jsonrpc":"2.0", "method":"uptime", "id":3}
        ]);
        let app = gbt_app(Arc::clone(&ctx));
        let read = tokio::spawn(async move { post_rpc_json_body(&app, &batch).await });
        timeout(deadline, readers.requested()).await.unwrap();
        drop(readers);
        let (st, reply) = timeout(deadline, read).await.unwrap().unwrap();
        assert_eq!(st, StatusCode::OK);
        assert_eq!(reply.as_array().unwrap().len(), 4);
        assert_eq!(reply[0]["error"]["code"], -8);
        assert_eq!(reply[1]["id"], 2);
        assert_eq!(reply[1]["error"]["code"], -1);
        assert_eq!(reply[2]["id"], serde_json::Value::Null);
        assert_eq!(reply[2]["error"]["code"], -32600);
        assert_eq!(reply[3]["id"], 3);
        assert!(reply[3]["result"].is_number());
    }
}

#[tokio::test]
async fn long_poll_does_not_hold_the_work_queue() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-queue").expect("dir");
    let hub = open_regtest_hub(&dir.join("store"));
    hub.ensure_genesis().unwrap();
    let query = Arc::clone(&hub.query);
    let mut cfg = regtest_rpc(dir.path());
    cfg.work_queue = Some(1);
    let handle = start_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
        .await
        .unwrap();
    let addr = tcp_addr(&handle);
    let auth = handle.auth.clone();
    let waiter = tokio::spawn(async move {
        let body = serde_json::json!({
            "jsonrpc": "1.0",
            "id": "w",
            "method": "waitfornewblock",
            "params": [5_000]
        })
        .to_string();
        post_raw(addr, &auth, body.as_bytes()).await
    });
    let mut idle = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut stalled = tokio::net::TcpStream::connect(addr).await.unwrap();
    stalled.write_all(format!(
        "POST / HTTP/1.1\r\nHost: rpc\r\nAuthorization: {}\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{{",
        auth_header(&handle.auth)
    ).as_bytes()).await.unwrap();
    // Not a getrpcinfo probe: it would take the one work-queue slot and
    // could turn the waiter away with a 503.
    wait_for_active_call(&handle.active, "waitfornewblock", true).await;
    let (st, body) = timeout(
        Duration::from_secs(2),
        post_raw(
            tcp_addr(&handle),
            &handle.auth,
            br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
        ),
    )
    .await
    .expect("getblockcount while a long-poll is in flight");
    assert_eq!(st, 200, "{body:?}");
    assert_eq!(body.expect("json")["result"], 0);
    assert!(
        !waiter.is_finished(),
        "waitfornewblock returned before the queue probe"
    );
    timeout(Duration::from_millis(500), handle.shutdown())
        .await
        .expect("closing the listener must not await the long-poll deadline");
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    let mut buf = [0; 1];
    assert_eq!(
        timeout(Duration::from_millis(500), idle.read(&mut buf))
            .await
            .expect("idle connection closes during shutdown")
            .unwrap(),
        0
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    let (st, body) = timeout(Duration::from_secs(2), waiter)
        .await
        .expect("in-flight reply finishes after listener shutdown")
        .expect("client receives a complete HTTP response");
    assert_eq!(st, 200, "{body:?}");
    assert_eq!(body.expect("long-poll tip")["result"]["height"], 0);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(25)).await;
    tokio::time::resume();
    let mut response = String::new();
    timeout(
        Duration::from_secs(2),
        stalled.read_to_string(&mut response),
    )
    .await
    .expect("stalled body still expires during shutdown")
    .unwrap();
    assert!(response.starts_with("HTTP/1.1 408"), "{response}");
}

/// Work queue occupancy: one batch POST counts as one occupancy, and an empty
/// work queue returns HTTP 503 (`Work queue depth exceeded\n`) for ordinary
/// reads, store reads, and long-polls without waiting on a zero store budget.
#[tokio::test]
async fn rpc_work_queue_batch_occupancy_and_empty_503() {
    {
        let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wq").expect("temp dir");
        let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
        let mut cfg = regtest_rpc(dir.path());
        cfg.work_queue = Some(1);
        let handle = start_rpc(cfg, q, None, None, None, None, None)
            .await
            .unwrap();
        let (st, body) = post_raw(
            tcp_addr(&handle),
            &handle.auth,
            br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
        )
        .await;
        assert_eq!(st, 200, "{body:?}");
        assert_eq!(body.unwrap()["result"], 0);

        let batch = serde_json::json!([
            {"jsonrpc":"1.0","id":1,"method":"getblockcount"},
            {"jsonrpc":"1.0","id":2,"method":"getblockcount"}
        ]);
        let (st, body) = post_raw(
            tcp_addr(&handle),
            &handle.auth,
            batch.to_string().as_bytes(),
        )
        .await;
        assert_eq!(
            st, 200,
            "one POST is one occupancy even with 2 methods: {body:?}"
        );
        assert_eq!(body.as_ref().and_then(|v| v.as_array()).unwrap().len(), 2);
        handle.shutdown().await;
    }

    {
        let (ctx, _dir) = http_wait_ctx();
        ctx.query.set_api_read_budget(0);
        let mut state = gbt_app(ctx);
        state.work_queue = Arc::new(Semaphore::new(0));
        state.require_auth = true;
        for body in [
            &br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#[..],
            &br#"{"jsonrpc":"1.0","id":1,"method":"getbestblockhash"}"#[..],
            &br#"{"jsonrpc":"1.0","id":1,"method":"waitfornewblock","params":[5000]}"#[..],
        ] {
            let (st, bytes) = timeout(Duration::from_secs(2), post_rpc_bytes(&state, body))
                .await
                .expect("503 must not wait on the store budget");
            assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(&bytes[..], b"Work queue depth exceeded\n");
        }
    }
}

fn rest_budget_state(ctx: Arc<rbitcoin_rpc::methods::RpcContext>, budget: usize) -> AppState {
    let mut state = gbt_app(ctx);
    state.work_queue = Arc::new(Semaphore::new(1));
    state.rest_queue = Arc::new(Semaphore::new(4));
    state.rest_reply_bytes = ReplyBytes::new(budget);
    state.rest = true;
    state.require_auth = true;
    state
}

/// Unwritten REST replies hold the byte budget until collected/dropped (503
/// while full), oversized replies wait behind unwritten ones before building,
/// and a queued last frame retains its budget after the `Body` is dropped.
#[tokio::test]
async fn rest_reply_byte_budget_backpressure_and_last_frame_hold() {
    use axum::body::HttpBody as _;
    let (ctx, _dir) = http_wait_ctx();
    let get = |st: AppState| {
        rest_entry(
            State(st),
            axum::http::Request::get("/rest/chaininfo.json")
                .body(Body::empty())
                .expect("request"),
        )
    };

    // 1. Over-budget reply takes all budget, next gets 503, drop restores budget.
    {
        const BUDGET: usize = 16;
        let state = rest_budget_state(Arc::clone(&ctx), BUDGET);
        let rb = state.rest_reply_bytes.clone();
        let held = get(state.clone()).await;
        assert_eq!(held.status(), StatusCode::OK);
        assert_eq!(rb.available(), 0);
        let refused = get(state.clone()).await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(refused.into_body(), 64).await.unwrap();
        assert_eq!(&body[..], b"Work queue depth exceeded\n");
        let body = axum::body::to_bytes(held.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["chain"],
            "regtest"
        );
        drop(body);
        assert_eq!(rb.available(), BUDGET);
        let again = get(state).await;
        assert_eq!(again.status(), StatusCode::OK);
        drop(again);
        assert_eq!(rb.available(), BUDGET);
    }

    // 2. Oversized reply waits for unwritten replies; concurrent request gets 503.
    {
        const BUDGET: usize = 16;
        let state = rest_budget_state(Arc::clone(&ctx), BUDGET);
        let rb = state.rest_reply_bytes.clone();
        let unwritten = rb.body(vec![0]).await.expect("budget free");
        let large = tokio::spawn(get(state.clone()));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while rb.available() > 0 && !large.is_finished() {
            assert!(tokio::time::Instant::now() < deadline, "reply never queued");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!large.is_finished());
        assert_eq!(get(state).await.status(), StatusCode::SERVICE_UNAVAILABLE);
        drop(unwritten);
        let large = large.await.unwrap();
        assert_eq!(large.status(), StatusCode::OK);
        drop(large);
        assert_eq!(rb.available(), BUDGET);
    }

    // 3. Queued last frame holds its bytes even after the Body is dropped.
    {
        const BUDGET: usize = 1 << 20;
        let state = rest_budget_state(Arc::clone(&ctx), BUDGET);
        let rb = state.rest_reply_bytes.clone();
        let reply = get(state).await;
        assert_eq!(reply.status(), StatusCode::OK);
        let mut body = reply.into_body();
        let frame = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
            .await
            .expect("a frame")
            .expect("no error");
        assert!(body.is_end_stream());
        drop(body);
        assert!(
            BUDGET - rb.available() > 0,
            "queued last frame still holds bytes"
        );
        drop(frame);
        assert_eq!(rb.available(), BUDGET);
    }
    // 4. Multi-slice reply goes out in full chunks + tail and keeps bytes while any slice lives.
    {
        let len = 2 * REST_REPLY_CHUNK + 1;
        let budget = ReplyBytes::new(4 * REST_REPLY_CHUNK);
        let total = budget.available();
        let reply: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let mut body = budget.body(reply.clone()).await.expect("budget free");
        assert_eq!(total - budget.available(), len);
        assert_eq!(body.size_hint().exact(), Some(len as u64));
        let mut slices = Vec::new();
        for want in [REST_REPLY_CHUNK, REST_REPLY_CHUNK, 1] {
            let frame = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
                .await
                .expect("a frame")
                .expect("no error");
            let data = frame.into_data().expect("a data frame");
            assert_eq!(data.len(), want);
            slices.push(data);
            let sent: usize = slices.iter().map(|s| s.len()).sum();
            assert_eq!(body.size_hint().exact(), Some((len - sent) as u64));
        }
        assert!(body.is_end_stream());
        assert_eq!(slices.concat(), reply, "slices are the reply in order");
        let kept = slices.swap_remove(1);
        drop(body);
        drop(slices);
        assert_eq!(
            total - budget.available(),
            len,
            "the middle slice holds the reply"
        );
        drop(kept);
        assert_eq!(budget.available(), total);
    }
}

/// A reply whose bytes stay held past the wait is dropped, and the bytes it
/// had already taken go back to the budget.
#[tokio::test(start_paused = true)]
async fn a_reply_that_waits_too_long_is_dropped() {
    let budget = ReplyBytes::new(16);
    let unwritten = budget.body(vec![0; 4]).await.expect("budget free");
    assert!(budget.body(vec![0; 32]).await.is_none(), "waited forever");
    assert_eq!(budget.available(), 12);
    drop(unwritten);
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
    let seen_free = timeout(Duration::from_secs(5), seen_rx)
        .await
        .expect("on_pressure timeout")
        .expect("on_pressure ran");
    assert!(
        !grow.is_finished(),
        "grow must stay pending while other holds 6 permits"
    );
    assert_eq!(
        seen_free, 10,
        "adjust must drop its original 10 permits before calling on_pressure and waiting"
    );
    drop(other);
    let p = timeout(Duration::from_secs(5), grow)
        .await
        .expect("grow timeout")
        .unwrap()
        .expect("grow after other drops");
    assert_eq!(budget.available(), 2);
    drop(p);
    assert_eq!(budget.available(), 16);
}

/// A later long-poll drops the work-queue slot. A slot taken during the wait
/// is waited for, not reported as a queue error. The calls that follow still
/// run. A POST that has not run a call is still 503.
#[tokio::test]
async fn batch_waits_to_retake_the_queue_after_a_long_poll() {
    let (ctx, _dir) = http_wait_ctx();
    let work_queue = Arc::new(Semaphore::new(1));
    let mut state = gbt_app(Arc::clone(&ctx));
    state.work_queue = Arc::clone(&work_queue);
    state.require_auth = true;
    let batch = serde_json::json!([
        {"jsonrpc":"1.0","id":1,"method":"getblockcount"},
        {"jsonrpc":"1.0","id":2,"method":"waitfornewblock","params":[60_000]},
        {"jsonrpc":"1.0","id":3,"method":"getblockcount"}
    ]);
    let waiter = tokio::spawn(async move { post_rpc_json_body(&state, &batch).await });
    wait_for_active_call(&ctx.active, "waitfornewblock", true).await;
    let held = work_queue
        .clone()
        .try_acquire_owned()
        .expect("slot free during the long-poll");
    ctx.chain
        .mine(1, op_true_script(), Vec::new())
        .expect("publish a tip");
    wait_for_active_call(&ctx.active, "waitfornewblock", false).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(
        !waiter.is_finished(),
        "batch must wait for work-queue slot after long-poll"
    );
    drop(held);
    let (st, v) = timeout(Duration::from_secs(5), waiter)
        .await
        .expect("batch finishes after slot is free")
        .expect("rpc task");
    assert_eq!(st, StatusCode::OK);
    let arr = v.as_array().expect("array");
    assert_eq!(arr.len(), 3, "{v}");
    for call in arr {
        assert!(call["error"].is_null() && !call["result"].is_null(), "{v}");
    }
}

/// Both REST and JSON-RPC store reads respect their per-surface ceiling of the
/// shared store-read budget, waiting while at ceiling even with spare permits.
#[tokio::test]
async fn rest_and_rpc_wait_at_their_store_budget_ceilings() {
    use rbitcoin_query::ApiSurface::{Rest, Rpc};

    let (ctx, _dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(2);
    let budget = ctx.query.api_read_budget();
    let mut state = gbt_app(Arc::clone(&ctx));
    state.rest_queue = Arc::new(Semaphore::new(4));
    state.rest = true;

    for surface in [Rest, Rpc] {
        assert_eq!(
            budget.ceil(surface),
            1,
            "{surface:?}: one short of budget 2"
        );
        let hold = budget.acquire(surface).await;
        let st = state.clone();
        let req = tokio::spawn(async move {
            match surface {
                Rest => {
                    rest_entry(
                        State(st),
                        axum::extract::Request::builder()
                            .uri("/rest/chaininfo.json")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                }
                Rpc => {
                    rpc_post(
                        State(st),
                        axum::extract::Request::new(Body::from(
                            br#"{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[0]}"#
                                .as_slice(),
                        )),
                    )
                    .await
                }
                _ => unreachable!(),
            }
        });
        wait_for_store_budget(&ctx).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!req.is_finished(), "{surface:?} read at its ceiling");
        assert_eq!(budget.available(), 1, "the budget has room");
        assert_eq!(budget.waiting(surface), 1);
        drop(hold);
        let resp = timeout(Duration::from_secs(5), req)
            .await
            .expect("surface finishes")
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    ctx.query.set_api_surfaces(&[Rpc, Rest]);
    ctx.query.set_api_read_budget(8);
    let budget = ctx.query.api_read_budget();
    assert_eq!((budget.min(Rest), budget.ceil(Rest)), (4, 7));
}

/// `getblockcount` reads the in-memory tip. It must finish while the only
/// store permit is held, including a batch of calls that also skip the store.
#[tokio::test]
async fn getblockcount_finishes_while_the_store_permit_is_held() {
    let (ctx, _dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(1);
    let budget = ctx.query.api_read_budget();
    let hold = budget.acquire(rbitcoin_query::ApiSurface::Electrum).await;
    let state = gbt_app(Arc::clone(&ctx));
    let one = timeout(
        Duration::from_secs(2),
        rpc_post(
            State(state.clone()),
            axum::extract::Request::new(Body::from(
                br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#.as_slice(),
            )),
        ),
    )
    .await
    .expect("getblockcount waited on a store permit");
    assert_eq!(one.status(), StatusCode::OK);
    let batch = timeout(
        Duration::from_secs(2),
        rpc_post(
            State(state.clone()),
            axum::extract::Request::new(Body::from(
                br#"[{"jsonrpc":"1.0","id":1,"method":"uptime"},{"jsonrpc":"1.0","id":2,"method":"getblockcount"}]"#
                    .as_slice(),
            )),
        ),
    )
    .await
    .expect("store-free batch waited on a store permit");
    assert_eq!(batch.status(), StatusCode::OK);
    let mixed = serde_json::json!([
        {"jsonrpc":"1.0","id":1,"method":"getblockcount"},
        {"jsonrpc":"1.0","id":2,"method":"getbestblockhash"}
    ]);
    let mixed_call = tokio::spawn(async move {
        rpc_post(
            State(state),
            axum::extract::Request::new(Body::from(mixed.to_string())),
        )
        .await
    });
    wait_for_store_budget(&ctx).await;
    assert!(
        !mixed_call.is_finished(),
        "a batch with a store read ran while the only permit was held"
    );
    assert_eq!(budget.available(), 0);
    drop(hold);
    let mixed_response = timeout(Duration::from_secs(2), mixed_call)
        .await
        .expect("mixed batch finishes after the permit")
        .expect("join");
    assert_eq!(mixed_response.status(), StatusCode::OK);
    assert_eq!(budget.available(), 1);
}

/// One store permit: the second read waits on the async task. A parked
/// blocking thread is not what it is waiting on. Releasing the permit lets
/// the request take it while that thread is still parked.
#[test]
fn store_budget_wait_does_not_need_a_pool_thread() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let (ctx, _dir) = http_wait_ctx();
        ctx.query.set_api_read_budget(1);
        let budget = ctx.query.api_read_budget();
        let hold = budget.acquire(rbitcoin_query::ApiSurface::Electrum).await;
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let parked = tokio::task::spawn_blocking(move || {
            let _ = entered_tx.send(());
            let _ = gate_rx.blocking_recv();
        });
        entered_rx.await.expect("the pool thread entered");
        let state = gbt_app(Arc::clone(&ctx));
        let call = tokio::spawn(async move {
            rpc_post(
                State(state),
                axum::extract::Request::new(Body::from(
                    br#"{"jsonrpc":"1.0","id":1,"method":"getbestblockhash"}"#.as_slice(),
                )),
            )
            .await
        });
        wait_for_store_budget(&ctx).await;
        assert!(
            !call.is_finished(),
            "the read ran while the only permit was held"
        );
        assert_eq!(budget.available(), 0);
        drop(hold);
        timeout(Duration::from_secs(2), async {
            while budget.available() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the request took the permit");
        assert_eq!(
            budget.available(),
            0,
            "the request took the permit while the pool thread stayed parked"
        );
        assert!(
            !call.is_finished(),
            "the store read still needs the parked pool thread"
        );
        let _ = gate_tx.send(());
        let response = timeout(Duration::from_secs(2), call)
            .await
            .expect("read finishes once the pool thread is free")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        let _ = parked.await;
    });
}

/// A single or batched long-poll waits without the disk permit, so one HDD
/// slot still serves `getblockcount`.
#[tokio::test]
async fn long_poll_single_and_batched_do_not_hold_the_store_budget() {
    let cases = [
        (
            "single",
            serde_json::json!({
                "jsonrpc": "1.0",
                "id": "w",
                "method": "waitfornewblock",
                "params": [5_000]
            }),
        ),
        (
            "batched",
            serde_json::json!([
                {
                    "jsonrpc": "1.0",
                    "id": "w",
                    "method": "waitfornewblock",
                    "params": [5_000]
                },
                {
                    "jsonrpc": "1.0",
                    "id": "c",
                    "method": "getblockcount",
                    "params": []
                }
            ]),
        ),
    ];
    for (label, req_body) in cases {
        let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-budget").expect("dir");
        let hub = rbitcoin_net::testutil::regtest_hub(
            Query::open_or_create_tiny(dir.join("store")).unwrap(),
        );
        hub.ensure_genesis().unwrap();
        let query = Arc::clone(&hub.query);
        query.set_api_read_budget(1);
        let mut cfg = regtest_rpc(dir.path());
        cfg.work_queue = Some(4);
        let handle = start_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
            .await
            .unwrap();
        let addr = tcp_addr(&handle);
        let auth = handle.auth.clone();
        let waiter =
            tokio::spawn(
                async move { post_raw(addr, &auth, req_body.to_string().as_bytes()).await },
            );
        wait_for_active_call(&handle.active, "waitfornewblock", true).await;
        let (st, body) = timeout(
            Duration::from_secs(2),
            post_raw(
                tcp_addr(&handle),
                &handle.auth,
                br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{label}: getblockcount waited on long-poll disk permit"));
        assert_eq!(st, 200, "{label}: {body:?}");
        assert!(
            !waiter.is_finished(),
            "{label}: long-poll returned before the probe"
        );
        waiter.abort();
        handle.shutdown().await;
    }
}

#[test]
fn work_queue_defaults_and_gbt_queue_classification() {
    assert_eq!(work_queue_permits(None), DEFAULT_RPC_WORK_QUEUE);
    assert_eq!(work_queue_permits(Some(0)), DEFAULT_RPC_WORK_QUEUE);
    assert_eq!(work_queue_permits(Some(4)), 4);
    for (want, req) in [
        (
            false,
            serde_json::json!({ "method": "getblocktemplate", "params": [{ "rules": ["segwit"] }] }),
        ),
        (
            false,
            serde_json::json!({ "method": "getblocktemplate", "params": { "template_request": { "rules": ["segwit"] } } }),
        ),
        (
            false,
            serde_json::json!({ "method": "getblocktemplate", "params": [{ "longpollid": null, "rules": ["segwit"] }] }),
        ),
        (
            false,
            serde_json::json!({ "method": "getblocktemplate", "params": [{ "mode": "proposal", "longpollid": "aa", "data": "00" }] }),
        ),
        (
            false,
            serde_json::json!({ "method": "getblocktemplate", "params": [{ "mode": 1, "longpollid": "aa" }] }),
        ),
        (
            true,
            serde_json::json!({ "method": "getblocktemplate", "params": [{ "longpollid": "ab" }] }),
        ),
        (
            true,
            serde_json::json!({ "method": "getblocktemplate", "params": { "template_request": { "longpollid": 1 } } }),
        ),
        (
            true,
            serde_json::json!({ "method": "waitforblockheight", "params": [1] }),
        ),
        (false, serde_json::json!({ "method": "getblockcount" })),
    ] {
        assert_eq!(call_waits_without_work_queue(&req), want, "{req}");
    }
}

fn gbt_prev_ctx() -> (
    Arc<rbitcoin_rpc::methods::RpcContext>,
    rbitcoin_store::testutil::TempDir,
    Arc<MempoolHub>,
) {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-gbt-prev").expect("temp dir");
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
    ));
    hub.ensure_genesis().unwrap();
    let mp = MempoolHub::open_with_weight(
        dir.path().join("mempool"),
        Arc::clone(&hub.query),
        300_000_000,
    )
    .unwrap();
    let ctx = Arc::new(rbitcoin_rpc::methods::RpcContext {
        query: Arc::clone(&hub.query),
        mempool: Arc::clone(&mp),
        network: Network::Regtest,
        start: Instant::now(),
        stop: rbitcoin_rpc::methods::StopFlag::new(false),
        subversion: "/rbitcoin:test/".into(),
        regtest: None,
        peers: rbitcoin_net::PeerHub::new(),
        chain: hub,
        addrman: Arc::new(std::sync::Mutex::new(rbitcoin_net::AddrMan::default())),
        logpath: String::new(),
        active: Arc::new(std::sync::Mutex::new(
            rbitcoin_rpc::methods::RpcActive::default(),
        )),
        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    });
    (ctx, dir, mp)
}

fn hold_template_prev(
    mp: Arc<MempoolHub>,
) -> (std::thread::JoinHandle<()>, std::sync::mpsc::Sender<()>) {
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let hold = mp.template_hold();
        held_tx.send(()).expect("held");
        let _ = release_rx.recv();
        drop(hold);
    });
    held_rx.recv().expect("template hold");
    (worker, release_tx)
}

pub(crate) fn gbt_app(ctx: Arc<rbitcoin_rpc::methods::RpcContext>) -> AppState {
    AppState {
        ctx,
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: false,
        #[cfg(debug_assertions)]
        rest_dispatch_hook: None,
    }
}

/// Template selection runs after the disk permit is dropped, so one budget
/// still serves `getbestblockhash` while the template is being chosen.
/// A block that connects meanwhile is the tip the reply builds on.
#[cfg(debug_assertions)]
#[test]
fn template_selection_does_not_hold_the_store_permit() {
    use rbitcoin_rpc::methods::mine::{arm_gbt_render_gate, GbtRenderGate};
    let gate = Arc::new(GbtRenderGate::default());
    arm_gbt_render_gate(Some(Arc::clone(&gate)));
    struct Clear(Arc<GbtRenderGate>);
    impl Drop for Clear {
        fn drop(&mut self) {
            self.0.release();
            arm_gbt_render_gate(None);
        }
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // Dropped before the runtime so a failed assert releases the gate and
    // the blocking thread can leave.
    let _clear = Clear(Arc::clone(&gate));
    rt.block_on(async {
        let (ctx, _dir, _mp) = gbt_prev_ctx();
        ctx.chain
            .attach_mempool(Arc::clone(&ctx.mempool))
            .ok()
            .unwrap();
        assert!(ctx.mempool.begin_pool_maintenance());
        ctx.query.set_api_read_budget(1);
        let gbt_state = gbt_app(Arc::clone(&ctx));
        let body = serde_json::json!({
            "jsonrpc": "1.0",
            "id": 1,
            "method": "getblocktemplate",
            "params": [{ "rules": ["segwit"] }]
        });
        let gbt = tokio::spawn(async move {
            rpc_post(
                State(gbt_state),
                axum::extract::Request::new(Body::from(body.to_string())),
            )
            .await
        });
        let entered = std::thread::spawn(move || gate.wait_entered(Duration::from_secs(2)))
            .join()
            .expect("gate wait");
        assert!(entered, "template selection did not start");
        let hash_state = gbt_app(Arc::clone(&ctx));
        let hash = timeout(
            Duration::from_secs(2),
            rpc_post(
                State(hash_state),
                axum::extract::Request::new(Body::from(
                    br#"{"jsonrpc":"1.0","id":2,"method":"getbestblockhash"}"#.as_slice(),
                )),
            ),
        )
        .await
        .expect("getbestblockhash waited on the permit held by template selection");
        assert_eq!(hash.status(), StatusCode::OK);
        assert!(
            !gbt.is_finished(),
            "template returned before selection was released"
        );
        // A block connects before the pool is read. The template must not
        // pair that pool with the tip before it.
        let spk = bitcoin::ScriptBuf::from_bytes(vec![0x51]);
        let mined = ctx.chain.generate_pool_for_rpc_async(1, spk).await.unwrap();
        // A warning that starts meanwhile stands for one that block brings.
        ctx.query.set_trust_peer(true);
        ctx.peers.set_trust_peer(None, Some("peer.example".into()));
        _clear.0.release();
        let response = timeout(Duration::from_secs(5), gbt)
            .await
            .expect("template finishes after selection")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["result"]["previousblockhash"], mined[0].to_string());
        let warnings = reply["result"]["warnings"].to_string();
        assert!(warnings.contains("peer.example"), "{reply}");
    });
}

/// A plain template blocks in `template_prev` without the disk permit and
/// without the one blocking-pool thread. `getblockcount` still finishes.
#[test]
fn plain_getblocktemplate_samples_template_prev_off_the_pool() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (ctx, _dir, mp) = gbt_prev_ctx();
        ctx.query.set_api_read_budget(1);
        let (holder, release) = hold_template_prev(Arc::clone(&mp));
        let gbt_state = gbt_app(Arc::clone(&ctx));
        let body = serde_json::json!({
            "jsonrpc": "1.0",
            "id": 1,
            "method": "getblocktemplate",
            "params": [{ "rules": ["segwit"] }]
        });
        let gbt = tokio::spawn(async move {
            rpc_post(
                State(gbt_state),
                axum::extract::Request::new(Body::from(body.to_string())),
            )
            .await
        });
        wait_for_template_prev(&mp).await;
        assert!(
            !gbt.is_finished(),
            "template returned while template_prev was held"
        );
        let count_state = gbt_app(Arc::clone(&ctx));
        let count = timeout(
            Duration::from_secs(2),
            rpc_post(
                State(count_state),
                axum::extract::Request::new(Body::from(
                    br#"{"jsonrpc":"1.0","id":2,"method":"getblockcount"}"#.as_slice(),
                )),
            ),
        )
        .await
        .expect("getblockcount while template_prev is held");
        assert_eq!(count.status(), StatusCode::OK);
        let t0 = Instant::now();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(400),
            "plain getblocktemplate held the blocking pool for {:?}",
            t0.elapsed()
        );
        release.send(()).unwrap();
        let response = timeout(Duration::from_secs(5), gbt)
            .await
            .expect("template finishes after the hold")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        holder.join().unwrap();
    });
}

/// A real long-poll's tip poll blocks in `template_prev` on `rbtc-off-pool`.
/// The disk permit and the blocking pool stay free for `getblockcount`.
#[test]
fn gbt_longpoll_poll_does_not_hold_pool_or_budget() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (ctx, _dir, mp) = gbt_prev_ctx();
        ctx.query.set_api_read_budget(1);
        let tip = rbitcoin_rpc::methods::tip_hash_height(&ctx).unwrap().0;
        let updates = mp.template_updates();
        let state = gbt_app(Arc::clone(&ctx));
        let body = serde_json::json!({
            "jsonrpc": "1.0",
            "id": 1,
            "method": "getblocktemplate",
            "params": [{ "rules": ["segwit"], "longpollid": format!("{tip}{updates}") }]
        });
        let waiter = tokio::spawn(async move {
            rpc_post(
                State(state),
                axum::extract::Request::new(Body::from(body.to_string())),
            )
            .await
        });
        wait_for_active_call(&ctx.active, "getblocktemplate", true).await;
        assert!(!waiter.is_finished(), "long-poll returned before the hold");
        // The poll is parked. A tip hold does not wake it, and the next
        // `template_prev` sample, if one is in flight, blocks off the pool.
        let (holder, release) = hold_template_prev(Arc::clone(&mp));
        assert!(
            !waiter.is_finished(),
            "long-poll returned while the tip was held"
        );
        let count_state = gbt_app(Arc::clone(&ctx));
        let count = timeout(
            Duration::from_secs(2),
            rpc_post(
                State(count_state),
                axum::extract::Request::new(Body::from(
                    br#"{"jsonrpc":"1.0","id":2,"method":"getblockcount"}"#.as_slice(),
                )),
            ),
        )
        .await
        .expect("getblockcount while a template long-poll is blocked on template_prev");
        assert_eq!(count.status(), StatusCode::OK);
        let t0 = Instant::now();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            t0.elapsed() < Duration::from_millis(400),
            "template long-poll held the blocking pool for {:?}",
            t0.elapsed()
        );
        ctx.stop.store(true, Ordering::SeqCst);
        release.send(()).unwrap();
        let response = timeout(Duration::from_secs(5), waiter)
            .await
            .expect("long-poll finishes after stop")
            .expect("join");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let v = resp_json(response, 8 * 1024).await;
        assert_eq!(v["error"]["message"], "Shutting down", "{v}");
        holder.join().unwrap();
    });
}

/// The tip can move while a template waits for the store permit. The build
/// has to name the tip it actually reads, not the one sampled before the wait.
#[test]
fn getblocktemplate_rebuilds_when_the_tip_moves_during_the_permit_wait() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (ctx, _dir, mp) = gbt_prev_ctx();
        let hub = Arc::clone(&ctx.chain);
        assert!(
            hub.attach_mempool(Arc::clone(&mp)).is_ok(),
            "mempool attaches once"
        );
        assert!(mp.begin_pool_maintenance(), "template tip");
        let old = mp.template_prev().expect("stripped tip");
        ctx.query.set_api_read_budget(1);
        let permit = ctx
            .query
            .api_read_budget()
            .acquire(rbitcoin_query::ApiSurface::Electrum)
            .await;
        let gbt_state = gbt_app(Arc::clone(&ctx));
        let body = serde_json::json!({
            "jsonrpc": "1.0",
            "id": 1,
            "method": "getblocktemplate",
            "params": [{ "rules": ["segwit"] }]
        });
        let gbt = tokio::spawn(async move {
            rpc_post(
                State(gbt_state),
                axum::extract::Request::new(Body::from(body.to_string())),
            )
            .await
        });
        wait_for_store_budget(&ctx).await;
        assert!(
            !gbt.is_finished(),
            "template returned before the store permit was free"
        );
        let tip = hub.tip_header().expect("header");
        let block = rbitcoin_consensus::mine_regtest_paying(
            tip.block_hash(),
            tip.time.saturating_add(600),
            hub.tip_height().expect("height").saturating_add(1),
            op_true_script(),
            vec![],
        );
        let new_hash = block.block_hash();
        let hub_mine = Arc::clone(&hub);
        std::thread::spawn(move || hub_mine.accept_block(block).expect("connect"))
            .join()
            .expect("miner");
        let stamped = mp.template_prev().expect("new stripped tip");
        assert_ne!(stamped, old, "connect records the new template tip");
        drop(permit);
        let response = timeout(Duration::from_secs(5), gbt)
            .await
            .expect("template finishes after the permit")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        let v = resp_json(response, 1024 * 1024).await;
        assert_eq!(
            v["result"]["previousblockhash"].as_str(),
            Some(new_hash.to_string().as_str()),
            "{v}"
        );
    });
}

#[allow(clippy::cognitive_complexity)] // one listener, envelope junk table
#[tokio::test]
async fn jsonrpc_envelope_junk_and_auth() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-env").expect("temp dir");
    let handle = start_basic_rpc(dir.path()).await;
    let addr = tcp_addr(&handle);
    let auth = &handle.auth;

    let (st, _) = http_verb(addr, "GET", "/", auth, b"").await;
    assert_eq!(st, 405);

    let (st, _) = http_verb(addr, "POST", "/not-rpc", auth, b"{}").await;
    assert_eq!(st, 404);

    let (st, body) = post_raw(addr, auth, b"null").await;
    assert_eq!(st, 500);
    assert_eq!(body.unwrap()["error"]["message"], "Parse error");

    let (st, body) = post_raw(addr, auth, b"42").await;
    assert_eq!(st, 500);
    assert_eq!(body.unwrap()["error"]["message"], "Parse error");

    let (st, body) = post_raw(addr, auth, b"   ").await;
    assert_eq!(st, 500);
    assert_eq!(body.unwrap()["error"]["code"], -32700);

    let (st, body) = post_raw(addr, auth, &[0xff, 0xfe, 0x00]).await;
    assert_eq!(st, 500);
    assert_eq!(body.unwrap()["error"]["code"], -32700);

    let (st, body) = post_raw(addr, auth, br#"[]"#).await;
    assert_eq!(st, 200);
    assert_eq!(body.unwrap(), serde_json::json!([]));

    let (st, body) = post_raw(
        addr,
        auth,
        br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount","params":5}"#,
    )
    .await;
    assert_eq!(st, 400);
    assert_eq!(
        body.unwrap()["error"]["message"],
        "Params must be an array or object"
    );

    let (st, body) = post_raw(
        addr,
        auth,
        br#"{"jsonrpc":"1.0","id":1,"method":7,"params":[]}"#,
    )
    .await;
    assert_eq!(st, 400);
    assert_eq!(body.unwrap()["error"]["message"], "Method must be a string");

    let (st, body) = post_raw(
        addr,
        auth,
        br#"{"jsonrpc":"2.0","id":[1,2],"method":"getblockcount","params":[]}"#,
    )
    .await;
    assert_eq!(st, 200);
    let v = body.unwrap();
    assert_eq!(v["id"], serde_json::json!([1, 2]));
    assert_eq!(v["result"], 0);

    let (st, body) = post_raw(
        addr,
        auth,
        br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount","params":{}}"#,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(body.unwrap()["result"], 0);

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let bad = b"POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Basic dGVzdHVzZXI6d3Jvbmc=\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
    stream.write_all(bad).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(
        text.contains("401") || text.contains("Unauthorized"),
        "{text}"
    );

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mal = b"POST / HTTP/1.1\r\nHost: x\r\nAuthorization: Basic !!!\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
    stream.write_all(mal).await.unwrap();
    buf.clear();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(
        text.contains("401") || text.contains("Unauthorized"),
        "{text}"
    );

    handle.shutdown().await;
}

async fn http_verb(
    addr: SocketAddr,
    verb: &str,
    path: &str,
    auth: &RpcAuth,
    body: &[u8],
) -> (u16, Option<serde_json::Value>) {
    let auth_h = auth_header(auth);
    let req = format!(
        "{verb} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {auth_h}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    let status: u16 = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body_start = text.find("\r\n\r\n").map(|i| i + 4).unwrap_or(text.len());
    let json_body = text[body_start..].trim();
    let parsed = if json_body.is_empty() {
        None
    } else {
        Some(serde_json::from_str(json_body).unwrap_or(serde_json::json!(json_body)))
    };
    (status, parsed)
}

async fn post_with_authorization(addr: SocketAddr, authorization: &str) -> String {
    let body = br#"{"jsonrpc":"1.0","id":"1","method":"getblockcount","params":[]}"#;
    request_body_after(addr, "POST", "/", authorization, body, Duration::ZERO).await
}

/// `pause` sits between the headers and the body, so the body lands after the
/// server has read the headers.
async fn request_body_after(
    addr: SocketAddr,
    verb: &str,
    path: &str,
    authorization: &str,
    body: &[u8],
    pause: std::time::Duration,
) -> String {
    let request = format!(
        "{verb} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {authorization}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    tokio::time::sleep(pause).await;
    stream.write_all(body).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8(response).unwrap()
}

#[tokio::test]
async fn tcp_accepts_bearer_and_opted_in_core_cookie_basic() {
    use base64::Engine;

    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-token").expect("temp dir");
    std::fs::write(dir.path().join("rpc.token"), "pass").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            dir.path().join("rpc.token"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
    ));
    let query = Arc::clone(&hub.query);
    let without_cookie = regtest_rpc(dir.path());
    let handle = start_rpc(
        without_cookie,
        Arc::clone(&query),
        None,
        None,
        None,
        Some(Arc::clone(&hub)),
        None,
    )
    .await
    .unwrap();
    let addr = tcp_addr(&handle);
    let count = post_rpc(addr, &handle.auth, "getblockcount", serde_json::json!([]))
        .await
        .unwrap();
    assert_eq!(count["result"], 0, "{count}");
    let basic = base64::engine::general_purpose::STANDARD.encode("mempool:secret");
    let rejected = post_with_authorization(addr, &format!("Basic {basic}")).await;
    assert!(rejected.contains("401 Unauthorized"), "{rejected}");
    assert!(
        rejected
            .to_ascii_lowercase()
            .contains("www-authenticate: bearer"),
        "{rejected}"
    );
    handle.shutdown().await;

    let cookie_path = dir.path().join(".cookie");
    let with_cookie = || {
        let mut cfg = regtest_rpc(dir.path());
        cfg.cookie_path = Some(cookie_path.clone());
        cfg
    };
    // The cookie is TCP-only: a socket-only listener must not silently ignore it.
    std::fs::write(&cookie_path, "mempool:secret").unwrap();
    let socket_only = RpcConfig {
        listen: None,
        socket_path: Some(dir.path().join("cookie-socket-only.sock")),
        ..with_cookie()
    };
    let err = match start_rpc(
        socket_only,
        Arc::clone(&query),
        None,
        None,
        None,
        Some(Arc::clone(&hub)),
        None,
    )
    .await
    {
        Ok(_) => panic!("cookie without --rpc-listen must not start the listener"),
        Err(e) => e,
    };
    assert!(err.contains("TCP only"), "{err}");

    // mempool would send the newline as part of the password: refuse to start.
    // Mode is owner-only so the line-ending error is the one under test.
    std::fs::write(&cookie_path, "mempool:secret\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cookie_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let err = match start_rpc(
        with_cookie(),
        Arc::clone(&query),
        None,
        None,
        None,
        Some(Arc::clone(&hub)),
        None,
    )
    .await
    {
        Ok(_) => panic!("cookie with a trailing newline must not start the listener"),
        Err(e) => e,
    };
    assert!(err.contains("line ending"), "{err}");

    std::fs::write(&cookie_path, "mempool:secret").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cookie_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let handle = start_rpc(with_cookie(), query, None, None, None, Some(hub), None)
        .await
        .unwrap();
    let addr = tcp_addr(&handle);
    let accepted = post_with_authorization(addr, &format!("Basic {basic}")).await;
    assert!(accepted.contains("200 OK"), "{accepted}");
    assert!(accepted.contains("\"result\":0"), "{accepted}");
    let bad = base64::engine::general_purpose::STANDARD.encode("mempool:wrong");
    let rejected = post_with_authorization(addr, &format!("Basic {bad}")).await;
    assert!(rejected.contains("401 Unauthorized"), "{rejected}");
    assert!(
        rejected
            .to_ascii_lowercase()
            .contains("www-authenticate: basic"),
        "{rejected}"
    );
    // mempool drops its cached cookie only when a 401 body is not JSON
    // (rpc-api/jsonrpc.js), so a rotated cookie is re-read.
    let body = rejected.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    assert!(!body.is_empty(), "{rejected}");
    assert!(
        serde_json::from_str::<serde_json::Value>(body).is_err(),
        "{rejected}"
    );
    let newline = base64::engine::general_purpose::STANDARD.encode("mempool:secret\n");
    let rejected = post_with_authorization(addr, &format!("Basic {newline}")).await;
    assert!(rejected.contains("401 Unauthorized"), "{rejected}");
    let malformed = post_with_authorization(addr, "Basic !!!").await;
    assert!(malformed.contains("401 Unauthorized"), "{malformed}");
    handle.shutdown().await;
}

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
                    "rbitcoin-umask-probe-{}-{}",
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
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("temp dir");
    for i in 0..200 {
        let sock = dir.path().join(format!("s{i}.sock"));
        let listener = rbitcoin_rpc::server::bind_unix_mode(&sock, 0o600).expect("bind");
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "socket mode");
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

#[cfg(not(unix))]
#[tokio::test]
async fn unix_socket_without_tcp_refuses_without_af_unix() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-sock-win").expect("temp dir");
    let sock = dir.path().join("rpc.sock");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let mut cfg = regtest_rpc(dir.path());
    cfg.listen = None;
    cfg.socket_path = Some(sock);
    let err = start_rpc(cfg, q, None, None, None, None, None)
        .await
        .unwrap_err();
    assert!(
        err.contains("rpc-listen") || err.contains("AF_UNIX"),
        "{err}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_needs_no_http_auth() {
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("temp dir");
    let sock = dir.path().join("rpc.sock");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let mut cfg = regtest_rpc(dir.path());
    cfg.listen = None;
    cfg.socket_path = Some(sock.clone());
    let handle = start_rpc(cfg, q, None, None, None, None, None)
        .await
        .unwrap();
    assert!(sock.exists(), "socket file");
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "rpc.sock is created owner-only, got {mode:o}");
    }
    let body = br#"{"jsonrpc":"1.0","id":"1","method":"getblockcount","params":[]}"#;
    let req = format!(
        "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = tokio::net::UnixStream::connect(&sock).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(
        text.contains("\"result\":0") || text.contains("\"result\": 0"),
        "unix unauthenticated getblockcount: {text}"
    );
    handle.shutdown().await;
}

fn listed_since(
    active: &std::sync::Mutex<rbitcoin_rpc::methods::RpcActive>,
    method: &str,
) -> Option<std::time::Instant> {
    active
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .snapshot()
        .into_iter()
        .find(|(name, _)| name == method)
        .map(|(_, at)| at)
}

/// Waits until `method` is listed. `previous` is the start time that does
/// not count: the next entry of the same method.
async fn wait_for_listing(
    active: &std::sync::Mutex<rbitcoin_rpc::methods::RpcActive>,
    method: &str,
    previous: Option<std::time::Instant>,
) -> std::time::Instant {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(at) = listed_since(active, method) {
                if previous != Some(at) {
                    return at;
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{method} did not become active"))
}

/// Waits until a new listing of `method` stays. `dispatch` lists the call
/// again while it returns a tip the wait already saved, and that entry
/// ends immediately. A parked wait keeps the same start time.
async fn wait_for_settled_listing(
    active: &std::sync::Mutex<rbitcoin_rpc::methods::RpcActive>,
    method: &str,
    previous: std::time::Instant,
) -> std::time::Instant {
    timeout(Duration::from_secs(10), async {
        let mut current = None;
        let mut since = Instant::now();
        loop {
            match listed_since(active, method) {
                Some(at) if at != previous => {
                    if current != Some(at) {
                        current = Some(at);
                        since = Instant::now();
                    } else if since.elapsed() >= Duration::from_millis(50) {
                        return at;
                    }
                }
                _ => current = None,
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{method} did not stay active"))
}

/// Waits until `method` is or is no longer listed in `getrpcinfo`.
pub(crate) async fn wait_for_active_call(
    active: &std::sync::Mutex<rbitcoin_rpc::methods::RpcActive>,
    method: &str,
    listed: bool,
) {
    let seen = || {
        active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot()
            .iter()
            .any(|(m, _)| m == method)
    };
    timeout(Duration::from_secs(10), async {
        while seen() != listed {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{method} listed={listed} in getrpcinfo"));
}

fn http_wait_ctx() -> (
    Arc<rbitcoin_rpc::methods::RpcContext>,
    rbitcoin_store::testutil::TempDir,
) {
    http_wait_ctx_on(Network::Regtest)
}

fn http_wait_readers() -> (
    Arc<rbitcoin_rpc::methods::RpcContext>,
    rbitcoin_store::testutil::TempDir,
    rbitcoin_net::chain::IbdTipReaders,
) {
    let (ctx, dir) = http_wait_ctx();
    ctx.chain.enable_rpc_wait_received_blocks();
    let readers = ctx.chain.register_ibd_tip_readers().unwrap();
    (ctx, dir, readers)
}

fn http_wait_ctx_on(
    network: Network,
) -> (
    Arc<rbitcoin_rpc::methods::RpcContext>,
    rbitcoin_store::testutil::TempDir,
) {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-http-wait").expect("temp dir");
    let hub = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
    ));
    hub.ensure_genesis().unwrap();
    let mp = MempoolHub::open_with_weight(dir.join("mempool"), Arc::clone(&hub.query), 300_000_000)
        .unwrap();
    let ctx = Arc::new(rbitcoin_rpc::methods::RpcContext {
        query: Arc::clone(&hub.query),
        mempool: mp,
        network,
        start: Instant::now(),
        stop: rbitcoin_rpc::methods::StopFlag::new(false),
        subversion: "/rbitcoin:test/".into(),
        regtest: None,
        peers: rbitcoin_net::PeerHub::new(),
        chain: hub,
        addrman: Arc::new(std::sync::Mutex::new(rbitcoin_net::AddrMan::default())),
        logpath: String::new(),
        active: Arc::new(std::sync::Mutex::new(
            rbitcoin_rpc::methods::RpcActive::default(),
        )),

        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    });
    (ctx, dir)
}

/// `feature_shutdown.py`: a wait parked on the async side is an active command
/// while waiting, and the stop flag ends `waitfornewblock`, `waitforblockheight`,
/// and `getblocktemplate` longpoll before their deadlines.
#[tokio::test]
async fn http_wait_active_command_and_stop_flag() {
    let (ctx, _dir) = http_wait_ctx();
    let body = serde_json::json!({ "method": "waitfornewblock", "params": [5_000] });
    let waiter = {
        let ctx = Arc::clone(&ctx);
        tokio::spawn(async move { satisfy_http_wait(&ctx, &body).await })
    };
    let t0 = Instant::now();
    loop {
        let names: Vec<String> = ctx
            .active
            .lock()
            .unwrap()
            .snapshot()
            .into_iter()
            .map(|(m, _)| m)
            .collect();
        if names.iter().any(|m| m == "waitfornewblock") {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "waitfornewblock never showed as active: {names:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ctx.stop.store(true, Ordering::SeqCst);
    assert_eq!(waiter.await.unwrap(), vec![true]);
    assert!(ctx.active.lock().unwrap().is_empty(), "the wait left");

    let current = format!(
        "{}0",
        rbitcoin_rpc::methods::tip_hash_height(&ctx).unwrap().0
    );
    for (label, req) in [
        (
            "waitfornewblock",
            serde_json::json!({ "method": "waitfornewblock", "params": [60_000] }),
        ),
        (
            "waitforblockheight",
            serde_json::json!({ "method": "waitforblockheight", "params": [99, 2_000] }),
        ),
        (
            "getblocktemplate longpoll",
            serde_json::json!({
                "method": "getblocktemplate",
                "params": [{ "rules": ["segwit"], "longpollid": current }],
                "id": 1
            }),
        ),
    ] {
        let t = Instant::now();
        assert_eq!(satisfy_http_wait(&ctx, &req).await, vec![true], "{label}");
        assert!(
            t.elapsed() < Duration::from_secs(1),
            "stop must end {label} before its deadline"
        );
    }
}

/// The HTTP server owns the tip wait. `dispatch` without that wait must not
/// read the store tip itself: mid-reorg that read is the fork point.
#[test]
fn tip_wait_outside_the_http_server_is_not_a_method() {
    let (ctx, _dir) = http_wait_ctx();
    ctx.chain
        .mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    let reorg = rbitcoin_net::tip_accept::default_lane().enter_job();
    ctx.chain.disconnect_to(0).unwrap();
    let missing = "00".repeat(32);
    let answers: Vec<_> = [
        ("waitfornewblock", serde_json::json!([0])),
        ("waitforblock", serde_json::json!([missing, 0])),
        ("waitforblockheight", serde_json::json!([5, 0])),
    ]
    .into_iter()
    .map(|(method, params)| {
        let params = rbitcoin_rpc::methods::RpcParams::from_json(&params).unwrap();
        (
            method,
            rbitcoin_rpc::methods::dispatch(&ctx, method, params),
        )
    })
    .collect();
    drop(reorg);
    for (method, answer) in answers {
        let err = answer.expect_err(method);
        assert_eq!(
            err["code"],
            rbitcoin_rpc::methods::ERR_METHOD_NOT_FOUND,
            "{method}: {err}"
        );
    }
}

/// The HTTP server owns the longpoll wait. `dispatch` answers a current
/// `longpollid` with the template now instead of parking a blocking thread.
#[test]
fn gbt_longpoll_outside_the_http_server_does_not_wait() {
    use rbitcoin_rpc::methods::{dispatch, RpcParams};
    let (ctx, _dir) = http_wait_ctx();
    let request = |longpollid: Option<serde_json::Value>| {
        let mut req = serde_json::json!({ "rules": ["segwit"] });
        if let Some(id) = longpollid {
            req["longpollid"] = id;
        }
        RpcParams::positional(vec![req])
    };
    let current = dispatch(&ctx, "getblocktemplate", request(None)).unwrap()["longpollid"].clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let waiter = {
        let ctx = Arc::clone(&ctx);
        let params = request(Some(current.clone()));
        std::thread::spawn(move || tx.send(dispatch(&ctx, "getblocktemplate", params)))
    };
    let answer = rx.recv_timeout(Duration::from_secs(2));
    ctx.stop.store(true, Ordering::SeqCst);
    waiter.join().unwrap().ok();
    let template = answer
        .expect("dispatch parked on a current longpollid")
        .unwrap();
    assert_eq!(template["longpollid"], current);
}

/// A mainnet longpoll that fails the peer check before its wait answers with
/// that error. A peer that connects while the call waits for a work slot
/// must not turn the reply into a template the client already has. The
/// refusal still writes its `--api-log` line.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gbt_longpoll_answers_the_check_its_wait_failed() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_query::ApiSurface;

    let (ctx, dir) = http_wait_ctx_on(Network::Mainnet);
    let api_log = dir.join("api.jsonl");
    rbitcoin_log::init_api_log(&api_log).unwrap();
    ctx.chain
        .mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    assert!(
        !ctx.chain.in_ibd(),
        "a fresh tip leaves only the peer check"
    );
    ctx.query.set_api_read_budget(1);
    let budget = ctx.query.api_read_budget();
    let store = budget.acquire(ApiSurface::Rpc).await;
    let mut state = gbt_app(Arc::clone(&ctx));
    state.work_queue = Arc::new(Semaphore::new(1));
    let work = Arc::clone(&state.work_queue);
    let longpollid = format!("{}4242", "ab".repeat(32));
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getblocktemplate",
        "params": [{ "rules": ["segwit"], "longpollid": longpollid }],
    });
    let waiter = tokio::spawn(rpc_post(
        State(state),
        axum::extract::Request::new(Body::from(body.to_string())),
    ));
    // The prep's check waits on the store budget with the work slot dropped.
    wait_for_store_budget(&ctx).await;
    let slot = work.try_acquire_owned().expect("the prep dropped its slot");
    drop(store);
    timeout(Duration::from_secs(2), async {
        while budget.waiting(ApiSurface::Rpc) > 0 || budget.held(ApiSurface::Rpc) > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the prep ran its check");
    let addr: SocketAddr = "10.0.0.1:8333".parse().unwrap();
    let _peer = ctx.peers.register(
        addr,
        addr,
        &VersionMessage {
            version: 70016,
            services: ServiceFlags::NETWORK,
            timestamp: 0,
            receiver: Address::new(&addr, ServiceFlags::NONE),
            sender: Address::new(&addr, ServiceFlags::NONE),
            nonce: 1,
            user_agent: "/rbitcoin:test/".into(),
            start_height: 0,
            relay: true,
        },
        false,
        rbitcoin_net::PeerConnType::OutboundFullRelay,
    );
    drop(slot);
    let response = timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the longpoll answered")
        .unwrap();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        reply["error"]["code"],
        rbitcoin_rpc::methods::ERR_CLIENT_NOT_CONNECTED,
        "{reply}"
    );
    rbitcoin_log::close_api_log();
    let logged = std::fs::read_to_string(&api_log).unwrap();
    assert!(
        logged.lines().any(|line| line.contains(&longpollid)
            && line.contains("\"err\":\"Bitcoin Core is not connected!\"")),
        "no api log line for the refused longpoll: {logged}"
    );
}

/// `mining_getblocktemplate_longpoll.py` sees the request line while the
/// longpoll waits (and only once), and plain `getblocktemplate` logs it once
/// while other methods do not.
#[tokio::test]
async fn http_gbt_logs_request_line_once() {
    let (ctx, _dir) = http_wait_ctx();
    let needle = "ThreadRPCServer method=getblocktemplate";
    rbitcoin_log::capture_logs(true);
    let _ = exec_one(
        &ctx,
        &serde_json::json!({
            "method": "getblocktemplate",
            "params": [{ "rules": ["segwit"] }],
            "id": 1
        }),
    );
    let gbt = rbitcoin_log::take_logs();
    let _ = exec_one(
        &ctx,
        &serde_json::json!({ "method": "getblockcount", "params": [], "id": 2 }),
    );
    let other = rbitcoin_log::take_logs();
    assert_eq!(
        gbt.iter().filter(|(_, l)| l == needle).count(),
        1,
        "{gbt:?}"
    );
    assert!(other.iter().all(|(_, l)| l != needle), "{other:?}");

    let malformed = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "rules": ["segwit"], "longpollid": "x" }],
        "id": 1
    });
    assert_eq!(
        satisfy_http_wait(&ctx, &malformed).await,
        vec![false],
        "a longpollid Core cannot parse is the request's error, not a wait"
    );
    let current = format!(
        "{}0",
        rbitcoin_rpc::methods::tip_hash_height(&ctx).unwrap().0
    );
    let req = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "rules": ["segwit"], "longpollid": current }],
        "id": 1
    });
    let _ = rbitcoin_log::take_logs();
    let waiter = {
        let ctx = Arc::clone(&ctx);
        let req = req.clone();
        tokio::spawn(async move { satisfy_http_wait(&ctx, &req).await })
    };
    let t0 = Instant::now();
    loop {
        let parked = ctx
            .active
            .lock()
            .unwrap()
            .snapshot()
            .iter()
            .any(|(method, _)| method == "getblocktemplate");
        if parked {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "getblocktemplate longpoll never parked"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!waiter.is_finished(), "the longpoll id has not changed");
    let mut lines = rbitcoin_log::take_logs();
    assert!(
        lines.iter().any(|(_, l)| l == needle),
        "logged before the wait ends: {lines:?}"
    );
    ctx.stop.store(true, Ordering::SeqCst);
    assert_eq!(waiter.await.unwrap(), vec![true]);
    rbitcoin_rpc::methods::set_http_wait_satisfied(true);
    let _ = exec_one(&ctx, &req);
    rbitcoin_rpc::methods::set_http_wait_satisfied(false);
    lines.extend(rbitcoin_log::take_logs());
    rbitcoin_log::capture_logs(false);
    let n = lines.iter().filter(|(_, l)| l == needle).count();
    assert_eq!(n, 1, "{lines:?}");
}

/// The accept loop leaves immediately on shutdown signal without the 50 ms
/// poll, and a burst of accepts past the cap rate-limits reject log lines.
#[tokio::test]
async fn accept_loop_shutdown_signal_and_cap_reject_logging() {
    use axum::Router;
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};

    // 1. Shutdown signal exits the accept loop without waiting on the 50 ms tick.
    {
        tokio::time::pause();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, _) = tokio::sync::watch::channel(());
        let task = tokio::spawn(serve_rpc(
            listener,
            Router::new(),
            Arc::new(Semaphore::new(4)),
            Arc::clone(&shutdown),
            tx.clone(),
        ));
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        shutdown.store(true, Ordering::SeqCst);
        tx.send(()).unwrap();
        tokio::task::yield_now().await;
        let joined = timeout(Duration::ZERO, task).await;
        tokio::time::resume();
        joined
            .expect("accept loop stayed in the 50 ms shutdown poll")
            .expect("serve task");
    }

    // 2. Burst of accepts past the cap logs fewer reject lines than connections.
    {
        const N: usize = 8;
        let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, _) = tokio::sync::watch::channel(());
        rbitcoin_log::reset_repeated_info();
        rbitcoin_log::capture_logs(true);
        let _ = rbitcoin_log::take_logs();
        let task = tokio::spawn(serve_rpc(
            listener,
            Router::new(),
            Arc::new(Semaphore::new(0)),
            Arc::clone(&shutdown),
            tx.clone(),
        ));
        for i in 0..N {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let mut buf = [0u8; 1];
            let read = timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
            assert!(
                matches!(read, Ok(Ok(0)) | Ok(Err(_))),
                "accept {i} past the cap must be dropped, got {read:?}"
            );
        }
        shutdown.store(true, Ordering::SeqCst);
        tx.send(()).unwrap();
        task.await.expect("serve task");
        let lines = rbitcoin_log::take_logs();
        rbitcoin_log::capture_logs(false);
        let rejects = lines
            .iter()
            .filter(|(level, msg)| {
                *level == rbitcoin_log::Level::Info && msg.contains("rpc: reject")
            })
            .count();
        assert!(
            (1..N).contains(&rejects),
            "reject lines {rejects} for {N} connections past the cap: {lines:?}"
        );
    }

    // 3. A waited sibling does not mark a batch getblocktemplate satisfied (mainnet no-peers -> -9).
    {
        let (ctx, _dir) = http_wait_ctx_on(Network::Mainnet);
        let body = serde_json::json!([
            { "method": "waitfornewblock", "params": [50], "id": 1 },
            {
                "method": "getblocktemplate",
                "params": [{ "rules": ["segwit"] }],
                "id": 2
            }
        ]);
        let flags = satisfy_http_wait(&ctx, &body).await;
        assert_eq!(flags, vec![true, false]);
        let HttpRpcOut::Json(_, value) = exec_http_rpc(&ctx, body, &flags) else {
            panic!("expected a json body");
        };
        let err = &value.as_array().expect("batch")[1]["error"];
        assert_eq!(err["code"], -9, "{err}");
        assert_eq!(err["message"], "Bitcoin Core is not connected!");
    }
}

/// The first `waitfornewblock` in a batch returns the tip from when that
/// wait ended. A block mined during the second wait stays on the second result.
#[tokio::test]
async fn earlier_wait_reports_the_tip_from_when_it_finished() {
    let (ctx, _dir) = http_wait_ctx();
    let genesis = rbitcoin_rpc::methods::tip_hash_height(&ctx).unwrap().0;
    let hub = Arc::clone(&ctx.chain);
    let watch = Arc::clone(&ctx);
    let state = AppState {
        ctx,
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: false,
        #[cfg(debug_assertions)]
        rest_dispatch_hook: None,
    };
    // The first wait only has to stay listed long enough to be seen; it runs
    // out in real time on the RPC runtime.
    let body = serde_json::json!([
        {"jsonrpc":"1.0","id":1,"method":"waitfornewblock","params":[300]},
        {"jsonrpc":"1.0","id":2,"method":"waitfornewblock","params":[5_000]}
    ])
    .to_string();
    let call = tokio::spawn(async move {
        rpc_post(State(state), axum::extract::Request::new(Body::from(body))).await
    });
    // The two waits share a method name. `dispatch` also lists the first
    // call for a moment while it returns the tip that wait already saved.
    // Mine only after a later listing has stayed, which is the second wait.
    let first = wait_for_listing(&watch.active, "waitfornewblock", None).await;
    wait_for_settled_listing(&watch.active, "waitfornewblock", first).await;
    let miner = std::thread::spawn(move || {
        hub.mine(1, op_true_script(), vec![]).expect("mine");
    });
    miner.join().expect("miner");
    let response = timeout(Duration::from_secs(5), call)
        .await
        .expect("the second wait ends when the block connects")
        .expect("join");
    assert_eq!(response.status(), StatusCode::OK);
    let v = resp_json(response, 1_000_000).await;
    let arr = v.as_array().expect("batch");
    assert_eq!(
        arr[0]["result"]["hash"], genesis,
        "the first wait ended before the block: {arr:?}"
    );
    assert_ne!(
        arr[1]["result"]["hash"], genesis,
        "the second wait saw the block: {arr:?}"
    );
}

async fn resp_json(response: axum::response::Response, limit: usize) -> serde_json::Value {
    let bytes = axum::body::to_bytes(response.into_body(), limit)
        .await
        .expect("body");
    serde_json::from_slice(&bytes).expect("json")
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn rest_entry_holds_queue_on_drop_and_reserves_budget_before_build() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};

    struct ReleaseOnDrop(Arc<(Mutex<bool>, Condvar)>);
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            let mut r = self.0 .0.lock().unwrap();
            *r = true;
            self.0 .1.notify_all();
        }
    }

    let (ctx, _dir) = http_wait_ctx();
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let entered_h = Arc::clone(&entered);
    let release_h = Arc::clone(&release);
    let calls_h = Arc::clone(&calls);
    let hook: rbitcoin_rpc::server::RestDispatchHook = Arc::new(move |q| {
        if q == "p11_1=hold" {
            {
                let mut g = entered_h.0.lock().unwrap();
                *g = true;
                entered_h.1.notify_all();
            }
            let mut r = release_h.0.lock().unwrap();
            while !*r {
                r = release_h.1.wait(r).unwrap();
            }
        } else if q.contains("p11_1=nobuild") {
            calls_h.fetch_add(1, Ordering::SeqCst);
        }
    });
    let _release = ReleaseOnDrop(Arc::clone(&release));

    // 1. Aborting an in-flight REST request does not release rest_queue or
    //    reply_bytes while the blocking task is still running.
    const BUDGET: usize = 128 * 1024;
    let mut state = rest_budget_state(Arc::clone(&ctx), BUDGET);
    state.rest_queue = Arc::new(Semaphore::new(1));
    state.rest_dispatch_hook = Some(Arc::clone(&hook));
    let task = tokio::spawn(rest_entry(
        State(state.clone()),
        axum::http::Request::get("/rest/chaininfo.json?p11_1=hold")
            .body(Body::empty())
            .expect("request"),
    ));
    tokio::task::spawn_blocking({
        let entered = Arc::clone(&entered);
        move || {
            let mut g = entered.0.lock().unwrap();
            while !*g {
                g = entered.1.wait(g).unwrap();
            }
        }
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    assert_eq!(
        state.rest_queue.available_permits(),
        0,
        "dropped REST request must keep rest_queue permit until blocking build ends"
    );
    assert!(
        state.rest_reply_bytes.available() < BUDGET,
        "dropped REST request must keep reserved reply_bytes until blocking build ends"
    );
    {
        let mut r = release.0.lock().unwrap();
        *r = true;
        release.1.notify_all();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while state.rest_queue.available_permits() != 1 || state.rest_reply_bytes.available() != BUDGET
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "permits never returned after blocking REST build exited"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // 2. Small/missing requests do NOT reserve 64 MiB and succeed while
    //    another reply holds part of the budget.
    let zero = "00".repeat(32);
    {
        let conc = rest_budget_state(Arc::clone(&ctx), 1024 * 1024);
        let hold_part = conc.rest_reply_bytes.try_take(256 * 1024).expect("hold");
        let tx_miss = rest_entry(
            State(conc.clone()),
            axum::http::Request::get(format!("/rest/tx/{zero}.json"))
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(
            tx_miss.status(),
            StatusCode::NOT_FOUND,
            "missing tx.json must not reserve full budget"
        );
        let info_ok = rest_entry(
            State(conc.clone()),
            axum::http::Request::get("/rest/chaininfo.json")
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(info_ok.status(), StatusCode::OK);
        let utxo_ok = rest_entry(
            State(conc.clone()),
            axum::http::Request::get(format!("/rest/getutxos/checkmempool/{zero}-0.json"))
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(
            utxo_ok.status(),
            StatusCode::OK,
            "1-outpoint getutxos.json must not reserve full budget"
        );
        let bad_hdr = rest_entry(
            State(conc.clone()),
            axum::http::Request::get(format!("/rest/headers/1/{}.bin", "z".repeat(200)))
                .body(Body::empty())
                .expect("request"),
        )
        .await;
        assert_eq!(
            bad_hdr.status(),
            StatusCode::BAD_REQUEST,
            "long malformed header hash must return 400 cleanly without panic"
        );
        drop(info_ok);
        drop(utxo_ok);
        drop(bad_hdr);
        drop(tx_miss);
        drop(hold_part);
        assert_eq!(conc.rest_reply_bytes.available(), 1024 * 1024);
    }

    // 3. When a route's metadata/header bound exceeds available budget, it
    //    refuses with 503 without calling dispatch_rest.
    let mut tight = rest_budget_state(Arc::clone(&ctx), BUDGET);
    tight.rest_reply_bytes = ReplyBytes::with_wait(BUDGET, Duration::from_millis(100));
    tight.rest_dispatch_hook = Some(Arc::clone(&hook));
    let hold = tight.rest_reply_bytes.try_take(1).expect("hold 1 B");
    let refused = rest_entry(
        State(tight.clone()),
        axum::http::Request::get(format!("/rest/headers/2000/{zero}.json?p11_1=nobuild"))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        refused.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "headers/2000.json must refuse before build when bound exceeds budget"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "REST request must refuse before dispatch_rest when bound does not fit"
    );
    drop(hold);

    // 4. While the REST store-read budget is held, a queued REST request does
    //    NOT hold rest_reply_bytes.
    ctx.query.set_api_read_budget(2);
    let sb = ctx.query.api_read_budget();
    let hold_store = sb.acquire(rbitcoin_query::ApiSurface::Rest).await;
    let st_sb = rest_budget_state(Arc::clone(&ctx), BUDGET);
    let queued = tokio::spawn(rest_entry(
        State(st_sb.clone()),
        axum::http::Request::get("/rest/chaininfo.json")
            .body(Body::empty())
            .expect("request"),
    ));
    wait_for_store_budget(&ctx).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        st_sb.rest_reply_bytes.available(),
        BUDGET,
        "REST request waiting on store budget must not hold reply bytes"
    );
    drop(hold_store);
    let ok = queued.await.unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let held = BUDGET - st_sb.rest_reply_bytes.available();
    let bytes = axum::body::to_bytes(ok.into_body(), BUDGET).await.unwrap();
    assert_eq!(
        held,
        bytes.len(),
        "REST reply permit must shrink to exact body.len() after build"
    );
    drop(bytes);
    assert_eq!(st_sb.rest_reply_bytes.available(), BUDGET);

    // 5. Realistic mempool estimate does not over-reserve 4 KiB/tx, and a
    //    stale empty-pool mempool/contents.json request re-reserves before
    //    encoding or linearizing (503 when only 512 B is freed after a tx is
    //    admitted).
    use crate::Admit as _;
    use bitcoin::hashes::Hash as _;
    let (ctx_mp, _dir_mp) = http_wait_ctx();
    assert!(ctx_mp.mempool.begin_pool_maintenance());
    // Pre-mine 101 empty blocks before spawning the timed waiter so only the
    // single mempool admit runs during the waiter's deadline window.
    let params = rbitcoin_consensus::ChainParams::regtest();
    let gen_hdr = ctx_mp
        .query
        .get_header(ctx_mp.query.tip_header_fk().unwrap().unwrap())
        .unwrap();
    let (tip_101, tip_time_101, cbs) = rbitcoin_query::pad_empty_from(
        &ctx_mp.query,
        &params,
        bitcoin::BlockHash::from_byte_array(gen_hdr.hash),
        gen_hdr.timestamp,
        1,
        101,
        2,
    );
    // Empty pool bound is ~256 B; even with 1 tx it stays under 2 KiB.
    assert!(ctx_mp.mempool.mempool_contents_size_bound(true) <= 256);
    let mut st_mp = rest_budget_state(Arc::clone(&ctx_mp), 4096);
    st_mp.rest_reply_bytes = ReplyBytes::with_wait(4096, Duration::from_secs(2));
    let mut blocker = st_mp
        .rest_reply_bytes
        .try_take(4086)
        .expect("near-full hold");
    let before_wait = st_mp.rest_reply_bytes.wait_count();
    let st_req = st_mp.clone();
    let req_task = tokio::spawn(rest_entry(
        State(st_req),
        axum::http::Request::get("/rest/mempool/contents.json?verbose=true")
            .body(Body::empty())
            .expect("request"),
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while st_mp.rest_reply_bytes.wait_count() == before_wait {
        assert!(tokio::time::Instant::now() < deadline, "never queued");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Admit a tx while the empty-pool waiter sleeps.
    let spend = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::MAX,
            witness: bitcoin::Witness::default(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50_0000_0000 - 1_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    ctx_mp.mempool.admit(&spend).expect("admit");
    assert!(
        ctx_mp.mempool.mempool_contents_size_bound(true) < 2048,
        "1-tx verbose bound must stay realistic (<2 KiB), got {}",
        ctx_mp.mempool.mempool_contents_size_bound(true)
    );
    ctx_mp
        .mempool
        .verbose_cluster_linearizations
        .store(0, Ordering::SeqCst);
    // Free 502 B more (512 B total > stale 256 B bound, < 1-tx ~1024 B bound).
    drop(blocker.split(502).expect("502 B split"));
    let resp = req_task.await.unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "stale empty-pool mempool/contents.json must refuse before encoding past reservation"
    );
    assert_eq!(
        ctx_mp
            .mempool
            .verbose_cluster_linearizations
            .load(Ordering::SeqCst),
        0,
        "mempool/contents.json must refuse before snapshotting/linearizing"
    );
    assert!(
        st_mp.rest_reply_bytes.wait_count() >= before_wait + 2,
        "must wait once on stale bound and again on NeedBytes resize (before={before_wait}, after={})",
        st_mp.rest_reply_bytes.wait_count()
    );
    drop(blocker);
    assert_eq!(st_mp.rest_reply_bytes.available(), 4096);

    // 6. Catch-up pool guard applies on /rest/mempool/contents.json just like
    //    getrawmempool.
    let (ctx_cu, _dir_cu) = http_wait_ctx();
    assert!(!ctx_cu.mempool.pool_maintained());
    let cu_gen = ctx_cu
        .query
        .get_header(ctx_cu.query.tip_header_fk().unwrap().unwrap())
        .unwrap();
    let (_, _, cu_cbs) = rbitcoin_query::pad_empty_from(
        &ctx_cu.query,
        &params,
        bitcoin::BlockHash::from_byte_array(cu_gen.hash),
        cu_gen.timestamp,
        1,
        101,
        1,
    );
    let cu_spend = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: cu_cbs[0],
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::MAX,
            witness: bitcoin::Witness::default(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50_0000_0000 - 1_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    ctx_cu.mempool.admit(&cu_spend).expect("admit catch-up");
    let st_cu = rest_budget_state(Arc::clone(&ctx_cu), BUDGET);
    let cu_resp = rest_entry(
        State(st_cu),
        axum::http::Request::get("/rest/mempool/contents.json")
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(cu_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let cu_body = axum::body::to_bytes(cu_resp.into_body(), BUDGET)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&cu_body).contains("Bitcoin is downloading blocks..."),
        "expected catch-up refusal, got {}",
        String::from_utf8_lossy(&cu_body)
    );

    // 7. Opcode-expanded CSV scriptPubKeys drive NeedBytes before encoding on
    //    both /rest/getutxos.json and /rest/block/<hash>.json.
    let csv_script = bitcoin::ScriptBuf::from_bytes(vec![0xb2; 4000]);
    let csv_tx = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: cbs[1],
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::MAX,
            witness: bitcoin::Witness::default(),
        }],
        output: (0..10)
            .map(|_| bitcoin::TxOut {
                value: bitcoin::Amount::from_sat(10_000),
                script_pubkey: csv_script.clone(),
            })
            .collect(),
    };
    let csv_txid = csv_tx.compute_txid();
    let csv_block = rbitcoin_consensus::mine_regtest_paying(
        tip_101,
        tip_time_101 + 10,
        102,
        bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        vec![csv_tx],
    );
    let csv_block_hash = csv_block.block_hash();
    rbitcoin_query::accept_and_connect_block(
        &ctx_mp.query,
        &params,
        rbitcoin_primitives::Height(102),
        &csv_block,
        rbitcoin_consensus::Milestone::NONE,
    )
    .expect("connect csv block");

    // 7a. getutxos.json: Phase-1 reserves 64 KiB, Phase-3 demands ~130_048 B
    //     (clamped to 128_000 B). Actual JSON is ~100 KB, so only the pre-build
    //     budget check refuses with 503 while 1 B is held.
    const UTXO_BUDGET: usize = 128_000;
    let mut st_utxo = rest_budget_state(Arc::clone(&ctx_mp), UTXO_BUDGET);
    st_utxo.rest_reply_bytes = ReplyBytes::with_wait(UTXO_BUDGET, Duration::from_millis(100));
    let hold_utxo = st_utxo.rest_reply_bytes.try_take(1).expect("hold 1 B");
    let before_utxo_wait = st_utxo.rest_reply_bytes.wait_count();
    let utxo_path = format!("/rest/getutxos/{csv_txid}-0.json");
    let utxo_refused = rest_entry(
        State(st_utxo.clone()),
        axum::http::Request::get(&utxo_path)
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        utxo_refused.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "getutxos.json with CSV script must refuse via NeedBytes before encoding"
    );
    assert!(
        st_utxo.rest_reply_bytes.wait_count() > before_utxo_wait,
        "getutxos.json must retry via NeedBytes wait"
    );
    drop(hold_utxo);
    let utxo_ok = rest_entry(
        State(st_utxo),
        axum::http::Request::get(&utxo_path)
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(utxo_ok.status(), StatusCode::OK);
    let utxo_body = axum::body::to_bytes(utxo_ok.into_body(), UTXO_BUDGET)
        .await
        .unwrap();
    assert!(
        utxo_body.len() < UTXO_BUDGET - 1,
        "actual getutxos.json ({}) must fit under UTXO_BUDGET - 1 ({}) so only pre-build ensure refuses",
        utxo_body.len(),
        UTXO_BUDGET - 1
    );

    // 7b. block/<hash>.json: Phase-1 reserves ~489 KiB, Phase-3 demands
    //     ~1.29 MB (clamped to 1_240_000 B). Actual JSON fits under 1_239_999 B,
    //     so only the pre-build budget check refuses with 503 while 1 B is held.
    const BLK_BUDGET: usize = 1_240_000;
    let mut st_blk = rest_budget_state(Arc::clone(&ctx_mp), BLK_BUDGET);
    st_blk.rest_reply_bytes = ReplyBytes::with_wait(BLK_BUDGET, Duration::from_millis(100));
    let hold_blk = st_blk.rest_reply_bytes.try_take(1).expect("hold 1 B");
    let before_blk_wait = st_blk.rest_reply_bytes.wait_count();
    let blk_path = format!("/rest/block/{csv_block_hash}.json");
    let blk_refused = rest_entry(
        State(st_blk.clone()),
        axum::http::Request::get(&blk_path)
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(
        blk_refused.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "block/<hash>.json with CSV outputs must refuse via NeedBytes before encoding"
    );
    assert!(
        st_blk.rest_reply_bytes.wait_count() > before_blk_wait,
        "block/<hash>.json must retry via NeedBytes wait"
    );
    drop(hold_blk);
    let blk_ok = rest_entry(
        State(st_blk),
        axum::http::Request::get(&blk_path)
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(blk_ok.status(), StatusCode::OK);
    let blk_body = axum::body::to_bytes(blk_ok.into_body(), BLK_BUDGET)
        .await
        .unwrap();
    assert!(
        blk_body.len() < BLK_BUDGET - 1,
        "actual block.json ({}) must fit under BLK_BUDGET - 1 ({}) so only pre-build ensure refuses",
        blk_body.len(),
        BLK_BUDGET - 1
    );
}
