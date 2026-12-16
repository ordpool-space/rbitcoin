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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;

#[test]
fn work_queue_zero_and_omitted_are_the_default() {
    assert_eq!(work_queue_permits(None), DEFAULT_RPC_WORK_QUEUE);
    assert_eq!(work_queue_permits(Some(0)), DEFAULT_RPC_WORK_QUEUE);
    assert_eq!(work_queue_permits(Some(4)), 4);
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
        alert_notify: None,
        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    }
}

/// `run_rpc` stores the bound address before the accept task is polled.
async fn connect_tcp(addr: SocketAddr) -> tokio::net::TcpStream {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(err) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "connect {addr}: {err}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
    }
}

async fn wait_for_store_budget(ctx: &rbitcoin_rpc::methods::RpcContext) {
    let waiters = {
        let active = ctx.active.lock().unwrap_or_else(|err| err.into_inner());
        Arc::clone(&active.store_budget_waiters)
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while waiters.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a caller blocked on the store budget");
}

async fn wait_for_template_prev(mp: &MempoolHub) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while mp.template_prev_waiters() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

#[tokio::test]
async fn long_socket_path_keeps_the_tcp_stop_flag() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-long-sock").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let sock = dir.path().join(format!("{}.sock", "s".repeat(200)));
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = Some(sock);
    let handle = run_rpc(cfg, q, None, None, None, None, None)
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
}

#[tokio::test]
async fn rpc_smoke_getblockcount_and_help() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-srv").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let mp =
        MempoolHub::open_with_weight(dir.join("mempool"), Arc::clone(&q), 300_000_000).unwrap();
    mp.set_relay_enabled(true);
    let mut cfg = regtest_rpc(dir.path());
    cfg.rest = true;
    let handle = run_rpc(cfg, q, Some(mp), None, None, None, None)
        .await
        .unwrap();

    let count = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "getblockcount",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    assert!(count["error"].is_null(), "{count}");
    assert_eq!(count["result"], 0);

    let help = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "help",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    assert!(help["error"].is_null(), "{help}");
    let s = help["result"].as_str().unwrap();
    assert!(s.contains("getblockchaininfo"));

    let mem = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "getmempoolinfo",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    assert!(mem["error"].is_null(), "{mem}");
    assert_eq!(mem["result"]["size"], 0);

    let chain = post_rpc(
        tcp_addr(&handle),
        &handle.auth,
        "getblockchaininfo",
        serde_json::json!([]),
    )
    .await
    .unwrap();
    assert!(chain["error"].is_null(), "{chain}");
    assert_eq!(chain["result"]["chain"], "regtest");

    let mut stream = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let bad = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
    stream.write_all(bad).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(
        text.contains("401") || text.contains("Unauthorized"),
        "{text}"
    );

    let mut rest = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    let get = b"GET /rest/chaininfo.json HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    rest.write_all(get).await.unwrap();
    let mut rest_buf = Vec::new();
    rest.read_to_end(&mut rest_buf).await.unwrap();
    let rest_text = String::from_utf8_lossy(&rest_buf);
    assert!(
        rest_text.contains("200") && rest_text.contains("regtest"),
        "{rest_text}"
    );

    handle.shutdown().await;
}

/// The scan is an ordinary RPC method: the TCP listener's auth middleware
/// runs before dispatch, so an unauthenticated body cannot start one.
#[tokio::test]
async fn gettxoutsetinfo_requires_tcp_auth() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-txoutset-auth").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, None, None, None, None, None).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let body = br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":[]}"#;
    let head = format!(
        "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    let text = String::from_utf8_lossy(&answer);
    assert!(
        text.contains("401") || text.contains("Unauthorized"),
        "{text}"
    );
    handle.shutdown().await;
}

/// A second scan is refused before it can take another blocking worker.
#[tokio::test]
async fn a_second_txoutsetinfo_is_rejected_while_one_runs() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (ctx, _dir) = http_wait_ctx();
    let state = gbt_app(ctx);
    let _held = state
        .scan_gate
        .clone()
        .try_acquire_owned()
        .expect("a fresh scan gate");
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

/// A busy scan must be refused before it parks on the only store permit.
#[tokio::test]
async fn a_busy_scan_is_rejected_before_the_store_budget() {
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
    let malformed = br#"{"jsonrpc":"2.0","method":"gettxoutsetinfo","params":1}"#;
    let response = rpc_post(
        State(state.clone()),
        axum::extract::Request::new(Body::from(malformed.as_slice())),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("malformed body");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).expect("json"),
        serde_json::json!({
            "jsonrpc": "2.0",
            "error": {"code": -32600, "message": "Params must be an array or object"},
            "id": null,
        })
    );
    let legacy = br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":1}"#;
    let response = rpc_post(
        State(state.clone()),
        axum::extract::Request::new(Body::from(legacy.as_slice())),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("legacy body");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).expect("json"),
        serde_json::json!({
            "result": null,
            "error": {"code": -32600, "message": "Params must be an array or object"},
            "id": 1,
        })
    );
    let body = br#"{"jsonrpc":"1.0","id":1,"method":"gettxoutsetinfo","params":[]}"#;
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        rpc_post(
            State(state),
            axum::extract::Request::new(Body::from(body.as_slice())),
        ),
    )
    .await
    .expect("a busy scan waited for the store budget");
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("busy body");
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains("already running"), "{text}");
}

#[tokio::test]
async fn rest_is_404_without_the_flag() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-rest-off").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, None, None, None, None, None).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut rest = tokio::net::TcpStream::connect(tcp_addr(&handle))
        .await
        .unwrap();
    let get = b"GET /rest/chaininfo.json HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    rest.write_all(get).await.unwrap();
    let mut buf = Vec::new();
    rest.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(text.contains("404"), "REST is off unless --rest: {text}");
    handle.shutdown().await;
}

async fn post_raw(
    addr: SocketAddr,
    auth: &RpcAuth,
    body: &[u8],
) -> (u16, Option<serde_json::Value>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, None, None, None, None, None).await.unwrap();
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
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let mp =
        MempoolHub::open_with_weight(dir.join("mempool"), Arc::clone(&q), 300_000_000).unwrap();
    mp.set_relay_enabled(true);
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, Some(mp), None, None, None, None)
        .await
        .unwrap();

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
    use std::time::Duration;
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-unread-body").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, None, None, None, None, None).await.unwrap();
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
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
        let before_end =
            tokio::time::timeout(Duration::from_millis(300), at_cap.read(&mut early)).await;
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
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
        tokio::time::timeout(Duration::from_secs(60), stalled.read_to_end(&mut answer))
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
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        stream.read_to_end(&mut answer),
    )
    .await
    .expect("answer")
    .expect("read answer");
    String::from_utf8_lossy(&answer).into_owned()
}

/// The first response bytes, read before any body is sent.
async fn answer_before_body(addr: SocketAddr, head: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut buf = vec![0u8; 512];
    let n = tokio::time::timeout(std::time::Duration::from_millis(400), stream.read(&mut buf))
        .await
        .expect("answer before any body bytes")
        .unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

#[tokio::test]
async fn oversized_bearer_body_is_413_and_small_body_still_runs() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{timeout, Duration};
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-body-cap").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, None, None, None, None, None).await.unwrap();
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

#[test]
fn rpc_body_caps_match_core_max_size_and_rest_two_mebibytes() {
    assert_eq!(RPC_MAX_HTTP_BODY, 32 * 1024 * 1024);
    assert_eq!(REST_MAX_HTTP_BODY, 2 * 1024 * 1024);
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
            TxOut {
                value: Amount::from_sat(value),
                script_pubkey: spk.clone(),
            }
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
    funding.header.merkle_root = funding.compute_merkle_root().expect("funding merkle");
    grind_regtest_pow(&mut funding.header);
    let txid = funding.txdata[0].compute_txid();
    hub.accept_block(funding).expect("fund the padded spends");
    hub.mine(99, ScriptBuf::from_bytes(vec![0x51]), Vec::new())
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
        output: vec![TxOut {
            value: Amount::from_sat(subsidy),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let block = mine_regtest_paying(
        hub.tip_hash().expect("mature tip"),
        hub.tip_header()
            .expect("mature header")
            .time
            .saturating_add(1),
        101,
        ScriptBuf::from_bytes(vec![0x51]),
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream.write_all(head.as_bytes()).await.expect("write head");
    stream.write_all(body).await.expect("write body");
    let mut buf = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        stream.read_to_end(&mut buf),
    )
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
    let hub = Arc::new(rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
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
    let handle = run_rpc(cfg, query, None, None, None, Some(hub), None)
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
    over.resize(RPC_MAX_HTTP_BODY + 1, b' ');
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
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn waitforblock_positional_hash_returns_current_tip() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-pos").expect("dir");
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let query = Arc::clone(&hub.query);
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, query, None, None, None, Some(Arc::clone(&hub)), None)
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
        "params": [hash]
    });
    let t0 = std::time::Instant::now();
    let (st, body) = post_raw(tcp_addr(&handle), &handle.auth, req.to_string().as_bytes()).await;
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json");
    assert!(
        body.get("error").is_none() || body["error"].is_null(),
        "{body}"
    );
    assert_eq!(body["result"]["hash"], hash, "{body}");
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(1),
        "positional waitforblock slept {:?}",
        t0.elapsed()
    );
    let named = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 3,
        "method": "waitfornewblock",
        "params": [0]
    });
    let t1 = std::time::Instant::now();
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        post_raw(
            tcp_addr(&handle),
            &handle.auth,
            named.to_string().as_bytes(),
        ),
    )
    .await
    .expect("waitfornewblock timeout 0 must return");
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json");
    assert_eq!(body["result"]["hash"], hash, "{body}");
    assert!(
        t1.elapsed() < std::time::Duration::from_secs(1),
        "waitfornewblock with timeout 0 slept {:?}",
        t1.elapsed()
    );
    let missing = "00".repeat(32);
    let short = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 4,
        "method": "waitforblock",
        "params": [missing, 50]
    });
    let t2 = std::time::Instant::now();
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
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
        t2.elapsed() < std::time::Duration::from_secs(1),
        "missing-hash waitforblock ignored the deadline: {:?}",
        t2.elapsed()
    );
    let gbt = serde_json::json!({
        "jsonrpc": "1.0",
        "id": 5,
        "method": "getblocktemplate",
        "params": [{"rules": ["segwit"], "longpollid": "0000000000000000000000000000000000000000000000000000000000000000"}]
    });
    let t3 = std::time::Instant::now();
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        post_raw(tcp_addr(&handle), &handle.auth, gbt.to_string().as_bytes()),
    )
    .await
    .expect("stale longpollid must not wait");
    assert_eq!(st, 200, "{body:?}");
    let body = body.expect("json");
    assert!(body["result"]["height"].is_number(), "{body}");
    assert!(
        t3.elapsed() < std::time::Duration::from_secs(1),
        "stale getblocktemplate longpoll slept {:?}",
        t3.elapsed()
    );
    published_tip_wakes_waitfornewblock(&handle, &hub).await;
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A short deadline still returns the JSON-RPC tip, not an empty 408.
/// The two-minute numeric cap is `wait_timeout_ms_caps_at_two_minutes`.
#[tokio::test]
async fn long_poll_deadline_returns_the_tip() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-cap").expect("dir");
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let query = Arc::clone(&hub.query);
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, query, None, None, None, Some(Arc::clone(&hub)), None)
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
    let started = std::time::Instant::now();
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(3),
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
        elapsed >= std::time::Duration::from_millis(100),
        "waitforblock returned before its deadline: {elapsed:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(2),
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
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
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
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("long-poll starts");
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "read timeout interrupted a complete RPC request"
    );
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    tokio::time::resume();
    let reply = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("long-poll deadline returns")
        .unwrap()
        .unwrap();
    assert_eq!(reply["result"]["height"], 0, "{reply}");
    assert!(reply["error"].is_null(), "{reply}");
    published_tip_wakes_waitfornewblock(&handle, &hub).await;
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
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
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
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
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("waitfornewblock parks before the tip");
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), Vec::new())
        .expect("publish a tip");
    let body = tokio::time::timeout(std::time::Duration::from_secs(10), waiter)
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
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let hub = Arc::new(hub);
    let query = Arc::clone(&hub.query);
    let handle = run_rpc(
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
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), Vec::new())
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
async fn waitfornewblock_positional_current_tip_does_not_sleep() {
    let node = stale_tip_node("rpc-wait-ct-pos").await;
    let start = Instant::now();
    let reply = post_rpc(
        tcp_addr(&node.handle),
        &node.handle.auth,
        "waitfornewblock",
        serde_json::json!([2_000, &node.last_seen]),
    )
    .await
    .expect("waitfornewblock");
    assert!(reply["error"].is_null(), "{reply}");
    assert_eq!(reply["result"]["hash"], node.tip, "{reply}");
    assert_eq!(reply["result"]["height"], 1, "{reply}");
    assert!(
        start.elapsed() < std::time::Duration::from_millis(1_000),
        "current_tip {} was not the baseline: waited {:?}",
        node.last_seen,
        start.elapsed()
    );
    node.handle.shutdown().await;
}

#[tokio::test]
async fn waitfornewblock_named_current_tip_is_accepted() {
    let node = stale_tip_node("rpc-wait-ct-named").await;
    let start = Instant::now();
    let reply = post_rpc(
        tcp_addr(&node.handle),
        &node.handle.auth,
        "waitfornewblock",
        serde_json::json!({"timeout": 2_000, "current_tip": &node.last_seen}),
    )
    .await
    .expect("waitfornewblock");
    assert!(
        reply["error"].is_null(),
        "named current_tip refused: {reply}"
    );
    assert_eq!(reply["result"]["height"], 1, "{reply}");
    assert!(
        start.elapsed() < std::time::Duration::from_millis(1_000),
        "named current_tip was accepted and ignored: waited {:?}",
        start.elapsed()
    );
    node.handle.shutdown().await;
}

#[tokio::test]
async fn waitfornewblock_current_tip_unknown_to_the_node_returns_the_tip() {
    let node = stale_tip_node("rpc-wait-ct-unknown").await;
    let start = Instant::now();
    let reply = post_rpc(
        tcp_addr(&node.handle),
        &node.handle.auth,
        "waitfornewblock",
        serde_json::json!([2_000, "11".repeat(32)]),
    )
    .await
    .expect("waitfornewblock");
    assert!(reply["error"].is_null(), "{reply}");
    assert_eq!(reply["result"]["hash"], node.tip, "{reply}");
    assert_eq!(reply["result"]["height"], 1, "{reply}");
    assert!(
        start.elapsed() < std::time::Duration::from_millis(1_000),
        "an unknown current_tip does not differ from the tip: waited {:?}",
        start.elapsed()
    );
    node.handle.shutdown().await;
}

#[tokio::test]
async fn waitfornewblock_uppercase_current_tip_naming_the_tip_still_waits() {
    let node = stale_tip_node("rpc-wait-ct-upper").await;
    let addr = tcp_addr(&node.handle);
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
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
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
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("an uppercase current_tip naming the tip parks the wait");
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "an uppercase current_tip naming the tip returned before the deadline"
    );
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    tokio::time::resume();
    let reply = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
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
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("dir");
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let handle = run_rpc(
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
    tokio::time::timeout(Duration::from_secs(5), denied.read_to_end(&mut reply))
        .await
        .expect("a 401 closes the connection")
        .unwrap();
    let reply = String::from_utf8_lossy(&reply);
    assert!(reply.starts_with("HTTP/1.1 401"), "{reply}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A client that stops reading a large reply loses the connection after the
/// write deadline instead of holding it and the buffered reply. A client
/// that trickles below the minimum rate is cut too.
#[tokio::test]
async fn unread_rpc_reply_hits_the_write_deadline() {
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const BODY: usize = 64 * 1024;
    let app = axum::Router::new().route("/", axum::routing::get(|| async { vec![0u8; BODY] }));
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(());

    // Reads the start of the reply, then nothing.
    let (server, mut client) = tokio::io::duplex(128);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: rpc\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let served = tokio::spawn(serve_rpc_connection(
        server,
        app.clone(),
        Duration::from_millis(200),
        64 * 1024,
        stop_rx.clone(),
    ));
    let mut head = [0u8; 12];
    client.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"HTTP/1.1 200", "the reply started");
    tokio::time::timeout(Duration::from_secs(5), served)
        .await
        .expect("an unread reply held the connection")
        .expect("the server task did not panic");
    drop(client);

    // Reads 64 bytes every 5 ms, far below the minimum rate.
    let (server, mut client) = tokio::io::duplex(128);
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: rpc\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let served = tokio::spawn(serve_rpc_connection(
        server,
        app,
        Duration::from_millis(200),
        1024 * 1024,
        stop_rx,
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
    tokio::time::timeout(Duration::from_secs(5), served)
        .await
        .expect("a trickled reply held the connection")
        .expect("the server task did not panic");
    assert!(
        total > 0 && total < BODY,
        "the trickled reply was not cut mid-way: {total} bytes"
    );
}

#[tokio::test]
async fn stalled_rpc_connections_expire_and_free_capacity() {
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = rbitcoin_store::testutil::TempDir::for_socket().expect("dir");
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let query = Arc::clone(&hub.query);
    let socket_path = cfg!(unix).then(|| dir.join("rpc.sock"));
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = socket_path.clone();
    cfg.rest = true;
    let handle = run_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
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
    let read = tokio::time::timeout(std::time::Duration::from_secs(2), extra.read(&mut buf)).await;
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
        tokio::time::timeout(Duration::from_secs(5), read_keepalive_reply(&mut socket))
            .await
            .expect("the unix socket answers while TCP is full");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
    for (i, stream) in held.iter_mut().enumerate() {
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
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
        let read = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut buf))
            .await
            .expect("unix keep-alive expires")
            .unwrap();
        assert_eq!(read, 0);
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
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
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-pool").expect("dir");
        let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
        let hub = rbitcoin_net::ChainHub::new(
            q,
            rbitcoin_consensus::ChainParams::regtest(),
            rbitcoin_consensus::Milestone::NONE,
        );
        hub.ensure_genesis().unwrap();
        let query = Arc::clone(&hub.query);
        let cfg = regtest_rpc(dir.path());
        let handle = run_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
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
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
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
                !waiter.is_finished() && std::time::Instant::now() < deadline,
                "waitforblock never reached the server"
            );
            tokio::task::yield_now().await;
        }
        let t0 = std::time::Instant::now();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(400),
            "named waitforblock held the blocking pool for {:?}",
            t0.elapsed()
        );
        assert!(
            !waiter.is_finished(),
            "named waitforblock returned before the pool probe"
        );
        waiter.abort();
        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[cfg(unix)]
#[tokio::test]
async fn received_tip_wait_is_local_to_a_listener_and_ends_on_disconnect() {
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio::time::timeout;

    let dir = rbitcoin_store::testutil::TempDir::for_socket().unwrap();
    let (ctx, _store) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
    hub.enable_rpc_wait_received_blocks();
    let readers = hub.register_ibd_tip_readers().unwrap();
    let socket = dir.join("rpc.sock");
    let mut cfg = regtest_rpc(dir.path());
    cfg.socket_path = Some(socket.clone());
    cfg.work_queue = Some(1);
    let handle = run_rpc(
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
async fn received_tip_wait_fails_closed_without_a_publication() {
    use serde_json::json;

    let (ctx, _dir) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
    hub.enable_rpc_wait_received_blocks();
    hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap();
    ctx.query.clear_published_tip();
    assert_eq!(ctx.query.tip_height().unwrap().0, 1);
    let methods = ["getblockcount", "getbestblockhash"];
    let batch = json!([
        {"jsonrpc":"2.0", "method":methods[0], "id":1},
        {"jsonrpc":"2.0", "method":methods[1], "id":2},
        {"jsonrpc":"2.0", "method":"uptime", "id":3},
    ]);
    let response = rpc_post(
        State(gbt_app(Arc::clone(&ctx))),
        axum::extract::Request::new(Body::from(batch.to_string())),
    )
    .await;
    let bytes = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let replies: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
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

#[tokio::test]
async fn received_tip_wait_allows_concurrent_clients_on_one_listener() {
    use std::time::Duration;
    use tokio::time::timeout;

    let (ctx, _dir) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
    hub.enable_rpc_wait_received_blocks();
    let readers = hub.register_ibd_tip_readers().unwrap();
    let mut app = gbt_app(Arc::clone(&ctx));
    app.work_queue = Arc::new(Semaphore::new(1));
    let deadline = Duration::from_secs(5);
    let mut tasks = Vec::new();
    for method in ["getblockcount", "getbestblockhash", "getblockcount"] {
        let req = serde_json::json!({"jsonrpc":"2.0", "method":method, "id":1});
        let mut read = tokio::spawn(rpc_post(
            State(app.clone()),
            axum::extract::Request::new(Body::from(req.to_string())),
        ));
        tokio::select! {
            res = &mut read => panic!("read completed before IBD was idle: {}",res.unwrap().status()),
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

#[tokio::test(start_paused = true)]
async fn received_tip_wait_deadline_includes_sampling_and_readmission() {
    use std::time::Duration;
    use tokio::time::{advance, timeout};

    for stall in ["tip-accept", "work", "store"] {
        let (ctx, _dir) = http_wait_ctx();
        let hub = ctx.chain.as_ref().unwrap();
        hub.enable_rpc_wait_received_blocks();
        let readers = hub.register_ibd_tip_readers().unwrap();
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
        let lane = (stall == "tip-accept").then(|| {
            rbitcoin_net::tip_accept::begin_job();
            rbitcoin_net::tip_accept::InflightEnd
        });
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
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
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
    use std::time::Duration;
    use tokio::time::timeout;

    let (ctx, _dir) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
    let old_tip = hub
        .mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
        .unwrap()[0];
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
    rbitcoin_net::tip_accept::begin_job();
    let _reorg = rbitcoin_net::tip_accept::InflightEnd;
    ctx.query.disconnect_tip().unwrap();
    assert_eq!(ctx.query.tip_height().unwrap().0, 0);
    drop(disk);
    drop(work);
    let mut results = Vec::new();
    for request in [best, count] {
        let response = timeout(deadline, request).await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        results.push(reply["result"].clone());
    }
    assert_eq!(
        results,
        [serde_json::json!(old_tip.to_string()), serde_json::json!(1)]
    );
}

#[tokio::test]
async fn received_tip_wait_does_not_serialize_reads_after_ibd() {
    use std::time::Duration;
    use tokio::time::timeout;

    let (ctx, _dir) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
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
    rbitcoin_net::tip_accept::begin_job();
    let held = rbitcoin_net::tip_accept::InflightEnd;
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

#[tokio::test]
async fn received_tip_wait_leaves_one_slot_rpc_queue_and_store_budget_available() {
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::timeout;

    let (ctx, _dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(1);
    let hub = ctx.chain.as_ref().unwrap();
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
        let bytes = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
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
async fn received_tip_wait_busy_only_refuses_the_contended_batch_items() {
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::timeout;

    let (ctx, _dir) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
    hub.enable_rpc_wait_received_blocks();
    let readers = hub.register_ibd_tip_readers().unwrap();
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
    let notify = json!({"jsonrpc":"2.0", "method":"getblockcount"});
    let admin = json!({"jsonrpc":"2.0", "method":"getrpcinfo", "id":3});
    let deadline = Duration::from_secs(5);
    let parked = tokio::spawn(post(count.clone()));
    timeout(deadline, readers.requested()).await.unwrap();

    let batch = json!([count, admin, notify, best, {"jsonrpc":"2.0", "method":"uptime", "id":4}]);
    let response = timeout(deadline, post(batch)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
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

#[tokio::test]
async fn received_tip_wait_preserves_batch_errors_and_notifications() {
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::timeout;

    let (ctx, _dir) = http_wait_ctx();
    let hub = ctx.chain.as_ref().unwrap();
    hub.enable_rpc_wait_received_blocks();
    let readers = hub.register_ibd_tip_readers().unwrap();
    let batch = json!([
        {"jsonrpc":"2.0", "method":"getblockcount", "params":{"unknown":true}, "id":1},
        {"jsonrpc":"2.0", "method":"getbestblockhash", "id":2},
        {"jsonrpc":"2.0", "method":"getblockcount"},
        {"jsonrpc":"2.0", "method":"getblockcount", "params":1},
        {"jsonrpc":"2.0", "method":"uptime", "id":3}
    ]);
    let read = tokio::spawn(rpc_post(
        State(gbt_app(Arc::clone(&ctx))),
        axum::extract::Request::new(Body::from(batch.to_string())),
    ));
    let deadline = Duration::from_secs(5);
    timeout(deadline, readers.requested()).await.unwrap();
    drop(readers);
    let response = timeout(deadline, read).await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply.as_array().unwrap().len(), 4);
    assert_eq!(reply[0]["error"]["code"], -8);
    assert_eq!(reply[1]["id"], 2);
    assert_eq!(reply[1]["error"]["code"], -1);
    assert_eq!(reply[2]["id"], serde_json::Value::Null);
    assert_eq!(reply[2]["error"]["code"], -32600);
    assert_eq!(reply[3]["id"], 3);
    assert!(reply[3]["result"].is_number());
}

#[tokio::test]
async fn long_poll_does_not_hold_the_work_queue() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-queue").expect("dir");
    let q = Query::open_or_create_tiny(dir.join("store")).unwrap();
    let hub = rbitcoin_net::ChainHub::new(
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let query = Arc::clone(&hub.query);
    let mut cfg = regtest_rpc(dir.path());
    cfg.work_queue = Some(1);
    let handle = run_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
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
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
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
    tokio::time::timeout(std::time::Duration::from_millis(500), handle.shutdown())
        .await
        .expect("closing the listener must not await the long-poll deadline");
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    let mut buf = [0; 1];
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_millis(500), idle.read(&mut buf))
            .await
            .expect("idle connection closes during shutdown")
            .unwrap(),
        0
    );
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    tokio::time::resume();
    let (st, body) = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("in-flight reply finishes after listener shutdown")
        .expect("client receives a complete HTTP response");
    assert_eq!(st, 200, "{body:?}");
    assert_eq!(body.expect("long-poll tip")["result"]["height"], 0);
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(25)).await;
    tokio::time::resume();
    let mut response = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        stalled.read_to_string(&mut response),
    )
    .await
    .expect("stalled body still expires during shutdown")
    .unwrap();
    assert!(response.starts_with("HTTP/1.1 408"), "{response}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn rpc_work_queue_exceeded() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wq").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let mp =
        MempoolHub::open_with_weight(dir.join("mempool"), Arc::clone(&q), 300_000_000).unwrap();
    let mut cfg = regtest_rpc(dir.path());
    cfg.work_queue = Some(1);
    let handle = run_rpc(cfg, q, Some(mp), None, None, None, None)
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
    let arr = body
        .as_ref()
        .and_then(|v| v.as_array())
        .expect("batch json");
    assert_eq!(arr.len(), 2, "{body:?}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `work_queue: Some(0)` is the default depth, so a live listener cannot
/// start with an empty queue. Call the handler with zero tickets.
#[tokio::test]
async fn empty_work_queue_is_http_503() {
    let (ctx, dir) = http_wait_ctx();
    let state = AppState {
        ctx,
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(0)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: true,
    };
    let response = rpc_post(
        State(state),
        axum::extract::Request::new(Body::from(
            br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#.as_slice(),
        )),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(response.into_body(), 64)
        .await
        .expect("503 body");
    assert_eq!(&body[..], b"Work queue depth exceeded\n");
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A built REST reply holds its bytes of the budget until its body is gone.
/// While the budget is spent a new REST request is 503 and nothing is built.
/// A reply larger than the whole budget still goes out alone.
#[tokio::test]
async fn unwritten_rest_replies_hold_the_byte_budget() {
    const BUDGET: usize = 16;
    let (state, dir) = rest_budget_state(BUDGET);
    let rest_reply_bytes = state.rest_reply_bytes.clone();
    let get = || {
        rest_entry(
            State(state.clone()),
            axum::http::Request::get("/rest/chaininfo.json")
                .body(Body::empty())
                .expect("request"),
        )
    };
    let held = get().await;
    assert_eq!(held.status(), StatusCode::OK);
    assert_eq!(
        rest_reply_bytes.available(),
        0,
        "a reply over the budget takes all of it"
    );

    let refused = get().await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(refused.into_body(), 64)
        .await
        .expect("503 body");
    assert_eq!(&body[..], b"Work queue depth exceeded\n");

    let body = axum::body::to_bytes(held.into_body(), 1 << 20)
        .await
        .expect("held body");
    let v: serde_json::Value = serde_json::from_slice(&body).expect("chaininfo json");
    assert_eq!(v["chain"], "regtest");
    // One frame is collected without a copy, so `body` is the reply itself.
    drop(body);
    assert_eq!(rest_reply_bytes.available(), BUDGET);

    let again = get().await;
    assert_eq!(again.status(), StatusCode::OK);
    drop(again);
    assert_eq!(
        rest_reply_bytes.available(),
        BUDGET,
        "a dropped body returns its bytes"
    );
    let _ = std::fs::remove_dir_all(dir.path());
}

fn rest_budget_state(budget: usize) -> (AppState, rbitcoin_store::testutil::TempDir) {
    let (ctx, dir) = http_wait_ctx();
    let state = AppState {
        ctx,
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(1)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(4)),
        rest_reply_bytes: ReplyBytes::new(budget),
        rest: true,
        require_auth: true,
    };
    (state, dir)
}

/// A reply larger than the budget waits for the replies still unwritten
/// instead of being built and refused. While it waits, a new request is 503
/// before anything is built, so smaller replies do not keep it out.
#[tokio::test]
async fn a_reply_over_the_budget_waits_for_unwritten_replies() {
    const BUDGET: usize = 16;
    let (state, dir) = rest_budget_state(BUDGET);
    let rest_reply_bytes = state.rest_reply_bytes.clone();
    let get = |state: AppState| {
        rest_entry(
            State(state),
            axum::http::Request::get("/rest/chaininfo.json")
                .body(Body::empty())
                .expect("request"),
        )
    };
    let unwritten = rest_reply_bytes.body(vec![0]).await.expect("budget free");
    let large = tokio::spawn(get(state.clone()));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while rest_reply_bytes.available() > 0 && !large.is_finished() {
        assert!(tokio::time::Instant::now() < deadline, "reply never queued");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        !large.is_finished(),
        "refused, not waiting: {:?}",
        large.await
    );
    let refused = get(state.clone()).await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(unwritten);
    let large = large.await.expect("join");
    assert_eq!(large.status(), StatusCode::OK);
    drop(large);
    assert_eq!(rest_reply_bytes.available(), BUDGET);
    let _ = std::fs::remove_dir_all(dir.path());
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
}

/// Hyper drops the body once it has queued the last frame, and that frame
/// can sit in its write queue while the client stops reading. The budget
/// covers the reply's memory, so it comes back only when the last frame
/// handed out is dropped too, not when the body is.
#[tokio::test]
async fn a_queued_last_frame_keeps_the_reply_bytes() {
    use hyper::body::Body as _;
    const BUDGET: usize = 1 << 20;
    let (state, dir) = rest_budget_state(BUDGET);
    let rest_reply_bytes = state.rest_reply_bytes.clone();
    let reply = rest_entry(
        State(state),
        axum::http::Request::get("/rest/chaininfo.json")
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(reply.status(), StatusCode::OK);
    let mut body = reply.into_body();
    let frame = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
        .await
        .expect("a frame")
        .expect("no error");
    assert!(body.is_end_stream(), "chaininfo is one frame");
    drop(body);
    let held = BUDGET - rest_reply_bytes.available();
    assert!(held > 0, "the queued last frame still holds its bytes");
    drop(frame);
    assert_eq!(rest_reply_bytes.available(), BUDGET);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A reply over two slices goes out as full slices in order, then the tail,
/// and the size hint counts down what is left. Any one slice still held keeps
/// the reply's bytes after the body and the other slices are dropped.
#[tokio::test]
async fn a_multi_slice_reply_keeps_its_bytes_while_any_slice_lives() {
    use hyper::body::Body as _;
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

/// A later long-poll drops the work-queue slot. A slot taken during the wait
/// is waited for, not reported as a queue error. The calls that follow still
/// run. A POST that has not run a call is still 503.
#[tokio::test]
async fn batch_waits_to_retake_the_queue_after_a_long_poll() {
    let (ctx, dir) = http_wait_ctx();
    let work_queue = Arc::new(Semaphore::new(1));
    let state = AppState {
        ctx: Arc::clone(&ctx),
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::clone(&work_queue),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: true,
    };
    let batch = serde_json::json!([
        {"jsonrpc":"1.0","id":1,"method":"getblockcount"},
        {"jsonrpc":"1.0","id":2,"method":"waitfornewblock","params":[60_000]},
        {"jsonrpc":"1.0","id":3,"method":"getblockcount"}
    ]);
    let waiter = tokio::spawn(async move {
        rpc_post(
            State(state),
            axum::extract::Request::new(Body::from(batch.to_string())),
        )
        .await
    });
    // getblockcount takes the only slot. The batch drops it before the
    // long-poll shows in getrpcinfo.
    wait_for_active_call(&ctx.active, "waitfornewblock", true).await;
    let held = work_queue
        .clone()
        .try_acquire_owned()
        .expect("slot free during the long-poll");
    ctx.chain
        .as_ref()
        .expect("chain")
        .mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), Vec::new())
        .expect("publish a tip");
    wait_for_active_call(&ctx.active, "waitfornewblock", false).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(
        !waiter.is_finished(),
        "the batch must wait for a work-queue slot after the long-poll"
    );
    drop(held);
    let response = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
        .await
        .expect("batch finishes after the slot is free")
        .expect("rpc task");
    assert_eq!(response.status(), StatusCode::OK, "{response:?}");
    let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024)
        .await
        .expect("body");
    let v: serde_json::Value = serde_json::from_slice(&bytes).expect("json array");
    let arr = v.as_array().expect("array");
    assert_eq!(arr.len(), 3, "{v}");
    for call in arr {
        assert!(call["error"].is_null(), "{v}");
        assert!(!call["result"].is_null(), "{v}");
    }
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A closed store budget must not be reached when the work queue is already
/// empty. Acquiring that semaphore would wait forever.
#[tokio::test]
async fn full_work_queue_is_503_before_the_store_budget() {
    let (ctx, dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(0);
    let state = AppState {
        ctx,
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(0)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: true,
    };
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        rpc_post(
            State(state),
            axum::extract::Request::new(Body::from(
                br#"{"jsonrpc":"1.0","id":1,"method":"getbestblockhash"}"#.as_slice(),
            )),
        ),
    )
    .await
    .expect("503 must not wait on the store budget");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// A long-poll whose work queue is already full is HTTP 503 before it waits
/// on the store budget. Budget 0 would otherwise park the tip poll forever.
#[tokio::test]
async fn long_poll_queue_full_is_503_before_the_store_budget() {
    let (ctx, dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(0);
    let state = AppState {
        ctx,
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(0)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: true,
    };
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        rpc_post(
            State(state),
            axum::extract::Request::new(Body::from(
                br#"{"jsonrpc":"1.0","id":1,"method":"waitfornewblock","params":[5000]}"#
                    .as_slice(),
            )),
        ),
    )
    .await
    .expect("503 must not wait on the store budget");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let _ = std::fs::remove_dir_all(dir.path());
}

/// REST reads count against REST's ceiling of the store-read budget: with
/// a budget of two and the other surfaces on, REST may hold one permit, so
/// with it held a REST request waits although the budget has room. REST can
/// never hold every permit the other readers share.
#[tokio::test]
async fn rest_waits_at_its_ceiling_of_the_store_budget() {
    use rbitcoin_query::ApiSurface::Rest;

    let (ctx, dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(2);
    let budget = ctx.query.api_read_budget();
    assert_eq!(budget.ceil(Rest), 1, "one short of a budget of two");
    let hold = budget.acquire(Rest).await;
    let state = || AppState {
        ctx: Arc::clone(&ctx),
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(4)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: true,
        require_auth: false,
    };
    let get = |st: AppState| {
        tokio::spawn(rest_entry(
            State(st),
            axum::extract::Request::builder()
                .uri("/rest/chaininfo.json")
                .body(Body::empty())
                .unwrap(),
        ))
    };
    let a = get(state());
    wait_for_store_budget(&ctx).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!a.is_finished(), "REST read at its ceiling");
    assert_eq!(budget.available(), 1, "the budget has room");
    assert_eq!(budget.waiting(Rest), 1);
    drop(hold);
    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), a)
        .await
        .expect("REST finishes")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    // The limits come from the configured budget and the surfaces on, not
    // from what happens to be free when the listener binds.
    ctx.query
        .set_api_surfaces(&[rbitcoin_query::ApiSurface::Rpc, Rest]);
    ctx.query.set_api_read_budget(8);
    let budget = ctx.query.api_read_budget();
    assert_eq!((budget.min(Rest), budget.ceil(Rest)), (4, 7));
    let _ = std::fs::remove_dir_all(&dir);
}

/// JSON-RPC reads count against RPC's ceiling, as REST's do: with a budget
/// of two and the other surfaces on, RPC may hold one permit, so with it
/// held a store-reading call waits although the budget has room. RPC can
/// never hold every permit Electrum, Esplora and REST read through.
#[tokio::test]
async fn rpc_waits_at_its_ceiling_of_the_store_budget() {
    use rbitcoin_query::ApiSurface::Rpc;

    let (ctx, dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(2);
    let budget = ctx.query.api_read_budget();
    assert_eq!(budget.ceil(Rpc), 1, "one short of a budget of two");
    let hold = budget.acquire(Rpc).await;
    let state = || AppState {
        ctx: Arc::clone(&ctx),
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(4)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: false,
    };
    let post = |st: AppState| {
        tokio::spawn(rpc_post(
            State(st),
            axum::extract::Request::new(Body::from(
                br#"{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[0]}"#.as_slice(),
            )),
        ))
    };
    let a = post(state());
    wait_for_store_budget(&ctx).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!a.is_finished(), "RPC read at its ceiling");
    assert_eq!(budget.available(), 1, "the budget has room");
    assert_eq!(budget.waiting(Rpc), 1);
    drop(hold);
    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), a)
        .await
        .expect("RPC finishes")
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `getblockcount` reads the in-memory tip. It must finish while the only
/// store permit is held, including a batch of calls that also skip the store.
#[tokio::test]
async fn getblockcount_finishes_while_the_store_permit_is_held() {
    let (ctx, dir) = http_wait_ctx();
    ctx.query.set_api_read_budget(1);
    let budget = ctx.query.api_read_budget();
    let hold = budget.acquire(rbitcoin_query::ApiSurface::Electrum).await;
    let state = AppState {
        ctx: Arc::clone(&ctx),
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: false,
    };
    let one = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        rpc_post(
            State(state),
            axum::extract::Request::new(Body::from(
                br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#.as_slice(),
            )),
        ),
    )
    .await
    .expect("getblockcount waited on a store permit");
    assert_eq!(one.status(), StatusCode::OK);
    let batch_state = AppState {
        ctx: Arc::clone(&ctx),
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: false,
    };
    let batch = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        rpc_post(
            State(batch_state),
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
    let mixed_state = AppState {
        ctx: Arc::clone(&ctx),
        auth: RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(Semaphore::new(4)),
        scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
        rest_queue: Arc::new(Semaphore::new(1)),
        rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
        rest: false,
        require_auth: false,
    };
    let mixed_call = tokio::spawn(async move {
        rpc_post(
            State(mixed_state),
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
    let mixed_response = tokio::time::timeout(std::time::Duration::from_secs(2), mixed_call)
        .await
        .expect("mixed batch finishes after the permit")
        .expect("join");
    assert_eq!(mixed_response.status(), StatusCode::OK);
    assert_eq!(budget.available(), 1);
    let _ = std::fs::remove_dir_all(dir.path());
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
        let (ctx, dir) = http_wait_ctx();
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
        let state = AppState {
            ctx: Arc::clone(&ctx),
            auth: RpcAuth::new("test-token"),
            cookie: None,
            work_queue: Arc::new(Semaphore::new(4)),
            scan_gate: std::sync::Arc::new(tokio::sync::Semaphore::new(1)),
            received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
            rest_queue: Arc::new(Semaphore::new(1)),
            rest_reply_bytes: ReplyBytes::new(REST_REPLY_BYTES),
            rest: false,
            require_auth: false,
        };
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
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while budget.available() != 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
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
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), call)
            .await
            .expect("read finishes once the pool thread is free")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        let _ = parked.await;
        let _ = std::fs::remove_dir_all(dir.path());
    });
}

/// A long-poll waits without the disk permit, so one HDD slot still serves
/// `getblockcount`.
#[tokio::test]
async fn long_poll_does_not_hold_the_store_budget() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-wait-budget").expect("dir");
    let hub = rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let query = Arc::clone(&hub.query);
    query.set_api_read_budget(1);
    let mut cfg = regtest_rpc(dir.path());
    cfg.work_queue = Some(4);
    let handle = run_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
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
    wait_for_active_call(&handle.active, "waitfornewblock", true).await;
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        post_raw(
            tcp_addr(&handle),
            &handle.auth,
            br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
        ),
    )
    .await
    .expect("getblockcount while a long-poll holds no disk permit");
    assert_eq!(st, 200, "{body:?}");
    assert!(!waiter.is_finished(), "long-poll returned before the probe");
    waiter.abort();
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn batched_long_poll_does_not_hold_the_store_budget() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-batch-wait-budget").expect("dir");
    let hub = rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    );
    hub.ensure_genesis().unwrap();
    let query = Arc::clone(&hub.query);
    query.set_api_read_budget(1);
    let mut cfg = regtest_rpc(dir.path());
    cfg.work_queue = Some(4);
    let handle = run_rpc(cfg, query, None, None, None, Some(Arc::new(hub)), None)
        .await
        .unwrap();
    let addr = tcp_addr(&handle);
    let auth = handle.auth.clone();
    let waiter = tokio::spawn(async move {
        let body = serde_json::json!([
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
        ])
        .to_string();
        post_raw(addr, &auth, body.as_bytes()).await
    });
    wait_for_active_call(&handle.active, "waitfornewblock", true).await;
    let (st, body) = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        post_raw(
            tcp_addr(&handle),
            &handle.auth,
            br#"{"jsonrpc":"1.0","id":1,"method":"getblockcount"}"#,
        ),
    )
    .await
    .expect("getblockcount while a batched long-poll holds no disk permit");
    assert_eq!(st, 200, "{body:?}");
    assert!(
        !waiter.is_finished(),
        "batched long-poll returned before the probe"
    );
    waiter.abort();
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn plain_getblocktemplate_keeps_the_work_queue() {
    let plain = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "rules": ["segwit"] }]
    });
    assert!(!call_waits_without_work_queue(&plain));
    let named = serde_json::json!({
        "method": "getblocktemplate",
        "params": { "template_request": { "rules": ["segwit"] } }
    });
    assert!(!call_waits_without_work_queue(&named));
    let null_id = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "longpollid": null, "rules": ["segwit"] }]
    });
    assert!(!call_waits_without_work_queue(&null_id));
    let proposal = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "mode": "proposal", "longpollid": "aa", "data": "00" }]
    });
    assert!(!call_waits_without_work_queue(&proposal));
    let bad_mode = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "mode": 1, "longpollid": "aa" }]
    });
    assert!(!call_waits_without_work_queue(&bad_mode));
    let waiting = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "longpollid": "ab" }]
    });
    assert!(call_waits_without_work_queue(&waiting));
    let named_wait = serde_json::json!({
        "method": "getblocktemplate",
        "params": { "template_request": { "longpollid": 1 } }
    });
    assert!(call_waits_without_work_queue(&named_wait));
    let height = serde_json::json!({ "method": "waitforblockheight", "params": [1] });
    assert!(call_waits_without_work_queue(&height));
    let count = serde_json::json!({ "method": "getblockcount" });
    assert!(!call_waits_without_work_queue(&count));
}

fn gbt_prev_ctx() -> (
    Arc<rbitcoin_rpc::methods::RpcContext>,
    rbitcoin_store::testutil::TempDir,
    Arc<MempoolHub>,
) {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-gbt-prev").expect("temp dir");
    let hub = Arc::new(rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(dir.path().join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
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
        mempool: Some(Arc::clone(&mp)),
        network: Network::Regtest,
        start: Instant::now(),
        stop: rbitcoin_rpc::methods::StopFlag::new(false),
        connections: Arc::new(AtomicU64::new(0)),
        initial_block_download: Arc::new(AtomicBool::new(false)),
        subversion: "/rbitcoin:test/".into(),
        regtest: None,
        peers: None,
        chain: Some(hub),
        addrman: None,
        logpath: String::new(),
        active: Arc::new(std::sync::Mutex::new(
            rbitcoin_rpc::methods::RpcActive::default(),
        )),
        alert_notify: None,
        alert_fired: Arc::new(AtomicBool::new(false)),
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
    }
}

/// Template selection runs after the disk permit is dropped, so one budget
/// still serves `getbestblockhash` while the template is being chosen.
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
        let (ctx, dir, _mp) = gbt_prev_ctx();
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
        let entered =
            std::thread::spawn(move || gate.wait_entered(std::time::Duration::from_secs(2)))
                .join()
                .expect("gate wait");
        assert!(entered, "template selection did not start");
        let hash_state = gbt_app(Arc::clone(&ctx));
        let hash = tokio::time::timeout(
            std::time::Duration::from_secs(2),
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
        _clear.0.release();
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), gbt)
            .await
            .expect("template finishes after selection")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        let _ = std::fs::remove_dir_all(dir.path());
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
        let (ctx, dir, mp) = gbt_prev_ctx();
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
        let count = tokio::time::timeout(
            std::time::Duration::from_secs(2),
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
        let t0 = std::time::Instant::now();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(400),
            "plain getblocktemplate held the blocking pool for {:?}",
            t0.elapsed()
        );
        release.send(()).unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), gbt)
            .await
            .expect("template finishes after the hold")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        holder.join().unwrap();
        let _ = std::fs::remove_dir_all(dir.path());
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
        let (ctx, dir, mp) = gbt_prev_ctx();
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
        let count = tokio::time::timeout(
            std::time::Duration::from_secs(2),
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
        let t0 = std::time::Instant::now();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(400),
            "template long-poll held the blocking pool for {:?}",
            t0.elapsed()
        );
        ctx.stop.store(true, Ordering::SeqCst);
        release.send(()).unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("long-poll finishes after stop")
            .expect("join");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let bytes = axum::body::to_bytes(response.into_body(), 8 * 1024)
            .await
            .expect("body");
        let v: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(v["error"]["message"], "Shutting down", "{v}");
        holder.join().unwrap();
        let _ = std::fs::remove_dir_all(dir.path());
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
        let (ctx, dir, mp) = gbt_prev_ctx();
        let hub = ctx.chain.as_ref().expect("chain").clone();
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
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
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
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), gbt)
            .await
            .expect("template finishes after the permit")
            .expect("join");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let v: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(
            v["result"]["previousblockhash"].as_str(),
            Some(new_hash.to_string().as_str()),
            "{v}"
        );
        let _ = std::fs::remove_dir_all(dir.path());
    });
}

#[allow(clippy::cognitive_complexity)] // one listener, envelope junk table
#[tokio::test]
async fn jsonrpc_envelope_junk_and_auth() {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-env").expect("temp dir");
    let q = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let mp =
        MempoolHub::open_with_weight(dir.join("mempool"), Arc::clone(&q), 300_000_000).unwrap();
    let cfg = regtest_rpc(dir.path());
    let handle = run_rpc(cfg, q, Some(mp), None, None, None, None)
        .await
        .unwrap();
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    let _ = std::fs::remove_dir_all(&dir);
}

async fn http_verb(
    addr: SocketAddr,
    verb: &str,
    path: &str,
    auth: &RpcAuth,
    body: &[u8],
) -> (u16, Option<serde_json::Value>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    request_body_after(
        addr,
        "POST",
        "/",
        authorization,
        body,
        std::time::Duration::ZERO,
    )
    .await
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
    let query = Arc::new(Query::open_or_create_tiny(dir.join("store")).unwrap());
    let without_cookie = regtest_rpc(dir.path());
    let handle = run_rpc(
        without_cookie,
        Arc::clone(&query),
        None,
        None,
        None,
        None,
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
    let err = match run_rpc(
        socket_only,
        Arc::clone(&query),
        None,
        None,
        None,
        None,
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
    let err = match run_rpc(
        with_cookie(),
        Arc::clone(&query),
        None,
        None,
        None,
        None,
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
    let handle = run_rpc(with_cookie(), query, None, None, None, None, None)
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
    let err = run_rpc(cfg, q, None, None, None, None, None)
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
    let handle = run_rpc(cfg, q, None, None, None, None, None).await.unwrap();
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(at) = listed_since(active, method) {
                if previous != Some(at) {
                    return at;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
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
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut current = None;
        let mut since = std::time::Instant::now();
        loop {
            match listed_since(active, method) {
                Some(at) if at != previous => {
                    if current != Some(at) {
                        current = Some(at);
                        since = std::time::Instant::now();
                    } else if since.elapsed() >= std::time::Duration::from_millis(50) {
                        return at;
                    }
                }
                _ => current = None,
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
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
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while seen() != listed {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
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

fn http_wait_ctx_on(
    network: Network,
) -> (
    Arc<rbitcoin_rpc::methods::RpcContext>,
    rbitcoin_store::testutil::TempDir,
) {
    let dir = rbitcoin_store::testutil::TempDir::labeled("rpc-http-wait").expect("temp dir");
    let hub = Arc::new(rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
    ));
    hub.ensure_genesis().unwrap();
    let ctx = Arc::new(rbitcoin_rpc::methods::RpcContext {
        query: Arc::clone(&hub.query),
        mempool: None,
        network,
        start: Instant::now(),
        stop: rbitcoin_rpc::methods::StopFlag::new(false),
        connections: Arc::new(AtomicU64::new(0)),
        initial_block_download: Arc::new(AtomicBool::new(false)),
        subversion: "/rbitcoin:test/".into(),
        regtest: None,
        peers: None,
        chain: Some(hub),
        addrman: None,
        logpath: String::new(),
        active: Arc::new(std::sync::Mutex::new(
            rbitcoin_rpc::methods::RpcActive::default(),
        )),
        alert_notify: None,
        alert_fired: Arc::new(AtomicBool::new(false)),

        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    });
    (ctx, dir)
}

/// `feature_shutdown.py`: a wait parked on the async side is still an
/// active command.
#[tokio::test]
async fn http_wait_is_an_active_command_while_it_waits() {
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
            t0.elapsed() < std::time::Duration::from_secs(2),
            "waitfornewblock never showed as active: {names:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    ctx.stop.store(true, Ordering::SeqCst);
    assert_eq!(waiter.await.unwrap(), vec![true]);
    assert!(ctx.active.lock().unwrap().is_empty(), "the wait left");
}

#[tokio::test]
async fn http_wait_stop_flag_returns_before_the_deadline() {
    let (ctx, _dir) = http_wait_ctx();
    ctx.stop.store(true, Ordering::SeqCst);
    let wait = serde_json::json!({ "method": "waitfornewblock", "params": [60_000] });
    let t0 = Instant::now();
    assert_eq!(satisfy_http_wait(&ctx, &wait).await, vec![true]);
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(1),
        "stop must end waitfornewblock before the 60s timeout"
    );
    let current = format!(
        "{}0",
        rbitcoin_rpc::methods::tip_hash_height(&ctx).unwrap().0
    );
    let gbt = serde_json::json!({
        "method": "getblocktemplate",
        "params": [{ "rules": ["segwit"], "longpollid": current }],
        "id": 1
    });
    let t1 = Instant::now();
    assert_eq!(satisfy_http_wait(&ctx, &gbt).await, vec![true]);
    assert!(
        t1.elapsed() < std::time::Duration::from_secs(1),
        "stop must end getblocktemplate longpoll before its deadline"
    );
}

/// `mining_getblocktemplate_longpoll.py` sees the request line while the
/// longpoll waits, and only once.
#[tokio::test]
async fn http_longpoll_logs_the_request_once_before_it_waits() {
    let (ctx, _dir) = http_wait_ctx();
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
    rbitcoin_log::capture_logs(true);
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
            t0.elapsed() < std::time::Duration::from_secs(2),
            "getblocktemplate longpoll never parked"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(!waiter.is_finished(), "the longpoll id has not changed");
    let mut lines = rbitcoin_log::take_logs();
    let needle = "ThreadRPCServer method=getblocktemplate";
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

/// A plain `getblocktemplate` logs Core's request line once; other
/// methods do not.
#[test]
fn exec_one_logs_the_getblocktemplate_request_line_only() {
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
    rbitcoin_log::capture_logs(false);
    assert_eq!(
        gbt.iter().filter(|(_, l)| l == needle).count(),
        1,
        "{gbt:?}"
    );
    assert!(other.iter().all(|(_, l)| l != needle), "{other:?}");
}

#[tokio::test]
async fn http_wait_stop_returns_before_the_timeout() {
    let (ctx, _dir) = http_wait_ctx();
    ctx.stop.store(true, Ordering::SeqCst);
    let body = serde_json::json!({
        "method": "waitforblockheight",
        "params": [99, 2_000]
    });
    let t0 = Instant::now();
    assert_eq!(satisfy_http_wait(&ctx, &body).await, vec![true]);
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(200),
        "stop is enough; the deadline is still ahead"
    );
}

#[tokio::test]
async fn http_wait_met_height_does_not_sleep() {
    let (ctx, _dir) = http_wait_ctx();
    let body = serde_json::json!({
        "method": "waitforblockheight",
        "params": [0, 2_000]
    });
    let t0 = Instant::now();
    assert_eq!(satisfy_http_wait(&ctx, &body).await, vec![true]);
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(200),
        "genesis height already meets 0"
    );
}

/// The HTTP wait reads `height` as Core `getInt<int>`: a negative height is
/// met at once, and one past `i32` does not wait, so the method answers
/// `JSON integer out of range`.
#[tokio::test]
async fn http_wait_height_is_a_core_int() {
    let (ctx, _dir) = http_wait_ctx();
    let wait = |height: serde_json::Value| serde_json::json!({ "method": "waitforblockheight", "params": [height, 2_000] });
    let t0 = Instant::now();
    assert_eq!(
        satisfy_http_wait(&ctx, &wait(serde_json::json!(-1))).await,
        vec![true]
    );
    assert_eq!(
        satisfy_http_wait(&ctx, &wait(serde_json::json!(4_294_967_296_u64))).await,
        vec![false]
    );
    assert!(t0.elapsed() < std::time::Duration::from_millis(200));
}

#[tokio::test]
async fn http_wait_unmet_height_and_same_tip_use_the_timeout() {
    let (ctx, _dir) = http_wait_ctx();
    let height = serde_json::json!({
        "method": "waitforblockheight",
        "params": [1, 160]
    });
    let t0 = Instant::now();
    assert_eq!(satisfy_http_wait(&ctx, &height).await, vec![true]);
    let dt = t0.elapsed();
    assert!(
        dt >= std::time::Duration::from_millis(100),
        "height 1 is still ahead of genesis, waited {dt:?}"
    );

    let fresh = serde_json::json!({
        "method": "waitfornewblock",
        "params": [160]
    });
    let t0 = Instant::now();
    assert_eq!(satisfy_http_wait(&ctx, &fresh).await, vec![true]);
    let dt = t0.elapsed();
    assert!(
        dt >= std::time::Duration::from_millis(100),
        "the tip did not move, waited {dt:?}"
    );
}

/// The accept loop leaves when shutdown is stored, without the 50 ms tick.
#[tokio::test]
async fn accept_loop_leaves_when_shutdown_is_signaled() {
    use axum::Router;
    use tokio::net::TcpListener;

    tokio::time::pause();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let (tx, _) = tokio::sync::watch::channel(());
    let flag = Arc::clone(&shutdown);
    let tx_task = tx.clone();
    let task = tokio::spawn(async move {
        serve_rpc(
            listener,
            Router::new(),
            Arc::new(Semaphore::new(4)),
            flag,
            tx_task,
        )
        .await;
    });
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    shutdown.store(true, Ordering::SeqCst);
    tx.send(()).unwrap();
    tokio::task::yield_now().await;
    let joined = tokio::time::timeout(std::time::Duration::ZERO, task).await;
    tokio::time::resume();
    joined
        .expect("accept loop stayed in the 50 ms shutdown poll")
        .expect("serve task");
}

/// A burst of accepts past the cap logs fewer reject lines than connections.
#[tokio::test]
async fn accepts_past_the_cap_log_fewer_reject_lines_than_connections() {
    use axum::Router;
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};

    const N: usize = 8;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let (tx, _) = tokio::sync::watch::channel(());
    let flag = Arc::clone(&shutdown);
    let tx_task = tx.clone();
    rbitcoin_log::reset_repeated_info();
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    // No permits, so every accept is past the cap.
    let task = tokio::spawn(async move {
        serve_rpc(
            listener,
            Router::new(),
            Arc::new(Semaphore::new(0)),
            flag,
            tx_task,
        )
        .await;
    });
    for i in 0..N {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 1];
        let read =
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut buf)).await;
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
        .filter(|(level, msg)| *level == rbitcoin_log::Level::Info && msg.contains("rpc: reject"))
        .count();
    assert!(
        (1..N).contains(&rejects),
        "reject lines {rejects} for {N} connections past the cap: {lines:?}"
    );
}

/// A waited sibling must not mark the whole batch satisfied. On mainnet
/// with no peers, `getblocktemplate` still returns "not connected".
#[tokio::test]
async fn batch_wait_does_not_skip_a_sibling_getblocktemplate() {
    let (ctx, _dir) = http_wait_ctx_on(Network::Mainnet);
    let body = serde_json::json!([
        { "method": "waitfornewblock", "params": [0], "id": 1 },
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

/// The first `waitfornewblock` in a batch returns the tip from when that
/// wait ended. A block mined during the second wait stays on the second result.
#[tokio::test]
async fn earlier_wait_reports_the_tip_from_when_it_finished() {
    let (ctx, _dir) = http_wait_ctx();
    let genesis = rbitcoin_rpc::methods::tip_hash_height(&ctx).unwrap().0;
    let hub = Arc::clone(ctx.chain.as_ref().expect("hub"));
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
        hub.mine(1, bitcoin::ScriptBuf::from_bytes(vec![0x51]), vec![])
            .expect("mine");
    });
    miner.join().expect("miner");
    let response = tokio::time::timeout(std::time::Duration::from_secs(5), call)
        .await
        .expect("the second wait ends when the block connects")
        .expect("join");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
        .await
        .expect("body");
    let v: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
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
