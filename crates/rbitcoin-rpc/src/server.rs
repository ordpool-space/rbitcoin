//! HTTP JSON-RPC server (axum) with Bearer or opted-in Core cookie auth on TCP.

use crate::auth::{
    parse_basic_auth, parse_bearer_auth, read_cookie_file, resolve_rpc_auth, RpcAuth, RpcCookie,
    RpcCookiePerms,
};
#[cfg(unix)]
#[doc(hidden)]
pub use crate::http::bind_unix_mode;
#[doc(hidden)]
pub use crate::http::ReplyBytes;
#[doc(hidden)]
pub use crate::http::DEFAULT_MIN_DRAIN_RATE as RPC_MIN_DRAIN_RATE;
#[doc(hidden)]
pub use crate::http::DEFAULT_REPLY_BYTES as REST_REPLY_BYTES;
#[doc(hidden)]
pub use crate::http::DEFAULT_REPLY_CHUNK as REST_REPLY_CHUNK;
use crate::methods::{RpcContext, RpcRegtest};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequest, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::{from_fn, from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use http_body::{Body as HttpBody, Frame, SizeHint};

/// Authenticated JSON-RPC body cap. Bitcoin Core `MAX_SIZE` (32 MiB).
pub const RPC_MAX_HTTP_BODY: usize = 32 * 1024 * 1024;
/// Unauthenticated REST body cap. REST does not use [`RPC_MAX_HTTP_BODY`].
pub const REST_MAX_HTTP_BODY: usize = 2 * 1024 * 1024;
/// Most of a body no handler read, such as a 401's, that is read and dropped
/// before the answer. A larger one is answered at once and the connection
/// closes.
#[doc(hidden)]
pub const UNREAD_BODY_MAX: usize = 64 * 1024;
/// Core `-rpcworkqueue`. Omitted or `0` is this finite queue.
pub const DEFAULT_RPC_WORK_QUEUE: usize = 16;
/// Accept cap, copied from the Electrum public listener. Not a knob.
#[doc(hidden)]
pub const RPC_MAX_CONNECTIONS: usize = 256;
const RPC_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
use rbitcoin_log::info;
#[cfg(unix)]
use rbitcoin_log::warn;
use rbitcoin_net::{BlockingRegion, MempoolHub};
use rbitcoin_primitives::Network;
use rbitcoin_query::{ApiSurface, StorePermit};
use std::net::SocketAddr;
use std::path::PathBuf;
#[cfg(all(debug_assertions, feature = "testutil"))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

#[doc(hidden)]
pub async fn serve_rpc<L>(
    mut listener: L,
    app: Router,
    sem: Arc<Semaphore>,
    shutdown: Arc<AtomicBool>,
    shutdown_tx: tokio::sync::watch::Sender<()>,
) where
    L: axum::serve::Listener,
    L::Addr: std::fmt::Debug,
{
    let mut stop_rx = shutdown_tx.subscribe();
    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        tokio::select! {
            biased;
            _ = stop_rx.changed() => break,
            (io, addr) = listener.accept() => {
                let Ok(permit) = sem.clone().try_acquire_owned() else {
                    rbitcoin_log::info_repeated(
                        rbitcoin_log::RepeatedInfo::RpcAtMaxConnections,
                        format_args!(
                            "rpc: reject {addr:?} (at max connections={RPC_MAX_CONNECTIONS})"
                        ),
                    );
                    continue;
                };
                let connection = serve_rpc_connection(
                    io,
                    app.clone(),
                    RPC_WRITE_TIMEOUT,
                    RPC_MIN_DRAIN_RATE,
                    shutdown_tx.subscribe(),
                );
                tokio::spawn(async move {
                    let _permit = permit;
                    connection.await;
                });
            }
        }
    }
}

/// A response write that makes no progress for this long is cancelled, and
/// so is one whose stalled time passes this plus `written / RPC_MIN_DRAIN_RATE`.
pub const RPC_WRITE_TIMEOUT: std::time::Duration = RPC_READ_TIMEOUT;

/// Serve one accepted RPC/REST socket with the header read deadline, until
/// it closes or `shutdown` fires.
#[doc(hidden)]
pub fn serve_rpc_connection<S>(
    io: S,
    app: Router,
    write_timeout: std::time::Duration,
    min_drain_rate: u64,
    shutdown: tokio::sync::watch::Receiver<()>,
) -> impl std::future::Future<Output = ()> + Send
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    crate::http::serve_http1_connection(
        io,
        app,
        RPC_READ_TIMEOUT,
        write_timeout,
        min_drain_rate,
        Some(shutdown),
    )
}

/// RPC listen configuration.
#[derive(Clone, Debug)]
pub struct RpcConfig {
    /// TCP bind. `None` = no TCP (unix socket only).
    pub listen: Option<SocketAddr>,
    /// Unix socket path. `None` = no socket.
    pub socket_path: Option<PathBuf>,
    /// Socket mode 0660 (the process group may connect) instead of owner-only 0600.
    pub socket_shared: bool,
    pub datadir: PathBuf,
    pub network: Network,
    /// Override token path (default `{datadir}/rpc.token`).
    pub token_path: Option<PathBuf>,
    /// Optional Core-format `username:password` file accepted as HTTP Basic on TCP.
    pub cookie_path: Option<PathBuf>,
    /// Widest mode `--rpc-cookie-perms` allows for [`Self::cookie_path`].
    pub cookie_perms: RpcCookiePerms,
    /// `getnetworkinfo.subversion`. Empty → `/rbitcoin:VERSION/`.
    pub subversion: Option<String>,
    /// HTTP occupancy cap. `None` and `0` are [`DEFAULT_RPC_WORK_QUEUE`].
    pub work_queue: Option<usize>,
    /// `GET`/`POST /rest/` on this listener. Off unless `--rest` / `rest=`.
    pub rest: bool,
    /// `-blocksonly`. Mining and raw-mempool listing stay off.
    pub blocksonly: bool,
    /// See [`crate::methods::RpcContext::package_dialect`].
    pub package_dialect: bool,
    /// See [`crate::methods::RpcContext::client_version`].
    pub client_version: u64,
}

/// Live RPC server handle.
pub struct RpcHandle {
    pub local_addr: Option<SocketAddr>,
    pub socket_path: Option<PathBuf>,
    pub token_path: PathBuf,
    pub auth: RpcAuth,
    pub stop: Arc<crate::methods::StopFlag>,
    /// Shared with [`RpcContext::active`] so tip-follow can drain in-flight
    /// handlers before tearing down the RPC server (`feature_shutdown.py`).
    pub active: Arc<std::sync::Mutex<crate::methods::RpcActive>>,
    pub shutdown: Arc<AtomicBool>,
    shutdown_tx: tokio::sync::watch::Sender<()>,
    pub tasks: Vec<JoinHandle<()>>,
}

impl RpcHandle {
    pub async fn shutdown(self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = self.shutdown_tx.send(());
        for task in self.tasks {
            task.abort();
            let _ = task.await;
        }
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct AppState {
    pub ctx: Arc<RpcContext>,
    pub auth: RpcAuth,
    pub cookie: Option<RpcCookie>,
    pub work_queue: Arc<tokio::sync::Semaphore>,
    /// One chain-wide `gettxoutsetinfo` scan at a time. The permit is
    /// acquired before `spawn_blocking`, so a second scan cannot occupy
    /// another blocking worker while the first runs.
    pub scan_gate: Arc<tokio::sync::Semaphore>,
    /// Allow one pending IBD read per possible connection on this listener.
    pub received_tip_waits: Arc<Semaphore>,
    /// Separate from [`Self::work_queue`]. REST must not take an RPC slot.
    pub rest_queue: Arc<tokio::sync::Semaphore>,
    /// Built REST reply bytes not yet written. [`REST_REPLY_BYTES`] in a server.
    pub rest_reply_bytes: ReplyBytes,
    pub rest: bool,
    pub require_auth: bool,
    /// Instance-scoped debug hook invoked right before `dispatch_rest_budgeted`.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub rest_dispatch_hook: Option<RestDispatchHook>,
}

/// Omitted and `0` are [`DEFAULT_RPC_WORK_QUEUE`]. A positive `N` is `N`.
#[doc(hidden)]
pub fn work_queue_permits(configured: Option<usize>) -> usize {
    match configured {
        Some(n) if n > 0 => n,
        _ => DEFAULT_RPC_WORK_QUEUE,
    }
}

/// Start JSON-RPC on TCP and/or a unix socket (plain HTTP; TLS via reverse proxy).
pub async fn run_rpc(
    config: RpcConfig,
    mempool: Arc<MempoolHub>,
    regtest: Option<Arc<dyn RpcRegtest>>,
    peers: Arc<rbitcoin_net::PeerHub>,
    chain: Arc<rbitcoin_net::ChainHub>,
    addrman: Arc<std::sync::Mutex<rbitcoin_net::AddrMan>>,
) -> Result<RpcHandle, String> {
    if config.listen.is_none() && config.socket_path.is_none() {
        return Err("rpc: need --rpc (socket) or --rpc-listen (TCP)".into());
    }
    if config.cookie_path.is_some() && config.listen.is_none() {
        return Err("rpc: --rpc-cookie-file applies to TCP only; add --rpc-listen".into());
    }
    let (auth, token_path) = resolve_rpc_auth(&config.datadir, config.token_path.as_deref())?;
    if auth.token.is_empty() {
        return Err("RPC token empty".into());
    }
    let cookie = config
        .cookie_path
        .as_deref()
        .map(|path| read_cookie_file(path, config.cookie_perms))
        .transpose()?;

    let stop = crate::methods::StopFlag::new(false);
    let active = Arc::new(std::sync::Mutex::new(crate::methods::RpcActive::default()));
    let ctx = Arc::new(RpcContext {
        query: Arc::clone(&chain.query),
        mempool,
        network: config.network,
        start: Instant::now(),
        stop: Arc::clone(&stop),
        subversion: config.subversion.clone().unwrap_or_else(|| {
            rbitcoin_primitives::rbitcoin_subversion(env!("CARGO_PKG_VERSION"), &[] as &[&str])
                .unwrap_or_else(|_| format!("/rbitcoin:{}/", env!("CARGO_PKG_VERSION")))
        }),
        regtest,
        peers,
        chain,
        addrman,
        logpath: config.datadir.join("debug.log").display().to_string(),
        active: Arc::clone(&active),
        blocksonly: config.blocksonly,
        package_dialect: config.package_dialect,
        client_version: config.client_version,
    });

    let n = work_queue_permits(config.work_queue);
    let work_queue = Arc::new(tokio::sync::Semaphore::new(n));
    let scan_gate = Arc::new(tokio::sync::Semaphore::new(1));
    let rest_queue = Arc::new(tokio::sync::Semaphore::new(DEFAULT_RPC_WORK_QUEUE));
    let rest_reply_bytes = ReplyBytes::new(REST_REPLY_BYTES);
    let shutdown = Arc::new(AtomicBool::new(false));
    let (shutdown_tx, _) = tokio::sync::watch::channel(());
    let mut tasks = Vec::new();
    let mut local_addr = None;

    // Before the TCP accept task: an error past that point would leave it
    // running with no handle to stop it.
    #[cfg(unix)]
    if let Some(parent) = config
        .socket_path
        .as_deref()
        .and_then(std::path::Path::parent)
    {
        std::fs::create_dir_all(parent).map_err(|e| format!("rpc socket parent: {e}"))?;
    }

    if let Some(addr) = config.listen {
        let listener =
            rbitcoin_net::listen::bind_tcp(addr).map_err(|e| format!("rpc bind {addr}: {e}"))?;
        let bound = listener
            .local_addr()
            .map_err(|e| format!("rpc local_addr: {e}"))?;
        local_addr = Some(bound);
        let state = AppState {
            ctx: Arc::clone(&ctx),
            auth: auth.clone(),
            cookie: cookie.clone(),
            work_queue: work_queue.clone(),
            scan_gate: scan_gate.clone(),
            received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
            rest_queue: rest_queue.clone(),
            rest_reply_bytes: rest_reply_bytes.clone(),
            rest: config.rest,
            require_auth: true,
            #[cfg(debug_assertions)]
            rest_dispatch_hook: None,
        };
        let app = rpc_app(state);
        let shutdown_w = Arc::clone(&shutdown);
        let accept_sem = Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS));
        tasks.push(tokio::spawn(serve_rpc(
            listener,
            app,
            accept_sem,
            shutdown_w,
            shutdown_tx.clone(),
        )));
        info!(
            "rpc: HTTP JSON-RPC on {bound} (bearer token {})",
            token_path.display()
        );
    }

    #[cfg(unix)]
    let socket_path_out = if let Some(ref sock) = config.socket_path {
        let _ = std::fs::remove_file(sock);
        let mode = if config.socket_shared { 0o660 } else { 0o600 };
        // A too-long path (`SUN_LEN`) must not drop the TCP listener. Its
        // stop flag lives on the handle; returning Err here leaked the
        // accept task and left the node with no flag to poll.
        let listener = match bind_unix_mode(sock, mode) {
            Ok(listener) => listener,
            Err(e) if local_addr.is_some() => {
                warn!(
                    "rpc unix bind {}: {e} — TCP listener stays up",
                    sock.display()
                );
                return Ok(RpcHandle {
                    local_addr,
                    socket_path: None,
                    token_path,
                    auth,
                    stop,
                    active,
                    shutdown,
                    shutdown_tx,
                    tasks,
                });
            }
            Err(e) => return Err(format!("rpc unix bind {}: {e}", sock.display())),
        };
        let state = AppState {
            ctx: Arc::clone(&ctx),
            auth: auth.clone(),
            cookie,
            work_queue,
            scan_gate,
            received_tip_waits: Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS)),
            rest_queue,
            rest_reply_bytes,
            rest: config.rest,
            require_auth: false,
            #[cfg(debug_assertions)]
            rest_dispatch_hook: None,
        };
        let app = rpc_app(state);
        let shutdown_w = Arc::clone(&shutdown);
        // Each listener has its own connection slots, so TCP clients
        // (authenticated or not) cannot lock out the local socket.
        let accept_sem = Arc::new(Semaphore::new(RPC_MAX_CONNECTIONS));
        tasks.push(tokio::spawn(serve_rpc(
            listener,
            app,
            accept_sem,
            shutdown_w,
            shutdown_tx.clone(),
        )));
        info!("rpc: unix JSON-RPC on {}", sock.display());
        Some(sock.clone())
    } else {
        None
    };
    #[cfg(not(unix))]
    let socket_path_out = {
        if config.socket_path.is_some() {
            if config.listen.is_none() {
                return Err(
                    "rpc unix socket needs AF_UNIX; this Windows build has no tokio UnixListener — use --rpc-listen"
                        .into(),
                );
            }
        }
        if config.socket_path.is_some() {
            info!("rpc: unix socket skipped (no AF_UNIX listener in this build)");
        }
        None
    };
    let _ = ctx;

    Ok(RpcHandle {
        local_addr,
        socket_path: socket_path_out,
        token_path,
        auth,
        stop,
        active,
        shutdown,
        shutdown_tx,
        tasks,
    })
}

#[doc(hidden)]
pub fn rpc_app(state: AppState) -> Router {
    Router::new()
        .route(
            "/",
            post(rpc_post).layer(DefaultBodyLimit::max(RPC_MAX_HTTP_BODY)),
        )
        .route(
            "/rest/{*path}",
            get(rest_entry)
                .post(rest_entry)
                .layer(DefaultBodyLimit::max(REST_MAX_HTTP_BODY)),
        )
        .layer(from_fn_with_state(state.clone(), reject_unauthorized))
        .layer(from_fn(read_unread_body))
        .with_state(state)
}

/// Route-level byte estimate that needs no store/mempool lookup, or `None`
/// when Phase-1 metadata sizing should inspect the pool or store first.
fn rest_reply_estimate_static(path: &str) -> Option<usize> {
    use crate::methods::rest::{split_format, RestFmt, MAX_GETUTXOS, MAX_REST_HEADERS};
    const KIB: usize = 1024;
    let err_floor = path.len().saturating_add(256);
    let path_no_q = path.split('?').next().unwrap_or(path);
    let rest = path_no_q
        .strip_prefix("/rest/")
        .or_else(|| path_no_q.strip_prefix("/rest"))
        .unwrap_or(path_no_q)
        .trim_start_matches('/');
    let Some((fmt, param)) = split_format(rest) else {
        return Some((64 * KIB).max(err_floor));
    };
    if let Some(hdr_rest) = param.strip_prefix("headers/") {
        let Some((count_s, _)) = hdr_rest.split_once('/') else {
            return Some(err_floor);
        };
        let Ok(count) = count_s.parse::<usize>() else {
            return Some(err_floor);
        };
        if !(1..=MAX_REST_HEADERS as usize).contains(&count) {
            return Some(err_floor);
        }
        let est = match fmt {
            RestFmt::Bin => count.saturating_mul(80),
            RestFmt::Hex => count.saturating_mul(160).saturating_add(1),
            RestFmt::Json => count.saturating_mul(1024).saturating_add(64),
        };
        return Some(est.max(err_floor));
    }
    if param == "getutxos" || param.starts_with("getutxos/") {
        if fmt != RestFmt::Json {
            return Some((64 * KIB).max(err_floor));
        }
        let segs = param
            .strip_prefix("getutxos/")
            .unwrap_or("")
            .split('/')
            .filter(|s| !s.is_empty() && *s != "checkmempool")
            .count()
            .clamp(1, MAX_GETUTXOS);
        return Some(segs.saturating_mul(64 * KIB).max(err_floor));
    }
    if param.starts_with("block/notxdetails/")
        || param.starts_with("block/")
        || param.starts_with("tx/")
        || param.starts_with("blockfilter/")
        || (param == "mempool/contents" && fmt == RestFmt::Json)
    {
        return None;
    }
    Some((64 * KIB).max(err_floor))
}

pub(crate) fn rest_reply_estimate_meta(
    ctx: &crate::methods::RpcContext,
    path: &str,
    query: &str,
) -> usize {
    use crate::methods::rest::{query_flag, split_format, RestFmt};
    let err_floor = path.len().saturating_add(256);
    let path_no_q = path.split('?').next().unwrap_or(path);
    let rest = path_no_q
        .strip_prefix("/rest/")
        .or_else(|| path_no_q.strip_prefix("/rest"))
        .unwrap_or(path_no_q)
        .trim_start_matches('/');
    let Some((fmt, param)) = split_format(rest) else {
        return err_floor;
    };
    if param == "mempool/contents" && fmt == RestFmt::Json {
        let verbose = query_flag(query, "verbose", true).unwrap_or(true);
        return ctx
            .mempool
            .mempool_contents_size_bound(verbose)
            .max(err_floor);
    }
    if let Some(hex) = param.strip_prefix("tx/") {
        return rest_tx_estimate_meta(ctx, fmt, hex, err_floor);
    }
    if let Some(hex) = param.strip_prefix("blockfilter/") {
        return rest_blockfilter_estimate_meta(ctx, fmt, hex, err_floor);
    }
    let (notx, hex) = if let Some(h) = param.strip_prefix("block/notxdetails/") {
        (true, h)
    } else if let Some(h) = param.strip_prefix("block/") {
        (false, h)
    } else {
        return err_floor;
    };
    rest_block_estimate_meta(ctx, fmt, notx, hex, err_floor)
}

fn rest_tx_estimate_meta(
    ctx: &crate::methods::RpcContext,
    fmt: crate::methods::rest::RestFmt,
    hex: &str,
    err_floor: usize,
) -> usize {
    use crate::methods::parse_hash32_display;
    use crate::methods::rest::RestFmt;
    use bitcoin::hashes::Hash as _;
    const MIB: usize = 1024 * 1024;
    let Ok(hash) = parse_hash32_display(hex) else {
        return err_floor;
    };
    let tid = bitcoin::Txid::from_byte_array(hash);
    let raw = if let Some((_, weight)) = ctx.mempool.get_live_meta(&tid) {
        weight as usize
    } else if let Ok(Some(fk)) = ctx.query.tx_fk_by_txid(&hash) {
        ctx.query
            .txstat_row(fk)
            .ok()
            .flatten()
            .map_or(4 * MIB, |r| r.size() as usize)
    } else {
        return err_floor;
    };
    let est = match fmt {
        RestFmt::Bin => raw.saturating_add(64),
        RestFmt::Hex => raw.saturating_mul(2).saturating_add(64),
        // 32x covers opcode-expanded scriptPubKey asm + desc + hex.
        RestFmt::Json => raw.saturating_mul(32).saturating_add(4096),
    };
    est.max(err_floor)
}

fn rest_blockfilter_estimate_meta(
    ctx: &crate::methods::RpcContext,
    fmt: crate::methods::rest::RestFmt,
    hex: &str,
    err_floor: usize,
) -> usize {
    use crate::methods::parse_hash32_display;
    use crate::methods::rest::RestFmt;
    const MIB: usize = 1024 * 1024;
    let hash_s = hex.rsplit('/').next().unwrap_or(hex);
    let Ok(hash) = parse_hash32_display(hash_s) else {
        return err_floor;
    };
    let Ok(Some((header_fk, _))) = ctx.query.get_header_by_hash(&hash) else {
        return err_floor;
    };
    let blk_bytes = ctx
        .query
        .stamped_block_size_weight(header_fk)
        .ok()
        .flatten()
        .map_or(4 * MIB, |(sz, _)| sz as usize);
    let est = match fmt {
        RestFmt::Bin => blk_bytes.saturating_add(64),
        RestFmt::Hex | RestFmt::Json => blk_bytes.saturating_mul(2).saturating_add(64),
    };
    est.max(err_floor)
}

fn rest_block_estimate_meta(
    ctx: &crate::methods::RpcContext,
    fmt: crate::methods::rest::RestFmt,
    notx: bool,
    hex: &str,
    err_floor: usize,
) -> usize {
    use crate::methods::parse_hash32_display;
    use crate::methods::rest::RestFmt;
    use bitcoin::hashes::Hash as _;
    const MIB: usize = 1024 * 1024;
    let Ok(hash) = parse_hash32_display(hex) else {
        return err_floor;
    };
    let held_size = || {
        let typed = bitcoin::BlockHash::from_byte_array(hash);
        ctx.chain
            .held_body(&typed)
            .map(|blk| (blk.total_size(), blk.txdata.len()))
    };
    let Some((blk_bytes, n_tx)) = (match ctx.query.get_header_by_hash(&hash) {
        Ok(Some((header_fk, _))) => {
            match ctx
                .query
                .store()
                .header_txs
                .get_range(header_fk)
                .ok()
                .flatten()
            {
                Some((_, n_tx)) => {
                    let sz = ctx
                        .query
                        .stamped_block_size_weight(header_fk)
                        .ok()
                        .flatten()
                        .map_or(4 * MIB, |(sz, _)| sz as usize);
                    Some((sz, n_tx as usize))
                }
                None => held_size(),
            }
        }
        Ok(None) => held_size(),
        Err(_) => None,
    }) else {
        return err_floor;
    };
    let est = match fmt {
        RestFmt::Bin => blk_bytes.saturating_add(64),
        RestFmt::Hex => blk_bytes.saturating_mul(2).saturating_add(64),
        RestFmt::Json if notx => n_tx
            .saturating_mul(67)
            .saturating_add(blk_bytes.saturating_mul(2))
            .saturating_add(4096),
        RestFmt::Json => blk_bytes.saturating_mul(12).saturating_add(4096),
    };
    est.max(err_floor)
}

#[cfg(debug_assertions)]
pub type RestDispatchHook = Arc<dyn Fn(&str) + Send + Sync>;

pub async fn rest_entry(State(state): State<AppState>, req: axum::extract::Request) -> Response {
    if !state.rest {
        return StatusCode::NOT_FOUND.into_response();
    }
    // Body first, then the REST queue. A slow client must not hold an RPC slot,
    // and REST does not use the RPC work queue.
    let path = req.uri().path().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let body = match read_http_body(req).await {
        Ok(body) => body,
        Err(response) => return response,
    };
    // A spent reply budget refuses before the build, so a slow reader's body
    // also stops new ones being built.
    if state.rest_reply_bytes.available() == 0 {
        return rest_queue_full();
    }
    let Ok(mut rest_permit) = Arc::clone(&state.rest_queue).try_acquire_owned() else {
        return rest_queue_full();
    };
    let ctx = Arc::clone(&state.ctx);
    let mut bound = if let Some(est) = rest_reply_estimate_static(&path) {
        est
    } else {
        let meta_store = acquire_store_budget(&ctx, ApiSurface::Rest).await;
        let ctx_m = Arc::clone(&ctx);
        let path_m = path.clone();
        let query_m = query.clone();
        let Ok((est, rp)) = tokio::task::spawn_blocking(move || {
            let _g = BlockingRegion::enter();
            let _store = meta_store;
            let est = rest_reply_estimate_meta(&ctx_m, &path_m, &query_m);
            (est, rest_permit)
        })
        .await
        else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "text/plain")],
                b"rest failed\n".to_vec(),
            )
                .into_response();
        };
        rest_permit = rp;
        est
    };
    const MAX_REST_BUDGET_RETRIES: usize = 4;
    let deadline = state.rest_reply_bytes.deadline();
    let mut attempts = 0usize;
    let (reply, _rest_permit, reply_permit) = loop {
        let (mut reply_permit, store_permit) = loop {
            let Some(rp) = state
                .rest_reply_bytes
                .take_or_unpin_until(bound, deadline, || {})
                .await
            else {
                return rest_queue_full();
            };
            if let Some(sp) = ctx.query.api_read_budget().try_acquire(ApiSurface::Rest) {
                break (rp, sp);
            }
            // Never hold reply_bytes while waiting for the store-read budget.
            drop(rp);
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return rest_queue_full();
            }
            let Ok(sp) =
                tokio::time::timeout(remaining, acquire_store_budget(&ctx, ApiSurface::Rest)).await
            else {
                return rest_queue_full();
            };
            if let Some(rp) = state.rest_reply_bytes.try_take(bound) {
                break (rp, sp);
            }
            drop(sp);
        };
        let ctx_b = Arc::clone(&ctx);
        let path_b = path.clone();
        let query_b = query.clone();
        let body_b = body.clone();
        let rb = state.rest_reply_bytes.clone();
        #[cfg(debug_assertions)]
        let hook = state.rest_dispatch_hook.clone();
        let Ok((res, rp_queue, rp_bytes)) = tokio::task::spawn_blocking(move || {
            let _g = BlockingRegion::enter();
            let _store = store_permit;
            #[cfg(debug_assertions)]
            if let Some(hook) = hook {
                hook(&query_b);
            }
            let mut build_budget = crate::http::RestBuildBudget::new(&rb, &mut reply_permit);
            let mut res = crate::methods::rest::dispatch_rest_budgeted(
                &ctx_b,
                &path_b,
                &query_b,
                &body_b,
                &mut build_budget,
            );
            if let Ok(reply) = &mut res {
                reply.body.shrink_to_fit();
            }
            (res, rest_permit, reply_permit)
        })
        .await
        else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "text/plain")],
                b"rest failed\n".to_vec(),
            )
                .into_response();
        };
        rest_permit = rp_queue;
        match res {
            Ok(reply) => break (reply, rest_permit, rp_bytes),
            Err(need) => {
                drop(rp_bytes);
                attempts += 1;
                if attempts >= MAX_REST_BUDGET_RETRIES || tokio::time::Instant::now() >= deadline {
                    return rest_queue_full();
                }
                bound = need;
            }
        }
    };
    let adjust_deadline = state.rest_reply_bytes.deadline();
    let Some(reply_permit) = state
        .rest_reply_bytes
        .adjust_until(reply_permit, reply.body.len(), adjust_deadline, || {})
        .await
    else {
        return rest_queue_full();
    };
    let body = state
        .rest_reply_bytes
        .share(reply.body, reply_permit)
        .into_body();
    (
        reply.status,
        [(header::CONTENT_TYPE, reply.content_type)],
        body,
    )
        .into_response()
}

fn rest_queue_full() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "Work queue depth exceeded\n",
    )
        .into_response()
}

pub async fn reject_unauthorized(
    State(state): State<AppState>,
    req: axum::extract::Request,
    next: Next,
) -> Response {
    // Core REST is unauthenticated on TCP. POST / requires configured RPC auth.
    if req.uri().path().starts_with("/rest/") {
        return next.run(req).await;
    }
    if state.require_auth && !authorized(&state.auth, state.cookie.as_ref(), req.headers()) {
        // Challenge with the scheme a client can actually use here.
        let challenge = if state.cookie.is_some() {
            "Basic realm=\"jsonrpc\""
        } else {
            "Bearer realm=\"jsonrpc\""
        };
        // Close after the 401: an unauthenticated client must not keep a
        // connection slot with keep-alive.
        return closing(
            (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, challenge)],
                "Unauthorized\n",
            )
                .into_response(),
        );
    }
    next.run(req).await
}

enum HttpWaitPrep {
    Skip,
    /// Tip read by waitfor*, absent for a template.
    Waited(Option<crate::methods::TipRead>),
    /// Received-mode reads complete store admission within the same deadline.
    Received {
        snap: Option<(String, u32)>,
        store_permit: Option<rbitcoin_query::StorePermit>,
    },
    Reply(OneOut),
}

impl HttpWaitPrep {
    fn satisfied(&self) -> bool {
        matches!(self, Self::Waited(_) | Self::Received { .. })
    }

    async fn tip(ctx: &Arc<crate::methods::RpcContext>) -> Self {
        let ctx = Arc::clone(ctx);
        let read =
            rbitcoin_net::off_pool_budgeted(move || crate::methods::tip_hash_height(&ctx)).await;
        Self::Waited(Some(read))
    }
}

/// `template_prev` without occupying `rbtc-off-pool` during a template hold.
async fn sample_template_prev(ctx: &Arc<crate::methods::RpcContext>) -> Option<[u8; 32]> {
    rbitcoin_net::sample_template_prev(Some(Arc::clone(&ctx.mempool))).await
}

pub async fn satisfy_http_wait(
    ctx: &Arc<crate::methods::RpcContext>,
    parsed: &serde_json::Value,
) -> Vec<bool> {
    // Tests probe which calls waited. Production waits immediately before
    // each call so an earlier method is not stuck behind a later long-poll.
    if let Some(batch) = parsed.as_array() {
        let mut flags = Vec::with_capacity(batch.len());
        for item in batch {
            flags.push(satisfy_one_http_wait(ctx, item).await.satisfied());
        }
        return flags;
    }
    vec![satisfy_one_http_wait(ctx, parsed).await.satisfied()]
}

async fn satisfy_one_http_wait(
    ctx: &Arc<crate::methods::RpcContext>,
    parsed: &serde_json::Value,
) -> HttpWaitPrep {
    use crate::methods::chain::{parse_waitfor, WaitFor, WaitForMethod};
    use crate::methods::tip_hash_height;
    let Some(method) = parsed.get("method").and_then(|m| m.as_str()) else {
        return HttpWaitPrep::Skip;
    };
    if parse_envelope(parsed).is_err() {
        return HttpWaitPrep::Skip;
    }
    let params = match parse_params(parsed) {
        Ok(params) => params,
        Err(_) => return HttpWaitPrep::Skip,
    };
    let Some(wait_method) = WaitForMethod::from_name(method) else {
        if method == "getblocktemplate" {
            return satisfy_gbt_longpoll(ctx, parsed, params).await;
        }
        return HttpWaitPrep::Skip;
    };
    let Ok(wait) = parse_waitfor(wait_method, &params) else {
        return HttpWaitPrep::Skip;
    };
    let timeout_ms = wait.timeout_ms();
    let kind = match wait {
        WaitFor::Block { hash, .. } => WaitKind::Block(hash),
        WaitFor::Height { height, .. } => WaitKind::Height(height),
        WaitFor::New { baseline, .. } => {
            let start = match baseline {
                Some(hash) => hash,
                None => {
                    let ctx_b = Arc::clone(ctx);
                    match rbitcoin_net::off_pool_budgeted(move || tip_hash_height(&ctx_b)).await {
                        Ok((hash, _)) => hash,
                        Err(err) => return HttpWaitPrep::Waited(Some(Err(err))),
                    }
                }
            };
            WaitKind::New(start)
        }
    };
    let _active = crate::methods::ActiveCall::enter(&ctx.active, method);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    let ctx = Arc::clone(ctx);
    let mut wake = crate::methods::RpcWake::arm(&ctx);
    loop {
        if ctx.stop.load(Ordering::SeqCst) {
            return HttpWaitPrep::tip(&ctx).await;
        }
        if tokio::time::Instant::now() >= deadline {
            return HttpWaitPrep::tip(&ctx).await;
        }
        let (read, met) = {
            let ctx = Arc::clone(&ctx);
            let kind = kind.clone();
            rbitcoin_net::off_pool_budgeted(move || {
                let read = tip_hash_height(&ctx);
                let met = match &read {
                    Err(_) => true,
                    Ok((hash, height)) => match kind {
                        WaitKind::Block(want) => *hash == want,
                        WaitKind::Height(want) => {
                            crate::methods::chain::height_reached(*height, want)
                        }
                        WaitKind::New(start) => *hash != start,
                    },
                };
                (read, met)
            })
            .await
        };
        // The answer is the read that ended the wait. A second read could
        // see a tip that fails the condition after a reorg.
        if met || tokio::time::Instant::now() >= deadline {
            return HttpWaitPrep::Waited(Some(read));
        }
        wake.next(deadline).await;
    }
}

/// Core's `getblocktemplate` checks once, then the longpoll wait for a new
/// tip or template. A request that will not wait is `Skip`.
async fn satisfy_gbt_longpoll(
    ctx: &Arc<crate::methods::RpcContext>,
    parsed: &serde_json::Value,
    params: crate::methods::RpcParams,
) -> HttpWaitPrep {
    use crate::methods::mine::{gbt_request, GbtRequest};
    let method = "getblocktemplate";
    let t0 = Instant::now();
    let prev = sample_template_prev(ctx).await;
    let want = {
        let ctx = Arc::clone(ctx);
        let params = params.clone();
        rbitcoin_net::off_pool_budgeted(move || {
            let _prev = rbitcoin_net::arm_template_prev_sample(prev);
            gbt_request(&ctx, &params).map(|req| match req {
                GbtRequest::Template { longpoll, .. } => longpoll,
                GbtRequest::Proposal(_) => None,
            })
        })
        .await
    };
    let want = match want {
        Ok(Some(want)) => want,
        Ok(None) => return HttpWaitPrep::Skip,
        // Core checks peers and IBD once, before the wait. Dispatch must
        // not run them again and serve the template after a peer connects.
        Err(err) => {
            let env = match parse_envelope(parsed) {
                Ok(env) if gbt_request_will_wait(parsed) => env,
                _ => return HttpWaitPrep::Skip,
            };
            rbitcoin_log::info!("ThreadRPCServer method=getblocktemplate");
            let params_s = parsed
                .get("params")
                .map(|p| serde_json::to_string(p).unwrap_or_else(|_| "[]".into()))
                .unwrap_or_else(|| "[]".into());
            rbitcoin_log::api_call(
                "rpc",
                "-",
                method,
                &params_s,
                t0.elapsed().as_millis() as u64,
                err.get("message").and_then(|m| m.as_str()),
            );
            return HttpWaitPrep::Reply(error_reply(&env, err));
        }
    };
    rbitcoin_log::info!("ThreadRPCServer method=getblocktemplate");
    let _active = crate::methods::ActiveCall::enter(&ctx.active, method);
    let ctx = Arc::clone(ctx);
    let deadline = tokio::time::Instant::now()
        + std::time::Duration::from_millis(crate::methods::RPC_WAIT_TIMEOUT_MS);
    let mut wake = crate::methods::RpcWake::arm(&ctx);
    loop {
        if ctx.stop.load(Ordering::SeqCst) {
            return HttpWaitPrep::Waited(None);
        }
        if tokio::time::Instant::now() >= deadline {
            return HttpWaitPrep::Waited(None);
        }
        let prev = sample_template_prev(&ctx).await;
        let ready = {
            let ctx = Arc::clone(&ctx);
            let want = want.clone();
            rbitcoin_net::off_pool_budgeted(move || {
                let _prev = rbitcoin_net::arm_template_prev_sample(prev);
                ctx.stop.load(Ordering::SeqCst) || want.changed(&ctx)
            })
            .await
        };
        if ready || tokio::time::Instant::now() >= deadline {
            return HttpWaitPrep::Waited(None);
        }
        wake.next(deadline).await;
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub enum WaitKind {
    Block(String),
    Height(i32),
    New(String),
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn store_budget_waiters(ctx: &RpcContext) -> Arc<AtomicUsize> {
    Arc::clone(
        &ctx.active
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .store_budget_waiters,
    )
}

/// A store-read permit for `surface`, within its ceiling of the budget the
/// other readers share.
async fn acquire_store_budget(ctx: &RpcContext, surface: ApiSurface) -> StorePermit {
    let budget = ctx.query.api_read_budget();
    if let Some(permit) = budget.try_acquire(surface) {
        return permit;
    }
    #[cfg(all(debug_assertions, feature = "testutil"))]
    let _waiting = rbitcoin_net::StoreBudgetWait::enter(store_budget_waiters(ctx));
    budget.acquire(surface).await
}

async fn read_http_body(req: Request) -> Result<Bytes, Response> {
    match tokio::time::timeout(RPC_READ_TIMEOUT, Bytes::from_request(req, &())).await {
        Ok(body) => body.map_err(IntoResponse::into_response),
        Err(_) => {
            Err((StatusCode::REQUEST_TIMEOUT, [(header::CONNECTION, "close")]).into_response())
        }
    }
}

/// Read whatever request body no handler read before the answer goes out.
/// Closing with request bytes unread makes the kernel send RST, and the client
/// reads ECONNRESET instead of the 401, 404, or 405. The read keeps no bytes.
/// It stops at [`UNREAD_BODY_MAX`] and at [`RPC_READ_TIMEOUT`], so a refused
/// client can make the node read only a small body. A larger body, or one a
/// handler stopped reading, is answered at once and the connection closes.
/// A broken body is 400 and a stalled one 408, the status [`read_http_body`]
/// gives, but with no error text.
/// A client waiting on `Expect: 100-continue` is left to skip its upload, and
/// the connection closes.
async fn read_unread_body(req: Request, next: Next) -> Response {
    let deadline = tokio::time::Instant::now() + RPC_READ_TIMEOUT;
    let expects_continue = req
        .headers()
        .get(header::EXPECT)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"100-continue"));
    let (parts, body) = req.into_parts();
    let unread = Arc::new(std::sync::Mutex::new(UnreadBody {
        body: Some(body),
        polled: false,
        ended: false,
    }));
    let tracked = axum::body::Body::new(TrackedBody(Arc::clone(&unread)));
    let response = next.run(Request::from_parts(parts, tracked)).await;
    let left = std::mem::take(&mut *unread.lock().unwrap_or_else(|e| e.into_inner()));
    let Some(mut body) = left.body else {
        return response;
    };
    if left.ended {
        return response;
    }
    if expects_continue || left.polled || body.size_hint().lower() > UNREAD_BODY_MAX as u64 {
        return closing(response);
    }
    let read_rest = async {
        let mut read = 0usize;
        while let Some(frame) =
            std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
        {
            let Ok(frame) = frame else {
                return Err(StatusCode::BAD_REQUEST);
            };
            read += frame.data_ref().map_or(0, Bytes::len);
            if read > UNREAD_BODY_MAX {
                return Ok(false);
            }
        }
        Ok(true)
    };
    match tokio::time::timeout_at(deadline, read_rest).await {
        Ok(Ok(true)) => response,
        Ok(Ok(false)) => closing(response),
        Ok(Err(status)) => closing(status.into_response()),
        Err(_) => closing(StatusCode::REQUEST_TIMEOUT.into_response()),
    }
}

fn closing(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

/// The request body a handler sees through [`TrackedBody`]: whether it read
/// any of it or all of it, and the rest for [`read_unread_body`].
#[derive(Default)]
struct UnreadBody {
    body: Option<axum::body::Body>,
    polled: bool,
    ended: bool,
}

struct TrackedBody(Arc<std::sync::Mutex<UnreadBody>>);

impl HttpBody for TrackedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let mut unread = self.0.lock().unwrap_or_else(|e| e.into_inner());
        unread.polled = true;
        let Some(body) = unread.body.as_mut() else {
            return std::task::Poll::Ready(None);
        };
        let frame = std::task::ready!(std::pin::Pin::new(body).poll_frame(cx));
        unread.ended = frame.is_none();
        std::task::Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        let unread = self.0.lock().unwrap_or_else(|e| e.into_inner());
        unread.body.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        let unread = self.0.lock().unwrap_or_else(|e| e.into_inner());
        unread
            .body
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), HttpBody::size_hint)
    }
}

pub async fn rpc_post(State(state): State<AppState>, req: Request) -> Response {
    let body = match read_http_body(req).await {
        Ok(body) => body,
        Err(response) => return response,
    };
    let parsed: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => {
            return parse_error_response();
        }
    };
    let ctx = Arc::clone(&state.ctx);
    let has_scan = http_body_has_scan(&parsed);
    // A long-poll, a template, a scan, or a tip connect is ordered per
    // call. A long-poll drops the work-queue slot and the disk permit while
    // it waits. A template that will not wait still takes the slot before
    // any store read. The build confirms `template_prev` after the disk
    // permit.
    if http_body_awaits_tip(&ctx, &parsed)
        || http_body_has_longpoll(&parsed)
        || http_body_has_template(&parsed)
        || has_scan
    {
        let scan_cancel = has_scan.then(|| Arc::new(AtomicBool::new(false)));
        let _scan_stop = scan_cancel
            .as_ref()
            .map(|cancel| ScanCancel(Arc::clone(cancel)));
        let budget = ctx.query.api_read_budget();
        #[cfg(all(debug_assertions, feature = "testutil"))]
        let waiters = store_budget_waiters(&ctx);
        let rpc = exec_http_rpc_async(&state, parsed, scan_cancel);
        #[cfg(all(debug_assertions, feature = "testutil"))]
        let rpc = rbitcoin_net::with_store_budget_waiters(waiters, rpc);
        let out = rbitcoin_net::with_store_budget(budget, ApiSurface::Rpc, rpc).await;
        return match out {
            Err(()) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "Work queue depth exceeded\n",
            )
                .into_response(),
            Ok(HttpRpcOut::Json(status, body)) => json_rpc_response(status, body),
            Ok(HttpRpcOut::Empty(status)) => status.into_response(),
        };
    }
    let _permit = match state.work_queue.try_acquire() {
        Ok(p) => p,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "Work queue depth exceeded\n",
            )
                .into_response();
        }
    };
    // A batch takes one permit when any call reads the store. A body that
    // never reads it does not wait, so a full disk budget still answers
    // `getblockcount`.
    let store_permit = if http_body_reads_store(&parsed) {
        Some(acquire_store_budget(&ctx, ApiSurface::Rpc).await)
    } else {
        None
    };
    let joined = tokio::task::spawn_blocking(move || {
        let _g = BlockingRegion::enter();
        // A disconnected client drops this handler, but the blocking work
        // keeps running. Keep its permit with the blocking work.
        let _store = store_permit;
        exec_http_rpc(&ctx, parsed, &[])
    })
    .await;
    match joined {
        Ok(HttpRpcOut::Json(status, body)) => json_rpc_response(status, body),
        Ok(HttpRpcOut::Empty(status)) => status.into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("rpc join: {e}")).into_response(),
    }
}

#[doc(hidden)]
pub fn parse_error_response() -> Response {
    json_rpc_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        reply_v1(
            Some(serde_json::Value::Null),
            None,
            Some(serde_json::json!({ "code": -32700, "message": "Parse error" })),
        ),
    )
}

/// `serde_json` maps sort keys. The wire order is `jsonrpc`, `result`,
/// `error`, `id`, and the body ends with `\n`.
fn json_rpc_response(status: StatusCode, value: serde_json::Value) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        json_rpc_body(&value),
    )
        .into_response()
}

fn json_rpc_body(value: &serde_json::Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_json_rpc_top(&mut out, value);
    out.push(b'\n');
    out
}

fn write_json_rpc_top(out: &mut Vec<u8>, value: &serde_json::Value) {
    if let Some(items) = value.as_array() {
        out.push(b'[');
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write_json_rpc_envelope(out, item);
        }
        out.push(b']');
        return;
    }
    write_json_rpc_envelope(out, value);
}

fn write_json_rpc_envelope(out: &mut Vec<u8>, value: &serde_json::Value) {
    let Some(obj) = value.as_object() else {
        serde_json::to_writer(&mut *out, value).expect("json value");
        return;
    };
    out.push(b'{');
    let mut first = true;
    for key in ["jsonrpc", "result", "error", "id"] {
        if let Some(field) = obj.get(key) {
            write_json_key(out, &mut first, key, field);
        }
    }
    for (key, field) in obj {
        if matches!(key.as_str(), "jsonrpc" | "result" | "error" | "id") {
            continue;
        }
        write_json_key(out, &mut first, key, field);
    }
    out.push(b'}');
}

fn write_json_key(out: &mut Vec<u8>, first: &mut bool, key: &str, value: &serde_json::Value) {
    if !*first {
        out.push(b',');
    }
    *first = false;
    serde_json::to_writer(&mut *out, key).expect("json key");
    out.push(b':');
    serde_json::to_writer(&mut *out, value).expect("json value");
}

#[doc(hidden)]
pub enum HttpRpcOut {
    Json(StatusCode, serde_json::Value),
    Empty(StatusCode),
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum JsonRpcVer {
    V1,
    V2,
}

#[doc(hidden)]
pub fn parse_jsonrpc_ver(req: &serde_json::Value) -> Result<JsonRpcVer, (i64, &'static str)> {
    match req.get("jsonrpc") {
        None => Ok(JsonRpcVer::V1),
        Some(serde_json::Value::String(s)) if s == "1.0" || s == "1.1" => Ok(JsonRpcVer::V1),
        Some(serde_json::Value::String(s)) if s == "2.0" => Ok(JsonRpcVer::V2),
        Some(serde_json::Value::String(_)) => Err((-32600, "JSON-RPC version not supported")),
        Some(_) => Err((-32600, "jsonrpc field must be a string")),
    }
}

#[doc(hidden)]
pub fn reply_v1(
    id: Option<serde_json::Value>,
    result: Option<serde_json::Value>,
    error: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut o = serde_json::Map::new();
    if let Some(id) = id {
        o.insert("id".into(), id);
    }
    o.insert("result".into(), result.unwrap_or(serde_json::Value::Null));
    o.insert("error".into(), error.unwrap_or(serde_json::Value::Null));
    serde_json::Value::Object(o)
}

#[doc(hidden)]
pub fn reply_v2(
    id: serde_json::Value,
    result: Option<serde_json::Value>,
    error: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut o = serde_json::Map::new();
    o.insert("jsonrpc".into(), serde_json::json!("2.0"));
    o.insert("id".into(), id);
    if let Some(e) = error {
        o.insert("error".into(), e);
    } else {
        o.insert("result".into(), result.unwrap_or(serde_json::Value::Null));
    }
    serde_json::Value::Object(o)
}

#[doc(hidden)]
pub fn v1_http_status(error: &serde_json::Value) -> StatusCode {
    match error.get("code").and_then(|c| c.as_i64()) {
        Some(-32600) => StatusCode::BAD_REQUEST,
        Some(-32601) => StatusCode::NOT_FOUND,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn http_call_reads_store(req: &serde_json::Value) -> bool {
    match req.get("method").and_then(|m| m.as_str()) {
        Some(method) => crate::methods::rpc_call_reads_store(method),
        None => true,
    }
}

fn http_body_reads_store(parsed: &serde_json::Value) -> bool {
    if let Some(arr) = parsed.as_array() {
        return arr.iter().any(http_call_reads_store);
    }
    http_call_reads_store(parsed)
}

fn http_call_is_scan(req: &serde_json::Value) -> bool {
    req.get("method").and_then(|m| m.as_str()) == Some("gettxoutsetinfo")
}

fn http_body_has_scan(parsed: &serde_json::Value) -> bool {
    if let Some(arr) = parsed.as_array() {
        return arr.iter().any(http_call_is_scan);
    }
    http_call_is_scan(parsed)
}

/// Admits one `gettxoutsetinfo` at a time. Core rejects bad `params` at
/// parse time in every version, so only a call that parsed gets the busy
/// reply.
fn admit_scan(
    req: &serde_json::Value,
    scan_gate: &Arc<tokio::sync::Semaphore>,
) -> Result<tokio::sync::OwnedSemaphorePermit, OneOut> {
    let env = parse_envelope(req)?;
    if let Err(err) = parse_params(req) {
        return Err(invalid_request_reply(&env, err));
    }
    scan_gate.clone().try_acquire_owned().map_err(|_| {
        error_reply(
            &env,
            serde_json::json!({
                "code": -32603,
                "message": "gettxoutsetinfo already running",
            }),
        )
    })
}

/// Set when the HTTP future is dropped, including a client disconnect.
struct ScanCancel(Arc<AtomicBool>);

impl Drop for ScanCancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn waits_for_received_tip(ctx: &RpcContext, method: &str) -> bool {
    matches!(method, "getblockcount" | "getbestblockhash") && ctx.chain.rpc_wait_received_blocks()
}

fn http_body_awaits_tip(ctx: &RpcContext, parsed: &serde_json::Value) -> bool {
    let method_awaits = |req: &serde_json::Value| {
        req.get("method")
            .and_then(|m| m.as_str())
            .is_some_and(|method| {
                crate::methods::request_task_method(method) || waits_for_received_tip(ctx, method)
            })
    };
    if let Some(arr) = parsed.as_array() {
        arr.iter().any(method_awaits)
    } else {
        method_awaits(parsed)
    }
}

fn http_call_is_longpoll(req: &serde_json::Value) -> bool {
    match req.get("method").and_then(|m| m.as_str()) {
        Some("waitforblock" | "waitforblockheight" | "waitfornewblock") => true,
        // A template with no longpollid returns immediately. Dropping the
        // slot first lets another POST take it, and `gbt_request` would run
        // before the queue check.
        Some("getblocktemplate") => gbt_request_will_wait(req),
        _ => false,
    }
}

/// `true` when `getblocktemplate` will park on a longpollid. Proposal mode
/// and an invalid mode return without waiting. A non-string id still waits.
fn gbt_request_will_wait(req: &serde_json::Value) -> bool {
    let Some(params) = req.get("params") else {
        return false;
    };
    let Some(parsed) = crate::methods::RpcParams::from_json(params) else {
        return false;
    };
    let Some(obj) = parsed
        .get(0, "template_request")
        .and_then(serde_json::Value::as_object)
    else {
        return false;
    };
    match obj.get("mode") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::String(mode)) if mode == "template" => {}
        Some(_) => return false,
    }
    match obj.get("longpollid") {
        None | Some(serde_json::Value::Null) => false,
        Some(_) => true,
    }
}

fn http_call_is_template(req: &serde_json::Value) -> bool {
    req.get("method").and_then(|m| m.as_str()) == Some("getblocktemplate")
}

fn http_body_has_template(parsed: &serde_json::Value) -> bool {
    if let Some(arr) = parsed.as_array() {
        arr.iter().any(http_call_is_template)
    } else {
        http_call_is_template(parsed)
    }
}

/// The call drops its work-queue slot before it runs, because it may wait.
#[doc(hidden)]
pub fn call_waits_without_work_queue(req: &serde_json::Value) -> bool {
    http_call_is_longpoll(req)
}

fn http_body_has_longpoll(parsed: &serde_json::Value) -> bool {
    if let Some(arr) = parsed.as_array() {
        arr.iter().any(http_call_is_longpoll)
    } else {
        http_call_is_longpoll(parsed)
    }
}

fn work_queue_exceeded_reply(req: &serde_json::Value) -> Option<serde_json::Value> {
    let ver = parse_jsonrpc_ver(req).unwrap_or(JsonRpcVer::V1);
    let has_id = req.as_object().is_some_and(|m| m.contains_key("id"));
    if ver == JsonRpcVer::V2 && !has_id {
        return None;
    }
    let err = serde_json::json!({
        "code": -32603,
        "message": "Work queue depth exceeded",
    });
    let id = req.get("id").cloned();
    Some(match ver {
        JsonRpcVer::V2 => reply_v2(id.unwrap_or(serde_json::Value::Null), None, Some(err)),
        JsonRpcVer::V1 => reply_v1(id, None, Some(err)),
    })
}

enum QueueFull {
    Work,
    ReceivedTip,
}

async fn reacquire_work(state: &AppState) -> Result<tokio::sync::OwnedSemaphorePermit, QueueFull> {
    Arc::clone(&state.work_queue)
        .acquire_owned()
        .await
        .map_err(|_| QueueFull::Work)
}

async fn park_received_tip(
    state: &AppState,
    req: &serde_json::Value,
    method: &str,
    hold: &mut Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<HttpWaitPrep, QueueFull> {
    use crate::methods::chain::{received_tip_error, RECEIVED_TIP_TIMEOUT};

    let env = match parse_envelope(req) {
        Ok(env) => env,
        Err(out) => return Ok(HttpWaitPrep::Reply(out)),
    };
    let params = match parse_params(req) {
        Ok(p) => p,
        Err(err) => return Ok(HttpWaitPrep::Reply(invalid_request_reply(&env, err))),
    };
    if let Err(err) = params.reject_unknown(&[]) {
        return Ok(HttpWaitPrep::Reply(error_reply(&env, err)));
    }
    let ctx = &state.ctx;
    let chain = &ctx.chain;
    let failed = |err| HttpWaitPrep::Reply(error_reply(&env, received_tip_error(err)));
    // One budget per batch item. A busy lane or admission queue after the
    // coordinator replies must not keep the listener connection indefinitely.
    let read = async {
        let active = crate::methods::ActiveCall::enter(&ctx.active, method);
        let wait = match chain.pending_ibd_tip_read() {
            Ok(wait) => wait,
            Err(err) => return Ok(failed(err)),
        };
        if let Some(wait) = wait {
            let _slot = state
                .received_tip_waits
                .try_acquire()
                .map_err(|_| QueueFull::ReceivedTip)?;
            drop(hold.take());
            if let Err(err) = wait.wait(RECEIVED_TIP_TIMEOUT).await {
                return Ok(failed(err));
            }
        } else {
            drop(hold.take());
        }
        // A reorg can start during readmission. Keep the hash and height
        // from one idle, in-memory publication.
        let snap = rbitcoin_net::tip_accept::sample_idle(|| ctx.query.published_tip())
            .await
            .map(|tip| (crate::methods::hash_hex_display(&tip.hash), tip.height));
        drop(active);
        *hold = Some(reacquire_work(state).await?);
        let store_permit = if crate::methods::rpc_call_reads_store(method) {
            rbitcoin_net::acquire_armed_store_budget().await
        } else {
            None
        };
        Ok(HttpWaitPrep::Received { snap, store_permit })
    };
    tokio::time::timeout(RECEIVED_TIP_TIMEOUT, read)
        .await
        .unwrap_or_else(|_| Ok(failed(rbitcoin_net::NetError::Timeout)))
}

async fn prepare_ordered_call(
    state: &AppState,
    req: &serde_json::Value,
    hold: &mut Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<HttpWaitPrep, QueueFull> {
    // Refuse a full queue before any tip poll or store-budget wait.
    if hold.is_none() {
        *hold = Some(
            Arc::clone(&state.work_queue)
                .try_acquire_owned()
                .map_err(|_| QueueFull::Work)?,
        );
    }
    let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
    if waits_for_received_tip(&state.ctx, method) {
        return park_received_tip(state, req, method, hold).await;
    }
    if !http_call_is_longpoll(req) {
        return Ok(HttpWaitPrep::Skip);
    }
    drop(hold.take());
    let prep = satisfy_one_http_wait(&state.ctx, req).await;
    // Preserve the observed result and the order of later calls in this POST.
    *hold = Some(reacquire_work(state).await?);
    Ok(prep)
}

async fn exec_http_rpc_async(
    state: &AppState,
    parsed: serde_json::Value,
    scan_cancel: Option<Arc<AtomicBool>>,
) -> Result<HttpRpcOut, ()> {
    if let Some(arr) = parsed.as_array() {
        return exec_http_batch_async(state, arr, scan_cancel).await;
    }
    if parsed.is_object() {
        return exec_http_object_async(state, parsed, scan_cancel).await;
    }
    Ok(HttpRpcOut::Json(
        StatusCode::INTERNAL_SERVER_ERROR,
        reply_v1(
            Some(serde_json::Value::Null),
            None,
            Some(serde_json::json!({ "code": -32700, "message": "Parse error" })),
        ),
    ))
}

async fn exec_http_batch_async(
    state: &AppState,
    arr: &[serde_json::Value],
    scan_cancel: Option<Arc<AtomicBool>>,
) -> Result<HttpRpcOut, ()> {
    let mut hold = None;
    let mut out = Vec::new();
    for (i, req) in arr.iter().enumerate() {
        let prep = match prepare_ordered_call(state, req, &mut hold).await {
            Ok(prep) => prep,
            Err(QueueFull::ReceivedTip) => {
                out.extend(work_queue_exceeded_reply(req));
                continue;
            }
            Err(QueueFull::Work) if i == 0 => return Err(()),
            Err(QueueFull::Work) => {
                for rest in &arr[i..] {
                    if let Some(body) = work_queue_exceeded_reply(rest) {
                        out.push(body);
                    }
                }
                if out.is_empty() {
                    return Ok(HttpRpcOut::Empty(StatusCode::NO_CONTENT));
                }
                return Ok(HttpRpcOut::Json(
                    StatusCode::OK,
                    serde_json::Value::Array(out),
                ));
            }
        };
        let one_cancel = if http_call_is_scan(req) {
            scan_cancel.clone()
        } else {
            None
        };
        match exec_one_async(&state.ctx, req, prep, &state.scan_gate, one_cancel).await {
            OneOut::Reply(body) => out.push(body),
            OneOut::Notification => {}
            OneOut::BadVersion { error } => {
                out.push(reply_v1(
                    Some(req.get("id").cloned().unwrap_or(serde_json::Value::Null)),
                    None,
                    Some(error),
                ));
            }
        }
    }
    if out.is_empty() && !arr.is_empty() {
        return Ok(HttpRpcOut::Empty(StatusCode::NO_CONTENT));
    }
    Ok(HttpRpcOut::Json(
        StatusCode::OK,
        serde_json::Value::Array(out),
    ))
}

async fn exec_http_object_async(
    state: &AppState,
    parsed: serde_json::Value,
    scan_cancel: Option<Arc<AtomicBool>>,
) -> Result<HttpRpcOut, ()> {
    let mut hold = None;
    let prep = prepare_ordered_call(state, &parsed, &mut hold)
        .await
        .map_err(|_| ())?;
    Ok(
        match exec_one_async(&state.ctx, &parsed, prep, &state.scan_gate, scan_cancel).await {
            OneOut::Reply(body) => {
                let ver = parse_jsonrpc_ver(&parsed).unwrap_or(JsonRpcVer::V1);
                let status = if ver == JsonRpcVer::V2 {
                    StatusCode::OK
                } else if let Some(err) = body.get("error").filter(|e| !e.is_null()) {
                    v1_http_status(err)
                } else {
                    StatusCode::OK
                };
                HttpRpcOut::Json(status, body)
            }
            OneOut::Notification => HttpRpcOut::Empty(StatusCode::NO_CONTENT),
            OneOut::BadVersion { error } => HttpRpcOut::Json(
                StatusCode::BAD_REQUEST,
                reply_v1(parsed.get("id").cloned(), None, Some(error)),
            ),
        },
    )
}

async fn exec_blocking_method(
    ctx: &Arc<RpcContext>,
    req: &serde_json::Value,
    method: &str,
    prep: HttpWaitPrep,
    scan_gate: &Arc<tokio::sync::Semaphore>,
    scan_cancel: Option<Arc<AtomicBool>>,
) -> OneOut {
    let id = req.get("id").cloned();
    let req = req.clone();
    let ctx = Arc::clone(ctx);
    // Admit one scan before waiting for the store budget. A second scan gets
    // the busy reply even while this one is parked on the disk budget. The
    // permit moves into the blocking closure so a dropped request cannot
    // release it while the scan still runs.
    let scan_permit = if method == "gettxoutsetinfo" {
        match admit_scan(&req, scan_gate) {
            Ok(permit) => Some(permit),
            Err(out) => return out,
        }
    } else {
        None
    };
    // A template confirms the tip after the permit, still off the connect
    // mutex. Other methods only take the permit.
    let waited = prep.satisfied();
    let (snap, store_permit, template_prev) = match prep {
        HttpWaitPrep::Received { snap, store_permit } => (snap.map(Ok), store_permit, None),
        HttpWaitPrep::Reply(out) => return out,
        other => {
            let snap = match other {
                HttpWaitPrep::Waited(snap) => snap,
                _ => None,
            };
            let (store, prev) = if method == "getblocktemplate" {
                let sample =
                    rbitcoin_net::sample_template_prev_for_build(Some(Arc::clone(&ctx.mempool)))
                        .await;
                (sample.permit, sample.armed)
            } else if !crate::methods::rpc_call_reads_store(method) {
                (None, None)
            } else {
                (rbitcoin_net::acquire_armed_store_budget().await, None)
            };
            (snap, store, prev)
        }
    };
    match tokio::task::spawn_blocking(move || {
        let _g = BlockingRegion::enter();
        // The ordered batch path drops this request future independently of
        // the blocking work; keep the scan gate with the work.
        let _scan = scan_permit;
        let _store = rbitcoin_net::hold_store_permit(store_permit);
        let _prev = template_prev.map(rbitcoin_net::arm_template_prev_sample);
        if waited {
            crate::methods::set_http_wait_satisfied(true);
            crate::methods::set_http_wait_snap(snap);
        }
        crate::methods::set_scan_cancel(scan_cancel);
        let out = exec_one(&ctx, &req);
        crate::methods::set_scan_cancel(None);
        crate::methods::set_http_wait_satisfied(false);
        crate::methods::set_http_wait_snap(None);
        out
    })
    .await
    {
        Ok(out) => out,
        Err(e) => OneOut::Reply(reply_v1(
            id,
            None,
            Some(serde_json::json!({ "code": -1, "message": format!("rpc join: {e}") })),
        )),
    }
}

/// Request fields that decide the reply shape. Parsed once per entry point.
struct Envelope {
    ver: JsonRpcVer,
    id: Option<serde_json::Value>,
    notification: bool,
}

fn parse_envelope(req: &serde_json::Value) -> Result<Envelope, OneOut> {
    let ver = match parse_jsonrpc_ver(req) {
        Ok(v) => v,
        Err((code, msg)) => {
            return Err(OneOut::BadVersion {
                error: serde_json::json!({ "code": code, "message": msg }),
            });
        }
    };
    let has_id = req.as_object().is_some_and(|m| m.contains_key("id"));
    Ok(Envelope {
        ver,
        notification: ver == JsonRpcVer::V2 && !has_id,
        id: has_id.then(|| req.get("id").cloned().unwrap_or(serde_json::Value::Null)),
    })
}

/// Core `JSONRPCRequest::parse`: an absent or null method is missing, any
/// other non-string method is the wrong type.
fn parse_method(req: &serde_json::Value) -> Result<&str, &'static str> {
    match req.get("method") {
        None | Some(serde_json::Value::Null) => Err("Missing method"),
        Some(serde_json::Value::String(m)) => Ok(m),
        Some(_) => Err("Method must be a string"),
    }
}

fn parse_params(req: &serde_json::Value) -> Result<crate::methods::RpcParams, serde_json::Value> {
    match req.get("params") {
        None | Some(serde_json::Value::Null) => Ok(crate::methods::RpcParams::empty()),
        Some(v) => crate::methods::RpcParams::from_json(v).ok_or_else(|| {
            serde_json::json!({
                "code": -32600,
                "message": "Params must be an array or object",
            })
        }),
    }
}

/// Error reply in the request's version, or no reply for a notification.
fn error_reply(env: &Envelope, error: serde_json::Value) -> OneOut {
    if env.notification {
        return OneOut::Notification;
    }
    invalid_request_reply(env, error)
}

/// Error reply for a request whose `method` or `params` failed to parse.
/// Only a valid 2.0 request without an id is a notification, so a malformed
/// one is still answered, with `id: null` when it has none (as in Core).
fn invalid_request_reply(env: &Envelope, error: serde_json::Value) -> OneOut {
    let id = env.id.clone();
    OneOut::Reply(match env.ver {
        JsonRpcVer::V2 => reply_v2(id.unwrap_or(serde_json::Value::Null), None, Some(error)),
        JsonRpcVer::V1 => reply_v1(id, None, Some(error)),
    })
}

/// Dispatch result in the request's version, or no reply for a notification.
fn dispatch_reply(env: &Envelope, result: Result<serde_json::Value, serde_json::Value>) -> OneOut {
    if env.notification {
        return OneOut::Notification;
    }
    let id_v1 = env.id.clone();
    let id_v2 = env.id.clone().unwrap_or(serde_json::Value::Null);
    OneOut::Reply(match (env.ver, result) {
        (JsonRpcVer::V2, Ok(v)) => reply_v2(id_v2, Some(v), None),
        (JsonRpcVer::V1, Ok(v)) => reply_v1(id_v1, Some(v), None),
        (JsonRpcVer::V2, Err(e)) => reply_v2(id_v2, None, Some(e)),
        (JsonRpcVer::V1, Err(e)) => reply_v1(id_v1, None, Some(e)),
    })
}

async fn exec_one_async(
    ctx: &Arc<RpcContext>,
    req: &serde_json::Value,
    prep: HttpWaitPrep,
    scan_gate: &Arc<tokio::sync::Semaphore>,
    scan_cancel: Option<Arc<AtomicBool>>,
) -> OneOut {
    let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
    if !crate::methods::request_task_method(method) {
        return exec_blocking_method(ctx, req, method, prep, scan_gate, scan_cancel).await;
    }
    let env = match parse_envelope(req) {
        Ok(env) => env,
        Err(out) => return out,
    };
    let params = match parse_params(req) {
        Ok(p) => p,
        Err(err) => return invalid_request_reply(&env, err),
    };
    let params_s = req
        .get("params")
        .map(|p| serde_json::to_string(p).unwrap_or_else(|_| "[]".into()))
        .unwrap_or_else(|| "[]".into());
    let t0 = Instant::now();
    let dispatched = crate::methods::dispatch_tip_connect(ctx, method, params).await;
    let wall_ms = t0.elapsed().as_millis() as u64;
    let err_s = match &dispatched {
        Err(e) => e
            .get("message")
            .and_then(|m| m.as_str())
            .map(str::to_string),
        Ok(_) => None,
    };
    rbitcoin_log::api_call("rpc", "-", method, &params_s, wall_ms, err_s.as_deref());
    dispatch_reply(&env, dispatched)
}

#[doc(hidden)]
pub fn exec_http_rpc(ctx: &RpcContext, parsed: serde_json::Value, waited: &[bool]) -> HttpRpcOut {
    if let Some(arr) = parsed.as_array() {
        let mut out = Vec::new();
        for (i, req) in arr.iter().enumerate() {
            let slot = waited.get(i).copied().unwrap_or(false);
            if slot {
                crate::methods::set_http_wait_satisfied(true);
            }
            let one = exec_one(ctx, req);
            if slot {
                crate::methods::set_http_wait_satisfied(false);
            }
            match one {
                OneOut::Reply(body) => out.push(body),
                OneOut::Notification => {}
                OneOut::BadVersion { error } => {
                    out.push(reply_v1(
                        Some(req.get("id").cloned().unwrap_or(serde_json::Value::Null)),
                        None,
                        Some(error),
                    ));
                }
            }
        }
        if out.is_empty() && !arr.is_empty() {
            return HttpRpcOut::Empty(StatusCode::NO_CONTENT);
        }
        return HttpRpcOut::Json(StatusCode::OK, serde_json::Value::Array(out));
    }
    if parsed.is_object() {
        let slot = waited.first().copied().unwrap_or(false);
        if slot {
            crate::methods::set_http_wait_satisfied(true);
        }
        let one = exec_one(ctx, &parsed);
        if slot {
            crate::methods::set_http_wait_satisfied(false);
        }
        return match one {
            OneOut::Reply(body) => {
                let ver = parse_jsonrpc_ver(&parsed).unwrap_or(JsonRpcVer::V1);
                let status = if ver == JsonRpcVer::V2 {
                    StatusCode::OK
                } else if let Some(err) = body.get("error").filter(|e| !e.is_null()) {
                    v1_http_status(err)
                } else {
                    StatusCode::OK
                };
                HttpRpcOut::Json(status, body)
            }
            OneOut::Notification => HttpRpcOut::Empty(StatusCode::NO_CONTENT),
            OneOut::BadVersion { error } => HttpRpcOut::Json(
                StatusCode::BAD_REQUEST,
                reply_v1(parsed.get("id").cloned(), None, Some(error)),
            ),
        };
    }
    HttpRpcOut::Json(
        StatusCode::INTERNAL_SERVER_ERROR,
        reply_v1(
            Some(serde_json::Value::Null),
            None,
            Some(serde_json::json!({ "code": -32700, "message": "Parse error" })),
        ),
    )
}

#[doc(hidden)]
pub enum OneOut {
    Reply(serde_json::Value),
    Notification,
    BadVersion { error: serde_json::Value },
}

#[doc(hidden)]
pub fn exec_one(ctx: &RpcContext, req: &serde_json::Value) -> OneOut {
    // A non-object batch element: Core's `JSONRPCRequest::parse` throws
    // before it reads an id or version, so the reply is v1 with `id: null`.
    if !req.is_object() {
        return OneOut::Reply(reply_v1(
            Some(serde_json::Value::Null),
            None,
            Some(serde_json::json!({ "code": -32600, "message": "Invalid Request object" })),
        ));
    }
    let env = match parse_envelope(req) {
        Ok(env) => env,
        Err(out) => return out,
    };
    let method = match parse_method(req) {
        Ok(m) => m,
        Err(message) => {
            return invalid_request_reply(
                &env,
                serde_json::json!({ "code": -32600, "message": message }),
            );
        }
    };
    let params = match parse_params(req) {
        Ok(p) => p,
        Err(err) => return invalid_request_reply(&env, err),
    };
    if method == "getblocktemplate" && !crate::methods::http_wait_satisfied() {
        rbitcoin_log::info!("ThreadRPCServer method=getblocktemplate");
    }
    let params_s = req
        .get("params")
        .map(|p| serde_json::to_string(p).unwrap_or_else(|_| "[]".into()))
        .unwrap_or_else(|| "[]".into());
    let t0 = Instant::now();
    let dispatched = handle_request_dispatch(ctx, method, params);
    let wall_ms = t0.elapsed().as_millis() as u64;
    let err_s = match &dispatched {
        Err(e) => e
            .get("message")
            .and_then(|m| m.as_str())
            .map(|s| s.to_string()),
        Ok(_) => None,
    };
    rbitcoin_log::api_call("rpc", "-", method, &params_s, wall_ms, err_s.as_deref());
    dispatch_reply(&env, dispatched)
}

#[doc(hidden)]
pub fn handle_request_dispatch(
    ctx: &RpcContext,
    method: &str,
    params: crate::methods::RpcParams,
) -> Result<serde_json::Value, serde_json::Value> {
    crate::methods::dispatch(ctx, method, params)
}

#[doc(hidden)]
pub fn authorized(auth: &RpcAuth, cookie: Option<&RpcCookie>, headers: &HeaderMap) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    if let Some(token) = parse_bearer_auth(value) {
        return auth.matches_token(token);
    }
    let Some(cookie) = cookie else {
        return false;
    };
    parse_basic_auth(value).is_some_and(|credentials| cookie.matches_credentials(&credentials))
}
