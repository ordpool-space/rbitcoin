//! Esplora HTTP listener (axum + tower limits).

use crate::handlers;
use crate::tx_json::{
    build_tx_json, build_tx_json_from_tx, pool_settle, require_settled, tx_listing,
    tx_status_json_in, Listing,
};
use axum::body::Bytes;
use axum::extract::{FromRequestParts, Path, Query as AxumQuery, Request, State};
use axum::http::request::Parts;
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use bitcoin::consensus::Encodable;
use bitcoin::Network;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use rbitcoin_electrum::ServeLimits;
use rbitcoin_net::write_deadline::{ResponseBudget, WriteDeadline};
use rbitcoin_net::MempoolHub;
use rbitcoin_net::RequestMeter;
use rbitcoin_primitives::Height;
use rbitcoin_query::{ChainView, ChainViewKind, Query, ShJoinSlot};
use rbitcoin_store::StoreError;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinHandle;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;

/// Esplora REST requests: the `tip: perf` window and the `/metrics` totals.
#[doc(hidden)]
pub static METER: RequestMeter = RequestMeter::new();

/// Esplora REST request meters since the previous sample: `(count, sum_us, max_us)`.
/// Running totals are untouched ([`perf_totals`]).
pub fn sample_reset_perf() -> (u64, u64, u64) {
    METER.take_window()
}

/// Running Esplora REST totals for `/metrics`: `(requests, sum_us)`.
pub fn perf_totals() -> (u64, u64) {
    METER.totals()
}

pub async fn meter_rest(req: Request, next: Next) -> Response {
    let method = req.method().as_str().to_string();
    let path = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| req.uri().path().to_string());
    let t0 = Instant::now();
    let resp = next.run(req).await;
    let elapsed = t0.elapsed();
    let us = elapsed.as_micros() as u64;
    METER.note(us);
    let status = resp.status();
    let err = if status.is_success() {
        None
    } else {
        Some(status.as_str().to_string())
    };
    rbitcoin_log::api_call(
        "esplora",
        "-",
        &format!("{method} {path}"),
        "",
        elapsed.as_millis() as u64,
        err.as_deref(),
    );
    resp
}

pub const HDR_CHAIN_TIP: &str = "x-bitcoin-chain-tip";
pub const HDR_CHAIN_TIP_HEIGHT: &str = "x-bitcoin-chain-tip-height";

#[doc(hidden)]
pub fn stamp_chain_view_headers(resp: &mut Response, view: &ChainView) {
    let hash = block_hash_hex(&view.hash);
    let height = view.height.0.to_string();
    if let Ok(v) = HeaderValue::from_str(&hash) {
        resp.headers_mut().insert(HDR_CHAIN_TIP, v);
    }
    if let Ok(v) = HeaderValue::from_str(&height) {
        resp.headers_mut().insert(HDR_CHAIN_TIP_HEIGHT, v);
    }
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("X-Bitcoin-Chain-Tip, X-Bitcoin-Chain-Tip-Height"),
    );
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct AsOfQuery {
    pub asof: Option<String>,
}

/// Parsed `?asof=` (None if omitted). Invalid hex is 404.
#[derive(Clone, Copy, Debug)]
pub struct AsOf(pub Option<[u8; 32]>);

impl FromRequestParts<AppState> for AsOf {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let AxumQuery(q) = AxumQuery::<AsOfQuery>::from_request_parts(parts, state)
            .await
            .map_err(|_| not_found())?;
        parse_asof_param(&q).map(AsOf).map_err(|_| not_found())
    }
}

#[allow(clippy::result_unit_err)] // a bad asof is (); the extractor maps it to not found
pub fn parse_asof_param(q: &AsOfQuery) -> Result<Option<[u8; 32]>, ()> {
    match q.asof.as_deref() {
        None => Ok(None),
        Some(s) => parse_hash32(s).map(Some),
    }
}

pub fn attach_chain_view(mut resp: Response, view: ChainView) -> Response {
    resp.extensions_mut().insert(view);
    resp
}

pub fn maybe_attach_view(resp: Response, view: Option<ChainView>) -> Response {
    match view {
        Some(v) => attach_chain_view(resp, v),
        None => resp,
    }
}

/// A JSON body whose encoded size is at least 4 KiB. The listener encodes it
/// on `rbtc-scripts-*` after the store join returns.
#[derive(Clone)]
struct HeavyJson(Arc<Value>);

/// Encode on this thread when the body is under 4 KiB. A heavier body waits
/// for [`ensure_json`] so a blocking-pool thread is not held across the encode.
#[doc(hidden)]
pub fn json_reply_here(v: impl Serialize) -> Response {
    let v = match serde_json::to_value(v) {
        Ok(v) => v,
        Err(_) => {
            return (
                [(header::CONTENT_TYPE, "application/json")],
                Vec::<u8>::from(&b"{}"[..]),
            )
                .into_response();
        }
    };
    if !rbitcoin_electrum::json_is_cpu_heavy(&v) {
        return json_bytes_reply(serde_json::to_vec(&v).unwrap_or_else(|_| b"{}".to_vec()));
    }
    let mut resp = Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::empty())
        .expect("json response");
    resp.extensions_mut().insert(HeavyJson(Arc::new(v)));
    resp
}

/// A body that serializes itself and encodes to at least 4 KiB, encoded by
/// [`ensure_json`] through [`heavy_encode`] under a share of
/// [`ESPLORA_REPLY_BYTES`]: no `serde_json::Value` tree is built.
#[derive(Clone)]
struct HeavyBody(Arc<std::sync::Mutex<Option<HeavyJob>>>);

/// The encode of a [`HeavyBody`], run once.
#[doc(hidden)]
pub type EncodeBody = Box<dyn FnOnce() -> Vec<u8> + Send>;

/// A [`HeavyBody`]'s encode, the most bytes it writes, the listener
/// whose reply budget it is charged to, and the share the handler already
/// holds for it, if any.
struct HeavyJob {
    encode: EncodeBody,
    bound: usize,
    st: AppState,
    share: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// Large encodes that run at once. Each holds its output and the rows it
/// reads from while it runs.
#[doc(hidden)]
pub const HEAVY_ENCODES: usize = 2;
static HEAVY_ENCODE_SLOTS: Semaphore = Semaphore::const_new(HEAVY_ENCODES);
static HEAVY_ENCODES_WAITING: AtomicUsize = AtomicUsize::new(0);
static HEAVY_ENCODES_STARTED: AtomicUsize = AtomicUsize::new(0);

/// Encodes waiting for one of the [`HEAVY_ENCODES`] slots, encodes
/// started since the process began, and slots free now.
#[doc(hidden)]
pub fn heavy_encodes() -> (usize, usize, usize) {
    (
        HEAVY_ENCODES_WAITING.load(Ordering::SeqCst),
        HEAVY_ENCODES_STARTED.load(Ordering::SeqCst),
        HEAVY_ENCODE_SLOTS.available_permits(),
    )
}

/// Run `encode` on the blocking pool once one of the [`HEAVY_ENCODES`]
/// slots is free, holding `share` of the reply budget. A waiting encode
/// holds no thread; a running one holds a blocking-pool thread, never an
/// `rbtc-scripts-*` worker, so block and mempool script checks keep their
/// pool. The slot and the share move into the encode and are held until
/// it returns, even when the caller is dropped meanwhile: a request that
/// goes away does not free either while its encode still allocates. The
/// share comes back with the bytes. `None` when the encode panicked.
#[doc(hidden)]
pub async fn heavy_encode(
    encode: EncodeBody,
    share: tokio::sync::OwnedSemaphorePermit,
) -> Option<(Vec<u8>, tokio::sync::OwnedSemaphorePermit)> {
    struct Waiting;
    impl Drop for Waiting {
        fn drop(&mut self) {
            HEAVY_ENCODES_WAITING.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let waiting = {
        HEAVY_ENCODES_WAITING.fetch_add(1, Ordering::SeqCst);
        Waiting
    };
    let slot = HEAVY_ENCODE_SLOTS.acquire().await.ok()?;
    drop(waiting);
    HEAVY_ENCODES_STARTED.fetch_add(1, Ordering::SeqCst);
    tokio::task::spawn_blocking(move || {
        let bytes = encode();
        drop(slot);
        (bytes, share)
    })
    .await
    .ok()
}

/// `v` as JSON, written into one buffer of `bound` bytes (the share
/// charged for it), trimmed to its length after: the buffer never grows by
/// doubling past what is charged when `bound` holds. `{}` when `v` does not
/// serialize.
#[doc(hidden)]
pub fn encode_within(v: &impl Serialize, bound: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(bound);
    if serde_json::to_writer(&mut out, v).is_err() {
        out.clear();
        out.extend_from_slice(b"{}");
    }
    out.shrink_to_fit();
    out
}

/// Collects an encoded body while it stays under
/// [`rbitcoin_electrum::JSON_CPU_MIN`]; the write that would reach it fails
/// and sets `full`.
struct UnderCpuMin {
    buf: Vec<u8>,
    full: bool,
}

impl std::io::Write for UnderCpuMin {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(bytes.len()) >= rbitcoin_electrum::JSON_CPU_MIN {
            self.full = true;
            return Err(std::io::ErrorKind::OutOfMemory.into());
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A reply whose body `v` serializes itself. A body under 4 KiB encodes on
/// this thread, as [`json_reply_here`] does for a light value, so it never
/// waits for a heavy-encode slot or a reply-budget share; that encode stops
/// at 4 KiB. A heavier body encodes through [`heavy_encode`] to at most
/// `bound` bytes, charged to `st`'s reply budget ([`HeavyBody`]).
#[doc(hidden)]
pub fn json_body_reply(
    st: &AppState,
    v: impl Serialize + Send + 'static,
    bound: usize,
) -> Response {
    let mut here = UnderCpuMin {
        buf: Vec::new(),
        full: false,
    };
    match serde_json::to_writer(&mut here, &v) {
        Ok(()) => return json_bytes_reply(here.buf),
        Err(_) if !here.full => return json_bytes_reply(b"{}".to_vec()),
        Err(_) => {}
    }
    let encode: EncodeBody = Box::new(move || encode_within(&v, bound));
    let mut resp = Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::empty())
        .expect("json response");
    resp.extensions_mut()
        .insert(HeavyBody(Arc::new(std::sync::Mutex::new(Some(HeavyJob {
            encode,
            bound,
            st: st.clone(),
            share: None,
        })))));
    resp
}

/// `resp` with `share` as its [`HeavyBody`]'s share, taken by the handler
/// before it read the rows: it covers the rows and the body, and the
/// encode keeps it instead of taking its own. A reply without a heavy
/// body (an error) drops it.
pub(crate) fn charge_heavy_body(
    resp: Response,
    share: tokio::sync::OwnedSemaphorePermit,
) -> Response {
    if let Some(heavy) = resp.extensions().get::<HeavyBody>() {
        if let Some(job) = heavy.0.lock().ok().as_mut().and_then(|g| g.as_mut()) {
            job.share = Some(share);
        }
    }
    resp
}

/// The 503 of a reply whose share of [`ESPLORA_REPLY_BYTES`] was not free
/// within [`ESPLORA_REPLY_WAIT`], with `Retry-After` that wait.
pub(crate) fn reply_budget_busy() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(
            header::RETRY_AFTER,
            ESPLORA_REPLY_WAIT.as_secs().to_string(),
        )],
        REPLY_BUDGET_EXCEEDED,
    )
        .into_response()
}

/// Body of the 503 a reply gets when its share of [`ESPLORA_REPLY_BYTES`]
/// is not free in time.
#[doc(hidden)]
pub const REPLY_BUDGET_EXCEEDED: &str = "reply budget exceeded";

/// A JSON body the handler already encoded.
#[doc(hidden)]
pub fn json_bytes_reply(body: Vec<u8>) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Finish a [`json_reply_here`] body. A light reply is unchanged.
#[doc(hidden)]
pub async fn ensure_json(resp: Response) -> Response {
    let (mut parts, body) = resp.into_parts();
    if let Some(heavy) = parts.extensions.remove::<HeavyBody>() {
        let job = heavy.0.lock().ok().and_then(|mut e| e.take());
        let Some(HeavyJob {
            encode,
            bound,
            st,
            share,
        }) = job
        else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "json body taken").into_response();
        };
        let share = match share {
            Some(share) => share,
            None => {
                // A body that may outgrow the whole budget is refused: a
                // share capped at the total would not cover it.
                if bound > st.reply_bytes.total() {
                    return reply_budget_busy();
                }
                // The share is taken before the encode allocates, and goes
                // back only when the body's last slice is written or the
                // body dropped.
                let Some(share) = st
                    .reply_bytes
                    .take_or_unpin(bound, || st.unpin_reply_caches())
                    .await
                else {
                    return reply_budget_busy();
                };
                share
            }
        };
        let Some((bytes, share)) = heavy_encode(encode, share).await else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "json encode join failed").into_response();
        };
        return Response::from_parts(
            parts,
            st.reply_bytes.share_encoded(bytes, share).into_body(),
        );
    }
    let Some(heavy) = parts.extensions.remove::<HeavyJson>() else {
        return Response::from_parts(parts, body);
    };
    let bytes = match rbitcoin_electrum::encode_json_body(heavy.0).await {
        Ok(bytes) => bytes,
        Err(()) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "json encode join failed").into_response();
        }
    };
    Response::from_parts(parts, axum::body::Body::from(bytes))
}

async fn finish_heavy_json(req: Request, next: Next) -> Response {
    ensure_json(next.run(req).await).await
}

#[allow(clippy::result_large_err)] // public error enum
pub fn pin_or_reject(
    query: &Query,
    kind: ChainViewKind,
    asof: Option<[u8; 32]>,
) -> Result<Option<ChainView>, Response> {
    match query.pin_view(kind, asof.as_ref()) {
        Ok(None) if asof.is_some() => Err(not_found()),
        Ok(v) => Ok(v),
        Err(e) => Err(store_err(e)),
    }
}

#[doc(hidden)]
#[allow(clippy::result_unit_err)] // a bad asof is (); the caller treats it as no view
pub fn asof_hash_from_uri(uri: &axum::http::Uri) -> Result<Option<[u8; 32]>, ()> {
    let Some(query) = uri.query() else {
        return Ok(None);
    };
    for pair in query.split('&') {
        if let Some(v) = pair.strip_prefix("asof=") {
            if v.is_empty() {
                return Err(());
            }
            return parse_hash32(v).map(Some);
        }
    }
    Ok(None)
}

#[doc(hidden)]
pub fn path_uses_sh_view(path: &str) -> bool {
    path.starts_with("/address/")
        || path.starts_with("/scripthash/")
        || path.starts_with("/addresses/")
        || path.starts_with("/scripthashes/")
        || path.starts_with("/internal/address/")
        || path.starts_with("/internal/scripthash/")
}

/// COMPAT.md: `?asof=` on tx status/outspend(s), confirmed output and
/// tx-by-position reads, and address/scripthash `/` (and its `/internal`
/// twin), `/utxo`, `/txs`,
/// `/txs/chain`, `/txs/summary` (not `/txs/mempool`, not `GET /tx/{txid}`).
#[doc(hidden)]
pub fn path_accepts_asof(path: &str) -> bool {
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    matches!(
        segs.as_slice(),
        ["tx", _, "status"]
            | ["tx", _, "outspends"]
            | ["tx", _, "outspend", _]
            | ["tx", _, "out", _]
            | ["block-height", _, "tx", _]
            | ["block-height", _, "tx", _, "out", _]
            | ["block-heights", "txs", "outs"]
            | ["address", _]
            | ["scripthash", _]
            | ["internal", "address", _]
            | ["internal", "scripthash", _]
            | ["internal", "address", _, "history"]
            | ["internal", "scripthash", _, "history"]
            | ["address", _, "utxo"]
            | ["scripthash", _, "utxo"]
            | ["address", _, "txs"]
            | ["scripthash", _, "txs"]
            | ["address", _, "txs", "chain"]
            | ["scripthash", _, "txs", "chain"]
            | ["address", _, "txs", "chain", _]
            | ["scripthash", _, "txs", "chain", _]
            | ["address", _, "txs", "summary"]
            | ["scripthash", _, "txs", "summary"]
            | ["address", _, "txs", "summary", _]
            | ["scripthash", _, "txs", "summary", _]
    )
}

#[doc(hidden)]
pub fn path_never_pins(path: &str) -> bool {
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    matches!(
        segs.as_slice(),
        ["mempool"]
            | ["mempool", _]
            | ["fee-estimates"]
            | ["tx"]
            | ["txs", "package"]
            | ["address", _, "txs", "mempool"]
            | ["scripthash", _, "txs", "mempool"]
    )
}

#[doc(hidden)]
pub fn powered_by_header() -> HeaderValue {
    static V: OnceLock<HeaderValue> = OnceLock::new();
    V.get_or_init(|| {
        let ver = env!("CARGO_PKG_VERSION");
        let mut hex = String::with_capacity(ver.len().saturating_mul(2));
        for b in ver.as_bytes() {
            hex.push_str(&format!("{b:02x}"));
        }
        HeaderValue::from_str(&format!("rbitcoin-esplora/{ver}-{hex}")).expect("ascii powered-by")
    })
    .clone()
}

/// Arm the process store-read budget for Esplora, and the heavy scripthash
/// turn, for this request. `spawn_join` and mempool admit then take a
/// permit counted against Esplora on the async task, and a heavy join waits
/// for its turn there. BlindBit is on this listener and counts as Esplora.
pub async fn arm_store_budget(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let budget = st.query.api_read_budget();
    let turn = std::sync::Arc::clone(&st.query.heavy_sh_join);
    let read =
        rbitcoin_net::with_store_budget(budget, rbitcoin_query::ApiSurface::Esplora, next.run(req));
    rbitcoin_net::with_heavy_turn(turn, read).await
}

pub async fn stamp_powered_by_mw(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    resp.headers_mut()
        .insert("x-powered-by", powered_by_header());
    resp
}

tokio::task_local! {
    /// The SH read guard of the request being served.
    static SH_READ: Arc<rbitcoin_query::ShReadGuard>;
}

/// The current request's SH read guard, for a blocking task to carry. The
/// middleware's own copy goes when the timeout layer or a client disconnect
/// drops the request, while the blocking read it started keeps running: the
/// task holds the guard until its read returns, so the rebuild's wipe waits.
pub(crate) fn sh_read_hold() -> Option<Arc<rbitcoin_query::ShReadGuard>> {
    SH_READ.try_with(Arc::clone).ok()
}

pub async fn stamp_chain_view_mw(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let asof = match asof_hash_from_uri(req.uri()) {
        Ok(v) => v,
        Err(()) => return not_found(),
    };
    let path = req.uri().path().to_string();
    // `/internal` is mounted on unix listen only. On TCP that path reaches the
    // unknown-path fallback, which has no `MatchedPath`, and stays a plain 404.
    let unmounted = path.starts_with("/internal/")
        && req
            .extensions()
            .get::<axum::extract::MatchedPath>()
            .is_none();
    let sh_view = !unmounted && path_uses_sh_view(&path);
    // Held until the response is built: the rebuild's wipe waits for it.
    let sh_guard = if sh_view {
        match st.query.sh_read_enter() {
            Some(g) => Some(Arc::new(g)),
            None => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    st.query.sh_unavailable_message(),
                )
                    .into_response();
            }
        }
    } else {
        None
    };
    if asof.is_some() && (unmounted || !path_accepts_asof(&path)) {
        return not_found();
    }
    let pre_view = if path_never_pins(&path) || asof.is_some() {
        None
    } else if sh_view {
        let q = std::sync::Arc::clone(&st.query);
        match crate::handlers::store_blocking(move |_| q.pin_sh_chain_view()).await {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return store_err(e),
            Err(e) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
            }
        }
    } else {
        let q = std::sync::Arc::clone(&st.query);
        match crate::handlers::store_blocking(move |_| q.pin_chain_view()).await {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return store_err(e),
            Err(e) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
            }
        }
    };
    let mut resp = match &sh_guard {
        Some(g) => SH_READ.scope(Arc::clone(g), next.run(req)).await,
        None => next.run(req).await,
    };
    // A fault, a rebuild step or an unlink batch began or ended during the
    // read: whatever it saw is not an answer.
    if sh_guard.as_ref().is_some_and(|g| !g.still_valid()) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            st.query.sh_unavailable_message(),
        )
            .into_response();
    }
    let view = resp.extensions().get::<ChainView>().copied().or(pre_view);
    let Some(view) = view else {
        return resp;
    };
    let q = std::sync::Arc::clone(&st.query);
    match crate::handlers::store_blocking(move |_| view.still_live(&q)).await {
        Ok(Ok(true)) => {
            stamp_chain_view_headers(&mut resp, &view);
            resp
        }
        Ok(Ok(false)) if asof.is_some() => not_found(),
        Ok(Ok(false)) => (StatusCode::SERVICE_UNAVAILABLE, "chain view moved").into_response(),
        Ok(Err(e)) => store_err(e),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// Opt-in `GET /block-template` builder (node injects GBT; tests inject a stub).
#[derive(Clone)]
pub struct BlockTemplateFn(pub Arc<dyn Fn() -> Result<Value, String> + Send + Sync>);

impl std::fmt::Debug for BlockTemplateFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BlockTemplateFn")
    }
}

pub struct GbtCache {
    pub at: Instant,
    pub tip: [u8; 32],
    pub updates: u64,
    pub body: CachedReply,
}

/// Built bulk reply bytes still held by caches or waiting to be written, across
/// the listener. Matches `rbitcoin-rpc`'s `REST_REPLY_BYTES`. A reply holds its
/// share until the cache, every response body, and every queued write slice are
/// dropped. A single reply larger than this takes the whole budget, so one
/// still goes out at a time. The built-in default of
/// [`EsploraConfig::reply_bytes`] (`--esplora-reply-bytes`).
#[doc(hidden)]
pub const ESPLORA_REPLY_BYTES: usize = 64 * 1024 * 1024;

/// Why `reply_bytes` cannot serve `/utxo` under `utxos_limit`, if it
/// cannot. A `/utxo` read holds up to `--utxos-limit` + 1 rows before it
/// answers 400 for one more, so the budget has to hold
/// [`crate::tx_json::utxo_hold_bound`] of that many rows, or no full
/// answer at the limit ever fits and every such request answers 503. The
/// budget is also at most `u32::MAX`, the most [`ReplyBytes`] counts, and
/// at least 1.
pub fn check_reply_bytes(reply_bytes: usize, utxos_limit: u32) -> Result<(), String> {
    if reply_bytes == 0 || reply_bytes > u32::MAX as usize {
        return Err(format!(
            "--esplora-reply-bytes must be >= 1 and <= {}",
            u32::MAX
        ));
    }
    let rows = (utxos_limit as usize).saturating_add(1);
    let need = crate::tx_json::utxo_hold_bound(rows);
    if need > reply_bytes {
        return Err(format!(
            "--esplora-reply-bytes {reply_bytes} cannot hold one /utxo answer at --utxos-limit \
             {utxos_limit}: that read holds up to {need} bytes; raise --esplora-reply-bytes or \
             lower --utxos-limit"
        ));
    }
    Ok(())
}

/// How long a build waits for its share of [`ESPLORA_REPLY_BYTES`] before
/// answering 503. Matches `rbitcoin-rpc`'s `REST_REPLY_WAIT`.
const ESPLORA_REPLY_WAIT: Duration = Duration::from_secs(30);

/// Largest slice of a budgeted reply handed to hyper at once. Hyper polls for
/// the next slice only once its write buffer has room.
#[doc(hidden)]
pub const ESPLORA_REPLY_CHUNK: usize = 64 * 1024;

/// A built reply's bytes and their share of [`ESPLORA_REPLY_BYTES`]. Every
/// slice handed to hyper shares this allocation through `Arc`, so the share
/// goes back only when the cache, every response body, and every queued write
/// slice are dropped.
struct BudgetedReply {
    body: Vec<u8>,
    _bytes: tokio::sync::OwnedSemaphorePermit,
}

/// Shared, zero-copy reply bytes holding one [`ReplyBytes`] share for the
/// backing buffer. Cloning bumps the `Arc` count without copying or taking
/// another share.
#[derive(Clone)]
#[doc(hidden)]
pub struct SharedReply {
    inner: Arc<BudgetedReply>,
}

impl AsRef<[u8]> for SharedReply {
    fn as_ref(&self) -> &[u8] {
        &self.inner.body
    }
}

impl SharedReply {
    /// The capacity of the buffer held and the bytes of budget charged.
    #[doc(hidden)]
    pub fn held(&self) -> (usize, usize) {
        (self.inner.body.capacity(), self.inner._bytes.num_permits())
    }

    fn downgrade(&self) -> Weak<BudgetedReply> {
        Arc::downgrade(&self.inner)
    }

    pub(crate) fn into_body(self) -> axum::body::Body {
        axum::body::Body::new(ChunkedBytesBody {
            rest: Bytes::from_owner(self),
        })
    }
}

/// The unsent rest of a [`SharedReply`].
struct ChunkedBytesBody {
    rest: Bytes,
}

impl HttpBody for ChunkedBytesBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self.rest.is_empty() {
            return std::task::Poll::Ready(None);
        }
        let n = self.rest.len().min(ESPLORA_REPLY_CHUNK);
        let chunk = self.rest.split_to(n);
        std::task::Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.rest.len() as u64)
    }
}

/// A cached [`SharedReply`]: strong-pinned for sequential reuse while budget
/// allows, with a `Weak` fallback so concurrent readers keep sharing an active
/// allocation even after budget pressure unpins it.
#[doc(hidden)]
pub struct CachedReply {
    pinned: Option<SharedReply>,
    live: Weak<BudgetedReply>,
}

impl CachedReply {
    pub(crate) fn for_budget(reply: SharedReply, pin: bool) -> Self {
        let live = reply.downgrade();
        Self {
            pinned: pin.then_some(reply),
            live,
        }
    }

    pub(crate) fn get(&self) -> Option<SharedReply> {
        if let Some(reply) = &self.pinned {
            return Some(reply.clone());
        }
        self.live.upgrade().map(|inner| SharedReply { inner })
    }

    pub(crate) fn unpin(&mut self) -> Option<SharedReply> {
        self.pinned.take()
    }
}

/// Cached `GET /mempool/txids` JSON body keyed by Core's `mempool_sequence`.
/// `body: None` records a newer empty-pool observation so an older in-flight
/// build cannot repin a stale snapshot after the pool emptied.
#[doc(hidden)]
pub struct MempoolTxidsCache {
    pub seq: u64,
    pub body: Option<CachedReply>,
}

pub(crate) type TxidsBuildResult = Result<(u64, SharedReply), (u64, StatusCode)>;

pub(crate) enum TxidsFlight {
    Lead(TxidsFlightGuard),
    Wait(tokio::sync::watch::Receiver<Option<TxidsBuildResult>>),
}

pub(crate) struct TxidsFlightGuard {
    flight: Arc<MempoolTxidsFlight>,
    tx: Option<tokio::sync::watch::Sender<Option<TxidsBuildResult>>>,
}

impl TxidsFlightGuard {
    pub(crate) fn finish(mut self, res: TxidsBuildResult) {
        if let Some(tx) = self.tx.take() {
            {
                let mut g = self
                    .flight
                    .inflight
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                *g = None;
            }
            let _ = tx.send(Some(res));
        }
    }
}

impl Drop for TxidsFlightGuard {
    fn drop(&mut self) {
        if self.tx.is_some() {
            let mut g = self
                .flight
                .inflight
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            *g = None;
        }
    }
}

/// Singleflight coordinator for `GET /mempool/txids` builds. Concurrent misses
/// join the leader's result instead of building or timing out in parallel.
#[derive(Default)]
#[doc(hidden)]
pub struct MempoolTxidsFlight {
    inflight: Mutex<Option<tokio::sync::watch::Receiver<Option<TxidsBuildResult>>>>,
    #[cfg(debug_assertions)]
    builds: AtomicUsize,
    #[cfg(debug_assertions)]
    followers: AtomicUsize,
}

impl MempoolTxidsFlight {
    pub(crate) fn enter(self: &Arc<Self>) -> TxidsFlight {
        let mut g = self.inflight.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(rx) = g.as_ref() {
            #[cfg(debug_assertions)]
            self.followers.fetch_add(1, Ordering::SeqCst);
            return TxidsFlight::Wait(rx.clone());
        }
        let (tx, rx) = tokio::sync::watch::channel(None);
        *g = Some(rx);
        TxidsFlight::Lead(TxidsFlightGuard {
            flight: Arc::clone(self),
            tx: Some(tx),
        })
    }

    #[cfg(debug_assertions)]
    pub(crate) fn note_build(&self) {
        self.builds.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn builds(&self) -> usize {
        self.builds.load(Ordering::Relaxed)
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn followers_joined(&self) -> usize {
        self.followers.load(Ordering::SeqCst)
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn in_flight(&self) -> bool {
        self.inflight
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }
}

#[derive(Clone)]
pub(crate) enum GbtFlightOutcome {
    Reply(SharedReply),
    Retry,
    BudgetExceeded,
}

pub(crate) enum GbtFlightSlot {
    Lead(GbtFlightGuard),
    Wait(tokio::sync::watch::Receiver<Option<GbtFlightOutcome>>),
}

pub(crate) struct GbtFlightGuard {
    flight: Arc<GbtFlight>,
    tx: Option<tokio::sync::watch::Sender<Option<GbtFlightOutcome>>>,
}

impl GbtFlightGuard {
    pub(crate) fn finish(mut self, outcome: GbtFlightOutcome) {
        if let Some(tx) = self.tx.take() {
            {
                let mut g = self
                    .flight
                    .inflight
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                *g = None;
            }
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for GbtFlightGuard {
    fn drop(&mut self) {
        if self.tx.is_some() {
            let mut g = self
                .flight
                .inflight
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            *g = None;
        }
    }
}

/// Singleflight coordinator for `GET /block-template` builds. Concurrent misses
/// wait with no store permit, read the newly published cache on success, and
/// share a `ReplyBytes` budget refusal without stacking serial waits.
#[derive(Default)]
#[doc(hidden)]
pub struct GbtFlight {
    inflight: Mutex<Option<tokio::sync::watch::Receiver<Option<GbtFlightOutcome>>>>,
    #[cfg(debug_assertions)]
    followers: AtomicUsize,
}

impl GbtFlight {
    pub(crate) fn enter(self: &Arc<Self>) -> GbtFlightSlot {
        let mut g = self.inflight.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(rx) = g.as_ref() {
            #[cfg(debug_assertions)]
            self.followers.fetch_add(1, Ordering::SeqCst);
            return GbtFlightSlot::Wait(rx.clone());
        }
        let (tx, rx) = tokio::sync::watch::channel(None);
        *g = Some(rx);
        GbtFlightSlot::Lead(GbtFlightGuard {
            flight: Arc::clone(self),
            tx: Some(tx),
        })
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn followers_joined(&self) -> usize {
        self.followers.load(Ordering::SeqCst)
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn in_flight(&self) -> bool {
        self.inflight
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }
}

struct BudgetWaiter(Arc<AtomicUsize>);

impl Drop for BudgetWaiter {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A byte budget shared by cached bulk Esplora replies. One permit is one byte.
#[derive(Clone)]
#[doc(hidden)]
pub struct ReplyBytes {
    permits: Arc<Semaphore>,
    waiters: Arc<AtomicUsize>,
    #[cfg(debug_assertions)]
    wait_count: Arc<AtomicUsize>,
    #[cfg(debug_assertions)]
    list_reads: Arc<AtomicUsize>,
    total: u32,
    wait: Duration,
}

impl ReplyBytes {
    pub fn new(total: usize) -> Self {
        Self::with_wait(total, ESPLORA_REPLY_WAIT)
    }

    pub fn with_wait(total: usize, wait: Duration) -> Self {
        let total = u32::try_from(total).unwrap_or(u32::MAX);
        Self {
            permits: Arc::new(Semaphore::new(total as usize)),
            waiters: Arc::new(AtomicUsize::new(0)),
            #[cfg(debug_assertions)]
            wait_count: Arc::new(AtomicUsize::new(0)),
            #[cfg(debug_assertions)]
            list_reads: Arc::new(AtomicUsize::new(0)),
            total,
            wait,
        }
    }

    pub fn available(&self) -> usize {
        self.permits.available_permits()
    }

    pub(crate) fn total(&self) -> usize {
        self.total as usize
    }

    pub(crate) fn has_waiters(&self) -> bool {
        self.waiters.load(Ordering::SeqCst) > 0
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn wait_count(&self) -> usize {
        self.wait_count.load(Ordering::SeqCst)
    }

    /// Row lists read under a share of this budget (`/utxo` read passes).
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn list_reads(&self) -> usize {
        self.list_reads.load(Ordering::SeqCst)
    }

    pub(crate) fn note_list_read(&self) {
        #[cfg(debug_assertions)]
        self.list_reads.fetch_add(1, Ordering::SeqCst);
    }

    fn want(&self, len: usize) -> u32 {
        u32::try_from(len).map_or(self.total, |n| n.min(self.total))
    }

    pub fn try_take(&self, len: usize) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.permits)
            .try_acquire_many_owned(self.want(len))
            .ok()
    }

    pub(crate) fn deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.wait
    }

    /// Take `len` bytes (or the whole budget when `len` is larger), waiting up
    /// to `self.wait`. Before waiting, increments `waiters` and runs
    /// `on_pressure` so idle cached snapshots unpin immediately and concurrent
    /// publications see the queued waiter and publish unpinned.
    pub(crate) async fn take_or_unpin(
        &self,
        len: usize,
        on_pressure: impl FnOnce(),
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.take_or_unpin_until(len, self.deadline(), on_pressure)
            .await
    }

    /// Take `len` bytes waiting at most until `deadline`.
    pub(crate) async fn take_or_unpin_until(
        &self,
        len: usize,
        deadline: tokio::time::Instant,
        on_pressure: impl FnOnce(),
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        if let Some(permit) = self.try_take(len) {
            return Some(permit);
        }
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiter = BudgetWaiter(Arc::clone(&self.waiters));
        on_pressure();
        if let Some(permit) = self.try_take(len) {
            return Some(permit);
        }
        #[cfg(debug_assertions)]
        self.wait_count.fetch_add(1, Ordering::SeqCst);
        let want = self.want(len);
        let bytes = Arc::clone(&self.permits).acquire_many_owned(want);
        tokio::time::timeout_at(deadline, bytes).await.ok()?.ok()
    }

    /// Return any excess permits when the actual built length is below `permit`.
    pub(crate) fn shrink(&self, permit: &mut tokio::sync::OwnedSemaphorePermit, actual_len: usize) {
        let want = self.want(actual_len) as usize;
        let held = permit.num_permits();
        if want < held {
            drop(permit.split(held - want));
        }
    }

    /// Adjust a pre-reserved permit to the actual built byte length without
    /// holding a partial share across a blocking wait, reusing one `deadline`.
    pub(crate) async fn adjust_until(
        &self,
        mut permit: tokio::sync::OwnedSemaphorePermit,
        actual_len: usize,
        deadline: tokio::time::Instant,
        on_pressure: impl FnOnce(),
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let want = self.want(actual_len) as usize;
        let held = permit.num_permits();
        if want == held {
            return Some(permit);
        }
        if want < held {
            self.shrink(&mut permit, actual_len);
            return Some(permit);
        }
        if let Some(more) = self.try_take(want - held) {
            permit.merge(more);
            return Some(permit);
        }
        drop(permit);
        self.take_or_unpin_until(actual_len, deadline, on_pressure)
            .await
    }

    /// Adjust a pre-reserved permit to the actual built byte length without
    /// holding a partial share across a blocking wait.
    #[doc(hidden)]
    pub async fn adjust(
        &self,
        permit: tokio::sync::OwnedSemaphorePermit,
        actual_len: usize,
        on_pressure: impl FnOnce(),
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.adjust_until(permit, actual_len, self.deadline(), on_pressure)
            .await
    }

    /// `body` as a reply holding `share` shrunk to the buffer's capacity,
    /// not only its length: the share covers what the body holds.
    #[doc(hidden)]
    pub fn share_encoded(
        &self,
        body: Vec<u8>,
        mut share: tokio::sync::OwnedSemaphorePermit,
    ) -> SharedReply {
        self.shrink(&mut share, body.capacity());
        self.share(body, share)
    }

    pub(crate) fn share(
        &self,
        body: Vec<u8>,
        bytes: tokio::sync::OwnedSemaphorePermit,
    ) -> SharedReply {
        SharedReply {
            inner: Arc::new(BudgetedReply {
                body,
                _bytes: bytes,
            }),
        }
    }

    /// Wrap `reply` in a chunked body holding its share of this budget until
    /// dropped. `None` when the share is not free within `self.wait`.
    #[doc(hidden)]
    pub async fn body(&self, reply: Vec<u8>) -> Option<axum::body::Body> {
        let bytes = self.take_or_unpin(reply.len(), || {}).await?;
        Some(self.share(reply, bytes).into_body())
    }
}

/// A JSON response backed by a zero-copy [`SharedReply`] delivered in
/// [`ESPLORA_REPLY_CHUNK`] frames.
pub(crate) fn shared_json_response(reply: SharedReply) -> Response {
    (
        [(header::CONTENT_TYPE, "application/json")],
        reply.into_body(),
    )
        .into_response()
}

/// TCP `host:port` or a filesystem unix socket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EsploraListen {
    Tcp(SocketAddr),
    #[cfg(unix)]
    Unix(PathBuf),
}

impl EsploraListen {
    /// Empty value → `127.0.0.1:<default_port>`. A `host:port` is TCP. A path
    /// (`/…`, `./…`, or `*.sock`) is unix (not Windows).
    pub fn parse(val: &str, default_port: u16) -> Result<Self, String> {
        if val.is_empty() {
            return Ok(Self::Tcp(SocketAddr::from(([127, 0, 0, 1], default_port))));
        }
        if let Ok(addr) = val.parse::<SocketAddr>() {
            return Ok(Self::Tcp(addr));
        }
        let pathish = val.starts_with('/')
            || val.starts_with('.')
            || val.contains('/')
            || val.ends_with(".sock");
        if !pathish {
            return Err(format!(
                "esplora-listen: expected host:port or unix path, got {val}"
            ));
        }
        #[cfg(unix)]
        {
            Ok(Self::Unix(PathBuf::from(val)))
        }
        #[cfg(not(unix))]
        {
            Err(
                "esplora unix socket needs AF_UNIX; this Windows build has no tokio UnixListener"
                    .into(),
            )
        }
    }
}

/// A response write may stall for the request timeout, and its total stall
/// time may not exceed that plus `written / DEFAULT_MIN_DRAIN_RATE`. 16 KiB/s
/// is a 128 kbit/s link, the slowest client a large history is expected to
/// serve. [`EsploraConfig::min_drain_rate`] replaces it.
pub const DEFAULT_MIN_DRAIN_RATE: u64 = 16 * 1024;

/// Esplora HTTP server config (listen + shared DoS floor).
#[derive(Clone, Debug)]
pub struct EsploraConfig {
    pub listen: EsploraListen,
    /// Shared with Electrum ([`ServeLimits::for_public_proxy`] defaults).
    pub limits: ServeLimits,
    /// Address encoding network (mainnet/testnet/signet/regtest).
    pub network: Network,
    /// `None` → `GET /block-template` is 404 (default).
    pub block_template: Option<BlockTemplateFn>,
    /// Requests in flight across `/blindbit/v1/` (>= 1), when mounted.
    pub blindbit_max_inflight: usize,
    /// Bytes per second a response write must average after the request-timeout
    /// grace (>= 1). Below it the connection is closed. Default
    /// [`DEFAULT_MIN_DRAIN_RATE`].
    pub min_drain_rate: u64,
    /// The reply budget across the listener ([`ReplyBytes`]), in bytes.
    /// Default [`ESPLORA_REPLY_BYTES`]; checked by [`check_reply_bytes`].
    pub reply_bytes: usize,
}

impl EsploraConfig {
    pub fn new(listen: SocketAddr) -> Self {
        Self::with_network(listen, Network::Bitcoin)
    }

    pub fn with_network(listen: SocketAddr, network: Network) -> Self {
        Self::with_listen(EsploraListen::Tcp(listen), network)
    }

    pub fn with_listen(listen: EsploraListen, network: Network) -> Self {
        let blindbit_max_inflight = crate::blindbit::default_max_inflight();
        Self {
            listen,
            limits: ServeLimits::for_public_proxy(),
            network,
            block_template: None,
            blindbit_max_inflight,
            min_drain_rate: DEFAULT_MIN_DRAIN_RATE,
            reply_bytes: ESPLORA_REPLY_BYTES,
        }
    }
}

/// Stop bit for the HTTP serve task. `store(true)` wakes the accept loop.
pub struct EsploraStop {
    flag: AtomicBool,
    wake: Notify,
}

impl EsploraStop {
    pub fn new(initial: bool) -> Arc<Self> {
        Arc::new(Self {
            flag: AtomicBool::new(initial),
            wake: Notify::new(),
        })
    }

    pub fn load(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    pub fn store(&self, value: bool) {
        self.flag.store(value, Ordering::SeqCst);
        if value {
            self.wake.notify_waiters();
        }
    }

    fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.wake.notified()
    }
}

/// Listener admission. Debug builds also count requests for tests:
/// `waiting` is requests that found the limit full.
#[doc(hidden)]
pub struct AdmitGate {
    sem: Arc<Semaphore>,
    #[cfg(debug_assertions)]
    arrived: AtomicUsize,
    #[cfg(debug_assertions)]
    waiting: AtomicUsize,
    #[cfg(debug_assertions)]
    holding: AtomicUsize,
    #[cfg(debug_assertions)]
    wake: Notify,
}

impl AdmitGate {
    fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            sem: Arc::new(Semaphore::new(max.max(1))),
            #[cfg(debug_assertions)]
            arrived: AtomicUsize::new(0),
            #[cfg(debug_assertions)]
            waiting: AtomicUsize::new(0),
            #[cfg(debug_assertions)]
            holding: AtomicUsize::new(0),
            #[cfg(debug_assertions)]
            wake: Notify::new(),
        })
    }
}

#[cfg(debug_assertions)]
impl AdmitGate {
    #[doc(hidden)]
    pub fn arrived(&self) -> usize {
        self.arrived.load(Ordering::SeqCst)
    }

    #[doc(hidden)]
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    #[doc(hidden)]
    pub fn holding(&self) -> usize {
        self.holding.load(Ordering::SeqCst)
    }

    #[doc(hidden)]
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.wake.notified()
    }
}

async fn admit_connection(
    State(gate): State<Arc<AdmitGate>>,
    req: Request,
    next: Next,
) -> Response {
    #[cfg(debug_assertions)]
    struct Waiting(Arc<AdmitGate>);
    #[cfg(debug_assertions)]
    impl Drop for Waiting {
        fn drop(&mut self) {
            self.0.waiting.fetch_sub(1, Ordering::SeqCst);
            self.0.wake.notify_waiters();
        }
    }
    #[cfg(debug_assertions)]
    {
        gate.arrived.fetch_add(1, Ordering::SeqCst);
        gate.wake.notify_waiters();
    }
    let permit = match gate.sem.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            #[cfg(debug_assertions)]
            gate.waiting.fetch_add(1, Ordering::SeqCst);
            #[cfg(debug_assertions)]
            gate.wake.notify_waiters();
            #[cfg(debug_assertions)]
            let _waiting = Waiting(Arc::clone(&gate));
            let Ok(permit) = gate.sem.clone().acquire_owned().await else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            permit
        }
    };
    let _permit = permit;
    #[cfg(debug_assertions)]
    struct Hold(Arc<AdmitGate>);
    #[cfg(debug_assertions)]
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0.holding.fetch_sub(1, Ordering::SeqCst);
            self.0.wake.notify_waiters();
        }
    }
    #[cfg(debug_assertions)]
    let _hold = {
        gate.holding.fetch_add(1, Ordering::SeqCst);
        gate.wake.notify_waiters();
        Hold(Arc::clone(&gate))
    };
    next.run(req).await
}

/// A request body must arrive within this time. It is read before the
/// request takes a listener slot, as the RPC server reads its bodies.
pub const ESPLORA_BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Upload permits for [`read_body_first`], held from the body read until the
/// request is answered. As many as listener slots, so bodies read or
/// waiting for a slot stay under `max_conn * max_body` bytes.
#[derive(Clone)]
#[doc(hidden)]
pub struct BodyGate {
    sem: Arc<Semaphore>,
    max_body: usize,
    #[cfg(debug_assertions)]
    permits: usize,
}

#[cfg(debug_assertions)]
impl BodyGate {
    /// Upload permits taken. Debug builds only, for tests.
    #[doc(hidden)]
    pub fn held(&self) -> usize {
        self.permits - self.sem.available_permits()
    }
}

/// Read a request body before [`admit_connection`], under an upload permit
/// and [`ESPLORA_BODY_READ_TIMEOUT`]. A slow upload then holds an upload
/// permit, not a listener slot, so it cannot keep bodiless requests out.
async fn read_body_first(State(gate): State<BodyGate>, req: Request, next: Next) -> Response {
    let hint = hyper::body::Body::size_hint(req.body());
    if hint.exact() == Some(0) {
        return next.run(req).await;
    }
    // A declared length past the limit is refused before it can hold an
    // upload permit. `read_limited` still counts the bytes of a chunked body.
    if hint.lower() > gate.max_body as u64 {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let Ok(permit) = gate.sem.clone().acquire_owned().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let (parts, body) = req.into_parts();
    let bytes =
        match tokio::time::timeout(ESPLORA_BODY_READ_TIMEOUT, read_limited(body, gate.max_body))
            .await
        {
            Err(_) => return StatusCode::REQUEST_TIMEOUT.into_response(),
            Ok(Err(status)) => return status.into_response(),
            Ok(Ok(bytes)) => bytes,
        };
    // Held until the request is answered, so bodies waiting for a slot
    // stay under `max_conn * max_body`.
    let resp = next
        .run(Request::from_parts(parts, axum::body::Body::from(bytes)))
        .await;
    drop(permit);
    resp
}

/// The whole body, or `413` past `max` bytes, or `400` on a read error.
async fn read_limited(
    mut body: axum::body::Body,
    max: usize,
) -> Result<axum::body::Bytes, StatusCode> {
    use hyper::body::Body as _;
    let mut out = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
    {
        let frame = frame.map_err(|_| StatusCode::BAD_REQUEST)?;
        if let Ok(data) = frame.into_data() {
            if out.len().saturating_add(data.len()) > max {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(axum::body::Bytes::from(out))
}

pub struct EsploraHandle {
    /// Bound TCP address. Unix listen leaves this as `127.0.0.1:0`.
    pub local_addr: SocketAddr,
    pub socket_path: Option<PathBuf>,
    pub shutdown: Arc<EsploraStop>,
    /// Listener slot gate. Tests wait on `waiting` instead of a settle sleep.
    #[doc(hidden)]
    pub admit: Arc<AdmitGate>,
    /// Upload permit gate for request bodies.
    #[doc(hidden)]
    pub uploads: BodyGate,
    /// `/blindbit/v1/` permit gate, mounted only while tweaks are on.
    #[doc(hidden)]
    pub blindbit: Arc<crate::blindbit::BlindbitLimit>,
    /// The listener's reply budget ([`EsploraConfig::reply_bytes`]).
    #[doc(hidden)]
    pub reply_bytes: ReplyBytes,
    pub task: JoinHandle<()>,
}

impl EsploraHandle {
    pub async fn shutdown(self) {
        self.shutdown.store(true);
        self.task.abort();
        let _ = self.task.await;
    }
}

#[derive(Clone)]
pub struct AppState {
    pub query: Arc<Query>,
    pub network: Network,
    pub mempool: Option<Arc<MempoolHub>>,
    pub max_body: usize,
    /// Per-client last-1 GET + last-bulk POST joins (unix or `join_header_trusted`).
    pub sh_join: Arc<Mutex<JoinCache>>,
    /// Unix listen trusts `X-Rbitcoin-Client` without a TCP peer address.
    pub join_header_trusted: bool,
    pub block_template: Option<BlockTemplateFn>,
    pub gbt_cache: Arc<Mutex<Option<GbtCache>>>,
    /// Held for one `/block-template` build. Concurrent misses wait on it,
    /// with no store permit, then read the cache or share a budget refusal.
    pub gbt_build: Arc<GbtFlight>,
    /// Built bulk reply bytes held by caches or still draining to clients.
    pub reply_bytes: ReplyBytes,
    /// Cached `GET /mempool/txids` JSON body keyed by `mempool_sequence`.
    pub mempool_txids_cache: Arc<Mutex<Option<MempoolTxidsCache>>>,
    /// Singleflight gate for `GET /mempool/txids` builds.
    pub mempool_txids_flight: Arc<MempoolTxidsFlight>,
    /// How long a streamed body waits on a reader that leaves its next
    /// chunk unread before it fails the body (the listener idle timeout).
    pub send_stall: Duration,
}

#[doc(hidden)]
pub const JOIN_IDLE: Duration = Duration::from_secs(30);
#[doc(hidden)]
pub const JOIN_MAX_CLIENTS: usize = 256;
#[doc(hidden)]
pub const JOIN_BULK_CAP: usize = 16 * 1024 * 1024;

#[doc(hidden)]
pub struct InflightJoin {
    /// `None` = still running. `Some(slot)` = finished (`slot` may be empty).
    pub done: Mutex<Option<Option<Arc<ShJoinSlot>>>>,
    pub cv: Condvar,
    /// Start order of the leader. Waiters publish this stamp.
    pub seq: u64,
    /// Set under this mutex before a waiter sleeps. The wait, not the join
    /// result. Debug builds only.
    #[cfg(debug_assertions)]
    pub queued: Mutex<bool>,
    #[cfg(debug_assertions)]
    pub queued_cv: Condvar,
}

impl InflightJoin {
    /// `true` once a waiter has observed an unfinished leader and is in `cv.wait`.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn wait_queued(&self, timeout: std::time::Duration) -> bool {
        let g = self.queued.lock().unwrap_or_else(|p| p.into_inner());
        let (g, _) = self
            .queued_cv
            .wait_timeout_while(g, timeout, |queued| !*queued)
            .unwrap_or_else(|p| p.into_inner());
        *g
    }

    #[doc(hidden)]
    pub fn finish(&self, slot: Option<Arc<ShJoinSlot>>) {
        let mut d = self.done.lock().unwrap_or_else(|p| p.into_inner());
        if d.is_none() {
            *d = Some(slot);
            self.cv.notify_all();
        }
    }
}

/// Finishes the inflight slot (and drops the map entry) if the leader unwinds.
#[doc(hidden)]
pub struct InflightGuard {
    pub cache: Arc<Mutex<JoinCache>>,
    pub id: String,
    pub sh: [u8; 32],
    pub inf: Arc<InflightJoin>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.inf.finish(None);
        let mut g = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(c) = g.clients.get_mut(&self.id) {
            if c.inflight
                .get(&self.sh)
                .is_some_and(|a| Arc::ptr_eq(a, &self.inf))
            {
                c.inflight.remove(&self.sh);
            }
        }
    }
}

/// Publish last-1 only when this join started at or after the one stored.
///
/// The leader stamps the counter before `f` runs. A waiter publishes that
/// same stamp, so waking after a newer script is not a newer start.
/// Matching on the scripthash alone would refuse a later sequential script.
#[doc(hidden)]
pub fn publish_last_sh(c: &mut ClientJoins, sh: &[u8; 32], slot: Arc<ShJoinSlot>, seq: u64) {
    let stored = c
        .last_sh
        .as_ref()
        .map(|(_, _, stored_seq)| *stored_seq)
        .unwrap_or(0);
    if seq >= stored {
        c.last_sh = Some((*sh, slot, seq));
    }
}

#[doc(hidden)]
pub fn take_join_seq(c: &mut ClientJoins) -> u64 {
    c.join_seq = c.join_seq.saturating_add(1);
    c.join_seq
}

#[doc(hidden)]
pub struct ClientJoins {
    pub last_sh: Option<([u8; 32], Arc<ShJoinSlot>, u64)>,
    pub join_seq: u64,
    pub last_bulk: HashMap<[u8; 32], Arc<ShJoinSlot>>,
    pub last_req: Instant,
    pub inflight: HashMap<[u8; 32], Arc<InflightJoin>>,
}

impl Default for ClientJoins {
    fn default() -> Self {
        Self {
            last_sh: None,
            join_seq: 0,
            last_bulk: HashMap::new(),
            last_req: Instant::now(),
            inflight: HashMap::new(),
        }
    }
}

#[derive(Default)]
pub struct JoinCache {
    pub clients: HashMap<String, ClientJoins>,
}

impl JoinCache {
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn last_sh_key(&self, id: &str) -> Option<[u8; 32]> {
        self.clients
            .get(id)
            .and_then(|c| c.last_sh.as_ref().map(|(k, _, _)| *k))
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn bulk_len(&self, id: &str) -> usize {
        self.clients.get(id).map(|c| c.last_bulk.len()).unwrap_or(0)
    }
}

#[doc(hidden)]
pub fn sweep_clients(map: &mut HashMap<String, ClientJoins>, now: Instant) {
    map.retain(|_, c| now.saturating_duration_since(c.last_req) < JOIN_IDLE);
    while map.len() > JOIN_MAX_CLIENTS {
        let oldest = map
            .iter()
            .min_by_key(|(_, c)| c.last_req)
            .map(|(k, _)| k.clone());
        match oldest {
            Some(k) => {
                map.remove(&k);
            }
            None => break,
        }
    }
}

#[doc(hidden)]
pub fn cap_bulk(c: &mut ClientJoins) {
    let last_sh_bytes = c
        .last_sh
        .as_ref()
        .map(|(_, s, _)| s.packed_bytes())
        .unwrap_or(0);
    let mut bytes: usize =
        last_sh_bytes.saturating_add(c.last_bulk.values().map(|s| s.packed_bytes()).sum());
    while bytes > JOIN_BULK_CAP && !c.last_bulk.is_empty() {
        let victim = c
            .last_bulk
            .iter()
            .max_by_key(|(_, s)| s.packed_bytes())
            .map(|(k, s)| (*k, s.packed_bytes()));
        let Some((k, sz)) = victim else {
            break;
        };
        c.last_bulk.remove(&k);
        bytes = bytes.saturating_sub(sz);
    }
}

#[doc(hidden)]
pub fn retain_join_budget(c: &mut ClientJoins) {
    if c.last_sh
        .as_ref()
        .is_some_and(|(_, s, _)| s.packed_bytes() > JOIN_BULK_CAP)
    {
        c.last_sh = None;
    }
    cap_bulk(c);
}

#[doc(hidden)]
pub fn trusted_client_id(unix_or_trusted: bool, header: Option<String>) -> Option<String> {
    if unix_or_trusted {
        header
    } else {
        None
    }
}

#[derive(Clone)]
pub struct JoinClient(pub Option<String>);

impl FromRequestParts<AppState> for JoinClient {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let header = if state.join_header_trusted {
            parts
                .headers
                .get("x-rbitcoin-client")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        Ok(JoinClient(trusted_client_id(
            state.join_header_trusted,
            header,
        )))
    }
}

impl AppState {
    pub(crate) fn unpin_reply_caches(&self) {
        let dropped_txids = {
            let mut g = self
                .mempool_txids_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            g.as_mut().and_then(|c| c.body.as_mut()?.unpin())
        };
        drop(dropped_txids);
        let dropped_gbt = {
            let mut g = self.gbt_cache.lock().unwrap_or_else(|p| p.into_inner());
            g.as_mut().and_then(|c| c.body.unpin())
        };
        drop(dropped_gbt);
    }

    /// Clear any cached `/mempool/txids` body older than `seq` and record
    /// `seq` as the cache high-water mark so an older in-flight build cannot
    /// repin a stale snapshot after a newer empty-pool response.
    pub(crate) fn clear_stale_mempool_txids_cache(&self, seq: u64) {
        let old = {
            let mut g = self
                .mempool_txids_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if g.as_ref().is_none_or(|c| c.seq < seq) {
                g.replace(MempoolTxidsCache { seq, body: None })
            } else {
                None
            }
        };
        drop(old);
    }

    /// Publish `reply` for `seq` unless a newer sequence is already recorded.
    /// Checking `has_waiters()` under the cache mutex pairs with
    /// `ReplyBytes::take_or_unpin` incrementing `waiters` before locking the
    /// cache, so an idle entry cannot stay pinned ahead of a queued waiter.
    pub(crate) fn publish_mempool_txids_cache(&self, seq: u64, reply: SharedReply) {
        let prev = {
            let mut g = self
                .mempool_txids_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if g.as_ref().is_some_and(|c| c.seq > seq) {
                None
            } else {
                let pin = !self.reply_bytes.has_waiters();
                g.replace(MempoolTxidsCache {
                    seq,
                    body: Some(CachedReply::for_budget(reply, pin)),
                })
            }
        };
        drop(prev);
    }

    /// Publish a freshly encoded `/block-template` reply, leaving it unpinned
    /// when a `ReplyBytes` waiter is already queued so the waiter cannot stay
    /// blocked behind an idle pin after its pressure callback ran.
    pub(crate) fn publish_gbt_cache(
        &self,
        at: Instant,
        tip: [u8; 32],
        updates: u64,
        reply: SharedReply,
    ) {
        let prev = {
            let mut g = self.gbt_cache.lock().unwrap_or_else(|p| p.into_inner());
            let pin = !self.reply_bytes.has_waiters();
            g.replace(GbtCache {
                at,
                tip,
                updates,
                body: CachedReply::for_budget(reply, pin),
            })
        };
        drop(prev);
    }

    pub fn with_sh_join<R>(
        &self,
        client: Option<&str>,
        sh: &[u8; 32],
        f: impl FnOnce(&mut Option<Arc<ShJoinSlot>>) -> R,
    ) -> R {
        let Some(id) = client.filter(|s| !s.is_empty()) else {
            let mut slot = None;
            return f(&mut slot);
        };
        let inflight = {
            let mut g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
            sweep_clients(&mut g.clients, Instant::now());
            let c = g.clients.entry(id.to_string()).or_default();
            c.last_req = Instant::now();
            if c.last_sh.as_ref().is_some_and(|(k, _, _)| k == sh) {
                let seq = take_join_seq(c);
                let mut slot = c.last_sh.as_ref().map(|(_, s, _)| s.clone());
                drop(g);
                let r = f(&mut slot);
                if let Some(s) = slot {
                    let mut g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(c) = g.clients.get_mut(id) {
                        publish_last_sh(c, sh, s, seq);
                        c.last_req = Instant::now();
                        retain_join_budget(c);
                    }
                }
                return r;
            }
            if let Some(inf) = c.inflight.get(sh).cloned() {
                let seq = inf.seq;
                Err((inf, seq))
            } else {
                let seq = take_join_seq(c);
                let inf = Arc::new(InflightJoin {
                    done: Mutex::new(None),
                    cv: Condvar::new(),
                    seq,
                    #[cfg(debug_assertions)]
                    queued: Mutex::new(false),
                    #[cfg(debug_assertions)]
                    queued_cv: Condvar::new(),
                });
                c.inflight.insert(*sh, Arc::clone(&inf));
                Ok((inf, seq))
            }
        };
        let (inf, seq) = match inflight {
            Err((inf, seq)) => {
                let mut d = inf.done.lock().unwrap_or_else(|p| p.into_inner());
                while d.is_none() {
                    #[cfg(debug_assertions)]
                    {
                        let mut queued = inf.queued.lock().unwrap_or_else(|p| p.into_inner());
                        *queued = true;
                        inf.queued_cv.notify_all();
                    }
                    d = inf.cv.wait(d).unwrap_or_else(|p| p.into_inner());
                }
                let mut slot = (*d).clone().flatten();
                drop(d);
                let r = f(&mut slot);
                if let Some(s) = slot {
                    let mut g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(c) = g.clients.get_mut(id) {
                        publish_last_sh(c, sh, s, seq);
                        c.last_req = Instant::now();
                        retain_join_budget(c);
                    }
                }
                return r;
            }
            Ok((inf, seq)) => (inf, seq),
        };
        let mut slot = {
            let g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
            g.clients.get(id).and_then(|c| c.last_bulk.get(sh).cloned())
        };
        let _guard = InflightGuard {
            cache: Arc::clone(&self.sh_join),
            id: id.to_string(),
            sh: *sh,
            inf: Arc::clone(&inf),
        };
        let r = f(&mut slot);
        inf.finish(slot.clone());
        {
            let mut g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(c) = g.clients.get_mut(id) {
                c.last_req = Instant::now();
                c.inflight.remove(sh);
                if let Some(s) = slot {
                    publish_last_sh(c, sh, s, seq);
                }
                retain_join_budget(c);
            }
        }
        r
    }

    pub fn seed_bulk(&self, client: Option<&str>, bag: &mut HashMap<[u8; 32], Arc<ShJoinSlot>>) {
        let Some(id) = named_join_client(client) else {
            return;
        };
        let g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(c) = g.clients.get(id) {
            for (k, v) in &c.last_bulk {
                bag.entry(*k).or_insert_with(|| v.clone());
            }
        }
    }

    pub fn promote_bulk(&self, client: Option<&str>, bag: HashMap<[u8; 32], Arc<ShJoinSlot>>) {
        let Some(id) = named_join_client(client) else {
            return;
        };
        let mut g = self.sh_join.lock().unwrap_or_else(|p| p.into_inner());
        sweep_clients(&mut g.clients, Instant::now());
        let c = g.clients.entry(id.to_string()).or_default();
        c.last_req = Instant::now();
        c.last_bulk = bag;
        cap_bulk(c);
    }
}

/// electrs `/internal/*` bulk REST. Merged only on unix listen.
#[cfg(unix)]
#[doc(hidden)]
pub fn internal_routes() -> Router<AppState> {
    Router::new()
        .route("/internal/txs", post(crate::internal::post_internal_txs))
        .route(
            "/internal/mempool/txs/all",
            get(crate::internal::get_internal_mempool_txs_all),
        )
        .route(
            "/internal/mempool/txs",
            get(crate::internal::get_internal_mempool_txs)
                .post(crate::internal::post_internal_mempool_txs),
        )
        .route(
            "/internal/mempool/txs/{last}",
            get(crate::internal::get_internal_mempool_txs_cursor),
        )
        .route(
            "/internal/block/{hash}/txs",
            get(crate::internal::get_internal_block_txs),
        )
        .route(
            "/internal/txs/outspends/by-txid",
            post(crate::internal::post_outspends_by_txid),
        )
        .route(
            "/internal/txs/outspends/by-outpoint",
            post(crate::internal::post_outspends_by_outpoint),
        )
        .route(
            "/internal/sh-spend-index",
            get(crate::internal::get_internal_sh_spend_index),
        )
        .route(
            "/internal/address/{addr}",
            get(crate::internal::get_internal_address),
        )
        .route(
            "/internal/scripthash/{hash}",
            get(crate::internal::get_internal_scripthash),
        )
        .route(
            "/internal/address/{addr}/history",
            get(crate::internal::get_internal_address_history),
        )
        .route(
            "/internal/scripthash/{hash}/history",
            get(crate::internal::get_internal_scripthash_history),
        )
        .route(
            "/internal/scripthash/{hash}/pages",
            get(crate::internal::get_internal_scripthash_pages),
        )
}

#[cfg(unix)]
#[doc(hidden)]
pub fn bind_unix_mode(
    path: &std::path::Path,
    mode: u32,
) -> std::io::Result<tokio::net::UnixListener> {
    use std::os::unix::fs::PermissionsExt;
    let listener = tokio::net::UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    Ok(listener)
}

trait CappedAccept: Send + 'static {
    type Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static;
    type Addr: std::fmt::Debug + Send + 'static;
    fn accept_one(
        &mut self,
    ) -> impl Future<Output = std::io::Result<(Self::Io, Self::Addr)>> + Send;
    fn source_ip(addr: &Self::Addr) -> Option<IpAddr>;
}

impl CappedAccept for tokio::net::TcpListener {
    type Io = tokio::net::TcpStream;
    type Addr = SocketAddr;
    fn accept_one(
        &mut self,
    ) -> impl Future<Output = std::io::Result<(Self::Io, Self::Addr)>> + Send {
        tokio::net::TcpListener::accept(self)
    }
    fn source_ip(addr: &Self::Addr) -> Option<IpAddr> {
        Some(addr.ip())
    }
}

#[cfg(unix)]
impl CappedAccept for tokio::net::UnixListener {
    type Io = tokio::net::UnixStream;
    type Addr = tokio::net::unix::SocketAddr;
    fn accept_one(
        &mut self,
    ) -> impl Future<Output = std::io::Result<(Self::Io, Self::Addr)>> + Send {
        tokio::net::UnixListener::accept(self)
    }
    fn source_ip(_addr: &Self::Addr) -> Option<IpAddr> {
        None
    }
}

/// Serve one accepted socket with the header and response-write deadlines.
/// Kept apart from the accept loop so its write deadline can be driven over a
/// duplex stream in tests.
#[doc(hidden)]
pub fn serve_http_connection<S>(
    io: S,
    app: Router,
    header_timeout: Duration,
    write_timeout: Duration,
    min_drain_rate: u64,
) -> impl Future<Output = ()> + Send
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let budget = Arc::new(ResponseBudget::default());
    let starts = Arc::clone(&budget);
    let app = app.layer(middleware::from_fn(move |req: Request, next: Next| {
        let starts = Arc::clone(&starts);
        async move {
            let response = next.run(req).await;
            starts.start();
            response
        }
    }));
    let service = TowerToHyperService::new(app);
    async move {
        let mut http = http1::Builder::new();
        http.timer(TokioTimer::new())
            .header_read_timeout(header_timeout);
        let _ = http
            .serve_connection(
                TokioIo::new(WriteDeadline::new(
                    io,
                    write_timeout,
                    min_drain_rate,
                    budget,
                )),
                service,
            )
            .await;
    }
}

/// Accepted sockets include requests waiting on the in-flight gate, so this
/// is above `--esplora-max-inflight`. A connection past it is closed.
pub fn esplora_accept_cap(max_inflight: usize) -> usize {
    max_inflight
        .max(1)
        .saturating_mul(8)
        .min(Semaphore::MAX_PERMITS)
}

/// Accept loop for TCP and unix. Caps sockets, closes one that never sends
/// headers, and leaves the accept task as soon as `shutdown` is stored.
#[allow(clippy::too_many_arguments)]
fn spawn_capped<L: CappedAccept>(
    mut listener: L,
    app: Router,
    max_conn: usize,
    limits: Arc<ServeLimits>,
    header_timeout: Duration,
    write_timeout: Duration,
    min_drain_rate: u64,
    shutdown: Arc<EsploraStop>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let sem = Arc::new(Semaphore::new(max_conn.max(1)));
        let source_shares: Arc<Mutex<HashMap<u128, usize>>> = Arc::new(Mutex::new(HashMap::new()));
        struct StopConns(Vec<JoinHandle<()>>);
        impl Drop for StopConns {
            fn drop(&mut self) {
                for task in self.0.drain(..) {
                    task.abort();
                }
            }
        }
        let mut conns = StopConns(Vec::new());
        loop {
            let wake = shutdown.notified();
            if shutdown.load() {
                break;
            }
            tokio::select! {
                biased;
                _ = wake => break,
                accepted = CappedAccept::accept_one(&mut listener) => {
                    match accepted {
                        Ok((io, peer)) => {
                            conns.0.retain(|t| !t.is_finished());
                            if !rbitcoin_net::listen::listener_fd_room() {
                                rbitcoin_log::warn_repeated(
                                    rbitcoin_log::RepeatedInfo::DescriptorReserve,
                                    format_args!("esplora: reject {peer:?} (descriptor reserve)"),
                                );
                                drop(io);
                                continue;
                            }
                            let Ok(permit) = sem.clone().try_acquire_owned() else {
                                rbitcoin_log::warn_repeated(
                                    rbitcoin_log::RepeatedInfo::EsploraAtMaxConnections,
                                    format_args!(
                                        "esplora: reject {peer:?} (at max connections={max_conn})"
                                    ),
                                );
                                drop(io);
                                continue;
                            };
                            let source_share = match L::source_ip(&peer) {
                                Some(ip) if limits.source_capped(ip) => {
                                    let per_source = limits.max_connections_per_source;
                                    match rbitcoin_net::SourceShare::take(
                                        &source_shares,
                                        ip,
                                        per_source,
                                    ) {
                                        Some(share) => Some(share),
                                        None => {
                                            rbitcoin_log::warn_repeated(
                                                rbitcoin_log::RepeatedInfo::EsploraAtMaxConnections,
                                                format_args!(
                                                    "esplora: reject {peer:?} (source at {per_source} connections)"
                                                ),
                                            );
                                            drop(io);
                                            continue;
                                        }
                                    }
                                }
                                _ => None,
                            };
                            let conn = serve_http_connection(
                                io,
                                app.clone(),
                                header_timeout,
                                write_timeout,
                                min_drain_rate,
                            );
                            conns.0.push(tokio::spawn(async move {
                                let _permit = permit;
                                let _source_share = source_share;
                                conn.await;
                            }));
                        }
                        Err(e) => {
                            if rbitcoin_net::service::accept_error_ends_listen(&e) {
                                rbitcoin_log::warn!("esplora: accept ended: {e}");
                                break;
                            }
                            rbitcoin_log::warn!("esplora: accept retry: {e}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        }
    })
}

#[doc(hidden)]
pub fn named_join_client(client: Option<&str>) -> Option<&str> {
    client.filter(|s| !s.is_empty())
}

/// Start Esplora **plain HTTP** on `config.listen`.
///
/// TLS is external (reverse proxy). App [`ServeLimits`] always apply
/// (concurrency, body size, request timeout).
///
/// Optional `mempool` enables fee estimates, mempool summary, and `POST /tx`.
pub async fn run_esplora(
    config: EsploraConfig,
    query: Arc<Query>,
    mempool: Option<Arc<MempoolHub>>,
) -> Result<EsploraHandle, std::io::Error> {
    let shutdown = EsploraStop::new(false);
    let shutdown_c = Arc::clone(&shutdown);

    let max_conn = config.limits.max_connections.max(1);
    let max_body = config.limits.max_request_bytes.max(1);
    let idle = config.limits.idle_timeout;
    let limits = Arc::new(config.limits.clone());
    // Floor for request timeout: at least 1s so unit tests with short idle still work.
    let timeout = idle.max(Duration::from_secs(1));

    let state = AppState {
        query,
        network: config.network,
        mempool,
        max_body,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: {
            #[cfg(unix)]
            {
                matches!(config.listen, EsploraListen::Unix(_))
            }
            #[cfg(not(unix))]
            {
                false
            }
        },
        block_template: config.block_template,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(config.reply_bytes),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: timeout,
    };
    let reply_budget = state.reply_bytes.clone();

    // axum 0.8 path params use `{name}` (not `:name`).
    let rest = Router::new()
        .route("/block-template", get(handlers::block_template))
        .route("/blocks/tip/height", get(tip_height))
        .route("/blocks/tip/hash", get(tip_hash))
        .route("/blocks", get(handlers::blocks_tip))
        .route("/blocks/{start}", get(handlers::blocks_from_height))
        .route("/block-height/{height}", get(block_height))
        .route(
            "/block-height/{height}/tx/{index}",
            get(handlers::block_height_tx),
        )
        .route(
            "/block-height/{height}/tx/{index}/out/{vout}",
            get(handlers::block_height_tx_out),
        )
        .route("/tx/{txid}/out/{vout}", get(handlers::tx_out))
        .route(
            "/block-heights/txs/outs",
            post(handlers::post_block_height_outs),
        )
        .route("/block/{hash}", get(handlers::block_json))
        .route("/block/{hash}/header", get(block_header))
        .route("/block/{hash}/status", get(handlers::block_status))
        .route("/block/{hash}/raw", get(handlers::block_raw))
        .route("/block/{hash}/txids", get(handlers::block_txids))
        .route("/block/{hash}/txid/{index}", get(handlers::block_txid_at))
        .route("/block/{hash}/txs", get(handlers::block_txs_0))
        .route(
            "/block/{hash}/txs/summary",
            get(handlers::block_txs_summary),
        )
        .route("/block/{hash}/txs/{start}", get(handlers::block_txs_start))
        .route("/tx/{txid}", get(tx_full))
        .route("/tx/{txid}/hex", get(tx_hex))
        .route("/tx/{txid}/raw", get(handlers::tx_raw))
        .route("/tx/{txid}/status", get(tx_status))
        .route("/tx/{txid}/merkle-proof", get(handlers::tx_merkle_proof))
        .route(
            "/tx/{txid}/merkleblock-proof",
            get(handlers::tx_merkleblock_proof),
        )
        .route("/tx/{txid}/outspend/{vout}", get(handlers::tx_outspend))
        .route("/tx/{txid}/outspends", get(handlers::tx_outspends))
        .route("/tx", post(handlers::post_tx))
        .route("/txs/test", post(handlers::post_txs_test))
        .route("/txs/outspends", get(handlers::get_txs_outspends))
        .route("/txs/package", post(handlers::post_tx_package))
        .route("/addresses/txs", post(handlers::post_addresses_txs))
        .route(
            "/addresses/txs/summary",
            post(handlers::post_addresses_txs_summary),
        )
        .route("/scripthashes/txs", post(handlers::post_scripthashes_txs))
        .route(
            "/scripthashes/txs/summary",
            post(handlers::post_scripthashes_txs_summary),
        )
        .route(
            "/addresses/txs/summary/{last}",
            post(handlers::post_addresses_txs_summary_cursor),
        )
        .route(
            "/scripthashes/txs/summary/{last}",
            post(handlers::post_scripthashes_txs_summary_cursor),
        )
        .route("/address/{addr}", get(handlers::address_info))
        .route("/address/{addr}/utxo", get(handlers::address_utxo))
        .route("/address/{addr}/txs", get(handlers::address_txs))
        .route(
            "/address/{addr}/txs/summary",
            get(handlers::address_txs_summary),
        )
        .route(
            "/address/{addr}/txs/summary/{last}",
            get(handlers::address_txs_summary_cursor),
        )
        .route(
            "/address/{addr}/txs/mempool",
            get(handlers::address_txs_mempool),
        )
        .route(
            "/address/{addr}/txs/chain",
            get(handlers::address_txs_chain),
        )
        .route(
            "/address/{addr}/txs/chain/{last}",
            get(handlers::address_txs_chain_cursor),
        )
        .route("/scripthash/{hash}", get(handlers::scripthash_info))
        .route("/scripthash/{hash}/utxo", get(handlers::scripthash_utxo))
        .route("/scripthash/{hash}/txs", get(handlers::scripthash_txs))
        .route(
            "/scripthash/{hash}/txs/summary",
            get(handlers::scripthash_txs_summary),
        )
        .route(
            "/scripthash/{hash}/txs/summary/{last}",
            get(handlers::scripthash_txs_summary_cursor),
        )
        .route(
            "/scripthash/{hash}/txs/mempool",
            get(handlers::scripthash_txs_mempool),
        )
        .route(
            "/scripthash/{hash}/txs/chain",
            get(handlers::scripthash_txs_chain),
        )
        .route(
            "/scripthash/{hash}/txs/chain/{last}",
            get(handlers::scripthash_txs_chain_cursor),
        )
        .route("/mempool", get(handlers::mempool_info))
        .route(
            "/mempool/txids/page",
            get(crate::internal::get_mempool_txids_page),
        )
        .route(
            "/mempool/txids/page/{last}",
            get(crate::internal::get_mempool_txids_page_cursor),
        )
        .route("/mempool/txids", get(handlers::mempool_txids))
        .route("/mempool/recent", get(handlers::mempool_recent))
        .route("/mempool/removed", get(handlers::mempool_removed))
        .route("/fee-estimates", get(handlers::fee_estimates));
    #[cfg(unix)]
    let rest = if matches!(config.listen, EsploraListen::Unix(_)) {
        rest.merge(internal_routes())
    } else {
        rest
    };
    // Outer → inner: timeout → body read → (BlindBit permit) → concurrency
    // → body limit → meter → chain-view stamp → heavy JSON encode. The
    // timeout goes on last, outside the limit, so the wait for a slot counts
    // against it.
    let admit = AdmitGate::new(max_conn);
    let body_gate = BodyGate {
        sem: Arc::new(Semaphore::new(max_conn)),
        max_body,
        #[cfg(debug_assertions)]
        permits: max_conn,
    };
    let blindbit_limit = crate::blindbit::BlindbitLimit::new(config.blindbit_max_inflight.max(1));
    let listener_layers = |r: Router<AppState>| {
        r.layer(middleware::from_fn(finish_heavy_json))
            .layer(middleware::from_fn_with_state(
                state.clone(),
                stamp_chain_view_mw,
            ))
            .layer(middleware::from_fn(meter_rest))
            .layer(RequestBodyLimitLayer::new(max_body))
            // One gate, cloned, shares its semaphore, so `max_conn` bounds the listener.
            .layer(middleware::from_fn_with_state(
                Arc::clone(&admit),
                admit_connection,
            ))
    };
    // Outside every other permit, so a slow upload holds only its upload
    // permit, not a listener slot or a BlindBit permit.
    let body_first = || middleware::from_fn_with_state(body_gate.clone(), read_body_first);
    let request_timeout = || TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, timeout);
    let rest = listener_layers(rest.fallback(fallback_404))
        .layer(body_first())
        .layer(request_timeout());
    // BlindBit takes its own permit before a listener slot, so a scan queued
    // on it holds no slot. One timeout covers both waits. Merged after the
    // listener layers, so they wrap these routes once.
    let rest = if state.query.sptweaks_enabled() {
        let blindbit = listener_layers(crate::blindbit::blindbit_routes())
            .layer(middleware::from_fn_with_state(
                Arc::clone(&blindbit_limit),
                crate::blindbit::blindbit_permit_mw,
            ))
            .layer(body_first())
            .layer(request_timeout());
        rest.merge(blindbit)
    } else {
        rest
    };

    let app = rest
        .layer(middleware::from_fn(stamp_powered_by_mw))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            arm_store_budget,
        ))
        .with_state(state);

    match config.listen {
        EsploraListen::Tcp(addr) => {
            let listener = rbitcoin_net::listen::bind_tcp(addr)?;
            let local_addr = listener.local_addr()?;
            let task = spawn_capped(
                listener,
                app,
                esplora_accept_cap(max_conn),
                Arc::clone(&limits),
                idle,
                timeout,
                config.min_drain_rate,
                shutdown_c,
            );
            Ok(EsploraHandle {
                local_addr,
                socket_path: None,
                shutdown,
                admit: Arc::clone(&admit),
                uploads: body_gate.clone(),
                blindbit: Arc::clone(&blindbit_limit),
                reply_bytes: reply_budget.clone(),
                task,
            })
        }
        #[cfg(unix)]
        EsploraListen::Unix(path) => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let _ = std::fs::remove_file(&path);
            let listener = bind_unix_mode(&path, 0o660)?;
            let task = spawn_capped(
                listener,
                app,
                esplora_accept_cap(max_conn),
                Arc::clone(&limits),
                idle,
                timeout,
                config.min_drain_rate,
                shutdown_c,
            );
            Ok(EsploraHandle {
                local_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                socket_path: Some(path),
                shutdown,
                admit: Arc::clone(&admit),
                uploads: body_gate.clone(),
                blindbit: Arc::clone(&blindbit_limit),
                reply_bytes: reply_budget.clone(),
                task,
            })
        }
    }
}

pub async fn tip_height(State(st): State<AppState>) -> Response {
    match st.query.tip_height() {
        Some(h) => (StatusCode::OK, format!("{}", h.0)).into_response(),
        None => (StatusCode::SERVICE_UNAVAILABLE, "no chain tip").into_response(),
    }
}

pub async fn tip_hash(State(st): State<AppState>) -> Response {
    let Some(h) = st.query.tip_height() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "no chain tip").into_response();
    };
    match st.query.header_at_height(h) {
        Ok(Some((_fk, rec))) => plain_ok(block_hash_hex(&rec.hash)),
        Ok(None) => (StatusCode::SERVICE_UNAVAILABLE, "no tip header").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// `GET /block-height/:height` → display-order block hash (plain text).
pub async fn block_height(State(st): State<AppState>, Path(height): Path<u32>) -> Response {
    match st.query.header_at_height(Height(height)) {
        Ok(Some((_fk, rec))) => plain_ok(block_hash_hex(&rec.hash)),
        Ok(None) => not_found(),
        Err(e) => store_err(e),
    }
}

/// `GET /block/:hash/header` → 80-byte header hex.
pub async fn block_header(State(st): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    let hash = match hash_or_400(&hash_hex) {
        Ok(h) => h,
        Err(r) => return r,
    };
    match st.query.connected_block_header(&hash) {
        Ok(Some((_, rec))) => match st.query.wire_header_from_record(&rec) {
            Ok(hdr) => match encode_header_hex(&hdr) {
                Ok(hex) => plain_ok(hex),
                Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e).into_response(),
            },
            Err(e) => block_store_err(e),
        },
        Ok(None) => block_not_found(),
        Err(e) => block_store_err(e),
    }
}

/// `GET /tx/:txid` → full Esplora transaction JSON (incl. asm/type/address).
pub async fn tx_full(State(st): State<AppState>, Path(txid_hex): Path<String>) -> Response {
    handlers::spawn_join(move || {
        let txid = match hash_or_400(&txid_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        match tx_body_source(&st, &txid) {
            Ok(Some(TxBody::Stored(fk))) => match build_tx_json(&st.query, fk, st.network, None) {
                Ok(v) => json_reply_here(v),
                Err(e) => tx_store_err(e),
            },
            Ok(Some(TxBody::Mempool(tx))) => {
                match build_tx_json_from_tx(&st.query, &tx, st.network, None, st.mempool.as_deref())
                {
                    Ok(v) => json_reply_here(v),
                    Err(e) => tx_store_err(e),
                }
            }
            Ok(None) => tx_not_found(),
            Err(e) => tx_store_err(e),
        }
    })
    .await
}

/// `GET /tx/:txid/hex` → raw consensus-encoded transaction hex.
pub async fn tx_hex(State(st): State<AppState>, Path(txid_hex): Path<String>) -> Response {
    handlers::spawn_join(move || {
        let txid = match hash_or_400(&txid_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        match tx_body_source(&st, &txid) {
            Ok(Some(TxBody::Stored(fk))) => match st.query.tx_wire_bytes(fk) {
                Ok(raw) => plain_ok(rbitcoin_primitives::hex_encode(&(raw))),
                Err(e) => tx_store_err(e),
            },
            Ok(Some(TxBody::Mempool(tx))) => plain_ok(rbitcoin_primitives::hex_encode(
                bitcoin::consensus::serialize(&tx),
            )),
            Ok(None) => tx_not_found(),
            Err(e) => tx_store_err(e),
        }
    })
    .await
}

/// `GET /tx/:txid/status` → Esplora confirmation status JSON.
pub async fn tx_status(
    State(st): State<AppState>,
    Path(txid_hex): Path<String>,
    AsOf(asof): AsOf,
) -> Response {
    handlers::spawn_join(move || {
        let txid = match hash_or_400(&txid_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        tx_status_reply(&st, &txid, asof, || {})
    })
    .await
}

/// [`tx_status`] after the txid is parsed. `after_lookup` runs once the row
/// is found and before the view is pinned, where a tip change would land.
///
/// The status is read on the pinned view. Only an unconfirmed answer asks the
/// mempool. The pool's settle generation is taken first, so while a reorg
/// still holds a dropped tx out of the pool the answer is a 503, not
/// unconfirmed.
///
/// A txid the mempool does not hold and the store never saw, or saw only in
/// a block that left the chain, answers 200 `confirmed: false`, as electrs
/// does; clients ask before the tx is broadcast. With `asof` a txid the
/// store never saw is a 404.
#[doc(hidden)]
pub fn tx_status_reply(
    st: &AppState,
    txid: &[u8; 32],
    asof: Option<[u8; 32]>,
    after_lookup: impl FnOnce(),
) -> Response {
    let settle0 = crate::tx_json::settle_unless_asof(st.mempool.as_deref(), asof);
    match st.query.tx_fk_by_txid(txid) {
        Ok(Some(fk)) => {
            after_lookup();
            let view = match pin_or_reject(&st.query, ChainViewKind::Tip, asof) {
                Ok(v) => v,
                Err(r) => return r,
            };
            let status = match &view {
                Some(v) => tx_status_json_in(&st.query, fk, v),
                None => Ok(json!({ "confirmed": false })),
            };
            let status = match status {
                Ok(v) => v,
                Err(e) => return store_err(e),
            };
            if asof.is_none() && status["confirmed"] != true {
                if let Err(e) = mempool_holds(st, txid, settle0) {
                    return store_err(e);
                }
            }
            maybe_attach_view(json_reply_here(status), view)
        }
        Ok(None) if asof.is_some() => not_found(),
        Ok(None) => json_reply_here(json!({ "confirmed": false })),
        Err(e) => store_err(e),
    }
}

pub async fn fallback_404() -> Response {
    not_found()
}

pub fn plain_ok(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        body,
    )
        .into_response()
}

pub fn not_found() -> Response {
    (StatusCode::NOT_FOUND, "Not Found").into_response()
}

/// 400 with electrs' plain-text body (`HttpError::from(String)`,
/// ordpool-electrs 9267405 `src/rest.rs:2091-2095`).
pub fn bad_request(msg: &'static str) -> Response {
    (StatusCode::BAD_REQUEST, msg).into_response()
}

/// 404 `Transaction not found`, electrs' answer for a txid it does not have
/// (ordpool-electrs 9267405 `src/rest.rs:1358`, `:1402`, `:1476`).
pub fn tx_not_found() -> Response {
    (StatusCode::NOT_FOUND, "Transaction not found").into_response()
}

/// 404 `Block not found`, electrs' answer for a block hash it does not have
/// (ordpool-electrs 9267405 `src/rest.rs:794-876`).
pub fn block_not_found() -> Response {
    (StatusCode::NOT_FOUND, "Block not found").into_response()
}

/// [`store_err`], with a missing row answered as [`tx_not_found`].
pub fn tx_store_err(e: rbitcoin_query::QueryError) -> Response {
    match e {
        StoreError::NotFound => tx_not_found(),
        e => store_err(e),
    }
}

/// 404 `Transaction not found or is unconfirmed`, electrs' answer on
/// `/merkle-proof` and `/merkleblock-proof` (ordpool-electrs 9267405
/// `src/rest.rs:1428`, `:1444`).
pub fn tx_unconfirmed_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        "Transaction not found or is unconfirmed",
    )
        .into_response()
}

/// [`store_err`], with a missing row answered as [`tx_unconfirmed_not_found`].
pub fn tx_unconfirmed_store_err(e: rbitcoin_query::QueryError) -> Response {
    match e {
        StoreError::NotFound => tx_unconfirmed_not_found(),
        e => store_err(e),
    }
}

/// [`store_err`], with a missing row answered as [`block_not_found`].
pub fn block_store_err(e: rbitcoin_query::QueryError) -> Response {
    match e {
        StoreError::NotFound => block_not_found(),
        e => store_err(e),
    }
}

/// A txid or block hash path segment in display order, or electrs' 400
/// `Invalid hex hash` for anything that is not exactly 64 hex digits
/// (`Txid` / `BlockHash` `from_str` fails with `HexToArrayError`,
/// ordpool-electrs 9267405 `src/rest.rs:2107-2111`). A `0x` prefix is
/// refused as electrs refuses it.
#[allow(clippy::result_large_err)] // axum Response, same as the other handlers
pub fn hash_or_400(s: &str) -> Result<[u8; 32], Response> {
    // `parse_hash32` takes a `0x` prefix; electrs does not.
    if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad_request("Invalid hex hash"));
    }
    parse_hash32(s).map_err(|()| bad_request("Invalid hex hash"))
}

/// A `:hash` scripthash path segment, or electrs' 400: `Invalid hex string`
/// when it is not hex of even length, `Invalid scripthash` when it is not
/// 32 bytes (ordpool-electrs 9267405 `parse_scripthash`,
/// `src/rest.rs:2064-2071`, and `From<FromHexError>`, `:2101-2106`).
#[allow(clippy::result_large_err)] // axum Response, same as the other handlers
pub fn scripthash_or_400(s: &str) -> Result<[u8; 32], Response> {
    if !s.len().is_multiple_of(2) || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad_request("Invalid hex string"));
    }
    parse_scripthash(s).map_err(|()| bad_request("Invalid scripthash"))
}

/// `Retry-After` on a 503 for a moved view or a settling pool, in seconds.
pub const STALE_RETRY_AFTER_SECS: &str = "1";

pub fn store_err(e: rbitcoin_query::QueryError) -> Response {
    match e {
        StoreError::NotFound => not_found(),
        StoreError::Pruned { .. } => (StatusCode::NOT_FOUND, "pruned").into_response(),
        // The view moved or the pool is settling: a moment later the same
        // read answers.
        StoreError::Stale(m) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, STALE_RETRY_AFTER_SECS)],
            m,
        )
            .into_response(),
        StoreError::Rejected(m) => (StatusCode::SERVICE_UNAVAILABLE, m).into_response(),
        e @ (StoreError::ShCreatesCap { .. }
        | StoreError::ShOutputsCap { .. }
        | StoreError::ShTxOutputsCap { .. }) => {
            (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response()
        }
        // A property of the script, not a server fault: 400, as Blockstream
        // electrs answers its `TooManyUtxos` (`src/rest.rs`, `From<errors::Error>
        // for HttpError`).
        e @ StoreError::TooManyUtxos { .. } => {
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        }
        StoreError::ShSpendUnavailable(r) => sh_spend_refusal(r),
        e @ StoreError::ShTotalsSeeding => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(
                header::RETRY_AFTER,
                rbitcoin_store::error::SH_TOTALS_SEEDING_RETRY_SECS.to_string(),
            )],
            e.to_string(),
        )
            .into_response(),
        other => (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()).into_response(),
    }
}

/// 503 with the refusal's text (`scripthash spend index: <cause>`) and, where
/// asking again can succeed, `Retry-After`.
pub fn sh_spend_refusal(r: rbitcoin_store::error::ShSpendRefusal) -> Response {
    let body = StoreError::ShSpendUnavailable(r).to_string();
    match r.retry_after_secs() {
        Some(secs) => (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, secs.to_string())],
            body,
        )
            .into_response(),
        None => (StatusCode::SERVICE_UNAVAILABLE, body).into_response(),
    }
}

/// Esplora / Core display order (internal hash bytes reversed).
pub fn block_hash_hex(hash: &[u8; 32]) -> String {
    rbitcoin_primitives::display_hash_hex(*hash)
}

/// Parse 32-byte hash/txid hex (display order) → internal byte order.
#[allow(clippy::result_unit_err)] // bad hex is (); callers map it to not found
pub fn parse_hash32(s: &str) -> Result<[u8; 32], ()> {
    rbitcoin_primitives::parse_display_hash32(s).map_err(|_| ())
}

/// Whether a stored tx row is served, and from where. See [`tx_listing`].
pub fn stored_tx_listing(
    st: &AppState,
    fk: rbitcoin_primitives::Fk,
    txid: &[u8; 32],
    settle0: u64,
) -> Result<Listing, rbitcoin_query::QueryError> {
    tx_listing(&st.query, st.mempool.as_deref(), fk, txid, settle0)
}

/// The mempool holds `txid`. A txid it does not hold is only called missing
/// once the pool has settled since `settle0` ([`require_settled`]).
pub fn mempool_holds(
    st: &AppState,
    txid: &[u8; 32],
    settle0: u64,
) -> Result<bool, rbitcoin_query::QueryError> {
    if mempool_wire_contains(st, txid) {
        return Ok(true);
    }
    require_settled(st.mempool.as_deref(), settle0)?;
    Ok(false)
}

fn mempool_wire_contains(st: &AppState, txid: &[u8; 32]) -> bool {
    use bitcoin::hashes::Hash;
    let tid = bitcoin::Txid::from_byte_array(*txid);
    st.mempool.as_ref().is_some_and(|m| m.contains(&tid))
}

/// The transaction a tx route serves.
pub enum TxBody {
    /// Confirmed: the stored row.
    Stored(rbitcoin_primitives::Fk),
    /// Not confirmed: the mempool's copy. A stored row of the same txid can
    /// carry another witness, so its body is not served.
    Mempool(bitcoin::Transaction),
}

/// Pick the body of `txid`: the stored row while it is confirmed, else the
/// mempool's copy, else `None` (404). A gone row is `None` only once the pool
/// has settled. See [`tx_listing`].
pub fn tx_body_source(
    st: &AppState,
    txid: &[u8; 32],
) -> Result<Option<TxBody>, rbitcoin_query::QueryError> {
    let settle0 = pool_settle(st.mempool.as_deref());
    let Some(fk) = st.query.tx_fk_by_txid(txid)? else {
        return Ok(mempool_wire(st, txid).map(TxBody::Mempool));
    };
    match stored_tx_listing(st, fk, txid, settle0)? {
        Listing::Confirmed => Ok(Some(TxBody::Stored(fk))),
        Listing::Mempool => match mempool_wire(st, txid) {
            Some(tx) => Ok(Some(TxBody::Mempool(tx))),
            None => {
                require_settled(st.mempool.as_deref(), settle0)?;
                Ok(None)
            }
        },
        Listing::Gone => Ok(None),
    }
}

/// Parse a `/scripthash/:hash` segment or POST entry: SHA256(scriptPubKey)
/// hex in digest order, as electrs `parse_scripthash` reads it. Not reversed.
#[allow(clippy::result_unit_err)] // bad hex is (); callers map it to not found
pub fn parse_scripthash(s: &str) -> Result<[u8; 32], ()> {
    rbitcoin_primitives::parse_hash32_hex(s).map_err(|_| ())
}

pub fn mempool_wire(st: &AppState, txid: &[u8; 32]) -> Option<bitcoin::Transaction> {
    use bitcoin::hashes::Hash;
    let tid = bitcoin::Txid::from_byte_array(*txid);
    st.mempool.as_ref().and_then(|m| m.get_tx(&tid))
}

#[doc(hidden)]
pub fn encode_header_hex(hdr: &bitcoin::block::Header) -> Result<String, String> {
    let mut buf = Vec::with_capacity(80);
    hdr.consensus_encode(&mut buf)
        .map_err(|_| "header encode".to_string())?;
    Ok(rbitcoin_primitives::hex_encode(&(buf)))
}

#[cfg(debug_assertions)]
type QueryHook = Box<dyn FnOnce() + Send>;

#[cfg(debug_assertions)]
pub(crate) struct QueryHookSlot {
    armed: AtomicUsize,
    next_id: std::sync::atomic::AtomicU64,
    hooks: Mutex<Vec<(u64, usize, QueryHook)>>,
}

#[cfg(debug_assertions)]
impl QueryHookSlot {
    pub(crate) const fn new() -> Self {
        Self {
            armed: AtomicUsize::new(0),
            next_id: std::sync::atomic::AtomicU64::new(1),
            hooks: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn arm(&'static self, query: &Query, hook: QueryHook) -> QueryHookGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut hooks = self.hooks.lock().unwrap_or_else(|e| e.into_inner());
        hooks.push((id, std::ptr::from_ref(query) as usize, hook));
        self.armed.fetch_add(1, Ordering::Release);
        QueryHookGuard { slot: self, id }
    }

    pub(crate) fn fire(&self, query: &Query) {
        if self.armed.load(Ordering::Acquire) == 0 {
            return;
        }
        let key = std::ptr::from_ref(query) as usize;
        let hook = {
            let mut hooks = self.hooks.lock().unwrap_or_else(|e| e.into_inner());
            hooks.iter().position(|(_, k, _)| *k == key).map(|i| {
                self.armed.fetch_sub(1, Ordering::AcqRel);
                hooks.swap_remove(i).2
            })
        };
        if let Some(hook) = hook {
            hook();
        }
    }

    fn disarm(&self, id: u64) {
        let mut hooks = self.hooks.lock().unwrap_or_else(|e| e.into_inner());
        let before = hooks.len();
        hooks.retain(|(entry_id, _, _)| *entry_id != id);
        self.armed.fetch_sub(before - hooks.len(), Ordering::AcqRel);
    }
}

/// Drop guard that disarms a debug test hook if it has not fired yet.
#[cfg(debug_assertions)]
#[must_use]
#[doc(hidden)]
pub struct QueryHookGuard {
    slot: &'static QueryHookSlot,
    id: u64,
}

#[cfg(debug_assertions)]
impl Drop for QueryHookGuard {
    fn drop(&mut self) {
        self.slot.disarm(self.id);
    }
}
