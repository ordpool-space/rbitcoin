//! Tier-1 Core-class JSON-RPC method handlers (pure dispatch over Query/mempool).

use bitcoin::Transaction;
use rbitcoin_net::MempoolHub;
use rbitcoin_primitives::Network;
use rbitcoin_query::Query;
use serde_json::{json, Value};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
#[cfg(debug_assertions)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub use chain::difficulty_rpc_f64;
pub use chain::{tip_hash_height, wait_timeout_ms};

/// Cap for `waitfor*` and `getblocktemplate` long-poll. Not a knob.
pub const RPC_WAIT_TIMEOUT_MS: u64 = 120_000;
pub use mine::gbt_template;
pub use net::{parse_rpc_client_version, RPC_COMPAT_VERSION};

/// HTTP methods whose connect runs on `tip-accept` and must be awaited on the
/// request task. They run only through [`dispatch_tip_connect`].
pub fn tip_connect_method(name: &str) -> bool {
    matches!(
        name,
        "submitblock"
            | "generate"
            | "generatetoaddress"
            | "generatetodescriptor"
            | "generateblock"
            | "invalidateblock"
            | "reconsiderblock"
            | "preciousblock"
    )
}

/// Mempool admits whose script verify must be awaited on the request task.
pub fn script_admit_method(name: &str) -> bool {
    matches!(
        name,
        "sendrawtransaction" | "testmempoolaccept" | "submitpackage"
    )
}

/// HTTP methods that must not run inside `spawn_blocking`.
pub fn request_task_method(name: &str) -> bool {
    tip_connect_method(name) || script_admit_method(name)
}

/// `false` when `method` does not read the store, so the HTTP handler does
/// not take a `--store-read-budget` permit. An unknown name returns `true`:
/// the call still runs, and it must not skip the budget by being unrecognized.
pub fn rpc_call_reads_store(method: &str) -> bool {
    !matches!(
        method,
        "help"
            | "echo"
            | "echojson"
            | "getrpcinfo"
            | "logging"
            | "uptime"
            | "stop"
            | "getblockcount"
            | "getconnectioncount"
            | "getnettotals"
            | "getpeerinfo"
            | "ping"
            | "setban"
            | "listbanned"
            | "clearbanned"
            | "outboundpass"
    )
}

pub async fn dispatch_tip_connect(
    ctx: &Arc<RpcContext>,
    method: &str,
    params: RpcParams,
) -> Result<Value, Value> {
    let _active = ActiveCall::enter(&ctx.active, method);
    let ctx_ref = ctx.as_ref();
    match method {
        "submitblock" => mine::submitblock_async(ctx_ref, &params).await,
        "generate" => mine::generate_async(ctx_ref, &params).await,
        "generatetoaddress" => mine::generatetoaddress_async(ctx_ref, &params).await,
        "generatetodescriptor" => mine::generatetodescriptor_async(ctx_ref, &params).await,
        "generateblock" => mine::generateblock_async(ctx_ref, &params).await,
        "invalidateblock" => chain::invalidateblock_async(ctx_ref, &params).await,
        "reconsiderblock" => chain::reconsiderblock_async(ctx_ref, &params).await,
        "preciousblock" => chain::preciousblock_async(ctx_ref, &params).await,
        "sendrawtransaction" => mempool::sendrawtransaction_async(ctx, &params).await,
        "testmempoolaccept" => mempool::testmempoolaccept_async(ctx, &params).await,
        "submitpackage" => mempool::submitpackage_async(ctx, &params).await,
        other => Err(rpc_error(ERR_METHOD_NOT_FOUND, other)),
    }
}
pub use rest::{dispatch_rest, RestReply};
thread_local! {
    static HTTP_WAIT_SATISFIED: Cell<bool> = const { Cell::new(false) };
    static HTTP_WAIT_SNAP: RefCell<Option<(String, u32)>> = const { RefCell::new(None) };
    static SCAN_CANCEL: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// Hand the HTTP request's cancellation flag to the blocking scan.
pub fn set_scan_cancel(v: Option<Arc<AtomicBool>>) {
    SCAN_CANCEL.with(|c| *c.borrow_mut() = v);
}

/// Flag set when the request future is dropped.
pub fn scan_cancel() -> Option<Arc<AtomicBool>> {
    SCAN_CANCEL.with(|c| c.borrow().clone())
}

/// The HTTP task already waited. The blocking dispatch must not sleep again.
pub fn set_http_wait_satisfied(v: bool) {
    HTTP_WAIT_SATISFIED.with(|c| c.set(v));
}

pub fn http_wait_satisfied() -> bool {
    HTTP_WAIT_SATISFIED.with(|c| c.get())
}

/// Tip, stop, and template subscriptions for one long-poll.
pub struct RpcWake {
    tips: Option<tokio::sync::broadcast::Receiver<rbitcoin_net::TipEvent>>,
    stop: tokio::sync::watch::Receiver<bool>,
    template: Option<tokio::sync::watch::Receiver<u64>>,
}

impl RpcWake {
    pub fn arm(ctx: &RpcContext) -> Self {
        Self {
            tips: ctx.chain.as_ref().map(|c| c.subscribe_tips()),
            stop: ctx.stop.subscribe(),
            template: ctx.mempool.as_ref().map(|m| m.subscribe_template()),
        }
    }

    /// Returns on the next tip, stop, template generation, or `deadline`.
    pub async fn next(&mut self, deadline: tokio::time::Instant) {
        if *self.stop.borrow() || tokio::time::Instant::now() >= deadline {
            return;
        }
        let sleep = tokio::time::sleep_until(deadline);
        tokio::pin!(sleep);
        tokio::select! {
            _ = &mut sleep => {}
            _ = async {
                if let Some(rx) = self.tips.as_mut() {
                    let _ = rx.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = self.stop.changed() => {}
            _ = async {
                if let Some(rx) = self.template.as_mut() {
                    let _ = rx.changed().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
}

/// Blocking long-poll on this thread. HTTP waits on the server runtime
/// instead; calling this from a worker that already owns a runtime panics.
pub fn block_on_rpc_wait(ctx: &RpcContext, timeout_ms: u64, ready: impl Fn() -> bool) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("rpc wait runtime");
    rt.block_on(async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
        let mut wake = RpcWake::arm(ctx);
        loop {
            if ctx.stop.load(Ordering::SeqCst) || tokio::time::Instant::now() >= deadline || ready()
            {
                return;
            }
            wake.next(deadline).await;
        }
    });
}

/// Tip observed when this call's wait ended. Later calls in the batch must
/// not replace it.
pub fn set_http_wait_snap(v: Option<(String, u32)>) {
    HTTP_WAIT_SNAP.with(|c| *c.borrow_mut() = v);
}

pub fn take_http_wait_snap() -> Option<(String, u32)> {
    HTTP_WAIT_SNAP.with(|c| c.borrow_mut().take())
}

pub fn hash_hex_display(h: &[u8; 32]) -> String {
    rbitcoin_primitives::display_hash_hex(*h)
}

/// Parse Core display-order 32-byte hex → internal byte order.
pub fn parse_hash32_display(hex: &str) -> Result<[u8; 32], Value> {
    rbitcoin_primitives::parse_display_hash32(hex)
        .map_err(|e| rpc_error(ERR_INVALID_PARAMS, e.to_string()))
}

/// The node's consensus parameters, including operator overlays such as
/// `--version-bits-params`, or the network defaults without a chain hub.
pub(crate) fn ctx_params(ctx: &RpcContext) -> rbitcoin_consensus::ChainParams {
    ctx.chain
        .as_ref()
        .map(|c| c.params.clone())
        .unwrap_or_else(|| rbitcoin_consensus::ChainParams::for_network(ctx.network))
}

/// Core's `ConnectBlock` returns before adding the genesis coinbase output
/// to the coins view, and its txindex skips height 0. The coin is never
/// unspent and the tx is not an ordinary transaction.
pub fn genesis_coinbase_txid(ctx: &RpcContext) -> [u8; 32] {
    if let Some(txid) = ctx.query.genesis_coinbase_txid.get() {
        return *txid;
    }
    rbitcoin_consensus::ChainParams::for_network(ctx.network).genesis_coinbase_txid
}

mod asm;
#[doc(hidden)]
pub mod chain;
#[doc(hidden)]
pub mod decode;
mod descriptor;
mod logging;
#[doc(hidden)]
pub mod mempool;
#[doc(hidden)]
pub mod mine;
#[doc(hidden)]
pub mod net;
#[doc(hidden)]
pub mod rest;

use chain::*;
use decode::*;
use mempool::*;
use mine::*;
use net::*;

/// Process stop bit. `store(true)` wakes every long-poll subscribed to it.
#[derive(Clone)]
pub struct StopFlag {
    flag: Arc<AtomicBool>,
    wake: Arc<tokio::sync::watch::Sender<bool>>,
}

impl StopFlag {
    pub fn new(initial: bool) -> Arc<Self> {
        let (wake, _) = tokio::sync::watch::channel(initial);
        Arc::new(Self {
            flag: Arc::new(AtomicBool::new(initial)),
            wake: Arc::new(wake),
        })
    }

    pub fn load(&self, order: Ordering) -> bool {
        self.flag.load(order)
    }

    pub fn store(&self, value: bool, order: Ordering) {
        self.flag.store(value, order);
        self.wake.send_replace(value);
    }

    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<bool> {
        self.wake.subscribe()
    }
}

/// Shared process context for RPC handlers.
pub struct RpcContext {
    pub query: Arc<Query>,
    pub mempool: Option<Arc<MempoolHub>>,
    pub network: Network,
    pub start: Instant,
    pub stop: Arc<StopFlag>,
    /// Best-effort live peer count (updated by node; 0 if unknown).
    pub connections: Arc<AtomicU64>,
    /// Fallback IBD flag when no `ChainHub` is attached (tests / smoke RPC).
    /// `getblockchaininfo` prefers `ChainHub::in_ibd` (relay-inhibited:
    /// `--min-chain-work` + `--max-tip-age` after densify; Core RPC name
    /// `initialblockdownload`).
    pub initial_block_download: Arc<AtomicBool>,
    /// `getnetworkinfo.subversion` (BIP14 / Core `-uacomment` shape).
    pub subversion: String,
    /// Set on a network that may mine locally: the gate for `generate*`, and
    /// `setmocktime`'s clock. The mining RPCs use [`Self::chain`].
    pub regtest: Option<Arc<dyn RpcRegtest>>,
    /// Live P2P sessions (`getpeerinfo` / `addnode` / `disconnectnode`).
    pub peers: Option<Arc<rbitcoin_net::PeerHub>>,
    /// Live chain (invalidate / reconsider / precious).
    pub chain: Option<Arc<rbitcoin_net::ChainHub>>,
    /// Shared addrman for `addpeeraddress` / seednode (optional).
    pub addrman: Option<Arc<std::sync::Mutex<rbitcoin_net::AddrMan>>>,
    /// Core `getrpcinfo.logpath` (`{datadir}/debug.log`).
    pub logpath: String,
    /// Core `-alertnotify` (`%s` = warning). Fired once when warnings appear.
    pub alert_notify: Option<String>,
    /// Latches after the first alertnotify invocation.
    pub alert_fired: Arc<AtomicBool>,
    /// `-blocksonly`: the pool accepts local transactions and does not relay
    /// them. Mining and raw-mempool listing stay off for the life of the node.
    pub blocksonly: bool,
    /// `submitpackage` uses Core `IsChildWithParents` (the node's
    /// `RBITCOIN_RPC_PACKAGE_DIALECT`). Off by default.
    pub package_dialect: bool,
    /// `getnetworkinfo.version`. Default [`RPC_COMPAT_VERSION`].
    pub client_version: u64,
    /// In-flight RPC methods for `getrpcinfo.active_commands`.
    pub active: Arc<std::sync::Mutex<RpcActive>>,
}

/// Concurrent `dispatch` entries keyed by id (not a Vec pop).
#[derive(Default)]
pub struct RpcActive {
    pub next: u64,
    pub cmds: HashMap<u64, (String, Instant)>,
    /// Callers blocked on the API store-read budget. `dispatch` lists a
    /// method only after that permit is held, so this is the earlier signal.
    /// Debug builds only: tests wait on it.
    #[cfg(debug_assertions)]
    pub store_budget_waiters: Arc<AtomicUsize>,
}

impl RpcActive {
    pub fn enter(&mut self, method: impl Into<String>) -> u64 {
        let id = self.next;
        self.next = self.next.wrapping_add(1);
        self.cmds.insert(id, (method.into(), Instant::now()));
        id
    }

    pub fn leave(&mut self, id: u64) {
        self.cmds.remove(&id);
    }

    pub fn len(&self) -> usize {
        self.cmds.len()
    }

    pub fn is_empty(&self) -> bool {
        self.cmds.is_empty()
    }

    pub fn snapshot(&self) -> Vec<(String, Instant)> {
        let mut v: Vec<_> = self.cmds.values().cloned().collect();
        v.sort_by_key(|(_, start)| *start);
        v
    }
}

/// Outcome of `submitblock` (Core: `null` or a reject-reason string).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitBlockOutcome {
    Accepted,
    Duplicate,
    IgnoredWeaker,
    Rejected(String),
    /// Local store fault, not a verdict on the block.
    /// Core `state.IsError()`: `RPC_VERIFY_ERROR`, not a BIP22 result.
    Error(String),
    /// Catch-up owns the chain: `RPC_IN_WARMUP`, so the caller retries.
    Warmup,
}

/// Regtest-only clock control. Implemented by the node (not a mining
/// product). `ctx.regtest` being set is also the gate for the regtest
/// mining RPCs: `generate`, `generatetoaddress`, `generatetodescriptor`,
/// and `generateblock` refuse when it is `None`. They mine on the
/// [`rbitcoin_net::ChainHub`] request-task path, not through this trait.
pub trait RpcRegtest: Send + Sync {
    /// `0` = wall clock. Regtest harness only.
    fn set_mock_time(&self, timestamp: i64) -> Result<(), String>;
}

/// [`RpcRegtest`] that sets the live [`rbitcoin_net::ChainHub`] mock clock.
pub struct HubRegtest(pub Arc<rbitcoin_net::ChainHub>);

impl RpcRegtest for HubRegtest {
    fn set_mock_time(&self, timestamp: i64) -> Result<(), String> {
        self.0.clock.set_mock(timestamp);
        Ok(())
    }
}

/// Whether `getblocktemplate`, `getrawmempool`, and pool-reading `generate`
/// may use the live pool.
pub(crate) enum PoolListing {
    /// The pool is maintained: stripped as blocks connect. Peer relay may
    /// still be off.
    Ready,
    /// Maintenance has not started, so confirmed txs may still sit in the pool.
    Downloading,
    /// `-blocksonly`. The pool is never maintained.
    Blocksonly,
}

impl RpcContext {
    pub fn uptime_secs(&self) -> u64 {
        self.start.elapsed().as_secs()
    }

    /// Blocksonly wins over catch-up so a miner does not retry forever.
    /// No pool is not catch-up: there is nothing to strip.
    pub(crate) fn pool_listing(&self) -> PoolListing {
        if self.blocksonly {
            return PoolListing::Blocksonly;
        }
        if self.mempool.as_ref().is_none_or(|m| m.pool_maintained()) {
            PoolListing::Ready
        } else {
            PoolListing::Downloading
        }
    }
}

/// An empty catch-up pool has no confirmed transactions left in it.
pub(crate) fn catch_up_pool_empty(ctx: &RpcContext) -> bool {
    ctx.mempool.as_ref().is_none_or(|m| m.live_count() == 0)
}

/// `getblocktemplate` on a catch-up pool that still holds transactions, and
/// on `-blocksonly`. An empty catch-up pool is served: regtest builds the
/// next block before the tip is recent.
pub(crate) fn refuse_unmaintained_template(ctx: &RpcContext) -> Result<(), Value> {
    match ctx.pool_listing() {
        PoolListing::Ready => Ok(()),
        PoolListing::Downloading if catch_up_pool_empty(ctx) => Ok(()),
        other => Err(pool_listing_unavailable(other)),
    }
}

pub(crate) fn pool_listing_unavailable(listing: PoolListing) -> Value {
    match listing {
        PoolListing::Blocksonly => rpc_error(
            ERR_MISC,
            "blocksonly: this node does not serve a block template",
        ),
        PoolListing::Downloading => rpc_error(
            ERR_CLIENT_IN_INITIAL_DOWNLOAD,
            "Bitcoin is downloading blocks...",
        ),
        PoolListing::Ready => rpc_error(ERR_MISC, "pool listing is available"),
    }
}

/// JSON-RPC error object (Core-ish codes).
pub fn rpc_error(code: i64, message: impl Into<String>) -> Value {
    json!({ "code": code, "message": message.into() })
}

pub const ERR_MISC: i64 = -1;
/// Core `RPC_CLIENT_NOT_CONNECTED`.
pub const ERR_CLIENT_NOT_CONNECTED: i64 = -9;
/// Core `RPC_CLIENT_IN_INITIAL_DOWNLOAD`.
pub const ERR_CLIENT_IN_INITIAL_DOWNLOAD: i64 = -10;
/// Core `RPC_TYPE_ERROR`.
pub const ERR_TYPE_ERROR: i64 = -3;
/// Core `RPC_INVALID_ADDRESS_OR_KEY`.
pub const ERR_INVALID_ADDRESS_OR_KEY: i64 = -5;
/// Core `RPC_DESERIALIZATION_ERROR`.
pub const ERR_DESERIALIZATION: i64 = -22;
/// Core `RPC_VERIFY_ERROR` (`submitheader` / header validation).
pub const ERR_VERIFY_ERROR: i64 = -25;
/// Core `RPC_CLIENT_NODE_NOT_CONNECTED`.
pub const ERR_CLIENT_NODE_NOT_CONNECTED: i64 = -29;
/// Core `RPC_INVALID_PARAMETER` (unknown named param, mocktime range, …).
pub const ERR_INVALID_PARAMETER: i64 = -8;
/// `setban add` of a target that is already banned.
pub const ERR_ALREADY_BANNED: i64 = -23;
/// Core `RPC_CLIENT_INVALID_IP_OR_SUBNET` (`setban`: an unparseable
/// subnet, or a `remove` of a target that is not in the ban list).
pub const ERR_INVALID_IP_OR_SUBNET: i64 = -30;
/// Core `RPC_VERIFY_REJECTED` (sendrawtransaction / testmempoolaccept).
pub const ERR_VERIFY_REJECTED: i64 = -26;
/// Core `RPC_VERIFY_ALREADY_IN_UTXO_SET`.
pub const ERR_VERIFY_ALREADY_IN_UTXO_SET: i64 = -27;
/// Core `RPC_IN_WARMUP`: try again later (here, while catch-up owns the chain).
pub const ERR_IN_WARMUP: i64 = -28;
pub const ERR_INVALID_PARAMS: i64 = -32602;
/// Core `RPC_INTERNAL_ERROR` (undo data that does not read).
pub const ERR_INTERNAL: i64 = -32603;
pub const ERR_METHOD_NOT_FOUND: i64 = -32601;

pub fn map_query(e: rbitcoin_query::QueryError, pruned_code: i64, pruned: &'static str) -> Value {
    match e {
        rbitcoin_store::StoreError::Pruned { .. } => rpc_error(pruned_code, pruned),
        other => rpc_error(ERR_MISC, other.to_string()),
    }
}

/// JSON-RPC `params`: positional array or Core named object.
#[derive(Clone, Debug, Default)]
pub struct RpcParams {
    pub pos: Vec<Value>,
    pub named: Option<serde_json::Map<String, Value>>,
}

impl RpcParams {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn positional(pos: Vec<Value>) -> Self {
        Self { pos, named: None }
    }

    pub fn pos_len(&self) -> usize {
        self.pos.len()
    }

    pub fn named(named: serde_json::Map<String, Value>) -> Self {
        Self {
            pos: Vec::new(),
            named: Some(named),
        }
    }

    /// JSON-RPC `params`. An object key `args` holding an array is the
    /// positional list (Core mixed named calls), not a parameter name.
    pub fn from_json(v: &Value) -> Option<Self> {
        match v {
            Value::Null => Some(Self::empty()),
            Value::Array(a) => Some(Self::positional(a.clone())),
            Value::Object(m) => {
                let mut named = m.clone();
                let pos = match named.get("args") {
                    Some(Value::Array(a)) => {
                        let pos = a.clone();
                        named.remove("args");
                        pos
                    }
                    _ => Vec::new(),
                };
                Some(Self {
                    pos,
                    named: if named.is_empty() { None } else { Some(named) },
                })
            }
            _ => None,
        }
    }

    pub fn get(&self, index: usize, name: &str) -> Option<&Value> {
        if let Some(m) = &self.named {
            if let Some(v) = m.get(name) {
                return Some(v);
            }
            // Named miss falls through to positional (mixed JSON-RPC).
            if !self.pos.is_empty() {
                return self.pos.get(index);
            }
            return None;
        }
        self.pos.get(index)
    }

    pub fn req(&self, index: usize, name: &str) -> Result<&Value, Value> {
        self.get(index, name)
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} required")))
    }

    pub fn req_str(&self, index: usize, name: &str) -> Result<&str, Value> {
        self.req(index, name)?
            .as_str()
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} must be a string")))
    }

    pub fn req_u64(&self, index: usize, name: &str) -> Result<u64, Value> {
        json_u64(self.req(index, name)?)
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} must be an integer")))
    }

    pub fn req_core_int<T: TryFrom<i64>>(&self, index: usize, name: &str) -> Result<T, Value> {
        core_json_int(self.req(index, name)?)
    }

    pub fn opt_u64(&self, index: usize, name: &str) -> Result<Option<u64>, Value> {
        match self.get(index, name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => json_u64(v)
                .map(Some)
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} must be an integer"))),
        }
    }

    pub fn opt_i64(&self, index: usize, name: &str) -> Result<Option<i64>, Value> {
        match self.get(index, name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => json_i64(v)
                .map(Some)
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} must be an integer"))),
        }
    }

    pub fn opt_str(&self, index: usize, name: &str) -> Result<Option<&str>, Value> {
        match self.get(index, name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_str()
                .map(Some)
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} must be a string"))),
        }
    }

    pub fn opt_bool(&self, index: usize, name: &str) -> Result<Option<bool>, Value> {
        match self.get(index, name) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_bool()
                .map(Some)
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, format!("{name} must be a bool"))),
        }
    }

    pub fn get_array(&self, index: usize, name: &str) -> Option<&Vec<Value>> {
        self.get(index, name).and_then(Value::as_array)
    }

    /// Named-only: unknown keys → Core `-8 Unknown named parameter`.
    pub fn reject_unknown(&self, allowed: &[&str]) -> Result<(), Value> {
        let Some(m) = &self.named else {
            return Ok(());
        };
        for k in m.keys() {
            if !allowed.iter().any(|a| *a == k) {
                return Err(rpc_error(
                    ERR_INVALID_PARAMETER,
                    format!("Unknown named parameter {k}"),
                ));
            }
        }
        Ok(())
    }
}

pub fn json_u64(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_i64().and_then(|n| u64::try_from(n).ok()))
}

/// Core `UniValue::getInt<T>`: a non-number is `-3`. A fraction, an
/// exponent, or a value outside `T` is `-1` `JSON integer out of range`.
/// An unsigned `T` refuses any leading minus, `-0` included.
pub fn core_json_int<T: TryFrom<i64>>(v: &Value) -> Result<T, Value> {
    let Value::Number(n) = v else {
        return Err(rpc_error(
            ERR_TYPE_ERROR,
            format!(
                "JSON value of type {} is not of expected type number",
                json_type_name(v)
            ),
        ));
    };
    let unsigned_minus = T::try_from(-1).is_err() && n.to_string().starts_with('-');
    n.as_i64()
        .filter(|_| !unsigned_minus)
        .and_then(|t| T::try_from(t).ok())
        .ok_or_else(|| rpc_error(ERR_MISC, "JSON integer out of range"))
}

/// Core v32.1 `RPCMethod::HandleRequest` type check, run before the handler
/// reads any value. `args` is each positional name with the JSON type it must
/// have, or `None` for Core's `skip_type_check`. Every wrong position goes in
/// one `-3` object. Null passes: each argument checked this way is optional.
pub(crate) fn core_arg_types(
    params: &RpcParams,
    args: &[(&str, Option<&str>)],
) -> Result<(), Value> {
    let wrong: Vec<String> = args
        .iter()
        .enumerate()
        .filter_map(|(i, &(name, want))| {
            let want = want?;
            let got = json_type_name(params.get(i, name)?);
            (got != "null" && got != want).then(|| {
                format!(
                    "    \"Position {} ({name})\": \"JSON value of type {got} is not of expected type {want}\"",
                    i + 1
                )
            })
        })
        .collect();
    if wrong.is_empty() {
        return Ok(());
    }
    Err(rpc_error(
        ERR_TYPE_ERROR,
        format!("Wrong type passed:\n{{\n{}\n}}", wrong.join(",\n")),
    ))
}

pub fn json_i64(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_u64().and_then(|n| i64::try_from(n).ok()))
}

/// Core `getblock` verbosity: integer, or bool (`false` → 0, `true` → 1).
pub fn opt_verbosity(params: &RpcParams, index: usize, name: &str) -> Result<u32, Value> {
    match params.get(index, name) {
        None | Some(Value::Null) => Ok(1),
        Some(Value::Bool(false)) => Ok(0),
        Some(Value::Bool(true)) => Ok(1),
        Some(v) => core_json_int::<i32>(v).map(|n| n.max(0) as u32),
    }
}

impl From<Vec<Value>> for RpcParams {
    fn from(pos: Vec<Value>) -> Self {
        Self::positional(pos)
    }
}

impl From<&Vec<Value>> for RpcParams {
    fn from(pos: &Vec<Value>) -> Self {
        Self::positional(pos.clone())
    }
}

/// Dispatch one method. Returns `Ok(result)` or `Err(error_object)`.
/// A [`request_task_method`] is not here: it runs through
/// [`dispatch_tip_connect`], and this answers it as an unknown method.
pub fn dispatch(
    ctx: &RpcContext,
    method: &str,
    params: impl Into<RpcParams>,
) -> Result<Value, Value> {
    let _active = ActiveCall::enter(&ctx.active, method);
    dispatch_inner(ctx, method, params.into())
}

/// One `getrpcinfo.active_commands` entry for the life of the guard.
pub struct ActiveCall<'a> {
    pub active: &'a std::sync::Mutex<RpcActive>,
    pub id: u64,
}

impl<'a> ActiveCall<'a> {
    pub fn enter(active: &'a std::sync::Mutex<RpcActive>, method: &str) -> Self {
        let id = active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .enter(method);
        Self { active, id }
    }
}

impl Drop for ActiveCall<'_> {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .leave(self.id);
    }
}

pub fn dispatch_inner(ctx: &RpcContext, method: &str, params: RpcParams) -> Result<Value, Value> {
    match method {
        "help" => help(&params),
        "echo" | "echojson" => echo(&params),
        "getrpcinfo" => {
            params.reject_unknown(&[])?;
            Ok(getrpcinfo(ctx))
        }
        "uptime" => {
            params.reject_unknown(&[])?;
            Ok(json!(ctx.uptime_secs()))
        }
        "logging" => logging::logging(&params),
        "stop" => {
            params.reject_unknown(&["wait"])?;
            let _wait = params.opt_u64(0, "wait")?;
            ctx.stop.store(true, Ordering::SeqCst);
            Ok(json!("rbitcoin stopping"))
        }
        "getblockchaininfo" => {
            params.reject_unknown(&[])?;
            getblockchaininfo(ctx)
        }
        "listseqsigwitpins" => chain::listseqsigwitpins(ctx, &params),
        "unpinseqsigwit" => chain::unpinseqsigwit(ctx, &params),
        "getblockcount" => {
            params.reject_unknown(&[])?;
            getblockcount(ctx)
        }
        "getbestblockhash" => {
            params.reject_unknown(&[])?;
            getbestblockhash(ctx)
        }
        "getblockhash" => getblockhash(ctx, &params),
        "getblockheader" => getblockheader(ctx, &params),
        "getblock" => getblock(ctx, &params),
        "getblockstats" => crate::blockstats::getblockstats(ctx, &params),
        "getdifficulty" => {
            params.reject_unknown(&[])?;
            getdifficulty(ctx)
        }
        "getnetworkinfo" => {
            params.reject_unknown(&[])?;
            Ok(getnetworkinfo(ctx))
        }
        "getconnectioncount" => {
            params.reject_unknown(&[])?;
            Ok(json!(connection_count(ctx)))
        }
        "getnettotals" => {
            params.reject_unknown(&[])?;
            Ok(getnettotals(ctx))
        }
        "getpeerinfo" => {
            params.reject_unknown(&[])?;
            let Some(hub) = ctx.peers.as_ref() else {
                return Ok(json!([]));
            };
            Ok(getpeerinfo(ctx, hub))
        }
        // Journey wait. Debug builds only, and left off METHOD_LIST, so a
        // release node answers -32601 like Core.
        #[cfg(debug_assertions)]
        "outboundpass" => {
            params.reject_unknown(&[])?;
            Ok(outbound_pass(ctx))
        }
        "ping" => {
            params.reject_unknown(&[])?;
            ping(ctx)
        }
        "addnode" => {
            params.reject_unknown(&["node", "command", "v2transport"])?;
            let hub = require_peers(ctx)?;
            addnode(ctx, hub, &params)
        }
        "disconnectnode" => disconnectnode(ctx, &params),
        "setban" => setban(ctx, &params),
        "listbanned" => {
            params.reject_unknown(&[])?;
            Ok(listbanned(ctx))
        }
        "clearbanned" => {
            params.reject_unknown(&[])?;
            clearbanned(ctx)
        }
        "addconnection" => addconnection(ctx, &params),
        "addpeeraddress" => addpeeraddress(ctx, &params),
        "getnodeaddresses" => getnodeaddresses(ctx, &params),
        "getmempoolinfo" => {
            params.reject_unknown(&[])?;
            getmempoolinfo(ctx)
        }
        "getrawmempool" => getrawmempool(ctx, &params),
        "getorphantxs" => getorphantxs(ctx, &params),
        "getmempoolentry" => getmempoolentry(ctx, &params),
        "getrawtransaction" => getrawtransaction(ctx, &params),
        "decoderawtransaction" => decoderawtransaction(ctx, &params),
        "decodescript" => decodescript(ctx, &params),
        "validateaddress" => validateaddress(ctx, &params),
        "estimatesmartfee" => estimatesmartfee(ctx, &params),
        "estimaterawfee" => estimaterawfee(ctx, &params),
        "submitheader" => submitheader(ctx, &params),
        "setmocktime" => setmocktime(ctx, &params),
        "mockscheduler" => mockscheduler(ctx, &params),
        "getnetworkhashps" => getnetworkhashps(ctx, &params),
        "gettxout" => gettxout(ctx, &params),
        "gettxoutsetinfo" => crate::txoutset::gettxoutsetinfo(ctx, &params),
        "getindexinfo" => getindexinfo(ctx, &params),
        "getchaintips" => getchaintips(ctx, &params),
        "getdeploymentinfo" => getdeploymentinfo(ctx, &params),
        "waitforblock" => waitforblock(ctx, &params),
        "waitforblockheight" => waitforblockheight(ctx, &params),
        "waitfornewblock" => waitfornewblock(ctx, &params),
        "getblocktemplate" => getblocktemplate(ctx, &params),
        "getmininginfo" => {
            params.reject_unknown(&[])?;
            getmininginfo(ctx)
        }
        "prioritisetransaction" => prioritisetransaction(ctx, &params),
        "getprioritisedtransactions" => getprioritisedtransactions(ctx, &params),
        "savemempool" => savemempool(ctx, &params),
        "importmempool" => importmempool(ctx, &params),
        "getmempoolcluster" => getmempoolcluster(ctx, &params),
        "getmempoolancestors" => getmempoolancestors(ctx, &params),
        "getmempooldescendants" => getmempooldescendants(ctx, &params),
        "getmempoolfeeratediagram" => getmempoolfeeratediagram(ctx, &params),
        "gettxspendingprevout" => gettxspendingprevout(ctx, &params),
        "getblockfilter" => getblockfilter(ctx, &params),
        "createrawtransaction"
        | "signrawtransactionwithkey"
        | "createmultisig"
        | "combinerawtransaction"
        | "deriveaddresses" => Err(rpc_error(
            ERR_METHOD_NOT_FOUND,
            format!("{method} is not supported (see docs/rpc.md)"),
        )),
        _ => Err(rpc_error(ERR_METHOD_NOT_FOUND, "Method not found")),
    }
}

pub fn help(params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["command"])?;
    if let Some(v) = params.get(0, "command") {
        let m = v
            .as_str()
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "command must be a string"))?;
        return Ok(json!(method_help(m)));
    }
    Ok(json!(METHOD_LIST.join("\n")))
}

/// Core `echo` names (`rpc_named_arguments.py`).
#[doc(hidden)]
pub const ECHO_NAMES: [&str; 10] = [
    "arg0", "arg1", "arg2", "arg3", "arg4", "arg5", "arg6", "arg7", "arg8", "arg9",
];

/// Return params as a positional array (operator testing RPC).
///
/// AuthServiceProxy mixed: `{args: [0, 1], arg3: 3}` → `[0, 1, null, 3]`.
/// Named-only `arg9` sizes the array to 10 with null holes.
pub fn echo(params: &RpcParams) -> Result<Value, Value> {
    const ECHO_ALLOWED: [&str; 11] = [
        "args", "arg0", "arg1", "arg2", "arg3", "arg4", "arg5", "arg6", "arg7", "arg8", "arg9",
    ];
    params.reject_unknown(&ECHO_ALLOWED)?;

    let mut pos = params.pos.clone();
    if let Some(m) = &params.named {
        if let Some(v) = m.get("args") {
            let arr = v.as_array().ok_or_else(|| {
                rpc_error(
                    ERR_TYPE_ERROR,
                    format!(
                        "JSON value of type {} is not of expected type array",
                        json_type_name(v)
                    ),
                )
            })?;
            pos = arr.clone();
        }
        for (i, name) in ECHO_NAMES.iter().enumerate() {
            if m.contains_key(*name) && i < pos.len() {
                return Err(rpc_error(
                    ERR_INVALID_PARAMETER,
                    format!(
                        "Parameter {name} specified twice both as positional and named argument"
                    ),
                ));
            }
        }
    }

    let mut max_idx: Option<usize> = if pos.is_empty() {
        None
    } else {
        Some(pos.len() - 1)
    };
    if let Some(m) = &params.named {
        for (i, name) in ECHO_NAMES.iter().enumerate() {
            if m.contains_key(*name) {
                max_idx = Some(max_idx.map(|cur| cur.max(i)).unwrap_or(i));
            }
        }
    }
    let Some(max) = max_idx else {
        return Ok(json!([]));
    };
    let mut out = vec![Value::Null; max + 1];
    for (i, v) in pos.iter().enumerate() {
        out[i] = v.clone();
    }
    if let Some(m) = &params.named {
        for (i, name) in ECHO_NAMES.iter().enumerate() {
            if let Some(v) = m.get(*name) {
                out[i] = v.clone();
            }
        }
    }
    Ok(Value::Array(out))
}

#[doc(hidden)]
pub const METHOD_LIST: &[&str] = &[
    "help",
    "echo",
    "echojson",
    "getrpcinfo",
    "logging",
    "uptime",
    "stop",
    "getblockchaininfo",
    "listseqsigwitpins",
    "unpinseqsigwit",
    "getblockcount",
    "getbestblockhash",
    "getblockhash",
    "getblockheader",
    "getblock",
    "getblockstats",
    "getdifficulty",
    "getnetworkinfo",
    "getconnectioncount",
    "getnettotals",
    "getpeerinfo",
    "ping",
    "addnode",
    "disconnectnode",
    "setban",
    "listbanned",
    "clearbanned",
    "addconnection",
    "addpeeraddress",
    "getnodeaddresses",
    "getmempoolinfo",
    "getrawmempool",
    "getmempoolentry",
    "getrawtransaction",
    "decoderawtransaction",
    "decodescript",
    "validateaddress",
    "sendrawtransaction",
    "testmempoolaccept",
    "estimatesmartfee",
    "estimaterawfee",
    "generatetoaddress",
    "generatetodescriptor",
    "generateblock",
    "generate",
    "getblockfilter",
    "gettxout",
    "gettxoutsetinfo",
    "getindexinfo",
    "getchaintips",
    "getdeploymentinfo",
    "waitforblock",
    "waitforblockheight",
    "waitfornewblock",
    "getblocktemplate",
    "getmininginfo",
    "getnetworkhashps",
    "prioritisetransaction",
    "getprioritisedtransactions",
    "savemempool",
    "importmempool",
    "getmempoolcluster",
    "getmempoolancestors",
    "getmempooldescendants",
    "getmempoolfeeratediagram",
    "submitpackage",
    "gettxspendingprevout",
    "submitblock",
    "submitheader",
    "setmocktime",
    "mockscheduler",
    "invalidateblock",
    "reconsiderblock",
    "preciousblock",
];

#[doc(hidden)]
pub const NAMED_HELP: &[(&str, &str)] = &[
    (
        "estimatesmartfee",
        "estimatesmartfee conf_target (estimate_mode options)\n\
         Returns this node's 10-minute inclusion frontier feerate (BTC/kvB), \
         not Core historical multi-horizon. `options.fee_rate_estimator` and \
         `options.verbosity` are checked and do not change the feerate. \
         See docs/mempool-fee-estimation.md.",
    ),
    (
        "estimaterawfee",
        "estimaterawfee conf_target (threshold)\n\
         Regtest/harness surface matching Core's RPC name. Returns this node's \
         10-minute inclusion frontier, as estimatesmartfee does, except that \
         target 1 keeps the 1-block quote and `blocks` 1 (estimatesmartfee \
         answers target 1 as 2 until mempool flow is warm).",
    ),
    (
        "getblockchaininfo",
        "getblockchaininfo\nReturns tip height, chain name, and IBD flag.\n\
         initialblockdownload is relay-inhibited after densify (min-chain-work +\n\
         max-tip-age), not still catching up. chainwork is summed header work\n\
         (regtest 2/block). size_on_disk is a walk of store file lengths (plus\n\
         the cold store when split). verificationprogress is blocks/headers (1.0 when\n\
         headers is 0). seqsigwit_keep_heights is the configured keep depth.\n\
         seqsigwit_pins is how many heights are pinned.",
    ),
    (
        "listseqsigwitpins",
        "listseqsigwitpins\n\
         Block hashes with a seqsigwit pin, in height order.",
    ),
    (
        "unpinseqsigwit",
        "unpinseqsigwit blockhash\n\
         Drop a seqsigwit pin. blockhash is a 64-character block hash or a\n\
         decimal height. A missing pin is an error.",
    ),
    (
        "getblockstats",
        "getblockstats hash_or_height ( stats )\n\
         Fee / UTXO / weight statistics from stamped txstat rows (reconstruct fallback).",
    ),
    (
        "generatetoaddress",
        "generatetoaddress nblocks address (maxtries)\n\
         Regtest harness only. Mines nblocks paying address via the P2P accept path.",
    ),
    (
        "generateblock",
        "generateblock output transactions (submit)\n\
         Regtest harness only. One block paying output (address or hex script). \
         submit=false returns {hash,hex} without connecting the block.",
    ),
    (
        "generate",
        "generate\n\nhas been replaced by the -generate cli option. Refer to -help for more information.\n",
    ),
    (
        "mockscheduler",
        "mockscheduler delta_seconds\n\
         Regtest harness only. Advance the scheduler; rebroadcast unbroadcast txs.",
    ),
    (
        "generatetodescriptor",
        "generatetodescriptor nblocks descriptor (maxtries)\n\
         Regtest harness only. raw(HEX), addr(ADDRESS), or a bare address.",
    ),
    (
        "getblockfilter",
        "getblockfilter blockhash (filtertype)\n\
         BIP158 basic filter when --block-filter-index has reached the tip.",
    ),
    (
        "decoderawtransaction",
        "decoderawtransaction hexstring (iswitness)\n\
         Decode a serialized transaction. iswitness=false refuses the BIP141 marker. \
         asm is Core ScriptToAsmStr; scriptSig signatures carry their sighash name.",
    ),
    (
        "decodescript",
        "decodescript hexstring\n\
         asm, desc, type, address when standard, and Core's p2sh and segwit \
         wraps. segwit.desc infers wsh(multi(...)), not other miniscript.",
    ),
    (
        "validateaddress",
        "validateaddress address\n\
         Happy path: isvalid, scriptPubKey, isscript, iswitness. Invalid is \
         {isvalid:false} only (no error_locations).",
    ),
    (
        "gettxout",
        "gettxout txid n (include_mempool)\n\
         Connected Class A + mempool. Default include_mempool hides an out spent by a live mempool tx, confirmed or not.",
    ),
    (
        "gettxoutsetinfo",
        "gettxoutsetinfo (hash_type hash_or_height use_index)\n\
         Spendable best-chain outputs. hash_type is muhash (default) or none; \
         hash_serialized_3 is rejected. With none the result has no muhash. \
         hash_or_height is a best-chain height or block hash; omit it for the \
         tip. This node has no coinstats index, so the call reads spend \
         membership, then txout/txid windows covering the creates that still \
         have an unspent output (a spent create between live records is \
         inside the window), and can still be expensive. use_index is \
         ignored. disk_size is omitted.",
    ),
    (
        "sendrawtransaction",
        "sendrawtransaction hexstring (maxfeerate) (maxburnamount)\n\
         RPC submit only. Default maxfeerate 0.10 BTC/kvB (0 unlimited; >=1 BTC/kvB is a parameter error). \
         A pre-0.19 boolean allowhighfees there: true is unlimited, false the default. \
         Default maxburnamount 0. P2P relay is not capped.",
    ),
    (
        "getchaintips",
        "getchaintips — active + held/archive side tips + headers-only.",
    ),
    (
        "getdeploymentinfo",
        "getdeploymentinfo (blockhash)\nBuried and BIP9 deployments from ChainParams, at any stored block.",
    ),
    (
        "getblocktemplate",
        "getblocktemplate (template_request)\n\
         All networks. Template from select_block_template; proposal validates \
         without connecting. rules must include segwit (and signet on signet). \
         longpollid waits for a new tip or mempool/priority change. version \
         follows the regtest testdummy deployment (bit 28).",
    ),
    (
        "getmininginfo",
        "getmininginfo\nTip height and hash, difficulty, next block bits, pooledtx, blockmintxfee (BTC/kvB). All networks.",
    ),
    (
        "getnetworkhashps",
        "getnetworkhashps (nblocks) (height)\n\
         Estimated hashes per second from chainwork delta over the lookup \
         window (min/max header time). nblocks<=0 uses the difficulty \
         retarget length. See docs/rpc.md.",
    ),
    (
        "prioritisetransaction",
        "prioritisetransaction txid (dummy) fee_delta\nLocal mining fee delta (sat). dummy must be 0 or null.",
    ),
    (
        "getprioritisedtransactions",
        "getprioritisedtransactions\nMap of txid → fee_delta / in_mempool / modified_fee.",
    ),
    (
        "submitblock",
        "submitblock hexdata (dummy)\n\
         All networks. Same receive path as a P2P block.",
    ),
    (
        "submitheader",
        "submitheader hexdata\n\
         All networks. Persist a header via the P2P header path (`ensure_header`).",
    ),
    (
        "getpeerinfo",
        "getpeerinfo\n\
         Returns data about each connected network node as a json array of objects.\n\
         Valid networks: (ipv4, ipv6, onion, i2p, cjdns, not_publicly_routable)",
    ),
    (
        "setban",
        "setban subnet command ( bantime absolute )\n\
         Ban or unban an IPv4/IPv6 address or subnet, or an onion / I2P identity.\n\
         command is \"add\" or \"remove\". bantime is seconds from now (default\n\
         86400; 0 or negative is the default), or a unix time when absolute is true. Adding\n\
         a ban disconnects matching sessions and refuses new ones until it\n\
         expires or is removed. A prefix wider than /8 (IPv4) or /16 (IPv6)\n\
         is refused. Manual bans persist in {datadir}/banlist.json.",
    ),
    (
        "listbanned",
        "listbanned\n\
         List the manual bans: address, ban_created, banned_until,\n\
         ban_duration, and time_remaining for each entry. Automatic\n\
         discouragement for misbehavior is not listed.",
    ),
    (
        "clearbanned",
        "clearbanned\n\
         Drop every manual ban. Automatic discouragement is not affected.",
    ),
    (
        "getorphantxs",
        "getorphantxs ( verbosity )\n\
         Shows transactions in the tx orphanage.\n\
         EXPERIMENTAL warning: this call may be changed in future releases.",
    ),
    (
        "logging",
        "logging ( [\"include_category\",...] [\"exclude_category\",...] )\n\
         With no arguments, returns each debug category and whether it is on. \
         include turns categories on, then exclude turns them off; a name in \
         both ends up off. \"all\", \"1\", or \"\" is every category. \
         An unknown name is an error and changes nothing. A category \
         gates DEBUG lines; TRACE lines also need --log-level trace. INFO and \
         above are not gated. Process-local: a restart starts from --log-level \
         (debug or trace: all on; otherwise all off).\n\
         Categories: \"api\" (per-call api: lines, TRACE), \"electrum\", \"i2p\", \
         \"ibd\", \"mempool\", \"node\", \"p2p\", \"query\", \"store\", \"sv2\", \
         \"tip\", \"tor\", \"txrelay\".",
    ),
    (
        "help",
        "help\nhelp ( \"command\" ) — list methods or describe one.",
    ),
    (
        "echo",
        "echo\necho ( arg0 ... arg9 ) — return arguments as a positional array.",
    ),
    (
        "echojson",
        "echojson\nechojson ( arg0 ... arg9 ) — return arguments as a positional array.",
    ),
];

pub fn method_help(m: &str) -> String {
    for (name, text) in NAMED_HELP {
        if *name == m {
            return (*text).into();
        }
    }
    if METHOD_LIST.contains(&m) {
        format!("{m} — see docs/rpc.md")
    } else {
        format!("unknown method {m}")
    }
}

pub fn getrpcinfo(ctx: &RpcContext) -> Value {
    let active = ctx
        .active
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .snapshot()
        .into_iter()
        .map(|(method, start)| {
            json!({
                "method": method,
                "duration": start.elapsed().as_micros() as u64,
            })
        })
        .collect::<Vec<_>>();
    json!({
        "active_commands": active,
        "logpath": ctx.logpath,
        "uptime": ctx.uptime_secs(),
        "methods": METHOD_LIST,
    })
}

pub fn chain_name(n: Network) -> &'static str {
    match n {
        Network::Mainnet => "main",
        Network::Testnet => "test",
        Network::Signet => "signet",
        Network::Testnet4 => "testnet4",
        Network::Testnet5 => "testnet5",
        Network::Regtest => "regtest",
    }
}

pub fn json_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}
