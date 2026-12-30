//! Line-delimited JSON-RPC Electrum server (TCP).
//!
//! Confirmed history from the store; unconfirmed + broadcast via optional
//! [`MempoolHub`] (libre-relay-class).

use bitcoin::consensus::Encodable;
use bitcoin::hashes::Hash;
use rbitcoin_consensus::ChainParams;
use rbitcoin_net::RequestMeter;
use rbitcoin_net::{
    joined_read, joined_read_at, joined_read_once, BlockingRegion, HoldWait, JoinedRead,
    MempoolAnnounce, MempoolHub, PackageAdmitted, PoolOutpoint, ReadRefused, TestAcceptRow,
    TestAcceptVerdict,
};
use rbitcoin_primitives::{Fk, Height};

use rbitcoin_query::{ApiSurface, ChainView, ChainViewKind, HistoryFilter, Query, ShJoinSlot};
use rbitcoin_store::StoreError;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{broadcast, Notify, Semaphore};
use tokio::task::JoinHandle;

#[doc(hidden)]
pub const PROTOCOL_MIN: &str = "1.4";
#[doc(hidden)]
pub const PROTOCOL_MAX: &str = "1.6";
// Older as-of clients negotiate this; a trailing `asof:<blockhash>` needs no
// dialect. Not a dotted-int; `protocol_max` stays 1.6.
#[doc(hidden)]
pub const PROTOCOL_ASOF: &str = "1.4.2-asof";
/// First `server.version` element, read by wallets that branch on it.
/// Sparrow sends JSON-RPC batches when the lowercased string contains
/// `electrumx`. BlueWallet stops batching only when it starts with
/// `electrs`, so it keeps batching. Cake Wallet `getNodeIsElectrs()` probes
/// `blockchain.tweaks.subscribe [0, 1, false]` when it contains `electrs`.
#[doc(hidden)]
pub const SERVER_VERSION: &str =
    concat!("rbitcoin-electrs ", env!("CARGO_PKG_VERSION"), " electrumx");

/// Whether the top-level array in `line` has more than `max` items. Each
/// item is skipped with [`serde::de::IgnoredAny`], so nothing is built, and
/// the walk stops at item `max + 1`. Items are counted as they complete, so
/// a line cut off after item `max + 1` is too large, not a parse error; one
/// that fails earlier answers `false` and fails the full parse.
fn batch_exceeds(line: &str, max: usize) -> bool {
    use serde::de::{Deserializer as _, IgnoredAny, SeqAccess, Visitor};
    struct Count<'a> {
        max: usize,
        over: &'a std::cell::Cell<bool>,
    }
    impl<'de> Visitor<'de> for Count<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON-RPC batch")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
            let mut n = 0usize;
            while seq.next_element::<IgnoredAny>()?.is_some() {
                n += 1;
                if n > self.max {
                    self.over.set(true);
                    // Stop here; the rest of the line is never read.
                    return Err(serde::de::Error::custom("batch too large"));
                }
            }
            Ok(())
        }
    }
    let over = std::cell::Cell::new(false);
    let mut de = serde_json::Deserializer::from_str(line);
    let _ = de.deserialize_seq(Count { max, over: &over });
    over.get()
}

/// One request line, parsed.
#[doc(hidden)]
#[derive(Debug)]
pub enum RequestLine {
    Value(Value),
    /// A batch of more than [`MAX_BATCH_ITEMS`] items, refused before any
    /// item is parsed into a [`Value`].
    BatchTooLarge,
    Invalid,
}

/// One JSON-RPC request line. Must not panic on any input.
#[doc(hidden)]
pub fn parse_electrum_request_line(line: &str) -> RequestLine {
    if line.trim_start().starts_with('[') && batch_exceeds(line, MAX_BATCH_ITEMS) {
        return RequestLine::BatchTooLarge;
    }
    match serde_json::from_str(line) {
        Ok(v) => RequestLine::Value(v),
        Err(_) => RequestLine::Invalid,
    }
}

/// Electrum JSON-RPC requests: the `tip: perf` window and the `/metrics` totals.
#[doc(hidden)]
pub static METER: RequestMeter = RequestMeter::new();

/// Electrum request meters since the previous sample: `(count, sum_us, max_us)`.
/// Running totals are untouched ([`perf_totals`]).
pub fn sample_reset_perf() -> (u64, u64, u64) {
    METER.take_window()
}

/// Running Electrum totals for `/metrics`: `(requests, sum_us)`.
pub fn perf_totals() -> (u64, u64) {
    METER.totals()
}

#[doc(hidden)]
pub fn meter_dispatch_wall(us: u64) {
    METER.note(us);
}

/// Max simultaneous query-surface clients (Electrum / Esplora).
pub const DEFAULT_MAX_CONNECTIONS: usize = 256;
/// Max simultaneous connections one source address may hold (IPv4 `/32`,
/// IPv6 `/64`) by default. Fulcrum's `max_clients_per_ip` is 12.
pub const DEFAULT_MAX_CONNECTIONS_PER_SOURCE: usize = 16;
/// Max request payload bytes (Electrum: one JSON-RPC line incl. `\n`; Esplora: body).
pub const DEFAULT_MAX_LINE_BYTES: usize = 1_048_576;
/// Max requests in one JSON-RPC batch line: the work one line can queue on
/// a connection. Reply RAM is bounded separately by writing the reply one
/// slot at a time. Fulcrum's default `max_batch`; Sparrow pages at 100.
#[doc(hidden)]
pub const MAX_BATCH_ITEMS: usize = 345;
/// Alias for shared docs / Esplora body cap ([`DEFAULT_MAX_LINE_BYTES`]).
pub const DEFAULT_MAX_REQUEST_BYTES: usize = DEFAULT_MAX_LINE_BYTES;
/// Max scripthash subscriptions per Electrum connection (notify fan-out).
///
/// A desktop wallet subscribes every receive and change address up to its gap
/// limit, so 1,000 cut off ordinary Sparrow wallets mid-sync. Each sub costs a
/// key plus a last-sent status (~170 B; ~0.45 GB worst case at 256 connections
/// x 10,000) and, per new block, one posting-list check against that block's
/// shared touch set. A reorg or a tick gap > 32 restatuses every sub in full.
/// Operators can raise it (`--electrum-max-subs`).
pub const DEFAULT_MAX_SCRIPTHASH_SUBS: usize = 10_000;
/// Default cap on `blockchain.silentpayments.subscribe` addresses per
/// connection. Each address scans every new block with its own key, and
/// each subscribe may scan the whole chain, so this is far below the
/// scripthash cap. Frigate's default is 100. Operators can raise it
/// (`--electrum-max-sp-subs`).
pub const DEFAULT_MAX_SP_SUBS: usize = 16;
/// Silent-payment history scans the process runs at once, across every
/// connection. The per-connection cap alone leaves connections x addresses.
/// A subscribe on a connection running fewer than
/// [`MAX_SP_SCANS_PER_CONN`] scans is refused past this until a scan ends;
/// one at that cap waits for its connection's next slot. Not a knob.
pub const DEFAULT_MAX_SP_SCANS: usize = 32;
/// History scans one connection runs at once, as many as the scans' shared
/// store-read turns ([`crate::silent_scan::SP_SCAN_PERMITS`]). Its other
/// subscribes wait and take the slot a finished scan of the connection
/// hands on, so a few connections cannot hold every slot of
/// [`DEFAULT_MAX_SP_SCANS`].
pub const MAX_SP_SCANS_PER_CONN: usize = crate::silent_scan::SP_SCAN_PERMITS;
/// Idle read timeout — disconnect quiet clients (DoS of FD/tasks). Also
/// Electrum's write stall bound ([`ElectrumConfig::write_stall`]).
pub const DEFAULT_IDLE_TIMEOUT_SECS: u64 = 120;
/// Electrum's read idle window: a connection that sends no request for this
/// long is closed. Wallets that subscribe and wait, or ping every few
/// minutes, stay connected. ElectrumX closes at 600 s.
pub const DEFAULT_ELECTRUM_IDLE_TIMEOUT_SECS: u64 = 600;
/// Largest `--electrum-idle-timeout`.
pub const MAX_ELECTRUM_IDLE_TIMEOUT_SECS: u64 = 86_400;
/// Max raw tx hex chars for `transaction.broadcast` (~4 MiB wire → 8 MiB hex).
pub const DEFAULT_MAX_BROADCAST_HEX: usize = 8_388_608;
const RAW_TX_NOT_FOUND: &str =
    "No such mempool or blockchain transaction. Use gettransaction for wallet transactions.";

/// Shared application DoS bounds for internet-facing query surfaces.
///
/// Defaults are sized for a **public bind behind a TLS reverse proxy** (or a
/// private LAN bind). The node always enforces these limits — binding only on
/// localhost is **not** required for safety. TLS, rate limiting at the edge,
/// and auth remain operator / proxy concerns.
///
/// Electrum uses this today; Esplora (HTTP) reuses the same type for connection
/// / body / idle caps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServeLimits {
    /// Max concurrent clients (TCP accept or HTTP).
    pub max_connections: usize,
    /// Max concurrent clients one source address (IPv4 `/32`, IPv6 `/64`)
    /// may hold; `0` disables the per-source cap.
    pub max_connections_per_source: usize,
    /// Loopback peers are exempt from the per-source cap.
    pub exempt_loopback: bool,
    /// Peer addresses exempt from the per-source cap (a reverse proxy).
    pub trusted_proxies: Vec<IpAddr>,
    /// Max request payload (Electrum line or HTTP body), bytes.
    pub max_request_bytes: usize,
    /// Disconnect if no complete request within this duration.
    pub idle_timeout: Duration,
}

impl Default for ServeLimits {
    fn default() -> Self {
        Self::for_public_proxy()
    }
}

impl ServeLimits {
    /// Defaults suitable when the listen address is reachable from untrusted
    /// clients **behind** TLS termination / a reverse proxy.
    pub fn for_public_proxy() -> Self {
        Self {
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_connections_per_source: DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
            exempt_loopback: true,
            trusted_proxies: Vec::new(),
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            idle_timeout: Duration::from_secs(DEFAULT_IDLE_TIMEOUT_SECS),
        }
    }

    /// Whether `ip` counts against [`Self::max_connections_per_source`].
    pub fn source_capped(&self, ip: IpAddr) -> bool {
        if self.max_connections_per_source == 0 {
            return false;
        }
        let ip = ip.to_canonical();
        if ip.is_loopback() && self.exempt_loopback {
            return false;
        }
        !self
            .trusted_proxies
            .iter()
            .any(|trusted| trusted.to_canonical() == ip)
    }
}

#[derive(Clone, Debug)]
pub struct ElectrumConfig {
    pub listen: SocketAddr,
    pub banner: String,
    pub donation_address: String,
    /// Genesis hash (display order hex) for features.
    pub genesis_hash_hex: String,
    /// Connection and request bounds. `idle_timeout` is the read idle
    /// window ([`DEFAULT_ELECTRUM_IDLE_TIMEOUT_SECS`]).
    pub limits: ServeLimits,
    /// How long one write may stall on a client that stops reading.
    pub write_stall: Duration,
    /// Max `blockchain.scripthash.subscribe` entries per connection.
    pub max_scripthash_subs: usize,
    /// Silent-payment addresses one connection may subscribe (>= 1).
    pub max_sp_subs: usize,
    /// One permit per running silent-payment history scan
    /// ([`DEFAULT_MAX_SP_SCANS`]). Clones of the config share it, so it is
    /// one bound for every listener.
    pub sp_scan_slots: Arc<Semaphore>,
    /// Heights one history scan step reads. Tests shorten it.
    #[doc(hidden)]
    pub sp_scan_chunk: u32,
    /// Max hex length accepted by `blockchain.transaction.broadcast`.
    pub max_broadcast_hex: usize,
    /// Omit served P2TR outs with `value <=` this (sats). `0` serves all.
    /// Default [`crate::tweaks::DEFAULT_TWEAKS_MIN_DUST`].
    pub tweaks_min_dust: u64,
    /// Tor v3 hostname + TCP port for `server.features.hosts` (empty until set).
    pub onion_tcp: Arc<OnceLock<(String, u16)>>,
    /// Read-only batch items one connection may have in flight
    /// ([`batch_window`]). The node sets it from its blocking pool.
    pub batch_window: usize,
    /// `Some` is [`LISTEN_OFF`], [`LISTEN_UP`], or [`LISTEN_DOWN`]. The accept
    /// task writes it. `None` leaves the caller's flag alone.
    pub listen_state: Option<Arc<AtomicU8>>,
}

/// Electrum accept task has not been started.
pub const LISTEN_OFF: u8 = 0;
/// Electrum accept loop is running.
pub const LISTEN_UP: u8 = 1;
/// Electrum accept loop stopped without a shutdown request.
pub const LISTEN_DOWN: u8 = 2;

impl ElectrumConfig {
    pub fn for_params(listen: SocketAddr, params: &ChainParams) -> Self {
        let genesis = params.genesis_hash.to_byte_array();
        Self {
            listen,
            banner: "rbitcoin electrum — libre-relay-class (0.1 sat/vB, no dust ban, full RBF)"
                .into(),
            donation_address: String::new(),
            genesis_hash_hex: rbitcoin_primitives::display_hash_hex(genesis),
            limits: ServeLimits {
                idle_timeout: Duration::from_secs(DEFAULT_ELECTRUM_IDLE_TIMEOUT_SECS),
                ..ServeLimits::for_public_proxy()
            },
            write_stall: Duration::from_secs(DEFAULT_IDLE_TIMEOUT_SECS),
            max_scripthash_subs: DEFAULT_MAX_SCRIPTHASH_SUBS,
            max_sp_subs: DEFAULT_MAX_SP_SUBS,
            sp_scan_slots: Arc::new(Semaphore::new(DEFAULT_MAX_SP_SCANS)),
            sp_scan_chunk: crate::silent_scan::SP_SCAN_CHUNK,
            max_broadcast_hex: DEFAULT_MAX_BROADCAST_HEX,
            tweaks_min_dust: crate::tweaks::DEFAULT_TWEAKS_MIN_DUST,
            onion_tcp: Arc::new(OnceLock::new()),
            batch_window: batch_window(MIN_BLOCKING_POOL),
            listen_state: None,
        }
    }

    /// Max concurrent Electrum clients ([`ServeLimits::max_connections`]).
    pub fn max_connections(&self) -> usize {
        self.limits.max_connections
    }

    /// Max JSON-RPC request line bytes ([`ServeLimits::max_request_bytes`]).
    pub fn max_line_bytes(&self) -> usize {
        self.limits.max_request_bytes
    }

    /// Idle read timeout ([`ServeLimits::idle_timeout`]).
    pub fn idle_timeout(&self) -> Duration {
        self.limits.idle_timeout
    }
}

/// Stop bit for the accept loop and each client. `store(true)` wakes waiters.
pub struct ElectrumStop {
    flag: AtomicBool,
    wake: Notify,
}

impl ElectrumStop {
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

pub struct ElectrumHandle {
    pub local_addr: SocketAddr,
    pub shutdown: Arc<ElectrumStop>,
    pub tasks: Vec<JoinHandle<()>>,
    pub clients: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl ElectrumHandle {
    pub async fn shutdown(mut self) {
        self.shutdown.store(true);
        // The accept task owns the listener. Await it so the port is closed
        // when this returns, not when a worker next runs the abort.
        for t in self.tasks.drain(..) {
            t.abort();
            let _ = t.await;
        }
        // Client tasks do not observe the accept-loop flag; abort so SIGINT
        // is not blocked behind a scripthash history / mempool restatus.
        let mut clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
        for t in clients.drain(..) {
            t.abort();
        }
    }
}

/// Log the end of one connection. A client causes any socket error by closing
/// or resetting, so those log at DEBUG. A task this side spawned that panicked
/// or was cancelled logs at WARN.
#[doc(hidden)]
pub fn log_disconnect(peer: SocketAddr, how: &std::io::Result<()>) {
    match how {
        Ok(()) => rbitcoin_log::debug!(Electrum, "disconnect {peer}"),
        Err(e) if rbitcoin_net::is_join_error(e) => {
            rbitcoin_log::warn!("electrum: disconnect {peer} (dispatch join: {e})")
        }
        Err(e) => rbitcoin_log::debug!(Electrum, "disconnect {peer} ({e})"),
    }
}

/// Tip notification for header subscriptions.
#[derive(Clone, Debug)]
pub struct TipNotify {
    pub height: u32,
    pub header_hex: String,
    /// Set when this tip replaced a previous prefix (reorg / same-height).
    /// Subscribe restatuses every watched scripthash, not only the new block.
    pub reorg_from_height: Option<u32>,
}

/// Start Electrum **plain TCP** listener.
///
/// `mempool` enables broadcast, unconfirmed history/balance, fee estimates, and
/// `transaction.get` fallback. Without it, confirmed-only behaviour remains.
///
/// TLS is intentionally not built in — terminate TLS at nginx/caddy/haproxy
/// (or similar) and proxy to this TCP port. Safe for internet-facing deployment
/// **only with app [`ServeLimits`] always on** plus edge TLS/limits; do not treat
/// “localhost-only bind” as the sole safety model.
///
/// **DoS limits:** [`ElectrumConfig::limits`] ([`ServeLimits`]) plus
/// scripthash-sub and broadcast-hex caps on [`ElectrumConfig`].
pub async fn run_electrum(
    config: ElectrumConfig,
    query: Arc<Query>,
    params: ChainParams,
    tip_tx: broadcast::Sender<TipNotify>,
    mempool: Option<Arc<MempoolHub>>,
) -> Result<ElectrumHandle, std::io::Error> {
    let listener = rbitcoin_net::listen::bind_tcp(config.listen)?;
    let local_addr = listener.local_addr()?;
    let shutdown = ElectrumStop::new(false);
    let shutdown_c = Arc::clone(&shutdown);
    let max_conn = config.max_connections().max(1);
    let conn_sem = Arc::new(Semaphore::new(max_conn));
    let source_shares: Arc<Mutex<HashMap<u128, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    let config = Arc::new(config);
    let params = Arc::new(params);
    let clients: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
    let clients_c = clients.clone();

    let listen_state = config.listen_state.clone();
    let task = tokio::spawn(async move {
        struct ListenMark {
            state: Option<Arc<AtomicU8>>,
            stop: Arc<ElectrumStop>,
        }
        impl Drop for ListenMark {
            fn drop(&mut self) {
                let Some(state) = &self.state else {
                    return;
                };
                let next = if self.stop.load() {
                    LISTEN_OFF
                } else {
                    LISTEN_DOWN
                };
                state.store(next, Ordering::SeqCst);
            }
        }
        if let Some(state) = &listen_state {
            state.store(LISTEN_UP, Ordering::SeqCst);
        }
        let _mark = ListenMark {
            state: listen_state,
            stop: Arc::clone(&shutdown_c),
        };
        loop {
            let wake = shutdown_c.notified();
            if shutdown_c.load() {
                break;
            }
            tokio::select! {
                biased;
                _ = wake => break,
                accept = listener.accept() => {
            match accept {
                Ok((stream, peer)) => {
                    if !rbitcoin_net::listen::listener_fd_room() {
                        rbitcoin_log::warn_repeated(
                            rbitcoin_log::RepeatedInfo::DescriptorReserve,
                            format_args!("electrum: reject {peer} (descriptor reserve)"),
                        );
                        drop(stream);
                        continue;
                    }
                    let Ok(permit) = conn_sem.clone().try_acquire_owned() else {
                        rbitcoin_log::warn_repeated(
                            rbitcoin_log::RepeatedInfo::ElectrumAtMaxConnections,
                            format_args!(
                                "electrum: reject {peer} (at max_connections={max_conn})"
                            ),
                        );
                        drop(stream);
                        continue;
                    };
                    let per_source = config.limits.max_connections_per_source;
                    let source_share = if config.limits.source_capped(peer.ip()) {
                        match rbitcoin_net::SourceShare::take(&source_shares, peer.ip(), per_source) {
                            Some(share) => Some(share),
                            None => {
                                rbitcoin_log::warn_repeated(
                                    rbitcoin_log::RepeatedInfo::ElectrumAtMaxConnections,
                                    format_args!(
                                        "electrum: reject {peer} (source at {per_source} connections)"
                                    ),
                                );
                                drop(stream);
                                continue;
                            }
                        }
                    } else {
                        None
                    };
                    rbitcoin_log::debug!(Electrum, "connect {peer}");
                    // Replies, batch slots included, are small writes the
                    // client waits on whole; Nagle would hold them for an ACK.
                    if let Err(e) = stream.set_nodelay(true) {
                        rbitcoin_log::warn!("electrum: {peer} set_nodelay: {e}");
                    }
                    let q = query.clone();
                    let cfg = config.clone();
                    let p = params.clone();
                    let tip_rx = tip_tx.subscribe();
                    let mp = mempool.clone();
                    let stop = shutdown_c.clone();
                    let h = tokio::spawn(async move {
                        let _connection_slot = permit;
                        let _source_share = source_share;
                        let how = handle_client(stream, peer, q, cfg, p, tip_rx, mp, stop).await;
                        log_disconnect(peer, &how);
                    });
                    let mut g = clients_c.lock().unwrap_or_else(|e| e.into_inner());
                    g.retain(|t| !t.is_finished());
                    g.push(h);
                }
                Err(e) => {
                    if rbitcoin_net::service::accept_error_ends_listen(&e) {
                        rbitcoin_log::warn!("electrum: accept ended: {e}");
                        break;
                    }
                    rbitcoin_log::warn!("electrum: accept retry: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
                }
            }
        }
    });

    Ok(ElectrumHandle {
        local_addr,
        shutdown,
        tasks: vec![task],
        clients,
    })
}

/// Lines a tweaks stream holds before it stops reading.
const MAX_HELD_LINES: usize = 1024;

/// A connection's request lines, each capped at `max_bytes` (prevents OOM
/// without a newline). The bytes of a line read so far live here, not in
/// the [`LineReader::read_line`] future, so a `select!` that drops that
/// future mid-line loses nothing.
#[doc(hidden)]
pub struct LineReader<R> {
    inner: BufReader<R>,
    partial: Vec<u8>,
    /// Lines read while a tweaks stream ran, for [`Self::read_line`].
    held: VecDeque<String>,
    held_bytes: usize,
    max_bytes: usize,
}

impl<R: AsyncRead + Unpin> LineReader<R> {
    pub fn new(inner: R, max_bytes: usize) -> Self {
        Self {
            inner: BufReader::new(inner),
            partial: Vec::new(),
            held: VecDeque::new(),
            held_bytes: 0,
            max_bytes: max_bytes.max(1),
        }
    }

    /// Keep `line` for [`Self::read_line`], after those already held.
    fn hold(&mut self, line: String) {
        self.held_bytes += line.len();
        self.held.push_back(line);
    }

    /// Whether another line may be held: at most [`MAX_HELD_LINES`], and no
    /// more bytes than two full lines.
    fn has_hold_room(&self) -> bool {
        self.held.len() < MAX_HELD_LINES && self.held_bytes < self.max_bytes
    }

    /// The oldest held line, else the next one from the socket. Cancel safe.
    pub async fn read_line(&mut self) -> Result<Option<String>, std::io::Error> {
        if let Some(line) = self.held.pop_front() {
            self.held_bytes -= line.len();
            return Ok(Some(line));
        }
        self.read_socket_line().await
    }

    /// The next `\n`-terminated line without its line ending, or the
    /// unterminated tail at EOF. Cancel safe.
    async fn read_socket_line(&mut self) -> Result<Option<String>, std::io::Error> {
        loop {
            let available = self.inner.fill_buf().await?;
            if available.is_empty() {
                if self.partial.is_empty() {
                    return Ok(None);
                }
                let line = std::mem::take(&mut self.partial);
                return Ok(Some(String::from_utf8_lossy(&line).into_owned()));
            }
            let (take, done) = match available.iter().position(|&b| b == b'\n') {
                Some(pos) => (pos + 1, true),
                None => (available.len(), false),
            };
            if self.partial.len().saturating_add(take) > self.max_bytes {
                self.inner.consume(take);
                self.partial.clear();
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "electrum request line too long",
                ));
            }
            self.partial.extend_from_slice(&available[..take]);
            self.inner.consume(take);
            if done {
                let mut line = std::mem::take(&mut self.partial);
                while line.last() == Some(&b'\n') || line.last() == Some(&b'\r') {
                    line.pop();
                }
                return Ok(Some(String::from_utf8_lossy(&line).into_owned()));
            }
        }
    }
}

#[doc(hidden)]
pub struct ElectrumConn {
    pub protocol: String,
    pub header_sub: bool,
    /// Subscribed scripthashes, each with the [`pool_side`] its last status
    /// read. A tx can leave the pool, or a pool parent confirm, with no
    /// announce or block that names the script, so each height scanned also
    /// restatuses the scripts whose pool side moved.
    pub sh_subs: HashMap<[u8; 32], String>,
    pub sh_join: Option<Arc<ShJoinSlot>>,
    /// Subscribed outpoints, each with the pool side its last status sent
    /// read. A spender can leave the pool, a rollback put one back, or a
    /// block confirm a pool parent, without an announce for the outpoint, so
    /// each block also restatuses the outpoints whose pool side moved.
    pub outpoint_subs: HashMap<([u8; 32], u32), PoolOutpoint>,
    /// Height the outpoint statuses were last checked at. The next block
    /// restatuses only the outpoints it touches; a gap or a reorg restatuses
    /// all.
    outpoint_tip: Option<u32>,
    /// Height and hash of the last tip event handled, to tell a lagged
    /// channel that lost a reorg from one that lost only blocks.
    last_tip: Option<(u32, [u8; 32])>,
    /// Silent-payment subscriptions whose history has been sent.
    sp_subs: Vec<SpLive>,
    /// History scans of subscribes that have not reached the tip, at most
    /// [`MAX_SP_SCANS_PER_CONN`]. An address is in one of the three lists,
    /// once.
    sp_scans: Vec<SpScanRun>,
    /// Subscribes accepted past [`MAX_SP_SCANS_PER_CONN`], scanned in turn
    /// with the slots this connection's scans hand on.
    sp_waiting: std::collections::VecDeque<crate::silent_scan::SpSub>,
    /// Slots of scans that ended, for the next waiting subscribe.
    sp_spare: Vec<tokio::sync::OwnedSemaphorePermit>,
}

impl ElectrumConn {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            protocol: String::new(),
            header_sub: false,
            sh_subs: HashMap::new(),
            sh_join: None,
            outpoint_subs: HashMap::new(),
            outpoint_tip: None,
            last_tip: None,
            sp_subs: Vec::new(),
            sp_scans: Vec::new(),
            sp_waiting: std::collections::VecDeque::new(),
            sp_spare: Vec::new(),
        }
    }
}

/// Deferred subscription rescans retried on the session tick after a held
/// pool, unavailable index, or failed blocking read.
#[derive(Default)]
struct PendingRescan {
    sh: bool,
    outpoints: bool,
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
#[allow(clippy::cognitive_complexity)] // Electrum session dispatch
pub async fn handle_client<S>(
    stream: S,
    peer: SocketAddr,
    query: Arc<Query>,
    config: Arc<ElectrumConfig>,
    params: Arc<ChainParams>,
    mut tip_rx: broadcast::Receiver<TipNotify>,
    mempool: Option<Arc<MempoolHub>>,
    stop: Arc<ElectrumStop>,
) -> Result<(), std::io::Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (reader, writer) = tokio::io::split(stream);
    let mut reader = LineReader::new(reader, config.max_line_bytes());
    let mut conn = ElectrumConn::new();
    let mut last_sent_status: HashMap<[u8; 32], String> = HashMap::new();
    let notify = Arc::new(Notify::new());
    let mut mempool_rx = mempool.as_ref().map(|m| m.subscribe_announces());
    let mut writer =
        ConnWrite::new(writer, config.write_stall).with_read_idle(config.idle_timeout());
    let mut sh_seen = query.sh_indexed_through_height();
    let mut rescan = PendingRescan::default();
    let mut sh_tick = tokio::time::interval(Duration::from_millis(50));
    sh_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // One idle window per completed request line, and per silent-payments
    // scan step. The scripthash tick, a tip push and a mempool announce each
    // end a pass without serving a request, so a fresh timeout per pass would
    // let any of them hold the slot forever.
    let mut read_deadline: Option<tokio::time::Instant> = None;

    loop {
        start_waiting_sp_scans(&mut conn, &query, &params, config.sp_scan_chunk);
        let read_by =
            *read_deadline.get_or_insert_with(|| tokio::time::Instant::now() + writer.read_idle());
        let stop_wait = stop.notified();
        if stop.load() {
            break;
        }
        tokio::select! {
            biased;
            _ = stop_wait => break,
            tip = tip_rx.recv() => {
                match tip {
                    Ok(t) => {
                        if conn.header_sub {
                            let msg = json!({
                                "jsonrpc": "2.0",
                                "method": "blockchain.headers.subscribe",
                                "params": [{ "hex": t.header_hex, "height": t.height }]
                            });
                            writer.line(msg).await?;
                        }
                        on_tip_notes(&mut writer, &query, &params, &mempool, &mut conn, &mut last_sent_status, &mut rescan.sh, &t).await?;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // A lost event can be a reorg. A tip built from the
                        // store stands in for the events, as a reorg when the
                        // last tip this session handled is gone.
                        let q = Arc::clone(&query);
                        let fork_floor = sp_fork_floor(&conn);
                        let sp_top = sp_scanned_top(&conn);
                        let last = conn.last_tip;
                        let lagged = budgeted_blocking(&query, move || lagged_tip(&q, last, fork_floor, sp_top))
                            .await
                            .ok()
                            .flatten();
                        match lagged {
                            Some(t) => {
                                // The next block restatuses every outpoint.
                                conn.outpoint_tip = None;
                                on_tip_notes(&mut writer, &query, &params, &mempool, &mut conn, &mut last_sent_status, &mut rescan.sh, &t).await?;
                            }
                            None => {
                                rbitcoin_log::warn!(
                                    "electrum: tip events lagged and the tip could not be read; only scripthash statuses are sent again"
                                );
                                conn.outpoint_tip = None;
                                if !conn.sh_subs.is_empty() {
                                    rescan.sh |= !emit_sh_notes(
                                        &mut writer,
                                        &query,
                                        mempool.clone(),
                                        &mut conn.sh_subs,
                                        &mut last_sent_status,
                                        None,
                                    )
                                    .await?;
                                }
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = async {
                if conn.sh_subs.is_empty() && !rescan.outpoints {
                    std::future::pending::<()>().await;
                } else {
                    sh_tick.tick().await;
                }
            } => {
                if rescan.outpoints {
                    rescan.outpoints = !emit_changed_outpoint_notes(
                        &mut writer,
                        &query,
                        mempool.clone(),
                        &mut conn.outpoint_subs,
                    )
                    .await?;
                }
                if conn.sh_subs.is_empty() || sh_tick_blocked(&query, &mut rescan.sh) {
                    continue;
                }
                let now = query.sh_indexed_through_height();
                let scan = match tick_scan(sh_seen, now) {
                    _ if rescan.sh => None,
                    Some(scan) => scan,
                    None => continue,
                };
                // A reorg walks the watermark back before its txs are back in
                // the pool, and may walk it forward again before that. A read
                // inside the hold is dropped and every sub is read again.
                rescan.sh = !emit_sh_notes(
                    &mut writer,
                    &query,
                    mempool.clone(),
                    &mut conn.sh_subs,
                    &mut last_sent_status,
                    scan,
                )
                .await?;
                if !rescan.sh {
                    sh_seen = now;
                }
            }
            ann = next_mempool_announce(&mut mempool_rx) => {
                match ann {
                    Ok(ann) => {
                        if let Some(mp) = &mempool {
                            on_mempool_announce(
                                &mut writer,
                                &query,
                                mp,
                                &mut conn,
                                &mut last_sent_status,
                                &mut rescan,
                                ann,
                            )
                            .await?;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        rbitcoin_log::debug!(
                            Electrum,
                            "{peer} mempool announce lagged ({skipped})"
                        );
                        if let Some(mp) = &mempool {
                            // Resubscribe before reading the pool: `emit_announce`
                            // sends after the pool updates, so earlier accepts are
                            // already visible and dropping the stale tail prevents a
                            // single concurrent accept from triggering `Lagged(1)`.
                            mempool_rx = Some(mp.subscribe_announces());
                            on_mempool_lag(
                                &mut writer,
                                &query,
                                mp,
                                &mut conn,
                                &mut last_sent_status,
                                &mut rescan,
                            )
                            .await?;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => mempool_rx = None,
                }
            }
            line = tokio::time::timeout_at(read_by, reader.read_line()) => {
                let line = match line {
                    Ok(Ok(Some(l))) => l,
                    Ok(Ok(None)) => {
                        return Ok(());
                    }
                    Ok(Err(e)) => {
                        if e.kind() == std::io::ErrorKind::InvalidData {
                            let resp = json!({
                                "jsonrpc":"2.0","id": null,
                                "error": {"code": -32600, "message": "request line too long"}
                            });
                            let _ = writer.line(resp).await;
                            return Err(e);
                        }
                        return Err(e);
                    }
                    Err(_) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "idle timeout",
                        ));
                    }
                };
                if line.trim().is_empty() {
                    continue;
                }
                read_deadline = None;
                let req: Value = match parse_electrum_request_line(&line) {
                    RequestLine::Value(v) => v,
                    RequestLine::BatchTooLarge => {
                        writer.line(invalid_request(Value::Null, "batch too large")).await?;
                        continue;
                    }
                    RequestLine::Invalid => {
                        writer.line(json!({
                            "jsonrpc":"2.0","id":null,
                            "error":{"code":-32700,"message":"parse error"}
                        })).await?;
                        continue;
                    }
                };
                let ctx = RequestCtx {
                    peer,
                    query: &query,
                    config: &config,
                    params: &params,
                    mempool: &mempool,
                };
                let resp = match req {
                    Value::Array(items) => {
                        answer_batch(&ctx, &mut conn, &mut last_sent_status, &mut writer, items)
                        .await?;
                        continue;
                    }
                    req => match request_stream(&req) {
                        Some(stream) => {
                            let id = req.get("id").cloned().unwrap_or(Value::Null);
                            let params_v = req.get("params").cloned().unwrap_or(json!([]));
                            match stream {
                                ElectrumStream::SilentPayments => {
                                    serve_sp_subscribe(
                                        &mut writer,
                                        &query,
                                        &params,
                                        &peer,
                                        id,
                                        &params_v,
                                        &mut conn,
                                        &config,
                                    )
                                    .await?
                                }
                                ElectrumStream::Tweaks => {
                                    serve_tweaks_subscribe(
                                        &mut reader,
                                        &mut writer,
                                        &query,
                                        &params,
                                        &peer,
                                        id,
                                        &params_v,
                                        config.tweaks_min_dust,
                                    )
                                    .await?
                                }
                            }
                            continue;
                        }
                        None => answer_one(&ctx, &mut conn, &mut last_sent_status, &req).await?,
                    },
                };
                writer.line(resp).await?;
                let _ = &notify;
            }
            // Last: a scan with steps ready does not hold back a request.
            (address, step) = next_sp_scan_step(&mut conn.sp_scans) => {
                write_sp_scan_step(&mut writer, &query, &params, &mut conn, &address, step)
                    .await?;
                // A scan step is the subscribe's response, so it keeps the idle
                // window alive while the history is written.
                read_deadline = None;
            }
        }
    }
    Ok(())
}

/// Smallest blocking pool the node builds (`max(cores, 4)` threads).
pub use rbitcoin_net::MIN_BLOCKING_POOL;

/// Read-only batch items one connection may have in flight for a blocking
/// pool of `blocking_pool` threads: half of it, at least one. Each item holds
/// a thread while it runs, and its reply until written within
/// [`BATCH_HELD_BYTES`]. Block decode, compact
/// reconstruct, header jobs and mempool accept share that pool
/// (`docs/concurrency.md`), so one batch leaves them the other half.
pub fn batch_window(blocking_pool: usize) -> usize {
    (blocking_pool / 2).max(1)
}

/// One scheduling step of a batch, by item index. Recorded only for tests.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchStep {
    Spawn(usize),
    Serial(usize),
    Write(usize),
    /// Item and the wall time it reports to the API log and the meter.
    Timed(usize, Duration),
    /// Item whose finished reply was dropped past
    /// [`BATCH_HELD_BYTES`]; it runs again at its slot.
    Again(usize),
}

#[cfg(all(debug_assertions, feature = "testutil"))]
thread_local! {
    static BATCH_TRACE_ON: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BATCH_TRACE: std::cell::RefCell<Vec<BatchStep>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn batch_mark(_step: BatchStep) {
    #[cfg(all(debug_assertions, feature = "testutil"))]
    if BATCH_TRACE_ON.with(|on| on.get()) {
        BATCH_TRACE.with(|trace| trace.borrow_mut().push(_step));
    }
}

/// Start recording batch steps run on this thread, from an empty trace. A
/// debug node schedules every batch through `batch_mark` and nothing reads
/// the trace, so it records only after this call.
#[cfg(all(debug_assertions, feature = "testutil"))]
pub fn batch_trace_arm() {
    BATCH_TRACE.with(|trace| trace.borrow_mut().clear());
    BATCH_TRACE_ON.with(|on| on.set(true));
}

/// Steps recorded on this thread, then stop. A debug build keeps nothing
/// unless a test arms the trace again.
#[cfg(all(debug_assertions, feature = "testutil"))]
pub fn batch_trace_snapshot() -> Vec<BatchStep> {
    BATCH_TRACE_ON.with(|on| on.set(false));
    BATCH_TRACE.with(|trace| std::mem::take(&mut *trace.borrow_mut()))
}

/// The connection's fixed inputs to one request.
struct RequestCtx<'a> {
    peer: SocketAddr,
    query: &'a Arc<Query>,
    config: &'a Arc<ElectrumConfig>,
    params: &'a Arc<ChainParams>,
    mempool: &'a Option<Arc<MempoolHub>>,
}

/// Methods that answer with more than one line. They own the connection
/// until the stream ends, so they cannot sit in a batch.
enum ElectrumStream {
    SilentPayments,
    Tweaks,
}

fn request_stream(req: &Value) -> Option<ElectrumStream> {
    match req.get("method").and_then(|m| m.as_str())? {
        "blockchain.silentpayments.subscribe" => Some(ElectrumStream::SilentPayments),
        "blockchain.tweaks.subscribe" => Some(ElectrumStream::Tweaks),
        _ => None,
    }
}

fn invalid_request(id: Value, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id": id, "error": {"code": -32600, "message": message}})
}

/// Methods a batch may answer out of turn. They read the store, the
/// mempool, or the negotiated protocol and never change connection state.
/// `sh_join` is only a cache of the last scripthash join, so an item that
/// starts from an older copy recomputes; it does not answer differently.
#[doc(hidden)]
pub fn method_reads_only(method: &str) -> bool {
    matches!(
        method,
        "blockchain.scripthash.get_history"
            | "blockchain.scripthash.get_balance"
            | "blockchain.scripthash.listunspent"
            | "blockchain.scripthash.get_mempool"
            | "blockchain.transaction.get"
            | "blockchain.transaction.get_merkle"
            | "blockchain.transaction.id_from_pos"
            | "blockchain.block.header"
            | "blockchain.block.headers"
            | "blockchain.estimatefee"
            | "blockchain.outpoint.get_status"
            | "mempool.get_fee_histogram"
            | "mempool.get_info"
    )
}

/// One request as asked.
struct Asked {
    id: Value,
    method: String,
    params: Value,
}

impl Asked {
    fn of(req: &Value) -> Self {
        Self {
            id: req.get("id").cloned().unwrap_or(Value::Null),
            method: req
                .get("method")
                .and_then(|m| m.as_str())
                .unwrap_or("")
                .to_string(),
            params: req.get("params").cloned().unwrap_or(json!([])),
        }
    }
}

/// How a batch takes up one item.
enum BatchItem {
    /// A notification (no `id` member, unlike `"id": null`). It is not run:
    /// no reply means no slot write to hold back a client that stops
    /// reading, and Electrum clients never send notifications.
    Skip,
    /// Answered without running anything.
    Reply(Value),
    /// [`method_reads_only`]: may run beside other reads.
    Read(Asked),
    /// Touches connection state: runs alone, after every earlier slot.
    Serial,
}

fn batch_item(item: &Value) -> BatchItem {
    let Some(obj) = item.as_object() else {
        return BatchItem::Reply(invalid_request(Value::Null, "Invalid Request"));
    };
    let Some(id) = obj.get("id") else {
        return BatchItem::Skip;
    };
    if request_stream(item).is_some() {
        return BatchItem::Reply(invalid_request(
            id.clone(),
            "streaming method cannot be sent in a batch",
        ));
    }
    let asked = Asked::of(item);
    if method_reads_only(&asked.method) {
        BatchItem::Read(asked)
    } else {
        BatchItem::Serial
    }
}

/// The reply array, written slot by slot as one line.
struct BatchOut<'w, W> {
    writer: &'w mut ConnWrite<W>,
    opened: bool,
    /// Bytes of the replies finished and not yet written.
    held: Arc<AtomicUsize>,
}

impl<W: AsyncWrite + Unpin> BatchOut<'_, W> {
    async fn slot(&mut self, index: usize, answer: Value) -> Result<(), std::io::Error> {
        batch_mark(BatchStep::Write(index));
        let mut slot = vec![if self.opened { b',' } else { b'[' }];
        slot.extend(
            crate::json_cpu::encode_json_body(Arc::new(answer))
                .await
                .map_err(|_| std::io::Error::other("json encode join failed"))?,
        );
        self.opened = true;
        self.writer.bytes(&slot).await
    }

    async fn close(self) -> Result<(), std::io::Error> {
        if !self.opened {
            return Ok(());
        }
        self.writer.bytes(b"]\n").await
    }
}

/// A dispatch result, the worker state it ran with, its chain view, and how
/// long the dispatch itself took on the blocking thread.
type Dispatched = (
    Result<Value, String>,
    ElectrumConn,
    Option<ChainView>,
    Duration,
);

/// A read running on the blocking pool, not yet written.
struct InFlight {
    index: usize,
    asked: Asked,
    task: OwnedTask<Result<Landing, tokio::task::JoinError>>,
}

/// A task that ends with its owner. A request that waits for a store-read
/// permit gives up its place when the client is gone; one that is already
/// reading on the blocking pool finishes that read first.
struct OwnedTask<T>(JoinHandle<T>);

impl<T> Drop for OwnedTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> Future for OwnedTask<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// Bytes of finished batch replies one connection holds unwritten. A read
/// that finishes past it drops its reply and runs again at its slot.
pub const BATCH_HELD_BYTES: usize = 1 << 20;

/// A finished batch read, waiting for its slot.
enum Landing {
    /// The reply, held until written, and the bytes it counts in
    /// [`BatchOut::held`].
    Ready(Box<Dispatched>, usize),
    /// The reply would have held more than [`BATCH_HELD_BYTES`] beside the
    /// others, so it was dropped. The join cache the read hands back stays.
    Again(Option<Arc<ShJoinSlot>>),
}

#[cfg(debug_assertions)]
thread_local! {
    static BATCH_HELD_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The most reply bytes a batch held finished and unwritten on this
/// thread since the last call. Debug builds only.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_batch_held_peak() -> usize {
    BATCH_HELD_PEAK.with(|p| p.replace(0))
}

/// About how many bytes `v` encodes to.
fn json_len(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(_) | Value::Number(_) => 8,
        Value::String(s) => s.len() + 2,
        Value::Array(a) => a.iter().map(json_len).sum::<usize>() + a.len() + 2,
        Value::Object(o) => {
            o.iter()
                .map(|(k, v)| k.len() + 4 + json_len(v))
                .sum::<usize>()
                + 2
        }
    }
}

/// Count a finished read's reply in `held` until its slot is written. A
/// reply that would take `held` past [`BATCH_HELD_BYTES`] while others are
/// held is dropped, so a client that stops reading holds at most that, or
/// one reply.
fn hold_reply(
    task: OwnedTask<Dispatched>,
    held: Arc<AtomicUsize>,
) -> OwnedTask<Result<Landing, tokio::task::JoinError>> {
    OwnedTask(tokio::spawn(async move {
        let done = task.await?;
        let size = done.0.as_ref().map_or(0, json_len);
        let now = held.fetch_add(size, Ordering::SeqCst) + size;
        if now > BATCH_HELD_BYTES && now > size {
            held.fetch_sub(size, Ordering::SeqCst);
            return Ok(Landing::Again(done.1.sh_join));
        }
        #[cfg(debug_assertions)]
        BATCH_HELD_PEAK.with(|p| p.set(p.get().max(now)));
        Ok(Landing::Ready(Box::new(done), size))
    }))
}

/// JSON-RPC 2.0 batch, one array line on the wire, slots in request order.
/// Read-only items run up to [`ElectrumConfig::batch_window`] at once; slot
/// `i` is written before read `i + window` starts, so a client that
/// stops reading stops the work. The finished replies it holds unwritten
/// stay within [`BATCH_HELD_BYTES`], or one reply: a read that finishes
/// past that drops its reply and runs again at its slot. Any other item
/// waits until every earlier slot is written, then runs alone, so later
/// items see what it did. A batch of only notifications writes nothing.
async fn answer_batch<W: AsyncWrite + Unpin>(
    ctx: &RequestCtx<'_>,
    conn: &mut ElectrumConn,
    last_sent: &mut HashMap<[u8; 32], String>,
    writer: &mut ConnWrite<W>,
    items: Vec<Value>,
) -> Result<(), std::io::Error> {
    if items.is_empty() {
        return writer
            .line(invalid_request(Value::Null, "empty batch"))
            .await;
    }
    let mut out = BatchOut {
        writer,
        opened: false,
        held: Arc::new(AtomicUsize::new(0)),
    };
    let limit = ctx.config.batch_window.max(1);
    let mut window: VecDeque<InFlight> = VecDeque::with_capacity(limit);
    for (index, item) in items.iter().enumerate() {
        let answer = match batch_item(item) {
            BatchItem::Skip => continue,
            BatchItem::Read(asked) => {
                if window.len() >= limit {
                    if let Some(oldest) = window.pop_front() {
                        land(ctx, conn, last_sent, &mut out, oldest).await?;
                    }
                }
                batch_mark(BatchStep::Spawn(index));
                let task = hold_reply(
                    spawn_dispatch(ctx, read_conn(conn, &asked.method), &asked),
                    Arc::clone(&out.held),
                );
                window.push_back(InFlight { index, asked, task });
                continue;
            }
            BatchItem::Reply(answer) => answer,
            BatchItem::Serial => {
                while let Some(oldest) = window.pop_front() {
                    land(ctx, conn, last_sent, &mut out, oldest).await?;
                }
                batch_mark(BatchStep::Serial(index));
                answer_one(ctx, conn, last_sent, item).await?
            }
        };
        while let Some(oldest) = window.pop_front() {
            land(ctx, conn, last_sent, &mut out, oldest).await?;
        }
        out.slot(index, answer).await?;
    }
    while let Some(oldest) = window.pop_front() {
        land(ctx, conn, last_sent, &mut out, oldest).await?;
    }
    out.close().await
}

/// Methods that read and fill the connection's scripthash join cache.
fn method_uses_sh_join(method: &str) -> bool {
    matches!(
        method,
        "blockchain.scripthash.get_history"
            | "blockchain.scripthash.get_balance"
            | "blockchain.scripthash.listunspent"
    )
}

/// The connection state a read needs: the negotiated protocol, and for a
/// scripthash read the join cache itself, moved out so the read can fill
/// it in place. A scripthash read that starts while another holds the
/// cache gets none and joins afresh. Subscription sets stay with the
/// connection.
fn read_conn(conn: &mut ElectrumConn, method: &str) -> ElectrumConn {
    ElectrumConn {
        protocol: conn.protocol.clone(),
        header_sub: conn.header_sub,
        sh_subs: HashMap::new(),
        sh_join: if method_uses_sh_join(method) {
            conn.sh_join.take()
        } else {
            None
        },
        outpoint_subs: HashMap::new(),
        outpoint_tip: None,
        last_tip: None,
        sp_subs: Vec::new(),
        sp_scans: Vec::new(),
        sp_waiting: std::collections::VecDeque::new(),
        sp_spare: Vec::new(),
    }
}

/// Wait for the oldest read and write its slot. A join cache the read hands
/// back (the one it took, or one it built) becomes the connection's, so in
/// request order the last scripthash read's join is kept, as when reads run
/// one after another. A read that never held one leaves the cache alone.
async fn land<W: AsyncWrite + Unpin>(
    ctx: &RequestCtx<'_>,
    conn: &mut ElectrumConn,
    last_sent: &mut HashMap<[u8; 32], String>,
    out: &mut BatchOut<'_, W>,
    flight: InFlight,
) -> Result<(), std::io::Error> {
    let landing = flight
        .task
        .await
        .map_err(std::io::Error::other)?
        .map_err(std::io::Error::other)?;
    let ((result, work, stamped, ran), size) = match landing {
        Landing::Ready(done, size) => (*done, size),
        Landing::Again(join) => {
            if join.is_some() {
                conn.sh_join = join;
            }
            batch_mark(BatchStep::Again(flight.index));
            let task = spawn_dispatch(ctx, read_conn(conn, &flight.asked.method), &flight.asked);
            (task.await.map_err(std::io::Error::other)?, 0)
        }
    };
    if work.sh_join.is_some() {
        conn.sh_join = work.sh_join;
    }
    batch_mark(BatchStep::Timed(flight.index, ran));
    let answer = finish_reply(
        ctx,
        conn,
        last_sent,
        flight.asked,
        result.map_err(ReplyError::from),
        stamped,
        Took::Ran(ran),
    );
    out.slot(flight.index, answer).await?;
    out.held.fetch_sub(size, Ordering::SeqCst);
    Ok(())
}

/// The wall time a reply reports. A single request counts from when it was
/// taken up; a batch read counts only its own dispatch, not the window wait
/// or the writes of earlier slots.
enum Took {
    Since(Instant),
    Ran(Duration),
}

impl Took {
    fn elapsed(&self) -> Duration {
        match self {
            Took::Since(t0) => t0.elapsed(),
            Took::Ran(d) => *d,
        }
    }
}

/// Methods that take the shared store-read budget in a batch: the read-only
/// ones, plus these, which change connection state and stay serial.
fn method_reads_store(method: &str) -> bool {
    method_reads_only(method)
        || matches!(
            method,
            "blockchain.headers.subscribe"
                | "blockchain.scripthash.subscribe"
                | "blockchain.outpoint.subscribe"
                // A timestamp start reads headers.
                | "blockchain.silentpayments.unsubscribe"
        )
}

fn spawn_dispatch(
    ctx: &RequestCtx<'_>,
    work: ElectrumConn,
    asked: &Asked,
) -> OwnedTask<Dispatched> {
    let q = Arc::clone(ctx.query);
    let cfg = Arc::clone(ctx.config);
    let p = Arc::clone(ctx.params);
    let mp = ctx.mempool.clone();
    let method = asked.method.clone();
    let params = asked.params.clone();
    let reads = method_reads_store(&method);
    // The permit wait stays on this task. The blocking pool is taken only
    // after a slot is free, so a budget of 1 serializes the reads.
    // A heavy join that finds the turn taken hands `work` back in its
    // refused answer; the rerun picks it up there.
    OwnedTask(tokio::spawn(async move {
        let turn = Arc::clone(&q.heavy_sh_join);
        let reader = Arc::clone(&q);
        let permit = || {
            let q = Arc::clone(&reader);
            async move {
                if reads {
                    Some(q.acquire_api_read(ApiSurface::Electrum).await)
                } else {
                    None
                }
            }
        };
        let mut first = Some(work);
        let joined = rbitcoin_net::blocking_heavy_turn(
            Some(&turn),
            permit,
            move |refused: Option<Dispatched>| {
                let work = match refused {
                    Some((_, work, _, _)) => work,
                    None => first.take().expect("first run takes the connection"),
                };
                let t0 = Instant::now();
                let (r, work, view) =
                    dispatch_off_worker(&q, &cfg, &p, mp.as_deref(), &method, &params, work);
                (r, work, view, t0.elapsed())
            },
        )
        .await;
        rbitcoin_net::finish_join(joined, "electrum dispatch join")
    }))
}

/// Wait for one store-read permit on this task, then run `f` on the blocking
/// pool. The permit stays inside `f` until the walk returns, so a waiter does
/// not occupy a pool thread. A heavy join waits for its turn the same way
/// ([`rbitcoin_net::blocking_heavy_turn`]), so `f` may run twice.
async fn budgeted_blocking<T: Send + 'static>(
    query: &Query,
    mut f: impl FnMut() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let permit = || async { Some(query.acquire_api_read(ApiSurface::Electrum).await) };
    rbitcoin_net::blocking_heavy_turn(Some(&query.heavy_sh_join), permit, move |_| f()).await
}

/// The blocking half of a request, run with `work` moved in and handed back.
fn dispatch_off_worker(
    q: &Query,
    cfg: &ElectrumConfig,
    p: &ChainParams,
    mp: Option<&MempoolHub>,
    method: &str,
    params: &Value,
    mut work: ElectrumConn,
) -> (Result<Value, String>, ElectrumConn, Option<ChainView>) {
    let (r, view) = dispatch_stamped(method, params, q, cfg, p, mp, &mut work);
    (r, work, view)
}

/// One request/response method. `Err` is a dispatch task that died, which
/// ends the connection.
async fn answer_one(
    ctx: &RequestCtx<'_>,
    conn: &mut ElectrumConn,
    last_sent: &mut HashMap<[u8; 32], String>,
    req: &Value,
) -> Result<Value, std::io::Error> {
    let asked = Asked::of(req);
    let t0 = Instant::now();
    if method_awaits_scripts(&asked.method) {
        let result = match asked.method.as_str() {
            "blockchain.transaction.broadcast" => {
                broadcast_raw_tx_async(&asked.params, ctx.config, ctx.mempool.as_ref()).await
            }
            "blockchain.transaction.broadcast_package" => {
                broadcast_package_async(&asked.params, ctx.config, ctx.mempool.as_ref()).await
            }
            "blockchain.transaction.testmempoolaccept" => {
                testmempoolaccept_async(&asked.params, ctx.config, ctx.mempool.as_ref()).await
            }
            _ => Err("unknown broadcast".into()),
        };
        return Ok(finish_reply(
            ctx,
            conn,
            last_sent,
            asked,
            result,
            None,
            Took::Since(t0),
        ));
    }
    if method_stays_on_worker(&asked.method) {
        let result = dispatch_with_join(
            &asked.method,
            &asked.params,
            ctx.query,
            ctx.config,
            ctx.params,
            ctx.mempool.as_deref(),
            conn,
        );
        return Ok(finish_reply(
            ctx,
            conn,
            last_sent,
            asked,
            result.map_err(ReplyError::from),
            None,
            Took::Since(t0),
        ));
    }
    // Move the sub sets in and back (`*conn = work` below): a clone per
    // request made a wallet's N-address sync O(N²). A JoinError ends the
    // connection, so nothing reuses them.
    let work = ElectrumConn {
        protocol: conn.protocol.clone(),
        header_sub: conn.header_sub,
        sh_subs: std::mem::take(&mut conn.sh_subs),
        sh_join: conn.sh_join.take(),
        outpoint_subs: std::mem::take(&mut conn.outpoint_subs),
        outpoint_tip: conn.outpoint_tip,
        last_tip: conn.last_tip,
        sp_subs: std::mem::take(&mut conn.sp_subs),
        sp_scans: std::mem::take(&mut conn.sp_scans),
        sp_waiting: std::mem::take(&mut conn.sp_waiting),
        sp_spare: std::mem::take(&mut conn.sp_spare),
    };
    let (result, work, stamped, _ran) = spawn_dispatch(ctx, work, &asked)
        .await
        .map_err(std::io::Error::other)?;
    *conn = work;
    Ok(finish_reply(
        ctx,
        conn,
        last_sent,
        asked,
        result.map_err(ReplyError::from),
        stamped,
        Took::Since(t0),
    ))
}

/// A method error and the JSON-RPC code to answer it with. A broadcast
/// refusal is electrs's daemon-error class (2); other method errors are 1.
pub(crate) struct ReplyError {
    message: String,
    code: i16,
}

impl From<String> for ReplyError {
    fn from(message: String) -> Self {
        Self { message, code: 1 }
    }
}

impl From<&str> for ReplyError {
    fn from(message: &str) -> Self {
        Self {
            message: message.into(),
            code: 1,
        }
    }
}

impl ReplyError {
    fn daemon(message: String) -> Self {
        Self { message, code: 2 }
    }
}

#[doc(hidden)]
pub fn params_for_log(method: &str, params: &Value) -> String {
    const CAP: usize = 4 * rbitcoin_log::PARAMS_MAX;
    struct Head(Vec<u8>);
    impl std::io::Write for Head {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let room = CAP - self.0.len();
            let n = room.min(bytes.len());
            self.0.extend_from_slice(&bytes[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl Head {
        fn full(&self) -> bool {
            self.0.len() >= CAP
        }
    }
    fn write_str(head: &mut Head, s: &str, redact_hex64: bool) {
        use std::io::Write;
        if redact_hex64 && s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
            let _ = head.write_all(br#""<redacted>""#);
        } else {
            let _ = serde_json::to_writer(head, s);
        }
    }
    fn write_json_head(
        head: &mut Head,
        value: &Value,
        redact_hex64: bool,
        redact_first_elem: bool,
    ) {
        use std::io::Write;
        if head.full() {
            return;
        }
        match value {
            Value::String(s) => write_str(head, s, redact_hex64),
            Value::Array(items) => {
                let _ = head.write_all(b"[");
                for (i, item) in items.iter().enumerate() {
                    if head.full() {
                        break;
                    }
                    if i > 0 {
                        let _ = head.write_all(b",");
                    }
                    if redact_first_elem && i == 0 {
                        let _ = head.write_all(br#""<redacted>""#);
                    } else {
                        write_json_head(head, item, redact_hex64, false);
                    }
                }
                let _ = head.write_all(b"]");
            }
            Value::Object(map) => {
                let _ = head.write_all(b"{");
                for (i, (k, v)) in map.iter().enumerate() {
                    if head.full() {
                        break;
                    }
                    if i > 0 {
                        let _ = head.write_all(b",");
                    }
                    write_str(head, k, redact_hex64);
                    let _ = head.write_all(b":");
                    if redact_hex64 {
                        let _ = head.write_all(br#""<redacted>""#);
                    } else {
                        write_json_head(head, v, redact_hex64, false);
                    }
                }
                let _ = head.write_all(b"}");
            }
            other => {
                let _ = serde_json::to_writer(head, other);
            }
        }
    }
    let mut head = Head(Vec::new());
    let is_sp = method.contains("silentpayment");
    write_json_head(&mut head, params, is_sp, is_sp);
    String::from_utf8_lossy(&head.0)
        .trim_end_matches(char::REPLACEMENT_CHARACTER)
        .to_string()
}

fn log_sp_subscribe(peer: &SocketAddr, params_v: &Value, t0: Instant, err: Option<&str>) {
    if rbitcoin_log::api_log_active() {
        rbitcoin_log::api_call(
            "electrum",
            &peer.to_string(),
            "blockchain.silentpayments.subscribe",
            &params_for_log("blockchain.silentpayments.subscribe", params_v),
            t0.elapsed().as_millis() as u64,
            err,
        );
    }
}

/// Status bookkeeping, metering, the API log line, and the reply object.
#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
fn finish_reply(
    ctx: &RequestCtx<'_>,
    conn: &ElectrumConn,
    last_sent: &mut HashMap<[u8; 32], String>,
    asked: Asked,
    result: Result<Value, ReplyError>,
    stamped: Option<ChainView>,
    took: Took,
) -> Value {
    let Asked {
        id,
        method,
        params: params_v,
    } = asked;
    let method = method.as_str();
    drop_unsubscribed_status(last_sent, &conn.sh_subs);
    let wall_ms = took.elapsed().as_millis() as u64;
    meter_dispatch_wall(took.elapsed().as_micros() as u64);
    match result {
        Ok(v) => {
            if method == "blockchain.scripthash.subscribe" {
                if let Ok(sh) = param_scripthash(&params_v, 0) {
                    record_sent_status(last_sent, sh, &v);
                }
            } else if method == "blockchain.scripthash.unsubscribe" {
                // Exact and O(1): a resubscribe must not be
                // deduplicated against a status sent before.
                if let Ok(sh) = param_scripthash(&params_v, 0) {
                    last_sent.remove(&sh);
                }
            }
            if rbitcoin_log::api_log_active() {
                rbitcoin_log::api_call(
                    "electrum",
                    &ctx.peer.to_string(),
                    method,
                    &params_for_log(method, &params_v),
                    wall_ms,
                    None,
                );
            }
            rpc_result(&id, &v, stamped.as_ref())
        }
        Err(e) => {
            if rbitcoin_log::api_log_active() {
                rbitcoin_log::api_call(
                    "electrum",
                    &ctx.peer.to_string(),
                    method,
                    &params_for_log(method, &params_v),
                    wall_ms,
                    Some(&e.message),
                );
            }
            let code = if e.message == RAW_TX_NOT_FOUND {
                2
            } else {
                e.code
            };
            json!({"jsonrpc":"2.0","id": id, "error": {"code": code, "message": e.message}})
        }
    }
}

/// Frigate subscribe: the result line, then the history scan started beside
/// the session. Its notes follow from [`write_sp_scan_step`]. A subscribe
/// to an address the connection already has replaces that subscription and
/// scans again. `config` caps the addresses of the connection and the scans
/// of the process.
#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
async fn serve_sp_subscribe<W>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    peer: &SocketAddr,
    id: Value,
    params_v: &Value,
    conn: &mut ElectrumConn,
    config: &ElectrumConfig,
) -> Result<(), std::io::Error>
where
    W: AsyncWrite + Unpin,
{
    let t0 = Instant::now();
    let max_subs = config.max_sp_subs;
    let mut sub = match parse_sp_sub(params_v, query, chain).await {
        Ok(s) => s,
        Err(e) => {
            log_sp_subscribe(peer, params_v, t0, Some(&e));
            writer
                .line(json!({"jsonrpc":"2.0","id": id, "error": {"code": 1, "message": e}}))
                .await?;
            return Ok(());
        }
    };
    // Frigate: a subscribe must not narrow the coverage the address has.
    let held_range = sp_held_range(conn, &sub.address);
    if let Some((start, end)) = held_range {
        sub.start = sub.start.min(start);
        // An open subscription stays open. Two ranges keep the later end.
        sub.end = sub.end.zip(end).map(|(new, held)| new.max(held));
    }
    let held = conn.sp_subs.len() + conn.sp_scans.len() + conn.sp_waiting.len();
    if held_range.is_none() && held >= max_subs {
        let message = format!("subscription limit reached ({max_subs}) for this connection");
        log_sp_subscribe(peer, params_v, t0, Some(&message));
        writer
            .line(json!({"jsonrpc":"2.0","id": id, "error": {"code": 1, "message": message}}))
            .await?;
        return Ok(());
    }
    // The reply is the one place an error reaches the client: a note has
    // no error member. A start that cannot be read is refused here.
    let (q, c, start) = (Arc::clone(query), Arc::clone(chain), sub.start);
    let readable = budgeted_blocking(query, move || {
        rbitcoin_query::tweaks_at_height(&q, &c, Height(start))
            .map(|_| ())
            .map_err(|e| e.to_string())
    })
    .await
    .unwrap_or_else(|e| Err(e.to_string()));
    if let Err(message) = readable {
        log_sp_subscribe(peer, params_v, t0, Some(&message));
        writer
            .line(json!({"jsonrpc":"2.0","id": id, "error": {"code": 1, "message": message}}))
            .await?;
        return Ok(());
    }
    // One slot per running scan, process-wide. A scan this subscribe
    // replaces hands its slot on. Past `MAX_SP_SCANS_PER_CONN` running here,
    // the subscribe waits for one of them to hand its slot on.
    let replaced = conn
        .sp_scans
        .iter()
        .position(|run| run.sub.address == sub.address)
        .map(|i| conn.sp_scans.remove(i));
    let slot = match replaced {
        Some(run) => Some(run.slot),
        None if conn.sp_scans.len() >= MAX_SP_SCANS_PER_CONN => None,
        None => Some({
            match Arc::clone(&config.sp_scan_slots).try_acquire_owned() {
                Ok(slot) => slot,
                Err(_) => {
                    let message = "silent payment scan limit reached, try again later";
                    log_sp_subscribe(peer, params_v, t0, Some(message));
                    writer
                    .line(json!({"jsonrpc":"2.0","id": id, "error": {"code": 1, "message": message}}))
                    .await?;
                    return Ok(());
                }
            }
        }),
    };
    let result = crate::silent_scan::subscribe_result(&sub);
    log_sp_subscribe(peer, params_v, t0, None);
    writer.line(rpc_result(&id, &result, None)).await?;
    // A waiting address subscribed again keeps its turn.
    let turn = conn
        .sp_waiting
        .iter()
        .position(|w| w.address == sub.address)
        .unwrap_or(conn.sp_waiting.len());
    drop_sp_address(conn, &sub.address);
    match slot {
        Some(slot) => start_sp_scan(conn, query, chain, sub, config.sp_scan_chunk, slot),
        None => conn.sp_waiting.insert(turn.min(conn.sp_waiting.len()), sub),
    }
    Ok(())
}

/// Scan `sub` from its start to its end, or to the tip, in `slot`.
fn start_sp_scan(
    conn: &mut ElectrumConn,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    sub: crate::silent_scan::SpSub,
    chunk: u32,
    slot: tokio::sync::OwnedSemaphorePermit,
) {
    // A closed range ends at the tip when a reorg lowered it since the
    // subscribe, as a running scan's does.
    let tip = query.tip_height().map_or(sub.start, |h| h.0).max(sub.start);
    let last = sub.end.map_or(tip, |end| end.min(tip)).max(sub.start);
    let from = sub.start;
    conn.sp_scans
        .push(SpScanRun::start(query, chain, sub, from, last, chunk, slot));
}

/// Hand the slots of scans that ended to this connection's waiting
/// subscribes, oldest first, and give back the rest.
fn start_waiting_sp_scans(
    conn: &mut ElectrumConn,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    chunk: u32,
) {
    while conn.sp_scans.len() < MAX_SP_SCANS_PER_CONN {
        let Some(slot) = conn.sp_spare.pop() else {
            break;
        };
        let Some(sub) = conn.sp_waiting.pop_front() else {
            break;
        };
        start_sp_scan(conn, query, chain, sub, chunk, slot);
    }
    conn.sp_spare.clear();
}

/// The start, and the end of a closed range, of the connection's
/// subscription to `address`.
fn sp_held_range(conn: &ElectrumConn, address: &str) -> Option<(u32, Option<u32>)> {
    let live = conn.sp_subs.iter().map(|live| &live.sub);
    let scanning = conn.sp_scans.iter().map(|run| &run.sub);
    live.chain(scanning)
        .chain(conn.sp_waiting.iter())
        .find(|sub| sub.address == address)
        .map(|sub| (sub.start, sub.end))
}

/// End the subscription to `address`, live, scanning or waiting. A scan's
/// slot is kept for this connection's next waiting subscribe.
fn drop_sp_address(conn: &mut ElectrumConn, address: &str) {
    conn.sp_subs.retain(|live| live.sub.address != address);
    conn.sp_waiting.retain(|sub| sub.address != address);
    let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut conn.sp_scans)
        .into_iter()
        .partition(|run| run.sub.address == address);
    conn.sp_scans = kept;
    conn.sp_spare.extend(gone.into_iter().map(|run| run.slot));
}

/// Parse against the confirmed chain: its tip, and its header times for a
/// timestamp start.
fn parse_sp_sub_on_chain(
    params: &Value,
    query: &Query,
    chain: &ChainParams,
) -> Result<crate::silent_scan::SpSub, String> {
    let tip = query.tip_height().map(|h| h.0);
    let block_time = |height: u32| match query.header_at_height(Height(height)) {
        Ok(Some((_fk, header))) => Ok(header.timestamp),
        Ok(None) => Err(format!("no header at height {height}")),
        Err(e) => Err(e.to_string()),
    };
    crate::silent_scan::parse_sub(params, chain.network, tip, &block_time)
}

/// [`parse_sp_sub_on_chain`] off the connection task: a timestamp start
/// reads headers.
async fn parse_sp_sub(
    params: &Value,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
) -> Result<crate::silent_scan::SpSub, String> {
    let (p, q, c) = (params.clone(), Arc::clone(query), Arc::clone(chain));
    budgeted_blocking(query, move || parse_sp_sub_on_chain(&p, &q, &c))
        .await
        .unwrap_or_else(|e| Err(e.to_string()))
}

fn silentpayments_unsubscribe(
    conn: &mut ElectrumConn,
    query: &Query,
    chain: &ChainParams,
    params: &Value,
) -> Result<Value, String> {
    let sub = parse_sp_sub_on_chain(params, query, chain)?;
    drop_sp_address(conn, &sub.address);
    Ok(json!(sub.address))
}

/// A tip event for every live silent-payment subscription: each scans the
/// heights it has not seen. One whose heights cannot be read gets the error
/// note and ends. Left live, it would count those heights as scanned.
async fn emit_sp_tips<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &ChainParams,
    conn: &mut ElectrumConn,
    tip: &TipNotify,
) -> Result<(), std::io::Error> {
    let mut kept = Vec::with_capacity(conn.sp_subs.len());
    for mut live in std::mem::take(&mut conn.sp_subs) {
        let from = live.next_unscanned(tip);
        if from <= tip.height
            && !emit_sp_tip(writer, query, chain, &live.sub, from, tip.height).await?
        {
            continue;
        }
        // A reorg replaced what was above its tip, so the tip is the last
        // height scanned. A late event for a lower height rewinds nothing.
        live.through = match tip.reorg_from_height {
            Some(_) => tip.height,
            None => live.through.max(tip.height),
        };
        kept.push(live);
    }
    conn.sp_subs = kept;
    Ok(())
}

/// One tip event's outpoint, silent-payment and scripthash notes. A lagged
/// channel runs it for the tip [`lagged_tip`] builds; the events still
/// queued push their own headers in order.
#[allow(clippy::too_many_arguments)] // the session's state, unbundled
async fn on_tip_notes<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    params: &Arc<ChainParams>,
    mempool: &Option<Arc<MempoolHub>>,
    conn: &mut ElectrumConn,
    last_sent_status: &mut HashMap<[u8; 32], String>,
    sh_rescan: &mut bool,
    t: &TipNotify,
) -> Result<(), std::io::Error> {
    // A status that could not be read keeps the watermark back: the next
    // tip restatuses everything.
    let mut read_all = true;
    // A queued plain event at or below the height every outpoint was last
    // restatused at (a lag already caught up past it) changes none of them.
    let stale = t.reorg_from_height.is_none() && conn.outpoint_tip.is_some_and(|h| t.height <= h);
    if !conn.outpoint_subs.is_empty() && !stale {
        // The next block: only the outpoints it creates or spends. A reorg,
        // a gap, or a block that cannot be read restatuses every
        // subscription.
        let next = t.reorg_from_height.is_none()
            && conn.outpoint_tip.and_then(|h| h.checked_add(1)) == Some(t.height);
        let touch = if next {
            block_outpoint_touch(query, t.height).await
        } else {
            None
        };
        let mut ops: Vec<([u8; 32], u32)> = conn
            .outpoint_subs
            .keys()
            .copied()
            .filter(|op| touch.as_ref().is_none_or(|t| t.touches(op)))
            .collect();
        if let Some(t) = &touch {
            let rest: Vec<_> = conn
                .outpoint_subs
                .iter()
                .filter(|(op, _)| !t.touches(op))
                .map(|(op, sent)| (*op, *sent))
                .collect();
            let changed = pool_status_changed(query, mempool.clone(), rest).await;
            read_all &= changed.is_some();
            ops.extend(changed.into_iter().flatten());
        }
        if !ops.is_empty() {
            read_all &=
                emit_outpoint_notes(writer, query, mempool.clone(), ops, &mut conn.outpoint_subs)
                    .await?;
        }
    }
    if !stale {
        conn.outpoint_tip = read_all.then_some(t.height);
    }
    restart_sp_scans_after_reorg(&mut conn.sp_scans, query, params, t);
    emit_sp_tips(writer, query, params, conn, t).await?;
    if !conn.sh_subs.is_empty() {
        let heights = if t.reorg_from_height.is_some() {
            None
        } else {
            Some(vec![t.height])
        };
        *sh_rescan |= !emit_sh_notes(
            writer,
            query,
            mempool.clone(),
            &mut conn.sh_subs,
            last_sent_status,
            heights,
        )
        .await?;
    }
    // A queued event older than the tip a lag recovered to must not lower
    // the mark: a later lag would test a block below what was scanned. A
    // reorg event replaces it.
    let behind =
        t.reorg_from_height.is_none() && conn.last_tip.is_some_and(|(height, _)| t.height < height);
    if !behind {
        conn.last_tip = tip_block_hash(&t.header_hex).map(|hash| (t.height, hash));
    }
    Ok(())
}

/// Wait for the next mempool announcement. Tokio reports `Lagged` while leaving
/// the receiver at the oldest retained entry, so callers that reconcile live
/// state replace the receiver before reading the pool.
async fn next_mempool_announce(
    rx: &mut Option<broadcast::Receiver<MempoolAnnounce>>,
) -> Result<MempoolAnnounce, broadcast::error::RecvError> {
    match rx.as_mut() {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

/// Probe this session's outpoint and scripthash sets against only the items
/// touched by one accepted transaction (or its RBF victims), keeping per-accept
/// work proportional to the transaction rather than subscription count.
async fn on_mempool_announce<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    mp: &Arc<MempoolHub>,
    conn: &mut ElectrumConn,
    last_sent_status: &mut HashMap<[u8; 32], String>,
    rescan: &mut PendingRescan,
    ann: MempoolAnnounce,
) -> Result<(), std::io::Error> {
    let touched_ops: Vec<([u8; 32], u32)> = ann
        .outpoints
        .iter()
        .map(|op| (op.txid.to_byte_array(), op.vout))
        .filter(|op| conn.outpoint_subs.contains_key(op))
        .collect();
    if !touched_ops.is_empty() {
        rescan.outpoints |= !emit_outpoint_notes(
            writer,
            query,
            Some(Arc::clone(mp)),
            touched_ops,
            &mut conn.outpoint_subs,
        )
        .await?;
    }
    let mut touched: Vec<([u8; 32], String)> = ann
        .scripthashes
        .iter()
        .chain(ann.removed_scripthashes.iter())
        .filter_map(|sh| Some((*sh, conn.sh_subs.get(sh)?.clone())))
        .collect();
    touched.sort_unstable();
    touched.dedup();
    if touched.is_empty() {
        return Ok(());
    }
    let q = Arc::clone(query);
    let hub = Arc::clone(mp);
    let statuses = budgeted_blocking(query, move || {
        settled_restatus_notes(&q, Some(&hub), &touched, None)
    })
    .await
    .unwrap_or_else(|e| {
        rbitcoin_log::warn!("electrum: mempool scripthash status join failed: {e}");
        None
    });
    let Some(statuses) = statuses else {
        rescan.sh = true;
        return Ok(());
    };
    push_sh_notes(writer, &mut conn.sh_subs, last_sent_status, statuses).await
}

/// Reconcile subscribed outpoints and scripthashes after the mempool announce
/// channel lagged past its ring buffer. Only outpoints whose pool spender
/// changed and scripthashes whose settled status changed are pushed.
async fn on_mempool_lag<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    mp: &Arc<MempoolHub>,
    conn: &mut ElectrumConn,
    last_sent_status: &mut HashMap<[u8; 32], String>,
    rescan: &mut PendingRescan,
) -> Result<(), std::io::Error> {
    rescan.outpoints |=
        !emit_changed_outpoint_notes(writer, query, Some(Arc::clone(mp)), &mut conn.outpoint_subs)
            .await?;
    if !conn.sh_subs.is_empty() {
        rescan.sh |= !emit_sh_notes(
            writer,
            query,
            Some(Arc::clone(mp)),
            &mut conn.sh_subs,
            last_sent_status,
            None,
        )
        .await?;
    }
    Ok(())
}

/// The block hash of a tip event's header, or `None` when it does not decode.
fn tip_block_hash(header_hex: &str) -> Option<[u8; 32]> {
    use bitcoin::hashes::Hash;
    let bytes = rbitcoin_primitives::hex_decode(header_hex).ok()?;
    let header: bitcoin::block::Header = bitcoin::consensus::deserialize(&bytes).ok()?;
    Some(header.block_hash().to_byte_array())
}

/// Blocks below the lowest silent-payment height a lagged reorg rescans when
/// the replaced tip's header is not stored, so its fork cannot be walked
/// ([`stored_fork`]). A deeper reorg then is missed.
const LAG_REORG_DEPTH: u32 = 6;

/// The lowest height this session's live silent-payment subscriptions and
/// scans have reached, `None` when it has none.
fn sp_fork_floor(conn: &ElectrumConn) -> Option<u32> {
    let live = conn.sp_subs.iter().map(|l| l.through);
    let scans = conn.sp_scans.iter().map(|r| r.next.saturating_sub(1));
    live.chain(scans).min()
}

/// Steps [`stored_fork`] walks before it gives up on a replaced tip.
const LAG_FORK_WALK: u32 = 2016;

/// The active-chain height where the stored header `hash` (a replaced tip)
/// leaves it, by its `prev` links. `None` when the header or an ancestor is
/// not stored, or the walk passes [`LAG_FORK_WALK`] steps.
fn stored_fork(query: &Query, hash: [u8; 32]) -> Option<u32> {
    let (_, mut rec) = query.get_header_by_hash(&hash).ok()??;
    for _ in 0..LAG_FORK_WALK {
        let parent = query.get_header(rec.prev_fk).ok()?;
        if let Some(h) = query.confirmed_height_of_hash(&parent.hash).ok()? {
            return Some(h.0);
        }
        rec = parent;
    }
    None
}

/// The highest height this session's silent-payment subscriptions may have
/// read. A running scan reads ahead of the steps the session has taken, up
/// to its range's end or the store's tip, so it counts as its end.
fn sp_scanned_top(conn: &ElectrumConn) -> Option<u32> {
    let live = conn.sp_subs.iter().map(|l| l.through);
    let scans = conn.sp_scans.iter().map(|r| r.sub.end.unwrap_or(u32::MAX));
    live.chain(scans).max()
}

/// A tip event for the store's tip after the channel lagged. When `last`
/// (the last tip this session handled) is still on the chain the lost events
/// only extended it, unless a silent-payment subscription or running scan
/// may have read past it (`sp_top`): no handled event checked those heights, so the event forks at
/// `last` and they are scanned again. Otherwise one was a reorg: the event
/// forks [`LAG_REORG_DEPTH`] below the lowest silent-payment height (or the
/// last tip), so those scans start again there. `None` without a tip.
fn lagged_tip(
    query: &Query,
    last: Option<(u32, [u8; 32])>,
    sp_floor: Option<u32>,
    sp_top: Option<u32>,
) -> Option<TipNotify> {
    use bitcoin::hashes::Hash;
    let tip = query.tip_height()?;
    let hdr = query.wire_header_at_height(tip).ok()?;
    let kept = last.is_some_and(|(height, hash)| {
        height <= tip.0
            && query
                .wire_header_at_height(Height(height))
                .is_ok_and(|h| h.block_hash().to_byte_array() == hash)
    });
    let unchecked_above = last
        .filter(|(height, _)| kept && sp_top.is_some_and(|top| top > *height))
        .map(|(height, _)| height);
    let reorg_from_height = unchecked_above.or_else(|| {
        (!kept).then(|| {
            if let Some(fork) = last.and_then(|(_, hash)| stored_fork(query, hash)) {
                return fork;
            }
            let below = sp_floor
                .or(last.map(|(h, _)| h))
                .unwrap_or(tip.0)
                .min(tip.0);
            let fork = below.saturating_sub(LAG_REORG_DEPTH);
            rbitcoin_log::info!(
                "electrum: tip events lagged past a replaced tip whose header is not stored; \
                 treating it as a reorg from {fork}"
            );
            fork
        })
    });
    Some(TipNotify {
        height: tip.0,
        header_hex: header_hex(&hdr),
        reorg_from_height,
    })
}

/// Heights `from..=to` connected after the history: one note when any of
/// them pays the subscription. `false` when a height could not be read; the
/// error note is written.
async fn emit_sp_tip<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &ChainParams,
    sub: &crate::silent_scan::SpSub,
    from: u32,
    to: u32,
) -> Result<bool, std::io::Error> {
    let q = Arc::clone(query);
    let c = chain.clone();
    let piece = sub.clone();
    let outcome = budgeted_blocking(query, move || {
        crate::silent_scan::scan_hits(&q, &c, &piece, from, to)
    })
    .await;
    let hits = match outcome {
        Ok(Ok(hits)) => hits,
        Ok(Err(message)) => {
            writer.line(sp_scan_error_note(sub, message)).await?;
            return Ok(false);
        }
        Err(e) => {
            writer.line(sp_scan_error_note(sub, e.to_string())).await?;
            return Ok(false);
        }
    };
    if !hits.is_empty() {
        writer.line(sp_history_note(sub, 1.0, hits)).await?;
    }
    Ok(true)
}

/// Push the current status of each of `outpoints`, and note in `subs` the
/// pool side each status read. `false` when a status could not be read.
pub async fn emit_outpoint_notes<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    mempool: Option<Arc<MempoolHub>>,
    outpoints: Vec<([u8; 32], u32)>,
    subs: &mut HashMap<([u8; 32], u32), PoolOutpoint>,
) -> Result<bool, std::io::Error> {
    let asked = outpoints.len();
    let q = Arc::clone(query);
    let looked = budgeted_blocking(query, move || {
        let mut out = Vec::with_capacity(outpoints.len());
        for &(txid, vout) in &outpoints {
            let params = json!([txid_hex(&txid), vout]);
            if let Ok(status) = outpoint_status(&q, mempool.as_deref(), &params) {
                out.push((txid, vout, status));
            }
        }
        out
    })
    .await
    .unwrap_or_default();
    let read_all = looked.len() == asked;
    for (txid, vout, status) in looked {
        note_pool_status(subs, (txid, vout), status.pool);
        let note = json!({
            "jsonrpc": "2.0",
            "method": "blockchain.outpoint.subscribe",
            "params": [txid_hex(&txid), vout, status.to_json()],
        });
        writer.line(note).await?;
    }
    Ok(read_all)
}

/// Record the pool side a status sent for the subscribed `op` read.
fn note_pool_status(
    subs: &mut HashMap<([u8; 32], u32), PoolOutpoint>,
    op: ([u8; 32], u32),
    pool: PoolOutpoint,
) {
    if let Some(sent) = subs.get_mut(&op) {
        *sent = pool;
    }
}

/// A subscribed outpoint and the pool side its last status read.
type SentPool = (([u8; 32], u32), PoolOutpoint);

/// Push each subscribed outpoint whose pool side differs from the last
/// status sent. `false` when a connect or reorg held the pool, or when a
/// read failed: the caller retries on the next tick.
async fn emit_changed_outpoint_notes<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    mempool: Option<Arc<MempoolHub>>,
    subs: &mut HashMap<([u8; 32], u32), PoolOutpoint>,
) -> Result<bool, std::io::Error> {
    let sent: Vec<SentPool> = subs.iter().map(|(op, sent)| (*op, *sent)).collect();
    let Some(changed) = pool_status_changed(query, mempool.clone(), sent).await else {
        return Ok(false);
    };
    if changed.is_empty() {
        return Ok(true);
    }
    emit_outpoint_notes(writer, query, mempool, changed, subs).await
}

/// The outpoints of `sent` (each with the pool side its last status read)
/// whose pool funder or spender, or either one's height, has moved since.
/// A pool lookup each, no store read. `None` when a connect or reorg holds
/// the pool or overlaps the read, or when the blocking read fails.
async fn pool_status_changed(
    query: &Arc<Query>,
    mempool: Option<Arc<MempoolHub>>,
    sent: Vec<SentPool>,
) -> Option<Vec<([u8; 32], u32)>> {
    let Some(mp) = mempool else {
        return Some(Vec::new());
    };
    if sent.is_empty() {
        return Some(Vec::new());
    }
    let q = Arc::clone(query);
    budgeted_blocking(query, move || {
        joined_read_once(&q, Some(&mp), HoldWait::Never, |read| {
            sent.iter()
                .filter(|((txid, vout), was)| {
                    read.pool_outpoint(&chain_outpoint(*txid, *vout)) != *was
                })
                .map(|(op, _)| *op)
                .collect()
        })
        .ok()
    })
    .await
    .ok()
    .flatten()
}

/// Txids a block created and outpoints it spent: the outpoint
/// subscriptions whose status that block can change.
#[doc(hidden)]
pub struct OutpointTouch {
    created: HashSet<[u8; 32]>,
    spent: HashSet<([u8; 32], u32)>,
}

impl OutpointTouch {
    fn touches(&self, op: &([u8; 32], u32)) -> bool {
        self.created.contains(&op.0) || self.spent.contains(op)
    }
}

/// A point in a coin read where a test can act: move the tip, or fail the read.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OutpointReadStep {
    /// [`block_outpoint_touch`] after the header read.
    TouchHeader,
    /// The start of [`outpoint_status`].
    StatusStart,
    /// [`outpoint_status`] after the confirmed spender read.
    StatusSpender,
    /// Between the settle sample and the settle check: after the confirmed
    /// read of `blockchain.scripthash.get_balance`, after the status read of
    /// `blockchain.scripthash.subscribe`, and before the lookup of
    /// `blockchain.transaction.get`.
    SettledRead,
}

#[cfg(all(debug_assertions, feature = "testutil"))]
type OutpointReadHook = Box<dyn FnOnce(&Query) -> Result<(), String> + Send>;

#[cfg(all(debug_assertions, feature = "testutil"))]
static OUTPOINT_READ_HOOKS: std::sync::Mutex<Vec<(usize, OutpointReadStep, OutpointReadHook)>> =
    std::sync::Mutex::new(Vec::new());

/// Run `hook` once, the next time `step` is reached on this store, on
/// whichever thread reaches it. An `Err` fails that read. Debug builds only.
#[cfg(all(debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn set_outpoint_read_hook_for_test(
    query: &Query,
    step: OutpointReadStep,
    hook: impl FnOnce(&Query) -> Result<(), String> + Send + 'static,
) {
    OUTPOINT_READ_HOOKS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((std::ptr::from_ref(query) as usize, step, Box::new(hook)));
}

#[cfg(all(debug_assertions, feature = "testutil"))]
fn outpoint_read_step(query: &Query, step: OutpointReadStep) -> Result<(), String> {
    let key = std::ptr::from_ref(query) as usize;
    let hook = {
        let mut hooks = OUTPOINT_READ_HOOKS
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        hooks
            .iter()
            .position(|(k, s, _)| *k == key && *s == step)
            .map(|i| hooks.remove(i).2)
    };
    hook.map_or(Ok(()), |hook| hook(query))
}

#[cfg(not(all(debug_assertions, feature = "testutil")))]
fn outpoint_read_step(_query: &Query, _step: OutpointReadStep) -> Result<(), String> {
    Ok(())
}

/// The touch set of the active block at `height`, built once per block for
/// every connection: (store, height, block hash) → set. `None` when the
/// block cannot be read (for example its bodies were pruned).
async fn block_outpoint_touch(query: &Arc<Query>, height: u32) -> Option<Arc<OutpointTouch>> {
    type Cached = Option<(usize, u32, [u8; 32], Arc<OutpointTouch>)>;
    static LAST: std::sync::OnceLock<std::sync::Mutex<Cached>> = std::sync::OnceLock::new();
    let q = Arc::clone(query);
    budgeted_blocking(query, move || {
        let (fk, rec) = q.header_at_height(Height(height)).ok()??;
        outpoint_read_step(&q, OutpointReadStep::TouchHeader).ok()?;
        let store = Arc::as_ptr(&q) as usize;
        let last = LAST.get_or_init(|| std::sync::Mutex::new(None));
        if let Some((s, h, hash, touch)) = last.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
            if *s == store && *h == height && *hash == rec.hash {
                return Some(Arc::clone(touch));
            }
        }
        let created = q.header_txids(fk).ok()?.into_iter().collect();
        // Each input's parent and vout from the stored edges, and the
        // parents' txids: no block rebuild, so a pruned witness window does
        // not turn every tip into a full restatus.
        let mut edges = Vec::new();
        // By the header read above, not the height again: a reorg since
        // then must not put another block's spends under this hash.
        for tx in q.header_tx_fks(fk, None).ok()?? {
            for (parent, vout) in q.tx_prevouts_for_fk(tx).ok()? {
                if !parent.is_null() {
                    edges.push((parent, vout));
                }
            }
        }
        let parents: Vec<Fk> = edges.iter().map(|(parent, _)| *parent).collect();
        let txids = q.store().txids_get_many(&parents).ok()?;
        let spent = edges
            .iter()
            .zip(txids)
            .map(|((_, vout), txid)| txid.map(|t| (t, *vout)))
            .collect::<Option<_>>()?;
        let touch = Arc::new(OutpointTouch { created, spent });
        *last.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((store, height, rec.hash, Arc::clone(&touch)));
        Some(touch)
    })
    .await
    .ok()
    .flatten()
}

/// Last height of the scan chunk of `chunk` heights that starts at `from`,
/// at most `last`.
#[doc(hidden)]
pub fn sp_chunk_end(from: u32, last: u32, chunk: u32) -> u32 {
    from.saturating_add(chunk.saturating_sub(1)).min(last)
}

/// A subscription whose history is sent, and the last height scanned for it.
struct SpLive {
    sub: crate::silent_scan::SpSub,
    through: u32,
}

impl SpLive {
    /// First height a tip event still has to scan. Events can be missed or
    /// arrive late, so this is the height after the last scan, not the
    /// event's own. A reorg starts again above its fork.
    fn next_unscanned(&self, tip: &TipNotify) -> u32 {
        let next = self.through.saturating_add(1);
        match tip.reorg_from_height {
            Some(fork) => next.min(fork.saturating_add(1)),
            None => next,
        }
    }
}

/// One scanned chunk of a history scan.
struct SpScanStep {
    hits: Vec<Value>,
    /// Last height scanned so far.
    through: u32,
    /// Share of the heights scanned. 1.0 only once `through` is the tip.
    progress: f64,
}

/// A history scan running beside the session. Dropping it stops the scan
/// before its next chunk and frees its slot.
struct SpScanRun {
    sub: crate::silent_scan::SpSub,
    steps: tokio::sync::mpsc::Receiver<Result<SpScanStep, String>>,
    /// When the client last got a note of this scan.
    noted: Instant,
    /// First height whose step the session has not taken.
    next: u32,
    chunk: u32,
    task: OwnedTask<()>,
    /// This scan's share of [`ElectrumConfig::sp_scan_slots`].
    slot: tokio::sync::OwnedSemaphorePermit,
}

impl SpScanRun {
    /// Scan `from..=last` for `sub`, `chunk` heights a step.
    #[allow(clippy::too_many_arguments)] // call-site args stay unbundled
    fn start(
        query: &Arc<Query>,
        chain: &Arc<ChainParams>,
        sub: crate::silent_scan::SpSub,
        from: u32,
        last: u32,
        chunk: u32,
        slot: tokio::sync::OwnedSemaphorePermit,
    ) -> Self {
        let (steps, task) = Self::spawn(query, chain, &sub, from, last, chunk);
        Self {
            sub,
            steps,
            noted: Instant::now(),
            next: from,
            chunk,
            task,
            slot,
        }
    }

    /// Scan again from `from`, in the same slot. The old task is aborted
    /// and a step it had queued is dropped.
    fn restart(&mut self, query: &Arc<Query>, chain: &Arc<ChainParams>, from: u32, last: u32) {
        let (steps, task) = Self::spawn(query, chain, &self.sub, from, last, self.chunk);
        self.steps = steps;
        self.task = task;
        self.next = from;
    }

    fn spawn(
        query: &Arc<Query>,
        chain: &Arc<ChainParams>,
        sub: &crate::silent_scan::SpSub,
        from: u32,
        last: u32,
        chunk: u32,
    ) -> (
        tokio::sync::mpsc::Receiver<Result<SpScanStep, String>>,
        OwnedTask<()>,
    ) {
        // One step of slack: the scan reads the next chunk while the session
        // writes this one, and no further ahead of a slow client.
        let (tx, steps) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(run_sp_scan(
            Arc::clone(query),
            Arc::clone(chain),
            sub.clone(),
            from,
            last,
            chunk,
            tx,
        ));
        (steps, OwnedTask(task))
    }
}

/// The address of the first scan with a step ready, and that step: a chunk,
/// the scan error, or `None` when the scan task died. Pending while no scan
/// has one. Cancel safe: a step stays queued until this returns it.
async fn next_sp_scan_step(
    scans: &mut [SpScanRun],
) -> (String, Option<Result<SpScanStep, String>>) {
    std::future::poll_fn(|cx| {
        for run in scans.iter_mut() {
            if let std::task::Poll::Ready(step) = run.steps.poll_recv(cx) {
                return std::task::Poll::Ready((run.sub.address.clone(), step));
            }
        }
        std::task::Poll::Pending
    })
    .await
}

/// A reorg replaced the heights above its fork, and a running scan may have
/// read them. Each scan starts again at the first replaced height, or at
/// the first height it has not sent when that is lower: a step still in
/// flight is dropped with the old task.
fn restart_sp_scans_after_reorg(
    scans: &mut [SpScanRun],
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    tip: &TipNotify,
) {
    let Some(fork) = tip.reorg_from_height else {
        return;
    };
    for run in scans.iter_mut() {
        let from = run.next.min(fork.saturating_add(1)).max(run.sub.start);
        // A range that ended above the new tip ends at the tip: the heights
        // above it are gone.
        let last = run
            .sub
            .end
            .map_or(tip.height, |end| end.min(tip.height))
            .max(from);
        run.restart(query, chain, from, last);
    }
}

/// Scan `from..=last`, `chunk` heights a step. A start with no end goes on
/// to the tip while it keeps moving. Stops when the receiver is gone.
async fn run_sp_scan(
    query: Arc<Query>,
    chain: Arc<ChainParams>,
    sub: crate::silent_scan::SpSub,
    mut from: u32,
    mut last: u32,
    chunk: u32,
    steps: tokio::sync::mpsc::Sender<Result<SpScanStep, String>>,
) {
    use crate::silent_scan::SP_SCAN_PERMITS;
    static PERMITS: Semaphore = Semaphore::const_new(SP_SCAN_PERMITS);
    loop {
        let end = sp_chunk_end(from, last, chunk);
        let permit = tokio::select! {
            permit = PERMITS.acquire() => permit,
            _ = steps.closed() => return,
        };
        let Ok(permit) = permit else {
            return;
        };
        let (q, c, piece) = (Arc::clone(&query), Arc::clone(&chain), sub.clone());
        let outcome = budgeted_blocking(&query, move || {
            let _sp = &permit;
            crate::silent_scan::scan_hits(&q, &c, &piece, from, end)
        })
        .await
        .unwrap_or_else(|e| Err(e.to_string()));
        let hits = match outcome {
            Ok(hits) => hits,
            Err(message) => {
                let _ = steps.send(Err(message)).await;
                return;
            }
        };
        if end == last && sub.end.is_none() {
            // Blocks connected since `last` was read are history too.
            last = query.tip_height().map_or(last, |tip| tip.0.max(last));
        }
        let progress = if end == last {
            1.0
        } else {
            f64::from(end - sub.start + 1) / (f64::from(last - sub.start) + 1.0)
        };
        let step = SpScanStep {
            hits,
            through: end,
            progress,
        };
        if steps.send(Ok(step)).await.is_err() || end == last {
            return;
        }
        from = end + 1;
    }
}

/// Frigate asks for a note with an empty history at regular intervals.
const SP_PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// Write one step of the history scan for `address`. The step at the tip
/// makes the subscription live.
async fn write_sp_scan_step<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &ChainParams,
    conn: &mut ElectrumConn,
    address: &str,
    step: Option<Result<SpScanStep, String>>,
) -> Result<(), std::io::Error> {
    let Some(run) = conn
        .sp_scans
        .iter_mut()
        .find(|run| run.sub.address == address)
    else {
        return Ok(());
    };
    let step = match step {
        Some(Ok(step)) => step,
        failed => {
            let message = match failed {
                Some(Err(message)) => message,
                _ => "silent payment scan stopped".to_string(),
            };
            let note = sp_scan_error_note(&run.sub, message);
            drop_sp_address(conn, address);
            return writer.line(note).await;
        }
    };
    run.next = step.through.saturating_add(1);
    let done = step.progress >= 1.0;
    if done || !step.hits.is_empty() || run.noted.elapsed() >= SP_PROGRESS_INTERVAL {
        writer
            .line(sp_history_note(&run.sub, step.progress, step.hits))
            .await?;
        run.noted = Instant::now();
    }
    if !done {
        return Ok(());
    }
    let mut live = SpLive {
        sub: run.sub.clone(),
        through: step.through,
    };
    drop_sp_address(conn, address);
    let tip = query.tip_height().map_or(live.through, |tip| tip.0);
    // A block whose tip event came before this step had no subscription.
    // Read what connected since, up to the end of a closed range: a scan
    // that a reorg cut short ends below it. The heights above a range were
    // not asked for.
    let wanted = live.sub.end.map_or(tip, |end| end.min(tip));
    if wanted > live.through
        && !emit_sp_tip(writer, query, chain, &live.sub, live.through + 1, wanted).await?
    {
        return Ok(());
    }
    // Also down: a step that finished above the chain tip scanned heights
    // a reorg removed, and the blocks that connect there are not scanned yet.
    live.through = tip;
    conn.sp_subs.push(live);
    Ok(())
}

/// Frigate notification: positional `[subscription, progress, history]`.
fn sp_history_note(sub: &crate::silent_scan::SpSub, progress: f64, history: Vec<Value>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "blockchain.silentpayments.subscribe",
        "params": [crate::silent_scan::subscribe_result(sub), progress, history],
    })
}

fn sp_scan_error_note(sub: &crate::silent_scan::SpSub, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "blockchain.silentpayments.subscribe",
        "params": {
            "subscription": crate::silent_scan::subscribe_result(sub),
            "error": {"code": 1, "message": message}
        }
    })
}

#[allow(clippy::too_many_arguments)] // matches handle_client call-site
pub async fn serve_tweaks_subscribe<R, W>(
    reader: &mut LineReader<R>,
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    peer: &SocketAddr,
    id: Value,
    params_v: &Value,
    min_dust: u64,
) -> Result<(), std::io::Error>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let req = match crate::tweaks::parse_req(params_v) {
        Ok(r) => r,
        Err(e) => {
            tweaks_sub_err(writer, peer, &id, params_v, 0, &e).await?;
            return Ok(());
        }
    };
    let tip = query.tip_height().map(|h| h.0);
    let last = crate::tweaks::last_height(req.start, req.count, tip);
    let t0 = Instant::now();
    let Some(last) = last else {
        return serve_tweaks_empty_last(
            writer, query, chain, peer, &id, params_v, req, t0, min_dust, tip,
        )
        .await;
    };
    let limits = crate::tweaks::subscribe_serve_limits(req.historical);
    let q = Arc::clone(query);
    let c = Arc::clone(chain);
    let start_h = req.start;
    let q_read = Arc::clone(&q);
    let c_read = Arc::clone(&c);
    let wave_fut = budgeted_blocking(&q, move || {
        crate::tweaks::first_subscribe_wave(&q_read, &c_read, start_h, last, limits, min_dust)
    });
    let wave = match wave_fut.await.unwrap_or_else(|e| Err(e.to_string())) {
        Ok(v) => v,
        Err(e) => {
            tweaks_sub_err(
                writer,
                peer,
                &id,
                params_v,
                t0.elapsed().as_millis() as u64,
                &e,
            )
            .await?;
            return Ok(());
        }
    };
    let wall_ms = t0.elapsed().as_millis() as u64;
    meter_dispatch_wall(t0.elapsed().as_micros() as u64);
    tweaks_sub_ok_log(peer, params_v, wall_ms);
    writer.rpc_result(&id, &wave.result_json).await?;
    writer.raw_lines(&wave.rest_notifies).await?;
    let mut next = req.start.saturating_add(wave.consumed.max(1));
    let limits = crate::tweaks::subscribe_serve_limits(req.historical);
    serve_tweaks_rest(
        reader, writer, query, chain, peer, last, limits, min_dust, t0, &mut next,
    )
    .await
}

/// After wave 0: more waves while the chunk is open, then Cake `done`.
#[allow(clippy::too_many_arguments)]
pub async fn serve_tweaks_rest<R, W>(
    reader: &mut LineReader<R>,
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    peer: &SocketAddr,
    last: u32,
    limits: rbitcoin_query::ThinTweakRangeLimits,
    min_dust: u64,
    t0: Instant,
    next: &mut u32,
) -> Result<(), std::io::Error>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let more = *next <= last;
    if crate::tweaks::chunk_still_open(t0.elapsed(), more) {
        serve_tweaks_follow_waves(
            reader, writer, query, chain, peer, last, limits, min_dust, t0, next,
        )
        .await?;
    }
    writer.line(crate::tweaks::done_notify()).await?;
    Ok(())
}

pub async fn tweaks_sub_err<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    peer: &SocketAddr,
    id: &Value,
    params_v: &Value,
    wall_ms: u64,
    e: &str,
) -> Result<(), std::io::Error> {
    if rbitcoin_log::api_log_active() {
        rbitcoin_log::api_call(
            "electrum",
            &peer.to_string(),
            "blockchain.tweaks.subscribe",
            &params_for_log("blockchain.tweaks.subscribe", params_v),
            wall_ms,
            Some(e),
        );
    }
    writer
        .line(json!({"jsonrpc":"2.0","id": id, "error": {"code": 1, "message": e}}))
        .await
}

#[doc(hidden)]
pub fn tweaks_sub_ok_log(peer: &SocketAddr, params_v: &Value, wall_ms: u64) {
    if rbitcoin_log::api_log_active() {
        rbitcoin_log::api_call(
            "electrum",
            &peer.to_string(),
            "blockchain.tweaks.subscribe",
            &params_for_log("blockchain.tweaks.subscribe", params_v),
            wall_ms,
            None,
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn serve_tweaks_empty_last<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    peer: &SocketAddr,
    id: &Value,
    params_v: &Value,
    req: crate::tweaks::TweakReq,
    t0: Instant,
    min_dust: u64,
    tip: Option<u32>,
) -> Result<(), std::io::Error> {
    let first =
        // `tip` is the read that already put `start` past the chain. A later
        // block must not build a map, so cut-through is not consulted.
        match crate::tweaks::height_map_json_with_tip(
            query, chain, req.start, tip, false, min_dust,
        ) {
            Ok(v) => v,
            Err(e) => {
                tweaks_sub_err(
                    writer,
                    peer,
                    id,
                    params_v,
                    t0.elapsed().as_millis() as u64,
                    &e,
                )
                .await?;
                return Ok(());
            }
        };
    serve_tweaks_empty_ok(writer, peer, id, params_v, t0, &first).await
}

pub async fn serve_tweaks_empty_ok<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    peer: &SocketAddr,
    id: &Value,
    params_v: &Value,
    t0: Instant,
    first: &str,
) -> Result<(), std::io::Error> {
    let wall_ms = t0.elapsed().as_millis() as u64;
    meter_dispatch_wall(t0.elapsed().as_micros() as u64);
    tweaks_sub_ok_log(peer, params_v, wall_ms);
    writer.rpc_result(id, first).await?;
    writer.line(crate::tweaks::done_notify()).await
}

#[allow(clippy::too_many_arguments)]
pub async fn serve_tweaks_follow_waves<R, W>(
    reader: &mut LineReader<R>,
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    chain: &Arc<ChainParams>,
    peer: &SocketAddr,
    last: u32,
    limits: rbitcoin_query::ThinTweakRangeLimits,
    min_dust: u64,
    t0: Instant,
    next: &mut u32,
) -> Result<(), std::io::Error>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let spawn_wave = |batch_start: u32| {
        let q = Arc::clone(query);
        let c = Arc::clone(chain);
        let lim = limits;
        let last_h = last;
        OwnedTask(tokio::spawn(async move {
            let permit = q.acquire_api_read(ApiSurface::Electrum).await;
            match tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let _g = BlockingRegion::enter();
                crate::tweaks::remaining_notify_lines(&q, &c, batch_start, last_h, lim, min_dust)
            })
            .await
            {
                Ok(v) => v,
                Err(e) => Err(e.to_string()),
            }
        }))
    };
    let mut batch_start = *next;
    let mut handle = spawn_wave(batch_start);
    loop {
        let batch = loop {
            match tweaks_wait_wave_or_ping(reader, writer, &mut handle.0).await? {
                TweaksWait::Wave(map) => break map,
                TweaksWait::Continue => continue,
                TweaksWait::Eof => return Ok(()),
            }
        };
        let batch = match batch {
            Ok(v) => v,
            Err(e) => {
                if rbitcoin_log::api_log_active() {
                    rbitcoin_log::api_call(
                        "electrum",
                        &peer.to_string(),
                        "blockchain.tweaks.subscribe",
                        &format!("[{batch_start},batch]"),
                        0,
                        Some(&e),
                    );
                }
                break;
            }
        };
        let n = batch.consumed.max(1);
        *next = batch_start.saturating_add(n);
        let more = *next <= last;
        let open = crate::tweaks::chunk_still_open(t0.elapsed(), more);
        if open {
            handle = spawn_wave(*next);
        }
        writer.raw_lines(&batch.lines).await?;
        if !open {
            break;
        }
        batch_start = *next;
    }
    Ok(())
}

#[doc(hidden)]
pub enum TweaksWait {
    Wave(Result<crate::tweaks::NotifyWave, String>),
    Continue,
    Eof,
}

/// Wait for the next wave and answer pings meanwhile. Every other line is
/// held, and the session answers it when the stream ends. With no room to
/// hold more, nothing is read, and the idle limit still ends the wait.
pub async fn tweaks_wait_wave_or_ping<R, W>(
    reader: &mut LineReader<R>,
    writer: &mut ConnWrite<W>,
    handle: &mut tokio::task::JoinHandle<Result<crate::tweaks::NotifyWave, String>>,
) -> Result<TweaksWait, std::io::Error>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let idle = writer.read_idle();
    let next = async {
        if reader.has_hold_room() {
            reader.read_socket_line().await
        } else {
            std::future::pending().await
        }
    };
    tokio::select! {
        biased;
        line = tokio::time::timeout(idle, next) => {
            match line {
                Ok(Ok(Some(l))) => {
                    if l.trim().is_empty() {
                        return Ok(TweaksWait::Continue);
                    }
                    match parse_electrum_request_line(&l) {
                        RequestLine::Value(req)
                            if req.get("method").and_then(|m| m.as_str())
                                == Some("server.ping") =>
                        {
                            let ping_id = req.get("id").cloned().unwrap_or(Value::Null);
                            writer
                                .line(json!({"jsonrpc":"2.0","id": ping_id, "result": null}))
                                .await?;
                        }
                        _ => reader.hold(l),
                    }
                    Ok(TweaksWait::Continue)
                }
                Ok(Ok(None)) => Ok(TweaksWait::Eof),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "idle timeout",
                )),
            }
        }
        map = &mut *handle => {
            Ok(TweaksWait::Wave(map.unwrap_or_else(|e| Err(e.to_string()))))
        }
    }
}

/// One connection's writes. Each write takes a fresh `idle` timeout (the
/// write stall bound). `read_idle` is how long the session waits for the
/// client's next request; it is `idle` until [`Self::with_read_idle`].
#[doc(hidden)]
pub struct ConnWrite<W> {
    inner: W,
    idle: Duration,
    read_idle: Duration,
}

impl<W> ConnWrite<W> {
    pub fn new(inner: W, idle: Duration) -> Self {
        Self {
            inner,
            idle,
            read_idle: idle,
        }
    }

    pub fn with_read_idle(self, read_idle: Duration) -> Self {
        Self { read_idle, ..self }
    }

    pub fn read_idle(&self) -> Duration {
        self.read_idle
    }
}

impl<W: AsyncWrite + Unpin> ConnWrite<W> {
    pub async fn line(&mut self, msg: Value) -> Result<(), std::io::Error> {
        write_line(&mut self.inner, msg, self.idle).await
    }

    pub async fn bytes(&mut self, bytes: &[u8]) -> Result<(), std::io::Error> {
        write_bytes_within(&mut self.inner, bytes, self.idle).await
    }

    pub async fn raw_lines(&mut self, lines: &[String]) -> Result<(), std::io::Error> {
        write_raw_lines(&mut self.inner, lines, self.idle).await
    }

    pub async fn rpc_result(
        &mut self,
        id: &Value,
        result_json: &str,
    ) -> Result<(), std::io::Error> {
        write_rpc_result(&mut self.inner, id, result_json, self.idle).await
    }
}

pub async fn write_bytes_within<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
    deadline: Duration,
) -> Result<(), std::io::Error> {
    let write = async {
        writer.write_all(bytes).await?;
        writer.flush().await?;
        Ok(())
    };
    match tokio::time::timeout(deadline, write).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "write timeout",
        )),
    }
}

pub async fn write_line<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: Value,
    deadline: Duration,
) -> Result<(), std::io::Error> {
    let mut s = crate::json_cpu::encode_json_body(Arc::new(msg))
        .await
        .map_err(|_| std::io::Error::other("json encode join failed"))?;
    s.push(b'\n');
    write_bytes_within(writer, &s, deadline).await
}

/// A status read of one subscribed scripthash.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ShNote {
    pub sh: [u8; 32],
    pub status: String,
    /// The [`pool_side`] of the rows in that status.
    pub pool: String,
}

/// The status of a script's pool rows alone, `""` when it has none.
#[doc(hidden)]
pub fn pool_side(read: &JoinedRead<'_>, sh: &[u8; 32]) -> String {
    scripthash_status(&pool_rows(read, sh))
}

/// The statuses of `subs`, each given with the [`pool_side`] it last read.
/// With `heights`, only of those a block at one of them touches or whose pool
/// side moved.
fn restatus_notes(
    read: &JoinedRead<'_>,
    subs: &[([u8; 32], String)],
    heights: Option<&[u32]>,
) -> Vec<ShNote> {
    let mut out = Vec::new();
    // Each height's touch set is the block's scripthashes, kept for recent
    // blocks and shared by every connection ([`Query::block_touch`]); a sub
    // is checked by a set lookup. A height whose set cannot be read could
    // have touched any script, so every sub is read again.
    let mut touches: Option<Option<Vec<Arc<rbitcoin_query::BlockTouch>>>> = None;
    for (sh, last_pool) in subs {
        let hit = match heights {
            _ if pool_side(read, sh) != *last_pool => true,
            None => true,
            Some(hs) => touches
                .get_or_insert_with(|| {
                    hs.iter()
                        .map(|h| read.query().block_touch(Height(*h)))
                        .collect::<Result<Vec<_>, _>>()
                        .ok()
                })
                .as_ref()
                .is_none_or(|ts| ts.iter().any(|t| t.touches(sh))),
        };
        if !hit {
            continue;
        }
        if let Ok((status, pool)) = scripthash_status_full(read, sh, &mut None) {
            out.push(ShNote {
                sh: *sh,
                status,
                pool,
            });
        }
    }
    out
}

/// [`restatus_notes`] read while no connect or reorg holds the pool, else
/// `None`.
#[doc(hidden)]
pub fn settled_restatus_notes(
    query: &Query,
    mempool: Option<&MempoolHub>,
    subs: &[([u8; 32], String)],
    heights: Option<&[u32]>,
) -> Option<Vec<ShNote>> {
    // A degraded or rebuilding index reads as an empty history. Pushing that
    // would tell a wallet its address emptied, so hold instead: the caller
    // reads every sub again once the index serves.
    // A read that a fault or an unlink batch overlapped is held the same way.
    let sh_guard = query.sh_read_enter()?;
    let notes = joined_read_once(query, mempool, HoldWait::Never, |read| {
        restatus_notes(read, subs, heights)
    })
    .ok()?;
    sh_guard.still_valid().then_some(notes)
}

#[doc(hidden)]
pub const TICK_SCAN_MAX_GAP: u32 = 32;

// `seen == now` already returned, so `>=` matches `>`.
fn tick_forward(b: u32, a: u32) -> bool {
    b > a
}

#[doc(hidden)]
pub fn tick_scan(seen: Option<u32>, now: Option<u32>) -> Option<Option<Vec<u32>>> {
    if seen == now {
        return None;
    }
    match (seen, now) {
        (Some(a), Some(b)) if tick_forward(b, a) => {
            let gap = b.saturating_sub(a);
            if gap > TICK_SCAN_MAX_GAP {
                Some(None)
            } else {
                Some(Some((a.saturating_add(1)..=b).collect()))
            }
        }
        _ => Some(None),
    }
}

// A same-sized leftover is not pushed. The sweep runs only once the map is larger.
fn last_sent_outgrew(last_sent: usize, subs: usize) -> bool {
    last_sent > subs
}

/// Backstop sweep of last-sent statuses for hashes no longer subscribed.
///
/// `scripthash.unsubscribe` already removes its entry exactly (post-dispatch),
/// so this only catches leftovers and only runs when `last_sent` outgrows the
/// sub set. Sweeping unconditionally on every push made each notification
/// O(subs), so a block touching many subs of a large wallet went quadratic.
#[doc(hidden)]
pub fn drop_unsubscribed_status(
    last_sent: &mut HashMap<[u8; 32], String>,
    sh_subs: &HashMap<[u8; 32], String>,
) {
    if last_sent_outgrew(last_sent.len(), sh_subs.len()) {
        last_sent.retain(|k, _| sh_subs.contains_key(k));
    }
}

/// Electrum status on the wire: `null` for a script with no history, else the
/// hex digest. Internally "no history" is the empty string, so dedup compares
/// one type.
#[doc(hidden)]
pub fn status_json(status: String) -> Value {
    if status.is_empty() {
        Value::Null
    } else {
        Value::String(status)
    }
}

/// Remember the status a `scripthash.subscribe` reply sent, so the next push
/// for an unchanged hash (including a still-empty one) is deduplicated.
#[doc(hidden)]
pub fn record_sent_status(last_sent: &mut HashMap<[u8; 32], String>, sh: [u8; 32], sent: &Value) {
    match sent {
        Value::Null => {
            last_sent.insert(sh, String::new());
        }
        Value::String(s) => {
            last_sent.insert(sh, s.clone());
        }
        _ => {}
    }
}

#[doc(hidden)]
pub fn take_new_status(
    last_sent: &mut HashMap<[u8; 32], String>,
    sh_subs: &HashMap<[u8; 32], String>,
    sh: [u8; 32],
    status: String,
) -> Option<String> {
    drop_unsubscribed_status(last_sent, sh_subs);
    if last_sent.get(&sh) == Some(&status) {
        return None;
    }
    last_sent.insert(sh, status.clone());
    Some(status)
}

/// Push the statuses that changed. `false` when a connect or reorg held the
/// pool during the read: nothing was pushed, and the caller reads again.
pub async fn emit_sh_notes<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    query: &Arc<Query>,
    mempool: Option<Arc<MempoolHub>>,
    sh_subs: &mut HashMap<[u8; 32], String>,
    last_sent: &mut HashMap<[u8; 32], String>,
    heights: Option<Vec<u32>>,
) -> Result<bool, std::io::Error> {
    let q = Arc::clone(query);
    let subs: Vec<_> = sh_subs.iter().map(|(sh, p)| (*sh, p.clone())).collect();
    let notes = budgeted_blocking(query, move || {
        settled_restatus_notes(&q, mempool.as_deref(), &subs, heights.as_deref())
    })
    .await
    .ok()
    .flatten();
    let Some(notes) = notes else {
        return Ok(false);
    };
    push_sh_notes(writer, sh_subs, last_sent, notes).await?;
    Ok(true)
}

/// Push each status in `notes` that differs from the last one sent.
#[doc(hidden)]
pub async fn push_sh_notes<W: AsyncWrite + Unpin>(
    writer: &mut ConnWrite<W>,
    sh_subs: &mut HashMap<[u8; 32], String>,
    last_sent: &mut HashMap<[u8; 32], String>,
    notes: Vec<ShNote>,
) -> Result<(), std::io::Error> {
    for ShNote { sh, status, pool } in notes {
        if let Some(last_pool) = sh_subs.get_mut(&sh) {
            *last_pool = pool;
        }
        let Some(status) = take_new_status(last_sent, sh_subs, sh, status) else {
            continue;
        };
        let msg = json!({
            "jsonrpc": "2.0",
            "method": "blockchain.scripthash.subscribe",
            "params": [hash_hex_rev(&sh), status_json(status)]
        });
        writer.line(msg).await?;
    }
    Ok(())
}

pub async fn write_raw_line<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &str,
    deadline: Duration,
) -> Result<(), std::io::Error> {
    let mut bytes = Vec::with_capacity(msg.len() + 1);
    bytes.extend_from_slice(msg.as_bytes());
    bytes.push(b'\n');
    write_bytes_within(writer, &bytes, deadline).await
}

pub async fn write_raw_lines<W: AsyncWrite + Unpin>(
    writer: &mut W,
    lines: &[String],
    deadline: Duration,
) -> Result<(), std::io::Error> {
    if lines.is_empty() {
        return Ok(());
    }
    let mut n = 0usize;
    for l in lines {
        n = n.saturating_add(l.len()).saturating_add(1);
    }
    let mut buf = Vec::with_capacity(n);
    for l in lines {
        buf.extend_from_slice(l.as_bytes());
        buf.push(b'\n');
    }
    write_bytes_within(writer, &buf, deadline).await
}

pub async fn write_rpc_result<W: AsyncWrite + Unpin>(
    writer: &mut W,
    id: &Value,
    result_json: &str,
    deadline: Duration,
) -> Result<(), std::io::Error> {
    let mut s = String::with_capacity(result_json.len() + 48);
    s.push_str("{\"jsonrpc\":\"2.0\",\"id\":");
    s.push_str(&serde_json::to_string(id).unwrap_or_else(|_| "null".into()));
    s.push_str(",\"result\":");
    s.push_str(result_json);
    s.push('}');
    write_raw_line(writer, &s, deadline).await
}

/// Broadcast and test-accept run scripts on `rbtc-scripts-*` and must not
/// take a blocking thread.
fn method_awaits_scripts(method: &str) -> bool {
    matches!(
        method,
        "blockchain.transaction.broadcast"
            | "blockchain.transaction.broadcast_package"
            | "blockchain.transaction.testmempoolaccept"
    )
}

/// Instant methods that must stay on the connection task so a 1-worker runtime
/// can answer `server.ping` while another socket is in `spawn_blocking`.
#[doc(hidden)]
pub fn method_stays_on_worker(method: &str) -> bool {
    matches!(
        method,
        "server.ping"
            | "server.version"
            | "server.banner"
            | "server.donation_address"
            | "server.features"
            | "server.peers.subscribe"
            | "blockchain.relayfee"
            | "blockchain.scripthash.unsubscribe"
    )
}

/// Methods that only edit the connection's own subscription set. They read no
/// index file, so a degraded, rebuilding or frozen index does not stop them.
fn method_is_sh_state_only(method: &str) -> bool {
    method == "blockchain.scripthash.unsubscribe"
}

/// One attempt at an SH read. The guard is held for the whole attempt, so the
/// rebuild's wipe waits for it, and each attempt of a [`joined_read`] takes a
/// new one: an unlink batch that a reorg ran under the first is no reason to
/// refuse the second.
fn sh_attempt<T>(
    query: &Query,
    sh_join: &mut Option<Arc<ShJoinSlot>>,
    f: impl FnOnce(&mut Option<Arc<ShJoinSlot>>) -> Result<T, String>,
) -> Result<T, String> {
    let guard = query
        .sh_read_enter()
        .ok_or_else(|| query.sh_unavailable_message().to_string())?;
    let out = f(sh_join);
    settle_sh_attempt(guard, query, sh_join, out)
}

/// Close one SH read. A guard gone stale means a fault, a rebuild step or
/// an unlink batch overlapped the read: the reply is the 503, and the join the
/// read filled goes too. It can be short (creates still queued when a fault
/// cleared them), and a cache hit checks only the tip, so after a rebuild at
/// the same tip it would be served as whole.
#[doc(hidden)]
pub fn settle_sh_attempt<T>(
    guard: rbitcoin_query::ShReadGuard,
    query: &Query,
    sh_join: &mut Option<Arc<ShJoinSlot>>,
    out: Result<T, String>,
) -> Result<T, String> {
    if guard.still_valid() {
        return out;
    }
    *sh_join = None;
    Err(query.sh_unavailable_message().to_string())
}

/// A subscriber tick while the index cannot serve is skipped. `rescan` is set
/// so that every sub is read again once it serves, whatever changed meanwhile.
#[doc(hidden)]
pub fn sh_tick_blocked(query: &Query, rescan: &mut bool) -> bool {
    if query.sh_history_available() {
        return false;
    }
    *rescan = true;
    true
}

#[doc(hidden)]
pub fn method_needs_sh_index(method: &str) -> bool {
    method.starts_with("blockchain.scripthash.")
}

/// Chain-tip stamp and a trailing `asof:` share this set. A method that
/// stamps without accepting asof has to split the list on purpose.
#[doc(hidden)]
pub fn method_stamps_chain_tip(method: &str) -> bool {
    matches!(
        method,
        "blockchain.scripthash.get_history"
            | "blockchain.scripthash.get_balance"
            | "blockchain.scripthash.listunspent"
            | "blockchain.transaction.get"
            | "blockchain.transaction.get_merkle"
    )
}

#[doc(hidden)]
pub fn rpc_result(id: &Value, result: &Value, view: Option<&ChainView>) -> Value {
    let mut obj = json!({"jsonrpc":"2.0","id": id, "result": result});
    if let Some(v) = view {
        obj["chain_tip"] = json!(hash_hex_rev(&v.hash));
        obj["chain_tip_height"] = json!(v.height.0);
    }
    obj
}

#[doc(hidden)]
pub fn electrum_pin_kind(method: &str) -> ChainViewKind {
    if method.starts_with("blockchain.scripthash.") {
        ChainViewKind::ScriptHash
    } else {
        ChainViewKind::Tip
    }
}

/// Run `f` at the request's view: the `asof` block, or a pin of the live tip.
/// [`joined_read`] runs it again, on a new pin, while the tip moves under it.
#[doc(hidden)]
pub fn electrum_at_chain_view(
    query: &Query,
    mempool: Option<&MempoolHub>,
    method: &str,
    params: &Value,
    mut f: impl FnMut(&JoinedRead<'_>, &Value) -> Result<Value, String>,
) -> (Result<Value, String>, Option<ChainView>) {
    let kind = electrum_pin_kind(method);
    match take_trailing_asof(method, params) {
        Ok((stripped, Some(hash))) => match query.pin_view(kind, Some(&hash)) {
            Ok(Some(view)) => match joined_read_at(query, view, |read| f(read, &stripped)) {
                Ok(out) => (out, Some(view)),
                Err(ReadRefused::Store(e)) => (Err(e.to_string()), None),
                Err(_) => (Err("asof not on chain".into()), None),
            },
            Ok(None) => (Err("asof not on chain".into()), None),
            Err(e) => (Err(e.to_string()), None),
        },
        Ok((stripped, None)) => {
            let pool = mempool.filter(|_| meets_pool(method, &stripped));
            joined_read(query, pool, |read| match read.pin(kind) {
                Ok(view) => (f(read, &stripped), view),
                Err(e) => (Err(e.to_string()), None),
            })
            .unwrap_or_else(|e| match e {
                StoreError::Stale(moved) => (Err(moved.into()), None),
                e => (Err(e.to_string()), None),
            })
        }
        Err(e) => (Err(e), None),
    }
}

/// Whether a stamped method's read asks the pool. A merkle proof and a history
/// window that ends at a height do not, so they do not wait out a hold.
fn meets_pool(method: &str, params: &Value) -> bool {
    match method {
        "blockchain.transaction.get_merkle" => false,
        "blockchain.scripthash.get_history" => {
            parse_get_history_window(params).is_ok_and(|(_, include_mempool)| include_mempool)
        }
        _ => true,
    }
}

/// One request that runs on the calling thread, and the tip it was answered
/// at when its method stamps one ([`method_stamps_chain_tip`]).
#[doc(hidden)]
pub fn dispatch_stamped(
    method: &str,
    params: &Value,
    query: &Query,
    config: &ElectrumConfig,
    chain: &ChainParams,
    mempool: Option<&MempoolHub>,
    conn: &mut ElectrumConn,
) -> (Result<Value, String>, Option<ChainView>) {
    // Refused before any pin, so a leftover watermark does not choose the
    // error. `unsubscribe` edits the connection's own set: a rebuild is no
    // reason to refuse it, `--sh-index` off still is.
    let serves = !method_needs_sh_index(method)
        || if method_is_sh_state_only(method) {
            query.sh_index_enabled()
        } else {
            query.sh_history_available()
        };
    if !serves {
        return (Err(query.sh_unavailable_message().to_string()), None);
    }
    if !method_stamps_chain_tip(method) {
        let out = dispatch_method(method, params, query, config, chain, mempool, conn);
        return (out, None);
    }
    electrum_at_chain_view(query, mempool, method, params, |read, params| {
        if method_needs_sh_index(method) {
            sh_attempt(query, &mut conn.sh_join, |slot| {
                read_at_view(read, method, params, chain, slot)
            })
        } else {
            read_at_view(read, method, params, chain, &mut conn.sh_join)
        }
    })
}

/// [`dispatch_stamped`] without the tip.
#[doc(hidden)]
pub fn dispatch_with_join(
    method: &str,
    params: &Value,
    query: &Query,
    config: &ElectrumConfig,
    chain: &ChainParams,
    mempool: Option<&MempoolHub>,
    conn: &mut ElectrumConn,
) -> Result<Value, String> {
    dispatch_stamped(method, params, query, config, chain, mempool, conn).0
}

#[doc(hidden)]
pub fn features_hosts_json(config: &ElectrumConfig) -> Value {
    match config.onion_tcp.get() {
        Some((host, port)) => json!({ host: { "tcp_port": port } }),
        None => json!({}),
    }
}

fn decode_broadcast_tx(raw_hex: &str) -> Result<bitcoin::Transaction, String> {
    let raw = decode_hex_bytes(raw_hex)?;
    if raw.len() > 4_000_000 {
        return Err("transaction too large".into());
    }
    bitcoin::consensus::deserialize(&raw).map_err(|e| e.to_string())
}

fn broadcast_tx_from_params(
    params: &Value,
    config: &ElectrumConfig,
) -> Result<bitcoin::Transaction, String> {
    let raw_hex = param_str(params, 0)?;
    if raw_hex.len() > config.max_broadcast_hex {
        return Err(format!(
            "transaction hex too large (max {} chars)",
            config.max_broadcast_hex
        ));
    }
    decode_broadcast_tx(raw_hex)
}

/// Accept one raw tx, with script verify awaited on the connection task. A tx
/// whose txid is already pooled answers the txid too. A refusal is the
/// message `sendrawtransaction` gives, which electrs forwards from Core, at
/// electrs's daemon-error code.
pub(crate) async fn broadcast_raw_tx_async(
    params: &Value,
    config: &ElectrumConfig,
    mempool: Option<&Arc<MempoolHub>>,
) -> Result<Value, ReplyError> {
    let tx = broadcast_tx_from_params(params, config)?;
    let mp = mempool
        .ok_or_else(|| "mempool not available".to_string())?
        .clone();
    let txid = tx.compute_txid();
    let budget = mp.query.api_read_budget();
    rbitcoin_net::with_store_budget(budget, ApiSurface::Electrum, mp.broadcast_client_async(tx))
        .await
        .map_err(|reject| ReplyError::daemon(reject.message))?;
    Ok(json!(txid.to_string()))
}

/// A refused package: the reason, and the member it belongs to when that
/// member failed on its own.
struct PackageRefusal {
    member: Option<bitcoin::Txid>,
    message: String,
    /// `submitpackage`'s words, where they are not `sendrawtransaction`'s.
    in_package: Option<&'static str>,
}

impl PackageRefusal {
    fn of(member: &bitcoin::Transaction, reject: rbitcoin_net::BroadcastReject) -> Self {
        Self {
            member: Some(member.compute_txid()),
            message: reject.message,
            in_package: None,
        }
    }
}

/// Electrum 1.6 non-verbose refusal: `{"success": false, "errors": [...]}`.
/// A refusal of the whole package lists every member.
fn package_refused_value(members: &[bitcoin::Txid], refusal: PackageRefusal) -> Value {
    let named = refusal
        .member
        .as_ref()
        .map_or(members, std::slice::from_ref);
    let errors: Vec<Value> = named
        .iter()
        .map(|txid| json!({ "txid": txid.to_string(), "error": refusal.message }))
        .collect();
    json!({ "success": false, "errors": errors })
}

/// Core's `submitpackage` object, which Electrum 1.6 answers with `verbose`.
fn package_verbose_value(
    mp: &MempoolHub,
    txs: &[bitcoin::Transaction],
    admitted: &Result<PackageAdmitted, PackageRefusal>,
) -> Value {
    use rbitcoin_rpc::methods::mempool as rpc;
    match admitted {
        Ok(admitted) => rpc::submitpackage_accepted_result(mp, txs, admitted),
        Err(refusal) => match refusal.member {
            Some(member) => {
                let error = refusal.in_package.unwrap_or(&refusal.message);
                rpc::submitpackage_refused_result(txs, "transaction failed", Some((member, error)))
            }
            None => rpc::submitpackage_refused_result(txs, &refusal.message, None),
        },
    }
}

/// Accept a package, with each member's scripts awaited on the connection task.
/// A refused package is a result, not an error (Electrum 1.6). `verbose`
/// picks the shape of the reply only.
pub(crate) async fn broadcast_package_async(
    params: &Value,
    config: &ElectrumConfig,
    mempool: Option<&Arc<MempoolHub>>,
) -> Result<Value, ReplyError> {
    // `check_package_shape` below words the same refusal with the weight,
    // which needs every member decoded.
    let txs = param_hex_txs(params, config, "broadcast_package", |count| {
        ReplyError::daemon(format!("package too large count={count}"))
    })?;
    let verbose = params
        .as_array()
        .and_then(|a| a.get(1))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    // Count and weight before the fee walk. An over-size package never
    // hashes members against each other, and needs no mempool.
    if let Err(e) = MempoolHub::check_package_shape(&txs) {
        return Err(ReplyError::daemon(
            rbitcoin_net::BroadcastReject::of(&e).message,
        ));
    }
    let mp = mempool
        .ok_or_else(|| "mempool not available".to_string())?
        .clone();
    if verbose {
        let admitted = admit_broadcast_package(&mp, txs.clone()).await;
        let reply = move || package_verbose_value(&mp, &txs, &admitted);
        return Ok(rbitcoin_net::off_pool(reply).await);
    }
    let members: Vec<bitcoin::Txid> = txs.iter().map(|tx| tx.compute_txid()).collect();
    Ok(match admit_broadcast_package(&mp, txs).await {
        Ok(_) => json!({ "success": true }),
        Err(refusal) => package_refused_value(&members, refusal),
    })
}

/// The version and fee screens, then the atomic package admit.
async fn admit_broadcast_package(
    mp: &Arc<MempoolHub>,
    txs: Vec<bitcoin::Transaction>,
) -> Result<PackageAdmitted, PackageRefusal> {
    if let Some(tx) = txs
        .iter()
        .find(|tx| rbitcoin_net::submit_tx_version_nonstandard(tx))
    {
        return Err(PackageRefusal::of(
            tx,
            rbitcoin_net::BroadcastReject::version(),
        ));
    }
    let mp_fee = Arc::clone(mp);
    let txs_fee = txs.clone();
    let budget = mp.query.api_read_budget();
    // The package walk reads the chain, so it holds the Electrum store permit.
    let over_max = rbitcoin_net::with_store_budget(
        budget,
        ApiSurface::Electrum,
        rbitcoin_net::off_pool_budgeted(move || {
            // Admission refuses a member without a known fee, so its outputs
            // do not price a later member.
            let mut refused = std::collections::HashSet::new();
            txs_fee
                .iter()
                .find(|tx| {
                    if mp_fee.contains(&tx.compute_txid()) {
                        return false;
                    }
                    let over = if tx
                        .input
                        .iter()
                        .any(|i| refused.contains(&i.previous_output.txid))
                    {
                        None
                    } else {
                        rbitcoin_net::package_tx_fee_exceeds_max(
                            &mp_fee,
                            tx,
                            &txs_fee,
                            rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB,
                        )
                    };
                    if over.is_none() {
                        refused.insert(tx.compute_txid());
                    }
                    over == Some(true)
                })
                .cloned()
        }),
    )
    .await;
    if let Some(tx) = over_max {
        return Err(PackageRefusal {
            in_package: Some(rbitcoin_rpc::methods::mempool::SUBMITPACKAGE_OVER_MAX),
            ..PackageRefusal::of(&tx, rbitcoin_net::BroadcastReject::max_fee())
        });
    }
    let budget = mp.query.api_read_budget();
    rbitcoin_net::with_store_budget(budget, ApiSurface::Electrum, mp.accept_package_async(txs))
        .await
        .map_err(|r| PackageRefusal {
            member: r.member,
            message: rbitcoin_net::BroadcastReject::of(&r.error).message,
            in_package: None,
        })
}

/// The first param as hex transactions, at most `max_broadcast_hex` chars in all.
/// More than [`MempoolHub::max_package_count`] items is `too_many(len)`,
/// before any item is decoded.
fn param_hex_txs(
    params: &Value,
    config: &ElectrumConfig,
    method: &str,
    too_many: impl FnOnce(usize) -> ReplyError,
) -> Result<Vec<bitcoin::Transaction>, ReplyError> {
    let arr = params
        .as_array()
        .and_then(|a| a.first())
        .and_then(|v| v.as_array())
        .ok_or_else(|| format!("{method} expected array of hex txs"))?;
    if arr.len() > MempoolHub::max_package_count() {
        return Err(too_many(arr.len()));
    }
    let mut txs = Vec::with_capacity(arr.len());
    let mut total_hex = 0usize;
    for h in arr {
        let raw_hex = h
            .as_str()
            .ok_or_else(|| format!("{method} tx must be hex"))?;
        total_hex = total_hex.saturating_add(raw_hex.len());
        if total_hex > config.max_broadcast_hex {
            return Err("package hex too large".into());
        }
        txs.push(decode_broadcast_tx(raw_hex)?);
    }
    Ok(txs)
}

/// Electrum 1.7 row. `allowed` is absent when the whole package failed.
/// `reason` is present only when the tx is not allowed.
fn test_accept_row_json(row: &TestAcceptRow) -> Value {
    let mut out = json!({
        "txid": row.txid.to_string(),
        "wtxid": row.wtxid.to_string(),
    });
    match &row.verdict {
        TestAcceptVerdict::Allowed { .. } => out["allowed"] = json!(true),
        TestAcceptVerdict::Rejected { reason, .. } => {
            out["allowed"] = json!(false);
            out["reason"] = json!(reason);
        }
        TestAcceptVerdict::PackageError(msg) => out["reason"] = json!(msg),
    }
    out
}

/// `blockchain.transaction.testmempoolaccept`: Core `testmempoolaccept`
/// with its default `maxfeerate`. Nothing stays in the pool.
async fn testmempoolaccept_async(
    params: &Value,
    config: &ElectrumConfig,
    mempool: Option<&Arc<MempoolHub>>,
) -> Result<Value, ReplyError> {
    let max = MempoolHub::max_package_count();
    let txs = param_hex_txs(params, config, "testmempoolaccept", |_| {
        format!("testmempoolaccept takes 1 to {max} transactions").into()
    })?;
    if txs.is_empty() || txs.len() > max {
        return Err(format!("testmempoolaccept takes 1 to {max} transactions").into());
    }
    let mp = mempool
        .ok_or_else(|| "mempool not available".to_string())?
        .clone();
    let budget = mp.query.api_read_budget();
    let rows = rbitcoin_net::with_store_budget(
        budget,
        ApiSurface::Electrum,
        mp.test_accept_rows_async(
            txs,
            rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB,
        ),
    )
    .await;
    Ok(json!(rows
        .iter()
        .map(test_accept_row_json)
        .collect::<Vec<_>>()))
}

/// The arms of [`method_stamps_chain_tip`]. Each answers from `read` alone:
/// its view, and its look at the pool.
fn read_at_view(
    read: &JoinedRead<'_>,
    method: &str,
    params: &Value,
    chain: &ChainParams,
    sh_join: &mut Option<Arc<ShJoinSlot>>,
) -> Result<Value, String> {
    let query = read.query();
    let store_err = |e: StoreError| e.to_string();
    match method {
        "blockchain.scripthash.get_history" => history_at_view(read, params, sh_join),
        "blockchain.scripthash.get_balance" => {
            let sh = param_scripthash(params, 0)?;
            let mut b = match read.view() {
                Some(view) if read.is_at_block() => query.scripthash_balance_in(&sh, &view),
                Some(view) => query.scripthash_balance_slot_in(&sh, sh_join, &view),
                None => query.scripthash_balance_slot(&sh, sh_join),
            }
            .map_err(store_err)?;
            outpoint_read_step(query, OutpointReadStep::SettledRead)?;
            if !read.is_at_block() {
                b.unconfirmed = read.pool_script_delta(&sh).map_err(store_err)?;
            }
            Ok(json!({"confirmed": b.confirmed, "unconfirmed": b.unconfirmed}))
        }
        "blockchain.scripthash.listunspent" => {
            let sh = param_scripthash(params, 0)?;
            let u =
                crate::unspent::scripthash_utxos(read, &sh, sh_join, true).map_err(store_err)?;
            Ok(u.iter()
                .map(|x| {
                    json!({
                        "tx_hash": txid_hex(&x.tx_hash),
                        "tx_pos": x.tx_pos,
                        "height": x.height,
                        "value": x.value,
                    })
                })
                .collect())
        }
        "blockchain.transaction.get" => transaction_at_view(read, params, chain),
        "blockchain.transaction.get_merkle" => {
            let txid = param_txid(params, 0)?;
            let height = param_u32(params, 1)?;
            if read.view().is_some_and(|view| height > view.height.0) {
                return Err("asof not on chain".into());
            }
            let proof = query
                .merkle_proof(Height(height), &txid)
                .map_err(store_err)?;
            let merkle: Vec<String> = proof.merkle.iter().map(hash_hex_rev).collect();
            Ok(json!({
                "block_height": proof.block_height,
                "merkle": merkle,
                "pos": proof.pos,
            }))
        }
        _ => Err(format!("method not found: {method}")),
    }
}

fn history_at_view(
    read: &JoinedRead<'_>,
    params: &Value,
    sh_join: &mut Option<Arc<ShJoinSlot>>,
) -> Result<Value, String> {
    let query = read.query();
    let store_err = |e: StoreError| e.to_string();
    let sh = param_scripthash(params, 0)?;
    let (filter, include_mempool) = parse_get_history_window(params)?;
    let mut hist = match read.view() {
        Some(view) if read.is_at_block() => {
            query.scripthash_history_filtered_in(&sh, &filter, &view)
        }
        Some(view) => query.scripthash_history_filtered_slot_in(&sh, &filter, sh_join, &view),
        None => query.scripthash_history_filtered_slot(&sh, &filter, sh_join),
    }
    .map_err(store_err)?
    .rows;
    // Confirmed rows are height-asc from the filter. Mempool (if any) is
    // appended as a tail — Electrum Cash: only when to_height is -1/omitted.
    if include_mempool {
        append_pool_rows(&mut hist, pool_rows(read, &sh));
    }
    Ok(hist.iter().map(history_row_json).collect())
}

fn transaction_at_view(
    read: &JoinedRead<'_>,
    params: &Value,
    chain: &ChainParams,
) -> Result<Value, String> {
    let query = read.query();
    let store_err = |e: StoreError| e.to_string();
    let txid = param_txid(params, 0)?;
    let verbose = params
        .as_array()
        .and_then(|a| a.get(1))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    outpoint_read_step(query, OutpointReadStep::SettledRead)?;
    // The row that is confirmed at the pin, so a reorg of its block
    // also ends the pin. A stored row of a disconnected block is not
    // an answer, and the mempool's copy can have another witness.
    if let Some(tip) = read.view().map(|v| v.height) {
        if let Some((fk, _)) = query
            .tx_fk_height_by_txid_at(&txid, tip.0)
            .map_err(store_err)?
        {
            let map_missing = |e: StoreError| {
                if matches!(e, StoreError::Pruned { .. }) {
                    "pruned".to_string()
                } else {
                    e.to_string()
                }
            };
            if verbose {
                let tx = query.reconstruct_tx(fk).map_err(map_missing)?;
                return Ok(verbose_tx_from_tx(
                    query,
                    &tx,
                    &txid,
                    Some((fk, tip)),
                    chain.network,
                ));
            }
            let raw = query.tx_wire_bytes(fk).map_err(map_missing)?;
            return Ok(json!(rbitcoin_primitives::hex_encode(&raw)));
        }
    }
    use bitcoin::hashes::Hash;
    match read.pool_tx(&bitcoin::Txid::from_byte_array(txid)) {
        Some(tx) if verbose => Ok(verbose_tx_from_tx(query, &tx, &txid, None, chain.network)),
        Some(tx) => {
            let raw = bitcoin::consensus::serialize(&tx);
            Ok(json!(rbitcoin_primitives::hex_encode(&raw)))
        }
        None => Err(RAW_TX_NOT_FOUND.into()),
    }
}

fn dispatch_method(
    method: &str,
    params: &Value,
    query: &Query,
    config: &ElectrumConfig,
    chain: &ChainParams,
    mempool: Option<&MempoolHub>,
    conn: &mut ElectrumConn,
) -> Result<Value, String> {
    let protocol = conn.protocol.clone();
    let header_sub = &mut conn.header_sub;
    let sh_subs = &mut conn.sh_subs;
    let sh_join = &mut conn.sh_join;
    match method {
        "server.version" => {
            if conn.protocol.is_empty() {
                conn.protocol = negotiate_protocol(params)?;
            }
            Ok(json!([SERVER_VERSION, conn.protocol.as_str()]))
        }
        "server.ping" => Ok(Value::Null),
        "server.banner" => Ok(json!(config.banner)),
        "server.donation_address" => Ok(json!(config.donation_address)),
        "server.features" => Ok(json!({
            "genesis_hash": config.genesis_hash_hex,
            "hosts": features_hosts_json(config),
            "protocol_max": PROTOCOL_MAX,
            "protocol_min": PROTOCOL_MIN,
            "server_version": SERVER_VERSION,
            "hash_function": "sha256",
            "pruning": null,
            // Cake gates SP on version[0] containing "electrs", then probes the
            // tweaks method — not features. Other clients (and future Cake) can
            // still see SP here without a dummy RPC. Cake electrs does not
            // implement server.features.
            "silent_payments": [0],
            "tweaks": true,
            "chain_tip": true,
            "asof": true,
            "asof_protocol": PROTOCOL_ASOF,
        })),
        "blockchain.headers.subscribe" => {
            *header_sub = true;
            tip_header_obj(query)
        }
        "blockchain.block.header" => block_header(query, params),
        "blockchain.block.headers" => block_headers(query, params, protocol_ge_1_6(&protocol)),
        "blockchain.scripthash.subscribe" => {
            let sh = param_scripthash(params, 0)?;
            if !sh_subs.contains_key(&sh) && sh_subs.len() >= config.max_scripthash_subs {
                return Err(format!(
                    "too many scripthash subscriptions (max {})",
                    config.max_scripthash_subs
                ));
            }
            // Subscribed only once the read is an answer.
            let (status, pool) = joined_read(query, mempool, |read| {
                sh_attempt(query, sh_join, |slot| {
                    let status = scripthash_status_full(read, &sh, slot)?;
                    outpoint_read_step(query, OutpointReadStep::SettledRead)?;
                    Ok(status)
                })
            })
            .map_err(|e| e.to_string())??;
            sh_subs.insert(sh, pool);
            Ok(status_json(status))
        }
        "blockchain.scripthash.unsubscribe" => {
            let sh = param_scripthash(params, 0)?;
            Ok(json!(sh_subs.remove(&sh).is_some()))
        }
        "blockchain.scripthash.get_mempool" => {
            let sh = param_scripthash(params, 0)?;
            joined_read(query, mempool, |read| {
                sh_attempt(query, sh_join, |_| {
                    let items = read.pool_script_txs(&sh);
                    let visible = if items.is_empty() {
                        None
                    } else {
                        query.sh_visible_through_height()
                    };
                    let mut arr = Vec::with_capacity(items.len());
                    for i in items {
                        let confirm = query
                            .sh_visible_confirm(&i.txid, visible)
                            .map_err(|e| e.to_string())?;
                        if confirm == rbitcoin_query::ShVisibleConfirm::Covered {
                            continue;
                        }
                        arr.push(json!({
                            "height": i.height,
                            "tx_hash": txid_hex(&i.txid),
                            "fee": i.fee,
                        }));
                    }
                    Ok(Value::Array(arr))
                })
            })
            .map_err(|e| e.to_string())?
        }
        "mempool.get_info" => {
            let inc = MempoolHub::relay_fee_btc_per_kb();
            let min_relay = mempool
                .map(|m| m.min_relay_sat_kvb() as f64 / 100_000_000.0)
                .unwrap_or(inc);
            let floor = mempool
                .map(|m| m.fee_floor_sat_kvb() as f64 / 100_000_000.0)
                .unwrap_or(inc);
            let unbroadcast = mempool.map(|m| m.unbroadcast_count()).unwrap_or(0);
            Ok(json!({
                "minrelaytxfee": min_relay,
                "mempoolminfee": floor,
                "incrementalrelayfee": inc,
                "unbroadcastcount": unbroadcast,
            }))
        }
        "blockchain.outpoint.get_status" => {
            outpoint_status(query, mempool, params).map(|s| s.to_json())
        }
        "blockchain.outpoint.subscribe" => {
            let op = param_outpoint(params)?;
            let cap = config.max_scripthash_subs;
            if !conn.outpoint_subs.contains_key(&op) && conn.outpoint_subs.len() >= cap {
                return Err(format!("too many outpoint subscriptions (max {cap})"));
            }
            // Read before the status: a block that connects during the read
            // is above this watermark, so its tip restatuses the outpoint.
            let tip = query.tip_height().map(|h| h.0);
            // A read that fails leaves the subscriptions as they were.
            let status = outpoint_status(query, mempool, params)?;
            let first = conn.outpoint_subs.is_empty();
            conn.outpoint_subs.insert(op, status.pool);
            // With other subscriptions, an unset watermark is a pending
            // restatus of all of them, not a fresh connection.
            if first {
                conn.outpoint_tip = tip;
            }
            Ok(status.to_json())
        }
        "blockchain.outpoint.unsubscribe" => {
            let (txid, vout) = param_outpoint(params)?;
            Ok(json!(conn.outpoint_subs.remove(&(txid, vout)).is_some()))
        }
        "blockchain.silentpayments.unsubscribe" => {
            silentpayments_unsubscribe(conn, query, chain, params)
        }
        "blockchain.transaction.id_from_pos" => id_from_pos(query, params),
        "blockchain.estimatefee" => {
            let target = param_u32(params, 0).unwrap_or(2);
            let fee = mempool
                .and_then(|m| m.estimate_smart_fee_sat_kvb(target).1)
                .map_or(-1.0, |sat| sat as f64 / 100_000_000.0);
            Ok(json!(fee))
        }
        "blockchain.relayfee" => {
            let inc = MempoolHub::relay_fee_btc_per_kb();
            let fee = mempool
                .map(|m| m.fee_floor_sat_kvb() as f64 / 100_000_000.0)
                .unwrap_or(inc);
            Ok(json!(fee))
        }
        "mempool.get_fee_histogram" => {
            let hist = mempool.map(|m| m.fee_histogram()).unwrap_or_default();
            // Electrum: [fee_rate, vsize] pairs, highest rate first. The rate is
            // sat/vB (the snapshot's sat/kvB divided by 1,000, as Esplora's
            // `/mempool` sends it); each vsize is that bin's own size, as the
            // protocol's per-interval definition asks, not a running total.
            let arr: Vec<Value> = hist
                .into_iter()
                .map(|(rate_kvb, vsize)| {
                    let rate_sat_per_vb = (rate_kvb as f64) / 1000.0;
                    json!([rate_sat_per_vb, vsize])
                })
                .collect();
            Ok(Value::Array(arr))
        }
        "server.peers.subscribe" => Ok(json!([])),
        other => Err(format!("unknown method: {other}")),
    }
}

#[doc(hidden)]
pub fn tip_header_obj(query: &Query) -> Result<Value, String> {
    let tip = query
        .tip_height()
        .ok_or_else(|| "no chain tip".to_string())?;
    let hdr = query
        .wire_header_at_height(tip)
        .map_err(|e| e.to_string())?;
    Ok(json!({
        "hex": header_hex(&hdr),
        "height": tip.0,
    }))
}

#[doc(hidden)]
pub fn header_hex(hdr: &bitcoin::block::Header) -> String {
    let mut buf = Vec::new();
    hdr.consensus_encode(&mut buf).expect("header encode");
    rbitcoin_primitives::hex_encode(&(buf))
}

/// `blockchain.block.header(height, cp_height=0)`: the raw header, or with a
/// non-zero `cp_height` an object that adds its checkpoint proof.
fn block_header(query: &Query, params: &Value) -> Result<Value, String> {
    let height = param_u32(params, 0)?;
    let cp_height = param_cp_height(params, 1)?;
    let hdr = query
        .wire_header_at_height(Height(height))
        .map_err(|e| e.to_string())?;
    if cp_height == 0 {
        return Ok(json!(header_hex(&hdr)));
    }
    let mut proof = checkpoint_proof(query, cp_height, height, &hdr)?;
    proof.insert("header".into(), json!(header_hex(&hdr)));
    Ok(Value::Object(proof))
}

/// `blockchain.block.headers(start_height, count, cp_height=0)`: up to 2016
/// headers. With a non-zero `cp_height` and at least one header returned,
/// the last returned header's checkpoint proof is added.
fn block_headers(query: &Query, params: &Value, header_list: bool) -> Result<Value, String> {
    let start = param_u32(params, 0)?;
    let count = param_u32(params, 1)?.min(2016);
    let cp_height = param_cp_height(params, 2)?;
    let mut hexes = Vec::new();
    let mut last = None;
    for h in start..start.saturating_add(count) {
        match query.wire_header_at_height(Height(h)) {
            Ok(hdr) => {
                hexes.push(header_hex(&hdr));
                last = Some(hdr);
            }
            Err(_) => break,
        }
    }
    let n = hexes.len() as u32;
    let mut reply = serde_json::Map::new();
    reply.insert("count".into(), json!(n));
    reply.insert("max".into(), json!(2016));
    if header_list {
        reply.insert("headers".into(), json!(hexes));
    } else {
        reply.insert("hex".into(), json!(hexes.concat()));
    }
    if let Some(hdr) = last.filter(|_| cp_height != 0) {
        reply.extend(checkpoint_proof(query, cp_height, start + n - 1, &hdr)?);
    }
    Ok(Value::Object(reply))
}

/// `cp_height`, 0 when the client leaves it out.
fn param_cp_height(params: &Value, idx: usize) -> Result<u32, String> {
    match params.as_array().and_then(|a| a.get(idx)) {
        Some(_) => param_u32(params, idx),
        None => Ok(0),
    }
}

/// `branch` and `root` proving `hdr`, the best-chain header at `height`,
/// against the tree of block hashes `0..=cp_height`, in display hex. The
/// bounds are ElectrumX's: `height <= cp_height <= tip`.
fn checkpoint_proof(
    query: &Query,
    cp_height: u32,
    height: u32,
    hdr: &bitcoin::block::Header,
) -> Result<serde_json::Map<String, Value>, String> {
    let tip = query.tip_height().map_or(0, |t| t.0);
    if height > cp_height || cp_height > tip {
        return Err(format!(
            "require header height {height} <= cp_height {cp_height} <= chain height {tip}"
        ));
    }
    let leaf = bitcoin::hashes::Hash::to_byte_array(hdr.block_hash());
    let proof = query
        .header_merkle_proof(Height(cp_height), Height(height), leaf)
        .map_err(|e| e.to_string())?;
    let mut out = serde_json::Map::new();
    out.insert(
        "branch".into(),
        proof.branch.iter().map(hash_hex_rev).collect(),
    );
    out.insert("root".into(), json!(hash_hex_rev(&proof.root)));
    Ok(out)
}

pub fn param_u32(params: &Value, idx: usize) -> Result<u32, String> {
    params
        .as_array()
        .and_then(|a| a.get(idx))
        .and_then(|v| {
            v.as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
        .ok_or_else(|| format!("param {idx} expected number"))
}

#[doc(hidden)]
pub fn param_i64(params: &Value, idx: usize) -> Result<i64, String> {
    params
        .as_array()
        .and_then(|a| a.get(idx))
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_u64().and_then(|n| i64::try_from(n).ok()))
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
        .ok_or_else(|| format!("param {idx} expected integer"))
}

#[doc(hidden)]
pub fn parse_blockhash32(s: &str) -> Option<[u8; 32]> {
    rbitcoin_primitives::parse_display_hash32(s).ok()
}

#[doc(hidden)]
pub fn protocol_tuple(s: &str) -> Option<Vec<u32>> {
    if s.is_empty() {
        return None;
    }
    s.split('.').map(|p| p.parse().ok()).collect()
}

#[doc(hidden)]
pub fn protocol_ge_1_6(protocol: &str) -> bool {
    match protocol_tuple(protocol) {
        Some(v) => v.first() == Some(&1) && v.get(1).copied().unwrap_or(0) >= 6,
        None => false,
    }
}

#[doc(hidden)]
pub fn param_outpoint(params: &Value) -> Result<([u8; 32], u32), String> {
    let txid = param_txid(params, 0)?;
    let vout = param_u32(params, 1)?;
    Ok((txid, vout))
}

fn chain_outpoint(txid: [u8; 32], vout: u32) -> bitcoin::OutPoint {
    bitcoin::OutPoint {
        txid: bitcoin::Txid::from_byte_array(txid),
        vout,
    }
}

/// Electrum 1.7 `blockchain.outpoint` status: the height of the tx that
/// creates the outpoint, and the tx that spends it with its height. A pool
/// tx's height is 0, or -1 when it spends a pool tx.
#[doc(hidden)]
pub struct OutpointStatus {
    funder_height: Option<i64>,
    spender: Option<([u8; 32], i64)>,
    /// The pool side read, which a pool change can move without a block
    /// touching the outpoint.
    pool: PoolOutpoint,
}

impl OutpointStatus {
    /// `{}` when no tx creates the outpoint.
    #[doc(hidden)]
    pub fn to_json(&self) -> Value {
        let Some(funder_height) = self.funder_height else {
            return json!({});
        };
        let mut status = json!({ "funder_height": funder_height });
        if let Some((txid, height)) = self.spender {
            status["spender_txhash"] = json!(txid_hex(&txid));
            status["spender_height"] = json!(height);
        }
        status
    }
}

#[doc(hidden)]
pub fn outpoint_status(
    query: &Query,
    mempool: Option<&MempoolHub>,
    params: &Value,
) -> Result<OutpointStatus, String> {
    let (txid, vout) = param_outpoint(params)?;
    joined_read(query, mempool, |read| read_outpoint(read, &txid, vout))
        .map_err(|e| e.to_string())?
}

fn read_outpoint(
    read: &JoinedRead<'_>,
    txid: &[u8; 32],
    vout: u32,
) -> Result<OutpointStatus, String> {
    let query = read.query();
    outpoint_read_step(query, OutpointReadStep::StatusStart)?;
    // A confirmed spend reports the spending block's height, not the tip's:
    // the status then holds until a block touches the outpoint, which is
    // when a tip pushes it.
    let tip = query.tip_height().map(|h| h.0);
    let funder = confirmed_funder(query, txid, vout, tip)?;
    let spender = match funder {
        Some((create_fk, _)) => confirmed_spender(query, txid, create_fk, vout, tip)?,
        None => None,
    };
    let pool = read.pool_outpoint(&chain_outpoint(*txid, vout));
    let funder_height = funder.map(|(_, h)| i64::from(h)).or(pool.funder_height);
    Ok(OutpointStatus {
        funder_height,
        spender: funder_height.and(spender.or(pool.spender.map(|(t, h)| (t.to_byte_array(), h)))),
        pool,
    })
}

/// The connected tx that creates `txid:vout`, and its height. `None` when
/// no connected tx at or below `tip` has that txid, or it has no output
/// `vout`.
fn confirmed_funder(
    query: &Query,
    txid: &[u8; 32],
    vout: u32,
    tip: Option<u32>,
) -> Result<Option<(Fk, u32)>, String> {
    let store = query.store();
    let Some((fk, height)) = store
        .get_fk_by_txid_tip_height_at(txid, tip)
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    let n_out = store
        .tx_create_loc_range_batch(&[fk])
        .map_err(|e| e.to_string())?
        .into_iter()
        .next()
        .flatten()
        .ok_or(StoreError::NotFound)
        .map_err(|e| e.to_string())?
        .n_out;
    Ok((vout < n_out).then_some((fk, height)))
}

/// The confirmed-strong spender of the output `vout` of `create_fk`, and
/// its height.
fn confirmed_spender(
    query: &Query,
    txid: &[u8; 32],
    create_fk: Fk,
    vout: u32,
    tip: Option<u32>,
) -> Result<Option<([u8; 32], i64)>, String> {
    let spenders = query
        .spenders_at_fk(txid, create_fk, vout, tip)
        .map_err(|e| e.to_string())?;
    outpoint_read_step(query, OutpointReadStep::StatusSpender)?;
    let Some(spend) = spenders.first() else {
        return Ok(None);
    };
    let store = query.store();
    // A spender with no height was disconnected after the spender read: it
    // is not a confirmed spend, so the pool is read instead.
    let Some(height) = store
        .tx_height_get(spend.spending_tx_fk)
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    let spender = store
        .txs
        .body_txid(spend.spending_tx_fk)
        .map_err(|e| e.to_string())?;
    Ok(Some((spender, i64::from(height))))
}

#[doc(hidden)]
pub fn protocol_string(parts: &[u32]) -> String {
    parts
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(".")
}

#[doc(hidden)]
pub fn pick_dotted(cmin_s: &str, cmax_s: &str) -> Result<String, String> {
    let cmin =
        protocol_tuple(cmin_s).ok_or_else(|| format!("unsupported protocol version {cmin_s}"))?;
    let cmax =
        protocol_tuple(cmax_s).ok_or_else(|| format!("unsupported protocol version {cmax_s}"))?;
    let smin = protocol_tuple(PROTOCOL_MIN).expect("PROTOCOL_MIN");
    let smax = protocol_tuple(PROTOCOL_MAX).expect("PROTOCOL_MAX");
    let lo = std::cmp::max(cmin, smin);
    let hi = std::cmp::min(cmax, smax);
    if hi < lo {
        return Err("unsupported protocol version".into());
    }
    Ok(protocol_string(&hi))
}

#[doc(hidden)]
pub fn negotiate_protocol(params: &Value) -> Result<String, String> {
    let pv = params
        .as_array()
        .and_then(|a| a.get(1))
        .unwrap_or(&Value::Null);
    if pv.is_null() {
        return Ok(PROTOCOL_MAX.to_string());
    }
    if let Some(s) = pv.as_str() {
        if s == PROTOCOL_ASOF {
            return Ok(PROTOCOL_ASOF.to_string());
        }
        return pick_dotted(s, s);
    }
    let Some(range) = pv.as_array() else {
        return Err("protocol_version expected string or [min, max]".into());
    };
    if range.len() != 2 {
        return Err("protocol_version range must be [min, max]".into());
    }
    let a = range[0]
        .as_str()
        .ok_or("protocol_version range expected strings")?;
    let b = range[1]
        .as_str()
        .ok_or("protocol_version range expected strings")?;
    if a == PROTOCOL_ASOF || b == PROTOCOL_ASOF {
        return Ok(PROTOCOL_ASOF.to_string());
    }
    pick_dotted(a, b)
}

#[doc(hidden)]
pub fn take_trailing_asof(
    method: &str,
    params: &Value,
) -> Result<(Value, Option<[u8; 32]>), String> {
    if !method_stamps_chain_tip(method) {
        return Ok((params.clone(), None));
    }
    let Some(arr) = params.as_array() else {
        return Ok((params.clone(), None));
    };
    let Some(last) = arr.last().and_then(|v| v.as_str()) else {
        return Ok((params.clone(), None));
    };
    let Some(hex) = last.strip_prefix("asof:") else {
        return Ok((params.clone(), None));
    };
    let Some(hash) = parse_blockhash32(hex) else {
        return Err("asof must be asof:<32-byte hex>".into());
    };
    let mut rest = arr.clone();
    rest.pop();
    Ok((Value::Array(rest), Some(hash)))
}

/// Electrum Cash optional height window after scripthash for `get_history`.
///
/// Returns `(confirmed HistoryFilter, include_mempool)`.
/// - 1-arg / omitted heights: open confirmed window + mempool (BTC 1.4 / BCH defaults).
/// - `to_height == -1` (or only `from_height`): open upper bound + mempool.
/// - Finite exclusive `to_height`: confirmed `[from, to)` only — **no** mempool.
#[doc(hidden)]
pub fn parse_get_history_window(params: &Value) -> Result<(HistoryFilter, bool), String> {
    let arr = params
        .as_array()
        .ok_or_else(|| "params expected array".to_string())?;
    let from = if arr.len() >= 2 {
        param_u32(params, 1)?
    } else {
        0
    };
    let (to_excl, include_mempool) = if arr.len() >= 3 {
        let to = param_i64(params, 2)?;
        if to == -1 {
            (None, true)
        } else if to < 0 {
            return Err("to_height must be -1 or non-negative".into());
        } else {
            // BCH: from_height <= to_height (treat -1 as infinity; already handled).
            if i64::from(from) > to {
                return Err("from_height must be <= to_height".into());
            }
            (Some(to), false)
        }
    } else {
        (None, true)
    };
    Ok((HistoryFilter::height_window(from, to_excl), include_mempool))
}

pub fn param_str(params: &Value, idx: usize) -> Result<&str, String> {
    params
        .as_array()
        .and_then(|a| a.get(idx))
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("param {idx} expected string"))
}

#[doc(hidden)]
pub fn param_scripthash(params: &Value, idx: usize) -> Result<[u8; 32], String> {
    let s = param_str(params, idx)?;
    rbitcoin_primitives::parse_display_hash32(s).map_err(|e| e.to_string())
}

#[doc(hidden)]
pub fn param_txid(params: &Value, idx: usize) -> Result<[u8; 32], String> {
    let s = param_str(params, idx)?;
    rbitcoin_primitives::parse_display_hash32(s).map_err(|e| e.to_string())
}

#[doc(hidden)]
pub fn decode_hex_bytes(s: &str) -> Result<Vec<u8>, String> {
    rbitcoin_primitives::hex_decode(s).map_err(|e| e.to_string())
}

#[doc(hidden)]
pub fn txid_hex(txid: &[u8; 32]) -> String {
    hash_hex_rev(txid)
}

#[doc(hidden)]
pub fn id_from_pos(query: &Query, params: &Value) -> Result<Value, String> {
    let height = param_u32(params, 0)?;
    let tx_pos = param_u32(params, 1)? as usize;
    let want_merkle = params
        .as_array()
        .and_then(|a| a.get(2))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let txid = query.block_txid_at(Height(height), tx_pos).map_err(|e| {
        if matches!(e, StoreError::NotFound) {
            "pos out of range".to_string()
        } else {
            e.to_string()
        }
    })?;
    if !want_merkle {
        return Ok(json!(txid_hex(&txid)));
    }
    let proof = query
        .merkle_proof(Height(height), &txid)
        .map_err(|e| e.to_string())?;
    let merkle: Vec<String> = proof.merkle.iter().map(hash_hex_rev).collect();
    Ok(json!({
        "tx_hash": txid_hex(&txid),
        "merkle": merkle,
    }))
}

/// Electrs-shaped verbose `transaction.get`. `confirmed` is the stored row
/// and the tip `confirmations` counts to; None = mempool (`confirmations: 0`,
/// no block fields).
#[doc(hidden)]
pub fn verbose_tx_from_tx(
    query: &Query,
    tx: &bitcoin::Transaction,
    txid: &[u8; 32],
    confirmed: Option<(Fk, Height)>,
    network: bitcoin::Network,
) -> Value {
    let raw = bitcoin::consensus::serialize(tx);
    let mut obj = json!({
        "hex": rbitcoin_primitives::hex_encode(&raw),
        "txid": txid_hex(txid),
        "size": raw.len(),
        "version": tx.version.0 as u32,
        "locktime": tx.lock_time.to_consensus_u32(),
        "hash": hash_hex_rev(bitcoin::hashes::sha256d::Hash::hash(&raw).as_byte_array()),
        "vin": tx.input.iter().map(verbose_vin).collect::<Vec<_>>(),
        "vout": tx.output.iter().enumerate().map(|(n, o)| verbose_vout(n, o, network)).collect::<Vec<_>>(),
    });
    match confirmed {
        Some((fk, tip)) => {
            if let Ok(Some(h)) = query.store().tx_height_get(fk) {
                if let Ok(hdr) = query.wire_header_at_height(Height(h)) {
                    let ts = hdr.time;
                    obj["time"] = json!(ts);
                    obj["blocktime"] = json!(ts);
                    obj["blockhash"] = json!(hash_hex_rev(&hdr.block_hash().to_byte_array()));
                    obj["confirmations"] = json!(tip.0.saturating_sub(h).saturating_add(1));
                }
            }
        }
        None => {
            obj["confirmations"] = json!(0);
        }
    }
    obj
}

#[doc(hidden)]
pub fn verbose_vin(input: &bitcoin::TxIn) -> Value {
    if input.previous_output.is_null() {
        json!({
            "coinbase": rbitcoin_primitives::hex_encode(input.script_sig.as_bytes()),
            "sequence": input.sequence.0,
        })
    } else {
        let mut v = json!({
            "txid": input.previous_output.txid.to_string(),
            "vout": input.previous_output.vout,
            "scriptSig": {
                "asm": input.script_sig.to_asm_string(),
                "hex": rbitcoin_primitives::hex_encode(input.script_sig.as_bytes()),
            },
            "sequence": input.sequence.0,
        });
        if !input.witness.is_empty() {
            v["txinwitness"] = Value::Array(
                input
                    .witness
                    .iter()
                    .map(|w| json!(rbitcoin_primitives::hex_encode(w)))
                    .collect(),
            );
        }
        v
    }
}

#[doc(hidden)]
pub fn verbose_vout(n: usize, out: &bitcoin::TxOut, network: bitcoin::Network) -> Value {
    let mut spk = json!({
        "asm": out.script_pubkey.to_asm_string(),
        "hex": rbitcoin_primitives::hex_encode(out.script_pubkey.as_bytes()),
    });
    if let Ok(addr) = bitcoin::Address::from_script(&out.script_pubkey, network) {
        spk["address"] = json!(addr.to_string());
        spk["addresses"] = json!([addr.to_string()]);
    }
    json!({
        "value": out.value.to_btc(),
        "n": n,
        "scriptPubKey": spk,
    })
}

#[doc(hidden)]
pub fn hash_hex_rev(h: &[u8; 32]) -> String {
    rbitcoin_primitives::display_hash_hex(*(h))
}

#[doc(hidden)]
pub fn history_row_json(i: &rbitcoin_query::ScriptHashHistoryItem) -> Value {
    let mut row = json!({
        "height": i.height,
        "tx_hash": txid_hex(&i.txid),
    });
    if let Some(fee) = i.fee {
        row["fee"] = json!(fee);
    }
    row
}

#[doc(hidden)]
pub fn history_has_txid(hist: &[rbitcoin_query::ScriptHashHistoryItem], txid: &[u8; 32]) -> bool {
    hist.iter().any(|h| h.txid == *txid)
}

fn append_pool_rows(
    hist: &mut Vec<rbitcoin_query::ScriptHashHistoryItem>,
    rows: Vec<rbitcoin_query::ScriptHashHistoryItem>,
) {
    for row in rows {
        if !history_has_txid(hist, &row.txid) {
            hist.push(row);
        }
    }
}

/// The script's pool txs as history rows, in `get_mempool` order.
fn pool_rows(read: &JoinedRead<'_>, sh: &[u8; 32]) -> Vec<rbitcoin_query::ScriptHashHistoryItem> {
    read.pool_script_txs(sh)
        .into_iter()
        .map(|item| rbitcoin_query::ScriptHashHistoryItem {
            height: item.height,
            txid: item.txid,
            tx_fk: Fk::NULL,
            fee: Some(item.fee),
        })
        .collect()
}

/// Electrum protocol status: SHA-256 of `tx_hash:height:` for each row in
/// `get_history` order (confirmed by height, then the mempool tail). Clients
/// recompute it from `get_history` and drop the history when it differs.
#[doc(hidden)]
pub fn scripthash_status(hist: &[rbitcoin_query::ScriptHashHistoryItem]) -> String {
    if hist.is_empty() {
        return String::new();
    }
    use bitcoin::hashes::{sha256, Hash as _};
    let mut s = String::new();
    for i in hist {
        s.push_str(&format!("{}:{}:", txid_hex(&i.txid), i.height));
    }
    let hash = sha256::Hash::hash(s.as_bytes());
    rbitcoin_primitives::hex_encode(hash.to_byte_array())
}

/// The status, and the [`pool_side`] of it, from one read of the pool. With
/// two reads a tx that leaves and comes back could make them disagree for
/// good.
#[doc(hidden)]
pub fn scripthash_status_full(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
) -> Result<(String, String), String> {
    let mut hist = read
        .query()
        .scripthash_history_slot(sh, slot)
        .map_err(|e| e.to_string())?;
    let rows = pool_rows(read, sh);
    let pool = scripthash_status(&rows);
    append_pool_rows(&mut hist, rows);
    Ok((scripthash_status(&hist), pool))
}

/// Helper to compute electrum scripthash hex (reversed) from script bytes.
pub fn electrum_scripthash_hex(script: &[u8]) -> String {
    rbitcoin_primitives::scripthash_display_hex(script)
}
