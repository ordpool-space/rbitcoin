use crate::config::{
    parse_btc_to_sat, parse_connect_target, ListenOpts, NodeConfig, ParsedConnect,
};
use crate::error::NodeError;
use crate::health::{run_health, NodeStatus, Phase};
use bitcoin::consensus::Encodable;
use rbitcoin_electrum::{run_electrum, ElectrumConfig, ElectrumHandle, TipNotify};
use rbitcoin_esplora::{run_esplora, BlockTemplateFn, EsploraConfig, EsploraHandle, EsploraListen};
use rbitcoin_ibd::{
    read_platform_rss, read_platform_rss_fast, tip_perf_json, IbdConfig, Peerless, RssCadence,
    TipPerfLog, PEERLESS_REDIAL_CAP,
};
use rbitcoin_log::{debug, info, log_enabled, warn, Category, Level};
use rbitcoin_net::netaddr::ExternalEndpoint;
use rbitcoin_net::peers::OutboundSlots;
use rbitcoin_net::{
    default_port, netgroup_net, sample_reset_serve_perf, socks_dns_seed_dests, AddrMan, AsMap,
    BlockingRegion, ChainHub, Dialer, MempoolHub, NetAddr, OutboundPass, P2PNode, PeerConnType,
    TipEvent,
};
use rbitcoin_primitives::Network;
use rbitcoin_query::connect::ShWritebehind;
use rbitcoin_query::sh_spend_index::ShSpendPhase;
use rbitcoin_query::{spawn_sh_writebehind, Query, SpendSync};
use rbitcoin_rpc::{
    gbt_template, run_rpc, HubRegtest, RpcActive, RpcConfig, RpcContext, RpcHandle, RpcRegtest,
};
use rbitcoin_store::durability::Durable as _;
use rbitcoin_store::StoreError;
use rbitcoin_sv2::{run_sv2_tp, Sv2TpConfig, Sv2TpHandle};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Notify};

/// Running node state (store open; optional P2P).
pub struct NodeHandle {
    pub config: NodeConfig,
    pub query: Query,
    /// Exclusive datadir flock (released on drop).
    pub _dir_locks: crate::lock::DirLocks,
}

impl std::fmt::Debug for NodeHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeHandle")
            .field("config", &self.config)
            .field("network", &self.config.network)
            .finish()
    }
}

impl NodeHandle {
    pub fn network_name(&self) -> &'static str {
        self.config.network.as_str()
    }

    pub fn shutdown(self) -> Result<(), NodeError> {
        self.query.flush()?;
        Ok(())
    }
}

/// Cooperative shutdown flag shared across the process lifetime.
#[derive(Debug)]
pub struct Shutdown {
    /// Polled by IBD / long loops for cooperative cancel.
    pub flag: Arc<AtomicBool>,
    /// Set only by [`Self::fail`]. SIGTERM, Ctrl+C, and RPC `stop` leave it empty.
    failure: std::sync::Mutex<Option<NodeError>>,
    pub notify: Notify,
    /// When the first [`Self::request`] landed.
    requested_at: OnceLock<Instant>,
}

impl Shutdown {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            flag: Arc::new(AtomicBool::new(false)),
            failure: std::sync::Mutex::new(None),
            notify: Notify::new(),
            requested_at: OnceLock::new(),
        })
    }

    /// Stop the process with `err` as its exit error. The first one is kept.
    pub fn fail(&self, err: NodeError) {
        self.failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(err);
        self.request();
    }

    /// The started value, or [`Self::fail`] and an empty one.
    pub fn or_fail<T: Default>(&self, started: Result<T, NodeError>) -> T {
        started.unwrap_or_else(|e| {
            self.fail(e);
            T::default()
        })
    }

    /// `Ok` for SIGTERM, Ctrl+C, and RPC `stop`. The [`Self::fail`] error
    /// otherwise, so `process_main` exits non-zero and `Restart=on-failure` runs.
    pub fn result(&self) -> Result<(), NodeError> {
        match self
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    pub fn request(&self) {
        // A write-behind thread stores the flag before it calls `fail`.
        self.requested_at.get_or_init(Instant::now);
        if !self.flag.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    /// Time since shutdown was first requested, zero before that.
    pub fn since_requested(&self) -> Duration {
        self.requested_at
            .get()
            .map_or(Duration::ZERO, Instant::elapsed)
    }

    pub fn requested(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    /// `step`, or `Ok(None)` once shutdown is requested first. A start that
    /// gets `None` goes on to the shutdown tail and its flushes, as after
    /// [`Self::or_fail`].
    pub async fn run_until_cancelled<T>(
        &self,
        step: impl std::future::Future<Output = Result<T, NodeError>>,
    ) -> Result<Option<T>, NodeError> {
        tokio::select! {
            biased;
            () = self.cancelled() => Ok(None),
            done = step => done.map(Some),
        }
    }

    /// Completes when shutdown has been requested.
    pub async fn cancelled(&self) {
        if self.requested() {
            return;
        }
        self.notify.notified().await;
        while !self.requested() {
            self.notify.notified().await;
        }
    }
}

/// Clearnet follow handshake bound. Overlay STREAM CONNECT is slower; see
/// [`follow_connect_timeout`].
#[doc(hidden)]
pub const FOLLOW_CONNECT_SECS: u64 = 8;

#[doc(hidden)]
pub fn follow_connect_timeout(dialer: &Dialer, peer: rbitcoin_net::NetAddr) -> Duration {
    dialer.connect_timeout(peer, Duration::from_secs(FOLLOW_CONNECT_SECS))
}

/// Install one handler for SIGTERM, SIGINT, SIGHUP, SIGUSR1, and SIGUSR2.
/// Each trips the same `shutdown` as Ctrl+C. There is no second handler.
#[doc(hidden)]
pub fn spawn_signal_handler(shutdown: Arc<Shutdown>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = match signal(SignalKind::terminate()) {
                Ok(s) => s,
                Err(e) => {
                    warn!("signal: failed to install SIGTERM handler: {e}");
                    return;
                }
            };
            let mut sigint = match signal(SignalKind::interrupt()) {
                Ok(s) => s,
                Err(e) => {
                    warn!("signal: failed to install SIGINT handler: {e}");
                    return;
                }
            };
            let mut sighup = match signal(SignalKind::hangup()) {
                Ok(s) => s,
                Err(e) => {
                    warn!("signal: failed to install SIGHUP handler: {e}");
                    return;
                }
            };
            let mut sigusr1 = match signal(SignalKind::user_defined1()) {
                Ok(s) => s,
                Err(e) => {
                    warn!("signal: failed to install SIGUSR1 handler: {e}");
                    return;
                }
            };
            let mut sigusr2 = match signal(SignalKind::user_defined2()) {
                Ok(s) => s,
                Err(e) => {
                    warn!("signal: failed to install SIGUSR2 handler: {e}");
                    return;
                }
            };
            tokio::select! {
                _ = sigterm.recv() => info!("signal: received SIGTERM"),
                _ = sigint.recv() => info!("signal: received SIGINT"),
                _ = sighup.recv() => info!("signal: received SIGHUP"),
                _ = sigusr1.recv() => info!("signal: received SIGUSR1"),
                _ = sigusr2.recv() => info!("signal: received SIGUSR2"),
            }
        }
        #[cfg(not(unix))]
        {
            if let Err(e) = tokio::signal::ctrl_c().await {
                warn!("signal: ctrl_c error: {e}");
                return;
            }
            info!("signal: received Ctrl+C");
        }
        shutdown.request();
    });
}

/// Bind RPC. A catch-up that waits for peers starts it early so the
/// operator can inspect, stop, or add a peer; the tip-follow path starts it
/// after wallet services are published.
pub async fn start_rpc_listener(
    config: &NodeConfig,
    node: &P2PNode,
    mempool: &Arc<MempoolHub>,
    shared_peers: &Arc<std::sync::Mutex<AddrMan>>,
) -> Result<Option<RpcHandle>, NodeError> {
    if !(config.rpc.socket || config.rpc.listen.is_some()) {
        return Ok(None);
    }
    let rcfg = RpcConfig {
        listen: config.rpc.listen,
        socket_path: if config.rpc.socket {
            Some(config.rpc_socket_path())
        } else {
            None
        },
        socket_shared: config.rpc.socket_path.is_some(),
        datadir: config.datadir.path.clone(),
        network: config.network,
        token_path: Some(config.rpc_token_path()),
        cookie_path: config.rpc_cookie_path(),
        cookie_perms: config.rpc.cookie_perms,
        work_queue: config.rpc.work_queue,
        rest: config.rpc.rest,
        subversion: Some(
            rbitcoin_primitives::rbitcoin_subversion(env!("CARGO_PKG_VERSION"), &config.uacomments)
                .unwrap_or_else(|_| format!("/rbitcoin:{}/", env!("CARGO_PKG_VERSION"))),
        ),
        alert_notify: config.alert_notify.clone(),
        blocksonly: config.mempool.blocksonly,
        package_dialect: config.rpc.package_dialect,
        client_version: config.rpc.client_version,
    };
    let mut op_true_signet = false;
    if config.network == Network::Signet {
        if config
            .signet_challenge
            .as_ref()
            .is_some_and(|s| s.as_bytes() == [rbitcoin_primitives::OP_TRUE])
        {
            op_true_signet = true;
        }
    }
    let miner: Option<Arc<dyn RpcRegtest>> = if config.network == Network::Regtest || op_true_signet
    {
        Some(Arc::new(HubRegtest(Arc::clone(&node.hub))))
    } else {
        None
    };
    let h = run_rpc(
        rcfg,
        Arc::clone(&node.hub.query),
        Some(Arc::clone(mempool)),
        miner,
        Some(Arc::clone(&node.peers)),
        Some(Arc::clone(&node.hub)),
        Some(Arc::clone(shared_peers)),
    )
    .await
    .map_err(|e| NodeError::Config(format!("rpc start: {e}")))?;
    h.initial_block_download
        .store(node.hub.in_ibd(), Ordering::SeqCst);
    h.connections.store(0, Ordering::Relaxed);
    info!(
        "rpc: listening tcp={:?} sock={:?} token={}",
        h.local_addr,
        h.socket_path,
        h.token_path.display()
    );
    if let Some(addr) = h.local_addr {
        publish_listener_addr(config.datadir.path(), "rpc", addr);
    }
    Ok(Some(h))
}

/// Restore fee history from the mempool dir and read the rest of up to 1 GiB
/// of txstat rows once relay is on, off the tip path.
#[doc(hidden)]
pub fn spawn_fee_history_backfill(mempool: &Arc<MempoolHub>) {
    let mp = Arc::clone(mempool);
    info!("mempool: fee history preload started (file, then txstat, budget=1 GiB)");
    tokio::task::spawn_blocking(move || {
        let _g = BlockingRegion::enter();
        let t = Instant::now();
        let stats = mp.backfill_block_fee_history();
        info!(
            "mempool: fee history preload complete: txstat_bytes={}, heights={}, from_file={}, retained={}, samples={}, ready_targets={}/{}, skipped={}, failed={}, range={}..{}, elapsed={:.1?}{}",
            stats.txstat_bytes,
            stats.heights_scanned,
            stats.file_heights,
            stats.retained_heights,
            stats.valid_samples,
            stats.ready_targets,
            stats.total_targets,
            stats.skipped_heights,
            stats.failed_heights,
            stats.oldest_height.map_or_else(|| "none".to_owned(), |h| h.to_string()),
            stats.tip_height.map_or_else(|| "none".to_owned(), |h| h.to_string()),
            t.elapsed(),
            if stats.history_exhausted { ", history exhausted before budget" } else { "" }
        );
        if let Some(error) = stats.first_error {
            warn!(
                "mempool: fee history preload had {} read error(s); first error: {error}",
                stats.failed_heights
            );
        }
    });
}

#[cfg(debug_assertions)]
thread_local! {
    /// `(calls to let through, then calls to fail)`.
    static FAIL_MEMPOOL_TASKS: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
}

/// Let `skip` [`mempool_blocking`] calls on this thread through, then fail
/// the next one, as a panicked task does.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_fail_mempool_task(skip: u32) {
    FAIL_MEMPOOL_TASKS.with(|c| c.set((skip, 1)));
}

#[cfg(debug_assertions)]
fn take_armed_mempool_failure() -> bool {
    FAIL_MEMPOOL_TASKS.with(|c| match c.get() {
        (_, 0) => false,
        (0, fail) => {
            c.set((0, fail - 1));
            true
        }
        (skip, fail) => {
            c.set((skip - 1, fail));
            false
        }
    })
}

pub async fn mempool_blocking<T: Send + 'static>(
    mp: &Arc<MempoolHub>,
    f: impl FnOnce(&MempoolHub) -> T + Send + 'static,
) -> Result<T, NodeError> {
    #[cfg(debug_assertions)]
    if take_armed_mempool_failure() {
        return Err(NodeError::Config("mempool task: armed failure".into()));
    }
    let mp = Arc::clone(mp);
    tokio::task::spawn_blocking(move || {
        let _g = BlockingRegion::enter();
        f(&mp)
    })
    .await
    .map_err(|e| NodeError::Config(format!("mempool task: {e}")))
}

/// Datadir file that records the network the datadir was created for.
#[doc(hidden)]
pub const NETWORK_MARKER: &str = "network";

/// Longest [`NETWORK_MARKER`] read. The line is a network name and eight hex
/// digits; a longer file is not one this node wrote.
const NETWORK_MARKER_MAX: u64 = 64;

/// Start the node: ensure datadir, exclusive-lock, refuse another network's
/// datadir, open store.
pub fn run_node(config: NodeConfig) -> Result<NodeHandle, NodeError> {
    config.ensure_datadir()?;
    let dir_locks = crate::lock::lock_node_dirs(&config)?;
    let params = config.chain_params()?;
    let marker = DatadirNetwork::check(config.datadir.path(), config.network, &params)?;
    request_forced_sh_rebuild(&config)?;
    let query = Query::open_or_create_layout_checkblocks(
        config.store_layout(),
        config.check_blocks_window(),
    )?;
    refuse_foreign_genesis(&query, &params)?;
    marker.record()?;
    rbitcoin_query::replay_spend_annotations(&query)
        .map_err(|e| NodeError::Init(format!("spend annotation replay: {e}")))?;
    Ok(NodeHandle {
        config,
        query,
        _dir_locks: dir_locks,
    })
}

/// `RBITCOIN_SH_FORCE_REBUILD`: request the rebuild before the store opens,
/// so open discards an index that does not decode instead of failing on it.
/// The store opens that index with or without `--sh-index`. The request is
/// the persisted form of the flag; the finished rebuild clears it.
fn request_forced_sh_rebuild(config: &NodeConfig) -> Result<(), NodeError> {
    if !config.sh_force_rebuild {
        return Ok(());
    }
    let store = config.store_layout().dir;
    if !store.is_dir() {
        return Ok(());
    }
    rbitcoin_store::scripthash::mark_sh_rebuild(&store).map_err(NodeError::Store)
}

/// The network a datadir was created for: its name and P2P message start,
/// one line in [`NETWORK_MARKER`]. Every signet shares one genesis block, so
/// [`refuse_foreign_genesis`] cannot tell two signets apart. The message
/// start can.
#[doc(hidden)]
#[must_use = "record the marker once the store has opened"]
pub struct DatadirNetwork {
    datadir: PathBuf,
    started: String,
    missing: bool,
}

impl DatadirNetwork {
    /// Refuse a datadir whose marker names another network. Runs before the
    /// store opens, before any peer, and before RPC serves.
    pub fn check(
        datadir: &Path,
        network: rbitcoin_primitives::Network,
        params: &rbitcoin_consensus::ChainParams,
    ) -> Result<Self, NodeError> {
        let path = datadir.join(NETWORK_MARKER);
        let started = format!(
            "{} {}",
            network.as_str(),
            rbitcoin_net::service::magic_for_params(params)
        );
        let stored = read_network_marker(&path)?;
        let stored = stored.trim();
        let missing = stored.is_empty();
        if !missing && stored != started {
            return Err(NodeError::Init(format!(
                "Wrong datadir for network? stored network {stored} does not match started network {started}. Use a separate --datadir for each network."
            )));
        }
        Ok(Self {
            datadir: datadir.to_path_buf(),
            started,
            missing,
        })
    }

    /// Write a missing or empty marker. A datadir from before the marker
    /// adopts the started network here, after the genesis check passed.
    /// Every signet shares one genesis, so a legacy signet datadir adopts
    /// whichever challenge this start passed.
    pub fn record(self) -> Result<(), NodeError> {
        if !self.missing {
            return Ok(());
        }
        let path = self.datadir.join(NETWORK_MARKER);
        self.write_synced(&path)
            .map_err(|source| NodeError::Datadir {
                path: path.clone(),
                source,
            })?;
        info!(
            "datadir: no network marker in {}; adopting {}",
            path.display(),
            self.started
        );
        Ok(())
    }

    /// Temp file, `sync_all`, rename, then sync the datadir, so a crash
    /// leaves no marker or the whole line. A symlinked temp is unlinked, not
    /// followed.
    fn write_synced(&self, path: &Path) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        match std::fs::remove_file(&tmp) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let mut file =
            crate::lock::no_follow(std::fs::OpenOptions::new().write(true).create_new(true))
                .open(&tmp)?;
        std::io::Write::write_all(&mut file, format!("{}\n", self.started).as_bytes())?;
        file.durable_sync_all()?;
        std::fs::rename(&tmp, path)?;
        rbitcoin_store::file::fsync_parent_dir(&self.datadir)
    }
}

/// The marker's text, empty when there is none. A symlink or a file longer
/// than [`NETWORK_MARKER_MAX`] is refused without reading it.
fn read_network_marker(path: &Path) -> Result<String, NodeError> {
    let file = match crate::lock::no_follow(std::fs::OpenOptions::new().read(true)).open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(String::new()),
        Err(source) => {
            return Err(NodeError::Datadir {
                path: path.to_path_buf(),
                source,
            })
        }
    };
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut std::io::Read::take(file, NETWORK_MARKER_MAX + 1),
        &mut bytes,
    )
    .map_err(|source| NodeError::Datadir {
        path: path.to_path_buf(),
        source,
    })?;
    if bytes.len() as u64 > NETWORK_MARKER_MAX {
        return Err(NodeError::Init(format!(
            "Wrong datadir for network? {} is longer than {NETWORK_MARKER_MAX} bytes and is not a network marker",
            path.display()
        )));
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// Height 0 is the chain this datadir already stored. No height 0 is an
/// empty store and still opens. A different genesis is the wrong network.
/// This does not write the network into `store/meta`.
#[doc(hidden)]
pub fn refuse_foreign_genesis(
    query: &Query,
    params: &rbitcoin_consensus::ChainParams,
) -> Result<(), NodeError> {
    let stored = match query.header_at_height(rbitcoin_primitives::Height::GENESIS) {
        Ok(Some((_, rec))) => rec.hash,
        Ok(None) => return Ok(()),
        Err(e) => return Err(NodeError::Init(format!("genesis header: {e}"))),
    };
    if stored == bitcoin::hashes::Hash::to_byte_array(params.genesis_hash) {
        return Ok(());
    }
    let stored_hash = <bitcoin::BlockHash as bitcoin::hashes::Hash>::from_byte_array(stored);
    Err(NodeError::Init(format!(
        "Incorrect or no genesis block found. Wrong datadir for network? stored genesis {stored_hash} does not match started genesis {}",
        params.genesis_hash
    )))
}

/// A P2P bind failure is Core's `BindListenPort` InitError (`feature_port.py`).
fn p2p_start_err(what: &str, e: rbitcoin_net::NetError) -> NodeError {
    let rbitcoin_net::NetError::Bind { addr, source } = e else {
        return NodeError::Config(format!("{what}: {e}"));
    };
    if source.kind() == std::io::ErrorKind::AddrInUse {
        return NodeError::Init(format!(
            "Unable to bind to {addr} on this computer. rbitcoin is probably already running."
        ));
    }
    NodeError::Init(format!(
        "Unable to bind to {addr} on this computer (bind returned error {})",
        os_error_text(&source)
    ))
}

/// Core's `NetworkErrorString`: `<OS text> (<code>)`, not Rust's
/// `(os error N)`.
fn os_error_text(e: &std::io::Error) -> String {
    let text = e.to_string();
    match e.raw_os_error() {
        Some(n) => {
            let os = text
                .strip_suffix(&format!(" (os error {n})"))
                .unwrap_or(&text);
            format!("{os} ({n})")
        }
        None => text,
    }
}

/// Long-running P2P (+ optional Electrum): seed resolve, catch-up, persistent follow, progress logs.
///
/// Cleanly exits on **SIGTERM** / **SIGINT** (`kill <pid>` or Ctrl+C): flushes the store
/// and aborts peer tasks (runtime `shutdown_timeout` so leftover sessions cannot
/// hold the process).
#[allow(clippy::cognitive_complexity)] // node bring-up / P2P follow loop
pub async fn run_p2p(config: NodeConfig) -> Result<(), NodeError> {
    let status = NodeStatus::new(config.network, config.shindex);
    let _health = match config.listen.health {
        Some(addr) => {
            let health = run_health(addr, Arc::clone(&status), config.metrics)
                .await
                .map_err(|e| NodeError::Config(format!("health listen {addr}: {e}")))?;
            publish_listener_addr(config.datadir.path(), "health", health.local_addr);
            Some(health)
        }
        None => None,
    };
    let handle = run_node(config.clone())?;
    status.enter(Phase::Starting);
    let params = config.chain_params()?;
    let milestone = config.milestone();
    if let Some(anchor) = milestone.anchor {
        info!(
            "ibd: milestone height={} hash={} (script/sig skip once this header path contains that hash and the block is its ancestor; prevouts always)",
            milestone.height, anchor.hash
        );
    } else {
        info!(
            "ibd: milestone height={} (script/sig checks skipped at/below; prevouts always)",
            milestone.height
        );
    }
    apply_startup_index_mode(&handle.query, &config, params.taproot_height())?;
    rbitcoin_query::prepare_live_indexes(&handle.query)
        .map_err(|e| crate::error::NodeError::Init(format!("index startup repair failed: {e}")))?;
    let clearnet_listen = config.listen.p2p_bind_addr(config.network).is_some();
    let bind = config.listen.start_p2p_bind(config.network);
    let mut p2p_inbound = false;
    if bind.is_some() {
        if config.listen.max_inbound > 0 {
            p2p_inbound = true;
        }
    }

    let start_tip = handle.query.tip_height().map(|h| h.0).unwrap_or(0);
    let run_started = Instant::now();
    info!(
        "rbitcoin-node starting version={} network={} datadir={}{} tip={start_tip} io={}",
        env!("CARGO_PKG_VERSION"),
        config.network.as_str(),
        config.datadir.path().display(),
        config
            .datadir
            .cold
            .as_ref()
            .map(|p| format!(" datadir_cold={}", p.display()))
            .unwrap_or_default(),
        rbitcoin_store::bulk_io::backend_name(),
    );

    handle.query.set_trust_peer(config.trust_peer_set());
    let query = handle.query;
    let p2p_ua =
        rbitcoin_primitives::rbitcoin_subversion(env!("CARGO_PKG_VERSION"), &config.uacomments)
            .unwrap_or_else(|_| format!("/rbitcoin:{}/", env!("CARGO_PKG_VERSION")));
    // Inbound waits for `publish_local_endpoints` below: until then the
    // node does not know which loopback peers an operator's own hidden
    // service forwards, nor its asmap or prune state.
    let mut node = P2PNode::start_inner(
        bind.filter(|_| config.listen.max_inbound > 0),
        query,
        params.clone(),
        milestone,
        p2p_ua,
        config.listen.max_inbound as usize,
        config.listen.dialer(),
        config.connect_redial,
        true,
    )
    .await
    .map_err(|e| p2p_start_err("p2p start", e))?;
    if config.listen.i2p_sam.is_some() {
        node.peers.set_p2p_i2p_down(true);
        let destination = config.datadir.path().join("i2p/p2p.priv");
        match rbitcoin_net::i2p_sam::load_p2p_address(&destination) {
            Ok(Some(own)) => node.peers.set_p2p_i2p(own),
            Ok(None) => {}
            Err(error) if config.listen.i2p_accept_incoming => {
                return Err(NodeError::Init(format!(
                    "i2p destination {}: {error}",
                    destination.display()
                )));
            }
            Err(error) => {
                warn!(
                    "i2p destination {}: {error}; incoming disabled, continuing without saved identity filtering",
                    destination.display()
                );
            }
        }
    }
    node.peers
        .set_trust_peer(config.trust_peer, config.trust_peer_host.clone());
    if config.trust_peer_set() {
        let who = config
            .trust_peer
            .map(|a| a.to_string())
            .or_else(|| config.trust_peer_host.clone())
            .unwrap_or_default();
        info!("node: trust-peer {who} is the only dial target");
    }
    if p2p_inbound {
        publish_listener_addr(config.datadir.path(), "p2p", node.local_addr);
    }
    let spend_sync = SpendSync::spawn(std::sync::Arc::clone(&node.hub.query));
    status.attach_p2p(&node.hub, &node.peers);
    let implicit_onion_bind = config.listen.implicit_onion_bind(config.network);
    let requested_onion_bind = config.listen.onion_bind.or(implicit_onion_bind);
    let onion_is_primary = !clearnet_listen;
    let mut onion_bind = requested_onion_bind
        .filter(|_| onion_is_primary)
        .map(|_| node.local_addr);
    for extra in &config.listen.p2p_extra {
        let bound = node
            .add_listen(*extra)
            .await
            .map_err(|e| p2p_start_err(&format!("p2p extra listen {extra}"), e))?;
        info!(
            "rbitcoin-node listening on {} ({})",
            bound,
            config.network.as_str()
        );
    }
    if let Some(addr) = requested_onion_bind.filter(|_| !onion_is_primary) {
        let bound = node.add_listen(addr).await.map_err(|e| {
            if implicit_onion_bind.is_some() {
                if addr.port() != 0 {
                    NodeError::Init(format!(
                    "Unable to open implicit Tor listener {addr}: {e}. Set --listen {} to keep ordinary P2P listening there and let the OS pick a free Tor port. To choose the Tor port as well, add --listen ADDR:PORT=onion.",
                    node.local_addr,
                ))
                } else {
                    p2p_start_err("p2p onion listen", e)
                }
            } else {
                p2p_start_err("p2p onion listen", e)
            }
        })?;
        onion_bind = Some(bound);
        info!("rbitcoin-node Tor P2P listener on {bound}");
    }
    node.hub.set_minimum_chain_work(config.minimum_chain_work);
    node.hub.set_blocks_only(config.mempool.blocksonly);
    if let Some(secs) = config.max_tip_age_secs {
        node.hub.set_max_tip_age_secs(secs);
    }
    node.hub.set_prefill_compact(config.prefill_compact);
    node.hub.set_peer_mempool_sync(config.peer_mempool_sync);
    if config.peer_mempool_sync_asks_nobody() {
        warn!("peer-mempool-sync: no --connect or --trust-peer peer, so no peer is asked for its mempool");
    }
    node.hub.set_peer_mempool_max_mb(config.peer_mempool_max_mb);
    if config.rpc.wait_received_blocks {
        node.hub.enable_rpc_wait_received_blocks();
    } else {
        node.hub.set_rpc_wait_tip_idle(config.rpc.wait_tip_idle);
    }
    if let Some(t) = config.mock_time {
        node.hub.clock.set_mock(t);
        // The peer table keeps its own clock (`PeerHub::now_secs`, read by
        // the ban list among others); it runs on the mock from startup too.
        node.peers.set_mock_now(u64::try_from(t).unwrap_or(0));
    }
    if let Some(h) = node.hub.query.tip_height() {
        if let Ok(Some((_, rec))) = node.hub.query.header_at_height(h) {
            if crate::error::tip_too_far_in_future(rec.timestamp, node.hub.clock.now_secs()) {
                eprintln!("{}", crate::error::FUTURE_BLOCK_DB_MSG);
                return Err(NodeError::FutureTip);
            }
        }
    }
    if let Some(v) = config.block_version {
        node.hub.set_block_version(v);
    }
    if let Some(s) = config.block_min_tx_fee_btc.as_deref() {
        match parse_btc_to_sat(s) {
            Ok(sat) => node.hub.set_block_min_tx_fee_sat_kvb(sat),
            Err(e) => {
                return Err(NodeError::Config(format!(
                    "bad --block-min-tx-fee {s}: {e}"
                )));
            }
        }
    }

    let mempool_path = config.mempool_path();
    let query = node.hub.query.clone();
    let max_weight = config.mempool.max_weight;
    let persist = config.mempool.persist;
    let cluster_count = config.mempool.limit_cluster_count;
    let cluster_kvb = config.mempool.limit_cluster_size_kvb;
    let bytes_per_sigop = config.mempool.bytes_per_sigop;
    let block_reserved_sigops = config.mempool.block_reserved_sigops;
    let min_relay_sat = match config.mempool.min_relay_fee_btc.as_deref() {
        Some(s) => Some(
            parse_btc_to_sat(s)
                .map_err(|e| NodeError::Config(format!("bad --min-relay-tx-fee {s}: {e}")))?,
        ),
        None => None,
    };
    let expiry_hours = config.mempool.expiry_hours;
    let mut table = config.finalized_net_perms();
    table.onion_bind = onion_bind;
    table.onion_bind_is_implicit = implicit_onion_bind.is_some();
    let immediate_relay = config.trusted;
    let hub = Arc::clone(&node.hub);
    let enforce_bip54 = hub.params.enforce_bip54;
    // The pool runs on the node clock from its open on (`--mock-time`).
    let mock_now =
        u64::try_from(hub.clock.mock.load(std::sync::atomic::Ordering::SeqCst)).unwrap_or(0);
    let (mempool, mp_gen, mp_live) = tokio::task::spawn_blocking(move || {
        let _g = BlockingRegion::enter();
        let mp = MempoolHub::open_with_weight_persist_and_sigop_reserve(
            mempool_path,
            query,
            max_weight,
            persist,
            block_reserved_sigops,
            mock_now,
        )?;
        mp.set_cluster_limits(cluster_count, cluster_kvb);
        mp.set_enforce_bip54(enforce_bip54);
        if let Some(b) = bytes_per_sigop {
            mp.set_bytes_per_sigop(b);
        }
        if immediate_relay {
            mp.set_immediate_relay(true);
        }
        if let Some(sat) = min_relay_sat {
            mp.set_min_relay_sat_kvb(sat);
        }
        if let Some(h) = expiry_hours {
            mp.set_expiry_hours(h);
        }
        hub.attach_mempool(mp.clone())
            .map_err(|_| "mempool already attached".to_string())?;
        let gen = mp.generation();
        let live = mp.live_count();
        Ok::<_, String>((mp, gen, live))
    })
    .await
    .map_err(|e| NodeError::Config(format!("mempool open join: {e}")))?
    .map_err(NodeError::Config)?;
    node.peers.attach_mempool(&mempool);
    status.attach_mempool(&mempool);
    // Proxy and onion are how the one trusted peer is reached. This node's
    // own txs stay on that session. Isolated broadcast dials other nodes.
    if proxy_or_onion_without_trust(&config) {
        mempool.set_isolated_broadcast(true);
    }
    if let Some(secs) = config.listen.peer_timeout_secs {
        node.peers.set_peer_timeout_secs(secs);
    }
    node.peers.set_discover(config.listen.discover);
    let from_peers = discover_from_peers_on(config.listen.discover_from_peers, node.local_addr);
    if config.listen.discover_from_peers {
        if !from_peers {
            warn!(
                "--discover-from-peers ignored: the P2P bind {} is loopback, so peers could not reach the address it would announce (set --listen)",
                node.local_addr
            );
        }
    }
    node.peers.set_discover_from_peers(from_peers);
    node.peers.set_clearnet_listen(clearnet_listen);
    let onion_public_port = config.network.default_p2p_port();
    if !clearnet_listen {
        if config.listen.listen_onion {
            node.peers.set_tor_only_public_port(onion_public_port);
        } else if onion_bind.is_some() {
            node.peers.set_tor_only_public_port(onion_public_port);
        }
    }
    let external = external_endpoints_with_cjdns_bind(
        &config.listen.external_endpoints,
        node.local_addr,
        config.listen.cjdns_reachable && clearnet_listen,
    );
    // Accepted inbound is grouped by asmap and told whether this node prunes,
    // so both are set before the listeners open below.
    let asmap = load_asmap(config.datadir.path(), config.asmap.as_deref());
    node.peers
        .set_ban_file(config.datadir.path().join("banlist.json"));
    node.peers.set_pruned(config.prune_seqsigwit);
    node.peers.set_asmap(asmap.clone());
    node.peers
        .set_cjdns_reporting(config.listen.cjdns_reachable);
    node.peers
        .publish_local_endpoints(node.local_addr.port(), external, table.clone());
    if p2p_inbound {
        if node.peers.forwarded_loopback_drops_grants() {
            warn!(
                "--net-permission grants for loopback do not apply on the P2P listener {}: Tor peers arrive from loopback there. Give local clients --net-permission-bind=<perms>@127.0.0.1:<port> on a port the forwarder does not use, or mark the Tor bind with --listen <addr>:<port>=onion",
                node.local_addr
            );
        }
    }
    if immediate_relay {
        node.peers.set_noban(true);
    }
    if config.relay {
        node.peers.set_relay_perm(true);
    }
    if config.always_relay {
        node.peers.set_forcerelay_perm(true);
        node.peers.set_relay_perm(true);
    }
    info!(
        "mempool: open {} gen={mp_gen} live={mp_live} max_weight={} (relay off until tip mode)",
        config.mempool_path().display(),
        config.mempool.max_weight
    );

    if node.local_addr.port() == 0 {
        info!(
            "rbitcoin-node P2P outbound-only ({})",
            config.network.as_str()
        );
    } else {
        info!(
            "rbitcoin-node listening on {} ({})",
            node.local_addr,
            config.network.as_str()
        );
    }

    let shutdown = node_shutdown(&node.hub.query);
    spawn_alloc_purge(Arc::clone(&shutdown));
    let tor_ctl = shutdown
        .run_until_cancelled(crate::tor_control::TorControl::connect_if_configured(
            config.tor.control,
            config.tor.cookie.as_deref(),
            config.tor.password.as_deref(),
            config
                .tor
                .io_timeout
                .unwrap_or(crate::tor_control::CONTROL_TIMEOUT),
        ))
        .await?
        .flatten()
        .map(|ctl| {
            crate::tor_control::TorKeeper::spawn(
                ctl,
                Arc::clone(&node.peers),
                crate::tor_control::RECONNECT_START,
            )
        });
    if tor_ctl.is_some() {
        info!(
            "tor control authenticated on {}",
            config
                .tor
                .control
                .expect("control addr set when session exists")
        );
    }
    if config.listen.listen_onion {
        if !shutdown.requested() {
            let ctl = tor_ctl
                .as_ref()
                .expect("validate requires --tor-control with --listen-onion");
            let target = onion_bind.expect("native Tor requires a marked P2P listener");
            shutdown
                .run_until_cancelled(ctl.add_p2p_onion(
                    config.datadir.path(),
                    target,
                    onion_public_port,
                ))
                .await?;
        }
    }
    if config.listen.i2p_sam.is_some() {
        node.peers.set_i2p_reachable(true);
    }
    let _i2p_keeper = if let Some(addr) = config.listen.i2p_sam.filter(|_| !shutdown.requested()) {
        let destination = config
            .listen
            .i2p_accept_incoming
            .then(|| config.datadir.path().join("i2p/p2p.priv"));
        Some(
            node.start_i2p(addr, destination)
                .map_err(|e| NodeError::Init(format!("i2p P2P {addr}: {e}")))?,
        )
    } else {
        None
    };
    // Joined at shutdown. A durable Tip head starts now, before catch-up.
    // Direct stays down until materialize enters Tip.
    let mut sh_writebehind = None;
    ensure_sh_writebehind(
        &mut sh_writebehind,
        Arc::clone(&node.hub.query),
        Arc::clone(&shutdown.flag),
        {
            let sd = Arc::clone(&shutdown);
            move || {
                sd.fail(NodeError::Init(
                    "scripthash or index write-behind failed".into(),
                ))
            }
        },
    );
    // Rebuilds a degraded SH index in the background. `RBITCOIN_SH_AUTO_REBUILD=0`
    // (`NodeConfig::sh_auto_rebuild`) leaves it degraded until a restart with
    // `RBITCOIN_SH_FORCE_REBUILD=1` (or the degraded marker) wipes it at open.
    let sh_rebuild = config.shindex.then(|| {
        rbitcoin_query::spawn_sh_rebuild_supervisor(
            Arc::clone(&node.hub.query),
            Arc::clone(&shutdown.flag),
        )
    });
    let peers_path = config.datadir.path().join("peers");
    let mut addrman = match AddrMan::load(&peers_path) {
        Ok(am) => {
            if !am.is_empty() {
                info!(
                    "peers: loaded {} address(es) with flags from {}",
                    am.len(),
                    peers_path.display()
                );
            }
            am
        }
        Err(e) => {
            warn!(
                "peers: load {}: {e} — starting empty book",
                peers_path.display()
            );
            AddrMan::new()
        }
    };
    addrman.set_asmap(asmap);
    let len_before_reach = addrman.len();
    // Reachability before `--only-net`, so a sweep does not drop a net this
    // process can dial and then forget the rows.
    let reachable: Vec<_> = [
        (rbitcoin_net::OnlyNet::Onion, {
            let mut onion = false;
            if config.listen.proxy.is_some() {
                onion = true;
            } else if config.listen.onion.is_some() {
                onion = true;
            }
            onion
        }),
        (rbitcoin_net::OnlyNet::I2p, config.listen.i2p_sam.is_some()),
        (rbitcoin_net::OnlyNet::Cjdns, config.listen.cjdns_reachable),
    ]
    .into_iter()
    .filter_map(|(net, enabled)| enabled.then_some(net))
    .collect();
    addrman.set_reachable_networks(&reachable);
    addrman.set_only_net(config.listen.only_net.clone());
    let reachability_removed_rows = addrman.len() < len_before_reach;
    node.peers
        .set_cjdns_reachable(config.listen.cjdns_reachable);
    node.peers.set_proxies(rbitcoin_net::NetProxies {
        dialer: config.listen.dialer(),
        i2p_sam: config.listen.i2p_sam,
    });
    node.peers.set_connect_hosts(
        config.listen.connect_dns.clone(),
        config.network.default_p2p_port(),
    );
    let dns_resolved = if shutdown.requested() {
        Vec::new()
    } else if config.listen.proxy.is_some() {
        proxied_connect_names(&config.listen.connect_dns, config.network)
    } else {
        resolve_connect_dns(&config.listen.connect_dns, config.network).await
    };
    if config.trust_peer_host.is_some() {
        for addr in &dns_resolved {
            if let rbitcoin_net::NetAddr::Ip(sock) = addr {
                node.peers.note_trust_resolved(*sock);
            }
        }
    }
    for c in &config.listen.connect {
        addrman.add_addr(*c);
    }
    for c in &dns_resolved {
        addrman.add_addr(*c);
    }
    let mut proxy_seeds_queued = false;
    let replies_before_seeds = node.peers.addrfetch_replies();
    // A known book tries its own peers first. The DNS seeds wait on
    // `dns_seeds_when_needed` in the background once the book is shared.
    let known_book = addrman.len();
    let mut dns_seeds_deferred = false;
    if should_resolve_dns_seeds(&config) {
        if known_book > 0 {
            dns_seeds_deferred = true;
        }
    }
    if should_resolve_default_seeds(&config) {
        if !shutdown.requested() {
            info!(
                "ibd: resolving DNS/fixed seeds for {}…",
                config.network.as_str()
            );
            let n_before = addrman.len();
            if should_resolve_dns_seeds(&config) {
                if !dns_seeds_deferred {
                    let network = config.network;
                    let resolve = move || rbitcoin_net::resolve_dns_seeds(network);
                    if let Some(addrs) = dns_seeds_when_needed(0, || 0, &shutdown, resolve).await {
                        addrman.inject(addrs);
                    }
                }
            }
            let fixed = addrman.add_fixed_seeds(config.network);
            info!(
                "ibd: seeds resolved (+{} new, {fixed} fixed, book={})",
                addrman.len().saturating_sub(n_before),
                addrman.len()
            );
        }
    } else if should_queue_proxy_seeds(&config) {
        if !shutdown.requested() {
            proxy_seeds_queued = true;
            let n = queue_proxy_seed_addrfetch(&node.peers, config.network);
            info!("ibd: SOCKS proxy set — queued {n} seed hostnames via SOCKS addrfetch");
        }
    } else if should_add_fixed_seeds_behind_proxy(&config) {
        if !shutdown.requested() {
            let fixed = addrman.add_fixed_seeds(config.network);
            info!("ibd: no clearnet reachable behind the proxy; +{fixed} fixed seeds");
        }
    } else if config.signet_challenge.is_some()
        && !config.listen.has_pinned_connect()
        && config.listen.seednodes.is_empty()
        && addrman.is_empty()
    {
        warn!("custom signet has no peers; use --connect ADDR or reuse a datadir with known peers");
    }
    let shared_peers = std::sync::Arc::new(std::sync::Mutex::new(addrman.clone()));
    node.peers.set_addrman(std::sync::Arc::clone(&shared_peers));
    let mut seed_nodes = Vec::new();
    if addrman.is_empty() && seednodes_allowed(&config.listen) && !shutdown.requested() {
        let listen = &config.listen;
        seed_nodes = dial_seednodes(
            &node.peers,
            &listen.seednodes,
            config.network,
            listen.proxy.is_some(),
            true,
        )
        .await;
    }
    if dns_seeds_deferred {
        if !shutdown.requested() {
            let peers = Arc::clone(&node.peers);
            let book = Arc::clone(&shared_peers);
            let sd = Arc::clone(&shutdown);
            let network = config.network;
            tokio::spawn(async move {
                let outbound = || peers.full_outbound_count();
                let resolve = move || rbitcoin_net::resolve_dns_seeds(network);
                if let Some(addrs) = dns_seeds_when_needed(known_book, outbound, &sd, resolve).await
                {
                    let found = addrs.len();
                    let mut book = book.lock().unwrap_or_else(|e| e.into_inner());
                    book.inject(addrs);
                    info!(
                        "ibd: {found} address(es) found from DNS seeds (book={})",
                        book.len()
                    );
                }
            });
        }
    }
    if proxy_or_onion_without_trust(&config) {
        let _iso = rbitcoin_net::spawn_isolated_broadcast_loop(
            Arc::clone(&mempool),
            config.listen.isolated_dialer(),
            Arc::clone(node.peers.net_totals()),
            std::sync::Arc::clone(&shared_peers),
            node.magic(),
            rbitcoin_net::ephemeral::ISOLATED_RESEND_SWEEP,
        );
    }
    if proxy_seeds_queued && addrman.is_empty() {
        info!("ibd: waiting for a SOCKS seed addrfetch answer…");
        let answered = || seed_book_answered(&node.peers, &seed_nodes, replies_before_seeds);
        let requeue = || {
            requeue_proxy_seeds(&node.peers, config.network)
                + redial_seed_nodes(&node.peers, &seed_nodes)
        };
        if let Some(book) = await_seed_book(
            &shared_peers,
            &shutdown,
            answered,
            SEED_ANSWER_RETRY,
            SEED_ANSWER_WAIT,
            requeue,
        )
        .await
        {
            addrman = book;
            info!(
                "ibd: seed addrfetch filled the book (book={})",
                addrman.len()
            );
        }
    }

    let mut rpc_handle: Option<RpcHandle> = None;
    status.enter(Phase::CatchUp);
    let peerless = main_catch_up_peerless(
        node.hub
            .query
            .index_mode()
            .expect("index mode cell")
            .is_tip(),
        config.max_run_secs,
    );
    if !shutdown.requested() {
        rpc_handle =
            shutdown.or_fail(start_rpc_listener(&config, &node, &mempool, &shared_peers).await);
        if let Some(h) = &rpc_handle {
            let stop = Arc::clone(&h.stop);
            let sd = Arc::clone(&shutdown);
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) && !sd.requested() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                sd.request();
            });
        }
    }
    if addrman.is_empty()
        && seed_nodes_wait(&seed_nodes, peerless, proxy_seeds_queued)
        && !shutdown.requested()
    {
        let redial = || redial_seed_nodes(&node.peers, &seed_nodes);
        if let Some(book) = await_seed_book(
            &shared_peers,
            &shutdown,
            || seed_book_answered(&node.peers, &seed_nodes, replies_before_seeds),
            SEED_ANSWER_RETRY,
            SEED_ANSWER_WAIT,
            redial,
        )
        .await
        {
            addrman = book;
            info!(
                "ibd: seed node addrfetch filled the book (book={})",
                addrman.len()
            );
        }
    }
    let max_out = config.listen.max_outbound.max(1) as usize;
    let candidate_n = max_out.saturating_mul(2).clamp(16, 48);
    let occupied = node.peers.live_outbound_full_relay_nets();
    let mut pinned = config.listen.connect.clone();
    pinned.extend(dns_resolved);
    let trust_peer = config.trust_peer_set();
    let follow_type = follow_dial_type(&pinned);
    let ibd_targets = outbound_dial_targets(trust_peer, &pinned, &addrman, candidate_n, &occupied);
    let mut awaiting_dialable = false;
    if addrman.is_empty() {
        if reachability_removed_rows {
            awaiting_dialable = true;
        } else if proxy_seeds_queued {
            awaiting_dialable = true;
        }
    }
    let catch_up = run_ibd_or_skip(
        &node,
        &ibd_targets,
        max_out,
        &shared_peers,
        &mut addrman,
        &peers_path,
        &shutdown,
        awaiting_dialable,
        peerless,
        &pinned,
        proxy_seeds_queued,
        config.network,
        config.bq_assign_stop_bytes,
    )
    .await;

    // Catch-up may have waited for a peer discovered after the startup book
    // was read. Refresh the follow dial list before tip mode; IBD disconnects
    // its own peers on the way out.
    let occupied_now = node.peers.live_outbound_full_relay_nets();
    let targets = refresh_follow_targets(
        trust_peer,
        &pinned,
        &shared_peers,
        &mut addrman,
        max_out,
        &occupied_now,
    );

    let catch_up = catch_up_with_connect(
        catch_up,
        config.listen.has_pinned_connect(),
        shutdown.requested(),
        node.tip_height().unwrap_or(0),
    );

    // Still enter tip-follow when work is below `--min-chain-work` so later
    // blocks can raise the tip. Relay, getheaders, and wallet listeners stay
    // gated on the hub floor.
    if catch_up.is_complete() {
        if !node.hub.meets_minimum_chain_work() {
            info!("ibd: tip work below --min-chain-work — following without relay; wallet listeners stay down");
        }
    }

    // tip_follow_ready ≠ sh_tip_ready: follow/relay do not wait on SH materialize.
    let mut tip_follow_ready = false;
    let mut sh_tip_ready = false;
    let mut index_writebehind = None;
    let mut enter_tip_mode_now = false;
    if catch_up.is_complete() {
        if !shutdown.requested() {
            enter_tip_mode_now = true;
        }
    }
    if enter_tip_mode_now {
        status.enter(Phase::Indexing);
        let query = Arc::clone(&node.hub.query);
        let cancel = Arc::clone(&shutdown.flag);
        let shindex = config.shindex;
        let gates = tokio::task::spawn_blocking(move || {
            let _region = BlockingRegion::enter();
            enter_tip_mode(&query, Some(cancel), shindex)
        })
        .await
        .map_err(|e| NodeError::Config(format!("tip entry: {e}")));
        // Closed gates: the shutdown tail still joins the write-behind and
        // flushes the store.
        let gates = shutdown.or_fail(gates);
        ensure_sh_writebehind(
            &mut sh_writebehind,
            Arc::clone(&node.hub.query),
            Arc::clone(&shutdown.flag),
            {
                let sd = Arc::clone(&shutdown);
                move || {
                    sd.fail(NodeError::Init(
                        "scripthash or index write-behind failed".into(),
                    ))
                }
            },
        );
        tip_follow_ready = gates.tip_follow_ready;
        sh_tip_ready = gates.sh_tip_ready;
        let mut enter_filters = false;
        if tip_follow_ready {
            if !shutdown.requested() {
                enter_filters = true;
            }
        }
        if enter_filters {
            let index_entry = rbitcoin_query::index_tip_entry(&node.hub.query);
            let trim_hub = Arc::clone(&node.hub);
            let trim_side = !index_entry.spawn;
            let _ = tokio::task::spawn_blocking(move || {
                let _region = BlockingRegion::enter();
                trim_prealloc_at_tip(&trim_hub, trim_side);
            })
            .await;
            if index_entry.advertise_filters {
                info!("blockfilter: already at tip; advertising NODE_COMPACT_FILTERS");
                node.peers.set_compact_filters_service(true);
            }
            if index_entry.spawn {
                let advertise_later = !index_entry.advertise_filters;
                let filter_peers = Arc::clone(&node.peers);
                index_writebehind = Some(rbitcoin_query::spawn_index_writebehind(
                    Arc::clone(&node.hub.query),
                    Arc::clone(&shutdown.flag),
                    {
                        let sd = Arc::clone(&shutdown);
                        move || {
                            sd.fail(NodeError::Init(
                                "scripthash or index write-behind failed".into(),
                            ))
                        }
                    },
                    // Version carries the bit once per peer: advertise only
                    // when served filters reach the tip, not during materialize.
                    move || {
                        if advertise_later {
                            filter_peers.set_compact_filters_service(true);
                        }
                    },
                ));
            }
            let live = match sync_tx_relay(&node, &config, &mempool).await {
                Ok(()) => mempool_blocking(&mempool, MempoolHub::live_count).await,
                Err(e) => Err(e),
            };
            match live {
                Ok(mp_live) => {
                    info!(
                        "node: catch-up complete tip={:?} — tip tracking + block/tx relay \
                         (mempool live={}, shindex={}, sh_tip_ready={})",
                        node.tip_height(),
                        mp_live,
                        config.shindex,
                        sh_tip_ready
                    );
                    let _probes = spawn_sh_spend_probes(&node.hub.query, &config, &shutdown.flag);
                    let _scan = spawn_sh_spend_scan(&node.hub.query, &config, &shutdown.flag);
                    let _seeder = spawn_sh_totals_seeder(&node.hub.query, &config, &shutdown.flag);
                    let _unspent =
                        spawn_sh_unspent_seeder(&node.hub.query, &config, &shutdown.flag);
                }
                Err(e) => shutdown.fail(e),
            }
        } else if shutdown.requested() {
            warn!("node: tip entry interrupted — restart to resume");
        }
    } else if !shutdown.requested() {
        end_incomplete_catch_up(node.tip_height(), config.max_run_secs, &shutdown);
    }

    let mut follow_now = false;
    if tip_follow_ready {
        if !shutdown.requested() {
            follow_now = true;
        }
    }
    if follow_now {
        node.hub.resume_rpc_tip_reads_for_follow();
        // Pinned `--connect` / `--trust-peer` dial every target. The address
        // book fills up to `--max-outbound` on its own path below.
        let pinned_follow = config.trust_peer_set() || config.listen.has_pinned_connect();
        let follow_n = if pinned_follow {
            targets.len()
        } else {
            max_out
        };
        // Arm before those connects. A dead proxy holds the connect, and
        // `setmocktime` during that hold must not restart the 10s. Catch-up
        // already stored a dial; drop it here. No queued dial means the
        // window opens on this clock.
        if addrman.is_empty() {
            if seednodes_allowed(&config.listen) {
                arm_seednode_follow_wait(&node.hub.clock, 0);
            }
        }
        if !addrman.is_empty() {
            if seednodes_allowed(&config.listen) {
                arm_seednode_follow_wait(&node.hub.clock, follow_n);
                let seeds = config.listen.seednodes.clone();
                let network = config.network;
                let proxied = config.listen.proxy.is_some();
                let peers = Arc::clone(&node.peers);
                let clock = Arc::clone(&node.hub.clock);
                let stop = Arc::clone(&shutdown.flag);
                tokio::spawn(async move {
                    let started = loop {
                        if stop.load(Ordering::SeqCst) {
                            return;
                        }
                        if let Some(at) = seednode_window_start(clock.connection_attempt_at()) {
                            break at;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    };
                    loop {
                        if stop.load(Ordering::SeqCst) {
                            return;
                        }
                        if seednode_delay_elapsed(started, clock.now_secs()) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    if stop.load(Ordering::SeqCst) {
                        return;
                    }
                    if peers.outbound_full_relay_ids().len() >= 2 {
                        return;
                    }
                    dial_seednodes(&peers, &seeds, network, proxied, false).await;
                });
            }
        }
        if pinned_follow {
            if catch_up.dial_failed_all() {
                for peer in targets.iter().take(follow_n) {
                    if let Err(e) = node.peers.dial_net(*peer, follow_type) {
                        warn!("node: follow dial {peer}: {e}");
                    }
                }
            } else {
                for (i, peer) in targets.iter().take(follow_n).enumerate() {
                    if shutdown.requested() {
                        break;
                    }
                    let to = follow_connect_timeout(&node.dialer(), *peer);
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => {
                            warn!("signal: skip remaining follow connects");
                            break;
                        }
                        result = tokio::time::timeout(to, node.follow_from_net_as(*peer, follow_type)) => {
                            match result {
                                Ok(Ok(())) => {
                                    info!(
                                        "node: following peer[{i}] {peer} (live={})",
                                        node.follow_live_count()
                                    );
                                }
                                Ok(Err(e)) => warn!("node: follow {peer} failed: {e}"),
                                Err(_) => warn!("node: follow {peer} timed out ({to:?})"),
                            }
                        }
                    }
                }
                if node.follow_live_count() == 0 {
                    if !targets.is_empty() {
                        warn!("node: no follow peers connected — tip announce may stall");
                    }
                }
            }
        } else {
            // Queued, not awaited: a shortfall must not block the supervisor,
            // and `follow_live` is still 0 until the handshakes finish.
            refill_outbound_full_relay(&config, &node.peers, &shared_peers, max_out);
        }
        // From here the 2 s redial pass reconnects any `--connect` address
        // without a live session. Hostnames were registered before catch-up
        // (`set_connect_hosts`).
        node.peers.set_connect_addrs(config.listen.connect.clone());
        // Dial can leave IBD before the tip-follow loop. Relay has to match
        // that edge before Electrum binds.
        shutdown.or_fail(sync_tx_relay(&node, &config, &mempool).await);
    }

    let (mut electrum_handles, mut electrum_bridge, electrum_onion) = shutdown.or_fail(
        start_electrum_if_ready(
            sh_tip_ready,
            config.listen.electrum,
            config.sptweaks_dust,
            config.electrum_max_subs,
            config.electrum_max_sp_subs,
            config.electrum_idle_timeout,
            config.electrum_max_conn_per_source,
            config.wallet_trusted_proxies.clone(),
            &shutdown,
            &node.hub,
            &params,
            &mempool,
            &status.electrum_listen,
        )
        .await,
    );
    if let (Some(ctl), Some(h)) = (tor_ctl.as_ref(), electrum_handles.first()) {
        shutdown.or_fail(
            add_wallet_onion(
                &shutdown,
                &config,
                ctl,
                WalletListener::Electrum,
                h.local_addr,
                Some(Arc::clone(&electrum_onion)),
            )
            .await,
        );
    }
    if let Some(h) = electrum_handles.first() {
        publish_listener_addr(config.datadir.path(), "electrum", h.local_addr);
    }
    let mut esplora_handles = shutdown.or_fail(
        start_esplora_if_ready(
            sh_tip_ready,
            config.listen.esplora.clone(),
            config.network,
            config
                .esplora_block_template
                .then_some(config.mempool.blocksonly),
            config.esplora_max_inflight,
            config.esplora_max_conn_per_source,
            config.wallet_trusted_proxies.clone(),
            config.esplora_min_drain_rate,
            config.esplora_reply_bytes,
            &shutdown,
            Arc::clone(&node.hub),
            &mempool,
        )
        .await,
    );
    if let (Some(ctl), Some(h)) = (tor_ctl.as_ref(), esplora_handles.first()) {
        shutdown.or_fail(
            add_wallet_onion(
                &shutdown,
                &config,
                ctl,
                WalletListener::Esplora,
                h.local_addr,
                None,
            )
            .await,
        );
    }
    if let Some(h) = esplora_handles.first() {
        publish_listener_addr(config.datadir.path(), "esplora", h.local_addr);
    }
    let sv2_tp = if shutdown.requested() {
        None
    } else {
        shutdown.or_fail(start_sv2_tp(&config, &node.hub).await)
    };
    let sv2_stats = sv2_tp.as_ref().map(Sv2TpHandle::stats);
    if let Some(s) = &sv2_stats {
        status.attach_sv2(Arc::clone(s));
    }
    let mut i2p_wallet = Vec::new();
    if !shutdown.requested() {
        if let Some(addr) = config.listen.i2p_sam {
            if let Some(h) = electrum_handles.first() {
                i2p_wallet.extend(
                    shutdown.or_fail(
                        wallet_i2p_forward(
                            &shutdown,
                            addr,
                            &config,
                            WalletListener::Electrum,
                            h.local_addr.port(),
                        )
                        .await,
                    ),
                );
            }
            if let Some(h) = esplora_handles.first() {
                i2p_wallet.extend(
                    shutdown.or_fail(
                        wallet_i2p_forward(
                            &shutdown,
                            addr,
                            &config,
                            WalletListener::Esplora,
                            h.local_addr.port(),
                        )
                        .await,
                    ),
                );
            }
        }
    }

    if let Some(cmd) = config
        .startup_notify
        .as_deref()
        .filter(|_| !shutdown.requested())
    {
        match std::process::Command::new("sh").arg("-c").arg(cmd).status() {
            Ok(st) if st.success() => {}
            Ok(st) => warn!("startup-notify exited {st}: {cmd}"),
            Err(e) => warn!("startup-notify failed: {e}: {cmd}"),
        }
    }

    let mut follow_loop = false;
    if tip_follow_ready {
        if config.max_run_secs != Some(0) {
            if !shutdown.requested() {
                follow_loop = true;
            }
        }
    }
    if follow_loop {
        status.enter(Phase::Following);
        let deadline = config
            .max_run_secs
            .map(|s| Instant::now() + Duration::from_secs(s));
        let mut last_tip = node.tip_height().unwrap_or(0);
        let started = Instant::now();
        let mut last_tip_change = Instant::now();
        let stale_tip = config.stale_tip;
        let mut tip_rx = node.hub.subscribe_tips();
        let mut perf_tick = tokio::time::interval(config.tip_perf_every);
        let mut rss_cadence = RssCadence::default();
        perf_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        perf_tick.tick().await;
        let mut rpc_stop_tick = tokio::time::interval(Duration::from_millis(50));
        rpc_stop_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        rpc_stop_tick.tick().await;
        // Persistent — a one-shot sleep in the select is reset by perf/RPC ticks.
        let mut stale_poll = tokio::time::interval(config.stale_poll);
        stale_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        stale_poll.tick().await;
        // Same clock as `--connect` redial. Below-cap full-relay refill uses
        // this tick, not the 600s stale poll.
        let mut refill_tick = tokio::time::interval(config.connect_redial);
        refill_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        refill_tick.tick().await;
        let mut window_blocks: u64 = 0;

        loop {
            if shutdown.requested() {
                break;
            }
            if let Some(d) = deadline {
                if Instant::now() >= d {
                    break;
                }
            }

            // Electrum and Esplora stay down until `--min-chain-work` is met
            // and (with `--sh-index`) write-behind covers the tip.
            let mut electrum_due = false;
            if config.listen.electrum.is_some() {
                if electrum_handles.is_empty() {
                    electrum_due = true;
                }
            }
            let mut esplora_due = false;
            if config.listen.esplora.is_some() {
                if esplora_handles.is_empty() {
                    esplora_due = true;
                }
            }
            let mut either_due = false;
            if electrum_due {
                either_due = true;
            } else if esplora_due {
                either_due = true;
            }
            if either_due {
                if wallet_listeners_ready(
                    node.hub.meets_minimum_chain_work(),
                    config.shindex,
                    || node.hub.query.sh_is_tip_ready(),
                ) {
                    let mut electrum_bound = None;
                    let mut esplora_bound = None;
                    if electrum_due {
                        let (handles, bridge, onion) = shutdown.or_fail(
                            start_electrum_if_ready(
                                true,
                                config.listen.electrum,
                                config.sptweaks_dust,
                                config.electrum_max_subs,
                                config.electrum_max_sp_subs,
                                config.electrum_idle_timeout,
                                config.electrum_max_conn_per_source,
                                config.wallet_trusted_proxies.clone(),
                                &shutdown,
                                &node.hub,
                                &params,
                                &mempool,
                                &status.electrum_listen,
                            )
                            .await,
                        );
                        if let Some(h) = handles.first() {
                            publish_listener_addr(config.datadir.path(), "electrum", h.local_addr);
                            electrum_bound = Some((h.local_addr, onion));
                        }
                        electrum_bridge = bridge;
                        electrum_handles = handles;
                    }
                    if esplora_due {
                        let handles = shutdown.or_fail(
                            start_esplora_if_ready(
                                true,
                                config.listen.esplora.clone(),
                                config.network,
                                config
                                    .esplora_block_template
                                    .then_some(config.mempool.blocksonly),
                                config.esplora_max_inflight,
                                config.esplora_max_conn_per_source,
                                config.wallet_trusted_proxies.clone(),
                                config.esplora_min_drain_rate,
                                config.esplora_reply_bytes,
                                &shutdown,
                                Arc::clone(&node.hub),
                                &mempool,
                            )
                            .await,
                        );
                        if let Some(h) = handles.first() {
                            publish_listener_addr(config.datadir.path(), "esplora", h.local_addr);
                            esplora_bound = Some(h.local_addr);
                        }
                        esplora_handles = handles;
                    }
                    if electrum_bound.is_some() || esplora_bound.is_some() {
                        info!("node: tip readiness met — wallet services bound");
                    }
                    if let Some(ctl) = tor_ctl.as_ref().filter(|_| !shutdown.requested()) {
                        if let Some((addr, onion)) = electrum_bound.as_ref() {
                            shutdown.or_fail(
                                add_wallet_onion(
                                    &shutdown,
                                    &config,
                                    ctl,
                                    WalletListener::Electrum,
                                    *addr,
                                    Some(Arc::clone(onion)),
                                )
                                .await,
                            );
                        }
                        if let Some(addr) = esplora_bound {
                            shutdown.or_fail(
                                add_wallet_onion(
                                    &shutdown,
                                    &config,
                                    ctl,
                                    WalletListener::Esplora,
                                    addr,
                                    None,
                                )
                                .await,
                            );
                        }
                    }
                    if let Some(sam) = config.listen.i2p_sam.filter(|_| !shutdown.requested()) {
                        if let Some((addr, _)) = electrum_bound {
                            i2p_wallet.extend(
                                shutdown.or_fail(
                                    wallet_i2p_forward(
                                        &shutdown,
                                        sam,
                                        &config,
                                        WalletListener::Electrum,
                                        addr.port(),
                                    )
                                    .await,
                                ),
                            );
                        }
                        if let Some(addr) = esplora_bound {
                            i2p_wallet.extend(
                                shutdown.or_fail(
                                    wallet_i2p_forward(
                                        &shutdown,
                                        sam,
                                        &config,
                                        WalletListener::Esplora,
                                        addr.port(),
                                    )
                                    .await,
                                ),
                            );
                        }
                    }
                }
            }

            // Prefer shutdown, then the perf tick when both ready. Do **not**
            // put tip_rx ahead of perf under `biased` — multi-block catch-up can
            // keep tip events always ready and starve meters (no tip: perf lines).
            let rpc_live = rpc_handle.is_some();
            let wake = tip_follow_next_wake(
                shutdown.cancelled(),
                rpc_live.then_some(&mut rpc_stop_tick),
                &mut perf_tick,
                &mut tip_rx,
                &mut stale_poll,
                &mut refill_tick,
                node.peers.addrfetch_learned(),
                deadline,
            )
            .await;
            match finish_tip_follow_wake(
                &node,
                &config,
                &mempool,
                rpc_handle.as_ref(),
                &wake,
                &shutdown,
            )
            .await
            {
                Ok(false) => {}
                Ok(true) => break,
                Err(e) => {
                    shutdown.fail(e);
                    break;
                }
            }

            if matches!(wake, TipFollowWake::Perf) {
                match mempool_blocking(&mempool, |mp| {
                    mp.publish_fee_floor();
                    mp.reattempt_unbroadcast_due();
                    mp.persist_due()
                })
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => warn!("mempool persist_due: {e}"),
                    Err(e) => {
                        shutdown.fail(e);
                        break;
                    }
                }
                log_settle_waits();
                let mp = mempool.sample_reset_perf();
                let (esp_n, esp_us, esp_max) = rbitcoin_esplora::sample_reset_perf();
                let (el_n, el_us, el_max) = rbitcoin_electrum::sample_reset_perf();
                let serve = sample_reset_serve_perf();
                let sv2 = sv2_stats
                    .as_ref()
                    .map(|s| (s.fee_checks.take_window().0, s.builds.take_window()));
                let blks = std::mem::take(&mut window_blocks);
                if log_enabled(Level::Debug, Category::Tip) {
                    let live = match mempool_blocking(&mempool, MempoolHub::live_count).await {
                        Ok(live) => live,
                        Err(e) => {
                            shutdown.fail(e);
                            break;
                        }
                    };
                    let follow_live = node.follow_live_count();
                    let acc_avg = mp
                        .accept_us
                        .checked_div(mp.accepts + mp.rejects)
                        .unwrap_or(mp.accept_us);
                    let esp_avg = esp_us.checked_div(esp_n).unwrap_or(0);
                    let el_avg = el_us.checked_div(el_n).unwrap_or(0);
                    let (sv2_checks, sv2_builds, sv2_build_us, sv2_build_max_us) = sv2
                        .map(|(checks, (n, us, max))| (checks, n, us, max))
                        .unwrap_or((0, 0, 0, 0));
                    let line = tip_perf_json(&TipPerfLog {
                        rss: if rss_cadence.deep_due(std::time::Instant::now()) {
                            read_platform_rss()
                        } else {
                            read_platform_rss_fast()
                        },
                        cache_bodies: node.hub.cache_body_count(),
                        held_bodies: node.hub.held_body_count(),
                        mp_live: live,
                        follow_live,
                        blocks: blks,
                        accepts: mp.accepts,
                        rejects: mp.rejects,
                        accept_avg_us: acc_avg,
                        accept_max_us: mp.accept_max_us,
                        accept_lock_us: mp.accept_lock_us,
                        accept_utxo_us: mp.accept_utxo_us,
                        accept_script_us: mp.accept_script_us,
                        accept_durable_us: mp.accept_durable_us,
                        inv_tx: mp.inv_tx,
                        getdata_tx: mp.getdata_tx,
                        announce: mp.announce,
                        esplora_n: esp_n,
                        esplora_avg_us: esp_avg,
                        esplora_max_us: esp_max,
                        electrum_n: el_n,
                        electrum_avg_us: el_avg,
                        electrum_max_us: el_max,
                        serve_n: serve.n,
                        serve_bytes: serve.bytes,
                        serve_tx: serve.tx_count,
                        serve_avg_us: serve.wall_ns.checked_div(serve.n).unwrap_or(0) / 1_000,
                        serve_max_us: serve.max_ns / 1_000,
                        sv2_checks,
                        sv2_builds,
                        sv2_build_avg_us: sv2_build_us.checked_div(sv2_builds).unwrap_or(0),
                        sv2_build_max_us,
                    });
                    debug!(Tip, "perf {line}");
                }
            }

            if matches!(wake, TipFollowWake::Refill) {
                refill_outbound_full_relay(&config, &node.peers, &shared_peers, max_out);
                continue;
            }

            let tip = node.tip_height().unwrap_or(0);
            let elapsed = started.elapsed().as_secs().max(1);
            let delta = tip.saturating_sub(start_tip);

            let follow_live = node.follow_live_count();
            let kind = tip_follow_wake_kind(&wake, last_tip);
            if let TipFollowWake::Tip(ev) = &wake {
                let h = ev.height;
                if h != last_tip {
                    debug!(Node,
                        "tip={h} (+{delta} since start, elapsed {elapsed}s, follow_live={follow_live})"
                    );
                    window_blocks = window_blocks.saturating_add(h.saturating_sub(last_tip) as u64);
                    last_tip = h;
                    last_tip_change = Instant::now();
                }
            }
            if !tip_follow_checks_stale(kind) {
                continue;
            }

            if tip != last_tip {
                debug!(Node,
                    "tip={tip} (+{delta} since start, elapsed {elapsed}s, follow_live={follow_live})"
                );
                window_blocks = window_blocks.saturating_add(tip.saturating_sub(last_tip) as u64);
                last_tip = tip;
                last_tip_change = Instant::now();
                continue;
            }

            let stagnant = last_tip_change.elapsed() >= stale_tip;
            if !stagnant {
                node.peers.note_outbound_pass(OutboundPass::NotStagnant);
                continue;
            }
            if config.listen.has_pinned_connect() {
                node.peers.note_outbound_pass(OutboundPass::SkippedPinned);
                continue;
            }
            if !config.listen.use_seeds {
                node.peers.note_outbound_pass(OutboundPass::SkippedSeedsOff);
                continue;
            }
            if shutdown.requested() {
                continue;
            }
            // Below `--max-outbound` the refill tick adds peers. This arm
            // only rotates one full-relay session once the quota is full.
            let rows = node.peers.outbound_full_relay_rows();
            if !stale_follow_needs_room(rows.len(), max_out) {
                node.peers.note_outbound_pass(OutboundPass::NoSpare);
                continue;
            }
            let ids: Vec<u64> = rows.iter().map(|(id, _)| *id).collect();
            let groups: Vec<u64> = rows
                .iter()
                .map(|(_, net)| netgroup_net(*net, addrman.asmap()))
                .collect();
            let salt = node.hub.clock.now_secs();
            let Some(evict_id) = rbitcoin_net::pick_stale_follow_evict(&ids, salt, &groups) else {
                node.peers.note_outbound_pass(OutboundPass::NoSpare);
                continue;
            };
            let replacement =
                stale_follow_replacement(&node.peers, &shared_peers, evict_id, max_out);
            if replacement.is_empty() {
                node.peers.note_outbound_pass(OutboundPass::NoSpare);
                continue;
            }
            last_tip_change = Instant::now();
            node.peers.disconnect_id(evict_id);
            info!("node: stale tip — replacing outbound {evict_id}");
            queue_outbound_full_relay(&node.peers, &shared_peers, &replacement);
            node.peers.note_outbound_pass(OutboundPass::Rotated);
        }
    }

    status.enter(Phase::Stopping);
    {
        let end_tip = node.tip_height().unwrap_or(0);
        let blocks_this_run = end_tip.saturating_sub(start_tip);
        let uptime = run_started.elapsed();
        let uptime_secs = uptime.as_secs_f64().max(1e-9);
        let blocks_per_hour = (blocks_this_run as f64) * 3600.0 / uptime_secs;
        info!(
            "node: shutting down tip={end_tip:?} (+{blocks_this_run} blocks this run, \
             uptime={uptime:?}, ~{blocks_per_hour:.1} blk/h)"
        );
    }

    // Shutdown tail. Every step runs: a failed one is logged and skipped
    // past, and a failed task or store flush is kept as the exit error.
    // First the writers stop. Then the saves
    // run in order of what each costs to rebuild: the store (a dirty
    // scripthash index is a full rebuild), the mempool (relay refills it),
    // then the address book.
    let tail_start = Instant::now();
    for e in electrum_handles {
        e.shutdown().await;
    }
    if let Some(h) = electrum_bridge {
        h.abort();
        let _ = h.await;
    }
    for e in esplora_handles {
        e.shutdown().await;
    }
    if let Some(h) = sv2_tp {
        h.shutdown().await;
    }
    if let Some(h) = rpc_handle {
        if h.stop.load(Ordering::SeqCst) {
            info!("rpc: stop requested via JSON-RPC");
        }
        h.shutdown().await;
    }
    shutdown.request();
    let listeners = tail_start.elapsed();
    let mut step = Instant::now();
    let mut lap = || {
        let took = step.elapsed();
        step = Instant::now();
        took
    };
    if let Some(h) = sh_writebehind {
        let _ = h.join();
    }
    if let Some(h) = sh_rebuild {
        let _ = h.join();
    }
    if let Some(h) = index_writebehind {
        let _ = h.join();
    }
    let writebehind = lap();
    // Stop P2P sessions before draining tip-accept and flushing the store so
    // no live peer can enqueue a late block connect during the shutdown flush.
    let hub = std::sync::Arc::clone(&node.hub);
    node.shutdown().await;
    let p2p_stop = lap();
    // Close the chain to new tip connects and drain every running or queued
    // tip-accept job via a FIFO barrier before the final spend checkpoint and
    // store flush.
    let idle_hub = std::sync::Arc::clone(&hub);
    let idle = tokio::task::spawn_blocking(move || {
        let _g = BlockingRegion::enter();
        idle_hub.drain_tip_accept_for_shutdown();
    })
    .await;
    // The flush still holds `connect_lock` and `tip_commit`.
    shutdown.or_fail(idle.map_err(|e| NodeError::Config(format!("tip-accept idle: {e}"))));
    let tip_accept = lap();
    // One spend checkpoint at the snapshot, then Class C. Not `Store::flush`.
    spend_sync.shutdown();
    let spend_checkpoint = lap();
    // Host-friendly: fsync tip tables; MS_ASYNC Class A.
    // Full multi‑GiB fdatasync froze the desktop for 1–2+ minutes on exit.
    flush_store_for_exit(&hub, &shutdown);
    let store_flush = lap();
    let flushed = mempool_blocking(&mempool, |mp| {
        mp.flush().map(|()| (mp.generation(), mp.live_count()))
    })
    .await;
    match flushed {
        Ok(Ok((gen, live))) => info!("node: mempool flushed gen={gen} live={live}"),
        Ok(Err(e)) => warn!("node: mempool flush warning: {e}"),
        Err(e) => {
            warn!("node: mempool flush warning: {e}");
            shutdown.fail(e);
        }
    }
    let mempool_flush = lap();
    if let Ok(g) = shared_peers.lock() {
        addrman.merge_from(&g);
    }
    if let Err(e) = addrman.save(&peers_path) {
        warn!("peers: final save {}: {e}", peers_path.display());
    } else {
        info!(
            "peers: saved {} address(es) to {}",
            addrman.len(),
            peers_path.display()
        );
    }
    let peers = p2p_stop + lap();
    info!(
        "node: shutdown steps since_request={:?} tail={:?} listeners={listeners:?} \
         writebehind={writebehind:?} tip_accept={tip_accept:?} \
         spend_checkpoint={spend_checkpoint:?} store_flush={store_flush:?} \
         mempool_flush={mempool_flush:?} peers={peers:?}",
        shutdown.since_requested(),
        tail_start.elapsed()
    );
    shutdown.result()?;
    info!("node: clean exit");
    Ok(())
}

/// One INFO line per 5 s window in which an Esplora or Electrum read met a
/// block connect holding the pool. Quiet otherwise.
fn log_settle_waits() {
    let settle = &rbitcoin_net::SETTLE_WAITS;
    let (n, us, max_us) = settle.waits.take_window();
    let gave_up = settle.gave_up.take_window();
    let refused = settle.refused.take_window();
    if n == 0 {
        if refused == 0 {
            return;
        }
    }
    info!(
        "api: settle waits={n} total_ms={} max_ms={} gave_up={gave_up} refused={refused} \
         (reads that met a block connect)",
        us / 1000,
        max_us / 1000
    );
}

/// The store flush of the shutdown tail. A store that did not reach the
/// disk fails the stop, so the process exits non-zero.
#[doc(hidden)]
pub fn flush_store_for_exit(hub: &rbitcoin_net::ChainHub, shutdown: &Shutdown) {
    match hub.flush_for_shutdown() {
        Ok(()) => info!("node: store flushed (shutdown-friendly)"),
        Err(e) => {
            warn!("node: flush warning: {e}");
            shutdown.fail(NodeError::Store(e));
        }
    }
}

/// Release excess preallocated file headroom once catch-up reaches the tip.
#[doc(hidden)]
pub fn trim_prealloc_at_tip(hub: &rbitcoin_net::ChainHub, trim_side_indexes: bool) {
    match hub.trim_prealloc_for_tip(trim_side_indexes) {
        Ok(0) => {}
        Ok(bytes) => info!("node: tip prealloc trim released={bytes} B"),
        Err(e) => warn!("node: tip prealloc trim skipped: {e}"),
    }
}

#[doc(hidden)]
pub fn tip_meets_min_work(config: &NodeConfig, hub: &rbitcoin_net::ChainHub) -> bool {
    match hub.chain_work() {
        Ok(w) => config.meets_minimum_chain_work(w.to_be_bytes()),
        Err(_) => config.minimum_chain_work.is_none(),
    }
}

#[doc(hidden)]
pub fn should_resolve_default_seeds(config: &NodeConfig) -> bool {
    let mut resolve = false;
    if seeds_allowed(config) {
        if config.listen.proxy.is_none() {
            resolve = true;
        }
    }
    resolve
}

#[doc(hidden)]
pub fn should_queue_proxy_seeds(config: &NodeConfig) -> bool {
    let mut queue = false;
    if seeds_allowed(config) {
        if config.listen.proxy.is_some() {
            if config.listen.clearnet_reachable() {
                if !socks_dns_seed_dests(config.network).is_empty() {
                    queue = true;
                }
            }
        }
    }
    queue
}

/// Behind `--proxy` with no clearnet reachable, no seed hostname is asked,
/// so the fixed onion, I2P, and CJDNS seeds are the only first peers.
#[doc(hidden)]
pub fn should_add_fixed_seeds_behind_proxy(config: &NodeConfig) -> bool {
    let mut add = false;
    if seeds_allowed(config) {
        if config.listen.proxy.is_some() {
            if !config.listen.clearnet_reachable() {
                add = true;
            }
        }
    }
    add
}

#[doc(hidden)]
pub fn seeds_allowed(config: &NodeConfig) -> bool {
    let mut allowed = false;
    if config.listen.use_seeds {
        if !config.trust_peer_set() {
            if !config.listen.has_pinned_connect() {
                if config.signet_challenge.is_none() {
                    allowed = true;
                }
            }
        }
    }
    allowed
}

/// DNS seed hostnames are looked up only when this node can dial IPv4 or
/// IPv6. Under `--only-net onion` the fixed onion seeds still apply.
#[doc(hidden)]
pub fn should_resolve_dns_seeds(config: &NodeConfig) -> bool {
    let mut resolve = false;
    if should_resolve_default_seeds(config) {
        if config.listen.clearnet_reachable() {
            resolve = true;
        }
    }
    resolve
}

/// Isolated broadcast dials peers other than the pinned session.
/// A proxy or onion path to that one peer does not turn it on.
pub fn proxy_or_onion_without_trust(config: &NodeConfig) -> bool {
    let proxy_or_onion = config.listen.proxy.is_some() || config.listen.onion.is_some();
    proxy_or_onion && !config.trust_peer_set()
}

/// Genesis `--connect` whose first catch-up accepts nothing is treated as
/// finished so the process stays up. The later dial is a follow session
/// (16 blocks in flight on the tip index path), not a return to the IBD
/// window. A non-zero tip that has not finished catch-up stays in IBD.
pub fn catch_up_with_connect(
    catch_up: CatchUp,
    has_connect: bool,
    shutdown: bool,
    tip: u32,
) -> CatchUp {
    if catch_up.is_complete() || shutdown || !has_connect || tip > 0 {
        catch_up
    } else {
        CatchUp::complete_dial_failed()
    }
}

/// Tip-follow may run below `--min-chain-work`. Relay stays off until the floor.
pub fn relay_while_following(meets_min_work: bool, blocks_only: bool, in_ibd: bool) -> bool {
    meets_min_work && !blocks_only && !in_ibd
}

/// `--connect` names under `--proxy`: pinned by name, so the proxy resolves them.
pub fn proxied_connect_names(hosts: &[String], network: Network) -> Vec<rbitcoin_net::NetAddr> {
    let port = network.default_p2p_port();
    hosts
        .iter()
        .filter_map(|h| {
            let with_port = rbitcoin_net::ensure_host_port(h, Some(port)).ok()?;
            if let Ok(net) = rbitcoin_net::parse_peer_net(&with_port) {
                return Some(net);
            }
            let (host, port) = with_port.rsplit_once(':')?;
            let name = rbitcoin_net::NetAddr::name(host, port.parse().ok()?);
            if name.is_none() {
                rbitcoin_log::warn!(
                    "not pinning {with_port}: too many distinct proxied host names"
                );
            }
            name
        })
        .collect()
}

fn lookup_peer_host(host: &str, port: u16) -> Result<NetAddr, String> {
    rbitcoin_net::parse_peer_addr_with_port(host, Some(port))
        .map(NetAddr::from_socket)
        .map_err(|e| e.to_string())
}

pub async fn resolve_connect_dns(hosts: &[String], network: Network) -> Vec<rbitcoin_net::NetAddr> {
    if hosts.is_empty() {
        return Vec::new();
    }
    let hosts = hosts.to_vec();
    let port = network.default_p2p_port();
    tokio::task::spawn_blocking(move || {
        hosts
            .iter()
            .filter_map(|h| lookup_peer_host(h, port).ok())
            .collect()
    })
    .await
    .unwrap_or_default()
}

/// Dial `--seed-node` rows as addr-fetch and return the resolved addresses.
/// `empty_book` is the Core log for a book with no peers; the other log is
/// the 10s fallback.
async fn dial_seednodes(
    peers: &rbitcoin_net::PeerHub,
    raws: &[String],
    network: Network,
    proxied: bool,
    empty_book: bool,
) -> Vec<NetAddr> {
    let raws = raws.to_vec();
    let resolved = tokio::task::spawn_blocking(move || {
        raws.into_iter()
            .map(|raw| {
                let addr = resolve_seednode(&raw, network, proxied);
                (raw, addr)
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_default();
    let mut seeds = Vec::new();
    for (raw, addr) in resolved {
        let addr = match addr {
            Ok(addr) => addr,
            Err(e) => {
                warn!("seednode {raw}: {e}");
                continue;
            }
        };
        if empty_book {
            info!("Empty addrman, adding seednode ({raw}) to addrfetch");
        } else {
            info!(
                "Couldn't connect to peers from addrman after {ADD_NEXT_SEEDNODE_SECS} seconds. Adding seednode ({raw}) to addrfetch"
            );
        }
        if let Err(e) = peers.dial_net(addr, PeerConnType::AddrFetch) {
            warn!("seednode dial {addr}: {e}");
        }
        seeds.push(addr);
    }
    seeds
}

/// Ask the `--seed-node` addresses again as addr-fetch, skipping a seed with
/// a dial queued, connecting, or live; how many were queued.
#[doc(hidden)]
pub fn redial_seed_nodes(peers: &rbitcoin_net::PeerHub, seed_nodes: &[NetAddr]) -> usize {
    seed_nodes
        .iter()
        .filter(|addr| peers.dial_once(**addr, PeerConnType::AddrFetch))
        .count()
}

/// Core dials `-seednode` at startup when the book is empty. Catch-up picks
/// its peers once, so under [`Peerless::Redial`] it waits for a seed's
/// `getaddr` answer rather than starting with no target. A catch-up that
/// gives up without peers does not wait; tip follow dials what the seeds
/// answer. A `--proxy` seed wait already asked the seed nodes too, so this
/// one does not follow it.
#[doc(hidden)]
pub fn seed_nodes_wait(seed_nodes: &[NetAddr], peerless: Peerless, proxy_waited: bool) -> bool {
    !seed_nodes.is_empty() && !proxy_waited && matches!(peerless, Peerless::Redial { .. })
}

#[doc(hidden)]
pub fn queue_proxy_seed_addrfetch(peers: &Arc<rbitcoin_net::PeerHub>, network: Network) -> usize {
    let mut n = 0usize;
    for (host, port) in socks_dns_seed_dests(network) {
        match peers.dial_domain(host.clone(), port, PeerConnType::AddrFetch) {
            Ok(()) => n += 1,
            Err(e) => warn!("seednode dial {host}:{port}: {e}"),
        }
    }
    n
}

/// Re-queue the `--proxy` DNS seeds when no addr-fetch session is live.
/// A seed domain has no dial claim, so a live session is what keeps a
/// second dial of it from stacking.
#[doc(hidden)]
pub fn requeue_proxy_seeds(peers: &Arc<rbitcoin_net::PeerHub>, network: Network) -> usize {
    let answering = peers
        .snapshot()
        .iter()
        .any(|p| p.conn_type == PeerConnType::AddrFetch);
    if answering {
        return 0;
    }
    queue_proxy_seed_addrfetch(peers, network)
}

/// Core `DNSSEEDS_DELAY_FEW_PEERS`: a known book tries its own peers this
/// long before the DNS seeds are asked.
pub const DNSSEEDS_DELAY_FEW_PEERS: Duration = Duration::from_secs(11);
/// Core `DNSSEEDS_DELAY_MANY_PEERS`: the wait for a book of at least
/// [`DNSSEEDS_DELAY_PEER_THRESHOLD`] rows, checked every
/// [`DNSSEEDS_DELAY_FEW_PEERS`].
pub const DNSSEEDS_DELAY_MANY_PEERS: Duration = Duration::from_secs(5 * 60);
/// Core `DNSSEEDS_DELAY_PEER_THRESHOLD`.
pub const DNSSEEDS_DELAY_PEER_THRESHOLD: usize = 1000;
/// Core `SEED_OUTBOUND_CONNECTION_THRESHOLD`: this many outbound full-relay
/// peers make the DNS seeds unnecessary.
pub const SEED_OUTBOUND_CONNECTION_THRESHOLD: usize = 2;

/// Core `ThreadDNSAddressSeed`. An empty book (`book_len == 0`) asks the
/// DNS seeds at once. A known book waits [`DNSSEEDS_DELAY_FEW_PEERS`], or
/// [`DNSSEEDS_DELAY_MANY_PEERS`] past the threshold, and returns `None` at
/// the first check with [`SEED_OUTBOUND_CONNECTION_THRESHOLD`] outbound
/// peers up. Shutdown returns `None`. Otherwise `resolve` runs on the
/// blocking pool and its addresses are returned.
#[doc(hidden)]
pub async fn dns_seeds_when_needed(
    book_len: usize,
    full_outbound: impl Fn() -> usize,
    shutdown: &Shutdown,
    resolve: impl FnOnce() -> Vec<SocketAddr> + Send + 'static,
) -> Option<Vec<SocketAddr>> {
    if book_len > 0 {
        let mut left = if book_len >= DNSSEEDS_DELAY_PEER_THRESHOLD {
            DNSSEEDS_DELAY_MANY_PEERS
        } else {
            DNSSEEDS_DELAY_FEW_PEERS
        };
        info!("ibd: waiting {}s before querying DNS seeds", left.as_secs());
        while !left.is_zero() {
            let step = left.min(DNSSEEDS_DELAY_FEW_PEERS);
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return None,
                () = tokio::time::sleep(step) => {}
            }
            left -= step;
            if full_outbound() >= SEED_OUTBOUND_CONNECTION_THRESHOLD {
                info!("ibd: P2P peers available. Skipped DNS seeding.");
                return None;
            }
        }
    }
    if shutdown.requested() {
        return None;
    }
    tokio::task::spawn_blocking(resolve).await.ok()
}

/// Whether a seed has answered: a `getaddr` reply of more than one address
/// since `replies_before`, or any row from a `--seed-node`'s own addr-fetch
/// session. A row from an inbound peer, or a DNS seed's one-row
/// self-announce, is in the book but is not an answer.
#[doc(hidden)]
pub fn seed_book_answered(
    peers: &rbitcoin_net::PeerHub,
    seed_nodes: &[NetAddr],
    replies_before: u64,
) -> bool {
    peers.addrfetch_replies() > replies_before
        || seed_nodes.iter().any(|a| peers.addrfetch_answered_by(*a))
}

/// A seed answer that lost its connection is not retried by the dial
/// queue, so the wait re-queues the seeds on this period.
const SEED_ANSWER_RETRY: Duration = Duration::from_secs(60);

/// How long catch-up waits for a seed's addr-fetch answer on an empty book.
/// Past it a `--proxy` book falls through to the `awaiting_dialable` path,
/// and a `--seed-node` book to the serve-only path.
const SEED_ANSWER_WAIT: Duration = Duration::from_secs(180);

/// The shared book once `answered` holds and the book has a row, or `None`
/// on shutdown or after `wait`. Calls `requeue` every `retry`; it returns
/// how many seeds it queued, and skips a seed already live or in flight.
///
/// A `--proxy` DNS seed answers with many rows, and a one-row `addr` from it
/// may be a self-announce, so that wait counts `getaddr` replies. Any row a
/// `--seed-node` gives is a peer of its network, and a seed of a small
/// network has only one to give. [`seed_book_answered`] holds both rules.
#[doc(hidden)]
pub async fn await_seed_book(
    shared_peers: &Arc<std::sync::Mutex<AddrMan>>,
    shutdown: &Shutdown,
    answered: impl Fn() -> bool,
    retry: Duration,
    wait: Duration,
    requeue: impl Fn() -> usize,
) -> Option<AddrMan> {
    let deadline = tokio::time::sleep(wait);
    tokio::pin!(deadline);
    let mut poll = tokio::time::interval(Duration::from_millis(250));
    let mut retry_tick = tokio::time::interval_at(tokio::time::Instant::now() + retry, retry);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return None,
            _ = &mut deadline => {
                warn!("ibd: no seed addrfetch answer in {}s", wait.as_secs());
                return None;
            }
            _ = retry_tick.tick() => {
                let n = requeue();
                if n > 0 {
                    info!("ibd: no seed answer yet — re-queued {n} seed(s) via addrfetch");
                }
            }
            _ = poll.tick() => {
                if answered() {
                    let book = shared_peers.lock().unwrap_or_else(|e| e.into_inner());
                    if !book.is_empty() {
                        return Some(book.clone());
                    }
                }
            }
        }
    }
}

/// IBD horizon after `sync_cancellable` (or no peers to dial).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatchUp {
    Incomplete,
    Complete { dial_failed_all: bool },
}

impl CatchUp {
    pub fn complete() -> Self {
        Self::Complete {
            dial_failed_all: false,
        }
    }

    pub fn complete_dial_failed() -> Self {
        Self::Complete {
            dial_failed_all: true,
        }
    }

    pub fn is_complete(self) -> bool {
        matches!(self, Self::Complete { .. })
    }

    pub fn dial_failed_all(self) -> bool {
        matches!(
            self,
            Self::Complete {
                dial_failed_all: true
            }
        )
    }
}

/// No outbound targets.
///
/// An empty book that this process just swept, or that is still waiting on
/// proxy seed fetch, is not a finished catch-up. A book that was already
/// empty, with nothing in flight, keeps the serve-only path.
pub fn catch_up_without_targets(awaiting_dialable: bool) -> CatchUp {
    if awaiting_dialable {
        CatchUp::Incomplete
    } else {
        CatchUp::complete()
    }
}

/// Wait in catch-up until the shared book yields a dial target or shutdown.
///
/// Used when the process has no target but discovery is still in flight (a
/// proxy seed fetch or reachability sweep). Re-queues proxy seed hostnames on
/// the normal retry period and re-reads the shared book; it does not enter
/// tip mode with a partial chain.
#[allow(clippy::too_many_arguments)] // IO/discovery args stay unbundled
pub async fn wait_for_dialable_targets(
    peers: &std::sync::Arc<rbitcoin_net::PeerHub>,
    shared_peers: &std::sync::Arc<std::sync::Mutex<AddrMan>>,
    addrman: &mut AddrMan,
    pinned: &[rbitcoin_net::NetAddr],
    max_out: usize,
    occupied: &[rbitcoin_net::NetAddr],
    shutdown: &Shutdown,
    proxy_seeds: bool,
    network: Network,
) -> Option<Vec<rbitcoin_net::NetAddr>> {
    let candidate_n = max_out.saturating_mul(2).clamp(16, 48);
    let queue_seeds = || {
        if !proxy_seeds {
            return;
        }
        let answering = peers
            .snapshot()
            .iter()
            .any(|p| p.conn_type == PeerConnType::AddrFetch);
        if !answering {
            let n = queue_proxy_seed_addrfetch(peers, network);
            if n > 0 {
                info!("ibd: no dialable address yet — re-queued {n} seed hostname(s)");
            }
        }
    };
    queue_seeds();
    let mut requeue = tokio::time::interval(SEED_ANSWER_RETRY);
    requeue.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    requeue.tick().await;
    loop {
        if shutdown.requested() {
            return None;
        }
        let mut sample = || {
            {
                let g = shared_peers.lock().unwrap_or_else(|e| e.into_inner());
                if !g.is_empty() {
                    *addrman = g.clone();
                }
            }
            follow_dial_targets(pinned, addrman, candidate_n, occupied, occupied)
        };
        let targets = sample();
        if !targets.is_empty() {
            return Some(targets);
        }
        peers.note_dial_parked();
        let added = shared_peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .added();
        let wake = added.notified();
        tokio::pin!(wake);
        let targets = sample();
        if !targets.is_empty() {
            return Some(targets);
        }
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return None,
            _ = &mut wake => {}
            _ = requeue.tick() => queue_seeds(),
        }
    }
}

/// Recompute the tip-follow dial list after catch-up may have learned peers.
/// IBD disconnects its own sessions before returning, so the pre-catch-up list
/// can be stale (or empty) even when the shared book now has rows.
#[doc(hidden)]
pub fn refresh_follow_targets(
    trust_peer: bool,
    pinned: &[rbitcoin_net::NetAddr],
    shared_peers: &std::sync::Arc<std::sync::Mutex<AddrMan>>,
    addrman: &mut AddrMan,
    max_out: usize,
    occupied: &[rbitcoin_net::NetAddr],
) -> Vec<rbitcoin_net::NetAddr> {
    if !trust_peer {
        let g = shared_peers.lock().unwrap_or_else(|e| e.into_inner());
        if !g.is_empty() {
            *addrman = g.clone();
        }
    }
    outbound_dial_targets(trust_peer, pinned, addrman, max_out, occupied)
}

/// IBD returned. A run that accepted nothing and left the tip at genesis is
/// complete only when IBD caught up with its peers there (a peer whose chain
/// is genesis alone), whatever peers it dialed. Otherwise, or on shutdown, it
/// is incomplete.
pub fn catch_up_after_ok(accepted: u32, caught_up: bool, tip: u32, shutdown: bool) -> CatchUp {
    let mut incomplete = shutdown;
    if !incomplete {
        if tip == 0 {
            if accepted == 0 {
                if !caught_up {
                    incomplete = true;
                }
            }
        }
    }
    if incomplete {
        CatchUp::Incomplete
    } else {
        CatchUp::complete()
    }
}

pub fn catch_up_after_err(
    err: &rbitcoin_net::NetError,
    tip: u32,
    index_is_tip: bool,
    shutdown: &Shutdown,
) -> CatchUp {
    if shutdown.requested() {
        warn!("signal: IBD cancelled ({err})");
    } else if matches!(err, rbitcoin_net::NetError::IbdUndrained) {
        // Neither tip indexes nor a pinned genesis peer can recover a body
        // left behind by the IBD writer. Stop before either fallback runs.
        shutdown.fail(NodeError::Init(err.to_string()));
    } else {
        let mut tip_indexes = false;
        if tip > 0 {
            if index_is_tip {
                tip_indexes = true;
            }
        }
        if tip_indexes {
            warn!("ibd: incomplete: {err}, tip={tip}, tip indexes present, continuing tip-follow");
            return CatchUp::complete_dial_failed();
        }
        warn!("ibd: incomplete: {err}, tip={tip}, keeping catch-up indexes (restart to resume)");
    }
    CatchUp::Incomplete
}

/// A stored header path with more work than the confirmed tip.
///
/// Hash and height come from one confirmed row. A missing row or a read
/// error stays in catch-up. The scan climbs to genesis, not the 32-hop
/// IBD seed window.
#[doc(hidden)]
pub fn stored_header_chain_heavier_than_tip(hub: &ChainHub) -> bool {
    let Some(tip_h) = hub.tip_height() else {
        return true;
    };
    let rec = match hub
        .query
        .header_at_height(rbitcoin_primitives::Height(tip_h))
    {
        Ok(Some((_, rec))) => rec,
        Ok(None) => {
            warn!("node: startup tip header missing — catch-up");
            return true;
        }
        Err(e) => {
            warn!("node: startup tip header read failed: {e} — catch-up");
            return true;
        }
    };
    let invalid: Vec<[u8; 32]> = hub
        .invalid_blocks()
        .into_iter()
        .map(bitcoin::hashes::Hash::to_byte_array)
        .collect();
    match hub
        .query
        .has_heavier_header_chain_than_tip(rec.hash, tip_h, &invalid)
    {
        Ok(heavier) => heavier,
        Err(e) => {
            warn!("node: startup header scan failed: {e} — catch-up");
            true
        }
    }
}

#[doc(hidden)]
pub fn startup_skip_from_hub(hub: &ChainHub) -> bool {
    // Genesis stays in catch-up, same as a catch-up that accepts nothing.
    // The header walk runs only when age and work would already skip.
    let Some(tip_h) = hub.tip_height() else {
        return false;
    };
    if tip_h == 0 || hub.tip_is_stale_for_ibd() || !hub.meets_minimum_chain_work() {
        return false;
    }
    !stored_header_chain_heavier_than_tip(hub)
}

pub async fn startup_follows_without_catch_up(hub: &Arc<ChainHub>) -> bool {
    let hub = Arc::clone(hub);
    let joined = tokio::task::spawn_blocking(move || {
        let _region = BlockingRegion::enter();
        startup_skip_from_hub(&hub)
    })
    .await;
    match joined {
        Ok(skip) => skip,
        Err(e) => {
            warn!("node: startup tip check failed: {e} — catch-up");
            false
        }
    }
}

/// Open-time SH head handling: wipe a head a previous run marked degraded (or
/// that `RBITCOIN_SH_FORCE_REBUILD` names), then drop a head nothing proves.
fn prepare_sh_head_at_open(query: &Query, shindex: bool) -> Result<(), NodeError> {
    if let Some(refusal) = query.sh_dirty_refusal(shindex) {
        return Err(NodeError::Config(refusal));
    }
    query
        .startup_sh_rebuild(shindex)
        .map_err(|e| NodeError::Config(format!("scripthash rebuild at open: {e}")))?;
    query
        .discard_unproven_scripthash_head()
        .map_err(|e| NodeError::Config(format!("scripthash index: {e}")))
}

/// The API surfaces `config` serves. They split the store-read budget.
fn api_surfaces(config: &NodeConfig) -> Vec<rbitcoin_query::ApiSurface> {
    use rbitcoin_query::ApiSurface;
    let rpc = config.rpc.socket || config.rpc.listen.is_some();
    [
        (ApiSurface::Rpc, rpc),
        (ApiSurface::Rest, {
            let mut rest = false;
            if rpc {
                if config.rpc.rest {
                    rest = true;
                }
            }
            rest
        }),
        (ApiSurface::Esplora, config.listen.esplora.is_some()),
        (ApiSurface::Electrum, config.listen.electrum.is_some()),
    ]
    .into_iter()
    .filter_map(|(surface, on)| on.then_some(surface))
    .collect()
}

/// Store the keep depth, then refuse a witness cut this start must not make.
///
/// The tweak bit is still off. The stem cut cannot be undone, so the refusal
/// runs before `set_prune_seqsigwit`. Prune still off is the first enable. A
/// sidecar that says nothing was dropped, while the locator still names rows,
/// is a crash between that write and the cut. A real watermark is a floor: a
/// wider keep does not lower it, and the tweak gate uses that floor. A held
/// prune has an empty locator and is not this gate.
fn startup_seqsigwit_keep(
    query: &Query,
    config: &NodeConfig,
    taproot_height: u32,
) -> Result<(), NodeError> {
    query.set_seqsigwit_keep_heights(config.prune_seqsigwit_keep_heights)?;
    if config.prune_seqsigwit {
        if config.prune_seqsigwit_keep_heights > rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS_WARN
        {
            warn!(
                "prune-seqsigwit keep heights {} is above {}; disk is the limit",
                config.prune_seqsigwit_keep_heights,
                rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS_WARN
            );
        }
    }
    if !config.prune_seqsigwit && query.prune_seqsigwit() {
        return Err(NodeError::Config(
            "datadir is pruned-seqsigwit; restart with --prune-seqsigwit enabled".into(),
        ));
    }
    let stem_still_names_rows = query.store().txs.seqsigwit_loc.count() > 0;
    // An interrupted cut still has the archive. Tweak files on disk matter
    // even when this start omitted `--sp-tweaks`: the first enable already
    // refuses in that case, and this cut cannot be undone. Any other start
    // leaves that metadata alone, including a stat error on a datadir that
    // is not about to cut.
    let probe_tweak_files = config.prune_seqsigwit && !config.sptweaks && stem_still_names_rows;
    let tweak_files = if probe_tweak_files {
        rbitcoin_store::SpTweaksTable::files_present(query.store().cold_files_dir())
            .map_err(|e| NodeError::Config(e.to_string()))?
    } else {
        false
    };
    let tweaks_matter = config.sptweaks || tweak_files;
    if config.prune_seqsigwit
        && tweaks_matter
        && (!query.prune_seqsigwit() || stem_still_names_rows)
    {
        query
            .refuse_adding_prune_with_tweaks(rbitcoin_primitives::Height(taproot_height))
            .map_err(|e| NodeError::Config(e.to_string()))?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn apply_startup_index_mode(
    query: &Query,
    config: &NodeConfig,
    taproot_height: u32,
) -> Result<(), NodeError> {
    query.store().set_datadir_hdd(config.datadir_hdd);
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    query.set_api_surfaces(&api_surfaces(config));
    query.set_api_read_budget(crate::cli::store_read_budget(
        config.datadir_hdd,
        cores,
        config.store_read_budget,
    ));
    query.set_sh_index_enabled(config.shindex);
    query.set_sh_force_rebuild(config.sh_force_rebuild);
    query.set_sh_auto_rebuild(config.sh_auto_rebuild);
    query.set_block_filter_index(config.block_filter_index)?;
    query.set_genesis_coinbase_txid(config.chain_params()?.genesis_coinbase_txid);
    query.set_max_sh_creates(config.max_sh_creates);
    query.set_heavy_sh_creates(config.heavy_sh_creates);
    query.set_utxos_limit(config.utxos_limit);
    query.set_sh_totals(config.sh_totals);
    query.set_sh_unspent(config.sh_unspent, config.sh_unspent_max_bytes);
    query.set_sh_spend_index(config.sh_spend_index)?;
    query.set_seqsigwit_ram_threshold_bytes(config.prune_seqsigwit_ram_threshold_bytes)?;
    startup_seqsigwit_keep(query, config, taproot_height)?;
    if config.prune_seqsigwit {
        query.set_prune_seqsigwit(true)?;
    }
    let origin = rbitcoin_primitives::Height(taproot_height);
    let tweaks_on = if config.sptweaks {
        match query.set_sptweaks_enabled(true, origin) {
            Ok(()) => true,
            // Prune refusals stay fatal. Any other enable error on an
            // unpruned node is a warning; the node still starts.
            Err(e) if config.prune_seqsigwit => {
                return Err(NodeError::Config(e.to_string()));
            }
            Err(e) => {
                warn!("sp_tweaks: enable failed: {e}");
                false
            }
        }
    } else {
        query
            .set_sptweaks_enabled(false, origin)
            .map_err(|e| NodeError::Config(e.to_string()))?;
        false
    };
    // The tip can be durable before the tweak rows. Seal that gap while
    // the spills are still on disk, then advance the prune height.
    if config.prune_seqsigwit {
        if tweaks_on {
            rbitcoin_query::prepare_live_indexes(query).map_err(|e| {
                crate::error::NodeError::Init(format!("index startup repair failed: {e}"))
            })?;
            query
                .refuse_prune_advance_past_tweaks()
                .map_err(|e| NodeError::Config(e.to_string()))?;
        }
    }
    if config.prune_seqsigwit {
        query.apply_prune_seqsigwit_tip()?;
    }
    if tweaks_on {
        info!("sp_tweaks: enabled origin={taproot_height}");
    } else if let Some(warning) = query.sp_tweaks_prune_omit_warning() {
        warn!("{}", warning.log_line());
    }
    // Before write-behind starts. An unproven head must not catch up by
    // appending from height 0; delete it and stay Direct until materialize.
    prepare_sh_head_at_open(query, config.shindex)?;
    if config.shindex && query.sh_use_writebehind() {
        let _ = query.sync_sh_seal_from_include_hwm();
        query.enter_tip_index_mode();
        info!(
            "node: durable scripthash head — resume IndexMode::Tip \
             (skip Class A recollect; write-behind already started)"
        );
    } else {
        query
            .enter_direct_index_mode_sh(config.shindex)
            .map_err(|e| NodeError::Config(format!("index direct mode: {e}")))?;
        if config.shindex {
            info!(
                "ibd: IndexMode::Direct (archive tx.head; confirm spend batch; \
                 SH deferred until post-IBD Class A collect)"
            );
        } else {
            info!(
                "ibd: IndexMode::Direct without scripthash (shindex off; tip follow independent of SH)"
            );
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub async fn run_ibd_or_skip(
    node: &P2PNode,
    ibd_targets: &[rbitcoin_net::NetAddr],
    max_out: usize,
    shared_peers: &std::sync::Arc<std::sync::Mutex<AddrMan>>,
    addrman: &mut AddrMan,
    peers_path: &std::path::Path,
    shutdown: &Shutdown,
    awaiting_dialable: bool,
    peerless: Peerless,
    pinned: &[rbitcoin_net::NetAddr],
    proxy_seeds: bool,
    network: Network,
    assign_stop_bytes: u64,
) -> CatchUp {
    let mut targets = ibd_targets.to_vec();
    // `--trust-peer` has one pinned dial. An empty list is a failed resolve,
    // not a reason to wait for the peers file.
    let mut wait_for_discovery = false;
    if !node.hub.query.trust_peer() {
        if awaiting_dialable {
            if matches!(peerless, Peerless::Redial { .. }) {
                wait_for_discovery = true;
            }
        }
    }
    if targets.is_empty() {
        if wait_for_discovery {
            info!("ibd: no dialable address yet — keeping catch-up open while discovery continues");
            let occupied = node.peers.live_outbound_full_relay_nets();
            let Some(found) = wait_for_dialable_targets(
                &node.peers,
                shared_peers,
                addrman,
                pinned,
                max_out,
                &occupied,
                shutdown,
                proxy_seeds,
                network,
            )
            .await
            else {
                return CatchUp::Incomplete;
            };
            targets = found;
            info!(
                "ibd: discovered {} dialable target(s) — resuming catch-up",
                targets.len()
            );
        } else {
            let catch_up = catch_up_without_targets(awaiting_dialable);
            if catch_up.is_complete() {
                info!("ibd: no outbound peers; serving only (use --connect or seeds)");
            } else {
                warn!(
                    "ibd: no dialable address yet — catch-up stays open \
                     (reachability sweep or seed fetch still in flight)"
                );
            }
            return catch_up;
        }
    }
    if shutdown.requested() {
        return CatchUp::Incomplete;
    }
    if startup_follows_without_catch_up(&node.hub).await {
        info!("node: stored tip is current — tip follow (skip catch-up)");
        return CatchUp::complete();
    }
    let target_peers = max_out.clamp(8, 32);
    // Window, per-peer cap, and stall come from `IbdConfig::default`.
    // A 5s stall caused reassign storms (clearing 200+ inflight before peers
    // could deliver mid-chain blocks). Default 30s is enough.
    let ibd_cfg = IbdConfig {
        target_peers,
        peerless,
        peers: ibd_shared_peers(node.hub.query.trust_peer(), shared_peers),
        dialer: node.dialer(),
        assign_stop_bytes,
        connect: pinned.to_vec(),
        ..IbdConfig::default()
    };
    info!(
        "ibd: catch-up candidates={} target_peers={} (window={}, per_peer={})…",
        targets.len(),
        ibd_cfg.target_peers,
        ibd_cfg.window,
        ibd_cfg.per_peer
    );
    // Cooperative cancel only: IBD polls `shutdown.flag` and exits its own
    // teardown path. Do **not** `select!`+drop the IBD future on SIGINT —
    // that used to drop a nested multi-thread runtime mid-async and panic
    // (`Cannot drop a runtime in an async context`), making Ctrl+C slow/noisy.
    let cancel = Some(Arc::clone(&shutdown.flag));
    let catch_up = match rbitcoin_ibd::sync_outcome_cancellable(node, &targets, ibd_cfg, cancel)
        .await
    {
        Ok(rbitcoin_ibd::IbdOutcome {
            accepted: n,
            caught_up,
        }) => {
            if shutdown.requested() {
                warn!(
                    "ibd: catch-up interrupted accepted≈{n} tip={:?}",
                    node.tip_height()
                );
            } else {
                let tip = node.tip_height().unwrap_or(0);
                let mut genesis_zero = false;
                if tip == 0 {
                    if n == 0 {
                        if !caught_up {
                            genesis_zero = true;
                        }
                    }
                }
                if genesis_zero {
                    warn!(
                        "ibd: returned ok with tip=0 accepted=0 — treating as incomplete (no tip mode)"
                    );
                } else {
                    info!("ibd: catch-up accepted≈{n} tip={:?}", node.tip_height());
                }
            }
            catch_up_after_ok(
                n,
                caught_up,
                node.tip_height().unwrap_or(0),
                shutdown.requested(),
            )
        }
        Err(e) => catch_up_after_err(
            &e,
            node.tip_height().unwrap_or(0),
            node.hub
                .query
                .index_mode()
                .expect("index mode cell")
                .is_tip(),
            shutdown,
        ),
    };
    if let Ok(g) = shared_peers.lock() {
        *addrman = g.clone();
    }
    if let Err(e) = addrman.save(peers_path) {
        warn!("peers: save {}: {e}", peers_path.display());
    } else {
        info!(
            "peers: saved {} address(es) to {}",
            addrman.len(),
            peers_path.display()
        );
    }
    catch_up
}

/// `--sh-spend-backfill-probe` and `--sh-outputs-probe`: the dry runs on a
/// thread of their own, the backfill probes first, each result one INFO
/// line, also returned by the thread. No thread without either flag.
pub fn spawn_sh_spend_probes(
    query: &Arc<Query>,
    config: &NodeConfig,
    stop: &Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<Vec<String>>> {
    if config.sh_spend_backfill_probes.is_empty() && !config.sh_outputs_probe {
        return None;
    }
    let (query, stop) = (Arc::clone(query), Arc::clone(stop));
    let probes = config.sh_spend_backfill_probes.clone();
    let outputs = config.sh_outputs_probe;
    let throttle = config.sh_spend_backfill_throttle;
    let min_creates = config.max_sh_creates;
    let spawned = std::thread::Builder::new()
        .name("sh-spend-probe".into())
        .spawn(move || {
            let mut lines = if probes.is_empty() {
                Vec::new()
            } else {
                query.sh_spend_backfill_probes(
                    &probes,
                    throttle,
                    min_creates,
                    &mut || Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop)),
                    &mut |line| info!("{line}"),
                )
            };
            if outputs {
                let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
                let line = match query.sh_outputs_probe(throttle, &mut pacer) {
                    Ok(r) => r.to_string(),
                    Err(e) => format!("sh-outputs probe failed: {e}"),
                };
                info!("{line}");
                lines.push(line);
            }
            lines
        });
    match spawned {
        Ok(handle) => Some(handle),
        Err(e) => {
            warn!("sh-spend-backfill probe: spawn: {e}");
            None
        }
    }
}

/// `--sh-spend-index`: on a thread of its own at the backfill's read
/// budget, the scan for scripts already above the threshold, then the
/// history backfill. It waits until the scripthash index has a watermark,
/// since the scan tracks from there. When the scan ended at an earlier
/// start, the backfill starts right away. The backfill runs rounds while
/// the index is on, a pending sibling sweep first in its round: one right
/// after the scan, then one every
/// [`SH_SPEND_BACKFILL_EVERY`] for scripts tracked since. A round stopped
/// by the shutdown resumes at the next start. No thread
/// without the flag. An error turns the index off.
pub fn spawn_sh_spend_scan(
    query: &Arc<Query>,
    config: &NodeConfig,
    stop: &Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    if !config.sh_spend_index || query.sh_spend.snapshot().is_none() {
        return None;
    }
    let (query, stop) = (Arc::clone(query), Arc::clone(stop));
    let throttle = config.sh_spend_backfill_throttle;
    let spawned = std::thread::Builder::new()
        .name("sh-spend-scan".into())
        .spawn(move || {
            while query.sh_indexed_through_height().is_none() {
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(500));
            }
            if query.sh_spend.snapshot().is_some_and(|k| !k.scan_done) {
                info!(
                    "sh-spend-index: scan started, read budget {} KiB/s",
                    throttle.read_kib_s
                );
                if let Err(e) = query.sh_spend_activate(throttle, &stop) {
                    query.sh_spend_scan_failed(&e);
                    return;
                }
            }
            sh_spend_backfill_loop(&query, throttle, &stop);
        });
    match spawned {
        Ok(handle) => Some(handle),
        Err(e) => {
            warn!("sh-spend-index: scan spawn: {e}");
            None
        }
    }
}

/// `--sh-totals`: the one thread that seeds kept totals, at the
/// backfill's read budget, one script at a time until `stop`: the scripts
/// reads queue ([`rbitcoin_query::sh_totals::ShTotals::queue_seed`]) first,
/// then every tracked script without kept totals ([`Query::sh_totals_wait`]),
/// so each is seeded without being asked for. No thread without the flag.
/// A failed seed is logged and the thread goes on with the next script.
pub fn spawn_sh_totals_seeder(
    query: &Arc<Query>,
    config: &NodeConfig,
    stop: &Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    if !config.sh_totals {
        return None;
    }
    spawn_seeder(
        Seeder {
            name: "sh-totals",
            wait: Query::sh_totals_wait,
            next: |q, t, p| q.sh_totals_seed_next(t, p),
        },
        query,
        config,
        stop,
    )
}

/// `--sh-unspent`: the one thread that seeds and moves forward kept
/// unspent sets, as [`spawn_sh_totals_seeder`] does for kept totals. With
/// its queue empty it queues every tracked script whose sets are missing
/// or stale ([`Query::sh_unspent_wait`]), so every tracked script is
/// seeded without being asked for.
pub fn spawn_sh_unspent_seeder(
    query: &Arc<Query>,
    config: &NodeConfig,
    stop: &Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    if !config.sh_unspent {
        return None;
    }
    spawn_seeder(
        Seeder {
            name: "sh-unspent",
            wait: Query::sh_unspent_wait,
            next: |q, t, p| q.sh_unspent_seed_next(t, p),
        },
        query,
        config,
        stop,
    )
}

type SeedNext = fn(
    &Query,
    rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle,
    &mut dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer,
) -> Result<Option<[u8; 32]>, rbitcoin_query::QueryError>;

/// One background seeder: its log name, how it waits for a queued script
/// and how it seeds the next one.
#[derive(Clone, Copy)]
struct Seeder {
    name: &'static str,
    wait: fn(&Query, Duration) -> bool,
    next: SeedNext,
}

fn spawn_seeder(
    seeder: Seeder,
    query: &Arc<Query>,
    config: &NodeConfig,
    stop: &Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    let (query, stop) = (Arc::clone(query), Arc::clone(stop));
    let throttle = config.sh_spend_backfill_throttle;
    let spawned = std::thread::Builder::new()
        .name(format!("{}-seed", seeder.name))
        .spawn(move || seed_loop(seeder, &query, throttle, &stop));
    match spawned {
        Ok(handle) => Some(handle),
        Err(e) => {
            warn!("{}: seeder spawn: {e}", seeder.name);
            None
        }
    }
}

/// Seed queued scripts until `stop`, waking at least every 500 ms to see
/// it.
fn seed_loop(
    seeder: Seeder,
    query: &Query,
    throttle: rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle,
    stop: &AtomicBool,
) {
    while !stop.load(Ordering::Relaxed) {
        if !(seeder.wait)(query, Duration::from_millis(500)) {
            continue;
        }
        let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(stop);
        let t0 = Instant::now();
        match (seeder.next)(query, throttle, &mut pacer) {
            Ok(Some(sh)) => info!(
                "{}: seed pass done scripthash={} elapsed_ms={}",
                seeder.name,
                rbitcoin_primitives::hex_encode(sh),
                t0.elapsed().as_millis()
            ),
            Ok(None) => {}
            Err(e) => warn!("{}: seed failed ({e})", seeder.name),
        }
    }
}

/// Time between two history backfill rounds.
pub const SH_SPEND_BACKFILL_EVERY: Duration = Duration::from_secs(60);

/// History backfill rounds until `stop` or the index goes off. Between
/// rounds the progress line keeps its
/// [`rbitcoin_query::sh_spend_index::SH_SPEND_PROGRESS_EVERY`] beat.
fn sh_spend_backfill_loop(
    query: &Query,
    throttle: rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle,
    stop: &AtomicBool,
) {
    while query.sh_spend_index_enabled() && !stop.load(Ordering::Relaxed) {
        if query.sh_spend.snapshot().is_some_and(|k| k.scan_done) {
            let round = query.sh_spend_backfill_round(throttle, &mut || {
                Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(stop))
            });
            if let Some(path) = round.path {
                info!(
                    "sh-spend-index: backfill round path={:?} scripts_done={} stopped={}",
                    path,
                    round.runs.len() as u64 + round.pass.as_ref().map_or(0, |p| p.scripts_done),
                    round.stopped
                );
            }
        }
        let until = Instant::now() + SH_SPEND_BACKFILL_EVERY;
        while Instant::now() < until && !stop.load(Ordering::Relaxed) {
            query.sh_spend_progress_now(ShSpendPhase::Wait, None);
            std::thread::sleep(Duration::from_millis(500));
        }
    }
}

#[doc(hidden)]
pub fn spawn_hub_tip_bridge<T, F>(
    mut hub_tips: broadcast::Receiver<TipEvent>,
    tx: broadcast::Sender<T>,
    stop: Arc<AtomicBool>,
    map: F,
) -> tokio::task::JoinHandle<()>
where
    T: Clone + Send + 'static,
    F: Fn(TipEvent) -> Option<T> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            if stop.load(Ordering::SeqCst) {
                break;
            }
            match hub_tips.recv().await {
                Ok(ev) => {
                    if let Some(v) = map(ev) {
                        let _ = tx.send(v);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

fn listener_addr_path(datadir: &Path, name: &str) -> PathBuf {
    datadir.join("run").join(format!("{name}.addr"))
}

fn listener_wakes() -> &'static Mutex<HashMap<PathBuf, Arc<Notify>>> {
    static WAKES: OnceLock<Mutex<HashMap<PathBuf, Arc<Notify>>>> = OnceLock::new();
    WAKES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn listener_addr_wake(path: &Path) -> Arc<Notify> {
    let mut wakes = listener_wakes().lock().unwrap_or_else(|e| e.into_inner());
    wakes
        .entry(path.to_path_buf())
        .or_insert_with(|| Arc::new(Notify::new()))
        .clone()
}

fn read_listener_addr(path: &Path) -> Option<SocketAddr> {
    let addr: SocketAddr = std::fs::read_to_string(path).ok()?.trim().parse().ok()?;
    (addr.port() != 0).then_some(addr)
}

/// Bound TCP address, including the kernel port when the configured port was 0.
/// Unix Esplora's placeholder `127.0.0.1:0` is not a listener and is skipped.
/// A same-process waiter blocked in [`wait_published_listener`] is woken.
#[doc(hidden)]
pub fn publish_listener_addr(datadir: &Path, name: &str, addr: SocketAddr) {
    if addr.port() == 0 {
        return;
    }
    let dir = datadir.join("run");
    if let Err(e) = std::fs::create_dir_all(&dir) {
        warn!("listener address {}: {e}", dir.display());
        return;
    }
    let path = listener_addr_path(datadir, name);
    let tmp = dir.join(format!("{name}.addr.tmp"));
    if let Err(e) = std::fs::write(&tmp, format!("{addr}\n")) {
        warn!("listener address {}: {e}", tmp.display());
        return;
    }
    if let Err(e) = std::fs::rename(&tmp, &path) {
        warn!("listener address {}: {e}", path.display());
        return;
    }
    if let Some(wake) = listener_wakes()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&path)
        .cloned()
    {
        wake.notify_waiters();
    }
}

/// The address `run_p2p` published for `name`. Same-process publish wakes this.
/// A child process has no shared wake, so the wait also retries until `wait`.
#[doc(hidden)]
pub async fn wait_published_listener(datadir: &Path, name: &str, wait: Duration) -> SocketAddr {
    let path = listener_addr_path(datadir, name);
    let wake = listener_addr_wake(&path);
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let notified = wake.notified();
        if let Some(addr) = read_listener_addr(&path) {
            return addr;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("{name} listener not up at {}", path.display());
        }
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }
}

#[doc(hidden)]
pub fn electrum_tip_notify(ev: TipEvent) -> Option<TipNotify> {
    let mut buf = Vec::with_capacity(80);
    if ev.header.consensus_encode(&mut buf).is_err() {
        return None;
    }
    Some(TipNotify {
        height: ev.height,
        header_hex: rbitcoin_primitives::hex_encode(&(buf)),
        reorg_from_height: if ev.reorg_branch_len > 0 {
            Some(ev.height.saturating_sub(ev.reorg_branch_len))
        } else {
            None
        },
    })
}

/// A wallet listener that can be published as a Tor onion and over I2P.
#[derive(Clone, Copy)]
enum WalletListener {
    Electrum,
    Esplora,
}

impl WalletListener {
    /// Key file stem under `{datadir}/onion/` and `{datadir}/i2p/`.
    fn name(self) -> &'static str {
        match self {
            Self::Electrum => "electrum",
            Self::Esplora => "esplora",
        }
    }

    /// `--electrum-onion` / `--esplora-onion`.
    fn onion(self, config: &NodeConfig) -> bool {
        match self {
            Self::Electrum => config.electrum_onion,
            Self::Esplora => config.esplora_onion,
        }
    }

    /// `--electrum-i2p` / `--esplora-i2p`.
    fn i2p(self, config: &NodeConfig) -> bool {
        match self {
            Self::Electrum => config.electrum_i2p,
            Self::Esplora => config.esplora_i2p,
        }
    }
}

/// `ADD_ONION` for a wallet listener when its onion switch is on. While tor
/// is away the keeper holds it and adds it on reconnect.
async fn add_wallet_onion(
    shutdown: &Shutdown,
    config: &NodeConfig,
    ctl: &crate::tor_control::TorKeeper,
    listener: WalletListener,
    bound: SocketAddr,
    electrum_hosts: Option<Arc<OnceLock<(String, u16)>>>,
) -> Result<(), NodeError> {
    if !listener.onion(config) {
        return Ok(());
    }
    let port = bound.port();
    let added: crate::tor_control::OnionAdded = match listener {
        WalletListener::Electrum => Box::new(move |hs| {
            info!("electrum onion {}.onion:{port}", hs.service_id);
            if let Some(hosts) = electrum_hosts {
                let _ = hosts.set((format!("{}.onion", hs.service_id), port));
            }
        }),
        WalletListener::Esplora => Box::new(move |hs| {
            info!(
                "esplora onion http://{}.onion:{port} (/ws same port)",
                hs.service_id
            )
        }),
    };
    shutdown
        .run_until_cancelled(ctl.add_named_onion(
            config.datadir.path(),
            listener.name(),
            bound,
            added,
        ))
        .await
        .map(|_| ())
}

/// SAM `STREAM FORWARD` to a wallet listener. `None` when its I2P switch is off
/// or shutdown cancels the setup.
async fn wallet_i2p_forward(
    shutdown: &Shutdown,
    sam_addr: SocketAddr,
    config: &NodeConfig,
    listener: WalletListener,
    port: u16,
) -> Result<Option<rbitcoin_net::I2pKeeper>, NodeError> {
    if !listener.i2p(config) {
        return Ok(None);
    }
    Ok(shutdown
        .run_until_cancelled(start_i2p_named_forward(
            sam_addr,
            config.datadir.path(),
            listener.name(),
            port,
        ))
        .await?
        .map(|sam| rbitcoin_net::I2pKeeper::spawn_wallet(sam, rbitcoin_net::I2pBackoff::CORE)))
}

pub async fn start_i2p_named_forward(
    sam_addr: SocketAddr,
    datadir: &Path,
    name: &str,
    port: u16,
) -> Result<rbitcoin_net::I2pSam, NodeError> {
    let dest = datadir.join("i2p").join(format!("{name}.priv"));
    let mut sam =
        rbitcoin_net::I2pSam::connect_persistent(sam_addr, &dest, rbitcoin_net::SAM_RETRY)
            .await
            .map_err(|e| NodeError::Init(format!("i2p {name} session: {e}")))?;
    sam.stream_forward(port)
        .await
        .map_err(|e| NodeError::Init(format!("i2p {name} STREAM FORWARD {port}: {e}")))?;
    info!("i2p {name} STREAM FORWARD to 127.0.0.1:{port}");
    Ok(sam)
}

/// One tip-follow wake: RPC stop and IBD flags, then fee-history preload.
///
/// A tip-mode accept turns relay on and owes the preload. That accept does
/// not run this loop. The default node has no RPC server, so the take has
/// to run on every wake that is not an RPC stop. Returns true when the
/// loop should exit.
#[doc(hidden)]
pub async fn finish_tip_follow_wake(
    node: &P2PNode,
    config: &NodeConfig,
    mempool: &Arc<MempoolHub>,
    rpc: Option<&RpcHandle>,
    wake: &TipFollowWake,
    shutdown: &Shutdown,
) -> Result<bool, NodeError> {
    if let Some(h) = rpc {
        if h.stop.load(Ordering::SeqCst) {
            // Core keeps the RPC server up until in-flight handlers
            // finish (`feature_shutdown.py` waitfornewblock must
            // return tip height 0, not a proxy -28 on close).
            for _ in 0..200 {
                let n = h.active.lock().map(|a| a.len()).unwrap_or(0);
                if n == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            info!("rpc: stop — shutting down");
            shutdown.request();
            return Ok(true);
        }
        h.connections
            .store(node.follow_live_count() as u64, Ordering::Relaxed);
        let minwork = tip_meets_min_work(config, &node.hub);
        let ibd = node.hub.in_ibd();
        h.initial_block_download
            .store(!minwork || ibd, Ordering::SeqCst);
    }
    sync_tx_relay(node, config, mempool).await?;
    Ok(matches!(wake, TipFollowWake::Stop))
}

/// Turn peer tx relay on or off to match IBD. One place for indexing
/// finished, the bind before Electrum, and the tip-follow loop.
pub async fn sync_tx_relay(
    node: &P2PNode,
    config: &NodeConfig,
    mempool: &Arc<MempoolHub>,
) -> Result<(), NodeError> {
    let want = relay_while_following(
        tip_meets_min_work(config, &node.hub),
        config.mempool.blocksonly,
        node.hub.in_ibd(),
    );
    if want == mempool.relay_enabled() {
        // A tip-mode accept may have set the bit and left preload due.
        if want && mempool.take_fee_backfill_due() {
            spawn_fee_history_backfill(mempool);
        }
        return Ok(());
    }
    let edge = mempool_blocking(mempool, move |mp| mp.apply_relay_edge(want)).await?;
    // A purge fault leaves the bit unchanged. The next wake retries. Do not
    // tell peers relay is on, or log that it flipped, until the store moved.
    let Some(backfill) = edge else {
        return Ok(());
    };
    node.peers
        .queue_feefilter_all(node.hub.feefilter_sat_kvb() as i64);
    if want {
        info!("ibd: leaving IBD — enabling tx relay");
    } else {
        info!("ibd: entering IBD — pausing tx relay");
    }
    if backfill {
        spawn_fee_history_backfill(mempool);
    }
    Ok(())
}

/// Work floor first. The scripthash read runs only after that, and only
/// when the index is on, so a tip move cannot pair an old cover with new work.
#[doc(hidden)]
pub fn wallet_listeners_ready(
    meets_work: bool,
    shindex: bool,
    sh_tip_ready: impl FnOnce() -> bool,
) -> bool {
    if meets_work {
        if !shindex {
            return true;
        }
        if sh_tip_ready() {
            return true;
        }
    }
    false
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub async fn start_electrum_if_ready(
    sh_tip_ready: bool,
    addr: Option<SocketAddr>,
    tweaks_min_dust: u64,
    electrum_max_subs: usize,
    electrum_max_sp_subs: usize,
    electrum_idle_timeout: Duration,
    electrum_max_conn_per_source: usize,
    trusted_proxies: Vec<IpAddr>,
    shutdown: &Shutdown,
    hub: &ChainHub,
    params: &rbitcoin_consensus::ChainParams,
    mempool: &std::sync::Arc<MempoolHub>,
    electrum_listen: &std::sync::Arc<std::sync::atomic::AtomicU8>,
) -> Result<
    (
        Vec<ElectrumHandle>,
        Option<tokio::task::JoinHandle<()>>,
        Arc<OnceLock<(String, u16)>>,
    ),
    NodeError,
> {
    let onion_tcp = Arc::new(OnceLock::new());
    let Some(addr) = addr else {
        return Ok((Vec::new(), None, onion_tcp));
    };
    if !wallet_listeners_ready(hub.meets_minimum_chain_work(), true, || sh_tip_ready) {
        return Ok((Vec::new(), None, onion_tcp));
    }
    if shutdown.requested() {
        return Ok((Vec::new(), None, onion_tcp));
    }
    let q = hub.query.clone();
    let (electrum_tip_tx, _) = broadcast::channel::<TipNotify>(64);
    let hub_tips = hub.subscribe_tips();
    let bridge = spawn_hub_tip_bridge(
        hub_tips,
        electrum_tip_tx.clone(),
        Arc::clone(&shutdown.flag),
        electrum_tip_notify,
    );
    let mut ecfg = ElectrumConfig::for_params(addr, params);
    ecfg.max_scripthash_subs = electrum_max_subs;
    ecfg.max_sp_subs = electrum_max_sp_subs;
    ecfg.limits.idle_timeout = electrum_idle_timeout;
    ecfg.limits.max_connections_per_source = electrum_max_conn_per_source;
    ecfg.limits.trusted_proxies = trusted_proxies;
    ecfg.tweaks_min_dust = tweaks_min_dust;
    ecfg.onion_tcp = Arc::clone(&onion_tcp);
    ecfg.listen_state = Some(Arc::clone(electrum_listen));
    ecfg.batch_window = rbitcoin_electrum::batch_window(crate::cli::blocking_pool_size());
    let max_conn = ecfg.limits.max_connections;
    let max_line = ecfg.limits.max_request_bytes;
    let idle_secs = ecfg.limits.idle_timeout.as_secs();
    match run_electrum(
        ecfg,
        q,
        params.clone(),
        electrum_tip_tx,
        Some(Arc::clone(mempool)),
    )
    .await
    {
        Ok(h) => {
            info!(
                "electrum TCP on {} (Query + mempool; max_conn={} max_line={} idle={}s; TLS via reverse proxy if public)",
                h.local_addr, max_conn, max_line, idle_secs
            );
            Ok((vec![h], Some(bridge), onion_tcp))
        }
        Err(e) => {
            bridge.abort();
            Err(NodeError::Config(format!("electrum start: {e}")))
        }
    }
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub async fn start_esplora_if_ready(
    sh_tip_ready: bool,
    listen: Option<EsploraListen>,
    network: Network,
    // `Some(blocksonly)` turns on `/block-template`. `None` leaves it off.
    block_template: Option<bool>,
    // Requests in flight across the listener (`--esplora-max-inflight`).
    max_inflight: usize,
    // Connections one source address may hold (`--esplora-max-conn-per-source`).
    max_conn_per_source: usize,
    // Reverse-proxy addresses exempt from the per-source cap.
    trusted_proxies: Vec<IpAddr>,
    // Response write floor (`--esplora-min-drain-rate`).
    min_drain_rate: u64,
    // Reply budget across the listener (`--esplora-reply-bytes`).
    reply_bytes: usize,
    shutdown: &Shutdown,
    hub: Arc<ChainHub>,
    mempool: &std::sync::Arc<MempoolHub>,
) -> Result<Vec<EsploraHandle>, NodeError> {
    let Some(listen) = listen else {
        return Ok(Vec::new());
    };
    if !wallet_listeners_ready(hub.meets_minimum_chain_work(), true, || sh_tip_ready) {
        return Ok(Vec::new());
    }
    if shutdown.requested() {
        return Ok(Vec::new());
    }
    let q = hub.query.clone();
    let btc_net = rbitcoin_rpc::methods::mine::rpc_btc_network(network);
    let mut ecfg = EsploraConfig::with_listen(listen, btc_net);
    ecfg.limits.max_connections = max_inflight;
    ecfg.limits.max_connections_per_source = max_conn_per_source;
    ecfg.limits.trusted_proxies = trusted_proxies;
    ecfg.min_drain_rate = min_drain_rate;
    ecfg.reply_bytes = reply_bytes;
    if let Some(blocksonly) = block_template {
        let q = Arc::clone(&hub.query);
        let mp = Arc::clone(mempool);
        let chain = Arc::clone(&hub);
        ecfg.block_template = Some(BlockTemplateFn(Arc::new(move || {
            let ctx = RpcContext {
                query: Arc::clone(&q),
                mempool: Some(Arc::clone(&mp)),
                network,
                start: Instant::now(),
                stop: rbitcoin_rpc::methods::StopFlag::new(false),
                connections: Arc::new(AtomicU64::new(0)),
                initial_block_download: Arc::new(AtomicBool::new(false)),
                subversion: String::new(),
                regtest: None,
                peers: None,
                chain: Some(Arc::clone(&chain)),
                addrman: None,
                logpath: String::new(),
                active: Arc::new(std::sync::Mutex::new(RpcActive::default())),
                alert_notify: None,
                alert_fired: Arc::new(AtomicBool::new(false)),
                blocksonly,
                package_dialect: false,
                client_version: rbitcoin_rpc::methods::RPC_COMPAT_VERSION,
            };
            gbt_template(&ctx).map_err(|v| {
                v.get("message")
                    .and_then(|m| m.as_str())
                    .unwrap_or("block-template")
                    .to_string()
            })
        })));
    }
    let max_conn = ecfg.limits.max_connections;
    let max_body = ecfg.limits.max_request_bytes;
    let idle_secs = ecfg.limits.idle_timeout.as_secs();
    let h = run_esplora(ecfg, q, Some(Arc::clone(mempool)))
        .await
        .map_err(|e| NodeError::Config(format!("esplora start: {e}")))?;
    info!(
        "esplora HTTP on {} (max_conn={} max_body={} idle={}s; TLS via reverse proxy if public)",
        h.socket_path
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| h.local_addr.to_string()),
        max_conn,
        max_body,
        idle_secs
    );
    Ok(vec![h])
}

pub async fn start_sv2_tp(
    config: &NodeConfig,
    hub: &Arc<ChainHub>,
) -> Result<Option<Sv2TpHandle>, NodeError> {
    let (Some(listen), Some(authority_secret)) =
        (config.sv2_tp_listen, config.sv2_tp_authority_sec)
    else {
        return Ok(None);
    };
    let authority_secret = authority_secret.0;
    let cfg = Sv2TpConfig {
        listen,
        chain: Arc::clone(hub),
        authority_secret,
        cert_validity: Duration::from_secs(config.sv2_tp_cert_validity_secs),
        stale_grace: config.sv2_tp_stale_grace,
        setup_timeout: rbitcoin_sv2::SETUP_TIMEOUT,
        idle_timeout: (!config.sv2_tp_idle_timeout.is_zero()).then_some(config.sv2_tp_idle_timeout),
        write_timeout: rbitcoin_sv2::WRITE_TIMEOUT,
        fee_delta: config.sv2_tp_fee_delta,
        template_interval: config.sv2_tp_template_interval,
        constraints_cooldown: config.sv2_tp_constraints_cooldown,
        netgroup_sessions: config.sv2_tp_netgroup_sessions,
    };
    let h = run_sv2_tp(cfg)
        .await
        .map_err(|e| NodeError::Config(format!("sv2 start: {e}")))?;
    info!(
        "sv2 TP on {} (authority pubkey {})",
        h.local_addr,
        h.authority_key()
    );
    Ok(Some(h))
}

/// Result of post-IBD tip entry: follow/mempool gates vs Electrum SH gate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TipModeGates {
    /// Class A + spends ready: follow peers, tip loop, mempool tip-relay.
    pub tip_follow_ready: bool,
    /// Electrum / Esplora may bind. With `--sh-index` this waits until the
    /// index is caught up. Without it the listeners still bind; address
    /// methods fail closed.
    pub sh_tip_ready: bool,
}

#[doc(hidden)]
pub fn sh_cancel_resume_note(query: &Query) -> &'static str {
    let root = query.store().path();
    if root.join("scripthash.cold_progress").is_file() {
        "partial cold shards kept (scripthash.cold_progress) — \
         restart to resume; Electrum not ready yet (stay Direct; tip follow on)"
    } else if root.join("scripthash.unsorted").is_dir() {
        "partial scripthash extract kept (scripthash.unsorted) — \
         restart to resume; Electrum not ready yet (stay Direct; tip follow on)"
    } else {
        "cancelled before a durable scripthash extract — \
         restart to resume; Electrum not ready yet (stay Direct; tip follow on)"
    }
}

#[doc(hidden)]
pub fn sh_tip_ready_gates(query: &Query) -> TipModeGates {
    let ready = query.sh_is_tip_ready();
    if ready {
        info!("node: tip-mode complete — safe to start Electrum");
    } else {
        info!("node: scripthash head is not tip-ready; Electrum stays down");
    }
    TipModeGates {
        tip_follow_ready: true,
        sh_tip_ready: ready,
    }
}

/// Decommit freed mimalloc pages every [`crate::alloc_purge::ALLOC_PURGE_EVERY`].
///
/// Catch-up and tip follow both run on this runtime. The collect is
/// `spawn_blocking` so a sweep does not stall peer tasks.
fn spawn_alloc_purge(shutdown: Arc<Shutdown>) {
    tokio::spawn(async move {
        let mut cadence = crate::alloc_purge::AllocPurgeCadence::from_now(
            crate::alloc_purge::ALLOC_PURGE_EVERY,
            Instant::now(),
        );
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(cadence.deadline())) => {
                    if cadence.due(Instant::now()) {
                        let _ = tokio::task::spawn_blocking(crate::alloc_purge::collect_allocator).await;
                    }
                }
            }
        }
    });
}

/// The node's shutdown: signals stop it, and so does a failed Class A write
/// or sync.
///
/// The latch already refuses every later commit after that failure; running
/// on would only fail each block until someone restarts. Stopping exits
/// non-zero, so the operator (or `Restart=on-failure`) checks the disk and
/// restarts, and open then fits the archive to what reached the device.
pub fn node_shutdown(query: &Query) -> Arc<Shutdown> {
    let shutdown = Shutdown::new();
    spawn_signal_handler(shutdown.clone());
    let sd = Arc::clone(&shutdown);
    query.store().txs.on_class_a_failure(move || {
        sd.fail(NodeError::Init(
            "an archive write or sync failed, so no later block can commit; check the disk and restart"
                .into(),
        ));
    });
    shutdown
}

/// Start the Class B appender once. A second call does not spawn another thread.
pub fn ensure_sh_writebehind(
    slot: &mut Option<ShWritebehind>,
    query: Arc<Query>,
    stop: Arc<AtomicBool>,
    on_fatal: impl FnOnce() + Send + 'static,
) {
    if slot.is_some() {
        return;
    }
    *slot = sh_writebehind_at_tip_entry(query, stop, on_fatal);
}

/// Class B scripthash appender. `None` until Tip mode with `--sh-index`.
pub fn sh_writebehind_at_tip_entry(
    query: Arc<Query>,
    stop: Arc<AtomicBool>,
    on_fatal: impl FnOnce() + Send + 'static,
) -> Option<ShWritebehind> {
    if !query.sh_writebehind_wanted() {
        return None;
    }
    Some(spawn_sh_writebehind(query, stop, on_fatal))
}

/// Tip entry's claim on the SH build. Waits out a rebuild in flight, and the
/// head that rebuild leaves is then the one tip entry sees. `Err` carries the
/// gates to return: the wait was cancelled, or the index is still degraded
/// (rebuild off or failed), which stays the supervisor's to rebuild. Tip
/// follow starts either way.
fn claim_sh_build<'a>(
    query: &'a Query,
    cancel: Option<&AtomicBool>,
) -> Result<rbitcoin_query::ShBuildGuard<'a>, TipModeGates> {
    let not_ready = TipModeGates {
        tip_follow_ready: true,
        sh_tip_ready: false,
    };
    let owner = query.sh_build_acquire(cancel).map_err(|e| {
        warn!("node: scripthash build not claimed: {e}");
        not_ready
    })?;
    if query.sh_degraded() {
        query.enter_tip_index_mode();
        warn!(
            "node: scripthash index is degraded at tip entry; the rebuild supervisor owns \
             it, address routes stay closed until it finishes"
        );
        return Err(not_ready);
    }
    Ok(owner)
}

/// Enter steady-state after true catch-up.
///
/// **Preconditions (enforced by IBD, not repaired here):** Direct catch-up already
/// wrote durable **`tx.head`** (archive) and **spend annotations** (confirm).
/// Incomplete IBD must not call this. `CatchUp::Complete` is a finished
/// horizon, or a stored tip above genesis already inside min chain work and
/// max tip age with no heavier local header chain.
///
/// **SH methods (exactly two):**
/// - Durable head: stay/flip `IndexMode::Tip`, discard leftover runs.
///   The appender is already running from startup. `sh_tip_ready` only when
///   inclusion already covers the tip.
/// - No head: Class A collect + unsorted pack **while Direct** (the appender
///   is not started yet), then Tip. Cancel leaves Direct; Electrum stays closed.
///
/// **When `!shindex`:** skip SH materialize. Listeners may bind
/// (`sh_tip_ready`); address methods fail closed.
pub fn enter_tip_mode(
    query: &Query,
    cancel: Option<Arc<AtomicBool>>,
    shindex: bool,
) -> TipModeGates {
    rbitcoin_net::reactor::assert_not_reactor("enter_tip_mode");
    query.set_sh_index_enabled(shindex);

    if !shindex {
        query.enter_tip_index_mode();
        info!(
            "node: IndexMode::Tip (tx.head + spend annotations already live) mode={:?}",
            query.index_mode().expect("index mode cell")
        );
        info!(
            "node: tip-follow ready without scripthash (shindex off); Electrum/Esplora listen, address methods fail closed"
        );
        return TipModeGates {
            tip_follow_ready: true,
            sh_tip_ready: true,
        };
    }

    // One owner of the SH build: the rebuild supervisor may be mid-pass.
    let _owner = match claim_sh_build(query, cancel.as_deref()) {
        Ok(g) => g,
        Err(gates) => return gates,
    };
    if query.sh_use_writebehind() {
        query.enter_tip_index_mode();
        info!(
            "node: IndexMode::Tip (tx.head + spend annotations already live) mode={:?}",
            query.index_mode().expect("index mode cell")
        );
        match query.finalize_sh_runs_cancellable(cancel.as_deref()) {
            Ok(_) => {}
            Err(e) => warn!("node: scripthash leftover-run discard: {e}"),
        }
        info!(
            "node: scripthash write-behind — skip collect; rows={}",
            query.scripthash_entry_count()
        );
        return sh_tip_ready_gates(query);
    }

    info!("node: index materialize from Class A (Direct collect, then Tip)…");
    if !query.index_mode().expect("index mode cell").is_direct() {
        if let Err(e) = query.enter_direct_index_mode_sh(true) {
            warn!("node: enter Direct for SH collect: {e}");
        }
    }
    let cancel_ref = cancel.as_deref();
    let sh_ok = match query.finalize_sh_runs_cancellable(cancel_ref) {
        Ok(n) => {
            info!("node: index materialize scripthash creates≈{n}");
            true
        }
        Err(StoreError::Cancelled(msg)) => {
            warn!("node: index materialize cancelled ({msg})");
            warn!("node: {}", sh_cancel_resume_note(query));
            false
        }
        Err(e) => {
            warn!("node: index materialize failed: {e}");
            warn!(
                "node: Electrum history incomplete until materialize succeeds — \
                 restart resumes from scripthash.unsorted or scripthash.cold_progress; \
                 stay Direct (no write-behind onto an incomplete head)"
            );
            false
        }
    };
    if !sh_ok {
        return TipModeGates {
            tip_follow_ready: true,
            sh_tip_ready: false,
        };
    }

    query.enter_tip_index_mode();
    info!(
        "node: IndexMode::Tip (tx.head + spend annotations already live) mode={:?}",
        query.index_mode().expect("index mode cell")
    );

    let leftover = query.scripthash_run_count();
    if leftover > 0 {
        warn!(
            "node: scripthash still has {leftover} on-disk run(s) after materialize — \
             Electrum deferred until drain succeeds (restart finalize); tip follow on"
        );
        return TipModeGates {
            tip_follow_ready: true,
            sh_tip_ready: false,
        };
    }

    info!(
        "node: scripthash rows={} (thin creates from Class A collect; spentness = confirmed-strong annotations)",
        query.scripthash_entry_count()
    );
    sh_tip_ready_gates(query)
}

/// A catch-up that ends unfinished, with no stop requested, fails the
/// process so `Restart=on-failure` resumes IBD, as Core exits non-zero on a
/// fatal error. A run capped by `max_run_secs` gives up on purpose and
/// exits 0.
#[doc(hidden)]
pub fn end_incomplete_catch_up(tip: Option<u32>, max_run_secs: Option<u64>, shutdown: &Shutdown) {
    if max_run_secs.is_some() {
        warn!("node: catch-up not complete tip={tip:?} — skip tip mode; restart to resume IBD");
        return;
    }
    shutdown.fail(NodeError::Init(format!(
        "catch-up not complete tip={tip:?}; restart to resume IBD"
    )));
}

/// No-peer policy for the startup catch-up. With tip indexes a give-up still
/// enters tip follow, whose supervisor keeps dialing. A run capped by
/// `max_run_secs` must return to its caller. Otherwise a give-up ends the
/// process, so catch-up keeps dialing instead, as Bitcoin Core does.
#[doc(hidden)]
pub fn main_catch_up_peerless(tip_indexes: bool, max_run_secs: Option<u64>) -> Peerless {
    if tip_indexes || max_run_secs.is_some() {
        Peerless::GiveUp
    } else {
        Peerless::Redial {
            cap: PEERLESS_REDIAL_CAP,
        }
    }
}

/// Peers-file book for catch-up. `--trust-peer` starts empty so only the
/// pinned targets seeded by the caller are dial candidates.
#[doc(hidden)]
pub fn ibd_shared_peers(
    trust_peer: bool,
    shared: &std::sync::Arc<std::sync::Mutex<AddrMan>>,
) -> Option<std::sync::Arc<std::sync::Mutex<AddrMan>>> {
    if trust_peer {
        None
    } else {
        Some(std::sync::Arc::clone(shared))
    }
}

/// Tip-follow supervisor wake. A 5s perf tick or 50ms RPC-stop tick must not
/// skip the stale-tip extra-outbound check (mainnet 962723 sat 3h after the
/// last follow peer died because a one-shot 60s sleep was reset every wake).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TipFollowWakeKind {
    TipChanged,
    TipSame,
    Perf,
    Poll,
    RpcStop,
    /// Below-cap outbound full-relay refill. Not a stale-tip check.
    Refill,
    Stop,
}

/// One `select!` result from [`tip_follow_next_wake`].
pub enum TipFollowWake {
    Tip(TipEvent),
    Poll,
    Perf,
    RpcStop,
    Refill,
    Stop,
}

/// Classify a wake against the last logged tip height.
pub fn tip_follow_wake_kind(wake: &TipFollowWake, last_tip: u32) -> TipFollowWakeKind {
    match wake {
        TipFollowWake::Stop => TipFollowWakeKind::Stop,
        TipFollowWake::Perf => TipFollowWakeKind::Perf,
        TipFollowWake::Poll => TipFollowWakeKind::Poll,
        TipFollowWake::RpcStop => TipFollowWakeKind::RpcStop,
        TipFollowWake::Refill => TipFollowWakeKind::Refill,
        TipFollowWake::Tip(ev) => {
            if ev.height != last_tip {
                TipFollowWakeKind::TipChanged
            } else {
                TipFollowWakeKind::TipSame
            }
        }
    }
}

/// Load Core asmap bytecode. Missing/invalid file: warn (if a path was
/// selected) and return `None` so prefix netgroups still work.
pub fn load_asmap(datadir: &Path, configured: Option<&Path>) -> Option<Arc<AsMap>> {
    let path = match configured {
        Some(p) if p.is_absolute() => p.to_path_buf(),
        Some(p) => datadir.join(p),
        None => {
            let d = datadir.join("ip_asn.dat");
            if !d.is_file() {
                return None;
            }
            d
        }
    };
    match AsMap::from_path(&path) {
        Ok(Some(m)) => {
            info!(
                "Opened asmap file {} ({} bytes, digest {})",
                path.display(),
                m.len(),
                m.digest_hex8()
            );
            Some(Arc::new(m))
        }
        Ok(None) => {
            warn!(
                "Sanity check of asmap file {} failed — using prefix netgroups",
                path.display()
            );
            None
        }
        Err(e) => {
            warn!(
                "Failed to open asmap file {}: {e} — using prefix netgroups",
                path.display()
            );
            None
        }
    }
}

/// Dial targets for catch-up and tip-follow.
///
/// `--trust-peer` never falls through to the peers file when DNS resolution
/// produced no address. `--connect` still bypasses the netgroup filter.
pub fn outbound_dial_targets(
    trust_peer: bool,
    pinned: &[rbitcoin_net::NetAddr],
    book: &AddrMan,
    max: usize,
    occupied: &[rbitcoin_net::NetAddr],
) -> Vec<rbitcoin_net::NetAddr> {
    if trust_peer {
        pinned.to_vec()
    } else {
        follow_dial_targets(pinned, book, max, occupied, occupied)
    }
}

/// `--connect` is operator-pinned: no netgroup filter. Otherwise rank + diversity.
pub fn follow_dial_targets(
    connect: &[rbitcoin_net::NetAddr],
    book: &AddrMan,
    max: usize,
    occupied: &[rbitcoin_net::NetAddr],
    represented: &[NetAddr],
) -> Vec<rbitcoin_net::NetAddr> {
    if !connect.is_empty() {
        connect.to_vec()
    } else {
        let exclude: std::collections::HashSet<_> = occupied.iter().copied().collect();
        let socks: Vec<SocketAddr> = occupied
            .iter()
            .copied()
            .filter_map(rbitcoin_net::NetAddr::socket_addr)
            .collect();
        book.take_dial_candidates_net(max, &exclude, &socks, represented)
    }
}

/// Session type for the tip-follow dials of `targets`. `--connect` targets
/// are `manual`, as Core dials `-connect` (`getpeerinfo.connection_type`).
pub fn follow_dial_type(connect: &[rbitcoin_net::NetAddr]) -> PeerConnType {
    if connect.is_empty() {
        PeerConnType::OutboundFullRelay
    } else {
        PeerConnType::Manual
    }
}

#[doc(hidden)]
pub const ADD_NEXT_SEEDNODE_SECS: u64 = 10;

/// Drop a dial sample taken before tip-follow.
///
/// Catch-up records the process's first dial and then drops those
/// sessions. Call this once, before follow dials. `follow_dials == 0`
/// opens the 10s window on this clock: nothing queued will record a
/// later sample. A positive count leaves the sample clear until that dial.
#[doc(hidden)]
pub fn arm_seednode_follow_wait(clock: &rbitcoin_consensus::clock::NodeClock, follow_dials: usize) {
    clock.forget_connection_attempt();
    if follow_dials == 0 {
        clock.note_connection_attempt();
    }
}

/// Clock sample that opens the 10s seednode wait.
///
/// `None` until the next outbound dial, or until [`arm_seednode_follow_wait`]
/// when follow queues none. A later `setmocktime` does not move this
/// sample, so the wait still ends. Sampling `now` after that jump would
/// start the wait at the mock, and mock time does not advance. A catch-up
/// dial is not this sample: arming clears it before follow dials.
#[doc(hidden)]
pub fn seednode_window_start(attempt_at: u64) -> Option<u64> {
    if attempt_at == 0 {
        None
    } else {
        Some(attempt_at)
    }
}

/// True once `now` is at least 10s after the sampled outbound dial.
///
/// `started_at == 0` means that dial has not happened. A later `setmocktime`
/// moves `now` and leaves `started_at` on the dial sample.
pub fn seednode_delay_elapsed(started_at: u64, now: u64) -> bool {
    started_at != 0 && now.saturating_sub(started_at) >= ADD_NEXT_SEEDNODE_SECS
}

/// Whether `--seednode` may be dialled as addr-fetch: at startup with an
/// empty addrman, or by the 10 s fallback when fewer than 2 outbound
/// full-relay peers are live. Core never dials seednodes under `-connect`.
/// `--connect` peers are `manual`, so they would never hold the fallback off.
pub fn seednodes_allowed(listen: &ListenOpts) -> bool {
    !listen.seednodes.is_empty() && !listen.has_pinned_connect()
}

/// True when the live outbound full-relay count fills `max_outbound`, so a
/// stale-tip rotation must evict a peer rather than add one.
pub fn stale_follow_needs_room(follow_live: usize, max_outbound: usize) -> bool {
    follow_live >= max_outbound.max(1)
}

pub fn tip_follow_checks_stale(kind: TipFollowWakeKind) -> bool {
    matches!(
        kind,
        TipFollowWakeKind::Perf
            | TipFollowWakeKind::Poll
            | TipFollowWakeKind::RpcStop
            | TipFollowWakeKind::TipSame
    )
}

/// One supervisor wake. `stale` and `refill` must be **persistent** intervals,
/// not a one-shot sleep created inside the loop (that sleep restarts on every
/// faster tick and never completes).
#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub async fn tip_follow_next_wake(
    shutdown: impl std::future::Future<Output = ()>,
    rpc_stop: Option<&mut tokio::time::Interval>,
    perf: &mut tokio::time::Interval,
    tip_rx: &mut broadcast::Receiver<TipEvent>,
    stale: &mut tokio::time::Interval,
    refill: &mut tokio::time::Interval,
    addrfetch: &Notify,
    run_deadline: Option<Instant>,
) -> TipFollowWake {
    tokio::select! {
        biased;
        _ = shutdown => TipFollowWake::Stop,
        _ = async {
            match run_deadline {
                Some(d) => tokio::time::sleep(d.saturating_duration_since(Instant::now())).await,
                None => std::future::pending::<()>().await,
            }
        } => TipFollowWake::Stop,
        _ = async {
            match rpc_stop {
                Some(tick) => {
                    tick.tick().await;
                }
                None => std::future::pending::<()>().await,
            }
        } => TipFollowWake::RpcStop,
        _ = refill.tick() => TipFollowWake::Refill,
        _ = addrfetch.notified() => TipFollowWake::Refill,
        _ = perf.tick() => TipFollowWake::Perf,
        ev = tip_rx.recv() => match ev {
            Ok(e) => TipFollowWake::Tip(e),
            Err(broadcast::error::RecvError::Lagged(_)) => TipFollowWake::Poll,
            Err(broadcast::error::RecvError::Closed) => TipFollowWake::Stop,
        },
        _ = stale.tick() => TipFollowWake::Poll,
    }
}

/// Dial `outbound-full-relay` until the live count plus in-flight dials
/// reaches `max_out`. At targets of at least 16, paced missing-network
/// maintenance can hold one extra until successful surplus pruning.
/// `--connect` and `--trust-peer` do not use the book.
/// `--trusted` (noban) still fills. Stale rotation does not evict that hub:
/// `outbound_full_relay_rows` is empty while noban is set.
pub fn refill_outbound_full_relay(
    config: &NodeConfig,
    peers: &rbitcoin_net::PeerHub,
    shared_peers: &Arc<std::sync::Mutex<AddrMan>>,
    max_out: usize,
) {
    if config.trust_peer_set() || config.listen.has_pinned_connect() {
        peers.note_outbound_pass(OutboundPass::SkippedPinned);
        return;
    }
    let maintenance =
        if max_out >= rbitcoin_net::peers::OUTBOUND_DIVERSITY_MIN_FULL_RELAY && !peers.is_noban() {
            peers.outbound_maintenance_due()
        } else {
            rbitcoin_net::peers::OutboundMaintenanceDue::default()
        };
    if maintenance.prune {
        peers.evict_extra_full_relay(max_out);
    }
    let slots = peers.outbound_slots();
    if slots.live >= max_out {
        if maintenance.probe
            && slots.live == max_out
            && slots.pending == 0
            && slots.successful == max_out
        {
            let exclude = slots.busy.iter().copied().collect();
            let groups: Vec<_> = slots
                .groups
                .iter()
                .filter_map(|a| a.socket_addr())
                .collect();
            let picked = shared_peers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .missing_network_candidate(&exclude, &groups, &slots.represented);
            if let Some(addr) = picked {
                queue_outbound_full_relay(peers, shared_peers, &[addr]);
                return;
            }
        }
        peers.note_outbound_pass(OutboundPass::NoSpare);
        return;
    }
    let room = max_out
        .saturating_sub(slots.live)
        .saturating_sub(slots.pending);
    let picked = outbound_full_relay_candidates(shared_peers, room, &slots);
    if picked.is_empty() {
        peers.note_outbound_pass(OutboundPass::NoSpare);
        return;
    }
    queue_outbound_full_relay(peers, shared_peers, &picked);
}

/// One full-relay replacement for the stale-tip rotation, picked before
/// `evict_id` is disconnected. The evicted net stays excluded, but it does
/// not count as represented: a replacement on its network may be selected.
/// Its netgroup stays taken, as when Core opens an extra outbound.
/// A pending diversity attempt or surplus defers stale rotation.
#[doc(hidden)]
pub fn stale_follow_replacement(
    peers: &rbitcoin_net::PeerHub,
    shared_peers: &Arc<std::sync::Mutex<AddrMan>>,
    evict_id: u64,
    max_out: usize,
) -> Vec<NetAddr> {
    let mut slots = peers.outbound_slots();
    if slots.live.saturating_add(slots.pending) > max_out {
        return Vec::new();
    }
    if let Some(evicted) = peers.get(evict_id) {
        slots.represented.retain(|net| *net != evicted.net);
    }
    // Rotation disconnects the current peer before the replacement
    // dial runs, and the dial refuses a manually banned target: a
    // banned candidate is no replacement. Pick one candidate at a
    // time (a wider batch would change the selector's own overlay
    // rule) and set each banned pick aside, so a banned-only book
    // leaves the current peer in place and an eligible row behind a
    // banned one is picked instead.
    loop {
        let picked = outbound_full_relay_candidates(shared_peers, 1, &slots);
        match picked.into_iter().next() {
            None => return Vec::new(),
            Some(net) if peers.net_banned(net) => slots.busy.push(net),
            Some(net) => return vec![net],
        }
    }
}

fn outbound_full_relay_candidates(
    shared_peers: &Arc<std::sync::Mutex<AddrMan>>,
    room: usize,
    slots: &OutboundSlots,
) -> Vec<NetAddr> {
    if room == 0 {
        return Vec::new();
    }
    let exclude: std::collections::HashSet<NetAddr> = slots.busy.iter().copied().collect();
    let groups: Vec<SocketAddr> = slots
        .groups
        .iter()
        .copied()
        .filter_map(NetAddr::socket_addr)
        .collect();
    let book = shared_peers.lock().unwrap_or_else(|e| e.into_inner());
    book.take_dial_candidates_net(room, &exclude, &groups, &slots.represented)
}

fn queue_outbound_full_relay(
    peers: &rbitcoin_net::PeerHub,
    shared_peers: &Arc<std::sync::Mutex<AddrMan>>,
    picked: &[NetAddr],
) {
    let mut queued = Vec::new();
    for addr in picked {
        if peers.dial_once(*addr, PeerConnType::OutboundFullRelay) {
            queued.push(*addr);
        }
    }
    if queued.is_empty() {
        return;
    }
    let mut book = shared_peers.lock().unwrap_or_else(|e| e.into_inner());
    for addr in queued {
        book.note_attempt_addr(addr);
    }
}

/// Whether `--discover-from-peers` takes effect on P2P bind `bind`. A
/// loopback bind (the default, or the onion listener alone) accepts nothing
/// from the address a peer reports, so announcing it would mislead.
#[doc(hidden)]
pub fn discover_from_peers_on(flag: bool, bind: SocketAddr) -> bool {
    flag && !bind.ip().to_canonical().is_loopback()
}

/// A CJDNS listen bind is the address peers should learn. `--external-ip`
/// still wins when the operator set the same address already.
#[doc(hidden)]
pub fn external_endpoints_with_cjdns_bind(
    configured: &[ExternalEndpoint],
    bind: SocketAddr,
    cjdns_reachable: bool,
) -> Vec<ExternalEndpoint> {
    let mut endpoints = configured.to_vec();
    if !cjdns_reachable {
        return endpoints;
    }
    let std::net::IpAddr::V6(ip) = bind.ip() else {
        return endpoints;
    };
    if rbitcoin_net::is_cjdns_ip(ip) && !endpoints.iter().any(|addr| addr.ip() == Some(bind.ip())) {
        endpoints.push(ExternalEndpoint::BareIp(bind.ip()));
    }
    endpoints
}

/// One `--seed-node` row. A literal (IP, onion, I2P, CJDNS) is unchanged.
/// A hostname is looked up, or, when `proxied`, handed to the proxy by name
/// the same way [`proxied_connect_names`] pins `--connect`.
#[doc(hidden)]
pub fn resolve_seednode(raw: &str, network: Network, proxied: bool) -> Result<NetAddr, String> {
    match parse_connect_target("seednode", raw).map_err(|e| e.to_string())? {
        ParsedConnect::Addr(addr) => Ok(addr),
        ParsedConnect::Dns(host) if proxied => proxied_connect_names(&[host], network)
            .into_iter()
            .next()
            .ok_or_else(|| format!("bad seednode address: {raw}")),
        ParsedConnect::Dns(host) => {
            lookup_peer_host(&host, default_port(network)).map_err(|e| format!("dns lookup: {e}"))
        }
    }
}
