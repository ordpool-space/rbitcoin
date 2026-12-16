//! Listen / dial / sync / tip-follow orchestration.

use crate::cache::BlockCache;
use crate::chain::{AcceptOutcome, ChainHub};
use crate::error::NetError;
use crate::peer::{
    connect_and_handshake_timed, inbound_connect_and_handshake, peer_session_with,
    FollowSessionMeta, HandshakePolicy, HANDSHAKE_TIMEOUT,
};
use crate::peer_dos::{inbound_semaphore, DEFAULT_MAX_INBOUND};
use crate::peers::{
    DialRequest, DialTarget, IncompleteInbound, LivePeer, PeerConnType, PeerEndpoint, PeerHub,
};
use crate::v2::{V2Reader, V2Writer};
use bitcoin::p2p::Magic;
use bitcoin::Block;
use bitcoin::BlockHash;
use rbitcoin_consensus::{signet_magic, ChainParams, Milestone};
use rbitcoin_query::Query;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// Running P2P node handle (listen + optional outbound sync / tip follow).
pub struct P2PNode {
    /// Shared RAM cache (also on hub).
    pub cache: Arc<BlockCache>,
    /// Shared query store (also on hub).
    pub query: Arc<Query>,
    pub hub: Arc<ChainHub>,
    pub local_addr: SocketAddr,
    pub magic: Magic,
    pub shutdown: Arc<AtomicBool>,
    /// Live outbound tip-follow sessions (inc/dec inside session task).
    pub follow_live: Arc<AtomicUsize>,
    pub tasks: Vec<JoinHandle<()>>,
    /// Nested inbound / dial session tasks (not in `tasks` so accept/dial
    /// abort does not leave them running through process exit).
    pub session_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    /// Live sessions for RPC getpeerinfo / addnode / disconnectnode.
    pub peers: Arc<PeerHub>,
    pub user_agent: String,
    /// Inbound session cap used by the accept loop (not process env).
    pub max_inbound: usize,
    /// Shared inbound slots across all listen sockets.
    inbound_sem: Arc<tokio::sync::Semaphore>,
    dialer: crate::socks::Dialer,
    /// Wakes accept, dial, and connect-retry so `shutdown` does not sit out
    /// its grace waiting on a recv or a 2s tick.
    stop_tx: tokio::sync::watch::Sender<bool>,
}

impl P2PNode {
    /// Bind listener. Serves getheaders/getdata and participates in tip announce/follow.
    pub async fn start(
        listen: SocketAddr,
        query: Query,
        params: ChainParams,
        milestone: Milestone,
        redial: Duration,
    ) -> Result<Self, NetError> {
        Self::start_with_agent(
            listen,
            query,
            params,
            milestone,
            default_user_agent(),
            DEFAULT_MAX_INBOUND,
            redial,
        )
        .await
    }

    /// Like [`Self::start`] with an explicit BIP14 user-agent (RPC `subversion`)
    /// and inbound session cap.
    pub async fn start_with_agent(
        listen: SocketAddr,
        query: Query,
        params: ChainParams,
        milestone: Milestone,
        user_agent: String,
        max_inbound: usize,
        redial: Duration,
    ) -> Result<Self, NetError> {
        Self::start_with_dialer(
            listen,
            query,
            params,
            milestone,
            user_agent,
            max_inbound,
            crate::socks::Dialer::Direct,
            redial,
        )
        .await
    }

    /// Like [`Self::start_with_agent`] with an outbound [`crate::Dialer`].
    #[allow(clippy::too_many_arguments)] // call-site args stay unbundled
    pub async fn start_with_dialer(
        listen: SocketAddr,
        query: Query,
        params: ChainParams,
        milestone: Milestone,
        user_agent: String,
        max_inbound: usize,
        dialer: crate::socks::Dialer,
        redial: Duration,
    ) -> Result<Self, NetError> {
        let bind = (max_inbound > 0).then_some(listen);
        Self::start_inner(
            bind,
            query,
            params,
            milestone,
            user_agent,
            max_inbound,
            dialer,
            redial,
            false,
        )
        .await
    }

    /// No primary P2P `TcpListener`. `local_addr` is `127.0.0.1:0`. A socket
    /// from [`Self::add_listen`] still takes up to `max_inbound` peers.
    pub async fn start_outbound_only(
        query: Query,
        params: ChainParams,
        milestone: Milestone,
        user_agent: String,
        max_inbound: usize,
        dialer: crate::socks::Dialer,
        redial: Duration,
    ) -> Result<Self, NetError> {
        Self::start_inner(
            None,
            query,
            params,
            milestone,
            user_agent,
            max_inbound,
            dialer,
            redial,
            false,
        )
        .await
    }

    /// `hold_inbound`: listeners bind but accept nothing until
    /// [`PeerHub::publish_local_endpoints`], so inbound is judged with the
    /// permission table and forwarding facts in place.
    #[allow(clippy::too_many_arguments)] // call-site args stay unbundled
    pub async fn start_inner(
        listen: Option<SocketAddr>,
        query: Query,
        params: ChainParams,
        milestone: Milestone,
        user_agent: String,
        max_inbound: usize,
        dialer: crate::socks::Dialer,
        redial: Duration,
        hold_inbound: bool,
    ) -> Result<Self, NetError> {
        let magic = magic_for_params(&params);
        let hub = ChainHub::into_arc(ChainHub::new(query, params, milestone));
        hub.ensure_genesis()?;
        let cache = hub.cache.clone();
        let query = hub.query.clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let (stop_tx, _stop_rx) = tokio::sync::watch::channel(false);

        let (listener, local_addr) = if let Some(addr) = listen {
            let listener = bind_p2p(addr)?;
            let local_addr = listener.local_addr()?;
            (Some(listener), local_addr)
        } else {
            (None, SocketAddr::from(([127, 0, 0, 1], 0)))
        };

        let peers = PeerHub::new();
        if hold_inbound {
            peers.hold_inbound();
        }
        let (dial_tx, mut dial_rx) = tokio::sync::mpsc::unbounded_channel::<DialRequest>();
        peers.set_dialer(dial_tx);

        // Without a primary listener (`--listen=0`), a v1 wallet-sync bind
        // added by `add_listen` is the only listener and keeps this cap.
        let max_inbound = if listener.is_some() {
            max_inbound.max(1)
        } else {
            max_inbound
        };
        let inbound_sem = inbound_semaphore(max_inbound.max(1));
        let session_tasks = Arc::new(Mutex::new(Vec::<JoinHandle<()>>::new()));
        let mut tasks = Vec::new();
        if let Some(listener) = listener {
            tasks.push(spawn_inbound_accept(
                listener,
                local_addr,
                hub.clone(),
                peers.clone(),
                user_agent.clone(),
                magic,
                max_inbound.max(1),
                inbound_sem.clone(),
                shutdown.clone(),
                session_tasks.clone(),
                stop_tx.subscribe(),
            ));
        }

        let follow_live = Arc::new(AtomicUsize::new(0));
        let dial_hub = hub.clone();
        let dial_peers = peers.clone();
        let dial_ua = user_agent.clone();
        let dial_live = follow_live.clone();
        let dial_shutdown = shutdown.clone();
        let sessions_dial = session_tasks.clone();
        let dialer_task = dialer.clone();
        let mut dial_stop = stop_tx.subscribe();
        let dial_task = tokio::spawn(async move {
            loop {
                let req = tokio::select! {
                    biased;
                    _ = dial_stop.changed() => break,
                    r = dial_rx.recv() => match r {
                        Some(req) => req,
                        None => break,
                    },
                };
                if dial_shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let hub = dial_hub.clone();
                let peers = dial_peers.clone();
                let ua = dial_ua.clone();
                let live = dial_live.clone();
                let d = dialer_task.clone();
                let h = tokio::spawn(async move {
                    let _ = run_outbound_session(
                        req.target,
                        req.in_flight,
                        magic,
                        local_addr,
                        hub,
                        peers,
                        ua,
                        live,
                        req.typ,
                        d,
                    )
                    .await;
                });
                push_session_task(&sessions_dial, h);
            }
        });
        tasks.push(dial_task);

        // DNS for remembered `--connect` / `addnode add` runs on the blocking
        // pool (`PeerHub::redial_remembered_off_runtime`). Catch-up dials its
        // own sessions, so the pass waits while it owns the chain.
        let retry_peers = peers.clone();
        let retry_hub = Arc::clone(&hub);
        let retry_shutdown = shutdown.clone();
        let mut retry_stop = stop_tx.subscribe();
        let retry_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(redial);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = retry_stop.changed() => break,
                    _ = interval.tick() => {}
                }
                if retry_shutdown.load(Ordering::SeqCst) {
                    break;
                }
                if retry_hub.catch_up_owns_chain() {
                    continue;
                }
                retry_peers.redial_remembered_off_runtime().await;
            }
        });
        tasks.push(retry_task);

        Ok(Self {
            cache,
            query,
            hub,
            local_addr,
            magic,
            shutdown,
            follow_live,
            tasks,
            session_tasks,
            peers,
            user_agent,
            max_inbound,
            inbound_sem,
            dialer,
            stop_tx,
        })
    }

    /// Outbound TCP path (direct or SOCKS).
    pub fn dialer(&self) -> crate::socks::Dialer {
        self.dialer.clone()
    }

    pub fn magic(&self) -> Magic {
        self.magic
    }

    pub fn user_agent(&self) -> &str {
        &self.user_agent
    }

    /// Bind an additional listen socket (Core multi-`-bind`).
    pub async fn add_listen(&mut self, listen: SocketAddr) -> Result<SocketAddr, NetError> {
        let listener = bind_p2p(listen)?;
        let local_addr = listener.local_addr()?;
        let accept_task = spawn_inbound_accept(
            listener,
            local_addr,
            self.hub.clone(),
            self.peers.clone(),
            self.user_agent.clone(),
            self.magic,
            self.max_inbound,
            self.inbound_sem.clone(),
            self.shutdown.clone(),
            self.session_tasks.clone(),
            self.stop_tx.subscribe(),
        );
        self.tasks.push(accept_task);
        Ok(local_addr)
    }

    /// Configure native I2P dialing and optional acceptance through shared inbound admission.
    pub fn start_i2p(
        &mut self,
        sam_addr: SocketAddr,
        dest_path: Option<std::path::PathBuf>,
    ) -> Result<crate::i2p_sam::I2pKeeper, NetError> {
        if dest_path.is_some() && self.max_inbound == 0 {
            return Err(NetError::Protocol(
                "incoming I2P requires positive inbound capacity",
            ));
        }
        let incoming_enabled = dest_path.is_some();
        let (keeper, mut incoming) = crate::i2p_sam::I2pKeeper::spawn_p2p_for_node(
            sam_addr,
            dest_path,
            self.peers.clone(),
            self.stop_tx.subscribe(),
        );
        if !incoming_enabled {
            return Ok(keeper);
        }
        let service = InboundService {
            hub: self.hub.clone(),
            peers: self.peers.clone(),
            user_agent: self.user_agent.clone(),
            magic: self.magic,
            max_inbound: self.max_inbound,
            inbound_sem: self.inbound_sem.clone(),
            shutdown: self.shutdown.clone(),
            session_tasks: self.session_tasks.clone(),
        };
        let mut stop = self.stop_tx.subscribe();
        self.tasks.push(tokio::spawn(async move {
            tokio::select! {
                _ = stop.wait_for(|stopped| *stopped) => return,
                () = service.peers.wait_inbound_open() => {},
            }
            loop {
                let connection = tokio::select! {
                    _ = stop.wait_for(|stopped| *stopped) => break,
                    connection = incoming.recv() => match connection { Some(c) => c, None => break },
                };
                let endpoint = PeerEndpoint {
                    addr: SocketAddr::from(([0, 0, 0, 0], 0)),
                    net: connection.peer,
                    addrbind: connection.local,
                };
                service.admit(connection.stream, endpoint).await;
            }
        }));
        Ok(keeper)
    }

    /// Number of live outbound tip-follow sessions.
    pub fn follow_live_count(&self) -> usize {
        self.follow_live.load(Ordering::SeqCst)
    }

    pub fn tip_height(&self) -> Option<u32> {
        self.hub.tip_height()
    }

    /// Push a validated block into cache + store.
    pub fn ingest_block(&self, block: Block) -> Result<(), NetError> {
        match self.hub.accept_received_block(block)? {
            AcceptOutcome::Accepted { .. } | AcceptOutcome::AlreadyHave => Ok(()),
            AcceptOutcome::IgnoredWeaker => Err(NetError::Protocol("weaker tip ignored")),
        }
    }

    /// Persistent outbound peer: tip-follow + announce for the session lifetime.
    ///
    /// Handshake completes on this task (so an 8s connect timeout is meaningful);
    /// the session itself is spawned so the caller does not sit in the read loop.
    /// After handshake the session sends `getheaders` from our tip locator so
    /// any gap (e.g. blocks mined during SH materialize) is filled actively.
    /// Call `rbitcoin_ibd::sync` first when far behind (multi-thousand height IBD).
    pub async fn follow_from(&mut self, peer: SocketAddr) -> Result<(), NetError> {
        self.follow_from_net(crate::NetAddr::Ip(peer)).await
    }

    pub async fn follow_from_net(&mut self, peer: crate::NetAddr) -> Result<(), NetError> {
        self.follow_from_net_as(peer, PeerConnType::OutboundFullRelay)
            .await
    }

    /// [`Self::follow_from_net`] with the session's `connection_type`
    /// (`Manual` for a `--connect` target).
    pub async fn follow_from_net_as(
        &mut self,
        peer: crate::NetAddr,
        typ: PeerConnType,
    ) -> Result<(), NetError> {
        if let Err(msg) = self.peers.trust_allows_net(peer) {
            return Err(NetError::Consensus(msg));
        }
        let target = DialTarget::from_net(peer);
        let prepared = prepare_outbound_session(
            target,
            None,
            self.magic,
            self.local_addr,
            self.hub.clone(),
            self.peers.clone(),
            self.user_agent.clone(),
            self.follow_live.clone(),
            typ,
            self.dialer.clone(),
        )
        .await?;
        let handle = tokio::spawn(async move {
            let _ = run_prepared_outbound(prepared).await;
        });
        self.tasks.push(handle);
        Ok(())
    }

    pub async fn wait_height(&self, height: u32, timeout: Duration) -> Result<(), NetError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.tip_height().unwrap_or(0) >= height {
                let hub = Arc::clone(&self.hub);
                tokio::task::spawn_blocking(move || hub.wait_tip_stable_for_rpc())
                    .await
                    .expect("wait tip idle");
                if self.tip_height().unwrap_or(0) >= height {
                    return Ok(());
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(NetError::Timeout);
            }
            tokio::select! {
                _ = self.hub.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    }

    pub async fn wait_tip_hash(&self, hash: BlockHash, timeout: Duration) -> Result<(), NetError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.hub.tip_hash() == Some(hash) {
                let hub = Arc::clone(&self.hub);
                tokio::task::spawn_blocking(move || hub.wait_tip_stable_for_rpc())
                    .await
                    .expect("wait tip idle");
                if self.hub.tip_hash() == Some(hash) {
                    return Ok(());
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(NetError::Timeout);
            }
            tokio::select! {
                _ = self.hub.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    }

    pub async fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = self.stop_tx.send(true);
        for p in self.peers.live_peers() {
            p.wake_for_disconnect();
        }
        let mut join = Vec::new();
        join.append(&mut self.tasks);
        if let Ok(mut g) = self.session_tasks.lock() {
            join.append(&mut *g);
        }
        let grace = tokio::time::Instant::now() + Duration::from_millis(750);
        while tokio::time::Instant::now() < grace && join.iter().any(|t| !t.is_finished()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for t in &join {
            t.abort();
        }
        let _ = tokio::time::timeout(Duration::from_millis(750), async {
            for t in join {
                let _ = t.await;
            }
        })
        .await;
    }
}

impl Drop for P2PNode {
    fn drop(&mut self) {
        // The connect-retry interval runs until this flag or an abort.
        // Dropping the handle without `shutdown` must not pin the test runtime.
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = self.stop_tx.send(true);
        for t in &self.tasks {
            t.abort();
        }
        if let Ok(g) = self.session_tasks.lock() {
            for t in g.iter() {
                t.abort();
            }
        }
    }
}

/// Only a failed `bind` is [`NetError::Bind`]; Core gives the socket and
/// `listen` calls their own InitError text.
fn bind_p2p(addr: SocketAddr) -> Result<tokio::net::TcpListener, NetError> {
    crate::listen::bind_tcp_step(addr).map_err(|(step, source)| match step {
        crate::listen::ListenStep::Bind => NetError::Bind { addr, source },
        _ => NetError::Io(source),
    })
}

#[doc(hidden)]
pub fn push_session_task(bag: &Mutex<Vec<JoinHandle<()>>>, h: JoinHandle<()>) {
    if let Ok(mut g) = bag.lock() {
        g.retain(|t| !t.is_finished());
        g.push(h);
    }
}

#[derive(Clone)]
struct InboundService {
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    user_agent: String,
    magic: Magic,
    max_inbound: usize,
    inbound_sem: Arc<tokio::sync::Semaphore>,
    shutdown: Arc<AtomicBool>,
    session_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl InboundService {
    fn reserve_admission(
        &self,
        endpoint: &PeerEndpoint,
    ) -> Option<(IncompleteInbound, Option<tokio::sync::OwnedSemaphorePermit>)> {
        crate::reactor::assert_not_reactor("inbound admission policy");
        let peer = endpoint.net;
        if self.shutdown.load(Ordering::SeqCst) {
            return None;
        }
        #[cfg(debug_assertions)]
        self.peers
            .inbound_policy_entries
            .fetch_add(1, Ordering::Release);
        if self.peers.inbound_endpoint_discouraged(endpoint) {
            rbitcoin_log::info!("p2p: reject discouraged inbound {peer}");
            return None;
        }
        if self.peers.inbound_endpoint_banned(endpoint) {
            rbitcoin_log::info!("p2p: reject banned inbound {peer}");
            return None;
        }
        if self.shutdown.load(Ordering::SeqCst) {
            return None;
        }
        if !crate::listen::listener_fd_room() {
            rbitcoin_log::warn_repeated(
                rbitcoin_log::RepeatedInfo::DescriptorReserve,
                format_args!("p2p: reject inbound {peer} (descriptor reserve)"),
            );
            return None;
        }
        let Some(incomplete) = self
            .peers
            .try_reserve_incomplete_net(endpoint.net, endpoint.addrbind)
        else {
            rbitcoin_log::info!("p2p: reject inbound {peer} (incomplete handshakes)");
            return None;
        };
        let permit = self.inbound_sem.clone().try_acquire_owned().ok();
        if permit.is_none() && !self.peers.try_evict_inbound() {
            rbitcoin_log::warn!(
                "p2p: reject inbound {peer} (at max_inbound={})",
                self.max_inbound
            );
            return None;
        }
        Some((incomplete, permit))
    }

    async fn admit(&self, stream: TcpStream, endpoint: PeerEndpoint) {
        let peer = endpoint.net;
        let service = self.clone();
        let policy_endpoint = endpoint.clone();
        let Some((incomplete, permit)) =
            crate::reactor::off_pool(move || service.reserve_admission(&policy_endpoint)).await
        else {
            return;
        };
        if self.shutdown.load(Ordering::SeqCst) {
            return;
        }
        let permit = match permit {
            Some(permit) => permit,
            None => match tokio::time::timeout(
                Duration::from_millis(500),
                self.inbound_sem.clone().acquire_owned(),
            )
            .await
            {
                Ok(Ok(permit)) => permit,
                _ => {
                    rbitcoin_log::warn!("p2p: reject inbound {peer} (evict slot wait)");
                    return;
                }
            },
        };
        let service = self.clone();
        let peer_hint = endpoint.addr;
        let task = tokio::spawn(async move {
            let _slot = permit;
            let height = service.hub.tip_height().map(|h| h as i32).unwrap_or(0);
            let tip_at_handshake = service.hub.tip_hash();
            let tip_rx = service.hub.subscribe_tips();
            let handshake = inbound_connect_and_handshake(
                stream,
                service.magic,
                endpoint,
                height,
                &service.user_agent,
                &service.peers,
            )
            .await;
            drop(incomplete);
            let (ver, reader, writer, tcp_shutdown, sess) = match handshake {
                Ok(opened) => opened,
                Err(error) => {
                    rbitcoin_log::debug!(P2p, "inbound handshake {peer} failed: {error}");
                    return;
                }
            };
            sess.attach_tcp_shutdown(tcp_shutdown);
            sess.set_wanted_services(crate::peer::has_all_desirable_service_flags(
                ver.services,
                crate::peer::approximate_best_block_depth(&service.hub),
            ));
            if !service
                .peers
                .make_room_for_tx_relay_inbound(&sess, service.max_inbound)
            {
                rbitcoin_log::debug!(P2p,
                    "failed to find a tx-relaying eviction candidate - connection dropped after the handshake, peer={}", sess.id
                );
                service.peers.disconnect_id(sess.id);
                service.peers.unregister(sess.id);
                return;
            }
            if let Some(mp) = service.hub.mempool() {
                sess.set_inv_gen_floor(mp.next_accept_gen());
            }
            let id = sess.id;
            let meta = FollowSessionMeta {
                peer: Some(peer_hint),
                live: None,
                session: Some(sess),
                tip_at_handshake,
            };
            let _ =
                peer_session_with(reader, writer, service.magic, service.hub, tip_rx, meta).await;
            service.peers.unregister(id);
        });
        push_session_task(&self.session_tasks, task);
    }
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
#[doc(hidden)]
pub fn spawn_inbound_accept(
    listener: TcpListener,
    local_addr: SocketAddr,
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    user_agent: String,
    magic: Magic,
    max_inbound: usize,
    inbound_sem: Arc<tokio::sync::Semaphore>,
    shutdown: Arc<AtomicBool>,
    session_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> JoinHandle<()> {
    let service = InboundService {
        hub,
        peers,
        user_agent,
        magic,
        max_inbound,
        inbound_sem,
        shutdown,
        session_tasks,
    };
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            () = service.peers.wait_inbound_open() => {}
        }
        loop {
            if service.shutdown.load(Ordering::SeqCst) {
                break;
            }
            let accept = tokio::select! {
                biased;
                _ = stop.changed() => break,
                accept = listener.accept() => accept,
            };
            match accept {
                Ok((stream, peer_addr)) => {
                    let peer_addr = crate::peers::canonical_bind(peer_addr);
                    let endpoint = PeerEndpoint {
                        addr: peer_addr,
                        net: crate::NetAddr::from_socket(peer_addr),
                        addrbind: crate::NetAddr::from_socket(local_addr),
                    };
                    service.admit(stream, endpoint).await;
                }
                Err(error) => {
                    if accept_error_ends_listen(&error) {
                        rbitcoin_log::warn!("p2p: accept ended: {error}");
                        break;
                    }
                    rbitcoin_log::warn!("p2p: accept retry: {error}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    })
}

#[doc(hidden)]
pub fn default_user_agent() -> String {
    rbitcoin_primitives::rbitcoin_subversion(env!("CARGO_PKG_VERSION"), &[] as &[&str])
        .unwrap_or_else(|_| format!("/rbitcoin:{}/", env!("CARGO_PKG_VERSION")))
}

#[doc(hidden)]
pub struct PreparedOutbound {
    pub peer_hint: SocketAddr,
    pub magic: Magic,
    pub hub: Arc<ChainHub>,
    pub peers: Arc<PeerHub>,
    pub follow_live: Arc<AtomicUsize>,
    pub reader: V2Reader,
    pub writer: V2Writer,
    pub session: Option<crate::i2p_sam::I2pSession>,
    pub sess: Arc<LivePeer>,
    pub id: u64,
    /// Tip before the outbound handshake. A block mined while dialing is
    /// not in the receiver `run_prepared_outbound` subscribes afterwards.
    pub tip_at_handshake: Option<bitcoin::BlockHash>,
}

/// A transient accept error should not stop the listen loop.
///
/// A reset peer, a signal, and a full socket table clear once a descriptor
/// or buffer frees. A closed listener does not.
#[doc(hidden)]
pub fn accept_error_ends_listen(err: &std::io::Error) -> bool {
    if matches!(
        err.kind(),
        std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::Interrupted
    ) {
        return false;
    }
    // ENFILE/EMFILE, EPERM, ENOMEM, ENOBUFS, and the Windows socket-table
    // and buffer errors. A bad listener fd is not in this set.
    !matches!(
        err.raw_os_error(),
        Some(1 | 12 | 23 | 24 | 105 | 10024 | 10050 | 10055)
    )
}

/// How often a down `--connect` / `addnode` target is tried again.
pub const REDIAL_INTERVAL: Duration = Duration::from_secs(2);
/// What the suite passes to [`P2PNode::start`] so a test that waits on the
/// tick stays at the old debug cadence. The node binary passes
/// [`REDIAL_INTERVAL`].
#[doc(hidden)]
pub const REDIAL_INTERVAL_TEST: Duration = Duration::from_millis(250);

/// Bound on the TCP / SOCKS / SAM connect of an outbound dial, the same 8 s
/// as the IBD and tip-follow dials ([`crate::socks::Dialer::connect_timeout`]
/// gives SOCKS and I2P longer). Without it a proxy that accepts and never answers holds the
/// dial, and its [`crate::peers::DialInFlight`] mark, for good, so the
/// redial pass would never try that target again. Debug builds keep 8 s.
/// The short redial interval is separate.
#[doc(hidden)]
pub const OUTBOUND_CONNECT_TIMEOUT: Duration = Duration::from_secs(8);

struct ProvisionalOutbound<'a> {
    peers: &'a PeerHub,
    peer: Option<&'a LivePeer>,
}

impl ProvisionalOutbound<'_> {
    fn hand_over(mut self) {
        self.peer = None;
    }
}

impl Drop for ProvisionalOutbound<'_> {
    fn drop(&mut self) {
        if let Some(peer) = self.peer {
            peer.wake_for_disconnect();
            self.peers.unregister(peer.id);
        }
    }
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub async fn prepare_outbound_session(
    peer: DialTarget,
    in_flight: Option<crate::peers::DialInFlight>,
    magic: Magic,
    local: SocketAddr,
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    user_agent: String,
    follow_live: Arc<AtomicUsize>,
    typ: PeerConnType,
    dialer: crate::socks::Dialer,
) -> Result<PreparedOutbound, NetError> {
    if !peer.has_key() {
        return Err(NetError::Protocol("too many distinct proxied host names"));
    }
    let tip_at_handshake = hub.tip_hash();
    hub.clock.note_connection_attempt();
    rbitcoin_log::debug!(P2p, "{}", crate::peers::trying_connection_log(typ, &peer));
    // Until this returns, the redial pass and `addnode` treat `peer` as
    // already dialling. A queued dial was counted when it was queued.
    let _dialing = in_flight.unwrap_or_else(|| peers.dial_in_flight(&peer));
    let peer_net = peer.net_addr();
    if peers.net_discouraged(peer_net) {
        return Err(NetError::Protocol("discouraged"));
    }
    if peers.net_banned(peer_net) {
        return Err(NetError::Protocol("banned"));
    }
    let connect = async {
        match &peer {
            DialTarget::Socket(_) => dialer.connect_net(peer_net).await,
            DialTarget::Domain { host, port } => dialer.connect_domain(host, *port).await,
        }
    };
    let connection = tokio::time::timeout(
        dialer.connect_timeout(peer_net, OUTBOUND_CONNECT_TIMEOUT),
        connect,
    )
    .await
    .map_err(|_| NetError::Timeout)??;
    // A hostname dial keys the session on its name, which no IP ban
    // matches. When the node resolved the name itself, the connected
    // address is the endpoint: a manual ban on it refuses the dial
    // here, before any handshake traffic, and the address is carried
    // into the session so a later ban matches it too. Resolution is
    // local not only for a direct dialer: a proxy dialer with no
    // clearnet proxy (a Tor-only setup) also resolves and connects
    // itself. Through a real proxy the name is resolved there and the
    // stream's address is the proxy's, so nothing is carried or
    // checked; overlay names are resolved by their proxy as well.
    let resolved = match &peer {
        DialTarget::Domain { host, .. }
            if !host.ends_with(".onion")
                && !host.ends_with(".b32.i2p")
                && dialer.proxy_for(crate::OnlyNet::Ipv4).is_none() =>
        {
            connection.stream.peer_addr().ok()
        }
        _ => None,
    };
    if let Some(addr) = resolved {
        if peers.ip_banned(addr.ip()) {
            return Err(NetError::Protocol("banned"));
        }
    }
    let peer_hint = peer.version_socket();
    let bind = connection.local;
    let session = connection.session;
    let stream = connection.stream;
    let height = hub.tip_height().map(|h| h as i32).unwrap_or(0);
    // Core adds CNode before VERSION. Provisional row so getpeerinfo is non-empty
    // during handshake (p2p_handshake self-connect wait_until + assert_debug_log).
    let endpoint = PeerEndpoint {
        addr: resolved.unwrap_or(peer_hint),
        net: peer_net,
        addrbind: bind,
    };
    let socket = stream.into_std()?;
    socket.set_nonblocking(true)?;
    let tcp_shutdown = socket.try_clone()?;
    let stream = tokio::net::TcpStream::from_std(socket)?;
    let provisional = peers.register_connecting_endpoint(endpoint.clone(), false, typ);
    let registration = ProvisionalOutbound {
        peers: &peers,
        peer: Some(&provisional),
    };
    provisional.attach_tcp_shutdown(tcp_shutdown);
    let (ver, reader, writer, counters, tcp_shutdown) = connect_and_handshake_timed(
        HANDSHAKE_TIMEOUT,
        stream,
        magic,
        local,
        peer_hint,
        height,
        false,
        &user_agent,
        HandshakePolicy {
            hub: Some(hub.as_ref()),
            peers: Some(peers.as_ref()),
            session: Some(provisional.as_ref()),
            conn_type: typ,
        },
        provisional.open_socket(),
    )
    .await?;
    // A ban added while this dial was connecting or handshaking must
    // not leave a live session behind: publication checks the ban
    // list under the ban lock and refuses a banned endpoint. The
    // registration guard unregisters the provisional row on the way
    // out.
    let Some(sess) = peers.register_handshaken_net(&provisional, endpoint, &ver, typ, counters)
    else {
        return Err(NetError::Protocol("banned"));
    };
    sess.attach_tcp_shutdown(tcp_shutdown);
    if let Some(mp) = hub.mempool() {
        sess.set_inv_gen_floor(mp.next_accept_gen());
    }
    let id = sess.id;
    follow_live.fetch_add(1, Ordering::SeqCst);
    registration.hand_over();
    Ok(PreparedOutbound {
        peer_hint,
        magic,
        hub,
        peers,
        follow_live,
        reader,
        writer,
        session,
        sess,
        id,
        tip_at_handshake,
    })
}

pub async fn run_prepared_outbound(prepared: PreparedOutbound) -> Result<(), NetError> {
    let _sam_session = prepared.session;
    let tip_rx = prepared.hub.subscribe_tips();
    let meta = FollowSessionMeta {
        peer: Some(prepared.peer_hint),
        live: Some(prepared.follow_live),
        session: Some(prepared.sess),
        tip_at_handshake: prepared.tip_at_handshake,
    };
    let out = peer_session_with(
        prepared.reader.into(),
        prepared.writer.into(),
        prepared.magic,
        prepared.hub,
        tip_rx,
        meta,
    )
    .await;
    prepared.peers.unregister(prepared.id);
    out
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
pub async fn run_outbound_session(
    peer: DialTarget,
    in_flight: Option<crate::peers::DialInFlight>,
    magic: Magic,
    local: SocketAddr,
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    user_agent: String,
    follow_live: Arc<AtomicUsize>,
    typ: PeerConnType,
    dialer: crate::socks::Dialer,
) -> Result<(), NetError> {
    if typ == PeerConnType::Feeler {
        let peer_addr = match peer {
            DialTarget::Socket(addr) => addr,
            DialTarget::Domain { .. } => {
                return Err(NetError::Encode("feeler requires ip:port target".into()))
            }
        };
        let peer_net = crate::NetAddr::Ip(peer_addr);
        if peers.net_discouraged(peer_net) {
            return Err(NetError::Protocol("discouraged"));
        }
        if peers.net_banned(peer_net) {
            return Err(NetError::Protocol("banned"));
        }
        let connection = dialer.connect_net(peer_net).await?;
        let _sam_session = connection.session;
        let stream = connection.stream;
        // A ban can land while the connect is pending: re-check before
        // the handshake, the same publication rule the full session
        // path applies after its handshake.
        if peers.net_banned(peer_net) {
            return Err(NetError::Protocol("banned"));
        }
        let height = hub.tip_height().map(|h| h as i32).unwrap_or(0);
        return crate::peer::run_feeler(
            stream,
            magic,
            local,
            peer_addr,
            height,
            &user_agent,
            peers.as_ref(),
        )
        .await;
    }
    let prepared = prepare_outbound_session(
        peer,
        in_flight,
        magic,
        local,
        hub,
        peers,
        user_agent,
        follow_live,
        typ,
        dialer,
    )
    .await?;
    run_prepared_outbound(prepared).await
}

/// Resolve P2P message magic, including BIP325 custom-Signet derivation.
pub fn magic_for_params(params: &ChainParams) -> Magic {
    if params.testnet5 {
        return Magic::from_bytes(*b"FIVE");
    }
    match params.signet_challenge.as_ref() {
        Some(challenge) => Magic::from_bytes(signet_magic(challenge.as_script())),
        None => Magic::from(params.network),
    }
}
