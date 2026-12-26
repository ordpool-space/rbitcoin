//! Live P2P session table for RPC (`getpeerinfo` / `addnode` / `disconnectnode`).

use crate::error::NetError;
use crate::net_totals::{CountersHandle, NetBytes, NetTotals, SocketCounters};
use crate::netaddr::ExternalEndpoint;
use crate::send_queue::{PeerOutRx, PeerOutTx, SendQueue};
use bitcoin::hashes::Hash as _;
use bitcoin::p2p::address::{AddrV2Message, Address};
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use bitcoin::p2p::message_network::VersionMessage;
use bitcoin::p2p::ServiceFlags;
use bitcoin::{BlockHash, Txid, Wtxid};
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use tokio::sync::{mpsc, watch, Notify};

/// Per-peer outbound queue cap (a few megabytes). Not a configuration knob.
///
/// Core's `-maxsendbuffer` is the same idea. One reply may land past the cap;
/// the next inbound request from that peer waits until the writer drains.
pub const PEER_SEND_BUDGET: usize = 4 * 1024 * 1024;

/// Core `HEADERS_RESPONSE_TIME`: after this long without a reply, a new
/// getheaders may go out to the same peer.
pub const HEADERS_RESPONSE_TIME_SECS: u64 = 120;

/// Queued-byte estimate. Headers are 81 wire bytes, inv-like rows are 36,
/// legacy addr rows are 30. Filter replies and compact blocks are counted
/// from the fields they already hold. Encoded block bodies use their buffer.
/// A kind whose payload never changes size is charged 64.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn outbound_msg_bytes(msg: &NetworkMessage) -> usize {
    match msg {
        NetworkMessage::Headers(h) => h.len().saturating_mul(81),
        NetworkMessage::Inv(v) | NetworkMessage::NotFound(v) | NetworkMessage::GetData(v) => {
            v.len().saturating_mul(36)
        }
        NetworkMessage::Tx(tx) => tx.total_size(),
        NetworkMessage::Block(b) => b.total_size(),
        NetworkMessage::BlockTxn(bt) => {
            // BlockTransactions: hash, compact count, then each transaction.
            let txs = &bt.transactions.transactions;
            32 + varint_len(txs.len()) + txs.iter().map(|tx| tx.total_size()).sum::<usize>()
        }
        NetworkMessage::Addr(a) => a.len().saturating_mul(30),
        NetworkMessage::AddrV2(a) => a.len().saturating_mul(61),
        NetworkMessage::CFilter(m) => 1 + 32 + varint_len(m.filter.len()) + m.filter.len(),
        NetworkMessage::CFHeaders(m) => 1 + 32 + 32 + hash_vec_len(m.filter_hashes.len()),
        NetworkMessage::CFCheckpt(m) => 1 + 32 + hash_vec_len(m.filter_headers.len()),
        NetworkMessage::CmpctBlock(m) => compact_block_len(&m.compact_block),
        NetworkMessage::Version(m) => encoded_len(m),
        NetworkMessage::GetBlocks(m) => encoded_len(m),
        NetworkMessage::GetHeaders(m) => encoded_len(m),
        NetworkMessage::GetBlockTxn(m) => encoded_len(m),
        NetworkMessage::MerkleBlock(m) => encoded_len(m),
        NetworkMessage::FilterLoad(m) => encoded_len(m),
        NetworkMessage::FilterAdd(m) => encoded_len(m),
        NetworkMessage::Reject(m) => encoded_len(m),
        NetworkMessage::Alert(bytes) => varint_len(bytes.len()) + bytes.len(),
        NetworkMessage::Unknown { payload, .. } => payload.len(),
        NetworkMessage::Verack
        | NetworkMessage::MemPool
        | NetworkMessage::SendHeaders
        | NetworkMessage::GetAddr
        | NetworkMessage::Ping(_)
        | NetworkMessage::Pong(_)
        | NetworkMessage::FilterClear
        | NetworkMessage::GetCFilters(_)
        | NetworkMessage::GetCFHeaders(_)
        | NetworkMessage::GetCFCheckpt(_)
        | NetworkMessage::SendCmpct(_)
        | NetworkMessage::FeeFilter(_)
        | NetworkMessage::WtxidRelay
        | NetworkMessage::SendAddrV2 => 64,
    }
}

fn encoded_len(msg: &impl bitcoin::consensus::Encodable) -> usize {
    msg.consensus_encode(&mut bitcoin::io::sink())
        .unwrap_or(usize::MAX)
}

fn varint_len(n: usize) -> usize {
    bitcoin::consensus::encode::VarInt(n as u64).size()
}

fn hash_vec_len(n: usize) -> usize {
    varint_len(n) + n.saturating_mul(32)
}

fn compact_block_len(block: &bitcoin::bip152::HeaderAndShortIds) -> usize {
    // Header, nonce, short ids (6 bytes), then each prefilled index and tx.
    80 + 8
        + varint_len(block.short_ids.len())
        + block.short_ids.len().saturating_mul(6)
        + varint_len(block.prefilled_txs.len())
        + block
            .prefilled_txs
            .iter()
            .map(|pre| varint_len(usize::from(pre.idx)) + pre.tx.total_size())
            .sum::<usize>()
}

pub fn outbound_queued_bytes(out: &PeerOut) -> usize {
    match out {
        PeerOut::Msg(m) | PeerOut::Served(m) => outbound_msg_bytes(m),
        PeerOut::Encoded(b) => b.len(),
    }
}

/// `getblockfrompeer` asks one session holds before its heartbeat drains them.
pub const MAX_BLOCK_FETCHES: usize = 16;

/// Moved-ask marks one session keeps. A reply for the hash, or this session
/// asking for it again, spends a mark; this is only a bound. A mark lost to
/// the clear leaves the hash in flight here until the body or the stall
/// timeout settles it, and a late reply is then unrequested.
const MAX_MOVED_BLOCK_ASKS: usize = 1024;

/// Operator asks queued for a session's heartbeat, and the asks another
/// session moved off it. One lock orders a takeover against a catch-up
/// requeue.
#[derive(Default)]
struct BlockFetchState {
    queue: Vec<BlockHash>,
    moved: HashSet<BlockHash>,
}

/// Why [`PeerHub::fetch_block_from`] did not queue a block ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchBlockError {
    /// No live, handshaken session with that id.
    NoPeer,
    /// The peer did not signal `NODE_WITNESS`.
    PreSegwit,
    /// The session has no writer yet, or has lost it.
    NotFullyConnected,
    /// [`MAX_BLOCK_FETCHES`] asks already wait on this session.
    QueueFull,
}

impl FetchBlockError {
    /// Core's `getblockfrompeer` message for this case.
    pub fn message(self) -> &'static str {
        match self {
            FetchBlockError::NoPeer => "Peer does not exist",
            FetchBlockError::PreSegwit => "Pre-SegWit peer",
            FetchBlockError::NotFullyConnected => "Peer not fully connected",
            FetchBlockError::QueueFull => "Too many block requests queued for this peer",
        }
    }
}

/// Session writer payload: application messages or pre-encoded v2 block bytes.
#[derive(Debug)]
pub enum PeerOut {
    Msg(NetworkMessage),
    /// A getdata block, pre-encoded. Holds one serve slot.
    Encoded(Vec<u8>),
    /// A getdata `block` or `cmpctblock`. Holds one serve slot.
    Served(NetworkMessage),
}

impl From<NetworkMessage> for PeerOut {
    fn from(msg: NetworkMessage) -> Self {
        PeerOut::Msg(msg)
    }
}

impl PeerOut {
    /// A getdata body or a `getblocktxn` reply (`blocktxn` or the deep
    /// full block) that holds one [`LivePeer::serve_inflight`] slot until
    /// the writer is done with it. A compact tip announce is a
    /// [`PeerOut::Msg`] and holds none.
    pub fn holds_serve_slot(&self) -> bool {
        matches!(self, PeerOut::Encoded(_) | PeerOut::Served(_))
    }

    #[cfg(debug_assertions)]
    pub fn expect_msg(self) -> NetworkMessage {
        match self {
            PeerOut::Msg(m) | PeerOut::Served(m) => m,
            PeerOut::Encoded(_) => panic!("expected application message, got encoded block"),
        }
    }
}

/// One peer's tx-INV state (`LivePeer::tx_inv`). The lock is a leaf: no
/// mempool, hub, `live`, or writer call runs while it is held.
struct TxInvState {
    /// The hash each tx INV to this peer carried: wtxid after `wtxidrelay`,
    /// else txid, as Core keys `m_tx_inventory_known_filter`. GetData for a
    /// live mempool tx is answered only if announced here or the tx is
    /// reorg-servable.
    announced: CappedSet<[u8; 32]>,
    /// Mempool sequence at last tx INV (starts at 1).
    last_inv_sequence: u64,
    /// Queued tx INV hashes not yet sent.
    inv_to_send: u32,
    /// Last global INV release this session read.
    released_seen: u64,
}

impl TxInvState {
    fn new() -> Self {
        Self {
            announced: CappedSet::new(),
            last_inv_sequence: 1,
            inv_to_send: 0,
            released_seen: 0,
        }
    }
}

fn tx_inv_hash(inv: &Inventory) -> Option<[u8; 32]> {
    match inv {
        Inventory::WTx(wtxid) => Some(wtxid.to_byte_array()),
        Inventory::Transaction(txid) | Inventory::WitnessTransaction(txid) => {
            Some(txid.to_byte_array())
        }
        _ => None,
    }
}

/// Insertion-order set that drops the oldest key at `cap` (INV / origin skip).
/// Re-insert of a live key is a no-op; it does not refresh FIFO position.
#[derive(Debug)]
pub struct CappedSet<T> {
    pub set: HashSet<T>,
    pub fifo: VecDeque<T>,
}

impl<T> Default for CappedSet<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> CappedSet<T> {
    pub fn new() -> Self {
        Self {
            set: HashSet::new(),
            fifo: VecDeque::new(),
        }
    }

    pub fn contains(&self, item: &T) -> bool
    where
        T: Eq + Hash,
    {
        self.set.contains(item)
    }

    pub fn contains_key(&self, item: &T) -> bool
    where
        T: Eq + Hash,
    {
        self.contains(item)
    }

    #[cfg(debug_assertions)]
    pub fn len(&self) -> usize {
        self.set.len()
    }

    #[cfg(debug_assertions)]
    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    pub fn insert(&mut self, item: T, cap: usize)
    where
        T: Eq + Hash + Copy,
    {
        if cap == 0 || self.set.contains(&item) {
            return;
        }
        if self.set.len() >= cap {
            if let Some(old) = self.fifo.pop_front() {
                self.set.remove(&old);
            }
        }
        self.set.insert(item);
        self.fifo.push_back(item);
    }
}

/// How we classified the session (`getpeerinfo.connection_type`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerConnType {
    Inbound,
    OutboundFullRelay,
    /// Operator addnode / connect (`connection_type` = `manual`).
    Manual,
    BlockRelay,
    AddrFetch,
    Feeler,
    /// Isolated local-tx broadcast. Never in the peer table, and not an
    /// `addconnection` type (Core's is not either).
    PrivateBroadcast,
}

impl PeerConnType {
    /// Core applies `out` grants to manual connections only: the operator
    /// chose that peer, and the address book chose every other outbound.
    pub fn takes_net_permissions(self) -> bool {
        matches!(self, Self::Inbound | Self::Manual)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inbound => "inbound",
            Self::OutboundFullRelay => "outbound-full-relay",
            Self::Manual => "manual",
            Self::BlockRelay => "block-relay-only",
            Self::AddrFetch => "addr-fetch",
            Self::Feeler => "feeler",
            Self::PrivateBroadcast => "private-broadcast",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "inbound" => Ok(Self::Inbound),
            "outbound-full-relay" => Ok(Self::OutboundFullRelay),
            "manual" => Ok(Self::Manual),
            "block-relay-only" => Ok(Self::BlockRelay),
            "addr-fetch" => Ok(Self::AddrFetch),
            "feeler" => Ok(Self::Feeler),
            other => Err(format!("unknown connection type {other}")),
        }
    }
}

pub fn trying_connection_log(typ: PeerConnType, addr: impl std::fmt::Display) -> String {
    format!("trying connection ({}) to {addr}", typ.as_str())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DialTarget {
    Socket(SocketAddr),
    Domain { host: String, port: u16 },
}

impl DialTarget {
    pub fn from_net(addr: crate::NetAddr) -> Self {
        match addr {
            crate::NetAddr::Ip(s) => Self::Socket(s),
            crate::NetAddr::Cjdns { ip, port } => Self::Socket(SocketAddr::from((ip, port))),
            crate::NetAddr::Name { id, port } => Self::Domain {
                host: id.host(),
                port,
            },
            other => Self::Domain {
                host: other.host_str(),
                port: other.port(),
            },
        }
    }

    /// VERSION v1 `Address` field. Overlay Domain has no SocketAddr; Core uses 0.0.0.0.
    pub fn version_socket(&self) -> SocketAddr {
        match self {
            Self::Socket(addr) => *addr,
            Self::Domain { port, .. } => SocketAddr::from(([0, 0, 0, 0], *port)),
        }
    }

    pub fn peer_hint(&self) -> SocketAddr {
        self.version_socket()
    }

    /// Whether the target has a key of its own. False for a name once the
    /// interner is full: such a dial is refused, never keyed `0.0.0.0:port`,
    /// where it would share a key with every other overflow name.
    pub fn has_key(&self) -> bool {
        match self {
            Self::Socket(_) => true,
            Self::Domain { host, port } => {
                format!("{host}:{port}").parse::<crate::NetAddr>().is_ok()
                    || crate::NetAddr::name(host, *port).is_some()
            }
        }
    }

    /// An overlay host is its own `NetAddr`. A DNS name has no address until
    /// the proxy resolves it, so the name is its key. Callers refuse a target
    /// without [`Self::has_key`] first; the `0.0.0.0:port` fallback only keeps
    /// this total.
    pub fn net_addr(&self) -> crate::NetAddr {
        match self {
            Self::Socket(addr) => crate::NetAddr::from_socket(*addr),
            Self::Domain { host, port } => format!("{host}:{port}")
                .parse()
                .ok()
                .or_else(|| crate::NetAddr::name(host, *port))
                .unwrap_or_else(|| crate::NetAddr::from_socket(self.version_socket())),
        }
    }
}

/// The refusal for a name past the interner cap.
#[doc(hidden)]
pub const NO_NAME_KEY: &str =
    "too many distinct proxied host names this run; restart the node to dial a new one";

impl DialTarget {
    /// [`Self::net_addr`] without interning: `None` for a name nobody added,
    /// which can be neither live nor removable.
    fn known_net_addr(&self) -> Option<crate::NetAddr> {
        match self {
            Self::Socket(addr) => Some(crate::NetAddr::from_socket(*addr)),
            Self::Domain { host, port } => format!("{host}:{port}")
                .parse()
                .ok()
                .or_else(|| crate::NetAddr::known_name(host, *port)),
        }
    }
}

impl std::fmt::Display for DialTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Socket(addr) => write!(f, "{addr}"),
            Self::Domain { host, port } => write!(f, "{host}:{port}"),
        }
    }
}

/// One in-flight dial of `net`. `n` stacks only when [`PeerHub::dial_in_flight`]
/// is taken again for the same target; [`PeerHub::claim_dial`] refuses that.
#[derive(Clone, Copy, Debug)]
pub struct InFlightCount {
    pub n: usize,
    pub net: crate::NetAddr,
}

/// An outbound dial counted in [`PeerHub::dial_in_flight`]; dropping it
/// ends the count.
#[derive(Debug)]
pub struct DialInFlight {
    pub counts: Arc<Mutex<HashMap<String, InFlightCount>>>,
    pub key: String,
}

impl Drop for DialInFlight {
    fn drop(&mut self) {
        let mut g = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.get_mut(&self.key) {
            slot.n -= 1;
            if slot.n == 0 {
                g.remove(&self.key);
            }
        }
    }
}

/// Request that the node dial `addr` as `typ`.
#[derive(Debug)]
pub struct DialRequest {
    pub target: DialTarget,
    pub typ: PeerConnType,
    /// Counts the dial from the moment it is queued, so a redial or
    /// `addnode` that runs before the dial task picks it up sees it. `None`
    /// for a feeler, which registers no session and is never counted.
    pub in_flight: Option<DialInFlight>,
}

/// [`PeerHub`] with a dial channel already attached.
pub struct DialReady<'a> {
    hub: &'a PeerHub,
    tx: mpsc::UnboundedSender<DialRequest>,
}

impl DialReady<'_> {
    pub fn addnode_host(&self, node: &str, cmd: &str, default_port: u16) -> Result<(), String> {
        self.hub
            .addnode_host_ready(&self.tx, node, cmd, default_port)
    }
}

#[derive(Clone, Debug)]
pub struct PeerEndpoint {
    pub addr: SocketAddr,
    pub net: crate::NetAddr,
    pub addrbind: crate::NetAddr,
}

/// Queued `sendcmpct` to write on the next heartbeat (`AtomicU8` payload).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PendingSendCmpct {
    None = 0,
    Lb = 1,
    Hb = 2,
}

impl PendingSendCmpct {
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Lb,
            2 => Self::Hb,
            _ => Self::None,
        }
    }
}

/// The one pong a peer is owed. The reader stores the latest ping nonce
/// and claims the slot; the writer sends the nonce and clears the claim.
/// Zero is a real nonce.
///
/// Every access to the claim and the nonce is SeqCst. The reader stores
/// then claims, the writer clears then loads: with release/acquire each
/// side can miss the other's store (x86 keeps the clear in the store buffer
/// past the load), and a ping that lands during the write is never
/// answered. Both the session writer and IBD use this one type.
#[derive(Debug, Default)]
pub struct PongSlot {
    nonce: AtomicU64,
    pending: AtomicBool,
}

impl PongSlot {
    pub const fn new() -> Self {
        Self {
            nonce: AtomicU64::new(0),
            pending: AtomicBool::new(false),
        }
    }

    pub fn store_nonce(&self, n: u64) {
        self.nonce.store(n, Ordering::SeqCst);
    }

    /// `true` when the caller should queue the one pong.
    pub fn claim(&self) -> bool {
        self.pending
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Store `n`, then claim. `true` when the caller should queue the pong.
    pub fn note(&self, n: u64) -> bool {
        self.store_nonce(n);
        self.claim()
    }

    pub fn nonce(&self) -> u64 {
        self.nonce.load(Ordering::SeqCst)
    }

    /// The nonce to write while the slot is claimed, else `idle`.
    pub fn claimed_nonce_or(&self, idle: u64) -> u64 {
        if self.pending.load(Ordering::SeqCst) {
            self.nonce()
        } else {
            idle
        }
    }

    /// Clear the claim after `written` went out. A ping that landed during
    /// the write is claimed again and its nonce returned.
    pub fn finish(&self, written: u64) -> Option<u64> {
        self.pending.store(false, Ordering::SeqCst);
        let now = self.nonce();
        if now != written && self.claim() {
            Some(now)
        } else {
            None
        }
    }
}

/// One live session (RPC snapshot + disconnect flag + byte counters).
pub struct LivePeer {
    pub id: u64,
    pub addr: SocketAddr,
    pub net: crate::NetAddr,
    pub addrbind: crate::NetAddr,
    pub subver: String,
    pub inbound: bool,
    pub services: u64,
    pub startingheight: i32,
    pub conn_type: PeerConnType,
    /// Their `version.relay`. False or `block-relay-only` → `relaytxes=false`.
    pub relay: bool,
    pub stop: AtomicBool,
    /// This session's writer channel accounting. Every channel
    /// [`Self::open_out`] hands out charges it.
    send_queue: Arc<SendQueue>,
    /// Times [`Self::wait_send_budget`] armed that wait. The wait, not the contract.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    send_budget_parks: AtomicUsize,
    /// Inbound `getaddr` is answered once per connection.
    pub getaddr_answered: AtomicBool,
    /// We sent `sendcmpct(1)`: this peer should announce compact blocks to us.
    pub hb_to: AtomicBool,
    /// They sent `sendcmpct(1)`: we announce compact blocks to this peer.
    pub hb_from: AtomicBool,
    /// Session should send `sendcmpct` (`PendingSendCmpct` as u8).
    pub pending_sendcmpct: std::sync::atomic::AtomicU8,
    /// Last header or compact block we announced to this peer.
    /// An `inv` does not set this. The peer does not have that header yet.
    pub best_header_sent: Mutex<Option<BlockHash>>,
    /// Last tip we offered this peer, or a handshake tip we already considered.
    /// An inv sets this and does not set [`Self::best_header_sent`]. A
    /// getheaders reply that ends on our tip, or on a block on the way to
    /// that tip, sets this too, unless this is already a newer block still
    /// on the way to the tip. The 200ms reorg hold and a second flush of
    /// the same tip both read it.
    last_tip_offered: Mutex<Option<BlockHash>>,
    /// Best connected block this peer advertised.
    pub best_known: Mutex<Option<BlockHash>>,
    /// Chain work of [`Self::best_known`] when that hash was stored.
    /// Kept after the header leaves the pending map and is not on our tip.
    best_known_work: Mutex<Option<bitcoin::Work>>,
    /// Block hashes this peer just sent us — do not announce them back.
    pub recently_from: Mutex<HashSet<BlockHash>>,
    /// We already sent inv-triggered getheaders this session (before sync).
    pub inv_asked_headers: AtomicBool,
    /// This session is the headers-sync peer (or one of them after catch-up).
    pub sync_started: AtomicBool,
    /// Unix seconds when initial headers sync times out (`0` = none).
    pub headers_sync_timeout: AtomicU64,
    /// Hub-clock seconds our last marked getheaders went out (`0` = none
    /// in flight). Core `m_last_getheaders_timestamp`.
    pub getheaders_sent_at: AtomicU64,
    /// Tx-INV bookkeeping. The session, `flush_tx_invs` (RPC, admit, and
    /// other sessions), and `force_announce_txid` (RPC or a forcerelay
    /// peer's session) all update it, so each transition runs under this
    /// one lock.
    tx_inv: Mutex<TxInvState>,
    /// Compact fill slots taken by this session (hub-global `cmpct_fills`).
    pub taken_cmpct: Mutex<Vec<BlockHash>>,
    /// Outstanding ping nonce (`0` = none).
    pub ping_nonce_sent: AtomicU64,
    /// When the last ping was sent, or `0` if never.
    pub ping_start_secs: AtomicU64,
    /// RPC `ping` queued a probe.
    pub ping_queued: AtomicBool,
    /// The one pong this session owes.
    pub pong: PongSlot,
    pub pingtime: Mutex<Option<f64>>,
    pub minping: Mutex<Option<f64>>,
    pub owner: std::sync::Weak<PeerHub>,
    mock_now: Arc<AtomicU64>,
    net_totals: Arc<NetTotals>,
    pub recv: Mutex<HashMap<String, u64>>,
    pub sent: Mutex<HashMap<String, u64>>,
    pub last_block: AtomicU64,
    pub last_transaction: AtomicU64,
    /// Unix seconds when this peer last first announced a block unknown to us.
    pub last_block_announcement: AtomicU64,
    pub minfeefilter_sat_kvb: AtomicU64,
    /// Last BIP133 feefilter we sent (`-1` = none yet).
    pub sent_feefilter_sat_kvb: AtomicI64,
    /// BIP35 `mempool` sent on this session and the backlog of its reply.
    pub mempool_sync: crate::mempool_sync::PeerMempoolSync,
    /// Shared with the TCP reader so split-header bytes count (`p2p_invalid_messages`).
    socket_counters: Mutex<Option<Arc<SocketCounters>>>,
    /// Compact hashes whose first `blocktxn` reconstruct already failed.
    pub failed_cmpct: Mutex<HashSet<BlockHash>>,
    /// Heights of blocks we have requested from this peer and not yet received
    /// (`getpeerinfo.inflight`).
    pub inflight: Mutex<Vec<u32>>,
    pub block_download: Mutex<BlockDownload>,
    /// Session writer. RPC/accept flushes tx INVs onto this (`p2p_blocksonly`).
    pub out_tx: Mutex<Option<PeerOutTx>>,
    /// Addresses this peer may still send us (Core `m_addr_token_bucket`).
    pub addr_bucket: Mutex<crate::peer::AddrTokenBucket>,
    /// `getpeerinfo.addr_processed` / `addr_rate_limited`.
    pub addr_processed: AtomicU64,
    pub addr_rate_limited: AtomicU64,
    /// An inbound peer has sent `addr`, `addrv2`, or `getaddr`.
    addr_relay_asked: AtomicBool,
    /// Ids ([`PeerHub::addr_relay_id`]) of the addresses this peer sent us or
    /// was sent (Core `m_addr_known`).
    addr_known: Mutex<CappedSet<u64>>,
    /// Unix seconds when this session was registered.
    pub connected_at: AtomicU64,
    /// Unix seconds the connection was created (Core `m_connected`). The
    /// post-VERSION row carries the connecting row's value.
    pub conntime: AtomicU64,
    /// Netgroup fixed at accept. Inbound eviction compares this integer
    /// and does not read asmap.
    pub netgroup: u64,
    /// Skip INV for mempool txs with `accept_gen < floor` (post-verack privacy).
    pub inv_gen_floor: AtomicU64,
    /// Writer-task abort — FIN via dropping the write half.
    pub writer_abort: Mutex<Option<tokio::task::AbortHandle>>,
    /// Cloned std TCP fd for `Shutdown::Both` on `disconnectnode` so the far
    /// side sees EOF even if our session task is mid-frame.
    pub tcp_shutdown: Mutex<Option<std::net::TcpStream>>,
    /// VERSION+VERACK finished. Connecting rows stay false (`p2p_timeouts`).
    pub handshake_complete: AtomicBool,
    /// The VERSION offered every service this node wanted for its tip then
    /// (Core `m_has_all_wanted_services`). Inbound eviction reads it.
    pub wanted_services: AtomicBool,
    /// BIP324 transport finished. False while EARLY_KEY_RESPONSE / garbage.
    pub v2_transport_ready: AtomicBool,
    /// Block hashes this session already asked other high-bandwidth peers to send.
    hb_body_fanned: Mutex<HashSet<BlockHash>>,
    /// Operator block asks queued for this session's heartbeat, and the
    /// marks of asks another session moved off it. One lock keeps a takeover
    /// from leaving a stale requeue behind, and a requeue from reclaiming an
    /// ask the other session already owns.
    block_fetches: Mutex<BlockFetchState>,
    /// A tip-follow session task runs for this peer, so its heartbeat drains
    /// `block_fetches`. Catch-up engine sessions never set it.
    tip_follow: AtomicBool,
    /// Plain v1 framing on a `v1@` wallet-sync listener.
    pub v1_transport: AtomicBool,
    /// Peer sent BIP155 `sendaddrv2` (use `addrv2` for self-announce / GETADDR).
    pub wants_addrv2: AtomicBool,
    /// Peer sent BIP339 `wtxidrelay` (handshake, before VERACK).
    pub wtxid_relay: AtomicBool,
    /// Payload length of the VERSION the handshake read, for the row that
    /// replaces this one.
    version_payload_len: AtomicUsize,
    /// Next self-announce unix seconds (`0` = never sent).
    pub next_local_addr_send: AtomicU64,
    /// The routable clearnet IP this outbound peer's VERSION says it reached
    /// us at. `None` for an inbound peer: anyone can connect in and claim an
    /// IP, and a recorded report counts as one of our own addresses.
    pub reported_local_ip: Option<IpAddr>,
    /// VERSION timestamp (unix seconds; `0` on the connecting placeholder).
    pub version_timestamp: i64,
    /// VERSION protocol version (`0` on the connecting placeholder).
    pub version: u32,
    /// Frames pushed onto this session's decode queue. Already-applied
    /// frames stay counted, so a test can wait until the reader has taken
    /// the bytes off the socket.
    #[cfg(debug_assertions)]
    pub decode_enqueued: AtomicUsize,
    /// A heartbeat ran while a frame was still queued behind a front held
    /// for the send budget. Pins that the held front still feeds
    /// `decode_queued` to the compact-expiry gate.
    #[cfg(debug_assertions)]
    pub held_front_queued: AtomicBool,
}

#[cfg(target_os = "linux")]
#[doc(hidden)]
pub fn tcp_has_peer_fin(tcp: &std::net::TcpStream) -> bool {
    use std::os::fd::AsRawFd;
    let mut pfd = libc::pollfd {
        fd: tcp.as_raw_fd(),
        events: libc::POLLIN | libc::POLLRDHUP,
        revents: 0,
    };
    // SAFETY: fd is a live TcpStream as_raw_fd, timeout 0.
    let n = unsafe { libc::poll(&mut pfd, 1, 0) };
    n >= 0 && pfd.revents & (libc::POLLHUP | libc::POLLRDHUP | libc::POLLERR) != 0
}

#[cfg(not(target_os = "linux"))]
#[doc(hidden)]
pub fn tcp_has_peer_fin(_tcp: &std::net::TcpStream) -> bool {
    false
}

impl LivePeer {
    fn attach_counters(&self, counters: Arc<SocketCounters>) {
        *self
            .socket_counters
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(counters);
    }

    /// Returns the handle to a new socket's counters from the hub's totals,
    /// and attaches the counters to this row.
    pub fn open_socket(&self) -> CountersHandle {
        let counters_handle = self.net_totals.open_socket();
        self.attach_counters(counters_handle.counters());
        counters_handle
    }

    #[cfg(debug_assertions)]
    pub fn decode_enqueued(&self) -> usize {
        self.decode_enqueued.load(Ordering::Acquire)
    }

    #[cfg(debug_assertions)]
    pub(crate) fn note_decode_enqueued(&self) {
        self.decode_enqueued.fetch_add(1, Ordering::Release);
    }

    #[cfg(debug_assertions)]
    pub fn held_front_queued(&self) -> bool {
        self.held_front_queued.load(Ordering::Acquire)
    }

    #[cfg(debug_assertions)]
    pub(crate) fn note_held_front_queued(&self) {
        self.held_front_queued.store(true, Ordering::Release);
    }

    /// A command outside Core's `ALL_NET_MESSAGE_TYPES` counts as `*other*`, so a peer
    /// that sends made-up names adds one key, not one per name.
    pub fn note_recv(&self, cmd: &str, nbytes: u64) {
        self.note_recv_raw(recv_msg_type(cmd), acct_bytes(cmd, nbytes));
    }

    /// Store an already-computed wire size (v2 `*other*` = contents + expansion).
    pub fn note_recv_raw(&self, cmd: &'static str, nbytes: u64) {
        let mut recv = self.recv.lock().unwrap_or_else(|e| e.into_inner());
        match recv.get_mut(cmd) {
            Some(total) => *total += nbytes,
            None => {
                recv.insert(cmd.to_owned(), nbytes);
            }
        }
    }

    /// The session writer calls this once per v1 frame it wrote: payload
    /// plus Core's 24-byte header.
    pub fn note_sent(&self, cmd: &str, nbytes: u64) {
        self.add_sent(cmd, acct_bytes(cmd, nbytes));
    }

    /// The session writer calls this once per v2 frame it wrote, with the
    /// length of the BIP324 contents it encrypted.
    pub fn note_sent_v2(&self, cmd: &str, contents_len: usize) {
        self.add_sent(cmd, crate::v2::v2_msg_bytes(contents_len));
    }

    /// The session reader calls this once per v2 frame it read, with the
    /// length of the decrypted contents.
    pub fn note_recv_v2(&self, cmd: &str, contents_len: usize) {
        self.note_recv_raw(recv_msg_type(cmd), crate::v2::v2_msg_bytes(contents_len));
    }

    /// A command already in the map takes no allocation.
    fn add_sent(&self, cmd: &str, n: u64) {
        let mut sent = self.sent.lock().unwrap_or_else(|e| e.into_inner());
        match sent.get_mut(cmd) {
            Some(total) => *total += n,
            None => {
                sent.insert(cmd.to_owned(), n);
            }
        }
    }

    pub fn request_disconnect(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.send_queue.wake();
    }

    /// A disconnect was requested (ban, stall kick, operator): the
    /// session task winds down and unregisters itself.
    pub fn disconnect_requested(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// Wake a session that is blocked in a read or a send pause. The session
    /// task is left running so it can apply frames already taken off the socket.
    pub fn wake_for_disconnect(&self) {
        self.request_disconnect();
        if let Some(s) = self.take_tcp_shutdown() {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
        self.clear_out_tx();
        if let Some(h) = self.take_writer_abort() {
            h.abort();
        }
    }

    pub fn mark_handshake_complete(&self) {
        self.handshake_complete.store(true, Ordering::Release);
    }

    /// Record whether the VERSION offered every wanted service.
    pub fn set_wanted_services(&self, wanted: bool) {
        self.wanted_services.store(wanted, Ordering::Relaxed);
    }

    pub fn handshake_complete(&self) -> bool {
        self.handshake_complete.load(Ordering::Acquire)
    }

    /// The tip-follow session task runs for this peer.
    pub fn mark_tip_follow(&self) {
        self.tip_follow.store(true, Ordering::Release);
    }

    /// A tip-follow heartbeat drains this peer's `getblockfrompeer` asks.
    pub fn tip_follow(&self) -> bool {
        self.tip_follow.load(Ordering::Acquire)
    }

    pub fn mark_v2_transport_ready(&self) {
        self.v2_transport_ready.store(true, Ordering::Release);
    }

    pub fn v2_transport_ready(&self) -> bool {
        self.v2_transport_ready.load(Ordering::Acquire)
    }

    /// v1 has no BIP324 phase, so the transport is ready at once.
    pub fn mark_v1_transport(&self) {
        self.v1_transport.store(true, Ordering::Release);
        self.mark_v2_transport_ready();
    }

    pub fn transport(&self) -> crate::v1::Transport {
        if self.v1_transport.load(Ordering::Acquire) {
            crate::v1::Transport::V1
        } else {
            crate::v1::Transport::V2
        }
    }

    /// An `addr`, `addrv2`, or `getaddr` arrived. False when this session
    /// takes no part in address relay and the message is to be ignored (Core
    /// `SetupAddressRelay`).
    pub(crate) fn join_addr_relay(&self) -> bool {
        self.addr_relay_asked.store(true, Ordering::Relaxed);
        self.in_addr_relay()
    }

    /// Core `m_addr_relay_enabled`. An inbound peer takes part once it has
    /// sent an address message: until then it may be a block-relay-only
    /// connection, which drops what we send.
    pub(crate) fn in_addr_relay(&self) -> bool {
        !matches!(
            self.conn_type,
            PeerConnType::BlockRelay | PeerConnType::Feeler
        ) && (!self.inbound || self.addr_relay_asked.load(Ordering::Relaxed))
    }

    /// Remember that this peer has the address. False when it already did.
    pub(crate) fn note_addr_known(&self, id: u64) -> bool {
        /// Core's `m_addr_known` filter size.
        const ADDR_KNOWN_MAX: usize = 5_000;
        let mut known = self.addr_known.lock().unwrap_or_else(|e| e.into_inner());
        if known.contains(&id) {
            return false;
        }
        known.insert(id, ADDR_KNOWN_MAX);
        true
    }

    pub fn set_wants_addrv2(&self) {
        self.wants_addrv2.store(true, Ordering::Relaxed);
    }

    pub fn set_version_payload_len(&self, len: usize) {
        self.version_payload_len.store(len, Ordering::Relaxed);
    }

    pub fn wants_addrv2(&self) -> bool {
        self.wants_addrv2.load(Ordering::Relaxed)
    }

    pub fn set_wtxid_relay(&self) {
        self.wtxid_relay.store(true, Ordering::Relaxed);
    }

    pub fn wtxid_relay(&self) -> bool {
        self.wtxid_relay.load(Ordering::Relaxed)
    }

    /// An announce of `sock` is going out. If it is this peer's report, it
    /// is now one of this node's own addresses.
    fn note_if_reported(&self, hub: &PeerHub, sock: SocketAddr) {
        if self.reported_local_ip == Some(sock.ip()) {
            hub.note_discovered(sock);
        }
    }

    pub fn take_self_announce_msg(&self) -> Option<NetworkMessage> {
        if matches!(
            self.conn_type,
            PeerConnType::Feeler | PeerConnType::BlockRelay | PeerConnType::AddrFetch
        ) {
            return None;
        }
        let hub = self.owner.upgrade()?;
        let link = self.self_announce_link(&hub);
        let onion = if link == SelfAnnounceLink::Tor {
            hub.announced_external_onion()
                .or_else(|| hub.announced_p2p_onion())
        } else {
            None
        };
        let i2p = hub
            .announced_p2p_i2p()
            .filter(|_| link == SelfAnnounceLink::I2p);
        let sock = link.local_socket(&hub, self.reported_local_ip);
        if onion.is_none() && i2p.is_none() && sock.is_none() {
            return None;
        }
        const DAY: u64 = 24 * 60 * 60;
        let now = self.clock_now();
        let prev = self.next_local_addr_send.load(Ordering::Relaxed);
        if prev != 0 && now < prev {
            return None;
        }
        let next = now.saturating_add(DAY).max(1);
        self.next_local_addr_send
            .compare_exchange(prev, next, Ordering::Relaxed, Ordering::Relaxed)
            .ok()?;
        if let Some(sock) = sock {
            self.note_if_reported(&hub, sock);
        }
        let services = crate::peer::local_service_flags(hub.is_pruned(), Some(&hub));
        let t = now as u32;
        if self.wants_addrv2() {
            let mut v = Vec::new();
            if let Some(addr) = onion {
                rbitcoin_log::debug!(
                    P2p,
                    "{}",
                    crate::peer::advertising_address_log(addr, self.id)
                );
                v.push(AddrV2Message {
                    time: t,
                    services,
                    addr: addr.to_addrv2(),
                    port: addr.port(),
                });
            }
            if let Some(addr) = i2p {
                rbitcoin_log::debug!(
                    P2p,
                    "{}",
                    crate::peer::advertising_address_log(addr, self.id)
                );
                v.push(AddrV2Message {
                    time: t,
                    services,
                    addr: addr.to_addrv2(),
                    port: addr.port(),
                });
            }
            if let Some(sock) = sock {
                rbitcoin_log::debug!(
                    P2p,
                    "{}",
                    crate::peer::advertising_address_log(sock, self.id)
                );
                let net = crate::NetAddr::from_socket(sock);
                v.push(AddrV2Message {
                    time: t,
                    services,
                    addr: net.to_addrv2(),
                    port: net.port(),
                });
            }
            if v.is_empty() {
                return None;
            }
            Some(NetworkMessage::AddrV2(v))
        } else {
            let sock = match sock {
                Some(s) if matches!(crate::NetAddr::from_socket(s), crate::NetAddr::Ip(_)) => s,
                _ => return None,
            };
            rbitcoin_log::debug!(
                P2p,
                "{}",
                crate::peer::advertising_address_log(sock, self.id)
            );
            Some(NetworkMessage::Addr(vec![(
                t,
                Address::new(&sock, services),
            )]))
        }
    }

    fn is_inbound_onion(&self, onion_bind: impl FnOnce() -> Option<SocketAddr>) -> bool {
        self.inbound
            && self.net.socket_addr().is_some()
            && self
                .addrbind
                .socket_addr()
                .is_some_and(|bind| onion_bind() == Some(bind))
    }

    /// Choose the network for self-announcements. An external onion that may
    /// share ordinary loopback makes the network of those peers ambiguous.
    fn self_announce_link(&self, hub: &PeerHub) -> SelfAnnounceLink {
        if self.inbound {
            if let Some(source) = self.net.socket_addr() {
                let table = hub.net_perms.lock().unwrap_or_else(|e| e.into_inner());
                if self.is_inbound_onion(|| table.onion_bind) {
                    return SelfAnnounceLink::Tor;
                }
                if source.ip().to_canonical().is_loopback()
                    && hub.external_onion_may_share_loopback(&table)
                {
                    return SelfAnnounceLink::Unknown;
                }
            }
        }
        let clearnet_link = match self.net {
            crate::NetAddr::Onion { .. } => return SelfAnnounceLink::Tor,
            crate::NetAddr::I2p { .. } => return SelfAnnounceLink::I2p,
            crate::NetAddr::Cjdns { .. } => return SelfAnnounceLink::Cjdns,
            crate::NetAddr::Name { .. } => {
                // Only a `--proxy` dials a name: the link is the proxy's, like a proxied IP.
                let proxied = hub
                    .proxies()
                    .proxy_for(crate::OnlyNet::of(self.net))
                    .is_some();
                return if proxied {
                    SelfAnnounceLink::Tor
                } else {
                    SelfAnnounceLink::Unknown
                };
            }
            crate::NetAddr::Ip(sock) => {
                if sock.ip().to_canonical().is_ipv6() {
                    SelfAnnounceLink::Ipv6
                } else {
                    SelfAnnounceLink::Ipv4
                }
            }
        };
        if !self.inbound {
            let proxied = hub
                .proxies()
                .proxy_for(crate::OnlyNet::of(self.net))
                .is_some();
            return if proxied {
                SelfAnnounceLink::Tor
            } else {
                clearnet_link
            };
        }
        clearnet_link
    }

    pub fn queue_self_announce_if_due(&self) {
        let Some(msg) = self.take_self_announce_msg() else {
            return;
        };
        let g = self.out_tx.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = g.as_ref() {
            let _ = tx.send(msg);
        }
    }

    pub fn connected_at_secs(&self) -> u64 {
        self.connected_at.load(Ordering::Relaxed)
    }

    pub fn set_writer_abort(&self, handle: tokio::task::AbortHandle) {
        *self.writer_abort.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    pub fn attach_tcp_shutdown(&self, stream: std::net::TcpStream) {
        let mut attached = self.tcp_shutdown.lock().unwrap_or_else(|e| e.into_inner());
        if self.stop.load(Ordering::Acquire) {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        } else {
            *attached = Some(stream);
        }
    }

    pub fn tcp_fin(&self) -> bool {
        let g = self.tcp_shutdown.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tcp) = g.as_ref() else {
            return false;
        };
        if tcp_has_peer_fin(tcp) {
            return true;
        }
        let _ = tcp.set_nonblocking(true);
        let mut b = [0u8; 1];
        match tcp.peek(&mut b) {
            Ok(0) => true,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => false,
            Err(_) => true,
            Ok(_) => false,
        }
    }

    #[doc(hidden)]
    pub fn take_writer_abort(&self) -> Option<tokio::task::AbortHandle> {
        self.writer_abort
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    #[doc(hidden)]
    pub fn take_tcp_shutdown(&self) -> Option<std::net::TcpStream> {
        self.tcp_shutdown
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    #[doc(hidden)]
    pub fn clear_out_tx(&self) {
        *self.out_tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub fn note_failed_cmpct(&self, hash: BlockHash) {
        self.failed_cmpct
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(hash);
    }

    pub fn has_failed_cmpct(&self, hash: &BlockHash) -> bool {
        self.failed_cmpct
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(hash)
    }

    pub fn set_hb_to(&self, v: bool) {
        self.hb_to.store(v, Ordering::Relaxed);
    }

    pub fn set_hb_from(&self, v: bool) {
        self.hb_from.store(v, Ordering::Relaxed);
    }

    pub fn note_best_header_sent(&self, hash: BlockHash) {
        *self
            .best_header_sent
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hash);
    }

    #[doc(hidden)]
    pub fn note_last_tip_offered(&self, hash: BlockHash) {
        *self
            .last_tip_offered
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(hash);
    }

    #[doc(hidden)]
    pub fn last_tip_offered(&self) -> Option<BlockHash> {
        *self
            .last_tip_offered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn note_best_known(&self, hash: BlockHash) {
        let mut known = self.best_known.lock().unwrap_or_else(|e| e.into_inner());
        let mut work = self
            .best_known_work
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *known = Some(hash);
        *work = None;
    }

    /// Store `hash` and the work already measured for it.
    pub fn note_best_known_with_work(&self, hash: BlockHash, work: bitcoin::Work) {
        let mut known = self.best_known.lock().unwrap_or_else(|e| e.into_inner());
        let mut stored = self
            .best_known_work
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *known = Some(hash);
        *stored = Some(work);
    }

    pub fn best_known(&self) -> Option<BlockHash> {
        *self.best_known.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Work saved with [`Self::best_known`], if that store measured it.
    pub fn best_known_work(&self) -> Option<bitcoin::Work> {
        *self
            .best_known_work
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn header_marks(&self) -> (Option<BlockHash>, Option<BlockHash>) {
        (
            *self
                .best_header_sent
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            *self.best_known.lock().unwrap_or_else(|e| e.into_inner()),
        )
    }

    pub(crate) const RECENTLY_FROM_CAP: usize = 256;

    pub fn note_block_from_peer(&self, hash: BlockHash) {
        self.note_blocks_from_peer(std::slice::from_ref(&hash));
    }

    /// Record `hashes` (newest first), keeping at most the newest [`Self::RECENTLY_FROM_CAP`].
    pub(crate) fn note_blocks_from_peer(&self, hashes: &[BlockHash]) {
        let tail = &hashes[..hashes.len().min(Self::RECENTLY_FROM_CAP)];
        let mut g = self.recently_from.lock().unwrap_or_else(|e| e.into_inner());
        let new_count = tail.iter().filter(|&&h| !g.contains(&h)).count();
        if g.len().saturating_add(new_count) > Self::RECENTLY_FROM_CAP {
            g.clear();
        }
        g.extend(tail.iter().copied());
    }

    pub fn take_block_from_peer(&self, hash: &BlockHash) -> bool {
        self.recently_from
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(hash)
    }

    pub(crate) fn has_asked_headers_for_inv(&self) -> bool {
        self.inv_asked_headers.load(Ordering::Relaxed)
    }

    pub fn try_ask_headers_for_inv(&self) -> bool {
        !self.inv_asked_headers.swap(true, Ordering::Relaxed)
    }

    pub fn is_sync_started(&self) -> bool {
        self.sync_started.load(Ordering::Relaxed)
    }

    pub fn advertises_network(&self) -> bool {
        self.services & ServiceFlags::NETWORK.to_u64() != 0
    }

    /// NETWORK or NETWORK_LIMITED — this peer can serve blocks.
    pub fn can_serve_blocks(&self) -> bool {
        let net = ServiceFlags::NETWORK.to_u64();
        let lim = ServiceFlags::NETWORK_LIMITED.to_u64();
        self.services & net != 0 || self.services & lim != 0
    }

    pub fn note_awaiting_headers(&self) {
        self.getheaders_sent_at
            .store(self.clock_now().max(1), Ordering::Relaxed);
    }

    /// A getheaders is in flight and younger than [`HEADERS_RESPONSE_TIME_SECS`].
    pub fn is_awaiting_headers(&self) -> bool {
        self.getheaders_in_flight(self.getheaders_sent_at.load(Ordering::Relaxed))
    }

    /// Clears the send time this call read. A getheaders noted after that
    /// read (the headers-sync timeout runs from other sessions) keeps its time.
    pub fn take_awaiting_headers(&self) -> bool {
        let sent = self.getheaders_sent_at.load(Ordering::Relaxed);
        let _ =
            self.getheaders_sent_at
                .compare_exchange(sent, 0, Ordering::Relaxed, Ordering::Relaxed);
        self.getheaders_in_flight(sent)
    }

    fn getheaders_in_flight(&self, sent: u64) -> bool {
        sent != 0 && self.clock_now().saturating_sub(sent) <= HEADERS_RESPONSE_TIME_SECS
    }

    /// BIP339: a peer that sent `wtxidrelay` hears of a tx by wtxid
    /// (`MSG_WTX`), any other peer by txid (`MSG_TX`).
    pub fn tx_announcement(&self, txid: Txid, wtxid: Wtxid) -> Inventory {
        if self.wtxid_relay() {
            Inventory::WTx(wtxid)
        } else {
            Inventory::Transaction(txid)
        }
    }

    pub fn note_announced_tx(&self, txid: Txid, wtxid: Wtxid) {
        let _ = self.claim_announced_tx(txid, wtxid);
    }

    /// The INV to send when this call recorded the tx. A flush and an
    /// announce can both pass a separate `has_announced` check; only the
    /// claim that wins may queue the INV.
    pub fn claim_announced_tx(&self, txid: Txid, wtxid: Wtxid) -> Option<Inventory> {
        let inv = self.tx_announcement(txid, wtxid);
        let hash = tx_inv_hash(&inv)?;
        let mut g = self.tx_inv();
        if g.announced.contains(&hash) {
            return None;
        }
        g.announced.insert(hash, 50_000);
        Some(inv)
    }

    /// `inv` names a tx by a hash this peer was sent in a tx INV.
    pub fn has_announced(&self, inv: &Inventory) -> bool {
        tx_inv_hash(inv).is_some_and(|hash| self.tx_inv().announced.contains(&hash))
    }

    fn tx_inv(&self) -> std::sync::MutexGuard<'_, TxInvState> {
        self.tx_inv.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn try_cmpct_fill(&self, hash: BlockHash) -> bool {
        let Some(ph) = self.peer_hub() else {
            return true;
        };
        if !ph.try_cmpct_fill_slot(hash, self.inbound) {
            return false;
        }
        self.taken_cmpct
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(hash);
        true
    }

    pub fn release_cmpct_taken(&self, hash: BlockHash) {
        let mut g = self.taken_cmpct.lock().unwrap_or_else(|e| e.into_inner());
        let Some(i) = g.iter().position(|h| *h == hash) else {
            return;
        };
        g.remove(i);
        drop(g);
        if let Some(ph) = self.peer_hub() {
            ph.release_cmpct_fill(hash, self.inbound);
        }
    }

    #[doc(hidden)]
    pub fn release_all_cmpct(&self) {
        let taken =
            std::mem::take(&mut *self.taken_cmpct.lock().unwrap_or_else(|e| e.into_inner()));
        let Some(ph) = self.peer_hub() else {
            return;
        };
        for h in taken {
            ph.release_cmpct_fill(h, self.inbound);
        }
    }

    pub fn last_inv_sequence(&self) -> u64 {
        self.tx_inv().last_inv_sequence
    }

    /// One more tx waits for this peer's next INV batch.
    pub fn count_tx_inv_to_send(&self) {
        let mut g = self.tx_inv();
        g.inv_to_send = g.inv_to_send.saturating_add(1);
    }

    /// Raise the last-INV mempool sequence to at least `mempool_seq`.
    pub fn note_tx_inv_seq_at_least(&self, mempool_seq: u64) {
        let mut g = self.tx_inv();
        g.last_inv_sequence = g.last_inv_sequence.max(mempool_seq);
    }

    /// An INV batch went out: raise the sequence and clear the queued count
    /// in one step.
    pub fn note_tx_inv_batch_sent(&self, mempool_seq: u64) {
        let mut g = self.tx_inv();
        g.last_inv_sequence = g.last_inv_sequence.max(mempool_seq);
        g.inv_to_send = 0;
    }

    pub fn queue_ping(&self) {
        self.ping_queued.store(true, Ordering::Relaxed);
    }

    /// Remember the nonce a pong must carry. Does not queue the message.
    pub fn store_pong_nonce(&self, n: u64) {
        self.pong.store_nonce(n);
    }

    /// `true` when this call should queue the one pending pong.
    pub fn claim_pong_send(&self) -> bool {
        self.pong.claim()
    }

    pub fn pong_nonce(&self) -> u64 {
        self.pong.nonce()
    }

    /// See [`PongSlot::finish`].
    pub fn finish_pong_write(&self, written: u64) -> Option<u64> {
        self.pong.finish(written)
    }

    pub fn queue_msg(&self, msg: NetworkMessage) -> bool {
        self.writer().is_some_and(|tx| tx.send(msg).is_ok())
    }

    pub fn send_queued(&self) -> usize {
        self.send_queue.bytes()
    }

    /// Queued items that hold a serve slot ([`PeerOut::holds_serve_slot`]).
    pub fn serve_inflight(&self) -> usize {
        self.send_queue.served()
    }

    /// True after a reply has already pushed this peer past [`PEER_SEND_BUDGET`].
    pub fn send_over_budget(&self) -> bool {
        self.send_queued() > PEER_SEND_BUDGET
    }

    /// Times this peer has armed [`Self::wait_send_budget`]. The wait, not the contract.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    #[doc(hidden)]
    pub fn send_budget_parks(&self) -> usize {
        self.send_budget_parks.load(Ordering::Acquire)
    }

    /// Reader pause. Registers the waiter before the budget check.
    pub async fn wait_send_budget(&self) {
        loop {
            let notified = self.send_queue.resume().notified();
            if self.stop.load(Ordering::SeqCst) || !self.send_over_budget() {
                return;
            }
            #[cfg(all(debug_assertions, feature = "testutil"))]
            self.send_budget_parks.fetch_add(1, Ordering::Release);
            notified.await;
        }
    }

    /// Room for the next getdata item: the writer is under
    /// [`PEER_SEND_BUDGET`] and holds fewer than [`crate::MAX_SERVE_BLOCKS`]
    /// served bodies. The session reader is the only task that queues
    /// served bodies, so room seen here still holds when it queues.
    pub fn has_serve_room(&self) -> bool {
        !self.send_over_budget() && self.serve_inflight() < crate::MAX_SERVE_BLOCKS
    }

    /// Getdata pause, Core `fPauseSend`: a paused getdata tail resumes once
    /// [`Self::has_serve_room`]. `false` once the session is told to
    /// disconnect or its writer (`out`'s receiver) is gone.
    pub async fn wait_serve_room(&self, out: &PeerOutTx) -> bool {
        loop {
            let notified = self.send_queue.resume().notified();
            if self.stop.load(Ordering::SeqCst) {
                return false;
            }
            // A dying writer closes its channel before it frees what it
            // held, so room seen on a closed channel is not room.
            if self.has_serve_room() {
                return !out.is_closed();
            }
            tokio::select! {
                () = notified => {}
                () = out.closed() => return false,
            }
        }
    }

    /// First inbound `getaddr` wins. Later ones are ignored.
    pub fn take_getaddr(&self) -> bool {
        !self.getaddr_answered.swap(true, Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn send_queue(&self) -> &Arc<SendQueue> {
        &self.send_queue
    }

    /// The session's writer channel. [`Self::writer`] hands out the sender.
    pub fn open_out(&self) -> (PeerOutTx, PeerOutRx) {
        let (tx, rx) = self.send_queue.channel();
        *self.out_tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx.clone());
        (tx, rx)
    }

    /// Core `m_addr_token_bucket += MAX_ADDR_TO_SEND` on `getaddr`: the
    /// reply may exceed the bucket cap.
    pub(crate) fn credit_getaddr_reply(&self) {
        self.addr_bucket
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .credit(crate::peer::MAX_ADDR_TO_SEND);
    }

    /// How many of the `want` addresses in one message this peer may have
    /// processed (learned and relayed). The rest count as rate limited. A
    /// peer with the `addr` permission spends tokens but is never limited.
    pub fn take_addr_tokens(&self, want: usize, now_ms: u64) -> usize {
        let took = self
            .addr_bucket
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take(want, now_ms);
        let allow = if self
            .net_perm_flags()
            .has(crate::net_permissions::NetPermissionFlags::ADDR)
        {
            want
        } else {
            took
        };
        self.addr_processed
            .fetch_add(allow as u64, Ordering::Relaxed);
        self.addr_rate_limited
            .fetch_add((want - allow) as u64, Ordering::Relaxed);
        allow
    }

    pub fn writer(&self) -> Option<PeerOutTx> {
        self.out_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn note_last_block_at(&self, now: u64) {
        self.last_block.store(now, Ordering::Relaxed);
    }

    pub fn note_last_block_announcement(&self) {
        self.last_block_announcement
            .store(self.clock_now(), Ordering::Relaxed);
    }

    pub fn note_last_transaction(&self) {
        self.last_transaction
            .store(self.clock_now(), Ordering::Relaxed);
    }

    pub fn note_minfeefilter_sat_kvb(&self, sat_kvb: u64) {
        self.minfeefilter_sat_kvb.store(sat_kvb, Ordering::Relaxed);
    }

    pub fn note_block_inflight(&self, height: u32) {
        let mut g = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
        if !g.contains(&height) {
            g.push(height);
        }
    }

    pub fn clear_block_inflight(&self, height: u32) {
        self.inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|h| *h != height);
    }

    pub fn minfeefilter_sat_kvb(&self) -> u64 {
        self.minfeefilter_sat_kvb.load(Ordering::Relaxed)
    }

    pub fn note_sent_feefilter(&self, sat_kvb: i64) {
        self.sent_feefilter_sat_kvb
            .store(sat_kvb, Ordering::Relaxed);
    }

    pub fn sent_feefilter_sat_kvb(&self) -> i64 {
        self.sent_feefilter_sat_kvb.load(Ordering::Relaxed)
    }

    pub fn clock_now(&self) -> u64 {
        crate::v2::node_secs(&self.mock_now)
    }

    pub fn connected_at(&self) -> u64 {
        self.connected_at.load(Ordering::Relaxed)
    }

    pub fn netgroup(&self) -> u64 {
        self.netgroup
    }

    pub fn peer_hub(&self) -> Option<Arc<PeerHub>> {
        self.owner.upgrade()
    }

    /// The timeout line for the phase this handshake is still in.
    pub(crate) fn handshake_timeout_log(&self) -> String {
        if self.v2_transport_ready() {
            crate::peer::version_handshake_timeout_log(self.id)
        } else {
            crate::v2::v2_handshake_timeout_log(self.id)
        }
    }

    pub fn net_perm_flags(&self) -> crate::net_permissions::NetPermissionFlags {
        if !self.conn_type.takes_net_permissions() {
            return crate::net_permissions::NetPermissionFlags::NONE;
        }
        let Some(h) = self.owner.upgrade() else {
            return crate::net_permissions::NetPermissionFlags::NONE;
        };
        let Some(bind) = self.addrbind.socket_addr() else {
            return crate::net_permissions::NetPermissionFlags::NONE;
        };
        if let Some(addr) = self.net.socket_addr() {
            return h.permission_flags(addr, self.inbound, bind);
        }
        let table = h.net_perms.lock().unwrap_or_else(|e| e.into_inner());
        table.flags_for_net(self.net, self.inbound, bind)
    }

    pub fn has_net_perm(&self, flag: crate::net_permissions::NetPermissionFlags) -> bool {
        self.net_perm_flags().has(flag)
    }

    /// First full-body ask of other high-bandwidth peers for `hash` returns true.
    pub(crate) fn claim_hb_body_fanout(&self, hash: BlockHash) -> bool {
        let mut set = self
            .hb_body_fanned
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !set.insert(hash) {
            return false;
        }
        if set.len() > 256 {
            set.clear();
            set.insert(hash);
        }
        true
    }

    fn block_fetch_state(&self) -> std::sync::MutexGuard<'_, BlockFetchState> {
        self.block_fetches.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Add `hash` to a queued operator ask if the cap allows it. The caller
    /// holds the state lock.
    fn push_block_fetch(&self, state: &mut BlockFetchState, hash: BlockHash) -> bool {
        if state.queue.contains(&hash) {
            return true;
        }
        // Already in flight here: queued anyway, past the cap, so the
        // heartbeat marks that ask as the operator's without asking again.
        let in_flight = self.block_download_owns(&hash);
        if !in_flight && state.queue.len() >= MAX_BLOCK_FETCHES {
            return false;
        }
        state.queue.push(hash);
        true
    }

    /// Queue an operator `getblockfrompeer` ask. A hash already queued, or
    /// already in flight from this session, is not queued twice. `false` when
    /// [`MAX_BLOCK_FETCHES`] are already waiting.
    pub fn queue_block_fetch(&self, hash: BlockHash) -> bool {
        let mut state = self.block_fetch_state();
        self.push_block_fetch(&mut state, hash)
    }

    /// Requeue an ask this session still owns before catch-up took the
    /// chain. A hash another session moved off this session is dropped, not
    /// reclaimed, and so is a hash another live session already has queued:
    /// that ask is newer, and this old ask must not pull it back after
    /// catch-up. A non-operator download on another session (a compact
    /// partial or fallback) does not block the operator's requeue. The check
    /// and push are ordered with a takeover by the shared call lock and this
    /// session's state lock.
    pub fn requeue_block_fetch(&self, hash: BlockHash) -> bool {
        let Some(hub) = self.peer_hub() else {
            let mut state = self.block_fetch_state();
            if state.moved.contains(&hash) {
                return false;
            }
            return self.push_block_fetch(&mut state, hash);
        };
        let _serial = hub.fetch_block_calls_guard();
        if hub
            .live_peers()
            .iter()
            .any(|p| p.id != self.id && p.block_fetch_queued(&hash))
        {
            return false;
        }
        let mut state = self.block_fetch_state();
        if state.moved.contains(&hash) {
            return false;
        }
        self.push_block_fetch(&mut state, hash)
    }

    /// The operator asks waiting here, oldest first. They stay queued.
    pub fn queued_block_fetches(&self) -> Vec<BlockHash> {
        self.block_fetch_state().queue.clone()
    }

    /// Test helper: the queued operator asks, oldest first.
    #[doc(hidden)]
    pub fn take_block_fetches(&self) -> Vec<BlockHash> {
        std::mem::take(&mut self.block_fetch_state().queue)
    }

    /// `hash` is queued here, or this session has it in flight.
    pub fn block_fetch_pending(&self, hash: &BlockHash) -> bool {
        self.block_download_owns(hash) || self.block_fetch_state().queue.contains(hash)
    }

    /// `hash` has an unsent ask queued on this session.
    pub fn block_fetch_queued(&self, hash: &BlockHash) -> bool {
        self.block_fetch_state().queue.contains(hash)
    }

    /// The oldest operator ask still waiting. It stays queued, and counts
    /// toward [`MAX_BLOCK_FETCHES`], until [`Self::finish_block_fetch`].
    pub fn next_block_fetch(&self) -> Option<BlockHash> {
        self.block_fetch_state().queue.first().copied()
    }

    /// The heartbeat sent or skipped `hash`: it leaves the queue.
    pub fn finish_block_fetch(&self, hash: &BlockHash) {
        let mut state = self.block_fetch_state();
        if let Some(i) = state.queue.iter().position(|h| h == hash) {
            state.queue.remove(i);
        }
    }

    /// CIDR/bind table plus operator `--trusted`.
    pub fn session_noban(&self) -> bool {
        self.peer_hub().is_some_and(|h| h.is_noban())
            || self
                .net_perm_flags()
                .has(crate::net_permissions::NetPermissionFlags::NOBAN)
    }

    /// CIDR/bind table plus operator `--relay` / `--always-relay`.
    pub fn session_relay_perm(&self) -> bool {
        self.peer_hub().is_some_and(|h| h.is_relay_perm())
            || self
                .net_perm_flags()
                .has(crate::net_permissions::NetPermissionFlags::RELAY)
    }

    /// CIDR/bind table plus operator `--always-relay`.
    pub fn session_forcerelay(&self) -> bool {
        self.peer_hub().is_some_and(|h| h.is_forcerelay_perm())
            || self
                .net_perm_flags()
                .has(crate::net_permissions::NetPermissionFlags::FORCE_RELAY)
    }

    pub fn set_inv_gen_floor(&self, floor: u64) {
        self.inv_gen_floor.store(floor, Ordering::Relaxed);
    }

    pub fn inv_gen_floor(&self) -> u64 {
        self.inv_gen_floor.load(Ordering::Relaxed)
    }

    pub fn inv_released_seen(&self) -> u64 {
        self.tx_inv().released_seen
    }

    pub fn note_inv_released_seen(&self, seq: u64) {
        self.tx_inv().released_seen = seq;
    }

    /// Core `BlockRequested`: the first block in flight from this peer
    /// starts its download window. A re-ask of a block already in flight
    /// keeps its place and does not restart the window. A peer already
    /// leaving does not open a new window: its session still applies a
    /// queued block, and that apply must not take a slot the final
    /// unregister will not release.
    pub fn note_blocks_requested(&self, hashes: &[BlockHash]) {
        if self.stop.load(Ordering::Relaxed) {
            return;
        }
        let now = self.clock_now();
        let mut d = self
            .block_download
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if d.since.is_none() {
            d.since = Some(now);
            if let Some(h) = self.peer_hub() {
                h.peers_downloading_from.fetch_add(1, Ordering::Relaxed);
            }
        }
        for h in hashes {
            if !d.queue.contains(h) {
                d.queue.push_back(*h);
            }
        }
    }

    /// Core `RemoveBlockRequest`: once the oldest block in flight is gone
    /// the window restarts at `now`, and once none is left it ends.
    pub fn sync_block_download(&self, now: u64, in_flight: impl Fn(&BlockHash) -> bool) {
        let mut d = self
            .block_download
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(since) = d.since else {
            return;
        };
        let mut front_left = false;
        while d.queue.front().is_some_and(|h| !in_flight(h)) {
            d.queue.pop_front();
            front_left = true;
        }
        if d.queue.is_empty() {
            drop(d);
            self.end_block_download();
        } else if front_left {
            d.since = Some(since.max(now));
        }
    }

    /// Core `RemoveBlockRequest(hash, std::nullopt)` for this peer: another
    /// session took over the ask for `hash`, so it leaves this download
    /// window. The oldest block leaving restarts the window at `now`; the
    /// last one ends it.
    pub fn drop_block_request(&self, hash: &BlockHash) {
        let now = self.clock_now();
        let mut d = self
            .block_download
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(i) = d.queue.iter().position(|h| h == hash) else {
            return;
        };
        d.queue.remove(i);
        let Some(since) = d.since else {
            return;
        };
        if d.queue.is_empty() {
            // End the window under this guard, so a request recorded right
            // after cannot be cleared with it.
            d.since = None;
            if let Some(h) = self.peer_hub() {
                h.peers_downloading_from.fetch_sub(1, Ordering::Relaxed);
            }
        } else if i == 0 {
            d.since = Some(since.max(now));
        }
    }

    /// Another session took over this session's ask for `hash`. A queued
    /// ask the old session had not sent yet is cancelled with it; an explicit
    /// request queued after this call stays and will ask again.
    pub fn note_block_ask_moved(&self, hash: BlockHash) {
        let mut state = self.block_fetch_state();
        if state.moved.len() >= MAX_MOVED_BLOCK_ASKS {
            state.moved.clear();
        }
        state.moved.insert(hash);
        state.queue.retain(|h| *h != hash);
    }

    /// `hash` was moved off this session and not asked here again since.
    pub fn block_ask_moved(&self, hash: &BlockHash) -> bool {
        self.block_fetch_state().moved.contains(hash)
    }

    /// This session dropped `hash`, or asks for it again.
    pub fn clear_block_ask_moved(&self, hash: &BlockHash) {
        self.block_fetch_state().moved.remove(hash);
    }

    pub fn end_block_download(&self) {
        let mut d = self
            .block_download
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        d.queue.clear();
        if d.since.take().is_some() {
            if let Some(h) = self.peer_hub() {
                h.peers_downloading_from.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Core's block download timeout: the oldest block in flight, once the
    /// window has been open longer than one block interval plus half of one
    /// per other peer we are downloading from.
    pub fn block_download_timed_out(&self, now: u64, block_interval: u64) -> Option<BlockHash> {
        let d = self
            .block_download
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let since = d.since?;
        let downloading = self
            .peer_hub()
            .map_or(1, |h| h.peers_downloading_from.load(Ordering::Relaxed))
            .max(1) as u64;
        let timeout = block_interval.saturating_mul(downloading + 1) / 2;
        if now > since.saturating_add(timeout) {
            d.queue.front().copied()
        } else {
            None
        }
    }

    /// `hash` is still the download window's, so the 10s getdata stall must
    /// not forget it. A hash the window has already dropped is not owned.
    pub fn block_download_owns(&self, hash: &BlockHash) -> bool {
        let d = self
            .block_download
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        d.since.is_some() && d.queue.contains(hash)
    }

    /// Core's ping timeout, which bitcoin/bitcoin#36080 moved out of
    /// `MaybeSendPing`. The caller suspends this while the peer still has
    /// blocks in flight. The last block it delivered leaves it a minute to
    /// answer. Returns the seconds waited.
    pub fn ping_timeout(&self, now_secs: u64) -> Option<f64> {
        const TIMEOUT_INTERVAL: u64 = 20 * 60;
        const POST_BLOCK_PONG_GRACE: u64 = 60;
        let last_block = self.last_block.load(Ordering::Relaxed);
        if now_secs <= last_block.saturating_add(POST_BLOCK_PONG_GRACE) {
            return None;
        }
        // Core `RunInactivityChecks`: no ping timeout until `-peertimeout`
        // has passed since connect (both on the mockable clock).
        let inactivity_checks = self.peer_hub().is_none_or(|h| {
            now_secs
                > self
                    .connected_at_secs()
                    .saturating_add(h.peer_timeout_secs())
        });
        let nonce = self.ping_nonce_sent.load(Ordering::Relaxed);
        let start = self.ping_start_secs.load(Ordering::Relaxed);
        (inactivity_checks && nonce != 0 && now_secs > start.saturating_add(TIMEOUT_INTERVAL))
            .then(|| now_secs.saturating_sub(start) as f64)
    }

    /// Core `MaybeSendPing`: the nonce of an RPC-queued ping, or of the
    /// interval probe once the last ping was answered.
    ///
    /// Never-sent peers keep `ping_start_secs == 0`, so any `now_secs` above
    /// 120 is interval-due (same comparison as a last ping at Unix epoch 0).
    pub fn take_ping_send(&self, now_secs: u64) -> Option<u64> {
        const PING_INTERVAL: u64 = 120;
        let nonce = self.ping_nonce_sent.load(Ordering::Relaxed);
        let start = self.ping_start_secs.load(Ordering::Relaxed);
        let queued = self.ping_queued.load(Ordering::Relaxed);
        let interval_due = nonce == 0 && now_secs > start.saturating_add(PING_INTERVAL);
        if !queued && !interval_due {
            return None;
        }
        let mut n = rand_ping_nonce();
        while n == 0 {
            n = rand_ping_nonce();
        }
        self.ping_queued.store(false, Ordering::Relaxed);
        self.ping_start_secs.store(now_secs, Ordering::Relaxed);
        self.ping_nonce_sent.store(n, Ordering::Relaxed);
        Some(n)
    }

    /// Core pong handling (`p2p_ping.py` needles).
    pub fn on_pong(&self, payload: &[u8], now_secs: u64) -> Option<String> {
        let expected = self.ping_nonce_sent.load(Ordering::Relaxed);
        let (problem, received, finish) = if payload.len() < 8 {
            (Some("Short payload"), 0u64, true)
        } else {
            let mut word = [0u8; 8];
            word.copy_from_slice(&payload[..8]);
            let received = u64::from_le_bytes(word);
            if expected == 0 {
                (Some("Unsolicited pong without ping"), received, false)
            } else if received == expected {
                let start = self.ping_start_secs.load(Ordering::Relaxed);
                if now_secs >= start {
                    let rtt = (now_secs - start) as f64;
                    *self.pingtime.lock().unwrap_or_else(|e| e.into_inner()) = Some(rtt);
                    let mut minp = self.minping.lock().unwrap_or_else(|e| e.into_inner());
                    *minp = Some(minp.map_or(rtt, |m| m.min(rtt)));
                }
                (None, received, true)
            } else if received == 0 {
                (Some("Nonce zero"), received, true)
            } else {
                (Some("Nonce mismatch"), received, false)
            }
        };
        if finish {
            self.ping_nonce_sent.store(0, Ordering::Relaxed);
        }
        problem.map(|p| {
            format!(
                "p2p: pong peer={}: {p}, {expected:x} expected, {received:x} received, {} bytes",
                self.id,
                payload.len()
            )
        })
    }

    pub fn ping_rpc_fields(&self, now_secs: u64) -> (Option<f64>, Option<f64>, Option<f64>) {
        let pingtime = *self.pingtime.lock().unwrap_or_else(|e| e.into_inner());
        let minping = *self.minping.lock().unwrap_or_else(|e| e.into_inner());
        let nonce = self.ping_nonce_sent.load(Ordering::Relaxed);
        let start = self.ping_start_secs.load(Ordering::Relaxed);
        let pingwait = if nonce != 0 && start != 0 {
            Some(now_secs.saturating_sub(start) as f64)
        } else {
            None
        };
        (pingtime, minping, pingwait)
    }

    /// We just accepted a new tip from this peer — consider them for HB.
    pub fn maybe_select_as_hb(&self) {
        if let Some(hub) = self.owner.upgrade() {
            hub.maybe_select_hb(self.id);
        }
    }

    #[doc(hidden)]
    pub fn snapshot(&self, now_secs: u64) -> PeerInfo {
        let (pingtime, minping, pingwait) = self.ping_rpc_fields(now_secs);
        let bytesrecv_per_msg = self.recv.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let bytessent_per_msg = self.sent.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let (bytesrecv, bytessent, last_recv, last_send) = match self
            .socket_counters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_deref()
        {
            Some(s) => (s.recv(), s.sent(), s.last_recv(), s.last_sent()),
            None => (
                bytesrecv_per_msg.values().sum(),
                bytessent_per_msg.values().sum(),
                0,
                0,
            ),
        };
        let (last_inv_sequence, inv_to_send) = {
            let g = self.tx_inv();
            (g.last_inv_sequence, g.inv_to_send)
        };
        let hub = self.owner.upgrade();
        let inbound_onion = hub
            .as_deref()
            .is_some_and(|hub| self.is_inbound_onion(|| hub.onion_bind()));
        let network = if inbound_onion {
            crate::OnlyNet::Onion.label()
        } else {
            let cjdns_reportable = hub
                .as_ref()
                .is_some_and(|h| h.cjdns_reportable.load(Ordering::Relaxed));
            self.net.peer_network_label(cjdns_reportable)
        };
        PeerInfo {
            id: self.id,
            addr: self.addr,
            net: self.net,
            network,
            addrbind: self.addrbind,
            subver: self.subver.clone(),
            inbound: self.inbound,
            services: self.services,
            startingheight: self.startingheight,
            bytesrecv_per_msg,
            bytessent_per_msg,
            conn_type: self.conn_type,
            relay: self.relay,
            bip152_hb_to: self.hb_to.load(Ordering::Relaxed),
            bip152_hb_from: self.hb_from.load(Ordering::Relaxed),
            pingtime,
            minping,
            pingwait,
            last_block: self.last_block.load(Ordering::Relaxed),
            last_transaction: self.last_transaction.load(Ordering::Relaxed),
            last_block_announcement: self.last_block_announcement.load(Ordering::Relaxed),
            minfeefilter_sat_kvb: self.minfeefilter_sat_kvb.load(Ordering::Relaxed),
            last_inv_sequence,
            inv_to_send,
            addr_processed: self.addr_processed.load(Ordering::Relaxed),
            addr_rate_limited: self.addr_rate_limited.load(Ordering::Relaxed),
            bytesrecv,
            bytessent,
            inflight: self
                .inflight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            permissions: self
                .net_perm_flags()
                .to_strings()
                .into_iter()
                .map(str::to_string)
                .collect(),
            mapped_as: self.net.socket_addr().and_then(|addr| {
                self.owner.upgrade().and_then(|h| {
                    h.asmap().and_then(|m| {
                        let asn = m.mapped_as(addr.ip());
                        (asn != 0).then_some(asn)
                    })
                })
            }),
            handshake_complete: self.handshake_complete(),
            transport: self.transport(),
            time_offset_secs: if self.handshake_complete() {
                self.version_timestamp
                    .saturating_sub(self.connected_at.load(Ordering::Relaxed) as i64)
            } else {
                0
            },
            best_known: self.best_known(),
            version: self.version,
            conntime: self.conntime.load(Ordering::Relaxed),
            last_send,
            last_recv,
        }
    }
}

/// Core `m_downloading_since` (`None` while nothing is in flight) and the
/// request order of `vBlocksInFlight` for one peer.
#[doc(hidden)]
#[derive(Default)]
pub struct BlockDownload {
    since: Option<u64>,
    queue: VecDeque<BlockHash>,
}

#[doc(hidden)]
pub fn rand_ping_nonce() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    static N: AtomicU64 = AtomicU64::new(1);
    let seq = N.fetch_add(1, Ordering::Relaxed);
    let tick = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    tick.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(seq.wrapping_mul(0xBF58_476D_1CE4_E5B9))
        | 1
}

/// Core `ALL_NET_MESSAGE_TYPES` (protocol.h): the `bytesrecv_per_msg` keys.
/// Anything else, `reject` and `alert` included, is `*other*`.
const RECV_MSG_TYPES: &[&str] = &[
    "version",
    "verack",
    "addr",
    "addrv2",
    "sendaddrv2",
    "inv",
    "getdata",
    "merkleblock",
    "getblocks",
    "getheaders",
    "tx",
    "headers",
    "block",
    "getaddr",
    "mempool",
    "ping",
    "pong",
    "notfound",
    "filterload",
    "filteradd",
    "filterclear",
    "sendheaders",
    "feefilter",
    "sendcmpct",
    "cmpctblock",
    "getblocktxn",
    "blocktxn",
    "getcfilters",
    "cfilter",
    "getcfheaders",
    "cfheaders",
    "getcfcheckpt",
    "cfcheckpt",
    "wtxidrelay",
    "sendtxrcncl",
];

fn recv_msg_type(cmd: &str) -> &'static str {
    RECV_MSG_TYPES
        .iter()
        .copied()
        .find(|&t| t == cmd)
        .unwrap_or("*other*")
}

/// Insert or refresh `key` until `until`. A new key at `cap` first drops
/// expired entries, then the entry that expires soonest; one map has one
/// TTL, so that is the oldest. Core's rolling filters evict the same way
/// instead of refusing, so a flood of new keys cannot switch the map off.
fn insert_rolling<K: std::hash::Hash + Eq + Copy>(
    map: &mut HashMap<K, u64>,
    key: K,
    until: u64,
    now: u64,
    cap: usize,
) {
    if !map.contains_key(&key) && map.len() >= cap {
        map.retain(|_, t| *t > now);
        if map.len() >= cap {
            if let Some(oldest) = map.iter().min_by_key(|(_, t)| **t).map(|(k, _)| *k) {
                map.remove(&oldest);
            }
        }
    }
    map.insert(key, until);
}

/// Count at least Core's 24-byte header; `pong` must be ≥29 for `connect_nodes`.
#[doc(hidden)]
pub fn acct_bytes(cmd: &str, payload: u64) -> u64 {
    let n = payload.saturating_add(24);
    if cmd == "pong" {
        n.max(29)
    } else {
        n
    }
}

/// `(inbound, outbound)` among `peers`: `getnetworkinfo.connections_in` /
/// `connections_out` over a [`PeerHub::snapshot`].
pub fn connection_counts(peers: &[PeerInfo]) -> (u64, u64) {
    let inbound = peers.iter().filter(|p| p.inbound).count();
    (inbound as u64, (peers.len() - inbound) as u64)
}

/// `getnetworkinfo.timeoffset`: median VERSION offset of completed outbound peers.
/// Even counts use the upper middle. Inbound-only or empty is 0.
pub fn outbound_time_offset(peers: &[PeerInfo]) -> i64 {
    let mut offs: Vec<i64> = peers
        .iter()
        .filter(|p| !p.inbound && p.handshake_complete)
        .map(|p| p.time_offset_secs)
        .collect();
    if offs.is_empty() {
        return 0;
    }
    offs.sort_unstable();
    offs[offs.len() / 2]
}

/// RPC-facing snapshot.
#[derive(Clone, Debug)]
pub struct PeerInfo {
    pub id: u64,
    pub addr: SocketAddr,
    pub net: crate::NetAddr,
    /// Connection network reported by RPC and metrics.
    pub network: &'static str,
    pub addrbind: crate::NetAddr,
    pub subver: String,
    pub inbound: bool,
    pub services: u64,
    pub startingheight: i32,
    pub bytesrecv_per_msg: HashMap<String, u64>,
    pub bytessent_per_msg: HashMap<String, u64>,
    pub conn_type: PeerConnType,
    pub relay: bool,
    pub bip152_hb_to: bool,
    pub bip152_hb_from: bool,
    pub pingtime: Option<f64>,
    pub minping: Option<f64>,
    pub pingwait: Option<f64>,
    /// Unix seconds of last block from this peer (`0` = never).
    pub last_block: u64,
    /// Unix seconds of last accepted tx from this peer (`0` = never).
    pub last_transaction: u64,
    /// Unix seconds when this peer last first announced a block unknown to us (`0` = never).
    pub last_block_announcement: u64,
    /// Fee filter they sent us, sat/kvB (`0` = none).
    pub minfeefilter_sat_kvb: u64,
    /// `getpeerinfo.last_inv_sequence`.
    pub last_inv_sequence: u64,
    /// `getpeerinfo.inv_to_send` (queued tx INV count).
    pub inv_to_send: u32,
    /// `getpeerinfo.addr_processed`: addresses not dropped by the rate limit.
    pub addr_processed: u64,
    /// `getpeerinfo.addr_rate_limited`: addresses the rate limit dropped.
    pub addr_rate_limited: u64,
    /// Raw TCP bytes (`getpeerinfo.bytesrecv`), including BIP324 handshake.
    pub bytesrecv: u64,
    /// Raw TCP bytes (`getpeerinfo.bytessent`), including BIP324 handshake.
    pub bytessent: u64,
    /// RPC permission strings (`relay`, `noban`, …).
    pub permissions: Vec<String>,
    /// Block heights in flight from this peer (`getpeerinfo.inflight`).
    pub inflight: Vec<u32>,
    /// `getpeerinfo.mapped_as` when an asmap mapped this peer (omit/`None` otherwise).
    pub mapped_as: Option<u32>,
    /// VERSION+VERACK finished. Connecting rows stay false.
    pub handshake_complete: bool,
    /// `getpeerinfo.transport_protocol_type`.
    pub transport: crate::v1::Transport,
    /// VERSION clock minus connect time, seconds (`0` before handshake).
    pub time_offset_secs: i64,
    /// Best block this peer advertised (`None` until they send a header/block).
    pub best_known: Option<BlockHash>,
    /// VERSION protocol version (`0` before handshake).
    pub version: u32,
    /// Unix seconds the connection was created.
    pub conntime: u64,
    /// Unix seconds of the last byte written (`0` = never).
    pub last_send: u64,
    /// Unix seconds of the last byte read (`0` = never).
    pub last_recv: u64,
}

/// In-memory misbehavior key. Clearnet and CJDNS are the IP. Onion and I2P
/// are the 32-byte identity. The port is not part of the key.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiscourageKey {
    Ip(IpAddr),
    Onion([u8; 32]),
    I2p([u8; 32]),
}

impl DiscourageKey {
    pub fn from_net(net: crate::NetAddr) -> Option<Self> {
        match net {
            crate::NetAddr::Onion { pk, .. } => Some(Self::Onion(pk)),
            crate::NetAddr::I2p { dest, .. } => Some(Self::I2p(dest)),
            crate::NetAddr::Cjdns { ip, .. } => Some(Self::Ip(IpAddr::V6(ip))),
            crate::NetAddr::Name { .. } => None,
            crate::NetAddr::Ip(sock) => {
                let ip = sock.ip();
                if ip_skips_discourage(ip) {
                    None
                } else {
                    Some(Self::Ip(ip))
                }
            }
        }
    }
}

#[doc(hidden)]
pub fn ip_skips_discourage(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v) => v.is_loopback() || v.octets()[0] == 0,
        IpAddr::V6(v) => v.is_loopback(),
    }
}

#[doc(hidden)]
pub enum InvHeadersGrant {
    Denied,
    SyncPeer,
    PreSyncClaim(u64),
}

/// Temporary diversity connections require at least the normal 16-peer target.
pub const OUTBOUND_DIVERSITY_MIN_FULL_RELAY: usize = 16;
const OUTBOUND_NETWORK_PROBE_MEAN_SECS: f64 = 300.0;
const OUTBOUND_SURPLUS_PRUNE_SECS: u64 = 45;
const OUTBOUND_SURPLUS_MIN_AGE_SECS: u64 = 30;

#[derive(Default)]
struct OutboundMaintenance {
    next_probe: Option<u64>,
    next_prune: Option<u64>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct OutboundMaintenanceDue {
    pub probe: bool,
    pub prune: bool,
}

/// Coherent peer and dial accounting for automatic full-relay maintenance.
#[derive(Debug, Default)]
#[doc(hidden)]
pub struct OutboundSlots {
    /// Every live session (so a full-relay dial does not stick on an address
    /// that is already inbound, manual, or addr-fetch) and every in-flight
    /// dial. None of these is dialed again.
    pub busy: Vec<crate::NetAddr>,
    /// Live full-relay, block-relay and manual netgroups, plus pending dials.
    pub groups: Vec<crate::NetAddr>,
    /// Full-relay/manual destinations and pending dials; inbound and block-only
    /// sessions do not represent a network.
    pub represented: Vec<crate::NetAddr>,
    /// Live outbound full-relay sessions: the quota count.
    pub live: usize,
    /// Completed, non-disconnecting automatic full-relay sessions.
    pub successful: usize,
    /// In-flight dials that are not already a live session.
    pub pending: usize,
}

fn next_network_probe(now: u64) -> u64 {
    let mut random = [0; 8];
    getrandom::fill(&mut random).expect("CSPRNG for outbound network probe");
    let uniform = (u64::from_ne_bytes(random) as f64 + 1.0) / (u64::MAX as f64 + 1.0);
    let delay = (-uniform.ln() * OUTBOUND_NETWORK_PROBE_MEAN_SECS)
        .ceil()
        .max(1.0) as u64;
    now.saturating_add(delay)
}

#[derive(Default)]
struct InvHeadersSyncState {
    last: Option<(BlockHash, u64)>,
    next_id: u64,
}

#[allow(clippy::type_complexity)] // session table: live peers, manual hosts, dials
/// Thread-safe session table + addnode remembered addrs.
pub struct PeerHub {
    pub next_id: AtomicU64,
    pub live: RwLock<HashMap<u64, Arc<LivePeer>>>,
    /// One tx-relay inbound count-and-evict at a time, so two newcomers
    /// cannot both claim one victim.
    tx_relay_room: Mutex<()>,
    pub added: Mutex<HashSet<crate::NetAddr>>,
    /// Raw `addnode add` strings. Re-resolved on each redial so a Warnet name
    /// that is not in DNS yet is kept.
    pub manual_hosts: Mutex<HashSet<String>>,
    /// `--connect` hostnames that are not a [`crate::NetAddr`] (clearnet DNS).
    pub connect_hosts: Mutex<Vec<String>>,
    /// `--connect` targets given as a [`crate::NetAddr`] (IP, onion, I2P, CJDNS).
    pub connect_addrs: Mutex<Vec<crate::NetAddr>>,
    /// `--trust-peer` address. `addnode` of anyone else fails.
    trust_addr: Mutex<Option<crate::NetAddr>>,
    /// `--trust-peer` DNS host (`host:port`).
    trust_host: Mutex<Option<String>>,
    /// One current socket per hostname, for `--trust-peer` and `--connect`.
    host_sockets: Mutex<HashMap<String, SocketAddr>>,
    /// Outbound dials still before session registration, by target. The
    /// redial pass skips these, so a slow connect is not stacked every 2 s.
    pub dials_in_flight: Arc<Mutex<HashMap<String, InFlightCount>>>,
    outbound_maintenance: Mutex<OutboundMaintenance>,
    /// Addr-fetch `getaddr` replies (more than one address) that gave the
    /// book a row. A self-announce, or a reply with nothing to store, does
    /// not count.
    addrfetch_replies: AtomicU64,
    /// Addr-fetch sessions that gave the book at least one row, by target.
    /// A `--seed-node` wait reads its own seeds here, so a row from another
    /// peer does not end it.
    addrfetch_answered: Mutex<HashSet<crate::NetAddr>>,
    /// One stored permit when an addr-fetch reply is learned, so tip-follow
    /// can dial a book that was empty at catch-up.
    addrfetch_learned: Notify,
    /// Catch-up has seen an empty book and is about to wait for a row.
    dial_parked: Notify,
    /// Network P2P port used when a remembered host omits `:port`. `0` = unset.
    pub connect_default_port: AtomicU16,
    pub dial_tx: Mutex<Option<mpsc::UnboundedSender<DialRequest>>>,
    /// Peers we asked to send us compact (BIP152 HB, max 3, prefer outbound).
    pub hb_selected: Mutex<Vec<u64>>,
    /// `setmocktime` seconds; `0` means wall clock.
    pub mock_now: Arc<AtomicU64>,
    /// Counts the bytes of every P2P socket.
    net_totals: Arc<NetTotals>,
    /// Bumped by [`Self::set_mock_now`] so a live session runs its heartbeat
    /// on that call. A `watch` keeps the jump if it lands between waits.
    session_heartbeat: watch::Sender<u64>,
    /// Times a session has entered `on_heartbeat`. The wait, not the contract.
    #[cfg(debug_assertions)]
    heartbeat_laps: AtomicU64,
    /// Test hook. Runs once right before a heartbeat lists the peers for
    /// handshake timeouts ([`Self::set_before_handshake_list`]).
    #[cfg(debug_assertions)]
    before_handshake_list: Mutex<Option<crate::chain::TestHook>>,
    /// Outbound version nonces registered. Stays after the nonce is cleared.
    #[cfg(debug_assertions)]
    outbound_attempts: AtomicU64,
    /// Refill and stale-tip passes. The wait, not the peer-row contract.
    pass_skipped_pinned: AtomicU64,
    pass_not_stagnant: AtomicU64,
    pass_skipped_seeds_off: AtomicU64,
    pass_rotated: AtomicU64,
    pass_no_spare: AtomicU64,
    /// Count of sessions currently in headers-sync.
    pub headers_sync_peers: AtomicU64,
    /// Last inv hash that started headers sync with a not-yet-sync peer.
    last_inv_headers_sync: Mutex<InvHeadersSyncState>,
    /// Trusted inbound — do not disconnect a stalling headers-sync peer.
    pub noban: AtomicBool,
    /// Accept txs even when the node is blocks-only.
    pub relay_perm: AtomicBool,
    /// No outbound `feefilter` (relay all).
    pub forcerelay_perm: AtomicBool,
    /// Parallel compact-fill slots per block: up to 2 inbound + 1 outbound.
    pub cmpct_fills: Mutex<HashMap<BlockHash, (u8, bool)>>,
    cmpct_fills_released: AtomicU64,
    /// Version nonces of outbound sessions still in handshake (Core self-connect).
    pub pending_outbound_nonces: Mutex<HashSet<u64>>,
    /// Shared addrman for GetAddr responses (optional until node wires it).
    pub addrman: Mutex<Option<std::sync::Arc<Mutex<crate::seeds::AddrMan>>>>,
    /// Per-listen GetAddr cache: canonical bind + addrv2 → (cached_at, addrs).
    pub addr_response_cache: Mutex<HashMap<(SocketAddr, bool), (u64, Vec<(u32, crate::NetAddr)>)>>,
    /// VERSION/VERACK handshake timeout seconds. Default 60.
    pub peer_timeout_secs: AtomicU64,
    /// Core `m_peers_downloading_from`: sessions with a block in flight.
    pub peers_downloading_from: AtomicUsize,
    /// Live outbound full-relay catch-up sessions. Catch-up dials its own
    /// sessions outside `live`, so it reports their count here.
    catch_up_full_outbound: AtomicUsize,
    /// Held while a `getblockfrompeer` ask is sent and taken off the session
    /// that had it, so two sessions taking the same hash at once see each
    /// other's ask.
    operator_fetch: Mutex<()>,
    /// Serializes queuing a `getblockfrompeer` ask with removing older queued
    /// asks on other sessions and catch-up requeues, so two concurrent calls
    /// for one hash cannot cancel each other or resurrect an old ask over a
    /// newer one. Separate from `operator_fetch` because the restore RPC holds
    /// `seqsigwit_restores` across this call and the heartbeat takes
    /// `operator_fetch` before `seqsigwit_restores`.
    block_fetch_calls: Mutex<()>,
    /// Addresses we advertise (`getnetworkinfo.localaddresses`).
    external_endpoints: Mutex<Vec<ExternalEndpoint>>,
    pub p2p_onion: Mutex<Option<(String, u16)>>,
    tor_wallet_onions: Mutex<Vec<(String, u16)>>,
    tor_onions_down: AtomicBool,
    pub p2p_i2p: Mutex<Option<crate::NetAddr>>,
    /// Currently owned transient sources. Entries leave with their SAM session.
    active_i2p: Arc<Mutex<HashMap<[u8; 32], usize>>>,
    p2p_i2p_down: AtomicBool,
    /// P2P listen port used with advertised external IPs.
    pub listen_port: AtomicU16,
    tor_only_public_port: AtomicU16,
    /// Core `-discover`. Off: never self-announce, even with `--external-ip`.
    pub discover: AtomicBool,
    /// `--discover-from-peers` (default off): with no clearnet `--external-ip`,
    /// announce the IP a clearnet peer reports reaching us at.
    pub discover_from_peers: AtomicBool,
    /// Peer-reported sockets this node has announced, newest last. Each
    /// counts as its own address at that port only: a peer picks the IP it
    /// reports, so matching by IP would let it hide another node's address.
    discovered: Mutex<VecDeque<SocketAddr>>,
    /// Clearnet P2P bind (not onion-only loopback). Needed to gossip `--external-ip`.
    pub clearnet_listen: AtomicBool,
    pub cjdns_reachable: AtomicBool,
    cjdns_reportable: AtomicBool,
    proxies: Mutex<crate::socks::NetProxies>,
    /// Core `-i2psam`: I2P rows may enter addrman. Off, they are still relayed.
    i2p_reachable: AtomicBool,
    pruned: AtomicBool,
    asmap: Mutex<Option<Arc<crate::asmap::AsMap>>>,
    /// Tip-mode mempool for Core `EraseForPeer` on disconnect.
    pub mempool: Mutex<Option<Weak<crate::tx_relay::MempoolHub>>>,
    /// Core `-whitelist` / `-whitebind` grants (`getpeerinfo.permissions`).
    pub net_perms: Mutex<crate::net_permissions::NetPermTable>,
    /// Listeners accept only after startup publishes endpoints and permissions.
    inbound_open: tokio::sync::watch::Sender<bool>,
    #[cfg(debug_assertions)]
    pub(crate) inbound_policy_entries: AtomicUsize,
    /// Misbehavior keys → unix second the refusal ends. In memory only.
    pub discouraged_addrs: Mutex<HashMap<DiscourageKey, u64>>,
    /// Manual bans (`setban`): targets → expiry, persisted when the node
    /// wired a ban file with [`Self::set_ban_file`].
    pub bans: Mutex<crate::ban::BanList>,
    /// Netgroup → unix second a slot-loss refusal ends.
    pub discouraged_groups: Mutex<HashMap<u64, u64>>,
    /// This process's secret SipHash key for keyed netgroups (Core
    /// `nKeyedNetGroup`): inbound eviction orders peers by it.
    pub netgroup_key: std::hash::RandomState,
    /// Rate-limit disconnect key → unix second its strike ends.
    pub rate_strikes: Mutex<HashMap<DiscourageKey, u64>>,
    /// This node's version messages include `NODE_COMPACT_FILTERS`.
    ///
    /// Per hub, not process-wide: one process runs many nodes in tests, and
    /// only the node whose filters reached the tip may advertise the bit.
    pub compact_filters: AtomicBool,
    /// Inbound handshakes not yet VERSION/VERACK, by logical remote identity.
    incomplete_inbound: Mutex<HashMap<DiscourageKey, usize>>,
}

/// Why one outbound refill or stale-tip pass declined, or that it rotated
/// one full-relay peer. The count is only the wait.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboundPass {
    SkippedPinned,
    NotStagnant,
    SkippedSeedsOff,
    Rotated,
    NoSpare,
}

/// Per-kind totals from [`PeerHub::note_outbound_pass`].
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OutboundPassCounts {
    pub skipped_pinned: u64,
    pub not_stagnant: u64,
    pub skipped_seeds_off: u64,
    pub rotated: u64,
    pub no_spare: u64,
}

#[doc(hidden)]
pub fn canonical_bind(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => v6
            .ip()
            .to_ipv4_mapped()
            .map(|v4| SocketAddr::from((v4, v6.port())))
            .unwrap_or(addr),
        v4 => v4,
    }
}

#[doc(hidden)]
pub fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[doc(hidden)]
pub fn addr_sample_seed(bind: SocketAddr, now: u64) -> u64 {
    let bind = canonical_bind(bind);
    let mut s = mix64(now);
    s ^= mix64(u64::from(bind.port()));
    match bind.ip() {
        IpAddr::V4(v) => {
            s ^= mix64(u32::from_be_bytes(v.octets()).into());
        }
        IpAddr::V6(v) => {
            let o = v.octets();
            let mut hi = [0u8; 8];
            let mut lo = [0u8; 8];
            hi.copy_from_slice(&o[..8]);
            lo.copy_from_slice(&o[8..]);
            s ^= mix64(u64::from_be_bytes(hi));
            s ^= mix64(u64::from_be_bytes(lo));
        }
    }
    s
}

/// Cap on remembered peer-reported sockets (`--discover-from-peers`).
#[doc(hidden)]
pub const MAX_DISCOVERED_IPS: usize = 8;

/// This node's own addresses. A peer can gossip one back into
/// addrman or relay it in `addrv2`; neither a `getaddr` reply nor the relay
/// fan-out passes one on, so it never crosses to a link of another network.
pub(crate) struct OwnAddrs {
    onions: Vec<[u8; 32]>,
    i2p: Option<crate::NetAddr>,
    active_i2p: Arc<Mutex<HashMap<[u8; 32], usize>>>,
    ip_endpoints: Vec<SocketAddr>,
    discovered: Vec<SocketAddr>,
}

impl OwnAddrs {
    /// Another port can serve a different node; relay still hides the configured IP.
    fn contains_dial_endpoint(&self, addr: crate::NetAddr) -> bool {
        if let Some(sock) = addr.socket_addr() {
            let canon = SocketAddr::new(sock.ip().to_canonical(), sock.port());
            return self.ip_endpoints.contains(&canon) || self.discovered.contains(&canon);
        }
        self.contains(addr)
    }

    pub(crate) fn contains(&self, addr: crate::NetAddr) -> bool {
        match addr {
            crate::NetAddr::Onion { pk, .. } => self.onions.contains(&pk),
            crate::NetAddr::I2p { dest, .. } => {
                matches!(self.i2p, Some(crate::NetAddr::I2p { dest: own, .. }) if own == dest)
                    || self
                        .active_i2p
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .contains_key(&dest)
            }
            crate::NetAddr::Ip(sock) => {
                let canon = SocketAddr::new(sock.ip().to_canonical(), sock.port());
                self.has_ip(sock.ip()) || self.discovered.contains(&canon)
            }
            crate::NetAddr::Cjdns { ip, .. } => self.has_ip(IpAddr::V6(ip)),
            crate::NetAddr::Name { .. } => false,
        }
    }

    fn has_ip(&self, ip: IpAddr) -> bool {
        self.ip_endpoints
            .iter()
            .any(|own| own.ip() == ip.to_canonical())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalSocketNet {
    Ipv4,
    Ipv6,
    Cjdns,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SocketMatch {
    Exact,
    Fallback,
}

impl LocalSocketNet {
    fn match_ip(self, ip: IpAddr) -> Option<SocketMatch> {
        let is_cjdns = matches!(ip, IpAddr::V6(v) if crate::netaddr::is_cjdns_ip(v));
        match (self, is_cjdns) {
            (Self::Cjdns, true) => Some(SocketMatch::Exact),
            (Self::Ipv4, false) => Some(if ip.is_ipv4() {
                SocketMatch::Exact
            } else {
                SocketMatch::Fallback
            }),
            (Self::Ipv6, false) => Some(if ip.is_ipv6() {
                SocketMatch::Exact
            } else {
                SocketMatch::Fallback
            }),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SelfAnnounceLink {
    Ipv4,
    Ipv6,
    Cjdns,
    Tor,
    I2p,
    Unknown,
}

impl SelfAnnounceLink {
    /// The listen address this link may announce: a public IP on clearnet
    /// (preferring the link's own IP family before falling back to the other),
    /// an `fc00::/8` address on CJDNS, none on an overlay. On clearnet with
    /// no `--external-ip`, `--discover-from-peers` uses the IP the peer
    /// reported (`reported`).
    fn local_socket(self, hub: &PeerHub, reported: Option<IpAddr>) -> Option<SocketAddr> {
        match self {
            Self::Ipv4 => hub
                .advertise_local_socket_on(LocalSocketNet::Ipv4)
                .or_else(|| hub.peer_reported_socket(reported?)),
            Self::Ipv6 => hub
                .advertise_local_socket_on(LocalSocketNet::Ipv6)
                .or_else(|| hub.peer_reported_socket(reported?)),
            Self::Cjdns => hub.advertise_local_socket_on(LocalSocketNet::Cjdns),
            Self::Tor | Self::I2p | Self::Unknown => None,
        }
    }
}

/// The address a VERSION `addr_recv` names, kept only if it is a routable
/// clearnet IP. A CJDNS or unroutable report is never announced.
fn reported_local_ip(receiver: &Address) -> Option<IpAddr> {
    let ip = receiver.socket_addr().ok()?.ip().to_canonical();
    let cjdns = matches!(ip, IpAddr::V6(v) if crate::netaddr::is_cjdns_ip(v));
    (!cjdns && !crate::netaddr::clearnet_unroutable(ip)).then_some(ip)
}

#[doc(hidden)]
pub fn ip_is_advertisable(ip: &IpAddr, cjdns_reachable: bool) -> bool {
    if let IpAddr::V6(v) = ip {
        if crate::netaddr::is_cjdns_ip(*v) {
            return cjdns_reachable;
        }
    }
    !crate::netaddr::clearnet_unroutable(*ip)
}

/// Unfinished inbound handshakes one source may hold on ordinary TCP listeners.
pub const MAX_INCOMPLETE_INBOUND_PER_ADDR: usize = 8;

#[doc(hidden)]
pub struct IncompleteInbound {
    reservation: Option<(DiscourageKey, Weak<PeerHub>)>,
}

impl Drop for IncompleteInbound {
    fn drop(&mut self) {
        let Some((ip, hub)) = self.reservation.take() else {
            return;
        };
        let release = move || {
            let Some(hub) = hub.upgrade() else {
                return;
            };
            let mut map = hub
                .incomplete_inbound
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some(n) = map.get_mut(&ip) else {
                return;
            };
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&ip);
            }
        };
        if crate::reactor::on_tokio_worker() && !crate::reactor::in_blocking_region() {
            crate::reactor::queue_off_pool(release);
        } else {
            release();
        }
    }
}

/// Whether a manual ban target matches a live session. A session
/// dialed by hostname keys on its name, which no IP ban matches; for a
/// name the node resolved itself the session also carries the resolved
/// socket address, and the ban matches on that. A name resolved by a
/// proxy carries the placeholder address (an unspecified IP) and is
/// not matched: the node never learned its endpoint.
fn ban_matches_session(target: &crate::ban::BanTarget, p: &LivePeer) -> bool {
    if target.matches_net(p.net) {
        return true;
    }
    matches!(p.net, crate::NetAddr::Name { .. })
        && !p.addr.ip().is_unspecified()
        && target.matches_ip(p.addr.ip())
}

impl PeerHub {
    pub fn new() -> Arc<Self> {
        let mock_now = Arc::new(AtomicU64::new(0));
        Arc::new(Self {
            next_id: AtomicU64::new(0),
            live: RwLock::new(HashMap::new()),
            tx_relay_room: Mutex::new(()),
            added: Mutex::new(HashSet::new()),
            manual_hosts: Mutex::new(HashSet::new()),
            connect_hosts: Mutex::new(Vec::new()),
            connect_addrs: Mutex::new(Vec::new()),
            trust_addr: Mutex::new(None),
            trust_host: Mutex::new(None),
            host_sockets: Mutex::new(HashMap::new()),
            dials_in_flight: Arc::new(Mutex::new(HashMap::new())),
            outbound_maintenance: Mutex::new(OutboundMaintenance::default()),
            addrfetch_replies: AtomicU64::new(0),
            addrfetch_answered: Mutex::new(HashSet::new()),
            addrfetch_learned: Notify::new(),
            dial_parked: Notify::new(),
            connect_default_port: AtomicU16::new(0),
            dial_tx: Mutex::new(None),
            hb_selected: Mutex::new(Vec::new()),
            net_totals: Arc::new(NetTotals::new(Arc::clone(&mock_now))),
            mock_now,
            session_heartbeat: watch::channel(0).0,
            #[cfg(debug_assertions)]
            heartbeat_laps: AtomicU64::new(0),
            #[cfg(debug_assertions)]
            before_handshake_list: Mutex::new(None),
            #[cfg(debug_assertions)]
            outbound_attempts: AtomicU64::new(0),
            pass_skipped_pinned: AtomicU64::new(0),
            pass_not_stagnant: AtomicU64::new(0),
            pass_skipped_seeds_off: AtomicU64::new(0),
            pass_rotated: AtomicU64::new(0),
            pass_no_spare: AtomicU64::new(0),
            headers_sync_peers: AtomicU64::new(0),
            last_inv_headers_sync: Mutex::new(InvHeadersSyncState::default()),
            noban: AtomicBool::new(false),
            relay_perm: AtomicBool::new(false),
            forcerelay_perm: AtomicBool::new(false),
            cmpct_fills: Mutex::new(HashMap::new()),
            cmpct_fills_released: AtomicU64::new(0),
            pending_outbound_nonces: Mutex::new(HashSet::new()),
            addrman: Mutex::new(None),
            addr_response_cache: Mutex::new(HashMap::new()),
            peer_timeout_secs: AtomicU64::new(60),
            peers_downloading_from: AtomicUsize::new(0),
            catch_up_full_outbound: AtomicUsize::new(0),
            operator_fetch: Mutex::new(()),
            block_fetch_calls: Mutex::new(()),
            external_endpoints: Mutex::new(Vec::new()),
            p2p_onion: Mutex::new(None),
            tor_wallet_onions: Mutex::new(Vec::new()),
            tor_onions_down: AtomicBool::new(false),
            p2p_i2p: Mutex::new(None),
            active_i2p: Arc::new(Mutex::new(HashMap::new())),
            p2p_i2p_down: AtomicBool::new(false),
            listen_port: AtomicU16::new(0),
            tor_only_public_port: AtomicU16::new(0),
            discover: AtomicBool::new(true),
            discover_from_peers: AtomicBool::new(false),
            discovered: Mutex::new(VecDeque::new()),
            clearnet_listen: AtomicBool::new(true),
            cjdns_reachable: AtomicBool::new(false),
            cjdns_reportable: AtomicBool::new(false),
            proxies: Mutex::new(crate::socks::NetProxies::default()),
            i2p_reachable: AtomicBool::new(false),
            pruned: AtomicBool::new(false),
            asmap: Mutex::new(None),
            mempool: Mutex::new(None),
            net_perms: Mutex::new(crate::net_permissions::NetPermTable::default()),
            inbound_open: tokio::sync::watch::channel(true).0,
            #[cfg(debug_assertions)]
            inbound_policy_entries: AtomicUsize::new(0),
            discouraged_addrs: Mutex::new(HashMap::new()),
            bans: Mutex::new(crate::ban::BanList::default()),
            discouraged_groups: Mutex::new(HashMap::new()),
            netgroup_key: std::hash::RandomState::new(),
            rate_strikes: Mutex::new(HashMap::new()),
            compact_filters: AtomicBool::new(false),
            incomplete_inbound: Mutex::new(HashMap::new()),
        })
    }

    fn external_onion_may_share_loopback(
        &self,
        table: &crate::net_permissions::NetPermTable,
    ) -> bool {
        (table.onion_bind.is_none() || table.onion_bind_is_implicit)
            && self.external_onion().is_some()
    }

    /// Ordinary loopback may carry externally forwarded Tor peers.
    fn loopback_forwarded(&self, table: &crate::net_permissions::NetPermTable, ip: IpAddr) -> bool {
        ip.to_canonical().is_loopback() && self.external_onion_may_share_loopback(table)
    }

    /// An inbound `--net-permission` grant covers loopback while loopback
    /// inbound is forwarded Tor traffic, so the shared P2P listener
    /// drops it for every loopback peer. Startup warns on this.
    pub fn forwarded_loopback_drops_grants(&self) -> bool {
        let table = self.net_perms.lock().unwrap_or_else(|e| e.into_inner());
        self.loopback_forwarded(&table, IpAddr::from([127, 0, 0, 1]))
            && table
                .whitelist
                .iter()
                .any(|g| g.inbound && g.subnet.overlaps_loopback())
    }

    /// Inbound that a Tor forwarder delivers: the marked onion bind,
    /// or [`Self::loopback_forwarded`] on any bind but a `v1` wallet bind,
    /// which forwarders never reach. Every such peer shares the forwarder's
    /// address and netgroup.
    fn forwarded_ingress(&self, ip: IpAddr, bind: SocketAddr) -> bool {
        let table = self.net_perms.lock().unwrap_or_else(|e| e.into_inner());
        if table.onion_bind == Some(bind) {
            return true;
        }
        let v1_bind = table
            .whitebind
            .iter()
            .any(|g| g.addr == bind && g.flags.has(crate::net_permissions::NetPermissionFlags::V1));
        !v1_bind && self.loopback_forwarded(&table, ip)
    }

    /// Reserve an unfinished TCP handshake, or return `None` at the source cap.
    /// [`Self::forwarded_ingress`] uses the shared inbound slots only, because
    /// those peers share the forwarder's IP. The guard releases any source
    /// reservation.
    #[doc(hidden)]
    pub fn try_reserve_incomplete(
        self: &Arc<Self>,
        ip: IpAddr,
        bind: SocketAddr,
    ) -> Option<IncompleteInbound> {
        self.try_reserve_incomplete_net(
            crate::NetAddr::from_socket(SocketAddr::new(ip, 0)),
            crate::NetAddr::from_socket(bind),
        )
    }

    /// Reserve an unfinished handshake using its authenticated logical source.
    #[doc(hidden)]
    pub fn try_reserve_incomplete_net(
        self: &Arc<Self>,
        net: crate::NetAddr,
        bind: crate::NetAddr,
    ) -> Option<IncompleteInbound> {
        if let Some(addr) = net.socket_addr() {
            if bind
                .socket_addr()
                .is_some_and(|bind| self.forwarded_ingress(addr.ip(), bind))
            {
                return Some(IncompleteInbound { reservation: None });
            }
        }
        // Local IPs skip discouragement, but still have a handshake budget.
        let key = net
            .socket_addr()
            .map(|addr| DiscourageKey::Ip(addr.ip().to_canonical()))
            .or_else(|| DiscourageKey::from_net(net));
        let Some(key) = key else {
            return Some(IncompleteInbound { reservation: None });
        };
        let mut map = self
            .incomplete_inbound
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let n = map.entry(key).or_insert(0);
        if *n >= MAX_INCOMPLETE_INBOUND_PER_ADDR {
            return None;
        }
        *n += 1;
        Some(IncompleteInbound {
            reservation: Some((key, Arc::downgrade(self))),
        })
    }

    pub fn attach_mempool(&self, mp: &Arc<crate::tx_relay::MempoolHub>) {
        *self.mempool.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::downgrade(mp));
    }

    pub fn set_net_perms(&self, t: crate::net_permissions::NetPermTable) {
        *self.net_perms.lock().unwrap_or_else(|e| e.into_inner()) = t;
    }

    /// Close the listeners' accept loops until [`Self::publish_local_endpoints`].
    pub(crate) fn hold_inbound(&self) {
        self.inbound_open.send_replace(false);
    }

    /// Wait until listeners may accept, or the hub is gone.
    pub(crate) async fn wait_inbound_open(&self) {
        let mut open = self.inbound_open.subscribe();
        let _ = open.wait_for(|o| *o).await;
    }

    /// Admission attempts that entered the synchronous inbound policy check.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn inbound_policy_entries(&self) -> usize {
        self.inbound_policy_entries.load(Ordering::Acquire)
    }

    pub(crate) fn onion_bind(&self) -> Option<SocketAddr> {
        self.net_perms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .onion_bind
    }

    pub fn permission_flags(
        &self,
        addr: SocketAddr,
        inbound: bool,
        bind: SocketAddr,
    ) -> crate::net_permissions::NetPermissionFlags {
        let table = self.net_perms.lock().unwrap_or_else(|e| e.into_inner());
        let apply_whitelist = !(inbound
            && (table.onion_bind == Some(bind) || self.loopback_forwarded(&table, addr.ip())));
        table.flags_for_matched(addr.ip(), inbound, bind, apply_whitelist)
    }

    pub fn set_asmap(&self, m: Option<Arc<crate::asmap::AsMap>>) {
        *self.asmap.lock().unwrap_or_else(|e| e.into_inner()) = m;
    }

    pub fn asmap(&self) -> Option<Arc<crate::asmap::AsMap>> {
        self.asmap.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_peer_timeout_secs(&self, secs: u64) {
        self.peer_timeout_secs.store(secs.max(1), Ordering::Relaxed);
    }

    pub fn set_external_endpoints(&self, mut endpoints: Vec<ExternalEndpoint>) {
        let mut first_explicit = HashMap::new();
        for (index, endpoint) in endpoints.iter().enumerate() {
            let ExternalEndpoint::Explicit(_) = endpoint else {
                continue;
            };
            if let Some(host) = endpoint.host_key() {
                first_explicit.entry(host).or_insert(index);
            }
        }
        // A public port replaces the listen-port fallback in the host's first slot.
        for index in 0..endpoints.len() {
            if matches!(endpoints[index], ExternalEndpoint::Explicit(_)) {
                continue;
            }
            let Some(first) = endpoints[index]
                .host_key()
                .and_then(|host| first_explicit.get_mut(&host))
            else {
                continue;
            };
            if index < *first {
                endpoints.swap(index, *first);
                *first = index;
            }
        }
        endpoints.retain(|endpoint| {
            matches!(endpoint, ExternalEndpoint::Explicit(_))
                || !endpoint
                    .host_key()
                    .is_some_and(|host| first_explicit.contains_key(&host))
        });
        *self
            .external_endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = endpoints;
    }

    fn external_onion(&self) -> Option<ExternalEndpoint> {
        self.external_endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|endpoint| endpoint.onion_key().is_some())
            .cloned()
    }

    fn announced_external_onion(&self) -> Option<crate::NetAddr> {
        let port = self.listen_port.load(Ordering::Acquire);
        if !self.discover.load(Ordering::Relaxed) || port == 0 {
            return None;
        }
        Some(
            self.external_onion()?
                .with_listen_port(self.external_onion_port(port)),
        )
    }

    pub fn set_p2p_onion(&self, host: String, port: u16) {
        *self.p2p_onion.lock().unwrap_or_else(|e| e.into_inner()) = Some((host, port));
    }

    pub fn set_tor_wallet_onion(&self, host: String, port: u16) {
        let mut onions = self
            .tor_wallet_onions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        onions.retain(|(kept, _)| *kept != host);
        onions.push((host, port));
    }

    pub fn set_tor_onions_down(&self, down: bool) {
        self.tor_onions_down.store(down, Ordering::Relaxed);
    }

    fn tor_onions_up(&self) -> bool {
        !self.tor_onions_down.load(Ordering::Relaxed)
    }

    pub fn announced_p2p_onion(&self) -> Option<crate::NetAddr> {
        self.p2p_onion().filter(|_| self.tor_onions_up())
    }

    pub fn p2p_onion(&self) -> Option<crate::NetAddr> {
        let (host, port) = self
            .p2p_onion
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()?;
        format!("{host}:{port}").parse().ok()
    }

    pub fn set_p2p_i2p(&self, addr: crate::NetAddr) {
        if matches!(addr, crate::NetAddr::I2p { .. }) {
            *self.p2p_i2p.lock().unwrap_or_else(|e| e.into_inner()) = Some(addr);
        }
    }

    pub fn set_p2p_i2p_down(&self, down: bool) {
        self.p2p_i2p_down.store(down, Ordering::Relaxed);
    }

    pub fn announced_p2p_i2p(&self) -> Option<crate::NetAddr> {
        self.p2p_i2p()
            .filter(|_| !self.p2p_i2p_down.load(Ordering::Relaxed))
    }

    pub fn p2p_i2p(&self) -> Option<crate::NetAddr> {
        *self.p2p_i2p.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set_clearnet_listen(&self, on: bool) {
        self.clearnet_listen.store(on, Ordering::Relaxed);
    }

    pub fn set_cjdns_reachable(&self, on: bool) {
        self.cjdns_reachable.store(on, Ordering::Relaxed);
    }

    pub fn set_cjdns_reporting(&self, on: bool) {
        self.cjdns_reportable.store(on, Ordering::Relaxed);
    }

    pub fn set_proxies(&self, proxies: crate::socks::NetProxies) {
        *self.proxies.lock().unwrap_or_else(|e| e.into_inner()) = proxies;
    }

    pub fn proxies(&self) -> crate::socks::NetProxies {
        self.proxies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Core sets `NET_I2P` reachable only when `-i2psam` is configured.
    pub fn set_i2p_reachable(&self, on: bool) {
        self.i2p_reachable.store(on, Ordering::Relaxed);
        let am = self
            .addrman
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(am) = am {
            am.lock()
                .unwrap_or_else(|e| e.into_inner())
                .set_i2p_reachable(on);
        }
    }

    pub fn set_pruned(&self, on: bool) {
        self.pruned.store(on, Ordering::Relaxed);
    }

    pub fn is_pruned(&self) -> bool {
        self.pruned.load(Ordering::Relaxed)
    }

    /// Version, feeler, addr, and `getnetworkinfo` include `NODE_COMPACT_FILTERS`
    /// after this node's filters reach the tip.
    pub fn set_compact_filters_service(&self, on: bool) {
        self.compact_filters.store(on, Ordering::Release);
    }

    pub fn compact_filters_advertised(&self) -> bool {
        self.compact_filters.load(Ordering::Acquire)
    }

    /// Enable announcements once the endpoints and inbound policy are known.
    pub fn publish_local_endpoints(
        &self,
        port: u16,
        endpoints: Vec<ExternalEndpoint>,
        perms: crate::net_permissions::NetPermTable,
    ) {
        self.set_external_endpoints(endpoints);
        self.set_net_perms(perms);
        self.set_listen_port(port);
        self.inbound_open.send_replace(true);
    }

    pub fn set_listen_port(&self, port: u16) {
        self.listen_port.store(port, Ordering::Release);
    }

    /// Public Tor port when the only P2P listener is Tor's loopback target.
    pub fn set_tor_only_public_port(&self, port: u16) {
        self.tor_only_public_port.store(port, Ordering::Relaxed);
    }

    fn external_onion_port(&self, listen_port: u16) -> u16 {
        let public_port = self.tor_only_public_port.load(Ordering::Relaxed);
        if public_port == 0 {
            listen_port
        } else {
            public_port
        }
    }

    pub fn set_discover(&self, on: bool) {
        self.discover.store(on, Ordering::Relaxed);
    }

    /// Off also forgets the IPs announced while it was on.
    pub fn set_discover_from_peers(&self, on: bool) {
        self.discover_from_peers.store(on, Ordering::Relaxed);
        if !on {
            self.discovered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        }
    }

    /// `getnetworkinfo.localaddresses` rows.
    pub fn rpc_local_addresses(&self) -> Vec<(String, u16, i32)> {
        const LOCAL_MANUAL: i32 = 4;
        let port = self.listen_port.load(Ordering::Acquire);
        let onion_port = self.external_onion_port(port);
        let external = self
            .external_endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut rows: Vec<_> = external
            .iter()
            .filter(|endpoint| matches!(endpoint, ExternalEndpoint::BareOnion(_)))
            .map(|endpoint| {
                let addr = endpoint.with_listen_port(onion_port);
                (addr.host_str(), addr.port(), LOCAL_MANUAL)
            })
            .collect();
        if self.tor_onions_up() {
            rows.extend(
                self.tor_wallet_onions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .cloned()
                    .map(|(address, port)| (address, port, LOCAL_MANUAL)),
            );
        }
        if let Some(onion) = self.announced_p2p_onion() {
            rows.push((onion.host_str(), onion.port(), LOCAL_MANUAL));
        }
        if let Some(addr) = self.announced_p2p_i2p() {
            rows.push((addr.host_str(), addr.port(), LOCAL_MANUAL));
        }
        let show_ips = self.discover.load(Ordering::Relaxed) && port != 0;
        rows.extend(external.into_iter().filter_map(|endpoint| match endpoint {
            ExternalEndpoint::Explicit(addr)
                if show_ips || matches!(addr, crate::NetAddr::Onion { .. }) =>
            {
                Some((addr.host_str(), addr.port(), LOCAL_MANUAL))
            }
            ExternalEndpoint::BareIp(ip) if show_ips => Some((ip.to_string(), port, LOCAL_MANUAL)),
            _ => None,
        }));
        rows
    }

    /// Advertisable local socket for one link network: `fc00::/8` on
    /// CJDNS, or clearnet preferring the peer's IP family before falling back
    /// to the other.
    fn advertise_local_socket_on(&self, net: LocalSocketNet) -> Option<SocketAddr> {
        self.select_local_socket(|ip| net.match_ip(ip))
    }

    fn select_local_socket(
        &self,
        classify: impl Fn(IpAddr) -> Option<SocketMatch>,
    ) -> Option<SocketAddr> {
        if !self.discover.load(Ordering::Relaxed) || !self.clearnet_listen.load(Ordering::Relaxed) {
            return None;
        }
        let port = self.listen_port.load(Ordering::Acquire);
        if port == 0 {
            return None;
        }
        let external = self
            .external_endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let cjdns = self.cjdns_reachable.load(Ordering::Relaxed);
        let mut fallback = None;
        for endpoint in external.iter() {
            let Some(sock) = endpoint.with_listen_port(port).socket_addr() else {
                continue;
            };
            let ip = sock.ip().to_canonical();
            if !ip_is_advertisable(&ip, cjdns) {
                continue;
            }
            let sock = SocketAddr::new(ip, sock.port());
            match classify(ip) {
                Some(SocketMatch::Exact) => return Some(sock),
                Some(SocketMatch::Fallback) => {
                    fallback.get_or_insert(sock);
                }
                None => {}
            }
        }
        fallback
    }

    /// `ip`, as a clearnet peer reported it, at our listen port. Needs
    /// `--discover-from-peers` and the same gates as `--external-ip`.
    fn peer_reported_socket(&self, ip: IpAddr) -> Option<SocketAddr> {
        if !self.discover_from_peers.load(Ordering::Relaxed)
            || !self.discover.load(Ordering::Relaxed)
            || !self.clearnet_listen.load(Ordering::Relaxed)
        {
            return None;
        }
        let port = self.listen_port.load(Ordering::Acquire);
        if port == 0 {
            return None;
        }
        Some(SocketAddr::new(ip, port))
    }

    /// Remember an announced peer report as an own address.
    fn note_discovered(&self, sock: SocketAddr) {
        let mut seen = self.discovered.lock().unwrap_or_else(|e| e.into_inner());
        if !seen.contains(&sock) {
            if seen.len() == MAX_DISCOVERED_IPS {
                seen.pop_front();
            }
            seen.push_back(sock);
        }
    }

    pub fn peer_timeout_secs(&self) -> u64 {
        self.peer_timeout_secs.load(Ordering::Relaxed).max(1)
    }

    /// Attach the process addrman so inbound GetAddr can sample peers.
    ///
    /// Copies the I2P reachability bit onto that book. `learn_addrv2` stores
    /// only rows the book will dial.
    /// How many addr-fetch `getaddr` replies have been learned so far.
    pub fn addrfetch_replies(&self) -> u64 {
        self.addrfetch_replies.load(Ordering::Acquire)
    }

    /// Whether an addr-fetch session to `addr` has given the book a row.
    pub fn addrfetch_answered_by(&self, addr: crate::NetAddr) -> bool {
        self.addrfetch_answered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&addr)
    }

    pub(crate) fn note_addrfetch_rows(&self, source: crate::NetAddr) {
        self.addrfetch_answered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(source);
    }

    pub(crate) fn note_addrfetch_reply(&self) {
        self.addrfetch_replies.fetch_add(1, Ordering::Release);
        self.addrfetch_learned.notify_one();
    }

    /// Wakes when an addr-fetch `getaddr` reply of more than one address is learned.
    /// Tip-follow dials a book that was empty at catch-up.
    pub fn addrfetch_learned(&self) -> &Notify {
        &self.addrfetch_learned
    }

    /// Catch-up is parked on an empty book. The wait, not the dial target.
    #[doc(hidden)]
    pub fn note_dial_parked(&self) {
        self.dial_parked.notify_one();
    }

    /// Wakes once catch-up is inside the empty-book wait.
    #[doc(hidden)]
    pub fn dial_parked(&self) -> &Notify {
        &self.dial_parked
    }

    pub fn set_addrman(&self, am: std::sync::Arc<Mutex<crate::seeds::AddrMan>>) {
        let on = self.i2p_reachable.load(Ordering::Relaxed);
        am.lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_i2p_reachable(on);
        *self.addrman.lock().unwrap_or_else(|e| e.into_inner()) = Some(am);
    }

    /// Keyed id of one address for relay: its host and port, not its time or
    /// services. The key is this process's, so no peer can predict it.
    pub(crate) fn addr_relay_id(&self, addr: &bitcoin::p2p::address::AddrV2, port: u16) -> u64 {
        use std::hash::BuildHasher;
        self.netgroup_key.hash_one((addr, port))
    }

    /// Core `RelayAddress`: the one or two of `peers` that hear address `id`,
    /// the same ones for 24 hours. The period starts at another time of day
    /// for each address.
    pub(crate) fn addr_relay_peers<'a>(
        &self,
        id: u64,
        now: u64,
        peers: &'a [Arc<LivePeer>],
    ) -> impl Iterator<Item = &'a Arc<LivePeer>> {
        use std::hash::BuildHasher;
        const ROTATE_SECS: u64 = 24 * 60 * 60;
        let period = now.wrapping_add(id) / ROTATE_SECS;
        let draw = self.netgroup_key.hash_one((id, period));
        let mut ranked: Vec<_> = peers
            .iter()
            .map(|p| (self.netgroup_key.hash_one((draw, p.id)), p))
            .collect();
        ranked.sort_unstable_by_key(|(rank, _)| std::cmp::Reverse(*rank));
        let take = if draw & 1 == 0 { 1 } else { 2 };
        ranked.into_iter().take(take).map(|(_, p)| p)
    }

    /// Record how an outbound dial of `addr` ended, as catch-up does for its
    /// own dials. Only an address already in the book is touched. As in Core
    /// (`fCountFailure`), an unreachable address counts only while another
    /// outbound session is up: otherwise this node may be the one offline.
    pub(crate) fn note_dial_result(&self, addr: crate::NetAddr, failed: Option<&NetError>) {
        if matches!(failed, Some(NetError::Protocol("banned" | "discouraged"))) {
            return;
        }
        let v1_only = failed.is_some_and(NetError::peer_lacks_v2);
        if failed.is_some()
            && !v1_only
            && !self
                .live_peers()
                .iter()
                .any(|p| !p.inbound && p.handshake_complete())
        {
            return;
        }
        let g = self.addrman.lock().unwrap_or_else(|e| e.into_inner());
        let Some(am) = g.as_ref() else {
            return;
        };
        let mut book = am.lock().unwrap_or_else(|e| e.into_inner());
        if book.entry_of(&addr).is_none() {
            return;
        }
        if failed.is_some() {
            book.note_connect_failed_addr(addr, v1_only);
        } else {
            book.note_connected_addr(addr);
        }
    }

    /// Learn IPv4/IPv6/Tor v3/I2P/CJDNS rows from BIP155 `addrv2`.
    ///
    /// Rows for a net this process cannot dial are not stored. Unroutable
    /// clearnet is not stored. Relaying is separate and drops the same rows.
    /// `source` is the sending peer; its netgroup bounds how much of a full
    /// book it may replace. `now` is the node clock, used to reject a
    /// gossiped time outside Core's window. Returns how many of the rows the
    /// book holds afterwards: a row it already had counts, and a row it
    /// dropped (undialable, or a full book) does not.
    pub fn learn_addrv2(
        &self,
        source: crate::NetAddr,
        list: &[bitcoin::p2p::address::AddrV2Message],
        now: u64,
    ) -> usize {
        let own = self.own_addrs();
        let g = self.addrman.lock().unwrap_or_else(|e| e.into_inner());
        let Some(am) = g.as_ref() else {
            return 0;
        };
        let mut held = 0;
        let mut book = am.lock().unwrap_or_else(|e| e.into_inner());
        for a in list {
            if let Some(addr) = crate::NetAddr::from_addrv2(a) {
                if own.contains_dial_endpoint(addr)
                    || crate::netaddr::netaddr_unroutable_gossip(addr)
                {
                    continue;
                }
                book.add_gossiped_addr(addr, source, a.time, now, crate::seeds::MAX_ADDR_MAN);
                if book.entry_of(&addr).is_some() {
                    held += 1;
                }
            }
        }
        held
    }

    pub(crate) fn retain_i2p_source(&self, addr: crate::NetAddr) {
        if let crate::NetAddr::I2p { dest, .. } = addr {
            *self
                .active_i2p
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(dest)
                .or_default() += 1;
        }
    }

    pub(crate) fn release_i2p_source(&self, addr: crate::NetAddr) {
        if let crate::NetAddr::I2p { dest, .. } = addr {
            let mut active = self.active_i2p.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(count) = active.get_mut(&dest) {
                *count -= 1;
                if *count == 0 {
                    active.remove(&dest);
                }
            }
        }
    }

    /// Whether `addr` is one of this node's own addresses, which `getaddr`
    /// and `addrv2` relay never pass on.
    #[doc(hidden)]
    pub fn is_own_address(&self, addr: crate::NetAddr) -> bool {
        self.own_addrs().contains(addr)
    }

    pub(crate) fn own_addrs(&self) -> OwnAddrs {
        let external = self
            .external_endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let wallet = self
            .tor_wallet_onions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let onions = wallet
            .iter()
            .filter_map(|(host, port)| format!("{host}:{port}").parse().ok())
            .chain(self.p2p_onion())
            .filter_map(|addr| match addr {
                crate::NetAddr::Onion { pk, .. } => Some(pk),
                _ => None,
            })
            .chain(external.iter().filter_map(ExternalEndpoint::onion_key))
            .collect();
        let listen_port = self.listen_port.load(Ordering::Acquire);
        OwnAddrs {
            onions,
            i2p: self.p2p_i2p(),
            active_i2p: self.active_i2p.clone(),
            ip_endpoints: external
                .iter()
                .filter_map(|endpoint| endpoint.with_listen_port(listen_port).socket_addr())
                .map(|sock| SocketAddr::new(sock.ip().to_canonical(), sock.port()))
                .collect(),
            discovered: self
                .discovered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .copied()
                .collect(),
        }
    }

    /// Core GetAddr reply: per-listen cache (24h) of
    /// [`crate::peer::MAX_ADDR_TO_SEND`] / [`crate::peer::MAX_PCT_ADDR_TO_SEND`]
    /// of addrman. `v2` includes onion / i2p / CJDNS; v1 ADDR is clearnet `Ip`.
    pub fn addr_response_net(&self, bind: SocketAddr, v2: bool) -> Vec<(u32, crate::NetAddr)> {
        const CACHE_SECS: u64 = 24 * 60 * 60;
        let key = (canonical_bind(bind), v2);
        let now = self.now_secs();
        let own = self.own_addrs();
        let mut cache = self
            .addr_response_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((cached_at, addrs)) = cache.get(&key) {
            if now.saturating_sub(*cached_at) < CACHE_SECS {
                return addrs
                    .iter()
                    .copied()
                    .filter(|(_, a)| !own.contains(*a))
                    .collect();
            }
        }
        let am = {
            let g = self.addrman.lock().unwrap_or_else(|e| e.into_inner());
            g.clone()
        };
        let Some(am) = am else {
            return Vec::new();
        };
        // One lock for the snapshot, the sample, and the stamp: a concurrent
        // eviction cannot remove a sampled row between two lock sections.
        let mut g = am.lock().unwrap_or_else(|e| e.into_inner());
        let entries = g.entries();
        let addrs: Vec<crate::NetAddr> = entries
            .iter()
            .map(|e| e.addr)
            .filter(|a| v2 || matches!(a, crate::NetAddr::Ip(_)))
            .filter(|a| !crate::netaddr::netaddr_unroutable_gossip(*a))
            .filter(|a| !own.contains(*a))
            .collect();
        let n = addrs.len();
        let pct_cap = (n * crate::peer::MAX_PCT_ADDR_TO_SEND / 100).max(1);
        let cap = crate::peer::MAX_ADDR_TO_SEND.min(pct_cap).min(n);
        if cap == 0 {
            return Vec::new();
        }
        let mut idxs: Vec<usize> = (0..n).collect();
        let mut state = addr_sample_seed(key.0, now);
        for i in (1..idxs.len()).rev() {
            state = mix64(state);
            let j = (state as usize) % (i + 1);
            idxs.swap(i, j);
        }
        let sampled: Vec<crate::NetAddr> = idxs.iter().take(cap).map(|&i| addrs[i]).collect();
        g.stamp_missing_seen_for(&sampled, now);
        let mut out = Vec::with_capacity(cap);
        for addr in sampled {
            let last_seen = g.last_seen_of(&addr);
            out.push((crate::seeds::row_reply_time(last_seen, now), addr));
        }
        drop(g);
        cache.insert(key, (now, out.clone()));
        out
    }

    /// v1 ADDR view of [`Self::addr_response_net`] (clearnet `Ip` only).
    pub fn addr_response_for_bind(
        &self,
        bind: SocketAddr,
    ) -> Vec<(u32, bitcoin::p2p::address::Address)> {
        let services = crate::peer::local_service_flags(self.is_pruned(), Some(self));
        self.addr_response_net(bind, false)
            .into_iter()
            .filter_map(|(t, a)| {
                let crate::NetAddr::Ip(s) = a else {
                    return None;
                };
                Some((t, bitcoin::p2p::address::Address::new(&s, services)))
            })
            .collect()
    }

    /// Core: register local version nonce while an outbound handshake is open.
    pub fn note_outbound_nonce(&self, nonce: u64) {
        #[cfg(debug_assertions)]
        self.outbound_attempts.fetch_add(1, Ordering::Release);
        self.pending_outbound_nonces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(nonce);
    }

    /// Outbound handshakes that registered a version nonce.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn outbound_attempts(&self) -> u64 {
        self.outbound_attempts.load(Ordering::Acquire)
    }

    /// How many times a live session has entered its heartbeat.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn heartbeat_laps(&self) -> u64 {
        self.heartbeat_laps.load(Ordering::Acquire)
    }

    #[cfg(debug_assertions)]
    pub(crate) fn note_heartbeat_lap(&self) {
        self.heartbeat_laps.fetch_add(1, Ordering::Release);
    }

    /// One refill or stale-tip decision. Callers in the tip-follow loop.
    #[doc(hidden)]
    pub fn note_outbound_pass(&self, kind: OutboundPass) {
        let slot = match kind {
            OutboundPass::SkippedPinned => &self.pass_skipped_pinned,
            OutboundPass::NotStagnant => &self.pass_not_stagnant,
            OutboundPass::SkippedSeedsOff => &self.pass_skipped_seeds_off,
            OutboundPass::Rotated => &self.pass_rotated,
            OutboundPass::NoSpare => &self.pass_no_spare,
        };
        slot.fetch_add(1, Ordering::Release);
    }

    /// How many times each outbound pass has been recorded.
    #[doc(hidden)]
    pub fn outbound_pass_counts(&self) -> OutboundPassCounts {
        OutboundPassCounts {
            skipped_pinned: self.pass_skipped_pinned.load(Ordering::Acquire),
            not_stagnant: self.pass_not_stagnant.load(Ordering::Acquire),
            skipped_seeds_off: self.pass_skipped_seeds_off.load(Ordering::Acquire),
            rotated: self.pass_rotated.load(Ordering::Acquire),
            no_spare: self.pass_no_spare.load(Ordering::Acquire),
        }
    }

    pub fn clear_outbound_nonce(&self, nonce: u64) {
        self.pending_outbound_nonces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&nonce);
    }

    /// `false` means this inbound nonce matches an outbound handshake (self-connect).
    pub fn check_incoming_nonce(&self, nonce: u64) -> bool {
        !self
            .pending_outbound_nonces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&nonce)
    }

    /// BIP152: at most two inbound `getblocktxn` plus one outbound for a hash.
    /// Same-peer retry while that hash is already pending does not take a slot.
    pub fn try_cmpct_fill_slot(&self, hash: BlockHash, inbound: bool) -> bool {
        let mut g = self.cmpct_fills.lock().unwrap_or_else(|e| e.into_inner());
        let (n_in, has_out) = g.entry(hash).or_insert((0, false));
        if inbound {
            if *n_in >= 2 {
                return false;
            }
            *n_in = n_in.saturating_add(1);
            true
        } else if *has_out {
            false
        } else {
            *has_out = true;
            true
        }
    }

    pub fn clear_cmpct_fill(&self, hash: BlockHash) {
        self.cmpct_fills
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&hash);
    }

    pub fn release_cmpct_fill(&self, hash: BlockHash, inbound: bool) {
        let mut g = self.cmpct_fills.lock().unwrap_or_else(|e| e.into_inner());
        let Some((n_in, has_out)) = g.get_mut(&hash) else {
            return;
        };
        if inbound {
            *n_in = n_in.saturating_sub(1);
        } else {
            *has_out = false;
        }
        if *n_in == 0 && !*has_out {
            g.remove(&hash);
        }
        self.cmpct_fills_released.fetch_add(1, Ordering::Release);
    }

    /// Compact fills given up so far: another announcer may be asked.
    pub(crate) fn cmpct_fills_released(&self) -> u64 {
        self.cmpct_fills_released.load(Ordering::Acquire)
    }

    pub fn set_noban(&self, v: bool) {
        self.noban.store(v, Ordering::Relaxed);
    }

    /// Bypass low-work header anti-DoS.
    pub fn is_noban(&self) -> bool {
        self.noban.load(Ordering::Relaxed)
    }

    pub fn set_relay_perm(&self, v: bool) {
        self.relay_perm.store(v, Ordering::Relaxed);
    }

    /// P2P txs allowed while the node is blocks-only.
    pub fn is_relay_perm(&self) -> bool {
        self.relay_perm.load(Ordering::Relaxed)
    }

    pub fn set_forcerelay_perm(&self, v: bool) {
        self.forcerelay_perm.store(v, Ordering::Relaxed);
    }

    /// Operator `--always-relay`: skip `feefilter` and force-rebroadcast.
    pub fn is_forcerelay_perm(&self) -> bool {
        self.forcerelay_perm.load(Ordering::Relaxed)
    }

    /// Core `fPreferredDownload` counts `manual` (`addnode`, `--connect`)
    /// outbound peers, so a node dialled only that way can still replace a
    /// stalling headers-sync peer.
    #[doc(hidden)]
    pub fn is_preferred_download(p: &LivePeer) -> bool {
        matches!(
            p.conn_type,
            PeerConnType::OutboundFullRelay | PeerConnType::BlockRelay | PeerConnType::Manual
        )
    }

    /// Core: only one initial headers-sync peer unless the tip is within 24h.
    /// A peer already leaving must not take the slot: releasing it lets the
    /// drain take it again, and the session's unregister then finds no row.
    pub fn try_start_headers_sync(&self, peer: &LivePeer, now: u64, best_header_time: u64) -> bool {
        if peer.stop.load(Ordering::Relaxed)
            || peer.sync_started.load(Ordering::Relaxed)
            || !peer.can_serve_blocks()
        {
            return false;
        }
        let caught_up = now.saturating_sub(best_header_time) < 24 * 3600;
        if !caught_up {
            // Two sessions can observe 0 after a noban timeout; only one
            // extra getheaders (`p2p_initial_headers_sync` count==1).
            if self
                .headers_sync_peers
                .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return false;
            }
        } else {
            self.headers_sync_peers.fetch_add(1, Ordering::Relaxed);
        }
        peer.sync_started.store(true, Ordering::Relaxed);
        let timeout = crate::chain::headers_download_timeout_secs(now, best_header_time);
        peer.headers_sync_timeout.store(timeout, Ordering::Relaxed);
        true
    }

    /// Core inv-triggered extra headers-sync peer (at most one new peer per block).
    pub fn should_getheaders_for_inv(&self, peer: &LivePeer, hash: BlockHash) -> bool {
        !matches!(
            self.grant_inv_headers_sync(peer, hash),
            InvHeadersGrant::Denied
        )
    }

    #[doc(hidden)]
    pub fn grant_inv_headers_sync(&self, peer: &LivePeer, hash: BlockHash) -> InvHeadersGrant {
        if peer.sync_started.load(Ordering::Relaxed) {
            return InvHeadersGrant::SyncPeer;
        }
        if peer.inv_asked_headers.load(Ordering::Relaxed) {
            return InvHeadersGrant::Denied;
        }
        let mut state = self
            .last_inv_headers_sync
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.last.is_some_and(|(h, _)| h == hash) {
            return InvHeadersGrant::Denied;
        }
        state.next_id = state.next_id.wrapping_add(1);
        let claim_id = state.next_id;
        state.last = Some((hash, claim_id));
        peer.inv_asked_headers.store(true, Ordering::Relaxed);
        InvHeadersGrant::PreSyncClaim(claim_id)
    }

    #[doc(hidden)]
    pub fn release_inv_headers_sync(&self, peer: &LivePeer, hash: BlockHash, claim_id: u64) {
        let mut state = self
            .last_inv_headers_sync
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.last == Some((hash, claim_id)) {
            state.last = None;
        }
        peer.inv_asked_headers.store(false, Ordering::Relaxed);
    }

    /// End `peer`'s headers sync and release its slot. Only the caller that
    /// turns `sync_started` off releases it, so two heartbeats timing out the
    /// same sync release the slot once. The slot goes last: with an old tip,
    /// a sync that takes it next keeps its own deadline and getheaders mark.
    /// Returns whether this call ended the sync.
    #[doc(hidden)]
    pub fn end_headers_sync(&self, peer: &LivePeer) -> bool {
        if !peer.sync_started.swap(false, Ordering::Relaxed) {
            return false;
        }
        peer.headers_sync_timeout.store(0, Ordering::Relaxed);
        let _ = peer.take_awaiting_headers();
        self.headers_sync_peers.fetch_sub(1, Ordering::Relaxed);
        true
    }

    #[doc(hidden)]
    pub fn check_headers_sync_timeouts(&self, now: u64) {
        let n = self.headers_sync_peers.load(Ordering::Relaxed);
        if n != 1 {
            return;
        }
        let g = self.live.read().unwrap_or_else(|e| e.into_inner());
        let n_preferred = g
            .values()
            .filter(|p| Self::is_preferred_download(p))
            .count();
        for p in g.values() {
            if !p.sync_started.load(Ordering::Relaxed) {
                continue;
            }
            let deadline = p.headers_sync_timeout.load(Ordering::Relaxed);
            if deadline == 0 || now <= deadline {
                continue;
            }
            let stalling_pref = Self::is_preferred_download(p);
            if n_preferred.saturating_sub(stalling_pref as usize) < 1 {
                continue;
            }
            if p.session_noban() {
                // Another heartbeat may have timed this sync out since the
                // check above, and the peer may have started a new one. Only
                // the sync whose deadline was read here is ended: a restarted
                // sync holds 0 or a later deadline.
                let still_this_sync = p
                    .headers_sync_timeout
                    .compare_exchange(deadline, 0, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok();
                if still_this_sync && self.end_headers_sync(p) {
                    rbitcoin_log::info!("{}", crate::chain::headers_timeout_noban_log(p.id));
                }
            } else {
                rbitcoin_log::info!("{}", crate::chain::headers_timeout_disconnect_log(p.id));
                p.request_disconnect();
            }
        }
    }

    /// One day. Not a configuration flag.
    pub const DISCOURAGE_TTL_SECS: u64 = 24 * 60 * 60;
    /// Shorter than [`Self::DISCOURAGE_TTL_SECS`]. A netgroup that just lost
    /// an inbound slot cannot refill it immediately.
    pub const NETGROUP_SLOT_WAIT_SECS: u64 = 10 * 60;
    /// The in-memory set does not grow past this many addresses. A new one at
    /// the cap evicts the entry that expires first.
    pub const DISCOURAGE_CAP: usize = 10_000;
    /// A rate-limit strike counts toward the next one for this long.
    pub const RATE_STRIKE_SECS: u64 = 60 * 60;

    #[doc(hidden)]
    pub fn sweep_discouraged(&self, now: u64) {
        self.discouraged_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, until| *until > now);
        self.discouraged_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, until| *until > now);
    }

    /// Record `ip` until [`Self::DISCOURAGE_TTL_SECS`] from now. At the cap a
    /// new address evicts the oldest; an address already stored is refreshed.
    #[cfg(debug_assertions)]
    pub fn note_misbehavior_addr(&self, ip: IpAddr) {
        self.note_misbehavior_key(DiscourageKey::Ip(ip));
    }

    pub fn note_misbehavior_key(&self, key: DiscourageKey) {
        let now = self.now_secs();
        let until = now.saturating_add(Self::DISCOURAGE_TTL_SECS);
        let mut g = self
            .discouraged_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        insert_rolling(&mut g, key, until, now, Self::DISCOURAGE_CAP);
    }

    /// True when `ip` still has a strike from an earlier rate-limit
    /// disconnect; that strike is spent. Otherwise records one for
    /// [`Self::RATE_STRIKE_SECS`]. Expired strikes are dropped here. At
    /// [`Self::DISCOURAGE_CAP`] a new address evicts the oldest strike.
    pub fn note_rate_strike(&self, key: DiscourageKey) -> bool {
        let now = self.now_secs();
        let mut g = self.rate_strikes.lock().unwrap_or_else(|e| e.into_inner());
        g.retain(|_, until| *until > now);
        if g.remove(&key).is_some() {
            return true;
        }
        let until = now.saturating_add(Self::RATE_STRIKE_SECS);
        insert_rolling(&mut g, key, until, now, Self::DISCOURAGE_CAP);
        false
    }

    /// The netgroup that just lost an inbound slot waits
    /// [`Self::NETGROUP_SLOT_WAIT_SECS`].
    pub fn note_slot_evict(&self, group: u64) {
        let now = self.now_secs();
        let until = now.saturating_add(Self::NETGROUP_SLOT_WAIT_SECS);
        let mut g = self
            .discouraged_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        insert_rolling(&mut g, group, until, now, Self::DISCOURAGE_CAP);
    }

    /// Misbehavior key for this net. A slot-eviction netgroup stays inbound-only.
    pub fn net_discouraged(&self, net: crate::NetAddr) -> bool {
        DiscourageKey::from_net(net).is_some_and(|key| self.key_refused(key))
    }

    /// Drop every net a manual ban or a misbehavior key names. Each list is
    /// locked once, not once per row.
    pub fn retain_unrefused(&self, nets: &mut Vec<crate::NetAddr>) {
        {
            let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
            let now = self.now_secs();
            nets.retain(|net| !bans.is_banned_net(*net, now));
        }
        self.sweep_discouraged(self.now_secs());
        let g = self
            .discouraged_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        nets.retain(|net| !DiscourageKey::from_net(*net).is_some_and(|key| g.contains_key(&key)));
    }

    #[doc(hidden)]
    pub fn key_refused(&self, key: DiscourageKey) -> bool {
        let now = self.now_secs();
        self.sweep_discouraged(now);
        self.discouraged_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&key)
    }

    /// Exact-IP refusals and slot-eviction group pauses apply to every
    /// listener except `noban` sessions (manual bans are checked separately).
    /// [`Self::forwarded_ingress`] skips eviction group cooldowns at
    /// admission and ignores whitelist grants so forwarded Tor peers cannot
    /// inherit `noban` from loopback whitelist rules.
    #[doc(hidden)]
    pub fn inbound_discouraged(&self, addr: SocketAddr, bind: SocketAddr) -> bool {
        if self.is_noban()
            || self
                .permission_flags(addr, true, bind)
                .has(crate::net_permissions::NetPermissionFlags::NOBAN)
        {
            return false;
        }
        // `key_refused` drops expired rows.
        if self.key_refused(DiscourageKey::Ip(addr.ip())) {
            return true;
        }
        if self.forwarded_ingress(addr.ip(), bind) {
            return false;
        }
        let group = crate::netgroup::slot_pause_group(addr);
        self.discouraged_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&group)
            .is_some()
    }

    /// Apply inbound admission discouragement policy to the logical remote and
    /// local endpoints. Hub-wide `noban` and socket-matched `NOBAN` grants
    /// exempt discouragement and slot pauses (manual bans still apply).
    #[doc(hidden)]
    pub fn inbound_endpoint_discouraged(&self, endpoint: &PeerEndpoint) -> bool {
        use std::hash::BuildHasher;
        if let Some(addr) = endpoint.net.socket_addr() {
            if let Some(bind) = endpoint.addrbind.socket_addr() {
                return self.inbound_discouraged(addr, bind);
            }
        }
        if self.is_noban() {
            return false;
        }
        if self.net_discouraged(endpoint.net) {
            return true;
        }
        let group = self
            .netgroup_key
            .hash_one(DiscourageKey::from_net(endpoint.net));
        self.discouraged_groups
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&group)
    }

    /// Wire the manual ban list to `path` (the datadir's `banlist.json`)
    /// and load the entries stored there. Without this the list is
    /// in-memory only, as in tests.
    pub fn set_ban_file(&self, path: std::path::PathBuf) {
        let now = self.now_secs();
        self.bans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_file(path, now);
    }

    /// Add a manual ban ending at `banned_until` (unix seconds) and
    /// disconnect every live session it matches. A ban file write failure
    /// leaves the list unchanged and is reported to the caller.
    /// `bare_host` is the caller's target as written without a `/`: a
    /// bare host already covered by a banned subnet is already banned
    /// (Core's `IsBanned(CNetAddr)`), while a slashed target is an
    /// exact-key add even under a covering subnet. The coverage check
    /// runs here, under the same lock as the insert, so a subnet added
    /// concurrently cannot slip between the check and the add.
    pub fn ban_add(
        &self,
        target: crate::ban::BanTarget,
        banned_until: u64,
        bare_host: bool,
    ) -> Result<crate::ban::BanEntry, crate::ban::BanUpdateError> {
        self.ban_add_with(target, bare_host, |_| banned_until)
    }

    /// Ban for `secs` from the moment the add takes the ban lock, so a
    /// relative ban is never born expired while it waits on a slow
    /// update ahead of it.
    pub fn ban_add_relative(
        &self,
        target: crate::ban::BanTarget,
        secs: u64,
        bare_host: bool,
    ) -> Result<crate::ban::BanEntry, crate::ban::BanUpdateError> {
        self.ban_add_with(target, bare_host, |now| now.saturating_add(secs))
    }

    fn ban_add_with(
        &self,
        target: crate::ban::BanTarget,
        bare_host: bool,
        until: impl FnOnce(u64) -> u64,
    ) -> Result<crate::ban::BanEntry, crate::ban::BanUpdateError> {
        // The add and the live scan are one step under the ban lock:
        // publication takes the same lock (register_handshaken_net), so
        // a session being published while this runs is either refused
        // there or already in the table here and disconnected below.
        // The clock is read inside the lock, like the checks.
        let (result, ids) = {
            let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
            let now = self.now_secs();
            if bare_host {
                let covered = match &target {
                    crate::ban::BanTarget::V4 { addr, .. } => {
                        bans.is_banned_ip(std::net::IpAddr::V4(*addr), now)
                    }
                    crate::ban::BanTarget::V6 { addr, .. } => {
                        bans.is_banned_ip(std::net::IpAddr::V6(*addr), now)
                    }
                    _ => false,
                };
                // A repeat of the very change whose directory sync
                // failed is not a duplicate: it falls through to the
                // add, which retries the write. Any other covering
                // ban refuses here.
                if covered && !bans.pending_retry(&target) {
                    return Err(crate::ban::BanUpdateError::AlreadyBanned(
                        crate::ban::AlreadyBanned,
                    ));
                }
            }
            let banned_until = until(now);
            let result = bans.add(target, now, banned_until);
            // The scan runs whenever the change applied: a plain
            // success, or a directory-sync failure, which leaves the
            // ban in force. A rolled-back write disconnects nobody.
            // Read the clock again for the scan: the add can wait on
            // the file write, and a ban that expired in between
            // disconnects nobody.
            let now = self.now_secs();
            // A ban that is already inactive (it expires now) is listed
            // but enforces nothing, so it disconnects nobody: admission
            // would let the same endpoint straight back in.
            let applied = matches!(result, Ok(_) | Err(crate::ban::BanUpdateError::Unsynced(_)));
            let ids: Vec<u64> = if applied && banned_until > now {
                self.live_peers()
                    .into_iter()
                    .filter(|p| ban_matches_session(&target, p))
                    .map(|p| p.id)
                    .collect()
            } else {
                Vec::new()
            };
            (result, ids)
        };
        for id in ids {
            self.disconnect_id(id);
        }
        result
    }

    /// Lift one manual ban. `None` when the target is not banned.
    pub fn ban_remove(
        &self,
        target: crate::ban::BanTarget,
    ) -> Result<crate::ban::RemovedBan, crate::ban::BanUpdateError> {
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.now_secs();
        bans.remove(target, now)
    }

    /// Whether `target` is the change whose directory sync failed, so
    /// repeating it retries the write instead of failing as a
    /// duplicate.
    pub fn ban_pending_retry(&self, target: crate::ban::BanTarget) -> bool {
        self.bans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending_retry(&target)
    }

    /// Drop every manual ban. Returns how many entries were stored.
    pub fn ban_clear(&self) -> Result<usize, crate::ban::BanUpdateError> {
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.now_secs();
        bans.clear(now)
    }

    /// Current manual bans, oldest first, with expired entries swept,
    /// alongside the clock sample the sweep used, so callers compute
    /// remaining times against the same second.
    pub fn ban_list(&self) -> (u64, Vec<crate::ban::BanEntry>) {
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.now_secs();
        (now, bans.list(now))
    }

    /// A manual ban names this peer identity (subnet or overlay).
    pub fn net_banned(&self, net: crate::NetAddr) -> bool {
        // The clock is read under the lock: a sample taken before
        // waiting on a ban update could judge expiry against a second
        // the update has already moved past.
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.now_secs();
        bans.is_banned_net(net, now)
    }

    /// A manual ban names this inbound source address.
    pub fn ip_banned(&self, ip: IpAddr) -> bool {
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.now_secs();
        bans.is_banned_ip(ip, now)
    }

    /// A manual ban names this inbound endpoint. The identity is
    /// `endpoint.net`: a native I2P peer carries the placeholder
    /// `0.0.0.0:0` in `endpoint.addr`, so the address is checked only
    /// when it is a real one — an unspecified placeholder must not
    /// let a ban on `0.0.0.0` refuse every I2P peer, nor let a banned
    /// I2P destination pass as an unbanned placeholder.
    pub fn inbound_endpoint_banned(&self, endpoint: &PeerEndpoint) -> bool {
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.now_secs();
        bans.is_banned_net(endpoint.net, now)
            || (!endpoint.addr.ip().is_unspecified() && bans.is_banned_ip(endpoint.addr.ip(), now))
    }

    pub fn now_secs(&self) -> u64 {
        crate::v2::node_secs(&self.mock_now)
    }

    pub fn set_mock_now(&self, ts: u64) {
        self.mock_now.store(ts, Ordering::Relaxed);
        let g = self.live.read().unwrap_or_else(|e| e.into_inner());
        for p in g.values() {
            p.queue_self_announce_if_due();
        }
        drop(g);
        self.on_session_heartbeat();
        self.session_heartbeat
            .send_modify(|n| *n = n.wrapping_add(1));
    }

    /// The node clocks `setmocktime` sets besides `ChainHub::clock`: this
    /// hub's and `mempool`'s. Startup `mock_time` sets the same ones.
    pub fn set_mock_clocks(&self, mempool: &crate::tx_relay::MempoolHub, ts: u64) {
        self.set_mock_now(ts);
        mempool.note_mock_now(ts);
    }

    pub(crate) fn subscribe_session_heartbeat(&self) -> watch::Receiver<u64> {
        self.session_heartbeat.subscribe()
    }

    /// Session 50ms heartbeat: replace a stalling initial-headers-sync peer.
    pub fn on_session_heartbeat(&self) {
        let now = self.now_secs();
        self.check_headers_sync_timeouts(now);
        self.check_handshake_timeouts();
    }

    pub fn handshake_timed_out(&self, peer: &LivePeer, now: u64) -> bool {
        if peer.handshake_complete() {
            return false;
        }
        now.saturating_sub(peer.connected_at_secs()) >= self.peer_timeout_secs()
    }

    /// The clock is read after the peers are listed. A peer that registers
    /// after `setmocktime` moved the clock back would look timed out against
    /// a reading from before the move.
    pub fn check_handshake_timeouts(&self) {
        self.run_before_handshake_list();
        let live = self.live_peers();
        let now = self.now_secs();
        let mut timed_out: Vec<Arc<LivePeer>> = live
            .into_iter()
            .filter(|p| self.handshake_timed_out(p, now))
            .collect();
        timed_out.sort_unstable_by_key(|p| p.id);
        for p in &timed_out {
            rbitcoin_log::debug!(P2p, "{}", p.handshake_timeout_log());
        }
        for p in timed_out {
            let _ = self.disconnect_id(p.id);
        }
    }

    /// Test hook: `hook` runs once right before the next heartbeat lists the
    /// peers for handshake timeouts.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_before_handshake_list(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .before_handshake_list
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(hook));
    }

    fn run_before_handshake_list(&self) {
        #[cfg(debug_assertions)]
        {
            let hook = self
                .before_handshake_list
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
    }

    pub fn queue_pings(&self) {
        let g = self.live.read().unwrap_or_else(|e| e.into_inner());
        for p in g.values() {
            p.queue_ping();
        }
    }

    pub fn set_dialer(&self, tx: mpsc::UnboundedSender<DialRequest>) {
        *self.dial_tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    }

    pub fn dial_ready(&self) -> Result<DialReady<'_>, String> {
        let g = self.dial_tx.lock().unwrap_or_else(|e| e.into_inner());
        let tx = g
            .as_ref()
            .cloned()
            .ok_or_else(|| "no dialer attached".to_string())?;
        Ok(DialReady { hub: self, tx })
    }

    /// Placeholder row after TCP connect, before VERSION.
    pub fn register_connecting(
        self: &Arc<Self>,
        addr: SocketAddr,
        addrbind: SocketAddr,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        self.register_connecting_net(
            addr,
            crate::NetAddr::from_socket(addr),
            addrbind,
            inbound,
            conn_type,
        )
    }

    pub fn register_connecting_net(
        self: &Arc<Self>,
        addr: SocketAddr,
        net: crate::NetAddr,
        addrbind: SocketAddr,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        self.register_connecting_endpoint(
            PeerEndpoint {
                addr,
                net,
                addrbind: crate::NetAddr::from_socket(addrbind),
            },
            inbound,
            conn_type,
        )
    }

    /// Publish the logical endpoints before a peer starts its handshake.
    #[doc(hidden)]
    pub fn register_connecting_endpoint(
        self: &Arc<Self>,
        endpoint: PeerEndpoint,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        use bitcoin::p2p::address::Address;
        use bitcoin::p2p::ServiceFlags;
        let bind = endpoint
            .addrbind
            .socket_addr()
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
        let ver = VersionMessage {
            version: 0,
            services: ServiceFlags::NONE,
            timestamp: 0,
            receiver: Address::new(&endpoint.addr, ServiceFlags::NONE),
            sender: Address::new(&bind, ServiceFlags::NONE),
            nonce: 0,
            user_agent: String::new(),
            start_height: -1,
            relay: false,
        };
        self.register_with_id_net(
            self.next_id.fetch_add(1, Ordering::Relaxed),
            endpoint,
            &ver,
            inbound,
            conn_type,
        )
    }

    pub fn register(
        self: &Arc<Self>,
        addr: SocketAddr,
        addrbind: SocketAddr,
        ver: &VersionMessage,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        self.register_net(
            addr,
            crate::NetAddr::from_socket(addr),
            addrbind,
            ver,
            inbound,
            conn_type,
        )
    }

    pub fn register_net(
        self: &Arc<Self>,
        addr: SocketAddr,
        net: crate::NetAddr,
        addrbind: SocketAddr,
        ver: &VersionMessage,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let p = self.register_with_id_net(
            id,
            PeerEndpoint {
                addr,
                net,
                addrbind: crate::NetAddr::from_socket(addrbind),
            },
            ver,
            inbound,
            conn_type,
        );
        p.mark_handshake_complete();
        p.note_recv("version", 100);
        p.note_recv("verack", 0);
        p
    }

    pub fn register_with_id(
        self: &Arc<Self>,
        id: u64,
        addr: SocketAddr,
        addrbind: SocketAddr,
        ver: &VersionMessage,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        self.register_with_id_net(
            id,
            PeerEndpoint {
                addr,
                net: crate::NetAddr::from_socket(addr),
                addrbind: crate::NetAddr::from_socket(addrbind),
            },
            ver,
            inbound,
            conn_type,
        )
    }

    pub fn register_with_id_net(
        self: &Arc<Self>,
        id: u64,
        endpoint: PeerEndpoint,
        ver: &VersionMessage,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        self.insert_live(self.new_live(id, endpoint, ver, inbound, conn_type))
    }

    /// The row that replaces connecting row `from` after VERSION, under the
    /// same id. It keeps `from`'s `conntime`, negotiated flags and socket
    /// counters, and is complete before it is in the table, so no reader
    /// sees it half set.
    ///
    /// `None` when a manual ban names the endpoint: the ban check and
    /// the row swap are one step under the ban lock, and `ban_add`
    /// scans the live table under the same lock, so a ban added at any
    /// moment either refuses this publication or sees the published
    /// row and disconnects it. The caller drops the connecting row.
    pub fn register_handshaken_net(
        self: &Arc<Self>,
        from: &LivePeer,
        endpoint: PeerEndpoint,
        ver: &VersionMessage,
        conn_type: PeerConnType,
        counters: Arc<SocketCounters>,
    ) -> Option<Arc<LivePeer>> {
        let mut bans = self.bans.lock().unwrap_or_else(|e| e.into_inner());
        // The clock is read under the lock, as in the ban checks: a
        // sample taken before waiting on a ban update could refuse a
        // ban that has since expired.
        let now = self.now_secs();
        if bans.is_banned_net(endpoint.net, now) {
            return None;
        }
        // A session dialed by a hostname the node resolved itself
        // carries the resolved address in `endpoint.addr`: an IP ban
        // on that address refuses publication too. A proxy-resolved
        // name carries the unspecified placeholder and is not matched.
        if matches!(endpoint.net, crate::NetAddr::Name { .. })
            && !endpoint.addr.ip().is_unspecified()
            && bans.is_banned_ip(endpoint.addr.ip(), now)
        {
            return None;
        }
        let peer = self.new_live(from.id, endpoint, ver, from.inbound, conn_type);
        peer.conntime
            .store(from.conntime.load(Ordering::Relaxed), Ordering::Relaxed);
        if from.wants_addrv2() {
            peer.set_wants_addrv2();
        }
        if from.wtxid_relay() {
            peer.set_wtxid_relay();
        }
        match from.transport() {
            crate::v1::Transport::V1 => {
                peer.mark_v1_transport();
                peer.note_recv("version", 100);
                peer.note_recv("verack", 0);
            }
            crate::v1::Transport::V2 => {
                let version_payload = from.version_payload_len.load(Ordering::Relaxed);
                peer.note_recv_v2("version", crate::v2::V2_LONG_TYPE_LEN + version_payload);
                peer.note_recv_v2("verack", crate::v2::V2_LONG_TYPE_LEN);
            }
        }
        peer.attach_counters(counters);
        peer.mark_handshake_complete();
        self.drop_live(from.id);
        Some(self.insert_live(peer))
    }

    fn new_live(
        self: &Arc<Self>,
        id: u64,
        endpoint: PeerEndpoint,
        ver: &VersionMessage,
        inbound: bool,
        conn_type: PeerConnType,
    ) -> Arc<LivePeer> {
        let _ = self
            .next_id
            .fetch_max(id.saturating_add(1), Ordering::Relaxed);
        let services = ver.services.to_u64();
        let connected_at = self.now_secs();
        Arc::new(LivePeer {
            id,
            addr: endpoint.addr,
            net: endpoint.net,
            addrbind: endpoint.addrbind,
            subver: ver.user_agent.clone(),
            inbound,
            services,
            startingheight: ver.start_height,
            conn_type,
            relay: ver.relay,
            stop: AtomicBool::new(false),
            send_queue: Arc::default(),
            #[cfg(all(debug_assertions, feature = "testutil"))]
            send_budget_parks: AtomicUsize::new(0),
            getaddr_answered: AtomicBool::new(false),
            hb_to: AtomicBool::new(false),
            hb_from: AtomicBool::new(false),
            pending_sendcmpct: std::sync::atomic::AtomicU8::new(0),
            best_header_sent: Mutex::new(None),
            last_tip_offered: Mutex::new(None),
            best_known: Mutex::new(None),
            best_known_work: Mutex::new(None),
            recently_from: Mutex::new(HashSet::new()),
            inv_asked_headers: AtomicBool::new(false),
            sync_started: AtomicBool::new(false),
            headers_sync_timeout: AtomicU64::new(0),
            getheaders_sent_at: AtomicU64::new(0),
            tx_inv: Mutex::new(TxInvState::new()),
            taken_cmpct: Mutex::new(Vec::new()),
            ping_nonce_sent: AtomicU64::new(0),
            ping_start_secs: AtomicU64::new(0),
            ping_queued: AtomicBool::new(false),
            pong: PongSlot::new(),
            pingtime: Mutex::new(None),
            minping: Mutex::new(None),
            owner: Arc::downgrade(self),
            mock_now: Arc::clone(&self.mock_now),
            net_totals: Arc::clone(&self.net_totals),
            recv: Mutex::new(HashMap::new()),
            sent: Mutex::new(HashMap::new()),
            last_block: AtomicU64::new(0),
            last_transaction: AtomicU64::new(0),
            last_block_announcement: AtomicU64::new(0),
            minfeefilter_sat_kvb: AtomicU64::new(0),
            sent_feefilter_sat_kvb: AtomicI64::new(-1),
            mempool_sync: crate::mempool_sync::PeerMempoolSync::default(),
            socket_counters: Mutex::new(None),
            failed_cmpct: Mutex::new(HashSet::new()),
            inflight: Mutex::new(Vec::new()),
            block_download: Mutex::new(BlockDownload::default()),
            out_tx: Mutex::new(None),
            addr_bucket: Mutex::new(crate::peer::AddrTokenBucket::new(
                connected_at.saturating_mul(1000),
            )),
            addr_processed: AtomicU64::new(0),
            addr_rate_limited: AtomicU64::new(0),
            connected_at: AtomicU64::new(connected_at),
            conntime: AtomicU64::new(connected_at),
            netgroup: crate::netgroup::netgroup_net(endpoint.net, None),
            inv_gen_floor: AtomicU64::new(0),
            writer_abort: Mutex::new(None),
            tcp_shutdown: Mutex::new(None),
            handshake_complete: AtomicBool::new(false),
            wanted_services: AtomicBool::new(false),
            v2_transport_ready: AtomicBool::new(false),
            hb_body_fanned: Mutex::new(HashSet::new()),
            block_fetches: Mutex::new(BlockFetchState::default()),
            tip_follow: AtomicBool::new(false),
            v1_transport: AtomicBool::new(false),
            wants_addrv2: AtomicBool::new(false),
            addr_relay_asked: AtomicBool::new(false),
            addr_known: Mutex::new(CappedSet::new()),
            wtxid_relay: AtomicBool::new(false),
            version_payload_len: AtomicUsize::new(0),
            next_local_addr_send: AtomicU64::new(0),
            // The connecting placeholder's `receiver` is the peer's own socket.
            reported_local_ip: (!inbound && ver.version != 0)
                .then(|| reported_local_ip(&ver.receiver))
                .flatten(),
            version_timestamp: ver.timestamp,
            version: ver.version,
            #[cfg(debug_assertions)]
            decode_enqueued: AtomicUsize::new(0),
            #[cfg(debug_assertions)]
            held_front_queued: AtomicBool::new(false),
        })
    }

    fn insert_live(&self, peer: Arc<LivePeer>) -> Arc<LivePeer> {
        let id = peer.id;
        self.live
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, Arc::clone(&peer));
        rbitcoin_log::debug!(P2p, "Added connection peer={id}");
        peer
    }

    fn note_disconnected_outbound(&self, net: crate::NetAddr) {
        let am = {
            let g = self.addrman.lock().unwrap_or_else(|e| e.into_inner());
            g.clone()
        };
        let Some(am) = am else {
            return;
        };
        let now = self.now_secs().min(u64::from(u32::MAX)) as u32;
        am.lock()
            .unwrap_or_else(|e| e.into_inner())
            .note_disconnected_addr(net, now);
    }

    pub fn unregister(&self, id: u64) {
        if let Some(mp) = self
            .mempool
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(Weak::upgrade)
        {
            mp.erase_orphans_for_peer(id);
        }
        self.drop_live(id);
    }

    /// Remove `id`'s row. The handshake swap calls this alone: the
    /// provisional row never relayed a tx, and the handshaken peer keeps
    /// the id, so an orphan erase queued here would hit the live peer.
    fn drop_live(&self, id: u64) {
        let removed = self
            .live
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
        if let Some(p) = removed {
            // Core `FinalizeNode` calls `AddrMan::Connected` for a full
            // outbound peer after it is gone, so the time is refreshed at
            // disconnect, never while the session is live.
            if p.handshake_complete()
                && !p.inbound
                && matches!(
                    p.conn_type,
                    PeerConnType::OutboundFullRelay | PeerConnType::Manual
                )
            {
                self.note_disconnected_outbound(p.net);
            }
            p.release_all_cmpct();
            p.end_block_download();
            self.end_headers_sync(&p);
        }
        self.hb_selected
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|x| *x != id);
    }

    /// Core `m_num_wtxid_peers > 0`: a peer past its handshake negotiated
    /// wtxid relay. Stops at the first.
    pub fn has_wtxid_relay_peer(&self) -> bool {
        self.live
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|p| p.handshake_complete() && p.wtxid_relay())
    }

    /// Serializes `getblockfrompeer` takeovers. See `operator_fetch`.
    pub fn operator_fetch_guard(&self) -> std::sync::MutexGuard<'_, ()> {
        self.operator_fetch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Serializes queuing and catch-up requeueing of `getblockfrompeer` asks.
    pub(crate) fn fetch_block_calls_guard(&self) -> std::sync::MutexGuard<'_, ()> {
        self.block_fetch_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn live_peers(&self) -> Vec<Arc<LivePeer>> {
        let g = self.live.read().unwrap_or_else(|e| e.into_inner());
        g.values().cloned().collect()
    }

    /// Re-advertise BIP133 feefilter after IBD/minrelay change (skip block-relay / forcerelay).
    pub fn queue_feefilter_all(&self, sat_kvb: i64) {
        for s in self.live_peers() {
            if s.conn_type == PeerConnType::BlockRelay || s.session_forcerelay() {
                continue;
            }
            if let Some(tx) = s.writer() {
                if tx.send(NetworkMessage::FeeFilter(sat_kvb)).is_ok() {
                    s.note_sent_feefilter(sat_kvb);
                }
            }
        }
    }

    pub fn snapshot(&self) -> Vec<PeerInfo> {
        let now = self.now_secs();
        let g = self.live.read().unwrap_or_else(|e| e.into_inner());
        let mut v: Vec<_> = g
            .values()
            .filter(|p| {
                if p.stop.load(Ordering::SeqCst) {
                    return false;
                }
                // Connecting rows stay visible during BIP324 (EARLY_KEY_RESPONSE
                // may FIN the clone while the row is still the getpeerinfo target).
                // Completed sessions hide on TCP FIN (`mempool_reorg` disconnect_nodes).
                !p.handshake_complete() || !p.tcp_fin()
            })
            .map(|p| p.snapshot(now))
            .collect();
        v.sort_by_key(|p| p.id);
        v
    }

    /// Returns the bytes received and sent on every P2P socket since start.
    pub fn byte_totals(&self) -> NetBytes {
        self.net_totals.totals()
    }

    pub fn net_totals(&self) -> &Arc<NetTotals> {
        &self.net_totals
    }

    pub fn get(&self, id: u64) -> Option<Arc<LivePeer>> {
        self.live
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned()
    }

    pub fn addnode(&self, addr: SocketAddr, cmd: &str) -> Result<(), String> {
        self.addnode_net(crate::NetAddr::Ip(addr), cmd)
    }

    /// Core `AlreadyConnectedToHost` / `AlreadyConnectedToAddressPort`:
    /// `addnode` and the redial pass open no second session to an endpoint
    /// that is connected or still dialling, and the RPC still succeeds.
    #[doc(hidden)]
    pub fn dial_manual_target(&self, target: DialTarget) -> Result<(), String> {
        let ready = self.dial_ready()?;
        self.dial_manual_ready(&ready.tx, target)
    }

    fn dial_manual_ready(
        &self,
        tx: &mpsc::UnboundedSender<DialRequest>,
        target: DialTarget,
    ) -> Result<(), String> {
        if !target.has_key() {
            return Err(NO_NAME_KEY.to_string());
        }
        self.trust_allows_target(&target)?;
        // Claim before the live check: a dial registers its session before
        // it drops its claim, so no window shows the endpoint as neither.
        let Some(claim) = self.claim_dial(&target) else {
            return Ok(());
        };
        if self.is_target_live(&target) {
            return Ok(());
        }
        self.enqueue_dial(tx, target, PeerConnType::Manual, Some(claim))
    }

    pub fn addnode_net(&self, addr: crate::NetAddr, cmd: &str) -> Result<(), String> {
        let ready = self.dial_ready()?;
        self.trust_allows_spec(&addr.to_string())?;
        match cmd {
            "onetry" => self.dial_manual_ready(&ready.tx, DialTarget::from_net(addr)),
            "add" => {
                self.added
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(addr);
                let _ = self.dial_manual_ready(&ready.tx, DialTarget::from_net(addr));
                Ok(())
            }
            "remove" => {
                self.added
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&addr);
                self.disconnect_net(addr);
                Ok(())
            }
            other => Err(format!("unknown addnode command {other}")),
        }
    }

    /// `addnode` with the operator string. IP, onion, I2P, and CJDNS parse as
    /// [`crate::NetAddr`]. Anything else is clearnet DNS, resolved at dial,
    /// or by the proxy when `--proxy` is set.
    /// `add` keeps the string when DNS fails so a later redial can succeed.
    /// `onetry` fails if the name does not resolve now, except under
    /// `--proxy`, where it queues the name and returns `Ok`.
    pub fn addnode_host(&self, node: &str, cmd: &str, default_port: u16) -> Result<(), String> {
        let ready = self.dial_ready()?;
        ready.addnode_host(node, cmd, default_port)
    }

    fn addnode_host_ready(
        &self,
        tx: &mpsc::UnboundedSender<DialRequest>,
        node: &str,
        cmd: &str,
        default_port: u16,
    ) -> Result<(), String> {
        self.note_default_port(default_port);
        self.trust_allows_spec(node)?;
        match cmd {
            "onetry" => self.dial_resolved_ready(tx, node),
            "add" => {
                self.manual_hosts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(node.to_string());
                let _ = self.dial_resolved_ready(tx, node);
                Ok(())
            }
            "remove" => {
                self.manual_hosts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(node);
                if let Ok(target) = self.host_dial_target(node) {
                    self.disconnect_target(&target);
                }
                Ok(())
            }
            other => Err(format!("unknown addnode command {other}")),
        }
    }

    pub fn set_connect_hosts(&self, hosts: Vec<String>, default_port: u16) {
        self.note_default_port(default_port);
        *self.connect_hosts.lock().unwrap_or_else(|e| e.into_inner()) = hosts;
    }

    /// `--connect` targets that parse as a [`crate::NetAddr`]. The redial pass
    /// dials each one that has no live session, as Core keeps reconnecting
    /// every `-connect` address.
    pub fn set_connect_addrs(&self, addrs: Vec<crate::NetAddr>) {
        *self.connect_addrs.lock().unwrap_or_else(|e| e.into_inner()) = addrs;
    }

    /// Pin the sole peer. Further dials and `addnode` of any other address fail.
    pub fn set_trust_peer(&self, addr: Option<crate::NetAddr>, host: Option<String>) {
        if let Some(prev) = self
            .trust_host
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            if let Some(key) = self.host_key(&prev) {
                self.host_sockets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
            }
        }
        *self.trust_addr.lock().unwrap_or_else(|e| e.into_inner()) = addr;
        *self.trust_host.lock().unwrap_or_else(|e| e.into_inner()) = host;
    }

    /// Remember the socket the trusted hostname resolved to. A later answer
    /// replaces that socket.
    pub fn note_trust_resolved(&self, addr: SocketAddr) {
        let Some(host) = self
            .trust_host
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return;
        };
        self.note_host_resolved(&host, addr);
    }

    fn host_key(&self, node: &str) -> Option<String> {
        ensure_host_port(node, self.default_port_opt())
            .ok()
            .map(|key| key.to_ascii_lowercase())
    }

    /// Store `addr` as the current socket for `host`. Disconnect the previous
    /// socket when no remaining target still uses it.
    fn note_host_resolved(&self, host: &str, addr: SocketAddr) {
        let Some(key) = self.host_key(host) else {
            return;
        };
        let prev = {
            let mut map = self.host_sockets.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(key, addr)
        };
        let Some(prev) = prev.filter(|prev| *prev != addr) else {
            return;
        };
        if self.socket_still_current(prev) {
            return;
        }
        self.disconnect_addr(prev);
    }

    fn socket_still_current(&self, addr: SocketAddr) -> bool {
        if self
            .host_sockets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|kept| *kept == addr)
        {
            return true;
        }
        let pinned = *self.trust_addr.lock().unwrap_or_else(|e| e.into_inner());
        if pinned.is_some_and(|a| a == crate::NetAddr::Ip(addr)) {
            return true;
        }
        self.connect_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&crate::NetAddr::Ip(addr))
    }

    fn trust_current_socket(&self) -> Option<SocketAddr> {
        let host = self
            .trust_host
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()?;
        let key = self.host_key(&host)?;
        self.host_sockets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .copied()
    }

    /// Whether this live session is a `--connect` target: a manual connection
    /// to an address `--connect` names, to the socket a `--connect` hostname
    /// resolved to last, or (under `--proxy`) to a `--connect` hostname itself. `--trust-peer` is one too, because the node
    /// config adds the trusted address or name to `--connect`
    /// (`NodeConfig::seal_trust_peer`). An `addnode` target is not, unless
    /// `--connect` names it as well.
    ///
    /// Never waits on a lock, so a session task may call it: `None` while one
    /// of the tables is busy, and the caller asks again later.
    pub(crate) fn try_session_is_connect_peer(&self, session: &LivePeer) -> Option<bool> {
        if session.conn_type != PeerConnType::Manual {
            return Some(false);
        }
        if try_guard(&self.connect_addrs)?.contains(&session.net) {
            return Some(true);
        }
        let keys: Vec<String> = try_guard(&self.connect_hosts)?
            .iter()
            .filter_map(|host| self.host_key(host))
            .collect();
        if let crate::NetAddr::Name { id, port } = session.net {
            // Under `--proxy` the proxy resolves a `--connect` name, so the
            // session carries the name itself rather than a socket. The
            // port compares as a number: `peer.example:018444` dials 18444.
            let host = id.try_host()?;
            return Some(keys.iter().any(|key| {
                key.rsplit_once(':').is_some_and(|(key_host, key_port)| {
                    key_host == host && key_port.parse::<u16>() == Ok(port)
                })
            }));
        }
        let Some(socket) = session.net.socket_addr() else {
            return Some(false);
        };
        let sockets = try_guard(&self.host_sockets)?;
        Some(keys.iter().any(|key| sockets.get(key) == Some(&socket)))
    }

    /// True when `--trust-peer` is set and this live session is that peer.
    pub fn session_is_trusted_peer(&self, session: &LivePeer) -> bool {
        self.trust_label().is_some() && self.trust_allows_net(session.net).is_ok()
    }

    /// Same allow check as `addnode`, for a dial target that is already a [`crate::NetAddr`].
    pub fn trust_allows_net(&self, addr: crate::NetAddr) -> Result<(), String> {
        self.trust_allows_target(&DialTarget::from_net(addr))
    }

    /// Address or hostname named by `--trust-peer`, when the mode is on.
    pub fn trust_peer_label(&self) -> Option<String> {
        self.trust_label()
    }

    fn trust_label(&self) -> Option<String> {
        let addr = *self.trust_addr.lock().unwrap_or_else(|e| e.into_inner());
        let host = self
            .trust_host
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if addr.is_none() && host.is_none() {
            return None;
        }
        Some(addr.map(|a| a.to_string()).or(host).unwrap_or_default())
    }

    fn trust_allows_spec(&self, spec: &str) -> Result<(), String> {
        let Some(label) = self.trust_label() else {
            return Ok(());
        };
        if spec.eq_ignore_ascii_case(&label) {
            return Ok(());
        }
        let pinned = *self.trust_addr.lock().unwrap_or_else(|e| e.into_inner());
        if pinned.is_some_and(|addr| {
            ensure_host_port(spec, None)
                .ok()
                .and_then(|spec| spec.parse::<crate::NetAddr>().ok())
                == Some(addr)
        }) {
            return Ok(());
        }
        Err(format!("trust-peer allows only {label}"))
    }

    fn trust_allows_target(&self, target: &DialTarget) -> Result<(), String> {
        if self.trust_label().is_none() {
            return Ok(());
        }
        match target {
            DialTarget::Socket(addr) => {
                if self.trust_allows_spec(&addr.to_string()).is_ok() {
                    return Ok(());
                }
                if self.trust_current_socket() == Some(*addr) {
                    return Ok(());
                }
                self.trust_allows_spec(&addr.to_string())
            }
            DialTarget::Domain { host, port } => {
                let spec = format!("{host}:{port}");
                if self.trust_allows_spec(&spec).is_ok() || self.trust_allows_spec(host).is_ok() {
                    Ok(())
                } else {
                    self.trust_allows_spec(&spec)
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn note_default_port(&self, default_port: u16) {
        if default_port != 0 && self.connect_default_port.load(Ordering::Relaxed) == 0 {
            self.connect_default_port
                .store(default_port, Ordering::Relaxed);
        }
    }

    #[doc(hidden)]
    pub fn default_port_opt(&self) -> Option<u16> {
        let port = self.connect_default_port.load(Ordering::Relaxed);
        (port != 0).then_some(port)
    }

    #[doc(hidden)]
    pub fn host_dial_target(&self, node: &str) -> Result<DialTarget, String> {
        let with_port = ensure_host_port(node, self.default_port_opt())?;
        if let Ok(net) = parse_peer_net(&with_port) {
            return Ok(DialTarget::from_net(net));
        }
        if let Some(target) = self.proxied_domain_target(&with_port) {
            return Ok(target);
        }
        let addr =
            parse_peer_addr_with_port(node, self.default_port_opt()).map_err(|e| e.to_string())?;
        if self.trust_host_matches(node) {
            self.note_trust_resolved(addr);
        }
        Ok(DialTarget::Socket(addr))
    }

    /// `host:port` as a by-name target when `--proxy` is set, so the proxy
    /// resolves it. An IP literal needs no lookup and stays a socket.
    fn proxied_domain_target(&self, host_port: &str) -> Option<DialTarget> {
        self.proxies().dialer.proxy_for(crate::OnlyNet::Ipv4)?;
        if host_port.parse::<SocketAddr>().is_ok() {
            return None;
        }
        let (host, port) = host_port.rsplit_once(':')?;
        Some(DialTarget::Domain {
            host: host.to_string(),
            port: port.parse().ok()?,
        })
    }

    fn trust_host_matches(&self, node: &str) -> bool {
        let Some(host) = self
            .trust_host
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return false;
        };
        if node.eq_ignore_ascii_case(&host) {
            return true;
        }
        let Ok(with_port) = ensure_host_port(node, self.default_port_opt()) else {
            return false;
        };
        with_port.eq_ignore_ascii_case(&host)
    }

    fn dial_resolved_ready(
        &self,
        tx: &mpsc::UnboundedSender<DialRequest>,
        node: &str,
    ) -> Result<(), String> {
        let target = self.host_dial_target(node)?;
        match &target {
            DialTarget::Socket(addr) => {
                self.added
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(crate::NetAddr::from_socket(*addr));
            }
            DialTarget::Domain { .. } => {
                self.added
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(target.net_addr());
            }
        }
        self.dial_manual_ready(tx, target)
    }

    #[doc(hidden)]
    pub fn disconnect_target(&self, target: &DialTarget) -> bool {
        match target {
            DialTarget::Socket(addr) => {
                self.added
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&crate::NetAddr::from_socket(*addr));
                self.disconnect_addr(*addr)
            }
            DialTarget::Domain { .. } => {
                let Some(net) = target.known_net_addr() else {
                    return false;
                };
                self.added
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&net);
                self.disconnect_net(net)
            }
        }
    }

    /// Count an outbound dial to `target` until the guard drops. Taken when
    /// the dial is queued (a direct follow dial takes it before the TCP /
    /// SOCKS connect) and held until the session is registered or the dial
    /// fails, whichever path ends it.
    pub fn dial_in_flight(&self, target: &DialTarget) -> DialInFlight {
        let key = target.to_string();
        let net = target.net_addr();
        let _ = self
            .dials_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key.clone())
            .and_modify(|slot| slot.n += 1)
            .or_insert(InFlightCount { n: 1, net });
        DialInFlight {
            counts: Arc::clone(&self.dials_in_flight),
            key,
        }
    }

    /// [`Self::dial_in_flight`], or `None` when `target` already has a dial
    /// queued or connecting. Check and count are one step.
    #[doc(hidden)]
    pub fn claim_dial(&self, target: &DialTarget) -> Option<DialInFlight> {
        let key = target.to_string();
        let mut g = self
            .dials_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if g.contains_key(&key) {
            return None;
        }
        g.insert(
            key.clone(),
            InFlightCount {
                n: 1,
                net: target.net_addr(),
            },
        );
        Some(DialInFlight {
            counts: Arc::clone(&self.dials_in_flight),
            key,
        })
    }

    /// Targets with a dial queued or still connecting.
    pub fn in_flight_nets(&self) -> Vec<crate::NetAddr> {
        self.dials_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|slot| slot.net)
            .collect()
    }

    /// Queue one `typ` dial of `addr`.
    ///
    /// False when that target is already live, already in flight, or the
    /// dialer is gone. [`Self::claim_dial`] is the only gate, so a second
    /// call does not stack a connect.
    #[doc(hidden)]
    pub fn dial_once(&self, addr: crate::NetAddr, typ: PeerConnType) -> bool {
        let target = DialTarget::from_net(addr);
        let Some(claim) = self.claim_dial(&target) else {
            return false;
        };
        if self.is_target_live(&target) {
            return false;
        }
        let Ok(ready) = self.dial_ready() else {
            return false;
        };
        self.enqueue_dial(&ready.tx, target, typ, Some(claim))
            .is_ok()
    }

    #[doc(hidden)]
    pub fn is_target_live(&self, target: &DialTarget) -> bool {
        let peers = self.snapshot();
        match target {
            DialTarget::Socket(addr) => peers.iter().any(|p| p.net.socket_addr() == Some(*addr)),
            DialTarget::Domain { .. } => target
                .known_net_addr()
                .is_some_and(|net| peers.iter().any(|p| p.net == net)),
        }
    }

    #[doc(hidden)]
    pub fn remembered_redials(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .manual_hosts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        out.extend(
            self.connect_hosts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .cloned(),
        );
        out
    }

    /// One `manual` dial per resolved endpoint in this pass, as Core dials
    /// `-addnode` and `-connect`. `addnode add` and `--connect` of the same
    /// host share that dial, as do a `--connect` hostname and address that
    /// meet at one endpoint. A later pass dials again when the session is
    /// still not live. DNS lookup is synchronous; callers on a Tokio worker
    /// use [`Self::redial_remembered_off_runtime`].
    pub fn redial_remembered_with(&self, resolve: impl Fn(&str) -> Result<DialTarget, String>) {
        let mut seen = HashSet::<String>::new();
        let addrs = self
            .connect_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut targets = Vec::new();
        for host in self.remembered_redials() {
            let Ok(target) = resolve(&host) else {
                continue;
            };
            if let DialTarget::Socket(addr) = target {
                self.note_host_resolved(&host, addr);
            }
            targets.push(target);
        }
        targets.extend(addrs.into_iter().map(DialTarget::from_net));
        for target in targets {
            if !seen.insert(target.to_string()) {
                continue;
            }
            let _ = self.dial_manual_target(target);
        }
    }

    pub fn redial_remembered(&self) {
        self.redial_remembered_with(|node| self.host_dial_target(node));
    }

    /// `ToSocketAddrs` on the blocking pool so a slow resolver cannot stall
    /// the Tokio worker that owns the retry interval.
    pub async fn redial_remembered_off_runtime(self: &Arc<Self>) {
        let peers = Arc::clone(self);
        let _ = tokio::task::spawn_blocking(move || peers.redial_remembered()).await;
    }

    /// Select `id` as a BIP152 high-bandwidth peer (we send them sendcmpct(1)).
    /// Evicts the oldest inbound if we already have 3; never evict the last outbound
    /// when adding an inbound.
    pub fn maybe_select_hb(&self, id: u64) {
        let Some(peer) = self.get(id) else {
            return;
        };
        let inbound = peer.inbound;
        let mut sel = self.hb_selected.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = sel.iter().position(|x| *x == id) {
            sel.remove(pos);
            sel.push(id);
            return;
        }
        if sel.len() >= 3 {
            let evict_at = if inbound {
                // Prefer evicting an inbound; keep a lone outbound.
                let outbounds: Vec<usize> = sel
                    .iter()
                    .enumerate()
                    .filter(|(_, pid)| self.get(**pid).is_some_and(|p| !p.inbound))
                    .map(|(i, _)| i)
                    .collect();
                if outbounds.len() == 1 && outbounds[0] == 0 {
                    1
                } else {
                    0
                }
            } else {
                0
            };
            if evict_at < sel.len() {
                let evicted = sel.remove(evict_at);
                if let Some(p) = self.get(evicted) {
                    p.set_hb_to(false);
                    if let Some(out) = p.writer() {
                        let _ = out.send(NetworkMessage::SendCmpct(
                            bitcoin::p2p::message_compact_blocks::SendCmpct {
                                send_compact: false,
                                version: 2,
                            },
                        ));
                        p.pending_sendcmpct.store(0, Ordering::Relaxed);
                    } else {
                        p.pending_sendcmpct
                            .store(PendingSendCmpct::Lb as u8, Ordering::Relaxed);
                    }
                }
            }
        }
        sel.push(id);
        peer.set_hb_to(true);
        if let Some(out) = peer.writer() {
            let _ = out.send(NetworkMessage::SendCmpct(
                bitcoin::p2p::message_compact_blocks::SendCmpct {
                    send_compact: true,
                    version: 2,
                },
            ));
            peer.pending_sendcmpct.store(0, Ordering::Relaxed);
        } else {
            peer.pending_sendcmpct
                .store(PendingSendCmpct::Hb as u8, Ordering::Relaxed);
        }
    }

    pub fn addconnection(&self, addr: SocketAddr, typ: PeerConnType) -> Result<(), String> {
        if matches!(typ, PeerConnType::Inbound | PeerConnType::PrivateBroadcast) {
            return Err(format!("addconnection cannot create {}", typ.as_str()));
        }
        self.dial(addr, typ)
    }

    pub fn dial_net(&self, addr: crate::NetAddr, typ: PeerConnType) -> Result<(), String> {
        self.queue_dial(DialTarget::from_net(addr), typ)
    }

    /// Queue a dial, counted in flight from now on. A feeler is not counted:
    /// it registers no session, and its probe has no connect deadline, so a
    /// stuck one would block the redial pass for that endpoint.
    #[doc(hidden)]
    pub fn queue_dial(&self, target: DialTarget, typ: PeerConnType) -> Result<(), String> {
        self.trust_allows_target(&target)?;
        let in_flight = (typ != PeerConnType::Feeler).then(|| self.dial_in_flight(&target));
        self.send_dial(target, typ, in_flight)
    }

    /// Queue a dial. The request carries `in_flight` to the dial task; if it
    /// is never sent, dropping it ends the count.
    #[doc(hidden)]
    pub fn send_dial(
        &self,
        target: DialTarget,
        typ: PeerConnType,
        in_flight: Option<DialInFlight>,
    ) -> Result<(), String> {
        let ready = self.dial_ready()?;
        self.enqueue_dial(&ready.tx, target, typ, in_flight)
    }

    fn enqueue_dial(
        &self,
        tx: &mpsc::UnboundedSender<DialRequest>,
        target: DialTarget,
        typ: PeerConnType,
        in_flight: Option<DialInFlight>,
    ) -> Result<(), String> {
        self.trust_allows_target(&target)?;
        tx.send(DialRequest {
            target,
            typ,
            in_flight,
        })
        .map_err(|_| "dialer closed".to_string())
    }

    /// Outbound full-relay sessions eligible for stale-tip slot rotation.
    /// Empty when this hub is `noban` (functional keep-alive).
    pub fn outbound_full_relay_ids(&self) -> Vec<u64> {
        self.outbound_full_relay_rows()
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    }

    #[doc(hidden)]
    pub fn outbound_full_relay_rows(&self) -> Vec<(u64, crate::NetAddr)> {
        if self.is_noban() {
            return Vec::new();
        }
        let mut rows: Vec<(u64, crate::NetAddr)> = self
            .live_peers()
            .into_iter()
            .filter(|p| p.conn_type == PeerConnType::OutboundFullRelay && !p.inbound)
            .map(|p| (p.id, p.net))
            .collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        rows
    }

    /// Catch-up's live outbound full-relay session count (0 when it ends).
    pub fn set_catch_up_full_outbound(&self, n: usize) {
        self.catch_up_full_outbound.store(n, Ordering::Relaxed);
    }

    /// Core `GetFullOutboundConnCount`: outbound full-relay sessions past
    /// VERSION (`fSuccessfullyConnected`), catch-up's included. A row still
    /// in the handshake does not count. Not `noban`-gated.
    pub fn full_outbound_count(&self) -> usize {
        let hub = self
            .live_peers()
            .into_iter()
            .filter(|p| {
                p.conn_type == PeerConnType::OutboundFullRelay
                    && !p.inbound
                    && p.handshake_complete()
            })
            .count();
        hub + self.catch_up_full_outbound.load(Ordering::Relaxed)
    }

    /// Nets whose netgroup an automatic outbound dial may not share, as
    /// Core's `outbound_ipv46_peer_netgroups`: live outbound full-relay,
    /// block-relay, and manual sessions, and in-flight dials. Inbound,
    /// addr-fetch, and feeler sessions take no group: an attacker can open
    /// inbound connections for free.
    pub fn outbound_group_nets(&self) -> Vec<crate::NetAddr> {
        let mut nets: Vec<crate::NetAddr> = self
            .live_peers()
            .into_iter()
            .filter(|p| {
                matches!(
                    p.conn_type,
                    PeerConnType::OutboundFullRelay
                        | PeerConnType::BlockRelay
                        | PeerConnType::Manual
                )
            })
            .map(|p| p.net)
            .collect();
        nets.extend(self.in_flight_nets());
        nets
    }

    /// Persistent deadlines, sampled by tip-follow's ordinary refill wake.
    /// A due probe is paced even when no eligible network can be attempted.
    #[doc(hidden)]
    pub fn outbound_maintenance_due(&self) -> OutboundMaintenanceDue {
        let now = self.now_secs();
        let mut state = self
            .outbound_maintenance
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let probe = state.next_probe.is_some_and(|due| now >= due);
        let prune = state.next_prune.is_some_and(|due| now >= due);
        if probe || state.next_probe.is_none() {
            state.next_probe = Some(next_network_probe(now));
        }
        if prune || state.next_prune.is_none() {
            state.next_prune = Some(now.saturating_add(OUTBOUND_SURPLUS_PRUNE_SECS));
        }
        OutboundMaintenanceDue { probe, prune }
    }

    /// Prune only a successful automatic surplus. Sole full/manual network
    /// representatives and active headers requests are protected. The least
    /// useful candidate must be older than 30s and have no blocks in flight;
    /// otherwise this pass defers rather than selecting another victim.
    pub fn evict_extra_full_relay(&self, target: usize) -> Option<u64> {
        if self.is_noban() {
            return None;
        }
        let rows: Vec<_> = self
            .live_peers()
            .into_iter()
            .filter(|p| !p.inbound && !p.stop.load(Ordering::Relaxed))
            .collect();
        let full: Vec<_> = rows
            .iter()
            .filter(|p| p.conn_type == PeerConnType::OutboundFullRelay && p.handshake_complete())
            .collect();
        if full.len() <= target {
            return None;
        }
        let mut represented = HashMap::new();
        for p in &rows {
            if matches!(
                p.conn_type,
                PeerConnType::OutboundFullRelay | PeerConnType::Manual
            ) {
                *represented
                    .entry(crate::OnlyNet::of(p.net))
                    .or_insert(0usize) += 1;
            }
        }
        let victim = full
            .into_iter()
            .filter(|p| {
                !p.is_awaiting_headers()
                    && represented
                        .get(&crate::OnlyNet::of(p.net))
                        .copied()
                        .unwrap_or(0)
                        > 1
            })
            .min_by_key(|p| {
                (
                    p.last_block_announcement.load(Ordering::Relaxed),
                    std::cmp::Reverse(p.id),
                )
            })?;
        let now = self.now_secs();
        if now.saturating_sub(victim.conntime.load(Ordering::Relaxed))
            <= OUTBOUND_SURPLUS_MIN_AGE_SECS
            || !victim
                .inflight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
            || !victim
                .block_download
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .queue
                .is_empty()
        {
            return None;
        }
        self.disconnect_id(victim.id).then_some(victim.id)
    }

    /// One capacity view across the dial-to-session handoff. The live table
    /// stays read-locked while pending dials are captured, so a connection
    /// cannot register and release its dial guard between the two reads.
    pub fn outbound_slots(&self) -> OutboundSlots {
        let live = self.live.read().unwrap_or_else(|e| e.into_inner());
        let dials = self
            .dials_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut slots = OutboundSlots::default();
        for peer in live.values() {
            if !slots.busy.contains(&peer.net) {
                slots.busy.push(peer.net);
            }
            if matches!(
                peer.conn_type,
                PeerConnType::OutboundFullRelay | PeerConnType::BlockRelay | PeerConnType::Manual
            ) {
                slots.groups.push(peer.net);
            }
            if peer.inbound {
                continue;
            }
            if peer.conn_type == PeerConnType::OutboundFullRelay {
                slots.live += 1;
                if peer.handshake_complete() && !peer.stop.load(Ordering::Relaxed) {
                    slots.successful += 1;
                }
            }
            if matches!(
                peer.conn_type,
                PeerConnType::OutboundFullRelay | PeerConnType::Manual
            ) && !peer.stop.load(Ordering::Relaxed)
            {
                slots.represented.push(peer.net);
            }
        }
        slots.pending = dials
            .values()
            .filter(|dial| !slots.busy.contains(&dial.net))
            .count();
        for dial in dials.values() {
            if !slots.busy.contains(&dial.net) {
                slots.busy.push(dial.net);
            }
            slots.groups.push(dial.net);
            slots.represented.push(dial.net);
        }
        slots
    }

    /// Overlay identity of live outbound full-relay peers (exclude for redial).
    pub fn live_outbound_full_relay_nets(&self) -> Vec<crate::NetAddr> {
        let mut rows: Vec<(u64, crate::NetAddr)> = self
            .live_peers()
            .into_iter()
            .filter(|p| p.conn_type == PeerConnType::OutboundFullRelay && !p.inbound)
            .map(|p| (p.id, p.net))
            .collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        rows.into_iter().map(|(_, a)| a).collect()
    }

    /// Core `PeerManager::FetchBlock`: queue a `getdata` for `hash` on the
    /// session `id` (`getpeerinfo.id`). The session's heartbeat sends it, so
    /// the ask joins that session's blocks in flight and the body takes the
    /// normal receive path. The caller checks the header and the body.
    pub fn fetch_block_from(&self, id: u64, hash: BlockHash) -> Result<(), FetchBlockError> {
        let _serial = self.fetch_block_calls_guard();
        let p = self.fetch_peer(id)?;
        if !p.queue_block_fetch(hash) {
            return Err(FetchBlockError::QueueFull);
        }
        // A newer operator request supersedes older unsent asks on other
        // sessions. If this session already has the hash in flight, the
        // takeover is complete now; otherwise an in-flight download elsewhere
        // keeps running until this session's `getdata` actually goes out, so
        // a full budget or catch-up cannot leave the hash unfetched.
        let target_in_flight = p.block_download_owns(&hash);
        for other in self.live_peers() {
            if other.id == p.id {
                continue;
            }
            if other.block_fetch_queued(&hash) {
                other.finish_block_fetch(&hash);
            }
            if target_in_flight && other.block_fetch_pending(&hash) {
                other.drop_block_request(&hash);
                other.note_block_ask_moved(hash);
            }
        }
        Ok(())
    }

    /// The session `id` a `getblockfrompeer` ask could go to: live,
    /// handshaken, `NODE_WITNESS`, with a writer and a tip-follow heartbeat.
    /// Checked before any pin or fetch.
    pub fn fetch_peer(&self, id: u64) -> Result<Arc<LivePeer>, FetchBlockError> {
        let Some(p) = self.get(id) else {
            return Err(FetchBlockError::NoPeer);
        };
        if p.stop.load(Ordering::SeqCst) || !p.handshake_complete() {
            return Err(FetchBlockError::NoPeer);
        }
        if p.services & bitcoin::p2p::ServiceFlags::WITNESS.to_u64() == 0 {
            return Err(FetchBlockError::PreSegwit);
        }
        if p.writer().is_none() || !p.tip_follow() {
            return Err(FetchBlockError::NotFullyConnected);
        }
        Ok(p)
    }

    pub fn disconnect_id(&self, id: u64) -> bool {
        let Some(p) = self.get(id) else {
            return false;
        };
        // Do not abort the session. It still has to apply frames already
        // read; aborting it forgets those getdata asks.
        p.wake_for_disconnect();
        // Handshake never finished: nothing will drain, so drop the row now.
        // A handshaken session unregisters when it returns. Doing it here
        // releases headers-sync and download slots that the drain takes again.
        if !p.handshake_complete() {
            self.unregister(id);
        }
        true
    }

    /// Disconnect one unprotected inbound when inbound slots are full.
    pub fn try_evict_inbound(&self) -> bool {
        self.evict_inbound_from(|_| true, "inbound full")
    }

    /// Core `MaybeDisconnectForTxRelayCapacity`: past
    /// [`crate::peer_dos::FULL_RELAY_INBOUND_PCT`] of `max_inbound`, a
    /// tx-relaying `newcomer` evicts another tx-relaying inbound. `false` when
    /// every other one is protected and `newcomer` must go instead.
    #[doc(hidden)]
    pub fn make_room_for_tx_relay_inbound(&self, newcomer: &LivePeer, max_inbound: usize) -> bool {
        if !newcomer.relay {
            return true;
        }
        let _room = self.tx_relay_room.lock().unwrap_or_else(|e| e.into_inner());
        let cap = max_inbound * crate::peer_dos::FULL_RELAY_INBOUND_PCT / 100;
        let tx_relay = self
            .live_peers()
            .iter()
            .filter(|p| p.inbound && p.relay && !p.stop.load(Ordering::Relaxed))
            .count();
        if tx_relay <= cap {
            return true;
        }
        self.evict_inbound_from(|p| p.relay && p.id != newcomer.id, "tx-relay inbound full")
    }

    fn evict_inbound_from(&self, eligible: impl Fn(&LivePeer) -> bool, why: &str) -> bool {
        use std::hash::BuildHasher;
        let now = self.now_secs();
        let onion_bind = self.onion_bind();
        let cands: Vec<crate::eviction::InboundEvictCandidate> = self
            .live_peers()
            .into_iter()
            .filter(|p| p.inbound && !p.stop.load(Ordering::Relaxed) && eligible(p))
            .map(|p| {
                let (_pt, minping, _pw) = p.ping_rpc_fields(now);
                crate::eviction::InboundEvictCandidate {
                    id: p.id,
                    connected_at: p.connected_at(),
                    min_ping: minping,
                    last_block: p.last_block.load(Ordering::Relaxed),
                    last_tx: p.last_transaction.load(Ordering::Relaxed),
                    netgroup: self.netgroup_key.hash_one(p.netgroup),
                    noban: p.session_noban(),
                    relay_txs: p.relay,
                    relevant_services: p.wanted_services.load(Ordering::Relaxed),
                    is_local: crate::eviction::is_local_addr(&p.net),
                    network: crate::eviction::evict_net(&p.net, p.addrbind, onion_bind),
                }
            })
            .collect();
        let Some(id) = crate::eviction::select_inbound_eviction(cands) else {
            return false;
        };
        if let Some(p) = self.get(id).filter(|p| {
            let Some(addr) = p.net.socket_addr() else {
                return true;
            };
            !p.addrbind
                .socket_addr()
                .is_some_and(|bind| self.forwarded_ingress(addr.ip(), bind))
        }) {
            let group = p.net.socket_addr().map_or_else(
                || self.netgroup_key.hash_one(DiscourageKey::from_net(p.net)),
                crate::netgroup::slot_pause_group,
            );
            self.note_slot_evict(group);
        }
        rbitcoin_log::info!("p2p: evict inbound peer={id} ({why})");
        self.disconnect_id(id)
    }

    pub fn disconnect_addr(&self, addr: SocketAddr) -> bool {
        self.disconnect_net(crate::NetAddr::Ip(addr))
    }

    pub fn disconnect_net(&self, addr: crate::NetAddr) -> bool {
        let ids: Vec<u64> = {
            let g = self.live.read().unwrap_or_else(|e| e.into_inner());
            g.values().filter(|p| p.net == addr).map(|p| p.id).collect()
        };
        let mut n = 0usize;
        for id in ids {
            if self.disconnect_id(id) {
                n += 1;
            }
        }
        n > 0
    }

    pub fn dial(&self, addr: SocketAddr, typ: PeerConnType) -> Result<(), String> {
        self.dial_net(crate::NetAddr::Ip(addr), typ)
    }

    pub fn dial_domain(
        &self,
        host: impl Into<String>,
        port: u16,
        typ: PeerConnType,
    ) -> Result<(), String> {
        let target = DialTarget::Domain {
            host: host.into(),
            port,
        };
        self.queue_dial(target, typ)
    }
}

/// Pick one live outbound id to drop so a stale-tip extra can dial.
/// Prefer an id whose netgroup is shared with another outbound (break a
/// duplicate). If every candidate is unique, `ids[salt % len]` as before.
pub fn pick_stale_follow_evict(ids: &[u64], salt: u64, groups: &[u64]) -> Option<u64> {
    if ids.is_empty() {
        return None;
    }
    if groups.len() == ids.len() {
        let mut counts: HashMap<u64, usize> = HashMap::new();
        for &g in groups {
            *counts.entry(g).or_insert(0) += 1;
        }
        let dup: Vec<usize> = groups
            .iter()
            .enumerate()
            .filter(|(_, g)| counts.get(g).copied().unwrap_or(0) > 1)
            .map(|(i, _)| i)
            .collect();
        if !dup.is_empty() {
            return Some(ids[dup[(salt as usize) % dup.len()]]);
        }
    }
    Some(ids[(salt as usize) % ids.len()])
}

/// Parse Core `ip:port` / `[v6]:port`.
pub fn parse_peer_addr(s: &str) -> Result<SocketAddr, NetError> {
    s.parse()
        .map_err(|_| NetError::Encode(format!("bad peer address {s}")))
}

pub fn parse_peer_net(s: &str) -> Result<crate::NetAddr, NetError> {
    s.parse()
        .map_err(|_| NetError::Encode(format!("bad peer address {s}")))
}

#[doc(hidden)]
pub fn ensure_host_port(node: &str, default_port: Option<u16>) -> Result<String, String> {
    if node.parse::<SocketAddr>().is_ok() {
        return Ok(node.to_string());
    }
    if let Ok(ip) = node.parse::<IpAddr>() {
        let port = default_port.ok_or_else(|| format!("bad peer address {node}"))?;
        return Ok(SocketAddr::new(ip, port).to_string());
    }
    if let Some((host, port_s)) = node.rsplit_once(':') {
        if !host.is_empty() && !host.starts_with('[') && port_s.parse::<u16>().is_ok() {
            return Ok(node.to_string());
        }
    }
    // Core chooses I2P's port before applying the Bitcoin network default.
    let with_i2p_port = format!("{node}:0");
    if matches!(
        parse_peer_net(&with_i2p_port),
        Ok(crate::NetAddr::I2p { .. })
    ) {
        return Ok(with_i2p_port);
    }
    let port = default_port.ok_or_else(|| format!("bad peer address {node}"))?;
    if node.is_empty() || node.contains(char::is_whitespace) {
        return Err(format!("bad peer address {node}"));
    }
    Ok(format!("{node}:{port}"))
}

/// Parse `ip:port`, `[v6]:port`, `host:port`, or `host` (uses `default_port`).
///
/// Hostnames resolve at call time (`ToSocketAddrs`). Dual-stack names prefer
/// IPv4 so `localhost` reaches a `127.0.0.1` listener.
pub fn parse_peer_addr_with_port(
    s: &str,
    default_port: Option<u16>,
) -> Result<SocketAddr, NetError> {
    let bad = || NetError::Encode(format!("bad peer address {s}"));
    if let Ok(addr) = s.parse::<SocketAddr>() {
        return Ok(addr);
    }
    if let Ok(ip) = s.parse::<IpAddr>() {
        let port = default_port.ok_or_else(bad)?;
        return Ok(SocketAddr::new(ip, port));
    }
    let with_port = ensure_host_port(s, default_port).map_err(|_| bad())?;
    let addrs: Vec<SocketAddr> = with_port.to_socket_addrs().map_err(|_| bad())?.collect();
    addrs
        .iter()
        .copied()
        .find(|a| a.is_ipv4())
        .or_else(|| addrs.first().copied())
        .ok_or_else(bad)
}

/// The guard when the mutex is free (poisoned or not), `None` when it is held.
fn try_guard<T>(m: &Mutex<T>) -> Option<std::sync::MutexGuard<'_, T>> {
    match m.try_lock() {
        Ok(g) => Some(g),
        Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}
