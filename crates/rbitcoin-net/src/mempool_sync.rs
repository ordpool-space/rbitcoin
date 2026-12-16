//! BIP35 `mempool` request to `--connect` peers (`--peer-mempool-sync`).
//!
//! Once tx relay is on, the node sends `mempool` once to each `--connect` or
//! `--trust-peer` peer that relays transactions, and once more after each tx
//! relay pause the session sees, because the pause discards the reply backlog
//! and the announcements that arrive meanwhile. Core answers with its
//! whole mempool as `inv` messages of up to 50,000 entries each, parents
//! before children. The tx request tracker holds at most
//! [`MAX_PARENT_ANN_PER_PEER`] announcements per peer. For a peer that was
//! sent `mempool`, the entries above that cap wait in a per-session backlog
//! in arrival order instead of disconnecting the peer, and the heartbeat moves
//! them into the tracker as its rows are answered. A peer that was not sent
//! `mempool` is still disconnected when it overruns the cap.
//!
//! Memory: each backlog entry is a 32-byte hash and a wtxid bit, and the
//! backlog holds at most `backlog_cap` entries, so one session holds at
//! most `backlog_cap(mb) * 33` bytes of entries. For Core's default
//! `-maxmempool` that is 513,698 entries, 16,952,034 bytes. Work: one
//! heartbeat looks at no more than [`MAX_PARENT_ANN_PER_PEER`] backlog
//! entries per session.

use crate::chain::ChainHub;
use crate::error::NetError;
use crate::peers::LivePeer;
use crate::send_queue::PeerOutTx;
use crate::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
use crate::tx_relay::MempoolHub;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

/// Core's default `-maxmempool` in MB (`DEFAULT_MAX_MEMPOOL_SIZE_MB`,
/// `src/kernel/mempool_options.h:19`, v30.2).
pub const CORE_DEFAULT_MAX_MEMPOOL_MB: u64 = 300;

/// The fewest bytes a 64-bit Core counts against `-maxmempool` for one
/// transaction (`CTxMemPool::DynamicMemoryUsage`, `src/txmempool.cpp:1045-1049`,
/// which `TrimToSize` keeps at or below the limit, line 1146).
/// `MallocUsage` (`src/memusage.h:52-58`) rounds `alloc + 31` down to 16.
/// Every term below is a lower bound from member sizes:
///
/// - 304: `MallocUsage(sizeof(CTxMemPoolEntry) + 15 * 8)`; the members of
///   `CTxMemPoolEntry` (`src/kernel/mempool_entry.h:79-106`) add up to at
///   least 157 bytes.
/// - 40: one `txns_randomized` element, `pair<Wtxid, txiter>`
///   (`src/txmempool.h:371`).
/// - 64: one `mapNextTx` node per input (`src/txmempool.h:416`,
///   `src/memusage.h:138-141`), 44 bytes before rounding.
/// - 112 + 64: `nUsageSize = RecursiveDynamicUsage(tx)`
///   (`src/kernel/mempool_entry.h:116`, `src/core_memusage.h:32-42`) counts the
///   `vin` and `vout` arrays. A valid tx has at least one of each
///   (`src/consensus/tx_check.cpp:15-17`); `CTxIn` is at least 88 bytes and
///   `CTxOut` at least 48, with `CScript` a `prevector<36, uint8_t>`
///   (`src/script/script.h:407`).
pub const CORE_MIN_MEMPOOL_ENTRY_BYTES: u64 = 304 + 40 + 64 + 112 + 64;

/// The most transactions a 64-bit Core mempool of `max_mempool_mb` holds, and
/// so the most entries one `mempool` reply carries. Backlog entries past it
/// are dropped, as Core drops announcements past its own per-peer cap.
pub(crate) fn backlog_cap(max_mempool_mb: u64) -> usize {
    let entries = max_mempool_mb.saturating_mul(1_000_000) / CORE_MIN_MEMPOOL_ENTRY_BYTES;
    usize::try_from(entries).unwrap_or(usize::MAX)
}

/// One announcement waiting for room in the tx request tracker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WaitingAnn {
    pub(crate) hash: [u8; 32],
    pub(crate) wtxid: bool,
}

const _: () = assert!(std::mem::size_of::<WaitingAnn>() == 33);

/// Per-session state of the `mempool` request.
#[derive(Default)]
pub struct PeerMempoolSync {
    sent: AtomicBool,
    /// Tx relay paused for this session after `sent`: ask again once it is back.
    resend: AtomicBool,
    /// Node seconds of the latest `mempool` request on this session (0
    /// before the first).
    requested_at: AtomicU64,
    /// The peer has announced a tx since the first request.
    replied: AtomicBool,
    backlog: Mutex<Backlog>,
    liveness: Mutex<Liveness>,
}

/// Wait after a `mempool` request before its reply is compared with the
/// pool. Core queues the whole reply in one send pass
/// (`src/net_processing.cpp:5727-5753`, v30.2) but sends no end marker, so a
/// reply still arriving only adds candidates, each of which is asked before
/// anything is removed.
pub const LIVENESS_REPLY_WAIT_SECS: u64 = 60;
/// Gap between the first `notfound` for a candidate and the second ask.
/// Core serves `getdata` for a mempool tx only when it entered the pool
/// before the last `inv` round to this peer (`FindTxForGetData`,
/// `src/net_processing.cpp:2361-2382`; `info_for_relay`,
/// `src/txmempool.h:654-661`; the round sets `m_last_inv_sequence`,
/// `src/net_processing.cpp:5816-5817`). A round to an inbound peer comes
/// every 5 s on average (`INBOUND_INVENTORY_BROADCAST_INTERVAL`, line 163),
/// so a tx the peer took after its last round is `notfound` although it is
/// there. Only a second `notfound`, this much later, removes the tx.
pub const LIVENESS_RECHECK_SECS: u64 = 120;
/// Candidates asked per `getdata`. One is in flight at a time.
pub const LIVENESS_BATCH: usize = 500;
/// Least gap between two batches.
pub const LIVENESS_BATCH_GAP_SECS: u64 = 1;
/// A new `mempool` request goes out at most this often. The first one is
/// the request sent after connect.
pub const LIVENESS_SWEEP_SECS: u64 = 600;
/// A batch with no answer by then is dropped without a strike.
pub const LIVENESS_REPLY_TIMEOUT_SECS: u64 = 60;
/// Wait before the first retry of `mempool` to a peer that closed the
/// connection on it. Each further refusal doubles the wait, up to
/// [`MEMPOOL_REFUSAL_MAX_WAIT_SECS`].
pub const MEMPOOL_REFUSAL_FIRST_WAIT_SECS: u64 = 60;
/// Longest wait between two `mempool` requests to a refusing peer.
pub const MEMPOOL_REFUSAL_MAX_WAIT_SECS: u64 = 3600;

/// Peers, by address, that closed the connection on our `mempool` request
/// before announcing a tx. Core does that when it neither advertises
/// `NODE_BLOOM` nor grants us the `mempool` permission
/// (`src/net_processing.cpp:4704-4715`, v30.2). Our `--connect` redial
/// reconnects at once, so the next session would ask again and be closed
/// again. A refusing address gets no `mempool` request, and so no pool
/// check, until its wait has passed; the wait doubles with every refusal,
/// and an announced tx after a request clears the entry.
#[derive(Default)]
pub struct MempoolRefusals {
    by_addr: Mutex<HashMap<SocketAddr, Refusal>>,
}

#[derive(Clone, Copy)]
struct Refusal {
    retry_at: u64,
    wait: u64,
}

impl MempoolRefusals {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<SocketAddr, Refusal>> {
        self.by_addr.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `addr` refused and its wait has not passed at `now`.
    pub fn holds_off(&self, addr: SocketAddr, now: u64) -> bool {
        self.lock().get(&addr).is_some_and(|r| now < r.retry_at)
    }

    /// Record a refusal at `now`; returns the wait before the next request.
    fn note_refused(&self, addr: SocketAddr, now: u64) -> u64 {
        let mut g = self.lock();
        let wait = g.get(&addr).map_or(MEMPOOL_REFUSAL_FIRST_WAIT_SECS, |r| {
            r.wait.saturating_mul(2).min(MEMPOOL_REFUSAL_MAX_WAIT_SECS)
        });
        g.insert(
            addr,
            Refusal {
                retry_at: now.saturating_add(wait),
                wait,
            },
        );
        wait
    }

    fn clear(&self, addr: SocketAddr) {
        self.lock().remove(&addr);
    }

    /// Each refusing address with the seconds left of its wait at `now`
    /// (0 once the next session may ask again), ordered by address.
    pub fn snapshot(&self, now: u64) -> Vec<(SocketAddr, u64)> {
        let mut out: Vec<(SocketAddr, u64)> = self
            .lock()
            .iter()
            .map(|(a, r)| (*a, r.retry_at.saturating_sub(now)))
            .collect();
        out.sort_unstable();
        out
    }
}

/// Per-session check of the pool against the peer it follows: the reply to
/// each `mempool` request lists the peer's pool; a pooled tx older than the
/// request that the reply left out is asked for with `getdata`, and leaves
/// the pool after two `notfound` answers [`LIVENESS_RECHECK_SECS`] apart.
#[doc(hidden)]
#[derive(Default)]
pub struct Liveness {
    /// The open listing: request second and the hashes announced since.
    listing: Option<(u64, std::collections::HashSet<[u8; 32]>)>,
    /// Node seconds the next `mempool` request may go out at.
    next_sweep_at: u64,
    /// Node seconds the next batch may go out at.
    next_batch_at: u64,
    /// Left out of the last reply and not asked yet.
    candidates: VecDeque<(bitcoin::Txid, bitcoin::Wtxid)>,
    /// Asked hash (wtxid or txid, as asked) to the tx.
    outstanding: std::collections::HashMap<[u8; 32], bitcoin::Txid>,
    sent_at: u64,
    /// First `notfound` of a tx still in the pool.
    strikes: std::collections::HashMap<bitcoin::Txid, u64>,
    /// A compared reply still has candidates, asks or strikes open.
    settling: bool,
    asked: u64,
    removed: u64,
}

impl Liveness {
    pub fn outstanding(&self) -> usize {
        self.outstanding.len()
    }

    pub fn strikes(&self) -> usize {
        self.strikes.len()
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct Backlog {
    queue: VecDeque<WaitingAnn>,
    dropped: u64,
}

impl Backlog {
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn capacity(&self) -> usize {
        self.queue.capacity()
    }

    /// Queue one announcement, or count it as dropped when the backlog holds
    /// `cap` entries. The allocation grows by doubling but never past `cap`.
    pub(crate) fn push(&mut self, ann: WaitingAnn, cap: usize) {
        let len = self.queue.len();
        if len >= cap {
            self.dropped = self.dropped.saturating_add(1);
            return;
        }
        if len == self.queue.capacity() {
            self.queue.reserve_exact(len.max(1024).min(cap - len));
        }
        self.queue.push_back(ann);
    }

    /// Entries dropped since the last call.
    pub fn take_dropped(&mut self) -> u64 {
        std::mem::take(&mut self.dropped)
    }
}

impl PeerMempoolSync {
    /// The node sent `mempool` on this session.
    pub fn sent(&self) -> bool {
        self.sent.load(Ordering::Acquire)
    }

    pub fn backlog(&self) -> std::sync::MutexGuard<'_, Backlog> {
        self.backlog.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn liveness(&self) -> std::sync::MutexGuard<'_, Liveness> {
        self.liveness.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A `--connect` or `--trust-peer` peer that relays transactions to us, while
/// our own tx relay is on. Core answers `mempool` only when it advertises
/// `NODE_BLOOM` or the requester has the `mempool` permission, and otherwise
/// disconnects a requester without `noban` (`src/net_processing.cpp:4704-4715`,
/// v30.2). Only a peer the operator named can be expected to grant that, so
/// addrman, `addnode`-only, block-relay-only, feeler and inbound peers are not
/// asked.
fn wants_peer_mempool(hub: &ChainHub, s: &LivePeer) -> bool {
    if !hub.peer_mempool_sync() {
        return false;
    }
    if !hub.mempool().is_some_and(|m| m.relay_enabled()) {
        return false;
    }
    if !s.relay {
        return false;
    }
    s.peer_hub()
        .and_then(|peers| peers.try_session_is_connect_peer(s))
        .unwrap_or(false)
}

/// Whether this session's tx announcements are classified now: our tx relay
/// is on or the peer has the `relay` permission, and we are not in IBD.
fn session_relays(hub: &ChainHub, s: &LivePeer) -> bool {
    hub.mempool()
        .is_some_and(|mp| mp.relay_enabled() || s.session_relay_perm())
        && !hub.in_ibd()
}

/// Send `mempool` to this session once: a `--connect` or `--trust-peer` peer
/// that relays transactions, while our tx relay is on. A pause after that
/// discards the reply backlog and the announcements sent meanwhile, so the
/// session asks once more when relay is back.
pub(crate) fn maybe_queue_mempool_request(hub: &ChainHub, out_tx: &PeerOutTx, s: &LivePeer) {
    let sync = &s.mempool_sync;
    if sync.sent() {
        if !session_relays(hub, s) {
            sync.resend.store(true, Ordering::Release);
            return;
        }
        if !sync.resend.load(Ordering::Acquire) {
            return;
        }
    }
    if !wants_peer_mempool(hub, s) {
        return;
    }
    let Some(mp) = hub.mempool() else {
        return;
    };
    let now = mp.relay_now_secs();
    if hub.mempool_refusals().holds_off(s.addr, now) {
        return;
    }
    if sync.sent.swap(true, Ordering::AcqRel) && !sync.resend.swap(false, Ordering::AcqRel) {
        return;
    }
    sync.requested_at.store(now.max(1), Ordering::Release);
    if out_tx.send(NetworkMessage::MemPool).is_ok() {
        rbitcoin_log::info!("p2p: mempool request sent to peer={}", s.id);
    }
}

/// Move backlog entries into the tx request tracker, oldest first, until the
/// tracker has no room for this peer, and ask for those that are due now.
/// Entries move only once every row the tracker holds for this peer has been
/// requested: a moved entry is not delayed for an overloaded peer the way an
/// older row was, and would otherwise be asked first.
///
/// That check locks the tx request tracker, and a txid entry can read the
/// store (`MempoolHub::try_contains`), so a live node runs both on the
/// blocking pool. A stack hub (unit tests) runs them on the caller.
pub(crate) async fn queue_backlog_getdata(
    hub: &ChainHub,
    s: &LivePeer,
    out_tx: &PeerOutTx,
) -> Result<(), NetError> {
    if !s.mempool_sync.sent() {
        return Ok(());
    }
    let Some(mp) = hub.mempool() else {
        return Ok(());
    };
    {
        let mut backlog = s.mempool_sync.backlog();
        let dropped = backlog.take_dropped();
        if dropped > 0 {
            rbitcoin_log::info!(
                "p2p: mempool reply from peer={} dropped {dropped} announcements over the backlog cap {}",
                s.id,
                hub.peer_mempool_backlog_cap()
            );
        }
        if backlog.is_empty() {
            return Ok(());
        }
        if !session_relays(hub, s) {
            backlog.queue = VecDeque::new();
            return Ok(());
        }
    }
    let want = off_reactor(hub, s, move_backlog).await?.unwrap_or_default();
    if want.is_empty() {
        return Ok(());
    }
    mp.note_getdata_tx(want.len() as u64);
    out_tx.send(NetworkMessage::GetData(want))?;
    Ok(())
}

/// Classify the tx announcements of one `inv` from a peer we sent `mempool`,
/// from its first txid entry on, in arrival order: each one waits in the
/// backlog behind older entries or over the tracker cap, or enters the
/// tracker. Returns the entries to ask now. A txid entry can read the store,
/// so a live node runs this on the blocking pool.
pub(crate) async fn admit_inv_anns(
    hub: &ChainHub,
    s: &LivePeer,
    anns: Vec<WaitingAnn>,
) -> Result<Vec<Inventory>, NetError> {
    Ok(off_reactor(hub, s, move |hub, s| admit_anns(hub, s, &anns))
        .await?
        .unwrap_or_default())
}

fn move_backlog(hub: &ChainHub, s: &LivePeer) -> Vec<Inventory> {
    crate::reactor::assert_not_reactor("mempool reply backlog");
    if hub
        .mempool()
        .is_none_or(|mp| mp.peer_has_waiting_tx_requests(s.id))
    {
        return Vec::new();
    }
    let mut backlog = s.mempool_sync.backlog();
    let wtxid_peer_scan = std::cell::OnceCell::new();
    let mut want = Vec::new();
    for _ in 0..MAX_PARENT_ANN_PER_PEER {
        let Some(ann) = backlog.queue.pop_front() else {
            break;
        };
        let mut capped = false;
        let inv = classify(hub, s, ann, &mut capped, &wtxid_peer_scan);
        if capped {
            backlog.queue.push_front(ann);
            break;
        }
        want.extend(inv);
    }
    if backlog.is_empty() {
        backlog.queue = VecDeque::new();
    }
    want
}

fn admit_anns(hub: &ChainHub, s: &LivePeer, anns: &[WaitingAnn]) -> Vec<Inventory> {
    crate::reactor::assert_not_reactor("mempool reply inv");
    let cap = hub.peer_mempool_backlog_cap();
    let mut backlog = s.mempool_sync.backlog();
    let wtxid_peer_scan = std::cell::OnceCell::new();
    let mut want = Vec::new();
    for &ann in anns {
        if !backlog.is_empty() {
            backlog.push(ann, cap);
            continue;
        }
        let mut capped = false;
        let inv = classify(hub, s, ann, &mut capped, &wtxid_peer_scan);
        if capped {
            backlog.push(ann, cap);
            continue;
        }
        want.extend(inv);
    }
    want
}

fn classify(
    hub: &ChainHub,
    s: &LivePeer,
    ann: WaitingAnn,
    capped: &mut bool,
    wtxid_peer_scan: &std::cell::OnceCell<bool>,
) -> Option<Inventory> {
    if ann.wtxid {
        crate::peer::on_inv_wtxid(
            hub,
            Some(s),
            true,
            &bitcoin::Wtxid::from_byte_array(ann.hash),
            capped,
        )
    } else {
        crate::peer::on_inv_txid(
            hub,
            Some(s),
            true,
            &bitcoin::Txid::from_byte_array(ann.hash),
            capped,
            wtxid_peer_scan,
        )
    }
}

/// This session is the node's only tx source: the one live peer past its
/// handshake that relays transactions. A `notfound` from one of several
/// sources says nothing about the others.
fn sole_tx_source(s: &LivePeer) -> bool {
    let Some(peers) = s.peer_hub() else {
        return false;
    };
    let mut relaying = peers
        .live_peers()
        .into_iter()
        .filter(|p| p.handshake_complete() && p.relay);
    match (relaying.next(), relaying.next()) {
        (Some(p), None) => p.id == s.id,
        _ => false,
    }
}

/// The pool may follow this session: the flag is on, the node sent it
/// `mempool`, it is a `--connect` or `--trust-peer` peer that relays
/// transactions ([`wants_peer_mempool`]), and it is the only tx source
/// ([`sole_tx_source`]). Only such a peer is trusted to say a tx is gone: a
/// `notfound` from any other peer could evict honest transactions. Checked
/// before each ask and again on each `notfound`, because a second source can
/// connect, or the flag can turn off, while asks are open. A table that is
/// busy counts as a failed check.
fn follows_peer(hub: &ChainHub, s: &LivePeer) -> bool {
    s.mempool_sync.sent() && wants_peer_mempool(hub, s) && sole_tx_source(s)
}

/// The peer's best known header is not on this node's active chain, so the
/// peer may hold a block this node has not connected yet. Core drops the
/// txs such a block confirms or conflicts, and answers `notfound` for them,
/// while this node still holds them with their valid descendants;
/// connecting the block settles those txs here. A header on a side branch
/// counts as ahead too: removing nothing is the safe answer. A peer without
/// a known best header is not ahead.
fn peer_ahead_of_tip(hub: &ChainHub, s: &LivePeer) -> bool {
    s.best_known().is_some_and(|best| !hub.is_connected(&best))
}

/// Note the tx hashes an `inv` from this session lists while a `mempool`
/// listing is open. The first tx announced after our request shows the peer
/// answers it, so its address leaves [`MempoolRefusals`].
pub(crate) fn note_listed(hub: &ChainHub, s: &LivePeer, items: &[Inventory]) {
    if s.mempool_sync.sent()
        && !s.mempool_sync.replied.load(Ordering::Acquire)
        && items.iter().any(|i| {
            matches!(
                i,
                Inventory::WTx(_) | Inventory::Transaction(_) | Inventory::WitnessTransaction(_)
            )
        })
        && !s.mempool_sync.replied.swap(true, Ordering::AcqRel)
    {
        hub.mempool_refusals().clear(s.addr);
    }
    let mut l = s.mempool_sync.liveness();
    let Some((_, seen)) = l.listing.as_mut() else {
        return;
    };
    for item in items {
        match item {
            Inventory::WTx(w) => {
                seen.insert(w.to_byte_array());
            }
            Inventory::Transaction(t) | Inventory::WitnessTransaction(t) => {
                seen.insert(t.to_byte_array());
            }
            _ => {}
        }
    }
}

/// The peer of session `s` closed the connection. When that came within
/// [`LIVENESS_REPLY_WAIT_SECS`] of our latest `mempool` request and before
/// the peer announced any tx, the peer refused the request: its address
/// gets no request until the wait [`MempoolRefusals`] sets has passed.
pub fn note_closed_by_peer(hub: &ChainHub, s: &LivePeer) {
    let at = s.mempool_sync.requested_at.load(Ordering::Acquire);
    if at == 0 || s.mempool_sync.replied.load(Ordering::Acquire) {
        return;
    }
    let Some(mp) = hub.mempool() else {
        return;
    };
    let now = mp.relay_now_secs();
    if now.saturating_sub(at) >= LIVENESS_REPLY_WAIT_SECS {
        return;
    }
    let wait = hub.mempool_refusals().note_refused(s.addr, now);
    rbitcoin_log::warn!(
        "peer mempool sync off for {}: peer disconnects on MEMPOOL, needs whitelist mempool permission or NODE_BLOOM (retry in {} s)",
        s.addr,
        wait
    );
}

/// Run `job` on the blocking pool when the hub is shared (a live node),
/// else on the caller (a stack hub in unit tests). A live session that has
/// left its peer table is closing, and its job is not run (`None`).
pub(crate) async fn off_reactor<T, F>(
    hub: &ChainHub,
    s: &LivePeer,
    job: F,
) -> Result<Option<T>, NetError>
where
    T: Send + 'static,
    F: FnOnce(&ChainHub, &LivePeer) -> T + Send + 'static,
{
    let Some(shared) = hub.shared_arc() else {
        return Ok(Some(job(hub, s)));
    };
    let Some(owned) = s.peer_hub().and_then(|peers| peers.get(s.id)) else {
        return Ok(None);
    };
    tokio::task::spawn_blocking(move || {
        let _region = crate::reactor::BlockingRegion::enter();
        job(&shared, &owned)
    })
    .await
    .map(Some)
    .map_err(|_| NetError::Protocol("mempool sync job join failed"))
}

/// Drive the pool check for a session the pool follows ([`follows_peer`]):
/// open a listing with the request, compare the pool with it once the reply
/// is in, ask the candidates and the struck txs due for their second ask,
/// and send the next request. For any other session the open asks and
/// strikes are dropped. The comparison and the asks read the pool, so a
/// live node runs them on the blocking pool.
pub(crate) async fn queue_liveness_getdata(
    hub: &ChainHub,
    s: &LivePeer,
    out_tx: &PeerOutTx,
) -> Result<(), NetError> {
    if hub.mempool().is_none() || !s.mempool_sync.sent() {
        return Ok(());
    }
    if !follows_peer(hub, s) {
        s.mempool_sync.liveness().drop_checks();
        return Ok(());
    }
    if let Some(Some(msg)) = off_reactor(hub, s, liveness_step).await? {
        let _ = out_tx.send(msg);
    }
    Ok(())
}

/// One heartbeat of the pool check of a followed session: the message to
/// send, if any.
fn liveness_step(hub: &ChainHub, s: &LivePeer) -> Option<NetworkMessage> {
    crate::reactor::assert_not_reactor("mempool pool check");
    let mp = hub.mempool()?;
    let now = mp.relay_now_secs();
    let by_wtxid = s.wtxid_relay();
    let mut l = s.mempool_sync.liveness();
    if l.listing.is_none() && l.next_sweep_at == 0 {
        // The request `maybe_queue_mempool_request` just sent.
        l.open_listing(now);
    }
    if l.awaiting_reply(now) {
        return None;
    }
    if s.mempool_sync.backlog().is_empty() {
        l.compare_reply(mp, s, now, by_wtxid);
    }
    l.settle_if_done(mp, s);
    if now < l.next_batch_at {
        return None;
    }
    let want = l.next_batch(mp, now);
    if want.is_empty() {
        if l.listing.is_none() && !l.settling && now >= l.next_sweep_at {
            l.open_listing(now);
            return Some(NetworkMessage::MemPool);
        }
        return None;
    }
    Some(NetworkMessage::GetData(l.record_asks(want, now, by_wtxid)))
}

impl Liveness {
    /// Forget the open asks and strikes: a `notfound` that answers one of
    /// them no longer counts.
    fn drop_checks(&mut self) {
        self.outstanding.clear();
        self.strikes.clear();
    }

    /// Start collecting the reply to a `mempool` request sent at `now`.
    fn open_listing(&mut self, now: u64) {
        self.listing = Some((now, HashSet::new()));
        self.next_sweep_at = now.saturating_add(LIVENESS_SWEEP_SECS);
    }

    /// A batch is still unanswered and has not timed out. A timed-out
    /// batch is forgotten: its txs stay candidates of the next comparison.
    fn awaiting_reply(&mut self, now: u64) -> bool {
        if self.outstanding.is_empty() {
            return false;
        }
        if now.saturating_sub(self.sent_at) < LIVENESS_REPLY_TIMEOUT_SECS {
            return true;
        }
        self.outstanding.clear();
        false
    }

    /// Once [`LIVENESS_REPLY_WAIT_SECS`] have passed since the request,
    /// turn the pooled txs the reply did not list into candidates.
    fn compare_reply(&mut self, mp: &MempoolHub, s: &LivePeer, now: u64, by_wtxid: bool) {
        let reply_in = self
            .listing
            .as_ref()
            .is_some_and(|(at, _)| now.saturating_sub(*at) >= LIVENESS_REPLY_WAIT_SECS);
        if !reply_in {
            return;
        }
        let Some((at, seen)) = self.listing.take() else {
            return;
        };
        let found = mp.liveness_candidates(
            at.saturating_sub(1),
            &seen,
            by_wtxid,
            s.sent_feefilter_sat_kvb(),
        );
        rbitcoin_log::info!(
            "p2p: mempool reply of peer={} listed {} txs; {} pooled txs not listed",
            s.id,
            seen.len(),
            found.len()
        );
        self.candidates = found.into();
        self.settling = true;
        self.asked = 0;
        self.removed = 0;
    }

    /// A comparison with nothing left to ask or answer is done.
    fn settle_if_done(&mut self, mp: &MempoolHub, s: &LivePeer) {
        if !self.settling
            || !self.candidates.is_empty()
            || !self.outstanding.is_empty()
            || !self.strikes.is_empty()
        {
            return;
        }
        self.settling = false;
        rbitcoin_log::info!(
            "p2p: mempool check against peer={} done: asked {} removed {}",
            s.id,
            self.asked,
            self.removed
        );
        mp.note_peer_check_done();
    }

    /// Up to [`LIVENESS_BATCH`] txs to ask: struck txs due for their second
    /// ask first, then candidates still pooled and not struck.
    fn next_batch(&mut self, mp: &MempoolHub, now: u64) -> Vec<(bitcoin::Txid, bitcoin::Wtxid)> {
        let mut want = Vec::new();
        let due: Vec<bitcoin::Txid> = self
            .strikes
            .iter()
            .filter(|(_, at)| now.saturating_sub(**at) >= LIVENESS_RECHECK_SECS)
            .map(|(t, _)| *t)
            .take(LIVENESS_BATCH)
            .collect();
        for txid in due {
            match mp.wtxid_of(&txid) {
                Some(w) => want.push((txid, w)),
                None => {
                    self.strikes.remove(&txid);
                }
            }
        }
        while want.len() < LIVENESS_BATCH {
            let Some((txid, wtxid)) = self.candidates.pop_front() else {
                break;
            };
            if self.strikes.contains_key(&txid) || !mp.contains(&txid) {
                continue;
            }
            want.push((txid, wtxid));
        }
        want
    }

    /// Mark `want` outstanding and build its `getdata`, by wtxid when the
    /// peer relays by wtxid.
    fn record_asks(
        &mut self,
        want: Vec<(bitcoin::Txid, bitcoin::Wtxid)>,
        now: u64,
        by_wtxid: bool,
    ) -> Vec<Inventory> {
        self.asked = self.asked.saturating_add(want.len() as u64);
        let mut inv = Vec::with_capacity(want.len());
        for (txid, wtxid) in want {
            if by_wtxid {
                self.outstanding.insert(wtxid.to_byte_array(), txid);
                inv.push(Inventory::WTx(wtxid));
            } else {
                self.outstanding.insert(txid.to_byte_array(), txid);
                inv.push(Inventory::WitnessTransaction(txid));
            }
        }
        self.sent_at = now;
        self.next_batch_at = now.saturating_add(LIVENESS_BATCH_GAP_SECS);
        inv
    }
}

/// `notfound` items that answer a liveness batch. A first one strikes the
/// tx; a second one, asked after [`LIVENESS_RECHECK_SECS`], removes it and
/// its descendants. When the pool no longer follows this session
/// ([`follows_peer`]), the answers count for nothing, its asks and strikes
/// are dropped and nothing is removed. While the peer's best header is
/// ahead of this node's tip ([`peer_ahead_of_tip`]), a second `notfound`
/// removes nothing and drops the tx's strike, so the next sweep decides
/// again. Returns the hashes that were not liveness asks.
pub(crate) fn on_liveness_notfound(
    hub: &ChainHub,
    s: &LivePeer,
    hashes: Vec<[u8; 32]>,
) -> Vec<[u8; 32]> {
    let Some(mp) = hub.mempool() else {
        return hashes;
    };
    if s.mempool_sync.liveness().outstanding.is_empty() {
        return hashes;
    }
    if !follows_peer(hub, s) {
        let mut l = s.mempool_sync.liveness();
        let rest = hashes
            .into_iter()
            .filter(|h| !l.outstanding.contains_key(h))
            .collect();
        l.drop_checks();
        return rest;
    }
    let now = mp.relay_now_secs();
    let ahead = peer_ahead_of_tip(hub, s);
    let mut drop_now = Vec::new();
    let mut rest = Vec::new();
    {
        let mut l = s.mempool_sync.liveness();
        if l.outstanding.is_empty() {
            return hashes;
        }
        for h in hashes {
            let Some(txid) = l.outstanding.remove(&h) else {
                rest.push(h);
                continue;
            };
            match l.strikes.get(&txid).copied() {
                Some(first) if now.saturating_sub(first) >= LIVENESS_RECHECK_SECS => {
                    l.strikes.remove(&txid);
                    if !ahead {
                        drop_now.push(txid);
                    }
                }
                Some(_) => {}
                None => {
                    l.strikes.insert(txid, now);
                }
            }
        }
    }
    if !drop_now.is_empty() {
        let n = mp.remove_peer_dropped(&drop_now);
        let mut l = s.mempool_sync.liveness();
        l.removed = l.removed.saturating_add(n as u64);
        rbitcoin_log::info!(
            "p2p: peer={} no longer has {} pooled txs, removed {n} with descendants",
            s.id,
            drop_now.len()
        );
    }
    rest
}

/// A `tx` answering a liveness ask clears its strike. Returns true when the
/// node already has it, so the caller does not admit it again. The check
/// never waits on the pool lock (the caller is the session task): a busy
/// pool answers false, and admission then finds the tx already there.
pub(crate) fn on_liveness_tx(hub: &ChainHub, s: &LivePeer, tx: &bitcoin::Transaction) -> bool {
    let mut l = s.mempool_sync.liveness();
    if l.outstanding.is_empty() {
        return false;
    }
    let txid = &tx.compute_txid();
    let wtxid = &tx.compute_wtxid();
    let asked = l.outstanding.remove(&wtxid.to_byte_array()).is_some()
        || l.outstanding.remove(&txid.to_byte_array()).is_some();
    if !asked {
        return false;
    }
    l.strikes.remove(txid);
    drop(l);
    hub.mempool().is_some_and(|mp| mp.try_contains_wtxid(wtxid))
}
