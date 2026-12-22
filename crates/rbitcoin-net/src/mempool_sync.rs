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
//!
//! A peer that closes the connection on the request, before announcing any
//! tx, refused it ([`MempoolRefusals`]). That peer is asked again only
//! after a wait that doubles with each refusal.

use crate::chain::ChainHub;
use crate::error::NetError;
use crate::netaddr::NetAddr;
use crate::peers::LivePeer;
use crate::send_queue::PeerOutTx;
use crate::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
use crate::tx_relay::MempoolHub;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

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
    /// Set when the first request is queued.
    asked: OnceLock<Asked>,
    /// Node seconds at which the writer took the latest `mempool` request
    /// (0 before the first). A request still waiting on the writer channel,
    /// or dropped with it, is not one the peer can refuse.
    requested_at: AtomicU64,
    /// The peer has announced a tx since the first request.
    replied: AtomicBool,
    /// The frame the session is applying was read off the socket before
    /// the first request, so its announcements answer nothing.
    applying_early_frame: AtomicBool,
    backlog: Mutex<Backlog>,
}

/// What the session keeps about its `mempool` request for the writer and
/// the session end.
struct Asked {
    /// Key of the peer in [`MempoolRefusals`].
    peer: NetAddr,
    /// Clock of [`PeerMempoolSync::requested_at`].
    pool: Weak<MempoolHub>,
}

/// A close this many seconds or sooner after a `mempool` request, before
/// the peer announced any tx, counts as a refusal of the request. Core
/// marks the requester for disconnect while it processes `mempool`
/// (`src/net_processing.cpp:4704-4715`, v30.2).
#[doc(hidden)]
pub const MEMPOOL_REFUSAL_CLOSE_SECS: u64 = 60;
/// Wait before the first new `mempool` request to an address that refused
/// one. Each further refusal doubles the wait, up to
/// [`MEMPOOL_REFUSAL_MAX_WAIT_SECS`].
#[doc(hidden)]
pub const MEMPOOL_REFUSAL_FIRST_WAIT_SECS: u64 = 60;
/// Longest wait between two `mempool` requests to a refusing address.
#[doc(hidden)]
pub const MEMPOOL_REFUSAL_MAX_WAIT_SECS: u64 = 3600;

/// Peers that closed the connection on our `mempool` request before
/// announcing a tx. Core does that when it neither advertises `NODE_BLOOM`
/// nor grants us the `mempool` permission (`src/net_processing.cpp:4704-4715`,
/// v30.2), and the `--connect` redial reconnects within
/// [`crate::REDIAL_INTERVAL`], so without this entry every new session
/// would ask again and be closed again. A refusing address gets no
/// `mempool` request until its wait has passed; the wait doubles with every
/// refusal, and a tx announced after a request clears the entry. Times are
/// node seconds ([`MempoolHub::relay_now_secs`]).
///
/// Entries are keyed by the address or name `--connect` gives the peer
/// ([`PeerHub::try_connect_target`]), which is the same on every redial. The
/// socket address is not: a proxied name, onion or I2P peer has only the
/// placeholder `0.0.0.0:<port>`, and a DNS name can resolve to another IP.
///
/// A session whose peer closed the connection after our request holds its
/// address off from the close until the session has decided whether the
/// close was a refusal ([`PeerClose`]). The redial can open the next
/// session while the closed one still drains its queued frames, and that
/// session must not ask before the refusal is recorded.
///
/// [`MempoolHub::relay_now_secs`]: crate::tx_relay::MempoolHub::relay_now_secs
/// [`PeerHub::try_connect_target`]: crate::peers::PeerHub::try_connect_target
#[doc(hidden)]
#[derive(Default)]
pub struct MempoolRefusals {
    inner: Mutex<Refusals>,
}

#[derive(Default)]
struct Refusals {
    by_addr: HashMap<NetAddr, Refusal>,
    /// Closed sessions per address that have not yet decided on a refusal.
    closing: HashMap<NetAddr, usize>,
}

#[derive(Clone, Copy)]
struct Refusal {
    retry_at: u64,
    wait: u64,
}

impl MempoolRefusals {
    fn lock(&self) -> std::sync::MutexGuard<'_, Refusals> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `addr` refused and its wait has not passed at `now`, or a closed
    /// session of `addr` has not yet decided whether it refused.
    pub(crate) fn holds_off(&self, addr: NetAddr, now: u64) -> bool {
        let g = self.lock();
        g.closing.contains_key(&addr) || g.by_addr.get(&addr).is_some_and(|r| now < r.retry_at)
    }

    fn mark_closing(&self, addr: NetAddr) {
        *self.lock().closing.entry(addr).or_insert(0) += 1;
    }

    fn unmark_closing(&self, addr: NetAddr) {
        let mut g = self.lock();
        if let Some(n) = g.closing.get_mut(&addr) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                g.closing.remove(&addr);
            }
        }
    }

    /// Record a refusal at `now`; returns the wait before the next request.
    fn note_refused(&self, addr: NetAddr, now: u64) -> u64 {
        let g = &mut self.lock().by_addr;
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

    fn clear(&self, addr: NetAddr) {
        self.lock().by_addr.remove(&addr);
    }

    /// Each refusing address with the seconds left of its wait at `now`
    /// (0 once the next session may ask again), ordered by address text.
    #[doc(hidden)]
    pub fn snapshot(&self, now: u64) -> Vec<(NetAddr, u64)> {
        let mut out: Vec<(NetAddr, u64)> = self
            .lock()
            .by_addr
            .iter()
            .map(|(a, r)| (*a, r.retry_at.saturating_sub(now)))
            .collect();
        out.sort_by_cached_key(|(a, _)| a.to_string());
        out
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

    /// The writer took a `mempool` request of this session.
    pub(crate) fn requested(&self) -> bool {
        self.requested_at.load(Ordering::Acquire) != 0
    }

    /// The writer takes the queued `mempool` request, before the first byte
    /// goes out: the peer's answer or close can arrive before the write
    /// returns. Returns the time it replaces, which
    /// [`Self::request_write_failed`] restores.
    #[doc(hidden)]
    pub fn note_request_taken(&self) -> u64 {
        let now = self
            .asked
            .get()
            .and_then(|a| a.pool.upgrade())
            .map_or(0, |mp| mp.relay_now_secs().max(1));
        self.requested_at.swap(now, Ordering::AcqRel)
    }

    /// The write of the taken request failed, so the peer never got it.
    #[doc(hidden)]
    pub fn request_write_failed(&self, before: u64) {
        self.requested_at.store(before, Ordering::Release);
    }

    /// Mark whether the frame applied next was read before the first
    /// request (a decode queued behind it ends with `false`).
    pub(crate) fn set_applying_early_frame(&self, early: bool) {
        self.applying_early_frame.store(early, Ordering::Release);
    }

    pub fn backlog(&self) -> std::sync::MutexGuard<'_, Backlog> {
        self.backlog.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A `--connect` or `--trust-peer` peer that relays transactions to us, while
/// our own tx relay is on. Core answers `mempool` only when it advertises
/// `NODE_BLOOM` or the requester has the `mempool` permission, and otherwise
/// disconnects a requester without `noban` (`src/net_processing.cpp:4704-4715`,
/// v30.2). Only a peer the operator named can be expected to grant that, so
/// addrman, `addnode`-only, block-relay-only, feeler and inbound peers are not
/// asked.
///
/// Returns the peer's key in [`MempoolRefusals`].
fn wants_peer_mempool(hub: &ChainHub, s: &LivePeer) -> Option<NetAddr> {
    if !hub.peer_mempool_sync() {
        return None;
    }
    if !hub.mempool().is_some_and(|m| m.relay_enabled()) {
        return None;
    }
    if !s.relay {
        return None;
    }
    s.peer_hub()?.try_connect_target(s)?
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
/// session asks once more when relay is back. An address inside its
/// [`MempoolRefusals`] wait is not asked; a live session asks once the
/// wait has passed.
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
    let Some(peer) = wants_peer_mempool(hub, s) else {
        return;
    };
    let Some(mp) = hub.mempool() else {
        return;
    };
    if hub.mempool_refusals().holds_off(peer, mp.relay_now_secs()) {
        return;
    }
    if sync.sent.swap(true, Ordering::AcqRel) && !sync.resend.swap(false, Ordering::AcqRel) {
        return;
    }
    // The writer records the request when it takes it: one it never takes
    // must not turn the close that follows into a refusal.
    let _ = sync.asked.set(Asked {
        peer,
        pool: Arc::downgrade(mp),
    });
    if out_tx.send(NetworkMessage::MemPool).is_ok() {
        rbitcoin_log::info!("p2p: mempool request sent to peer={}", s.id);
    }
}

/// The first tx this session announces after the writer took our `mempool`
/// request shows the peer answers it, so the peer leaves
/// [`MempoolRefusals`]. An `inv` read off the socket before that answers
/// nothing, also when it is applied later.
pub(crate) fn note_tx_announced(hub: &ChainHub, s: &LivePeer, items: &[Inventory]) {
    let sync = &s.mempool_sync;
    if !sync.requested()
        || sync.applying_early_frame.load(Ordering::Acquire)
        || sync.replied.load(Ordering::Acquire)
    {
        return;
    }
    let announces_tx = items.iter().any(|i| {
        matches!(
            i,
            Inventory::WTx(_) | Inventory::Transaction(_) | Inventory::WitnessTransaction(_)
        )
    });
    if !announces_tx || sync.replied.swap(true, Ordering::AcqRel) {
        return;
    }
    if let Some(asked) = sync.asked.get() {
        hub.mempool_refusals().clear(asked.peer);
    }
}

/// A session end the peer caused, seen at node second `at`. While a
/// `mempool` request of the session is unanswered, its address is held
/// off ([`MempoolRefusals::holds_off`]) until this is dropped, which the
/// session does after [`note_closed_by_peer`], also when the session task
/// is cancelled.
#[doc(hidden)]
pub struct PeerClose {
    at: u64,
    /// [`PeerMempoolSync::requested_at`] at the close. The writer can still
    /// take a queued request while the session drains its frames; the peer
    /// closed without it.
    requested_at: u64,
    closing: Option<(Arc<ChainHub>, NetAddr)>,
}

impl Drop for PeerClose {
    fn drop(&mut self) {
        if let Some((hub, addr)) = self.closing.take() {
            hub.mempool_refusals().unmark_closing(addr);
        }
    }
}

/// The close the session sees now, if the peer caused it: `None` when we
/// requested the disconnect, or when there is no mempool. Read where the
/// session sees the close, before the drain of queued frames, which
/// requests a disconnect itself and can wait on decode permits.
#[doc(hidden)]
pub fn peer_close_at(hub: &Arc<ChainHub>, session: Option<&LivePeer>) -> Option<PeerClose> {
    if session.is_some_and(|s| s.disconnect_requested()) {
        return None;
    }
    let at = hub.mempool()?.relay_now_secs();
    let requested_at = session.map_or(0, |s| s.mempool_sync.requested_at.load(Ordering::Acquire));
    let closing = session
        .filter(|s| requested_at != 0 && !s.mempool_sync.replied.load(Ordering::Acquire))
        .and_then(|s| s.mempool_sync.asked.get())
        .map(|asked| {
            hub.mempool_refusals().mark_closing(asked.peer);
            (Arc::clone(hub), asked.peer)
        });
    Some(PeerClose {
        at,
        requested_at,
        closing,
    })
}

/// The peer of session `s` closed the connection (`close`). When that was
/// within [`MEMPOOL_REFUSAL_CLOSE_SECS`] of the latest `mempool` request the
/// writer took before it, and the peer announced no tx since, the peer
/// refused the request: its address gets no request until the wait
/// [`MempoolRefusals`] sets from the close has passed.
#[doc(hidden)]
pub fn note_closed_by_peer(hub: &ChainHub, s: &LivePeer, close: &PeerClose) {
    // The smaller of the two: a request taken after the close is later than
    // the one at the close, and a failed write puts the earlier time back.
    let at = close
        .requested_at
        .min(s.mempool_sync.requested_at.load(Ordering::Acquire));
    if at == 0 || s.mempool_sync.replied.load(Ordering::Acquire) {
        return;
    }
    if close.at.saturating_sub(at) > MEMPOOL_REFUSAL_CLOSE_SECS {
        return;
    }
    let Some(asked) = s.mempool_sync.asked.get() else {
        return;
    };
    let wait = hub.mempool_refusals().note_refused(asked.peer, close.at);
    rbitcoin_log::warn!(
        "p2p: peer {} closed the connection on mempool; it needs whitelist=mempool@<our address> (Core) or NODE_BLOOM; asking again in {} s",
        asked.peer,
        wait
    );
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
    let want = off_reactor(hub, s, move_backlog).await?;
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
    off_reactor(hub, s, move |hub, s| admit_anns(hub, s, &anns)).await
}

/// Run `job` on the blocking pool when the hub and the session are shared
/// (a live node), else on the caller.
async fn off_reactor<T, F>(hub: &ChainHub, s: &LivePeer, job: F) -> Result<T, NetError>
where
    T: Send + 'static,
    F: FnOnce(&ChainHub, &LivePeer) -> T + Send + 'static,
{
    let owned = hub
        .shared_arc()
        .zip(s.peer_hub().and_then(|peers| peers.get(s.id)));
    match owned {
        Some((hub, s)) => tokio::task::spawn_blocking(move || {
            let _region = crate::reactor::BlockingRegion::enter();
            job(&hub, &s)
        })
        .await
        .map_err(|_| NetError::Protocol("mempool backlog job join failed")),
        None => Ok(job(hub, s)),
    }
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
