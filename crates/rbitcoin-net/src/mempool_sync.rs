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
//! While that peer is the node's only tx source, a reply is also compared
//! with the pool ([`Liveness`]): a pooled tx it left out is asked for, and two
//! `notfound` answers remove it. Each session starts with one comparison.
//! When the next one runs depends on [`CoreReports`]:
//!
//! - No `--core-zmq-sequence`, or its subscription delivers nothing: every
//!   [`LIVENESS_SWEEP_SECS`].
//! - Core reports removals: after a gap in the reports (a new subscription,
//!   lost messages, a report that could not be kept), after a comparison that
//!   did not run to its end, and [`LIVENESS_IDLE_SWEEP_SECS`] after the last
//!   one. Two comparisons are at least [`LIVENESS_SWEEP_SECS`] apart, across
//!   sessions too. A tx taken from elsewhere than a peer that Core has not
//!   reported after [`UNREPORTED_ASK_SECS`] is asked for on its own.
//!
//! The first reply after a start with a saved pool can come from a Core that
//! is still loading its own: one that leaves out many txs is requested again
//! at once ([`LIVENESS_RELIST_FALL`]).
//!
//! A gap noted while a comparison runs is not covered by it and leads to
//! another one ([`Liveness`] keeps the count its request went out with).
//!
//! Memory: each backlog entry is a 32-byte hash and a wtxid bit, and the
//! backlog holds at most `backlog_cap` entries, so one session holds at
//! most `backlog_cap(mb) * 33` bytes of entries. For Core's default
//! `-maxmempool` that is 513,698 entries, 16,952,034 bytes. Work: one
//! heartbeat looks at no more than [`MAX_PARENT_ANN_PER_PEER`] backlog
//! entries per session.

use crate::chain::ChainHub;
use crate::error::NetError;
use crate::peers::{LivePeer, PeerHub};
use crate::send_queue::PeerOutTx;
use crate::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
use crate::tx_relay::MempoolHub;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use bitcoin::{Txid, Wtxid};
use std::collections::{HashMap, HashSet, VecDeque};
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
    /// [`CoreReports::gaps`] when the last request went out.
    gaps_at_request: AtomicU64,
    backlog: Mutex<Backlog>,
    liveness: Mutex<Liveness>,
}

/// Longest wait after a `mempool` request before its reply is compared with
/// the pool ([`LIVENESS_QUIET_SECS`] ends it earlier). Core queues the whole reply in one send pass
/// (`src/net_processing.cpp:5727-5753`, v30.2) but sends no end marker, so a
/// reply still arriving only adds candidates, each of which is asked before
/// anything is removed.
pub const LIVENESS_REPLY_WAIT_SECS: u64 = 60;
/// The reply counts as complete this long after the first `inv` since the
/// request, or after a later one of more than [`REGULAR_INV_MAX`] txs.
pub const LIVENESS_QUIET_SECS: u64 = 10;
/// The most txs Core announces in one regular `inv` round
/// (`INVENTORY_BROADCAST_MAX`, `src/net_processing.cpp:174`, v30.2). A longer
/// `inv` is part of a `mempool` reply. Regular rounds keep coming while Core
/// relays, so they do not extend the wait for the reply.
pub const REGULAR_INV_MAX: usize = 1_000;
/// While the loaded pool is unchecked, a reply that leaves out more than
/// [`LIVENESS_BATCH`] txs is requested again at once, as long as each one
/// leaves out at least this many fewer than the one before: the peer is still
/// loading its own pool, and a new list is cheaper than an ask per tx.
pub const LIVENESS_RELIST_FALL: usize = 500;
/// The most such repeated requests in a row.
pub const LIVENESS_RELIST_MAX: u32 = 10;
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
/// Least gap between two comparisons in a session. While no Core reports
/// removals ([`CoreReports`]), the next one follows after exactly this gap.
/// With a follower it also holds across sessions, so a connection that comes
/// and goes does not repeat them.
pub const LIVENESS_SWEEP_SECS: u64 = 600;
/// While Core reports removals, a comparison without a reason of its own
/// runs this often, for a removal that was missed without a sign.
pub const LIVENESS_IDLE_SWEEP_SECS: u64 = 86_400;
/// A tx the followed peer did not send is asked for once Core has not
/// reported it for this long: the peer may never have taken it.
pub const UNREPORTED_ASK_SECS: u64 = 600;
/// A batch with no answer by then is dropped without a strike.
pub const LIVENESS_REPLY_TIMEOUT_SECS: u64 = 60;

/// What the pool knows from the Core node `--core-zmq-sequence` follows. While
/// its reports arrive, the pool needs a comparison with the peer only after a
/// gap in them.
#[doc(hidden)]
#[derive(Default)]
pub struct CoreReports {
    /// A follower runs.
    followed: AtomicBool,
    /// The subscription stands and has delivered a message. A publisher of
    /// other topics accepts a subscription too, and never sends one.
    live: AtomicBool,
    /// Times a report may have been missed.
    gaps: AtomicU64,
    /// Steady second of the last comparison with a reply. `0` before it.
    compared_at: AtomicU64,
    /// Pooled txs the peer did not send and Core has not reported, with the
    /// steady second each was taken. Leaves the lock before any other is
    /// taken.
    unreported: Mutex<HashMap<Txid, u64>>,
    /// Steady second the oldest of them is due. `0` with none.
    unreported_due: AtomicU64,
}

impl CoreReports {
    /// A follower runs from now on.
    pub fn follow(&self) {
        self.followed.store(true, Ordering::Release);
    }

    /// A report may have been missed: the subscription is new, messages were
    /// lost, or a report could not be kept.
    pub fn note_gap(&self) {
        self.gaps.fetch_add(1, Ordering::AcqRel);
    }

    /// A message arrived (`true`), or the connection is gone.
    pub fn set_live(&self, live: bool) {
        self.live.store(live, Ordering::Release);
    }

    pub fn live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    pub fn gaps(&self) -> u64 {
        self.gaps.load(Ordering::Acquire)
    }

    fn unreported(&self) -> std::sync::MutexGuard<'_, HashMap<Txid, u64>> {
        self.unreported.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Txs Core has not reported yet.
    pub fn waiting(&self) -> usize {
        self.unreported().len()
    }

    fn set_due(&self, waiting: &HashMap<Txid, u64>) {
        let due = waiting
            .values()
            .min()
            .map_or(0, |at| at.saturating_add(UNREPORTED_ASK_SECS));
        self.unreported_due.store(due, Ordering::Release);
    }

    /// The pool took `txid` at `now` from elsewhere than a peer.
    pub fn note_taken(&self, txid: Txid, now: u64) {
        if !self.followed.load(Ordering::Acquire) {
            return;
        }
        let mut waiting = self.unreported();
        waiting.insert(txid, now);
        // Later txs are due later: only the first one sets the second.
        if self.unreported_due.load(Ordering::Acquire) == 0 {
            self.set_due(&waiting);
        }
    }

    /// Core reported `txid`, or it left the pool.
    pub fn note_reported(&self, txid: &Txid) {
        if self.unreported_due.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut waiting = self.unreported();
        if waiting.remove(txid).is_some() {
            self.set_due(&waiting);
        }
    }

    fn unreported_due(&self, now: u64) -> bool {
        let due = self.unreported_due.load(Ordering::Acquire);
        due != 0 && now >= due && self.live()
    }

    /// Take the txs due at `now`.
    fn take_unreported(&self, now: u64) -> Vec<Txid> {
        let mut waiting = self.unreported();
        let mut due = Vec::new();
        waiting.retain(|txid, at| {
            let keep = now < at.saturating_add(UNREPORTED_ASK_SECS);
            if !keep {
                due.push(*txid);
            }
            keep
        });
        self.set_due(&waiting);
        due
    }

    /// A reply was compared. It says nothing about the unreported txs: the
    /// comparison leaves out what this node is still broadcasting.
    fn note_compared(&self, now: u64) {
        self.compared_at.store(now, Ordering::Release);
    }

    /// Steady second a new session may start its first comparison at.
    fn next_allowed(&self) -> u64 {
        if !self.followed.load(Ordering::Acquire) {
            return 0;
        }
        match self.compared_at.load(Ordering::Acquire) {
            0 => 0,
            at => at.saturating_add(LIVENESS_SWEEP_SECS),
        }
    }
}

/// An open listing of the peer's pool.
struct Listing {
    /// Steady second of the request.
    at: u64,
    /// Node clock second of the request, which accept times are compared with.
    wall: u64,
    /// [`CoreReports::gaps`] when the request went out.
    gaps: u64,
    /// The hashes announced since.
    seen: HashSet<[u8; 32]>,
    /// Steady second of the last `inv` that may be part of the reply.
    heard_at: Option<u64>,
}

impl Listing {
    /// The reply is taken as complete ([`LIVENESS_QUIET_SECS`],
    /// [`LIVENESS_REPLY_WAIT_SECS`]).
    fn reply_in(&self, now: u64) -> bool {
        now.saturating_sub(self.at) >= LIVENESS_REPLY_WAIT_SECS
            || self
                .heard_at
                .is_some_and(|at| now.saturating_sub(at) >= LIVENESS_QUIET_SECS)
    }
}

/// Repeated requests of a check whose replies leave out many txs.
#[derive(Default)]
struct Relist {
    sent: u32,
    /// Left out of the last reply.
    missing: Option<usize>,
}

impl Relist {
    /// Whether to request the list again after a reply that leaves out
    /// `missing` txs.
    fn again(&mut self, missing: usize) -> bool {
        let falls = self
            .missing
            .is_none_or(|before| missing.saturating_add(LIVENESS_RELIST_FALL) <= before);
        if missing <= LIVENESS_BATCH || !falls || self.sent >= LIVENESS_RELIST_MAX {
            *self = Self::default();
            return false;
        }
        self.sent += 1;
        self.missing = Some(missing);
        true
    }
}

/// Per-session check of the pool against the peer it follows: the reply to
/// each `mempool` request lists the peer's pool; a pooled tx older than the
/// request that the reply left out is asked for with `getdata`, and leaves
/// the pool after two `notfound` answers [`LIVENESS_RECHECK_SECS`] apart.
#[doc(hidden)]
#[derive(Default)]
pub struct Liveness {
    listing: Option<Listing>,
    relist: Relist,
    /// Steady second the next `mempool` request may go out at.
    next_sweep_at: u64,
    /// The last comparison ran to its end and covers every report missed up
    /// to this count ([`CoreReports::gaps`]). `None`: one is needed.
    covers: Option<u64>,
    /// Steady second the next batch may go out at. With only struck txs left
    /// to ask, the second the first of them is due.
    next_batch_at: u64,
    /// The pool's next `mempool_sequence` at the last comparison: an entry
    /// inserted with it or later is not one the peer was compared with.
    compared_before: u64,
    /// Left out of the last reply and not asked yet.
    candidates: VecDeque<(Txid, Wtxid)>,
    /// Asked hash (wtxid or txid, as asked) to the tx.
    outstanding: HashMap<[u8; 32], Txid>,
    sent_at: u64,
    /// Steady second of the first `notfound` of a tx still in the pool.
    strikes: HashMap<Txid, u64>,
    /// A compared reply still has candidates, asks or strikes open.
    settling: bool,
    /// The open check is a comparison, not an ask for unreported txs alone.
    full: bool,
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

    /// Non-blocking reactor variant of [`Self::backlog`].
    pub(crate) fn try_backlog(&self) -> Option<std::sync::MutexGuard<'_, Backlog>> {
        crate::tx_relay::lock_or_contended(&self.backlog)
    }

    /// Only the session task and the jobs it awaits take this lock, so the
    /// session never waits for it.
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
/// asked. `None` while a table of the `--connect` peers is busy: the caller
/// asks again later.
fn wants_peer_mempool(hub: &ChainHub, s: &LivePeer) -> Option<bool> {
    if !hub.peer_mempool_sync() {
        return Some(false);
    }
    if !hub.mempool().is_some_and(|m| m.relay_enabled()) {
        return Some(false);
    }
    if !s.relay {
        return Some(false);
    }
    let Some(peers) = s.peer_hub() else {
        return Some(false);
    };
    peers.try_session_is_connect_peer(s)
}

/// Queue `txids` for each `--connect` or `--trust-peer` session that relays
/// transactions, to be asked for like announcements that wait for the tracker.
/// Runs on the blocking pool: it waits out a busy `--connect` table.
pub(crate) fn queue_missing(hub: &ChainHub, peers: &PeerHub, txids: &[bitcoin::Txid]) {
    crate::reactor::assert_not_reactor("queue missing txs");
    let cap = hub.peer_mempool_backlog_cap();
    // A table is held for a lookup or an insert, never across a wait.
    let is_connect = |s: &LivePeer| loop {
        if let Some(known) = peers.try_session_is_connect_peer(s) {
            return known;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    };
    for s in peers.live_peers() {
        if !s.relay || !is_connect(&s) {
            continue;
        }
        let mut backlog = s.mempool_sync.backlog();
        for txid in txids {
            backlog.push(
                WaitingAnn {
                    hash: txid.to_byte_array(),
                    wtxid: false,
                },
                cap,
            );
        }
    }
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
    if wants_peer_mempool(hub, s) != Some(true) {
        return;
    }
    if sync.sent.swap(true, Ordering::AcqRel) && !sync.resend.swap(false, Ordering::AcqRel) {
        return;
    }
    if let Some(mp) = hub.mempool() {
        sync.gaps_at_request
            .store(mp.core_reports.gaps(), Ordering::Release);
    }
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

/// Run `job` on the blocking pool when the hub is shared (a live node), else
/// on the caller (a stack hub in unit tests). A live session that has left
/// its peer table is closing: its job is not run and the answer is empty.
pub(crate) async fn off_reactor<T, F>(hub: &ChainHub, s: &LivePeer, job: F) -> Result<T, NetError>
where
    T: Default + Send + 'static,
    F: FnOnce(&ChainHub, &LivePeer) -> T + Send + 'static,
{
    let Some(hub) = hub.shared_arc() else {
        return Ok(job(hub, s));
    };
    let Some(s) = s.peer_hub().and_then(|peers| peers.get(s.id)) else {
        return Ok(T::default());
    };
    tokio::task::spawn_blocking(move || {
        let _region = crate::reactor::BlockingRegion::enter();
        job(&hub, &s)
    })
    .await
    .map_err(|_| NetError::Protocol("mempool backlog job join failed"))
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
/// handshake whose txs are accepted ([`crate::peer::reject_unsolicited_tx`]).
/// A peer that asked for no tx relay (`relay` false) can still send txs, so it
/// counts. A `notfound` from one of several sources says nothing about the
/// others.
fn sole_tx_source(hub: &ChainHub, s: &LivePeer) -> bool {
    let Some(peers) = s.peer_hub() else {
        return false;
    };
    let mut sources = peers
        .live_peers()
        .into_iter()
        .filter(|p| p.handshake_complete() && !crate::peer::reject_unsolicited_tx(hub, Some(p)));
    match (sources.next(), sources.next()) {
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
/// connect, or the flag can turn off, while asks are open. `None` while a
/// table is busy: nothing is known then, so the open check neither goes on
/// nor ends.
fn follows_peer(hub: &ChainHub, s: &LivePeer) -> Option<bool> {
    if !s.mempool_sync.sent() {
        return Some(false);
    }
    Some(wants_peer_mempool(hub, s)? && sole_tx_source(hub, s))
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
/// listing is open. A listing past `cap` entries ([`backlog_cap`]) is more
/// than the peer's pool can hold: it is dropped without a comparison, and the
/// next request decides again.
pub(crate) fn note_listed(s: &LivePeer, items: &[Inventory], cap: usize, now: u64) {
    let mut l = s.mempool_sync.liveness();
    let Some(Listing { seen, heard_at, .. }) = l.listing.as_mut() else {
        return;
    };
    if heard_at.is_none() || items.len() > REGULAR_INV_MAX {
        *heard_at = Some(now);
    }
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
        if seen.len() > cap {
            rbitcoin_log::info!(
                "p2p: mempool reply of peer={} lists more than {cap} txs: not compared",
                s.id
            );
            l.listing = None;
            l.covers = None;
            return;
        }
    }
}

/// The reply leaves out more than half of the `comparable` pooled txs, and
/// more than one `getdata` asks for. That is a peer still loading its own
/// pool after a restart, or one that lost it, not single removals: Core
/// answers `mempool` and `getdata` from what it has loaded so far. Nothing
/// is asked then, and the next request decides again.
fn reply_is_partial(comparable: usize, missing: usize) -> bool {
    missing > LIVENESS_BATCH && missing.saturating_mul(2) > comparable
}

/// Drive the pool check for a session the pool follows ([`follows_peer`]):
/// open a listing with the request, compare the pool with it once the reply
/// is in, ask the candidates and the struck txs due for their second ask,
/// and send the next request. For any other session the open check is
/// dropped, and a heartbeat that cannot tell leaves it as it is. The
/// comparison and the asks read the pool, so a live node runs them on the
/// blocking pool, and only when one is due ([`Liveness::due`]).
pub(crate) async fn queue_liveness_getdata(
    hub: &ChainHub,
    s: &LivePeer,
    out_tx: &PeerOutTx,
) -> Result<(), NetError> {
    let Some(mp) = hub.mempool() else {
        return Ok(());
    };
    if !s.mempool_sync.sent() {
        return Ok(());
    }
    let now = mp.steady_now_secs();
    let reports = &mp.core_reports;
    if s.mempool_sync.liveness().between_sweeps(now, reports) {
        return Ok(());
    }
    match follows_peer(hub, s) {
        Some(true) => {}
        Some(false) => {
            s.mempool_sync.liveness().drop_checks();
            return Ok(());
        }
        None => return Ok(()),
    }
    let backlog_empty = s.mempool_sync.backlog().is_empty();
    if !s.mempool_sync.liveness().due(now, backlog_empty, reports) {
        return Ok(());
    }
    if let Some(msg) = off_reactor(hub, s, liveness_step).await? {
        let _ = out_tx.send(msg);
    }
    Ok(())
}

/// One heartbeat of the pool check of a followed session: the message to
/// send, if any.
fn liveness_step(hub: &ChainHub, s: &LivePeer) -> Option<NetworkMessage> {
    crate::reactor::assert_not_reactor("mempool pool check");
    let mp = hub.mempool()?;
    let now = mp.steady_now_secs();
    let reports = &mp.core_reports;
    let by_wtxid = s.wtxid_relay();
    let mut l = s.mempool_sync.liveness();
    if l.listing.is_none() && l.next_sweep_at == 0 {
        let allowed = reports.next_allowed();
        if now < allowed {
            // The pool was compared shortly before this session began.
            l.next_sweep_at = allowed;
            return None;
        }
        // The request `maybe_queue_mempool_request` just sent.
        let gaps = s.mempool_sync.gaps_at_request.load(Ordering::Acquire);
        l.open_listing(now, mp.relay_now_secs(), gaps);
    }
    if l.awaiting_reply(now) {
        return None;
    }
    if s.mempool_sync.backlog().is_empty() && l.compare_reply(mp, s, now, by_wtxid) {
        l.open_listing(now, mp.relay_now_secs(), reports.gaps());
        return Some(NetworkMessage::MemPool);
    }
    l.settle_if_done(mp, s);
    if now < l.next_batch_at {
        return None;
    }
    let mut want = l.next_batch(mp, now);
    if want.is_empty() {
        if l.listing.is_some() || l.settling {
            return None;
        }
        if l.sweep_due(now, reports) {
            l.open_listing(now, mp.relay_now_secs(), reports.gaps());
            return Some(NetworkMessage::MemPool);
        }
        want = l.next_unreported(mp, now);
        if want.is_empty() {
            return None;
        }
    }
    Some(NetworkMessage::GetData(l.record_asks(want, now, by_wtxid)))
}

impl Liveness {
    /// No check is open and the next request is not due: there is nothing a
    /// second tx source could end.
    fn between_sweeps(&self, now: u64, reports: &CoreReports) -> bool {
        self.listing.is_none()
            && !self.settling
            && self.next_sweep_at != 0
            && !self.sweep_due(now, reports)
            && !reports.unreported_due(now)
    }

    /// The next comparison may run and has a reason: Core reports no
    /// removals, a report may have been missed since the last one, that one
    /// did not run to its end, or it is a day old.
    fn sweep_due(&self, now: u64, reports: &CoreReports) -> bool {
        now >= self.next_sweep_at
            && (!reports.live()
                || self.covers != Some(reports.gaps())
                || now.saturating_sub(self.next_sweep_at)
                    >= LIVENESS_IDLE_SWEEP_SECS - LIVENESS_SWEEP_SECS)
    }

    /// Whether [`liveness_step`] has anything to do at `now`. Reads only this
    /// state, so the heartbeat asks it without a job or a pool lock.
    fn due(&self, now: u64, backlog_empty: bool, reports: &CoreReports) -> bool {
        if !self.outstanding.is_empty() {
            return now.saturating_sub(self.sent_at) >= LIVENESS_REPLY_TIMEOUT_SECS;
        }
        if let Some(listing) = &self.listing {
            return backlog_empty && listing.reply_in(now);
        }
        if self.settling {
            let settled = self.candidates.is_empty() && self.strikes.is_empty();
            return settled || now >= self.next_batch_at;
        }
        now >= self.next_batch_at
            && (self.next_sweep_at == 0
                || self.sweep_due(now, reports)
                || reports.unreported_due(now))
    }

    /// Forget the open listing, asks and strikes: a `notfound` that answers
    /// one of them no longer counts, and hashes this peer announces while
    /// the pool does not follow it are not collected. The check stays open:
    /// the next one starts with a request of its own, because the reply to
    /// the session's first request was not collected in full.
    fn drop_checks(&mut self) {
        if self.listing.take().is_some() || self.settling || self.next_sweep_at == 0 {
            self.covers = None;
        }
        self.next_sweep_at = self.next_sweep_at.max(1);
        self.candidates.clear();
        self.outstanding.clear();
        self.strikes.clear();
        self.settling = false;
    }

    /// Start collecting the reply to a `mempool` request sent at `now`.
    fn open_listing(&mut self, now: u64, wall: u64, gaps: u64) {
        self.listing = Some(Listing {
            at: now,
            wall,
            gaps,
            seen: HashSet::new(),
            heard_at: None,
        });
        self.next_sweep_at = now.saturating_add(LIVENESS_SWEEP_SECS);
    }

    /// A batch is still unanswered and has not timed out. A timed-out
    /// batch is forgotten with the strikes of its txs, so a peer that stops
    /// answering does not hold the check open. The next comparison decides
    /// again.
    fn awaiting_reply(&mut self, now: u64) -> bool {
        if self.outstanding.is_empty() {
            return false;
        }
        if now.saturating_sub(self.sent_at) < LIVENESS_REPLY_TIMEOUT_SECS {
            return true;
        }
        for (_, txid) in self.outstanding.drain() {
            self.strikes.remove(&txid);
        }
        self.covers = None;
        false
    }

    /// Once the reply is in ([`Listing::reply_in`]), turn the pooled txs it
    /// did not list into candidates, unless it is partial
    /// ([`reply_is_partial`]). Returns whether to request the list again
    /// instead ([`LIVENESS_RELIST_FALL`]).
    fn compare_reply(&mut self, mp: &MempoolHub, s: &LivePeer, now: u64, by_wtxid: bool) -> bool {
        let Some(Listing {
            wall, gaps, seen, ..
        }) = self.listing.take_if(|l| l.reply_in(now))
        else {
            return false;
        };
        self.covers = None;
        self.compared_before = mp.mempool_len_and_sequence().1;
        let found = mp.liveness_candidates(
            wall.saturating_sub(1),
            &seen,
            by_wtxid,
            s.sent_feefilter_sat_kvb(),
        );
        if mp.peer_check_open() && self.relist.again(found.missing) {
            rbitcoin_log::info!(
                "p2p: mempool reply of peer={} listed {} txs and leaves out {} of {} pooled ones: requested again",
                s.id,
                seen.len(),
                found.missing,
                found.comparable
            );
            return true;
        }
        mp.core_reports.note_compared(now);
        if reply_is_partial(found.comparable, found.missing) {
            rbitcoin_log::info!(
                "p2p: mempool reply of peer={} listed {} txs and leaves out {} of {} pooled ones: taken as partial, nothing asked",
                s.id,
                seen.len(),
                found.missing,
                found.comparable
            );
            return false;
        }
        rbitcoin_log::info!(
            "p2p: mempool reply of peer={} listed {} txs; {} pooled txs not listed",
            s.id,
            seen.len(),
            found.ask.len()
        );
        self.covers = Some(gaps);
        self.candidates = found.ask.into();
        self.settling = true;
        self.full = true;
        self.asked = 0;
        self.removed = 0;
        false
    }

    /// A comparison with nothing left to ask or answer is done. The pool
    /// counts as checked before that, once each tx the reply left out was
    /// asked and at most [`LIVENESS_BATCH`] wait for their second ask. Runs
    /// only with no ask open ([`Self::awaiting_reply`]).
    fn settle_if_done(&mut self, mp: &MempoolHub, s: &LivePeer) {
        if self.settling
            && self.full
            && self.candidates.is_empty()
            && self.strikes.len() <= LIVENESS_BATCH
        {
            mp.note_peer_check_done();
        }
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
    }

    /// The first ask for txs the peer did not send and Core has not reported
    /// in time ([`UNREPORTED_ASK_SECS`]): Core may have refused them. One this
    /// node is still broadcasting waits another turn.
    fn next_unreported(&mut self, mp: &MempoolHub, now: u64) -> Vec<(Txid, Wtxid)> {
        if !mp.core_reports.unreported_due(now) {
            return Vec::new();
        }
        self.compared_before = mp.mempool_len_and_sequence().1;
        let mut wait = Vec::new();
        {
            let g = mp.lock_read();
            for txid in mp.core_reports.take_unreported(now) {
                let Some(e) = g.graph.get(&txid) else {
                    continue;
                };
                if mp.peer_may_drop(&g, &txid, self.compared_before) {
                    self.candidates.push_back((txid, e.wtxid));
                } else {
                    wait.push(txid);
                }
            }
        }
        for txid in wait {
            mp.core_reports.note_taken(txid, now);
        }
        if self.candidates.is_empty() {
            return Vec::new();
        }
        self.settling = true;
        self.full = false;
        self.asked = 0;
        self.removed = 0;
        self.next_batch(mp, now)
    }

    /// Up to [`LIVENESS_BATCH`] txs to ask: struck txs due for their second
    /// ask first, then candidates not struck. A tx that left the pool, or
    /// came back as a new entry, since the comparison is not asked
    /// ([`MempoolHub::peer_may_drop`]).
    fn next_batch(&mut self, mp: &MempoolHub, now: u64) -> Vec<(Txid, Wtxid)> {
        let mut want = Vec::new();
        let due: Vec<Txid> = self
            .strikes
            .iter()
            .filter(|(_, at)| now.saturating_sub(**at) >= LIVENESS_RECHECK_SECS)
            .map(|(t, _)| *t)
            .take(LIVENESS_BATCH)
            .collect();
        let g = mp.lock_read();
        for txid in due {
            match g.graph.get(&txid) {
                Some(e) if mp.peer_may_drop(&g, &txid, self.compared_before) => {
                    want.push((txid, e.wtxid));
                }
                _ => {
                    self.strikes.remove(&txid);
                }
            }
        }
        while want.len() < LIVENESS_BATCH {
            let Some((txid, wtxid)) = self.candidates.pop_front() else {
                break;
            };
            if self.strikes.contains_key(&txid)
                || !mp.peer_may_drop(&g, &txid, self.compared_before)
            {
                continue;
            }
            want.push((txid, wtxid));
        }
        if want.is_empty() {
            if let Some(first) = self.strikes.values().min() {
                self.next_batch_at = first.saturating_add(LIVENESS_RECHECK_SECS);
            }
        }
        want
    }

    /// Mark `want` outstanding and build its `getdata`, by wtxid when the
    /// peer relays by wtxid.
    fn record_asks(
        &mut self,
        want: Vec<(Txid, Wtxid)>,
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
/// are dropped and nothing is removed. When that cannot be told, the answers
/// count for nothing either and the asks time out. While the peer's best
/// header is ahead of this node's tip ([`peer_ahead_of_tip`]), a second
/// `notfound` removes nothing and drops the tx's strike, so the next sweep
/// decides again. Returns the hashes that were not liveness asks.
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
    let follows = follows_peer(hub, s);
    if follows != Some(true) {
        let mut l = s.mempool_sync.liveness();
        let rest = hashes
            .into_iter()
            .filter(|h| !l.outstanding.contains_key(h))
            .collect();
        if follows == Some(false) {
            l.drop_checks();
        }
        return rest;
    }
    let now = mp.steady_now_secs();
    let ahead = peer_ahead_of_tip(hub, s);
    let mut drop_now = Vec::new();
    let mut rest = Vec::new();
    let compared_before;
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
            // A struck tx is outstanding again only after the recheck gap
            // (`next_batch`), so this is its second answer.
            if l.strikes.remove(&txid).is_none() {
                l.strikes.insert(txid, now);
            } else if ahead {
                l.covers = None;
            } else {
                drop_now.push(txid);
            }
        }
        compared_before = l.compared_before;
    }
    if !drop_now.is_empty() {
        let n = mp.remove_peer_dropped(&drop_now, compared_before);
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

/// A `tx` answering a liveness ask clears its strike. Returns whether it was
/// asked. The tx then goes the way of every other delivered tx: one still
/// pooled is a duplicate there.
pub(crate) fn on_liveness_tx(s: &LivePeer, tx: &bitcoin::Transaction) -> bool {
    let mut l = s.mempool_sync.liveness();
    if l.outstanding.is_empty() {
        return false;
    }
    let txid = tx.compute_txid();
    let asked = l
        .outstanding
        .remove(&tx.compute_wtxid().to_byte_array())
        .or_else(|| l.outstanding.remove(&txid.to_byte_array()))
        .is_some();
    if asked {
        l.strikes.remove(&txid);
    }
    asked
}
