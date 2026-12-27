//! BIP35 `mempool` request to `--connect` peers (`--peer-mempool-sync`).
//!
//! Once tx relay is on, the node sends `mempool` to each `--connect` or
//! `--trust-peer` peer that relays transactions, and again after each tx
//! relay pause the session sees, because the pause discards the reply backlog
//! and the announcements that arrive meanwhile. Each time it asks
//! [`REPEAT_ASKS`] times more, at growing distances: a Core that has just
//! started lists only what it has loaded from `mempool.dat` so far, and does
//! not announce what it loads after that (`LoadMempool`,
//! `src/node/mempool_persist.cpp`, v30.2). Core answers with its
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
use crate::peers::{LivePeer, PeerHub};
use crate::send_queue::PeerOutTx;
use crate::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Mutex;

/// Core's default `-maxmempool` in MB (`DEFAULT_MAX_MEMPOOL_SIZE_MB`,
/// `src/kernel/mempool_options.h:19`, v30.2).
pub const CORE_DEFAULT_MAX_MEMPOOL_MB: u64 = 300;

/// How often the node asks again after a `mempool` request.
pub const REPEAT_ASKS: u32 = 5;

/// Seconds from a `mempool` request to the first repeat. The distance doubles
/// each time, so the last repeat is 31 minutes after the request, or later if
/// one had to wait for the backlog.
pub const FIRST_REPEAT_SECS: u64 = 60;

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
    /// Repeats sent since the last request that was not one.
    repeats: AtomicU32,
    /// Peer clock second of the next repeat. Counts while `repeats` is below
    /// [`REPEAT_ASKS`].
    repeat_at: AtomicU64,
    backlog: Mutex<Backlog>,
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

    /// A repeat is due, and the reply before it has left the backlog.
    fn repeat_due(&self, now: u64) -> bool {
        self.repeats.load(Ordering::Acquire) < REPEAT_ASKS
            && now >= self.repeat_at.load(Ordering::Acquire)
            && self.try_backlog().is_some_and(|b| b.is_empty())
    }

    /// Plan the next repeat after a request at `now`, the `repeats`th one.
    fn plan_repeat(&self, now: u64, repeats: u32) {
        self.repeats.store(repeats, Ordering::Release);
        let wait = FIRST_REPEAT_SECS << repeats;
        self.repeat_at
            .store(now.saturating_add(wait), Ordering::Release);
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

/// Queue `txids` for each `--connect` or `--trust-peer` session that relays
/// transactions, to be asked for like announcements that wait for the tracker.
/// Runs on the blocking pool: it waits out a busy `--connect` table.
pub(crate) fn queue_missing(hub: &ChainHub, peers: &PeerHub, txids: &[bitcoin::Txid]) {
    crate::reactor::assert_not_reactor("queue missing txs");
    let cap = hub.peer_mempool_backlog_cap();
    let is_connect = |s: &LivePeer| {
        (0..100).find_map(|_| {
            let known = peers.try_session_is_connect_peer(s);
            if known.is_none() {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            known
        })
    };
    for s in peers.live_peers() {
        if !s.relay || is_connect(&s) != Some(true) {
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

/// Send `mempool` to this session: a `--connect` or `--trust-peer` peer that
/// relays transactions, while our tx relay is on. A pause after that discards
/// the reply backlog and the announcements sent meanwhile, so the session asks
/// anew when relay is back. Each request is repeated [`REPEAT_ASKS`] times.
pub(crate) fn maybe_queue_mempool_request(hub: &ChainHub, out_tx: &PeerOutTx, s: &LivePeer) {
    let sync = &s.mempool_sync;
    let now = s.clock_now();
    let mut repeats = 0;
    if sync.sent() {
        if !session_relays(hub, s) {
            sync.resend.store(true, Ordering::Release);
            return;
        }
        if !sync.resend.load(Ordering::Acquire) {
            if !sync.repeat_due(now) {
                return;
            }
            repeats = sync.repeats.load(Ordering::Acquire) + 1;
        }
    }
    if !wants_peer_mempool(hub, s) {
        return;
    }
    sync.sent.store(true, Ordering::Release);
    sync.resend.store(false, Ordering::Release);
    sync.plan_repeat(now, repeats);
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

/// Run `job` on the blocking pool when the hub and the session are shared
/// (a live node), else on the caller.
pub(crate) async fn off_reactor<T, F>(hub: &ChainHub, s: &LivePeer, job: F) -> Result<T, NetError>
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
