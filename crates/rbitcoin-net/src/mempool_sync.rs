//! BIP35 `mempool` request to outbound tx-relay peers (`--peer-mempool-sync`).
//!
//! Once tx relay is on, the node sends `mempool` once to each outbound
//! full-relay or manual peer that relays transactions. Core answers with its
//! whole mempool as `inv` messages of up to 50,000 entries each, parents
//! before children. The tx request tracker holds at most
//! [`MAX_PARENT_ANN_PER_PEER`] announcements per peer. For a peer that was
//! sent `mempool`, the entries above that cap wait in a per-session backlog
//! in arrival order instead of disconnecting the peer, and the heartbeat moves
//! them into the tracker as its rows are answered. A peer that was not sent
//! `mempool` is still disconnected when it overruns the cap.
//!
//! Memory: each backlog entry is a 32-byte hash and a wtxid bit, so one
//! session holds at most `MEMPOOL_SYNC_BACKLOG_CAP * 33` bytes of entries
//! (4,325,376 bytes). Work: one heartbeat looks at no more than
//! [`MAX_PARENT_ANN_PER_PEER`] backlog entries per session.

use crate::chain::ChainHub;
use crate::peers::{LivePeer, PeerConnType};
use crate::send_queue::PeerOutTx;
use crate::tx_relay::parent_req::MAX_PARENT_ANN_PER_PEER;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// Backlog entries one session keeps. A power of two, so the queue's
/// allocation does not outgrow the cap. Entries past it are dropped, as Core
/// drops announcements past its own per-peer cap.
pub const MEMPOOL_SYNC_BACKLOG_CAP: usize = 1 << 17;

/// One announcement waiting for room in the tx request tracker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitingAnn {
    pub hash: [u8; 32],
    pub wtxid: bool,
}

const _: () = assert!(std::mem::size_of::<WaitingAnn>() == 33);

/// Per-session state of the `mempool` request.
#[derive(Default)]
pub struct PeerMempoolSync {
    sent: AtomicBool,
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

    /// Queue one announcement, or count it as dropped when the backlog is full.
    pub fn push(&mut self, ann: WaitingAnn) {
        if self.queue.len() >= MEMPOOL_SYNC_BACKLOG_CAP {
            self.dropped = self.dropped.saturating_add(1);
            return;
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
}

/// An outbound full-relay or manual peer that relays transactions to us,
/// while our own tx relay is on.
fn wants_peer_mempool(hub: &ChainHub, s: &LivePeer) -> bool {
    hub.peer_mempool_sync()
        && hub.mempool().is_some_and(|m| m.relay_enabled())
        && matches!(
            s.conn_type,
            PeerConnType::OutboundFullRelay | PeerConnType::Manual
        )
        && s.relay
}

/// Send `mempool` to this session once, when [`wants_peer_mempool`] holds.
pub fn maybe_queue_mempool_request(hub: &ChainHub, out_tx: &PeerOutTx, s: &LivePeer) {
    if !wants_peer_mempool(hub, s) {
        return;
    }
    if s.mempool_sync.sent.swap(true, Ordering::AcqRel) {
        return;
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
pub fn queue_backlog_getdata(hub: &ChainHub, s: &LivePeer, out_tx: &PeerOutTx) {
    if !s.mempool_sync.sent() {
        return;
    }
    let mut backlog = s.mempool_sync.backlog();
    let dropped = backlog.take_dropped();
    if dropped > 0 {
        rbitcoin_log::info!(
            "p2p: mempool reply from peer={} dropped {dropped} announcements over the backlog cap {MEMPOOL_SYNC_BACKLOG_CAP}",
            s.id
        );
    }
    if backlog.is_empty() {
        return;
    }
    let Some(mp) = hub.mempool() else {
        return;
    };
    let relay = (mp.relay_enabled() || s.session_relay_perm()) && !hub.in_ibd();
    if !relay {
        backlog.queue = VecDeque::new();
        return;
    }
    if mp.peer_has_waiting_tx_requests(s.id) {
        return;
    }
    let wtxid_peer_scan = std::cell::OnceCell::new();
    let mut want = Vec::new();
    for _ in 0..MAX_PARENT_ANN_PER_PEER {
        let Some(ann) = backlog.queue.pop_front() else {
            break;
        };
        let mut capped = false;
        let inv = if ann.wtxid {
            crate::peer::on_inv_wtxid(
                hub,
                Some(s),
                true,
                &bitcoin::Wtxid::from_byte_array(ann.hash),
                &mut capped,
            )
        } else {
            crate::peer::on_inv_txid(
                hub,
                Some(s),
                true,
                &bitcoin::Txid::from_byte_array(ann.hash),
                &mut capped,
                &wtxid_peer_scan,
            )
        };
        if capped {
            backlog.queue.push_front(ann);
            break;
        }
        want.extend(inv);
    }
    if backlog.is_empty() {
        backlog.queue = VecDeque::new();
    }
    drop(backlog);
    if want.is_empty() {
        return;
    }
    mp.note_getdata_tx(want.len() as u64);
    let _ = out_tx.send(NetworkMessage::GetData(want));
}
