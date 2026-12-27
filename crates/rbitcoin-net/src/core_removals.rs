//! Follow a Core node's mempool removals over its ZMQ `sequence` topic
//! (`-zmqpubsequence`). P2P never tells a peer that a tx was dropped.

use crate::chain::ChainHub;
use crate::error::NetError;
use crate::mempool_sync::queue_missing;
use crate::peers::PeerHub;
use crate::reactor::BlockingRegion;
use crate::tx_relay::MempoolHub;
use crate::zmq_sequence::{SequenceEvent, SequenceSubscriber};
use bitcoin::Txid;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

/// Bound on one connect with its ZMTP handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Waits of the follower.
#[derive(Clone, Copy, Debug)]
pub struct FollowTiming {
    /// Pause before connecting again.
    pub retry: Duration,
    /// How long after Core reported a tx added the pool may lack it before it
    /// is asked for. Core answers `notfound` for a tx it took after its last
    /// `inv` round to us, and announces most of them by itself.
    pub ask_after: Duration,
}

impl FollowTiming {
    pub const DEFAULT: Self = Self {
        retry: Duration::from_secs(5),
        ask_after: Duration::from_secs(60),
    };
}

/// Most added txs waiting for their check. Later ones are not checked.
const MAX_ADDED: usize = 100_000;

/// Txs Core reported added, oldest first, each with its report time.
type Added = Mutex<VecDeque<(Instant, Txid)>>;

/// Apply the removals the Core node at `addr` publishes to the pool of `hub`,
/// until the task is dropped, and ask the `--connect` peers in `peers` for an
/// added tx the pool still lacks: Core does not announce a tx it dropped and
/// took again to a peer it announced it to before. A lost or refused
/// connection is tried again; one warning covers an outage, however many
/// tries it takes.
pub async fn follow_core_removals(
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    addr: SocketAddr,
    timing: FollowTiming,
) {
    let Some(mp) = hub.mempool().map(Arc::clone) else {
        return;
    };
    let added = Added::default();
    tokio::join!(
        follow(&mp, addr, timing.retry, &added),
        ask_for_missing(&hub, &peers, timing.ask_after, &added),
    );
}

async fn follow(mp: &Arc<MempoolHub>, addr: SocketAddr, retry: Duration, added: &Added) {
    let mut warned = false;
    loop {
        let e = match subscribe(addr).await {
            Ok(mut core) => {
                rbitcoin_log::info!("core removals: subscribed to {addr}");
                warned = false;
                apply_until_lost(mp, &mut core, added).await
            }
            Err(e) => e,
        };
        if !warned {
            rbitcoin_log::warn!("core removals: {addr}: {e}, retrying");
            warned = true;
        }
        tokio::time::sleep(retry).await;
    }
}

async fn ask_for_missing(
    hub: &Arc<ChainHub>,
    peers: &Arc<PeerHub>,
    ask_after: Duration,
    added: &Added,
) {
    let mut tick = tokio::time::interval(ask_after.min(Duration::from_secs(1)));
    loop {
        tick.tick().await;
        let due = take_due(added, ask_after);
        if due.is_empty() {
            continue;
        }
        let (hub, peers) = (Arc::clone(hub), Arc::clone(peers));
        let job = tokio::task::spawn_blocking(move || {
            let _region = BlockingRegion::enter();
            let mut missing = due;
            missing.retain(|t| hub.mempool().is_some_and(|mp| !mp.contains(t)));
            queue_missing(&hub, &peers, &missing);
        });
        if job.await.is_err() {
            rbitcoin_log::warn!("core removals: the check for missing txs failed");
        }
    }
}

fn take_due(added: &Added, ask_after: Duration) -> Vec<Txid> {
    let mut added = added.lock().unwrap_or_else(|e| e.into_inner());
    let n = added.partition_point(|(at, _)| at.elapsed() >= ask_after);
    added.drain(..n).map(|(_, txid)| txid).collect()
}

fn note_added(added: &Added, txid: Txid) {
    let mut added = added.lock().unwrap_or_else(|e| e.into_inner());
    if added.len() < MAX_ADDED {
        added.push_back((Instant::now(), txid));
    }
}

async fn subscribe(addr: SocketAddr) -> Result<SequenceSubscriber<TcpStream>, NetError> {
    tokio::time::timeout(CONNECT_TIMEOUT, async {
        SequenceSubscriber::subscribe(TcpStream::connect(addr).await?).await
    })
    .await
    .map_err(|_| NetError::Timeout)?
}

/// Apply messages in order until the connection fails, and return why.
async fn apply_until_lost(
    mp: &Arc<MempoolHub>,
    core: &mut SequenceSubscriber<TcpStream>,
    added: &Added,
) -> NetError {
    loop {
        let message = match core.next().await {
            Ok(message) => message,
            Err(e) => return e,
        };
        if message.lost {
            rbitcoin_log::warn!("core removals: messages were lost, a removal may be missing");
        }
        match message.event {
            SequenceEvent::Added { txid, .. } => note_added(added, txid),
            SequenceEvent::Removed { txid, .. } => {
                if let Err(e) = remove(mp, txid).await {
                    return e;
                }
            }
            SequenceEvent::BlockConnected(_) | SequenceEvent::BlockDisconnected(_) => {}
        }
    }
}

/// The removal takes mempool locks, so it runs on the blocking pool.
async fn remove(mp: &Arc<MempoolHub>, txid: Txid) -> Result<usize, NetError> {
    let mp = Arc::clone(mp);
    tokio::task::spawn_blocking(move || {
        let _region = BlockingRegion::enter();
        mp.remove_core_dropped(&txid)
    })
    .await
    .map_err(|_| NetError::Protocol("core removal job join failed"))
}
