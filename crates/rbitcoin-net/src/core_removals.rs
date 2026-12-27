//! Follow a Core node's mempool removals over its ZMQ `sequence` topic
//! (`-zmqpubsequence`). P2P never tells a peer that a tx was dropped.

use crate::error::NetError;
use crate::reactor::BlockingRegion;
use crate::tx_relay::MempoolHub;
use crate::zmq_sequence::{SequenceEvent, SequenceSubscriber};
use bitcoin::Txid;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;

/// Bound on one connect with its ZMTP handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Apply the removals the Core node at `addr` publishes to `mp`, until the
/// task is dropped. A lost or refused connection is tried again after
/// `retry`; one warning covers an outage, however many tries it takes.
pub async fn follow_core_removals(mp: Arc<MempoolHub>, addr: SocketAddr, retry: Duration) {
    let mut warned = false;
    loop {
        let e = match subscribe(addr).await {
            Ok(mut core) => {
                rbitcoin_log::info!("core removals: subscribed to {addr}");
                warned = false;
                apply_until_lost(&mp, &mut core).await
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
) -> NetError {
    loop {
        let message = match core.next().await {
            Ok(message) => message,
            Err(e) => return e,
        };
        if message.lost {
            rbitcoin_log::warn!("core removals: messages were lost, a removal may be missing");
        }
        if let SequenceEvent::Removed { txid, .. } = message.event {
            if let Err(e) = remove(mp, txid).await {
                return e;
            }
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
