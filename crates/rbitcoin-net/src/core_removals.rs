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
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::task::{JoinError, JoinHandle};

/// Bound on one connect with its ZMTP handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Waits of the follower.
#[derive(Clone, Copy, Debug)]
pub struct FollowTiming {
    /// Pause before connecting again.
    pub retry: Duration,
    /// How long a report waits before it is acted on. Core reports a change
    /// at once but sends us the tx with a later `inv` round, 5 s apart on
    /// average. A replacement has to arrive first, to be recorded as one, and
    /// most added txs arrive without being asked for.
    pub settle: Duration,
}

impl FollowTiming {
    pub const DEFAULT: Self = Self {
        retry: Duration::from_secs(5),
        settle: Duration::from_secs(60),
    };
}

/// Most reports waiting at once.
pub const MAX_REPORTS: usize = 100_000;

/// What Core reported about a tx.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Report {
    Added,
    Removed,
}

/// Reports waiting for their time. The last one about a tx counts.
#[derive(Default)]
pub struct Reports {
    queue: VecDeque<(Instant, u64, Txid)>,
    last: HashMap<Txid, (u64, Report)>,
    next: u64,
}

impl Reports {
    /// Keep a report made at `at`. `false` when [`MAX_REPORTS`] wait: then it
    /// is not kept, and an earlier one about the same tx no longer counts.
    #[must_use]
    pub fn note(&mut self, at: Instant, txid: Txid, report: Report) -> bool {
        if self.queue.len() >= MAX_REPORTS {
            self.last.remove(&txid);
            return false;
        }
        self.queue.push_back((at, self.next, txid));
        self.last.insert(txid, (self.next, report));
        self.next += 1;
        true
    }

    /// Take the reports made up to `until`, oldest first.
    pub fn take_until(&mut self, until: Instant) -> Vec<(Txid, Report)> {
        let n = self.queue.partition_point(|(at, _, _)| *at <= until);
        let mut due = Vec::new();
        for (_, number, txid) in self.queue.drain(..n) {
            if let Entry::Occupied(last) = self.last.entry(txid) {
                if last.get().0 == number {
                    due.push((txid, last.remove().1));
                }
            }
        }
        due
    }
}

/// Most blocking jobs at once: a due batch, and a removal that found no room.
const JOBS: u32 = 2;

/// Blocking work of the follower. A job outlives the task that started it, so
/// it holds a permit for [`CoreRemovals::shutdown`] to wait on, and looks at
/// `stop` between two txs.
struct Work {
    stop: AtomicBool,
    permits: Arc<Semaphore>,
}

impl Work {
    async fn run(
        self: &Arc<Self>,
        job: impl FnOnce(&AtomicBool) + Send + 'static,
    ) -> Result<(), JoinError> {
        let permit = Arc::clone(&self.permits).acquire_owned().await;
        let work = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _region = BlockingRegion::enter();
            job(&work.stop);
        })
        .await
    }
}

/// The running follower. Dropping it stops it, so an early return of the node
/// leaves none behind. A drop cannot wait: a removal in progress still ends
/// after it. [`Self::shutdown`] waits for it.
pub struct CoreRemovals {
    task: JoinHandle<()>,
    work: Arc<Work>,
}

impl Drop for CoreRemovals {
    fn drop(&mut self) {
        self.work.stop.store(true, Ordering::Release);
        self.task.abort();
    }
}

impl CoreRemovals {
    /// Start [`follow_core_removals`] for the Core node at `addr`.
    pub fn spawn(
        hub: Arc<ChainHub>,
        peers: Arc<PeerHub>,
        addr: SocketAddr,
        timing: FollowTiming,
    ) -> Self {
        let work = Arc::new(Work {
            stop: AtomicBool::new(false),
            permits: Arc::new(Semaphore::new(JOBS as usize)),
        });
        let task = follow_core_removals(hub, peers, addr, timing, Arc::clone(&work));
        Self {
            task: tokio::spawn(task),
            work,
        }
    }

    /// Stop, and wait until no job changes the pool any more.
    pub async fn shutdown(mut self) {
        self.work.stop.store(true, Ordering::Release);
        self.task.abort();
        let _ = (&mut self.task).await;
        drop(self.work.permits.acquire_many(JOBS).await);
    }

    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
}

/// Apply the removals the Core node at `addr` publishes to the pool of `hub`,
/// until the task is dropped, and ask the `--connect` peers in `peers` for an
/// added tx the pool still lacks: Core does not announce a tx it dropped and
/// took again to a peer it announced it to before. A lost or refused
/// connection is tried again; one warning covers an outage, however many
/// tries it takes.
async fn follow_core_removals(
    hub: Arc<ChainHub>,
    peers: Arc<PeerHub>,
    addr: SocketAddr,
    timing: FollowTiming,
    work: Arc<Work>,
) {
    let Some(mp) = hub.mempool().map(Arc::clone) else {
        return;
    };
    mp.core_reports.follow();
    let reports = Mutex::default();
    tokio::join!(
        follow(&mp, addr, timing.retry, &reports, &work),
        act_on_settled(&hub, &peers, timing.settle, &reports, &work),
    );
}

async fn follow(
    mp: &Arc<MempoolHub>,
    addr: SocketAddr,
    retry: Duration,
    reports: &Mutex<Reports>,
    work: &Arc<Work>,
) {
    let mut warned = false;
    loop {
        let e = match subscribe(addr).await {
            Ok(mut core) => {
                rbitcoin_log::info!("core removals: subscribed to {addr}");
                warned = false;
                mp.core_reports.note_gap();
                let e = note_until_lost(mp, &mut core, reports, work).await;
                mp.core_reports.set_live(false);
                e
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

async fn act_on_settled(
    hub: &Arc<ChainHub>,
    peers: &Arc<PeerHub>,
    settle: Duration,
    reports: &Mutex<Reports>,
    work: &Arc<Work>,
) {
    let mut tick = tokio::time::interval(settle.min(Duration::from_secs(1)));
    loop {
        tick.tick().await;
        let Some(until) = Instant::now().checked_sub(settle) else {
            continue;
        };
        let due = lock(reports).take_until(until);
        if due.is_empty() {
            continue;
        }
        let (hub, peers) = (Arc::clone(hub), Arc::clone(peers));
        let job = work.run(move |stop| act_on(&hub, &peers, &due, stop));
        if job.await.is_err() {
            rbitcoin_log::warn!("core removals: applying reports failed");
        }
    }
}

/// Remove what Core dropped, and ask for what it added and the pool lacks.
/// Takes mempool locks, so it runs on the blocking pool. Leaves the rest once
/// `stop` is set.
#[doc(hidden)]
pub fn act_on(hub: &ChainHub, peers: &PeerHub, due: &[(Txid, Report)], stop: &AtomicBool) {
    let Some(mp) = hub.mempool() else {
        return;
    };
    let mut missing = Vec::new();
    for (txid, report) in due {
        if stop.load(Ordering::Acquire) {
            return;
        }
        match report {
            Report::Removed => {
                mp.remove_core_dropped(txid);
            }
            Report::Added if !mp.contains(txid) => missing.push(*txid),
            Report::Added => {}
        }
    }
    if !missing.is_empty() {
        queue_missing(hub, peers, &missing);
    }
}

fn lock(reports: &Mutex<Reports>) -> MutexGuard<'_, Reports> {
    reports.lock().unwrap_or_else(|e| e.into_inner())
}

/// Connect with TCP keepalive: the topic can be quiet for long, and a Core
/// host that went away without closing would otherwise never be noticed.
#[doc(hidden)]
pub async fn connect(addr: SocketAddr) -> std::io::Result<TcpStream> {
    let stream = TcpStream::connect(addr).await?;
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(15));
    socket2::SockRef::from(&stream).set_tcp_keepalive(&keepalive)?;
    Ok(stream)
}

async fn subscribe(addr: SocketAddr) -> Result<SequenceSubscriber<TcpStream>, NetError> {
    tokio::time::timeout(CONNECT_TIMEOUT, async {
        SequenceSubscriber::subscribe(connect(addr).await?).await
    })
    .await
    .map_err(|_| NetError::Timeout)?
}

/// Keep the reports until the connection fails, and return why.
async fn note_until_lost(
    mp: &Arc<MempoolHub>,
    core: &mut SequenceSubscriber<TcpStream>,
    reports: &Mutex<Reports>,
    work: &Arc<Work>,
) -> NetError {
    let mut warned_full = false;
    loop {
        let message = match core.next().await {
            Ok(message) => message,
            Err(e) => return e,
        };
        mp.core_reports.set_live(true);
        if message.lost {
            rbitcoin_log::warn!("core removals: messages were lost, a removal may be missing");
            mp.core_reports.note_gap();
        }
        let (txid, report) = match message.event {
            SequenceEvent::Added { txid, .. } => (txid, Report::Added),
            SequenceEvent::Removed { txid, .. } => (txid, Report::Removed),
            SequenceEvent::BlockConnected(_) | SequenceEvent::BlockDisconnected(_) => continue,
        };
        if report == Report::Added {
            mp.core_reports.note_reported(&txid);
        }
        if lock(reports).note(Instant::now(), txid, report) {
            continue;
        }
        mp.core_reports.note_gap();
        if !warned_full {
            rbitcoin_log::warn!(
                "core removals: {MAX_REPORTS} reports wait, applying removals at once"
            );
            warned_full = true;
        }
        if report == Report::Removed {
            let mp = Arc::clone(mp);
            let job = work.run(move |_| {
                mp.remove_core_dropped(&txid);
            });
            if job.await.is_err() {
                return NetError::Protocol("core removal job join failed");
            }
        }
    }
}
