//! Counts the bytes each socket reads and writes, and the node's totals.
//!
//! Each direction of a socket has one writer. [`CountersHandle`] is not
//! `Clone`, and [`CountersHandle::wrap`] consumes it to make the socket's one
//! [`CountRead`] and one [`CountWrite`]. [`NetTotals::resume_recv`] only hands
//! the receive flow to a successor [`CountRead`] after the previous one drops
//! (`Release`/`Acquire`). Nothing else in this file writes to `FlowCounters`,
//! so `FlowCounters::add` can use a plain load and store.

use crate::v2::node_secs;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Counts the bytes received and sent on all sockets since start, like
/// Core's `nTotalBytesRecv` and `nTotalBytesSent`.
#[doc(hidden)]
pub struct NetTotals {
    /// A clone of `PeerHub::mock_now`.
    clock: Arc<AtomicU64>,
    sockets: Mutex<Sockets>,
}

impl NetTotals {
    pub fn new(clock: Arc<AtomicU64>) -> Self {
        Self {
            clock,
            sockets: Mutex::default(),
        }
    }

    /// Returns the handle to a new socket's counters.
    pub fn open_socket(&self) -> CountersHandle {
        let counters = Arc::<SocketCounters>::default();
        let mut sockets = self.sockets();
        sockets.sweep();
        sockets.open.push(Arc::clone(&counters));
        CountersHandle {
            counters,
            clock: Arc::clone(&self.clock),
        }
    }

    pub fn totals(&self) -> NetBytes {
        let mut sockets = self.sockets();
        sockets.sweep();
        sockets
            .open
            .iter()
            .fold(sockets.closed, |t, s| t + s.load())
    }

    /// Returns the length of `open` without sweeping.
    #[doc(hidden)]
    pub fn open_sockets(&self) -> usize {
        self.sockets().open.len()
    }

    #[doc(hidden)]
    pub fn resume_recv<R>(&self, counters: Arc<SocketCounters>, read: R) -> Option<CountRead<R>> {
        counters
            .recv_active
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        Some(CountRead {
            inner: read,
            counters,
            clock: Arc::clone(&self.clock),
        })
    }

    fn sockets(&self) -> std::sync::MutexGuard<'_, Sockets> {
        self.sockets.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A count of bytes received and sent.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetBytes {
    pub recv: u64,
    pub sent: u64,
}

impl std::ops::Add for NetBytes {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            recv: self.recv + other.recv,
            sent: self.sent + other.sent,
        }
    }
}

impl std::ops::AddAssign for NetBytes {
    fn add_assign(&mut self, other: Self) {
        *self = *self + other;
    }
}

/// The one handle to a socket's counters. Not `Clone`.
#[derive(Debug)]
pub struct CountersHandle {
    counters: Arc<SocketCounters>,
    /// A clone of `PeerHub::mock_now`.
    clock: Arc<AtomicU64>,
}

impl CountersHandle {
    /// Returns a handle to counters that no `NetTotals` includes.
    pub fn detached() -> Self {
        Self {
            counters: Arc::default(),
            clock: Arc::default(),
        }
    }

    #[doc(hidden)]
    pub fn counters(&self) -> Arc<SocketCounters> {
        Arc::clone(&self.counters)
    }

    /// Wraps the two halves of the socket so they count the bytes they move.
    #[doc(hidden)]
    pub fn wrap<R, W>(self, read: R, write: W) -> (CountRead<R>, CountWrite<W>) {
        let read = CountRead {
            inner: read,
            counters: Arc::clone(&self.counters),
            clock: Arc::clone(&self.clock),
        };
        let write = CountWrite {
            inner: write,
            counters: self.counters,
            clock: self.clock,
        };
        (read, write)
    }
}

/// Contains the counters for one socket.
#[doc(hidden)]
#[derive(Debug)]
pub struct SocketCounters {
    recv: FlowCounters,
    sent: FlowCounters,
    recv_active: AtomicBool,
}

impl Default for SocketCounters {
    fn default() -> Self {
        Self {
            recv: FlowCounters::default(),
            sent: FlowCounters::default(),
            recv_active: AtomicBool::new(true),
        }
    }
}

impl SocketCounters {
    pub fn recv(&self) -> u64 {
        self.recv.bytes.load(Ordering::Relaxed)
    }

    pub fn sent(&self) -> u64 {
        self.sent.bytes.load(Ordering::Relaxed)
    }

    /// Returns the unix second of the last read, or zero if there was none.
    pub fn last_recv(&self) -> u64 {
        self.recv.last_secs.load(Ordering::Relaxed)
    }

    /// Returns the unix second of the last write, or zero if there was none.
    pub fn last_sent(&self) -> u64 {
        self.sent.last_secs.load(Ordering::Relaxed)
    }

    fn load(&self) -> NetBytes {
        NetBytes {
            recv: self.recv(),
            sent: self.sent(),
        }
    }
}

#[doc(hidden)]
pub struct CountRead<R> {
    inner: R,
    counters: Arc<SocketCounters>,
    clock: Arc<AtomicU64>,
}

impl<R> Drop for CountRead<R> {
    fn drop(&mut self) {
        self.counters.recv_active.store(false, Ordering::Release);
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for CountRead<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let added = buf.filled().len().saturating_sub(before);
                if added > 0 {
                    self.counters.recv.add(added as u64, &self.clock);
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

#[doc(hidden)]
pub struct CountWrite<W> {
    inner: W,
    counters: Arc<SocketCounters>,
    clock: Arc<AtomicU64>,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for CountWrite<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(n)) => {
                if n > 0 {
                    self.counters.sent.add(n as u64, &self.clock);
                }
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[derive(Default)]
struct Sockets {
    /// The total bytes of closed sockets.
    closed: NetBytes,
    /// The counters of open sockets. A closed socket stays here until the
    /// next sweep.
    open: Vec<Arc<SocketCounters>>,
}

impl Sockets {
    /// Sweep counters for closed sockets into `closed`.
    fn sweep(&mut self) {
        let closed = &mut self.closed;
        self.open.retain_mut(|socket| {
            // `get_mut` is a CAS; do a cheap `strong_count` load to check first.
            if Arc::strong_count(socket) > 1 {
                return true;
            }
            // `get_mut` synchronizes with the other holders' drops, so
            // `load` sees every byte they counted.
            match Arc::get_mut(socket) {
                Some(last) => {
                    *closed += last.load();
                    false
                }
                None => true,
            }
        });
    }
}

/// Contains the read/write bytes in one direction for one socket. Contains
/// the unix second since last read/write. Aligned to avoid contention by
/// read and write tasks.
#[derive(Debug, Default)]
#[repr(align(128))]
struct FlowCounters {
    bytes: AtomicU64,
    last_secs: AtomicU64,
}

impl FlowCounters {
    /// Only the one adapter for this flow calls this, so a load and a store
    /// count every byte without a locked `fetch_add`.
    fn add(&self, n: u64, clock: &AtomicU64) {
        let bytes = self.bytes.load(Ordering::Relaxed) + n;
        self.bytes.store(bytes, Ordering::Relaxed);
        self.last_secs.store(node_secs(clock), Ordering::Relaxed);
    }
}
