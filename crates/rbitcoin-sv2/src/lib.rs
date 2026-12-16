//! Stratum v2 Template Distribution Protocol server (sv2-spec 07).
//!
//! Noise_NX over TCP is the only transport. Plan and constraints:
//! `docs/sv2-template-provider.md`.

#[doc(hidden)]
pub mod session;
#[doc(hidden)]
pub mod template;
pub mod testutil;
#[doc(hidden)]
pub mod transport;

use bitcoin::secp256k1::{Keypair, Secp256k1};
use rbitcoin_net::{ChainHub, RequestMeter};
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

pub use transport::Frame;

/// Concurrent TDP sessions. RAM trade (CONTRIBUTING 9): each session keeps
/// up to 64 templates sharing the mempool's tx bodies (about 24 KB of
/// pointers per full template). Bodies that leave the pool stay alive while
/// a template holds them: at most 64 × ~4 MB per session if every template's
/// txs were replaced, ~2 GB across the cap, which costs the replacer
/// replacement fees on every interval.
pub const MAX_SESSIONS: usize = 8;

/// Sessions one netgroup (IPv4 `/16`, IPv6 `/32`, as Core's `GetGroup`
/// without asmap, also under `--asmap`) may hold at once. A silent SRI pool
/// and a silent attacker look the same, so no idle deadline can tell them
/// apart; a share keeps one network from taking the whole table.
/// `127.0.0.1` and `::1` are two netgroups. The default for
/// [`Sv2TpConfig::netgroup_sessions`].
pub const MAX_SESSIONS_PER_NETGROUP: usize = MAX_SESSIONS / 2;

/// Bound how long a vanished client holds its session. Sessions may stay
/// silent for hours, and a client that drops without a FIN would otherwise
/// keep its slot and netgroup share until a template write times out in the
/// kernel (about 15 minutes on Linux).
///
/// Keepalive probes an idle socket after 30 s, then every 10 s, 3 times.
/// Linux sends no probe while a pushed template is unacknowledged, so there
/// `TCP_USER_TIMEOUT` also closes a socket whose data goes unacknowledged
/// for 60 s.
#[doc(hidden)]
pub fn set_session_keepalive(stream: &tokio::net::TcpStream) -> std::io::Result<()> {
    let sock = socket2::SockRef::from(stream);
    let ka = socket2::TcpKeepalive::new().with_time(Duration::from_secs(30));
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    let ka = ka.with_interval(Duration::from_secs(10)).with_retries(3);
    // Each option is tried even when the other fails; an error is returned
    // for the caller's log.
    #[cfg(target_os = "linux")]
    let user_timeout = sock.set_tcp_user_timeout(Some(Duration::from_secs(60)));
    #[cfg(not(target_os = "linux"))]
    let user_timeout = Ok(());
    sock.set_tcp_keepalive(&ka).and(user_timeout)
}

/// Default [`Sv2TpConfig::setup_timeout`]. A session holds a slot from TCP
/// accept, so without it `MAX_SESSIONS` silent sockets lock clients out.
pub const SETUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on [`Sv2TpConfig::idle_timeout`]; the idle deadline is
/// `Instant + idle_timeout`, which panics on overflow.
pub const MAX_IDLE_TIMEOUT: Duration = Duration::from_hours(24);

/// Default [`Sv2TpConfig::write_timeout`].
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default [`Sv2TpConfig::fee_delta`] (stratum-mining `sv2-tp`
/// `-sv2feedelta`).
pub const FEE_DELTA: u64 = 1000;

/// Default [`Sv2TpConfig::template_interval`] (stratum-mining `sv2-tp`
/// `-templateinterval`).
pub const TEMPLATE_INTERVAL: Duration = Duration::from_secs(5);

/// How long a changed coinbase budget waits after the previous template.
/// A client cycling budgets costs at most one mempool-locked build per this
/// interval. A changed budget can lag by up to this long. Tip events are
/// not delayed.
pub const CONSTRAINTS_COOLDOWN: Duration = Duration::from_secs(1);
/// What the suite passes on [`Sv2TpConfig::constraints_cooldown`] so a test
/// that waits for the next budget stays at the old debug cadence. The node
/// binary passes [`CONSTRAINTS_COOLDOWN`].
#[doc(hidden)]
pub const CONSTRAINTS_COOLDOWN_TEST: Duration = Duration::from_millis(100);

/// Lower bound on [`Sv2TpConfig::template_interval`]. CPU trade: each check
/// after a mempool change is one build under the mempool read lock, so a
/// session costs at most ten per second.
pub const MIN_TEMPLATE_INTERVAL: Duration = Duration::from_millis(100);

/// Upper bound on [`Sv2TpConfig::template_interval`]; each check deadline is
/// `Instant + template_interval`, which panics on overflow.
pub const MAX_TEMPLATE_INTERVAL: Duration = Duration::from_hours(24);

/// Upper bound on [`Sv2TpConfig::stale_grace`]; the grace deadline is
/// `Instant + stale_grace`, which panics on overflow.
pub const MAX_STALE_GRACE: Duration = Duration::from_hours(24);

pub struct Sv2TpConfig {
    pub listen: SocketAddr,
    /// Tip, params, and the attached mempool the templates are built from.
    pub chain: Arc<ChainHub>,
    /// Authority secret key; clients pin its x-only public key.
    pub authority_secret: [u8; 32],
    /// Validity of the per-connection Noise certificate signed by the authority.
    pub cert_validity: Duration,
    /// How long a template on a replaced prev hash still answers requests.
    pub stale_grace: Duration,
    /// Deadline from TCP accept through the Noise handshake,
    /// `SetupConnection`, and the first `CoinbaseOutputConstraints`.
    pub setup_timeout: Duration,
    /// After the first `CoinbaseOutputConstraints`, a session that handles no
    /// frame for this long is dropped. It moves only when a frame arrives;
    /// tip and fee pushes do not refresh it. `None`: no idle deadline.
    pub idle_timeout: Option<Duration>,
    /// A socket write that makes no progress this long closes the session,
    /// so a client that stops reading cannot hold a slot.
    pub write_timeout: Duration,
    /// With the tip unchanged, a rebuild is pushed only when its fees are at
    /// least this many sats above the session's last template.
    pub fee_delta: u64,
    /// Minimum time from a session's last push to a fee push; the mempool
    /// is checked once per interval.
    pub template_interval: Duration,
    /// How long a changed coinbase budget waits after the previous template.
    /// The node passes [`CONSTRAINTS_COOLDOWN`].
    pub constraints_cooldown: Duration,
    /// Sessions one netgroup may hold, 1 to [`MAX_SESSIONS`]
    /// (default [`MAX_SESSIONS_PER_NETGROUP`]). [`MAX_SESSIONS`] turns the
    /// share off, for miners behind one NAT, LAN or loopback tunnel.
    pub netgroup_sessions: usize,
}

/// Template work across this listener's sessions, for `tip: perf` and
/// `/metrics`.
#[derive(Default)]
pub struct Sv2TpStats {
    /// Fee checks: one per session per interval once it has a template.
    /// Counted only; a check that builds is timed under `builds`.
    pub fee_checks: RequestMeter,
    /// Template builds (constraints, tip, fee check), wall time each.
    pub builds: RequestMeter,
}

pub struct Sv2TpHandle {
    pub local_addr: SocketAddr,
    pub stats: Arc<Sv2TpStats>,
    /// X-only authority public key the clients verify the certificate against.
    pub authority_pubkey: [u8; 32],
    pub task: JoinHandle<()>,
    pub sessions: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Sv2TpHandle {
    /// The authority public key as SRI `key-utils` prints it (the form JDC
    /// and pool configs take): base58check of version `1u16` LE, then the
    /// x-only key.
    pub fn authority_key(&self) -> String {
        let mut v = [0u8; 34];
        v[..2].copy_from_slice(&1u16.to_le_bytes());
        v[2..].copy_from_slice(&self.authority_pubkey);
        bitcoin::base58::encode_check(&v)
    }

    pub fn stats(&self) -> Arc<Sv2TpStats> {
        Arc::clone(&self.stats)
    }

    pub async fn shutdown(self) {
        self.task.abort();
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        for t in sessions.drain(..) {
            t.abort();
        }
    }
}

/// Log the end of one session. A client causes any socket error by closing
/// or resetting, so those log at DEBUG. A task this side spawned that panicked
/// or was cancelled logs at WARN.
#[doc(hidden)]
pub fn log_disconnect(peer: SocketAddr, how: &io::Result<()>) {
    match how {
        Ok(()) => rbitcoin_log::debug!(Sv2, "disconnect {peer}"),
        Err(e) if rbitcoin_net::is_join_error(e) => {
            rbitcoin_log::warn!("sv2: disconnect {peer} (task join: {e})")
        }
        Err(e) => rbitcoin_log::debug!(Sv2, "disconnect {peer} ({e})"),
    }
}

/// Bind the listener and serve TDP sessions until [`Sv2TpHandle::shutdown`].
///
/// At `MAX_SESSIONS`, or at [`Sv2TpConfig::netgroup_sessions`] from the
/// newcomer's netgroup, the next connection is closed before the handshake;
/// existing sessions are not touched.
pub async fn run_sv2_tp(config: Sv2TpConfig) -> io::Result<Sv2TpHandle> {
    // noise_sv2 casts `cert_validity.as_secs()` to u32; a larger value wraps.
    if u32::try_from(config.cert_validity.as_secs()).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "sv2 cert_validity: over u32::MAX seconds",
        ));
    }
    if config.stale_grace > MAX_STALE_GRACE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("sv2 stale_grace: over {}s", MAX_STALE_GRACE.as_secs()),
        ));
    }
    if !(1..=MAX_SESSIONS).contains(&config.netgroup_sessions) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("sv2 netgroup_sessions: want 1..={MAX_SESSIONS}"),
        ));
    }
    if config.idle_timeout.is_some_and(|t| t > MAX_IDLE_TIMEOUT) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("sv2 idle_timeout: over {}s", MAX_IDLE_TIMEOUT.as_secs()),
        ));
    }
    if !(MIN_TEMPLATE_INTERVAL..=MAX_TEMPLATE_INTERVAL).contains(&config.template_interval) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "sv2 template_interval: want {}ms to {}s",
                MIN_TEMPLATE_INTERVAL.as_millis(),
                MAX_TEMPLATE_INTERVAL.as_secs()
            ),
        ));
    }
    let keypair =
        Keypair::from_seckey_slice(&Secp256k1::new(), &config.authority_secret).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("sv2 authority key: {e}"),
            )
        })?;
    let authority_pubkey = keypair.x_only_public_key().0.serialize();
    let authority_secret = config.authority_secret;
    let cert_validity = config.cert_validity;
    let stale_grace = config.stale_grace;
    let setup_timeout = config.setup_timeout;
    let idle_timeout = config.idle_timeout;
    let write_timeout = config.write_timeout;
    let fee_push = session::FeePush {
        delta: config.fee_delta,
        interval: config.template_interval,
    };
    let constraints_cooldown = config.constraints_cooldown;
    let netgroup_sessions = config.netgroup_sessions;
    let chain = config.chain;
    let listener = rbitcoin_net::listen::bind_tcp(config.listen)?;
    let local_addr = listener.local_addr()?;
    let stats = Arc::new(Sv2TpStats::default());
    let slots = Arc::new(Semaphore::new(MAX_SESSIONS));
    let groups = Arc::new(Mutex::new(HashMap::new()));
    let flight = Arc::new(template::TemplateFlight::new());
    let sessions: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
    let sessions_c = sessions.clone();
    let stats_c = Arc::clone(&stats);

    let task = tokio::spawn(async move {
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(a) => a,
                Err(e) => {
                    rbitcoin_log::warn!("sv2: accept failed ({e})");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            // Linux autotunes SO_SNDBUF up to tcp_wmem max. write() keeps
            // completing into that buffer after the peer stops reading, so
            // the deadline does not start. The write-deadline test pins a
            // small buffer on the accepted socket.
            #[cfg(all(debug_assertions, target_os = "linux"))]
            test_send_buffer::apply(&stream);
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                rbitcoin_log::warn_repeated(
                    rbitcoin_log::RepeatedInfo::Sv2AtMaxSessions,
                    format_args!("sv2: reject {peer} (at max_sessions={MAX_SESSIONS})"),
                );
                drop(stream);
                continue;
            };
            let Some(group) = GroupShare::take(&groups, peer, netgroup_sessions) else {
                rbitcoin_log::warn_repeated(
                    rbitcoin_log::RepeatedInfo::Sv2AtMaxSessions,
                    format_args!("sv2: reject {peer} (netgroup at {netgroup_sessions} sessions)"),
                );
                drop(stream);
                continue;
            };
            let responder = match noise_sv2::Responder::from_authority_kp(
                &authority_pubkey,
                &authority_secret,
                cert_validity,
            ) {
                Ok(r) => r,
                Err(e) => {
                    rbitcoin_log::warn!("sv2: responder for {peer} ({e:?})");
                    continue;
                }
            };
            if let Err(e) = set_session_keepalive(&stream) {
                rbitcoin_log::debug!(Sv2, "keepalive for {peer} ({e})");
            }
            rbitcoin_log::debug!(Sv2, "connect {peer}");
            let chain = Arc::clone(&chain);
            let stats = Arc::clone(&stats_c);
            let flight = Arc::clone(&flight);
            let h = tokio::spawn(async move {
                let _slot = (slot, group);
                let how = session::serve(
                    stream,
                    responder,
                    chain,
                    stale_grace,
                    setup_timeout,
                    idle_timeout,
                    write_timeout,
                    fee_push,
                    constraints_cooldown,
                    stats,
                    flight,
                )
                .await;
                log_disconnect(peer, &how);
            });
            let mut g = sessions_c.lock().unwrap_or_else(|e| e.into_inner());
            g.retain(|t| !t.is_finished());
            g.push(h);
        }
    });

    Ok(Sv2TpHandle {
        local_addr,
        stats,
        authority_pubkey,
        task,
        sessions,
    })
}

/// One session's place in its netgroup's
/// [`Sv2TpConfig::netgroup_sessions`] share, returned on drop.
struct GroupShare {
    groups: Arc<Mutex<HashMap<u64, usize>>>,
    key: u64,
}

impl GroupShare {
    /// `None`: `peer`'s netgroup already holds its share.
    fn take(
        groups: &Arc<Mutex<HashMap<u64, usize>>>,
        peer: SocketAddr,
        share: usize,
    ) -> Option<Self> {
        let key = rbitcoin_net::netgroup(peer, None);
        let mut g = groups.lock().unwrap_or_else(|e| e.into_inner());
        let n = g.entry(key).or_default();
        if *n >= share {
            return None;
        }
        *n += 1;
        Some(Self {
            groups: Arc::clone(groups),
            key,
        })
    }
}

impl Drop for GroupShare {
    fn drop(&mut self) {
        let mut g = self.groups.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = g.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                g.remove(&self.key);
            }
        }
    }
}

/// Accepted-socket `SO_SNDBUF` pin for the write-deadline test.
///
/// `write()` returns as soon as the bytes fit in the send buffer. With
/// autotune that is several MiB, so a client that never reads still looks
/// like a live writer and the deadline never starts. The pin is keyed by
/// the listener address so another test's accept keeps autotune.
#[cfg(all(debug_assertions, target_os = "linux"))]
#[doc(hidden)]
pub mod test_send_buffer {
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::os::fd::AsRawFd;
    use std::sync::{LazyLock, Mutex};
    use tokio::net::TcpStream;

    static PINS: LazyLock<Mutex<HashMap<SocketAddr, u32>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub struct Guard {
        addr: SocketAddr,
    }

    pub fn pin(addr: SocketAddr, bytes: u32) -> Guard {
        PINS.lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(addr, bytes);
        Guard { addr }
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            PINS.lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.addr);
        }
    }

    pub(crate) fn apply(stream: &TcpStream) {
        let Ok(addr) = stream.local_addr() else {
            return;
        };
        let n = {
            let pins = PINS.lock().unwrap_or_else(|e| e.into_inner());
            let Some(n) = pins.get(&addr).copied() else {
                return;
            };
            n
        };
        unsafe extern "C" {
            fn setsockopt(fd: i32, level: i32, opt: i32, val: *const i32, len: u32) -> i32;
            fn getsockopt(fd: i32, level: i32, opt: i32, val: *mut i32, len: *mut u32) -> i32;
        }
        // linux/asm-generic/socket.h: SOL_SOCKET = 1, SO_SNDBUF = 7.
        let fd = stream.as_raw_fd();
        let val = n as i32;
        // SAFETY: `fd` is the accepted stream. `val` is one i32 and `len` is
        // its size. SOL_SOCKET / SO_SNDBUF take that pointer.
        let rc = unsafe { setsockopt(fd, 1, 7, &val, 4) };
        assert_eq!(rc, 0, "SO_SNDBUF: {}", std::io::Error::last_os_error());
        let mut got = 0i32;
        let mut len = 4u32;
        // SAFETY: same socket. `got` is one i32 and `len` is in-out its size.
        let rc = unsafe { getsockopt(fd, 1, 7, &mut got, &mut len) };
        assert_eq!(rc, 0, "SO_SNDBUF get: {}", std::io::Error::last_os_error());
        // The kernel doubles the value for bookkeeping. Above 64KiB means the
        // pin did not stick and autotune is still in effect.
        assert!(
            got > 0 && got <= 64 * 1024,
            "SO_SNDBUF stayed {got} after requesting {n}"
        );
    }
}
