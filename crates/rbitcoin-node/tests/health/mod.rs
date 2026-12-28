use axum::Router;
use rbitcoin_consensus::ChainParams;
use rbitcoin_electrum::{run_electrum, ElectrumConfig, TipNotify, LISTEN_DOWN, LISTEN_UP};
use rbitcoin_log::progress;
use rbitcoin_node::health::*;
use rbitcoin_primitives::Network;
use rbitcoin_query::Query;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

fn following() -> ReadySnapshot {
    ReadySnapshot {
        phase: Phase::Following,
        in_ibd: false,
        blocks: 100,
        headers: 100,
        tip_age_secs: Some(0),
        max_tip_age_secs: 24 * 60 * 60,
        sh: ShStatus::Off,
        electrum_listen: rbitcoin_electrum::LISTEN_OFF,
    }
}

/// Phase, header-lag, scripthash-lag, and tip-age boundaries. One live
/// node would need a header fork, a stalled index, and a tip older than
/// `--max-tip-age` at once. `node_listen_and_exit` owns the HTTP answers
/// a probe sees: live during initial block download and ready after a fresh
/// block.
#[test]
fn readiness_reports_the_first_failing_gate() {
    let mut cases = Vec::new();
    for phase in Phase::ALL {
        let want = match phase {
            Phase::Following => Ok(()),
            other => Err(other.as_str().to_string()),
        };
        cases.push((
            ReadySnapshot {
                phase,
                in_ibd: phase != Phase::Following,
                ..following()
            },
            want,
        ));
    }
    cases.push((
        ReadySnapshot {
            in_ibd: true,
            headers: 200,
            ..following()
        },
        Err("initial block download".into()),
    ));
    let behind = |n: u32, sh: ShStatus| ReadySnapshot {
        headers: 100 + n,
        sh,
        ..following()
    };
    cases.push((behind(READY_LAG_BLOCKS, ShStatus::Off), Ok(())));
    cases.push((
        behind(READY_LAG_BLOCKS + 1, ShStatus::Lag(0)),
        Err(format!(
            "tip {} blocks behind headers",
            READY_LAG_BLOCKS + 1
        )),
    ));
    cases.push((
        behind(READY_LAG_BLOCKS + 1, ShStatus::Degraded),
        Err(format!(
            "tip {} blocks behind headers",
            READY_LAG_BLOCKS + 1
        )),
    ));
    cases.push((
        behind(0, ShStatus::Degraded),
        Err("scripthash index degraded".into()),
    ));
    cases.push((behind(0, ShStatus::Lag(READY_LAG_BLOCKS)), Ok(())));
    cases.push((
        behind(0, ShStatus::Lag(READY_LAG_BLOCKS + 1)),
        Err(format!(
            "scripthash index {} blocks behind tip",
            READY_LAG_BLOCKS + 1
        )),
    ));
    cases.push((
        ReadySnapshot {
            headers: 90,
            ..following()
        },
        Ok(()),
    ));
    let stale = |age: u64| ReadySnapshot {
        tip_age_secs: Some(age),
        ..following()
    };
    cases.push((stale(24 * 60 * 60), Ok(())));
    cases.push((
        stale(24 * 60 * 60 + 1),
        Err("tip stale (last block 86401s ago)".into()),
    ));
    cases.push((
        ReadySnapshot {
            tip_age_secs: None,
            ..following()
        },
        Ok(()),
    ));
    for (snap, want) in cases {
        assert_eq!(readiness(&snap), want, "{snap:?}");
    }
}

/// Neighborhood of `Phase::from_u8`. `/readyz` already walks `Phase::ALL`.
#[test]
fn phase_from_u8_is_the_bring_up_order() {
    assert_eq!(Phase::from_u8(0), Phase::Opening);
    assert_eq!(Phase::from_u8(1), Phase::Starting);
    assert_eq!(Phase::from_u8(2), Phase::CatchUp);
    assert_eq!(Phase::from_u8(3), Phase::Indexing);
    assert_eq!(Phase::from_u8(4), Phase::Following);
    assert_eq!(Phase::from_u8(5), Phase::Stopping);
    assert_eq!(Phase::from_u8(255), Phase::Stopping);
}

/// One listener, one gate. A timed-out `/readyz` keeps its permit, so the
/// next probe is 503 at once. After that work finishes, `/readyz` and
/// `/metrics` answer from the node again.
#[tokio::test(flavor = "multi_thread")]
async fn health_gate_caps() {
    let health = Health::new(NodeStatus::new(Network::Regtest, false));
    let addr = serve(router_for(health.clone(), true)).await;
    let gate = Arc::clone(&health.readyz);

    let held = Arc::clone(&gate)
        .acquire_many_owned((READYZ_IN_FLIGHT - 1) as u32)
        .await
        .unwrap();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let dropped = tokio::time::timeout(
        Duration::from_millis(100),
        gated(&gate, move || wait.recv().unwrap()),
    )
    .await;
    assert!(dropped.is_err(), "the request gave up while the work ran");
    assert_eq!(
        gate.available_permits(),
        0,
        "a timed-out request keeps its permit"
    );
    assert_eq!(
        get_soon(addr, "/readyz").await,
        "HTTP/1.1 503 Service Unavailable|not ready: busy\n"
    );

    let scrape_held = Arc::clone(&health.scrape).acquire_owned().await.unwrap();
    assert_eq!(
        get_soon(addr, "/metrics").await,
        "HTTP/1.1 503 Service Unavailable|metrics: a scrape is already running\n"
    );

    release.send(()).unwrap();
    drop(held);
    drop(scrape_held);
    tokio::time::timeout(Duration::from_secs(5), async {
        while gate.available_permits() < READYZ_IN_FLIGHT {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the permit returns when the work ends");
    assert_eq!(
        get_soon(addr, "/readyz").await,
        "HTTP/1.1 503 Service Unavailable|not ready: opening\n"
    );
    let scraped = get_soon(addr, "/metrics").await;
    assert!(
        scraped.starts_with("HTTP/1.1 200 OK|# HELP rbitcoin_build_info"),
        "{scraped}"
    );
}

#[test]
fn progress_body_shapes() {
    assert_eq!(
        progress_body(Phase::Opening, None, None),
        serde_json::json!({ "phase": "opening", "stage": null, "finished": null })
    );
    let p = progress::Snapshot {
        stage: "scripthash keys collect",
        done: 1,
        total: 3,
        base: 0,
        elapsed: Duration::from_secs(60),
        started_at: std::time::SystemTime::UNIX_EPOCH,
    };
    assert_eq!(
        progress_body(Phase::Opening, Some(&p), None),
        serde_json::json!({
            "phase": "opening",
            "stage": "scripthash keys collect",
            "done": 1,
            "total": 3,
            "percent": 33.33,
            "elapsed_secs": 60,
            "eta_secs": 120,
            "finished": null,
        })
    );
    assert_eq!(
        progress_body(Phase::Following, None, Some(&p)),
        serde_json::json!({
            "phase": "following",
            "stage": null,
            "finished": {
                "stage": "scripthash keys collect",
                "done": 1,
                "total": 3,
                "elapsed_secs": 60,
            },
        })
    );
    let unknown = progress::Snapshot { total: 0, ..p };
    let body = progress_body(Phase::Indexing, Some(&unknown), None);
    assert_eq!(body["percent"], serde_json::Value::Null);
    assert_eq!(body["eta_secs"], serde_json::Value::Null);
}

/// `/progress` carries `sh_spend_index`: `null` without the index, else its
/// state.
#[test]
fn progress_body_carries_the_spend_index_state() {
    let mut off = progress_body(Phase::Following, None, None);
    with_sh_spend_index(&mut off, None);
    assert_eq!(
        off,
        serde_json::json!({ "phase": "following", "stage": null, "finished": null, "sh_spend_index": null })
    );
    let mut on = progress_body(Phase::Following, None, None);
    with_sh_spend_index(
        &mut on,
        Some(rbitcoin_query::sh_spend_index::ShSpendStatus {
            ready: false,
            phase: Some("pass"),
            scan_done: true,
            tracked: 4,
            history_done: 1,
            history_pending: 3,
            done: Some(1),
            total: Some(3),
            disabled_reason: None,
            unspent_sets: None,
            totals: None,
        }),
    );
    assert_eq!(
        on["sh_spend_index"],
        serde_json::json!({
            "ready": false,
            "phase": "pass",
            "scan_done": true,
            "tracked": 4,
            "history_done": 1,
            "history_pending": 3,
            "done": 1,
            "total": 3,
            "percent": 33.33,
            "disabled_reason": null,
            "unspent_sets": null,
            "totals": null,
        })
    );
}

/// `/progress` carries the kept totals under `sh_spend_index.totals`: the
/// scripts kept and the tracked scripts electrs does not index.
#[test]
fn progress_body_carries_the_totals() {
    use rbitcoin_query::sh_totals::ShTotalsProgress;
    let mut on = progress_body(Phase::Following, None, None);
    with_sh_spend_index(
        &mut on,
        Some(rbitcoin_query::sh_spend_index::ShSpendStatus {
            ready: true,
            phase: None,
            scan_done: true,
            tracked: 4,
            history_done: 4,
            history_pending: 0,
            done: None,
            total: None,
            disabled_reason: None,
            unspent_sets: None,
            totals: Some(ShTotalsProgress {
                kept: 1,
                skipped: 2,
            }),
        }),
    );
    assert_eq!(
        on["sh_spend_index"]["totals"],
        serde_json::json!({ "kept": 1, "skipped": 2 })
    );
}

/// A running stage shows on `/progress` and as `/metrics` gauges served by
/// the health router. `/readyz` keeps its reason text as is.
#[tokio::test(flavor = "multi_thread")]
async fn running_stage_is_visible_on_every_route() {
    let addr = serve(router(NodeStatus::new(Network::Regtest, false), true)).await;
    // The registry is process-global and a store test in this binary may
    // start its own stage; retry a few times rather than flake.
    let mut last = String::new();
    for _ in 0..5 {
        let stage = progress::begin("health test stage", 8);
        stage.set_done(2);
        let p = get_soon(addr, "/progress").await;
        let r = get_soon(addr, "/readyz").await;
        let m = get_soon(addr, "/metrics").await;
        drop(stage);
        let ok = p.starts_with("HTTP/1.1 200 OK|")
            && p.contains(r#""stage":"health test stage""#)
            && p.contains(r#""done":2"#)
            && p.contains(r#""total":8"#)
            && p.contains(r#""percent":25.0"#)
            && r == "HTTP/1.1 503 Service Unavailable|not ready: opening\n"
            && m.contains("rbitcoin_progress_done{stage=\"health test stage\"} 2\n")
            && m.contains("rbitcoin_progress_target{stage=\"health test stage\"} 8\n");
        if ok {
            return;
        }
        last = format!("{p}\n---\n{r}\n---\n{m}");
    }
    panic!("stage not visible:\n{last}");
}

/// How often and how long API reads wait for a block connect to settle is on
/// `/metrics` (#2139).
#[tokio::test(flavor = "multi_thread")]
async fn settle_waits_are_on_metrics() {
    rbitcoin_net::SETTLE_WAITS.waits.note(1_500);
    let addr = serve(router(NodeStatus::new(Network::Regtest, false), true)).await;
    let m = get_soon(addr, "/metrics").await;
    for name in [
        "rbitcoin_api_settle_waits_total",
        "rbitcoin_api_settle_wait_seconds_total",
        "rbitcoin_api_settle_gave_up_total",
        "rbitcoin_api_settle_refused_total",
    ] {
        assert!(m.contains(&format!("\n{name} ")), "{name} missing:\n{m}");
    }
}

/// `/metrics` is absent without `--metrics`.
#[tokio::test]
async fn metrics_route_needs_the_flag() {
    let addr = serve(router(NodeStatus::new(Network::Regtest, false), false)).await;
    let m = get_soon(addr, "/metrics").await;
    assert!(m.starts_with("HTTP/1.1 404 Not Found|"), "{m}");
}

/// Idle TCP to the health listener is capped, and a socket that sends
/// nothing is closed. A client must not be able to hold a connection until
/// the process runs out of descriptors.
///
/// The cap phase runs on real time. The idle phase advances tokio's paused
/// clock, which the header-read timer reads, so it does not wait out the
/// real `REQUEST_TIMEOUT`. `pause` needs the current-thread runtime.
#[tokio::test]
async fn listener_cap_idle_health_is_closed() {
    let status = NodeStatus::new(Network::Regtest, false);
    let handle = run_health("127.0.0.1:0".parse().unwrap(), status, false)
        .await
        .expect("health listen");
    let addr = handle.local_addr;

    let mut opened = Vec::new();
    for _ in 0..80 {
        opened.push(TcpStream::connect(addr).await.expect("connect"));
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut still = Vec::new();
    loop {
        let mut probes = tokio::task::JoinSet::new();
        for mut sock in opened {
            probes.spawn(async move {
                let open = tcp_still_open(&mut sock).await;
                (sock, open)
            });
        }
        still.clear();
        while let Some(joined) = probes.join_next().await {
            let (sock, open) = joined.expect("probe");
            if open {
                still.push(sock);
            }
        }
        if !still.is_empty() && still.len() <= HEALTH_MAX_CONNECTIONS {
            break;
        }
        if std::time::Instant::now() >= deadline {
            break;
        }
        opened = std::mem::take(&mut still);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        !still.is_empty() && still.len() <= HEALTH_MAX_CONNECTIONS,
        "health held {} idle connections; cap is {HEALTH_MAX_CONNECTIONS}",
        still.len()
    );
    let mut idle = still.pop().expect("accepted idle client");
    drop(still);
    // The timer started at accept, under a second ago, so half the timeout
    // is still short of it.
    tokio::time::pause();
    tokio::time::advance(REQUEST_TIMEOUT / 2).await;
    tokio::time::resume();
    assert!(
        tcp_still_open(&mut idle).await,
        "idle health connection closed before the header timeout"
    );
    tokio::time::pause();
    tokio::time::advance(REQUEST_TIMEOUT).await;
    tokio::time::resume();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        let mut buf = [0u8; 8];
        loop {
            match idle.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "an idle health connection was still open after the header timeout"
    );
    drop(handle);
}

/// The health port has no auth. A client that pipelines probes and reads none
/// of the answers fills its own socket buffers, and the listener then waits on
/// a write. That wait ends at the write deadline, so the client cannot keep one
/// of the [`HEALTH_MAX_CONNECTIONS`] slots.
#[tokio::test]
async fn health_client_that_never_reads_is_closed() {
    use tokio::io::AsyncWriteExt;
    let status = NodeStatus::new(Network::Regtest, false);
    let handle = run_health("127.0.0.1:0".parse().unwrap(), status, false)
        .await
        .expect("health listen");
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut client = socket.connect(handle.local_addr).await.expect("connect");
    let probes = b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n".repeat(1024);
    let mut at = 0;
    // The listener stops reading once its own write blocks, so this write
    // blocks too.
    while let Ok(sent) =
        tokio::time::timeout(Duration::from_millis(300), client.write(&probes[at..])).await
    {
        at = (at + sent.expect("closed before the write deadline")) % probes.len();
    }
    // The deadline starts again with each byte the kernel still takes from the
    // listener, so one step can come too early: step until the close arrives.
    // Only the steps are on the paused clock. A clock left paused jumps to its
    // next timer while the kernel still delivers the close.
    let mut closed = false;
    for _ in 0..20 {
        tokio::time::pause();
        tokio::time::advance(REQUEST_TIMEOUT).await;
        tokio::time::resume();
        closed = tokio::time::timeout(Duration::from_millis(250), async {
            while let Ok(sent) = client.write(&probes[at..]).await {
                at = (at + sent) % probes.len();
            }
        })
        .await
        .is_ok();
        if closed {
            break;
        }
    }
    assert!(
        closed,
        "a client that reads nothing still held its health connection"
    );
}

/// `/readyz` is not ok after the Electrum accept task stops on its own.
#[tokio::test]
async fn listener_cap_readyz_reports_electrum_down() {
    let status = NodeStatus::new(Network::Regtest, false);
    status.enter(Phase::Following);
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rbitcoin-health-electrum-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    let q = Query::open_or_create_tiny(&dir).expect("query");
    let (tip_tx, _) = tokio::sync::broadcast::channel::<TipNotify>(4);
    let mut cfg =
        ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    cfg.listen_state = Some(Arc::clone(&status.electrum_listen));
    let mut electrum = run_electrum(cfg, Arc::new(q), ChainParams::regtest(), tip_tx, None)
        .await
        .expect("electrum");
    let health = run_health("127.0.0.1:0".parse().unwrap(), Arc::clone(&status), false)
        .await
        .expect("health listen");
    let marked = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if status.electrum_listen.load(Ordering::SeqCst) == LISTEN_UP {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        marked.is_ok(),
        "electrum accept task never marked the listener up"
    );
    let ready = get_soon(health.local_addr, "/readyz").await;
    assert!(ready.starts_with("HTTP/1.1 200 OK|ok\n"), "{ready}");
    let task = electrum.tasks.pop().expect("accept task");
    task.abort();
    let _ = task.await;
    assert_eq!(
        status.electrum_listen.load(Ordering::SeqCst),
        LISTEN_DOWN,
        "accept task stopped without shutdown and left the listener up"
    );
    let body = get_soon(health.local_addr, "/readyz").await;
    assert!(
        body.starts_with("HTTP/1.1 503 Service Unavailable|not ready: electrum listener down\n"),
        "{body}"
    );
    drop(health);
    drop(electrum);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Attach a pool with one saved tx, as a restart does, with
/// `--peer-mempool-sync` on and no peer to compare it with.
fn attach_unchecked_pool(dir: &std::path::Path, hub: &rbitcoin_net::ChainHub) {
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let (_, _, coins) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        1 + params.coinbase_maturity(),
        1,
    );
    let tx = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint::new(coins[0], 0),
            ..Default::default()
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(1_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let mut pool = rbitcoin_mempool::Mempool::open_or_create(dir.join("mp")).unwrap();
    let vin = rbitcoin_mempool::VinAux {
        prev_txid: coins[0],
        vout: 0,
        script_hash: None,
        create_fk: None,
    };
    let (txid, wtxid) = (tx.compute_txid(), tx.compute_wtxid());
    pool.append_live_tx(&tx, &txid, &wtxid, 1_000, tx.weight().to_wu(), 0, 1, &[vin])
        .unwrap();
    pool.flush().unwrap();
    drop(pool);
    let mp = rbitcoin_net::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.set_relay_enabled(true);
    assert!(mp.contains(&txid), "loaded");
    assert!(hub.attach_mempool(mp).is_ok());
    hub.set_peer_mempool_sync(true);
}

/// `/readyz` and `rbitcoin_ready` flip to 503 / 0 as soon as a `--sh-index`
/// node's scripthash index degrades, even at lag 0. Nodes without `--sh-index`
/// remain 200. A loaded pool not yet compared with the followed peer
/// (`--peer-mempool-sync`) holds neither back.
#[tokio::test(flavor = "multi_thread")]
async fn readyz_reports_degraded_scripthash_index() {
    let (dir, hub) = tokio::task::spawn_blocking(|| {
        let _blocking = rbitcoin_net::reactor::BlockingRegion::enter();
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("health-sh-degraded");
        hub.ensure_genesis().unwrap();
        attach_unchecked_pool(&dir, &hub);
        (dir, hub)
    })
    .await
    .unwrap();
    let hub = Arc::new(hub);
    hub.set_minimum_chain_work(Some([0u8; 32]));
    hub.clock
        .set_mock(i64::from(hub.tip_header().unwrap().time));
    let status = NodeStatus::new(Network::Regtest, true);
    status.chain.set(Arc::clone(&hub)).ok().unwrap();
    status.enter(Phase::Following);
    let mut health = run_health("127.0.0.1:0".parse().unwrap(), Arc::clone(&status), true)
        .await
        .expect("health listen");

    let ready = get_soon(health.local_addr, "/readyz").await;
    assert_eq!(ready, "HTTP/1.1 200 OK|ok\n");
    let metrics = get_soon(health.local_addr, "/metrics").await;
    assert!(metrics.contains("rbitcoin_ready 1\n"), "{metrics}");

    hub.query.mark_sh_degraded("test fault");
    assert!(hub.query.sh_lag_heights() <= READY_LAG_BLOCKS);
    let degraded = get_soon(health.local_addr, "/readyz").await;
    assert_eq!(
        degraded,
        "HTTP/1.1 503 Service Unavailable|not ready: scripthash index degraded\n"
    );
    let metrics = get_soon(health.local_addr, "/metrics").await;
    assert!(metrics.contains("rbitcoin_ready 0\n"), "{metrics}");

    let status_off = NodeStatus::new(Network::Regtest, false);
    status_off.chain.set(Arc::clone(&hub)).ok().unwrap();
    status_off.enter(Phase::Following);
    let mut health_off = run_health(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&status_off),
        false,
    )
    .await
    .expect("health listen");
    assert_eq!(
        get_soon(health_off.local_addr, "/readyz").await,
        "HTTP/1.1 200 OK|ok\n"
    );

    health.task.abort();
    let _ = (&mut health.task).await;
    drop(health);
    health_off.task.abort();
    let _ = (&mut health_off.task).await;
    drop(health_off);
    drop(status);
    drop(status_off);
    tokio::time::timeout(Duration::from_secs(2), async {
        while Arc::strong_count(&hub) > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("health tasks release chain hub");
    drop(hub);
    drop(dir);
}

async fn tcp_still_open(sock: &mut TcpStream) -> bool {
    use tokio::io::AsyncReadExt;
    let mut buf = [0u8; 1];
    match tokio::time::timeout(Duration::from_millis(40), sock.read(&mut buf)).await {
        Err(_) => true,
        Ok(Ok(0)) | Ok(Err(_)) => false,
        Ok(Ok(_)) => true,
    }
}

async fn serve(app: Router) -> SocketAddr {
    let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

/// [`get`], failing rather than hanging if the answer waits for a permit.
async fn get_soon(addr: SocketAddr, path: &str) -> String {
    tokio::time::timeout(Duration::from_secs(2), get(addr, path))
        .await
        .expect("answered without queueing")
}

async fn get(addr: SocketAddr, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = String::new();
    s.read_to_string(&mut buf).await.unwrap();
    let (head, body) = buf.split_once("\r\n\r\n").unwrap();
    format!("{}|{body}", head.lines().next().unwrap())
}

mod metrics;

/// A client that keeps connecting past the cap must not append one log line
/// per refused socket. The health port has no auth, so anyone who reaches
/// it could otherwise fill the log. The accept loop runs on this thread, so
/// the capture sees its lines.
#[tokio::test(flavor = "current_thread")]
async fn health_rejects_past_the_cap_log_fewer_lines_than_rejects() {
    const EXTRA: usize = 20;
    rbitcoin_log::reset_repeated_info();
    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    let status = NodeStatus::new(Network::Regtest, false);
    let handle = run_health("127.0.0.1:0".parse().unwrap(), status, false)
        .await
        .expect("health listen");
    let mut opened = Vec::new();
    for _ in 0..HEALTH_MAX_CONNECTIONS + EXTRA {
        opened.push(
            TcpStream::connect(handle.local_addr)
                .await
                .expect("connect"),
        );
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let rejects = lines
        .iter()
        .filter(|(level, msg)| {
            *level == rbitcoin_log::Level::Warn
                && msg.contains("health: reject")
                && msg.contains("max connections")
        })
        .count();
    assert!(
        (1..EXTRA).contains(&rejects),
        "{rejects} reject lines for {EXTRA} refused sockets: {lines:?}"
    );
    drop(opened);
}
