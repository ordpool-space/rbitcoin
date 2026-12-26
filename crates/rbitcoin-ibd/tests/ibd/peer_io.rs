use bitcoin::block::Header;
use bitcoin::hashes::Hash;
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::message_blockdata::Inventory;
use bitcoin::p2p::{Magic, ServiceFlags};
use bitcoin::BlockHash;
use rbitcoin_ibd::ibd::peer_io::*;
use rbitcoin_ibd::ibd::rate::PeerRate;
use rbitcoin_net::codec::FramedMessage;
use rbitcoin_net::error::NetError;
use rbitcoin_net::peer_dos::{PeerRateLimiter, RATE_LIMIT_BAN_SCORE};
use rbitcoin_net::peers::PongSlot;
use std::net::SocketAddr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, Semaphore};

fn dummy_slot(id: usize) -> PeerSlot {
    let (cmd_tx, _rx) = mpsc::unbounded_channel();
    let task = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .spawn(async {});
    PeerSlot {
        rpc_id: None,
        id,
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 18444),
        net: rbitcoin_net::NetAddr::from_socket(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            18444,
        )),
        cmd_tx,
        in_flight: Default::default(),
        requested: Arc::new(Mutex::new(Default::default())),
        headers_asks: Default::default(),
        solicited_bytes: Arc::new(AtomicU64::new(0)),
        solicited_ms: Arc::new(AtomicU64::new(0)),
        open_block_bytes: Arc::new(AtomicU64::new(0)),
        any_rx_ms: Arc::new(AtomicU64::new(0)),
        getdata_wire: GetdataWire::new(),
        peer_height: 100,
        connected_ms: 1,
        first_data_ms: 0,
        bytes_rx_total: Arc::new(AtomicU64::new(0)),
        rate: Default::default(),
        chain: Default::default(),
        conn_type: rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
        block_download_paused_until: None,
        late_answers: Default::default(),
        alive: true,
        task,
    }
}

/// Rate sampling, slot shutdown, IO/decode task cancellation, and error labeling.
#[test]
fn peer_io_lifecycle_and_error_neighborhood() {
    let mut s = dummy_slot(4);
    s.getdata_wire.wrote(1, 55);
    s.rate.work_started_ms = 0;
    sample_peer_rates(std::slice::from_mut(&mut s), 55);
    assert_eq!(s.rate.work_started_ms, 55);

    let (cmd_tx, mut rx) = mpsc::unbounded_channel();
    let mut s = dummy_slot(1);
    s.cmd_tx = cmd_tx;
    drop(s);
    assert!(matches!(rx.try_recv(), Ok(PeerCmd::Shutdown)));

    let (mut ctx, _, mut body_rx, _) = test_ctx(1);
    let err = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "no");
    assert!(ctx.dispatch_err(NetError::Io(err)));
    match body_rx.try_recv() {
        Ok(PeerEvent::Dead { reason, .. }) => assert!(!reason.starts_with("eof:"), "{reason}"),
        _ => panic!("expected a dead event"),
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (read_tx, mut read_rx) = tokio::sync::oneshot::channel::<()>();
        let (write_tx, mut write_rx) = tokio::sync::oneshot::channel::<()>();
        let tasks = PeerIoTasks {
            reader: tokio::spawn(async move {
                let _hold = read_tx;
                std::future::pending::<()>().await;
            }),
            writer: Some(tokio::spawn(async move {
                let _hold = write_tx;
                std::future::pending::<()>().await;
            })),
        };
        drop(tasks);
        tokio::task::yield_now().await;
        assert!(matches!(
            read_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        assert!(matches!(
            write_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));

        let mut light = LightDecodes { tasks: Vec::new() };
        light.push(tokio::spawn(std::future::pending::<()>()));
        light.push(tokio::spawn(std::future::pending::<()>()));
        assert_eq!(light.tasks.len(), 2);

        let (tx, mut dec_rx) = tokio::sync::oneshot::channel::<()>();
        let light = LightDecodes {
            tasks: vec![tokio::spawn(async move {
                let _hold = tx;
                std::future::pending::<()>().await;
            })],
        };
        drop(light);
        tokio::task::yield_now().await;
        assert!(matches!(
            dec_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
    });
}

#[test]
fn usable_dial_and_services_filters() {
    assert!(!services_useful_for_ibd(ServiceFlags::NETWORK));
    assert!(!services_useful_for_ibd(ServiceFlags::NETWORK_LIMITED));
    assert!(!services_useful_for_ibd(ServiceFlags::P2P_V2));
    assert!(!services_useful_for_ibd(ServiceFlags::NONE));
    assert!(services_useful_for_ibd(
        ServiceFlags::NETWORK | ServiceFlags::P2P_V2
    ));
    assert!(services_useful_for_ibd(
        ServiceFlags::NETWORK_LIMITED | ServiceFlags::P2P_V2
    ));

    let good = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 8333);
    assert!(usable_dial_addr(&good));
    for bad in [
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 0),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8333),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 8333),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)), 8333),
        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 8333),
    ] {
        assert!(!usable_dial_addr(&bad), "{bad} must be rejected");
    }
    let v6_good = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8333);
    assert!(usable_dial_addr(&v6_good));
}

/// Repeated progress stamps keep the byte mark, while solicited block bytes
/// and open frames past `MAX_HEADERS_CONTENTS` advance progress independently
/// of raw socket bytes.
#[test]
fn solicited_progress_stamps_and_open_block_frame_accounting() {
    // Unchanged progress stamp keeps the byte cursor; a later stamp advances it.
    let mut s = dummy_slot(3);
    s.rate.progress_ms = 40;
    s.rate.bytes_at_progress = 7;
    s.solicited_ms.store(40, Ordering::Relaxed);
    s.solicited_bytes.store(90, Ordering::Relaxed);
    sample_peer_rates(std::slice::from_mut(&mut s), 40);
    assert_eq!((s.rate.progress_ms, s.rate.bytes_at_progress), (40, 7));
    s.solicited_ms.store(41, Ordering::Relaxed);
    sample_peer_rates(std::slice::from_mut(&mut s), 41);
    assert_eq!((s.rate.progress_ms, s.rate.bytes_at_progress), (41, 90));

    // Stream byte totals, bps sampling, and first-data stamp.
    let mut s = dummy_slot(7);
    note_stream_bytes(&s.bytes_rx_total, 0);
    assert_eq!(s.bytes_rx_total.load(Ordering::Relaxed), 0);
    note_stream_bytes(&s.bytes_rx_total, 100);
    note_stream_bytes(&s.bytes_rx_total, 50);
    assert_eq!(s.bytes_rx_total.load(Ordering::Relaxed), 150);
    s.in_flight.insert(BlockHash::from_byte_array([1u8; 32]));
    sample_peer_rates(std::slice::from_mut(&mut s), 0);
    sample_peer_rates(std::slice::from_mut(&mut s), 5_000);
    assert!(s.rate.bps().is_some());
    wait_past_mono_sentinel();
    note_block_rx(std::slice::from_mut(&mut s), 7, 0);
    assert_eq!(s.first_data_ms, 0);
    note_block_progress(std::slice::from_mut(&mut s), 7);
    note_block_rx(std::slice::from_mut(&mut s), 7, 1000);
    assert!(s.first_data_ms > 0);
    note_block_progress(std::slice::from_mut(&mut s), 99);
    note_block_rx(std::slice::from_mut(&mut s), 99, 1);
    assert!(ibd_mono_ms() > 0);

    // Progress baseline records solicited bytes, not the raw socket total.
    let step = rbitcoin_ibd::ibd::rate::PROGRESS_STEP;
    let mut slot = dummy_slot(8);
    slot.in_flight.insert(BlockHash::from_byte_array([8u8; 32]));
    slot.bytes_rx_total.store(1, Ordering::Relaxed);
    slot.solicited_bytes.store(step, Ordering::Relaxed);
    slot.solicited_ms.store(5_000, Ordering::Relaxed);
    sample_peer_rates(std::slice::from_mut(&mut slot), 5_000);
    assert_eq!(slot.rate.progress_ms, 5_000);
    assert_eq!(slot.rate.bytes_at_progress, step);
    slot.bytes_rx_total.store(2, Ordering::Relaxed);
    slot.solicited_bytes
        .store(step.saturating_mul(2), Ordering::Relaxed);
    note_block_progress(std::slice::from_mut(&mut slot), 8);
    assert_eq!(slot.rate.bytes_at_progress, step.saturating_mul(2));
    slot.bytes_rx_total.store(3, Ordering::Relaxed);
    slot.solicited_bytes
        .store(step.saturating_mul(3), Ordering::Relaxed);
    note_block_rx(std::slice::from_mut(&mut slot), 8, 1_000);
    assert_eq!(slot.rate.bytes_at_progress, step.saturating_mul(3));

    // Open block bytes count only frames larger than a headers message while owed.
    let hash = BlockHash::from_byte_array([9u8; 32]);
    let requested = Mutex::new(rbitcoin_ibd::ibd::state::BlockHashSet::from_iter([hash]));
    let open = AtomicU64::new(0);
    let headers = rbitcoin_net::codec::MAX_HEADERS_CONTENTS;
    note_open_block(&open, &requested, headers, step as usize);
    assert_eq!(open.load(Ordering::Relaxed), 0, "a headers message is chat");
    note_open_block(&open, &requested, headers + 1, step as usize);
    assert_eq!(open.load(Ordering::Relaxed), step);
    requested.lock().unwrap().clear();
    note_open_block(&open, &requested, headers + 1, step as usize);
    assert_eq!(open.load(Ordering::Relaxed), 0);
}

/// Unsolicited blocks, socket read deltas, and replayed solicited hashes must
/// not advance the solicited progress clock; read deltas refresh `any_rx_ms`
/// and track buffer shrinkage.
#[test]
fn unsolicited_socket_bytes_and_replays_do_not_refresh_progress() {
    let hash = BlockHash::from_byte_array([7u8; 32]);
    let (requested, bytes, ms) = solicit_track();
    assert!(!note_solicited_block(&requested, &bytes, &ms, &hash, 80));
    assert_eq!(
        (bytes.load(Ordering::Relaxed), ms.load(Ordering::Relaxed)),
        (0, 0)
    );

    wait_past_mono_sentinel();
    requested.lock().unwrap().insert(hash);
    let len = rbitcoin_ibd::ibd::rate::PROGRESS_STEP as usize;
    assert!(note_solicited_block(&requested, &bytes, &ms, &hash, len));
    assert_eq!(bytes.load(Ordering::Relaxed), len as u64);
    let marked = ms.load(Ordering::Relaxed);
    assert!(marked > 0, "a requested block stamps the read time");
    assert!(!requested.lock().unwrap().contains(&hash));
    assert!(
        !note_solicited_block(&requested, &bytes, &ms, &hash, 50),
        "a resend of a solicited block is not another request"
    );
    assert_eq!(bytes.load(Ordering::Relaxed), len as u64);
    assert_eq!(ms.load(Ordering::Relaxed), marked);

    let mut quiet = PeerRate::default();
    quiet.sample(0, 0, true);
    quiet.sample(10_000, 0, true);
    assert_eq!(quiet.progress_ms, 0);
    let mut moved = PeerRate::default();
    moved.sample(0, 0, true);
    moved.sample(1_000, bytes.load(Ordering::Relaxed), true);
    assert_eq!(moved.progress_ms, 1_000);

    let mut slot = dummy_slot(4);
    slot.in_flight.insert(hash);
    assert_eq!(slot.solicited_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(slot.solicited_ms.load(Ordering::Relaxed), 0);
    sample_peer_rates(std::slice::from_mut(&mut slot), 0);
    note_stream_bytes(&slot.bytes_rx_total, 8_000_000);
    sample_peer_rates(std::slice::from_mut(&mut slot), 10_000);
    assert_eq!(slot.rate.progress_ms, 0);
    slot.solicited_ms.store(marked, Ordering::Relaxed);
    sample_peer_rates(std::slice::from_mut(&mut slot), 0);
    assert_eq!(slot.rate.progress_ms, marked);

    // Socket read progress counts positive deltas, tracks shrinkage, and updates `any_rx_ms` only.
    let mut slot = dummy_slot(4);
    slot.in_flight.insert(BlockHash::from_byte_array([4u8; 32]));
    slot.rate.note_connected(0);
    let mut mark = 0usize;
    note_read_progress(&slot.bytes_rx_total, &slot.any_rx_ms, &mut mark, 10);
    note_read_progress(&slot.bytes_rx_total, &slot.any_rx_ms, &mut mark, 25);
    assert_eq!(slot.bytes_rx_total.load(Ordering::Relaxed), 25);
    assert_eq!(mark, 25);
    let stamped = slot.any_rx_ms.load(Ordering::Relaxed);
    assert!(stamped > 0);
    note_read_progress(&slot.bytes_rx_total, &slot.any_rx_ms, &mut mark, 4);
    assert_eq!(slot.bytes_rx_total.load(Ordering::Relaxed), 25);
    assert_eq!(mark, 4);
    assert_eq!(slot.any_rx_ms.load(Ordering::Relaxed), stamped);
    sample_peer_rates(std::slice::from_mut(&mut slot), 5_000);
    assert!(slot.rate.any_rx_ms > 0);
    assert_eq!(slot.rate.progress_ms, 0);
    assert_eq!(slot.solicited_ms.load(Ordering::Relaxed), 0);
}

/// `track_retain` judges each in-flight hash once (moving dropped hashes into
/// `late_answers`), and the on-wire `getdata` window owns stall/quiet clocks.
#[test]
fn peer_slot_track_retain_and_on_wire_stall_window() {
    let mut slot = dummy_slot(3);
    let keep_hash = BlockHash::from_byte_array([1u8; 32]);
    let drop_hash = BlockHash::from_byte_array([2u8; 32]);
    slot.track_insert(keep_hash);
    slot.track_insert(drop_hash);
    let mut calls = 0usize;
    slot.track_retain(|hash| {
        calls += 1;
        *hash != drop_hash
    });
    assert_eq!(calls, 2, "one judgment per in-flight hash");
    assert!(slot.in_flight.contains(&keep_hash));
    assert!(!slot.in_flight.contains(&drop_hash));
    assert!(slot.late_answers.contains_key(&drop_hash));
    assert_eq!(
        slot.requested.lock().unwrap().clone(),
        rbitcoin_ibd::ibd::state::BlockHashSet::from_iter([keep_hash, drop_hash])
    );

    let mut idle = dummy_slot(1);
    idle.rate.note_rx(0);
    idle.rate.note_any_rx(0);
    assert!(!getdata_on_wire_stalled(&idle, 100_000, 30_000));
    assert!(!getdata_on_wire_quiet(&idle, 100_000, 30_000));

    let mut asked = dummy_slot(2);
    asked
        .in_flight
        .insert(BlockHash::from_byte_array([9u8; 32]));
    asked.getdata_wire.queue(1);
    asked.getdata_wire.wrote(1, 0);
    asked.rate.note_rx(0);
    asked.rate.note_any_rx(0);
    assert!(!getdata_on_wire_stalled(&asked, 30_000, 30_000));
    assert!(!getdata_on_wire_quiet(&asked, 30_000, 30_000));
    assert!(getdata_on_wire_stalled(&asked, 30_001, 30_000));
    assert!(getdata_on_wire_quiet(&asked, 30_001, 30_000));
}

fn framed(command: [u8; 12], payload: Vec<u8>) -> FramedMessage {
    FramedMessage {
        magic: Magic::from(bitcoin::Network::Regtest),
        command,
        payload,
    }
}

fn headers_frame(headers: &[Header]) -> FramedMessage {
    use bitcoin::consensus::Encodable;
    let mut payload = Vec::new();
    bitcoin::consensus::encode::VarInt(headers.len() as u64)
        .consensus_encode(&mut payload)
        .unwrap();
    for header in headers {
        header.consensus_encode(&mut payload).unwrap();
        payload.push(0);
    }
    framed(*b"headers\0\0\0\0\0", payload)
}

fn notfound_frame(hashes: &[BlockHash]) -> FramedMessage {
    use bitcoin::consensus::Encodable;
    let mut payload = Vec::new();
    bitcoin::consensus::encode::VarInt(hashes.len() as u64)
        .consensus_encode(&mut payload)
        .unwrap();
    for hash in hashes {
        Inventory::WitnessBlock(*hash)
            .consensus_encode(&mut payload)
            .unwrap();
    }
    framed(*b"notfound\0\0\0\0", payload)
}

/// `headers` and `notfound` charge the session rate window, one `getheaders`
/// ask exempts exactly one `headers` reply (never a `notfound`), and
/// unsolicited empty `headers` are dropped before a later ask while solicited
/// empty replies still reach `ctrl`.
#[tokio::test]
async fn headers_and_notfound_session_window_and_ask_exemptions() {
    use rbitcoin_net::peer_dos::DEFAULT_MAX_BYTES_PER_SEC;

    // Heavy headers/notfound charge message + byte window and hit ban threshold on overflow.
    let (mut ctx, _out, _body, _ctrl) = test_ctx(1);
    ctx.rate = PeerRateLimiter::new(2, DEFAULT_MAX_BYTES_PER_SEC);
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.rate.cur_msgs, 1);
    let hash = BlockHash::from_byte_array([11u8; 32]);
    assert!(!ctx.handle(Ok(notfound_frame(&[hash]))));
    assert_eq!(ctx.rate.cur_msgs, 2);
    assert_eq!(
        ctx.rate.cur_bytes,
        (headers_frame(&[one_header()]).payload_len() + notfound_frame(&[hash]).payload_len())
            as u64
    );
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE);
    assert!(ctx.handle(Ok(notfound_frame(&[hash]))));
    assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE * 2);

    // One getheaders exempts one reply (decoded onto ctrl); a second reply is charged.
    let (mut ctx, _out, mut body_rx, mut ctrl_rx) = test_ctx(1);
    ctx.rate = PeerRateLimiter::new(1, DEFAULT_MAX_BYTES_PER_SEC);
    ctx.headers_asks.note_ask(ibd_mono_ms());
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.rate.cur_msgs, 0, "the asked reply is exempt");
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
        .await
        .expect("an exempt reply is still decoded")
        .expect("ctrl open");
    assert!(matches!(ev, PeerEvent::Headers { ref headers, .. } if headers.len() == 1));
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.rate.cur_msgs, 1, "a second reply is charged");
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
        .await
        .expect("in-budget second reply is decoded")
        .expect("ctrl open");
    assert!(matches!(ev, PeerEvent::Headers { ref headers, .. } if headers.len() == 1));
    let tasks_before = ctx.light.tasks.len();
    assert!(!ctx.handle(Ok(headers_frame(&[one_header(), one_header()]))));
    assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE);
    assert_eq!(
        ctx.light.tasks.len(),
        tasks_before,
        "first over-budget heavy frame must not spawn a decode task"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), ctrl_rx.recv())
            .await
            .is_err(),
        "first over-budget heavy frame must be dropped instead of decoded"
    );
    assert!(body_rx.try_recv().is_err(), "the overflow stays connected");
    assert!(ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE * 2);

    // `notfound` neither spends an ask nor skips the window.
    let (mut ctx, _out, _body, _ctrl) = test_ctx(1);
    ctx.rate = PeerRateLimiter::new(1, DEFAULT_MAX_BYTES_PER_SEC);
    ctx.headers_asks.note_ask(ibd_mono_ms());
    let hash = BlockHash::from_byte_array([12u8; 32]);
    assert!(!ctx.handle(Ok(notfound_frame(&[hash]))));
    assert_eq!(ctx.rate.cur_msgs, 1, "notfound is charged");
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.rate.cur_msgs, 1, "headers reply still uses the ask");
}

/// An unsolicited empty `headers` frame is charged to the session window and
/// dropped after decode so it cannot race ahead of a later `getheaders` ask
/// across the async decode pool. A solicited empty reply still reaches `ctrl`.
#[tokio::test]
async fn unsolicited_empty_headers_is_dropped_at_reader_before_later_ask() {
    use rbitcoin_net::peer_dos::DEFAULT_MAX_BYTES_PER_SEC;

    let (mut ctx, _out, _body_rx, mut ctrl_rx) = test_ctx(1);
    ctx.rate = PeerRateLimiter::new(4, DEFAULT_MAX_BYTES_PER_SEC);
    assert!(!ctx.handle(Ok(headers_frame(&[]))));
    assert_eq!(ctx.rate.cur_msgs, 1, "unsolicited empty frame is charged");

    ctx.headers_asks.note_ask(ibd_mono_ms());
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
        .await
        .expect("solicited reply reaches ctrl")
        .expect("ctrl open");
    assert!(
        matches!(ev, PeerEvent::Headers { ref headers, .. } if headers.len() == 1),
        "the earlier unsolicited empty frame must not reach ctrl"
    );

    ctx.headers_asks.note_ask(ibd_mono_ms());
    assert!(!ctx.handle(Ok(headers_frame(&[]))));
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
        .await
        .expect("solicited empty reply reaches ctrl")
        .expect("ctrl open");
    assert!(matches!(ev, PeerEvent::Headers { ref headers, .. } if headers.is_empty()));
}

/// `HeaderAsks` keys freshness to each ask's timestamp, drops expired asks
/// without banking credit for newer asks, and caps stacked asks at `HEADERS_ASKS_MAX`.
#[test]
fn header_asks_freshness_ttl_expiry_and_stacking_cap() {
    // Fresh ask is not stale against process start and exempts one reply.
    let asks = HeaderAsks::new();
    let now = HEADERS_ASK_TTL_MS + 1;
    asks.note_ask(now);
    assert!(asks.take_reply(now));
    assert!(!asks.take_reply(now));

    // Stale ask is forgotten when a newer ask arrives.
    let asks = HeaderAsks::new();
    asks.note_ask(0);
    asks.note_ask(HEADERS_ASK_TTL_MS + 1);
    assert!(asks.take_reply(HEADERS_ASK_TTL_MS + 2));
    assert!(!asks.take_reply(HEADERS_ASK_TTL_MS + 2));

    // A newer in-window ask does not keep an older expired ask alive.
    let asks = HeaderAsks::new();
    asks.note_ask(0);
    asks.note_ask(50_000);
    assert!(asks.take_reply(100_000));
    assert!(!asks.take_reply(100_000));

    // Expired reply clears the stale ask; stacked asks stay capped at HEADERS_ASKS_MAX.
    let asks = HeaderAsks::new();
    asks.note_ask(1_000);
    assert!(!asks.take_reply(1_000 + HEADERS_ASK_TTL_MS + 1));
    assert!(!asks.take_reply(1_000));
    let newest = 1_000 + HEADERS_ASKS_MAX as u64 + 3;
    for now in 1_000..newest {
        asks.note_ask(now);
    }
    for _ in 0..HEADERS_ASKS_MAX {
        assert!(asks.take_reply(newest), "a stacked ask exempts one reply");
    }
    assert!(!asks.take_reply(newest), "the ask count stays at its cap");
}

fn test_ctx(
    permits: usize,
) -> (
    IbdReadCtx,
    mpsc::UnboundedReceiver<NetworkMessage>,
    mpsc::UnboundedReceiver<PeerEvent>,
    mpsc::UnboundedReceiver<PeerEvent>,
) {
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let (body_tx, body_rx) = mpsc::unbounded_channel();
    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    let ctx = IbdReadCtx {
        id: 3,
        net: FROM,
        out_tx,
        sinks: PeerEventSinks {
            rpc_id: None,
            body: body_tx,
            ctrl: ctrl_tx,
        },
        requested: Arc::new(Mutex::new(Default::default())),
        headers_asks: Default::default(),
        solicited_bytes: Arc::new(AtomicU64::new(0)),
        solicited_ms: Arc::new(AtomicU64::new(0)),
        light_decode: Arc::new(Semaphore::new(permits)),
        light: LightDecodes { tasks: Vec::new() },
        rate: PeerRateLimiter::default_limits(),
        logged_invalid_v2: false,
        ban_score: 0,
        pong: Arc::new(PongSlot::new()),
    };
    (ctx, out_rx, body_rx, ctrl_rx)
}

fn oversized_block() -> FramedMessage {
    let n = (rbitcoin_net::peer_dos::DEFAULT_MAX_BYTES_PER_SEC as usize) + 1;
    framed(*b"block\0\0\0\0\0\0\0", vec![0u8; n])
}

fn one_header() -> Header {
    use bitcoin::block::Version;
    use bitcoin::CompactTarget;
    Header {
        version: Version::from_consensus(4),
        prev_blockhash: BlockHash::from_byte_array([0u8; 32]),
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0u8; 32]),
        time: 1,
        bits: CompactTarget::from_consensus(0x207f_ffff),
        nonce: 1,
    }
}

fn recv_body(rx: &mut mpsc::UnboundedReceiver<PeerEvent>) -> PeerEvent {
    rx.try_recv().expect("body event")
}

fn recv_dead_reason(rx: &mut mpsc::UnboundedReceiver<PeerEvent>) -> (usize, String) {
    match recv_body(rx) {
        PeerEvent::Dead { peer, reason } => (peer, reason),
        _ => panic!("expected PeerEvent::Dead"),
    }
}

fn ping_frame(nonce: u64) -> FramedMessage {
    framed(*b"ping\0\0\0\0\0\0\0\0", nonce.to_le_bytes().to_vec())
}

/// Two valid pings leave one pong, and the writer emits the later nonce.
/// Pings past the message window take the misbehavior disconnect. A block
/// this node requested still skips that window.
#[test]
fn ibd_pings_coalesce_and_overflow_the_message_window() {
    use rbitcoin_net::peer_dos::DEFAULT_MAX_MSGS_PER_SEC;

    let (mut ctx, mut out_rx, _body_rx, _ctrl) = test_ctx(1);
    assert!(!ctx.handle(Ok(ping_frame(1))));
    assert!(!ctx.handle(Ok(ping_frame(0))));
    assert!(matches!(out_rx.try_recv(), Ok(NetworkMessage::Pong(_))));
    assert!(
        out_rx.try_recv().is_err(),
        "a second ping does not queue a second pong"
    );
    assert_eq!(
        ctx.pong.claimed_nonce_or(1),
        0,
        "nonce 0 is the pong the writer sends"
    );
    assert!(ctx.pong.finish(0).is_none());

    let (mut ctx, mut out_rx, mut body_rx, _ctrl) = test_ctx(1);
    for n in 0..DEFAULT_MAX_MSGS_PER_SEC {
        assert!(
            !ctx.handle(Ok(ping_frame(u64::from(n) + 1))),
            "ping {n} fits the window"
        );
    }
    let mut queued = 0usize;
    while out_rx.try_recv().is_ok() {
        queued += 1;
    }
    assert_eq!(queued, 1, "the window of pings is one pong");
    assert!(!ctx.handle(Ok(ping_frame(9))));
    assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE);
    assert!(body_rx.try_recv().is_err(), "the first overflow stays");
    assert!(ctx.handle(Ok(ping_frame(10))));
    match recv_body(&mut body_rx) {
        PeerEvent::Dead { peer, reason } => {
            assert_eq!(peer, 3);
            assert_eq!(reason, "peer misbehavior threshold");
        }
        _ => panic!("the next ping disconnects"),
    }

    let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(1);
    for n in 0..DEFAULT_MAX_MSGS_PER_SEC {
        assert!(!ctx.handle(Ok(ping_frame(u64::from(n) + 1))));
    }
    let block = framed(*b"block\0\0\0\0\0\0\0", vec![7u8; 80]);
    let hash = block.block_hash_from_header().expect("80-byte header");
    ctx.requested.lock().unwrap().insert(hash);
    assert!(
        !ctx.handle(Ok(block)),
        "a requested block skips the ping window"
    );
    assert!(
        matches!(recv_body(&mut body_rx), PeerEvent::BlockFramed { .. }),
        "the requested block is delivered"
    );
}

/// A ping during the extra pong is written, and a later ping still queues.
#[tokio::test]
async fn an_extra_ibd_pong_still_answers_the_next_ping() {
    let pong = PongSlot::new();
    assert!(pong.note(7));
    let mut sent = Vec::new();
    struct Emit<'a> {
        sent: &'a mut Vec<u64>,
        pong: &'a PongSlot,
    }
    impl IbdPongEmit for Emit<'_> {
        fn emit(
            &mut self,
            nonce: u64,
        ) -> impl std::future::Future<Output = Result<(), NetError>> + Send {
            self.sent.push(nonce);
            if nonce == 7 {
                assert!(
                    !self.pong.note(8),
                    "the slot stays held during the first write"
                );
            }
            if nonce == 8 {
                assert!(
                    !self.pong.note(9),
                    "a ping during the extra write is stored"
                );
            }
            std::future::ready(Ok(()))
        }
    }
    write_ibd_pong(
        &pong,
        1,
        &mut Emit {
            sent: &mut sent,
            pong: &pong,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        sent,
        vec![7, 8, 9],
        "the writer emits every nonce that arrived during a write"
    );
    assert!(
        pong.note(10),
        "the slot is free after the latest nonce is written"
    );
}

#[test]
fn ping_and_solicited_block_stay_on_their_channels() {
    let (mut ctx, mut out_rx, mut body_rx, mut ctrl_rx) = test_ctx(1);
    let nonce = 0x0102_0304_0506_0708u64;
    assert!(!ctx.handle(Ok(framed(
        *b"ping\0\0\0\0\0\0\0\0",
        nonce.to_le_bytes().to_vec()
    ))));
    assert!(matches!(out_rx.try_recv(), Ok(NetworkMessage::Pong(n)) if n == nonce));
    assert!(!ctx.handle(Ok(framed(*b"ping\0\0\0\0\0\0\0\0", vec![1, 2, 3]))));
    assert!(out_rx.try_recv().is_err());

    let block = framed(*b"block\0\0\0\0\0\0\0", vec![7u8; 80]);
    let hash = block.block_hash_from_header().expect("80-byte header");
    ctx.requested.lock().unwrap().insert(hash);
    assert!(!ctx.handle(Ok(block)));
    match recv_body(&mut body_rx) {
        PeerEvent::BlockFramed {
            peer,
            hash: got,
            payload,
        } => {
            assert_eq!(peer, 3);
            assert_eq!(got, hash);
            assert_eq!(payload.len(), 80);
        }
        _ => panic!("solicited block must be framed"),
    }
    assert_eq!(ctx.solicited_bytes.load(Ordering::Relaxed), 80);
    assert!(ctrl_rx.try_recv().is_err());

    let again = framed(*b"block\0\0\0\0\0\0\0", vec![7u8; 80]);
    assert!(!ctx.handle(Ok(again)), "one resend still fits the window");
    assert!(body_rx.try_recv().is_err(), "a resend is not a second body");
    assert_eq!(ctx.solicited_bytes.load(Ordering::Relaxed), 80);

    assert!(!ctx.handle(Ok(framed(*b"block\0\0\0\0\0\0\0", vec![1, 2, 3]))));
    assert!(body_rx.try_recv().is_err(), "a short block has no hash");
}

/// Oversized blocks, short blocks, ignored IBD frames, and decoys all score
/// against the session rate window and stop the reader on the second overflow;
/// invalid v2 types and transport errors emit their shipped reasons.
#[test]
fn rate_overflow_and_transport_errors_stop_the_reader() {
    let over = (rbitcoin_net::peer_dos::DEFAULT_MAX_BYTES_PER_SEC as usize) + 1;

    // Decoy hook reaches the threshold on the second overflow.
    let mut rate = PeerRateLimiter::default_limits();
    let mut score = 0u32;
    assert!(decoy_hook(&mut rate, &mut score, over).is_ok());
    assert_eq!(score, RATE_LIMIT_BAN_SCORE);
    assert!(matches!(
        decoy_hook(&mut rate, &mut score, over),
        Err(NetError::Protocol("peer misbehavior threshold"))
    ));

    // Unsolicited oversized block stops on the second overflow.
    let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(1);
    assert!(!ctx.handle(Ok(oversized_block())));
    assert!(body_rx.try_recv().is_err());
    assert!(ctx.handle(Ok(oversized_block())));
    assert_eq!(
        recv_dead_reason(&mut body_rx),
        (3, "peer misbehavior threshold".into())
    );

    // Short block frames score against the message window too.
    let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(1);
    ctx.rate = PeerRateLimiter::new(1, rbitcoin_net::peer_dos::DEFAULT_MAX_BYTES_PER_SEC);
    let short = || framed(*b"block\0\0\0\0\0\0\0", vec![1, 2, 3]);
    assert!(!ctx.handle(Ok(short())));
    assert_eq!(ctx.ban_score, 0);
    assert!(!ctx.handle(Ok(short())));
    assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE);
    assert!(body_rx.try_recv().is_err());
    assert!(ctx.handle(Ok(short())));
    assert_eq!(
        recv_dead_reason(&mut body_rx),
        (3, "peer misbehavior threshold".into())
    );

    // Ignored IBD payload (`tx`) past the window drops without decoding and stops on strike 2.
    let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(0);
    let tx = || framed(*b"tx\0\0\0\0\0\0\0\0\0\0", vec![0u8; over]);
    assert!(!ctx.handle(Ok(tx())));
    assert!(body_rx.try_recv().is_err());
    assert!(ctx.handle(Ok(tx())));
    assert_eq!(
        recv_dead_reason(&mut body_rx).1,
        "peer misbehavior threshold"
    );
}

/// Invalid v2 frames past the rate window and transport/protocol errors emit
/// the shipped disconnect reasons.
#[test]
fn invalid_v2_and_io_errors_stop_on_the_shipped_reasons() {
    let over = (rbitcoin_net::peer_dos::DEFAULT_MAX_BYTES_PER_SEC as usize) + 1;
    let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(1);
    assert!(!ctx.handle(Err(NetError::InvalidV2Type { contents_len: over })));
    assert!(ctx.handle(Err(NetError::InvalidV2Type { contents_len: over })));
    assert_eq!(
        recv_dead_reason(&mut body_rx).1,
        "peer misbehavior threshold"
    );

    for (err, prefix) in [
        (
            NetError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "closed",
            )),
            "eof:",
        ),
        (
            NetError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset",
            )),
            "eof:",
        ),
    ] {
        let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(1);
        assert!(ctx.handle(Err(err)));
        let (_, reason) = recv_dead_reason(&mut body_rx);
        assert!(reason.starts_with(prefix), "{reason}");
    }
    let (mut ctx, _out, mut body_rx, _ctrl) = test_ctx(1);
    assert!(ctx.handle(Err(NetError::Protocol("bye"))));
    let (_, reason) = recv_dead_reason(&mut body_rx);
    assert!(reason.contains("bye"), "{reason}");
}

#[test]
fn light_and_heavy_frames_deliver_or_die_without_stopping_the_read() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        use bitcoin::consensus::encode::Encodable;
        let (mut ctx, _out, mut body_rx, mut ctrl_rx) = test_ctx(2);
        let hash = BlockHash::from_byte_array([4u8; 32]);
        let inv = bitcoin::consensus::encode::serialize(&vec![Inventory::Block(hash)]);
        assert!(!ctx.handle(Ok(framed(*b"inv\0\0\0\0\0\0\0\0\0", inv))));
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
            .await
            .expect("light inv")
            .expect("ctrl open");
        match ev {
            PeerEvent::BlocksInv { peer, hashes } => {
                assert_eq!(peer, 3);
                assert_eq!(hashes, vec![hash]);
            }
            _ => panic!("block inv must reach ctrl"),
        }

        let mut over = Vec::new();
        bitcoin::consensus::encode::VarInt((rbitcoin_net::codec::MAX_INV_SIZE as u64) + 1)
            .consensus_encode(&mut over)
            .unwrap();
        assert!(!ctx.handle(Ok(framed(*b"inv\0\0\0\0\0\0\0\0\0", over))));
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), body_rx.recv())
            .await
            .expect("oversize inv")
            .expect("body open");
        match ev {
            PeerEvent::Dead { reason, .. } => {
                assert!(reason.contains("message too large"), "{reason}")
            }
            _ => panic!("oversize inv must die in the decoder"),
        }

        // Core's headers payload is count, then each 80-byte header and a 0 tx count.
        let mut headers = Vec::new();
        bitcoin::consensus::encode::VarInt(1)
            .consensus_encode(&mut headers)
            .unwrap();
        one_header().consensus_encode(&mut headers).unwrap();
        headers.push(0);
        let headers_frame = framed(*b"headers\0\0\0\0\0", headers);
        match headers_frame.clone().try_decode() {
            Ok(msg) => {
                assert!(matches!(msg.payload(), NetworkMessage::Headers(h) if h.len() == 1))
            }
            Err(e) => panic!("headers fixture must decode, got {e}"),
        }
        assert!(!ctx.handle(Ok(headers_frame)));
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
            .await
            .expect("headers")
            .expect("ctrl open");
        match ev {
            PeerEvent::Headers { headers, .. } => assert_eq!(headers.len(), 1),
            _ => panic!("headers must reach ctrl"),
        }

        let mut too_many = Vec::new();
        bitcoin::consensus::encode::VarInt((rbitcoin_net::codec::MAX_HEADERS_RESULTS as u64) + 1)
            .consensus_encode(&mut too_many)
            .unwrap();
        assert!(!ctx.handle(Ok(framed(*b"headers\0\0\0\0\0", too_many))));
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), body_rx.recv())
            .await
            .expect("oversize headers")
            .expect("body open");
        match ev {
            PeerEvent::Dead { reason, .. } => {
                assert!(reason.contains("message too large"), "{reason}")
            }
            _ => panic!("oversize headers must die in the decoder"),
        }
    });
}

fn sinks() -> (
    PeerEventSinks,
    mpsc::UnboundedReceiver<PeerEvent>,
    mpsc::UnboundedReceiver<PeerEvent>,
) {
    let (body_tx, body_rx) = mpsc::unbounded_channel();
    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    (
        PeerEventSinks {
            rpc_id: None,
            body: body_tx,
            ctrl: ctrl_tx,
        },
        body_rx,
        ctrl_rx,
    )
}

/// The endpoint of test peer 3.
const FROM: rbitcoin_net::NetAddr =
    rbitcoin_net::NetAddr::Ip(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(5, 6, 7, 8)), 8333));

fn apply(msg: NetworkMessage, sinks: &PeerEventSinks) {
    apply_decoded_message(
        3,
        FROM,
        sinks,
        bitcoin::p2p::message::RawNetworkMessage::new(Magic::from(bitcoin::Network::Regtest), msg),
    );
}

#[test]
fn decoded_messages_fan_out_blocks_and_addrs_only() {
    use bitcoin::p2p::address::{AddrV2, AddrV2Message, Address};

    let (sinks, mut body_rx, mut ctrl_rx) = sinks();
    apply(NetworkMessage::Headers(vec![one_header()]), &sinks);
    assert!(matches!(
        ctrl_rx.try_recv(),
        Ok(PeerEvent::Headers { headers, .. }) if headers.len() == 1
    ));
    apply(NetworkMessage::Headers(vec![]), &sinks);
    assert!(matches!(ctrl_rx.try_recv(), Ok(PeerEvent::Headers { .. })));

    apply(NetworkMessage::NotFound(vec![]), &sinks);
    apply(
        NetworkMessage::NotFound(vec![Inventory::Transaction(
            bitcoin::Txid::from_byte_array([3u8; 32]),
        )]),
        &sinks,
    );
    assert!(body_rx.try_recv().is_err());
    let block = BlockHash::from_byte_array([1u8; 32]);
    apply(
        NetworkMessage::NotFound(vec![Inventory::Block(block)]),
        &sinks,
    );
    assert!(matches!(
        body_rx.try_recv(),
        Ok(PeerEvent::NotFound { hashes, .. }) if hashes == vec![block]
    ));

    apply(NetworkMessage::Inv(vec![]), &sinks);
    assert!(ctrl_rx.try_recv().is_err());
    apply(NetworkMessage::Inv(vec![Inventory::Block(block)]), &sinks);
    assert!(matches!(
        ctrl_rx.try_recv(),
        Ok(PeerEvent::BlocksInv { hashes, .. }) if hashes == vec![block]
    ));

    let good = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 8333);
    let flags = ServiceFlags::NETWORK | ServiceFlags::P2P_V2;
    apply(NetworkMessage::Addr(vec![]), &sinks);
    assert!(ctrl_rx.try_recv().is_err());
    apply(
        NetworkMessage::Addr(vec![(1, Address::new(&good, flags))]),
        &sinks,
    );
    assert!(matches!(ctrl_rx.try_recv(), Ok(PeerEvent::Addrs { from, .. }) if from == FROM));

    apply(NetworkMessage::AddrV2(vec![]), &sinks);
    assert!(ctrl_rx.try_recv().is_err());
    apply(
        NetworkMessage::AddrV2(vec![AddrV2Message {
            time: 1,
            services: flags,
            addr: AddrV2::Ipv4(Ipv4Addr::new(9, 9, 9, 9)),
            port: 8333,
        }]),
        &sinks,
    );
    assert!(matches!(ctrl_rx.try_recv(), Ok(PeerEvent::Addrs { from, .. }) if from == FROM));

    apply(NetworkMessage::SendAddrV2, &sinks);
    apply(
        NetworkMessage::Block(bitcoin::Block {
            header: one_header(),
            txdata: vec![],
        }),
        &sinks,
    );
    apply(NetworkMessage::Verack, &sinks);
    assert!(body_rx.try_recv().is_err());
    assert!(ctrl_rx.try_recv().is_err());
}

#[test]
fn block_inventory_hashes_and_event_sinks_route_body_and_ctrl() {
    let block = BlockHash::from_byte_array([1u8; 32]);
    let witness = BlockHash::from_byte_array([2u8; 32]);
    let tx = bitcoin::Txid::from_byte_array([3u8; 32]);
    let inv = vec![
        Inventory::Transaction(tx),
        Inventory::Block(block),
        Inventory::WitnessBlock(witness),
    ];
    assert_eq!(block_inventory_hashes(&inv), vec![block, witness]);

    let (body_tx, mut body_rx) = mpsc::unbounded_channel();
    let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
    let sinks = PeerEventSinks {
        rpc_id: None,
        body: body_tx,
        ctrl: ctrl_tx,
    };
    sinks.send_body(PeerEvent::Dead {
        peer: 1,
        reason: "x".into(),
    });
    sinks.send_ctrl(PeerEvent::Headers {
        peer: 1,
        headers: vec![],
    });
    assert!(matches!(
        body_rx.try_recv().unwrap(),
        PeerEvent::Dead { .. }
    ));
    assert!(matches!(
        ctrl_rx.try_recv().unwrap(),
        PeerEvent::Headers { .. }
    ));
}

#[test]
fn socket_addrs_from_addr_and_addrv2_filter() {
    use bitcoin::p2p::address::{AddrV2, AddrV2Message, Address};
    use bitcoin::p2p::ServiceFlags;

    let v2_net = ServiceFlags::NETWORK | ServiceFlags::P2P_V2;
    let v2_limited = ServiceFlags::NETWORK_LIMITED | ServiceFlags::P2P_V2;
    let good = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 8333);
    let limited_sa = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(5, 6, 7, 8)), 8333);
    let no_svc = Address::new(&good, ServiceFlags::NONE);
    let net_only = Address::new(&good, ServiceFlags::NETWORK);
    let net_v2 = Address::new(&good, v2_net);
    let limited_only = Address::new(&limited_sa, ServiceFlags::NETWORK_LIMITED);
    let limited_v2 = Address::new(&limited_sa, v2_limited);
    let unusable = Address::new(
        &SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8333),
        v2_net,
    );
    let out = socket_addrs_from_addr(&[
        (1, no_svc),
        (2, net_only),
        (3, net_v2),
        (4, limited_only),
        (5, limited_v2),
        (6, unusable),
    ]);
    assert_eq!(out, vec![(3, good), (5, limited_sa)]);

    let v2_good = AddrV2Message {
        time: 1,
        services: v2_net,
        addr: AddrV2::Ipv4(Ipv4Addr::new(9, 9, 9, 9)),
        port: 18444,
    };
    let v2_net_only = AddrV2Message {
        time: 1,
        services: ServiceFlags::NETWORK,
        addr: AddrV2::Ipv4(Ipv4Addr::new(9, 9, 9, 8)),
        port: 18444,
    };
    let v2_bad_svc = AddrV2Message {
        time: 1,
        services: ServiceFlags::NONE,
        addr: AddrV2::Ipv4(Ipv4Addr::new(9, 9, 9, 10)),
        port: 18444,
    };
    let v2_zero_port = AddrV2Message {
        time: 1,
        services: v2_net,
        addr: AddrV2::Ipv4(Ipv4Addr::new(9, 9, 9, 11)),
        port: 0,
    };
    let out2 = net_addrs_from_addrv2(&[v2_good, v2_net_only, v2_bad_svc, v2_zero_port]);
    assert_eq!(
        out2,
        vec![(
            1,
            rbitcoin_net::NetAddr::Ip(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(9, 9, 9, 9)),
                18444
            ))
        )]
    );

    let v6_multi = SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1)), 8333);
    assert!(!usable_dial_addr(&v6_multi));
    let v6_net = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8333);
    let v2_v6 = AddrV2Message {
        time: 1,
        services: v2_limited,
        addr: AddrV2::Ipv6(Ipv6Addr::LOCALHOST),
        port: 8333,
    };
    let out3 = net_addrs_from_addrv2(&[v2_v6]);
    assert_eq!(out3, vec![(1, rbitcoin_net::NetAddr::Ip(v6_net))]);

    let onion: rbitcoin_net::NetAddr =
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse()
            .unwrap();
    let rbitcoin_net::NetAddr::Onion { pk, port } = onion else {
        panic!("fixture");
    };
    let v2_onion = AddrV2Message {
        time: 1,
        services: v2_net,
        addr: AddrV2::TorV3(pk),
        port,
    };
    let nets = net_addrs_from_addrv2(&[v2_onion]);
    assert_eq!(nets, vec![(1, onion)]);
}

/// Legacy `addr` has no BIP155 network id. `fc00::/8` is CJDNS, not a
/// clearnet socket the dial book can fill.
#[test]
fn v1_addr_fc00_is_cjdns_not_clearnet() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::ServiceFlags;

    let fc_ip = Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 1);
    let fc = SocketAddr::new(IpAddr::V6(fc_ip), 8333);
    let v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 8333);
    let flags = ServiceFlags::NETWORK | ServiceFlags::P2P_V2;
    let rows = net_addrs_from_addr(&[(1, Address::new(&fc, flags)), (2, Address::new(&v4, flags))]);
    assert!(
        rows.iter().any(
            |(_, a)| matches!(a, rbitcoin_net::NetAddr::Cjdns { ip, port: 8333 } if *ip == fc_ip)
        ),
        "fc00 must be CJDNS, got {rows:?}"
    );
    assert!(rows
        .iter()
        .any(|(_, a)| matches!(a, rbitcoin_net::NetAddr::Ip(s) if *s == v4)));
    assert!(
        !rows
            .iter()
            .any(|(_, a)| matches!(a, rbitcoin_net::NetAddr::Ip(s) if s.ip() == IpAddr::V6(fc_ip))),
        "fc00 must not stay a clearnet Ip"
    );

    let local = SocketAddr::from(([127, 0, 0, 1], 18444));
    let mut off = rbitcoin_net::seeds::AddrMan::new();
    rbitcoin_ibd::ibd::events::inject_learned_addrs(
        &mut off,
        &rows,
        local,
        rbitcoin_net::NetAddr::Ip(local),
        1,
        1_700_000_000,
    );
    assert!(
        off.entries()
            .iter()
            .all(|e| !matches!(e.addr, rbitcoin_net::NetAddr::Cjdns { .. })),
        "CJDNS stays out of the book until the overlay is reachable: {:?}",
        off.entries()
    );
    assert!(off
        .entries()
        .iter()
        .any(|e| e.addr == rbitcoin_net::NetAddr::Ip(v4)));

    let mut on = rbitcoin_net::seeds::AddrMan::new();
    on.set_cjdns_reachable(true);
    rbitcoin_ibd::ibd::events::inject_learned_addrs(
        &mut on,
        &rows,
        local,
        rbitcoin_net::NetAddr::Ip(local),
        1,
        1_700_000_000,
    );
    assert!(
        on.entries().iter().any(|e| matches!(
            e.addr,
            rbitcoin_net::NetAddr::Cjdns { ip, port: 8333 } if ip == fc_ip
        )),
        "reachable CJDNS is learned as CJDNS: {:?}",
        on.entries()
    );
}

/// The IBD dial book keeps the time a catch-up peer claimed, with Core's
/// two-hour gossip discount, so the rows it flushes into the served book are
/// not all pinned five days old.
#[test]
fn ibd_gossip_keeps_the_claimed_time() {
    let local = SocketAddr::from(([127, 0, 0, 1], 18444));
    let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(9, 9, 9, 9)), 8333);
    let mut book = rbitcoin_net::seeds::AddrMan::new();
    rbitcoin_ibd::ibd::events::inject_learned_addrs(
        &mut book,
        &[(1_699_996_400, rbitcoin_net::NetAddr::Ip(peer))],
        local,
        rbitcoin_net::NetAddr::Ip(local),
        1,
        1_700_000_000,
    );
    assert_eq!(
        book.last_seen_of(&rbitcoin_net::NetAddr::Ip(peer)),
        1_699_996_400 - 2 * 60 * 60
    );
}

/// Waits until the other thread posts `round`. Spins briefly so the two
/// threads stay close together, then yields so a waiter on a small runner
/// does not hold the core the other thread needs. Fails the round if the
/// other thread never arrives.
fn wait_for_round(counter: &AtomicUsize, round: usize, other: &str) {
    const SPINS: u32 = 256;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut spins = 0u32;
    while counter.load(Ordering::Acquire) != round {
        if spins < SPINS {
            spins += 1;
            std::hint::spin_loop();
        } else {
            assert!(
                std::time::Instant::now() < deadline,
                "{other} never reached round {round}"
            );
            std::thread::yield_now();
        }
    }
}

/// A ping that lands while the pong is written is answered. The reader
/// stores the nonce then claims; the writer clears the claim then reads the
/// nonce. With release/acquire each side can miss the other's store (x86
/// lets the clear sit in the store buffer past the load), and neither queues
/// the new pong. Many tight rounds give that window a chance.
#[test]
fn pong_written_while_a_ping_lands_is_not_lost() {
    use std::sync::atomic::AtomicBool;
    const ROUNDS: usize = 200_000;
    const IDLE: u64 = u64::MAX;
    let slot = Arc::new(PongSlot::new());
    let go = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let claimed = Arc::new(AtomicBool::new(false));
    let reader = {
        let (slot, go, done, claimed) = (
            Arc::clone(&slot),
            Arc::clone(&go),
            Arc::clone(&done),
            Arc::clone(&claimed),
        );
        std::thread::spawn(move || {
            for round in 1..=ROUNDS {
                wait_for_round(&go, round, "writer");
                claimed.store(slot.note(2 * round as u64 + 1), Ordering::Release);
                done.store(round, Ordering::Release);
            }
        })
    };
    let mut lost = 0usize;
    for round in 1..=ROUNDS {
        // The writer holds the claim for the previous ping's pong.
        let written = 2 * round as u64;
        assert!(slot.note(written), "round {round} starts unclaimed");
        go.store(round, Ordering::Release);
        let again = slot.finish(written);
        wait_for_round(&done, round, "reader");
        if !claimed.load(Ordering::Acquire) && again.is_none() {
            lost += 1;
        }
        // Write out whatever is still claimed.
        let mut n = slot.claimed_nonce_or(IDLE);
        while n != IDLE {
            n = slot.finish(n).unwrap_or(IDLE);
        }
    }
    reader.join().unwrap();
    assert_eq!(lost, 0, "{lost} of {ROUNDS} pings were never answered");
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Light-decode permits never block, permitted or permit-less frames charge
/// the window once, over-budget frames keep permits free and disconnect on the
/// second strike, and a redundant post-handshake `version` is charged and ignored.
#[test]
fn light_frame_permits_rate_budget_and_redundant_version() {
    let sem = Arc::new(Semaphore::new(1));
    let first = try_light_decode_permit(&sem);
    assert!(first.is_some());
    assert!(try_light_decode_permit(&sem).is_none());
    drop(first);
    assert!(try_light_decode_permit(&sem).is_some());

    rt().block_on(async {
        // Permitted light frame charges window and spawns decode.
        let (mut ctx, _, _, _) = test_ctx(1);
        assert!(!ctx.on_light(framed(*b"verack\0\0\0\0\0\0", vec![1u8, 2, 3, 4])));
        assert_eq!((ctx.rate.cur_msgs, ctx.rate.cur_bytes), (1, 4));
        assert_eq!((ctx.light.tasks.len(), ctx.ban_score), (1, 0));

        // Permit-less light frame charges window once without decoding or banning.
        let (mut ctx, _, mut body_rx, _) = test_ctx(0);
        assert!(!ctx.on_light(framed(*b"verack\0\0\0\0\0\0", vec![1u8, 2, 3, 4])));
        assert_eq!((ctx.rate.cur_msgs, ctx.rate.cur_bytes), (1, 4));
        assert!(ctx.light.tasks.is_empty());
        assert_eq!(
            (ctx.ban_score, ctx.light_decode.available_permits()),
            (0, 0)
        );
        assert!(body_rx.try_recv().is_err());

        // Over-budget light frame is not decoded, keeps permits free, and disconnects on strike 2.
        let (mut ctx, _, mut body_rx, _) = test_ctx(2);
        let permits = ctx.light_decode.available_permits();
        ctx.rate.max_bytes = 4;
        let frame = || framed(*b"verack\0\0\0\0\0\0", vec![0u8; 10]);
        assert!(!ctx.on_light(frame()));
        assert_eq!((ctx.rate.cur_msgs, ctx.rate.cur_bytes), (0, 0));
        assert!(ctx.light.tasks.is_empty());
        assert_eq!(ctx.light_decode.available_permits(), permits);
        assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE);
        assert!(body_rx.try_recv().is_err());
        assert!(ctx.on_light(frame()));
        assert_eq!(ctx.ban_score, RATE_LIMIT_BAN_SCORE * 2);
        assert_eq!(ctx.light_decode.available_permits(), permits);
        let (_, reason) = recv_dead_reason(&mut body_rx);
        assert!(reason.contains("misbehavior"), "{reason}");

        // Redundant oversize post-handshake `version` is charged and ignored without disconnecting.
        let (mut ctx, _, mut body_rx, _) = test_ctx(2);
        let mut payload = vec![0u8; 80];
        payload.push(0xfd);
        payload.extend_from_slice(&257u16.to_le_bytes());
        payload.resize(payload.len() + 257 + 5, b'a');
        let n = payload.len() as u64;
        assert!(!ctx.dispatch_frame(framed(*b"version\0\0\0\0\0", payload)));
        assert_eq!((ctx.rate.cur_msgs, ctx.rate.cur_bytes), (1, n));
        assert!(ctx.light.tasks.is_empty());
        assert_eq!(ctx.ban_score, 0);
        assert!(body_rx.try_recv().is_err());
    });
}

/// One addr or addrv2 message delivers the first [`MAX_ADDR_TO_SEND`] rows.
#[test]
fn one_addr_message_cannot_deliver_more_than_the_send_cap() {
    use bitcoin::p2p::address::{AddrV2, AddrV2Message, Address};
    use rbitcoin_net::peer::MAX_ADDR_TO_SEND;

    let nth = |a: u8, b: u8, i: usize| Ipv4Addr::new(a, b, (i / 200) as u8, (i % 200) as u8 + 1);
    let flags = ServiceFlags::NETWORK | ServiceFlags::P2P_V2;
    let v1: Vec<(u32, Address)> = (0..MAX_ADDR_TO_SEND + 1)
        .map(|i| {
            let sa = SocketAddr::new(IpAddr::V4(nth(1, 2, i)), 8333);
            (1, Address::new(&sa, flags))
        })
        .collect();
    let (_ctx, _, mut body_rx, mut ctrl_rx) = test_ctx(1);
    relay_addr(3, FROM, &_ctx.sinks, &v1);
    assert!(
        body_rx.try_recv().is_err(),
        "an oversized addr is truncated, not banned"
    );
    expect_addr_prefix(
        &mut ctrl_rx,
        SocketAddr::new(IpAddr::V4(nth(1, 2, 0)), 8333),
        SocketAddr::new(IpAddr::V4(nth(1, 2, MAX_ADDR_TO_SEND - 1)), 8333),
    );

    let v2: Vec<AddrV2Message> = (0..MAX_ADDR_TO_SEND + 1)
        .map(|i| AddrV2Message {
            time: 1,
            services: flags,
            addr: AddrV2::Ipv4(nth(3, 4, i)),
            port: 8333,
        })
        .collect();
    let (_ctx, _, mut body_rx, mut ctrl_rx) = test_ctx(1);
    relay_addrv2(3, FROM, &_ctx.sinks, &v2);
    assert!(
        body_rx.try_recv().is_err(),
        "an oversized addrv2 is truncated, not banned"
    );
    expect_addr_prefix(
        &mut ctrl_rx,
        SocketAddr::new(IpAddr::V4(nth(3, 4, 0)), 8333),
        SocketAddr::new(IpAddr::V4(nth(3, 4, MAX_ADDR_TO_SEND - 1)), 8333),
    );
}

fn expect_addr_prefix(
    rx: &mut mpsc::UnboundedReceiver<PeerEvent>,
    first: SocketAddr,
    last: SocketAddr,
) {
    use rbitcoin_net::peer::MAX_ADDR_TO_SEND;

    let addrs = match rx.try_recv() {
        Ok(PeerEvent::Addrs { addrs, .. }) => addrs,
        Ok(_) => panic!("expected addr delivery"),
        Err(_) => panic!("expected addr delivery"),
    };
    assert_eq!(addrs.len(), MAX_ADDR_TO_SEND);
    let socket = |addr: &rbitcoin_net::NetAddr| match addr {
        rbitcoin_net::NetAddr::Ip(sa) => *sa,
        other => panic!("expected an ip address, got {other:?}"),
    };
    assert_eq!(socket(&addrs[0].1), first);
    assert_eq!(socket(&addrs[MAX_ADDR_TO_SEND - 1].1), last);
}

#[test]
fn ibd_learns_i2p_addrv2_port_zero_without_accepting_ip_port_zero() {
    use bitcoin::p2p::address::AddrV2Message;
    use rbitcoin_ibd::ibd::events::inject_learned_addrs;
    use rbitcoin_net::{AddrMan, NetAddr};

    let now = 1_700_000_000u64;
    let source = NetAddr::I2p {
        dest: [0x11; 32],
        port: 0,
    };
    let zero_port = NetAddr::I2p {
        dest: [0x22; 32],
        port: 0,
    };
    let nonzero_port = NetAddr::I2p {
        dest: [0x33; 32],
        port: 8333,
    };
    let ip_zero = NetAddr::Ip("9.9.9.9:0".parse().unwrap());
    let rows: Vec<_> = [zero_port, nonzero_port, ip_zero]
        .into_iter()
        .map(|addr| AddrV2Message {
            time: now as u32,
            services: ServiceFlags::NETWORK | ServiceFlags::P2P_V2,
            addr: addr.to_addrv2(),
            port: addr.port(),
        })
        .collect();
    let learned = net_addrs_from_addrv2(&rows);
    assert_eq!(
        learned,
        vec![(now as u32, zero_port), (now as u32, nonzero_port)]
    );
    let mut book = AddrMan::new();
    book.set_i2p_reachable(true);
    inject_learned_addrs(
        &mut book,
        &learned,
        "127.0.0.1:0".parse().unwrap(),
        source,
        1,
        now,
    );
    assert!(
        book.entry_of(&nonzero_port).is_none(),
        "unsupported I2P ports must not enter the dial book"
    );
    assert!(
        book.entry_of(&zero_port).is_some(),
        "SAM's port-zero I2P address is a dial candidate"
    );
    assert!(book.entry_of(&ip_zero).is_none());
    assert_eq!(
        book.source_group_of(zero_port),
        Some(rbitcoin_net::netgroup::netgroup_net(source, None)),
        "the logical I2P sender is charged for its gossip"
    );
}
/// Aborting the parent while it is suspended after the reader spawn
/// but before the writer exists still aborts the reader: the guard is
/// created with the reader, before the yield. A detached reader would
/// leave its oneshot open.
#[test]
fn pio_pin_abort_before_writer_spawn_aborts_reader() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let (read_tx, read_rx) = tokio::sync::oneshot::channel::<()>();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
        let parent = tokio::spawn(async move {
            let mut guard = PeerIoTasks {
                reader: tokio::spawn(async move {
                    let _hold = read_tx;
                    std::future::pending::<()>().await;
                }),
                writer: None,
            };
            // The guard exists and the writer does not. Signal that
            // instead of yielding: yield_now does not order the two
            // tasks, so the abort could land before this first poll
            // and the test would pass without the guard ever existing.
            let _ = ready_tx.send(());
            // The abort lands here, before the writer is spawned.
            std::future::pending::<()>().await;
            guard.writer = Some(tokio::spawn(async {}));
            let _ = &mut guard;
        });
        ready_rx.await.expect("the parent created its guard");
        parent.abort();
        // The reader's held sender closes only when the reader is
        // dropped, which is the guard's drop doing its work. Wait for
        // the close: one yield does not guarantee the drop has run,
        // and a surviving reader would leave the channel open until
        // the timeout instead of passing or failing on a sample.
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), read_rx).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "the reader survived the parent's abort: {closed:?}"
        );
    });
}

/// One assign pass queues a getdata per block. The peer must see them as one
/// message, and a command queued between them must keep its place.
#[test]
fn queued_getdata_merges_and_keeps_command_order() {
    let hash = |n: u8| BlockHash::from_byte_array([n; 32]);
    let (tx, mut rx) = mpsc::unbounded_channel();
    for cmd in [
        PeerCmd::GetData {
            hashes: vec![hash(2)],
        },
        PeerCmd::GetData {
            hashes: vec![hash(3), hash(4)],
        },
        PeerCmd::GetHeaders { locator: vec![] },
        PeerCmd::GetData {
            hashes: vec![hash(5)],
        },
    ] {
        assert!(tx.send(cmd).is_ok());
    }
    let mut hashes = vec![hash(1)];
    let next = merge_queued_getdata(&mut hashes, &mut rx);
    assert_eq!(hashes, [hash(1), hash(2), hash(3), hash(4)]);
    assert!(
        matches!(next, Some(PeerCmd::GetHeaders { .. })),
        "the getheaders goes out before the getdata queued after it"
    );
    assert!(matches!(rx.try_recv(), Ok(PeerCmd::GetData { hashes }) if hashes == [hash(5)]));
}

#[test]
fn relay_blocks_inv_dedups_and_caps_per_message() {
    let (body_tx, _body_rx) = mpsc::unbounded_channel();
    let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
    let sinks = PeerEventSinks {
        rpc_id: None,
        body: body_tx,
        ctrl: ctrl_tx,
    };
    let mut inv = Vec::new();
    for i in 0u32..300 {
        let mut raw = [0u8; 32];
        raw[..4].copy_from_slice(&i.to_le_bytes());
        let h = BlockHash::from_byte_array(raw);
        inv.push(Inventory::Block(h));
        inv.push(Inventory::WitnessBlock(h));
    }
    relay_blocks_inv(7, &sinks, &inv);
    let PeerEvent::BlocksInv { peer, hashes } = ctrl_rx.try_recv().unwrap() else {
        panic!("expected BlocksInv");
    };
    assert_eq!(peer, 7);
    assert_eq!(hashes.len(), 128, "must dedup and cap BlocksInv at 128");
    let mut expected_0 = [0u8; 32];
    expected_0[..4].copy_from_slice(&0u32.to_le_bytes());
    let mut expected_127 = [0u8; 32];
    expected_127[..4].copy_from_slice(&127u32.to_le_bytes());
    assert_eq!(hashes[0], BlockHash::from_byte_array(expected_0));
    assert_eq!(hashes[127], BlockHash::from_byte_array(expected_127));
}

#[tokio::test]
async fn ibd_drops_ignored_commands_and_gates_unsolicited_heavy_decodes() {
    // In-budget ignored commands are charged without spawning or taking a permit.
    let (mut ctx, _out, mut body_rx, mut ctrl_rx) = test_ctx(1);
    for (i, cmd) in [
        *b"cmpctblock\0\0",
        *b"blocktxn\0\0\0\0",
        *b"tx\0\0\0\0\0\0\0\0\0\0",
    ]
    .into_iter()
    .enumerate()
    {
        assert!(!ctx.handle(Ok(framed(cmd, vec![1, 2, 3, 4]))));
        assert_eq!(ctx.rate.cur_msgs, (i + 1) as u32);
        assert_eq!(ctx.rate.cur_bytes, ((i + 1) * 4) as u64);
        assert!(ctx.light.tasks.is_empty());
        assert_eq!(ctx.light_decode.available_permits(), 1);
    }
    assert!(body_rx.try_recv().is_err());
    assert!(ctrl_rx.try_recv().is_err());

    // Zero permits: unsolicited in-budget heavy frame drops; solicited headers still decode.
    let (mut ctx, _out, mut body_rx, mut ctrl_rx) = test_ctx(0);
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.rate.cur_msgs, 1);
    assert!(ctx.light.tasks.is_empty());
    ctx.headers_asks.note_ask(ibd_mono_ms());
    assert!(!ctx.handle(Ok(headers_frame(&[one_header(), one_header()]))));
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
        .await
        .expect("solicited headers must bypass exhausted semaphore")
        .expect("ctrl open");
    assert!(matches!(ev, PeerEvent::Headers { headers, .. } if headers.len() == 2));
    assert!(body_rx.try_recv().is_err());

    // One permit: unsolicited in-budget heavy frame is tracked on ctx.light and holds the permit.
    let (mut ctx, _out, _body_rx, mut ctrl_rx) = test_ctx(1);
    assert!(!ctx.handle(Ok(headers_frame(&[one_header()]))));
    assert_eq!(ctx.light.tasks.len(), 1);
    assert_eq!(ctx.light_decode.available_permits(), 0);
    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), ctrl_rx.recv())
        .await
        .expect("permitted heavy frame decodes")
        .expect("ctrl open");
    assert!(matches!(ev, PeerEvent::Headers { headers, .. } if headers.len() == 1));
    assert_eq!(ctx.light_decode.available_permits(), 1);
}
