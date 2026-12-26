use bip324::futures::Protocol;
use bip324::io::Payload;
use bip324::{PacketType, Role};
use bitcoin::p2p::message::NetworkMessage;
use bitcoin::p2p::Magic;
use bitcoin::Network;
use rbitcoin_net::error::NetError;
use rbitcoin_net::v2::*;
use tokio::io::duplex;
use tokio::io::AsyncWriteExt;
use tokio::io::{AsyncReadExt, BufReader};

fn signet_magic() -> Magic {
    Magic::from(Network::Signet)
}

/// Short-id table, encode/parse roundtrips, long-form digit acceptance,
/// zero-checksum blocks, unknown short id, and truncated long command.
#[test]
fn v2_short_ids_encode_parse_and_error_contracts() {
    let live = [
        ("addr", 1u8),
        ("block", 2),
        ("blocktxn", 3),
        ("cmpctblock", 4),
        ("feefilter", 5),
        ("getblocks", 9),
        ("getblocktxn", 10),
        ("getdata", 11),
        ("getheaders", 12),
        ("headers", 13),
        ("inv", 14),
        ("mempool", 15),
        ("notfound", 17),
        ("ping", 18),
        ("pong", 19),
        ("sendcmpct", 20),
        ("tx", 21),
        ("addrv2", 28),
    ];
    for (cmd, id) in live {
        assert_eq!(short_id_for_command(cmd), Some(id), "short id for {cmd}");
        assert_eq!(command_for_short_id(id), Some(cmd));
    }
    for long in [
        "version",
        "verack",
        "wtxidrelay",
        "sendheaders",
        "sendaddrv2",
    ] {
        assert!(short_id_for_command(long).is_none(), "{long} is long form");
    }
    for id in 29u8..=36 {
        assert!(command_for_short_id(id).is_none(), "slot {id} empty");
    }
    assert_eq!(command_for_short_id(37), Some("feature"));
    assert_eq!(
        v2_invalid_message_type_log(),
        "v2 peer sent a message type we do not know"
    );
    assert_eq!(MAX_V2_CONTENTS_LEN, 4_000_013);
    assert_eq!(
        v2_packet_too_large_log(4_000_014),
        "p2p: v2 packet is longer than the cap (4000014 bytes)"
    );
    assert_eq!(V2_CIPHER_EXPANSION, 20);
    assert_eq!(v2_msg_bytes(3), 23);
    assert_eq!(
        v2_handshake_timeout_log(0),
        "v2 handshake timed out, disconnecting peer=0"
    );
    assert_eq!(
        v2_missing_garbage_terminator_log(),
        "p2p: v2 handshake had no garbage terminator"
    );
    assert_eq!(
        v2_packet_decryption_failure_log(),
        "p2p: v2 packet did not decrypt"
    );

    check_v2_roundtrips_and_errors();
}

fn check_v2_roundtrips_and_errors() {
    use bitcoin::blockdata::constants::genesis_block;
    let magic = signet_magic();
    // Live short-id messages roundtrip with non-zero short-id prefix.
    for payload in [
        NetworkMessage::Ping(1),
        NetworkMessage::Pong(1),
        NetworkMessage::MemPool,
        NetworkMessage::SendCmpct(bitcoin::p2p::message_compact_blocks::SendCmpct {
            send_compact: true,
            version: 2,
        }),
    ] {
        let contents = encode_v2_contents(payload.clone()).unwrap();
        assert_ne!(contents[0], 0, "expected short id for {:?}", payload.cmd());
        let frame = parse_v2_contents(magic, &contents).unwrap();
        assert_eq!(frame.decode().payload().cmd(), payload.cmd());
    }

    // Ping short id specifics, long-form verack and sendaddrv2 (with digit).
    let ping = encode_v2_contents(NetworkMessage::Ping(0xdead_beef)).unwrap();
    assert_eq!((ping[0], ping.len()), (18, 9));
    let frame = parse_v2_contents(magic, &ping).unwrap();
    assert!(frame.is_ping() && frame.ping_nonce() == Some(0xdead_beef));

    let verack = encode_v2_contents(NetworkMessage::Verack).unwrap();
    assert_eq!((verack[0], &verack[1..7]), (0, b"verack".as_slice()));
    assert!(matches!(
        parse_v2_contents(magic, &verack)
            .unwrap()
            .decode()
            .payload(),
        NetworkMessage::Verack
    ));
    let sav2 = encode_v2_contents(NetworkMessage::SendAddrV2).unwrap();
    assert_eq!((sav2[0], &sav2[1..11]), (0, b"sendaddrv2".as_slice()));
    assert!(matches!(
        parse_v2_contents(magic, &sav2)
            .expect("digit in command ok")
            .decode()
            .payload(),
        NetworkMessage::SendAddrV2
    ));

    // v2 has no checksum; block decodes cleanly.
    let genesis = genesis_block(Network::Bitcoin);
    let want = genesis.block_hash();
    let blk = encode_v2_contents(NetworkMessage::Block(genesis)).unwrap();
    assert!(matches!(
        parse_v2_contents(Magic::from(Network::Bitcoin), &blk)
            .unwrap()
            .decode()
            .payload(),
        NetworkMessage::Block(b) if b.block_hash() == want
    ));

    // Unknown short id, junk fuzz seeds, and truncated long commands.
    for cmd in ["addrv2", "inv", "getdata"] {
        for junk in [&[][..], &[0xff; 64][..], &[0x00, 0x01, 0x02][..]] {
            let _ = parse_v2_regtest_named(cmd, junk);
        }
    }
    assert!(matches!(
        parse_v2_contents(magic, &[99u8, 1, b'd']),
        Err(NetError::InvalidV2Type { contents_len: 3 })
    ));
    for short in [&[0u8, b'v', b'e'][..], &[0u8; 12][..]] {
        assert!(matches!(
            parse_v2_contents(magic, short),
            Err(NetError::Protocol("truncated v2 long command"))
        ));
    }
}

type DuplexHalf = tokio::io::DuplexStream;

async fn handshake_role(
    stream: DuplexHalf,
    magic: Magic,
    role: Role,
) -> (
    bip324::futures::ProtocolReader<BufReader<tokio::io::ReadHalf<DuplexHalf>>>,
    bip324::futures::ProtocolWriter<tokio::io::WriteHalf<DuplexHalf>>,
) {
    let (rh, wh) = tokio::io::split(stream);
    Protocol::new(magic.to_bytes(), role, None, None, BufReader::new(rh), wh)
        .await
        .expect("v2 handshake")
        .into_split()
}

/// Duplex ping/pong, IBD ciphertext buffer reuse, and v1-peer magic rejection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bip324_duplex_ping_ibd_buf_and_v1_reject() {
    let magic = signet_magic();
    let dur = std::time::Duration::from_secs(5);

    // 1. Duplex ping/pong roundtrip.
    let (client, server) = duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        let (mut r, mut w) = handshake_role(server, magic, Role::Responder).await;
        loop {
            let p = r.read().await.expect("server read");
            if p.packet_type() == PacketType::Genuine {
                let frame = parse_v2_contents(magic, p.contents()).unwrap();
                assert!(frame.is_ping());
                let n = frame.ping_nonce().unwrap();
                w.write(&Payload::genuine(
                    encode_v2_contents(NetworkMessage::Pong(n)).unwrap(),
                ))
                .await
                .unwrap();
                break;
            }
        }
    });
    tokio::time::timeout(dur, async {
        let (r, mut w) = handshake_role(client, magic, Role::Initiator).await;
        write_v2_contents(
            &mut w,
            encode_v2_contents(NetworkMessage::Ping(42)).unwrap(),
        )
        .await
        .unwrap();
        let got = read_v2_contents(&mut V2SessionReader::from_protocol_reader(r))
            .await
            .unwrap();
        assert!(matches!(
            parse_v2_contents(magic, &got).unwrap().decode().payload(),
            NetworkMessage::Pong(42)
        ));
        server_task.await.unwrap();
    })
    .await
    .expect("bip324 duplex timed out");

    // 2. IBD reader reuses one 4 MiB ciphertext buffer while tip reader keeps it off.
    let (client, server) = duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        let (_r, mut w) = handshake_role(server, magic, Role::Responder).await;
        for n in [1u64, 2, 3] {
            w.write(&Payload::genuine(
                encode_v2_contents(NetworkMessage::Pong(n)).unwrap(),
            ))
            .await
            .unwrap();
        }
    });
    tokio::time::timeout(dur, async {
        let (r, _w) = handshake_role(client, magic, Role::Initiator).await;
        let mut reader = V2SessionReader::from_protocol_reader(r);
        assert!(reader.ibd_ciphertext_buf().is_none());
        let first = read_v2_frame(&mut reader, magic).await.unwrap();
        assert!(first.payload.capacity() < 64);
        assert!(matches!(first.decode().payload(), NetworkMessage::Pong(1)));
        assert!(reader.ibd_ciphertext_buf().is_none());

        reader.enable_ibd_ciphertext_buf();
        let ptr = reader.ibd_ciphertext_buf().expect("scratch").as_ptr();
        assert_eq!(
            reader.ibd_ciphertext_buf().unwrap().len(),
            IBD_CIPHERTEXT_BUF_LEN
        );
        for n in [2u64, 3] {
            let frame = read_v2_frame(&mut reader, magic).await.unwrap();
            assert!(frame.payload.capacity() < 64);
            assert!(matches!(frame.decode().payload(), NetworkMessage::Pong(got) if *got == n));
            let buf = reader.ibd_ciphertext_buf().unwrap();
            assert_eq!((buf.len(), buf.as_ptr()), (IBD_CIPHERTEXT_BUF_LEN, ptr));
            assert!(buf[..26].iter().any(|&b| b != 0));
        }
        server_task.await.unwrap();
    })
    .await
    .expect("ibd ciphertext scratch timed out");

    // 3. V1-looking ellswift slot (network magic prefix) -> V1Peer.
    let (mut client, server) = duplex(8 * 1024);
    let server_task = tokio::spawn(async move {
        let (rh, wh) = tokio::io::split(server);
        Protocol::new(
            magic.to_bytes(),
            Role::Responder,
            None,
            None,
            BufReader::new(rh),
            wh,
        )
        .await
    });
    let mut their_key = [0u8; 64];
    client.read_exact(&mut their_key).await.unwrap();
    let mut v1_key = [0u8; 64];
    v1_key[..4].copy_from_slice(&magic.to_bytes());
    client.write_all(&v1_key).await.unwrap();
    client.flush().await.unwrap();
    let err = match tokio::time::timeout(dur, server_task)
        .await
        .expect("v1 detect timed out")
        .expect("server task join")
    {
        Ok(_) => panic!("v1-looking peer must fail BIP324 handshake"),
        Err(e) => e,
    };
    assert!(matches!(map_protocol_error(err), NetError::V1Peer));
}

/// `p2p_v2_misbehaving.py` EARLY_KEY_RESPONSE: inbound responder must not
/// send ellswift while the first inbound bytes still match v1 prefix
/// (network magic + `"version\x00\x00\x00\x00\x00"`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_holds_ellswift_until_v1_prefix_mismatch() {
    use tokio::net::TcpStream;
    use tokio::time::{timeout, Duration};

    let magic = Magic::from(Network::Regtest);
    let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        open_v2(
            stream,
            magic,
            true,
            rbitcoin_net::CountersHandle::detached(),
        )
        .await
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&magic.to_bytes()).await.unwrap();
    client.flush().await.unwrap();

    let mut probe = [0u8; 8];
    let early = timeout(Duration::from_millis(250), client.read(&mut probe)).await;
    assert!(
        early.is_err(),
        "responder must not send ellswift while inbound still matches v1 magic"
    );

    client.write_all(&[0xff]).await.unwrap();
    client.flush().await.unwrap();
    let mut key = [0u8; 64];
    timeout(Duration::from_secs(2), client.read_exact(&mut key))
        .await
        .expect("ellswift after v1-prefix mismatch")
        .unwrap();
    server.abort();
}

/// A BIP324 peer on the far end of `stream` runs its half of the handshake
/// and returns how many garbage bytes our node sent before its terminator.
/// The node's version packet must then authenticate with that garbage as AAD.
async fn garbage_read_by_v2_peer(
    stream: &mut tokio::net::TcpStream,
    role: Role,
    magic: Magic,
) -> usize {
    use bip324::{GarbageResult, Handshake, Initialized, ReceivedKey, VersionResult};

    let mut key = vec![0u8; Handshake::<Initialized>::send_key_len(None)];
    let peer = Handshake::<Initialized>::new(magic.to_bytes(), role)
        .unwrap()
        .send_key(None, &mut key)
        .unwrap();
    stream.write_all(&key).await.unwrap();
    let mut node_key = [0u8; 64];
    stream.read_exact(&mut node_key).await.unwrap();
    let mut version = vec![0u8; Handshake::<ReceivedKey>::send_version_len(None)];
    let mut peer = peer
        .receive_key(node_key)
        .unwrap()
        .send_version(&mut version, None)
        .unwrap();
    stream.write_all(&version).await.unwrap();

    let mut received = Vec::new();
    loop {
        let mut chunk = [0u8; 512];
        let n = stream.read(&mut chunk).await.unwrap();
        assert!(n > 0, "node closed before its garbage terminator");
        received.extend_from_slice(&chunk[..n]);
        match peer.receive_garbage(&received).unwrap() {
            GarbageResult::NeedMoreData(waiting) => peer = waiting,
            GarbageResult::FoundGarbage {
                mut handshake,
                consumed_bytes,
            } => {
                let mut packet = received[consumed_bytes..].to_vec();
                let mut len = [0u8; 3];
                while packet.len() < len.len() {
                    let n = stream.read(&mut chunk).await.unwrap();
                    packet.extend_from_slice(&chunk[..n]);
                }
                len.copy_from_slice(&packet[..3]);
                let body_len = handshake.decrypt_packet_len(len).unwrap();
                while packet.len() < 3 + body_len {
                    let n = stream.read(&mut chunk).await.unwrap();
                    packet.extend_from_slice(&chunk[..n]);
                }
                assert!(matches!(
                    handshake.receive_version(&mut packet[3..3 + body_len]),
                    Ok(VersionResult::Complete { .. })
                ));
                return consumed_bytes - 16;
            }
        }
    }
}

fn assert_garbage_lengths_vary(direction: &str, mut samples: Vec<usize>) {
    assert!(
        samples.iter().all(|&n| n <= 4095),
        "{direction} garbage lengths {samples:?}"
    );
    samples.sort_unstable();
    samples.dedup();
    assert!(
        samples.len() > 1,
        "{direction} sent one garbage length: {samples:?}"
    );
}

/// Core `GenerateRandomGarbage`: each side sends 0..=4095 random garbage
/// bytes after its ellswift key, so a v2 handshake has no fixed length. A v2
/// peer reads that garbage from us whether we dial out or it dials in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_peer_reads_random_length_garbage_from_us() {
    use tokio::net::TcpStream;

    let magic = Magic::from(Network::Regtest);
    let mut outbound = Vec::new();
    let mut inbound = Vec::new();
    for _ in 0..4 {
        let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
        let dial_out = tokio::spawn(async move {
            let stream = TcpStream::connect(addr).await.unwrap();
            open_v2(
                stream,
                magic,
                false,
                rbitcoin_net::CountersHandle::detached(),
            )
            .await
            .map(|_| ())
        });
        let (mut peer, _) = listener.accept().await.unwrap();
        outbound.push(garbage_read_by_v2_peer(&mut peer, Role::Responder, magic).await);
        dial_out.await.unwrap().unwrap();

        let (listener, addr) = rbitcoin_net::testutil::bind_loopback().await;
        let dial_in = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            open_v2(
                stream,
                magic,
                true,
                rbitcoin_net::CountersHandle::detached(),
            )
            .await
            .map(|_| ())
        });
        let mut peer = TcpStream::connect(addr).await.unwrap();
        inbound.push(garbage_read_by_v2_peer(&mut peer, Role::Initiator, magic).await);
        dial_in.await.unwrap().unwrap();
    }
    assert_garbage_lengths_vary("outbound", outbound);
    assert_garbage_lengths_vary("inbound", inbound);
}

/// Oversized length prefix rejects before body; decoy packets hit the rate hook
/// and over-window decoys score without aborting the following genuine frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_oversized_prefix_and_decoy_rate_hook() {
    use bip324::OutboundCipher;
    use rbitcoin_net::peer::BAN_SCORE_THRESHOLD;
    use rbitcoin_net::peer_dos::{decoy_stays, PeerRateLimiter, RATE_LIMIT_BAN_SCORE};

    let magic = signet_magic();
    let dur = std::time::Duration::from_secs(5);
    let encrypt_packet = |cipher: &mut OutboundCipher, plain: &[u8], kind: PacketType| {
        let mut packet = vec![0u8; OutboundCipher::encryption_buffer_len(plain.len())];
        cipher.encrypt(plain, &mut packet, kind, None).unwrap();
        packet
    };

    // 1. Oversized 3-byte length prefix rejects immediately without body.
    let (client, server) = duplex(8 * 1024);
    let server_task = tokio::spawn(async move {
        let (r, _w) = handshake_role(server, magic, Role::Responder).await;
        read_v2_frame(&mut V2SessionReader::from_protocol_reader(r), magic).await
    });
    let (_r, w) = handshake_role(client, magic, Role::Initiator).await;
    let (mut cipher, mut raw_w) = w.into_inner();
    let too_big = MAX_V2_CONTENTS_LEN + 1;
    let packet = encrypt_packet(&mut cipher, &vec![0u8; too_big], PacketType::Genuine);
    raw_w.write_all(&packet[..3]).await.unwrap();
    raw_w.flush().await.unwrap();
    let res = tokio::time::timeout(dur, server_task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(res, Err(NetError::MessageTooLarge(n)) if n == too_big));

    // 2. Decoy reaches rate hook; progress reports following ping length.
    let ping = encode_v2_contents(NetworkMessage::Ping(7)).unwrap();
    let ping_len = ping.len();
    let (client, server) = duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        let (r, _w) = handshake_role(server, magic, Role::Responder).await;
        let mut reader = V2SessionReader::from_protocol_reader(r);
        let (mut seen, mut last_progress) = (Vec::new(), 0usize);
        let frame = read_v2_frame_with_progress(
            &mut reader,
            magic,
            |n, _| last_progress = n,
            |n| {
                seen.push(n);
                Ok(())
            },
        )
        .await
        .expect("genuine frame after decoy");
        (seen, frame.is_ping(), last_progress)
    });
    let (_r, w) = handshake_role(client, magic, Role::Initiator).await;
    let (mut cipher, mut raw_w) = w.into_inner();
    raw_w
        .write_all(&encrypt_packet(&mut cipher, &[0u8; 32], PacketType::Decoy))
        .await
        .unwrap();
    raw_w
        .write_all(&encrypt_packet(&mut cipher, &ping, PacketType::Genuine))
        .await
        .unwrap();
    raw_w.flush().await.unwrap();
    let (seen, is_ping, last_progress) = tokio::time::timeout(dur, server_task)
        .await
        .unwrap()
        .unwrap();
    assert!(!seen.is_empty() && is_ping && last_progress == ping_len);

    // 3. One decoy over window scores and still delivers the following ping.
    let (client, server) = duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        let (r, _w) = handshake_role(server, magic, Role::Responder).await;
        let mut reader = V2SessionReader::from_protocol_reader(r);
        let (mut rate, mut score) = (PeerRateLimiter::new(1, 10_000), 0u32);
        assert!(rate.note(1), "window already full");
        let frame = read_v2_frame_with_progress(
            &mut reader,
            magic,
            |_, _| {},
            |n| {
                if decoy_stays(&mut rate, &mut score, n, BAN_SCORE_THRESHOLD) {
                    Ok(())
                } else {
                    Err(NetError::Protocol("peer misbehavior threshold"))
                }
            },
        )
        .await
        .expect("one decoy over the window must not abort the read");
        (score, frame.is_ping())
    });
    let (_r, w) = handshake_role(client, magic, Role::Initiator).await;
    let (mut cipher, mut raw_w) = w.into_inner();
    raw_w
        .write_all(&encrypt_packet(&mut cipher, &[0u8; 32], PacketType::Decoy))
        .await
        .unwrap();
    raw_w
        .write_all(&encrypt_packet(&mut cipher, &ping, PacketType::Genuine))
        .await
        .unwrap();
    raw_w.flush().await.unwrap();
    let (score, is_ping) = tokio::time::timeout(dur, server_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(score, RATE_LIMIT_BAN_SCORE);
    assert!(is_ping);
}

fn v2_fixture_path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

#[test]
fn v2_fixtures_and_regtest_seeds_roundtrip() {
    use bitcoin::hashes::Hash;
    let cases = [
        ("v2_ping.bin", NetworkMessage::Ping(0xdead_beef)),
        ("v2_verack.bin", NetworkMessage::Verack),
        ("v2_sendaddrv2.bin", NetworkMessage::SendAddrV2),
        (
            "v2_sendcmpct.bin",
            NetworkMessage::SendCmpct(bitcoin::p2p::message_compact_blocks::SendCmpct {
                send_compact: true,
                version: 2,
            }),
        ),
        (
            "v2_getheaders.bin",
            NetworkMessage::GetHeaders(bitcoin::p2p::message_blockdata::GetHeadersMessage::new(
                Vec::new(),
                bitcoin::BlockHash::from_byte_array([0; 32]),
            )),
        ),
    ];
    for (name, msg) in cases {
        let path = v2_fixture_path(name);
        let raw = std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        assert_eq!(raw, encode_v2_contents(msg).unwrap(), "{name}");
        parse_v2_regtest(&raw).unwrap();
    }
    let addr = v2_fixture_path("addrv2_empty.bin");
    let inv = v2_fixture_path("inv_one.bin");
    let a = std::fs::read(&addr).unwrap_or_else(|e| panic!("read {}: {e}", addr.display()));
    let i = std::fs::read(&inv).unwrap_or_else(|e| panic!("read {}: {e}", inv.display()));
    assert_eq!(a, [0u8]);
    parse_v2_regtest_named("addrv2", &a).unwrap();
    parse_v2_regtest_named("inv", &i).unwrap();
    parse_v2_regtest_named("getdata", &i).unwrap();
    assert!(parse_v2_regtest(&[]).is_err());
    assert!(parse_v2_regtest(&[99u8, 1, b'd']).is_err());
}

/// Park every `rbtc-scripts-*` worker inside a detached job.
struct ScriptHold {
    gate: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl ScriptHold {
    fn all() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Condvar, Mutex};
        use std::time::{Duration, Instant};
        let n = rbitcoin_consensus::script_pool::worker_spawn_count();
        assert!(n >= 1, "script pool did not start");
        // Built before the wait, so a panic below still releases the parked workers.
        let hold = Self {
            gate: Arc::new((Mutex::new(false), Condvar::new())),
        };
        let entered = Arc::new(AtomicUsize::new(0));
        for _ in 0..n {
            let entered = Arc::clone(&entered);
            let gate = Arc::clone(&hold.gate);
            rbitcoin_consensus::script_pool::spawn_detached(move || {
                entered.fetch_add(1, Ordering::SeqCst);
                let (lock, cv) = &*gate;
                let mut g = lock.lock().unwrap_or_else(|p| p.into_inner());
                while !*g {
                    g = cv.wait(g).unwrap_or_else(|p| p.into_inner());
                }
            });
        }
        let start = Instant::now();
        while entered.load(Ordering::SeqCst) < n {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "script workers did not park"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        hold
    }
}

impl Drop for ScriptHold {
    fn drop(&mut self) {
        let (lock, cv) = &*self.gate;
        *lock.lock().unwrap_or_else(|p| p.into_inner()) = true;
        cv.notify_all();
    }
}

fn poll_until<T, F>(mut fut: std::pin::Pin<Box<F>>, limit: std::time::Duration) -> T
where
    F: std::future::Future<Output = T>,
{
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread;
    use std::time::Instant;
    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let start = Instant::now();
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(v) => return v,
            Poll::Pending => {
                assert!(
                    start.elapsed() < limit,
                    "encode waited on rbtc-scripts for a short payload"
                );
                thread::park_timeout(std::time::Duration::from_millis(10));
            }
        }
    }
}

/// A short payload encodes on the caller while every script worker is parked.
/// A block encode stays pending until those workers are released, and the
/// bytes match `encode_v2_contents`.
#[test]
fn encode_v2_payload_keeps_a_short_message_on_the_caller() {
    use bitcoin::blockdata::constants::genesis_block;
    use std::time::Duration;
    let hold = ScriptHold::all();
    // Workers stay held, so an encode that waits on them still expires.
    // The caller path exceeded 200ms under llvm-cov on the coverage runner.
    let short_limit = if std::env::var_os("CARGO_LLVM_COV").is_some() {
        Duration::from_secs(2)
    } else {
        Duration::from_millis(200)
    };
    let short = poll_until(
        Box::pin(encode_v2_payload(NetworkMessage::Verack)),
        short_limit,
    )
    .unwrap();
    assert_eq!(short, encode_v2_contents(NetworkMessage::Verack).unwrap());
    let one = rbitcoin_consensus::testutil::regtest_genesis().header;
    let headers = poll_until(
        Box::pin(encode_v2_payload(NetworkMessage::Headers(vec![one; 8]))),
        short_limit,
    )
    .unwrap();
    assert_eq!(
        headers,
        encode_v2_contents(NetworkMessage::Headers(vec![one; 8])).unwrap()
    );

    let mut heavy = Box::pin(encode_v2_payload(NetworkMessage::Block(genesis_block(
        Network::Regtest,
    ))));
    use std::future::Future;
    let waker = {
        use std::sync::Arc;
        use std::task::{Wake, Waker};
        struct Unpark(std::thread::Thread);
        impl Wake for Unpark {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }
        Waker::from(Arc::new(Unpark(std::thread::current())))
    };
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(
        matches!(heavy.as_mut().poll(&mut cx), std::task::Poll::Pending),
        "block encode ran while rbtc-scripts workers were held"
    );
    drop(hold);
    let got = poll_until(heavy, Duration::from_secs(2)).unwrap();
    assert_eq!(
        got,
        encode_v2_contents(NetworkMessage::Block(
            rbitcoin_consensus::testutil::regtest_genesis()
        ))
        .unwrap()
    );
}

#[test]
fn encode_v2_contents_rejects_oversize_version_user_agent() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    use rbitcoin_net::codec::MAX_SUBVERSION_LENGTH;

    let sock: std::net::SocketAddr = ([127, 0, 0, 1], 18444).into();
    let ver = |len: usize| VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&sock, ServiceFlags::NONE),
        sender: Address::new(&sock, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "x".repeat(len),
        start_height: 0,
        relay: false,
    };
    encode_v2_contents(NetworkMessage::Version(ver(MAX_SUBVERSION_LENGTH)))
        .expect("256-byte user_agent encodes");
    assert!(matches!(
        encode_v2_contents(NetworkMessage::Version(ver(MAX_SUBVERSION_LENGTH + 1))),
        Err(NetError::MessageTooLarge(n)) if n == MAX_SUBVERSION_LENGTH + 1
    ));
}

/// Neighborhood of BIP324 encode/parse: inv and locator caps, an unknown
/// command, a payload at Core's 4_000_000-byte limit, and the 12-byte
/// command terminator.
#[test]
fn v2_encode_parse_caps_and_unknown_command() {
    use bitcoin::hashes::Hash;
    use bitcoin::p2p::message::CommandString;
    use bitcoin::p2p::message_blockdata::{GetBlocksMessage, GetHeadersMessage, Inventory};
    use bitcoin::{BlockHash, Txid};
    use rbitcoin_net::codec::{MAX_INV_SIZE, MAX_LOCATOR_SZ, MAX_PROTOCOL_MESSAGE_LENGTH};

    let hash = BlockHash::from_byte_array([7u8; 32]);
    let tx = Inventory::Transaction(Txid::all_zeros());
    encode_v2_contents(NetworkMessage::Inv(vec![tx; MAX_INV_SIZE])).unwrap();
    assert!(matches!(
        encode_v2_contents(NetworkMessage::Inv(vec![tx; MAX_INV_SIZE + 1])),
        Err(NetError::MessageTooLarge(n)) if n == MAX_INV_SIZE + 1
    ));
    encode_v2_contents(NetworkMessage::GetData(vec![tx; MAX_INV_SIZE])).unwrap();
    assert!(matches!(
        encode_v2_contents(NetworkMessage::GetData(vec![tx; MAX_INV_SIZE + 1])),
        Err(NetError::MessageTooLarge(_))
    ));

    let loc_ok = vec![hash; MAX_LOCATOR_SZ];
    let loc_over = vec![hash; MAX_LOCATOR_SZ + 1];
    encode_v2_contents(NetworkMessage::GetHeaders(GetHeadersMessage::new(
        loc_ok.clone(),
        hash,
    )))
    .unwrap();
    assert!(matches!(
        encode_v2_contents(NetworkMessage::GetHeaders(GetHeadersMessage::new(
            loc_over.clone(),
            hash,
        ))),
        Err(NetError::MessageTooLarge(n)) if n == MAX_LOCATOR_SZ + 1
    ));
    encode_v2_contents(NetworkMessage::GetBlocks(GetBlocksMessage::new(
        loc_ok, hash,
    )))
    .unwrap();
    assert!(matches!(
        encode_v2_contents(NetworkMessage::GetBlocks(GetBlocksMessage::new(
            loc_over, hash,
        ))),
        Err(NetError::MessageTooLarge(n)) if n == MAX_LOCATOR_SZ + 1
    ));

    let cmd = CommandString::try_from("xyzzy").expect("command");
    let contents = encode_v2_contents(NetworkMessage::Unknown {
        command: cmd,
        payload: vec![],
    })
    .unwrap();
    assert_eq!(contents[0], 0);
    assert_eq!(&contents[1..6], b"xyzzy");

    let mut huge = vec![0u8; 1 + MAX_PROTOCOL_MESSAGE_LENGTH];
    huge[0] = 18;
    parse_v2_contents(signet_magic(), &huge).unwrap();
    huge.push(0);
    assert!(matches!(
        parse_v2_contents(signet_magic(), &huge),
        Err(NetError::MessageTooLarge(n)) if n == MAX_PROTOCOL_MESSAGE_LENGTH + 1
    ));

    let over_body = encode_v2_contents(NetworkMessage::Unknown {
        command: CommandString::try_from("xyzzy").expect("command"),
        payload: vec![0u8; MAX_PROTOCOL_MESSAGE_LENGTH + 1],
    });
    assert!(matches!(over_body, Err(NetError::MessageTooLarge(_))));
    // Equality with the cap is a legal body. `>` to `>=` rejects it.
    let at_cap = encode_v2_contents(NetworkMessage::Unknown {
        command: CommandString::try_from("xyzzy").expect("command"),
        payload: vec![0u8; MAX_PROTOCOL_MESSAGE_LENGTH],
    });
    assert!(at_cap.is_ok(), "{at_cap:?}");

    let verack = command_to_12("verack");
    assert_eq!(command_from_12(&verack).unwrap(), "verack");
}

/// Kills `v2.rs:386 replace > with >=` in `read_packet`: a packet whose
/// contents are exactly `MAX_V2_CONTENTS_LEN` (a max-size 4 MB message) must
/// pass the length check. Only `MAX_V2_CONTENTS_LEN + 1` is too large.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_size_v2_packet_is_not_too_large() {
    use bip324::OutboundCipher;

    let magic = signet_magic();
    let magic_b = magic.to_bytes();
    let (client, server) = duplex(64 * 1024);

    let server_task = tokio::spawn(async move {
        let (rh, wh) = tokio::io::split(server);
        let reader = BufReader::new(rh);
        let protocol = Protocol::new(magic_b, Role::Responder, None, None, reader, wh)
            .await
            .expect("server handshake");
        let (r, _w) = protocol.into_split();
        let mut reader = V2SessionReader::from_protocol_reader(r);
        read_v2_frame(&mut reader, magic).await
    });

    let (rh, wh) = tokio::io::split(client);
    let reader = BufReader::new(rh);
    let protocol = Protocol::new(magic_b, Role::Initiator, None, None, reader, wh)
        .await
        .expect("client handshake");
    let (_r, w) = protocol.into_split();
    let (mut cipher, mut raw_w) = w.into_inner();
    let max = MAX_V2_CONTENTS_LEN;
    let mut packet = vec![0u8; OutboundCipher::encryption_buffer_len(max)];
    let plaintext = vec![0u8; max];
    cipher
        .encrypt(&plaintext, &mut packet, PacketType::Genuine, None)
        .expect("encrypt max-size packet");
    raw_w.write_all(&packet).await.unwrap();
    raw_w.flush().await.unwrap();

    let result = tokio::time::timeout(std::time::Duration::from_secs(60), server_task)
        .await
        .expect("max-size read timed out")
        .expect("server task join");
    if let Err(NetError::MessageTooLarge(n)) = result {
        panic!("contents of exactly MAX_V2_CONTENTS_LEN ({n}) must not be MessageTooLarge");
    }
}
