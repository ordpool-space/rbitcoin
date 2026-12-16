use bitcoin::p2p::address::Address;
use bitcoin::p2p::message_network::VersionMessage;
use bitcoin::p2p::ServiceFlags;
use rbitcoin_net::ban::{parse_ban_target, BanParseError, BanTarget, BanUpdateError};
use rbitcoin_net::peers::PeerConnType;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

fn ver() -> VersionMessage {
    let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: Address::new(&local, ServiceFlags::NONE),
        sender: Address::new(&local, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    }
}

fn ip(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(a, b, c, d))
}

#[test]
fn parse_ban_targets() {
    assert_eq!(
        parse_ban_target("1.2.3.4"),
        Ok(BanTarget::V4 {
            addr: Ipv4Addr::new(1, 2, 3, 4),
            prefix: 32
        })
    );
    assert_eq!(
        parse_ban_target("1.2.3.4/24"),
        Ok(BanTarget::V4 {
            addr: Ipv4Addr::new(1, 2, 3, 0),
            prefix: 24
        })
    );
    assert_eq!(
        parse_ban_target("2001:db8::1/32"),
        Ok(BanTarget::V6 {
            addr: "2001:db8::".parse().unwrap(),
            prefix: 32
        })
    );
    assert_eq!(
        parse_ban_target("::1"),
        Ok(BanTarget::V6 {
            addr: "::1".parse().unwrap(),
            prefix: 128
        })
    );
    let pk = [7u8; 32];
    let onion = format!("{}.onion", rbitcoin_net::netaddr::encode_onion_name(&pk));
    assert_eq!(parse_ban_target(&onion), Ok(BanTarget::Onion(pk)));
    assert_eq!(
        parse_ban_target(&format!("{onion}:8333")),
        Ok(BanTarget::Onion(pk))
    );
    let dest = [9u8; 32];
    let i2p = format!(
        "{}{}",
        rbitcoin_net::netaddr::encode_i2p_name(&dest),
        rbitcoin_net::netaddr::I2P_SUFFIX
    );
    assert_eq!(parse_ban_target(&i2p), Ok(BanTarget::I2p(dest)));
    assert_eq!(
        parse_ban_target(&format!("{i2p}:8333")),
        Ok(BanTarget::I2p(dest))
    );
    // An IPv4-mapped IPv6 target is stored as the IPv4 target it names:
    // admission canonicalizes mapped addresses to V4, so a stored V6
    // entry would never match anything.
    assert_eq!(
        parse_ban_target("::ffff:192.0.2.1"),
        Ok(BanTarget::V4 {
            addr: Ipv4Addr::new(192, 0, 2, 1),
            prefix: 32
        })
    );
    assert_eq!(
        parse_ban_target("::ffff:c000:0201"),
        Ok(BanTarget::V4 {
            addr: Ipv4Addr::new(192, 0, 2, 1),
            prefix: 32
        })
    );
    assert_eq!(
        parse_ban_target("::ffff:192.0.2.0/120"),
        Ok(BanTarget::V4 {
            addr: Ipv4Addr::new(192, 0, 2, 0),
            prefix: 24
        })
    );
    // A V6 subnet that stays clear of the mapped range keeps its form.
    assert_eq!(
        parse_ban_target("::fffe:0:0/97"),
        Ok(BanTarget::V6 {
            addr: "::fffe:0:0".parse().unwrap(),
            prefix: 97
        })
    );
}

#[test]
fn parse_ban_target_rejects_bad_and_broad() {
    for bad in [
        "",
        "not-an-address",
        "1.2.3.4/33",
        "1.2.3.4/x",
        "example.com",
        "1.2.3.4/",
    ] {
        assert_eq!(parse_ban_target(bad), Err(BanParseError::Invalid), "{bad}");
    }
    for broad in [
        "0.0.0.0/0",
        "1.2.3.4/7",
        "::/0",
        "2001:db8::/15",
        "::ffff:0.0.0.0/96",
        "::ffff:192.0.2.0/103",
        // One network, two spellings: a subnet that straddles the
        // IPv4-mapped range is too broad in either form, because the
        // mapped half would canonicalize to V4 and never match a
        // stored V6 entry.
        "::fffe:0:0/95",
        "::ffff:192.0.2.1/95",
    ] {
        assert_eq!(
            parse_ban_target(broad),
            Err(BanParseError::TooBroad),
            "{broad}"
        );
    }
}

#[test]
fn ban_target_matches_subnet_and_identity() {
    let subnet = parse_ban_target("10.1.2.3/24").unwrap();
    assert!(subnet.matches_ip(ip(10, 1, 2, 99)));
    assert!(!subnet.matches_ip(ip(10, 1, 3, 1)));
    let host = parse_ban_target("10.1.2.3").unwrap();
    assert!(host.matches_ip(ip(10, 1, 2, 3)));
    assert!(!host.matches_ip(ip(10, 1, 2, 4)));
    // A mapped spelling of a peer address matches its IPv4 ban.
    let host = parse_ban_target("192.0.2.1").unwrap();
    assert!(host.matches_ip("::ffff:192.0.2.1".parse::<IpAddr>().unwrap()));
    assert!(!host.matches_ip("::ffff:192.0.2.2".parse::<IpAddr>().unwrap()));
    let onion = BanTarget::Onion([7u8; 32]);
    assert!(onion.matches_net(rbitcoin_net::NetAddr::Onion {
        pk: [7u8; 32],
        port: 9999
    }));
    assert!(!onion.matches_net(rbitcoin_net::NetAddr::Onion {
        pk: [8u8; 32],
        port: 9999
    }));
    assert!(!onion.matches_ip(ip(10, 1, 2, 3)));
}

#[test]
fn hub_ban_add_remove_clear_and_expiry() {
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(1_000);
    let target = parse_ban_target("10.9.0.0/16").unwrap();
    let entry = hub.ban_add(target, 1_600, false).unwrap();
    assert_eq!(entry.created, 1_000);
    assert_eq!(entry.banned_until, 1_600);
    assert!(matches!(
        hub.ban_add(target, 1_700, false),
        Err(rbitcoin_net::ban::BanUpdateError::AlreadyBanned(_))
    ));
    assert!(hub.net_banned(rbitcoin_net::NetAddr::Ip(SocketAddr::new(
        ip(10, 9, 3, 4),
        8333
    ))));
    assert!(hub.ip_banned(ip(10, 9, 3, 4)));
    assert!(!hub.ip_banned(ip(10, 10, 3, 4)));
    assert_eq!(hub.ban_list().1.len(), 1);
    hub.set_mock_now(1_601);
    assert!(
        !hub.ip_banned(ip(10, 9, 3, 4)),
        "expired ban no longer refuses"
    );
    assert!(
        hub.ban_list().1.is_empty(),
        "expired ban is swept from the list"
    );
    hub.set_mock_now(2_000);
    let other = parse_ban_target("192.0.2.1").unwrap();
    hub.ban_add(other, 3_000, false).unwrap();
    assert!(matches!(
        hub.ban_remove(other).unwrap(),
        rbitcoin_net::ban::RemovedBan::Removed(e) if e.target == other
    ));
    assert!(matches!(
        hub.ban_remove(other).unwrap(),
        rbitcoin_net::ban::RemovedBan::NotBanned
    ));
    hub.ban_add(target, 3_000, false).unwrap();
    assert_eq!(hub.ban_clear().unwrap(), 1);
    assert!(hub.ban_list().1.is_empty());
}

#[test]
fn ban_add_disconnects_matching_live_peer() {
    let hub = rbitcoin_net::PeerHub::new();
    let addr = SocketAddr::new(ip(203, 0, 113, 7), 8333);
    let other = SocketAddr::new(ip(198, 51, 100, 7), 8333);
    hub.register(addr, addr, &ver(), false, PeerConnType::OutboundFullRelay);
    hub.register(other, other, &ver(), false, PeerConnType::OutboundFullRelay);
    assert_eq!(hub.snapshot().len(), 2);
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    hub.ban_add(target, hub.now_secs() + 600, false).unwrap();
    let rows = hub.snapshot();
    assert_eq!(rows.len(), 1, "banned peer leaves the session table");
    assert_eq!(rows[0].net, rbitcoin_net::NetAddr::Ip(other));
}

#[test]
fn ban_list_persists_to_ban_file() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file").unwrap();
    let path = dir.path().join("banlist.json");
    let target = parse_ban_target("198.51.100.0/24").unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    hub.ban_add(target, 9_000, false).unwrap();
    let body = std::fs::read_to_string(&path).unwrap();
    assert!(body.contains("\"banned_nets\""), "{body}");
    assert!(body.contains("198.51.100.0/24"), "{body}");
    // Core refuses a whole banlist whose rows lack `version` and rewrites
    // the file empty, so every row carries CBanEntry's version.
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["banned_nets"][0]["version"], 1, "{body}");
    let hub2 = rbitcoin_net::PeerHub::new();
    hub2.set_mock_now(5_000);
    hub2.set_ban_file(path.clone());
    let rows = hub2.ban_list().1;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].target, target);
    assert_eq!(rows[0].banned_until, 9_000);
    assert!(hub2.ip_banned(ip(198, 51, 100, 55)));
    hub2.ban_clear().unwrap();
    let hub3 = rbitcoin_net::PeerHub::new();
    hub3.set_mock_now(5_000);
    hub3.set_ban_file(path);
    assert!(hub3.ban_list().1.is_empty(), "clear is persisted");
}

#[test]
fn ban_file_with_garbage_or_bad_rows_loads_what_it_can() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-bad").unwrap();
    let path = dir.path().join("banlist.json");
    std::fs::write(&path, "not json").unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    assert!(hub.ban_list().1.is_empty());
    std::fs::write(
        &path,
        r#"{"banned_nets":[
            {"address":"junk","ban_created":1,"banned_until":9000},
            {"address":"203.0.113.0/24","ban_created":10,"banned_until":9000},
            {"address":"203.0.113.0/24","ban_created":10,"banned_until":4000}
        ]}"#,
    )
    .unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let rows = hub.ban_list().1;
    assert_eq!(rows.len(), 1, "bad and expired rows are dropped: {rows:?}");
    assert_eq!(rows[0].created, 10);
}

#[test]
fn ban_expiring_exactly_now_is_listed_but_not_enforced() {
    // Core's SweepBanned drops a row only once now > banned_until, and
    // IsBanned matches only while banned_until > now.
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    let target = parse_ban_target("198.51.100.0/24").unwrap();
    hub.ban_add(target, 5_000, false).unwrap();
    let rows = hub.ban_list().1;
    assert_eq!(rows.len(), 1, "the row is still listed: {rows:?}");
    assert!(
        !hub.ip_banned(ip(198, 51, 100, 55)),
        "but no longer enforced"
    );
    hub.set_mock_now(5_001);
    assert!(hub.ban_list().1.is_empty(), "swept once now passes it");
}

#[test]
fn ban_file_written_by_core_loads() {
    // A row exactly as Core's BanMapToJson writes it, `version` included.
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-core").unwrap();
    let path = dir.path().join("banlist.json");
    std::fs::write(
        &path,
        r#"{"banned_nets":[
            {"version":1,"address":"203.0.113.0/24","ban_created":10,"banned_until":9000,"ban_duration":8990,"time_remaining":4000,"ban_reason":"manually added"}
        ]}"#,
    )
    .unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let rows = hub.ban_list().1;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].created, 10);
    assert_eq!(rows[0].banned_until, 9_000);
    assert!(hub.ip_banned(ip(203, 0, 113, 7)));
}

#[test]
fn ban_file_write_failure_rolls_back_and_retries() {
    use rbitcoin_net::ban::BanUpdateError;
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-fail").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let target = parse_ban_target("198.51.100.0/24").unwrap();
    hub.ban_add(target, 9_000, false).unwrap();
    // A directory where the temp file must be created fails every write,
    // for root and non-root alike.
    std::fs::create_dir(dir.path().join("banlist.json.new")).unwrap();
    let other = parse_ban_target("203.0.113.0/24").unwrap();
    assert!(
        matches!(
            hub.ban_add(other, 9_000, false),
            Err(BanUpdateError::Persist(_))
        ),
        "a failed add reports the write failure"
    );
    assert_eq!(hub.ban_list().1.len(), 1, "a failed add is rolled back");
    assert!(
        matches!(hub.ban_remove(target), Err(BanUpdateError::Persist(_))),
        "a failed remove reports the write failure"
    );
    assert_eq!(hub.ban_list().1.len(), 1, "a failed remove is rolled back");
    assert!(
        matches!(hub.ban_clear(), Err(BanUpdateError::Persist(_))),
        "a failed clear reports the write failure"
    );
    assert_eq!(hub.ban_list().1.len(), 1, "a failed clear is rolled back");
    std::fs::remove_dir(dir.path().join("banlist.json.new")).unwrap();
    assert_eq!(
        hub.ban_clear().unwrap(),
        1,
        "clear retries once storage recovers"
    );
    assert!(hub.ban_list().1.is_empty());
}

/// A ban that lands before publication refuses it: the published
/// table never holds the banned session. The refused handshake's bytes
/// stay in the totals.
#[test]
fn publication_refuses_a_banned_endpoint() {
    let hub = rbitcoin_net::PeerHub::new();
    let addr = SocketAddr::new(ip(203, 0, 113, 9), 8333);
    let net = rbitcoin_net::NetAddr::Ip(addr);
    let provisional =
        hub.register_connecting_net(addr, net, addr, false, PeerConnType::OutboundFullRelay);
    let counters_handle = provisional.open_socket();
    let counters = counters_handle.counters();
    let (mut read, mut write) = counters_handle.wrap(tokio::io::repeat(0), tokio::io::sink());
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            read.read_exact(&mut [0u8; 90]).await.unwrap();
            write.write_all(&[0u8; 60]).await.unwrap();
        });
    let target = parse_ban_target("203.0.113.9").unwrap();
    hub.ban_add(target, hub.now_secs() + 600, false).unwrap();
    let published = hub.register_handshaken_net(
        &provisional,
        rbitcoin_net::peers::PeerEndpoint {
            addr,
            net,
            addrbind: rbitcoin_net::NetAddr::from_socket(addr),
        },
        &ver(),
        PeerConnType::OutboundFullRelay,
        counters,
    );
    assert!(published.is_none(), "a banned endpoint is not published");
    hub.unregister(provisional.id);
    assert!(hub.snapshot().is_empty());
    drop((provisional, read, write));
    assert_eq!(
        hub.byte_totals(),
        rbitcoin_net::net_totals::NetBytes { recv: 90, sent: 60 }
    );
}

/// The interleaving the ban lock closes: `ban_add` and publication
/// race, and afterwards the banned session is either unpublished or
/// already disconnect-requested — never live and unnoticed.
#[test]
fn ban_and_publication_race_never_leaves_a_banned_session() {
    for _ in 0..200 {
        let hub = rbitcoin_net::PeerHub::new();
        let addr = SocketAddr::new(ip(203, 0, 113, 10), 8333);
        let net = rbitcoin_net::NetAddr::Ip(addr);
        let provisional =
            hub.register_connecting_net(addr, net, addr, false, PeerConnType::OutboundFullRelay);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let hub2 = std::sync::Arc::clone(&hub);
        let b2 = std::sync::Arc::clone(&barrier);
        let banner = std::thread::spawn(move || {
            b2.wait();
            let target = parse_ban_target("203.0.113.10").unwrap();
            hub2.ban_add(target, hub2.now_secs() + 600, false).unwrap();
        });
        barrier.wait();
        let published = hub.register_handshaken_net(
            &provisional,
            rbitcoin_net::peers::PeerEndpoint {
                addr,
                net,
                addrbind: rbitcoin_net::NetAddr::from_socket(addr),
            },
            &ver(),
            PeerConnType::OutboundFullRelay,
            std::sync::Arc::default(),
        );
        banner.join().unwrap();
        match published {
            None => {
                hub.unregister(provisional.id);
                assert!(
                    hub.snapshot().iter().all(|r| r.net != net),
                    "refused publication left no row"
                );
            }
            Some(sess) => assert!(
                sess.disconnect_requested(),
                "published before the ban: the ban must disconnect it"
            ),
        }
    }
}

#[test]
fn parse_ban_target_rejects_malformed_overlay_ports() {
    let pk = [7u8; 32];
    let onion = format!("{}.onion", rbitcoin_net::netaddr::encode_onion_name(&pk));
    for bad in [
        format!("{onion}:not-a-port"),
        format!("{onion}:"),
        format!("{onion}:70000"),
    ] {
        assert_eq!(parse_ban_target(&bad), Err(BanParseError::Invalid), "{bad}");
    }
    let dest = [9u8; 32];
    let i2p = format!(
        "{}{}",
        rbitcoin_net::netaddr::encode_i2p_name(&dest),
        rbitcoin_net::netaddr::I2P_SUFFIX
    );
    assert_eq!(
        parse_ban_target(&format!("{i2p}:not-a-port")),
        Err(BanParseError::Invalid)
    );
    assert_eq!(
        parse_ban_target(&format!("{i2p}:8333")),
        Ok(BanTarget::I2p(dest))
    );
}

#[test]
fn ban_add_replaces_a_row_expiring_now() {
    // Core's IsBanned is `now < banned_until`, so in the expiry second
    // the target is not banned and `Ban` replaces the listed row.
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    let target = parse_ban_target("198.51.100.0/24").unwrap();
    hub.ban_add(target, 5_000, false).unwrap();
    let entry = hub.ban_add(target, 9_000, false).unwrap();
    assert_eq!(entry.banned_until, 9_000);
    let rows = hub.ban_list().1;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].banned_until, 9_000);
    assert!(hub.ip_banned(ip(198, 51, 100, 55)));
}

#[test]
fn ban_add_bare_host_covered_by_a_banned_subnet() {
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(1_000);
    hub.ban_add(parse_ban_target("10.0.0.0/8").unwrap(), 9_000, false)
        .unwrap();
    let host = parse_ban_target("10.1.2.3").unwrap();
    assert!(matches!(
        hub.ban_add(host, 9_000, true),
        Err(rbitcoin_net::ban::BanUpdateError::AlreadyBanned(_))
    ));
    // A slashed target is an exact-key add even under the covering subnet.
    hub.ban_add(host, 9_000, false).unwrap();
    assert_eq!(hub.ban_list().1.len(), 2);
}

#[test]
fn ban_add_expiring_now_disconnects_nobody() {
    let hub = rbitcoin_net::PeerHub::new();
    let addr = SocketAddr::new(ip(203, 0, 113, 7), 8333);
    hub.register(addr, addr, &ver(), false, PeerConnType::OutboundFullRelay);
    hub.set_mock_now(5_000);
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    hub.ban_add(target, 5_000, false).unwrap();
    assert_eq!(
        hub.snapshot().len(),
        1,
        "a ban that is already inactive disconnects nobody"
    );
    assert_eq!(hub.ban_list().1.len(), 1, "but its row is listed");
}

#[test]
fn ban_add_disconnects_hostname_session_by_its_resolved_address() {
    let hub = rbitcoin_net::PeerHub::new();
    let resolved = SocketAddr::new(ip(203, 0, 113, 7), 8333);
    let name = rbitcoin_net::NetAddr::name("peer.example", 8333).unwrap();
    assert!(matches!(name, rbitcoin_net::NetAddr::Name { .. }));
    hub.register_connecting_net(
        resolved,
        name,
        resolved,
        false,
        PeerConnType::OutboundFullRelay,
    );
    let target = parse_ban_target("203.0.113.7").unwrap();
    hub.ban_add(target, hub.now_secs() + 600, false).unwrap();
    assert!(
        hub.snapshot().is_empty(),
        "the session matched by its resolved address leaves"
    );
}

#[test]
fn publication_refuses_a_hostname_endpoint_at_a_banned_address() {
    let hub = rbitcoin_net::PeerHub::new();
    let resolved = SocketAddr::new(ip(203, 0, 113, 9), 8333);
    let name = rbitcoin_net::NetAddr::name("peer.example", 8333).unwrap();
    let provisional = hub.register_connecting_net(
        resolved,
        name,
        resolved,
        false,
        PeerConnType::OutboundFullRelay,
    );
    let target = parse_ban_target("203.0.113.9").unwrap();
    hub.ban_add(target, hub.now_secs() + 600, false).unwrap();
    let published = hub.register_handshaken_net(
        &provisional,
        rbitcoin_net::peers::PeerEndpoint {
            addr: resolved,
            net: name,
            addrbind: rbitcoin_net::NetAddr::from_socket(resolved),
        },
        &ver(),
        PeerConnType::OutboundFullRelay,
        std::sync::Arc::default(),
    );
    assert!(
        published.is_none(),
        "a hostname endpoint at a banned address is not published"
    );
    hub.unregister(provisional.id);
}

#[test]
fn clear_banned_persists_the_empty_list() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-clear").unwrap();
    let path = dir.path().join("banlist.json");
    std::fs::write(
        &path,
        r#"{"banned_nets":[{"address":"203.0.113.0/24","ban_created":10,"banned_until":4000}]}"#,
    )
    .unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    assert!(hub.ban_list().1.is_empty(), "the expired row leaves memory");
    assert_eq!(hub.ban_clear().unwrap(), 0);
    let body = std::fs::read_to_string(&path).unwrap();
    assert!(
        body.contains("\"banned_nets\":[]"),
        "the clear rewrote the file without the expired row: {body}"
    );
}

/// The error of a ban change that must fail.
fn ban_err<T>(r: Result<T, BanUpdateError>) -> BanUpdateError {
    match r {
        Ok(_) => panic!("the ban change must fail"),
        Err(e) => e,
    }
}

#[test]
fn unreadable_ban_file_refuses_changes_and_is_left_untouched() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-unreadable").unwrap();
    let path = dir.path().join("banlist.json");
    std::fs::create_dir(&path).unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    // The file's contents were never loaded, so a change could not be
    // saved over it: changes are refused, not reported as saved.
    let err = ban_err(hub.ban_add(target, 9_000, false));
    assert!(matches!(err, BanUpdateError::Persist(_)), "{err:?}");
    assert!(hub.ban_list().1.is_empty(), "no change was applied");
    assert!(matches!(
        hub.ban_remove(target),
        Err(BanUpdateError::Persist(_))
    ));
    assert!(matches!(hub.ban_clear(), Err(BanUpdateError::Persist(_))));
    assert!(path.is_dir(), "the unreadable file was not replaced");
    assert!(
        !dir.path().join("banlist.json.new").exists(),
        "no write was attempted against it"
    );
    // A hub with no file wired still changes its in-memory list.
    let free = rbitcoin_net::PeerHub::new();
    free.set_mock_now(5_000);
    assert!(free.ban_add(target, 9_000, false).is_ok());
}

#[test]
fn dir_sync_failure_reports_unsynced_and_the_same_add_retries() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-dir-sync").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_add(target, 9_000, false));
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    // The change stands: the ban is in force and the file shows it.
    assert_eq!(hub.ban_list().1.len(), 1);
    assert!(
        std::fs::read_to_string(&path)
            .unwrap()
            .contains("203.0.113.0/24"),
        "the replaced file already carries the ban"
    );
    // Repeating the same add retries the sync instead of failing as a
    // duplicate; once it lands, the duplicate check is back.
    hub.ban_add(target, 9_000, false).unwrap();
    let err = ban_err(hub.ban_add(target, 9_000, false));
    assert!(matches!(err, BanUpdateError::AlreadyBanned(_)), "{err:?}");
    rbitcoin_store::io_handle::disarm_thread_writes();
}

#[test]
fn dir_sync_failure_on_clear_keeps_the_clear() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-dir-sync-clear").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    hub.ban_add(target, 9_000, false).unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_clear());
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    assert!(hub.ban_list().1.is_empty(), "the clear stands");
    assert!(
        std::fs::read_to_string(&path)
            .unwrap()
            .contains("\"banned_nets\":[]"),
        "the replaced file already shows the empty list"
    );
    // A repeated clear re-runs the write and repairs the sync.
    hub.ban_clear().unwrap();
    rbitcoin_store::io_handle::disarm_thread_writes();
}

#[test]
fn expiry_sweep_on_a_read_does_not_rewrite_the_file() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-read-sweep").unwrap();
    let path = dir.path().join("banlist.json");
    std::fs::write(
        &path,
        "{\"banned_nets\":[{\"version\":1,\"address\":\"203.0.113.0/24\",\"ban_created\":5000,\"banned_until\":6000,\"ban_duration\":1000,\"time_remaining\":1000,\"ban_reason\":\"manually added\"}]}",
    )
    .unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    hub.set_mock_now(7_000);
    assert!(!hub.ip_banned(ip(203, 0, 113, 7)), "the row has expired");
    assert!(
        std::fs::read_to_string(&path)
            .unwrap()
            .contains("203.0.113.0/24"),
        "the read left the file alone"
    );
    // The next change rewrites the file without the expired row.
    hub.ban_add(parse_ban_target("198.51.100.0/24").unwrap(), 9_000, false)
        .unwrap();
    let body = std::fs::read_to_string(&path).unwrap();
    assert!(body.contains("198.51.100.0/24"), "{body}");
    assert!(!body.contains("203.0.113.0/24"), "{body}");
}

#[test]
fn ban_check_reads_the_clock_under_the_lock() {
    let hub = std::sync::Arc::new(rbitcoin_net::PeerHub::new());
    hub.set_mock_now(1_000);
    hub.ban_add(parse_ban_target("203.0.113.7").unwrap(), 1_100, false)
        .unwrap();
    // Hold the ban lock and move the clock past the expiry while a
    // check waits: the check must judge by the time it reads after
    // acquiring the lock, not by a sample taken before waiting. The
    // check signals as it enters the call, and a short settle lets
    // it reach the lock before the clock moves.
    let guard = hub.bans.lock().unwrap();
    let waiting = hub.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let check = std::thread::spawn(move || {
        let _ = tx.send(());
        waiting.ip_banned(ip(203, 0, 113, 7))
    });
    rx.recv().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    hub.set_mock_now(1_200);
    drop(guard);
    assert!(
        !check.join().unwrap(),
        "the ban expired while the check waited on the lock"
    );
}

#[test]
fn publication_reads_the_clock_under_the_ban_lock() {
    let hub = std::sync::Arc::new(rbitcoin_net::PeerHub::new());
    hub.set_mock_now(1_000);
    let addr = SocketAddr::new(ip(203, 0, 113, 11), 8333);
    let net = rbitcoin_net::NetAddr::Ip(addr);
    let provisional =
        hub.register_connecting_net(addr, net, addr, false, PeerConnType::OutboundFullRelay);
    hub.ban_add(parse_ban_target("203.0.113.11").unwrap(), 1_100, false)
        .unwrap();
    // Hold the ban lock and move the clock past the expiry while
    // publication waits: it must judge by the time read after
    // acquiring the lock, not by a sample taken before waiting.
    let guard = hub.bans.lock().unwrap();
    let waiting = hub.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let publish = std::thread::spawn(move || {
        let _ = tx.send(());
        waiting.register_handshaken_net(
            &provisional,
            rbitcoin_net::peers::PeerEndpoint {
                addr,
                net,
                addrbind: rbitcoin_net::NetAddr::from_socket(addr),
            },
            &ver(),
            PeerConnType::OutboundFullRelay,
            std::sync::Arc::default(),
        )
    });
    rx.recv().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    hub.set_mock_now(1_200);
    drop(guard);
    assert!(
        publish.join().unwrap().is_some(),
        "the ban expired while publication waited on the lock"
    );
}

#[test]
fn a_successful_reload_clears_the_load_failure() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-reload").unwrap();
    let bad = dir.path().join("banlist.json");
    std::fs::create_dir(&bad).unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(bad);
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    assert!(matches!(
        hub.ban_add(target, 9_000, false),
        Err(BanUpdateError::Persist(_))
    ));
    hub.set_ban_file(dir.path().join("banlist2.json"));
    hub.ban_add(target, 9_000, false).unwrap();
    assert_eq!(hub.ban_list().1.len(), 1, "the reload unblocked changes");
}

#[test]
fn a_bare_host_add_retries_a_pending_sync_through_the_coverage_check() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-dir-sync-host").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let target = parse_ban_target("203.0.113.7").unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_add(target, 9_000, true));
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    // The ban's own row covers the bare host: the coverage check must
    // not refuse the retry as a duplicate.
    hub.ban_add(target, 9_000, true).unwrap();
    let err = ban_err(hub.ban_add(target, 9_000, true));
    assert!(matches!(err, BanUpdateError::AlreadyBanned(_)), "{err:?}");
    rbitcoin_store::io_handle::disarm_thread_writes();
}

#[test]
fn a_repeated_remove_repairs_a_pending_sync_and_reports_it() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-dir-sync-remove").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    hub.ban_add(target, 9_000, false).unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_remove(target));
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    assert!(hub.ban_list().1.is_empty(), "the removal stands");
    // A different missing target is not this remove's retry: the
    // pending sync names the removed target only, and asking about
    // another target neither repairs it nor reports a repair.
    let other = parse_ban_target("198.51.100.0/24").unwrap();
    assert!(matches!(
        hub.ban_remove(other).unwrap(),
        rbitcoin_net::ban::RemovedBan::NotBanned
    ));
    assert!(matches!(
        hub.ban_remove(target).unwrap(),
        rbitcoin_net::ban::RemovedBan::RepairedSync
    ));
    assert!(matches!(
        hub.ban_remove(target).unwrap(),
        rbitcoin_net::ban::RemovedBan::NotBanned
    ));
    rbitcoin_store::io_handle::disarm_thread_writes();
}

#[test]
fn an_expired_add_whose_sync_is_pending_is_not_a_remove_repair() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-dir-sync-expired").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_add(target, 9_000, false));
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    // The ban expires while its add's directory sync is still
    // pending. Removing it now names no live ban: the pending change
    // was the add, not a remove, so this is "not banned", not a
    // repaired sync.
    hub.set_mock_now(9_500);
    assert!(matches!(
        hub.ban_remove(target).unwrap(),
        rbitcoin_net::ban::RemovedBan::NotBanned
    ));
    rbitcoin_store::io_handle::disarm_thread_writes();
}

#[test]
fn inbound_endpoint_banned_reads_the_net_identity_not_the_placeholder() {
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    let dest = [9u8; 32];
    let i2p_net = rbitcoin_net::NetAddr::I2p { dest, port: 8333 };
    // A native I2P inbound endpoint: the identity is in `net`, the
    // address is the unspecified placeholder.
    let endpoint = |net| rbitcoin_net::peers::PeerEndpoint {
        addr: "0.0.0.0:0".parse().unwrap(),
        net,
        addrbind: rbitcoin_net::NetAddr::from_socket("127.0.0.1:8333".parse().unwrap()),
    };
    assert!(!hub.inbound_endpoint_banned(&endpoint(i2p_net)));
    // A ban covering 0.0.0.0 does not refuse the I2P peer through
    // the placeholder.
    hub.ban_add(parse_ban_target("0.0.0.0/8").unwrap(), 9_000, false)
        .unwrap();
    assert!(!hub.inbound_endpoint_banned(&endpoint(i2p_net)));
    // Banning the I2P destination itself refuses it at admission.
    let i2p = format!(
        "{}{}",
        rbitcoin_net::netaddr::encode_i2p_name(&dest),
        rbitcoin_net::netaddr::I2P_SUFFIX
    );
    hub.ban_add(parse_ban_target(&i2p).unwrap(), 9_000, false)
        .unwrap();
    assert!(hub.inbound_endpoint_banned(&endpoint(i2p_net)));
    // A clearnet endpoint is still refused by its address.
    let v4: std::net::SocketAddr = "203.0.113.9:8333".parse().unwrap();
    hub.ban_add(parse_ban_target("203.0.113.9").unwrap(), 9_000, false)
        .unwrap();
    assert!(
        hub.inbound_endpoint_banned(&rbitcoin_net::peers::PeerEndpoint {
            addr: v4,
            net: rbitcoin_net::NetAddr::from_socket(v4),
            addrbind: rbitcoin_net::NetAddr::from_socket("127.0.0.1:8333".parse().unwrap()),
        })
    );
}

#[test]
fn a_pending_add_does_not_turn_an_unrelated_remove_into_a_repair() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-dir-sync-cross").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let pending = parse_ban_target("203.0.113.0/24").unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_add(pending, 9_000, false));
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    rbitcoin_store::io_handle::disarm_thread_writes();
    // The pending sync belongs to the add: removing a target that
    // was never banned is "not banned", not a repair.
    let never = parse_ban_target("198.51.100.0/24").unwrap();
    assert!(matches!(
        hub.ban_remove(never).unwrap(),
        rbitcoin_net::ban::RemovedBan::NotBanned
    ));
    // And the add's own retry still repairs it afterwards.
    hub.ban_add(pending, 9_500, false).unwrap();
}

#[test]
fn a_successful_reload_clears_the_pending_retry() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-reload-retry").unwrap();
    let path = dir.path().join("banlist.json");
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path.clone());
    let target = parse_ban_target("203.0.113.0/24").unwrap();
    rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
    let err = ban_err(hub.ban_add(target, 9_000, false));
    assert!(matches!(err, BanUpdateError::Unsynced(_)), "{err:?}");
    rbitcoin_store::io_handle::disarm_thread_writes();
    // The reload replaces the list from the file (the rename had
    // landed, so the row is there): the retry state belonged to the
    // old wiring, and the add is a plain duplicate now.
    hub.set_ban_file(path);
    let err = ban_err(hub.ban_add(target, 9_500, false));
    assert!(matches!(err, BanUpdateError::AlreadyBanned(_)), "{err:?}");
}

#[test]
fn a_relative_ban_is_measured_under_the_ban_lock() {
    let hub = std::sync::Arc::new(rbitcoin_net::PeerHub::new());
    hub.set_mock_now(1_000);
    // Hold the ban lock and move the clock while a relative add
    // waits: its start is the time read after acquiring the lock.
    let guard = hub.bans.lock().unwrap();
    let waiting = hub.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let target = parse_ban_target("203.0.113.21").unwrap();
    let add = std::thread::spawn(move || {
        let _ = tx.send(());
        waiting.ban_add_relative(target, 100, true)
    });
    rx.recv().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    hub.set_mock_now(2_000);
    drop(guard);
    let entry = add.join().unwrap().unwrap();
    assert_eq!(entry.created, 2_000);
    assert_eq!(entry.banned_until, 2_100);
}

#[test]
fn ban_file_rows_dedupe_to_one_row_per_target() {
    let dir = rbitcoin_query::testutil::TempDir::labeled("ban-file-dup").unwrap();
    let path = dir.path().join("banlist.json");
    std::fs::write(
        &path,
        r#"{"banned_nets":[
            {"address":"192.0.2.1/32","ban_created":10,"banned_until":8000},
            {"address":"::ffff:192.0.2.1/128","ban_created":20,"banned_until":9000}
        ]}"#,
    )
    .unwrap();
    let hub = rbitcoin_net::PeerHub::new();
    hub.set_mock_now(5_000);
    hub.set_ban_file(path);
    let rows = hub.ban_list().1;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].banned_until, 9_000, "the latest expiry is kept");
    let target = parse_ban_target("192.0.2.1").unwrap();
    assert!(matches!(
        hub.ban_remove(target).unwrap(),
        rbitcoin_net::ban::RemovedBan::Removed(_)
    ));
    assert!(hub.ban_list().1.is_empty(), "one removal clears the target");
}
