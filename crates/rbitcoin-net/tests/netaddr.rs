use bitcoin::p2p::address::{AddrV2, AddrV2Message};
use rbitcoin_net::netaddr::*;
use rbitcoin_net::sha3_256::sha3_256;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[test]
fn sha3_256_matches_fips_and_tor_v3_checksum() {
    assert_eq!(
        sha3_256(b""),
        [
            0xa7, 0xff, 0xc6, 0xf8, 0xbf, 0x1e, 0xd7, 0x66, 0x51, 0xc1, 0x47, 0x56, 0xa0, 0x61,
            0xd6, 0x62, 0xf5, 0x80, 0xff, 0x4d, 0xe4, 0x3b, 0x49, 0xfa, 0x82, 0xd8, 0x0a, 0x4b,
            0x80, 0xf8, 0x43, 0x4a,
        ]
    );
    assert_eq!(
        sha3_256(b"abc"),
        [
            0x3a, 0x98, 0x5d, 0xa7, 0x4f, 0xe2, 0x25, 0xb2, 0x04, 0x5c, 0x17, 0x2d, 0x6b, 0xd3,
            0x90, 0xbd, 0x85, 0x5f, 0x08, 0x6e, 0x3e, 0x9d, 0x52, 0x5b, 0x46, 0xbf, 0xe2, 0x45,
            0x11, 0x43, 0x15, 0x32,
        ]
    );
    // Two rate blocks (136 bytes) plus a short tail, so padding is not the
    // single-block path the onion checksum uses.
    assert_eq!(
        sha3_256(&[b'a'; 200]),
        [
            0xcc, 0xe3, 0x44, 0x85, 0xba, 0xf2, 0xbf, 0x2a, 0xca, 0x99, 0xb9, 0x48, 0x33, 0x89,
            0x2a, 0x4f, 0x52, 0x89, 0x6d, 0x3d, 0x15, 0x3f, 0x7b, 0x84, 0x0c, 0xc4, 0xf9, 0xfe,
            0x69, 0x5f, 0x13, 0x87,
        ]
    );
    let pk = [
        0x79, 0xbc, 0xc6, 0x25, 0x18, 0x4b, 0x05, 0x19, 0x49, 0x75, 0xc2, 0x8b, 0x66, 0xb6, 0x6b,
        0x04, 0x69, 0xf7, 0xf6, 0x55, 0x6f, 0xb1, 0xac, 0x31, 0x89, 0xa7, 0x9b, 0x40, 0xdd, 0xa3,
        0x2f, 0x1f,
    ];
    assert_eq!(onion_checksum(&pk), [0x21, 0x47]);
}

#[test]
fn netaddr_onion_parse_roundtrip() {
    let s = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333";
    let a: NetAddr = s.parse().expect("valid v3 onion");
    assert_eq!(a.to_string(), s);
    assert_eq!(a, s.parse().unwrap());
    match a {
        NetAddr::Onion { pk, port } => {
            assert_eq!(
                pk,
                [
                    0x79, 0xbc, 0xc6, 0x25, 0x18, 0x4b, 0x05, 0x19, 0x49, 0x75, 0xc2, 0x8b, 0x66,
                    0xb6, 0x6b, 0x04, 0x69, 0xf7, 0xf6, 0x55, 0x6f, 0xb1, 0xac, 0x31, 0x89, 0xa7,
                    0x9b, 0x40, 0xdd, 0xa3, 0x2f, 0x1f,
                ]
            );
            assert_eq!(port, 8333);
        }
        NetAddr::Ip(_) | NetAddr::I2p { .. } | NetAddr::Cjdns { .. } | NetAddr::Name { .. } => {
            panic!("expected onion")
        }
    }
    assert!(
        "qg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333"
            .parse::<NetAddr>()
            .is_err()
    );
    assert!(
        "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscry.onion:8333"
            .parse::<NetAddr>()
            .is_err()
    );
    assert!("short.onion:8333".parse::<NetAddr>().is_err());
    assert!("not-an-addr".parse::<NetAddr>().is_err());
    let upper = s.to_ascii_uppercase();
    assert_eq!(upper.parse::<NetAddr>().unwrap(), a, "{upper}");
    assert_eq!(strip_onion_suffix(".onion"), Some(""));
    assert_eq!(strip_onion_suffix("ab.onion"), Some("ab"));
    assert!(b32_decode("aaaaaaaa").is_none());
}

#[test]
fn netaddr_ip_parse_roundtrip() {
    let s = "1.2.3.4:8333";
    let a: NetAddr = s.parse().expect("ipv4");
    assert_eq!(
        a,
        NetAddr::Ip(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 8333))
    );
    assert_eq!(a.to_string(), s);
}

#[test]
fn netaddr_i2p_addrv2_roundtrip() {
    let dest = [0x11u8; 32];
    let msg = AddrV2Message {
        time: 1,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        addr: AddrV2::I2p(dest),
        port: 8333,
    };
    let a = NetAddr::from_addrv2(&msg).expect("i2p addrv2");
    assert_eq!(a, NetAddr::I2p { dest, port: 8333 });
    assert_eq!(a.to_addrv2(), AddrV2::I2p(dest));
    let s = a.to_string();
    assert!(s.ends_with(".b32.i2p:8333"), "{s}");
    assert_eq!(s.parse::<NetAddr>().unwrap(), a);
    assert_eq!(a.network_label(), "i2p");
    assert_eq!(a.port(), 8333);
    assert!(a.socket_addr().is_none());
    let zeros = NetAddr::I2p {
        dest: [0u8; 32],
        port: 1,
    };
    assert_eq!(
        zeros.to_string(),
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.b32.i2p:1"
    );
    assert!("short.b32.i2p:1".parse::<NetAddr>().is_err());
    let upper = zeros.to_string().to_ascii_uppercase();
    assert_eq!(upper.parse::<NetAddr>().unwrap(), zeros, "{upper}");
}

/// Core SAM 3.1 advertises I2P with port 0. Other networks still reject port 0.
#[test]
fn netaddr_i2p_port_zero_is_core_sam() {
    let dest = [0x11u8; 32];
    let msg = AddrV2Message {
        time: 1,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        addr: AddrV2::I2p(dest),
        port: 0,
    };
    let a = NetAddr::from_addrv2(&msg).expect("core i2p port 0");
    assert_eq!(a, NetAddr::I2p { dest, port: 0 });
    assert_eq!(a.port(), 0);
    let s = a.to_string();
    assert!(s.ends_with(".b32.i2p:0"), "{s}");
    assert_eq!(s.parse::<NetAddr>().unwrap(), a);
    let onion = AddrV2Message {
        time: 1,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        addr: AddrV2::TorV3([0x22; 32]),
        port: 0,
    };
    assert!(NetAddr::from_addrv2(&onion).is_none());
}

#[test]
fn netaddr_cjdns_addrv2_roundtrip() {
    let ip = Ipv6Addr::new(0xfc00, 1, 2, 3, 4, 5, 6, 7);
    let msg = AddrV2Message {
        time: 1,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        addr: AddrV2::Cjdns(ip),
        port: 8333,
    };
    let a = NetAddr::from_addrv2(&msg).expect("cjdns addrv2");
    assert_eq!(a, NetAddr::Cjdns { ip, port: 8333 });
    assert_eq!(a.to_addrv2(), AddrV2::Cjdns(ip));
    assert_eq!(a.network_label(), "cjdns");
    assert_eq!(a.port(), 8333);
    assert_eq!(a.socket_addr(), Some(SocketAddr::from((ip, 8333))));
    let parsed: NetAddr = a.to_string().parse().unwrap();
    assert_eq!(parsed, a);
    assert_eq!(OnlyNet::of(a), OnlyNet::Cjdns);
}

#[test]
fn cjdns_rejects_global_unicast() {
    let ip = Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1);
    let msg = AddrV2Message {
        time: 1,
        services: bitcoin::p2p::ServiceFlags::NETWORK,
        addr: AddrV2::Cjdns(ip),
        port: 8333,
    };
    assert!(NetAddr::from_addrv2(&msg).is_none());
}

#[test]
fn clearnet_bogon_conjunctions_stay_tight() {
    let v6 = |s: &str| IpAddr::V6(s.parse().unwrap());
    let v4 = |a, b, c, d| IpAddr::V4(Ipv4Addr::new(a, b, c, d));
    for ip in [
        v6("2001:db8::1"),
        v6("3fff::1"),
        v6("2001:2::1"),
        v6("100::1"),
        v6("64:ff9b:1::"),
        v6("::ffff:0:0:0"),
        v6("::1"),
        v6("fe80::1"),
        v6("fd00::1"),
        v6("ff02::1"),
        v4(255, 255, 255, 255),
        v4(224, 0, 0, 1),
        v4(240, 0, 0, 1),
        v4(169, 254, 1, 1),
        v4(198, 18, 0, 1),
        v4(198, 19, 255, 255),
    ] {
        assert!(clearnet_unroutable(ip), "{ip} is a clearnet bogon");
    }
    for ip in [
        v6("0000:00b8::"),
        v6("3f00::"),
        v6("00ff:ff9b:0001:0100::"),
        v6("0064:009b:0001:0100::"),
        v6("100:100::ffff:0:0"),
        v6("100:1::ffff:0:0:0"),
        v6("100:0:0:100:ff::"),
        v4(1, 2, 3, 4),
        v4(198, 17, 0, 1),
        v4(198, 20, 0, 1),
        v4(199, 18, 0, 1),
        v6("2001:4860:4860::8888"),
    ] {
        assert!(!clearnet_unroutable(ip), "{ip} stays routable");
    }
}

#[test]
fn name_key_is_per_host_and_port_and_never_enters_the_book() {
    let a = NetAddr::name("Peer.Example", 8333).unwrap();
    assert_eq!(a, NetAddr::name("peer.example", 8333).unwrap());
    assert_ne!(a, NetAddr::name("peer.example", 8334).unwrap());
    assert_ne!(a, NetAddr::name("other.example", 8333).unwrap());
    assert_eq!(a.to_string(), "peer.example:8333");
    let mut book = rbitcoin_net::seeds::AddrMan::new();
    book.add_addr(a);
    assert!(
        book.is_empty(),
        "a name is dialed, never gossiped or booked"
    );
}

/// An accepted address is canonicalized for the IPv4 key without rewriting a
/// real IPv6 address: flow info and zone stay on the kernel address.
#[test]
fn canonical_bind_unmaps_v4_in_v6_and_keeps_ipv6_scope() {
    use std::net::SocketAddrV6;
    let v6 = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 8333, 7, 9));
    assert_eq!(rbitcoin_net::peers::canonical_bind(v6), v6);
    let mapped = SocketAddr::V6(SocketAddrV6::new(
        "::ffff:127.0.0.1".parse().unwrap(),
        18444,
        0,
        0,
    ));
    assert_eq!(
        rbitcoin_net::peers::canonical_bind(mapped),
        "127.0.0.1:18444".parse().unwrap()
    );
}
