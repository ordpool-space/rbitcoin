use rbitcoin_net::source::source_group;
use rbitcoin_net::SourceShare;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex};

fn v4(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(a, b, c, d))
}

fn v6(s: &str) -> IpAddr {
    IpAddr::V6(s.parse::<Ipv6Addr>().unwrap())
}

#[test]
fn source_group_splits_v4_per_address_and_v6_per_64() {
    assert_eq!(source_group(v4(1, 2, 3, 4)), source_group(v4(1, 2, 3, 4)));
    assert_ne!(source_group(v4(1, 2, 3, 4)), source_group(v4(1, 2, 3, 5)));
    assert_eq!(
        source_group(v6("2001:db8:1:2::1")),
        source_group(v6("2001:db8:1:2:ffff::9"))
    );
    assert_ne!(
        source_group(v6("2001:db8:1:2::1")),
        source_group(v6("2001:db8:1:3::1"))
    );
    assert_eq!(
        source_group(v6("::ffff:1.2.3.4")),
        source_group(v4(1, 2, 3, 4))
    );
}

#[test]
fn source_share_caps_one_key_and_returns_slots_on_drop() {
    let counts = Arc::new(Mutex::new(HashMap::new()));
    let a = v4(10, 0, 0, 1);
    let b = v4(10, 0, 0, 2);
    let a1 = SourceShare::take(&counts, a, 2).expect("first");
    let a2 = SourceShare::take(&counts, a, 2).expect("second");
    assert!(SourceShare::take(&counts, a, 2).is_none());
    let b1 = SourceShare::take(&counts, b, 2).expect("another key is unaffected");
    drop(a1);
    let a3 = SourceShare::take(&counts, a, 2).expect("a dropped share returns its slot");
    drop(a2);
    drop(a3);
    drop(b1);
    assert!(counts.lock().unwrap().is_empty());
}

#[test]
fn source_share_keys_v6_by_64() {
    let counts = Arc::new(Mutex::new(HashMap::new()));
    let one = SourceShare::take(&counts, v6("2001:db8:1:2::1"), 1).unwrap();
    assert!(SourceShare::take(&counts, v6("2001:db8:1:2::9"), 1).is_none());
    drop(one);
    assert!(SourceShare::take(&counts, v6("2001:db8:1:2::9"), 1).is_some());
}
