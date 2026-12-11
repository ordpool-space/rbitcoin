mod history_filter_tests;
mod merge_range;
mod page_walk;

use rbitcoin_query::testutil::sh_join_slot_over_16mib;

/// Esplora last-bulk cap is 16 MiB. The fixture is one out over that cap.
/// `/` vs `*` and `-` vs `+` on the spender count miss it.
#[test]
fn sh_join_slot_over_16mib_packed_bytes() {
    let slot = sh_join_slot_over_16mib();
    assert_eq!(slot.packed_bytes(), 16 * 1024 * 1024 + 8);
}
