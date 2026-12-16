use rbitcoin_sv2::session::{constraints_rebuild_at, Retained, Templates};
use rbitcoin_sv2::template::Template;
use rbitcoin_sv2::CONSTRAINTS_COOLDOWN;
use std::time::Duration;
use tokio::time::Instant;

#[test]
fn constraints_rebuild_at_uses_the_cooldown() {
    let built_at = Instant::now();
    let soon = built_at + CONSTRAINTS_COOLDOWN - Duration::from_millis(1);
    assert_eq!(
        constraints_rebuild_at(built_at, soon, CONSTRAINTS_COOLDOWN),
        Some(built_at + CONSTRAINTS_COOLDOWN)
    );
    let due = built_at + CONSTRAINTS_COOLDOWN;
    assert_eq!(
        constraints_rebuild_at(built_at, due, CONSTRAINTS_COOLDOWN),
        None
    );
}

#[test]
fn tip_event_rebuilds_a_template_built_before_it() {
    let (old, new) = ([1; 32], [2; 32]);
    let mut t = Templates::default();
    assert!(t.on_tip(old), "first tip");
    t.current_prev = Some(old);
    assert!(!t.on_tip(old), "repeat event with no build since");
    // A build between the store tip move and its event (constraints, or
    // the previous event's rebuild) already sits on the new prev hash.
    t.current_prev = Some(new);
    t.built_since_tip = true;
    assert!(t.on_tip(new), "template may hold the block's confirmed txs");
    assert!(!t.on_tip(new), "no build since the event");
    // A failed reorg disconnects `new` without an event, then its rollback
    // reconnects `new`; a build in that window precedes the second event.
    t.built_since_tip = true;
    assert!(t.on_tip(new), "reconnect of the same hash after a build");
}

fn blank_template() -> Template {
    Template {
        version: 2,
        coinbase_prefix: Vec::new(),
        coinbase_sequence: 0,
        coinbase_locktime: 0,
        value_remaining: 0,
        coinbase_outputs: Vec::new(),
        merkle_path: Vec::new(),
        prev_hash: [0; 32],
        header_timestamp: 0,
        n_bits: 0,
        target: [0; 32],
        txs: Vec::new(),
    }
}

fn retained(id: u64, retire_at: Option<Instant>) -> Retained {
    let now = Instant::now();
    Retained {
        id,
        t: blank_template(),
        prev_sent: (0, now),
        retire_at,
        data_replies: 0,
    }
}

/// A deadline equal to `now` is already due. A later deadline stays.
/// `>=` would keep the equal deadline. `==` would drop the later one.
#[test]
fn retire_pin_drops_a_deadline_equal_to_now() {
    let now = Instant::now();
    let mut t = Templates::default();
    t.retained.push_back(retained(1, None));
    t.retained.push_back(retained(2, Some(now)));
    t.retained
        .push_back(retained(3, Some(now + Duration::from_secs(1))));
    t.retire(now);
    let ids: Vec<u64> = t.retained.iter().map(|r| r.id).collect();
    assert_eq!(ids, vec![1, 3]);
}
