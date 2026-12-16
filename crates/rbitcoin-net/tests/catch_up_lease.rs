//! While catch-up holds the chain, only the IBD engine connects blocks.

use bitcoin::Block;
use rbitcoin_net::chain::{tiny_regtest_hub_labeled, AcceptOutcome, ChainHub};
use rbitcoin_net::error::NetError;

fn child(hub: &ChainHub, height: u32) -> Block {
    let tip = hub.tip_header().expect("tip header");
    rbitcoin_consensus::mine_empty_regtest(tip.block_hash(), tip.time + 1, height)
}

#[test]
fn catch_up_lease_refuses_tip_connects_until_dropped() {
    let (_dir, hub) = tiny_regtest_hub_labeled("lease-refuse");
    let lease = hub.begin_catch_up();
    // IBD connects genesis itself after taking the lease.
    hub.ensure_genesis().unwrap();
    let b1 = child(&hub, 1);

    let refused = |r: Result<AcceptOutcome, NetError>| {
        assert!(
            matches!(r, Err(NetError::CatchUpOwnsChain)),
            "catch-up owns the chain: {r:?}"
        );
    };
    refused(hub.accept_block(b1.clone()));
    refused(hub.accept_received_block(b1.clone()));
    refused(hub.accept_branch(&[std::sync::Arc::new(b1.clone())]));
    assert_eq!(hub.tip_height(), Some(0));

    drop(lease);
    assert!(matches!(
        hub.accept_block(b1),
        Ok(AcceptOutcome::Accepted { height: 1 })
    ));
}

#[test]
fn catch_up_lease_keeps_the_engine_rewind() {
    let (_dir, hub) = tiny_regtest_hub_labeled("lease-rewind");
    hub.ensure_genesis().unwrap();
    let b1 = child(&hub, 1);
    let b1_hash = b1.block_hash();
    hub.accept_block(b1).unwrap();

    let _lease = hub.begin_catch_up();
    assert!(hub.try_rewind_to_height_at(0, (1, b1_hash)).unwrap());
    assert_eq!(hub.tip_height(), Some(0));
}

fn block_getdata(rx: &mut rbitcoin_net::send_queue::PeerOutRx) -> Vec<bitcoin::BlockHash> {
    use bitcoin::p2p::message::NetworkMessage;
    use bitcoin::p2p::message_blockdata::Inventory;
    let mut out = Vec::new();
    while let Ok(item) = rx.try_recv() {
        if let NetworkMessage::GetData(inv) = item.expect_msg() {
            out.extend(inv.into_iter().filter_map(|i| match i {
                Inventory::Block(h) | Inventory::WitnessBlock(h) | Inventory::CompactBlock(h) => {
                    Some(h)
                }
                _ => None,
            }));
        }
    }
    out
}

/// Headers a follow session hears during catch-up ask no bodies: the IBD
/// engine fetches them, and a tip connect would be refused anyway.
#[tokio::test]
async fn follow_session_asks_no_bodies_while_catch_up_owns_the_chain() {
    use rbitcoin_net::peer::{on_headers, PeerFollowState};
    let (_src_dir, src) = tiny_regtest_hub_labeled("lease-getdata-src");
    src.ensure_genesis().unwrap();
    let mut headers = Vec::new();
    for h in 1..=3 {
        let b = child(&src, h);
        headers.push(b.header);
        src.accept_block(b).unwrap();
    }
    let (_dir, hub) = tiny_regtest_hub_labeled("lease-getdata");
    hub.ensure_genesis().unwrap();
    let (out_tx, mut out_rx) = rbitcoin_net::send_queue::peer_out_channel();

    let lease = hub.begin_catch_up();
    let mut follow = PeerFollowState::new();
    on_headers(&hub, &out_tx, &mut follow, None, &headers)
        .await
        .unwrap();
    assert_eq!(block_getdata(&mut out_rx), Vec::new());
    assert!(follow.requested_blocks.is_empty());
    assert!(
        headers
            .iter()
            .all(|h| hub.claim_block_ask(&h.block_hash()).is_some()),
        "no claim is left held"
    );
    drop(lease);

    let mut follow = PeerFollowState::new();
    on_headers(&hub, &out_tx, &mut follow, None, &headers)
        .await
        .unwrap();
    assert_eq!(
        block_getdata(&mut out_rx),
        headers.iter().map(|h| h.block_hash()).collect::<Vec<_>>()
    );
}

async fn start_node(label: &str) -> (rbitcoin_query::testutil::TempDir, rbitcoin_net::P2PNode) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let node = rbitcoin_net::P2PNode::start(
        "127.0.0.1:0".parse().unwrap(),
        q,
        rbitcoin_consensus::ChainParams::regtest(),
        rbitcoin_consensus::Milestone::NONE,
        rbitcoin_net::REDIAL_INTERVAL_TEST,
    )
    .await
    .expect("listen");
    (dir, node)
}

/// The remembered `--connect` redial opens no session while catch-up owns
/// the chain (#2490: a second session to the IBD peer, then a tip-follow
/// sync beside the engine). It dials once the lease drops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_redial_waits_for_catch_up() {
    use std::time::{Duration, Instant};
    let (_seed_dir, seed) = start_node("lease-redial-seed").await;
    let (_dir, node) = start_node("lease-redial").await;
    let lease = node.hub.begin_catch_up();
    let port = seed.local_addr.port();
    node.peers
        .set_connect_hosts(vec![format!("localhost:{port}")], port);

    tokio::time::sleep(rbitcoin_net::REDIAL_INTERVAL_TEST * 6).await;
    assert!(
        node.peers.snapshot().is_empty(),
        "no redial while catch-up owns the chain"
    );

    drop(lease);
    let deadline = Instant::now() + Duration::from_secs(10);
    while node.peers.snapshot().is_empty() {
        assert!(Instant::now() < deadline, "redial after catch-up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    node.shutdown().await;
    seed.shutdown().await;
}

/// A peer body refused while catch-up owns the chain is not a verdict: it
/// stays held and servable, and connects from the hold once the lease drops.
#[tokio::test]
async fn peer_body_refused_during_catch_up_is_kept() {
    let (_dir, hub) = tiny_regtest_hub_labeled("lease-peer-body");
    hub.ensure_genesis().unwrap();
    let b1 = child(&hub, 1);
    let hash = b1.block_hash();

    let lease = hub.begin_catch_up();
    // High-bandwidth compact relay stages the body before the accept.
    hub.cache.stage_servable(b1.clone());
    let r = rbitcoin_net::peer::accept_received_from_peer(&hub, b1, None).await;
    assert!(matches!(r, Err(NetError::CatchUpOwnsChain)), "{r:?}");
    assert!(hub.cache.has_servable(&hash), "staged body kept");
    assert!(hub.held_body(&hash).is_some(), "parked body kept");
    drop(lease);

    assert!(matches!(
        rbitcoin_net::tip_accept::run_on_tip_accept(|| hub.try_apply_held(None)),
        Ok(Some(AcceptOutcome::Accepted { height: 1 }))
    ));
}
