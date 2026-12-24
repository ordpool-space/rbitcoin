fn relay_peer(
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    ip: [u8; 4],
    conn: rbitcoin_net::peers::PeerConnType,
) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
    peer_with_relay(peers, ip, conn, true)
}

/// A peer whose `version.relay` is `relay`.
fn peer_with_relay(
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    ip: [u8; 4],
    conn: rbitcoin_net::peers::PeerConnType,
    relay: bool,
) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip)), 18444);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&addr, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay,
    };
    let inbound = conn == rbitcoin_net::peers::PeerConnType::Inbound;
    peers.register(addr, addr, &ver, inbound, conn)
}

fn writer_of(sess: &rbitcoin_net::peers::LivePeer) -> PeerOutRx {
    let (_, rx) = sess.open_out();
    rx
}

fn spend_coinbase(hub: &rbitcoin_net::chain::ChainHub, height: u32) -> bitcoin::Transaction {
    
    
    
    let cb = hub
        .query
        .reconstruct_block_at_height(Height(height))
        .unwrap()
        .txdata[0]
        .compute_txid();
    rbitcoin_consensus::testutil::tx_v2(vec![rbitcoin_consensus::testutil::tx_in_rbf(cb, 0 )], vec![rbitcoin_consensus::testutil::tx_out(49_9999_0000, op_true())])
}

fn orphan_of(parents: &[bitcoin::OutPoint]) -> bitcoin::Transaction {
    
    
    
    rbitcoin_consensus::testutil::tx_v2(parents
            .iter()
            .map(|op| rbitcoin_consensus::testutil::tx_in_out_rbf(*op))
            .collect(), vec![rbitcoin_consensus::testutil::tx_out(1000, op_true())])
}

/// Txids INV'd to a peer that never sent `wtxidrelay` (BIP339: `MSG_TX`).
fn tx_invs(rx: &mut PeerOutRx) -> Vec<bitcoin::Txid> {
    let mut out = Vec::new();
    for msg in take_msgs(rx) {
        match msg {
            NetworkMessage::Inv(v) => {
                for i in v {
                    match i {
                        Inventory::Transaction(t) => out.push(t),
                        other => panic!("expected MSG_TX inv, got {other:?}"),
                    }
                }
            }
            other => panic!("expected tx INV, got {other:?}"),
        }
    }
    out
}

fn getdata_txs(rx: &mut PeerOutRx) -> Vec<Inventory> {
    take_msgs(rx)
        .into_iter()
        .filter_map(|m| match m {
            NetworkMessage::GetData(v) => Some(v),
            _ => None,
        })
        .flatten()
        .collect()
}

fn set_relay_clock(hub: &rbitcoin_net::chain::ChainHub, peers: &rbitcoin_net::peers::PeerHub, now: u64) {
    peers.set_mock_now(now);
    hub.mempool().unwrap().note_mock_now(now);
}

fn wtx_getdata(tx: &bitcoin::Transaction) -> NetworkMessage {
    NetworkMessage::GetData(vec![Inventory::WTx(tx.compute_wtxid())])
}

/// Relay off: a peer without the relay permission that sends a tx or a
/// wtx inv is disconnected (`p2p_blocksonly`).
async fn blocksonly_p2p_tx_disconnects(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
) {
    let sess = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    let (out_tx, _rx) = peer_out_channel();
    let tx = orphan_of(&[bitcoin::OutPoint::null()]);
    let mut follow = PeerFollowState::new();
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), NetworkMessage::Tx(tx)).await;
    assert!(
        follow.ban_score >= BAN_SCORE_THRESHOLD,
        "blocksonly tx must disconnect, ban={}",
        follow.ban_score
    );

    let mut follow = PeerFollowState::new();
    let inv = NetworkMessage::Inv(vec![Inventory::WTx(bitcoin::Wtxid::from_byte_array(
        [0x34; 32],
    ))]);
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), inv).await;
    assert!(
        follow.ban_score >= BAN_SCORE_THRESHOLD,
        "blocksonly wtx inv must disconnect, ban={}",
        follow.ban_score
    );
    peers.unregister(sess.id);
}

/// Relay off: an RPC sendraw is announced only once it is unbroadcast.
/// Then a peer with a writer gets the INV at once, an inbound peer on its
/// next tick, a block-relay peer never, and the announced wtx serves.
async fn blocksonly_sendraw_invs_inbound(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    tx: &bitcoin::Transaction,
) {
    let mp = hub.mempool().unwrap();
    let mut ann_rx = mp.subscribe_announces();
    mp.admit(tx).expect("sendraw accept");
    assert_eq!(
        ann_rx.try_recv().expect("accept publishes announce").txid,
        tx.compute_txid()
    );
    assert!(
        !mp.is_unbroadcast(&tx.compute_txid()),
        "unbroadcast is noted only after accept_tx returns (sendraw)"
    );
    mp.note_unbroadcast(tx.compute_txid());

    let first = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    let mut first_rx = writer_of(&first);
    flush_tx_invs(hub, peers.as_ref());
    assert_eq!(
        tx_invs(&mut first_rx),
        vec![tx.compute_txid()],
        "unbroadcast INV without clock_due"
    );

    let inbound = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    let block_relay = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::BlockRelay);
    let (out_tx, mut out_rx) = peer_out_channel();
    queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &out_tx);
    assert_eq!(tx_invs(&mut out_rx), vec![tx.compute_txid()]);
    queue_due_tx_invs(hub, block_relay.as_ref(), &CappedSet::new(), &out_tx);
    assert!(
        out_rx.try_recv().is_err(),
        "block-relay-only must not get tx INV"
    );

    let mut follow = PeerFollowState::new();
    follow.wtxid_relay = true;
    push(hub, &out_tx, &mut follow, Some(inbound.as_ref()), wtx_getdata(tx)).await;
    match take_msgs(&mut out_rx).as_slice() {
        [NetworkMessage::Tx(got)] => assert_eq!(got.compute_wtxid(), tx.compute_wtxid()),
        other => panic!("getdata must serve tx, got {other:?}"),
    }
    let mut follow = PeerFollowState::new();
    follow.wtxid_relay = true;
    push(hub, &out_tx, &mut follow, Some(block_relay.as_ref()), wtx_getdata(tx)).await;
    push(
        hub,
        &out_tx,
        &mut follow,
        Some(block_relay.as_ref()),
        NetworkMessage::GetData(vec![Inventory::WitnessTransaction(bitcoin::Txid::from_byte_array(
            [4; 32],
        ))]),
    )
    .await;
    assert!(
        take_msgs(&mut out_rx).is_empty(),
        "block-relay getdata: a block-relay-only peer gets neither the tx nor notfound"
    );
    for s in [first, inbound, block_relay] {
        peers.unregister(s.id);
    }
}

/// Relay off: a `relay` whitelisted peer's tx is accepted, not punished,
/// and INV'd to the other inbound peer (`p2p_blocksonly.py:74`).
async fn blocksonly_relay_perm_tx_invs_other_inbound(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    tx: &bitcoin::Transaction,
) {
    let mut table = rbitcoin_net::net_permissions::NetPermTable::default();
    table
        .whitelist
        .push(rbitcoin_net::net_permissions::parse_whitelist("relay@127.0.0.2").unwrap());
    peers.set_net_perms(table);
    let mut ann_rx = hub.mempool().unwrap().subscribe_announces();
    let listed = relay_peer(peers, [127, 0, 0, 2], rbitcoin_net::peers::PeerConnType::Inbound);
    let other = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    assert!(listed.session_relay_perm());
    assert!(!other.session_relay_perm());
    let mut listed_rx = writer_of(&listed);
    let mut other_rx = writer_of(&other);

    let (out_tx, _rx) = peer_out_channel();
    let mut follow = PeerFollowState::new();
    follow.wtxid_relay = true;
    push(
        hub,
        &out_tx,
        &mut follow,
        Some(listed.as_ref()),
        NetworkMessage::Tx(tx.clone()),
    )
    .await;
    assert_eq!(follow.ban_score, 0, "whitelist relay must not disconnect");
    assert!(hub.mempool().unwrap().is_unbroadcast(&tx.compute_txid()));
    assert!(follow.from_this_peer.contains_key(&tx.compute_txid()));
    assert_eq!(
        tx_invs(&mut other_rx),
        vec![tx.compute_txid()],
        "second inbound gets only the unbroadcast wtx"
    );
    assert!(
        tx_invs(&mut listed_rx).is_empty(),
        "blocksonly flush must not inv the peer that sent the tx"
    );
    // The admit publishes an announce at accept time and again from
    // `rebroadcast_unbroadcast`. A live session applies both after the flush
    // has already queued the INV. That peer must stay at one INV. A peer that
    // was not flushed still gets the later rebroadcast.
    let other_out = other.writer().expect("other writer");
    let other_follow = PeerFollowState::new();
    let mut applied = 0u32;
    while let Ok(ann) = ann_rx.try_recv() {
        if ann.txid != tx.compute_txid() {
            continue;
        }
        applied += 1;
        on_tx_announce_ok(hub, &other_out, &other_follow, Some(other.as_ref()), ann).unwrap();
    }
    assert!(
        applied >= 1,
        "blocksonly admit must publish an announce the other session can apply"
    );
    assert!(
        other_rx.try_recv().is_err(),
        "rebroadcast must not INV a peer the flush already told"
    );
    let late = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    let mut late_rx = writer_of(&late);
    let late_out = late.writer().expect("late writer");
    hub.mempool().unwrap().rebroadcast_unbroadcast();
    let late_follow = PeerFollowState::new();
    let mut late_applied = false;
    while let Ok(ann) = ann_rx.try_recv() {
        if ann.txid != tx.compute_txid() {
            continue;
        }
        late_applied = true;
        on_tx_announce_ok(hub, &late_out, &late_follow, Some(late.as_ref()), ann).unwrap();
    }
    assert!(late_applied, "a later rebroadcast still publishes");
    assert_eq!(
        tx_invs(&mut late_rx),
        vec![tx.compute_txid()],
        "a peer not yet told still gets the unbroadcast rebroadcast"
    );
    peers.unregister(listed.id);
    peers.unregister(other.id);
    peers.unregister(late.id);
}

/// `p2p_getdata.py`: inv type 0 is ignored without a reply or a ban, and
/// the tip block still serves after it.
async fn getdata_type0_then_tip_block(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
) {
    let sess = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    let (out_tx, mut out_rx) = peer_out_channel();
    let mut follow = PeerFollowState::new();
    let type0 = NetworkMessage::GetData(vec![Inventory::Unknown {
        inv_type: 0,
        hash: [0u8; 32],
    }]);
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), type0).await;
    assert_eq!(follow.ban_score, 0, "type-0 getdata must not disconnect");
    assert!(
        out_rx.try_recv().is_err(),
        "type-0 getdata must not emit a reply"
    );

    let tip = hub.tip_hash().unwrap();
    let block = NetworkMessage::GetData(vec![Inventory::Block(tip)]);
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), block).await;
    assert_eq!(
        served_block(out_rx.try_recv().expect("tip getdata must serve")).block_hash(),
        tip
    );
    peers.unregister(sess.id);
}

/// A block confirms the relay-off txs, but the mempool keeps them until
/// relay turns on. Tip-mode entry purges them in one pass.
fn relay_on_purges_confirmed(hub: &rbitcoin_net::chain::ChainHub, confirmed: Vec<bitcoin::Transaction>) {
    let mp = hub.mempool().unwrap();
    let n = confirmed.len();
    assert_eq!(mp.live_count(), n);
    // A connected block, not `generate`: RPC generate commits its own txids
    // out of the pool whether or not relay is on.
    hub.accept_block(mine_child(hub, 1, confirmed)).unwrap();
    assert_eq!(mp.live_count(), n, "relay off defers the per-block remove");
    mp.set_relay_enabled(true);
    assert_eq!(mp.live_count(), 0, "relay on purges what the chain confirmed");
}

/// `force_announce_txid` INVs only to a full-relay peer that asked for txs,
/// has a writer, has not seen the wtx, and whose feefilter the tx clears. Isolated
/// broadcast keeps a local-origin tx off standing peers until it confirms.
async fn force_announce_picks_peers(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    heights: [u32; 3],
) {
    use rbitcoin_net::peers::PeerConnType::{BlockRelay, Inbound, OutboundFullRelay};
    let mp = hub.mempool().unwrap();
    let relayed = spend_coinbase(hub, heights[0]);
    let local = spend_coinbase(hub, heights[1]);
    let from_p2p = spend_coinbase(hub, heights[2]);
    let missing = bitcoin::Txid::from_byte_array([0x11; 32]);

    let block_relay = relay_peer(peers, [127, 0, 0, 1], BlockRelay);
    let mut block_relay_rx = writer_of(&block_relay);
    let no_tx_relay = peer_with_relay(peers, [127, 0, 0, 1], Inbound, false);
    let mut no_tx_relay_rx = writer_of(&no_tx_relay);
    let no_writer = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let seen = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let mut seen_rx = writer_of(&seen);
    let pricey = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let mut pricey_rx = writer_of(&pricey);
    pricey.note_minfeefilter_sat_kvb(u64::MAX);
    let ok = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    assert_eq!(
        ok.sent_feefilter_sat_kvb(),
        -1,
        "a new peer has not sent a feefilter"
    );
    let mut ok_rx = writer_of(&ok);

    rbitcoin_net::force_announce_txid(hub, peers, missing);
    mp.admit(&relayed).expect("accept");
    seen.note_announced_tx(relayed.compute_txid(), relayed.compute_wtxid());
    rbitcoin_net::force_announce_txid(hub, peers, relayed.compute_txid());
    assert!(block_relay_rx.try_recv().is_err(), "block-relay skips INV");
    assert!(
        no_tx_relay_rx.try_recv().is_err(),
        "a peer that sent relay=false skips INV"
    );
    assert!(seen_rx.try_recv().is_err(), "already-announced skips INV");
    assert!(pricey_rx.try_recv().is_err(), "minfeefilter skips INV");
    assert_eq!(tx_invs(&mut ok_rx), vec![relayed.compute_txid()]);

    let (fee, weight) = mp
        .try_get_live_meta(&relayed.compute_txid())
        .expect("live meta");
    let rate = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(fee, weight);
    assert!(rate > 0, "the spend must have a non-zero fee rate");
    let announce = |txid| rbitcoin_net::tx_relay::MempoolAnnounce {
        txid,
        replaced: vec![],
        replaced_scripthashes: vec![],
        scripthashes: vec![],
        outpoints: Default::default(),
    };
    let follow = PeerFollowState::new();
    let stand_equal = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let _stand_equal_rx = writer_of(&stand_equal);
    stand_equal.note_minfeefilter_sat_kvb(rate);
    let stand_above = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let _stand_above_rx = writer_of(&stand_above);
    stand_above.note_minfeefilter_sat_kvb(rate.saturating_add(1));
    let (eq_tx, mut eq_ann) = peer_out_channel();
    let (hi_tx, mut hi_ann) = peer_out_channel();
    on_tx_announce_ok(
        hub,
        &eq_tx,
        &follow,
        Some(&stand_equal),
        announce(relayed.compute_txid()),
    )
    .unwrap();
    on_tx_announce_ok(
        hub,
        &hi_tx,
        &follow,
        Some(&stand_above),
        announce(relayed.compute_txid()),
    )
    .unwrap();
    assert_eq!(tx_invs(&mut eq_ann), vec![relayed.compute_txid()]);
    assert!(
        hi_ann.try_recv().is_err(),
        "a filter above the fee is not announced"
    );
    // Core erases the tx from this peer's to-send set when the trickle
    // skips it. A later feefilter of 0 must not inv it (`p2p_feefilter.py`).
    stand_above.note_minfeefilter_sat_kvb(0);
    on_tx_announce_ok(
        hub,
        &hi_tx,
        &follow,
        Some(&stand_above),
        announce(relayed.compute_txid()),
    )
    .unwrap();
    assert!(
        hi_ann.try_recv().is_err(),
        "dropping feefilter announces a tx the peer's filter already skipped"
    );

    let due_equal = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let _due_equal_rx = writer_of(&due_equal);
    due_equal.note_minfeefilter_sat_kvb(rate);
    let due_above = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let _due_above_rx = writer_of(&due_above);
    due_above.note_minfeefilter_sat_kvb(rate.saturating_add(1));
    let (due_eq_tx, mut due_eq_rx) = peer_out_channel();
    let (due_hi_tx, mut due_hi_rx) = peer_out_channel();
    queue_due_tx_invs(hub, due_equal.as_ref(), &CappedSet::new(), &due_eq_tx);
    queue_due_tx_invs(hub, due_above.as_ref(), &CappedSet::new(), &due_hi_tx);
    assert_eq!(tx_invs(&mut due_eq_rx), vec![relayed.compute_txid()]);
    assert!(
        due_hi_rx.try_recv().is_err(),
        "periodic inv skips a filter above the fee"
    );
    due_above.note_minfeefilter_sat_kvb(0);
    queue_due_tx_invs(hub, due_above.as_ref(), &CappedSet::new(), &due_hi_tx);
    assert!(
        due_hi_rx.try_recv().is_err(),
        "a periodic inv sends a tx skipped for the old feefilter"
    );

    let force_equal = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let mut force_equal_rx = writer_of(&force_equal);
    force_equal.note_minfeefilter_sat_kvb(rate);
    let force_above = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let mut force_above_rx = writer_of(&force_above);
    force_above.note_minfeefilter_sat_kvb(rate.saturating_add(1));
    rbitcoin_net::force_announce_txid(hub, peers, relayed.compute_txid());
    assert_eq!(tx_invs(&mut force_equal_rx), vec![relayed.compute_txid()]);
    assert!(
        force_above_rx.try_recv().is_err(),
        "force relay skips a filter above the fee"
    );

    mp.set_isolated_broadcast(true);
    mp.accept_tx_from_async(local.clone(), rbitcoin_net::TxOrigin::Local)
        .await
        .expect("local");
    mp.admit(&from_p2p).expect("p2p");
    rbitcoin_net::force_announce_txid(hub, peers, local.compute_txid());
    assert!(
        ok_rx.try_recv().is_err(),
        "isolated local-origin must not INV standing peers"
    );
    rbitcoin_net::force_announce_txid(hub, peers, from_p2p.compute_txid());
    assert_eq!(tx_invs(&mut ok_rx), vec![from_p2p.compute_txid()]);

    assert!(mp.is_local_origin(&local.compute_txid()));
    // A connected block, not `generate`: generate commits its own txids.
    hub.accept_block(mine_child(hub, 1, vec![relayed, local.clone(), from_p2p]))
        .unwrap();
    assert_eq!(mp.live_count(), 0);
    assert!(
        !mp.is_local_origin(&local.compute_txid()),
        "confirm must drop the isolated skip"
    );
    for s in [
        block_relay,
        no_tx_relay,
        no_writer,
        seen,
        pricey,
        ok,
        stand_equal,
        stand_above,
        due_equal,
        due_above,
        force_equal,
        force_above,
    ] {
        peers.unregister(s.id);
    }
}

#[allow(clippy::cognitive_complexity)] // one journey with pre/post broadcast ticks
async fn returned_tx_ends_the_private_broadcast(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    heights: [u32; 2],
) {
    use rbitcoin_net::peers::PeerConnType::{BlockRelay, OutboundFullRelay};
    let mp = hub.mempool().unwrap();
    mp.set_isolated_broadcast(true);
    for (height, by_txid) in heights.into_iter().zip([false, true]) {
        let local = spend_coinbase(hub, height);
        let (txid, wtxid) = (local.compute_txid(), local.compute_wtxid());
        let item = if by_txid {
            Inventory::WitnessTransaction(txid)
        } else {
            Inventory::WTx(wtxid)
        };
        let block_only = relay_peer(peers, [127, 0, 0, 1], BlockRelay);
        let echo = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
        let other = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
        let mut other_rx = writer_of(&other);
        mp.accept_tx_from_async(local.clone(), rbitcoin_net::TxOrigin::Local)
            .await
            .expect("local");
        let submitted = mp.relay_now_secs();

        let (block_out, mut block_rx) = peer_out_channel();
        let mut block_follow = PeerFollowState::new();
        push(hub, &block_out, &mut block_follow, Some(block_only.as_ref()), NetworkMessage::Inv(vec![item])).await;
        assert!(getdata_txs(&mut block_rx).is_empty(), "no getdata to a block-relay peer");
        assert!(mp.is_local_origin(&txid));

        if by_txid {
            wtxid_relay_ignores_txid_inv(hub, peers, item).await;
        }

        let (echo_out, mut echo_rx) = peer_out_channel();
        let mut follow = PeerFollowState::new();
        push(hub, &echo_out, &mut follow, Some(echo.as_ref()), NetworkMessage::Inv(vec![item])).await;
        assert_eq!(getdata_txs(&mut echo_rx), vec![item], "ask the peer for our tx");
        push(hub, &echo_out, &mut follow, Some(echo.as_ref()), NetworkMessage::Inv(vec![item])).await;
        assert!(
            getdata_txs(&mut echo_rx).is_empty(),
            "a repeated inv waits like any other tx request"
        );
        assert!(
            mp.is_local_origin(&txid),
            "an inv alone does not end the private broadcast"
        );
        // A standing session ticks while the private broadcast still holds
        // `skip_standing_inv`. It advances past the release, so ending the
        // broadcast must enqueue the tx again.
        assert!(mp.skip_standing_inv(&txid), "private broadcast still holds the tx");
        let pre_out = other.writer().expect("other writer");
        queue_due_tx_invs(hub, other.as_ref(), &CappedSet::new(), &pre_out);
        assert!(
            !tx_invs(&mut other_rx).contains(&txid),
            "no INV of the held tx while the private broadcast is live"
        );
        // A peer that handshakes during the private broadcast is above the
        // original accept generation. The end-of-broadcast requeue must carry
        // a fresh generation or this peer never hears the tx.
        let late_after = relay_peer(peers, [127, 0, 0, 4], OutboundFullRelay);
        late_after.set_inv_gen_floor(mp.next_accept_gen());
        let mut late_after_rx = writer_of(&late_after);
        let late_after_out = late_after.writer().expect("late writer");
        queue_due_tx_invs(hub, late_after.as_ref(), &CappedSet::new(), &late_after_out);
        assert!(
            !tx_invs(&mut late_after_rx).contains(&txid),
            "the accept before the late handshake is hidden"
        );

        let later = notfound_asks_the_next_announcer(hub, peers, &echo, &echo_out, &mut follow, item).await;
        set_relay_clock(hub, peers, submitted.saturating_add(30));
        push(hub, &echo_out, &mut follow, Some(echo.as_ref()), NetworkMessage::Tx(local.clone())).await;
        assert!(
            !mp.is_local_origin(&txid),
            "the tx coming back from a standing peer ends the private broadcast"
        );
        assert!(tx_invs(&mut other_rx).is_empty(), "no announce before the inv timer");
        let (due_out, mut due_rx) = peer_out_channel();
        queue_due_tx_invs(hub, other.as_ref(), &CappedSet::new(), &due_out);
        assert!(tx_invs(&mut due_rx).contains(&txid), "announce on the next inv tick");
        let (back_out, mut back_rx) = peer_out_channel();
        queue_due_tx_invs(hub, echo.as_ref(), &follow.from_this_peer, &back_out);
        assert!(
            !tx_invs(&mut back_rx).contains(&txid),
            "the peer that sent it does not get it back"
        );
        queue_due_tx_invs(
            hub,
            late_after.as_ref(),
            &CappedSet::new(),
            &late_after_out,
        );
        assert!(
            tx_invs(&mut late_after_rx).contains(&txid),
            "the end-of-broadcast requeue reaches a peer that joined after the accept"
        );
        let inbound = inbound_waits_thirty_seconds_from_the_echo(hub, peers, txid).await;
        for s in [block_only, echo, other, later, late_after, inbound] {
            peers.unregister(s.id);
        }
    }
}

/// A wtxid-relay peer's txid inv is ignored for every tx, known or not.
async fn wtxid_relay_ignores_txid_inv(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    item: Inventory,
) {
    use rbitcoin_net::peers::PeerConnType::OutboundFullRelay;
    let wtxid_peer = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    wtxid_peer.set_wtxid_relay();
    let (w_out, mut w_rx) = peer_out_channel();
    let mut w_follow = PeerFollowState::new();
    push(
        hub,
        &w_out,
        &mut w_follow,
        Some(wtxid_peer.as_ref()),
        NetworkMessage::Inv(vec![item]),
    )
    .await;
    assert!(
        getdata_txs(&mut w_rx).is_empty(),
        "a wtxid-relay peer's txid inv is ignored"
    );
    let unknown = bitcoin::Txid::from_byte_array([0x44; 32]);
    let unknown_inv = Inventory::WitnessTransaction(unknown);
    push(
        hub,
        &w_out,
        &mut w_follow,
        Some(wtxid_peer.as_ref()),
        NetworkMessage::Inv(vec![unknown_inv]),
    )
    .await;
    assert!(
        getdata_txs(&mut w_rx).is_empty(),
        "a wtxid-relay peer's txid inv is ignored for a tx this node does not have"
    );
    // Core delays a txid announcement while a wtxid-relay peer is connected.
    peers.unregister(wtxid_peer.id);
    let plain = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let (plain_out, mut plain_rx) = peer_out_channel();
    let mut plain_follow = PeerFollowState::new();
    push(
        hub,
        &plain_out,
        &mut plain_follow,
        Some(plain.as_ref()),
        NetworkMessage::Inv(vec![unknown_inv]),
    )
    .await;
    assert_eq!(
        getdata_txs(&mut plain_rx),
        vec![unknown_inv],
        "an ordinary peer's txid inv for an unknown tx is fetched"
    );
    peers.unregister(plain.id);
}

/// The first ask is in flight. A notfound makes the next announcer due now.
async fn notfound_asks_the_next_announcer(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    echo: &rbitcoin_net::peers::LivePeer,
    echo_out: &PeerOutTx,
    follow: &mut PeerFollowState,
    item: Inventory,
) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
    use rbitcoin_net::peers::PeerConnType::OutboundFullRelay;
    let later = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    let (later_out, mut later_rx) = peer_out_channel();
    let mut later_follow = PeerFollowState::new();
    push(
        hub,
        &later_out,
        &mut later_follow,
        Some(later.as_ref()),
        NetworkMessage::Inv(vec![item]),
    )
    .await;
    assert!(
        getdata_txs(&mut later_rx).is_empty(),
        "a second inv waits while the first ask is in flight"
    );
    push(
        hub,
        echo_out,
        follow,
        Some(echo),
        NetworkMessage::NotFound(vec![item]),
    )
    .await;
    queue_due_parent_getdata(hub, later.as_ref(), &later_out);
    assert_eq!(
        getdata_txs(&mut later_rx),
        vec![item],
        "a notfound asks the next peer who announced the local tx, with the clock unmoved"
    );
    later
}

/// Inbound inv age starts when the private broadcast ends.
async fn inbound_waits_thirty_seconds_from_the_echo(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    txid: bitcoin::Txid,
) -> std::sync::Arc<rbitcoin_net::peers::LivePeer> {
    use rbitcoin_net::peers::PeerConnType::Inbound;
    let inbound = relay_peer(peers, [127, 0, 0, 1], Inbound);
    let (in_out, mut in_rx) = peer_out_channel();
    let quiet = |rx: &mut PeerOutRx, why: &str| {
        assert!(!tx_invs(rx).contains(&txid), "{why}");
    };
    queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &in_out);
    quiet(&mut in_rx, "an inbound peer stays quiet at the echo");
    let echoed = hub.mempool().unwrap().relay_now_secs();
    set_relay_clock(hub, peers, echoed.saturating_add(29));
    queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &in_out);
    quiet(
        &mut in_rx,
        "an inbound peer stays quiet until 30s after the echo",
    );
    set_relay_clock(hub, peers, echoed.saturating_add(30));
    queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &in_out);
    assert!(
        tx_invs(&mut in_rx).contains(&txid),
        "an inbound peer hears the tx 30s after the echo"
    );
    inbound
}

/// Relay on: inbound waits 30s even for an unbroadcast tx, never gets a tx
/// accepted before it connected, and idle ticks neither clone bodies nor
/// rescan live wtxids once the age cursor caught up (`mempool_reorg.py:71`,
/// `p2p_tx_privacy.py`). An inbound that sent `relay=false` gets only our
/// unbroadcast tx, and nothing walks the mempool for it once that is gone.
fn relay_on_inbound_age_gate(
    hub: &rbitcoin_net::chain::ChainHub,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    now: u64,
    heights: std::ops::RangeInclusive<u32>,
) {
    use rbitcoin_net::peers::PeerConnType::{Inbound, OutboundFullRelay};
    let mp = hub.mempool().unwrap();
    set_relay_clock(hub, peers, now);
    let inbound = relay_peer(peers, [127, 0, 0, 1], Inbound);
    let block_only = peer_with_relay(peers, [127, 0, 0, 1], Inbound, false);
    let txs: Vec<_> = heights.map(|h| spend_coinbase(hub, h)).collect();
    for tx in &txs {
        mp.admit(tx).expect("accept");
    }
    mp.note_unbroadcast(txs[0].compute_txid());
    let late = relay_peer(peers, [127, 0, 0, 1], Inbound);
    late.set_inv_gen_floor(mp.next_accept_gen());

    let (out_tx, mut out_rx) = peer_out_channel();
    let _ = mp.sample_reset_perf();
    for _ in 0..20 {
        queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &out_tx);
    }
    let young = mp.sample_reset_perf();
    assert_eq!(young.list_live, 0, "idle INV tick must not clone bodies");
    assert_eq!(young.list_live_wtxids, 0, "young idle must not list wtxids");
    assert!(
        out_rx.try_recv().is_err(),
        "relay-on inbound waits 30s even for unbroadcast"
    );
    assert_eq!(
        inbound.snapshot(0).inv_to_send as usize,
        txs.len(),
        "every released tx waiting on the 30s gate is counted"
    );

    let outbound = relay_peer(peers, [127, 0, 0, 1], OutboundFullRelay);
    queue_due_tx_invs(hub, outbound.as_ref(), &CappedSet::new(), &out_tx);
    assert_eq!(
        mp.sample_reset_perf().list_live,
        0,
        "clock_due INV must use the wtxid index"
    );
    assert_eq!(tx_invs(&mut out_rx).len(), txs.len());

    set_relay_clock(hub, peers, now + 30);
    assert!(mp.tx_inv_due(&txs[0].compute_wtxid()), "age elapsed");
    queue_due_tx_invs(hub, late.as_ref(), &CappedSet::new(), &out_tx);
    assert!(
        out_rx.try_recv().is_err(),
        "must not INV a tx accepted before this peer connected"
    );
    queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &out_tx);
    assert_eq!(
        tx_invs(&mut out_rx).len(),
        txs.len(),
        "inbound must INV every tx once it is 30s old"
    );
    let _ = mp.sample_reset_perf();
    for _ in 0..20 {
        queue_due_tx_invs(hub, inbound.as_ref(), &CappedSet::new(), &out_tx);
    }
    let idle = mp.sample_reset_perf();
    assert_eq!(
        idle.list_live_wtxids, 0,
        "age-only tick after cursor catch-up must not list_live_wtxids"
    );
    assert!(out_rx.try_recv().is_err(), "second age tick must not re-INV");

    queue_due_tx_invs(hub, block_only.as_ref(), &CappedSet::new(), &out_tx);
    assert_eq!(
        tx_invs(&mut out_rx),
        vec![txs[0].compute_txid()],
        "a relay=false inbound gets only the unbroadcast tx"
    );
    let seq = mp.lock_read().graph.get(&txs[0].compute_txid()).unwrap().seq;
    mp.mark_broadcast(&txs[0].compute_txid(), seq);
    let _ = mp.sample_reset_perf();
    queue_due_tx_invs(hub, block_only.as_ref(), &CappedSet::new(), &out_tx);
    assert!(
        out_rx.try_recv().is_err(),
        "a relay=false inbound gets no mempool INV"
    );
    assert_eq!(
        mp.sample_reset_perf().list_live_wtxids,
        0,
        "a relay=false inbound does not walk the mempool"
    );

    // A connected block, not `generate`: generate commits its own txids.
    hub.accept_block(mine_child(hub, 1, txs)).unwrap();
    assert_eq!(mp.live_count(), 0);
    for s in [inbound, block_only, late, outbound] {
        peers.unregister(s.id);
    }
}

/// `mempool_reorg.py`: GetData serves a tx only after we INV'd it or when
/// a disconnected block put it back. After a +300s jump announces the old
/// txs, a new sendraw is neither INV'd nor served to inbound.
async fn getdata_until_announced_or_reorg(
    hub: &std::sync::Arc<rbitcoin_net::chain::ChainHub>,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    now: u64,
    heights: [u32; 4],
) {
    let mp = hub.mempool().unwrap();
    set_relay_clock(hub, peers, now);
    let [old_a, old_b, disconnected, fresh] = heights.map(|h| spend_coinbase(hub, h));
    mp.admit(&old_a).expect("old_a");
    mp.admit(&old_b).expect("old_b");
    let stale = hub.mine(1, op_true(), vec![disconnected.clone()]).unwrap()[0];
    run_on_tip_accept(|| hub.invalidate_block_inner(stale)).unwrap();
    assert!(
        mp.try_contains(&disconnected.compute_txid()),
        "disconnect puts the block's tx back"
    );

    let sess = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    assert!(!sess.session_noban());
    let (out_tx, mut out_rx) = peer_out_channel();
    let mut follow = PeerFollowState::new();
    follow.wtxid_relay = true;
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), wtx_getdata(&old_a)).await;
    match take_msgs(&mut out_rx).as_slice() {
        [NetworkMessage::NotFound(v)] => assert_eq!(v, &[Inventory::WTx(old_a.compute_wtxid())]),
        other => panic!("unannounced tx must notfound, got {other:?}"),
    }
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), wtx_getdata(&disconnected)).await;
    match take_msgs(&mut out_rx).as_slice() {
        [NetworkMessage::Tx(tx)] => assert_eq!(tx.compute_wtxid(), disconnected.compute_wtxid()),
        other => panic!("reorg-servable must serve without INV, got {other:?}"),
    }

    set_relay_clock(hub, peers, now + 300);
    queue_due_tx_invs(hub, sess.as_ref(), &CappedSet::new(), &out_tx);
    assert_eq!(tx_invs(&mut out_rx).len(), 3, "three aged txs INV after +300");
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), wtx_getdata(&old_a)).await;
    match take_msgs(&mut out_rx).as_slice() {
        [NetworkMessage::Tx(tx)] => assert_eq!(tx.compute_wtxid(), old_a.compute_wtxid()),
        other => panic!("announced tx must serve, got {other:?}"),
    }

    mp.admit(&fresh).expect("fresh sendraw");
    mp.note_unbroadcast(fresh.compute_txid());
    queue_due_tx_invs(hub, sess.as_ref(), &CappedSet::new(), &out_tx);
    assert!(
        out_rx.try_recv().is_err(),
        "new sendraw must not INV inbound after mocktime jump"
    );
    push(hub, &out_tx, &mut follow, Some(sess.as_ref()), wtx_getdata(&fresh)).await;
    match take_msgs(&mut out_rx).as_slice() {
        [NetworkMessage::NotFound(v)] => assert_eq!(v, &[Inventory::WTx(fresh.compute_wtxid())]),
        other => panic!("fresh sendraw must notfound, got {other:?}"),
    }

    // A connected block, not `generate`: generate commits its own txids.
    hub.accept_block(mine_child(
        hub,
        1,
        vec![old_a, old_b, disconnected, fresh],
    ))
    .unwrap();
    assert_eq!(mp.live_count(), 0);
    peers.unregister(sess.id);
}

/// An orphan parks on a tokio worker without a same-tick parent GETDATA. A
/// second parks without a reject log and logs the park once. The inbound
/// parent GETDATA waits NONPREF+TXID and skips a parent that entered the
/// mempool (`p2p_orphan_handling.py` `test_arrival_timing_orphan`).
async fn orphan_parks_then_asks_missing_parent(
    hub: &std::sync::Arc<rbitcoin_net::chain::ChainHub>,
    peers: &std::sync::Arc<rbitcoin_net::peers::PeerHub>,
    now: u64,
    parent_height: u32,
) {
    use bitcoin::OutPoint;
    let mp = hub.mempool().unwrap();
    set_relay_clock(hub, peers, now);
    let spy = relay_peer(peers, [127, 0, 0, 1], rbitcoin_net::peers::PeerConnType::Inbound);
    let parent_arrives = spend_coinbase(hub, parent_height);
    let parent_missing = bitcoin::Txid::from_byte_array([0x22; 32]);
    let orphan = orphan_of(&[
        OutPoint {
            txid: parent_arrives.compute_txid(),
            vout: 10,
        },
        OutPoint {
            txid: parent_missing,
            vout: 0,
        },
    ]);

    let (out_tx, mut out_rx) = peer_out_channel();
    let worker = {
        let hub = Arc::clone(hub);
        let spy = Arc::clone(&spy);
        let out_tx = out_tx.clone();
        tokio::spawn(async move {
            let name = std::thread::current().name().unwrap_or("").to_string();
            let mut follow = PeerFollowState::new();
            follow.wtxid_relay = true;
            let frame = NetworkMessage::Tx(orphan);
            push(&hub, &out_tx, &mut follow, Some(spy.as_ref()), frame).await;
            (name, follow)
        })
    };
    let (name, mut follow) = worker.await.expect("park on a tokio worker");
    assert!(name.starts_with("tokio-rt-worker"), "ran on {name:?}");
    assert_eq!(mp.orphan_count(), 1);

    let lone = orphan_of(&[OutPoint {
        txid: parent_missing,
        vout: 1,
    }]);
    let park = |logs: &[(rbitcoin_log::Level, String)]| {
        logs.iter()
            .any(|(l, m)| *l == rbitcoin_log::Level::Debug && m.contains("txrelay: park"))
    };
    rbitcoin_log::capture_logs(true);
    let frame = NetworkMessage::Tx(lone.clone());
    push(hub, &out_tx, &mut follow, Some(spy.as_ref()), frame).await;
    let first = rbitcoin_log::take_logs();
    push(hub, &out_tx, &mut follow, Some(spy.as_ref()), NetworkMessage::Tx(lone)).await;
    let again = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(mp.orphan_count(), 2);
    assert!(
        !first
            .iter()
            .any(|(_, m)| m.contains("was not accepted") || m.contains("txrelay: reject")),
        "parked orphan must not log as reject, got {first:?}"
    );
    assert!(park(&first), "expected debug park line, got {first:?}");
    assert!(
        !park(&again),
        "re-delivery of a parked orphan must not log park again, got {again:?}"
    );
    assert!(
        getdata_txs(&mut out_rx).is_empty(),
        "inbound must not GETDATA orphan parents before NONPREF+TXID"
    );

    push(hub, &out_tx, &mut follow, Some(spy.as_ref()), NetworkMessage::Ping(1)).await;
    assert!(getdata_txs(&mut out_rx).is_empty(), "ping at park time");
    set_relay_clock(hub, peers, now + 2);
    push(hub, &out_tx, &mut follow, Some(spy.as_ref()), NetworkMessage::Ping(2)).await;
    assert!(
        getdata_txs(&mut out_rx).is_empty(),
        "NONPREF alone must not GETDATA by txid"
    );
    mp.admit(&parent_arrives).expect("parent arrives");
    set_relay_clock(hub, peers, now + 4);
    push(hub, &out_tx, &mut follow, Some(spy.as_ref()), NetworkMessage::Ping(3)).await;
    assert_eq!(
        getdata_txs(&mut out_rx),
        vec![Inventory::WitnessTransaction(parent_missing)],
        "after NONPREF+TXID ask only the still-missing parent"
    );
    peers.unregister(spy.id);
    assert_eq!(mp.orphan_count(), 0, "disconnect erases the peer's orphans");
}

/// One node on one chain. Blocks-only (relay off) first, then tip-mode
/// relay: tx punishment and the relay whitelist, sendraw and forced INVs,
/// the inbound age gate, GetData privacy across a reorg, and orphan parents.
#[test]
fn peer_blocksonly_and_orphan_tx() {
    // Orphan parking must run on a thread the reactor guard names.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .thread_name("tokio-rt-worker")
        .build()
        .unwrap();
    rt.block_on(async {
        let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("blocksonly-orphan");
        let hub = Arc::new(hub);
        hub.ensure_genesis().unwrap();
        hub.confirm_empty_regtest(130).unwrap();
        let t = hub.tip_header().unwrap().time;
        hub.clock.set_mock(i64::from(t) + 1);
        assert!(!hub.in_ibd(), "blocksonly is not IBD");
        let mp = rbitcoin_net::tx_relay::MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
        mp.set_relay_enabled(false);
        let peers = rbitcoin_net::peers::PeerHub::new();
        peers.attach_mempool(&mp);
        assert!(hub.attach_mempool(mp).is_ok());
        let t0 = 1_700_000_000u64;
        set_relay_clock(&hub, &peers, t0);

        blocksonly_p2p_tx_disconnects(&hub, &peers).await;
        let sendraw = spend_coinbase(&hub, 1);
        blocksonly_sendraw_invs_inbound(&hub, &peers, &sendraw).await;
        let whitelisted = spend_coinbase(&hub, 2);
        blocksonly_relay_perm_tx_invs_other_inbound(&hub, &peers, &whitelisted).await;
        getdata_type0_then_tip_block(&hub, &peers).await;

        relay_on_purges_confirmed(&hub, vec![sendraw, whitelisted]);
        force_announce_picks_peers(&hub, &peers, [3, 4, 5]).await;
        relay_on_inbound_age_gate(&hub, &peers, t0 + 100, 6..=21);
        getdata_until_announced_or_reorg(&hub, &peers, t0 + 200, [22, 23, 24, 25]).await;
        orphan_parks_then_asks_missing_parent(&hub, &peers, t0 + 600, 26).await;
        returned_tx_ends_the_private_broadcast(&hub, &peers, [27, 28]).await;

        let _ = std::fs::remove_dir_all(dir);
    });
}

/// A peer whose handshake set `inv_gen_floor` after the accept still hears a
/// rebroadcast: the rebroadcast stamps a fresh accept generation. A peer that
/// connects after the rebroadcast does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebroadcast_reaches_a_peer_that_joined_after_the_accept() {
    use rbitcoin_net::peers::PeerConnType::OutboundFullRelay;
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("repro-rebroadcast-late");
    let hub = std::sync::Arc::new(hub);
    hub.ensure_genesis().unwrap();
    hub.confirm_empty_regtest(104).unwrap();
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&hub.query),
    )
    .unwrap();
    mp.set_relay_enabled(true);
    let peers = std::sync::Arc::new(rbitcoin_net::peers::PeerHub::new());
    peers.attach_mempool(&mp);
    assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    set_relay_clock(&hub, &peers, 1_700_000_000);

    let tx = spend_coinbase(&hub, 1);
    mp.admit(&tx).expect("accept");
    mp.note_unbroadcast(tx.compute_txid());

    let late = relay_peer(&peers, [127, 0, 0, 2], OutboundFullRelay);
    late.set_inv_gen_floor(mp.next_accept_gen());
    let (out, mut rx) = peer_out_channel();
    queue_due_tx_invs(&hub, late.as_ref(), &CappedSet::new(), &out);
    assert!(
        tx_invs(&mut rx).is_empty(),
        "the accept before the handshake is not announced"
    );

    mp.rebroadcast_unbroadcast();
    queue_due_tx_invs(&hub, late.as_ref(), &CappedSet::new(), &out);
    let first = tx_invs(&mut rx);
    assert_eq!(
        first,
        vec![tx.compute_txid()],
        "the rebroadcast reaches a peer that joined after the accept"
    );

    let after = relay_peer(&peers, [127, 0, 0, 3], OutboundFullRelay);
    after.set_inv_gen_floor(mp.next_accept_gen());
    let (after_out, mut after_rx) = peer_out_channel();
    queue_due_tx_invs(&hub, after.as_ref(), &CappedSet::new(), &after_out);
    assert!(
        tx_invs(&mut after_rx).is_empty(),
        "a peer connecting after the rebroadcast does not hear it"
    );
    peers.unregister(late.id);
    peers.unregister(after.id);
}

/// Relay off: a peer that ticks between accept and `note_unbroadcast` skips
/// the new local tx. The note itself must enqueue it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn note_unbroadcast_requeues_after_a_relay_off_tick() {
    use rbitcoin_net::inv_bucket::InvDirection;
    use rbitcoin_net::peers::PeerConnType::OutboundFullRelay;
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("rebroadcast-note");
    hub.ensure_genesis().unwrap();
    hub.confirm_empty_regtest(104).unwrap();
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&hub.query),
    )
    .unwrap();
    let peers = std::sync::Arc::new(rbitcoin_net::peers::PeerHub::new());
    peers.attach_mempool(&mp);
    assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    set_relay_clock(&hub, &peers, 1_700_000_000);

    let first = spend_coinbase(&hub, 1);
    mp.admit(&first).expect("first");
    mp.note_unbroadcast(first.compute_txid());
    let second = spend_coinbase(&hub, 2);
    mp.admit(&second).expect("second");

    let peer = peer_with_relay(&peers, [127, 0, 0, 5], OutboundFullRelay, false);
    let (out, mut rx) = peer_out_channel();
    queue_due_tx_invs(&hub, peer.as_ref(), &CappedSet::new(), &out);
    let got = tx_invs(&mut rx);
    assert!(got.contains(&first.compute_txid()), "the noted tx is announced");
    assert!(
        !got.contains(&second.compute_txid()),
        "the not-yet-noted tx is not announced"
    );

    mp.note_unbroadcast(second.compute_txid());
    assert_eq!(
        mp.inv_backlog_len(InvDirection::Inbound),
        1,
        "the note queues only the tx just noted, not every unbroadcast tx"
    );
    queue_due_tx_invs(&hub, peer.as_ref(), &CappedSet::new(), &out);
    assert!(
        tx_invs(&mut rx).contains(&second.compute_txid()),
        "the note enqueues the tx again"
    );
    peers.unregister(peer.id);
}

/// Core `ReattemptInitialBroadcast`: a still-unbroadcast tx accepted before a
/// peer connected reaches that peer at the next 10 to 15 minute pass, and not
/// before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unbroadcast_reattempt_reaches_a_late_peer() {
    use rbitcoin_net::peers::PeerConnType::OutboundFullRelay;
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled("unbroadcast-reattempt");
    hub.ensure_genesis().unwrap();
    hub.confirm_empty_regtest(104).unwrap();
    let mp = rbitcoin_net::tx_relay::MempoolHub::open(
        dir.path().join("mp"),
        std::sync::Arc::clone(&hub.query),
    )
    .unwrap();
    mp.set_relay_enabled(false);
    let peers = std::sync::Arc::new(rbitcoin_net::peers::PeerHub::new());
    peers.attach_mempool(&mp);
    assert!(hub.attach_mempool(std::sync::Arc::clone(&mp)).is_ok());
    let t0 = 1_700_000_000;
    set_relay_clock(&hub, &peers, t0);

    let a = spend_coinbase(&hub, 1);
    mp.admit(&a).expect("accept A");
    mp.note_unbroadcast(a.compute_txid());
    mp.reattempt_unbroadcast_due();

    let p = relay_peer(&peers, [127, 0, 0, 1], OutboundFullRelay);
    p.set_inv_gen_floor(mp.next_accept_gen());
    let mut p_rx = writer_of(&p);
    let p_out = p.writer().expect("P writer");
    let p_follow = PeerFollowState::new();
    let mut ann_rx = mp.subscribe_announces();
    let mut tick = || {
        while let Ok(ann) = ann_rx.try_recv() {
            on_tx_announce(&hub, &p_out, &p_follow, Some(p.as_ref()), Some(Ok(ann))).unwrap();
        }
        queue_due_tx_invs(&hub, p.as_ref(), &CappedSet::new(), &p_out);
        tx_invs(&mut p_rx)
    };
    assert!(tick().is_empty(), "A predates P's handshake");

    set_relay_clock(&hub, &peers, t0 + 599);
    mp.reattempt_unbroadcast_due();
    assert!(tick().is_empty(), "no pass before 10 minutes");

    set_relay_clock(&hub, &peers, t0 + 900);
    mp.reattempt_unbroadcast_due();
    assert_eq!(
        tick(),
        vec![a.compute_txid()],
        "the pass by 15 minutes reaches the late peer once"
    );
    peers.unregister(p.id);
}
