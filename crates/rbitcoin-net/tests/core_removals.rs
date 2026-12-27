use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::Admit;
use bitcoin::hashes::Hash;
use bitcoin::{OutPoint, Transaction, Txid};
use rbitcoin_mempool::RemovalReason;
use rbitcoin_net::chain::ChainHub;
use rbitcoin_net::core_removals::{
    act_on, follow_core_removals, FollowTiming, Report, Reports, MAX_REPORTS,
};
use rbitcoin_net::peers::PeerHub;
use rbitcoin_net::tx_relay::MempoolHub;
use rbitcoin_net::TxOrigin;
use rbitcoin_query::testutil::TempDir;

/// Pool clock second of the hubs here.
const POOL_T0: u64 = 1_700_000_000;

/// One input spending `prev`, one `OP_TRUE` output.
fn pool_tx(prev: OutPoint) -> Transaction {
    Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: prev,
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(1_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    }
}

/// A regtest hub with `n` mature coinbases paying `OP_TRUE`.
fn coin_hub(label: &str, n: u32) -> (TempDir, ChainHub, Vec<OutPoint>) {
    let (dir, hub) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
    hub.ensure_genesis().unwrap();
    let params = rbitcoin_consensus::ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    let (_tip, _t, coinbases) = rbitcoin_query::pad_empty_from(
        &hub.query,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        n + params.coinbase_maturity(),
        n,
    );
    let t = hub.tip_header().unwrap().time;
    hub.clock.set_mock(i64::from(t) + 1);
    let coins = coinbases
        .into_iter()
        .map(|txid| OutPoint { txid, vout: 0 })
        .collect();
    (dir, hub, coins)
}

/// `hub`'s pool, reopened from disk with `txs` saved in it.
fn loaded_pool(dir: &TempDir, hub: &ChainHub, txs: &[&Transaction]) -> Arc<MempoolHub> {
    {
        let mut pool = rbitcoin_mempool::Mempool::open_or_create(dir.join("mp")).unwrap();
        for tx in txs {
            let vins: Vec<rbitcoin_mempool::VinAux> = tx
                .input
                .iter()
                .map(|i| rbitcoin_mempool::VinAux {
                    prev_txid: i.previous_output.txid,
                    vout: i.previous_output.vout,
                    script_hash: None,
                    create_fk: None,
                })
                .collect();
            pool.append_live_tx(
                tx,
                &tx.compute_txid(),
                &tx.compute_wtxid(),
                1_000,
                tx.weight().to_wu(),
                0,
                POOL_T0,
                &vins,
            )
            .unwrap();
        }
        pool.flush().unwrap();
    }
    let mp = MempoolHub::open(dir.join("mp"), Arc::clone(&hub.query)).unwrap();
    mp.mock_now
        .store(POOL_T0, std::sync::atomic::Ordering::Relaxed);
    mp.set_relay_enabled(true);
    assert!(hub.attach_mempool(mp).is_ok());
    let mp = Arc::clone(hub.mempool().unwrap());
    for tx in txs {
        assert!(mp.contains(&tx.compute_txid()), "loaded from disk");
    }
    mp
}

fn removed(mp: &MempoolHub) -> Vec<(Txid, &'static str)> {
    let mut rows: Vec<_> = mp
        .removed_rows()
        .rows
        .iter()
        .map(|r| (r.txid, r.reason.as_str()))
        .collect();
    rows.sort_unstable();
    rows
}

/// Core dropped a tx: it leaves with its in-pool descendants, one row each
/// with the reason, and one announcement names every script and outpoint
/// whose state changed. Others stay, and a tx that is not pooled is a no-op.
#[test]
fn a_tx_core_dropped_leaves_with_its_descendants() {
    let (dir, hub, coins) = coin_hub("core-removal", 2);
    let gone = pool_tx(coins[0]);
    let child = pool_tx(OutPoint::new(gone.compute_txid(), 0));
    let other = pool_tx(coins[1]);
    let mp = loaded_pool(&dir, &hub, &[&gone, &child, &other]);
    let mut announces = mp.subscribe_announces();

    assert_eq!(mp.remove_core_dropped(&gone.compute_txid()), 2);

    assert!(!mp.contains(&gone.compute_txid()));
    assert!(!mp.contains(&child.compute_txid()));
    assert!(mp.contains(&other.compute_txid()));
    let mut want = vec![
        (gone.compute_txid(), "peerdropped"),
        (child.compute_txid(), "peerdropped"),
    ];
    want.sort_unstable();
    assert_eq!(removed(&mp), want);

    let ann = announces.try_recv().expect("the removal is announced");
    let paid = rbitcoin_store::script_hash(&gone.output[0].script_pubkey.to_bytes());
    // One entry for each of the two txs, which pay the same script.
    assert_eq!(ann.removed_scripthashes, [paid, paid]);
    let mut touched = [
        coins[0],
        OutPoint::new(gone.compute_txid(), 0),
        OutPoint::new(child.compute_txid(), 0),
    ];
    touched.sort_unstable();
    assert_eq!(ann.outpoints[..], touched[..]);

    assert_eq!(mp.remove_core_dropped(&gone.compute_txid()), 0);
    assert_eq!(removed(&mp), want, "a repeat writes no row");
    assert!(announces.try_recv().is_err(), "a repeat announces nothing");
}

/// This node still owes the network its own txs: one no peer has asked for
/// yet, and one in isolated broadcast. Core dropping them does not end that.
/// Once isolated broadcast is off, only the unbroadcast one stays.
#[test]
fn own_txs_still_being_broadcast_stay() {
    let (dir, hub, coins) = coin_hub("core-removal-own", 2);
    let unsent = pool_tx(coins[0]);
    let isolated = pool_tx(coins[1]);
    let mp = loaded_pool(&dir, &hub, &[&unsent, &isolated]);
    mp.note_unbroadcast(unsent.compute_txid());
    mp.set_isolated_broadcast(true);
    mp.queue_isolated(isolated.compute_txid());

    assert_eq!(mp.remove_core_dropped(&unsent.compute_txid()), 0);
    assert_eq!(mp.remove_core_dropped(&isolated.compute_txid()), 0);
    assert!(mp.contains(&unsent.compute_txid()));
    assert!(mp.contains(&isolated.compute_txid()));
    assert!(removed(&mp).is_empty());

    mp.set_isolated_broadcast(false);
    assert_eq!(mp.remove_core_dropped(&unsent.compute_txid()), 0);
    assert_eq!(mp.remove_core_dropped(&isolated.compute_txid()), 1);
    assert_eq!(removed(&mp), [(isolated.compute_txid(), "peerdropped")]);
}

/// A removal decides under the pool write lock whether a tx is still being
/// broadcast. A mark from another thread waits for that lock, so it cannot
/// land between the decision and the removal and be dropped with the tx.
#[test]
fn an_unbroadcast_mark_waits_for_a_removal_in_progress() {
    let (dir, hub, coins) = coin_hub("core-removal-mark", 1);
    let tx = pool_tx(coins[0]);
    let txid = tx.compute_txid();
    let mp = loaded_pool(&dir, &hub, &[&tx]);
    std::thread::scope(|s| {
        let removal = mp.lock_write();
        let (started, start) = std::sync::mpsc::channel();
        let mark = s.spawn({
            let mp = &mp;
            move || {
                started.send(()).unwrap();
                mp.note_unbroadcast(txid);
            }
        });
        start.recv().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(!mp.is_unbroadcast(&txid), "the mark waits");
        drop(removal);
        mark.join().unwrap();
    });
    assert!(mp.is_unbroadcast(&txid));
    assert_eq!(mp.remove_core_dropped(&txid), 0);
}

/// Core's `sequence` body for `txid` with `label`, at mempool sequence 1.
fn sequence_body(txid: Txid, label: u8) -> Vec<u8> {
    let mut b = txid.to_byte_array().to_vec();
    b.reverse();
    b.push(label);
    b.extend(1u64.to_le_bytes());
    b
}

const FAST: FollowTiming = FollowTiming {
    retry: Duration::from_millis(1),
    settle: Duration::from_millis(1),
};

/// Core takes a dropped tx again and does not announce it to a peer it
/// announced it to before. The follower asks the `--connect` peer for a
/// reported tx the pool lacks, and not for one it has. An addrman peer is not
/// asked.
#[tokio::test]
async fn a_tx_core_took_again_is_asked_for() {
    use crate::mempool_sync::{asked_txids, connect_peer, drain, heartbeat, peer};
    use crate::zmq_sequence::{message, publisher};
    use rbitcoin_net::peers::PeerConnType;
    let (dir, hub, coins) = coin_hub("core-removal-again", 2);
    let again = pool_tx(coins[0]);
    let held = pool_tx(coins[1]);
    let mp = loaded_pool(&dir, &hub, &[&again, &held]);
    let hub = Arc::new(hub);
    let peers = PeerHub::new();
    let mut now = POOL_T0;
    peers.set_mock_now(now);
    let p = connect_peer(&peers, 1);
    p.mark_handshake_complete();
    let other = peer(&peers, 2, PeerConnType::OutboundFullRelay, true);
    other.mark_handshake_complete();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = rbitcoin_net::peer::PeerFollowState::new();
    let core = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let follower = tokio::spawn(follow_core_removals(
        Arc::clone(&hub),
        Arc::clone(&peers),
        core.local_addr().unwrap(),
        FAST,
    ));
    let (again, held) = (again.compute_txid(), held.compute_txid());
    let (conn, _) = core.accept().await.unwrap();
    publisher(conn, message(&sequence_body(again, b'R'), 0)).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while mp.contains(&again) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the removal is applied");
    let (conn, _) = core.accept().await.unwrap();
    let stream = [held, again]
        .iter()
        .zip(0..)
        .flat_map(|(txid, n)| message(&sequence_body(*txid, b'A'), n))
        .collect();
    publisher(conn, stream).await;

    let asked = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // Past the delay of an ask by txid, without waiting for it.
            now += 2;
            peers.set_mock_now(now);
            heartbeat(&hub, &out_tx, &mut follow, &p).await;
            let asked = asked_txids(&drain(&mut rx));
            if !asked.is_empty() {
                return asked;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the missing tx is asked for");
    assert_eq!(asked, [again.to_byte_array()]);
    assert!(other.mempool_sync.backlog().is_empty());
    follower.abort();
}

/// A mark that comes after the removal is not recorded: nothing would clear it
/// again, and it would keep a later copy of the tx in the pool.
#[test]
fn a_tx_that_left_the_pool_is_not_marked_unbroadcast() {
    let (dir, hub, coins) = coin_hub("core-removal-late-mark", 1);
    let tx = pool_tx(coins[0]);
    let txid = tx.compute_txid();
    let mp = loaded_pool(&dir, &hub, &[&tx]);
    assert_eq!(mp.remove_core_dropped(&txid), 1);
    mp.note_unbroadcast(txid);
    assert!(!mp.is_unbroadcast(&txid));
}

/// A dropped tx stays while a descendant is still being broadcast from here:
/// the child may be the fee bump that brings its parent back.
#[test]
fn a_parent_of_an_own_broadcast_stays() {
    let (dir, hub, coins) = coin_hub("core-removal-own-child", 1);
    let parent = pool_tx(coins[0]);
    let child = pool_tx(OutPoint::new(parent.compute_txid(), 0));
    let own = pool_tx(OutPoint::new(child.compute_txid(), 0));
    let mp = loaded_pool(&dir, &hub, &[&parent, &child, &own]);
    mp.note_unbroadcast(own.compute_txid());

    assert_eq!(mp.remove_core_dropped(&parent.compute_txid()), 0);
    for tx in [&parent, &child, &own] {
        assert!(mp.contains(&tx.compute_txid()));
    }
    assert!(removed(&mp).is_empty());
}

/// Core reports a replacement as the old tx removed and the new one added,
/// before it announces the new one. The old tx stays until the new one is
/// here, which then replaces it, and the pool records who replaced it.
#[test]
fn a_replacement_reported_ahead_is_recorded_as_one() {
    let (dir, hub, coins) = coin_hub("core-removal-rbf", 1);
    let old = pool_tx(coins[0]);
    let mut new = old.clone();
    new.output[0].value = bitcoin::Amount::from_sat(500_000);
    let mp = loaded_pool(&dir, &hub, &[&old]);
    let mut reports = Reports::default();
    let t0 = Instant::now();
    assert!(reports.note(t0, old.compute_txid(), Report::Removed));
    assert!(reports.note(t0, new.compute_txid(), Report::Added));

    act_on(
        &hub,
        &PeerHub::new(),
        &reports.take_until(t0 - Duration::from_secs(1)),
    );
    assert!(
        mp.contains(&old.compute_txid()),
        "waits for the replacement"
    );
    mp.admit_from(&new, TxOrigin::Relay(None))
        .expect("replaces");
    let due = reports.take_until(t0);
    assert_eq!(due.len(), 2);
    act_on(&hub, &PeerHub::new(), &due);

    let rows = mp.removed_rows().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].txid, old.compute_txid());
    assert_eq!(
        rows[0].reason,
        RemovalReason::Replaced {
            by: new.compute_txid()
        }
    );
    assert!(mp.contains(&new.compute_txid()));
}

/// A tx reported removed while it was still on its way here leaves once its
/// report is due.
#[test]
fn a_tx_that_arrives_after_its_removal_leaves() {
    let (dir, hub, coins) = coin_hub("core-removal-early", 1);
    let mut late = pool_tx(coins[0]);
    late.output[0].value = bitcoin::Amount::from_sat(500_000);
    let mp = loaded_pool(&dir, &hub, &[]);
    let mut reports = Reports::default();
    let t0 = Instant::now();
    assert!(reports.note(t0, late.compute_txid(), Report::Removed));
    mp.admit_from(&late, TxOrigin::Relay(None))
        .expect("arrives");
    act_on(&hub, &PeerHub::new(), &reports.take_until(t0));
    assert_eq!(removed(&mp), [(late.compute_txid(), "peerdropped")]);
}

/// Only the last report about a tx counts, at its own time, and one that
/// finds no room cancels the earlier one instead of leaving it to be applied.
#[test]
fn the_last_report_about_a_tx_counts() {
    let txid = |n: u64| {
        let mut b = [0u8; 32];
        b[..8].copy_from_slice(&n.to_le_bytes());
        Txid::from_byte_array(b)
    };
    let t0 = Instant::now();
    let t1 = t0 + Duration::from_secs(1);
    let mut reports = Reports::default();
    assert!(reports.note(t0, txid(1), Report::Removed));
    assert!(reports.note(t0, txid(2), Report::Added));
    assert!(reports.note(t1, txid(1), Report::Added));
    assert!(reports.note(t1, txid(2), Report::Removed));
    assert_eq!(reports.take_until(t0), []);
    assert_eq!(
        reports.take_until(t1),
        [(txid(1), Report::Added), (txid(2), Report::Removed)]
    );
    assert_eq!(reports.take_until(t1), []);

    for n in 0..MAX_REPORTS as u64 {
        assert!(reports.note(t0, txid(n), Report::Removed));
    }
    assert!(!reports.note(t0, txid(7), Report::Added));
    let due = reports.take_until(t0);
    assert_eq!(due.len(), MAX_REPORTS - 1);
    assert!(due.iter().all(|(t, _)| *t != txid(7)));
    assert!(reports.note(t0, txid(7), Report::Added), "room again");
}

/// A quiet topic is normal, so only keepalive notices a host that vanished.
#[tokio::test]
async fn the_connection_has_keepalive() {
    let core = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let conn = rbitcoin_net::core_removals::connect(core.local_addr().unwrap())
        .await
        .unwrap();
    assert!(socket2::SockRef::from(&conn).keepalive().unwrap());
}

/// The follower applies each reported removal, ignores an added tx, and
/// connects again when Core goes away, where the message numbers start over.
#[tokio::test]
async fn follower_applies_removals_and_reconnects() {
    use crate::zmq_sequence::{message, publisher};
    let (dir, hub, coins) = coin_hub("core-removal-follow", 3);
    let txs = [0, 1, 2].map(|i| pool_tx(coins[i]));
    let [first, second, added] = txs.each_ref().map(|t| t.compute_txid());
    let mp = loaded_pool(&dir, &hub, &txs.each_ref());
    let mut announces = mp.subscribe_announces();
    let core = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let follower = tokio::spawn(follow_core_removals(
        Arc::new(hub),
        PeerHub::new(),
        core.local_addr().unwrap(),
        FAST,
    ));

    for (gone, number) in [(first, 7), (second, 0)] {
        let (conn, _) = tokio::time::timeout(Duration::from_secs(10), core.accept())
            .await
            .expect("the follower connects")
            .unwrap();
        let stream = [
            message(&sequence_body(added, b'A'), number),
            message(&sequence_body(gone, b'R'), number + 1),
        ]
        .concat();
        publisher(conn, stream).await;
        let ann = tokio::time::timeout(Duration::from_secs(10), announces.recv())
            .await
            .expect("the removal is applied")
            .unwrap();
        assert_eq!(ann.txid, gone);
        assert!(!mp.contains(&gone));
    }
    assert!(mp.contains(&added));
    assert!(!follower.is_finished(), "a closed connection is retried");
    follower.abort();
}
