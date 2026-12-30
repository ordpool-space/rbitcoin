//! A fault in the scripthash index must not wedge the chain.
//!
//! The fault: the head of a big (extent) key
//! points at a page whose `ver` byte is gone, so every full read of the key
//! fails with `scripthash extent last page not ver=2`.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::{
    fixture_header as header, fixture_pay as pay, heavy_sh_extent_query, tear_sh_extent_head,
    tiny_query_labeled, FixtureChain, TempDir, SH_HEAVY_CREATES, SH_HEAVY_SCRIPT as KEY_SCRIPT,
};
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::HeaderRecord;

/// Creates on one key that move it from a slab to an extent chain
/// (`SH_MEGAKEY_MIN_FKS`). `tear_sh_extent_head` fails if the key is not one.
const HEAVY: u32 = SH_HEAVY_CREATES;

struct Chain {
    prev_fk: Fk,
    prev_hash: Option<[u8; 32]>,
    height: u32,
    seed: u32,
}

impl Chain {
    fn new() -> Self {
        Self {
            prev_fk: Fk::NULL,
            prev_hash: None,
            height: 0,
            seed: 1,
        }
    }

    /// Continue from the current confirmed tip.
    fn resync_to_tip(&mut self, q: &Query) {
        let tip = q.tip_height().unwrap();
        let (fk, rec) = q.header_at_height(tip).unwrap().unwrap();
        self.prev_fk = fk;
        self.prev_hash = Some(rec.hash);
        self.height = tip.0 + 1;
    }

    fn block(&mut self, q: &Query, n_txs: u32, nonce: u32) {
        let (h, txs) = self.make(n_txs, nonce);
        self.apply(q, &h, &txs);
    }

    /// Build the next block without connecting it.
    fn make(&mut self, n_txs: u32, nonce: u32) -> (HeaderRecord, Vec<TxApply>) {
        let txs: Vec<TxApply> = (0..n_txs)
            .map(|_| {
                self.seed += 1;
                pay(self.seed, KEY_SCRIPT)
            })
            .collect();
        (
            header(self.height, nonce, self.prev_fk, self.prev_hash, &txs),
            txs,
        )
    }

    fn apply(&mut self, q: &Query, h: &HeaderRecord, txs: &[TxApply]) {
        self.prev_fk = q.connect_block(Height(self.height), h, txs).unwrap();
        self.prev_hash = Some(h.hash);
        self.height += 1;
    }
}

fn tear_extent_head(q: &Query, key: &[u8; 32]) {
    tear_sh_extent_head(q, key);
}

/// Extent key, then 3 more txs on top (see [`heavy_sh_extent_query`]).
fn heavy_chain(label: &str) -> (TempDir, Query, Chain, [u8; 32]) {
    chain_over(heavy_sh_extent_query(label, 3))
}

/// Extent key as the tip block, so a test can connect its own next block.
fn heavy_head(label: &str) -> (TempDir, Query, Chain, [u8; 32]) {
    chain_over(heavy_sh_extent_query(label, 0))
}

fn chain_over((dir, q, key): (TempDir, Query, [u8; 32])) -> (TempDir, Query, Chain, [u8; 32]) {
    let mut c = Chain::new();
    c.resync_to_tip(&q);
    // Past the txids the fixture used.
    c.seed = 10_000;
    (dir, q, c, key)
}

/// A scripthash read that fails while collecting the unlink must not fail
/// the reorg. The index degrades and the tip still moves.
#[test]
fn history_read_error_on_disconnect_degrades_and_the_tip_moves() {
    let (_dir, q, _c, _key) = heavy_chain("sh-disconnect-history-read");
    let tip = q.tip_height().expect("tip").0;
    rbitcoin_store::scripthash::fail_next_history_stats();
    q.disconnect_tip()
        .expect("a history read fault does not wedge the reorg");
    assert_eq!(q.tip_height().map(|h| h.0), Some(tip - 1));
    let reason = q.sh_degraded_reason().unwrap_or_default();
    assert!(
        reason.contains("history page unreadable"),
        "the history read degrades the index: {reason}"
    );
    assert!(!q.sh_history_available());
}

#[test]
fn torn_head_disconnect_degrades_instead_of_wedging_and_rebuild_restores() {
    let (_dir, q, mut c, key) = heavy_chain("sh-degraded");
    assert!(q.sh_history_available());
    tear_extent_head(&q, &key);
    // The error a direct full read of the key returns.
    let err = q.store().scripthash.entries(&key).unwrap_err().to_string();
    assert!(err.contains("extent last page not ver=2"), "{err}");

    // The disconnect that used to wedge the chain now succeeds.
    q.disconnect_tip().expect("disconnect with torn SH head");
    assert_eq!(q.tip_height(), Some(Height(c.height - 2)));
    assert!(q.sh_degraded());
    assert!(q.sh_degraded_reason().unwrap().contains("not ver=2"));
    assert!(!q.sh_history_available());
    assert_eq!(q.sh_unavailable_message(), "scripthash index rebuilding");
    assert!(q.sh_degraded_marker_present());

    // The chain keeps moving both ways with SH deferred: a competing branch
    // off block 1 (the 2-block reorg that used to wedge the chain), then a disconnect.
    c.resync_to_tip(&q);
    c.block(&q, 2, 7);
    c.block(&q, 2, 7);
    assert_eq!(q.tip_height(), Some(Height(3)));
    q.disconnect_tip()
        .expect("second disconnect while degraded");
    assert!(q.sh_degraded());
    c.resync_to_tip(&q);

    // Rebuild restores a readable index that serves again.
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    assert!(!q.sh_degraded());
    assert!(q.sh_history_available());
    assert!(!q.sh_degraded_marker_present());
    let n = q.scripthash_create_count(&key).unwrap();
    assert!(n >= HEAVY, "rebuilt key holds the history, got {n}");
    q.store().scripthash.entries(&key).expect("key readable");

    // Appends flow again after the rebuild. The cold-pack rebuild stores the
    // 265 creates (260 confirmed + 5 unstrong from the 2 disconnected blocks)
    // as a Slab; the next block spills it to an Extent and auto-promotes to
    // ver=3, keeping only the 260 confirmed creates plus the 4 new ones (264).
    c.block(&q, 4, 9);
    assert!(q.store().scripthash.history_stats(&key).unwrap().is_some());
    assert_eq!(q.scripthash_create_count(&key).unwrap(), n - 5 + 4);
    c.block(&q, 4, 10);
    assert_eq!(q.scripthash_create_count(&key).unwrap(), n - 5 + 8);
    assert!(!q.rebuild_sh_if_degraded(None).unwrap(), "nothing to do");
}

#[test]
fn restart_with_degraded_marker_wipes_sh_at_open() {
    let (dir, q, _c, key) = heavy_chain("sh-degraded-restart");
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded_marker_present());
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(
        q.sh_degraded_marker_present(),
        "marker survives the restart"
    );
    assert!(q.startup_sh_rebuild(true).unwrap());
    assert!(!q.sh_degraded());
    assert!(q.store().scripthash.head_is_empty(), "head wiped at open");
    assert_eq!(q.store().scripthash.create_count(&key).unwrap(), 0);
    // The marker outlives the wipe: the replacement head is not sealed yet,
    // so a crash now must wipe again (see the next test for the seal).
    assert!(q.sh_degraded_marker_present(), "marker kept after the wipe");
}

/// The open-time wipe leaves `scripthash.degraded` in place. It goes only once
/// the cold rebuild has sealed a head and `include_hwm` is durable, so a kill
/// between the wipe and the seal wipes again instead of trusting a half head.
#[test]
fn open_wipe_keeps_the_marker_until_the_cold_rebuild_is_sealed() {
    let (dir, q, _c, key) = heavy_chain("sh-degraded-marker-life");
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    drop(q);

    // First open: wipe, then die before tip entry.
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.startup_sh_rebuild(true).unwrap());
    assert!(q.sh_degraded_marker_present());
    drop(q);

    // Second open: still marked, wipes again, and this time finishes.
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.sh_degraded_marker_present(), "marker survives the kill");
    assert!(q.startup_sh_rebuild(true).unwrap(), "wipes again");
    q.enter_direct_index_mode().unwrap();
    assert!(
        q.sh_degraded_marker_present(),
        "marker stays through the Direct start"
    );
    q.finalize_sh_runs().unwrap();
    assert!(
        !q.sh_degraded_marker_present(),
        "sealed head: marker removed"
    );
    assert!(
        q.store().scripthash.include_hwm() > 0,
        "include_hwm durable"
    );
    assert!(!q.startup_sh_rebuild(true).unwrap(), "healthy third start");
}

#[test]
fn force_rebuild_wipes_at_open_not_only_at_tip_entry() {
    let (_dir, q, _c, key) = heavy_chain("sh-force-open");
    assert!(q.store().scripthash.create_count(&key).unwrap() >= HEAVY);
    assert!(!q.startup_sh_rebuild(true).unwrap(), "no flag, no wipe");
    q.set_sh_force_rebuild(true);
    assert!(
        !q.startup_sh_rebuild(false).unwrap(),
        "shindex off: untouched"
    );
    assert!(q.startup_sh_rebuild(true).unwrap());
    assert_eq!(q.store().scripthash.create_count(&key).unwrap(), 0);
}

#[test]
fn sh_disabled_message_stays_for_shindex_off() {
    let (_dir, q) = tiny_query_labeled("sh-off");
    q.set_sh_index_enabled(false);
    assert!(!q.sh_history_available());
    assert_eq!(q.sh_unavailable_message(), "scripthash index disabled");
}

/// The write-behind append hits the same torn head. It used to halt the node
/// (`request_sh_writebehind_halt`); now the block connects and SH degrades.
#[test]
fn torn_head_append_degrades_instead_of_failing_the_block() {
    let (_dir, q, mut c, key) = heavy_chain("sh-degraded-append");
    tear_extent_head(&q, &key);
    c.block(&q, 2, 3);
    assert_eq!(
        q.tip_height(),
        Some(Height(c.height - 1)),
        "block connected"
    );
    assert!(q.sh_degraded());
    assert!(q.sh_degraded_reason().unwrap().contains("write-behind"));
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    assert!(q.sh_history_available());
    assert!(q.scripthash_create_count(&key).unwrap() >= HEAVY);
}

fn history_txids(q: &Query, key: &[u8; 32]) -> Vec<[u8; 32]> {
    let mut v: Vec<[u8; 32]> = q
        .scripthash_history(key)
        .unwrap()
        .into_iter()
        .map(|r| r.txid)
        .collect();
    v.sort();
    v
}

fn txids(txs: &[TxApply]) -> Vec<[u8; 32]> {
    let mut v: Vec<[u8; 32]> = txs.iter().map(|t| t.tx.txid).collect();
    v.sort();
    v
}

fn unique(v: &[[u8; 32]]) -> bool {
    let mut w = v.to_vec();
    w.dedup();
    w.len() == v.len()
}

/// A block that connects after the rebuild's Class A collect is left to the
/// write-behind re-arm. It is in history from the moment the rebuild admits
/// readers again, not only after that re-arm.
#[test]
fn rebuild_admits_readers_with_the_degraded_gap_indexed() {
    let (_dir, q, mut c, key) = heavy_chain("sh-degraded-gap");
    tear_extent_head(&q, &key);
    c.block(&q, 2, 3);
    assert!(q.sh_degraded());
    let (h, gap) = c.make(3, 4);
    let rebuild = q.begin_sh_rebuild(None).unwrap().expect("degraded rebuild");
    rebuild.drain_and_wipe(None).unwrap();
    rebuild.collect(None).unwrap();
    c.apply(&q, &h, &gap);
    let mut first = None;
    rebuild
        .publish_observed(|q| {
            assert!(q.sh_history_available(), "readers admitted at serving");
            first = Some(history_txids(q, &key));
        })
        .unwrap();
    let first = first.expect("the serving observer ran");
    for t in txids(&gap) {
        assert!(
            first.contains(&t),
            "a degraded-window tx is missing at serving"
        );
    }
    assert_eq!(first, history_txids(&q, &key), "serving history is final");
    // The re-armed jobs then apply once.
    q.release_queued_sh_writebehind();
    q.apply_sh_pending().unwrap();
    let applied = history_txids(&q, &key);
    assert!(unique(&applied), "a re-armed job applied twice");
    assert_eq!(applied, first, "history after the apply");
    assert_eq!(
        q.sh_indexed_through_height(),
        q.tip_height().map(|h| h.0),
        "applied through the tip"
    );
}

/// Gap 3: a block disconnected while degraded leaves its creates in the
/// rebuilt index (Class A keeps the orphan tx). Readers must not see them, and
/// reconnecting the same block must not double them.
#[test]
fn orphan_creates_from_degraded_disconnect_are_invisible_and_reconnect_is_exact() {
    let (_dir, q, mut c, key) = heavy_head("sh-degraded-orphan");
    let (h2, txs2) = c.make(3, 0);
    c.apply(&q, &h2, &txs2);
    let base = history_txids(&q, &key).len();
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());
    assert!(q.rebuild_sh_if_degraded(None).unwrap());

    // Orphans: stored in the rebuilt index, invisible to every reader.
    let after = history_txids(&q, &key);
    assert_eq!(after.len(), base - 3, "orphans leaked into history");
    for t in txids(&txs2) {
        assert!(!after.contains(&t), "orphan tx in history");
    }
    let tip = q.tip_height().unwrap();
    assert_eq!(
        q.scripthash_listunspent(&key).unwrap().len(),
        base - 3,
        "listunspent leaked orphans"
    );

    // Reconnect the very same block.
    c.height = tip.0 + 1;
    let (fk, rec) = q.header_at_height(tip).unwrap().unwrap();
    c.prev_fk = fk;
    c.prev_hash = Some(rec.hash);
    c.apply(&q, &h2, &txs2);
    let again = history_txids(&q, &key);
    assert!(unique(&again), "reconnect duplicated history rows");
    assert_eq!(again.len(), base, "history after reconnect");
    for t in txids(&txs2) {
        assert!(again.contains(&t), "reconnected tx missing");
    }
    assert_eq!(
        q.scripthash_listunspent(&key).unwrap().len(),
        base,
        "listunspent after reconnect"
    );
    assert!(q.store().scripthash.entries(&key).is_ok());
}

/// Gap 3b: the orphaned txs re-confirm in a competing block (the usual reorg
/// shape: same txids, different header). The rebuilt index holds the orphan
/// fk; the reconnect may allocate another. Each tx must show up once.
#[test]
fn orphan_txs_reconfirmed_in_competing_block_show_once() {
    let (_dir, q, mut c, key) = heavy_head("sh-degraded-orphan2");
    let (h2, txs2) = c.make(3, 0);
    c.apply(&q, &h2, &txs2);
    let base = history_txids(&q, &key).len();
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());
    // Competing block at the same height, same txs, different nonce.
    c.resync_to_tip(&q);
    let h2b = header(c.height, 77, c.prev_fk, c.prev_hash, &txs2);
    c.apply(&q, &h2b, &txs2);
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    let h = history_txids(&q, &key);
    assert!(unique(&h), "duplicate rows after competing-block reconfirm");
    assert_eq!(h.len(), base);
    assert_eq!(q.scripthash_listunspent(&key).unwrap().len(), base);
    // One more block still appends cleanly after the rebuild.
    c.block(&q, 2, 5);
    assert_eq!(history_txids(&q, &key).len(), base + 2);
    // And a reorg off that block once healthy goes through the normal unlink.
    q.disconnect_tip().unwrap();
    assert!(!q.sh_degraded());
    assert_eq!(history_txids(&q, &key).len(), base);
}

/// Gap 4: a reorg while the rebuild is running. `stage` is the window between
/// rebuild phases where the test disconnects the tip and connects a competing
/// block with different txs. The rebuilt index must equal the final best chain.
fn reorg_during_rebuild(stage: &'static str) {
    let (_dir, q, mut c, key) = heavy_head(&format!("sh-degraded-reorg-{stage}"));
    let (h2, txs2) = c.make(3, 0);
    c.apply(&q, &h2, &txs2);
    let before = history_txids(&q, &key).len();
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());

    // Competing block at height 2 (new txs), then one on top, between rebuild phases.
    c.resync_to_tip(&q);
    let mut comp: Vec<TxApply> = Vec::new();
    let rebuild = q.begin_sh_rebuild(None).unwrap().expect("degraded rebuild");
    rebuild.drain_and_wipe(None).unwrap();
    let mut apply_comp = || {
        // Connect two blocks, then reorg the top one away for a third.
        let (ha, ta) = c.make(2, 11);
        c.apply(&q, &ha, &ta);
        let (hb, tb) = c.make(2, 12);
        c.apply(&q, &hb, &tb);
        q.disconnect_tip().unwrap();
        c.resync_to_tip(&q);
        let (hc, tc) = c.make(4, 13);
        c.apply(&q, &hc, &tc);
        comp.extend(ta);
        comp.extend(tc);
    };
    if stage == "after_wipe" {
        apply_comp();
    }
    rebuild.collect(None).unwrap();
    if stage == "after_collect" {
        apply_comp();
    }
    rebuild.publish().unwrap();

    let want = {
        // Best chain now: blocks 0, 1 (HEAVY+1 txs) + comp (2 + 4).
        before - 3 + comp.len()
    };
    let got = history_txids(&q, &key);
    assert!(unique(&got), "duplicate rows");
    assert_eq!(
        got.len(),
        want,
        "history after reorg during rebuild ({stage})"
    );
    for t in txids(&comp) {
        assert!(got.contains(&t), "competing tx missing");
    }
    assert!(!q.sh_degraded());
    assert_eq!(q.scripthash_listunspent(&key).unwrap().len(), want);
    // Tip-follow still works afterwards.
    c.block(&q, 2, 21);
    assert_eq!(history_txids(&q, &key).len(), want + 2);
}

#[test]
fn reorg_after_wipe_during_rebuild() {
    reorg_during_rebuild("after_wipe");
}

#[test]
fn reorg_after_collect_during_rebuild() {
    reorg_during_rebuild("after_collect");
}

/// Gap 5: SIGKILL mid-rebuild. Dropping `ShRebuild` at the two points where it
/// is between steps (tables wiped; tables wiped and refilled) leaves the
/// marker and the half-built tables exactly as a kill would. The
/// restart path (`startup_sh_rebuild` wipes on the marker, then the cold build
/// runs) must come back to the exact chain history. That the marker survives a
/// real reopen is `restart_with_degraded_marker_wipes_sh_at_open`.
fn crash_mid_rebuild(stage: &'static str) {
    let (_dir, q, mut c, key) = heavy_chain(&format!("sh-degraded-crash-{stage}"));
    let want = history_txids(&q, &key).len();
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    c.resync_to_tip(&q);
    c.block(&q, 3, 5);
    assert!(q.sh_degraded());

    let rebuild = q.begin_sh_rebuild(None).unwrap().expect("degraded rebuild");
    rebuild.drain_and_wipe(None).unwrap();
    if stage == "after_collect" {
        rebuild.collect(None).unwrap();
    }
    assert!(q.sh_degraded_marker_present(), "marker present mid-rebuild");
    drop(rebuild);
    // Killed: still degraded, marker still there, nothing served.
    assert!(q.sh_degraded());
    assert!(q.sh_degraded_marker_present());
    assert!(!q.sh_history_available());

    // Restart: wipe on the marker, then the cold build.
    assert!(q.startup_sh_rebuild(true).unwrap(), "wipes at open");
    assert!(q.sh_degraded_marker_present(), "marker kept until sealed");
    assert!(!q.sh_degraded());
    q.enter_direct_index_mode().unwrap();
    q.finalize_sh_runs().unwrap();
    assert!(!q.sh_degraded_marker_present());
    q.enter_tip_index_mode();
    assert!(q.sh_history_available());
    let got = history_txids(&q, &key);
    assert!(unique(&got));
    assert_eq!(got.len(), want, "history after kill + restart");
    q.store().scripthash.entries(&key).expect("readable");
    c.block(&q, 2, 31);
    assert_eq!(history_txids(&q, &key).len(), want + 2);
}

#[test]
fn crash_after_wipe_mid_rebuild_recovers_on_restart() {
    crash_mid_rebuild("after_wipe");
}

#[test]
fn crash_after_collect_mid_rebuild_recovers_on_restart() {
    crash_mid_rebuild("after_collect");
}

/// Gap 2: requests that passed the 503 gate keep reading while the index
/// tears, degrades, wipes and rebuilds underneath them.
///
/// The contract, with no fault window: a reader that holds the read guard for
/// its whole read and finds the guard still valid afterwards saw a state the
/// chain really had (a length from `allowed`, no duplicate rows). A read the
/// fault overlapped, whether it errored on the torn key, saw the unlink batch, or
/// finished after the flag was set, gets an invalid guard, which the Esplora
/// and Electrum handlers answer as a 503. A valid guard with an `Err` is a bug.
#[test]
fn readers_through_degrade_wipe_and_rebuild_see_a_real_state_or_503() {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    let (_dir, q, mut c, key) = heavy_chain("sh-degraded-stress");
    let q = Arc::new(q);
    let h = history_txids(&q, &key).len();
    // Healthy, after the disconnect and rebuild, then each block connected on top.
    let allowed: Arc<HashSet<usize>> = Arc::new(HashSet::from([h, h - 3, h - 1, h + 2]));
    let stop = Arc::new(AtomicBool::new(false));
    let (judged, refused) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let bad = Arc::new(Mutex::new(Vec::<String>::new()));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (q, stop, allowed) = (q.clone(), stop.clone(), allowed.clone());
            let (judged, refused, bad) = (judged.clone(), refused.clone(), bad.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    // The server gate: a request holds the guard for its whole read.
                    let Some(guard) = q.sh_read_enter() else {
                        refused.fetch_add(1, Ordering::Relaxed);
                        std::thread::yield_now();
                        continue;
                    };
                    let res = q.scripthash_history(&key);
                    if !guard.still_valid() {
                        refused.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    judged.fetch_add(1, Ordering::Relaxed);
                    match res {
                        Err(e) => bad.lock().unwrap().push(format!("valid guard, error {e}")),
                        Ok(rows) => {
                            let mut ids: Vec<[u8; 32]> = rows.iter().map(|r| r.txid).collect();
                            ids.sort();
                            let n = ids.len();
                            ids.dedup();
                            if ids.len() != n {
                                bad.lock().unwrap().push(format!("duplicate rows n={n}"));
                            } else if !allowed.contains(&n) {
                                bad.lock().unwrap().push(format!("torn length {n}"));
                            }
                        }
                    }
                }
            })
        })
        .collect();

    // Run until the readers have judged some healthy reads, then break the
    // index, then until they have judged some after the rebuild.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let judged_past = |n: u64| {
        while judged.load(Ordering::Relaxed) < n {
            assert!(std::time::Instant::now() < deadline, "readers stalled");
            std::thread::yield_now();
        }
    };
    judged_past(20);
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    let at_rebuild = judged.load(Ordering::Relaxed);
    c.resync_to_tip(&q);
    c.block(&q, 2, 40);
    c.block(&q, 3, 50);
    judged_past(at_rebuild + 20);
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().expect("reader thread panicked");
    }
    eprintln!(
        "STRESS judged={} refused_or_overlapped={} bad={:?}",
        judged.load(Ordering::Relaxed),
        refused.load(Ordering::Relaxed),
        bad.lock().unwrap()
    );
    assert!(bad.lock().unwrap().is_empty(), "{:?}", bad.lock().unwrap());
}

/// Gap 2, deterministic: a request that passed the gate before the index
/// degraded holds a read guard. The wipe waits for it (it never runs with a
/// reader in flight), and the reader's guard says the read overlapped the
/// fault. New requests are refused meanwhile and nothing leaks.
#[test]
fn rebuild_wipe_waits_for_in_flight_readers() {
    use std::sync::Arc;
    let (_dir, q, _c, key) = heavy_chain("sh-degraded-drain");
    let q = Arc::new(q);
    let guard = q.sh_read_enter().expect("healthy index admits a reader");
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());
    assert!(q.sh_read_enter().is_none(), "degraded: refused");
    assert_eq!(
        q.sh_readers_in_flight(),
        1,
        "refused attempt leaked a count"
    );

    // Nor does it move the count: the last reader out takes a lock and wakes
    // the rebuild, which a busy client would make every refusal do.
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..200_000 {
                assert!(q.sh_read_enter().is_none());
            }
            done.store(true, std::sync::atomic::Ordering::Release);
        });
        while !done.load(std::sync::atomic::Ordering::Acquire) {
            assert_eq!(q.sh_readers_in_flight(), 1, "a refusal was counted");
        }
    });

    let q2 = q.clone();
    let t = std::thread::spawn(move || {
        let rebuild = q2.begin_sh_rebuild(None)?.expect("degraded rebuild");
        rebuild.drain_and_wipe(None)?;
        assert_eq!(
            q2.sh_readers_in_flight(),
            0,
            "the wipe ran with a reader in flight"
        );
        rebuild.collect(None)?;
        rebuild.publish()?;
        Ok::<bool, rbitcoin_query::QueryError>(true)
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !q.sh_drain_waiting() {
        assert!(
            std::time::Instant::now() < deadline,
            "rebuild never reached the reader drain"
        );
        std::thread::yield_now();
    }
    assert!(
        !guard.still_valid(),
        "a read that spans the degrade must not be answered"
    );
    drop(guard);
    assert!(t.join().unwrap().unwrap());
    let g = q.sh_read_enter().expect("serves again after the rebuild");
    assert!(g.still_valid(), "a read after the rebuild is valid");
    drop(g);
    // Neither the refused attempt nor the drain leaked a count: a second
    // degrade and rebuild goes straight through.
    q.mark_sh_degraded("again");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
}

/// The wipe waits for a reader as long as it takes, but not past a stop: a
/// shutdown must not hang behind a stuck request, and the wipe must not run
/// with the reader still there.
#[test]
fn rebuild_waiting_for_a_reader_gives_way_to_stop() {
    let (_dir, q, _c, _key) = heavy_chain("sh-degraded-drain-stop");
    let _guard = q.sh_read_enter().unwrap();
    let hwm_before = q.store().scripthash.include_hwm();
    assert!(hwm_before > 0);
    q.mark_sh_degraded("fault");
    let stop = std::sync::atomic::AtomicBool::new(true);
    let err = q.rebuild_sh_if_degraded(Some(&stop)).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Cancelled(_)),
        "{err}"
    );
    assert_eq!(
        q.store().scripthash.include_hwm(),
        hwm_before,
        "wiped with a reader in flight"
    );
    assert!(q.store().scripthash.has_durable_index());
    assert!(q.sh_degraded(), "cancel leaves the index degraded");
}

/// Gap 1: a history, listunspent or count read that trips over the torn key
/// latches the degraded state itself. Until then every other address answered
/// and the supervisor never started. The 503 holds until the replacement head
/// is published.
#[test]
fn read_of_a_torn_key_latches_degraded_and_keeps_the_503_until_rebuilt() {
    type Read = fn(&Query, &[u8; 32]) -> bool;
    let reads: [(&str, Read); 3] = [
        ("history", |q, k| q.scripthash_history(k).is_err()),
        ("listunspent", |q, k| q.scripthash_listunspent(k).is_err()),
        ("create_count", |q, k| q.scripthash_create_count(k).is_err()),
    ];
    for (name, read_fails) in reads {
        // A cold pack stores the rebuilt key as a slab, so each read tears a fresh extent.
        let (_dir, q, _c, key) = heavy_chain(&format!("sh-degraded-read-latch-{name}"));
        let healthy = history_txids(&q, &key).len();
        tear_extent_head(&q, &key);
        let guard = q
            .sh_read_enter()
            .expect("admitted before the read finds the tear");
        assert!(!q.sh_degraded(), "{name}: nothing has touched the key yet");
        assert!(read_fails(&q, &key), "{name}: the torn key must fail");
        assert!(q.sh_degraded(), "{name}: the failed read latches");
        assert!(
            !guard.still_valid(),
            "{name}: the reader that hit it is refused"
        );
        assert!(q.sh_degraded_reason().unwrap().contains("not ver=2"));
        assert!(q.sh_degraded_marker_present(), "{name}");
        drop(guard);
        assert!(q.sh_read_enter().is_none(), "{name}: every address is 503");
        assert_eq!(q.sh_unavailable_message(), "scripthash index rebuilding");
        assert!(q.rebuild_sh_if_degraded(None).unwrap(), "{name}");
        assert_eq!(history_txids(&q, &key).len(), healthy, "{name}: rebuilt");
    }
}

/// A fault latches only when a second read, with the appender held out, fails
/// too. An append rewrites a slab in place, so a read can land in it and see
/// a torn row that is gone on the next read; wiping the index for that would
/// be a rebuild per race. Errors that are not the tables' are not retried.
#[test]
fn a_transient_read_fault_does_not_degrade_but_a_persistent_one_does() {
    use rbitcoin_store::StoreError;
    use std::cell::Cell;
    let (_dir, q, _c, _key) = heavy_chain("sh-degraded-transient");
    let calls = Cell::new(0u32);
    let flaky = || {
        calls.set(calls.get() + 1);
        if calls.get() == 1 {
            Err(StoreError::Corrupt("fk stream null first fk"))
        } else {
            Ok(7u32)
        }
    };
    assert_eq!(q.sh_read_latching(flaky).unwrap(), 7);
    assert_eq!(calls.get(), 2, "read again after the fault");
    assert!(!q.sh_degraded(), "a fault that cleared is not the index's");

    calls.set(0);
    let broken = || -> Result<u32, StoreError> {
        calls.set(calls.get() + 1);
        Err(StoreError::Corrupt("extent last page not ver=2"))
    };
    assert!(q.sh_read_latching(broken).is_err());
    assert_eq!(calls.get(), 2);
    assert!(q.sh_degraded(), "a fault that holds still latches");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());

    calls.set(0);
    let refused = || -> Result<u32, StoreError> {
        calls.set(calls.get() + 1);
        Err(StoreError::Rejected("cap"))
    };
    assert!(q.sh_read_latching(refused).is_err());
    assert_eq!(calls.get(), 1, "not a table fault: no retry");
    assert!(!q.sh_degraded());
}

/// Gap 4: only a scripthash `Corrupt` or I/O error degrades the index. Any
/// other write-behind failure stays on the halt path, which requeues the job.
#[test]
fn only_a_scripthash_fault_degrades_the_write_behind() {
    use rbitcoin_store::StoreError;
    let (_dir, q, _c, _key) = heavy_chain("sh-degraded-classify");
    let io = || {
        StoreError::io(
            std::path::Path::new("scripthash.body"),
            std::io::Error::other("EIO"),
        )
    };
    for e in [StoreError::Corrupt("extent"), io()] {
        assert!(
            !q.settle_sh_apply(Height(1), Err(e)).unwrap(),
            "dropped job"
        );
        assert!(q.sh_degraded());
        q.mark_sh_degraded("reset");
        assert!(q.rebuild_sh_if_degraded(None).unwrap());
    }
    for e in [
        StoreError::Cancelled("stop"),
        StoreError::BudgetFull("sq"),
        StoreError::NotFound,
    ] {
        let msg = e.to_string();
        let err = q.settle_sh_apply(Height(1), Err(e)).unwrap_err();
        assert_eq!(err.to_string(), msg, "passed through to the halt path");
        assert!(!q.sh_degraded(), "{msg} must not degrade the index");
    }
    assert!(q.settle_sh_apply(Height(1), Ok(())).unwrap());
}

/// Gap 6: the unlink batch rewrites keys before it returns, so for its whole
/// run readers are held off, and a read that overlapped it fails its guard.
/// A batch that works lets readers back in. One that fails leaves them out.
#[test]
fn unlink_batch_holds_readers_off_and_fails_overlapping_reads() {
    {
        let (_dir, q, _c, _key) = heavy_chain("sh-degraded-freeze");
        let before = q.sh_read_enter().expect("reader before freeze");
        let _freeze = q.freeze_sh_readers();
        assert!(!before.still_valid(), "invalidated immediately on freeze");
        assert_eq!(q.sh_served_through(&before), None, "refused while frozen");
        assert!(q.sh_read_enter().is_none(), "refused while frozen");
        assert!(!q.sh_history_available());
        assert_eq!(q.sh_unavailable_message(), "scripthash index updating");
    }
    let (_dir, q, _c, key) = heavy_chain("sh-degraded-freeze-disc");
    let in_flight = q.sh_read_enter().expect("reader before the batch");
    q.disconnect_tip().unwrap();
    assert!(!in_flight.still_valid(), "the read spanned the batch");
    drop(in_flight);
    assert!(!q.sh_degraded(), "the batch worked");
    let g = q
        .sh_read_enter()
        .expect("readers return after a good batch");
    assert!(g.still_valid());
    drop(g);

    // A failing batch keeps them out: the flag takes over from the freeze.
    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());
    assert!(
        q.sh_read_enter().is_none(),
        "still refused after the failure"
    );
    assert_eq!(q.sh_unavailable_message(), "scripthash index rebuilding");
}

/// The freeze outlives the unlink batch: from the batch until the strong bits
/// are cleared the tip has shrunk but the creates are gone from the index, so a
/// reader entering then (with a guard that is still valid) must be refused, for
/// a good batch and a failed one alike. Readers return after a good one.
#[test]
fn readers_stay_out_until_the_strong_bits_are_cleared() {
    let (_dir, q, _c, key) = heavy_chain("sh-degraded-window");
    q.disconnect_tip().unwrap();
    assert!(!q.sh_degraded());
    assert!(!q.sh_frozen(), "released after the strong bits");
    let g = q.sh_read_enter().expect("readers return");
    assert!(g.still_valid());
    drop(g);

    // Failing the `strong_tx` flush before `window.release()` drops `ShFreeze`
    // unreleased, proving the freeze stays held across shrink and unstrong.
    #[cfg(debug_assertions)]
    {
        let (_dir2, q2, _c2, _key2) = heavy_chain("sh-degraded-window-fault");
        let h_strong = q2.store().strong_tx.table.file.io_handle();
        let fault = rbitcoin_store::io_handle::FaultGuard::handle(h_strong);
        rbitcoin_store::io_handle::arm_fail_flush(h_strong, 1);
        assert!(q2.disconnect_tip().is_err());
        drop(fault);
        assert!(
            q2.sh_degraded(),
            "unreleased freeze degrades on flush failure"
        );
        assert!(
            q2.sh_degraded_reason()
                .as_deref()
                .is_some_and(|r| r.contains("unlink window")),
            "{:?}",
            q2.sh_degraded_reason()
        );
        assert!(q2.sh_read_enter().is_none());
    }

    tear_extent_head(&q, &key);
    q.disconnect_tip().unwrap();
    assert!(q.sh_degraded());
    assert!(q.sh_read_enter().is_none(), "a failed batch stays refused");
}

/// The served height is answered only under a guard nothing outran. A
/// disconnect, a degrade, or an active freeze after the guard was taken is
/// refused.
#[test]
fn sh_served_through_refuses_a_guard_that_spanned_a_change() {
    let (_dir, q) = tiny_query_labeled("sh-served-guard");
    let mut c = Chain::new();
    for nonce in 0..3 {
        c.block(&q, 1, nonce);
    }
    let tip = q.tip_height().unwrap().0;
    let before = q.sh_read_enter().expect("healthy index admits a reader");
    assert_eq!(q.sh_served_through(&before), Some((tip, true)));

    q.disconnect_tip().unwrap();
    assert_eq!(q.sh_served_through(&before), None, "after the release");

    let after = q.sh_read_enter().expect("readers return");
    assert_eq!(q.sh_served_through(&after), Some((tip - 1, true)));
    q.mark_sh_degraded("test fault");
    assert_eq!(q.sh_served_through(&after), None, "degraded since");

    let (_dir2, q2) = tiny_query_labeled("sh-served-guard-freeze");
    let mut c2 = Chain::new();
    c2.block(&q2, 1, 0);
    let g = q2.sh_read_enter().expect("healthy index admits a reader");
    let _freeze = q2.freeze_sh_readers();
    assert!(!g.still_valid(), "stale while freeze is held");
    assert_eq!(q2.sh_served_through(&g), None, "refused while frozen");
}

/// A freeze that ends without `release` (the disconnect bailed out between the
/// unlink and the strong-bit clear) leaves the index degraded.
#[test]
fn an_abandoned_unlink_window_degrades_the_index() {
    let (_dir, q, _c, _key) = heavy_chain("sh-degraded-abandon");
    let f = q.freeze_sh_readers();
    assert!(q.sh_frozen());
    drop(f);
    assert!(!q.sh_frozen());
    assert!(q.sh_degraded(), "unreleased freeze degrades");
    assert!(q.sh_read_enter().is_none());
}

/// Gap 7: the marker is published like the store's other small durable files
/// (synced temp file, rename, directory fsync) and goes only after the
/// replacement head's SEAL and `include_hwm` are durable, which takes a
/// directory fsync on both directories those two files live in.
#[test]
fn marker_is_published_durably_and_removed_after_the_head_is_durable() {
    let (dir, q, _c, key) = heavy_chain("sh-degraded-durable");
    let store = q.store().path().to_path_buf();
    let runs = store.join("scripthash.runs");
    rbitcoin_store::file::arm_fsync_dir_trace();
    q.mark_sh_degraded("fault");
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(
        synced.contains(&store),
        "marker rename needs a directory fsync"
    );
    assert!(
        !store.join("scripthash.degraded.tmp").exists(),
        "no temp file left behind"
    );
    assert_eq!(
        std::fs::read(store.join("scripthash.degraded")).unwrap(),
        b"fault"
    );

    // The rebuild removes the marker only after both dirs were synced.
    rbitcoin_store::file::arm_fsync_dir_trace();
    let rebuild = q.begin_sh_rebuild(None).unwrap().expect("degraded rebuild");
    rebuild.drain_and_wipe(None).unwrap();
    rebuild.collect(None).unwrap();
    assert!(q.sh_degraded_marker_present());
    rebuild.publish().unwrap();
    let synced = rbitcoin_store::file::take_fsynced_dirs();
    assert!(synced.contains(&runs), "SEAL dir synced: {synced:?}");
    assert_eq!(
        synced.last(),
        Some(&store),
        "the marker's removal is the last thing synced"
    );
    assert!(!q.sh_degraded_marker_present());
    assert!(q.store().scripthash.include_hwm() > 0);
    assert!(q.scripthash_create_count(&key).unwrap() >= HEAVY);
    drop(dir);
}

/// Gap 9: the supervisor's retry wait ends at `stop`. A failed rebuild used to
/// hold process exit for the whole backoff (5 s, growing to 300 s).
#[cfg(debug_assertions)]
#[test]
fn supervisor_retry_wait_ends_at_stop() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    let (_dir, q, _c, _key) = heavy_chain("sh-degraded-sup-stop");
    let q = Arc::new(q);
    let h_ovf = q.store().scripthash.ovf_file().io_handle();
    let fault = rbitcoin_store::io_handle::FaultGuard::handle(h_ovf);
    rbitcoin_store::io_handle::arm_fail_flush(h_ovf, 1000);
    q.mark_sh_degraded("fault");
    let stop = Arc::new(AtomicBool::new(false));
    let t = rbitcoin_query::spawn_sh_rebuild_supervisor(q.clone(), stop.clone());
    // The first pass hit the armed flush fault: the backoff wait is next.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while q.sh_rebuild_failures() == 0 {
        assert!(std::time::Instant::now() < deadline, "no rebuild pass ran");
        std::thread::yield_now();
    }
    let t0 = std::time::Instant::now();
    stop.store(true, Ordering::Relaxed);
    t.join().unwrap();
    drop(fault);
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(2),
        "stop waited out the backoff: {:?}",
        t0.elapsed()
    );
    assert!(q.sh_degraded(), "a failed rebuild leaves it degraded");
}

/// The supervisor rebuilds a latched fault on its own and stops when told.
#[test]
fn supervisor_rebuilds_a_latched_fault_and_stops() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    let (_dir, q, _c, key) = heavy_chain("sh-degraded-sup");
    let q = Arc::new(q);
    tear_extent_head(&q, &key);
    assert!(q.scripthash_history(&key).is_err(), "the read latches");
    let stop = Arc::new(AtomicBool::new(false));
    let t = rbitcoin_query::spawn_sh_rebuild_supervisor(q.clone(), stop.clone());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while q.sh_degraded() {
        assert!(
            std::time::Instant::now() < deadline,
            "supervisor never rebuilt"
        );
        std::thread::yield_now();
    }
    stop.store(true, Ordering::Relaxed);
    t.join().unwrap();
    assert!(q.scripthash_create_count(&key).unwrap() >= HEAVY);
}

/// One supervisor pass: auto-rebuild off leaves the index for a restart, a
/// failure doubles the backoff, a success resets it, and a degraded flag with
/// no index to rebuild neither spins nor changes the backoff.
#[test]
fn supervisor_pass_branches() {
    use rbitcoin_query::sh_degraded::sh_rebuild_pass;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;
    let (_dir, q, _c, _key) = heavy_chain("sh-degraded-pass");
    let stop = AtomicBool::new(false);
    let mut backoff = Duration::from_millis(1);
    q.mark_sh_degraded("fault");
    q.set_sh_auto_rebuild(false);
    sh_rebuild_pass(&q, &stop, &mut backoff);
    assert!(q.sh_degraded(), "auto-rebuild off: left for a restart");
    q.set_sh_auto_rebuild(true);
    #[cfg(debug_assertions)]
    {
        let h_ovf = q.store().scripthash.ovf_file().io_handle();
        let fault = rbitcoin_store::io_handle::FaultGuard::handle(h_ovf);
        rbitcoin_store::io_handle::arm_fail_flush(h_ovf, 1);
        sh_rebuild_pass(&q, &stop, &mut backoff);
        drop(fault);
        assert!(q.sh_degraded());
        assert_eq!(
            backoff,
            Duration::from_millis(2),
            "failure doubles the wait"
        );
    }
    sh_rebuild_pass(&q, &stop, &mut backoff);
    assert!(!q.sh_degraded());
    assert_eq!(backoff, Duration::from_secs(5), "success resets it");
    q.set_sh_index_enabled(false);
    q.mark_sh_degraded("no index");
    sh_rebuild_pass(&q, &stop, &mut backoff);
    assert!(q.sh_degraded());
    assert_eq!(backoff, Duration::from_secs(5));
}

/// An unlink that fails after its undo record is published leaves the record
/// armed. The wipe resets the bodies, so it must disarm the record too: the
/// next open would otherwise reject it as "not a page", after the rebuild
/// removed the marker that was meant to rescue exactly this.
#[test]
fn rebuild_disarms_an_unlink_undo_left_armed_by_the_fault() {
    let (dir, q, _c, key) = heavy_chain("sh-degraded-armed-undo");
    q.store()
        .scripthash
        .test_tear_extent_tail(&key)
        .expect("arm the undo record and tear the tail");
    q.mark_sh_degraded("unlink io failure after undo publication");
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    assert!(!q.sh_degraded_marker_present());
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).expect("reopen after a completed rebuild");
    q.store().scripthash.entries(&key).expect("key readable");
}

/// What the marker cannot rescue, and what does. A head damaged so that open
/// itself rejects it (here a truncated MPHF value file) fails `open` before
/// `startup_sh_rebuild` can read the marker, so the marker does not help; the
/// documented recovery is to remove `store/scripthash*` and start again, which
/// rebuilds the index cold at tip entry.
#[test]
fn a_head_that_fails_open_needs_the_documented_manual_wipe() {
    let (dir, q, _c, key) = heavy_chain("sh-degraded-open-fails");
    q.mark_sh_degraded("fault before the head was damaged");
    assert!(q.sh_degraded_marker_present());
    drop(q);
    let val = std::fs::read_dir(dir.path().join("scripthash.head"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|x| x == "val"))
        .expect("a head val file");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&val)
        .unwrap()
        .set_len(3)
        .unwrap();
    let err = Query::open_or_create_tiny(dir.path())
        .err()
        .expect("open refuses");
    assert!(err.to_string().contains("val length"), "{err}");

    // The documented recovery.
    for e in std::fs::read_dir(dir.path()).unwrap() {
        let p = e.unwrap().path();
        if p.file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("scripthash")
        {
            if p.is_dir() {
                std::fs::remove_dir_all(&p).unwrap();
            } else {
                std::fs::remove_file(&p).unwrap();
            }
        }
    }
    let q = Query::open_or_create_tiny(dir.path()).expect("opens after the wipe");
    q.enter_direct_index_mode().unwrap();
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();
    assert!(q.sh_history_available());
    assert!(q.scripthash_create_count(&key).unwrap() > 0);
}

/// A stop with scripthash writes not yet synced leaves `scripthash.dirty`.
/// The next start is refused with advice; it does not rebuild by itself. A
/// session's own clean shutdown syncs and clears its mark, but a mark found
/// at open stays until an asked-for rebuild wipes the index (#2074).
#[test]
fn unsynced_sh_writes_refuse_the_next_start_until_a_rebuild() {
    use rbitcoin_store::scripthash::{mark_sh_rebuild, sh_dirty_marked};
    // Use a valid coinbase-only chain so reopen does not trigger tip revalidate
    // and mask sh_dirty_refusal with a degraded clamp on a ver=3 store.
    let (dir, q) = tiny_query_labeled("sh-dirty-refuse");
    q.enter_direct_index_mode().unwrap();
    let cb = rbitcoin_query::testutil::fixture_coinbase_tx(
        [0x77; 32],
        1,
        vec![],
        50_0000_0000,
        KEY_SCRIPT.to_vec(),
    );
    let hdr = header(0, 0, Fk::NULL, None, std::slice::from_ref(&cb));
    q.connect_block(Height(0), &hdr, &[cb]).unwrap();
    q.finalize_sh_runs().unwrap();
    q.enter_tip_index_mode();
    q.store().scripthash.flush().unwrap();
    assert!(!sh_dirty_marked(dir.path()));
    assert_eq!(q.sh_dirty_refusal(true), None);

    // A session's own write is cleared by its clean shutdown.
    drop(q.store().scripthash.begin_dirty_write().unwrap());
    q.flush_for_shutdown().unwrap();
    assert!(!sh_dirty_marked(dir.path()));

    // A write that is never synced, then an unclean stop.
    drop(q.store().scripthash.begin_dirty_write().unwrap());
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    let refusal = q.sh_dirty_refusal(true).expect("refused");
    assert!(refusal.contains("RBITCOIN_SH_FORCE_REBUILD=1"), "{refusal}");
    assert!(refusal.contains("--sh-index"), "{refusal}");
    assert_eq!(
        q.sh_dirty_refusal(false),
        None,
        "no index, nothing to distrust"
    );
    // Running without the index and stopping cleanly does not clear it.
    q.flush_for_shutdown().unwrap();
    assert!(
        sh_dirty_marked(dir.path()),
        "a sync does not repair torn bytes"
    );
    drop(q);

    // The env flag, the rebuild mark and the degraded mark each let the
    // start through, and the wipe drops the mark.
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(q.sh_dirty_refusal(true).is_some());
    q.set_sh_force_rebuild(true);
    assert_eq!(q.sh_dirty_refusal(true), None);
    q.set_sh_force_rebuild(false);
    mark_sh_rebuild(q.store().path()).unwrap();
    assert_eq!(q.sh_dirty_refusal(true), None);
    assert!(q.startup_sh_rebuild(true).unwrap());
    assert!(!sh_dirty_marked(dir.path()), "the wipe drops the mark");
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    drop(q.store().scripthash.begin_dirty_write().unwrap());
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.mark_sh_degraded("test");
    assert_eq!(q.sh_dirty_refusal(true), None, "degraded wipes at open");
}

/// A disconnect unlinks the block's scripthash postings before its tip
/// shrink is durable. When that shrink fails, the disk tip still holds the
/// block and a synced index no longer does. A shutdown sync must not clear
/// the mark over it: only a rebuild can (#2144 review).
#[test]
fn a_failed_tip_shrink_after_an_unlink_keeps_the_scripthash_mark() {
    use rbitcoin_store::scripthash::sh_dirty_marked;
    let (dir, q, _c, _key) = heavy_chain("sh-dirty-shrink-fail");
    q.store().scripthash.flush().unwrap();
    assert!(!sh_dirty_marked(dir.path()));
    rbitcoin_store::io_handle::arm_fail_flush(q.store().confirmed.arr.file.io_handle(), 1);
    assert!(q.disconnect_tip().is_err(), "the tip shrink sync failed");
    // A write-behind flush between the unlink and the failure clears the mark.
    let _ = q.store().scripthash.flush();
    let _ = q.flush_for_shutdown();
    assert!(
        sh_dirty_marked(dir.path()),
        "the index was marked clean behind the disk tip"
    );
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert!(
        q.sh_dirty_refusal(true).is_some() || q.sh_degraded_marker_present(),
        "the next start trusts the index"
    );
}

/// A tip the shutdown flush must not seal (here a missing keep-window file)
/// still lets it sync a dirty scripthash index, so the next start is not
/// refused (#2138).
#[test]
fn a_refused_tip_seal_still_syncs_the_scripthash_index_at_shutdown() {
    use rbitcoin_store::scripthash::sh_dirty_marked;
    let (dir, q, _c, _key) = heavy_chain("sh-dirty-keep-miss");
    q.set_prune_seqsigwit(true).unwrap();
    let tip = q.tip_height().unwrap().0;
    std::fs::remove_file(q.seqsigwit_spill_file(tip).unwrap()).unwrap();
    drop(q.store().scripthash.begin_dirty_write().unwrap());
    assert!(
        q.flush_for_shutdown().is_err(),
        "a missing keep file refuses the seal"
    );
    assert!(
        !sh_dirty_marked(dir.path()),
        "the scripthash sync was skipped"
    );
    drop(q);
    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.sh_dirty_refusal(true), None);
}

/// A clear stop flag still waits out `d`. The deadline is now plus `d`.
#[test]
fn sh_wait_holds_until_the_deadline_when_not_stopped() {
    let (_dir, q) = tiny_query_labeled("sh-wait-deadline");
    let stop = std::sync::atomic::AtomicBool::new(false);
    let d = std::time::Duration::from_millis(80);
    let started = std::time::Instant::now();
    q.sh_wait_unless_stopped(d, &stop);
    let elapsed = started.elapsed();
    assert!(
        elapsed >= std::time::Duration::from_millis(50),
        "the wait returned in {elapsed:?}"
    );
}

/// The writers and the rebuild supervisor park when they have nothing to do.
/// Shutdown wakes them, so a stop does not wait out their poll.
#[test]
fn stop_wakes_parked_workers() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    let (_dir, q) = tiny_query_labeled("stop-wakes-parked");
    let q = Arc::new(q);
    let mut waited = std::time::Duration::ZERO;
    for _ in 0..8 {
        let stop = Arc::new(AtomicBool::new(false));
        let sh = rbitcoin_query::spawn_sh_writebehind(q.clone(), stop.clone(), || {});
        let index = rbitcoin_query::spawn_index_writebehind(q.clone(), stop.clone(), || {}, || {});
        let rebuild = rbitcoin_query::spawn_sh_rebuild_supervisor(q.clone(), stop.clone());
        std::thread::sleep(std::time::Duration::from_millis(20));
        let t0 = std::time::Instant::now();
        stop.store(true, Ordering::SeqCst);
        q.wake_for_stop();
        sh.join().unwrap();
        index.join().unwrap();
        rebuild.join().unwrap();
        waited += t0.elapsed();
    }
    assert!(
        waited < std::time::Duration::from_millis(700),
        "8 stops took {waited:?}"
    );
    // A degraded index does not start a rebuild pass once the node stops.
    q.mark_sh_degraded("test fault");
    let stop = AtomicBool::new(true);
    assert!(!q.wait_sh_degraded(std::time::Duration::ZERO, &stop));
}

/// A rebuild that starts during a checkpoint job must wait for that job.
/// Taking the appender first deadlocks: the job already holds the worker
/// lock and then waits for the appender.
#[test]
fn rebuild_wipe_takes_the_worker_lock_before_the_appender() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let (_dir, q) = tiny_query_labeled("sh-rebuild-lock-order");
    let q = Arc::new(q);
    q.mark_sh_degraded("lock order");
    let paused = q.utxo_ckpt.enter_rebuild();
    let started = Arc::new(AtomicBool::new(false));
    let q2 = Arc::clone(&q);
    let started2 = Arc::clone(&started);
    let rebuild = std::thread::spawn(move || {
        let job = q2.begin_sh_rebuild(None).unwrap().expect("degraded");
        started2.store(true, Ordering::Release);
        job.drain_and_wipe(None).unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while !started.load(Ordering::Acquire) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        started.load(Ordering::Acquire),
        "rebuild did not reach the wipe"
    );
    std::thread::sleep(Duration::from_millis(50));
    let got = q.sh.appender.try_lock();
    assert!(
        got.is_ok(),
        "rebuild holds the appender while it waits for the worker lock"
    );
    drop(got);
    q.utxo_ckpt.leave_rebuild(paused);
    rebuild.join().unwrap();
}

#[cfg(all(debug_assertions, feature = "testutil"))]
#[test]
fn read_across_freeze_does_not_degrade_the_index() {
    let (_dir, q) = tiny_query_labeled("sh-read-across-freeze");
    q.prove_sh_read_across_freeze_does_not_degrade();
}
