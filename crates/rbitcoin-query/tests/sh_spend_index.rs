//! Live spend postings of scripts above the threshold (`--sh-spend-index`)
//! against the full join, on a chain built through the connect path: the
//! crossing of a script, the activation scan with a block in the middle of
//! it, a reorg above and below a script's `live_from`, a replay after a
//! reopen, a list left without its key, and an error that turns the index
//! off.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::{lift_max_sh_creates, ShJoinNeed};
use rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle;
use rbitcoin_query::sh_spend_index::{sh_spend_live_key, ShSpendKeys, SH_SPEND_KEYS_NAME};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::scripthash::ShFiles;
use rbitcoin_store::{script_hash, InputParent, InputRecord, OutputRecord, TxRecord};
use std::sync::atomic::AtomicBool;

/// Paid 30 times: above the threshold.
const A: &[u8] = &[0x52];
/// Paid 8 times, then more: crosses the threshold later.
const B: &[u8] = &[0x53];
/// Funding outputs and change: above the threshold from the first
/// `pay_each`.
const C: &[u8] = &[0x54];
/// Paid 3 times: stays below.
const D: &[u8] = &[0x55];
/// Paid exactly `T` times: at the threshold, not above it.
const E: &[u8] = &[0x56];

/// Scripts with more creates than this are tracked.
const T: u32 = 10;

/// Builds blocks on a query it does not own, so a block can be connected
/// while the query is borrowed by a scan.
#[derive(Default)]
struct Gen {
    seed: u32,
    tip: Option<(u32, Fk, [u8; 32])>,
    nonce: u32,
}

impl Gen {
    fn txid(&mut self) -> [u8; 32] {
        self.seed += 1;
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&self.seed.to_le_bytes());
        txid[31] = 0x5c;
        txid
    }

    fn tx(&mut self, ins: &[([u8; 32], u32)], outs: &[(u64, &[u8])]) -> TxApply {
        let txid = self.txid();
        let inputs = if ins.is_empty() {
            vec![InputRecord::coinbase(u32::MAX, txid[..4].to_vec(), vec![])]
        } else {
            ins.iter()
                .map(|(prev_txid, vout)| InputRecord {
                    prev_txid: *prev_txid,
                    parent: InputParent::Unlinked { vout: *vout },
                    sequence: u32::MAX,
                    script_sig: vec![],
                    witness: vec![],
                })
                .collect()
        };
        TxApply {
            tx: TxRecord {
                txid,
                version: 2,
                locktime: 0,
                input_count: inputs.len() as u32,
                output_count: outs.len() as u32,
            },
            inputs,
            outputs: outs
                .iter()
                .map(|(v, s)| OutputRecord::unspent(*v, s.to_vec()))
                .collect(),
        }
    }

    fn block(&mut self, q: &Query, txs: &[TxApply]) -> u32 {
        let (h, prev_fk, prev_hash) = match self.tip {
            None => (0, Fk::NULL, None),
            Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
        };
        self.nonce += 1;
        let header = fixture_header(h, self.nonce, prev_fk, prev_hash, txs);
        q.commit_class_a_only(&header, txs).unwrap();
        let hfk = q.confirm_block(Height(h), &header.hash).unwrap();
        self.tip = Some((h, hfk, header.hash));
        q.apply_sh_pending().unwrap();
        h
    }

    /// The first block: one coinbase paying C.
    fn first(&mut self, q: &Query) {
        let cb = self.tx(&[], &[(50, C)]);
        self.block(q, &[cb]);
    }

    fn disconnect(&mut self, q: &Query) {
        q.disconnect_tip().unwrap();
        let h = q.tip_height().unwrap();
        let (hfk, rec) = q.header_at_height(h).unwrap().unwrap();
        self.tip = Some((h.0, hfk, rec.hash));
    }

    /// A coinbase funding `n` transactions, each paying `to` at vout 0 and
    /// C at vout 1, in one block. Returns the paying txids.
    fn pay_each(&mut self, q: &Query, to: &[u8], n: u32) -> Vec<[u8; 32]> {
        let fund: Vec<(u64, &[u8])> = (0..n).map(|_| (10_000u64, C)).collect();
        let cb = self.tx(&[], &fund);
        let cb_id = cb.tx.txid;
        let mut txs = vec![cb];
        for i in 0..n {
            txs.push(self.tx(&[(cb_id, i)], &[(1_000, to), (8_000, C)]));
        }
        let ids = txs[1..].iter().map(|t| t.tx.txid).collect();
        self.block(q, &txs);
        ids
    }

    /// One block whose transactions spend vout 0 of each of `coins` in
    /// groups of `per_tx` inputs.
    fn spend(&mut self, q: &Query, coins: &[[u8; 32]], per_tx: usize) -> u32 {
        let mut txs = vec![self.tx(&[], &[(50, C)])];
        for group in coins.chunks(per_tx) {
            let ins: Vec<([u8; 32], u32)> = group.iter().map(|id| (*id, 0)).collect();
            txs.push(self.tx(&ins, &[(900, C)]));
        }
        self.block(q, &txs)
    }
}

fn new_query(label: &str) -> (TempDir, Query) {
    let (dir, q) = tiny_query_labeled(label);
    q.set_max_sh_creates(T);
    (dir, q)
}

/// The best-chain transactions spending an output of `script` at heights
/// above `live_from`, from the full join with the cap lifted: the
/// reference for a live list.
fn joined_spenders_above(q: &Query, script: &[u8], live_from: u32) -> Vec<Fk> {
    let sh = script_hash(script);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let joined = {
        let _lift = lift_max_sh_creates();
        q.sh_join(&sh, ShJoinNeed::BALANCE, None, &view).unwrap()
    };
    let tip = q.tip_height().unwrap().0;
    let mut above = std::collections::HashSet::new();
    for h in live_from + 1..=tip {
        above.extend(q.block_tx_fks(Height(h)).unwrap());
    }
    let mut out: Vec<Fk> = joined
        .iter()
        .flat_map(|o| o.spender_fks.iter().copied())
        .filter(|fk| above.contains(fk))
        .collect();
    out.sort_unstable_by_key(|f| f.0);
    out.dedup();
    out
}

fn live(q: &Query, script: &[u8]) -> Option<(u32, Vec<Fk>)> {
    q.sh_spend_live(&script_hash(script)).unwrap()
}

/// The live list equals the join's spenders above `live_from`.
fn assert_live_is_join(q: &Query, script: &[u8]) -> u32 {
    let (live_from, list) = live(q, script).expect("tracked");
    assert_eq!(list, joined_spenders_above(q, script, live_from));
    live_from
}

/// A script that crosses the threshold is tracked from the block that
/// crossed it, and its live list then holds exactly the join's spenders
/// above that block: several spends in one tx count the tx once, and a
/// spend in the block of the crossing stays history.
#[test]
fn crossing_tracks_from_its_block_and_lists_the_spenders_above() {
    let (_dir, q) = new_query("shsi-cross");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    let at_a = q.tip_height().unwrap().0;
    let b = g.pay_each(&q, B, 8);
    let d = g.pay_each(&q, D, 3);
    g.pay_each(&q, E, T);
    assert_eq!(live(&q, B), None, "8 creates");
    assert_eq!(live(&q, E), None, "T creates are not above T");
    g.spend(&q, &a[..4], 1);
    g.spend(&q, &a[4..10], 3);
    g.spend(&q, &b[..2], 2);
    // Three more payments to B in a block that also spends B: B crosses
    // there, so that block's spend is history.
    let mut txs = vec![g.tx(&[], &[(10_000, C), (10_000, C), (10_000, C)])];
    let cb = txs[0].tx.txid;
    for i in 0..3 {
        txs.push(g.tx(&[(cb, i)], &[(1_000, B)]));
    }
    txs.push(g.tx(&[(b[2], 0)], &[(900, C)]));
    let at_b = g.block(&q, &txs);
    g.spend(&q, &b[3..6], 1);
    g.spend(&q, &[a[10], d[0]], 2);

    assert_eq!(assert_live_is_join(&q, A), at_a);
    assert_eq!(assert_live_is_join(&q, B), at_b);
    assert_eq!(live(&q, A).unwrap().1.len(), 4 + 2 + 1);
    assert_eq!(live(&q, B).unwrap().1.len(), 3);
    assert!(
        joined_spenders_above(&q, B, at_b - 1).len() > 3,
        "the crossing block's spend is in the join, not the list"
    );
    assert_eq!(assert_live_is_join(&q, C), at_a);
    let c_spends = live(&q, C).unwrap().1.len() as u64;
    assert!(c_spends > 0);
    assert_eq!(live(&q, D), None);
    let info = q.sh_spend_info().unwrap();
    assert_eq!(info.threshold, T);
    assert_eq!(info.tracked, 3);
    assert_eq!(info.work.crossings, 3);
    assert_eq!(info.work.postings, 4 + 2 + 1 + 3 + c_spends);
    assert!(!info.scan_done && !info.synced, "{info:?}");
    assert!(info.disk_bytes > 0);
}

/// The scan tracks scripts already above the threshold from the watermark
/// when it ends. A block connected in the middle of the scan spends A,
/// which no block paid since the index came on, and pays B over the
/// threshold and C: B and C are tracked from that block by their
/// crossing, A from the scan's end, and the middle block's spend of A is
/// history.
#[test]
fn scan_tracks_old_scripts_and_a_block_in_the_middle() {
    let (_dir, q) = new_query("shsi-scan");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    let b = g.pay_each(&q, B, 8);
    g.pay_each(&q, D, 3);
    q.set_sh_spend_index(true).unwrap();
    assert_eq!(live(&q, A), None, "not tracked before the scan");

    let stop = AtomicBool::new(false);
    let throttle = ShSpendBackfillThrottle::default();
    let mut middle = 0;
    let scan = q
        .sh_spend_activate_with(throttle, &stop, &mut || {
            let mut txs = vec![g.tx(&[], &[(10_000, C), (10_000, C), (10_000, C)])];
            let cb = txs[0].tx.txid;
            for i in 0..3 {
                txs.push(g.tx(&[(cb, i)], &[(1_000, B)]));
            }
            txs.push(g.tx(&[(a[0], 0)], &[(900, C)]));
            middle = g.block(&q, &txs);
        })
        .unwrap()
        .expect("scan ran");
    assert_eq!(
        scan.listed, 2,
        "A and C were above when the index was listed"
    );
    assert_eq!(scan.unresolved, 0);
    assert_eq!(scan.added, 1, "C was already tracked by the middle block");
    assert_eq!(scan.live_from, middle);
    assert_eq!(live(&q, A).unwrap(), (middle, vec![]));
    assert_eq!(live(&q, B).unwrap(), (middle, vec![]));
    assert_eq!(live(&q, C).unwrap(), (middle, vec![]));
    assert!(q.sh_spend_info().unwrap().synced);
    assert_eq!(
        q.sh_spend_activate(throttle, &stop).unwrap(),
        None,
        "a scan runs once"
    );

    g.spend(&q, &[a[1], a[2], b[0]], 1);
    assert_eq!(assert_live_is_join(&q, A), middle);
    assert_eq!(assert_live_is_join(&q, B), middle);
    assert_eq!(live(&q, A).unwrap().1.len(), 2);
}

/// A stopped scan tracks nothing and leaves the index waiting for it.
#[test]
fn stopped_scan_tracks_nothing() {
    let (_dir, q) = new_query("shsi-stop");
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, A, 30);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(true);
    assert_eq!(
        q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
            .unwrap(),
        None
    );
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(!keys.scan_done && keys.keys.is_empty(), "{keys:?}");
}

/// A disconnect above `live_from` unlinks the block's spenders; one at or
/// below it lowers `live_from` to the height under the block. The blocks
/// connected after it are live again.
#[test]
fn reorg_unlinks_and_lowers_live_from() {
    let (_dir, q) = new_query("shsi-reorg");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    let at_a = q.tip_height().unwrap().0;
    g.spend(&q, &a[..3], 1);
    g.spend(&q, &a[3..6], 1);
    assert_eq!(live(&q, A).unwrap().1.len(), 6);
    g.disconnect(&q);
    assert_eq!(assert_live_is_join(&q, A), at_a);
    assert_eq!(live(&q, A).unwrap().1.len(), 3);
    g.disconnect(&q);
    assert_eq!(live(&q, A).unwrap(), (at_a, vec![]));
    g.disconnect(&q);
    assert_eq!(live(&q, A).unwrap(), (at_a - 1, vec![]), "lowered");

    let a2 = g.pay_each(&q, A, 12);
    g.spend(&q, &[a2[0], a2[1]], 1);
    assert_eq!(assert_live_is_join(&q, A), at_a - 1);
    assert_eq!(live(&q, A).unwrap().1.len(), 2);
}

/// The tracked set and the lists survive a reopen, and a block applied
/// again after it adds nothing.
#[test]
fn reopen_and_replay_add_nothing_twice() {
    let (dir, q) = new_query("shsi-replay");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..3], 1);
    assert_live_is_join(&q, A);
    let keys = q.sh_spend.snapshot().unwrap();
    let list = live(&q, A).unwrap();
    assert_eq!(list.1.len(), 3);
    drop(q);

    let q = Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_max_sh_creates(T);
    q.set_sh_spend_index(true).unwrap();
    assert_eq!(q.sh_spend.snapshot().unwrap(), keys);
    assert_eq!(live(&q, A).unwrap(), list);
    let tip = q.tip_height().unwrap();
    let (tip_fk, _) = q.header_at_height(tip).unwrap().unwrap();
    q.sh_spend_apply(tip, tip_fk, &[]);
    assert_eq!(live(&q, A).unwrap(), list, "replayed block skipped");
}

/// A live list whose script the keys file does not name is emptied when
/// the script is tracked again, by a crossing or by the scan, so it never
/// holds spends at or below the new `live_from`.
#[test]
fn list_without_its_key_is_emptied_on_tracking() {
    for by_scan in [false, true] {
        let (dir, q) = new_query("shsi-leftover");
        q.set_sh_spend_index(true).unwrap();
        let mut g = Gen::default();
        g.first(&q);
        let a = g.pay_each(&q, A, 30);
        g.spend(&q, &a[..3], 1);
        let mut keys = q.sh_spend.snapshot().unwrap();
        keys.keys.clear();
        keys.scan_done = !by_scan;
        drop(q);
        std::fs::write(dir.path().join(SH_SPEND_KEYS_NAME), keys.encode()).unwrap();

        let q = Query::open_or_create_tiny(dir.path()).unwrap();
        q.set_max_sh_creates(T);
        q.set_sh_spend_index(true).unwrap();
        assert_eq!(live(&q, A), None);
        let again = if by_scan {
            let stop = AtomicBool::new(false);
            let scan = q
                .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
                .unwrap()
                .expect("scan ran");
            scan.live_from
        } else {
            g.pay_each(&q, A, 1);
            q.tip_height().unwrap().0
        };
        assert_eq!(live(&q, A).unwrap(), (again, vec![]), "by_scan {by_scan}");
        g.spend(&q, &a[3..5], 1);
        assert_eq!(assert_live_is_join(&q, A), again);
        assert_eq!(live(&q, A).unwrap().1.len(), 2);
    }
}

/// Without the flag nothing is written; turning it on with a keys file
/// that does not decode starts the index empty.
#[test]
fn off_writes_nothing_and_a_bad_keys_file_starts_over() {
    let (dir, q) = new_query("shsi-off");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..3], 1);
    let spend_files = |d: &std::path::Path| {
        std::fs::read_dir(d)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("scripthash_spend"))
            .collect::<Vec<_>>()
    };
    assert!(spend_files(dir.path()).is_empty());
    assert_eq!(q.sh_spend_info(), None);
    assert!(!q.sh_spend_index_enabled());

    std::fs::write(dir.path().join(SH_SPEND_KEYS_NAME), b"not a keys file").unwrap();
    q.set_sh_spend_index(true).unwrap();
    let keys = q.sh_spend.snapshot().unwrap();
    assert_eq!(
        keys,
        ShSpendKeys {
            threshold: T,
            ..ShSpendKeys::default()
        }
    );
    assert!(ShFiles::SPENDS.body_dir(dir.path()).is_dir());
}

/// An error in the index turns it off with its reason, removes the keys
/// file, and leaves the chain and the create index going.
#[test]
fn error_turns_the_index_off_with_its_reason() {
    let (dir, q) = new_query("shsi-err");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    let tip = q.tip_height().unwrap();
    // A header fk that is not a header: the apply cannot read the block.
    q.sh_spend_apply(Height(tip.0 + 1), Fk(u64::MAX >> 8), &[]);
    let info = q.sh_spend_info().unwrap();
    let reason = info.disabled_reason.clone().expect("off");
    assert!(
        reason.starts_with(&format!("apply at height {}", tip.0 + 1)),
        "{reason}"
    );
    assert!(!info.synced);
    assert!(!q.sh_spend_index_enabled());
    assert!(!dir.path().join(SH_SPEND_KEYS_NAME).exists());
    assert_eq!(q.sh_spend_info().unwrap().disabled_reason, Some(reason));
    g.spend(&q, &a[..2], 1);
    assert_eq!(live(&q, A), None);
    assert_eq!(q.tip_height(), Some(Height(tip.0 + 1)));
    assert_eq!(
        q.store().scripthash.create_count(&script_hash(A)).unwrap(),
        30
    );
}

/// The live key of a script is not the script's own key.
#[test]
fn live_key_is_its_own_key() {
    let sh = script_hash(A);
    assert_ne!(sh_spend_live_key(&sh), sh);
    assert_ne!(sh_spend_live_key(&sh), sh_spend_live_key(&script_hash(B)));
}
