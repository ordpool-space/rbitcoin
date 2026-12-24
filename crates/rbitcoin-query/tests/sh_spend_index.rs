//! Live spend postings of scripts above the threshold (`--sh-spend-index`)
//! against the full join, on a chain built through the connect path: the
//! crossing of a script, the activation scan with a block in the middle of
//! it, a reorg above and below a script's `live_from`, a replay after a
//! reopen, a list left without its key, and an error that turns the index
//! off.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::{lift_max_sh_creates, ShJoinNeed};
use rbitcoin_query::sh_spend_backfill::{ProcIo, ShSpendBackfillThrottle, ShSpendPacer};
use rbitcoin_query::sh_spend_history::{
    ShSpendPassState, SH_SPEND_PASS_DIR, SH_SPEND_PASS_EDGE_LEN,
};
use rbitcoin_query::sh_spend_index::{
    sh_spend_live_key, ShSpendHistoryPath, ShSpendHistoryRound, ShSpendKeys, ShSpendPhase,
    ShSpendPosition, ShSpendSweepAt, SH_SPEND_KEYS_NAME, SH_SPEND_PROGRESS_EVERY,
    SH_SPEND_RANDOM_PAGES_PER_CREATE,
};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::scripthash::ShFiles;
use rbitcoin_store::{script_hash, InputParent, InputRecord, OutputRecord, TxRecord};
use std::sync::atomic::AtomicBool;

mod catch_up;
mod files;
mod naming;
mod output_cap;
mod outputs_probe;
mod page_append;
mod reader;
mod refusal;
mod scan_budget;
mod scan_resume;
mod siblings;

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

/// Runs `f` and returns the pages its last reader answer counted against
/// the page budget, from the reader's INFO line (`budget_pages=`).
fn reader_budget_pages<R>(f: impl FnOnce() -> R) -> (R, u64) {
    rbitcoin_log::capture_logs(true);
    let r = f();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let pages = logs
        .iter()
        .rev()
        .find_map(|l| {
            l.1.split("budget_pages=")
                .nth(1)
                .and_then(|t| t.split_whitespace().next())
                .and_then(|n| n.parse().ok())
        })
        .unwrap_or_else(|| panic!("no reader line: {logs:?}"));
    (r, pages)
}

/// Builds blocks on a query it does not own, so a block can be connected
/// while the query is borrowed by a scan.
#[derive(Default)]
struct Gen {
    seed: u32,
    tip: Option<(u32, Fk, [u8; 32])>,
    nonce: u32,
    /// Leave each block's scripthash job queued.
    no_apply: bool,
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
        if !self.no_apply {
            q.apply_sh_pending().unwrap();
        }
        h
    }

    /// A block on the tip between the publish of its height and the write
    /// of its spend slots, as a confirm write leaves it meanwhile. The
    /// returned [`Unannotated`] finishes it.
    fn publish(&mut self, q: &Query, txs: &[TxApply]) -> Unannotated {
        let (h, prev_fk, prev_hash) = self.tip.map(|(h, fk, hash)| (h + 1, fk, hash)).unwrap();
        self.nonce += 1;
        let header = fixture_header(h, self.nonce, prev_fk, Some(prev_hash), txs);
        q.commit_class_a_only(&header, txs).unwrap();
        let (header_fk, _) = q.get_header_by_hash(&header.hash).unwrap().unwrap();
        let prepared = rbitcoin_query::ConfirmPrepared {
            height: Height(h),
            header_fk,
            tx_fks: q.header_tx_fks(header_fk, None).unwrap().unwrap(),
            hash: header.hash,
        };
        let token = q.store().note_spend_annotate_pending(h);
        q.confirm_blocks_run(std::slice::from_ref(&prepared))
            .unwrap();
        self.tip = Some((h, header_fk, header.hash));
        if !self.no_apply {
            q.apply_sh_pending().unwrap();
        }
        Unannotated { prepared, token }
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

    /// Connects the stored block `hash` again at height `h` on the tip: a
    /// block a disconnect took out, reconnected with the fks it has.
    fn reconnect(&mut self, q: &Query, h: u32, hash: [u8; 32]) {
        let hfk = q.confirm_block(Height(h), &hash).unwrap();
        self.tip = Some((h, hfk, hash));
        if !self.no_apply {
            q.apply_sh_pending().unwrap();
        }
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

/// A published block whose spend slots are not written yet.
struct Unannotated {
    prepared: rbitcoin_query::ConfirmPrepared,
    token: u64,
}

impl Unannotated {
    fn annotate(self, q: &Query) {
        q.annotate_spends_for_confirmed(&[self.prepared]).unwrap();
        q.store().clear_spend_annotate_pending(self.token);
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

/// The crossing line and the history line name a script by the value
/// `/scripthash/:hash` takes: SHA256 in digest order, read back with
/// `parse_hash32_hex` as the route's `parse_scripthash` does.
#[test]
fn log_lines_name_a_script_as_its_route_takes_it() {
    let (_dir, q) = new_query("shsi-log-route");
    q.set_sh_spend_index(true).unwrap();
    let mut g = Gen::default();
    g.first(&q);
    g.pay_each(&q, D, 3);
    rbitcoin_log::capture_logs(true);
    g.pay_each(&q, B, 20);
    let crossing = rbitcoin_log::take_logs();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let _ = rbitcoin_log::take_logs();
    let r = round(&q);
    let history = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(r.runs.iter().any(|run| run.scripthash == script_hash(B)));
    let named = |logs: &[(rbitcoin_log::Level, String)], prefix: &str| -> Vec<String> {
        logs.iter()
            .filter_map(|(_, l)| l.strip_prefix(prefix))
            .filter_map(|t| t.split_whitespace().next())
            .map(str::to_string)
            .collect()
    };
    let route = rbitcoin_primitives::hex_encode(script_hash(B));
    let crossed = named(&crossing, "sh-spend-index: script ");
    assert!(crossed.contains(&route), "{crossing:?}");
    let done = named(&history, "sh-spend-index: history of script ");
    assert!(done.contains(&route), "{history:?}");
    for h in crossed.iter().chain(&done) {
        let sh = rbitcoin_primitives::parse_hash32_hex(h).unwrap();
        assert!(
            [A, B, C, D, E].iter().any(|s| script_hash(s) == sh),
            "{h} is no script of the chain in route order"
        );
    }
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

/// The best-chain transactions spending an output of `script` at heights
/// at or below `live_from`, from the full join with the cap lifted: the
/// reference for a history.
fn joined_spenders_at_or_below(q: &Query, script: &[u8], live_from: u32) -> Vec<Fk> {
    let all = joined_spenders_above(q, script, 0);
    let mut below = std::collections::HashSet::new();
    for h in 0..=live_from {
        below.extend(q.block_tx_fks(Height(h)).unwrap());
    }
    all.into_iter().filter(|fk| below.contains(fk)).collect()
}

/// Open the store again as the node does: the spend annotations above the
/// durable marker are replayed before anything reads them.
fn reopen(dir: &std::path::Path) -> Query {
    let q = Query::open_or_create_tiny(dir).unwrap();
    rbitcoin_query::replay_spend_annotations(&q).unwrap();
    q.set_max_sh_creates(T);
    q.set_sh_spend_index(true).unwrap();
    q
}

fn history(q: &Query, script: &[u8]) -> Option<(u32, Vec<Fk>, bool)> {
    q.sh_spend_history(&script_hash(script)).unwrap()
}

/// A pacer without a clock or read counters that never sleeps.
struct Free(std::sync::Arc<AtomicBool>);

impl ShSpendPacer for Free {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

fn free() -> Free {
    Free(std::sync::Arc::new(AtomicBool::new(false)))
}

/// A round on the per-script path.
fn round(q: &Query) -> ShSpendHistoryRound {
    q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle::default(),
        &mut || Box::new(free()),
        Some(ShSpendHistoryPath::PerScript),
    )
}

/// A round on the sequential path, its pacer from `pacer`.
fn pass_round<'p>(
    q: &Query,
    pacer: &mut dyn FnMut() -> Box<dyn ShSpendPacer + 'p>,
) -> ShSpendHistoryRound {
    q.sh_spend_backfill_round_on(
        ShSpendBackfillThrottle::default(),
        pacer,
        Some(ShSpendHistoryPath::Sequential),
    )
}

/// A pacer that turns cancelled from its `after`-th question on.
struct StopAfter {
    asked: std::cell::Cell<u32>,
    after: u32,
}

impl ShSpendPacer for StopAfter {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        self.asked.set(self.asked.get() + 1);
        self.asked.get() >= self.after
    }
}

fn stop_after(after: u32) -> StopAfter {
    StopAfter {
        asked: std::cell::Cell::new(0),
        after,
    }
}

/// The history is the full join's spenders at or below `live_from`, and
/// history and live list together are all of the join's spenders. The
/// chain has an output of A spent by a transaction a disconnect took out
/// and again by one in the replacement block, so its spend slot names two
/// spenders (the multi-spender list) and only the best-chain one counts;
/// a transaction spending three outputs of A counts once, and a create
/// spent in its own block at `live_from` is history.
#[test]
fn history_is_the_join_up_to_live_from() {
    let (_dir, q) = new_query("shsi-hist");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &[a[0]], 1);
    g.disconnect(&q);
    g.spend(&q, &[a[0], a[1]], 1);
    g.spend(&q, &a[2..5], 3);
    g.spend(&q, &a[5..8], 1);
    // The last block before the scan pays A and spends that output: a
    // create at `live_from` with its spend there.
    let cb = g.tx(&[], &[(10_000, C)]);
    let pay = g.tx(&[(cb.tx.txid, 0)], &[(1_000, A)]);
    let spend = g.tx(&[(pay.tx.txid, 0)], &[(900, C)]);
    g.block(&q, &[cb, pay, spend]);
    let a0 = q.tx_fk_by_txid(&a[0]).unwrap().unwrap();
    let a0_spenders = q.store().spenders_create(a0, 0).unwrap();
    assert_eq!(a0_spenders.len(), 2, "{a0_spenders:?}");
    let (multi, _, _) = q.store().txs.get_output_spender_meta(a0, 0).unwrap();
    assert!(multi, "a0's slot is a multi-spender slot");

    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let scan = q
        .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let l = scan.live_from;
    g.spend(&q, &a[8..10], 1);
    assert_eq!(history(&q, A), Some((l, vec![], false)));

    let r = round(&q);
    assert!(!r.stopped);
    assert_eq!(r.path, Some(ShSpendHistoryPath::PerScript));
    let ran: Vec<[u8; 32]> = r.runs.iter().map(|run| run.scripthash).collect();
    assert!(ran.contains(&script_hash(A)), "{ran:?}");
    let (hl, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(hl, l);
    let want = joined_spenders_at_or_below(&q, A, l);
    assert_eq!(hist, want);
    assert_eq!(
        hist.len(),
        2 + 1 + 3 + 1,
        "a0 and a1 one each, a2..a4 in one tx, a5..a7 one each, the last block's"
    );
    let run = r
        .runs
        .iter()
        .find(|run| run.scripthash == script_hash(A))
        .unwrap();
    assert_eq!(run.spenders, hist.len() as u64);
    assert_eq!(run.creates, 31);
    let (_, live_list) = live(&q, A).unwrap();
    let mut both: Vec<Fk> = hist.iter().chain(live_list.iter()).copied().collect();
    both.sort_unstable_by_key(|f| f.0);
    assert_eq!(both, joined_spenders_above(&q, A, 0));
    let info = q.sh_spend_info().unwrap();
    assert_eq!(info.history_done, info.tracked);
    assert_eq!(info.history_pending, 0);
    assert_eq!(
        info.work.history_postings,
        r.runs.iter().map(|x| x.spenders).sum::<u64>()
    );
    assert_eq!(info.work.history_keys, r.runs.len() as u64);
    assert_eq!(round(&q).runs, vec![], "a done history is not read again");
}

/// A disconnect between the read pass and the appends lowers `live_from`
/// below the block that held spends the pass read: they stay out, and the
/// history stays the join at or below the lowered `live_from`. A later
/// disconnect of a block at or below it takes its spends out of a done
/// history.
#[test]
fn reorg_during_and_after_a_backfill_keeps_history_at_or_below_live_from() {
    let (_dir, q) = new_query("shsi-hist-reorg");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..2], 1);
    g.spend(&q, &a[2..4], 1);
    let top = g.spend(&q, &a[4..6], 1);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let l = q
        .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran")
        .live_from;
    assert_eq!(l, top);
    let read_before = joined_spenders_at_or_below(&q, A, l);
    assert_eq!(read_before.len(), 6);

    let mut p = free();
    let run = q
        .sh_spend_backfill_key_with(
            &script_hash(A),
            ShSpendBackfillThrottle::default(),
            &mut p,
            &mut || {
                g.disconnect(&q);
                g.spend(&q, &a[10..12], 1);
            },
        )
        .unwrap()
        .expect("history done");
    let (hl, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(hl, top - 1, "lowered by the disconnect");
    assert_eq!(run.live_from, hl);
    assert_eq!(hist, joined_spenders_at_or_below(&q, A, hl));
    assert_eq!(
        hist.len(),
        4,
        "the disconnected block's two spends stay out"
    );
    assert!(hist.iter().all(|fk| read_before.contains(fk)));

    g.disconnect(&q);
    g.disconnect(&q);
    let (hl, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(hl, top - 2);
    assert_eq!(hist, joined_spenders_at_or_below(&q, A, hl));
    assert_eq!(hist.len(), 2);
}

/// A complete history is marked in the keys file and survives a reopen;
/// a script cut short is not marked, and its next run empties what it had
/// and starts over. A keys file of the first format reads with no history.
#[test]
fn history_marks_survive_a_reopen_and_a_cut_short_run_starts_over() {
    let (dir, q) = new_query("shsi-hist-reopen");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..3], 1);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let mut cut = free();
    cut.0.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        q.sh_spend_backfill_key_with(
            &script_hash(A),
            ShSpendBackfillThrottle::default(),
            &mut cut,
            &mut || {}
        )
        .unwrap(),
        None,
        "cancelled before its first wave"
    );
    assert!(!history(&q, A).unwrap().2);
    let r = round(&q);
    assert!(!r.stopped);
    let (_, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(hist.len(), 3);
    let keys = q.sh_spend.snapshot().unwrap();
    assert!(keys.history_done.contains(&script_hash(A)));
    drop(q);

    let q = reopen(dir.path());
    assert_eq!(q.sh_spend.snapshot().unwrap(), keys);
    assert_eq!(
        history(&q, A).unwrap(),
        (keys.keys[&script_hash(A)], hist, true)
    );
    assert_eq!(round(&q).runs, vec![]);

    // The same tracked set in the first format: one record of 36 bytes
    // per script, no history marks.
    let mut v1 = b"SHSPKEY1".to_vec();
    v1.extend_from_slice(&keys.threshold.to_le_bytes());
    v1.push(u8::from(keys.scan_done));
    v1.extend_from_slice(&(keys.keys.len() as u32).to_le_bytes());
    let mut sorted: Vec<_> = keys.keys.iter().collect();
    sorted.sort_unstable();
    for (sh, l) in sorted {
        v1.extend_from_slice(sh);
        v1.extend_from_slice(&l.to_le_bytes());
    }
    let old = ShSpendKeys::decode(&v1).expect("first format decodes");
    assert_eq!(old.keys, keys.keys);
    assert!(old.history_done.is_empty());
    let mut bad = keys.encode();
    let last = bad.len() - 1;
    bad[last] = 2;
    assert_eq!(ShSpendKeys::decode(&bad), None, "a history mark is 0 or 1");

    // A keys file that lost the mark and names a lower `live_from`, as a
    // crash before a lowered `live_from` was marked done leaves it: the run
    // drops the list it finds instead of keeping spends above the new mark.
    let (l, list, _) = history(&q, A).unwrap();
    let a_block = q.tip_height().unwrap().0;
    assert_eq!(l, a_block);
    drop(q);
    let mut lowered = keys.clone();
    lowered.history_done.clear();
    *lowered.keys.get_mut(&script_hash(A)).unwrap() = l - 1;
    std::fs::write(dir.path().join(SH_SPEND_KEYS_NAME), lowered.encode()).unwrap();
    let q = reopen(dir.path());
    assert_eq!(history(&q, A).unwrap(), (l - 1, list, false));
    round(&q);
    let (_, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(hist, joined_spenders_at_or_below(&q, A, l - 1));
    assert_eq!(hist, vec![], "the spends were in the block at the old mark");
}

/// On the per-script path scripts go fewest creates first.
#[test]
fn per_script_path_goes_fewest_creates_first() {
    let (_dir, q) = new_query("shsi-hist-order");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    let b = g.pay_each(&q, B, 20);
    g.spend(&q, &[a[0], b[0]], 1);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let c_creates = q.store().scripthash.create_count(&script_hash(C)).unwrap();
    assert!(c_creates > 30, "{c_creates}");
    rbitcoin_log::capture_logs(true);
    let r = round(&q);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(r.path, Some(ShSpendHistoryPath::PerScript));
    let order: Vec<[u8; 32]> = r.runs.iter().map(|run| run.scripthash).collect();
    assert_eq!(order, vec![script_hash(B), script_hash(A), script_hash(C)]);
    // One progress line as the per-script phase begins, before any script
    // is done; the next scripts fall inside its ten minutes.
    let progress: Vec<&String> = logs
        .iter()
        .map(|(_, l)| l)
        .filter(|l| l.starts_with("sh-spend-index: progress "))
        .collect();
    assert_eq!(
        progress,
        vec![
            "sh-spend-index: progress phase=script scan_done=true tracked=3 history_done=0 \
             history_pending=3 pass=none at_bytes=none proc_read_kib_s=unknown"
        ],
        "{logs:?}"
    );
    let info = q.sh_spend_info().unwrap();
    assert_eq!(info.tracked, 3);
    assert_eq!(info.history_done, 3);
    assert_eq!(info.history_pending, 0);
    for s in [A, B, C] {
        let (l, hist, done) = history(&q, s).unwrap();
        assert!(done);
        assert_eq!(hist, joined_spenders_at_or_below(&q, s, l));
    }
    assert_eq!(round(&q).path, None, "nothing pending");
}

/// The path rule: per script while the pending creates at three pages
/// of 4 KiB each read less than one pass, the pass from there on.
#[test]
fn history_path_is_per_script_below_one_pass() {
    use rbitcoin_query::sh_spend_index::sh_spend_history_path_for as path;
    assert_eq!(SH_SPEND_RANDOM_PAGES_PER_CREATE * 4096, 12_288);
    assert_eq!(path(0, 1), ShSpendHistoryPath::PerScript);
    assert_eq!(path(99, 12_288 * 100), ShSpendHistoryPath::PerScript);
    assert_eq!(path(100, 12_288 * 100), ShSpendHistoryPath::Sequential);
    assert_eq!(path(1, 0), ShSpendHistoryPath::Sequential);
    assert_eq!(path(u64::MAX, u64::MAX), ShSpendHistoryPath::Sequential);
    // Mainnet sizes of 2026-12-09: txout.body, spent.body, spent.delta/.
    let mainnet = 110_595_407_872 + 32_406_761_472 + 4_191_895_696u64;
    assert_eq!(path(11_978_000, mainnet), ShSpendHistoryPath::PerScript);
    assert_eq!(path(11_979_000, mainnet), ShSpendHistoryPath::Sequential);
}

/// The chain of [`history_is_the_join_up_to_live_from`] plus a second
/// tracked script and an output whose only spender left the best chain:
/// A has a multi-spender slot, one transaction spending three of its
/// outputs, a create spent in its own block, and a slot naming a spender
/// no block holds any more. Returns the scan's `live_from`.
fn pass_chain(q: &Query, g: &mut Gen) -> (Vec<[u8; 32]>, u32) {
    g.first(q);
    let a = g.pay_each(q, A, 30);
    let b = g.pay_each(q, B, 20);
    g.spend(q, &[a[0]], 1);
    g.disconnect(q);
    g.spend(q, &[a[0], a[1], b[0]], 1);
    g.spend(q, &a[2..5], 3);
    g.spend(q, &[a[20]], 1);
    g.disconnect(q);
    g.spend(q, &a[5..8], 1);
    let cb = g.tx(&[], &[(10_000, C)]);
    let pay = g.tx(&[(cb.tx.txid, 0)], &[(1_000, A)]);
    let spend = g.tx(&[(pay.tx.txid, 0)], &[(900, C)]);
    g.block(q, &[cb, pay, spend]);
    let a0 = q.tx_fk_by_txid(&a[0]).unwrap().unwrap();
    assert_eq!(q.store().spenders_create(a0, 0).unwrap().len(), 2);
    assert!(q.store().txs.get_output_spender_meta(a0, 0).unwrap().0);
    let a20 = q.tx_fk_by_txid(&a[20]).unwrap().unwrap();
    let (_, field, _) = q.store().txs.get_output_spender_meta(a20, 0).unwrap();
    assert!(
        field.is_null()
            || !q
                .store()
                .is_confirmed_strong_at(field, q.tip_height().map(|h| h.0))
                .unwrap(),
        "a20's slot names no best-chain spender"
    );
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let l = q
        .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran")
        .live_from;
    (a, l)
}

/// Outputs of `script` times their best-chain spenders at or below
/// `live_from`, from the full join.
fn joined_edges_at_or_below(q: &Query, script: &[u8], live_from: u32) -> u64 {
    let sh = script_hash(script);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let joined = {
        let _lift = lift_max_sh_creates();
        q.sh_join(&sh, ShJoinNeed::BALANCE, None, &view).unwrap()
    };
    let mut below = std::collections::HashSet::new();
    for h in 0..=live_from {
        below.extend(q.block_tx_fks(Height(h)).unwrap());
    }
    joined
        .iter()
        .flat_map(|o| o.spender_fks.iter())
        .filter(|fk| below.contains(fk))
        .count() as u64
}

fn assert_histories_are_the_join(q: &Query) {
    for s in [A, B, C] {
        let (l, hist, done) = history(q, s).unwrap();
        assert!(done, "{s:?}");
        assert_eq!(hist, joined_spenders_at_or_below(q, s, l), "{s:?}");
    }
}

/// The sequential pass gives every pass script the full join's spenders
/// at or below its `live_from`, over many chunks and runs: chunks of 7
/// creates, a run every 3 edges.
#[test]
fn pass_history_is_the_join_up_to_live_from() {
    let (dir, q) = new_query("shsi-pass");
    let mut g = Gen::default();
    let (a, l) = pass_chain(&q, &mut g);
    g.spend(&q, &a[8..10], 1);
    q.set_sh_spend_pass_sizes(7, 3);
    let r = pass_round(&q, &mut || Box::new(free()));
    assert_eq!(r.path, Some(ShSpendHistoryPath::Sequential));
    assert!(!r.stopped);
    let pass = r.pass.expect("pass ran");
    assert!(pass.done);
    assert_eq!(pass.scripts_done, 3);
    assert!(pass.runs > 2, "{pass:?}");
    assert_eq!(pass.run_bytes % SH_SPEND_PASS_EDGE_LEN as u64, 0);
    // Every output of the chain paying a pass script, read through the
    // per-tx reader, the outputs of disconnected blocks included.
    let pass_scripts = [script_hash(A), script_hash(B), script_hash(C)];
    let last = q.store().fence_max_connected_fk();
    let mut outs = 0u64;
    for fk in 1..=last {
        for o in q.tx_output_run_class_a(Fk(fk)).unwrap() {
            outs += u64::from(pass_scripts.contains(&script_hash(&o.script)));
        }
    }
    assert_eq!(pass.outs, outs);
    // An edge per output and best-chain spender at or below `live_from`:
    // the slot's spender that left the best chain and the replaced one in
    // the multi-spender list are not edges.
    let edges: u64 = [A, B, C]
        .iter()
        .map(|s| joined_edges_at_or_below(&q, s, history(&q, s).unwrap().0))
        .sum();
    assert_eq!(pass.edges, edges);
    assert_histories_are_the_join(&q);
    let (hl, hist, _) = history(&q, A).unwrap();
    assert_eq!(hl, l);
    assert_eq!(hist.len(), 2 + 1 + 3 + 1);
    assert_eq!(
        pass.spenders,
        [A, B, C]
            .iter()
            .map(|s| history(&q, s).unwrap().1.len() as u64)
            .sum::<u64>()
    );
    let (_, live_list) = live(&q, A).unwrap();
    let mut both: Vec<Fk> = hist.iter().chain(live_list.iter()).copied().collect();
    both.sort_unstable_by_key(|f| f.0);
    assert_eq!(both, joined_spenders_above(&q, A, 0));
    assert!(!dir.path().join(SH_SPEND_PASS_DIR).exists());
    let info = q.sh_spend_info().unwrap();
    assert_eq!((info.history_done, info.history_pending), (3, 0));
    assert_eq!(info.history_pass, None);
    assert_eq!(info.work.history_postings, pass.spenders);
    assert_eq!(pass_round(&q, &mut || Box::new(free())).path, None);
}

/// A pass stopped while it reads resumes from its state after a restart,
/// and a disconnect before the merge lowers `live_from` below the block
/// whose spends the pass read: they stay out.
#[test]
fn pass_resumes_after_a_stop_in_the_read() {
    let (dir, q) = new_query("shsi-pass-read");
    let state_file = dir.path().join(SH_SPEND_PASS_DIR).join("state");
    let mut g = Gen::default();
    let (a, _) = pass_chain(&q, &mut g);
    let top = g.spend(&q, &a[10..12], 1);
    // Tracked again at the new tip: `live_from` is `top` for every script.
    q.set_sh_spend_index(false).unwrap();
    std::fs::remove_file(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    let l = q
        .sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran")
        .live_from;
    assert_eq!(l, top);
    q.set_sh_spend_pass_sizes(7, 3);
    let r = pass_round(&q, &mut || Box::new(stop_after(4)));
    assert!(r.stopped);
    let pass = r.pass.unwrap();
    assert!(!pass.done);
    assert_eq!(pass.scripts_done, 0);
    let info = q
        .sh_spend_info()
        .unwrap()
        .history_pass
        .expect("pass under way");
    assert!(!info.merging);
    assert!(info.runs >= 1, "{info:?}");
    assert!(info.next_fk > 1 && info.next_fk <= info.last_fk, "{info:?}");
    for s in [A, B, C] {
        assert!(!history(&q, s).unwrap().2);
    }
    let keys_on_disk =
        ShSpendKeys::decode(&std::fs::read(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap()).unwrap();
    for sh in &on_disk_scripts(&state_file) {
        assert!(
            keys_on_disk.keys.contains_key(sh),
            "the keys file names every pass script"
        );
    }
    let on_disk = ShSpendPassState::decode(&std::fs::read(&state_file).unwrap()).unwrap();
    assert_eq!(on_disk.next_fk, info.next_fk);
    assert_eq!(on_disk.runs, info.runs);
    let join_before: Vec<Vec<Fk>> = [A, B, C]
        .iter()
        .map(|s| joined_spenders_above(&q, s, 0))
        .collect();
    drop(q);

    // A restart: the next round reads the state from disk and goes on from
    // its next fk; the edges read after the last run were only in RAM.
    let q = reopen(dir.path());
    let join_after: Vec<Vec<Fk>> = [A, B, C]
        .iter()
        .map(|s| joined_spenders_above(&q, s, 0))
        .collect();
    assert_eq!(join_after, join_before);
    assert_eq!(
        q.sh_spend_info().unwrap().history_pass.map(|p| p.next_fk),
        Some(info.next_fk)
    );
    g.disconnect(&q);
    let r = pass_round(&q, &mut || Box::new(free()));
    assert!(r.pass.unwrap().done);
    let (hl, hist, _) = history(&q, A).unwrap();
    assert_eq!(hl, top - 1);
    assert_histories_are_the_join(&q);
    assert_eq!(
        hist.len(),
        2 + 1 + 3 + 1,
        "the disconnected block's spends stay out"
    );
}

#[test]
fn progress_line_names_the_pass_position_every_ten_minutes_and_at_phase_changes() {
    let (dir, q) = new_query("shsi-progress");
    let mut g = Gen::default();
    let progress = |logs: &[(rbitcoin_log::Level, String)]| -> Vec<String> {
        logs.iter()
            .map(|(_, l)| l.clone())
            .filter(|l| l.starts_with("sh-spend-index: progress "))
            .collect()
    };
    // The first scan logs one line as it begins: nothing is tracked yet,
    // and the position is in the overflow head files, all the store has.
    rbitcoin_log::capture_logs(true);
    let (a, _) = pass_chain(&q, &mut g);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    let total = rbitcoin_store::sh_census::sh_census_overflow_bytes(dir.path()).unwrap();
    let lines = progress(&logs);
    assert_eq!(lines.len(), 1, "{logs:?}");
    let rest = lines[0]
        .strip_prefix(
            "sh-spend-index: progress phase=scan scan_done=false tracked=0 history_done=0 \
             history_pending=0 pass=none slots=",
        )
        .and_then(|l| l.strip_suffix(" proc_read_kib_s=unknown"))
        .unwrap_or_else(|| panic!("{}", lines[0]));
    let (at, of) = rest
        .split_once(&format!(" of {} (", total / 8))
        .unwrap_or_else(|| panic!("{rest}"));
    let at: u64 = at.parse().unwrap();
    assert!(at > 0 && at <= total / 8, "{rest}");
    assert!(of.contains("%) run_s="), "{rest}");
    g.spend(&q, &a[10..12], 1);
    q.set_sh_spend_index(false).unwrap();
    std::fs::remove_file(dir.path().join(SH_SPEND_KEYS_NAME)).unwrap();
    q.set_sh_spend_index(true).unwrap();
    // A second scan inside the ten minutes of the first logs no line.
    let stop = AtomicBool::new(false);
    rbitcoin_log::capture_logs(true);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_eq!(progress(&logs), Vec::<String>::new(), "{logs:?}");
    q.set_sh_spend_pass_sizes(7, 3);

    // The pass read logs its first line on the phase change, after its
    // first chunk (creates 1..=7), with that chunk's end as the position.
    rbitcoin_log::capture_logs(true);
    let r = pass_round(&q, &mut || Box::new(stop_after(4)));
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(r.stopped);
    let last_fk = q.sh_spend_info().unwrap().history_pass.unwrap().last_fk;
    let (at, total) = q.sh_spend_pass_at_bytes(7, last_fk).unwrap().unwrap();
    let loc = q.store().txs.create_loc.range_batch(&[Fk(7)]).unwrap()[0].unwrap();
    assert_eq!(at, loc.txout.0 + loc.txout.1 + loc.spent.0 + loc.spent.1);
    assert_eq!(loc.spent.1, 8 * u64::from(loc.n_out));
    let (end, total_again) = q.sh_spend_pass_at_bytes(last_fk, last_fk).unwrap().unwrap();
    assert_eq!((end, total_again), (total, total));
    assert!(0 < at && at < total, "{at} of {total}");
    let pass_lines: Vec<&String> = logs
        .iter()
        .map(|(_, l)| l)
        .filter(|l| l.starts_with("sh-spend-index: progress phase=pass "))
        .collect();
    assert_eq!(pass_lines.len(), 1, "{logs:?}");
    let pct = format!("{:.1}", at as f64 * 100.0 / total as f64);
    assert!(
        pass_lines[0].contains(" scan_done=true tracked=3 history_done=0 history_pending=3 ")
            && pass_lines[0].contains(&format!(" pass_last_fk={last_fk} "))
            && pass_lines[0].contains(&format!(" at_bytes={at} of {total} ({pct}%) ")),
        "{}",
        pass_lines[0]
    );

    // Same phase inside ten minutes: no line. A new phase: a line at once.
    // Ten minutes later: a line with the read rate since the last one.
    let info = q.sh_spend_info().unwrap().history_pass.unwrap();
    let t = std::time::Instant::now();
    let pos = |phase, read| ShSpendPosition {
        phase,
        at_bytes: None,
        read_bytes: read,
        scan: None,
    };
    assert_eq!(
        q.sh_spend_progress(
            ShSpendPosition {
                phase: ShSpendPhase::Pass,
                at_bytes: Some((at, total)),
                read_bytes: Some(1),
                scan: None,
            },
            t
        ),
        None
    );
    let wait = |rate: &str| {
        format!(
            "sh-spend-index: progress phase=wait scan_done=true tracked=3 history_done=0 \
             history_pending=3 pass_next_fk={} pass_last_fk={} pass_runs={} pass_merging=false \
             at_bytes=none proc_read_kib_s={rate}",
            info.next_fk, info.last_fk, info.runs
        )
    };
    let read = 5_000_000u64;
    assert_eq!(
        q.sh_spend_progress(pos(ShSpendPhase::Wait, Some(read)), t),
        Some(wait("unknown"))
    );
    let every = SH_SPEND_PROGRESS_EVERY;
    assert_eq!(every, std::time::Duration::from_secs(600));
    let almost = t + every - std::time::Duration::from_secs(1);
    assert_eq!(
        q.sh_spend_progress(pos(ShSpendPhase::Wait, Some(read)), almost),
        None
    );
    assert_eq!(
        q.sh_spend_progress(
            pos(ShSpendPhase::Wait, Some(read + 600 * 3 * 1024)),
            t + every
        ),
        Some(wait("3.0"))
    );
    // Without a read counter the rate is unknown, never a number.
    assert_eq!(
        q.sh_spend_progress(pos(ShSpendPhase::Wait, None), t + every * 2),
        Some(wait("unknown"))
    );
    // A new phase starts its own rate: unknown on its first line, even
    // with a read counter on both lines.
    let t3 = t + every * 3;
    assert_eq!(
        q.sh_spend_progress(pos(ShSpendPhase::Wait, Some(read)), t3),
        Some(wait("unknown"))
    );
    let merge_line = q
        .sh_spend_progress(pos(ShSpendPhase::Merge, Some(read + 1024)), t3 + every)
        .unwrap();
    assert!(
        merge_line.ends_with(" proc_read_kib_s=unknown"),
        "{merge_line}"
    );

    // The rest of the pass: a line as the read goes on and one as the
    // merge begins, with no script done yet of the three tracked and no
    // remaining time on the merge's first line.
    rbitcoin_log::capture_logs(true);
    let r = pass_round(&q, &mut || Box::new(free()));
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(r.pass.unwrap().done);
    let phases: Vec<&str> = logs
        .iter()
        .filter_map(|(_, l)| l.strip_prefix("sh-spend-index: progress phase="))
        .map(|l| l.split(' ').next().unwrap())
        .collect();
    assert_eq!(phases, vec!["pass", "merge"], "{logs:?}");
    let merge = logs
        .iter()
        .map(|(_, l)| l)
        .find(|l| l.starts_with("sh-spend-index: progress phase=merge "))
        .unwrap();
    assert!(
        merge.contains(" history_done=0 history_pending=3 ")
            && merge.contains(" pass_merging=true ")
            && merge.contains(" scripts_done=0 of 3 (0.0%) eta_s=unknown "),
        "{merge}"
    );
}

/// A pass stopped in its merge keeps the scripts it completed, empties a
/// script it starts again, and a disconnect of a block at or below
/// `live_from` takes the block's spends out of the completed histories.
#[test]
fn pass_resumes_after_a_stop_in_the_merge() {
    let (_dir, q) = new_query("shsi-pass-merge");
    let mut g = Gen::default();
    let (a, l) = pass_chain(&q, &mut g);
    // One chunk for the whole chain: the read asks once, the merge once
    // per script; the third question stops it after the first script.
    q.set_sh_spend_pass_sizes(1 << 20, 1 << 20);
    let r = pass_round(&q, &mut || Box::new(stop_after(3)));
    let pass = r.pass.unwrap();
    assert!(!pass.done);
    assert_eq!(pass.scripts_done, 1);
    assert!(q.sh_spend_info().unwrap().history_pass.unwrap().merging);
    let done: Vec<bool> = [A, B, C]
        .iter()
        .map(|s| history(&q, s).unwrap().2)
        .collect();
    assert_eq!(done.iter().filter(|d| **d).count(), 1, "{done:?}");
    g.disconnect(&q);
    let r = pass_round(&q, &mut || Box::new(free()));
    let pass = r.pass.unwrap();
    assert!(pass.done);
    assert_eq!(pass.scripts_done, 2);
    let (hl, hist, _) = history(&q, A).unwrap();
    assert_eq!(hl, l - 1);
    assert_eq!(hist.len(), 2 + 1 + 3, "the last block's spend is gone");
    assert_histories_are_the_join(&q);
    let _ = a;
}

/// The merge's position counts the scripts it completes: stopped as it
/// asks before the third script, it last named one of three done, the
/// position it reached as the second began.
#[test]
fn the_merge_position_counts_the_scripts_it_completes() {
    let (_dir, q) = new_query("shsi-pass-merge-pos");
    let mut g = Gen::default();
    pass_chain(&q, &mut g);
    q.set_sh_spend_pass_sizes(1 << 20, 1 << 20);
    let r = pass_round(&q, &mut || Box::new(stop_after(4)));
    assert_eq!(r.pass.unwrap().scripts_done, 2);
    let st = q.sh_spend_status().unwrap();
    assert_eq!(
        (st.phase, st.done, st.total),
        (Some("merge"), Some(1), Some(3))
    );
}

fn on_disk_scripts(state_file: &std::path::Path) -> Vec<[u8; 32]> {
    ShSpendPassState::decode(&std::fs::read(state_file).unwrap())
        .unwrap()
        .scripts
}

/// A history list the merge finds filled is emptied before it is filled
/// again: here A's complete history, from before a keys file that lost its
/// mark and names a lower `live_from`.
#[test]
fn pass_empties_a_history_it_fills() {
    let (dir, q) = new_query("shsi-pass-clear");
    let mut g = Gen::default();
    let (_, l) = pass_chain(&q, &mut g);
    round(&q);
    let (_, before, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(before.len(), 2 + 1 + 3 + 1);
    let mut keys = q.sh_spend.snapshot().unwrap();
    keys.history_done.clear();
    *keys.keys.get_mut(&script_hash(A)).unwrap() = l - 1;
    q.set_sh_spend_index(false).unwrap();
    std::fs::write(dir.path().join(SH_SPEND_KEYS_NAME), keys.encode()).unwrap();
    q.set_sh_spend_index(true).unwrap();
    assert_eq!(history(&q, A).unwrap(), (l - 1, before, false));
    let r = pass_round(&q, &mut || Box::new(free()));
    assert!(r.pass.unwrap().done);
    let (_, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(
        hist.len(),
        2 + 1 + 3,
        "the spend in the block at the old mark is gone"
    );
    assert_histories_are_the_join(&q);
}

/// The pass state: a round trip, and a file that is not one.
#[test]
fn pass_state_decodes_only_its_own_format() {
    let s = ShSpendPassState {
        last_fk: 9,
        next_fk: 4,
        runs: 2,
        scripts: vec![[1; 32], [2; 32]],
    };
    assert_eq!(ShSpendPassState::decode(&s.encode()), Some(s.clone()));
    let mut bad = s.encode();
    bad[0] ^= 1;
    assert_eq!(ShSpendPassState::decode(&bad), None, "magic");
    let mut bad = s.encode();
    bad.pop();
    assert_eq!(ShSpendPassState::decode(&bad), None, "length");
    let unsorted = ShSpendPassState {
        scripts: vec![[2; 32], [1; 32]],
        ..s
    };
    assert_eq!(ShSpendPassState::decode(&unsorted.encode()), None, "order");
}

/// The history key of a script is neither the script's key nor its live key.
#[test]
fn history_key_is_its_own_key() {
    let sh = script_hash(A);
    let h = rbitcoin_query::sh_spend_index::sh_spend_history_key(&sh);
    assert_ne!(h, sh);
    assert_ne!(h, sh_spend_live_key(&sh));
    assert_ne!(
        h,
        rbitcoin_query::sh_spend_index::sh_spend_history_key(&script_hash(B))
    );
}

/// A and C above the threshold, some coins of A spent, and a last block
/// that spends one more, published without its spend slots. The scan
/// tracks both scripts from that block.
fn tracked_at_an_unannotated_block(label: &str) -> (TempDir, Query, Unannotated) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..3], 1);
    q.set_sh_spend_index(true).unwrap();
    let txs = [g.tx(&[], &[(50, C)]), g.tx(&[(a[3], 0)], &[(900, C)])];
    let block = g.publish(&q, &txs);
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let (live_from, _, _) = history(&q, A).expect("tracked");
    assert_eq!(live_from, q.tip_height().unwrap().0);
    (dir, q, block)
}

/// The index is on, its keys file is there, and A and C still wait for
/// their histories.
fn assert_waiting(dir: &TempDir, q: &Query) {
    assert!(q.sh_spend_index_enabled(), "the index stays on");
    assert!(dir.path().join(SH_SPEND_KEYS_NAME).exists(), "keys file");
    for script in [A, C] {
        assert!(!history(q, script).expect("tracked").2, "not done");
    }
}

fn assert_histories_whole(q: &Query) {
    for script in [A, C] {
        let (live_from, list, done) = history(q, script).expect("tracked");
        assert!(done);
        assert_eq!(list, joined_spenders_at_or_below(q, script, live_from));
    }
}

/// A confirm write publishes its height before it writes the block's spend
/// slots. A history read from the slots in between would lack the block's
/// spends for good, as the live list starts above it. The per-script round
/// leaves such a script for the next round, with the index on, and logs
/// one line for all of them.
#[test]
fn a_script_history_waits_for_the_spend_slots_of_its_last_block() {
    let (dir, q, block) = tracked_at_an_unannotated_block("shsi-slots-script");
    rbitcoin_log::capture_logs(true);
    let r = round(&q);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert_waiting(&dir, &q);
    assert!(r.stopped && r.runs.is_empty(), "{r:?}");
    let waits = logs.iter().filter(|(_, l)| l.contains(" wait")).count();
    assert_eq!(waits, 1, "two scripts wait: {logs:?}");

    block.annotate(&q);
    let r = round(&q);
    assert!(!r.stopped, "{r:?}");
    assert_eq!(r.runs.len(), 2);
    assert_histories_whole(&q);
}

/// The shared history pass waits likewise, before its first read and also
/// when it is resumed: it keeps its position and its runs.
#[test]
fn the_history_pass_waits_for_the_spend_slots_and_keeps_its_position() {
    let (dir, q, block) = tracked_at_an_unannotated_block("shsi-slots-pass");
    q.set_sh_spend_pass_sizes(4, 1);
    let r = pass_round(&q, &mut || Box::new(free()));
    assert_waiting(&dir, &q);
    assert!(r.stopped, "{r:?}");
    let at = q.sh_spend_pass_info().expect("under way");
    assert_eq!((at.next_fk, at.runs), (1, 0), "nothing read");

    block.annotate(&q);
    assert!(pass_round(&q, &mut || Box::new(stop_after(4))).stopped);
    let at = q.sh_spend_pass_info().expect("under way");
    assert!(at.next_fk > 1 && at.runs > 0 && !at.merging, "{at:?}");
    let token = q
        .store()
        .note_spend_annotate_pending(q.tip_height().unwrap().0);
    assert!(pass_round(&q, &mut || Box::new(free())).stopped);
    assert_waiting(&dir, &q);
    assert_eq!(q.sh_spend_pass_info(), Some(at));

    q.store().clear_spend_annotate_pending(token);
    assert!(!pass_round(&q, &mut || Box::new(free())).stopped);
    assert_histories_whole(&q);
}
