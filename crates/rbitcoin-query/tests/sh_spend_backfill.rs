//! The spend backfill's read pass and its dry run against a chain built
//! through the connect path: the counts against the full join, no store
//! byte written, the read budget, the cancel, and block connects beside it.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::sh_spend_backfill::{
    throttle_wait, ProcIo, ShSpendBackfillThrottle, ShSpendPacer, ShSpendPass, ShSpendProbe,
};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::{script_hash, InputParent, InputRecord, OutputRecord, TxRecord};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

/// Paid by 30 creates, half of them spent.
const A: &[u8] = &[0x52];
/// Paid by 300 creates: an extent list.
const B: &[u8] = &[0x53];
/// Funding outputs and change: 356 creates, rank 3.
const C: &[u8] = &[0x54];
/// Paid by 7 creates: below the rank threshold, above half of it.
const D: &[u8] = &[0x55];

/// Keys above this are ranked: A is rank 1, B rank 2, C rank 3.
const MIN: u32 = 10;

/// `q` before `dir`: the query closes before its directory goes.
struct Chain {
    q: Query,
    dir: TempDir,
    seed: u32,
    tip: Option<(u32, Fk, [u8; 32])>,
}

impl Chain {
    fn new(label: &str) -> Self {
        let (dir, q) = tiny_query_labeled(label);
        q.set_max_sh_creates(0);
        Self {
            q,
            dir,
            seed: 0,
            tip: None,
        }
    }

    fn txid(&mut self) -> [u8; 32] {
        self.seed += 1;
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&self.seed.to_le_bytes());
        txid[31] = 0x5b;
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

    fn block(&mut self, txs: &[TxApply]) {
        let (h, prev_fk, prev_hash) = match self.tip {
            None => (0, Fk::NULL, None),
            Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
        };
        let header = fixture_header(h, 0, prev_fk, prev_hash, txs);
        self.q.commit_class_a_only(&header, txs).unwrap();
        let hfk = self.q.confirm_block(Height(h), &header.hash).unwrap();
        self.tip = Some((h, hfk, header.hash));
        self.q.apply_sh_pending().unwrap();
    }

    /// A coinbase with `n` funding outputs, then `n` transactions each
    /// spending one of them and paying `to` at vout 0 and C at vout 1.
    /// Returns the txids of the paying transactions.
    fn pay_each(&mut self, to: &[u8], n: u32) -> Vec<[u8; 32]> {
        let fund: Vec<(u64, &[u8])> = (0..n).map(|_| (10_000u64, C)).collect();
        let cb = self.tx(&[], &fund);
        let cb_id = cb.tx.txid;
        let mut txs = vec![cb];
        for i in 0..n {
            txs.push(self.tx(&[(cb_id, i)], &[(1_000, to), (8_000, C)]));
        }
        let ids = txs[1..].iter().map(|t| t.tx.txid).collect();
        self.block(&txs);
        ids
    }

    /// A 30-create A with its first 15 outputs spent, a 300-create B, and a
    /// 7-create D.
    fn standard(label: &str) -> Self {
        let mut c = Self::new(label);
        let a = c.pay_each(A, 30);
        c.pay_each(B, 300);
        c.pay_each(D, 7);
        let cb = c.tx(&[], &[(50, C)]);
        let mut txs = vec![cb];
        for id in &a[..15] {
            txs.push(c.tx(&[(*id, 0)], &[(900, C)]));
        }
        c.block(&txs);
        c
    }

    fn probes(&self, probes: &[ShSpendProbe], pacer: &FakePacer) -> Vec<String> {
        self.q.sh_spend_backfill_probes(
            probes,
            ShSpendBackfillThrottle {
                read_kib_s: 1024,
                pause: Duration::ZERO,
            },
            MIN,
            &mut || Box::new(pacer.clone()),
            &mut |_| {},
        )
    }
}

/// A pacer with no clock and no disk: `io` adds `per_io` read bytes per
/// call over a nonzero base, and only `sleep` moves time.
#[derive(Clone)]
struct FakePacer {
    per_io: Option<u64>,
    calls: std::sync::Arc<AtomicU32>,
    slept: std::sync::Arc<std::sync::Mutex<Vec<Duration>>>,
    cancel: std::sync::Arc<AtomicBool>,
}

impl FakePacer {
    fn new(per_io: Option<u64>) -> Self {
        Self {
            per_io,
            calls: Default::default(),
            slept: Default::default(),
            cancel: Default::default(),
        }
    }
    fn slept(&self) -> Vec<Duration> {
        self.slept.lock().unwrap().clone()
    }
}

impl ShSpendPacer for FakePacer {
    fn io(&mut self) -> Option<ProcIo> {
        let per = self.per_io?;
        let n = u64::from(self.calls.fetch_add(1, Ordering::SeqCst));
        // Counters of a process that read before the pass started.
        Some(ProcIo {
            rchar: 2 * per * n + 70_000,
            syscr: n + 50,
            read_bytes: per * n + 90_000,
        })
    }
    fn elapsed(&mut self) -> Duration {
        self.slept().iter().sum()
    }
    fn sleep(&mut self, d: Duration) {
        self.slept.lock().unwrap().push(d);
    }
    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::SeqCst)
    }
}

fn field<'a>(line: &'a str, key: &str) -> &'a str {
    let at = format!(" {key}=");
    let start = line.find(&at).unwrap_or_else(|| panic!("{key} in {line}")) + at.len();
    line[start..].split(' ').next().unwrap()
}

/// Every file under `dir` with its length, mtime, and bytes.
fn snapshot(dir: &Path) -> Vec<(String, u64, std::time::SystemTime, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(p) = stack.pop() {
        let meta = std::fs::symlink_metadata(&p).unwrap();
        if meta.is_dir() {
            for e in std::fs::read_dir(&p).unwrap() {
                stack.push(e.unwrap().path());
            }
            out.push((p.display().to_string(), 0, meta.modified().unwrap(), vec![]));
        } else {
            let bytes = std::fs::read(&p).unwrap();
            out.push((
                p.display().to_string(),
                meta.len(),
                meta.modified().unwrap(),
                bytes,
            ));
        }
    }
    out.sort();
    out
}

#[test]
fn probe_counts_match_the_full_join() {
    let c = Chain::standard("shsb-counts");
    let pacer = FakePacer::new(Some(4096));
    let lines = c.probes(
        &[
            ShSpendProbe {
                rank: 1,
                creates: 1000,
            },
            ShSpendProbe {
                rank: 2,
                creates: 100,
            },
        ],
        &pacer,
    );
    assert_eq!(lines.len(), 3, "{lines:?}");
    let mut emitted = Vec::new();
    let again = c.q.sh_spend_backfill_probes(
        &[ShSpendProbe {
            rank: 4,
            creates: 1,
        }],
        ShSpendBackfillThrottle::default(),
        MIN,
        &mut || Box::new(FakePacer::new(None)),
        &mut |l| emitted.push(l.to_owned()),
    );
    assert_eq!(emitted, again, "every line is emitted as it is done");
    assert_eq!(emitted.len(), 2, "{emitted:?}");
    assert_eq!(field(&lines[0], "keys_above"), "3", "{}", lines[0]);
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let a_stats = {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        c.q.scripthash_chain_stats_in(&script_hash(A), &view)
            .unwrap()
    };
    let a = &lines[1];
    assert_eq!(field(a, "rank"), "1", "{a}");
    assert_eq!(field(a, "key_creates"), "30", "{a}");
    assert_eq!(field(a, "strong_creates"), "30", "{a}");
    assert_eq!(field(a, "creates"), "30", "{a}");
    assert_eq!(
        field(a, "outs"),
        a_stats.funded_txo_count.to_string(),
        "{a}"
    );
    assert_eq!(
        field(a, "spent_outs"),
        a_stats.spent_txo_count.to_string(),
        "{a}"
    );
    assert_eq!(field(a, "outs"), "30", "{a}");
    assert_eq!(field(a, "spent_outs"), "15", "{a}");
    assert_eq!(field(a, "spenders"), "15", "{a}");
    // The fake adds 4096 bytes per sample: start, after the wave, end.
    assert_eq!(field(a, "read_bytes"), "8192", "{a}");
    assert_eq!(field(a, "pages_per_create"), "0.067", "{a}");
    let b = &lines[2];
    assert_eq!(field(b, "rank"), "2", "{b}");
    assert_eq!(field(b, "key_creates"), "300", "{b}");
    assert_eq!(field(b, "strong_creates"), "300", "{b}");
    assert_eq!(field(b, "creates"), "100", "{b}");
    assert_eq!(field(b, "outs"), "100", "{b}");
    assert_eq!(field(b, "spent_outs"), "0", "{b}");
}

#[test]
fn probe_writes_nothing() {
    let c = Chain::standard("shsb-ro");
    let store = c.dir.path().to_path_buf();
    let before = snapshot(&store);
    let pacer = FakePacer::new(None);
    let lines = c.probes(
        &[
            ShSpendProbe {
                rank: 1,
                creates: 30,
            },
            ShSpendProbe {
                rank: 2,
                creates: 300,
            },
        ],
        &pacer,
    );
    assert!(lines.iter().all(|l| !l.contains("failed")), "{lines:?}");
    assert_eq!(field(&lines[2], "creates"), "300", "{}", lines[2]);
    assert!(lines[1].ends_with(" io=unavailable"), "{}", lines[1]);
    assert_eq!(snapshot(&store), before);
}

#[test]
fn pass_sleeps_to_the_read_budget_then_the_pause() {
    let c = Chain::standard("shsb-throttle");
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let sh = script_hash(A);
    let fks = c.q.strong_sh_creates(&sh, &view).unwrap();
    // 2 MiB in the one wave at 1024 KiB/s owes two seconds.
    let mut pacer = FakePacer::new(Some(2 << 20));
    let throttle = ShSpendBackfillThrottle {
        read_kib_s: 1024,
        pause: Duration::from_millis(7),
    };
    let mut waves = 0;
    let pass =
        c.q.sh_spend_backfill_pass(&sh, &fks, &view, throttle, &mut pacer, &mut |_| waves += 1)
            .unwrap();
    assert_eq!(waves, 1);
    assert_eq!(pacer.slept(), vec![Duration::from_millis(2007)]);
    assert_eq!(pass.slept, Duration::from_millis(2007));
    assert_eq!(pass.io.map(|io| io.read_bytes), Some(4 << 20));
    // Without read counters only the pause applies.
    let mut blind = FakePacer::new(None);
    let pass =
        c.q.sh_spend_backfill_pass(&sh, &fks, &view, throttle, &mut blind, &mut |_| {})
            .unwrap();
    assert_eq!(blind.slept(), vec![Duration::from_millis(7)]);
    assert_eq!(pass.io, None);
    assert_eq!(pass.outs, 30);
}

#[test]
fn throttle_wait_owes_the_rest_of_the_budget() {
    assert_eq!(
        throttle_wait(1 << 20, Duration::ZERO, 1024),
        Duration::from_secs(1)
    );
    assert_eq!(
        throttle_wait(1 << 20, Duration::from_millis(400), 1024),
        Duration::from_millis(600)
    );
    assert_eq!(
        throttle_wait(1 << 20, Duration::from_secs(3), 1024),
        Duration::ZERO
    );
    assert_eq!(
        throttle_wait(3 << 20, Duration::ZERO, 2048),
        Duration::from_millis(1500)
    );
    assert_eq!(throttle_wait(1 << 30, Duration::ZERO, 0), Duration::ZERO);
}

#[test]
fn a_cancelled_pass_reads_no_wave() {
    let c = Chain::standard("shsb-cancel");
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let sh = script_hash(B);
    let fks = c.q.strong_sh_creates(&sh, &view).unwrap();
    let mut pacer = FakePacer::new(Some(1));
    pacer.cancel.store(true, Ordering::SeqCst);
    let mut waves = 0;
    let pass =
        c.q.sh_spend_backfill_pass(
            &sh,
            &fks,
            &view,
            ShSpendBackfillThrottle::default(),
            &mut pacer,
            &mut |_| waves += 1,
        )
        .unwrap();
    assert_eq!(waves, 0);
    assert!(pass.cancelled);
    assert_eq!(
        pass,
        ShSpendPass {
            cancelled: true,
            io: pass.io,
            ..ShSpendPass::default()
        }
    );
    let lines = c.probes(
        &[ShSpendProbe {
            rank: 1,
            creates: 1,
        }],
        &pacer,
    );
    assert_eq!(lines.len(), 1, "a cancelled run starts no probe: {lines:?}");
}

#[test]
fn probe_runs_beside_block_connects() {
    let mut c = Chain::standard("shsb-beside");
    let stop = AtomicBool::new(false);
    let runs = AtomicU32::new(0);
    let q = &c.q;
    std::thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(Ordering::SeqCst) || runs.load(Ordering::SeqCst) < 3 {
                let lines = q.sh_spend_backfill_probes(
                    &[ShSpendProbe {
                        rank: 2,
                        creates: 1000,
                    }],
                    ShSpendBackfillThrottle {
                        read_kib_s: 1 << 20,
                        pause: Duration::ZERO,
                    },
                    MIN,
                    &mut || Box::new(FakePacer::new(None)),
                    &mut |_| {},
                );
                assert_eq!(lines.len(), 2, "{lines:?}");
                let b = &lines[1];
                assert!(!b.contains("failed"), "{b}");
                let strong: u64 = field(b, "strong_creates").parse().unwrap();
                assert!((300..=320).contains(&strong), "{b}");
                assert_eq!(field(b, "creates"), field(b, "outs"), "{b}");
                runs.fetch_add(1, Ordering::SeqCst);
            }
        });
        for _ in 0..20 {
            c_block_paying_b(q, &mut c.seed, &mut c.tip);
        }
        stop.store(true, Ordering::SeqCst);
    });
    assert!(runs.load(Ordering::SeqCst) >= 3);
    assert_eq!(
        c.q.scripthash_create_count(&script_hash(B)).unwrap(),
        320,
        "every connect beside the probes landed"
    );
}

/// [`Chain::pay_each`] for one B create, on a shared `Query`.
fn c_block_paying_b(q: &Query, seed: &mut u32, tip: &mut Option<(u32, Fk, [u8; 32])>) {
    let id = |seed: &mut u32| {
        *seed += 1;
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&seed.to_le_bytes());
        txid[31] = 0x5b;
        txid
    };
    let cb_id = id(seed);
    let cb = TxApply {
        tx: TxRecord {
            txid: cb_id,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord::coinbase(u32::MAX, cb_id[..4].to_vec(), vec![])],
        outputs: vec![OutputRecord::unspent(10_000, C.to_vec())],
    };
    let pay = TxApply {
        tx: TxRecord {
            txid: id(seed),
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: cb_id,
            parent: InputParent::Unlinked { vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1_000, B.to_vec())],
    };
    let txs = [cb, pay];
    let (h, prev_fk, prev_hash) =
        tip.map_or((0, Fk::NULL, None), |(h, fk, hash)| (h + 1, fk, Some(hash)));
    let header = fixture_header(h, 0, prev_fk, prev_hash, &txs);
    q.commit_class_a_only(&header, &txs).unwrap();
    let hfk = q.confirm_block(Height(h), &header.hash).unwrap();
    *tip = Some((h, hfk, header.hash));
    q.apply_sh_pending().unwrap();
}

#[test]
fn probe_reports_a_rank_past_the_keys() {
    let c = Chain::standard("shsb-rank");
    let lines = c.probes(
        &[ShSpendProbe {
            rank: 4,
            creates: 5,
        }],
        &FakePacer::new(None),
    );
    assert_eq!(
        lines[1],
        "sh-spend-backfill probe 4:5 failed: rank 4 of 3 keys"
    );
}

#[test]
fn probe_and_proc_io_parse() {
    assert_eq!(
        ShSpendProbe::parse("2:500"),
        Ok(ShSpendProbe {
            rank: 2,
            creates: 500
        })
    );
    for bad in ["0:5", "2:0", "2", ":5", "a:5", "2:-1", ""] {
        assert!(ShSpendProbe::parse(bad).is_err(), "{bad}");
    }
    let text = "rchar: 10\nwchar: 3\nsyscr: 4\nsyscw: 1\nread_bytes: 8192\nwrite_bytes: 0\n";
    let io = ProcIo::parse(text).unwrap();
    assert_eq!(
        io,
        ProcIo {
            rchar: 10,
            syscr: 4,
            read_bytes: 8192
        }
    );
    assert_eq!(ProcIo::parse("rchar: 10\nsyscr: 4\n"), None);
    assert_eq!(
        io.since(ProcIo {
            rchar: 4,
            syscr: 1,
            read_bytes: 9000
        }),
        ProcIo {
            rchar: 6,
            syscr: 3,
            read_bytes: 0
        }
    );
}
