//! The spend backfill's read pass against a chain built
//! through the connect path: the counts against the full join, no store
//! byte written, the read budget, the cancel, and block connects beside it.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::sh_spend_backfill::{
    throttle_wait, ProcIo, ReadPace, ShSpendBackfillThrottle, ShSpendPacer, ShSpendPass,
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
/// Funding outputs and change.
const C: &[u8] = &[0x54];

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

    /// A 30-create A with its first 15 outputs spent and a 300-create B.
    fn standard(label: &str) -> Self {
        let mut c = Self::new(label);
        let a = c.pay_each(A, 30);
        c.pay_each(B, 300);
        let cb = c.tx(&[], &[(50, C)]);
        let mut txs = vec![cb];
        for id in &a[..15] {
            txs.push(c.tx(&[(*id, 0)], &[(900, C)]));
        }
        c.block(&txs);
        c
    }

    /// The backfill pass over every strong create of `script`.
    fn pass(&self, script: &[u8], pacer: &mut FakePacer) -> ShSpendPass {
        pass_of(&self.q, script, pacer)
    }
}

fn pass_of(q: &Query, script: &[u8], pacer: &mut FakePacer) -> ShSpendPass {
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let sh = script_hash(script);
    let fks = q.strong_sh_creates(&sh, &view).unwrap();
    let mut pace = ReadPace::new(ShSpendBackfillThrottle::default(), pacer);
    q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, pacer, &mut |_| {})
        .unwrap()
}

/// A pacer with no clock and no disk: `io` adds `per_io` read bytes per
/// call over a nonzero base, `own_bytes` adds `per_own` per call, and only
/// `sleep` moves time.
#[derive(Clone)]
struct FakePacer {
    per_io: Option<u64>,
    per_own: u64,
    owned: u64,
    calls: std::sync::Arc<AtomicU32>,
    slept: std::sync::Arc<std::sync::Mutex<Vec<Duration>>>,
    cancel: std::sync::Arc<AtomicBool>,
}

impl FakePacer {
    fn new(per_io: Option<u64>) -> Self {
        Self {
            per_io,
            per_own: per_io.unwrap_or(0),
            owned: 0,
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
    fn own_bytes(&mut self) -> u64 {
        self.owned += self.per_own;
        self.owned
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
fn pass_counts_match_the_full_join() {
    let c = Chain::standard("shsb-counts");
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let stats =
        c.q.scripthash_chain_stats_in(&script_hash(A), &view)
            .unwrap();
    let a = c.pass(A, &mut FakePacer::new(Some(4096)));
    assert_eq!(
        (a.creates, a.outs, a.spent_outs, a.spenders),
        (30, 30, 15, 15)
    );
    assert_eq!(a.outs, u64::from(stats.funded_txo_count));
    assert_eq!(a.spent_outs, u64::from(stats.spent_txo_count));
    let b = c.pass(B, &mut FakePacer::new(None));
    assert_eq!((b.creates, b.outs, b.spent_outs), (300, 300, 0));
}

#[test]
fn a_pass_writes_nothing() {
    let c = Chain::standard("shsb-ro");
    let store = c.dir.path().to_path_buf();
    let before = snapshot(&store);
    assert_eq!(c.pass(B, &mut FakePacer::new(None)).creates, 300);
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
    let mut pace = ReadPace::new(throttle, &mut pacer);
    let start = pace.io;
    c.q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, &mut pacer, &mut |_| waves += 1)
        .unwrap();
    assert_eq!(waves, 1);
    // In slices, so a stop is seen between two of them.
    let slice = Duration::from_millis(250);
    let mut want = vec![slice; 8];
    want.push(Duration::from_millis(7));
    assert_eq!(pacer.slept(), want);
    assert_eq!(pace.slept, Duration::from_millis(2007));
    assert_eq!(pace.read_bytes_since(start), 2 << 20);
    // Without read counters the pass owes the bytes it asked for itself.
    let mut blind = FakePacer::new(None);
    blind.per_own = 2 << 20;
    let mut pace = ReadPace::new(throttle, &mut blind);
    let pass =
        c.q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, &mut blind, &mut |_| {})
            .unwrap();
    assert_eq!(blind.slept(), want);
    assert_eq!(pace.io, None);
    assert_eq!(pass.outs, 30);
}

/// The process reads far beyond the budget beside the pass: every wave
/// owes the bytes the pass itself asked for, not the others', so no wait
/// grows and the pass goes on at its own rate.
#[test]
fn reads_beside_the_pass_do_not_grow_its_waits() {
    let c = Chain::standard("shsb-foreign-reads");
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let sh = script_hash(B);
    let one = c.q.strong_sh_creates(&sh, &view).unwrap();
    // Several waves of the same creates.
    let fks: Vec<Fk> = one.iter().copied().cycle().take(40_000).collect();
    let mut pacer = FakePacer::new(Some(1 << 30));
    pacer.per_own = 1 << 20;
    let mut pace = ReadPace::new(ShSpendBackfillThrottle::default(), &mut pacer);
    let pass =
        c.q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, &mut pacer, &mut |_| {})
            .unwrap();
    assert!(pass.waves > 2, "{} waves", pass.waves);
    // 1 MiB of its own per wave at 1024 KiB/s.
    assert_eq!(pace.slept, Duration::from_secs(pass.waves));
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
    let mut pace = ReadPace::new(ShSpendBackfillThrottle::default(), &mut pacer);
    let pass =
        c.q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, &mut pacer, &mut |_| waves += 1)
            .unwrap();
    assert_eq!(waves, 0);
    assert!(pass.cancelled);
    assert_eq!(
        pass,
        ShSpendPass {
            cancelled: true,
            ..ShSpendPass::default()
        }
    );
}

/// Stops at the third question whether the pass is cancelled.
struct StopAtThird(std::cell::Cell<u32>);

impl ShSpendPacer for StopAtThird {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
    fn cancelled(&self) -> bool {
        self.0.set(self.0.get() + 1);
        self.0.get() >= 3
    }
}

/// A cancelled pass goes over none of its remaining creates: it ends at the
/// wave that sees the stop, with what the waves before it read.
#[test]
fn a_cancelled_pass_ends_at_once() {
    let c = Chain::standard("shsb-cancel-ends");
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let sh = script_hash(B);
    let fks = c.q.strong_sh_creates(&sh, &view).unwrap();
    // A wave is one create.
    c.q.set_max_sh_creates(1);
    let mut pacer = StopAtThird(std::cell::Cell::new(0));
    let throttle = ShSpendBackfillThrottle {
        read_kib_s: 0,
        ..Default::default()
    };
    let mut pace = ReadPace::new(throttle, &mut pacer);
    pacer.0.set(0);
    let pass =
        c.q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, &mut pacer, &mut |_| {})
            .unwrap();
    assert!(pass.cancelled);
    assert!(pass.waves < 3, "{pass:?}");
    assert_eq!(pacer.0.get(), 3, "not asked again after the stop");
}

#[test]
fn a_pass_runs_beside_block_connects() {
    let mut c = Chain::standard("shsb-beside");
    let stop = AtomicBool::new(false);
    let runs = AtomicU32::new(0);
    let q = &c.q;
    std::thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(Ordering::SeqCst) || runs.load(Ordering::SeqCst) < 3 {
                let b = pass_of(q, B, &mut FakePacer::new(None));
                assert!((300..=320).contains(&b.creates), "{b:?}");
                assert_eq!(b.creates, b.outs, "{b:?}");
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
        "every connect beside the passes landed"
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
fn proc_io_parses() {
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

/// Cancelled in its first sleep.
#[derive(Default)]
struct StopInSleep(Duration);

impl ShSpendPacer for StopInSleep {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    fn elapsed(&mut self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, d: Duration) {
        self.0 += d;
    }
    fn cancelled(&self) -> bool {
        !self.0.is_zero()
    }
}

/// A long wait ends at a stop that comes meanwhile, not after its whole
/// time.
#[test]
fn a_wait_ends_at_the_stop() {
    let c = Chain::standard("shsb-stop-wait");
    let view = c.q.pin_sh_chain_view().unwrap().unwrap();
    let sh = script_hash(A);
    let fks = c.q.strong_sh_creates(&sh, &view).unwrap();
    let throttle = ShSpendBackfillThrottle {
        pause: Duration::from_secs(60),
        ..Default::default()
    };
    let mut pacer = StopInSleep::default();
    let mut pace = ReadPace::new(throttle, &mut pacer);
    c.q.sh_spend_backfill_pass(&sh, &fks, &view, &mut pace, &mut pacer, &mut |_| {})
        .unwrap();
    assert!(pacer.0 < Duration::from_secs(1), "{:?}", pacer.0);
}

/// A wave decodes a bounded number of outputs, whatever its creates have:
/// B's 300 creates of two outputs go in waves of at most 100 outputs, and
/// the counts are those of one wave.
#[test]
fn a_wave_is_bounded_by_the_outputs_it_decodes() {
    let c = Chain::standard("shsb-wave-outputs");
    let whole = c.pass(B, &mut FakePacer::new(None));
    assert_eq!(whole.waves, 1);
    c.q.set_max_sh_creates(100);
    let split = c.pass(B, &mut FakePacer::new(None));
    assert_eq!(split.waves, 6);
    assert_eq!(ShSpendPass { waves: 1, ..split }, whole);
}
