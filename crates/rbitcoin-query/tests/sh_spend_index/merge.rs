//! The merge of the sequential history pass: its stops and its pace
//! inside one script, the bytes it counts, and when a script's done mark
//! goes to disk.

use super::*;
use rbitcoin_store::read_count;

/// Edges the merge reads between two looks at its pacer.
const STEP: usize = rbitcoin_query::sh_spend_history::SH_SPEND_PASS_CHUNK as usize;

/// Runs `at` with the number of each wait, from 1; cancelled once it
/// returned true.
struct AtWait<F: FnMut(u32) -> bool> {
    waits: u32,
    at: F,
    stop: bool,
}

impl<F: FnMut(u32) -> bool> AtWait<F> {
    fn new(at: F) -> Self {
        Self {
            waits: 0,
            at,
            stop: false,
        }
    }
}

impl<F: FnMut(u32) -> bool> ShSpendPacer for AtWait<F> {
    fn io(&mut self) -> Option<ProcIo> {
        None
    }
    /// Asked once when the pace starts and once in each wait.
    fn own_bytes(&mut self) -> u64 {
        if self.waits > 0 {
            self.stop |= (self.at)(self.waits);
        }
        self.waits += 1;
        0
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        self.stop
    }
}

fn activate(q: &Query) {
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
}

/// A pass over A alone that has read its creates into one run holding
/// `edges`, spenders of A.
fn merging_pass(q: &Query, edges: &[Fk]) {
    q.sh_spend_pass_start(&[script_hash(A)]).unwrap();
    let dir = q.store().path().join(SH_SPEND_PASS_DIR);
    let mut state = ShSpendPassState::decode(&std::fs::read(dir.join("state")).unwrap()).unwrap();
    state.next_fk = state.last_fk + 1;
    state.runs = 1;
    let run: Vec<u8> = edges
        .iter()
        .flat_map(|fk| [&0u32.to_le_bytes()[..], &fk.0.to_le_bytes()].concat())
        .collect();
    std::fs::write(dir.join("run.0"), run).unwrap();
    std::fs::write(dir.join("state"), state.encode()).unwrap();
}

/// The merge looks at its pacer after every [`STEP`] edges it read, also
/// inside one script, when they are duplicates, and when the script is
/// done already. A stop in between leaves the script pending, and the next
/// round fills it from its start. All the bytes of a run count as read by
/// the thread, in the page a record is cut by a buffer too.
#[test]
fn the_merge_stops_and_waits_inside_a_script_and_counts_its_run() {
    let (_dir, q) = new_query("shsm-step");
    let mut g = Gen::default();
    g.first(&q);
    let a = g.pay_each(&q, A, 30);
    g.spend(&q, &a[..6], 1);
    activate(&q);
    let spenders = joined_spenders_above(&q, A, 0);
    assert_eq!(spenders.len(), 6);
    let mut edges = vec![spenders[0]; 2 * STEP];
    edges.extend(&spenders);
    merging_pass(&q, &edges);

    let r = pass_round(&q, &mut AtWait::new(|_| true));
    let pass = r.pass.unwrap();
    assert!(r.stopped && !pass.done, "{pass:?}");
    assert_eq!(pass.scripts_done, 0, "stopped inside A");
    assert!(!history(&q, A).unwrap().2);

    let waits = std::cell::Cell::new(0);
    let count = || {
        AtWait::new(|n| {
            waits.set(n);
            false
        })
    };
    let before = read_count::now();
    let r = pass_round(&q, &mut count());
    let read = read_count::now().since(before).bytes;
    assert!(r.pass.unwrap().done);
    assert_eq!(waits.get(), 3, "two steps and the script's end");
    assert!(
        read >= (edges.len() * SH_SPEND_PASS_EDGE_LEN) as u64,
        "{read}"
    );
    let (_, hist, done) = history(&q, A).unwrap();
    assert!(done);
    assert_eq!(hist, spenders, "each once, those of the stopped run gone");

    merging_pass(&q, &edges);
    let r = pass_round(&q, &mut count());
    assert!(r.pass.unwrap().done);
    assert_eq!(waits.get(), 2, "A is done already");
    assert_eq!(history(&q, A).unwrap().1, spenders);
}

/// Scripts whose histories a merge or a round completes are marked on disk
/// together, not one file per script, and before the pass is removed. A
/// crash before that repeats them.
#[test]
fn done_marks_go_to_disk_in_batches_and_a_crash_repeats_the_scripts() {
    let scripts: Vec<[u8; 2]> = (0x51..0x59).map(|b| [0x60, b]).collect();
    let to: Vec<&[u8]> = scripts.iter().map(|s| &s[..]).collect();
    for path in [
        ShSpendHistoryPath::Sequential,
        ShSpendHistoryPath::PerScript,
    ] {
        let (dir, q) = new_query("shsm-marks");
        let mut g = Gen::default();
        g.first(&q);
        let fund: Vec<(u64, &[u8])> = (0..30).map(|_| (10_000u64, C)).collect();
        let cb = g.tx(&[], &fund);
        let cb_id = cb.tx.txid;
        let mut txs = vec![cb];
        for i in 0..30 {
            let outs: Vec<(u64, &[u8])> = to.iter().map(|s| (1_000u64, *s)).collect();
            txs.push(g.tx(&[(cb_id, i)], &outs));
        }
        let paid = txs[1].tx.txid;
        g.block(&q, &txs);
        let cb = g.tx(&[], &[(50, C)]);
        let ins: Vec<([u8; 32], u32)> = (0..to.len() as u32).map(|v| (paid, v)).collect();
        let spend = g.tx(&ins, &[(900, C)]);
        g.block(&q, &[cb, spend]);
        activate(&q);

        let on_disk = |d: &std::path::Path| {
            let raw = std::fs::read(d.join(SH_SPEND_KEYS_NAME)).unwrap();
            ShSpendKeys::decode(&raw).unwrap().history_done.len()
        };
        let in_memory = || q.sh_spend_info().unwrap().history_done as usize;
        let seen = std::cell::RefCell::new(std::collections::BTreeSet::new());
        let crash = tempfile_dir(dir.path());
        let r = q.sh_spend_backfill_round_on(
            ShSpendBackfillThrottle::default(),
            &mut AtWait::new(|_| {
                seen.borrow_mut().insert(on_disk(dir.path()));
                if in_memory() >= 4 && !crash.exists() {
                    copy_dir(dir.path(), &crash);
                }
                false
            }),
            Some(path),
        );
        assert!(!r.stopped);
        assert_eq!(on_disk(dir.path()), to.len());
        let seen = seen.into_inner();
        assert!(seen.len() <= 2, "{path:?}: a file per script, {seen:?}");
        assert!(!dir.path().join(SH_SPEND_PASS_DIR).exists());

        assert!(crash.exists(), "{path:?}: a wait with scripts marked");
        let again = reopen(&crash);
        let r = pass_round(&again, &mut free());
        assert!(!r.stopped);
        for s in &to {
            assert_eq!(history(&again, s), history(&q, s), "{path:?} {s:?}");
            assert_eq!(history(&again, s).unwrap().1.len(), 1);
        }
        drop(again);
        let _ = std::fs::remove_dir_all(&crash);
    }
}

/// A path next to `dir` that does not exist.
fn tempfile_dir(dir: &std::path::Path) -> std::path::PathBuf {
    let mut name = dir.file_name().unwrap().to_owned();
    name.push(".crash");
    dir.with_file_name(name)
}

/// With the file times, which tell a census whether a seal is finished.
pub(super) fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let at = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &at);
        } else {
            std::fs::copy(e.path(), &at).unwrap();
            let f = std::fs::File::options().write(true).open(&at).unwrap();
            f.set_modified(e.metadata().unwrap().modified().unwrap())
                .unwrap();
        }
    }
}
