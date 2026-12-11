//! Per-block scripthash rows against the full join.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, ScriptHashChainStats, TxApply};
use rbitcoin_store::{script_hash, InputParent, InputRecord, OutputRecord, TxRecord};

const A: &[u8] = &[0x52];
const B: &[u8] = &[0x53];
const C: &[u8] = &[0x54];
/// `OP_RETURN` push: unspendable, still history of its own script.
const U: &[u8] = &[0x6a, 0x01, 0x02];

/// A best chain built one block at a time with `commit_class_a_only` and
/// `confirm_block`, then the scripthash write-behind drained.
struct Chain {
    _dir: TempDir,
    q: Query,
    seed: u32,
    tip: Option<(u32, Fk, [u8; 32])>,
}

impl Chain {
    fn new(label: &str) -> Self {
        let (dir, q) = tiny_query_labeled(label);
        q.set_max_sh_creates(0);
        Self {
            _dir: dir,
            q,
            seed: 0,
            tip: None,
        }
    }

    fn txid(&mut self) -> [u8; 32] {
        self.seed += 1;
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&self.seed.to_le_bytes());
        txid[31] = 0x7a;
        txid
    }

    fn coinbase(&mut self, outs: &[(i64, &[u8])]) -> TxApply {
        let txid = self.txid();
        TxApply {
            tx: TxRecord {
                txid,
                version: 2,
                locktime: 0,
                input_count: 1,
                output_count: outs.len() as u32,
            },
            inputs: vec![InputRecord::coinbase(u32::MAX, txid[..4].to_vec(), vec![])],
            outputs: outs
                .iter()
                .map(|(v, s)| OutputRecord::unspent(*v as u64, s.to_vec()))
                .collect(),
        }
    }

    /// `ins` are `(parent txid, vout)`. Connect resolves the parent fk from
    /// the txid, in an earlier block or earlier in the same one.
    fn spend(&mut self, ins: &[([u8; 32], u32)], outs: &[(i64, &[u8])]) -> TxApply {
        let txid = self.txid();
        TxApply {
            tx: TxRecord {
                txid,
                version: 2,
                locktime: 0,
                input_count: ins.len() as u32,
                output_count: outs.len() as u32,
            },
            inputs: ins
                .iter()
                .map(|(prev_txid, vout)| InputRecord {
                    prev_txid: *prev_txid,
                    parent: InputParent::Unlinked { vout: *vout },
                    sequence: u32::MAX,
                    script_sig: vec![],
                    witness: vec![],
                })
                .collect(),
            outputs: outs
                .iter()
                .map(|(v, s)| OutputRecord::unspent(*v as u64, s.to_vec()))
                .collect(),
        }
    }

    /// Connect `txs` on the tip.
    fn block(&mut self, txs: &[TxApply], nonce: u32) {
        let (h, prev_fk, prev_hash) = match self.tip {
            None => (0, Fk::NULL, None),
            Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
        };
        let header = fixture_header(h, nonce, prev_fk, prev_hash, txs);
        self.q.commit_class_a_only(&header, txs).unwrap();
        let hfk = self.q.confirm_block(Height(h), &header.hash).unwrap();
        self.tip = Some((h, hfk, header.hash));
        self.q.apply_sh_pending().unwrap();
    }

    fn disconnect(&mut self) {
        self.q.disconnect_tip().unwrap();
        let h = self.q.tip_height().unwrap();
        let (hfk, rec) = self.q.header_at_height(h).unwrap().unwrap();
        self.tip = Some((h.0, hfk, rec.hash));
    }

    fn rows_at(&self, h: u32, sh: &[u8; 32]) -> ScriptHashChainStats {
        let fks = self.q.block_tx_fks(Height(h)).unwrap();
        self.q
            .sh_block_rows(&fks, |k| k == sh)
            .unwrap()
            .remove(sh)
            .map(|rows| rows.stats())
            .unwrap_or_default()
    }

    /// Sum of every best-chain block's rows for `sh`.
    fn summed(&self, sh: &[u8; 32]) -> ScriptHashChainStats {
        let tip = self.tip.expect("tip").0;
        (0..=tip).fold(ScriptHashChainStats::default(), |acc, h| {
            acc.checked_apply(&self.rows_at(h, sh), false)
                .expect("no overflow")
        })
    }

    fn joined(&self, sh: &[u8; 32]) -> ScriptHashChainStats {
        self.q.scripthash_chain_stats(sh).unwrap()
    }

    /// The full join with the cap lifted on this thread: the reference.
    fn lifted(&self, sh: &[u8; 32]) -> ScriptHashChainStats {
        let view = self.q.pin_sh_chain_view().unwrap().expect("sh view");
        self.lifted_at(sh, &view)
    }

    fn lifted_at(&self, sh: &[u8; 32], view: &rbitcoin_query::ChainView) -> ScriptHashChainStats {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        let joined = self
            .q
            .sh_join(
                sh,
                rbitcoin_query::scripthash::ShJoinNeed::CHAIN_STATS,
                None,
                view,
            )
            .unwrap();
        self.q.chain_stats_from_joined(&joined).unwrap()
    }

    fn view_at(&self, h: u32) -> rbitcoin_query::ChainView {
        let (_, rec) = self.q.header_at_height(Height(h)).unwrap().unwrap();
        self.q
            .pin_sh_chain_view_at(&rec.hash)
            .unwrap()
            .expect("view")
    }

    /// Posting-list loads during `f`: zero means no join ran.
    #[cfg(debug_assertions)]
    fn posting_loads<T>(&self, f: impl FnOnce() -> T) -> (T, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let before = self.q.sh_posting_loads.load(Relaxed);
        let out = f();
        (out, self.q.sh_posting_loads.load(Relaxed) - before)
    }

    /// Close and open the store again, with the settings a node sets.
    fn reopen(self, genesis: [u8; 32]) -> Self {
        let Chain {
            _dir: dir,
            q,
            seed,
            tip,
        } = self;
        let cap = q.max_sh_creates();
        drop(q);
        let q = Query::open_or_create_tiny(dir.path()).unwrap();
        q.set_genesis_coinbase_txid(genesis);
        q.set_max_sh_creates(cap);
        q.set_sh_totals(true);
        Self {
            _dir: dir,
            q,
            seed,
            tip,
        }
    }
}

/// Summed block rows equal the full join for every script on a chain with
/// a coin spent long after its create, a tx that spends and pays the same
/// script, a spend of an output created in the same block, an unspendable
/// output, the genesis coinbase, and a reorg. The rows of a disconnected
/// block, subtracted, give the join after the disconnect.
#[test]
fn summed_block_rows_equal_the_join() {
    let mut c = Chain::new("sh-block-rows");
    let g = c.coinbase(&[(50, A)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);

    let cb1 = c.coinbase(&[(50, A)]);
    let cb1_txid = cb1.tx.txid;
    c.block(&[cb1], 0);

    let cb2 = c.coinbase(&[(30, B), (0, U)]);
    let cb2_txid = cb2.tx.txid;
    c.block(&[cb2], 0);

    // Spends A and pays A (change) and B.
    let cb3 = c.coinbase(&[(1, C)]);
    let t3 = c.spend(&[(cb1_txid, 0)], &[(20, A), (25, B)]);
    let t3_txid = t3.tx.txid;
    c.block(&[cb3, t3], 0);

    // t4b spends t4a's output in the same block.
    let cb4 = c.coinbase(&[(7, A)]);
    let cb4_txid = cb4.tx.txid;
    let t4a = c.spend(&[(t3_txid, 0)], &[(19, C)]);
    let t4b = c.spend(&[(t4a.tx.txid, 0)], &[(18, A)]);
    c.block(&[cb4, t4a, t4b], 0);

    let cb5 = c.coinbase(&[(1, C)]);
    c.block(&[cb5], 0);
    // An old coin (block 2) spent with a newer one.
    let cb6 = c.coinbase(&[(1, C)]);
    let t6 = c.spend(&[(cb2_txid, 0), (cb4_txid, 0)], &[(36, C)]);
    c.block(&[cb6, t6], 0);

    let keys: Vec<[u8; 32]> = [A, B, C, U].iter().map(|s| script_hash(s)).collect();
    for sh in &keys {
        assert_eq!(c.summed(sh), c.joined(sh), "before reorg");
    }
    let a = c.joined(&keys[0]);
    assert_eq!(
        (a.tx_count, a.funded_txo_count, a.funded_txo_sum),
        (6, 4, 95),
        "genesis left out: creates cb1, t3, cb4, t4b; spenders t3, t4a, t6"
    );
    assert_eq!((a.spent_txo_count, a.spent_txo_sum), (3, 77));
    let u = c.joined(&keys[3]);
    assert_eq!(
        (u.tx_count, u.funded_txo_count, u.funded_txo_sum),
        (1, 0, 0)
    );

    let before: Vec<ScriptHashChainStats> = keys.iter().map(|sh| c.joined(sh)).collect();
    let old6: Vec<ScriptHashChainStats> = keys.iter().map(|sh| c.rows_at(6, sh)).collect();
    c.disconnect();
    for (i, sh) in keys.iter().enumerate() {
        assert_eq!(
            before[i].checked_apply(&old6[i], true),
            Some(c.joined(sh)),
            "undo of the disconnected block"
        );
    }

    // The replacement spends the old coin to A instead.
    let cb6b = c.coinbase(&[(2, B)]);
    let t6b = c.spend(&[(cb2_txid, 0)], &[(29, A)]);
    c.block(&[cb6b, t6b], 9);
    let cb7 = c.coinbase(&[(3, A)]);
    c.block(&[cb7], 0);
    for sh in &keys {
        assert_eq!(c.summed(sh), c.joined(sh), "after reorg");
    }
}

/// A chain whose script A has more creates than the cap of 2. Returns the
/// chain, the genesis txid, and the txid of an unspent coin of A.
fn over_cap_chain(label: &str) -> (Chain, [u8; 32], [u8; 32]) {
    let mut c = Chain::new(label);
    let g = c.coinbase(&[(50, B)]);
    let genesis = g.tx.txid;
    c.q.set_genesis_coinbase_txid(genesis);
    c.block(&[g], 0);
    let mut last = [0u8; 32];
    for v in 1..=3 {
        let cb = c.coinbase(&[(10 * v, A)]);
        last = cb.tx.txid;
        c.block(&[cb], 0);
    }
    c.q.set_max_sh_creates(2);
    (c, genesis, last)
}

fn cap_refusal(c: &Chain, sh: &[u8; 32]) -> String {
    c.q.scripthash_chain_stats(sh).unwrap_err().to_string()
}

/// With `--sh-totals`, stats of a script above `--max-sh-creates` are the
/// full join's, seeded once and then kept per block: later reads, the
/// blocks the write-behind applies, a disconnect and its replacement, and
/// an `asof` view below the kept height all match the lifted join without
/// running it again. Off, the same read is refused.
#[test]
fn kept_totals_follow_the_chain_without_a_join() {
    let sh = script_hash(A);
    let (mut c, _genesis, coin) = over_cap_chain("sh-totals-follow");
    assert_eq!(
        cap_refusal(&c, &sh),
        "scripthash join exceeds --max-sh-creates (3 creates, cap 2)",
        "totals off: refused"
    );
    c.q.set_sh_totals(true);
    let want = c.lifted(&sh);
    assert_eq!(c.joined(&sh), want, "first read seeds from the join");
    let kept = c.q.sh_totals.snapshot();
    assert_eq!(kept.through.map(|t| t.0), Some(3));
    assert_eq!(kept.records.get(&sh), Some(&want));
    #[cfg(debug_assertions)]
    assert_eq!(c.posting_loads(|| c.joined(&sh)).1, 0, "kept: no join");

    // A spend of A paying A and B, then a block that only pays B.
    let cb = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(coin, 0)], &[(12, A), (17, B)]);
    c.block(&[cb, t], 0);
    let cb = c.coinbase(&[(4, B)]);
    c.block(&[cb], 0);
    #[cfg(debug_assertions)]
    {
        let (stats, loads) = c.posting_loads(|| c.joined(&sh));
        assert_eq!(loads, 0, "blocks moved the kept totals");
        assert_eq!(stats, c.lifted(&sh));
    }
    assert_eq!(c.q.sh_totals.snapshot().through.map(|t| t.0), Some(5));

    // `asof` two blocks down: the kept totals minus those blocks' rows.
    let (_, rec3) = c.q.header_at_height(Height(3)).unwrap().unwrap();
    let at3 = c.q.pin_sh_chain_view_at(&rec3.hash).unwrap().expect("view");
    assert_eq!(c.q.scripthash_chain_stats_in(&sh, &at3).unwrap(), want);

    // Disconnect the spend block's child and the spend, then a replacement
    // that spends the same coin to C only.
    c.disconnect();
    c.disconnect();
    assert_eq!(c.q.sh_totals.snapshot().through.map(|t| t.0), Some(3));
    assert_eq!(c.joined(&sh), want, "undo of both blocks");
    let cb = c.coinbase(&[(2, B)]);
    let t = c.spend(&[(coin, 0)], &[(29, C)]);
    c.block(&[cb, t], 7);
    let replaced = c.lifted(&sh);
    assert_eq!(
        (replaced.spent_txo_count, replaced.funded_txo_count),
        (1, 3)
    );
    #[cfg(debug_assertions)]
    assert_eq!(c.posting_loads(|| c.joined(&sh)), (replaced, 0));

    c.q.set_sh_totals(false);
    assert!(cap_refusal(&c, &sh).contains("exceeds --max-sh-creates"));
}

/// A script at or under the cap keeps the join and gets no record.
#[test]
fn under_cap_script_keeps_the_join() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-under-cap");
    c.q.set_sh_totals(true);
    let sh = script_hash(C);
    assert_eq!(c.joined(&sh), c.lifted(&sh));
    assert!(c.q.sh_totals.snapshot().records.is_empty());
}

/// The kept totals survive a restart: the file written at the scripthash
/// sync loads when its block is still on the best chain, a replay of a
/// block they hold changes nothing, and a file naming another block is
/// dropped.
#[test]
fn kept_totals_reload_and_replay() {
    let sh = script_hash(A);
    let (c, genesis, _coin) = over_cap_chain("sh-totals-reload");
    c.q.set_sh_totals(true);
    let want = c.joined(&sh);
    // The next block's sync writes the seeded record.
    let mut c = c;
    let cb = c.coinbase(&[(5, A)]);
    c.block(&[cb], 0);
    let before = c.q.sh_totals.snapshot();
    assert_eq!(before.through.map(|t| t.0), Some(4));
    assert_eq!(
        before.records[&sh].funded_txo_sum,
        want.funded_txo_sum + 5,
        "moved by the block"
    );

    let c = c.reopen(genesis);
    assert_eq!(c.q.sh_totals.snapshot(), before, "loaded as written");
    #[cfg(debug_assertions)]
    assert_eq!(c.posting_loads(|| c.joined(&sh)), (c.lifted(&sh), 0));

    let tip = c.q.tip_height().unwrap();
    let (tip_fk, _) = c.q.header_at_height(tip).unwrap().unwrap();
    c.q.advance_sh_totals(tip, tip_fk);
    assert_eq!(c.q.sh_totals.snapshot(), before, "replayed block skipped");

    let path = c
        ._dir
        .path()
        .join(rbitcoin_query::sh_totals::SH_TOTALS_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[12] ^= 1;
    std::fs::write(&path, &bytes).unwrap();
    let c = c.reopen(genesis);
    assert!(c.q.sh_totals.snapshot().records.is_empty(), "other block");
    assert!(!path.exists(), "dropped file");
    assert_eq!(c.joined(&sh), c.lifted(&sh), "seeded again");
}

/// A seed taken at a view below the kept height answers that view and is
/// stored moved up to the kept height: the next read at the tip matches the
/// lifted join there without a join.
#[test]
fn seed_below_the_kept_height_is_stored_at_it() {
    let sh = script_hash(A);
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-seed-below");
    for v in [6, 7] {
        let cb = c.coinbase(&[(v, A)]);
        c.block(&[cb], 0);
    }
    c.q.set_sh_totals(true);
    let at3 = c.view_at(3);
    assert_eq!(
        c.q.scripthash_chain_stats_in(&sh, &at3).unwrap(),
        c.lifted_at(&sh, &at3),
        "the seed answers its own view"
    );
    let kept = c.q.sh_totals.snapshot();
    assert_eq!(kept.through.map(|t| t.0), Some(5));
    assert_eq!(kept.records.get(&sh), Some(&c.lifted(&sh)), "moved to 5");
    #[cfg(debug_assertions)]
    assert_eq!(c.posting_loads(|| c.joined(&sh)), (c.lifted(&sh), 0));
}

/// A view more than `SH_TOTALS_MAX_GAP` blocks from the kept height takes
/// the join, which the cap refuses.
#[test]
fn far_view_takes_the_join() {
    let sh = script_hash(A);
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-far-view");
    c.q.set_sh_totals(true);
    assert_eq!(c.joined(&sh), c.lifted(&sh));
    for _ in 0..=rbitcoin_query::sh_totals::SH_TOTALS_MAX_GAP {
        let cb = c.coinbase(&[(1, C)]);
        c.block(&[cb], 0);
    }
    assert_eq!(c.joined(&sh), c.lifted(&sh), "kept at the tip");
    let at3 = c.view_at(3);
    let err = c.q.scripthash_chain_stats_in(&sh, &at3).unwrap_err();
    assert!(
        err.to_string().contains("exceeds --max-sh-creates"),
        "{err}"
    );
}

/// A view whose block a reorg replaced is not answered from the kept
/// totals: they move only between blocks still on the best chain.
#[test]
fn replaced_view_takes_the_join() {
    let sh = script_hash(A);
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-replaced-view");
    c.q.set_sh_totals(true);
    let stale = c.view_at(3);
    assert_eq!(
        c.q.scripthash_chain_stats_in(&sh, &stale).unwrap(),
        c.lifted(&sh)
    );
    c.disconnect();
    let cb = c.coinbase(&[(31, A)]);
    c.block(&[cb], 5);
    assert_eq!(c.joined(&sh), c.lifted(&sh), "the replacement is kept");
    let err = c.q.scripthash_chain_stats_in(&sh, &stale).unwrap_err();
    assert!(
        err.to_string().contains("exceeds --max-sh-creates"),
        "{err}"
    );
}

/// Several outputs of one transaction paying the same script count once
/// each, in a seed block and in a block the kept totals apply: the summed
/// block rows, the join, the seed and the kept totals all equal the
/// outputs on the chain, while the transaction counts once.
#[test]
fn several_outputs_to_one_script_in_one_tx_count_each() {
    let sh = script_hash(A);
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-multi-out");
    let cb = c.coinbase(&[(546, A), (546, A), (546, A), (10_000, C), (546, A)]);
    let cb_txid = cb.tx.txid;
    c.block(&[cb], 0);
    // Over-cap chain: A has 10 + 20 + 30 in three coinbases.
    let before = ScriptHashChainStats {
        tx_count: 4,
        funded_txo_count: 3 + 4,
        funded_txo_sum: 60 + 4 * 546,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    assert_eq!(c.summed(&sh), before);
    assert_eq!(c.lifted(&sh), before);
    c.q.set_sh_totals(true);
    assert_eq!(c.joined(&sh), before, "seed");
    assert_eq!(c.q.sh_totals.snapshot().records.get(&sh), Some(&before));

    let cb2 = c.coinbase(&[(1, C)]);
    let t = c.spend(&[(cb_txid, 3)], &[(546, A), (100, B), (546, A), (546, A)]);
    c.block(&[cb2, t], 0);
    let after = ScriptHashChainStats {
        tx_count: 5,
        funded_txo_count: 7 + 3,
        funded_txo_sum: 60 + 7 * 546,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    assert_eq!(c.summed(&sh), after);
    assert_eq!(c.lifted(&sh), after);
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&sh),
        Some(&after),
        "kept"
    );
    assert_eq!(c.joined(&sh), after);
}
