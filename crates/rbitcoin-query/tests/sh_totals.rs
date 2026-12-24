//! Per-block scripthash rows against the full join.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::{fixture_header, tiny_query_labeled, FixtureChain, TempDir};
use rbitcoin_query::{Query, ScriptHashChainStats, TxApply};
use rbitcoin_store::{script_hash, InputParent, InputRecord, OutputRecord, TxRecord};

pub(crate) mod rebuild;
mod recover;
mod seed;

const A: &[u8] = &[0x52];
const B: &[u8] = &[0x53];
const C: &[u8] = &[0x54];
/// Over 10,000 bytes (`MAX_SCRIPT_SIZE`): unspendable, still history of its
/// own script. A script electrs leaves out (`OP_RETURN` first) has no history
/// ([`rbitcoin_query::scripthash::electrs_skips_script`]).
const U: &[u8] = &[0x51; 10_001];

/// A best chain built one block at a time with `commit_class_a_only` and
/// `confirm_block`, then the scripthash write-behind drained.
pub(crate) struct Chain {
    _dir: TempDir,
    pub(crate) q: Query,
    seed: u32,
    tip: Option<(u32, Fk, [u8; 32])>,
}

impl Chain {
    pub(crate) fn new(label: &str) -> Self {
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

    pub(crate) fn coinbase(&mut self, outs: &[(i64, &[u8])]) -> TxApply {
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
    pub(crate) fn spend(&mut self, ins: &[([u8; 32], u32)], outs: &[(i64, &[u8])]) -> TxApply {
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
    pub(crate) fn block(&mut self, txs: &[TxApply], nonce: u32) {
        self.block_unapplied(txs, nonce);
        self.q.apply_sh_pending().unwrap();
    }

    /// A block on the tip that the scripthash view holds before the
    /// write-behind applies it.
    pub(crate) fn block_unapplied(&mut self, txs: &[TxApply], nonce: u32) {
        let (h, prev_fk, prev_hash) = match self.tip {
            None => (0, Fk::NULL, None),
            Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
        };
        let header = fixture_header(h, nonce, prev_fk, prev_hash, txs);
        self.q.commit_class_a_only(&header, txs).unwrap();
        let hfk = self.q.confirm_block(Height(h), &header.hash).unwrap();
        self.tip = Some((h, hfk, header.hash));
    }

    /// A block on the tip between the publish of its height and the write
    /// of its spend slots, as a confirm write leaves it meanwhile. The
    /// returned call writes them.
    pub(crate) fn block_unannotated(&mut self, txs: &[TxApply]) -> impl FnOnce(&Query) + use<> {
        let (h, prev_fk, prev_hash) = self.tip.map(|(h, fk, hash)| (h + 1, fk, hash)).unwrap();
        let header = fixture_header(h, 0, prev_fk, Some(prev_hash), txs);
        self.q.commit_class_a_only(&header, txs).unwrap();
        let (header_fk, _) = self.q.get_header_by_hash(&header.hash).unwrap().unwrap();
        let prepared = rbitcoin_query::ConfirmPrepared {
            height: Height(h),
            header_fk,
            tx_fks: self.q.header_tx_fks(header_fk, None).unwrap().unwrap(),
            hash: header.hash,
        };
        let token = self.q.store().note_spend_annotate_pending(h);
        self.q
            .confirm_blocks_run(std::slice::from_ref(&prepared))
            .unwrap();
        self.tip = Some((h, header_fk, header.hash));
        self.q.apply_sh_pending().unwrap();
        move |q| {
            q.annotate_spends_for_confirmed(&[prepared]).unwrap();
            q.store().clear_spend_annotate_pending(token);
        }
    }

    pub(crate) fn disconnect(&mut self) {
        self.q.disconnect_tip().unwrap();
        let h = self.q.tip_height().unwrap();
        let (hfk, rec) = self.q.header_at_height(h).unwrap().unwrap();
        self.tip = Some((h.0, hfk, rec.hash));
    }

    /// Take out the blocks from `low` up, drop the body of the one at `low`
    /// and store it again with its `txs`, then connect them all: its fks are
    /// now above those of the blocks over it.
    pub(crate) fn store_again(&mut self, low: u32, txs: &[TxApply]) {
        let tip = self.tip.unwrap().0;
        let headers: Vec<_> = (low..=tip)
            .map(|h| self.q.header_at_height(Height(h)).unwrap().unwrap().1)
            .collect();
        for _ in &headers {
            self.disconnect();
        }
        assert!(self.q.clear_archived_body(&headers[0].hash).unwrap());
        self.q.commit_class_a_only(&headers[0], txs).unwrap();
        for (h, rec) in (low..).zip(&headers) {
            let hfk = self.q.confirm_block(Height(h), &rec.hash).unwrap();
            self.tip = Some((h, hfk, rec.hash));
        }
        self.q.apply_sh_pending().unwrap();
    }

    fn rows_at(&self, h: u32, sh: &[u8; 32]) -> ScriptHashChainStats {
        let fks = self.q.block_tx_fks(Height(h)).unwrap();
        self.q
            .sh_block_rows(&fks, |k| k == sh, &|| Ok(()))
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

    pub(crate) fn view_at(&self, h: u32) -> rbitcoin_query::ChainView {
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
        let (cap, heavy) = (q.max_sh_creates(), q.heavy_sh_creates());
        drop(q);
        let q = Query::open_or_create_tiny(dir.path()).unwrap();
        rbitcoin_query::replay_spend_annotations(&q).unwrap();
        q.set_genesis_coinbase_txid(genesis);
        q.set_max_sh_creates(cap);
        q.set_heavy_sh_creates(heavy);
        q.set_sh_spend_index(true).unwrap();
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
    c.q.set_heavy_sh_creates(0);
    (c, genesis, last)
}

fn cap_refusal(c: &Chain, sh: &[u8; 32]) -> String {
    c.q.scripthash_chain_stats(sh).unwrap_err().to_string()
}

/// A read of `sh` at `view` that queues its seed: the refusal's text, and
/// no record kept.
fn queued(c: &Chain, sh: &[u8; 32], view: &rbitcoin_query::ChainView) {
    let err = c.q.scripthash_chain_stats_in(sh, view).unwrap_err();
    assert_eq!(err.to_string(), rbitcoin_store::error::SH_TOTALS_SEEDING);
    assert!(
        !c.q.sh_totals.snapshot().records.contains_key(sh),
        "no read seeds"
    );
}

/// [`queued`] at the pinned scripthash view.
fn queued_at_tip(c: &Chain, sh: &[u8; 32]) {
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    queued(c, sh, &view);
}

/// Run the background seed until it has nothing left to do.
fn seed_queue(c: &Chain) {
    while c.q.sh_totals_wait(std::time::Duration::ZERO) {
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap();
    }
}

/// With `--sh-totals`, stats of a script above `--max-sh-creates` are the
/// full join's, seeded once by the background seed and then kept per
/// block: later reads, the blocks the write-behind applies, a disconnect
/// and its replacement, and an `asof` view below the kept height all match
/// the lifted join without running it again. Off, the same read is
/// refused.
#[test]
fn kept_totals_follow_the_chain_without_a_join() {
    let _budget = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_page_budget(u64::MAX);
    let sh = script_hash(A);
    let (mut c, _genesis, coin) = over_cap_chain("sh-totals-follow");
    assert_eq!(
        cap_refusal(&c, &sh),
        "scripthash join exceeds --max-sh-creates (3 creates, cap 2)",
        "totals off: refused"
    );
    track(&c, 2);
    c.q.set_sh_totals(true);
    let want = c.lifted(&sh);
    queued_at_tip(&c, &sh);
    seed_queue(&c);
    assert_eq!(c.joined(&sh), want, "the seed is the join's");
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
    assert_eq!(c.joined(&sh), want, "both blocks taken back");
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
    track(&c, 2);
    c.q.set_sh_totals(true);
    queued_at_tip(&c, &sh);
    seed_queue(&c);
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
    c.q.advance_sh_totals(tip);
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
    queued_at_tip(&c, &sh);
    seed_queue(&c);
    assert_eq!(c.joined(&sh), c.lifted(&sh), "seeded again");
}

/// A read at a view below the kept height queues the seed. The seed is
/// kept at the kept height, matches the lifted join there without a join,
/// and the same view below it is then answered from the kept totals moved
/// down to it.
#[test]
fn seed_below_the_kept_height_is_stored_at_it() {
    let _budget = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_page_budget(u64::MAX);
    let sh = script_hash(A);
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-seed-below");
    for v in [6, 7] {
        let cb = c.coinbase(&[(v, A)]);
        c.block(&[cb], 0);
    }
    track(&c, 2);
    c.q.set_sh_totals(true);
    let at3 = c.view_at(3);
    queued(&c, &sh, &at3);
    seed_queue(&c);
    let kept = c.q.sh_totals.snapshot();
    assert_eq!(kept.through.map(|t| t.0), Some(5));
    assert_eq!(kept.records.get(&sh), Some(&c.lifted(&sh)), "kept at 5");
    #[cfg(debug_assertions)]
    assert_eq!(c.posting_loads(|| c.joined(&sh)), (c.lifted(&sh), 0));
    assert_eq!(
        c.q.scripthash_chain_stats_in(&sh, &at3).unwrap(),
        c.lifted_at(&sh, &at3),
        "the kept totals moved down to the read's view"
    );
}

/// A view more than `SH_TOTALS_MAX_GAP` blocks from the kept height takes
/// the join, which the cap refuses.
#[test]
fn far_view_takes_the_join() {
    let sh = script_hash(A);
    let (mut c, _genesis, _coin) = over_cap_chain("sh-totals-far-view");
    track(&c, 2);
    c.q.set_sh_totals(true);
    queued_at_tip(&c, &sh);
    seed_queue(&c);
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
    track(&c, 2);
    c.q.set_sh_totals(true);
    let stale = c.view_at(3);
    queued(&c, &sh, &stale);
    seed_queue(&c);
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
    track(&c, 2);
    c.q.set_sh_totals(true);
    queued_at_tip(&c, &sh);
    seed_queue(&c);
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&sh),
        Some(&before),
        "seed"
    );
    assert_eq!(c.joined(&sh), before);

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

/// A pacer without a clock or read counters that never sleeps, cancelled
/// when `stop` is set.
pub(crate) struct Free(pub(crate) bool);

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for Free {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        self.0
    }
}

/// Turn the spend index on with `cap` as `--max-sh-creates` and its
/// threshold, track every script above it and fill their histories.
pub(crate) fn track(c: &Chain, cap: u32) {
    scan(c, cap);
    fill(c);
}

/// The spend index on and its scan run: scripts above `cap` are tracked.
pub(crate) fn scan(c: &Chain, cap: u32) {
    use rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle;
    c.q.set_max_sh_creates(cap);
    c.q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    c.q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
}

/// A history round on the per-script path.
pub(crate) fn fill(c: &Chain) {
    c.q.sh_spend_backfill_round_on(
        Default::default(),
        &mut Free(false),
        Some(rbitcoin_query::sh_spend_index::ShSpendHistoryPath::PerScript),
    );
}

fn fold_at(c: &Chain, sh: &[u8; 32], view: &rbitcoin_query::ChainView) -> ScriptHashChainStats {
    c.q.sh_totals_fold(sh, view, Default::default(), &mut Free(false))
        .unwrap()
        .expect("not cancelled")
}

fn fold(c: &Chain, sh: &[u8; 32]) -> ScriptHashChainStats {
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    fold_at(c, sh, &view)
}

/// The fold of the creates and the spend lists equals the full join for
/// every tracked script, with spends in the history list, in the live
/// list and in a block above the index's applied height: a coin spent long
/// after its create, a tx that spends and pays the same script, a tx with
/// several outputs to one script, a tx spending two outputs of one script,
/// a tx spending outputs of two scripts,
/// a spend in the same block as its create, unspendable outputs, the
/// genesis coinbase, and a disconnect with its replacement. At an older
/// view it equals the join at that view.
#[test]
fn the_fold_equals_the_join() {
    let mut c = Chain::new("sh-totals-fold-join");
    let g = c.coinbase(&[(50, A)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    let cb1 = c.coinbase(&[(50, A), (0, U)]);
    let cb1_txid = cb1.tx.txid;
    c.block(&[cb1], 0);
    let cb2 = c.coinbase(&[(30, B), (0, U), (11, A), (12, A)]);
    let cb2_txid = cb2.tx.txid;
    c.block(&[cb2], 0);
    // Spends A and pays A (change) and B.
    let cb3 = c.coinbase(&[(1, C)]);
    let t3 = c.spend(&[(cb1_txid, 0)], &[(20, A), (25, B)]);
    let t3_txid = t3.tx.txid;
    c.block(&[cb3, t3], 0);
    track(&c, 1);

    // Live list: a pay of A spent in its own block, and a tx spending two
    // outputs of A at once.
    let cb4 = c.coinbase(&[(7, A), (1, C)]);
    let cb4_txid = cb4.tx.txid;
    let pay = c.spend(&[(t3_txid, 1)], &[(24, A)]);
    let same = c.spend(&[(pay.tx.txid, 0)], &[(23, C)]);
    c.block(&[cb4, pay, same], 0);
    let cb5 = c.coinbase(&[(1, C)]);
    let both = c.spend(&[(cb2_txid, 2), (cb2_txid, 3)], &[(22, B), (1, A)]);
    c.block(&[cb5, both], 0);
    let cb6 = c.coinbase(&[(1, C)]);
    let t6 = c.spend(&[(cb2_txid, 0), (cb4_txid, 0)], &[(36, C)]);
    c.block(&[cb6, t6], 0);
    c.disconnect();
    let cb6b = c.coinbase(&[(2, B)]);
    // Spends a coin of A and one of B together.
    let t6b = c.spend(&[(cb4_txid, 0), (cb2_txid, 0)], &[(6, A)]);
    c.block(&[cb6b, t6b], 9);
    fill(&c);

    let keys: Vec<[u8; 32]> = [A, B, C, U].iter().map(|s| script_hash(s)).collect();
    for sh in &keys {
        assert_eq!(c.q.sh_spend.history_complete(sh), Some(true));
        assert_eq!(fold(&c, sh), c.lifted(sh));
    }
    let a = fold(&c, &keys[0]);
    assert_eq!(
        (a.funded_txo_count, a.spent_txo_count, a.spent_txo_sum),
        (8, 5, 50 + 24 + 11 + 12 + 7),
        "genesis left out; same-block spend and the two-output spend counted"
    );
    let u = fold(&c, &keys[3]);
    assert_eq!(
        (u.tx_count, u.funded_txo_count, u.funded_txo_sum),
        (2, 0, 0),
        "unspendable outputs: history, no coins"
    );
    for h in 3..=5 {
        let view = c.view_at(h);
        for sh in &keys {
            assert_eq!(fold_at(&c, sh, &view), c.lifted_at(sh, &view), "view {h}");
        }
    }
}

/// Blocks the scripthash view holds before the write-behind applies their
/// spends to the lists are read from the blocks: a pay of A spent in its
/// own block, a spend of a coin from below the gap, and a tx spending two
/// coins of A in the top block all count, and the fold equals the join. A view more than `SH_SPEND_READER_MAX_GAP` blocks
/// above the applied height is refused until the lists catch up.
#[test]
fn the_fold_reads_the_blocks_above_the_applied_height() {
    use rbitcoin_query::sh_spend_reader::SH_SPEND_READER_MAX_GAP;
    let (mut c, _genesis, coin) = over_cap_chain("sh-totals-fold-gap");
    let sh = script_hash(A);
    track(&c, 2);
    let applied = c.q.sh_spend.applied_height().expect("applied");
    let cb1 = c.coinbase(&[(5, A), (6, A), (7, C)]);
    let cb1_txid = cb1.tx.txid;
    c.block_unapplied(&[cb1], 0);
    let cb2 = c.coinbase(&[(1, C)]);
    let pay = c.spend(&[(cb1_txid, 2)], &[(1, A)]);
    let same = c.spend(&[(pay.tx.txid, 0)], &[(1, C)]);
    c.block_unapplied(&[cb2, pay, same], 0);
    let cb3 = c.coinbase(&[(1, C)]);
    let old = c.spend(&[(coin, 0)], &[(29, B)]);
    let both = c.spend(&[(cb1_txid, 0), (cb1_txid, 1)], &[(11, B)]);
    c.block_unapplied(&[cb3, old, both], 0);
    assert_eq!(
        c.q.sh_spend.applied_height(),
        Some(applied),
        "nothing applied"
    );
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    assert_eq!(view.height.0, applied + 3, "the view holds the gap");
    let got = fold(&c, &sh);
    assert_eq!(got, c.lifted(&sh));
    assert_eq!(
        (got.spent_txo_count, got.spent_txo_sum),
        (4, 1 + 30 + 5 + 6),
        "the same-block pay, the old coin and the two-output spend, all in the gap"
    );
    while c.q.pin_sh_chain_view().unwrap().expect("sh view").height.0
        <= applied + SH_SPEND_READER_MAX_GAP
    {
        let cb = c.coinbase(&[(1, C)]);
        c.block_unapplied(&[cb], 0);
    }
    assert_eq!(
        c.q.sh_totals_fold(
            &sh,
            &c.q.pin_sh_chain_view().unwrap().expect("sh view"),
            Default::default(),
            &mut Free(false)
        )
        .unwrap_err()
        .to_string(),
        "scripthash spend index: view too far ahead"
    );
    c.q.apply_sh_pending().unwrap();
    assert_eq!(fold(&c, &sh), c.lifted(&sh), "caught up");
}

/// A fold stops when its pacer is cancelled, and refuses a script whose
/// spend history is not complete.
#[test]
fn the_fold_stops_when_cancelled_and_needs_the_history() {
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-fold-cancel");
    let sh = script_hash(A);
    let view = c.q.pin_sh_chain_view().unwrap().expect("sh view");
    c.q.set_sh_spend_index(true).unwrap();
    let err =
        c.q.sh_totals_fold(&sh, &view, Default::default(), &mut Free(false))
            .unwrap_err();
    assert_eq!(err.to_string(), "scripthash spend index: building");
    track(&c, 2);
    assert_eq!(
        c.q.sh_totals_fold(&sh, &view, Default::default(), &mut Free(true))
            .unwrap(),
        None
    );
    assert_eq!(fold(&c, &sh), c.lifted(&sh));
}

/// With `--sh-totals`, a read of a script above the cap whose spend
/// history is not complete is `scripthash spend index: building`, queues
/// nothing and runs no join. Once the history is filled the read queues
/// the script and is `scripthash totals not yet kept, seeding`, and the
/// background seed keeps what the lifted join gives.
#[test]
fn reads_queue_and_the_seeder_seeds() {
    use rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle;
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-queue");
    let sh = script_hash(A);
    c.q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    c.q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    c.q.set_sh_totals(true);
    let read = |c: &Chain| c.q.scripthash_chain_stats(&sh).unwrap_err().to_string();
    #[cfg(debug_assertions)]
    assert_eq!(
        c.posting_loads(|| read(&c)),
        ("scripthash spend index: building".to_string(), 0)
    );
    #[cfg(not(debug_assertions))]
    assert_eq!(read(&c), "scripthash spend index: building");
    assert_eq!(c.q.sh_totals.seeds_pending(), 0);
    fill(&c);
    #[cfg(debug_assertions)]
    assert_eq!(
        c.posting_loads(|| read(&c)),
        ("scripthash totals not yet kept, seeding".to_string(), 0)
    );
    #[cfg(not(debug_assertions))]
    assert_eq!(read(&c), "scripthash totals not yet kept, seeding");
    assert_eq!(read(&c), "scripthash totals not yet kept, seeding");
    assert_eq!(c.q.sh_totals.seeds_pending(), 1);
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(sh)
    );
    assert_eq!(c.q.sh_totals.seeds_pending(), 0);
    let want = c.lifted(&sh);
    assert_eq!(c.q.sh_totals.snapshot().records.get(&sh), Some(&want));
    assert_eq!(c.joined(&sh), want);
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        None,
        "empty queue"
    );
}

/// With `--sh-totals`, the background seed keeps the totals of every
/// tracked script above the cap without a read asking for them: the first
/// read is answered from the kept totals, equal to the lifted join, and
/// runs no join.
#[test]
fn tracked_scripts_are_seeded_without_a_read() {
    let sh = script_hash(A);
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-tracked-pass");
    track(&c, 2);
    c.q.set_sh_totals(true);
    seed_queue(&c);
    let want = c.lifted(&sh);
    assert_eq!(c.q.sh_totals.snapshot().records.get(&sh), Some(&want));
    #[cfg(debug_assertions)]
    assert_eq!(c.posting_loads(|| c.joined(&sh)), (want, 0));
    #[cfg(not(debug_assertions))]
    assert_eq!(c.joined(&sh), want);
}

/// A block is stored again under another, so its fks are above that one's:
/// the stats are the join's, kept from before or seeded after it, at a view
/// between the two and once a coin of it is spent.
#[test]
fn totals_over_a_block_stored_again_are_the_joins() {
    let sh = script_hash(A);
    for kept_before in [true, false] {
        let (mut c, _genesis, coin) = over_cap_chain("sh-totals-again");
        track(&c, 2);
        c.q.set_sh_totals(true);
        let paid = vec![c.coinbase(&[(6, A)])];
        c.block(&paid, 0);
        let low = c.q.tip_height().unwrap().0;
        let cb = c.coinbase(&[(7, A)]);
        let spend = c.spend(&[(coin, 0)], &[(5, A)]);
        c.block(&[cb, spend], 0);
        if kept_before {
            seed_queue(&c);
        }
        let want = c.lifted(&sh);
        c.store_again(low, &paid);
        assert_eq!(c.lifted(&sh), want, "the same blocks");
        seed_queue(&c);
        assert_eq!(c.q.sh_totals.snapshot().records.get(&sh), Some(&want));
        assert_eq!(c.joined(&sh), want);
        let at_low = c.view_at(low);
        assert_eq!(fold_at(&c, &sh, &at_low), c.lifted_at(&sh, &at_low));
        assert_eq!(fold(&c, &sh), want);
        let cb = c.coinbase(&[(8, B)]);
        let spend = c.spend(&[(paid[0].tx.txid, 0)], &[(5, A)]);
        c.block(&[cb, spend], 0);
        let after = c.lifted(&sh);
        assert_eq!(after.spent_txo_count, want.spent_txo_count + 1);
        assert_eq!((c.joined(&sh), fold(&c, &sh)), (after.clone(), after));
    }
}

/// A caller the cap is lifted for (`/internal`) gets the join of a script
/// above it whose totals are not kept, and queues nothing; any other caller
/// is seeding.
#[test]
fn a_lifted_read_of_an_unkept_script_is_the_join() {
    let sh = script_hash(A);
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-lifted");
    track(&c, 2);
    c.q.set_sh_totals(true);
    let want = c.lifted(&sh);
    {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        assert_eq!(c.q.scripthash_chain_stats(&sh).unwrap(), want);
    }
    assert_eq!(c.q.sh_totals.seeds_pending(), 0);
    assert_eq!(
        cap_refusal(&c, &sh),
        rbitcoin_store::error::SH_TOTALS_SEEDING
    );
}

/// A pacer that reads the stats of `read` the first time the seed asks
/// whether it is cancelled, so the read queues that script mid-seed.
struct ReadMidSeed<'a> {
    q: &'a Query,
    read: [u8; 32],
    done: std::cell::Cell<bool>,
}

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for ReadMidSeed<'_> {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        if !self.done.replace(true) {
            let err = self.q.scripthash_chain_stats(&self.read).unwrap_err();
            assert_eq!(err.to_string(), rbitcoin_store::error::SH_TOTALS_SEEDING);
        }
        false
    }
}

const D: &[u8] = &[0x55];

/// A chain with scripts A and D above the cap of 2, both tracked with a
/// complete spend history, and kept totals on. Returns the two scripthashes
/// in the order of the pass.
fn two_tracked(label: &str) -> (Chain, [u8; 32], [u8; 32]) {
    let mut c = Chain::new(label);
    let g = c.coinbase(&[(50, B)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    for v in 1..=3 {
        let cb = c.coinbase(&[(10 * v, A), (7 * v, D)]);
        c.block(&[cb], 0);
    }
    track(&c, 2);
    c.q.set_sh_totals(true);
    let (a, d) = (script_hash(A), script_hash(D));
    let (first, second) = if a < d { (a, d) } else { (d, a) };
    (c, first, second)
}

/// A read of a tracked script during the pass's seed of another stops that
/// seed: the read's script is seeded next, then the stopped one from the
/// start, and both equal the lifted join.
#[test]
fn a_read_goes_ahead_of_the_pass() {
    let (c, first, second) = two_tracked("sh-totals-read-ahead");
    let mut pacer = ReadMidSeed {
        q: &c.q,
        read: second,
        done: std::cell::Cell::new(false),
    };
    let next = |p: &mut dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer| {
        c.q.sh_totals_seed_next(Default::default(), p).unwrap()
    };
    assert_eq!(next(&mut pacer), Some(first));
    let kept = |sh: &[u8; 32]| c.q.sh_totals.snapshot().records.get(sh).cloned();
    assert_eq!(kept(&first), None, "the pass's seed yielded");
    assert_eq!(
        c.q.sh_totals.seeds_pending(),
        1,
        "the read queued its script"
    );
    assert_eq!(
        next(&mut Free(false)),
        Some(second),
        "the read's script first"
    );
    assert_eq!(kept(&second), Some(c.lifted(&second)));
    assert_eq!(next(&mut Free(false)), Some(first), "then the yielded one");
    assert_eq!(kept(&first), Some(c.lifted(&first)));
    assert_eq!(next(&mut Free(false)), None, "the pass is done");
}

/// A read of the script the pass is seeding does not stop the seed: the
/// seed is kept, and the queued read finds it kept.
#[test]
fn a_read_of_the_script_being_seeded_keeps_its_seed() {
    let (c, first, _second) = two_tracked("sh-totals-read-same");
    let mut pacer = ReadMidSeed {
        q: &c.q,
        read: first,
        done: std::cell::Cell::new(false),
    };
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut pacer)
            .unwrap(),
        Some(first)
    );
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&first),
        Some(&c.lifted(&first)),
        "kept by the pass"
    );
}

/// Blocks and queued reads are served between two scripts of a pass, not
/// after it: twelve blocks connect and a read queues A during the pass's
/// first wait, and the kept totals are at the tip and A is kept before the
/// pass has looked up its other scripts.
#[test]
fn a_pass_makes_way_for_blocks_and_reads_between_its_scripts() {
    const AT_CAP: [&[u8]; 6] = [&[0x56], &[0x57], &[0x58], &[0x59], &[0x5a], &[0x5b]];
    let mut c = Chain::new("sh-totals-pass-between");
    let g = c.coinbase(&[(50, B)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    // No transaction has more outputs than the cap: one past it is not
    // decoded to look a script up.
    for v in 1..=4 {
        let cb = c.coinbase(&[(10 * v, A), (7 * v, D)]);
        c.block(&[cb], 0);
        for scripts in AT_CAP.chunks(3).filter(|_| v < 4) {
            let outs: Vec<_> = scripts.iter().map(|s| (v, *s)).collect();
            let cb = c.coinbase(&outs);
            c.block(&[cb], 0);
        }
    }
    track(&c, 2);
    c.q.set_max_sh_creates(3);
    c.q.set_sh_totals(true);
    let (a, d) = (script_hash(A), script_hash(D));
    let kept = |c: &Chain, sh: &[u8; 32]| c.q.sh_totals.snapshot().records.get(sh).cloned();
    assert!(c.q.sh_totals.queue_seed(&d));
    c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
        .unwrap();
    assert!(kept(&c, &d).is_some());

    // The blocks come while the write-behind leaves the totals alone, as it
    // does a long way behind.
    let blocks: Vec<_> = (0..12)
        .map(|v| {
            let cb = c.coinbase(&[(40 + v, D)]);
            c.block(&[cb], 0);
            c.tip.unwrap()
        })
        .collect();
    for _ in &blocks {
        c.disconnect();
    }
    // The totals step down from the blocks that left.
    while c.q.sh_totals.snapshot().through.unwrap().0 > blocks[0].0 - 1 {
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap();
    }
    let connect = |q: &Query| {
        q.set_sh_totals(false);
        for (h, _, hash) in &blocks {
            q.confirm_block(Height(*h), hash).unwrap();
            q.apply_sh_pending().unwrap();
        }
        q.set_sh_totals(true);
        assert!(q.sh_totals.queue_seed(&a));
    };
    let mut pacer = rebuild::ActAt {
        q: &c.q,
        at: 1,
        act: &connect,
    };
    let tip = blocks[11].0;
    let served = |c: &Chain| {
        let now = c.q.sh_totals.snapshot();
        now.through.is_some_and(|(h, _)| h == tip) && now.records.contains_key(&a)
    };
    let mut calls = 0;
    while !served(&c) {
        assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "idle");
        c.q.sh_totals_seed_next(Default::default(), &mut pacer)
            .unwrap();
        calls += 1;
        assert!(calls < 40, "not served");
    }
    let looked_up = {
        let known = c.q.sh_seed_skipped.lock().unwrap();
        AT_CAP
            .iter()
            .filter(|s| known.contains_key(&script_hash(s)))
            .count()
    };
    assert!(looked_up <= 1, "{looked_up} of 6 looked up before");
    seed_queue(&c);
    let known = c.q.sh_seed_skipped.lock().unwrap().len();
    assert_eq!(known, 8, "the pass goes on to its end");
    assert_eq!(kept(&c, &a), Some(c.lifted(&a)));
    assert_eq!(kept(&c, &d), Some(c.lifted(&d)));
}

/// With the kept set full the pass ends at the first of its two unkept
/// scripts: nothing is folded for either, and the seeder waits.
#[test]
fn a_full_kept_set_ends_the_pass() {
    use rbitcoin_query::sh_totals::{SH_TOTALS_MAX_KEYS, SH_TOTALS_NAME};
    const RECORD: usize = 60;
    let (mut c, genesis, _coin) = over_cap_chain("sh-totals-pass-full");
    for v in 1..=3 {
        let cb = c.coinbase(&[(v, D)]);
        c.block(&[cb], 0);
    }
    track(&c, 2);
    c.q.set_sh_totals(true);
    seed_queue(&c);
    let path = c._dir.path().join(SH_TOTALS_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    let mut record = bytes.split_off(bytes.len() - RECORD);
    bytes.truncate(bytes.len() - RECORD);
    let n = bytes.len() - 4;
    assert_eq!(bytes[n..], 2u32.to_le_bytes(), "the records of A and D");
    bytes[n..].copy_from_slice(&(SH_TOTALS_MAX_KEYS as u32).to_le_bytes());
    for i in 0..SH_TOTALS_MAX_KEYS as u32 {
        record[..4].copy_from_slice(&i.to_le_bytes());
        record[4..32].fill(0xee);
        bytes.extend_from_slice(&record);
    }
    std::fs::write(&path, &bytes).unwrap();
    let c = c.reopen(genesis);
    let kept = || c.q.sh_totals.snapshot().records;
    assert_eq!(kept().len(), SH_TOTALS_MAX_KEYS);
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "due");
    let next =
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false));
    assert_eq!(next.unwrap(), None, "neither is seeded");
    assert!(!c.q.sh_totals_wait(std::time::Duration::ZERO), "the end");
}

/// A pass begins once its last one began [`SH_TOTALS_PASS_EVERY`] ago and
/// its scripts are seeded: the seeder's wait is ready while the pass has a
/// script left or is due, and waits once it is done, until a read queues a
/// script. Off, there is no pass.
#[test]
fn the_seeder_waits_between_passes() {
    use std::time::Duration;
    let (c, first, second) = two_tracked("sh-totals-pass-wait");
    assert!(c.q.sh_totals_wait(Duration::ZERO), "the first pass is due");
    c.q.set_sh_totals(false);
    assert!(!c.q.sh_totals_wait(Duration::ZERO), "off: no pass");
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        None
    );
    c.q.set_sh_totals(true);
    assert_eq!(c.q.sh_totals_queue_tracked(), 2);
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(first)
    );
    assert!(c.q.sh_totals_wait(Duration::ZERO), "one script left");
    seed_queue(&c);
    assert!(c.q.sh_totals.snapshot().records.contains_key(&second));
    assert!(!c.q.sh_totals_wait(Duration::ZERO), "done, not yet due");
    assert_eq!(c.q.sh_totals_queue_tracked(), 0, "nothing left to seed");
    assert!(c.q.sh_totals.queue_seed(&[9; 32]));
    assert!(c.q.sh_totals_wait(Duration::ZERO), "a queued script");
}

/// A tracked script at or under the cap keeps the join: the pass leaves it
/// out. With no cap (0) there is no pass.
#[test]
fn the_pass_leaves_scripts_at_the_cap() {
    let sh = script_hash(A);
    let (c, _genesis, _coin) = over_cap_chain("sh-totals-pass-cap");
    track(&c, 2);
    c.q.set_max_sh_creates(0);
    c.q.set_sh_totals(true);
    assert!(
        !c.q.sh_totals_wait(std::time::Duration::ZERO),
        "no cap: no pass"
    );
    seed_queue(&c);
    assert!(c.q.sh_totals.snapshot().records.is_empty(), "no cap");
    c.q.set_max_sh_creates(3);
    assert_eq!(c.q.sh_totals_queue_tracked(), 1, "tracked from cap 2");
    seed_queue(&c);
    assert!(
        c.q.sh_totals.snapshot().records.is_empty(),
        "at the cap of 3"
    );
    assert_eq!(c.joined(&sh), c.lifted(&sh), "the join at the cap");
}

/// A script electrs does not index (`OP_RETURN` first).
pub(crate) const R: &[u8] = &[0x6a, 0x01, 0x02];

/// A chain with A and the `OP_RETURN` script R paid in every block, both
/// above the cap of 2 and tracked by the spend index with a complete
/// history: R by its creates, though its views have none. Returns the
/// chain, the genesis txid, and the scripthashes of A and R.
pub(crate) fn skipped_tracked(label: &str) -> (Chain, [u8; 32], [u8; 32], [u8; 32]) {
    let mut c = Chain::new(label);
    let g = c.coinbase(&[(50, B)]);
    let genesis = g.tx.txid;
    c.q.set_genesis_coinbase_txid(genesis);
    c.block(&[g], 0);
    for v in 1..=4 {
        let cb = c.coinbase(&[(10 * v, A), (0, R)]);
        c.block(&[cb], 0);
    }
    track(&c, 2);
    let (a, r) = (script_hash(A), script_hash(R));
    assert!(rbitcoin_query::scripthash::electrs_skips_script(R));
    assert_eq!(c.q.scripthash_create_count(&r).unwrap(), 0, "no views");
    for sh in [&a, &r] {
        assert_eq!(c.q.sh_spend.history_complete(sh), Some(true), "tracked");
    }
    (c, genesis, a, r)
}

/// The pass over the tracked scripts leaves out a script
/// electrs does not index: it is not queued and not folded, and only the
/// other script is kept. Queued for its own seed, it is still not kept.
#[test]
fn the_tracked_pass_leaves_out_a_script_electrs_skips() {
    let (c, _genesis, a, r) = skipped_tracked("sh-totals-skip-per-script");
    c.q.set_sh_totals(true);
    let next = || {
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap()
    };
    let mut seeded = [next(), next()];
    seeded.sort_unstable();
    assert_eq!(seeded, [None, Some(a)], "R is not seeded");
    assert_eq!(c.q.sh_totals_queue_tracked(), 0, "nor looked up again");
    assert!(c.q.sh_totals.queue_seed(&r));
    assert_eq!(next(), Some(r), "a queued R is taken");
    let kept = c.q.sh_totals.snapshot();
    assert_eq!(kept.records.keys().collect::<Vec<_>>(), vec![&a]);
    assert_eq!(kept.records.get(&a), Some(&c.lifted(&a)));
    assert!(!kept.records.contains_key(&r));
    assert_eq!(c.joined(&r), ScriptHashChainStats::default());
}

/// Kept totals a store holds for a script electrs does not index (written
/// before the views left it out) are removed by the next pass over the
/// tracked scripts, and its stats are zero again, also when the seed of its
/// unspent set found that out first.
#[test]
fn the_tracked_pass_removes_kept_totals_of_a_script_electrs_skips() {
    for known in [false, true] {
        let (c, genesis, a, r) = skipped_tracked("sh-totals-skip-kept");
        c.q.set_sh_totals(true);
        seed_queue(&c);
        assert!(c.q.sh_totals.snapshot().records.contains_key(&a));
        let mut c = c;
        let cb = c.coinbase(&[(1, C)]);
        c.block(&[cb], 0);
        let path = c
            ._dir
            .path()
            .join(rbitcoin_query::sh_totals::SH_TOTALS_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        let at = bytes
            .windows(32)
            .position(|w| w == a)
            .expect("A's record written");
        bytes[at..at + 32].copy_from_slice(&r);
        std::fs::write(&path, &bytes).unwrap();
        let c = c.reopen(genesis);
        let stale = c.q.sh_totals.snapshot().records.get(&r).cloned();
        assert!(stale.is_some(), "R's record loaded");
        if known {
            c.q.sh_seed_skipped.lock().unwrap().insert(r, true);
        }
        seed_queue(&c);
        assert!(
            !c.q.sh_totals.snapshot().records.contains_key(&r),
            "removed"
        );
        assert_eq!(c.joined(&r), ScriptHashChainStats::default());
    }
}

/// A chain with A above the cap of 2 (three creates) and D at it (two
/// creates), A tracked with a complete spend history and kept totals on.
/// Returns the chain and the scripthashes of A and D.
fn one_tracked_one_at_the_cap(label: &str) -> (Chain, [u8; 32], [u8; 32]) {
    let mut c = Chain::new(label);
    let g = c.coinbase(&[(50, B)]);
    c.q.set_genesis_coinbase_txid(g.tx.txid);
    c.block(&[g], 0);
    for v in 1..=3 {
        let cb = if v < 3 {
            c.coinbase(&[(10 * v, A), (7 * v, D)])
        } else {
            c.coinbase(&[(10 * v, A)])
        };
        c.block(&[cb], 0);
    }
    track(&c, 2);
    c.q.set_sh_totals(true);
    let (a, d) = (script_hash(A), script_hash(D));
    assert_eq!(
        c.q.sh_spend.history_complete(&d),
        Some(false),
        "D untracked"
    );
    (c, a, d)
}

/// D crosses the cap in a block after the pass over the tracked scripts
/// kept A; the backfill completes its history.
fn d_crosses_the_cap(c: &mut Chain, d: &[u8; 32]) {
    let cb = c.coinbase(&[(21, D)]);
    c.block(&[cb], 0);
    fill(c);
    assert_eq!(c.q.sh_spend.history_complete(d), Some(true), "D tracked");
}

/// A script that crosses the cap after the pass over the tracked scripts
/// ended is seeded as soon as the spend index has its history, without a
/// read and without waiting [`SH_TOTALS_PASS_EVERY`] for the next pass.
/// Without a new history the seeder keeps waiting.
#[test]
fn a_script_crossing_the_cap_after_the_pass_is_seeded_at_once() {
    let (mut c, a, d) = one_tracked_one_at_the_cap("sh-totals-cross-after-pass");
    seed_queue(&c);
    assert!(c.q.sh_totals.snapshot().records.contains_key(&a));
    assert!(
        !c.q.sh_totals_wait(std::time::Duration::ZERO),
        "A kept, not due"
    );
    let cb = c.coinbase(&[(1, C)]);
    c.block(&[cb], 0);
    assert!(
        !c.q.sh_totals_wait(std::time::Duration::ZERO),
        "a block without a new tracked script: still not due"
    );
    d_crosses_the_cap(&mut c, &d);
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "D is due");
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(d)
    );
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&d),
        Some(&c.lifted(&d))
    );
    assert!(!c.q.sh_totals_wait(std::time::Duration::ZERO), "done");
}

/// A script that crosses the cap after the pass is seeded at once also
/// when another script leaves the set with a complete history in the same
/// window, so the number of such scripts is the one the pass began with:
/// here the keys read again lose A's history mark as D's history
/// completes.
#[test]
fn a_script_crossing_the_cap_while_another_leaves_the_history_set_is_seeded() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_KEYS_NAME;
    let (mut c, a, d) = one_tracked_one_at_the_cap("sh-totals-cross-and-leave");
    seed_queue(&c);
    assert!(c.q.sh_totals.snapshot().records.contains_key(&a));
    assert!(
        !c.q.sh_totals_wait(std::time::Duration::ZERO),
        "A kept, not due"
    );
    let path = c._dir.path().join(SH_SPEND_KEYS_NAME);
    d_crosses_the_cap(&mut c, &d);
    let mut keys = c.q.sh_spend.snapshot().unwrap();
    assert!(keys.history_done.remove(&a), "A had its history");
    c.q.set_sh_spend_index(false).unwrap();
    std::fs::write(&path, keys.encode()).unwrap();
    c.q.set_sh_spend_index(true).unwrap();
    let now = c.q.sh_spend.snapshot().unwrap();
    assert_eq!(
        now.history_done.iter().copied().collect::<Vec<_>>(),
        vec![d],
        "as many scripts with a history as when the pass began"
    );
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "D is due");
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        Some(d)
    );
    assert_eq!(
        c.q.sh_totals.snapshot().records.get(&d),
        Some(&c.lifted(&d))
    );
    assert!(!c.q.sh_totals_wait(std::time::Duration::ZERO), "done");
}

/// A script that leaves the set with a complete history changes the set
/// the pass began with, so the next pass is due; with nothing to seed it
/// ends at once and the seeder waits again.
#[test]
fn a_script_leaving_the_history_set_makes_the_next_pass_due() {
    use rbitcoin_query::sh_spend_index::SH_SPEND_KEYS_NAME;
    let (c, a, _d) = one_tracked_one_at_the_cap("sh-totals-leave");
    seed_queue(&c);
    assert!(
        !c.q.sh_totals_wait(std::time::Duration::ZERO),
        "A kept, not due"
    );
    let mut keys = c.q.sh_spend.snapshot().unwrap();
    assert!(keys.history_done.remove(&a), "A had its history");
    c.q.set_sh_spend_index(false).unwrap();
    std::fs::write(c._dir.path().join(SH_SPEND_KEYS_NAME), keys.encode()).unwrap();
    c.q.set_sh_spend_index(true).unwrap();
    assert_eq!(c.q.sh_spend.history_complete(&a), Some(false));
    assert!(c.q.sh_totals_wait(std::time::Duration::ZERO), "due");
    assert_eq!(
        c.q.sh_totals_seed_next(Default::default(), &mut Free(false))
            .unwrap(),
        None,
        "nothing to seed"
    );
    assert!(!c.q.sh_totals_wait(std::time::Duration::ZERO), "done");
}

/// `/progress` counts the tracked scripts electrs does not index, which
/// get no kept totals: with A kept and R left out, kept and skipped
/// together are the tracked scripts.
#[test]
fn the_progress_counts_the_scripts_electrs_skips() {
    let (c, _genesis, a, _r) = skipped_tracked("sh-totals-skip-progress");
    c.q.set_sh_totals(true);
    seed_queue(&c);
    let p = c.q.sh_totals_progress().expect("totals on");
    assert_eq!((p.kept, p.skipped), (1, 1));
    assert!(c.q.sh_totals.snapshot().records.contains_key(&a));
    assert_eq!(c.q.sh_spend.tracked_len() as u64, p.kept + p.skipped);
}
