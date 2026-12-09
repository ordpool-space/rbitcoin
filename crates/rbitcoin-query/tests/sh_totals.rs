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
