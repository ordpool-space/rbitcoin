//! Per-block scripthash rows: what one block adds to the confirmed history
//! of each script it creates or spends.
//!
//! [`Query::sh_block_rows`] reads a block's transactions from Class A: every
//! output with its value, and every input with the value of the output it
//! spends. Summed over the best chain, the rows of one script give the same
//! [`ScriptHashChainStats`] as the full join
//! ([`Query::chain_stats_from_joined`]): every create of the script on the
//! best chain is an output of exactly one block there, and every spend of it
//! is an input of exactly one block. A block's rows are subtracted on
//! disconnect the same way they were added on connect.

use super::*;
use crate::scripthash::ScriptHashChainStats;
use rbitcoin_store::script_hash;

/// One output of the block paying a script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShBlockCreate {
    pub tx_fk: Fk,
    pub vout: u32,
    pub value: i64,
    /// Core `CScript::IsUnspendable`: the tx is history, the output funds no
    /// coin.
    pub unspendable: bool,
}

/// One input of the block spending an output of a script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShBlockSpend {
    pub spender_fk: Fk,
    pub parent_fk: Fk,
    pub vout: u32,
    /// Value of the spent output.
    pub value: i64,
}

/// The rows one block adds to one script.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShBlockRows {
    pub creates: Vec<ShBlockCreate>,
    pub spends: Vec<ShBlockSpend>,
}

impl ShBlockRows {
    /// Chain stats of these rows alone. `tx_count` counts each tx of the
    /// block once, whether it creates, spends, or both. A tx is in one block,
    /// so the counts of different blocks add up.
    pub fn stats(&self) -> ScriptHashChainStats {
        let mut txs: HashSet<Fk> = HashSet::new();
        let mut stats = ScriptHashChainStats::default();
        for c in &self.creates {
            txs.insert(c.tx_fk);
            if c.unspendable {
                continue;
            }
            stats.funded_txo_count = stats.funded_txo_count.saturating_add(1);
            stats.funded_txo_sum = stats.funded_txo_sum.saturating_add(c.value);
        }
        for s in &self.spends {
            txs.insert(s.spender_fk);
            stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
            stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(s.value);
        }
        stats.tx_count = u32::try_from(txs.len()).unwrap_or(u32::MAX);
        stats
    }
}

impl ScriptHashChainStats {
    /// `self` plus `delta`, or minus it when `undo`. `None` when a count or
    /// sum leaves its range: totals that disagree with the chain.
    pub fn checked_apply(&self, delta: &Self, undo: bool) -> Option<Self> {
        let n = |a: u32, b: u32| {
            if undo {
                a.checked_sub(b)
            } else {
                a.checked_add(b)
            }
        };
        let v = |a: i64, b: i64| {
            if undo {
                a.checked_sub(b).filter(|r| *r >= 0)
            } else {
                a.checked_add(b)
            }
        };
        Some(Self {
            tx_count: n(self.tx_count, delta.tx_count)?,
            funded_txo_count: n(self.funded_txo_count, delta.funded_txo_count)?,
            funded_txo_sum: v(self.funded_txo_sum, delta.funded_txo_sum)?,
            spent_txo_count: n(self.spent_txo_count, delta.spent_txo_count)?,
            spent_txo_sum: v(self.spent_txo_sum, delta.spent_txo_sum)?,
        })
    }
}

impl Query {
    /// Rows of the block whose transactions are `tx_fks`, for every script
    /// `keep` accepts.
    ///
    /// The genesis coinbase is left out, as every scripthash view leaves it
    /// out ([`Query::set_genesis_coinbase_txid`]). A spend is matched by the
    /// script of the output it spends, read from Class A by the input's
    /// parent fk; a coinbase input has none.
    pub fn sh_block_rows(
        &self,
        tx_fks: &[Fk],
        keep: impl Fn(&[u8; 32]) -> bool,
    ) -> Result<HashMap<[u8; 32], ShBlockRows>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut rows: HashMap<[u8; 32], ShBlockRows> = HashMap::new();
        let mut spent: HashMap<Fk, Vec<(u32, Fk)>> = HashMap::new();
        for &fk in tx_fks {
            if Some(fk) == genesis {
                continue;
            }
            for (vout, o) in self.tx_output_run_class_a(fk)?.iter().enumerate() {
                let sh = script_hash(&o.script);
                if !keep(&sh) {
                    continue;
                }
                rows.entry(sh).or_default().creates.push(ShBlockCreate {
                    tx_fk: fk,
                    vout: vout as u32,
                    value: o.value as i64,
                    unspendable: rbitcoin_consensus::policy::is_unspendable(&o.script),
                });
            }
            for (parent, vout) in self.tx_prevouts_for_fk(fk)? {
                if parent.is_null() {
                    continue;
                }
                spent.entry(parent).or_default().push((vout, fk));
            }
        }
        for (parent, inputs) in spent {
            let mut vouts: Vec<u32> = inputs.iter().map(|(vout, _)| *vout).collect();
            vouts.sort_unstable();
            vouts.dedup();
            for (vout, o) in self.tx_outputs_at_fk(parent, &vouts)? {
                let sh = script_hash(&o.script);
                if !keep(&sh) {
                    continue;
                }
                let entry = rows.entry(sh).or_default();
                for (_, spender) in inputs.iter().filter(|(v, _)| *v == vout) {
                    entry.spends.push(ShBlockSpend {
                        spender_fk: *spender,
                        parent_fk: parent,
                        vout,
                        value: o.value as i64,
                    });
                }
            }
        }
        Ok(rows)
    }
}
