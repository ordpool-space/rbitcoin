//! Per-block scripthash rows: what one block adds to the confirmed history
//! of each script it creates or spends.
//!
//! [`Query::sh_block_rows`] reads a block's transactions from Class A: every
//! output with its value, and every input with the value of the output it
//! spends.

use super::*;
use rbitcoin_store::script_hash;
use rbitcoin_store::scripthash_range::WalkCheck;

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

impl Query {
    /// The spend slots of every block at or below `height` are written. A
    /// confirm write publishes its blocks before it writes the slots of the
    /// outputs they spend, and one that fails there leaves the slots to a
    /// later write: until then a slot can read as unspent. A reader that
    /// keeps what the slots say calls this after it pinned its view, and is
    /// [`StoreError::Stale`] meanwhile.
    pub(crate) fn spend_slots_written(&self, height: u32) -> Result<(), QueryError> {
        match self.store.spend_annotate_pending() {
            Some(from) if from <= height => Err(StoreError::Stale(
                "spend slots of a confirmed block pending",
            )),
            _ => Ok(()),
        }
    }

    /// Rows of the block whose transactions are `tx_fks`, for every script
    /// `keep` accepts.
    ///
    /// The genesis coinbase is left out, as every scripthash view leaves it
    /// out ([`Query::set_genesis_coinbase_txid`]). A spend is matched by the
    /// script of the output it spends, read from Class A by the input's
    /// parent fk; a coinbase input has none. `check` runs before each
    /// transaction and each parent, and its error ends the read.
    pub fn sh_block_rows(
        &self,
        tx_fks: &[Fk],
        keep: impl Fn(&[u8; 32]) -> bool,
        check: WalkCheck<'_>,
    ) -> Result<HashMap<[u8; 32], ShBlockRows>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut rows: HashMap<[u8; 32], ShBlockRows> = HashMap::new();
        let mut spent: HashMap<Fk, Vec<(u32, Fk)>> = HashMap::new();
        for &fk in tx_fks {
            check()?;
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
        for (parent, mut inputs) in spent {
            check()?;
            inputs.sort_by_key(|(vout, _)| *vout);
            let mut vouts: Vec<u32> = inputs.iter().map(|(vout, _)| *vout).collect();
            vouts.dedup();
            for (vout, o) in self.tx_outputs_at_fk(parent, &vouts)? {
                let sh = script_hash(&o.script);
                if !keep(&sh) {
                    continue;
                }
                let entry = rows.entry(sh).or_default();
                let at = inputs.partition_point(|(v, _)| *v < vout);
                for (_, spender) in inputs[at..].iter().take_while(|(v, _)| *v == vout) {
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
