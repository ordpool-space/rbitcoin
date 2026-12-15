//! Shared Electrum / Esplora scripthash UTXO + mempool overlay.

use bitcoin::hashes::Hash;
use bitcoin::OutPoint;
use rbitcoin_net::MempoolHub;
use rbitcoin_primitives::Fk;
use rbitcoin_query::{ChainView, Query, QueryError, ScriptHashUtxo, ShJoinSlot};
use rbitcoin_store::script_hash;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Confirmed SH UTXOs plus mempool funding, minus mempool spends (Electrum rules).
/// A non-empty list is refused while the pool is not settled: a coin whose
/// spend was disconnected and is not back in the mempool would read unspent.
/// `settled` is that check, [`rbitcoin_net::require_settled`] against a
/// [`rbitcoin_net::pool_settle`] sampled before any view the read uses was
/// pinned.
pub fn scripthash_utxos_with_mempool_slot(
    query: &Query,
    mempool: Option<&MempoolHub>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
    settled: impl FnOnce() -> Result<(), QueryError>,
) -> Result<Vec<ScriptHashUtxo>, QueryError> {
    let mut out = query.scripthash_listunspent_slot(sh, slot)?;
    settled_overlay(&mut out, mempool, sh, settled)?;
    Ok(out)
}

/// Slot UTXOs at a caller-pinned view, then the same mempool overlay.
/// `settled` checks a sample taken before `view` was pinned: a read that
/// waited out a connect must pin the tip that connect left.
pub fn scripthash_utxos_with_mempool_slot_in(
    query: &Query,
    mempool: Option<&MempoolHub>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
    view: &ChainView,
    settled: impl FnOnce() -> Result<(), QueryError>,
) -> Result<Vec<ScriptHashUtxo>, QueryError> {
    let mut out = query.scripthash_listunspent_slot_in(sh, slot, view)?;
    settled_overlay(&mut out, mempool, sh, settled)?;
    Ok(out)
}

/// [`scripthash_utxos_with_mempool_slot_in`] for Esplora `/utxo`:
/// [`Query::sh_utxos_limit`] checks the confirmed list and the list after
/// the mempool overlay. A script with a kept unspent set
/// ([`Query::sh_unspent_listunspent`]) takes its confirmed list from it.
/// A list of more than `ceiling` rows is dropped: `Err` with its length,
/// and a joined list past `ceiling` is only counted, not held
/// ([`Query::scripthash_listunspent_slot_in_within`]).
pub fn scripthash_utxos_limited_slot_in(
    query: &Query,
    mempool: Option<&MempoolHub>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
    view: &ChainView,
    ceiling: usize,
    settled: impl FnOnce() -> Result<(), QueryError>,
) -> Result<Result<Vec<ScriptHashUtxo>, usize>, QueryError> {
    let mut out = match query.sh_unspent_listunspent_within(sh, view, ceiling)? {
        Some(Ok(kept)) => kept,
        // At most `--utxos-limit`: a kept set above it is too many.
        Some(Err(n)) => return Ok(Err(n)),
        None => match query.scripthash_listunspent_slot_in_within(sh, slot, view, ceiling)? {
            Ok(list) => list,
            Err(n) => {
                query.sh_utxos_limit(sh, n)?;
                return Ok(Err(n));
            }
        },
    };
    query.sh_utxos_limit(sh, out.len())?;
    overlay_mempool_utxos(&mut out, mempool, sh);
    query.sh_utxos_limit(sh, out.len())?;
    if out.len() > ceiling {
        return Ok(Err(out.len()));
    }
    if !out.is_empty() {
        settled()?;
    }
    Ok(Ok(out))
}

/// [`overlay_mempool_utxos`], then refuse a non-empty list `settled` refuses.
fn settled_overlay(
    out: &mut Vec<ScriptHashUtxo>,
    mempool: Option<&MempoolHub>,
    sh: &[u8; 32],
    settled: impl FnOnce() -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    overlay_mempool_utxos(out, mempool, sh);
    if out.is_empty() {
        return Ok(());
    }
    settled()
}

#[doc(hidden)]
pub fn overlay_mempool_utxos(
    out: &mut Vec<ScriptHashUtxo>,
    mempool: Option<&MempoolHub>,
    sh: &[u8; 32],
) {
    let Some(mp) = mempool else {
        return;
    };
    out.retain(|x| {
        let op = OutPoint {
            txid: bitcoin::Txid::from_byte_array(x.tx_hash),
            vout: x.tx_pos,
        };
        !mp.spends_outpoint(&op)
    });
    for item in mp.scripthash_mempool(sh) {
        if out.iter().any(|u| u.tx_hash == item.txid) {
            continue;
        }
        let tid = bitcoin::Txid::from_byte_array(item.txid);
        let Some(tx) = mp.get_tx(&tid) else {
            continue;
        };
        for (vout, o) in tx.output.iter().enumerate() {
            if !pays_coin_to(o, sh) {
                continue;
            }
            let op = OutPoint {
                txid: tid,
                vout: vout as u32,
            };
            if mp.spends_outpoint(&op) {
                continue;
            }
            out.push(ScriptHashUtxo {
                tx_hash: item.txid,
                tx_pos: vout as u32,
                height: item.height,
                value: o.value.to_sat() as i64,
                create_tx_fk: Fk::NULL,
            });
        }
    }
}

/// `o` pays `sh` and is a coin (not Core `CScript::IsUnspendable`).
fn pays_coin_to(o: &bitcoin::TxOut, sh: &[u8; 32]) -> bool {
    let script = o.script_pubkey.as_bytes();
    script_hash(script) == *sh && !rbitcoin_consensus::policy::is_unspendable(script)
}

/// Confirmed coins of `sh` that mempool txs spend, for a script whose
/// listunspent is refused above `--max-sh-creates`: the inputs of the
/// mempool txs that touch `sh` whose prevout is a confirmed coin of `sh` at
/// the scripthash view. `live` holds the txids of those txs, the ones the
/// view does not cover, and `inputs` their input outpoints; a tx the view
/// covers spent its coins in a block. A parent in `live` is not confirmed at
/// the view, and its spend counts with the pool. A parent still in the pool
/// that the view covers is confirmed and counts here. The pool holds no
/// conflicts, so each coin counts once.
fn mempool_spent_of_confirmed(
    query: &Query,
    sh: &[u8; 32],
    live: &HashSet<bitcoin::Txid>,
    inputs: &[OutPoint],
    stats: &mut MempoolShStats,
) -> Result<(), QueryError> {
    let Some(view) = query.pin_sh_chain_view()? else {
        return Ok(());
    };
    // Saves store reads only: a parent in `live` is not confirmed at the
    // view, so `Query::sh_confirmed_coin` (rbitcoin-query `sh_totals.rs`)
    // returns `None` for it anyway. The outpoints of all the pooled txs go
    // in one call, so a parent several of them spend is read once.
    let prevs: Vec<([u8; 32], u32)> = inputs
        .iter()
        .filter(|prev| !live.contains(&prev.txid))
        .map(|prev| (prev.txid.to_byte_array(), prev.vout))
        .collect();
    for value in query
        .sh_confirmed_coins(sh, &prevs, &view)?
        .into_iter()
        .flatten()
    {
        stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
        stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(value);
    }
    Ok(())
}

/// Esplora `mempool_stats` for a scripthash, counted as electrs counts its
/// mempool history: every coin a pooled tx pays the script is funded, and
/// every pooled input that spends a coin of the script is spent, whether that
/// coin is confirmed or itself in the pool. The settle check is the caller's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MempoolShStats {
    pub tx_count: u32,
    pub funded_txo_count: u32,
    pub funded_txo_sum: i64,
    pub spent_txo_count: u32,
    pub spent_txo_sum: i64,
}

pub fn scripthash_mempool_stats_slot(
    query: &Query,
    mp: &MempoolHub,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
) -> Result<MempoolShStats, QueryError> {
    let items = mp.scripthash_mempool(sh);
    let mut stats = MempoolShStats::default();
    let visible = if items.is_empty() {
        None
    } else {
        query.sh_visible_through_height()
    };
    // Pooled txs of `sh` the view does not cover. A coin one of them pays is
    // not confirmed at the view, so its pooled spend counts with the pool.
    // Each body is dropped once its txid, its coins of `sh` and its input
    // outpoints are taken: the spend passes need nothing else.
    let mut live = HashSet::with_capacity(items.len());
    let mut coins = HashMap::new();
    let mut inputs = Vec::new();
    for item in items {
        if query.sh_visible_confirm(&item.txid, visible)?
            == rbitcoin_query::ShVisibleConfirm::Covered
        {
            continue;
        }
        stats.tx_count = stats.tx_count.saturating_add(1);
        let txid = bitcoin::Txid::from_byte_array(item.txid);
        let Some(tx) = mp.get_tx(&txid) else {
            continue;
        };
        live.insert(txid);
        for (vout, o) in tx.output.iter().enumerate() {
            if !pays_coin_to(o, sh) {
                continue;
            }
            let value = o.value.to_sat() as i64;
            stats.funded_txo_count = stats.funded_txo_count.saturating_add(1);
            stats.funded_txo_sum = stats.funded_txo_sum.saturating_add(value);
            let vout = vout as u32;
            coins.insert(OutPoint { txid, vout }, value);
        }
        inputs.extend(tx.input.iter().map(|input| input.previous_output));
    }
    if query.sh_totals_over_cap(sh)? {
        mempool_spent_of_confirmed(query, sh, &live, &inputs, &mut stats)?;
    } else {
        for u in query.scripthash_listunspent_slot(sh, slot)? {
            let op = OutPoint {
                txid: bitcoin::Txid::from_byte_array(u.tx_hash),
                vout: u.tx_pos,
            };
            if mp.spends_outpoint(&op) {
                stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
                stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(u.value);
            }
        }
    }
    for prev in &inputs {
        if let Some(&value) = coins.get(prev) {
            stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
            stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(value);
        }
    }
    Ok(stats)
}
