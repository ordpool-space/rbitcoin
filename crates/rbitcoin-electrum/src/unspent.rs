//! Shared Electrum / Esplora scripthash UTXO + mempool overlay.

use bitcoin::hashes::Hash;
use bitcoin::OutPoint;
use rbitcoin_net::JoinedRead;
use rbitcoin_primitives::Fk;
use rbitcoin_query::{ChainView, ChainViewKind, Query, QueryError, ScriptHashUtxo, ShJoinSlot};
use rbitcoin_store::script_hash;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The script's coins as `read` sees them: the confirmed ones at its view,
/// plus mempool funding, minus mempool spends (Electrum rules). At a named
/// block, the confirmed ones alone.
pub fn scripthash_utxos(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
) -> Result<Vec<ScriptHashUtxo>, QueryError> {
    let query = read.query();
    let mut out = match read.view() {
        Some(view) if read.is_at_block() => return query.scripthash_listunspent_in(sh, &view),
        Some(view) => query.scripthash_listunspent_slot_in(sh, slot, &view)?,
        None => query.scripthash_listunspent_slot(sh, slot)?,
    };
    overlay_mempool_utxos(&mut out, read, sh)?;
    Ok(out)
}

/// [`scripthash_utxos`] for Esplora `/utxo`: [`Query::sh_utxos_limit`] checks
/// the confirmed list and the list after the mempool overlay. A script with a
/// kept unspent set ([`Query::sh_unspent_listunspent`]) takes its confirmed
/// list from it. Empty on an empty chain.
pub fn scripthash_utxos_limited(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
) -> Result<Vec<ScriptHashUtxo>, QueryError> {
    let query = read.query();
    let Some(view) = read.pin(ChainViewKind::ScriptHash)? else {
        return Ok(Vec::new());
    };
    query.sh_utxos_limit_from_totals(sh, &view)?;
    let mut out = match query.sh_unspent_listunspent(sh, &view)? {
        Some(kept) => kept,
        None if read.is_at_block() => query.scripthash_listunspent_in(sh, &view)?,
        None => query.scripthash_listunspent_slot_in(sh, slot, &view)?,
    };
    query.sh_utxos_limit(sh, out.len())?;
    if !read.is_at_block() {
        overlay_mempool_utxos(&mut out, read, sh)?;
        query.sh_utxos_limit(sh, out.len())?;
    }
    Ok(out)
}

fn overlay_mempool_utxos(
    out: &mut Vec<ScriptHashUtxo>,
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
) -> Result<(), QueryError> {
    out.retain(|x| {
        let op = OutPoint {
            txid: bitcoin::Txid::from_byte_array(x.tx_hash),
            vout: x.tx_pos,
        };
        read.pool_spender(&op).is_none()
    });
    let query = read.query();
    let visible = query.sh_visible_through_height();
    for item in read.pool_script_txs(sh) {
        if query.sh_visible_confirm(&item.txid, visible)?
            == rbitcoin_query::ShVisibleConfirm::Covered
        {
            continue;
        }
        if out.iter().any(|u| u.tx_hash == item.txid) {
            continue;
        }
        let tid = bitcoin::Txid::from_byte_array(item.txid);
        let Some(tx) = read.pool_tx(&tid) else {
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
            if read.pool_spender(&op).is_some() {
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
    Ok(())
}

/// `o` pays `sh` and is a coin (not Core `CScript::IsUnspendable`).
fn pays_coin_to(o: &bitcoin::TxOut, sh: &[u8; 32]) -> bool {
    let script = o.script_pubkey.as_bytes();
    script_hash(script) == *sh && !rbitcoin_consensus::policy::is_unspendable(script)
}

/// Confirmed coins of `sh` that mempool txs spend, for a script whose
/// listunspent is refused above `--max-sh-creates`: the inputs of the
/// mempool txs that touch `sh` whose prevout is a confirmed coin of `sh` at
/// `view`. `live` holds the txids of those txs, the ones the
/// view does not cover, and `inputs` their input outpoints; a tx the view
/// covers spent its coins in a block. A parent in `live` is not confirmed at
/// the view, and its spend counts with the pool. A parent still in the pool
/// that the view covers is confirmed and counts here. The pool holds no
/// conflicts, so each coin counts once.
fn mempool_spent_of_confirmed(
    query: &Query,
    sh: &[u8; 32],
    view: &ChainView,
    live: &HashSet<bitcoin::Txid>,
    inputs: &[OutPoint],
    stats: &mut MempoolShStats,
) -> Result<(), QueryError> {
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
        .sh_confirmed_coins(sh, &prevs, view)?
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
/// coin is confirmed or itself in the pool.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MempoolShStats {
    pub tx_count: u32,
    pub funded_txo_count: u32,
    pub funded_txo_sum: i64,
    pub spent_txo_count: u32,
    pub spent_txo_sum: i64,
}

///
/// A pooled tx is indexed under the scripts of its outputs and of the coins
/// it spends, so a script with no pooled tx has no pooled spend either: the
/// stats are zero and the confirmed join is not read. Otherwise the join is
/// read at `read`'s pinned view, so a `slot` the caller filled at that view
/// is reused.
pub fn scripthash_mempool_stats_slot(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
) -> Result<MempoolShStats, QueryError> {
    let query = read.query();
    let items = read.pool_script_txs(sh);
    let mut stats = MempoolShStats::default();
    if items.is_empty() {
        return Ok(stats);
    }
    // Above the cap the confirmed coins are read at the view of `read`, as the
    // chain stats: a block that connects meanwhile moves the pool's
    // generation, and the reply is read again.
    let over_cap = query.sh_totals_over_cap(sh)?;
    let mut confirmed_view = None;
    if over_cap {
        confirmed_view = read.pin(ChainViewKind::ScriptHash)?;
    } else {
        let confirmed = match read.view() {
            Some(view) => query.scripthash_listunspent_slot_in(sh, slot, &view)?,
            None => query.scripthash_listunspent_slot(sh, slot)?,
        };
        for u in confirmed {
            let op = OutPoint {
                txid: bitcoin::Txid::from_byte_array(u.tx_hash),
                vout: u.tx_pos,
            };
            if read.pool_spender(&op).is_some() {
                stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
                stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(u.value);
            }
        }
    }
    let visible = query.sh_visible_through_height();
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
        let txid = bitcoin::Txid::from_byte_array(item.txid);
        let Some(tx) = read.pool_tx(&txid) else {
            continue;
        };
        stats.tx_count = stats.tx_count.saturating_add(1);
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
    if let Some(view) = confirmed_view {
        mempool_spent_of_confirmed(query, sh, &view, &live, &inputs, &mut stats)?;
    }
    for prev in &inputs {
        if let Some(&value) = coins.get(prev) {
            stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
            stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(value);
        }
    }
    Ok(stats)
}
