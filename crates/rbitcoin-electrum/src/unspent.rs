//! Shared Electrum / Esplora scripthash UTXO + mempool overlay.

use bitcoin::hashes::Hash;
use bitcoin::OutPoint;
use rbitcoin_net::JoinedRead;
use rbitcoin_primitives::Fk;
use rbitcoin_query::{QueryError, ScriptHashUtxo, ShJoinSlot, UtxoPageCursor, UtxoPageError};
use rbitcoin_store::script_hash;
use std::collections::HashMap;
use std::sync::Arc;

/// The script's coins as `read` sees them: the confirmed ones at its view,
/// plus mempool funding, minus mempool spends (Electrum rules). At a named
/// block, the confirmed ones alone.
pub fn scripthash_utxos(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
    cap_live: bool,
) -> Result<Vec<ScriptHashUtxo>, QueryError> {
    let query = read.query();
    let mut out = match read.view() {
        Some(view) if read.is_at_block() => {
            return query.scripthash_confirmed_utxos(sh, slot, &view, cap_live);
        }
        Some(view) => query.scripthash_confirmed_utxos(sh, slot, &view, cap_live)?,
        None => match query.pin_sh_chain_view()? {
            Some(view) => query.scripthash_confirmed_utxos(sh, slot, &view, cap_live)?,
            None => {
                *slot = None;
                Vec::new()
            }
        },
    };
    overlay_mempool_utxos(&mut out, read, sh)?;
    Ok(out)
}

/// Cursor-paginated UTXOs for Esplora `GET /utxo?limit=&after_txid=&after_vout=&order=` (#3084).
///
/// For `HistoryOrder::HeightAsc` (default), confirmed coins come first in
/// `(height, create_tx_fk, tx_pos)` order (skipping mempool-spent coins before
/// counting `limit`), followed by unconfirmed mempool coins in `(tx_hash, tx_pos)`
/// order. For `HistoryOrder::NewestFirst`, the order is the exact reverse:
/// mempool coins first descending, then confirmed coins descending.
pub fn scripthash_utxos_paged(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    after: Option<UtxoPageCursor>,
    limit: usize,
    order: rbitcoin_query::scripthash::HistoryOrder,
) -> Result<Vec<ScriptHashUtxo>, UtxoPageError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let query = read.query();
    let view = match read.view() {
        Some(v) => Some(v),
        None => query.pin_sh_chain_view().map_err(UtxoPageError::Query)?,
    };
    let view_height = view.as_ref().map(|v| v.height.0);
    if order == rbitcoin_query::scripthash::HistoryOrder::NewestFirst {
        return scripthash_utxos_paged_desc(read, sh, view.as_ref(), view_height, after, limit);
    }
    let mut out = match confirmed_utxos_paged(read, sh, view.as_ref(), after, limit, order) {
        Ok(coins) => coins,
        Err(UtxoPageError::UnknownCursor) => {
            return mempool_page_after_cursor(read, sh, view_height, after, limit, order);
        }
        Err(e) => return Err(e),
    };
    if !read.is_at_block() && out.len() < limit {
        append_mempool_utxos(read, sh, view_height, limit, &mut out)
            .map_err(UtxoPageError::Query)?;
    }
    Ok(out)
}

fn scripthash_utxos_paged_desc(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    view: Option<&rbitcoin_query::ChainView>,
    view_height: Option<u32>,
    after: Option<UtxoPageCursor>,
    limit: usize,
) -> Result<Vec<ScriptHashUtxo>, UtxoPageError> {
    let order = rbitcoin_query::scripthash::HistoryOrder::NewestFirst;
    let mut out = if after.is_some() {
        match confirmed_utxos_paged(read, sh, view, after, limit, order) {
            Ok(coins) => return Ok(coins),
            Err(UtxoPageError::UnknownCursor) => {
                mempool_page_after_cursor(read, sh, view_height, after, limit, order)?
            }
            Err(e) => return Err(e),
        }
    } else if read.is_at_block() {
        Vec::new()
    } else {
        mempool_utxos_sorted(read, sh, view_height, None, order)
            .map_err(UtxoPageError::Query)?
            .into_iter()
            .take(limit)
            .collect()
    };
    if out.len() < limit {
        let rem = limit - out.len();
        let conf = confirmed_utxos_paged(read, sh, view, None, rem, order)?;
        out.extend(conf);
    }
    Ok(out)
}

fn confirmed_utxos_paged(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    view: Option<&rbitcoin_query::ChainView>,
    after: Option<UtxoPageCursor>,
    limit: usize,
    order: rbitcoin_query::scripthash::HistoryOrder,
) -> Result<Vec<ScriptHashUtxo>, UtxoPageError> {
    let Some(v) = view else {
        if after.is_some() {
            return Err(UtxoPageError::UnknownCursor);
        }
        return Ok(Vec::new());
    };
    read.query()
        .scripthash_confirmed_utxos_paged(sh, v, after, limit, order, |txid, vout| {
            read.pool_spender(&OutPoint {
                txid: bitcoin::Txid::from_byte_array(*txid),
                vout,
            })
            .is_some()
        })
}

fn mempool_page_after_cursor(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    view_height: Option<u32>,
    after: Option<UtxoPageCursor>,
    limit: usize,
    order: rbitcoin_query::scripthash::HistoryOrder,
) -> Result<Vec<ScriptHashUtxo>, UtxoPageError> {
    if read.is_at_block() {
        return Err(UtxoPageError::UnknownCursor);
    }
    let Some(c) = after else {
        return Err(UtxoPageError::UnknownCursor);
    };
    if !pool_cursor_pays(read, sh, c, view_height).map_err(UtxoPageError::Query)? {
        return Err(UtxoPageError::UnknownCursor);
    }
    let mem = mempool_utxos_sorted(read, sh, view_height, Some(c), order)
        .map_err(UtxoPageError::Query)?;
    Ok(mem.into_iter().take(limit).collect())
}

fn append_mempool_utxos(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    view_height: Option<u32>,
    limit: usize,
    out: &mut Vec<ScriptHashUtxo>,
) -> Result<(), QueryError> {
    let confirmed_txids: std::collections::HashSet<[u8; 32]> =
        out.iter().map(|u| u.tx_hash).collect();
    for u in mempool_utxos_sorted(
        read,
        sh,
        view_height,
        None,
        rbitcoin_query::scripthash::HistoryOrder::HeightAsc,
    )? {
        if out.len() >= limit {
            break;
        }
        if confirmed_txids.contains(&u.tx_hash) {
            continue;
        }
        out.push(u);
    }
    Ok(())
}

fn pool_cursor_pays(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    c: UtxoPageCursor,
    view_height: Option<u32>,
) -> Result<bool, QueryError> {
    if read.query().sh_visible_confirm(&c.txid, view_height)?
        == rbitcoin_query::ShVisibleConfirm::Covered
    {
        return Ok(false);
    }
    let tid = bitcoin::Txid::from_byte_array(c.txid);
    let Some(tx) = read.pool_tx(&tid) else {
        return Ok(false);
    };
    Ok(tx
        .output
        .get(c.vout as usize)
        .is_some_and(|o| pays_coin_to(o, sh)))
}

fn mempool_utxos_sorted(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    view_height: Option<u32>,
    after: Option<UtxoPageCursor>,
    order: rbitcoin_query::scripthash::HistoryOrder,
) -> Result<Vec<ScriptHashUtxo>, QueryError> {
    let query = read.query();
    let mut mem = Vec::new();
    for item in read.pool_script_txs(sh) {
        if query.sh_visible_confirm(&item.txid, view_height)?
            == rbitcoin_query::ShVisibleConfirm::Covered
        {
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
            let vout = vout as u32;
            let op = OutPoint { txid: tid, vout };
            if read.pool_spender(&op).is_some() {
                continue;
            }
            mem.push(ScriptHashUtxo {
                tx_hash: item.txid,
                tx_pos: vout,
                height: item.height,
                value: o.value.to_sat() as i64,
                create_tx_fk: Fk::NULL,
            });
        }
    }
    match order {
        rbitcoin_query::scripthash::HistoryOrder::HeightAsc => {
            mem.sort_by(|a, b| a.tx_hash.cmp(&b.tx_hash).then(a.tx_pos.cmp(&b.tx_pos)));
            if let Some(c) = after {
                mem.retain(|u| (u.tx_hash, u.tx_pos) > (c.txid, c.vout));
            }
        }
        rbitcoin_query::scripthash::HistoryOrder::NewestFirst => {
            mem.sort_by(|a, b| b.tx_hash.cmp(&a.tx_hash).then(b.tx_pos.cmp(&a.tx_pos)));
            if let Some(c) = after {
                mem.retain(|u| (u.tx_hash, u.tx_pos) < (c.txid, c.vout));
            }
        }
    }
    Ok(mem)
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

/// A pooled tx is indexed under the scripts of its outputs and of the coins
/// it spends, so a script with no pooled tx has no pooled spend either: the
/// stats are zero and no confirmed coin is read. A confirmed coin a pooled
/// tx spends is one Class A output read, not a listunspent walk. `slot` is
/// unused; the chain-stats caller may still pass the join it filled.
pub fn scripthash_mempool_stats_slot(
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    slot: &mut Option<Arc<ShJoinSlot>>,
) -> Result<MempoolShStats, QueryError> {
    let _ = slot;
    let query = read.query();
    let items = read.pool_script_txs(sh);
    let mut stats = MempoolShStats::default();
    if items.is_empty() {
        return Ok(stats);
    }
    let visible = query.sh_visible_through_height();
    // Pooled txs of `sh` the view does not cover. A confirmed input spend is
    // one Class A output read instead of a full listunspent walk.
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
    for prev in &inputs {
        let value = if let Some(&value) = coins.get(prev) {
            Some(value)
        } else {
            confirmed_prevout_value(query, sh, prev)?
        };
        let Some(value) = value else {
            continue;
        };
        stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
        stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(value);
    }
    Ok(stats)
}

/// Value of a confirmed prevout that pays `sh`. `None` when the outpoint is
/// not on the best chain or pays something else. One Class A output read.
fn confirmed_prevout_value(
    query: &rbitcoin_query::Query,
    sh: &[u8; 32],
    op: &OutPoint,
) -> Result<Option<i64>, QueryError> {
    let Some((_fk, _height, outs)) =
        query.connected_tx_outputs_at(&op.txid.to_byte_array(), &[op.vout])?
    else {
        return Ok(None);
    };
    let Some((_, out)) = outs.into_iter().find(|(vout, _)| *vout == op.vout) else {
        return Ok(None);
    };
    if script_hash(&out.script) != *sh || rbitcoin_consensus::policy::is_unspendable(&out.script) {
        return Ok(None);
    }
    Ok(Some(i64::try_from(out.value).unwrap_or(i64::MAX)))
}
