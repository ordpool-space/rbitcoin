//! Build Esplora-shaped transaction JSON from store Class A + wire reconstruct.

use crate::script_fields::esplora_script_fields;
use bitcoin::hashes::Hash;
use bitcoin::{Network, Transaction, Txid};
use rbitcoin_net::MempoolHub;
pub use rbitcoin_net::{pool_settle, require_settled};

/// [`pool_settle`] for a read that may name a block. A read at `asof` never
/// meets the pool, so it does not wait out a connect hold; its `0` is never
/// checked, since such a read hands the overlay no mempool.
pub fn settle_unless_asof(mempool: Option<&MempoolHub>, asof: Option<[u8; 32]>) -> u64 {
    if asof.is_some() {
        0
    } else {
        pool_settle(mempool)
    }
}

use rbitcoin_primitives::{Fk, Height};

use rbitcoin_query::{ChainView, Query, QueryError, ScriptHashHistoryItem, ScriptHashUtxo};
use rbitcoin_store::InputParent;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;

/// Esplora `status` object for a Class A tx fk (confirmed or not).
pub fn tx_status_json(query: &Query, tx_fk: Fk) -> Result<Value, QueryError> {
    match query.pin_chain_view()? {
        Some(view) => tx_status_json_in(query, tx_fk, &view),
        None => Ok(json!({ "confirmed": false })),
    }
}

/// Where a stored tx row is served from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    /// Confirmed on the active chain: the stored row is the transaction.
    Confirmed,
    /// Not confirmed, and the mempool holds the txid: the mempool's copy is
    /// the transaction, and its witness can differ from the stored row's.
    Mempool,
    /// Neither: the row was reorged out and is not back in the mempool, or it
    /// lost its inputs to a conflicting tx.
    Gone,
}

/// Whether the node serves a stored tx row, and from where.
///
/// The routes that return the transaction answer 404 for [`Listing::Gone`],
/// and there `confirmed: false` means "in the mempool" (`/status` does not
/// use this). Gone is only answered once the pool has settled since
/// `settle0` ([`require_settled`]). A pinned `?asof=` view has no mempool and
/// does not use this.
pub fn tx_listing(
    query: &Query,
    mempool: Option<&MempoolHub>,
    tx_fk: Fk,
    txid: &[u8; 32],
    settle0: u64,
) -> Result<Listing, QueryError> {
    if query.store().is_confirmed_strong(tx_fk)? {
        return Ok(Listing::Confirmed);
    }
    if mempool.is_some_and(|m| m.contains(&Txid::from_byte_array(*txid))) {
        return Ok(Listing::Mempool);
    }
    // Confirmed since the first read leaves the mempool and moves the
    // generation, so it lands here as a refusal and not as Gone.
    require_settled(mempool, settle0)?;
    Ok(Listing::Gone)
}

/// Header at `height` on `view`'s chain.
///
/// A pin that is still `confirmed[view.height]` shares that prefix, so the
/// confirmed index is the ancestor. A pin whose height was replaced must not
/// read that index: the sibling now sits there. Walk `prev_fk` from the pin.
pub(crate) fn header_on_view(
    query: &Query,
    view: &ChainView,
    height: u32,
) -> Result<Option<(Fk, rbitcoin_store::HeaderRecord)>, QueryError> {
    if height > view.height.0 {
        return Ok(None);
    }
    if view.still_live(query)? {
        return query.header_at_height(Height(height));
    }
    let mut fk = view.header_fk;
    let mut rec = query.store().get_header(fk)?;
    let mut at = view.height.0;
    while at > height {
        if rec.prev_fk.is_null() {
            return Ok(None);
        }
        fk = rec.prev_fk;
        at -= 1;
        if query.store().confirmed.get(Height(at))? == Some(fk) {
            return query.header_at_height(Height(height));
        }
        rec = query.store().get_header(fk)?;
    }
    Ok(Some((fk, rec)))
}

/// Confirmation status as of `view`.
pub fn tx_status_json_in(query: &Query, tx_fk: Fk, view: &ChainView) -> Result<Value, QueryError> {
    let confirmed = query
        .store()
        .is_confirmed_strong_at(tx_fk, Some(view.height.0))?;
    if !confirmed {
        return Ok(json!({ "confirmed": false }));
    }
    let Some(height) = query.store().tx_height_get(tx_fk)? else {
        return Ok(json!({ "confirmed": false }));
    };
    confirmed_status_json_in(query, height, view)
}

/// The `status` of a tx confirmed-strong at `height` on `view`. It depends
/// only on the height, so a caller may reuse it for every tx in that block.
pub fn confirmed_status_json_in(
    query: &Query,
    height: u32,
    view: &ChainView,
) -> Result<Value, QueryError> {
    let mut out = json!({
        "confirmed": true,
        "block_height": height,
    });
    if let Some((_, rec)) = header_on_view(query, view, height)? {
        out["block_hash"] = Value::String(block_hash_hex(&rec.hash));
        out["block_time"] = json!(rec.timestamp);
    }
    Ok(out)
}

/// One `/utxo` row's status. Fields in key order, so the body is the
/// one a `serde_json::Value` (sorted keys) encodes.
#[derive(Serialize)]
struct UtxoStatus<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    block_hash: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    block_height: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    block_time: Option<u32>,
    confirmed: bool,
}

/// One `/utxo` row, fields in key order as [`UtxoStatus`]'s.
#[derive(Serialize)]
struct UtxoRow<'a> {
    status: UtxoStatus<'a>,
    txid: String,
    value: i64,
    vout: u32,
}

/// An Esplora `/utxo` array that serializes straight from the listing and
/// the status of each create height, one row at a time. A confirmed row
/// has `block_height` and, when that height has a header, `block_hash` and
/// `block_time`; a mempool row (`create_tx_fk` null) is `{ confirmed:
/// false }`. It owns both, so a large body can be encoded on another
/// thread.
#[doc(hidden)]
pub struct UtxoListBody {
    list: Vec<ScriptHashUtxo>,
    by_h: HashMap<u32, (String, u32)>,
}

impl Serialize for UtxoListBody {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = s.serialize_seq(Some(self.list.len()))?;
        for u in &self.list {
            let status = if u.create_tx_fk.is_null() {
                UtxoStatus {
                    block_hash: None,
                    block_height: None,
                    block_time: None,
                    confirmed: false,
                }
            } else {
                let height = u32::try_from(u.height).unwrap_or(0);
                let at = self.by_h.get(&height);
                UtxoStatus {
                    block_hash: at.map(|(h, _)| h.as_str()),
                    block_height: Some(height),
                    block_time: at.map(|(_, t)| *t),
                    confirmed: true,
                }
            };
            seq.serialize_element(&UtxoRow {
                status,
                txid: block_hash_hex(&u.tx_hash),
                value: u.value,
                vout: u.tx_pos,
            })?;
        }
        seq.end()
    }
}

/// Unique create-height → `(block_hash, block_time)` for Esplora `/utxo` status.
pub fn utxo_status_by_height(
    query: &Query,
    heights: impl IntoIterator<Item = u32>,
) -> Result<HashMap<u32, (String, u32)>, QueryError> {
    utxo_status_by_height_with(heights, |h| {
        Ok(query
            .header_at_height(Height(h))?
            .map(|(_fk, rec)| (block_hash_hex(&rec.hash), rec.timestamp)))
    })
}

/// [`utxo_status_by_height`] with the header of a height read by `lookup`.
#[doc(hidden)]
pub fn utxo_status_by_height_with(
    heights: impl IntoIterator<Item = u32>,
    mut lookup: impl FnMut(u32) -> Result<Option<(String, u32)>, QueryError>,
) -> Result<HashMap<u32, (String, u32)>, QueryError> {
    let mut map = HashMap::new();
    for h in heights {
        if map.contains_key(&h) {
            continue;
        }
        if let Some(status) = lookup(h)? {
            map.insert(h, status);
        }
    }
    Ok(map)
}

/// The most bytes a `/utxo` reply of `rows` rows holds at once, from the
/// read of its list to the end of its encode: a kept set's read
/// ([`rbitcoin_query::sh_unspent::sh_unspent_read_bytes_bound`]), which
/// ends with the list, or the list ([`utxo_list_bytes_bound`]), the
/// height map ([`utxo_height_map_bound`]) and the body
/// ([`utxo_body_len_bound`]).
pub fn utxo_hold_bound(rows: usize) -> usize {
    let reply = utxo_list_bytes_bound(rows)
        .saturating_add(utxo_height_map_bound(rows))
        .saturating_add(utxo_body_len_bound(rows));
    reply.max(rbitcoin_query::sh_unspent::sh_unspent_read_bytes_bound(
        rows,
    ))
}

/// The most bytes a list of `rows` [`ScriptHashUtxo`] holds while it is
/// read and sorted: three rows per row, and at least four rows. A list
/// pushed one row at a time starts at four rows of capacity (std's
/// smallest non-empty `Vec` of rows up to 1 KiB), has at most twice its
/// length in capacity above that, and holds its old buffer beside the new
/// one while it grows (at most three times its length); the stable sort's
/// scratch is at most its length beside a capacity of at most twice it.
pub fn utxo_list_bytes_bound(rows: usize) -> usize {
    const MIN_NON_ZERO_CAP: usize = 4;
    if rows == 0 {
        return 0;
    }
    rows.max(MIN_NON_ZERO_CAP)
        .saturating_mul(3 * std::mem::size_of::<ScriptHashUtxo>())
}

/// The most bytes a [`utxo_status_by_height`] map of at most `rows`
/// heights holds. hashbrown keeps a power-of-two number of buckets, at
/// least 4 and at least 8/7 of the entries, each an entry and a control
/// byte, plus one group of trailing control bytes (at most 16 wide), and
/// holds the old table beside the new one, half its size, while it grows.
/// Each entry owns a block-hash string of 64 hex digits.
pub fn utxo_height_map_bound(rows: usize) -> usize {
    if rows == 0 {
        return 0;
    }
    const GROUP_WIDTH: usize = 16;
    const HASH_HEX: usize = 2 * 32;
    let entry = std::mem::size_of::<(u32, (String, u32))>();
    let buckets = rows
        .saturating_mul(8)
        .div_ceil(7)
        .max(4)
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX);
    let table = buckets
        .saturating_mul(entry + 1)
        .saturating_add(GROUP_WIDTH);
    table
        .saturating_add(table / 2 + GROUP_WIDTH)
        .saturating_add(rows.saturating_mul(HASH_HEX))
}

/// The Esplora `/utxo` array of `list` ([`UtxoListBody`]), with the
/// block hash and time of each create height read once.
pub fn utxo_list_body(
    query: &Query,
    list: Vec<ScriptHashUtxo>,
) -> Result<UtxoListBody, QueryError> {
    let by_h = utxo_status_by_height(
        query,
        list.iter()
            .filter(|u| !u.create_tx_fk.is_null())
            .filter_map(|u| u32::try_from(u.height).ok()),
    )?;
    Ok(UtxoListBody { list, by_h })
}

impl UtxoListBody {
    /// The body of `list` with the block hash and time of each create
    /// height in `by_h`.
    #[doc(hidden)]
    pub fn from_parts(list: Vec<ScriptHashUtxo>, by_h: HashMap<u32, (String, u32)>) -> Self {
        Self { list, by_h }
    }

    /// The most bytes this body encodes to: [`utxo_body_len_bound`] of its
    /// rows.
    pub fn len_bound(&self) -> usize {
        utxo_body_len_bound(self.list.len())
    }
}

/// The most bytes a `/utxo` body of `rows` rows encodes to: the brackets,
/// and per row the longest row and its comma. The longest row is a row
/// with every field at its longest (a 64-digit block hash and txid, the
/// largest height, time and vout, the most negative value, `false`),
/// encoded once.
pub fn utxo_body_len_bound(rows: usize) -> usize {
    static ROW: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let row = *ROW.get_or_init(|| {
        let hex = "f".repeat(64);
        let longest = UtxoRow {
            status: UtxoStatus {
                block_hash: Some(&hex),
                block_height: Some(u32::MAX),
                block_time: Some(u32::MAX),
                confirmed: false,
            },
            txid: hex.clone(),
            value: i64::MIN,
            vout: u32::MAX,
        };
        serde_json::to_vec(&longest).map_or(usize::MAX, |v| v.len())
    });
    rows.saturating_mul(row.saturating_add(1)).saturating_add(2)
}

/// Confirmed history rows → Esplora tx JSON using join fks (no `tx.head`).
pub fn history_items_to_tx_json(
    query: &Query,
    items: &[ScriptHashHistoryItem],
    network: Network,
    view: &ChainView,
) -> Result<Vec<Value>, QueryError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if item.tx_fk.is_null() {
            continue;
        }
        out.push(build_tx_json(query, item.tx_fk, network, Some(view))?);
    }
    Ok(out)
}

fn status_for(query: &Query, tx_fk: Fk, view: Option<&ChainView>) -> Result<Value, QueryError> {
    match view {
        Some(view) => tx_status_json_in(query, tx_fk, view),
        None => tx_status_json(query, tx_fk),
    }
}

/// Full `GET /tx/:txid` body (Esplora API.md transaction format).
///
/// `view` is the status pin. `None` uses the live tip. The wire body is the
/// same either way, including a pruned partial.
pub fn build_tx_json(
    query: &Query,
    tx_fk: Fk,
    network: Network,
    view: Option<&ChainView>,
) -> Result<Value, QueryError> {
    let (wire, stored_txid, parents) = match query.reconstruct_tx_with_inputs(tx_fk) {
        Ok(v) => v,
        Err(rbitcoin_store::StoreError::Pruned { .. }) => {
            return build_tx_json_pruned(query, tx_fk, network, view);
        }
        Err(e) => return Err(e),
    };
    let status = status_for(query, tx_fk, view)?;
    tx_json_from_wire(
        query,
        &wire,
        network,
        status,
        &parents,
        stored_txid,
        None,
        None,
    )
}

/// Parent txid and vout from `input.body`, and `prevout` (`null` for a
/// coinbase or an output the store does not hold). No scriptSig, witness,
/// or sequence.
#[doc(hidden)]
pub fn pruned_vin(
    query: &Query,
    tx_fk: Fk,
    network: Network,
) -> Result<Option<Vec<Value>>, QueryError> {
    let Some(edges) = query.store().input_edges(tx_fk)? else {
        return Ok(None);
    };
    let mut vin = Vec::with_capacity(edges.len());
    for edge in edges {
        if edge.parent.is_null() {
            vin.push(json!({
                "txid": "0".repeat(64),
                "vout": 0xFFFFFFFFu32,
                "is_coinbase": true,
                "prevout": Value::Null,
            }));
            continue;
        }
        let parent_txid = query.store().txs.body_txid(edge.parent)?;
        let mut obj = json!({
            "txid": block_hash_hex(&parent_txid),
            "vout": edge.vout,
            "is_coinbase": false,
            "prevout": Value::Null,
        });
        if let Ok((_meta, outs)) = query.store().get_tx_meta_and_outputs(edge.parent) {
            if let Some(o) = outs.get(edge.vout as usize) {
                obj["prevout"] = vout_fields(&o.script, o.value, network);
            }
        }
        vin.push(obj);
    }
    Ok(Some(vin))
}

#[doc(hidden)]
pub fn build_tx_json_pruned(
    query: &Query,
    tx_fk: Fk,
    network: Network,
    view: Option<&ChainView>,
) -> Result<Value, QueryError> {
    let (tx, outs) = query.store().get_tx_meta_and_outputs(tx_fk)?;
    let txid = tx.txid;
    let status = status_for(query, tx_fk, view)?;
    let vout: Vec<Value> = outs
        .iter()
        .map(|o| vout_fields(&o.script, o.value, network))
        .collect();
    let mut obj = json!({
        "txid": block_hash_hex(&txid),
        "version": tx.version as u32,
        "locktime": tx.locktime,
        "vout": vout,
        "status": status,
        "pruned": true,
    });
    if let Some(vin) = pruned_vin(query, tx_fk, network)? {
        obj["vin"] = json!(vin);
    }
    if let Some(row) = query.txstat_row(tx_fk)? {
        if row.base != 0 || row.wit_extra != 0 {
            obj["fee"] = json!(row.fee_sat);
            obj["size"] = json!(row.size());
            obj["weight"] = json!(row.weight());
        }
    }
    Ok(obj)
}

/// Esplora tx JSON from a mempool wire body (not in Class A).
pub fn build_tx_json_from_tx(
    query: &Query,
    tx: &Transaction,
    network: Network,
    fee: Option<i64>,
    mempool: Option<&MempoolHub>,
) -> Result<Value, QueryError> {
    build_tx_json_from_tx_with_status(
        query,
        tx,
        network,
        json!({ "confirmed": false }),
        fee,
        mempool,
    )
}

/// Wire tx JSON with a caller-supplied `status` (archived reconstruct).
pub fn build_tx_json_from_tx_with_status(
    query: &Query,
    tx: &Transaction,
    network: Network,
    status: Value,
    fee: Option<i64>,
    mempool: Option<&MempoolHub>,
) -> Result<Value, QueryError> {
    tx_json_from_wire(
        query,
        tx,
        network,
        status,
        &[],
        tx.compute_txid().to_byte_array(),
        fee,
        mempool,
    )
}

#[allow(clippy::too_many_arguments)] // call-site args stay unbundled
#[doc(hidden)]
pub fn tx_json_from_wire(
    query: &Query,
    wire: &Transaction,
    network: Network,
    status: Value,
    stored_inputs: &[InputParent],
    txid_bytes: [u8; 32],
    fee_override: Option<i64>,
    mempool: Option<&MempoolHub>,
) -> Result<Value, QueryError> {
    let mut vin = Vec::with_capacity(wire.input.len());
    let mut fee_in: Option<i64> = Some(0);
    let mut prev_spks: Vec<Vec<u8>> = Vec::with_capacity(wire.input.len());
    let mut prevouts = prevouts_json(query, stored_inputs, wire, network, mempool)?;
    for (i, tin) in wire.input.iter().enumerate() {
        let is_coinbase = tin.previous_output.is_null();
        let mut vin_obj = json!({
            "txid": if is_coinbase {
                "0".repeat(64)
            } else {
                format!("{}", tin.previous_output.txid)
            },
            "vout": if is_coinbase { 0xFFFFFFFFu32 } else { tin.previous_output.vout },
            "is_coinbase": is_coinbase,
            "sequence": tin.sequence.to_consensus_u32(),
            // electrs `TxInValue.prevout` is an `Option` serialized as
            // `null` for a coinbase or an unknown parent, never left out.
            "prevout": Value::Null,
        });

        let ss = tin.script_sig.as_bytes();
        let ss_f = esplora_script_fields(ss, network);
        vin_obj["scriptsig"] = Value::String(ss_f.hex);
        vin_obj["scriptsig_asm"] = Value::String(ss_f.asm);

        let wit_raw: Vec<Vec<u8>> = tin.witness.iter().map(|w| w.to_vec()).collect();
        if !wit_raw.is_empty() {
            let wit: Vec<String> = wit_raw
                .iter()
                .map(rbitcoin_primitives::hex_encode)
                .collect();
            vin_obj["witness"] = json!(wit);
        }

        if is_coinbase {
            prev_spks.push(Vec::new());
        } else if let Some((prev, sats, spk)) = prevouts.get_mut(i).and_then(Option::take) {
            match i64::try_from(sats) {
                Ok(v) => {
                    if let Some(acc) = fee_in.as_mut() {
                        *acc = acc.saturating_add(v);
                    }
                }
                Err(_) => fee_in = None,
            }
            prev_spks.push(spk);
            if let Some(spk) = prev_spks.last() {
                attach_inner_scripts(&mut vin_obj, spk, ss, &wit_raw);
            }
            vin_obj["prevout"] = prev;
        } else {
            fee_in = None;
            prev_spks.push(Vec::new());
        }

        vin.push(vin_obj);
    }

    let mut vout = Vec::with_capacity(wire.output.len());
    let mut out_sum: i64 = 0;
    for tout in &wire.output {
        let val = tout.value.to_sat() as i64;
        out_sum = out_sum.saturating_add(val);
        let spk_f = esplora_script_fields(tout.script_pubkey.as_bytes(), network);
        let mut o = json!({
            "scriptpubkey": spk_f.hex,
            "scriptpubkey_asm": spk_f.asm,
            "scriptpubkey_type": spk_f.script_type,
            "value": val,
        });
        if let Some(addr) = spk_f.address {
            o["scriptpubkey_address"] = Value::String(addr);
        }
        vout.push(o);
    }

    let mut obj = json!({
        "txid": block_hash_hex(&txid_bytes),
        "version": wire.version.0 as u32,
        "locktime": wire.lock_time.to_consensus_u32(),
        "size": wire.total_size(),
        "weight": wire.weight().to_wu(),
        "vin": vin,
        "vout": vout,
        "status": status,
    });
    let spk_refs: Vec<&[u8]> = prev_spks.iter().map(|s| s.as_slice()).collect();
    obj["sigops"] = json!(rbitcoin_consensus::tx_sigop_cost(
        wire, &spk_refs, true, true
    ));

    if let Some(fee) = fee_override {
        obj["fee"] = json!(fee);
    } else if let Some(ins) = fee_in {
        if wire.is_coinbase() {
            obj["fee"] = json!(0);
        } else {
            obj["fee"] = json!(ins.saturating_sub(out_sum));
        }
    }

    Ok(obj)
}

#[doc(hidden)]
pub fn prevout_json(
    query: &Query,
    stored_inputs: &[InputParent],
    idx: usize,
    tin: &bitcoin::TxIn,
    network: Network,
    mempool: Option<&MempoolHub>,
) -> Result<Option<(Value, u64, Vec<u8>)>, QueryError> {
    if let Some(inp) = stored_inputs.get(idx) {
        if !inp.create_fk().is_null() {
            if let Ok(out) = query.tx_output_at_fk(inp.create_fk(), inp.prev_index()) {
                return Ok(Some(prevout_value(out.script, out.value, network)));
            }
        }
    }
    let prev_txid = tin.previous_output.txid.to_byte_array();
    if let Some(pfk) = query.tx_fk_by_txid(&prev_txid)? {
        if let Ok(out) = query.tx_output_at_fk(pfk, tin.previous_output.vout) {
            return Ok(Some(prevout_value(out.script, out.value, network)));
        }
    }
    if let Some(prev) = mempool.and_then(|m| m.get_tx(&tin.previous_output.txid)) {
        if let Some(o) = prev.output.get(tin.previous_output.vout as usize) {
            return Ok(Some(prevout_value(
                o.script_pubkey.as_bytes().to_vec(),
                o.value.to_sat(),
                network,
            )));
        }
    }
    Ok(None)
}

/// One input's prevout: its JSON, its value in sats and its script.
pub type PrevoutJson = (Value, u64, Vec<u8>);

/// [`prevout_json`] for every input of `wire`, in input order (`None` for a
/// coinbase input). Each parent body is read once for all the vouts the
/// inputs spend of it: by its stored create fk first, then by txid for an
/// input the stored fk does not answer. The lookups and their fallbacks are
/// those of [`prevout_json`], input by input, so the results are the same.
/// A `tx_fk_by_txid` error ends the call, as it ends [`prevout_json`].
#[doc(hidden)]
pub fn prevouts_json(
    query: &Query,
    stored_inputs: &[InputParent],
    wire: &Transaction,
    network: Network,
    mempool: Option<&MempoolHub>,
) -> Result<Vec<Option<PrevoutJson>>, QueryError> {
    let mut outs = ParentOutputs::default();
    let stored = |i: usize| {
        stored_inputs
            .get(i)
            .filter(|inp| !inp.create_fk().is_null())
            .map(|inp| (inp.create_fk(), inp.prev_index()))
    };
    let spends = |tin: &&bitcoin::TxIn| !tin.previous_output.is_null();
    let mut by_fk = VoutsByParent::default();
    for (i, _) in wire.input.iter().enumerate().filter(|(_, t)| spends(t)) {
        if let Some((fk, vout)) = stored(i) {
            by_fk.push(fk, vout);
        }
    }
    for (fk, vouts) in &by_fk.parents {
        outs.read(query, *fk, vouts);
    }
    // Inputs the stored fk does not answer: parent by txid, in input order.
    let mut parent_fk: HashMap<Txid, Option<Fk>> = HashMap::new();
    let mut by_txid: Vec<(usize, Option<Fk>)> = Vec::new();
    let mut by_pfk = VoutsByParent::default();
    for (i, tin) in wire.input.iter().enumerate().filter(|(_, t)| spends(t)) {
        if stored(i).is_some_and(|(fk, vout)| outs.get(fk, vout).is_some()) {
            continue;
        }
        let prev = tin.previous_output;
        let pfk = match parent_fk.get(&prev.txid) {
            Some(pfk) => *pfk,
            None => {
                let pfk = query.tx_fk_by_txid(&prev.txid.to_byte_array())?;
                parent_fk.insert(prev.txid, pfk);
                pfk
            }
        };
        if let Some(pfk) = pfk {
            by_pfk.push(pfk, prev.vout);
        }
        by_txid.push((i, pfk));
    }
    for (fk, vouts) in &by_pfk.parents {
        outs.read(query, *fk, vouts);
    }
    let mut out: Vec<Option<PrevoutJson>> = vec![None; wire.input.len()];
    for (i, _) in wire.input.iter().enumerate().filter(|(_, t)| spends(t)) {
        if let Some(rec) = stored(i).and_then(|(fk, vout)| outs.get(fk, vout)) {
            out[i] = Some(prevout_value(rec.script.clone(), rec.value, network));
        }
    }
    for (i, pfk) in by_txid {
        let prev = wire.input[i].previous_output;
        if let Some(rec) = pfk.and_then(|pfk| outs.get(pfk, prev.vout)) {
            out[i] = Some(prevout_value(rec.script.clone(), rec.value, network));
        } else if let Some(tx) = mempool.and_then(|m| m.get_tx(&prev.txid)) {
            if let Some(o) = tx.output.get(prev.vout as usize) {
                out[i] = Some(prevout_value(
                    o.script_pubkey.as_bytes().to_vec(),
                    o.value.to_sat(),
                    network,
                ));
            }
        }
    }
    Ok(out)
}

/// The vouts spent of each parent, parents in first-spent order.
#[derive(Default)]
struct VoutsByParent {
    parents: Vec<(Fk, Vec<u32>)>,
    at: HashMap<Fk, usize>,
}

impl VoutsByParent {
    fn push(&mut self, fk: Fk, vout: u32) {
        let next = self.parents.len();
        let i = *self.at.entry(fk).or_insert(next);
        if i == next {
            self.parents.push((fk, Vec::new()));
        }
        self.parents[i].1.push(vout);
    }
}

/// Parent outputs read for one tx, by create fk and vout: `None` where
/// [`Query::tx_output_at_fk`] would not answer `Ok`. One body read per fk.
/// Whether a read fails does not depend on the vouts asked: it walks every
/// output through the end of the row, decoding the asked ones and skipping
/// the others by the same length rules. So a failed read leaves every vout
/// of that fk unanswered, as a read of each vout alone would.
#[derive(Default)]
struct ParentOutputs {
    read: HashMap<(Fk, u32), Option<rbitcoin_store::OutputRecord>>,
}

impl ParentOutputs {
    fn read(&mut self, query: &Query, fk: Fk, vouts: &[u32]) {
        let mut need: Vec<u32> = vouts
            .iter()
            .copied()
            .filter(|v| !self.read.contains_key(&(fk, *v)))
            .collect();
        need.sort_unstable();
        need.dedup();
        if need.is_empty() {
            return;
        }
        for v in &need {
            self.read.insert((fk, *v), None);
        }
        if let Ok(recs) = query.tx_outputs_at_fk(fk, &need) {
            for (v, rec) in recs {
                self.read.insert((fk, v), Some(rec));
            }
        }
    }

    fn get(&self, fk: Fk, vout: u32) -> Option<&rbitcoin_store::OutputRecord> {
        self.read.get(&(fk, vout)).and_then(Option::as_ref)
    }
}

fn prevout_value(script: Vec<u8>, value: u64, network: Network) -> (Value, u64, Vec<u8>) {
    let json = vout_fields(&script, value, network);
    (json, value, script)
}

#[doc(hidden)]
pub fn vout_fields(script: &[u8], value: u64, network: Network) -> Value {
    let f = esplora_script_fields(script, network);
    let mut o = json!({
        "scriptpubkey": f.hex,
        "scriptpubkey_asm": f.asm,
        "scriptpubkey_type": f.script_type,
        "value": value,
    });
    if let Some(addr) = f.address {
        o["scriptpubkey_address"] = Value::String(addr);
    }
    o
}

#[doc(hidden)]
pub fn block_hash_hex(hash: &[u8; 32]) -> String {
    rbitcoin_primitives::display_hash_hex(*(hash))
}

/// electrs `get_innerscripts`: redeem only for P2SH; witness script only for
/// P2WSH (or a P2SH redeem that is P2WSH); Taproot leaf is the second-to-last
/// witness item after a trailing annex (`0x50`). Unknown prevout emits neither.
#[doc(hidden)]
pub fn attach_inner_scripts(
    vin_obj: &mut Value,
    spk: &[u8],
    script_sig: &[u8],
    witness: &[Vec<u8>],
) {
    let prev = bitcoin::Script::from_bytes(spk);
    let redeem = if prev.is_p2sh() {
        last_push_data(script_sig)
    } else {
        None
    };
    if let Some(bytes) = redeem {
        if let Some(asm) = script_asm(bytes) {
            vin_obj["inner_redeemscript_asm"] = Value::String(asm);
        }
    }
    let nested = redeem
        .map(bitcoin::Script::from_bytes)
        .filter(|s| s.is_witness_program());
    let program = nested.unwrap_or(prev);
    let leaf = if program.is_p2wsh() {
        witness.last().map(Vec::as_slice)
    } else if program.is_p2tr() {
        tapscript_leaf(witness)
    } else {
        None
    };
    if let Some(bytes) = leaf {
        if let Some(asm) = script_asm(bytes) {
            vin_obj["inner_witnessscript_asm"] = Value::String(asm);
        }
    }
}

#[doc(hidden)]
pub fn script_asm(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() || bytes.len() > 10_000 {
        return None;
    }
    Some(bitcoin::Script::from_bytes(bytes).to_asm_string())
}

/// BIP341: a last witness item starting with `0x50` is the annex. The leaf
/// script is then the item before the control block.
#[doc(hidden)]
pub fn tapscript_leaf(witness: &[Vec<u8>]) -> Option<&[u8]> {
    let mut n = witness.len();
    if n == 0 {
        return None;
    }
    if witness[n - 1].first() == Some(&rbitcoin_primitives::OP_RESERVED) {
        n -= 1;
    }
    if n < 2 {
        return None;
    }
    Some(witness[n - 2].as_slice())
}

#[doc(hidden)]
pub fn last_push_data(script: &[u8]) -> Option<&[u8]> {
    let mut i = 0;
    let mut last: Option<&[u8]> = None;
    while i < script.len() {
        let op = script[i];
        i += 1;
        if op <= rbitcoin_primitives::OP_PUSHBYTES_75 {
            let n = op as usize;
            if i + n > script.len() {
                break;
            }
            last = Some(&script[i..i + n]);
            i += n;
        } else if op == rbitcoin_primitives::OP_PUSHDATA1 {
            if i >= script.len() {
                break;
            }
            let n = script[i] as usize;
            i += 1;
            if i + n > script.len() {
                break;
            }
            last = Some(&script[i..i + n]);
            i += n;
        } else if op == rbitcoin_primitives::OP_PUSHDATA2 {
            if i + 2 > script.len() {
                break;
            }
            let n = u16::from_le_bytes([script[i], script[i + 1]]) as usize;
            i += 2;
            if i + n > script.len() {
                break;
            }
            last = Some(&script[i..i + n]);
            i += n;
        } else {
            last = None;
        }
    }
    last
}
