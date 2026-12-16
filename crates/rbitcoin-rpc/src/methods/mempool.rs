use super::*;
use bitcoin::consensus::encode::serialize_hex;
use bitcoin::hashes::Hash;
use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, Txid};
use rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB;
use rbitcoin_net::{
    package_has_conflicts, submit_tx_version_nonstandard, MempoolHub, TestAcceptRow,
    TestAcceptVerdict,
};
use rbitcoin_primitives::Fk;
use rbitcoin_primitives::Height;
use serde_json::{json, Value};

#[doc(hidden)]
pub fn mempool_info_limits(ctx: &RpcContext) -> (u32, u64) {
    ctx.mempool
        .as_ref()
        .map(|mp| mp.cluster_limits())
        .unwrap_or_else(MempoolHub::default_cluster_limits)
}

#[doc(hidden)]
pub fn relay_fee_json() -> Value {
    sat_btc_json(rbitcoin_consensus::policy::MIN_RELAY_FEE_RATE_SAT_PER_KVB as i64)
}

pub fn getmempoolinfo(ctx: &RpcContext) -> Result<Value, Value> {
    let (limit_count, limit_vsize) = mempool_info_limits(ctx);
    let Some(mp) = ctx.mempool.as_ref() else {
        return Ok(json!({
            "loaded": true,
            "size": 0,
            "bytes": 0,
            "usage": 0,
            "total_fee": sat_btc_json(0),
            "maxmempool": 0,
            "mempoolminfee": relay_fee_json(),
            "minrelaytxfee": relay_fee_json(),
            "incrementalrelayfee": relay_fee_json(),
            "unbroadcastcount": 0,
            "fullrbf": true,
            "maxdatacarriersize": rbitcoin_consensus::policy::MAX_DATACARRIER_REPORTED_BYTES,
            "limitclustercount": limit_count,
            "limitclustersize": limit_vsize,
            "permitbaremultisig": true,
            "optimal": true,
            "orphanage": { "size": 0, "bytes": 0 },
        }));
    };
    let (size, bytes, total_fee) = mp.live_adjusted_totals();
    let (orphan_size, orphan_wu) = mp.orphan_stats();
    Ok(json!({
        "loaded": true,
        "size": size,
        "bytes": bytes,
        "usage": bytes,
        "total_fee": sat_btc_json(total_fee as i64),
        // Core's field is the virtual-size byte cap, same unit as `bytes`.
        // The hub budget stays weight; the metric reports that weight.
        "maxmempool": mp.max_weight() / 4,
        "mempoolminfee": sat_btc_json(mp.mempool_min_fee_sat_kvb() as i64),
        "minrelaytxfee": sat_btc_json(mp.min_relay_sat_kvb() as i64),
        "incrementalrelayfee": relay_fee_json(),
        "relay_enabled": mp.relay_enabled(),
        "unbroadcastcount": mp.unbroadcast_count(),
        "fullrbf": true,
        "maxdatacarriersize": rbitcoin_consensus::policy::MAX_DATACARRIER_REPORTED_BYTES,
        "limitclustercount": limit_count,
        "limitclustersize": limit_vsize,
        "permitbaremultisig": true,
        "optimal": true,
        "orphanage": {
            "size": orphan_size,
            "bytes": orphan_wu / 4,
        },
    }))
}

#[doc(hidden)]
pub fn accept_fees_parts(base_sat: u64, eff_sat: u64, weight: u64, includes: &[String]) -> Value {
    let sat_kvb = rbitcoin_consensus::policy::fee_rate_sat_per_kvb(eff_sat, weight);
    let rate_sat = i64::try_from(sat_kvb).unwrap_or(i64::MAX);
    json!({
        "base": sat_btc_json(base_sat as i64),
        "effective-feerate": sat_btc_json(rate_sat),
        "effective-includes": includes,
    })
}

/// Own modified feerate, or the package remainder when `fee_with` is set.
#[doc(hidden)]
pub fn submit_fees_json(
    mp: &MempoolHub,
    txid: &Txid,
    base_fee: u64,
    weight: u64,
    wtxid: &str,
    fee_with: Option<&[Txid]>,
) -> Value {
    if let Some(ids) = fee_with.filter(|ids| ids.len() >= 2) {
        let mut eff = 0i128;
        let mut vsize_sum = 0u64;
        let mut inc = Vec::with_capacity(ids.len());
        for id in ids {
            let base = mp.get_live_meta(id).map(|(fee, _)| fee).unwrap_or(0);
            let delta = mp.fee_delta(id);
            eff = eff
                .saturating_add(i128::from(base))
                .saturating_add(i128::from(delta));
            let w = mp.get_live_adjusted_weight(id).unwrap_or(0);
            vsize_sum = vsize_sum.saturating_add(rbitcoin_consensus::policy::vbytes_ceil(w));
            let Some(wt) = mp.wtxid_of(id) else {
                inc.clear();
                break;
            };
            inc.push(hash_hex_display(&wt.to_byte_array()));
        }
        if inc.len() == ids.len() {
            if vsize_sum > 0 {
                return accept_fees_parts(
                    base_fee,
                    eff.clamp(0, i128::from(u64::MAX)) as u64,
                    vsize_sum.saturating_mul(4),
                    &inc,
                );
            }
        }
    }
    let modified = rbitcoin_consensus::policy::modified_fee_sat(base_fee, mp.fee_delta(txid));
    accept_fees_parts(base_fee, modified, weight, &[wtxid.to_string()])
}

/// Exact 8-decimal BTC JSON number (Core `ValueFromAmount`): every BTC
/// amount and BTC/kvB rate the RPC prints. An f64 prints `1e-6` or `50.0`.
pub fn sat_btc_json(sat: i64) -> Value {
    let sign = if sat < 0 { "-" } else { "" };
    let abs = sat.unsigned_abs();
    let s = format!("{sign}{}.{:08}", abs / 100_000_000, abs % 100_000_000);
    Value::Number(s.parse().expect("sat/BTC decimal"))
}

/// Shared getrawmempool-verbose / getmempoolentry graph + unbroadcast fields.
pub fn mempool_graph_json(mp: &MempoolHub, txid: &Txid, fee: u64, weight: u64) -> Value {
    // Core `vsize` is sigop-adjusted; `weight` stays raw.
    let adj = mp.get_live_adjusted_weight(txid).unwrap_or(weight);
    let vsize = rbitcoin_consensus::policy::vbytes_ceil(adj);
    let delta = mp.fee_delta(txid);
    let modified = (fee as i64).saturating_add(delta);
    let (ac, asz, afee, dc, dsz, dfee, a_mod, d_mod, chunk_fee, chunk_w) =
        match mp.graph_fees_modified(txid) {
            Some((s, am, dm, cf, cw)) => (
                s.ancestorcount,
                s.ancestorsize,
                s.ancestorfees,
                s.descendantcount,
                s.descendantsize,
                s.descendantfees,
                am,
                dm,
                cf,
                cw,
            ),
            None => (
                1, vsize, fee, 1, vsize, fee, modified, modified, modified, adj,
            ),
        };
    let (depends, spentby) = match mp.depends_spentby(txid) {
        Some((d, s)) => (
            d.into_iter()
                .map(|t| hash_hex_display(&t.to_byte_array()))
                .collect::<Vec<_>>(),
            s.into_iter()
                .map(|t| hash_hex_display(&t.to_byte_array()))
                .collect::<Vec<_>>(),
        ),
        None => (Vec::new(), Vec::new()),
    };
    let wtxid = mp
        .wtxid_of(txid)
        .map(|w| hash_hex_display(&w.to_byte_array()))
        .unwrap_or_default();
    json!({
        "vsize": vsize,
        "vsize_adjusted": vsize,
        "vsize_bip141": rbitcoin_consensus::policy::vbytes_ceil(weight),
        "weight": weight,
        "wtxid": wtxid,
        "fee": sat_btc_json(fee as i64),
        // Top-level `modifiedfee` stays the base fee (same pattern as
        // ancestorfees/descendantfees). Real modified value is `fees.modified`.
        "modifiedfee": sat_btc_json(fee as i64),
        "time": mp.accept_time_txid(txid).unwrap_or(0),
        "height": mp.accept_height_txid(txid).unwrap_or(0),
        "descendantcount": dc,
        "descendantsize": dsz,
        "descendantfees": dfee,
        "ancestorcount": ac,
        "ancestorsize": asz,
        "ancestorfees": afee,
        "chunkweight": chunk_w,
        "unbroadcast": mp.is_unbroadcast(txid),
        "bip125-replaceable": mp.signals_bip125(txid),
        "depends": depends,
        "spentby": spentby,
        "fees": {
            "base": sat_btc_json(fee as i64),
            "modified": sat_btc_json(modified),
            "ancestor": sat_btc_json(a_mod),
            "descendant": sat_btc_json(d_mod),
            "chunk": sat_btc_json(chunk_fee),
        },
    })
}

pub(crate) fn getrawmempool(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    let listing = ctx.pool_listing();
    // Core lists this during catch-up. A nonempty catch-up pool may still
    // hold confirmed transactions, so that case stays refused. `-blocksonly`
    // lists what RPC admitted.
    let stale_catch_up = matches!(listing, PoolListing::Downloading) && !catch_up_pool_empty(ctx);
    if stale_catch_up {
        return Err(pool_listing_unavailable(listing));
    }
    params.reject_unknown(&["verbose", "mempool_sequence"])?;
    let verbose = params.opt_bool(0, "verbose")?.unwrap_or(false);
    let want_seq = params.opt_bool(1, "mempool_sequence")?.unwrap_or(false);
    if verbose && want_seq {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            "Verbose results cannot contain mempool sequence number.",
        ));
    }
    let Some(mp) = ctx.mempool.as_ref() else {
        return Ok(if verbose { json!({}) } else { json!([]) });
    };
    if !verbose {
        let (live, sequence) = mp.live_txids_and_sequence();
        let mut ids: Vec<String> = live
            .iter()
            .map(|t| hash_hex_display(&t.to_byte_array()))
            .collect();
        ids.sort();
        if want_seq {
            return Ok(json!({
                "txids": ids,
                "mempool_sequence": sequence,
            }));
        }
        return Ok(json!(ids));
    }
    let mut map = serde_json::Map::new();
    for (txid, fee, weight) in mp.list_live_meta() {
        map.insert(
            hash_hex_display(&txid.to_byte_array()),
            mempool_graph_json(mp, &txid, fee, weight),
        );
    }
    Ok(Value::Object(map))
}

pub fn getmempoolentry(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid"])?;
    let hex = params.req_str(0, "txid")?;
    let want = parse_hash32_display(hex)?;
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    let tid = Txid::from_byte_array(want);
    if let Some((fee, weight)) = mp.get_live_meta(&tid) {
        return Ok(mempool_graph_json(mp, &tid, fee, weight));
    }
    Err(rpc_error(
        ERR_INVALID_ADDRESS_OR_KEY,
        "Transaction not in mempool",
    ))
}

const RAW_TX_NOT_FOUND: &str =
    "No such mempool or blockchain transaction. Use gettransaction for wallet transactions.";
const RAW_TX_NOT_IN_BLOCK: &str =
    "No such transaction found in the provided block. Use gettransaction for wallet transactions.";
const RAW_TX_PRUNED: &str = "No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions.";
const RAW_TX_BLOCK_UNAVAILABLE: &str = "Block not available";

fn raw_tx_verbosity(params: &RpcParams) -> Result<u32, Value> {
    match params
        .get(1, "verbose")
        .or_else(|| params.get(1, "verbosity"))
    {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Bool(b)) => Ok(u32::from(*b)),
        Some(v) => core_json_int::<i32>(v).map(|n| n.max(0) as u32),
    }
}

/// `None` is "no block filter". A present non-string fails the call.
fn raw_tx_blockhash(params: &RpcParams) -> Result<Option<[u8; 32]>, Value> {
    match params.get(2, "blockhash") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(parse_hash32_display(s)?)),
        Some(_) => Err(rpc_error(
            ERR_TYPE_ERROR,
            "blockhash must be of type string",
        )),
    }
}

struct RawTxBlock {
    header_fk: Fk,
    active: bool,
    height: Option<u32>,
    timestamp: u32,
    hash: [u8; 32],
    fks: Vec<Fk>,
}

fn raw_tx_block(ctx: &RpcContext, hash: [u8; 32]) -> Result<RawTxBlock, Value> {
    let q = ctx.query.as_ref();
    let misc = |e: rbitcoin_query::QueryError| rpc_error(ERR_MISC, e.to_string());
    let missing = || rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "Block hash not found");
    // Membership is this header's tx span. Prune does not remove that span, so
    // a pruned block that does not hold the tx is "not in this block", not
    // "this tx is pruned". The tx body is read only after membership.
    let Some((header_fk, header)) = q.get_header_by_hash(&hash).map_err(misc)? else {
        return Err(missing());
    };
    if header.hash != hash {
        return Err(missing());
    }
    let Some(fks) = q.header_tx_fks(header_fk, Some(&hash)).map_err(misc)? else {
        return Err(missing());
    };
    if fks.is_empty() {
        return Err(missing());
    }
    // height_of_hash is the active chain. Confirm and disconnect do not move
    // together, so the header now at that height may not be this one. Active
    // only when the confirmed slot still points at this header.
    let located = q.height_of_hash(&hash).map_err(misc)?;
    let active = match located {
        Some(height) => q.store().confirmed.get(height).map_err(misc)? == Some(header_fk),
        None => false,
    };
    Ok(RawTxBlock {
        header_fk,
        active,
        height: located.filter(|_| active).map(|h| h.0),
        timestamp: header.timestamp,
        hash,
        fks,
    })
}

fn fk_in_block(ctx: &RpcContext, fks: &[Fk], want: &[u8; 32]) -> Result<Option<Fk>, Value> {
    let misc = |e: rbitcoin_query::QueryError| rpc_error(ERR_MISC, e.to_string());
    if let Some(fk) = ctx.query.tx_fk_by_txid(want).map_err(misc)? {
        if fks.contains(&fk) {
            return Ok(Some(fk));
        }
    }
    for fk in fks {
        if ctx.query.store().txs.body_txid(*fk).map_err(misc)? == *want {
            return Ok(Some(*fk));
        }
    }
    Ok(None)
}

/// Core's message when a block's undo data is expected but does not read.
pub(crate) const UNDO_UNREADABLE: &str =
    "Undo data expected but can't be read. This could be due to disk corruption or a conflict with a pruning event.";

fn undo_unreadable() -> Value {
    rpc_error(ERR_INTERNAL, UNDO_UNREADABLE)
}

/// What a verbosity >= 2 reader takes from undo.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum UndoRead {
    /// `fee` only: each parent output's value, no placement or `prevout`.
    Fee,
    /// `fee` and each input's `prevout`.
    Prevouts,
}

/// Undo for verbosity >= 2: the fee, and with [`UndoRead::Prevouts`] each
/// input's `prevout`. `None` is a coinbase, or a parent the connected fence
/// does not place when no block is given to walk. `block` is the header fk
/// of the block holding `fk`; it places a parent created in that block or an
/// off-chain ancestor of it. Stored edges or outputs that do not read are
/// Core's `-32603`.
pub(crate) fn raw_tx_prevouts(
    ctx: &RpcContext,
    tx: &Transaction,
    fk: Fk,
    block: Option<Fk>,
    read: UndoRead,
) -> Result<Option<(i64, Vec<Value>)>, Value> {
    if tx.is_coinbase() {
        return Ok(None);
    }
    let store = ctx.query.store();
    let (_, edges) = store
        .get_tx_meta_and_prevouts(fk)
        .map_err(|_| undo_unreadable())?;
    if edges.len() != tx.input.len() {
        return Err(undo_unreadable());
    }
    let net = rpc_btc_network(ctx.network);
    let mut in_sum = 0u64;
    let mut rows = Vec::new();
    for (create_fk, vout) in edges {
        if create_fk.is_null() {
            return Err(undo_unreadable());
        }
        let placed = match read {
            UndoRead::Fee => None,
            UndoRead::Prevouts => match prevout_place(ctx, create_fk, block)? {
                Some(p) => Some(p),
                None => return Ok(None),
            },
        };
        let out = ctx
            .query
            .tx_output_at_fk(create_fk, vout)
            .map_err(|_| undo_unreadable())?;
        in_sum = in_sum.checked_add(out.value).ok_or_else(undo_unreadable)?;
        let Some((height, generated)) = placed else {
            continue;
        };
        let value = i64::try_from(out.value).map_err(|_| undo_unreadable())?;
        rows.push(json!({
            "generated": generated,
            "height": height,
            "value": sat_btc_json(value),
            "scriptPubKey": script_pubkey_json(&ScriptBuf::from_bytes(out.script), net),
        }));
    }
    let fee = rbitcoin_net::tx_output_sum_sat(tx)
        .and_then(|out_sum| in_sum.checked_sub(out_sum))
        .and_then(|fee| i64::try_from(fee).ok())
        .ok_or_else(undo_unreadable)?;
    Ok(Some((fee, rows)))
}

/// A parent's `prevout.height` and `prevout.generated`. `None` when the
/// connected fence does not place it and there is no block to walk.
fn prevout_place(
    ctx: &RpcContext,
    create_fk: Fk,
    block: Option<Fk>,
) -> Result<Option<(u32, bool)>, Value> {
    let store = ctx.query.store();
    let height = match store
        .tx_height_get(create_fk)
        .map_err(|_| undo_unreadable())?
    {
        Some(h) => h,
        None => match block {
            Some(header_fk) => {
                off_chain_create_height(ctx, header_fk, create_fk, OFF_CHAIN_WALK_MAX)?
                    .ok_or_else(undo_unreadable)?
            }
            None => return Ok(None),
        },
    };
    let (_, prevs) = store
        .get_tx_meta_and_prevouts(create_fk)
        .map_err(|_| undo_unreadable())?;
    Ok(Some((height, prevs.len() == 1 && prevs[0].0.is_null())))
}

/// Height of a parent the connected fence does not place: a create in the
/// off-chain block `header_fk` or one of its off-chain ancestors. Counted up
/// from the first active ancestor, at most `walk_max` blocks below
/// `header_fk`. `None` when the walk does not find it.
#[doc(hidden)]
pub fn off_chain_create_height(
    ctx: &RpcContext,
    header_fk: Fk,
    create_fk: Fk,
    walk_max: u32,
) -> Result<Option<u32>, Value> {
    let q = ctx.query.as_ref();
    let mut cur = header_fk;
    let mut found = None;
    for depth in 0..=walk_max {
        let rec = q.get_header(cur).map_err(|_| undo_unreadable())?;
        let span = q
            .store()
            .header_txs
            .get_range(cur)
            .map_err(|_| undo_unreadable())?;
        if found.is_none()
            && span
                .is_some_and(|(first, n)| (first.0..first.0 + u64::from(n)).contains(&create_fk.0))
        {
            found = Some(depth);
        }
        // The span is read first: a reconnect after the fence miss can make
        // the block holding the parent the active boundary itself.
        if let Some(h) = q
            .confirmed_height_of_hash(&rec.hash)
            .map_err(|_| undo_unreadable())?
        {
            return Ok(found.map(|d| h.0 + depth - d));
        }
        if rec.prev_fk.is_null() {
            return Ok(None);
        }
        cur = rec.prev_fk;
    }
    Ok(None)
}

pub(crate) fn insert_vin_prevouts(obj: &mut Value, prevouts: &[Value]) {
    let Some(vins) = obj.get_mut("vin").and_then(Value::as_array_mut) else {
        return;
    };
    for (vin, prev) in vins.iter_mut().zip(prevouts) {
        if let Some(row) = vin.as_object_mut() {
            row.insert("prevout".into(), prev.clone());
        }
    }
}

fn finish_verbose_tx(
    ctx: &RpcContext,
    tx: &Transaction,
    txid: &[u8; 32],
    fk: Fk,
    block: Option<Fk>,
    verbosity: u32,
    mut extra: serde_json::Map<String, Value>,
) -> Result<Value, Value> {
    let net = rpc_btc_network(ctx.network);
    if verbosity >= 2 {
        if let Some((fee, prevouts)) = raw_tx_prevouts(ctx, tx, fk, block, UndoRead::Prevouts)? {
            extra.insert("fee".into(), sat_btc_json(fee));
            let mut obj = tx_to_json(
                tx,
                Some(txid),
                Some(Value::Object(extra)),
                net,
                TxHex::Print,
            );
            insert_vin_prevouts(&mut obj, &prevouts);
            return Ok(obj);
        }
    }
    Ok(tx_to_json(
        tx,
        Some(txid),
        Some(Value::Object(extra)),
        net,
        TxHex::Print,
    ))
}

fn getrawtransaction_in_block(
    ctx: &RpcContext,
    want: [u8; 32],
    verbosity: u32,
    hash: [u8; 32],
) -> Result<Value, Value> {
    let block = raw_tx_block(ctx, hash)?;
    if let Some(height) = block.height {
        ctx.query
            .require_seqsigwit_at(Height(height))
            .map_err(|e| map_query(e, ERR_MISC, RAW_TX_BLOCK_UNAVAILABLE))?;
    }
    let Some(fk) = fk_in_block(ctx, &block.fks, &want)? else {
        return Err(rpc_error(ERR_INVALID_ADDRESS_OR_KEY, RAW_TX_NOT_IN_BLOCK));
    };
    let tx = ctx
        .query
        .reconstruct_tx(fk)
        .map_err(|e| map_query(e, ERR_MISC, RAW_TX_BLOCK_UNAVAILABLE))?;
    if verbosity == 0 {
        return Ok(json!(serialize_hex(&tx)));
    }
    let mut extra = serde_json::Map::new();
    extra.insert("in_mempool".into(), json!(false));
    extra.insert("in_active_chain".into(), json!(block.active));
    extra.insert("blockhash".into(), json!(hash_hex_display(&block.hash)));
    // Off the active chain Core reports confirmations 0 and omits both
    // timestamps. getblock uses -1 for that same block.
    if block.active {
        let confirmations = match (block.height, ctx.query.tip_height()) {
            (Some(h), Some(tip)) => i64::from(tip.0.saturating_sub(h).saturating_add(1)),
            _ => 0,
        };
        extra.insert("confirmations".into(), json!(confirmations));
        extra.insert("blocktime".into(), json!(block.timestamp));
        extra.insert("time".into(), json!(block.timestamp));
    } else {
        extra.insert("confirmations".into(), json!(0));
    }
    finish_verbose_tx(ctx, &tx, &want, fk, Some(block.header_fk), verbosity, extra)
}

pub(crate) enum RawTxHit {
    Mempool(Transaction),
    Chain { tx: Transaction, fk: Fk },
}

impl RawTxHit {
    pub(crate) fn tx(&self) -> &Transaction {
        match self {
            Self::Mempool(tx) | Self::Chain { tx, .. } => tx,
        }
    }
}

/// Mempool hit, otherwise the chain row. No `blockhash`. The caller already
/// refused the genesis coinbase.
pub(crate) fn locate_raw_tx(ctx: &RpcContext, want: [u8; 32]) -> Result<Option<RawTxHit>, Value> {
    if let Some(mp) = ctx.mempool.as_ref() {
        let tid = Txid::from_byte_array(want);
        if let Some(tx) = mp.get_tx(&tid) {
            return Ok(Some(RawTxHit::Mempool(tx)));
        }
    }
    let Some(fk) = ctx
        .query
        .tx_fk_by_txid(&want)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
    else {
        return Ok(None);
    };
    let tx = ctx
        .query
        .reconstruct_tx(fk)
        .map_err(|e| map_query(e, ERR_INVALID_ADDRESS_OR_KEY, RAW_TX_PRUNED))?;
    Ok(Some(RawTxHit::Chain { tx, fk }))
}

pub fn getrawtransaction(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid", "verbose", "verbosity", "blockhash"])?;
    let hex = params.req_str(0, "txid")?;
    let want = parse_hash32_display(hex)?;
    if want == genesis_coinbase_txid(ctx) {
        return Err(rpc_error(
            ERR_INVALID_ADDRESS_OR_KEY,
            "The genesis block coinbase is not considered an ordinary transaction and cannot be retrieved",
        ));
    }
    let verbosity = raw_tx_verbosity(params)?;
    let blockhash = raw_tx_blockhash(params)?;
    // A blockhash selects that block only. A mempool hit must not answer it.
    if let Some(hash) = blockhash {
        return getrawtransaction_in_block(ctx, want, verbosity, hash);
    }

    let Some(hit) = locate_raw_tx(ctx, want)? else {
        return Err(rpc_error(ERR_INVALID_ADDRESS_OR_KEY, RAW_TX_NOT_FOUND));
    };
    match hit {
        RawTxHit::Mempool(tx) => {
            if verbosity == 0 {
                return Ok(json!(serialize_hex(&tx)));
            }
            let mut extra = json!({ "in_mempool": true });
            if let Some(weight) = ctx
                .mempool
                .as_ref()
                .and_then(|mp| mp.get_live_adjusted_weight(&Txid::from_byte_array(want)))
            {
                extra["vsize_adjusted"] = json!(rbitcoin_consensus::policy::vbytes_ceil(weight));
            }
            Ok(tx_to_json(
                &tx,
                Some(&want),
                Some(extra),
                rpc_btc_network(ctx.network),
                TxHex::Print,
            ))
        }
        RawTxHit::Chain { tx, fk } => {
            if verbosity == 0 {
                return Ok(json!(serialize_hex(&tx)));
            }
            let mut extra = serde_json::Map::new();
            extra.insert("in_mempool".into(), json!(false));
            // The resolver falls back to an unconnected Class A row (reorg orphan,
            // invalidateblock, never-connected archive). It has no active-chain block,
            // so it gets the plain object, without confirmations or block fields.
            if let Some((header, height, tip)) = confirmed_tx_header(ctx, fk)? {
                extra.insert(
                    "confirmations".into(),
                    json!(tip.saturating_sub(height).saturating_add(1)),
                );
                extra.insert("blockhash".into(), json!(hash_hex_display(&header.hash)));
                extra.insert("blocktime".into(), json!(header.timestamp));
                extra.insert("time".into(), json!(header.timestamp));
            }
            finish_verbose_tx(ctx, &tx, &want, fk, None, verbosity, extra)
        }
    }
}

/// Header of the active block that still holds `fk`, plus that height and the tip.
fn confirmed_tx_header(
    ctx: &RpcContext,
    fk: Fk,
) -> Result<Option<(rbitcoin_store::HeaderRecord, u32, u32)>, Value> {
    let store_err = |e: rbitcoin_store::StoreError| rpc_error(ERR_MISC, e.to_string());
    let Some(height) = ctx.query.store().tx_height_get(fk).map_err(store_err)? else {
        return Ok(None);
    };
    // The fence and confirmed[] do not move together (connect extends the
    // fence before setting confirmed[h]; disconnect clears confirmed[h] before
    // popping the fence), so a reorg can put another block at `height` between
    // these reads. Only report the header whose own Class A run holds `fk`.
    let Some((header_fk, header)) = ctx
        .query
        .header_at_height(Height(height))
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
    else {
        return Ok(None);
    };
    let holds_fk = ctx
        .query
        .store()
        .header_txs
        .get_range(header_fk)
        .map_err(store_err)?
        .is_some_and(|(first, n)| (first.0..first.0.saturating_add(u64::from(n))).contains(&fk.0));
    let Some(tip) = ctx.query.tip_height().filter(|t| holds_fk && t.0 >= height) else {
        return Ok(None);
    };
    Ok(Some((header, height, tip.0)))
}

/// Core `ParseFeeRate`: a `maxfeerate` of 1 BTC/kvB or more is refused.
#[doc(hidden)]
pub const MAX_ALLOWED_FEERATE_SAT_KVB: u64 = 100_000_000;

/// Core `ParseFixedPoint` bound: the largest 18-digit decimal.
const FIXED_POINT_UPPER: i64 = 1_000_000_000_000_000_000 - 1;

/// Core `ProcessMantissaDigit`: trailing zeros wait until a nonzero digit.
fn push_mantissa_digit(ch: u8, mantissa: &mut i64, tzeros: &mut i64) -> Option<()> {
    if ch == b'0' {
        *tzeros += 1;
        return Some(());
    }
    for _ in 0..=*tzeros {
        if *mantissa > FIXED_POINT_UPPER / 10 {
            return None;
        }
        *mantissa *= 10;
    }
    *mantissa += i64::from(ch - b'0');
    *tzeros = 0;
    Some(())
}

/// Core `ParseFixedPoint(val, 8)`: decimal or exponent text as satoshis.
/// No whitespace, no leading zeros, no bare `.5` or `1.`.
fn parse_fixed_point_sat(val: &str) -> Option<i64> {
    let b = val.as_bytes();
    let digit_at = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let negative = b.first() == Some(&b'-');
    let mut p = usize::from(negative);
    let (mut mantissa, mut tzeros, mut exponent) = (0i64, 0i64, 0i64);
    match b.get(p) {
        Some(b'0') => p += 1,
        Some(b'1'..=b'9') => {
            while digit_at(p) {
                push_mantissa_digit(b[p], &mut mantissa, &mut tzeros)?;
                p += 1;
            }
        }
        _ => return None,
    }
    if b.get(p) == Some(&b'.') {
        p += 1;
        if !digit_at(p) {
            return None;
        }
        while digit_at(p) {
            push_mantissa_digit(b[p], &mut mantissa, &mut tzeros)?;
            p += 1;
            exponent -= 1;
        }
    }
    if matches!(b.get(p), Some(b'e' | b'E')) {
        p += 1;
        let exp_negative = b.get(p) == Some(&b'-');
        if matches!(b.get(p), Some(b'+' | b'-')) {
            p += 1;
        }
        if !digit_at(p) {
            return None;
        }
        let mut e = 0i64;
        while digit_at(p) {
            if e > FIXED_POINT_UPPER / 10 {
                return None;
            }
            e = e * 10 + i64::from(b[p] - b'0');
            p += 1;
        }
        exponent += if exp_negative { -e } else { e };
    }
    if p != b.len() {
        return None;
    }
    let exponent = exponent + tzeros + 8;
    if !(0..18).contains(&exponent) {
        return None;
    }
    if negative {
        mantissa = -mantissa;
    }
    for _ in 0..exponent {
        if mantissa.abs() > FIXED_POINT_UPPER / 10 {
            return None;
        }
        mantissa *= 10;
    }
    (mantissa.abs() <= FIXED_POINT_UPPER).then_some(mantissa)
}

/// Core `AmountFromValue`: BTC text as satoshis in `0..=MAX_MONEY`.
#[doc(hidden)]
pub fn parse_rpc_btc_to_sat(s: &str) -> Result<u64, Value> {
    let sat =
        parse_fixed_point_sat(s).ok_or_else(|| rpc_error(ERR_TYPE_ERROR, "Invalid amount"))?;
    u64::try_from(sat)
        .ok()
        .filter(|&sat| sat <= Amount::MAX_MONEY.to_sat())
        .ok_or_else(|| rpc_error(ERR_TYPE_ERROR, "Amount out of range"))
}

#[doc(hidden)]
pub fn amount_sat_from_json(v: &Value) -> Result<u64, Value> {
    match v {
        Value::Number(n) => parse_rpc_btc_to_sat(&n.to_string()),
        Value::String(s) => parse_rpc_btc_to_sat(s),
        _ => Err(rpc_error(
            ERR_TYPE_ERROR,
            "Amount is not a number or string",
        )),
    }
}

/// RPC-submit `maxfeerate` (Core BTC/kvB) as sat/kvB. Omitted → 0.10 BTC/kvB.
/// `0` → unlimited. `>= 1` BTC/kvB is a parameter error. P2P relay admit does
/// not read this cap.
#[doc(hidden)]
pub fn opt_maxfeerate_sat_kvb(params: &RpcParams, index: usize) -> Result<u64, Value> {
    match params.get(index, "maxfeerate") {
        None | Some(Value::Null) => Ok(DEFAULT_MAX_RAW_TX_FEE_SAT_KVB),
        Some(v) => {
            let sat_kvb = amount_sat_from_json(v)?;
            if sat_kvb >= MAX_ALLOWED_FEERATE_SAT_KVB {
                return Err(rpc_error(
                    ERR_INVALID_PARAMETER,
                    "Fee rates larger than or equal to 1BTC/kvB are not accepted",
                ));
            }
            Ok(sat_kvb)
        }
    }
}

const PACKAGE_TOPOLOGY_DISALLOWED: &str =
    "package topology disallowed. not child-with-parents or parents depend on each other.";

#[doc(hidden)]
pub fn submitpackage_topology_disallowed(txs: &[Transaction], dialect: bool) -> bool {
    dialect && txs.len() > 1 && !MempoolHub::package_is_child_with_parents_tree(txs)
}

/// RPC-submit `maxburnamount` (BTC). Omitted → 0.
#[doc(hidden)]
pub fn opt_maxburn_sat(params: &RpcParams, index: usize) -> Result<u64, Value> {
    match params.get(index, "maxburnamount") {
        None | Some(Value::Null) => Ok(0),
        Some(v) => amount_sat_from_json(v),
    }
}

/// Core `sendrawtransaction` / `submitpackage`: any one output that is
/// unspendable or does not parse, worth more than the cap, is
/// `MAX_BURN_EXCEEDED` (`-25`).
fn reject_burn_over_max(tx: &Transaction, max_burn_sat: u64) -> Result<(), Value> {
    let over = tx.output.iter().any(|o| {
        let spk = o.script_pubkey.as_script();
        (crate::blockstats::is_unspendable(spk.as_bytes())
            || !rbitcoin_consensus::wire::has_valid_ops(spk))
            && o.value.to_sat() > max_burn_sat
    });
    if over {
        return Err(rpc_error(ERR_VERIFY_ERROR, MAX_BURN_MSG));
    }
    Ok(())
}

#[doc(hidden)]
pub const MAX_BURN_MSG: &str =
    "Unspendable output exceeds maximum configured by user (maxburnamount)";

/// HTTP `sendrawtransaction`. Script verify is awaited on the request task.
pub async fn sendrawtransaction_async(
    ctx: &Arc<RpcContext>,
    params: &RpcParams,
) -> Result<Value, Value> {
    params.reject_unknown(&["hexstring", "maxfeerate", "maxburnamount"])?;
    let hex = params.req_str(0, "hexstring")?;
    // Pre-0.19 `allowhighfees`. btcd rpcclient (LND, btcwallet) sends it
    // because `/rbitcoin:` sorts below its `0.19.0` subversion check.
    let max_feerate = match params.get(1, "maxfeerate") {
        Some(Value::Bool(true)) => 0,
        Some(Value::Bool(false)) => DEFAULT_MAX_RAW_TX_FEE_SAT_KVB,
        _ => opt_maxfeerate_sat_kvb(params, 1)?,
    };
    let max_burn = opt_maxburn_sat(params, 2)?;
    let tx = decode_sendraw_tx_hex(hex)?;
    let mp = ctx
        .mempool
        .clone()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    reject_burn_over_max(&tx, max_burn)?;
    // Core checks burn, then CoinsTip, then version and max fee.
    let ctx_coins = Arc::clone(ctx);
    let tx_coins = tx.clone();
    rbitcoin_net::off_pool_budgeted(move || {
        reject_outputs_already_in_utxo_set(&ctx_coins, &tx_coins)
    })
    .await?;
    if submit_tx_version_nonstandard(&tx) {
        let reject = rbitcoin_net::BroadcastReject::version();
        return Err(rpc_error(reject.code, reject.message));
    }
    let mp_fee = Arc::clone(&mp);
    let tx_fee = tx.clone();
    if rbitcoin_net::off_pool_budgeted(move || {
        rbitcoin_net::tx_fee_exceeds_max(&mp_fee, &tx_fee, max_feerate)
    })
    .await
    {
        let reject = rbitcoin_net::BroadcastReject::max_fee();
        return Err(rpc_error(reject.code, reject.message));
    }
    let ctx_done = Arc::clone(ctx);
    let tx_done = tx;
    let mp_done = mp;
    // The note and the blocksonly rebroadcast sit on the admit task. Dropping
    // this request must not skip them after the tx is already published.
    rbitcoin_net::spawn_with_store_budget(async move {
        let accepted = mp_done
            .broadcast_local_async(tx_done.clone(), Some(max_feerate))
            .await;
        // After publish, before the note. A dropped request stays here only
        // when a test armed the latch. The note still runs on this task.
        park_before_unbroadcast_note(&mp_done).await;
        rbitcoin_net::off_pool(move || sendraw_after_accept(&ctx_done, &tx_done, accepted)).await
    })
    .await
    .expect("sendrawtransaction")
}

/// Test latch between publish and `note_unbroadcast`. Release builds return
/// at once. The wait is on the admit task: aborting the request does not
/// cancel it.
async fn park_before_unbroadcast_note(mp: &MempoolHub) {
    #[cfg(not(debug_assertions))]
    let _ = mp;
    #[cfg(debug_assertions)]
    {
        use std::sync::atomic::Ordering;
        if mp.pause_before_unbroadcast_note.load(Ordering::Acquire) {
            mp.unbroadcast_note_parked.store(true, Ordering::Release);
            while mp.pause_before_unbroadcast_note.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
            mp.unbroadcast_note_parked.store(false, Ordering::Release);
        }
    }
}

fn sendraw_after_accept(
    ctx: &RpcContext,
    tx: &Transaction,
    accepted: Result<rbitcoin_net::LocalBroadcast, rbitcoin_net::AcceptError>,
) -> Result<Value, Value> {
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    // `-blocksonly` leaves P2P relay off but RPC still accepts
    // (`p2p_blocksonly.py` sendrawtransaction).
    match accepted {
        Ok(rbitcoin_net::LocalBroadcast::Admitted) => {
            mp.note_unbroadcast(tx.compute_txid());
            // `-blocksonly`: accept-time announce is skipped (relay off + not
            // yet unbroadcast). `note_unbroadcast` queues the tx again; wake
            // sessions so inbound peers INV (`p2p_blocksonly.py:48`). When
            // relay is on, leave the 30s inbound age gate alone
            // (`mempool_reorg` / `mempool_unbroadcast`).
            if !mp.relay_enabled() {
                mp.notify_inv_flush();
                if let (Some(peers), Some(chain)) = (ctx.peers.as_ref(), ctx.chain.as_ref()) {
                    rbitcoin_net::flush_tx_invs(chain, peers);
                }
            }
            Ok(json!(hash_hex_display(&tx.compute_txid().to_byte_array())))
        }
        // Core sendraw of a live mempool tx is a no-op success (returns txid)
        // and must not re-enter the unbroadcast set (`mempool_unbroadcast.py:93`).
        Ok(rbitcoin_net::LocalBroadcast::InPool) => {
            Ok(json!(hash_hex_display(&tx.compute_txid().to_byte_array())))
        }
        // Same txid, different witness: success + force-INV the live body so a
        // peer that missed the first announce still sees it
        // (`mempool_accept_wtxid.py:82`). Ignores inv_gen_floor / age gate.
        Ok(rbitcoin_net::LocalBroadcast::OtherWitnessInPool) => {
            let tid = tx.compute_txid();
            if let (Some(peers), Some(chain)) = (ctx.peers.as_ref(), ctx.chain.as_ref()) {
                rbitcoin_net::force_announce_txid(chain, peers, tid);
            }
            Ok(json!(hash_hex_display(&tid.to_byte_array())))
        }
        Err(e) => {
            let reject = rbitcoin_net::BroadcastReject::of(&e);
            Err(rpc_error(reject.code, reject.message))
        }
    }
}

/// Core `BroadcastTransaction` returns `-27` when one of the tx's own outputs
/// is still a coin. Burn is already handled. Version and max fee are later.
fn reject_outputs_already_in_utxo_set(ctx: &RpcContext, tx: &Transaction) -> Result<(), Value> {
    let confirmed = ctx
        .query
        .outputs_already_in_utxo_set(tx)
        .map_err(|e| rpc_error(ERR_MISC, format!("query failed: {e}")))?;
    if confirmed {
        let reject = rbitcoin_net::BroadcastReject::already_in_utxo_set();
        return Err(rpc_error(reject.code, reject.message));
    }
    Ok(())
}

fn testmempoolaccept_args(params: &RpcParams) -> Result<(&[Value], u64), Value> {
    params.reject_unknown(&["rawtxs", "maxfeerate"])?;
    let arr = params
        .get_array(0, "rawtxs")
        .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "rawtxs array required"))?;
    let max = MempoolHub::max_package_count();
    if arr.is_empty() || arr.len() > max {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!("Array must contain between 1 and {max} transactions."),
        ));
    }
    let max_feerate = opt_maxfeerate_sat_kvb(params, 1)?;
    Ok((arr, max_feerate))
}

fn decode_rawtxs(arr: &[Value]) -> Result<Vec<Transaction>, Value> {
    arr.iter()
        .map(|v| {
            let hex = v
                .as_str()
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "rawtx hex required"))?;
            decode_package_tx_hex(hex)
        })
        .collect()
}

fn test_accept_json(rows: Vec<TestAcceptRow>) -> Value {
    json!(rows.iter().map(test_accept_row_json).collect::<Vec<_>>())
}

fn test_accept_row_json(row: &TestAcceptRow) -> Value {
    let txid = row.txid.to_string();
    let wtxid = row.wtxid.to_string();
    match &row.verdict {
        TestAcceptVerdict::Allowed {
            fee_sat,
            modified_fee_sat,
            weight,
            vsize_bip141,
        } => json!({
            "txid": txid,
            "wtxid": wtxid,
            "allowed": true,
            "vsize": rbitcoin_consensus::policy::vbytes_ceil(*weight),
            "vsize_adjusted": rbitcoin_consensus::policy::vbytes_ceil(*weight),
            "vsize_bip141": vsize_bip141,
            "fees": accept_fees_parts(*fee_sat, *modified_fee_sat, *weight, &[wtxid]),
        }),
        TestAcceptVerdict::Rejected { reason, details } => {
            let mut out = json!({
                "txid": txid,
                "wtxid": wtxid,
                "allowed": false,
                "reject-reason": reason,
            });
            if let Some(details) = details {
                out["reject-details"] = json!(details);
            }
            out
        }
        TestAcceptVerdict::PackageError(msg) => json!({
            "txid": txid,
            "wtxid": wtxid,
            "package-error": msg,
        }),
    }
}

/// HTTP `testmempoolaccept`. Script verify is awaited on the request task.
pub async fn testmempoolaccept_async(
    ctx: &Arc<RpcContext>,
    params: &RpcParams,
) -> Result<Value, Value> {
    let (arr, max_feerate) = testmempoolaccept_args(params)?;
    let mp = ctx
        .mempool
        .clone()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    let decoded = decode_rawtxs(arr)?;
    Ok(test_accept_json(
        mp.test_accept_rows_async(decoded, max_feerate).await,
    ))
}

/// Core `ParseConfirmTarget`: an `int` (else `JSON integer out of range`) in `1..=1008`.
pub fn parse_conf_target(v: &Value) -> Result<u32, Value> {
    u32::try_from(core_json_int::<i32>(v)?)
        .ok()
        .filter(|t| (1..=1008).contains(t))
        .ok_or_else(|| {
            rpc_error(
                ERR_INVALID_PARAMETER,
                "Invalid conf_target, must be between 1 and 1008",
            )
        })
}

fn check_estimate_options(v: &Value) -> Result<(), Value> {
    if v.is_null() {
        return Ok(());
    }
    let Some(obj) = v.as_object() else {
        return Err(rpc_error(
            ERR_TYPE_ERROR,
            format!(
                "JSON value of type {} is not of expected type object",
                json_type_name(v)
            ),
        ));
    };
    for (key, val) in obj {
        match key.as_str() {
            "fee_rate_estimator" => {
                let Some(name) = val.as_str() else {
                    return Err(rpc_error(
                        ERR_TYPE_ERROR,
                        format!(
                            "JSON value of type {} for field fee_rate_estimator is not of expected type string",
                            json_type_name(val)
                        ),
                    ));
                };
                if !matches!(name, "auto" | "block_policy" | "mempool_policy") {
                    return Err(rpc_error(
                        ERR_INVALID_PARAMETER,
                        "Invalid fee_rate_estimator parameter, must be one of: \"auto\", \"block_policy\", \"mempool_policy\"",
                    ));
                }
            }
            "verbosity" => {
                if !val.is_number() {
                    return Err(rpc_error(
                        ERR_TYPE_ERROR,
                        format!(
                            "JSON value of type {} for field verbosity is not of expected type number",
                            json_type_name(val)
                        ),
                    ));
                }
            }
            other => {
                return Err(rpc_error(ERR_TYPE_ERROR, format!("Unexpected key {other}")));
            }
        }
    }
    Ok(())
}

/// Map Core `estimatesmartfee` to this node's **10-minute inclusion** product.
///
/// The third `options` object is checked (`fee_rate_estimator`, `verbosity`)
/// and does not select a different feerate. A top-level `fee_rate_estimator`
/// stays an unknown named parameter.
pub fn estimatesmartfee(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["conf_target", "estimate_mode", "options"])?;
    // Core requires conf_target (`rpc_estimatefee.py`).
    if params.get(0, "conf_target").is_none() {
        return Err(rpc_error(ERR_MISC, method_help("estimatesmartfee")));
    }
    if params.pos_len() > 3 {
        return Err(rpc_error(ERR_MISC, method_help("estimatesmartfee")));
    }
    if let Some(options) = params.get(2, "options") {
        check_estimate_options(options)?;
    }
    let conf_target = parse_conf_target(params.get(0, "conf_target").unwrap())?;
    if let Some(mode_v) = params.get(1, "estimate_mode") {
        if !matches!(mode_v, Value::Null) {
            let mode = mode_v.as_str().ok_or_else(|| {
                rpc_error(
                    ERR_TYPE_ERROR,
                    format!(
                        "JSON value of type {} is not of expected type string",
                        json_type_name(mode_v)
                    ),
                )
            })?;
            let ok = matches!(
                mode.to_ascii_lowercase().as_str(),
                "unset" | "economical" | "conservative"
            );
            if !ok {
                return Err(rpc_error(
                    ERR_INVALID_PARAMETER,
                    "Invalid estimate_mode parameter, must be one of: \"unset\", \"economical\", \"conservative\"",
                ));
            }
        }
    }
    smart_fee_result(ctx, conf_target)
}

/// Core's `estimatesmartfee` result: `feerate` and `blocks` with an estimate;
/// `errors` and `blocks`, and no `feerate`, without one. Target 1 answers
/// as 2, like Core, while flow is not warm (`smart_fee_target`). The hub's
/// published rates are already at least `mempoolminfee`.
#[doc(hidden)]
pub fn smart_fee_result(ctx: &RpcContext, conf_target: u32) -> Result<Value, Value> {
    let Some(mp) = ctx.mempool.as_ref() else {
        let blocks = rbitcoin_net::tx_relay::smart_fee_target(conf_target, 0.0);
        return Ok(json!({ "errors": ["mempool unavailable"], "blocks": blocks }));
    };
    let (blocks, rate) = mp.estimate_smart_fee_sat_kvb(conf_target);
    Ok(smart_fee_json(blocks, rate))
}

/// Core's result for `rate` (sat/kvB; `None` = no estimate): `feerate` and
/// `blocks`, or `errors` and `blocks`.
#[doc(hidden)]
pub fn smart_fee_json(blocks: u32, rate: Option<u64>) -> Value {
    let Some(sat_kvb) = rate else {
        return json!({
            "errors": ["Insufficient data or no feerate found"],
            "blocks": blocks,
        });
    };
    json!({ "feerate": sat_btc_json(sat_kvb as i64), "blocks": blocks })
}

/// Same 10-minute product as [`estimatesmartfee`] under the Core name.
pub fn estimaterawfee(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["conf_target", "threshold"])?;
    if params.get(0, "conf_target").is_none() {
        return Err(rpc_error(ERR_MISC, method_help("estimaterawfee")));
    }
    if params.pos_len() > 2 {
        return Err(rpc_error(ERR_MISC, method_help("estimaterawfee")));
    }
    let conf_target = parse_conf_target(params.get(0, "conf_target").unwrap())?;
    if let Some(th) = params.get(1, "threshold").filter(|th| !th.is_null()) {
        let Some(threshold) = th.as_f64() else {
            return Err(rpc_error(
                ERR_TYPE_ERROR,
                format!(
                    "JSON value of type {} is not of expected type number",
                    json_type_name(th)
                ),
            ));
        };
        if !(0.0..=1.0).contains(&threshold) {
            return Err(rpc_error(ERR_INVALID_PARAMETER, "Invalid threshold"));
        }
    }
    estimate_fee_result(ctx, conf_target)
}

pub fn estimate_fee_result(ctx: &RpcContext, conf_target: u32) -> Result<Value, Value> {
    let Some(mp) = ctx.mempool.as_ref() else {
        return Ok(json!({
            "feerate": -1.0,
            "errors": ["mempool unavailable"],
            "blocks": conf_target,
        }));
    };
    let Some(rate) = mp.estimate_fee_sat_kvb(conf_target) else {
        return Ok(json!({
            "feerate": -1.0,
            "errors": ["Insufficient data or empty mempool"],
            "blocks": conf_target.max(1),
        }));
    };
    Ok(json!({
        "feerate": sat_btc_json(rate as i64),
        "blocks": conf_target.max(1),
        "errors": Value::Null,
        "rbitcoin_model": "10-minute inclusion frontier (not Core historical)",
    }))
}

pub fn prioritisetransaction(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid", "dummy", "fee_delta"])?;
    let missing = params.get(0, "txid").is_none() || params.get(2, "fee_delta").is_none();
    let extra_pos = params.pos_len() > 3;
    if missing || extra_pos {
        return Err(rpc_error(ERR_MISC, method_help("prioritisetransaction")));
    }
    let txid_s = params.req_str(0, "txid")?;
    if txid_s.len() != 64 {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!(
                "txid must be of length 64 (not {}, for '{txid_s}')",
                txid_s.len()
            ),
        ));
    }
    if !txid_s.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!("txid must be hexadecimal string (not '{txid_s}')"),
        ));
    }
    if let Some(dummy) = params.get(1, "dummy").filter(|d| !d.is_null()) {
        let Some(dummy) = dummy.as_f64() else {
            return Err(rpc_error(
                ERR_TYPE_ERROR,
                format!(
                    "JSON value of type {} is not of expected type number",
                    json_type_name(dummy)
                ),
            ));
        };
        if dummy != 0.0 {
            return Err(rpc_error(
                ERR_INVALID_PARAMETER,
                "Priority is no longer supported, dummy argument to prioritisetransaction must be 0.",
            ));
        }
    }
    let fee_delta = core_json_int::<i64>(params.req(2, "fee_delta")?)?;
    let txid = Txid::from_byte_array(parse_hash32_display(txid_s)?);
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "no mempool"))?;
    // A dust output enters only on a 0-fee tx whose child spends it. A fee
    // on the parent would let a template take it alone (Core refuses too).
    let dust = mp
        .get_tx(&txid)
        .is_some_and(|tx| rbitcoin_consensus::policy::dust_vouts(&tx).next().is_some());
    if dust {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            "Priority is not supported for transactions with dust outputs.",
        ));
    }
    mp.prioritise_tx(txid, fee_delta);
    Ok(json!(true))
}

pub fn getprioritisedtransactions(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&[])?;
    if params.pos_len() != 0 {
        return Err(rpc_error(
            ERR_MISC,
            method_help("getprioritisedtransactions"),
        ));
    }
    let Some(mp) = ctx.mempool.as_ref() else {
        return Ok(json!({}));
    };
    let mut out = serde_json::Map::new();
    for (txid, delta) in mp.prioritised_txs() {
        let in_mempool = mp.contains(&txid);
        let mut row = json!({
            "fee_delta": delta,
            "in_mempool": in_mempool,
        });
        if in_mempool {
            if let Some((base, _)) = mp.get_live_meta(&txid) {
                let modified = (base as i64).saturating_add(delta);
                row["modified_fee"] = json!(modified);
            }
        }
        out.insert(txid.to_string(), row);
    }
    Ok(Value::Object(out))
}

/// Core `savemempool`: `{datadir}/mempool.dat`, version 2 with a fresh key.
pub fn savemempool(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&[])?;
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    let mut key = [0u8; 8];
    getrandom::fill(&mut key).expect("CSPRNG for mempool.dat key");
    let path = mp.save_core_mempool_dat(key).map_err(|e| {
        rbitcoin_log::info!("Failed to dump mempool: {e}. Continuing anyway.");
        rpc_error(ERR_MISC, "Unable to dump mempool to disk")
    })?;
    Ok(json!({ "filename": path.display().to_string() }))
}

/// Core `importmempool filepath (options)`. Each option may also be a
/// top-level named parameter (Core `OBJ_NAMED_PARAMS`).
pub fn importmempool(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    const OPTIONS: [&str; 3] = [
        "use_current_time",
        "apply_fee_delta_priority",
        "apply_unbroadcast_set",
    ];
    params.reject_unknown(&["filepath", "options", OPTIONS[0], OPTIONS[1], OPTIONS[2]])?;
    let path = params.req_str(0, "filepath")?;
    let options = match params.get(1, "options") {
        None | Some(Value::Null) => None,
        Some(Value::Object(m)) => Some(m),
        Some(v) => {
            return Err(rpc_error(
                ERR_TYPE_ERROR,
                format!(
                    "JSON value of type {} is not of expected type object",
                    json_type_name(v)
                ),
            ))
        }
    };
    let flag = |name: &str, default: bool| -> Result<bool, Value> {
        let named = params.named.as_ref().and_then(|m| m.get(name));
        match options.and_then(|m| m.get(name)).or(named) {
            None | Some(Value::Null) => Ok(default),
            Some(Value::Bool(b)) => Ok(*b),
            Some(v) => Err(rpc_error(
                ERR_TYPE_ERROR,
                format!(
                    "JSON value of type {} is not of expected type bool",
                    json_type_name(v)
                ),
            )),
        }
    };
    let opts = rbitcoin_net::CoreDatImport {
        use_current_time: flag(OPTIONS[0], true)?,
        apply_fee_delta_priority: flag(OPTIONS[1], false)?,
        apply_unbroadcast_set: flag(OPTIONS[2], false)?,
    };
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    if matches!(ctx.pool_listing(), PoolListing::Downloading) {
        return Err(rpc_error(
            ERR_CLIENT_IN_INITIAL_DOWNLOAD,
            "Can only import the mempool after the block download and sync is done.",
        ));
    }
    let dat = std::fs::read(path)
        .map_err(|e| format!("Failed to open mempool file: {e}"))
        .and_then(|bytes| rbitcoin_net::CoreMempoolDat::decode(&bytes))
        .map_err(|e| {
            rbitcoin_log::info!("Failed to import mempool file {path}: {e}. Continuing anyway.");
            rpc_error(
                ERR_MISC,
                "Unable to import mempool file, see debug.log for details.",
            )
        })?;
    mp.load_core_mempool_dat(dat, opts);
    Ok(json!({}))
}

pub fn getmempoolcluster(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid"])?;
    let hex = params.req_str(0, "txid")?;
    let tid = Txid::from_byte_array(parse_hash32_display(hex)?);
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    let Some((weight, count, chunks)) = mp.cluster_rpc(&tid) else {
        return Err(rpc_error(
            ERR_INVALID_ADDRESS_OR_KEY,
            "Transaction not in mempool",
        ));
    };
    let chunks_json: Vec<Value> = chunks
        .into_iter()
        .map(|(fee, w, txs)| {
            json!({
                "chunkfee": sat_btc_json(fee),
                "chunkweight": w,
                "txs": txs.iter().map(|t| t.to_string()).collect::<Vec<_>>(),
            })
        })
        .collect();
    Ok(json!({
        "clusterweight": weight,
        "txcount": count,
        "chunks": chunks_json,
    }))
}

pub fn getmempoolancestors(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid", "verbose"])?;
    let hex = params.req_str(0, "txid")?;
    let verbose = params.opt_bool(1, "verbose")?.unwrap_or(false);
    mempool_relatives(ctx, hex, verbose, true)
}

pub fn getmempooldescendants(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid", "verbose"])?;
    let hex = params.req_str(0, "txid")?;
    let verbose = params.opt_bool(1, "verbose")?.unwrap_or(false);
    mempool_relatives(ctx, hex, verbose, false)
}

#[cfg(debug_assertions)]
thread_local! {
    static AFTER_RELATIVE: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

/// Run once after rendering the first verbose relative on this thread.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn after_next_relative(f: impl FnOnce() + 'static) {
    AFTER_RELATIVE.set(Some(Box::new(f)));
}

pub fn mempool_relatives(
    ctx: &RpcContext,
    hex: &str,
    verbose: bool,
    ancestors: bool,
) -> Result<Value, Value> {
    let tid = Txid::from_byte_array(parse_hash32_display(hex)?);
    let mp = ctx
        .mempool
        .as_ref()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    let ids = if ancestors {
        mp.ancestor_txids(&tid)
    } else {
        mp.descendant_txids(&tid)
    };
    let Some(ids) = ids else {
        return Err(rpc_error(
            ERR_INVALID_ADDRESS_OR_KEY,
            "Transaction not in mempool",
        ));
    };
    if !verbose {
        let hexes: Vec<String> = ids
            .iter()
            .map(|t| hash_hex_display(&t.to_byte_array()))
            .collect();
        return Ok(json!(hexes));
    }
    let mut map = serde_json::Map::new();
    for (id, fee, weight) in mp.live_meta_for(&ids) {
        map.insert(
            hash_hex_display(&id.to_byte_array()),
            mempool_graph_json(mp, &id, fee, weight),
        );
        #[cfg(debug_assertions)]
        if let Some(f) = AFTER_RELATIVE.take() {
            f();
        }
    }
    Ok(Value::Object(map))
}

pub fn getmempoolfeeratediagram(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&[])?;
    let Some(mp) = ctx.mempool.as_ref() else {
        return Ok(json!([]));
    };
    let pts: Vec<Value> = mp
        .feerate_diagram()
        .into_iter()
        .map(|(weight, fee)| {
            json!({
                "weight": weight,
                "fee": sat_btc_json(fee),
            })
        })
        .collect();
    Ok(json!(pts))
}

/// HTTP `submitpackage`. Script verify is awaited on the request task.
pub async fn submitpackage_async(
    ctx: &Arc<RpcContext>,
    params: &RpcParams,
) -> Result<Value, Value> {
    params.reject_unknown(&["package", "maxfeerate", "maxburnamount"])?;
    let max_feerate = opt_maxfeerate_sat_kvb(params, 1)?;
    let max_burn = opt_maxburn_sat(params, 2)?;
    let arr = params
        .get_array(0, "package")
        .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "package array required"))?;
    let mp = ctx
        .mempool
        .clone()
        .ok_or_else(|| rpc_error(ERR_MISC, "mempool not available"))?;
    submitpackage_hex_async(&mp, arr, max_feerate, max_burn, ctx.package_dialect).await
}

/// Core `submitpackage` on hex members, after its parameters are parsed.
/// Esplora `POST /txs/package` answers with this too, because
/// mempool/electrs relays bitcoind `submitpackage` there.
pub async fn submitpackage_hex_async(
    mp: &Arc<MempoolHub>,
    hexes: &[Value],
    max_feerate: u64,
    max_burn: u64,
    dialect: bool,
) -> Result<Value, Value> {
    if hexes.is_empty() || hexes.len() > MempoolHub::max_package_count() {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!(
                "Array must contain between 1 and {} transactions.",
                MempoolHub::max_package_count()
            ),
        ));
    }
    let txs = submitpackage_txs(hexes, max_burn, dialect)?;
    let mp_s = Arc::clone(mp);
    let txs_s = txs.clone();
    if let Some(done) =
        rbitcoin_net::off_pool_budgeted(move || submitpackage_screen(&mp_s, &txs_s)).await?
    {
        return Ok(done);
    }
    Ok(submitpackage_admit_async(mp, txs, max_feerate).await)
}

/// Core `submitpackage` decode: each member's `maxburnamount` as it decodes,
/// then the topology gate.
fn submitpackage_txs(
    arr: &[Value],
    max_burn: u64,
    dialect: bool,
) -> Result<Vec<Transaction>, Value> {
    let mut txs = Vec::with_capacity(arr.len());
    for v in arr {
        let hex = v
            .as_str()
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "package hex required"))?;
        let tx = decode_package_tx_hex(hex)?;
        reject_burn_over_max(&tx, max_burn)?;
        txs.push(tx);
    }
    if submitpackage_topology_disallowed(&txs, dialect) {
        return Err(rpc_error(ERR_VERIFY_ERROR, PACKAGE_TOPOLOGY_DISALLOWED));
    }
    Ok(txs)
}

fn submitpackage_screen(mp: &MempoolHub, txs: &[Transaction]) -> Result<Option<Value>, Value> {
    if !mp.relay_enabled() {
        return Err(rpc_error(
            ERR_MISC,
            "mempool relay disabled (still in IBD or tip not ready)",
        ));
    }
    if let Err(e) = MempoolHub::check_package_shape(txs) {
        return Err(rpc_error(ERR_INVALID_PARAMS, e.to_string()));
    }
    if package_has_conflicts(txs) {
        return Ok(Some(submitpackage_conflict_result(txs)));
    }
    Ok(None)
}

#[doc(hidden)]
pub fn submitpackage_conflict_result(txs: &[Transaction]) -> Value {
    let mut tx_results = serde_json::Map::new();
    for tx in txs {
        tx_results.insert(
            hash_hex_display(&tx.compute_wtxid().to_byte_array()),
            json!({
                "txid": hash_hex_display(&tx.compute_txid().to_byte_array()),
                "error": "package-not-validated",
            }),
        );
    }
    json!({
        "package_msg": "conflict-in-package",
        "tx-results": tx_results,
        "replaced-transactions": [],
    })
}

#[doc(hidden)]
#[doc(hidden)]
struct PackagePlan {
    tx_results: serde_json::Map<String, Value>,
    replaced: Vec<String>,
    any_fail: bool,
    /// Members whose txid was live at plan time. Their rows are written
    /// after the package's trim ([`submitpackage_apply`]).
    live: Vec<Transaction>,
    eval_txs: Vec<Transaction>,
    over_max: Vec<Transaction>,
    package_eval: bool,
}

/// HTTP `submitpackage` admit. Scripts are awaited on the request task.
pub async fn submitpackage_admit_async(
    mp: &Arc<MempoolHub>,
    txs: Vec<Transaction>,
    max_feerate: u64,
) -> Value {
    let mp_p = Arc::clone(mp);
    let txs_p = txs;
    let plan =
        rbitcoin_net::off_pool_budgeted(move || submitpackage_plan(&mp_p, &txs_p, max_feerate))
            .await;
    let mp_a = Arc::clone(mp);
    // `note_unbroadcast` is inside `submitpackage_apply`. That call shares
    // the admit task so a dropped request still records each published member.
    rbitcoin_net::spawn_with_store_budget(async move {
        let outcome = mp_a
            .submit_package_rpc_eval_async(plan.eval_txs.clone(), plan.package_eval)
            .await;
        park_before_unbroadcast_note(&mp_a).await;
        let mp_b = Arc::clone(&mp_a);
        rbitcoin_net::off_pool(move || submitpackage_apply(&mp_b, plan, outcome)).await
    })
    .await
    .expect("submitpackage")
}

fn submitpackage_plan(mp: &MempoolHub, txs: &[Transaction], max_feerate: u64) -> PackagePlan {
    let mut tx_results = serde_json::Map::new();
    let replaced = Vec::new();
    let mut to_admit = Vec::new();
    let mut live = Vec::new();
    let mut any_fail = false;
    for tx in txs {
        let wtxid = hash_hex_display(&tx.compute_wtxid().to_byte_array());
        let txid_s = hash_hex_display(&tx.compute_txid().to_byte_array());
        if submit_tx_version_nonstandard(tx) {
            any_fail = true;
            tx_results.insert(
                wtxid,
                json!({
                    "txid": txid_s,
                    "error": "version",
                }),
            );
            continue;
        }
        if mp.contains(&tx.compute_txid()) {
            live.push(tx.clone());
        } else {
            to_admit.push(tx.clone());
        }
    }
    // Core compares each member's own feerate with `maxfeerate` before
    // that member can enter, including a parent that exists only in this
    // package. Such a member is not submitted: package feerate must not
    // rescue it, and it must not rescue the others (`rpc_packages.py`).
    // Core tries each member alone in package order, so a member that
    // spends a refused one (directly or through another) is missing inputs,
    // not over the cap.
    // Core runs `CheckTransaction` before the cap, and finds the inputs
    // before it, so a member that fails either is evaluated and reports its
    // own error. It is refused too, so its child is missing inputs and not
    // priced from its outputs.
    let mut eval_txs = Vec::new();
    let mut over_max = Vec::new();
    let mut refused = std::collections::HashSet::new();
    for tx in to_admit {
        let spends_refused = tx
            .input
            .iter()
            .any(|i| refused.contains(&i.previous_output.txid));
        let over = if spends_refused || rbitcoin_net::check_transaction(&tx, false).is_err() {
            None
        } else {
            rbitcoin_net::package_tx_fee_exceeds_max(mp, &tx, txs, max_feerate)
        };
        match over {
            Some(false) => {}
            Some(true) => {
                refused.insert(tx.compute_txid());
                over_max.push(tx);
                continue;
            }
            None => {
                refused.insert(tx.compute_txid());
            }
        }
        eval_txs.push(tx);
    }
    let package_eval = over_max.is_empty();
    PackagePlan {
        tx_results,
        replaced,
        any_fail,
        live,
        eval_txs,
        over_max,
        package_eval,
    }
}

fn submitpackage_apply(
    mp: &MempoolHub,
    plan: PackagePlan,
    outcome: rbitcoin_net::tx_relay::SubmitPackage,
) -> Value {
    let PackagePlan {
        mut tx_results,
        mut replaced,
        mut any_fail,
        live,
        eval_txs,
        over_max,
        package_eval: _,
    } = plan;
    // A `version` member is a Core pre-check failure, which skips package
    // evaluation and its reason.
    let mut reason = outcome.reason.filter(|_| !any_fail);
    for (tx, row) in eval_txs.iter().zip(outcome.rows) {
        match row.result {
            Ok(ok) => {
                mp.note_unbroadcast(ok.txid);
                for old in &ok.replaced {
                    replaced.push(hash_hex_display(&old.to_byte_array()));
                }
                let wtxid = hash_hex_display(&tx.compute_wtxid().to_byte_array());
                tx_results.insert(
                    wtxid.clone(),
                    json!({
                        "txid": hash_hex_display(&ok.txid.to_byte_array()),
                        "vsize": rbitcoin_consensus::policy::vbytes_ceil(ok.weight),
                        "vsize_adjusted": rbitcoin_consensus::policy::vbytes_ceil(ok.weight),
                        "vsize_bip141": tx.vsize(),
                        "fees": submit_fees_json(
                            mp,
                            &ok.txid,
                            ok.fee_sat,
                            ok.weight,
                            &wtxid,
                            row.fee_with.as_deref(),
                        ),
                    }),
                );
            }
            Err(e) => {
                any_fail = true;
                tx_results.insert(
                    hash_hex_display(&tx.compute_wtxid().to_byte_array()),
                    json!({
                        "txid": hash_hex_display(&tx.compute_txid().to_byte_array()),
                        "error": submitpackage_member_error(&e),
                    }),
                );
            }
        }
    }
    // Core `AcceptPackage` rechecks these by txid after `LimitMempoolSize`:
    // the package's trim, or a concurrent replace, may have changed them.
    for tx in &live {
        let txid = tx.compute_txid();
        let wtxid = hash_hex_display(&tx.compute_wtxid().to_byte_array());
        let txid_s = hash_hex_display(&txid.to_byte_array());
        let row = match mp.wtxid_of(&txid) {
            None => {
                any_fail = true;
                reason = None;
                json!({ "txid": txid_s, "error": "mempool full" })
            }
            // Core `DIFFERENT_WITNESS`: the txid is live under another witness.
            Some(other) if other != tx.compute_wtxid() => json!({
                "txid": txid_s,
                "other-wtxid": hash_hex_display(&other.to_byte_array()),
            }),
            Some(_) => match (mp.get_live_meta(&txid), mp.get_live_adjusted_weight(&txid)) {
                (Some((fee, _)), Some(weight)) => json!({
                    "txid": txid_s,
                    "vsize": rbitcoin_consensus::policy::vbytes_ceil(weight),
                    "vsize_adjusted": rbitcoin_consensus::policy::vbytes_ceil(weight),
                    "vsize_bip141": tx.vsize(),
                    "fees": { "base": sat_btc_json(fee as i64) },
                }),
                _ => json!({ "txid": txid_s }),
            },
        };
        tx_results.insert(wtxid, row);
    }
    for tx in over_max {
        any_fail = true;
        tx_results.insert(
            hash_hex_display(&tx.compute_wtxid().to_byte_array()),
            json!({
                "txid": hash_hex_display(&tx.compute_txid().to_byte_array()),
                "error": "max feerate exceeded",
            }),
        );
    }
    let package_msg = if any_fail {
        reason.unwrap_or("transaction failed")
    } else {
        "success"
    };
    json!({
        "package_msg": package_msg,
        "tx-results": tx_results,
        "replaced-transactions": replaced,
    })
}

#[doc(hidden)]
pub fn submitpackage_member_error(e: &impl std::fmt::Display) -> String {
    rbitcoin_net::BroadcastReject::of(e).message
}

pub fn gettxspendingprevout(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["outputs"])?;
    let arr = params
        .get_array(0, "outputs")
        .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "outputs array required"))?;
    let mp = ctx.mempool.as_ref();
    let mut out = Vec::new();
    for v in arr {
        let obj = v
            .as_object()
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "output must be an object"))?;
        let txid = obj
            .get("txid")
            .and_then(|x| x.as_str())
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "txid required"))?;
        let vout = match obj.get("vout") {
            None | Some(Value::Null) => return Err(rpc_error(ERR_TYPE_ERROR, "Missing vout")),
            Some(v @ Value::Number(_)) => v,
            Some(v) => {
                return Err(rpc_error(
                    ERR_TYPE_ERROR,
                    format!(
                        "JSON value of type {} for field vout is not of expected type number",
                        json_type_name(v)
                    ),
                ));
            }
        };
        let vout = u32::try_from(core_json_int::<i32>(vout)?).map_err(|_| {
            rpc_error(
                ERR_INVALID_PARAMETER,
                "Invalid parameter, vout cannot be negative",
            )
        })?;
        let want = parse_hash32_display(txid)?;
        let op = OutPoint {
            txid: Txid::from_byte_array(want),
            vout,
        };
        let mut row = json!({
            "txid": txid,
            "vout": vout,
        });
        if let Some(mp) = mp {
            if let Some(sp) = mp.spending_txid(&op) {
                row["spendingtxid"] = json!(hash_hex_display(&sp.to_byte_array()));
            }
        }
        out.push(row);
    }
    Ok(json!(out))
}

pub fn getorphantxs(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["verbosity"])?;
    let verbosity = match params.get(0, "verbosity") {
        None | Some(Value::Null) => 0i64,
        Some(Value::Bool(_)) => {
            return Err(rpc_error(
                ERR_TYPE_ERROR,
                "Verbosity was boolean but only integer allowed",
            ));
        }
        Some(v) => json_i64(v)
            .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "verbosity must be an integer"))?,
    };
    if !(0..=2).contains(&verbosity) {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!("Invalid verbosity value {verbosity}"),
        ));
    }
    let Some(mp) = ctx.mempool.as_ref() else {
        return Ok(json!([]));
    };
    let snaps = mp.orphan_snapshot();
    if verbosity == 0 {
        let ids: Vec<String> = snaps
            .iter()
            .map(|s| hash_hex_display(&s.tx.compute_txid().to_byte_array()))
            .collect();
        return Ok(json!(ids));
    }
    let mut out = Vec::with_capacity(snaps.len());
    for s in snaps {
        let raw = bitcoin::consensus::encode::serialize(&s.tx);
        let weight = s.tx.weight().to_wu();
        let mut row = json!({
            "txid": hash_hex_display(&s.tx.compute_txid().to_byte_array()),
            "wtxid": hash_hex_display(bitcoin::hashes::sha256d::Hash::hash(&raw).as_byte_array()),
            "bytes": raw.len(),
            "vsize": s.tx.vsize(),
            "vsize_bip141": s.tx.vsize(),
            "weight": weight,
            "from": s.announcers,
        });
        if verbosity == 2 {
            row["hex"] = json!(rbitcoin_primitives::hex_encode(&raw));
        }
        out.push(row);
    }
    Ok(json!(out))
}
