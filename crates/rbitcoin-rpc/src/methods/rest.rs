//! Core REST on the same HTTP server as JSON-RPC.
//!
//! TCP `/rest/` skips Bearer. The unix socket is filesystem auth for every path.

use super::*;
use bitcoin::consensus::encode::serialize_hex;
use bitcoin::consensus::Encodable;
use bitcoin::hashes::Hash;
use rbitcoin_primitives::Height;

#[doc(hidden)]
pub const MAX_REST_HEADERS: u32 = 2000;
#[doc(hidden)]
pub const MAX_GETUTXOS: usize = 15;
/// Core `MEMPOOL_HEIGHT`.
#[doc(hidden)]
pub const MEMPOOL_HEIGHT: u32 = 0x7fff_ffff;

#[derive(Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum RestFmt {
    Bin,
    Hex,
    Json,
}

/// Body encoding after JSON has already returned.
#[doc(hidden)]
pub enum RestWire {
    Bin,
    Hex,
}

#[doc(hidden)]
pub fn rest_wire(fmt: RestFmt) -> Option<RestWire> {
    match fmt {
        RestFmt::Bin => Some(RestWire::Bin),
        RestFmt::Hex => Some(RestWire::Hex),
        RestFmt::Json => None,
    }
}

pub struct RestReply {
    pub status: axum::http::StatusCode,
    pub content_type: &'static str,
    pub body: Vec<u8>,
}

pub fn dispatch_rest(ctx: &RpcContext, path: &str, query: &str, _body: &[u8]) -> RestReply {
    match dispatch_rest_inner(ctx, path, query, None) {
        Ok(r) => r,
        Err(_) => err(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Work queue depth exceeded",
        ),
    }
}

/// Run a REST request while checking `budget` before allocating large JSON
/// bodies (`mempool/contents.json`, `getutxos.json`, `block/<hash>.json`).
/// Returns `Err(need_bytes)` when the held permit must grow before retrying.
#[doc(hidden)]
pub fn dispatch_rest_budgeted(
    ctx: &RpcContext,
    path: &str,
    query: &str,
    _body: &[u8],
    budget: &mut crate::http::RestBuildBudget<'_>,
) -> Result<RestReply, usize> {
    dispatch_rest_inner(ctx, path, query, Some(budget))
}

fn dispatch_rest_inner(
    ctx: &RpcContext,
    path: &str,
    query: &str,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<RestReply, usize> {
    let path = path.split('?').next().unwrap_or(path);
    let rest = path
        .strip_prefix("/rest/")
        .or_else(|| path.strip_prefix("/rest"))
        .unwrap_or(path);
    let rest = rest.trim_start_matches('/');
    let Some((fmt, param)) = split_format(rest) else {
        return Ok(err(
            axum::http::StatusCode::NOT_FOUND,
            "output format not found (available: .bin, .hex, .json)",
        ));
    };
    if let Some(budget) = budget {
        if param == "mempool/contents" && fmt == RestFmt::Json {
            return match mempool_contents_with_budget(ctx, query, Some(budget))? {
                Ok(v) => Ok(json_body(v)),
                Err(r) => Ok(r),
            };
        }
        if param == "getutxos" || param.starts_with("getutxos/") {
            return getutxos_budgeted(ctx, fmt, param, budget);
        }
        if let Some(hash) = param
            .strip_prefix("block/")
            .filter(|_| fmt == RestFmt::Json && !param.starts_with("block/notxdetails/"))
        {
            return block_json_budgeted(ctx, hash, 3, budget);
        }
        if param.starts_with("tx/")
            || param.starts_with("block/")
            || param.starts_with("blockfilter/")
        {
            let fresh = crate::server::rest_reply_estimate_meta(ctx, path, query);
            budget.ensure(fresh)?;
        }
    }
    Ok(match route(ctx, fmt, param, query) {
        Ok(r) => r,
        Err(r) => r,
    })
}

fn mempool_contents_with_budget(
    ctx: &RpcContext,
    query: &str,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<Result<Value, RestReply>, usize> {
    let verbose = match query_flag(query, "verbose", true) {
        Ok(v) => v,
        Err(r) => return Ok(Err(r)),
    };
    let seq = match query_flag(query, "mempool_sequence", false) {
        Ok(v) => v,
        Err(r) => return Ok(Err(r)),
    };
    if verbose && seq {
        return Ok(Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Verbose results cannot contain mempool sequence values. (hint: set \"verbose=false\")",
        )));
    }
    Ok(getrawmempool_with_budget(ctx, verbose, seq, budget)?.map_err(rpc_to_rest))
}

fn block_json_budgeted(
    ctx: &RpcContext,
    hash: &str,
    verbosity: u32,
    budget: &mut crate::http::RestBuildBudget<'_>,
) -> Result<RestReply, usize> {
    let parsed = match parse_hash(hash) {
        Ok(h) => h,
        Err(r) => return Ok(r),
    };
    match chain::getblock_for_rest(ctx, parsed, verbosity, budget)? {
        Ok(v) => Ok(json_body(v)),
        Err(e) => Ok(rpc_to_rest(e)),
    }
}

fn getutxos_budgeted(
    ctx: &RpcContext,
    fmt: RestFmt,
    param: &str,
    budget: &mut crate::http::RestBuildBudget<'_>,
) -> Result<RestReply, usize> {
    match getutxos_with_budget(ctx, fmt, param, Some(budget)) {
        Ok(r) => Ok(r),
        Err(UtxosBudgetErr::Reply(r)) => Ok(r),
        Err(UtxosBudgetErr::NeedBytes(n)) => Err(n),
    }
}

#[doc(hidden)]
pub fn route(
    ctx: &RpcContext,
    fmt: RestFmt,
    param: &str,
    query: &str,
) -> Result<RestReply, RestReply> {
    if param == "chaininfo" {
        return json_only(fmt, || getblockchaininfo(ctx));
    }
    if param == "deploymentinfo" || param.starts_with("deploymentinfo/") {
        let hash = param.strip_prefix("deploymentinfo/").unwrap_or("");
        let params = if hash.is_empty() {
            RpcParams::empty()
        } else {
            RpcParams::positional(vec![json!(hash)])
        };
        return json_only(fmt, || getdeploymentinfo(ctx, &params));
    }
    if let Some(which) = param.strip_prefix("mempool/") {
        if fmt != RestFmt::Json {
            return Err(err(
                axum::http::StatusCode::NOT_FOUND,
                "output format not found (available: json)",
            ));
        }
        if which == "info" {
            return Ok(json_body(getmempoolinfo(ctx)?));
        }
        if which == "contents" {
            return Ok(json_body(mempool_contents(ctx, query)?));
        }
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Invalid URI format. Expected /rest/mempool/<info|contents>.json",
        ));
    }
    if let Some(height) = param.strip_prefix("blockhashbyheight/") {
        return blockhash_by_height(ctx, fmt, height);
    }
    if let Some(rest) = param.strip_prefix("headers/") {
        return headers(ctx, fmt, rest);
    }
    if let Some(hash) = param.strip_prefix("block/notxdetails/") {
        return block(ctx, fmt, hash, 1);
    }
    if let Some(hash) = param.strip_prefix("block/") {
        return block(ctx, fmt, hash, 3);
    }
    if let Some(txid) = param.strip_prefix("tx/") {
        return tx(ctx, fmt, txid);
    }
    if param == "getutxos" || param.starts_with("getutxos/") {
        return getutxos(ctx, fmt, param);
    }
    if let Some(rest) = param.strip_prefix("blockfilter/") {
        return blockfilter(ctx, fmt, rest);
    }
    Err(err(axum::http::StatusCode::NOT_FOUND, "not found"))
}

#[doc(hidden)]
pub fn blockhash_by_height(
    ctx: &RpcContext,
    fmt: RestFmt,
    height: &str,
) -> Result<RestReply, RestReply> {
    let h: u32 = height.parse().map_err(|_| {
        err(
            axum::http::StatusCode::BAD_REQUEST,
            &format!("Invalid height: {height}"),
        )
    })?;
    let tip = ctx.query.tip_height().map(|t| t.0).unwrap_or(0);
    if h > tip {
        return Err(err(
            axum::http::StatusCode::NOT_FOUND,
            "Block height out of range",
        ));
    }
    let (_, rec) = ctx
        .query
        .header_at_height(Height(h))
        .map_err(|e| {
            err(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                &e.to_string(),
            )
        })?
        .ok_or_else(|| {
            err(
                axum::http::StatusCode::NOT_FOUND,
                "Block height out of range",
            )
        })?;
    let display = hash_hex_display(&rec.hash);
    match fmt {
        RestFmt::Bin => Ok(bin_body(rec.hash.to_vec())),
        RestFmt::Hex => Ok(hex_body(&display)),
        RestFmt::Json => Ok(json_body(json!({ "blockhash": display }))),
    }
}

fn rest_internal_err(e: impl std::fmt::Display) -> RestReply {
    err(
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        &e.to_string(),
    )
}

fn parse_headers_request(rest: &str) -> Result<(u32, [u8; 32], &str), RestReply> {
    let (count_s, hash) = rest.split_once('/').ok_or_else(|| {
        err(
            axum::http::StatusCode::BAD_REQUEST,
            "Invalid URI format. Expected /rest/headers/<count>/<hash>",
        )
    })?;
    let count: u32 = count_s.parse().unwrap_or(0);
    if !(1..=MAX_REST_HEADERS).contains(&count) {
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            &format!(
                "Header count is invalid or out of acceptable range (1-{MAX_REST_HEADERS}): {count_s}"
            ),
        ));
    }
    Ok((count, parse_hash(hash)?, hash))
}

struct CollectedHeader {
    view: rbitcoin_query::ChainView,
    rec: rbitcoin_store::HeaderRecord,
    hdr: bitcoin::block::Header,
}

fn collect_chained_headers(
    ctx: &RpcContext,
    start_view: rbitcoin_query::ChainView,
    first_rec: rbitcoin_store::HeaderRecord,
    count: u32,
) -> Result<Vec<CollectedHeader>, RestReply> {
    let first_hdr = ctx
        .query
        .wire_header_from_record(&first_rec)
        .map_err(rest_internal_err)?;
    let mut prev_fk = start_view.header_fk;
    let mut prev_hash = start_view.hash;
    let start_height = start_view.height;
    let mut out = vec![CollectedHeader {
        view: start_view,
        rec: first_rec,
        hdr: first_hdr,
    }];
    for offset in 1..count {
        #[cfg(debug_assertions)]
        if offset == 1 {
            super::chain::fire_chain_view_hook(ctx, super::chain::ChainViewHookPoint::BeforeRead);
        }
        let Some(h) = start_height.0.checked_add(offset) else {
            break;
        };
        let Some((fk, rec)) = ctx
            .query
            .header_at_height(Height(h))
            .map_err(rest_internal_err)?
        else {
            break;
        };
        if rec.prev_fk != prev_fk {
            break;
        }
        let hdr = ctx
            .query
            .wire_header_from_record_prev(&rec, Some(prev_hash))
            .map_err(rest_internal_err)?;
        prev_fk = fk;
        prev_hash = rec.hash;
        out.push(CollectedHeader {
            view: rbitcoin_query::ChainView {
                height: Height(h),
                hash: rec.hash,
                header_fk: fk,
            },
            rec,
            hdr,
        });
    }
    Ok(out)
}

fn rest_header_link_state(
    headers: &[CollectedHeader],
    idx: usize,
    active: Option<super::chain::ActiveViewTail>,
) -> (i64, Option<String>) {
    let Some(tail) = active else {
        return (-1, None);
    };
    let confirmations = i64::from(
        tail.tip
            .saturating_sub(headers[idx].view.height.0)
            .saturating_add(1),
    );
    let next = headers
        .get(idx + 1)
        .map(|h| h.view.hash)
        .or(tail.next_hash)
        .map(|h| hash_hex_display(&h));
    (confirmations, next)
}

fn encode_rest_headers_json(
    ctx: &RpcContext,
    headers: &[CollectedHeader],
) -> Result<RestReply, RestReply> {
    let (Some(first), Some(last)) = (headers.first(), headers.last()) else {
        return Ok(json_body(json!([])));
    };
    let mut work = work_through_height(ctx, first.view.height);
    let active = ctx
        .confirm_active_view(&last.view)
        .map_err(rest_internal_err)?;
    if active.is_none() {
        work = header_base_work(ctx, &first.view, &first.rec)?;
    }
    let mut items = Vec::with_capacity(headers.len());
    for (idx, item) in headers.iter().enumerate() {
        if idx > 0 {
            work = sum_header_work([work, item.hdr.work()]);
        }
        let chainwork = rbitcoin_primitives::hex_encode(work.to_be_bytes());
        let prev = (!item.rec.prev_fk.is_null())
            .then(|| hash_hex_display(&item.hdr.prev_blockhash.to_byte_array()));
        let (confirmations, next) = rest_header_link_state(headers, idx, active);
        items.push(verbose_header_from_record(
            ctx,
            &item.rec,
            HeaderJsonFields {
                header_fk: item.view.header_fk,
                height: item.view.height,
                prev_hash: prev.as_deref(),
                chainwork: &chainwork,
                confirmations,
                nextblockhash: next.as_deref(),
            },
        )?);
    }
    Ok(json_body(json!(items)))
}

fn encode_rest_headers(
    ctx: &RpcContext,
    fmt: RestFmt,
    headers: &[CollectedHeader],
) -> Result<RestReply, RestReply> {
    let Some(wire) = rest_wire(fmt) else {
        return encode_rest_headers_json(ctx, headers);
    };
    let mut raw = Vec::with_capacity(headers.len() * 80);
    for item in headers {
        raw.extend_from_slice(&bitcoin::consensus::serialize(&item.hdr));
    }
    match wire {
        RestWire::Bin => Ok(bin_body(raw)),
        RestWire::Hex => Ok(hex_body(&rbitcoin_primitives::hex_encode(&raw))),
    }
}

#[doc(hidden)]
pub fn headers(ctx: &RpcContext, fmt: RestFmt, rest: &str) -> Result<RestReply, RestReply> {
    let (count, start, hash) = parse_headers_request(rest)?;
    let (view, first_rec) = ctx
        .query
        .pin_active_header(&start)
        .map_err(rest_internal_err)?
        .ok_or_else(|| {
            err(
                axum::http::StatusCode::BAD_REQUEST,
                &format!("Invalid hash: {hash}"),
            )
        })?;
    let chain = collect_chained_headers(ctx, view, first_rec, count)?;
    encode_rest_headers(ctx, fmt, &chain)
}

#[doc(hidden)]
pub fn block(
    ctx: &RpcContext,
    fmt: RestFmt,
    hash: &str,
    verbosity: u32,
) -> Result<RestReply, RestReply> {
    let parsed = parse_hash(hash)?;
    let Some(wire) = rest_wire(fmt) else {
        let params = RpcParams::positional(vec![json!(hash), json!(verbosity)]);
        return Ok(json_body(getblock(ctx, &params)?));
    };
    let blk = match ctx.query.reconstruct_archived_block(&parsed) {
        Ok(Some(blk)) => Arc::new(blk),
        Ok(None) => {
            let typed = bitcoin::BlockHash::from_byte_array(parsed);
            ctx.chain.held_body(&typed).ok_or_else(|| {
                err(
                    axum::http::StatusCode::NOT_FOUND,
                    &format!("{hash} not found"),
                )
            })?
        }
        Err(rbitcoin_store::StoreError::Pruned { .. }) => {
            return Err(err(
                axum::http::StatusCode::NOT_FOUND,
                &format!("{hash} not available (pruned data)"),
            ));
        }
        Err(e) => {
            return Err(err(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                &e.to_string(),
            ));
        }
    };
    if blk.block_hash().to_byte_array() != parsed {
        return Err(err(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "reconstruct hash mismatch",
        ));
    }
    let mut raw = Vec::new();
    blk.consensus_encode(&mut raw).map_err(|_| {
        err(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "block encode",
        )
    })?;
    match wire {
        RestWire::Bin => Ok(bin_body(raw)),
        RestWire::Hex => Ok(hex_body(&rbitcoin_primitives::hex_encode(&raw))),
    }
}

#[doc(hidden)]
pub fn tx(ctx: &RpcContext, fmt: RestFmt, txid: &str) -> Result<RestReply, RestReply> {
    let want = parse_hash(txid)?;
    if want == genesis_coinbase_txid(ctx) {
        return Err(err(
            axum::http::StatusCode::NOT_FOUND,
            &format!("{txid} not found"),
        ));
    }
    let Some(wire) = rest_wire(fmt) else {
        let params = RpcParams::positional(vec![json!(txid), json!(true)]);
        return Ok(json_body(map_tx_missing(
            txid,
            getrawtransaction(ctx, &params),
        )?));
    };
    let Some(hit) = locate_raw_tx(ctx, want).map_err(rpc_to_rest)? else {
        return Err(err(
            axum::http::StatusCode::NOT_FOUND,
            &format!("{txid} not found"),
        ));
    };
    let tx = hit.tx();
    match wire {
        RestWire::Bin => Ok(bin_body(bitcoin::consensus::serialize(tx))),
        RestWire::Hex => Ok(hex_body(&serialize_hex(tx))),
    }
}

fn parse_utxo_specs(specs: &[&str]) -> Result<Vec<([u8; 32], u32)>, RestReply> {
    let mut outpoints = Vec::with_capacity(specs.len());
    for spec in specs {
        let (txid, n) = spec
            .rsplit_once('-')
            .ok_or_else(|| err(axum::http::StatusCode::BAD_REQUEST, "Parse error"))?;
        let n: u32 = n
            .parse()
            .map_err(|_| err(axum::http::StatusCode::BAD_REQUEST, "Parse error"))?;
        outpoints.push((parse_hash(txid)?, n));
    }
    Ok(outpoints)
}

enum UtxosBudgetErr {
    Reply(RestReply),
    NeedBytes(usize),
}

#[doc(hidden)]
pub fn getutxos(ctx: &RpcContext, fmt: RestFmt, param: &str) -> Result<RestReply, RestReply> {
    getutxos_with_budget(ctx, fmt, param, None).map_err(|e| match e {
        UtxosBudgetErr::Reply(r) => r,
        UtxosBudgetErr::NeedBytes(_) => err(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Work queue depth exceeded",
        ),
    })
}

fn getutxos_with_budget(
    ctx: &RpcContext,
    fmt: RestFmt,
    param: &str,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<RestReply, UtxosBudgetErr> {
    if fmt != RestFmt::Json {
        return Err(UtxosBudgetErr::Reply(err(
            axum::http::StatusCode::NOT_FOUND,
            "output format not found (available: json)",
        )));
    }
    let rest = param.strip_prefix("getutxos").unwrap_or("");
    let rest = rest.trim_start_matches('/');
    if rest.is_empty() {
        return Err(UtxosBudgetErr::Reply(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Error: empty request",
        )));
    }
    let mut parts = rest.split('/').filter(|s| !s.is_empty());
    let mut check_mempool = false;
    let mut specs = Vec::new();
    if let Some(first) = parts.next() {
        if first == "checkmempool" {
            check_mempool = true;
        } else {
            specs.push(first);
        }
    }
    specs.extend(parts);
    if specs.is_empty() {
        return Err(UtxosBudgetErr::Reply(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Error: empty request",
        )));
    }
    if specs.len() > MAX_GETUTXOS {
        return Err(UtxosBudgetErr::Reply(err(
            axum::http::StatusCode::BAD_REQUEST,
            &format!(
                "Error: max outpoints exceeded (max: {MAX_GETUTXOS}, tried: {})",
                specs.len()
            ),
        )));
    }
    let outpoints = parse_utxo_specs(&specs).map_err(UtxosBudgetErr::Reply)?;
    let batch = match chain::lookup_utxos_pinned(ctx, &outpoints, check_mempool) {
        Ok(batch) => batch,
        Err(chain::UtxoLookupError::Empty) => {
            return Err(UtxosBudgetErr::Reply(err(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "no tip",
            )));
        }
        Err(chain::UtxoLookupError::Busy(msg)) => {
            return Err(UtxosBudgetErr::Reply(err(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                msg,
            )));
        }
        Err(chain::UtxoLookupError::Rpc(e)) => {
            return Err(UtxosBudgetErr::Reply(rpc_to_rest(e)));
        }
    };
    if let Some(b) = budget {
        let need = batch.coins.iter().fold(1024usize, |acc, c| {
            acc.saturating_add(c.as_ref().map_or(0usize, |txo| {
                txo.script.len().saturating_mul(32).saturating_add(1024)
            }))
        });
        b.ensure(need).map_err(UtxosBudgetErr::NeedBytes)?;
    }
    let net = rpc_btc_network(ctx.network);
    let mut bitmap = String::with_capacity(batch.coins.len());
    let mut utxos = Vec::new();
    for coin in batch.coins {
        let Some(coin) = coin else {
            bitmap.push('0');
            continue;
        };
        bitmap.push('1');
        utxos.push(json!({
            "height": coin.height.unwrap_or(MEMPOOL_HEIGHT),
            "value": sat_btc_json(coin.value as i64),
            "scriptPubKey": script_pubkey_json(&coin.script, net),
        }));
    }
    Ok(json_body(json!({
        "chainHeight": batch.view.height.0,
        "chaintipHash": hash_hex_display(&batch.view.hash),
        "bitmap": bitmap,
        "utxos": utxos,
    })))
}

#[doc(hidden)]
pub fn blockfilter(ctx: &RpcContext, fmt: RestFmt, rest: &str) -> Result<RestReply, RestReply> {
    let (filtertype, hash) = rest.split_once('/').ok_or_else(|| {
        err(
            axum::http::StatusCode::BAD_REQUEST,
            "Invalid URI format. Expected /rest/blockfilter/<filtertype>/<blockhash>",
        )
    })?;
    if filtertype != "basic" {
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            &format!("Unknown filtertype {filtertype}"),
        ));
    }
    if !ctx.query.block_filter_enabled() {
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Index is not enabled for filtertype basic",
        ));
    }
    let parsed = parse_hash(hash)?;
    let body = match ctx
        .query
        .sealed_basic_filter_for_hash(&parsed)
        .map_err(|e| {
            err(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                &e.to_string(),
            )
        })? {
        rbitcoin_query::block_filter::SealedBasicFilter::Found { body, .. } => body,
        rbitcoin_query::block_filter::SealedBasicFilter::NotActive => {
            return Err(err(
                axum::http::StatusCode::NOT_FOUND,
                &format!("{hash} not found"),
            ));
        }
        rbitcoin_query::block_filter::SealedBasicFilter::StillIndexing => {
            return Err(err(
                axum::http::StatusCode::NOT_FOUND,
                rbitcoin_query::block_filter::FILTER_STILL_INDEXING,
            ));
        }
    };
    match fmt {
        RestFmt::Json => Ok(json_body(
            json!({ "filter": rbitcoin_primitives::hex_encode(&body) }),
        )),
        RestFmt::Bin | RestFmt::Hex => {
            let raw = serialize_rest_filter(&parsed, &body);
            if fmt == RestFmt::Bin {
                Ok(bin_body(raw))
            } else {
                Ok(hex_body(&rbitcoin_primitives::hex_encode(&raw)))
            }
        }
    }
}

/// Core `BlockFilter` wire: type byte, internal block hash, compact-size filter.
#[doc(hidden)]
pub fn serialize_rest_filter(hash: &[u8; 32], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 32 + body.len() + 3);
    out.push(0);
    out.extend_from_slice(hash);
    let _ = bitcoin::consensus::encode::VarInt(body.len() as u64).consensus_encode(&mut out);
    out.extend_from_slice(body);
    out
}

#[doc(hidden)]
pub fn mempool_contents(ctx: &RpcContext, query: &str) -> Result<Value, RestReply> {
    match mempool_contents_with_budget(ctx, query, None) {
        Ok(res) => res,
        Err(_) => Err(err(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Work queue depth exceeded",
        )),
    }
}

#[doc(hidden)]
pub fn query_flag(query: &str, name: &str, default: bool) -> Result<bool, RestReply> {
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != name {
            continue;
        }
        return match v {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(err(
                axum::http::StatusCode::BAD_REQUEST,
                &format!("The \"{name}\" query parameter must be either \"true\" or \"false\"."),
            )),
        };
    }
    Ok(default)
}

#[doc(hidden)]
pub fn map_tx_missing(txid: &str, r: Result<Value, Value>) -> Result<Value, RestReply> {
    r.map_err(|e| tx_missing_reply(txid, e))
}

fn tx_missing_reply(txid: &str, e: Value) -> RestReply {
    let msg = rpc_message(&e);
    if msg.contains("No such mempool") || msg.contains("not found") {
        err(
            axum::http::StatusCode::NOT_FOUND,
            &format!("{txid} not found"),
        )
    } else {
        rpc_to_rest(e)
    }
}

/// A JSON-only REST reply. Another format is refused before `v` runs.
#[doc(hidden)]
pub fn json_only(
    fmt: RestFmt,
    v: impl FnOnce() -> Result<Value, Value>,
) -> Result<RestReply, RestReply> {
    if fmt != RestFmt::Json {
        return Err(err(
            axum::http::StatusCode::NOT_FOUND,
            "output format not found (available: json)",
        ));
    }
    Ok(json_body(v()?))
}

#[doc(hidden)]
pub fn parse_hash(hex: &str) -> Result<[u8; 32], RestReply> {
    parse_hash32_display(hex).map_err(|_| {
        err(
            axum::http::StatusCode::BAD_REQUEST,
            &format!("Invalid hash: {hex}"),
        )
    })
}

#[doc(hidden)]
pub fn split_format(path: &str) -> Option<(RestFmt, &str)> {
    let (param, suffix) = path.rsplit_once('.')?;
    let fmt = match suffix {
        "bin" => RestFmt::Bin,
        "hex" => RestFmt::Hex,
        "json" => RestFmt::Json,
        _ => return None,
    };
    Some((fmt, param))
}

#[doc(hidden)]
pub fn json_body(v: Value) -> RestReply {
    let mut s = v.to_string();
    s.push('\n');
    RestReply {
        status: axum::http::StatusCode::OK,
        content_type: "application/json",
        body: s.into_bytes(),
    }
}

#[doc(hidden)]
pub fn hex_body(hex: &str) -> RestReply {
    let mut s = hex.to_string();
    if !s.ends_with('\n') {
        s.push('\n');
    }
    RestReply {
        status: axum::http::StatusCode::OK,
        content_type: "text/plain",
        body: s.into_bytes(),
    }
}

#[doc(hidden)]
pub fn bin_body(raw: Vec<u8>) -> RestReply {
    RestReply {
        status: axum::http::StatusCode::OK,
        content_type: "application/octet-stream",
        body: raw,
    }
}

#[doc(hidden)]
pub fn err(status: axum::http::StatusCode, msg: &str) -> RestReply {
    RestReply {
        status,
        content_type: "text/plain",
        body: format!("{msg}\n").into_bytes(),
    }
}

#[doc(hidden)]
pub fn rpc_message(err: &Value) -> String {
    err.get("message")
        .and_then(|m| m.as_str())
        .unwrap_or("error")
        .to_string()
}

#[doc(hidden)]
pub fn rpc_to_rest(v: Value) -> RestReply {
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(ERR_MISC);
    let msg = rpc_message(&v);
    let status = if code == ERR_INVALID_ADDRESS_OR_KEY || msg.contains("not found") {
        axum::http::StatusCode::NOT_FOUND
    } else if code == ERR_INVALID_PARAMETER || code == ERR_INVALID_PARAMS || code == ERR_TYPE_ERROR
    {
        axum::http::StatusCode::BAD_REQUEST
    } else {
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    };
    err(status, &msg)
}

impl From<Value> for RestReply {
    fn from(v: Value) -> Self {
        rpc_to_rest(v)
    }
}
