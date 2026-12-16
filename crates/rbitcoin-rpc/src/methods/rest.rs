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
    let path = path.split('?').next().unwrap_or(path);
    let rest = path
        .strip_prefix("/rest/")
        .or_else(|| path.strip_prefix("/rest"))
        .unwrap_or(path);
    let rest = rest.trim_start_matches('/');
    let Some((fmt, param)) = split_format(rest) else {
        return err(
            axum::http::StatusCode::NOT_FOUND,
            "output format not found (available: .bin, .hex, .json)",
        );
    };
    match route(ctx, fmt, param, query) {
        Ok(r) => r,
        Err(r) => r,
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
        return block(ctx, fmt, hash, 2);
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

#[cfg(debug_assertions)]
type RestHook = Box<dyn FnOnce(&RpcContext)>;

#[cfg(debug_assertions)]
thread_local! {
    static BEFORE_REST_HEADER_CONTINUE: std::cell::RefCell<Option<RestHook>> =
        const { std::cell::RefCell::new(None) };
    static BEFORE_REST_HEADERS_ENCODE: std::cell::RefCell<Option<RestHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `f` once in the next `rest::headers` on this thread before reading the
/// second header in the batch.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn before_next_rest_header_continue(f: impl FnOnce(&RpcContext) + 'static) {
    BEFORE_REST_HEADER_CONTINUE.with(|h| *h.borrow_mut() = Some(Box::new(f)));
}

/// Run `f` once in the next `rest::headers` on this thread after collecting
/// the linked header batch and before encoding the reply.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn before_next_rest_headers_encode(f: impl FnOnce(&RpcContext) + 'static) {
    BEFORE_REST_HEADERS_ENCODE.with(|h| *h.borrow_mut() = Some(Box::new(f)));
}

#[cfg(debug_assertions)]
fn fire_before_rest_header_continue(ctx: &RpcContext) {
    if let Some(f) = BEFORE_REST_HEADER_CONTINUE.with(|slot| slot.borrow_mut().take()) {
        f(ctx);
    }
}

#[cfg(debug_assertions)]
fn fire_before_rest_headers_encode(ctx: &RpcContext) {
    if let Some(f) = BEFORE_REST_HEADERS_ENCODE.with(|slot| slot.borrow_mut().take()) {
        f(ctx);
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
    height: Height,
    fk: rbitcoin_primitives::Fk,
    rec: rbitcoin_store::HeaderRecord,
    hdr: bitcoin::block::Header,
}

fn collect_chained_headers(
    ctx: &RpcContext,
    start_height: Height,
    first_fk: rbitcoin_primitives::Fk,
    first_rec: rbitcoin_store::HeaderRecord,
    count: u32,
) -> Result<Vec<CollectedHeader>, RestReply> {
    let first_hdr = ctx
        .query
        .wire_header_from_record(&first_rec)
        .map_err(rest_internal_err)?;
    let mut prev_fk = first_fk;
    let mut prev_hash = first_rec.hash;
    let mut out = vec![CollectedHeader {
        height: start_height,
        fk: first_fk,
        rec: first_rec,
        hdr: first_hdr,
    }];
    for offset in 1..count {
        #[cfg(debug_assertions)]
        if offset == 1 {
            fire_before_rest_header_continue(ctx);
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
            height: Height(h),
            fk,
            rec,
            hdr,
        });
    }
    Ok(out)
}

#[derive(Clone, Copy)]
struct ActiveBatchTail {
    tip: u32,
    next_after_last: Option<[u8; 32]>,
}

fn batch_active_tail(
    ctx: &RpcContext,
    last: &CollectedHeader,
) -> Result<Option<ActiveBatchTail>, RestReply> {
    let slots = ctx
        .query
        .slots_around(last.height)
        .map_err(rest_internal_err)?;
    let child_matches = slots
        .next
        .as_ref()
        .is_none_or(|next| next.prev_fk == last.fk);
    if slots.at != Some(last.fk) || !child_matches {
        return Ok(None);
    }
    let tip = slots.tip.map_or(0, |h| h.0);
    Ok(Some(ActiveBatchTail {
        tip,
        next_after_last: slots.next.map(|next| next.hash),
    }))
}

fn rest_header_link_state(
    headers: &[CollectedHeader],
    idx: usize,
    active: Option<ActiveBatchTail>,
) -> (i64, Option<String>) {
    let Some(tail) = active else {
        return (-1, None);
    };
    let confirmations = i64::from(
        tail.tip
            .saturating_sub(headers[idx].height.0)
            .saturating_add(1),
    );
    let next = headers
        .get(idx + 1)
        .map(|h| h.rec.hash)
        .or(tail.next_after_last)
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
    let mut work = work_through_height(ctx, first.height);
    let active = batch_active_tail(ctx, last)?;
    if active.is_none() {
        work = header_base_work(ctx, first.height, first.fk, &first.rec)?;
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
                header_fk: item.fk,
                height: item.height,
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
    #[cfg(debug_assertions)]
    fire_before_rest_headers_encode(ctx);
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
    let chain = collect_chained_headers(ctx, view.height, view.header_fk, first_rec, count)?;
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
            ctx.chain
                .as_ref()
                .and_then(|c| c.held_body(&typed))
                .ok_or_else(|| {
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

#[doc(hidden)]
pub fn getutxos(ctx: &RpcContext, fmt: RestFmt, param: &str) -> Result<RestReply, RestReply> {
    if fmt != RestFmt::Json {
        return Err(err(
            axum::http::StatusCode::NOT_FOUND,
            "output format not found (available: json)",
        ));
    }
    let rest = param.strip_prefix("getutxos").unwrap_or("");
    let rest = rest.trim_start_matches('/');
    if rest.is_empty() {
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Error: empty request",
        ));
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
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Error: empty request",
        ));
    }
    if specs.len() > MAX_GETUTXOS {
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            &format!(
                "Error: max outpoints exceeded (max: {MAX_GETUTXOS}, tried: {})",
                specs.len()
            ),
        ));
    }
    let outpoints = parse_utxo_specs(&specs)?;
    let batch = match chain::lookup_utxos_pinned(ctx, &outpoints, check_mempool) {
        Ok(batch) => batch,
        Err(chain::UtxoLookupError::Empty) => {
            return Err(err(axum::http::StatusCode::INTERNAL_SERVER_ERROR, "no tip"));
        }
        Err(chain::UtxoLookupError::Busy(msg)) => {
            return Err(err(axum::http::StatusCode::SERVICE_UNAVAILABLE, msg));
        }
        Err(chain::UtxoLookupError::Rpc(e)) => return Err(rpc_to_rest(e)),
    };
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
    let verbose = query_flag(query, "verbose", true)?;
    let seq = query_flag(query, "mempool_sequence", false)?;
    if verbose && seq {
        return Err(err(
            axum::http::StatusCode::BAD_REQUEST,
            "Verbose results cannot contain mempool sequence values. (hint: set \"verbose=false\")",
        ));
    }
    let mut named = serde_json::Map::new();
    named.insert("verbose".into(), json!(verbose));
    named.insert("mempool_sequence".into(), json!(seq));
    getrawmempool(ctx, &RpcParams::named(named)).map_err(rpc_to_rest)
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
