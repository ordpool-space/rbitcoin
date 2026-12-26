use super::*;
use bitcoin::consensus::{deserialize, Encodable};
use bitcoin::hashes::Hash;
use bitcoin::{Block, BlockHash, ScriptBuf, Txid};
use rbitcoin_primitives::{median_time_past_times, Fk, Height, MedianWindow};

use serde_json::{json, Value};

#[doc(hidden)]
pub fn wait_chain_tip(ctx: &RpcContext) {
    ctx.chain.wait_tip_stable_for_rpc();
}

/// The block a `hash_or_height` argument names.
pub(crate) enum HashOrHeight {
    /// On the active chain. `hash` is set when the caller named a hash.
    Active {
        height: Height,
        hash: Option<[u8; 32]>,
    },
    /// A known header that is not on the active chain.
    OffChain,
}

/// Core v32.1 `ParseHashOrHeight`, shared by `getblockstats` and
/// `gettxoutsetinfo`. A JSON number is an `int` height at or below `tip`;
/// anything else is a block hash read the way `ParseHashV` reads one.
pub(crate) fn parse_hash_or_height(
    ctx: &RpcContext,
    v: &Value,
    tip: u32,
) -> Result<HashOrHeight, Value> {
    if v.is_number() {
        let height = core_json_int::<i32>(v)?;
        let Ok(height) = u32::try_from(height) else {
            return Err(rpc_error(
                ERR_INVALID_PARAMETER,
                format!("Target block height {height} is negative"),
            ));
        };
        if height > tip {
            return Err(rpc_error(
                ERR_INVALID_PARAMETER,
                format!("Target block height {height} after current tip {tip}"),
            ));
        }
        return Ok(HashOrHeight::Active {
            height: Height(height),
            hash: None,
        });
    }
    let hash = parse_hash_or_height_hex(v)?;
    let query_err = |e| map_query(e, ERR_MISC, "header read failed");
    if let Some(height) = ctx.query.height_of_hash(&hash).map_err(query_err)? {
        return Ok(HashOrHeight::Active {
            height,
            hash: Some(hash),
        });
    }
    if ctx
        .query
        .get_header_by_hash(&hash)
        .map_err(query_err)?
        .is_some()
    {
        return Ok(HashOrHeight::OffChain);
    }
    Err(rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "Block not found"))
}

/// Core `ParseHashV(v, "hash_or_height")`: a string of exactly 64 hex
/// characters in either case, with no `0x` prefix. The length is in bytes.
fn parse_hash_or_height_hex(v: &Value) -> Result<[u8; 32], Value> {
    let Value::String(s) = v else {
        return Err(rpc_error(
            ERR_TYPE_ERROR,
            format!(
                "JSON value of type {} is not of expected type string",
                json_type_name(v)
            ),
        ));
    };
    if s.len() != 64 {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!(
                "hash_or_height must be of length 64 (not {}, for '{s}')",
                s.len()
            ),
        ));
    }
    if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            format!("hash_or_height must be hexadecimal string (not '{s}')"),
        ));
    }
    parse_hash32_display(s)
}

/// `listseqsigwitpins` — block hashes in height order.
pub fn listseqsigwitpins(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&[])?;
    let hashes: Vec<String> = ctx
        .query
        .seqsigwit_pin_hashes()
        .iter()
        .map(hash_hex_display)
        .collect();
    Ok(json!(hashes))
}

/// One argument: a display-order block hash, or a decimal height that is
/// not 64 characters. A missing pin is an error.
pub fn unpinseqsigwit(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash"])?;
    let arg = params.req_str(0, "blockhash")?;
    let (height, expect) = pin_arg_height(ctx, arg)?;
    let removed = match ctx.query.request_seqsigwit_unpin(height, expect) {
        Ok(removed) => removed,
        Err(rbitcoin_store::StoreError::Cancelled(_)) if !ctx.query.confirm_write_attached() => {
            rbitcoin_net::tip_accept::run_on_tip_accept(|| {
                ctx.query.unpin_seqsigwit_pin(height, expect)
            })
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        }
        Err(e) => return Err(rpc_error(ERR_MISC, e.to_string())),
    };
    if !removed {
        return Err(rpc_error(
            ERR_INVALID_ADDRESS_OR_KEY,
            "Seqsigwit pin not found",
        ));
    }
    Ok(json!(true))
}

/// The pinned height `arg` names, and the block when `arg` is a hash: the
/// unpin then removes only that block's pin.
fn pin_arg_height(ctx: &RpcContext, arg: &str) -> Result<(u32, Option<[u8; 32]>), Value> {
    let hash = arg.len() == 64 && arg.bytes().all(|b| b.is_ascii_hexdigit());
    if hash {
        let bytes = parse_hash32_display(arg)?;
        return ctx
            .query
            .seqsigwit_pin_height_of(&bytes)
            .map(|h| (h, Some(bytes)))
            .ok_or_else(|| rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "Seqsigwit pin not found"));
    }
    if !arg.is_empty() && arg.bytes().all(|b| b.is_ascii_digit()) {
        return arg
            .parse::<u32>()
            .map(|h| (h, None))
            .map_err(|_| rpc_error(ERR_INVALID_PARAMETER, "Block height out of range"));
    }
    Err(rpc_error(
        ERR_INVALID_PARAMETER,
        "blockhash must be a block hash or a height",
    ))
}

pub(crate) const RECEIVED_TIP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

pub(crate) fn received_tip_error(e: rbitcoin_net::NetError) -> Value {
    rpc_error(ERR_MISC, format!("waiting for received blocks: {e}"))
}

/// Received mode requires a published pair. A missing publication during
/// recovery must not look like genesis or fall back to a separate store read.
fn received_tip(ctx: &RpcContext) -> Result<Option<(String, u32)>, Value> {
    let snap = if super::http_wait_satisfied() {
        super::take_http_wait_snap().transpose()?
    } else {
        ctx.chain
            .wait_received_tip_for_rpc(RECEIVED_TIP_TIMEOUT)
            .map_err(received_tip_error)?;
        if !ctx.chain.rpc_wait_received_blocks() {
            return Ok(None);
        }
        ctx.query
            .published_tip()
            .map(|tip| (hash_hex_display(&tip.hash), tip.height))
    };
    snap.map(Some)
        .ok_or_else(|| rpc_error(ERR_MISC, "tip unavailable"))
}

pub fn getblockcount(ctx: &RpcContext) -> Result<Value, Value> {
    if let Some((_, height)) = received_tip(ctx)? {
        return Ok(json!(height));
    }
    let h = ctx.query.tip_height().map(|h| h.0).unwrap_or(0);
    Ok(json!(h))
}

pub fn getbestblockhash(ctx: &RpcContext) -> Result<Value, Value> {
    if let Some((hash, _)) = received_tip(ctx)? {
        return Ok(json!(hash));
    }
    tip_hash_height(ctx).map(|(hash, _)| json!(hash))
}

pub fn getblockhash(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["height"])?;
    let out_of_range = || rpc_error(ERR_INVALID_PARAMETER, "Block height out of range");
    let height =
        u32::try_from(params.req_core_int::<i32>(0, "height")?).map_err(|_| out_of_range())?;
    let (_, rec) = ctx
        .query
        .header_at_height(Height(height))
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        .ok_or_else(out_of_range)?;
    Ok(json!(hash_hex_display(&rec.hash)))
}

/// Live hub latch, not a tip-follow copy: `feature_maxtipage` asserts
/// immediately after `sync_all`, before any 50ms tick.
pub(crate) fn in_ibd(ctx: &RpcContext) -> bool {
    ctx.chain.in_ibd()
}

/// Core `getblockchaininfo`. The tip fields describe one block, as Core's
/// under `cs_main`.
pub fn getblockchaininfo(ctx: &RpcContext) -> Result<Value, Value> {
    let at_tip = ctx.query.tip_height().map(|_| {
        ctx.pinned_chain_read(|view, rec| {
            let mediantime = rbitcoin_query::median_time_past(ctx.query.as_ref(), view.height)
                .unwrap_or(rec.timestamp);
            Ok((mediantime, chainwork_hex(ctx, Some(view.height))))
        })
    });
    let (tip, best, time, mediantime, chainwork, bits) = match at_tip.transpose()? {
        Some((view, rec, (mediantime, chainwork))) => (
            view.height.0,
            hash_hex_display(&view.hash),
            rec.timestamp,
            mediantime,
            chainwork,
            Some(rec.bits),
        ),
        None => (0, String::new(), 0, 0, chainwork_hex(ctx, None), None),
    };
    let headers = ctx.chain.best_header_height();
    let verificationprogress = if headers == 0 {
        1.0
    } else {
        (tip as f64 / headers as f64).clamp(0.0, 1.0)
    };
    let mut info = json!({
        "chain": chain_name(ctx.network),
        "blocks": tip,
        "headers": headers,
        "bestblockhash": best,
        "difficulty": core_f64_json(bits.map_or(0.0, difficulty_from_bits)),
        "time": time,
        "mediantime": mediantime,
        "verificationprogress": verificationprogress,
        "initialblockdownload": in_ibd(ctx),
        "chainwork": chainwork,
        "size_on_disk": ctx.query.store().datadir_bytes(),
        "pruned": ctx.query.prune_seqsigwit(),
        "seqsigwit_keep_heights": ctx.query.seqsigwit_keep_heights(),
        "seqsigwit_pins": ctx.query.seqsigwit_pin_count(),
        "warnings": rpc_warnings(ctx),
    });
    if let Some(challenge) = signet_challenge_hex(ctx) {
        info["signet_challenge"] = json!(challenge);
    }
    if let Some(h) = ctx.query.pruneheight() {
        info["pruneheight"] = json!(h.0);
    }
    if let Some(bits) = bits {
        info["bits"] = json!(format!("{bits:08x}"));
        info["target"] = json!(target_hex(bits));
    }
    Ok(info)
}

/// Bitcoin Core includes `signet_challenge` only on signet.
pub fn signet_challenge_hex(ctx: &RpcContext) -> Option<String> {
    if ctx.network != Network::Signet {
        return None;
    }
    let script = ctx
        .chain
        .params
        .signet_challenge
        .clone()
        .unwrap_or_else(rbitcoin_consensus::default_signet_challenge);
    Some(rbitcoin_primitives::hex_encode(script.as_bytes()))
}

pub fn rpc_warnings(ctx: &RpcContext) -> Vec<String> {
    let who = ctx.peers.trust_peer_label();
    let mut w = rbitcoin_net::versionbit_warning_strings(
        ctx.query.as_ref(),
        ctx.network,
        &super::ctx_params(ctx),
    );
    if let Some(line) = rbitcoin_net::trust_warning_line(ctx.query.as_ref(), who.as_deref()) {
        w.push(line);
    }
    w
}

/// Difficulty relative to the max target.
///
/// Matches Core `GetDifficulty` when every mantissa bit lands inside the
/// 256-bit target. The mantissa is at most `0x7fffff`. Size `3..=32`
/// qualifies. Size `33` qualifies at a mantissa of at most `0xffff`, and
/// size `34` at most `0xff`. A smaller size qualifies when the shifted-off
/// low bits are clear. Network pow limits are in that set, so a header
/// that meets the limit matches too.
///
/// A zero target makes this function `+inf` and the old loop a finite
/// ratio. That is the sign bit, size `0`, and a size of `1` or `2` that
/// shifts every remaining bit off (`0x0100ffff` was `2^224`). A partial
/// drop stays finite and larger than the old loop: `0x0200ffff` leaves
/// target `255`, at `257/256` of the old `2^216`. Size `33` or `34` past
/// the limits above drops high bits. Size `35` or more masks the shift
/// with `0xff`. Size `35` is a shift of `0`, so the mantissa stays and
/// the difficulty is huge where the old loop is small.
///
/// `format_core_double` prints a non-finite result as `0`. Block, chain,
/// and mining RPCs use that. A connected tip cannot have a zero target.
pub fn difficulty_from_bits(bits: u32) -> f64 {
    bitcoin::Target::from_compact(bitcoin::CompactTarget::from_consensus(bits)).difficulty_float()
}

/// Compact-target bytes as Core `target` (64 hex chars).
pub fn target_hex(bits: u32) -> String {
    let target = bitcoin::Target::from_compact(bitcoin::CompactTarget::from_consensus(bits));
    format!("{target:064x}")
}

/// Core `UniValue` `setprecision(16)` defaultfloat. Keeps the 16th significant
/// digit (`132757073449487.52` prints `132757073449487.5`).
pub fn format_core_double(v: f64) -> String {
    if !v.is_finite() {
        return "0".to_string();
    }
    if v == 0.0 {
        return "0".to_string();
    }
    let neg = v.is_sign_negative();
    let v = v.abs();
    let mut exp = v.log10().floor() as i32;
    let mut scaled = (v / 10f64.powi(exp - 15)).round();
    if scaled >= 1e16 {
        scaled /= 10.0;
        exp += 1;
    }
    let digits = format!("{scaled:.0}");
    let pos = exp + 1;
    let body = if pos <= 0 {
        format!(
            "0.{}{}",
            "0".repeat((-pos) as usize),
            digits.trim_end_matches('0')
        )
    } else if (pos as usize) >= digits.len() {
        format!("{}{}", digits, "0".repeat(pos as usize - digits.len()))
    } else {
        let (a, b) = digits.split_at(pos as usize);
        let b = b.trim_end_matches('0');
        if b.is_empty() {
            a.to_string()
        } else {
            format!("{a}.{b}")
        }
    };
    if neg {
        format!("-{body}")
    } else {
        body
    }
}

pub fn core_f64_json(v: f64) -> Value {
    let s = format_core_double(v);
    Value::Number(s.parse().expect("core double decimal"))
}

/// `getblockchaininfo.difficulty`: [`difficulty_from_bits`] at 16 significant digits.
pub fn difficulty_rpc_f64(bits: u32) -> f64 {
    core_f64_json(difficulty_from_bits(bits))
        .as_f64()
        .expect("core difficulty decimal")
}

pub fn difficulty_at_tip(ctx: &RpcContext) -> Result<f64, Value> {
    let tip = ctx
        .query
        .tip_height()
        .ok_or_else(|| rpc_error(ERR_MISC, "no tip"))?;
    let (_, rec) = ctx
        .query
        .header_at_height(tip)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        .ok_or_else(|| rpc_error(ERR_MISC, "tip header missing"))?;
    Ok(difficulty_from_bits(rec.bits))
}

pub fn getdifficulty(ctx: &RpcContext) -> Result<Value, Value> {
    Ok(core_f64_json(difficulty_at_tip(ctx)?))
}

pub fn getblockheader(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash", "verbose"])?;
    let hash_hex = params.req_str(0, "blockhash")?;
    let verbose = params.opt_bool(1, "verbose")?.unwrap_or(true);
    let hash = parse_hash32_display(hash_hex)?;
    if let Some((view, rec)) = ctx
        .query
        .pin_active_header(&hash)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
    {
        return active_block_header(ctx, &view, &rec, verbose);
    }
    off_chain_block_header(ctx, &hash, verbose)
}

fn off_chain_block_header(
    ctx: &RpcContext,
    hash: &[u8; 32],
    verbose: bool,
) -> Result<Value, Value> {
    // A held side block also has a header row (`hold_body` writes it), but
    // only the body knows `nTx`, so the body answers first.
    let typed = BlockHash::from_byte_array(*hash);
    if let Some(block) = ctx.chain.held_body(&typed) {
        return held_header_value(ctx, &block, verbose);
    }
    if let Some(loc) = off_chain_header(ctx, hash)? {
        return off_chain_header_value(ctx, &loc, verbose);
    }
    Err(rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "Block not found"))
}

/// Where `height` is inserted. Held puts it after `target`. Active and
/// off-chain put it after `confirmations`. `serde_json::Map` sorts keys, so
/// both slots serialize the same way until `preserve_order` is on.
enum HeaderHeightSlot {
    AfterConfirmations,
    AfterTarget,
}

struct VerboseHeader<'a> {
    hash: &'a str,
    confirmations: Value,
    height: Option<u32>,
    height_slot: HeaderHeightSlot,
    version: i32,
    merkle_root: &'a str,
    time: u32,
    mediantime: u32,
    nonce: u32,
    bits: u32,
    chainwork: &'a str,
    n_tx: usize,
    previousblockhash: Option<&'a str>,
    nextblockhash: Option<&'a str>,
}

fn insert_header_height(obj: &mut Value, height: Option<u32>) {
    if let Some(h) = height {
        obj["height"] = json!(h);
    }
}

/// Verbose `getblockheader` object. Callers still choose confirmations,
/// height, `nTx`, chainwork, median time, and whether `nextblockhash` is set.
fn verbose_header_object(f: VerboseHeader<'_>) -> Value {
    let mut obj = json!({
        "hash": f.hash,
        "confirmations": f.confirmations,
    });
    if matches!(f.height_slot, HeaderHeightSlot::AfterConfirmations) {
        insert_header_height(&mut obj, f.height);
    }
    obj["version"] = json!(f.version);
    obj["versionHex"] = json!(format!("{:08x}", f.version));
    obj["merkleroot"] = json!(f.merkle_root);
    obj["time"] = json!(f.time);
    obj["mediantime"] = json!(f.mediantime);
    obj["nonce"] = json!(f.nonce);
    obj["bits"] = json!(format!("{:08x}", f.bits));
    obj["difficulty"] = core_f64_json(difficulty_from_bits(f.bits));
    obj["chainwork"] = json!(f.chainwork);
    obj["nTx"] = json!(f.n_tx);
    obj["target"] = json!(target_hex(f.bits));
    if matches!(f.height_slot, HeaderHeightSlot::AfterTarget) {
        insert_header_height(&mut obj, f.height);
    }
    if let Some(prev) = f.previousblockhash {
        insert_previousblockhash(&mut obj, prev);
    }
    if let Some(next) = f.nextblockhash {
        obj["nextblockhash"] = json!(next);
    }
    obj
}

pub(crate) fn median_time_past_header(
    ctx: &RpcContext,
    rec: &rbitcoin_store::HeaderRecord,
) -> Result<u32, Value> {
    let mut times = Vec::with_capacity(11);
    times.push(rec.timestamp);
    let mut fk = rec.prev_fk;
    while times.len() < 11 {
        if !fk.is_null() {
            let parent = ctx
                .query
                .get_header(fk)
                .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
            times.push(parent.timestamp);
            fk = parent.prev_fk;
        } else {
            break;
        }
    }
    Ok(median_time_past_times(
        MedianWindow::new(&times).map_err(|e| rpc_error(ERR_MISC, e))?,
    ))
}

pub(crate) struct HeaderJsonFields<'a> {
    pub header_fk: Fk,
    pub height: Height,
    pub prev_hash: Option<&'a str>,
    pub chainwork: &'a str,
    pub confirmations: i64,
    pub nextblockhash: Option<&'a str>,
}

pub(crate) fn verbose_header_from_record(
    ctx: &RpcContext,
    rec: &rbitcoin_store::HeaderRecord,
    fields: HeaderJsonFields<'_>,
) -> Result<Value, Value> {
    let hash = hash_hex_display(&rec.hash);
    let merkle = hash_hex_display(&rec.merkle_root);
    let n_tx = ctx
        .query
        .header_tx_fks(fields.header_fk, Some(&rec.hash))
        .ok()
        .flatten()
        .map(|v| v.len())
        .unwrap_or(0);
    Ok(verbose_header_object(VerboseHeader {
        hash: &hash,
        confirmations: json!(fields.confirmations),
        height: Some(fields.height.0),
        height_slot: HeaderHeightSlot::AfterConfirmations,
        version: rec.version,
        merkle_root: &merkle,
        time: rec.timestamp,
        mediantime: median_time_past_header(ctx, rec)?,
        nonce: rec.nonce,
        bits: rec.bits,
        chainwork: fields.chainwork,
        n_tx,
        previousblockhash: fields.prev_hash,
        nextblockhash: fields.nextblockhash,
    }))
}

fn active_block_header(
    ctx: &RpcContext,
    view: &rbitcoin_query::ChainView,
    rec: &rbitcoin_store::HeaderRecord,
    verbose: bool,
) -> Result<Value, Value> {
    if !verbose {
        let hdr = ctx
            .query
            .wire_header_from_record(rec)
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
        return Ok(json!(header_hex(&hdr)?));
    }
    let prev = prev_hash_of(ctx, rec)?;
    let chainwork = chainwork_hex(ctx, Some(view.height));
    let mut obj = verbose_header_from_record(
        ctx,
        rec,
        HeaderJsonFields {
            header_fk: view.header_fk,
            height: view.height,
            prev_hash: Some(&prev),
            chainwork: &chainwork,
            confirmations: -1,
            nextblockhash: None,
        },
    )?;
    if !ctx.finish_active_block_json(view, &mut obj)? {
        return off_chain_block_header(ctx, &view.hash, true);
    }
    Ok(obj)
}

#[doc(hidden)]
pub fn header_hex(hdr: &bitcoin::block::Header) -> Result<String, Value> {
    let mut raw = Vec::new();
    hdr.consensus_encode(&mut raw)
        .map_err(|_| rpc_error(ERR_MISC, "header encode"))?;
    Ok(rbitcoin_primitives::hex_encode(&(raw)))
}

#[doc(hidden)]
pub fn insert_previousblockhash(obj: &mut Value, prev: &str) {
    if prev.is_empty() {
        return;
    }
    if let Some(o) = obj.as_object_mut() {
        o.insert("previousblockhash".into(), json!(prev));
    }
}

#[doc(hidden)]
pub struct OffChainHeader {
    pub rec: rbitcoin_store::HeaderRecord,
    pub header_fk: rbitcoin_primitives::Fk,
    pub height: u32,
    pub prev_hash: Option<[u8; 32]>,
    pub work: bitcoin::Work,
    pub chainwork: String,
    /// Median of this header and up to 10 ancestors (Core `GetMedianTimePast`).
    pub mediantime: u32,
}

/// Header-sync ancestry cap (`stored_header_height`). One `prev_fk` read per
/// step; active membership is the height index. A longer stale branch errors
/// instead of scanning the rest of the branch.
#[doc(hidden)]
pub const OFF_CHAIN_WALK_MAX: u32 = 10_000;

/// Header that is stored but not on the active chain. Height and chainwork
/// walk `prev_fk` until an active ancestor (or genesis).
#[doc(hidden)]
pub fn off_chain_header(
    ctx: &RpcContext,
    hash: &[u8; 32],
) -> Result<Option<OffChainHeader>, Value> {
    let Some((header_fk, rec)) = ctx
        .query
        .get_header_by_hash(hash)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
    else {
        return Ok(None);
    };
    let mut cur = rec.clone();
    let mut works = Vec::new();
    let mut times = Vec::with_capacity(11);
    let mut immediate_prev: Option<[u8; 32]> = None;
    for step in 0..OFF_CHAIN_WALK_MAX {
        works.push(work_from_bits(cur.bits));
        if times.len() < 11 {
            times.push(cur.timestamp);
        }
        if cur.prev_fk.is_null() {
            return Ok(Some(off_chain_done(
                rec,
                header_fk,
                (works.len() as u32).saturating_sub(1),
                None,
                sum_header_work(works),
                &times,
            )?));
        }
        let parent = ctx
            .query
            .get_header(cur.prev_fk)
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
        if step == 0 {
            immediate_prev = Some(parent.hash);
        }
        if let Some(h) = ctx
            .query
            .confirmed_height_of_hash(&parent.hash)
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        {
            if times.len() < 11 {
                times.push(parent.timestamp);
            }
            fill_mtp_below(ctx, &mut times, h.0)?;
            let height = h.0.saturating_add(works.len() as u32);
            let active = ctx.chain.work_through_height(h.0).ok();
            let cw = sum_header_work(works.into_iter().chain(active));
            return Ok(Some(off_chain_done(
                rec,
                header_fk,
                height,
                immediate_prev,
                cw,
                &times,
            )?));
        }
        cur = parent;
    }
    Err(rpc_error(ERR_MISC, "side header walk exceeded"))
}

#[doc(hidden)]
pub fn off_chain_done(
    rec: rbitcoin_store::HeaderRecord,
    header_fk: rbitcoin_primitives::Fk,
    height: u32,
    prev_hash: Option<[u8; 32]>,
    work: bitcoin::Work,
    times: &[u32],
) -> Result<OffChainHeader, Value> {
    Ok(OffChainHeader {
        rec,
        header_fk,
        height,
        prev_hash,
        work,
        chainwork: rbitcoin_primitives::hex_encode(work.to_be_bytes()),
        mediantime: median_time_past_times(
            MedianWindow::new(times).map_err(|e| rpc_error(ERR_MISC, e))?,
        ),
    })
}

/// Ancestors strictly below an active parent, until the 11-timestamp window is full.
fn fill_mtp_below(ctx: &RpcContext, times: &mut Vec<u32>, parent_height: u32) -> Result<(), Value> {
    let mut h = parent_height;
    while times.len() < 11 && h > 0 {
        h -= 1;
        let Some((_, rec)) = ctx
            .query
            .header_at_height(Height(h))
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        else {
            break;
        };
        times.push(rec.timestamp);
    }
    Ok(())
}

/// MTP when the block is not a stored header row: at most 10 parent reads.
#[doc(hidden)]
pub fn median_time_from_wire(
    ctx: &RpcContext,
    time: u32,
    prev_hash: [u8; 32],
) -> Result<u32, Value> {
    let mut times = vec![time];
    if prev_hash != [0u8; 32] {
        if let Some((_, rec)) = ctx
            .query
            .get_header_by_hash(&prev_hash)
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        {
            times.push(rec.timestamp);
            let mut fk = rec.prev_fk;
            while times.len() < 11 {
                if !fk.is_null() {
                    let parent = ctx
                        .query
                        .get_header(fk)
                        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
                    times.push(parent.timestamp);
                    fk = parent.prev_fk;
                } else {
                    break;
                }
            }
        }
    }
    Ok(median_time_past_times(
        MedianWindow::new(&times).map_err(|e| rpc_error(ERR_MISC, e))?,
    ))
}

#[doc(hidden)]
pub fn work_from_bits(bits: u32) -> bitcoin::Work {
    bitcoin::block::Header {
        version: bitcoin::block::Version::from_consensus(0),
        prev_blockhash: BlockHash::from_byte_array([0u8; 32]),
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0u8; 32]),
        time: 0,
        bits: bitcoin::CompactTarget::from_consensus(bits),
        nonce: 0,
    }
    .work()
}

/// Chainwork sum that saturates to all-ones. A corrupted stored header can
/// carry all-ones work, and `Work`'s `+` wraps in a release build.
#[doc(hidden)]
pub fn sum_header_work(works: impl IntoIterator<Item = bitcoin::Work>) -> bitcoin::Work {
    rbitcoin_net::sum_work(works.into_iter()).unwrap_or(bitcoin::Work::from_be_bytes([0xff; 32]))
}

#[doc(hidden)]
pub fn wire_header_from_record(
    rec: &rbitcoin_store::HeaderRecord,
    prev: [u8; 32],
) -> bitcoin::block::Header {
    bitcoin::block::Header {
        version: bitcoin::block::Version::from_consensus(rec.version),
        prev_blockhash: BlockHash::from_byte_array(prev),
        merkle_root: bitcoin::TxMerkleNode::from_byte_array(rec.merkle_root),
        time: rec.timestamp,
        bits: bitcoin::CompactTarget::from_consensus(rec.bits),
        nonce: rec.nonce,
    }
}

#[doc(hidden)]
pub fn off_chain_header_value(
    ctx: &RpcContext,
    loc: &OffChainHeader,
    verbose: bool,
) -> Result<Value, Value> {
    let prev = loc.prev_hash.unwrap_or([0u8; 32]);
    if !verbose {
        return Ok(json!(header_hex(&wire_header_from_record(&loc.rec, prev))?));
    }
    let n_tx = ctx
        .query
        .header_tx_fks(loc.header_fk, Some(&loc.rec.hash))
        .ok()
        .flatten()
        .map(|v| v.len())
        .unwrap_or(0);
    let hash = hash_hex_display(&loc.rec.hash);
    let merkle = hash_hex_display(&loc.rec.merkle_root);
    let previous = loc.prev_hash.map(|p| hash_hex_display(&p));
    Ok(verbose_header_object(VerboseHeader {
        hash: &hash,
        confirmations: json!(-1),
        height: Some(loc.height),
        height_slot: HeaderHeightSlot::AfterConfirmations,
        version: loc.rec.version,
        merkle_root: &merkle,
        time: loc.rec.timestamp,
        mediantime: loc.mediantime,
        nonce: loc.rec.nonce,
        bits: loc.rec.bits,
        chainwork: &loc.chainwork,
        n_tx,
        previousblockhash: previous.as_deref(),
        nextblockhash: None,
    }))
}

#[doc(hidden)]
pub fn held_header_value(ctx: &RpcContext, block: &Block, verbose: bool) -> Result<Value, Value> {
    if !verbose {
        return Ok(json!(header_hex(&block.header)?));
    }
    let bits = block.header.bits.to_consensus();
    let version = block.header.version.to_consensus();
    let prev = block.header.prev_blockhash.to_byte_array();
    let mediantime = median_time_from_wire(ctx, block.header.time, prev)?;
    let (height, chainwork) = held_height_and_work_hex(ctx, block);
    let hash = hash_hex_display(&block.block_hash().to_byte_array());
    let merkle = hash_hex_display(&block.header.merkle_root.to_byte_array());
    let previous = (prev != [0u8; 32]).then(|| hash_hex_display(&prev));
    Ok(verbose_header_object(VerboseHeader {
        hash: &hash,
        confirmations: json!(-1),
        height,
        height_slot: HeaderHeightSlot::AfterTarget,
        version,
        merkle_root: &merkle,
        time: block.header.time,
        mediantime,
        nonce: block.header.nonce,
        bits,
        chainwork: &chainwork,
        n_tx: block.txdata.len(),
        previousblockhash: previous.as_deref(),
        nextblockhash: None,
    }))
}

pub(crate) fn work_through_height(ctx: &RpcContext, tip: Height) -> bitcoin::Work {
    if let Ok(w) = ctx.chain.work_through_height(tip.0) {
        return w;
    }
    let mut works = Vec::new();
    for h in 0..=tip.0 {
        if let Ok(hdr) = ctx.query.wire_header_at_height(Height(h)) {
            works.push(hdr.work());
        }
    }
    rbitcoin_net::sum_work(works.into_iter()).unwrap_or(bitcoin::Work::from_be_bytes([0xff; 32]))
}

pub(crate) fn header_base_work(
    ctx: &RpcContext,
    view: &rbitcoin_query::ChainView,
    rec: &rbitcoin_store::HeaderRecord,
) -> Result<bitcoin::Work, Value> {
    let is_live = || {
        view.still_live(&ctx.query)
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))
    };
    if is_live()? {
        let w = work_through_height(ctx, view.height);
        if is_live()? {
            return Ok(w);
        }
    }
    if let Some(loc) = off_chain_header(ctx, &rec.hash)? {
        return Ok(loc.work);
    }
    Ok(work_through_height(ctx, view.height))
}

/// 32-byte BE chainwork hex (regtest = 2 per block). Empty store → 64 zeros.
pub fn chainwork_hex(ctx: &RpcContext, through: Option<Height>) -> String {
    let Some(tip) = through.or_else(|| ctx.query.tip_height()) else {
        return "00".repeat(32);
    };
    rbitcoin_primitives::hex_encode(work_through_height(ctx, tip).to_be_bytes())
}

#[doc(hidden)]
pub fn version_hex(version: i32) -> String {
    format!("{:08x}", version as u32)
}

#[doc(hidden)]
pub fn nextblockhash_at(ctx: &RpcContext, height: Height) -> Option<String> {
    ctx.query
        .header_at_height(Height(height.0 + 1))
        .ok()
        .flatten()
        .map(|(_, r)| hash_hex_display(&r.hash))
}

#[doc(hidden)]
pub fn enrich_block_header_json(
    obj: &mut Value,
    ctx: &RpcContext,
    version: i32,
    bits: u32,
    height: Option<Height>,
    held_chainwork: Option<String>,
) {
    let Some(o) = obj.as_object_mut() else {
        return;
    };
    o.insert("versionHex".into(), json!(version_hex(version)));
    o.insert(
        "difficulty".into(),
        core_f64_json(difficulty_from_bits(bits)),
    );
    o.insert("target".into(), json!(target_hex(bits)));
    match height {
        Some(h) => {
            o.insert("chainwork".into(), json!(chainwork_hex(ctx, Some(h))));
            if let Some(n) = nextblockhash_at(ctx, h) {
                o.insert("nextblockhash".into(), json!(n));
            }
        }
        None => {
            if let Some(cw) = held_chainwork {
                o.insert("chainwork".into(), json!(cw));
            }
        }
    }
}

/// Height and chain work of a held body: its parent's plus this block. The
/// parent is on the active chain, a stored header, or another held body.
#[doc(hidden)]
pub fn held_height_and_work(ctx: &RpcContext, block: &Block) -> Option<(u32, bitcoin::Work)> {
    let hub = &ctx.chain;
    let mut works = vec![block.header.work()];
    let mut prev = block.header.prev_blockhash;
    for depth in 1..=OFF_CHAIN_WALK_MAX {
        let p = prev.to_byte_array();
        let (height, base) = if let Ok(Some(h)) = ctx.query.height_of_hash(&p) {
            (h.0, hub.work_through_height(h.0).ok()?)
        } else if let Some(loc) = off_chain_header(ctx, &p).ok()? {
            let base: [u8; 32] = rbitcoin_primitives::hex_decode(&loc.chainwork)
                .ok()?
                .try_into()
                .ok()?;
            (loc.height, bitcoin::Work::from_be_bytes(base))
        } else {
            let parent = hub.held_body(&prev)?;
            works.push(parent.header.work());
            prev = parent.header.prev_blockhash;
            continue;
        };
        let work = rbitcoin_net::sum_work(std::iter::once(base).chain(works)).ok()?;
        return Some((height.checked_add(depth)?, work));
    }
    None
}

/// [`held_height_and_work`] for JSON. Without a known ancestry, only this
/// block's work and no height.
fn held_height_and_work_hex(ctx: &RpcContext, block: &Block) -> (Option<u32>, String) {
    let (height, work) = match held_height_and_work(ctx, block) {
        Some((h, w)) => (Some(h), w),
        None => (None, block.header.work()),
    };
    (height, rbitcoin_primitives::hex_encode(work.to_be_bytes()))
}

#[doc(hidden)]
pub fn insert_block_size_fields(obj: &mut Value, block: &Block) {
    insert_size_weight(obj, block.total_size() as u64, block.weight().to_wu());
}

/// Core `size` / `strippedsize` / `weight` (strippedsize = (weight - size) / 3).
#[doc(hidden)]
pub fn insert_size_weight(obj: &mut Value, size: u64, weight: u64) {
    let Some(o) = obj.as_object_mut() else {
        return;
    };
    o.insert("size".into(), json!(size));
    o.insert("weight".into(), json!(weight));
    o.insert(
        "strippedsize".into(),
        json!(weight.saturating_sub(size) / 3),
    );
}

/// Core `coinbase_tx` (verbosity >= 1): the coinbase's version and locktime,
/// and its one input's sequence, script, and first witness item.
#[doc(hidden)]
pub fn coinbase_tx_json(cb: &Transaction) -> Value {
    let Some(vin) = cb.input.first() else {
        return Value::Null;
    };
    let mut obj = json!({
        // Core prints the version as uint32_t.
        "version": cb.version.0 as u32,
        "locktime": cb.lock_time.to_consensus_u32(),
        "sequence": vin.sequence.0,
        "coinbase": rbitcoin_primitives::hex_encode(vin.script_sig.as_bytes()),
    });
    if let Some(w) = vin.witness.iter().next() {
        obj["witness"] = json!(rbitcoin_primitives::hex_encode(w));
    }
    obj
}

/// Header fk and Class A tx fks of the stored body for `hash`, active or
/// disconnected. Their prevout edges are Core's undo data. A held body has
/// none.
fn stored_block_fks(ctx: &RpcContext, hash: &[u8; 32]) -> Option<BlockUndo> {
    let (header_fk, rec) = ctx.query.get_header_by_hash(hash).ok().flatten()?;
    if rec.hash != *hash {
        return None;
    }
    let fks = ctx
        .query
        .header_tx_fks(header_fk, Some(hash))
        .ok()
        .flatten()?;
    Some(BlockUndo { header_fk, fks })
}

/// A stored body's header fk and its tx fks, in block order.
#[doc(hidden)]
pub struct BlockUndo {
    pub header_fk: Fk,
    pub fks: Vec<Fk>,
}

/// Verbosity >= 2 `tx` rows. With undo (`fks`), a non-coinbase carries `fee`,
/// and at verbosity >= 3 each input carries `prevout`. Undo that is present
/// but unreadable is an error, as Core.
#[doc(hidden)]
pub fn getblock_tx_json(
    ctx: &RpcContext,
    block: &Block,
    undo: Option<&BlockUndo>,
    verbosity: u32,
) -> Result<Vec<Value>, Value> {
    let net = rpc_btc_network(ctx.network);
    let undo = undo.filter(|u| u.fks.len() == block.txdata.len());
    let mut out = Vec::with_capacity(block.txdata.len());
    for (i, tx) in block.txdata.iter().enumerate() {
        let read = if verbosity >= 3 {
            UndoRead::Prevouts
        } else {
            UndoRead::Fee
        };
        let row = match undo {
            Some(u) => raw_tx_prevouts(ctx, tx, u.fks[i], Some(u.header_fk), read)?,
            None => None,
        };
        let Some((fee, prevouts)) = row else {
            out.push(tx_to_json(tx, None, None, net, TxHex::Print));
            continue;
        };
        let mut obj = tx_to_json(
            tx,
            None,
            Some(json!({ "fee": sat_btc_json(fee) })),
            net,
            TxHex::Print,
        );
        if verbosity >= 3 {
            insert_vin_prevouts(&mut obj, &prevouts);
        }
        out.push(obj);
    }
    Ok(out)
}

enum BlockTxErr {
    Rpc(Value),
    NeedBytes(usize),
}

fn estimate_block_tx_json_bytes(
    ctx: &RpcContext,
    block: &Block,
    undo: Option<&BlockUndo>,
    verbosity: u32,
) -> usize {
    let undo = undo.filter(|u| u.fks.len() == block.txdata.len());
    let mut acc = 4096usize;
    for (i, tx) in block.txdata.iter().enumerate() {
        acc = acc
            .saturating_add(tx.total_size().saturating_mul(4))
            .saturating_add(512);
        for vin in &tx.input {
            acc = acc
                .saturating_add(vin.script_sig.len().saturating_mul(26))
                .saturating_add(200);
        }
        for vout in &tx.output {
            acc = acc
                .saturating_add(vout.script_pubkey.len().saturating_mul(28))
                .saturating_add(160);
        }
        if verbosity >= 3 {
            if let Some(u) = undo {
                let prev_bytes = raw_tx_prevout_script_bytes(ctx, tx, u.fks[i]);
                acc = acc
                    .saturating_add(prev_bytes.saturating_mul(28))
                    .saturating_add(tx.input.len().saturating_mul(200));
            }
        }
    }
    acc
}

fn check_block_json_budget(
    ctx: &RpcContext,
    block: &Block,
    undo: Option<&BlockUndo>,
    verbosity: u32,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<(), BlockTxErr> {
    if let Some(b) = budget {
        let need = estimate_block_tx_json_bytes(ctx, block, undo, verbosity);
        b.ensure(need).map_err(BlockTxErr::NeedBytes)?;
    }
    Ok(())
}

pub fn getblock(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash", "verbosity", "verbose"])?;
    let hash_hex = params.req_str(0, "blockhash")?;
    let verbosity = match params.get(1, "verbosity") {
        Some(_) => opt_verbosity(params, 1, "verbosity")?,
        None => opt_verbosity(params, 1, "verbose")?,
    };
    let hash = parse_hash32_display(hash_hex)?;
    getblock_parsed(ctx, hash, verbosity, None).map_err(|e| match e {
        BlockTxErr::Rpc(v) => v,
        BlockTxErr::NeedBytes(_) => rpc_error(ERR_MISC, "unexpected reply budget retry"),
    })
}

pub(crate) fn getblock_for_rest(
    ctx: &RpcContext,
    hash: [u8; 32],
    verbosity: u32,
    budget: &mut crate::http::RestBuildBudget<'_>,
) -> Result<Result<Value, Value>, usize> {
    match getblock_parsed(ctx, hash, verbosity, Some(budget)) {
        Ok(v) => Ok(Ok(v)),
        Err(BlockTxErr::Rpc(e)) => Ok(Err(e)),
        Err(BlockTxErr::NeedBytes(need)) => Err(need),
    }
}

fn getblock_parsed(
    ctx: &RpcContext,
    hash: [u8; 32],
    verbosity: u32,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<Value, BlockTxErr> {
    // Every read below goes through this view's header fk, so a reorg after
    // pinning cannot mix this block with another. The block is reported as
    // active only while `confirmed[height]` still holds it.
    let (view, rec) = match ctx
        .query
        .pin_active_header(&hash)
        .map_err(|e| BlockTxErr::Rpc(rpc_error(ERR_MISC, e.to_string())))?
    {
        Some(pair) => pair,
        None => return getblock_unknown_hash_with_budget(ctx, hash, verbosity, budget),
    };
    if verbosity == 1 {
        return getblock_v1(ctx, &view, rec).map_err(BlockTxErr::Rpc);
    }
    getblock_body(ctx, &view, rec, verbosity, budget)
}

/// Hook points for the single unified `ChainView` test seam in debug builds.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChainViewHookPoint {
    /// After pinning a `ChainView` and before reading body / next header / stats.
    BeforeRead,
    /// After reading and before confirming `still_live` / `still_current` / `slots_around`.
    BeforeRecheck,
}

#[cfg(debug_assertions)]
type ChainViewHookMany = Box<dyn FnMut(&RpcContext, ChainViewHookPoint)>;

#[cfg(debug_assertions)]
enum ChainViewHook {
    Once {
        at: ChainViewHookPoint,
        f: Box<dyn FnOnce(&RpcContext)>,
    },
    Many(ChainViewHookMany),
}

#[cfg(debug_assertions)]
thread_local! {
    static CHAIN_VIEW_HOOK: std::cell::RefCell<Option<ChainViewHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `f` once at `at` in the next pinned `ChainView` read on this thread.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn on_next_chain_view(at: ChainViewHookPoint, f: impl FnOnce(&RpcContext) + 'static) {
    CHAIN_VIEW_HOOK.with(|h| *h.borrow_mut() = Some(ChainViewHook::Once { at, f: Box::new(f) }));
}

/// Run `f` at each [`ChainViewHookPoint`] of the next pinned `ChainView` read
/// on this thread.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn during_next_chain_view(f: impl FnMut(&RpcContext, ChainViewHookPoint) + 'static) {
    CHAIN_VIEW_HOOK.with(|h| *h.borrow_mut() = Some(ChainViewHook::Many(Box::new(f))));
}

#[cfg(debug_assertions)]
struct ScopedChainViewHook(Option<ChainViewHook>);

#[cfg(debug_assertions)]
impl ScopedChainViewHook {
    fn take() -> Self {
        Self(CHAIN_VIEW_HOOK.with(|h| h.borrow_mut().take()))
    }

    fn fire(&mut self, ctx: &RpcContext, point: ChainViewHookPoint) {
        match self.0.as_mut() {
            Some(ChainViewHook::Once { at, .. }) if *at == point => {
                if let Some(ChainViewHook::Once { f, .. }) = self.0.take() {
                    f(ctx);
                }
            }
            Some(ChainViewHook::Many(f)) => f(ctx, point),
            _ => {}
        }
    }
}

#[cfg(debug_assertions)]
pub(crate) fn fire_chain_view_hook(ctx: &RpcContext, point: ChainViewHookPoint) {
    let taken = CHAIN_VIEW_HOOK.with(|h| h.borrow_mut().take());
    match taken {
        Some(ChainViewHook::Once { at, f }) if at == point => f(ctx),
        Some(other) => {
            // Put unmatched `Once` and scoped `Many` hooks back untouched so
            // `during_next_chain_view` only fires inside `ScopedChainViewHook`.
            CHAIN_VIEW_HOOK.with(|h| *h.borrow_mut() = Some(other));
        }
        None => {}
    }
}

/// Active-chain tail around a pinned [`rbitcoin_query::ChainView`]: tip height
/// and verified child hash at `view.height + 1`.
#[derive(Clone, Copy)]
pub(crate) struct ActiveViewTail {
    pub tip: u32,
    pub next_hash: Option<[u8; 32]>,
}

/// Outcome of a single-attempt pinned block read that aborts on reorg.
pub(crate) enum PinnedReadError<E> {
    Moved,
    Inner(E),
}

impl PinnedReadError<Value> {
    pub(crate) fn into_rpc(self, on_moved: impl FnOnce() -> Value) -> Value {
        match self {
            Self::Moved => on_moved(),
            Self::Inner(err) => err,
        }
    }
}

/// Samples before a prefix-stable tip read gives up on a chain that keeps reorging.
const PINNED_TIP_SAMPLES: u32 = 8;

impl RpcContext {
    /// Sample `slots_around(view.height)` and return `Ok(None)` if `view` was
    /// disconnected or its child at `height + 1` is foreign. Store read errors
    /// propagate so callers do not disguise I/O failures as disconnected blocks.
    pub(crate) fn confirm_active_view(
        &self,
        view: &rbitcoin_query::ChainView,
    ) -> Result<Option<ActiveViewTail>, rbitcoin_query::QueryError> {
        #[cfg(debug_assertions)]
        fire_chain_view_hook(self, ChainViewHookPoint::BeforeRecheck);
        let slots = self.query.slots_around(view.height)?;
        let child_ok = slots
            .next
            .as_ref()
            .is_none_or(|next| next.prev_fk == view.header_fk);
        if slots.at != Some(view.header_fk) || !child_ok {
            return Ok(None);
        }
        let tip = slots.tip.map_or(0, |h| h.0);
        Ok(Some(ActiveViewTail {
            tip,
            next_hash: slots.next.map(|next| next.hash),
        }))
    }

    /// Patch `confirmations` and `nextblockhash` on a JSON block/header object
    /// from one `slots_around` sample. Returns `Ok(false)` on disconnect or
    /// foreign child; store read errors become Core's `-32603`.
    pub(crate) fn finish_active_block_json(
        &self,
        view: &rbitcoin_query::ChainView,
        obj: &mut Value,
    ) -> Result<bool, Value> {
        let Some(tail) = self
            .confirm_active_view(view)
            .map_err(|e| rpc_error(ERR_INTERNAL, e.to_string()))?
        else {
            return Ok(false);
        };
        if let Some(o) = obj.as_object_mut() {
            o.insert(
                "confirmations".into(),
                json!(tail.tip.saturating_sub(view.height.0).saturating_add(1)),
            );
            match tail.next_hash {
                Some(next) => o.insert("nextblockhash".into(), json!(hash_hex_display(&next))),
                None => o.remove("nextblockhash"),
            };
        }
        Ok(true)
    }

    /// Pin the active header at `height`, optionally verifying `expected_hash`.
    pub(crate) fn pin_active_block(
        &self,
        height: Height,
        expected_hash: Option<[u8; 32]>,
    ) -> Result<(rbitcoin_query::ChainView, rbitcoin_store::HeaderRecord), PinnedReadError<Value>>
    {
        let (header_fk, rec) = self
            .query
            .header_at_height(height)
            .map_err(|e| PinnedReadError::Inner(rpc_error(ERR_MISC, e.to_string())))?
            .filter(|(_, r)| expected_hash.is_none_or(|want| r.hash == want))
            .ok_or(PinnedReadError::Moved)?;
        let view = rbitcoin_query::ChainView {
            height,
            hash: rec.hash,
            header_fk,
        };
        Ok((view, rec))
    }

    /// Run a single-attempt read against `view`, aborting with
    /// [`PinnedReadError::Moved`] if `view` is no longer live when done.
    pub(crate) fn pinned_block_read<T>(
        &self,
        view: &rbitcoin_query::ChainView,
        body: impl FnOnce() -> Result<T, Value>,
    ) -> Result<T, PinnedReadError<Value>> {
        #[cfg(debug_assertions)]
        let mut hook = ScopedChainViewHook::take();
        #[cfg(debug_assertions)]
        hook.fire(self, ChainViewHookPoint::BeforeRead);
        let value = body().map_err(PinnedReadError::Inner)?;
        #[cfg(debug_assertions)]
        hook.fire(self, ChainViewHookPoint::BeforeRecheck);
        let live = view
            .still_live(&self.query)
            .map_err(|e| PinnedReadError::Inner(rpc_error(ERR_MISC, e.to_string())))?;
        if !live {
            return Err(PinnedReadError::Moved);
        }
        Ok(value)
    }

    /// Run a prefix-stable tip read (tip extensions keep the first sample).
    /// Samples `disconnect_gen` before pinning so away-and-back reorgs retry.
    pub(crate) fn pinned_chain_read<T>(
        &self,
        mut body: impl FnMut(
            &rbitcoin_query::ChainView,
            &rbitcoin_store::HeaderRecord,
        ) -> Result<T, Value>,
    ) -> Result<(rbitcoin_query::ChainView, rbitcoin_store::HeaderRecord, T), Value> {
        #[cfg(debug_assertions)]
        let mut hook = ScopedChainViewHook::take();
        let disconnects = || {
            self.query
                .disconnect_gen
                .load(std::sync::atomic::Ordering::Acquire)
        };
        let mut samples = 0;
        loop {
            let gen = disconnects();
            let sampled = (|| -> Result<_, Value> {
                let tip = self
                    .query
                    .tip_height()
                    .ok_or_else(|| rpc_error(ERR_MISC, "no tip"))?;
                let (header_fk, rec) = self
                    .query
                    .header_at_height(tip)
                    .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
                    .ok_or_else(|| rpc_error(ERR_MISC, "tip header missing"))?;
                let view = rbitcoin_query::ChainView {
                    height: tip,
                    hash: rec.hash,
                    header_fk,
                };
                #[cfg(debug_assertions)]
                hook.fire(self, ChainViewHookPoint::BeforeRead);
                let out = body(&view, &rec)?;
                #[cfg(debug_assertions)]
                hook.fire(self, ChainViewHookPoint::BeforeRecheck);
                Ok((view, rec, out))
            })();
            // Read the slot before the generation: disconnect moves generation
            // after clearing the slot, so away-and-back reorgs fail this check.
            samples += 1;
            let (held, live_err) = match sampled.as_ref() {
                Ok((view, ..)) => match view.still_live(&self.query) {
                    Ok(true) => (disconnects() == gen, None),
                    Ok(false) => (false, None),
                    Err(e) => (false, Some(rpc_error(ERR_MISC, e.to_string()))),
                },
                Err(_) => (false, None),
            };
            match sampled {
                Ok(ok) if held => return Ok(ok),
                Err(e) if samples == PINNED_TIP_SAMPLES => return Err(e),
                Ok(_) if samples == PINNED_TIP_SAMPLES => {
                    return Err(
                        live_err.unwrap_or_else(|| rpc_error(ERR_MISC, "the chain kept reorging"))
                    );
                }
                _ => {}
            }
            wait_chain_tip(self);
        }
    }
}

/// `previousblockhash` from the header's own `prev_fk`, not the live height.
fn prev_hash_of(ctx: &RpcContext, rec: &rbitcoin_store::HeaderRecord) -> Result<String, Value> {
    if rec.prev_fk.is_null() {
        return Ok(String::new());
    }
    let prev = ctx
        .query
        .get_header(rec.prev_fk)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
    Ok(hash_hex_display(&prev.hash))
}

/// Verbosity 1: txids without a body reconstruct, so it still answers below
/// `pruneheight`; that body has no coinbase to show.
fn getblock_v1(
    ctx: &RpcContext,
    view: &rbitcoin_query::ChainView,
    rec: rbitcoin_store::HeaderRecord,
) -> Result<Value, Value> {
    let misc = |e: rbitcoin_query::QueryError| rpc_error(ERR_MISC, e.to_string());
    let ids = ctx.query.header_txids(view.header_fk).map_err(misc)?;
    let txids: Vec<String> = ids.iter().map(hash_hex_display).collect();
    let mut obj = json!({
        "hash": hash_hex_display(&view.hash),
        "confirmations": confirmations(ctx, view.height),
        "height": view.height.0,
        "version": rec.version,
        "merkleroot": hash_hex_display(&rec.merkle_root),
        "time": rec.timestamp,
        "mediantime": rbitcoin_query::median_time_past(ctx.query.as_ref(), view.height)
            .unwrap_or(rec.timestamp),
        "nonce": rec.nonce,
        "bits": format!("{:08x}", rec.bits),
        "nTx": txids.len(),
        "tx": txids,
    });
    insert_previousblockhash(&mut obj, &prev_hash_of(ctx, &rec)?);
    enrich_block_header_json(
        &mut obj,
        ctx,
        rec.version,
        rec.bits,
        Some(view.height),
        None,
    );
    // Core verbosity 1 carries size/strippedsize/weight (mempool's block
    // indexer stores them NOT NULL). txstat answers without a reconstruct;
    // if the body is gone the fields are left out rather than failing.
    if let Ok(Some((size, weight))) = ctx.query.block_size_weight(view.header_fk) {
        insert_size_weight(&mut obj, u64::from(size), u64::from(weight));
    }
    let cb_fk = ctx
        .query
        .header_tx_fks(view.header_fk, Some(&view.hash))
        .map_err(misc)?
        .and_then(|fks| fks.first().copied());
    if let Some(fk) = cb_fk {
        match ctx.query.reconstruct_tx(fk) {
            Ok(cb) => obj["coinbase_tx"] = coinbase_tx_json(&cb),
            Err(rbitcoin_store::StoreError::Pruned { .. }) => {}
            Err(e) => return Err(misc(e)),
        }
    }
    if !ctx.finish_active_block_json(view, &mut obj)? {
        return getblock_unknown_hash(ctx, view.hash, 1);
    }
    Ok(obj)
}

/// Verbosity 0 and >= 2: the body and its prevout edges from one header fk.
fn getblock_body(
    ctx: &RpcContext,
    view: &rbitcoin_query::ChainView,
    rec: rbitcoin_store::HeaderRecord,
    verbosity: u32,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<Value, BlockTxErr> {
    let misc = |e: rbitcoin_query::QueryError| BlockTxErr::Rpc(rpc_error(ERR_MISC, e.to_string()));
    let pruned = |e| BlockTxErr::Rpc(map_query(e, ERR_MISC, "Block not available (pruned data)"));
    ctx.query
        .require_seqsigwit_at(view.height)
        .map_err(pruned)?;
    let prev = prev_hash_of(ctx, &rec).map_err(BlockTxErr::Rpc)?;
    let fks = ctx
        .query
        .header_tx_fks(view.header_fk, Some(&view.hash))
        .map_err(misc)?
        .ok_or_else(|| {
            misc(rbitcoin_store::StoreError::Corrupt(
                "confirmed header missing body list",
            ))
        })?;
    let block = ctx
        .query
        .reconstruct_archived_block_from_parts(rec, fks.clone())
        .map_err(pruned)?;
    if block.block_hash().to_byte_array() != view.hash {
        return Err(misc(rbitcoin_store::StoreError::Corrupt(
            "reconstruct hash mismatch",
        )));
    }
    if verbosity == 0 {
        let mut raw = Vec::new();
        block
            .consensus_encode(&mut raw)
            .map_err(|_| BlockTxErr::Rpc(rpc_error(ERR_MISC, "block encode")))?;
        return Ok(json!(rbitcoin_primitives::hex_encode(&(raw))));
    }
    let undo = (verbosity >= 2).then_some(BlockUndo {
        header_fk: view.header_fk,
        fks,
    });
    let mut budget = budget;
    check_block_json_budget(ctx, &block, undo.as_ref(), verbosity, budget.as_deref_mut())?;
    let txids: Vec<String> = block
        .txdata
        .iter()
        .map(|tx| hash_hex_display(&tx.compute_txid().to_byte_array()))
        .collect();
    let mut obj = json!({
        "hash": hash_hex_display(&view.hash),
        "confirmations": confirmations(ctx, view.height),
        "height": view.height.0,
        "version": block.header.version.to_consensus(),
        "merkleroot": hash_hex_display(&block.header.merkle_root.to_byte_array()),
        "time": block.header.time,
        "mediantime": rbitcoin_query::median_time_past(ctx.query.as_ref(), view.height)
            .unwrap_or(block.header.time),
        "nonce": block.header.nonce,
        "bits": format!("{:08x}", block.header.bits.to_consensus()),
        "nTx": block.txdata.len(),
        "tx": txids,
    });
    insert_previousblockhash(&mut obj, &prev);
    enrich_block_header_json(
        &mut obj,
        ctx,
        block.header.version.to_consensus(),
        block.header.bits.to_consensus(),
        Some(view.height),
        None,
    );
    if let Some(cb) = block.txdata.first() {
        obj["coinbase_tx"] = coinbase_tx_json(cb);
    }
    if verbosity >= 2 {
        insert_block_size_fields(&mut obj, &block);
        obj["tx"] = json!(
            getblock_tx_json(ctx, &block, undo.as_ref(), verbosity).map_err(BlockTxErr::Rpc)?
        );
    }
    if !ctx
        .finish_active_block_json(view, &mut obj)
        .map_err(BlockTxErr::Rpc)?
    {
        return disconnected_block_value(ctx, &view.hash, &block, verbosity, budget);
    }
    Ok(obj)
}

fn disconnected_block_value(
    ctx: &RpcContext,
    hash: &[u8; 32],
    block: &Block,
    verbosity: u32,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<Value, BlockTxErr> {
    if verbosity == 0 {
        let mut raw = Vec::new();
        block
            .consensus_encode(&mut raw)
            .map_err(|_| BlockTxErr::Rpc(rpc_error(ERR_MISC, "block encode")))?;
        return Ok(json!(rbitcoin_primitives::hex_encode(&(raw))));
    }
    let undo = (verbosity >= 2)
        .then(|| stored_block_fks(ctx, hash))
        .flatten();
    check_block_json_budget(ctx, block, undo.as_ref(), verbosity, budget)?;
    let txids: Vec<String> = block
        .txdata
        .iter()
        .map(|tx| hash_hex_display(&tx.compute_txid().to_byte_array()))
        .collect();
    let bits = block.header.bits.to_consensus();
    let version = block.header.version.to_consensus();
    let prev = block.header.prev_blockhash.to_byte_array();
    let loc = off_chain_header(ctx, hash).map_err(BlockTxErr::Rpc)?;
    let (height, chainwork) = match &loc {
        Some(l) => (Some(l.height), l.chainwork.clone()),
        None => held_height_and_work_hex(ctx, block),
    };
    let mediantime = match &loc {
        Some(loc) => loc.mediantime,
        None => median_time_from_wire(ctx, block.header.time, prev).map_err(BlockTxErr::Rpc)?,
    };
    let mut obj = json!({
        "hash": hash_hex_display(hash),
        "confirmations": -1,
        "version": version,
        "merkleroot": hash_hex_display(&block.header.merkle_root.to_byte_array()),
        "time": block.header.time,
        "mediantime": mediantime,
        "nonce": block.header.nonce,
        "bits": format!("{:08x}", bits),
        "nTx": block.txdata.len(),
        "tx": txids,
    });
    if let Some(h) = height {
        obj["height"] = json!(h);
    }
    if prev != [0u8; 32] {
        insert_previousblockhash(&mut obj, &hash_hex_display(&prev));
    }
    enrich_block_header_json(&mut obj, ctx, version, bits, None, Some(chainwork));
    if let Some(cb) = block.txdata.first() {
        obj["coinbase_tx"] = coinbase_tx_json(cb);
    }
    // Core verbosity 1 and up carry size/strippedsize/weight on a side branch.
    insert_block_size_fields(&mut obj, block);
    if verbosity >= 2 {
        obj["tx"] =
            json!(getblock_tx_json(ctx, block, undo.as_ref(), verbosity).map_err(BlockTxErr::Rpc)?);
    }
    Ok(obj)
}

#[doc(hidden)]
pub fn getblock_unknown_hash(
    ctx: &RpcContext,
    hash: [u8; 32],
    verbosity: u32,
) -> Result<Value, Value> {
    getblock_unknown_hash_with_budget(ctx, hash, verbosity, None).map_err(|e| match e {
        BlockTxErr::Rpc(v) => v,
        BlockTxErr::NeedBytes(_) => rpc_error(ERR_MISC, "unexpected reply budget retry"),
    })
}

fn getblock_unknown_hash_with_budget(
    ctx: &RpcContext,
    hash: [u8; 32],
    verbosity: u32,
    budget: Option<&mut crate::http::RestBuildBudget<'_>>,
) -> Result<Value, BlockTxErr> {
    if let Ok(Some(block)) = ctx.query.reconstruct_archived_block(&hash) {
        return disconnected_block_value(ctx, &hash, &block, verbosity, budget);
    }
    let typed = BlockHash::from_byte_array(hash);
    if let Some(block) = ctx.chain.held_body(&typed) {
        return disconnected_block_value(ctx, &hash, &block, verbosity, budget);
    }
    if knows_header(ctx, &hash) {
        return Err(BlockTxErr::Rpc(rpc_error(
            ERR_MISC,
            "Block not available (not fully downloaded)",
        )));
    }
    Err(BlockTxErr::Rpc(rpc_error(
        ERR_INVALID_ADDRESS_OR_KEY,
        "Block not found",
    )))
}

/// `getblock` would serve this body: active chain, archived (once-confirmed
/// and disconnected), held side-branch body, or the live tip body cache.
pub(crate) fn block_body_available(ctx: &RpcContext, hash: &[u8; 32]) -> bool {
    if ctx.query.height_of_hash(hash).ok().flatten().is_some() {
        return true;
    }
    let typed = BlockHash::from_byte_array(*hash);
    if ctx.chain.already_have(typed) || ctx.chain.held_body(&typed).is_some() {
        return true;
    }
    matches!(ctx.query.reconstruct_archived_block(hash), Ok(Some(_)))
}

/// A header row, or a side-branch body held in RAM.
pub(crate) fn knows_header(ctx: &RpcContext, hash: &[u8; 32]) -> bool {
    let typed = BlockHash::from_byte_array(*hash);
    ctx.chain.knows_header(&typed) || ctx.query.get_header_by_hash(hash).ok().flatten().is_some()
}

pub fn confirmations(ctx: &RpcContext, height: Height) -> u32 {
    let tip = ctx.query.tip_height().map(|h| h.0).unwrap_or(0);
    tip.saturating_sub(height.0).saturating_add(1)
}

pub fn getblockfilter(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash", "filtertype"])?;
    let hex = params.req_str(0, "blockhash")?;
    let filtertype = params.opt_str(1, "filtertype")?.unwrap_or("basic");
    if filtertype != "basic" {
        return Err(rpc_error(
            ERR_INVALID_ADDRESS_OR_KEY,
            format!("Unknown filtertype {filtertype}"),
        ));
    }
    if !ctx.query.block_filter_enabled() {
        return Err(rpc_error(
            ERR_MISC,
            "Index is not enabled for filtertype basic",
        ));
    }
    let hash = parse_hash32_display(hex)?;
    let (body, header) = ctx
        .query
        .basic_filter_for_hash(&hash)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        .ok_or_else(|| {
            let message = if knows_header(ctx, &hash) {
                "Filter not found. Block was not connected to active chain."
            } else {
                "Block not found"
            };
            rpc_error(ERR_INVALID_ADDRESS_OR_KEY, message)
        })?;
    Ok(json!({
        "filter": rbitcoin_primitives::hex_encode(&body),
        "header": header.to_string(),
    }))
}

const UTXO_VIEW_SAMPLES: u32 = 8;

/// Coin resolved against one pinned tip view (and optional mempool overlay).
pub(crate) struct PinnedCoin {
    /// `None` for an unconfirmed mempool output.
    pub(crate) height: Option<u32>,
    pub(crate) value: u64,
    pub(crate) script: ScriptBuf,
    pub(crate) coinbase: bool,
}

/// Outpoint results pinned to one tip view.
pub(crate) struct PinnedUtxoBatch {
    pub(crate) view: rbitcoin_query::ChainView,
    pub(crate) coins: Vec<Option<PinnedCoin>>,
}

/// Failure from [`lookup_utxos_pinned`].
pub(crate) enum UtxoLookupError {
    Empty,
    Busy(&'static str),
    Rpc(Value),
}

enum ConfirmedCoin {
    Unspent(PinnedCoin),
    Unavailable,
    NotInChain,
}

fn confirmed_coin_at_view(
    ctx: &RpcContext,
    view: &rbitcoin_query::ChainView,
    txid: &[u8; 32],
    vout: u32,
) -> Result<ConfirmedCoin, Value> {
    if *txid == genesis_coinbase_txid(ctx) {
        return Ok(ConfirmedCoin::Unavailable);
    }
    let misc = |e: rbitcoin_query::QueryError| rpc_error(ERR_MISC, e.to_string());
    let Some((fk, create_height)) = ctx
        .query
        .tx_fk_height_by_txid_at(txid, view.height.0)
        .map_err(misc)?
    else {
        return Ok(ConfirmedCoin::NotInChain);
    };
    if !ctx
        .query
        .store()
        .is_confirmed_strong_at(fk, Some(view.height.0))
        .map_err(misc)?
    {
        return Ok(ConfirmedCoin::NotInChain);
    }
    let Some((_, out)) = ctx
        .query
        .tx_outputs_at_fk(fk, &[vout])
        .map_err(misc)?
        .into_iter()
        .next()
    else {
        return Ok(ConfirmedCoin::Unavailable);
    };
    if ctx
        .query
        .is_outpoint_spent_at_fk(fk, vout, Some(view.height.0))
        .map_err(misc)?
    {
        return Ok(ConfirmedCoin::Unavailable);
    }
    if rbitcoin_consensus::policy::is_unspendable(&out.script) {
        return Ok(ConfirmedCoin::Unavailable);
    }
    let coinbase = ctx
        .query
        .is_coinbase_create(fk, create_height)
        .map_err(misc)?;
    Ok(ConfirmedCoin::Unspent(PinnedCoin {
        height: Some(create_height),
        value: out.value,
        script: ScriptBuf::from_bytes(out.script),
        coinbase,
    }))
}

fn apply_mempool_overlay(
    ctx: &RpcContext,
    outpoints: &[([u8; 32], u32)],
    confirmed: Vec<ConfirmedCoin>,
    include_mempool: bool,
) -> Vec<Option<PinnedCoin>> {
    if !include_mempool {
        return confirmed
            .into_iter()
            .map(|slot| match slot {
                ConfirmedCoin::Unspent(coin) => Some(coin),
                ConfirmedCoin::Unavailable | ConfirmedCoin::NotInChain => None,
            })
            .collect();
    }
    let mp = &ctx.mempool;
    let ops: Vec<bitcoin::OutPoint> = outpoints
        .iter()
        .map(|&(txid, vout)| bitcoin::OutPoint {
            txid: Txid::from_byte_array(txid),
            vout,
        })
        .collect();
    confirmed
        .into_iter()
        .zip(mp.outpoint_overlays(&ops))
        .map(|(slot, overlay)| match (slot, overlay) {
            (ConfirmedCoin::Unavailable, _) | (_, rbitcoin_net::MempoolOutpoint::Spent) => None,
            (ConfirmedCoin::Unspent(coin), rbitcoin_net::MempoolOutpoint::Unspent(_)) => Some(coin),
            (ConfirmedCoin::NotInChain, rbitcoin_net::MempoolOutpoint::Unspent(mempool_out)) => {
                mempool_out.map(|out| PinnedCoin {
                    height: None,
                    value: out.value.to_sat(),
                    script: out.script_pubkey,
                    coinbase: false,
                })
            }
        })
        .collect()
}

fn retry_utxo_sample(attempt: u32, msg: &'static str, last_error: &mut &'static str) {
    *last_error = msg;
    if attempt + 1 < UTXO_VIEW_SAMPLES {
        std::thread::sleep(std::time::Duration::from_millis((1u64 << attempt).min(16)));
    }
}

fn read_utxos_at_view(
    ctx: &RpcContext,
    view: &rbitcoin_query::ChainView,
    outpoints: &[([u8; 32], u32)],
    include_mempool: bool,
) -> Result<Vec<Option<PinnedCoin>>, Value> {
    let mut confirmed = Vec::with_capacity(outpoints.len());
    for &(txid, vout) in outpoints {
        confirmed.push(confirmed_coin_at_view(ctx, view, &txid, vout)?);
    }
    Ok(apply_mempool_overlay(
        ctx,
        outpoints,
        confirmed,
        include_mempool,
    ))
}

/// Resolve `outpoints` against one consistent tip view and mempool settlement generation.
pub(crate) fn lookup_utxos_pinned(
    ctx: &RpcContext,
    outpoints: &[([u8; 32], u32)],
    include_mempool: bool,
) -> Result<PinnedUtxoBatch, UtxoLookupError> {
    #[cfg(debug_assertions)]
    let mut hook = ScopedChainViewHook::take();
    let misc =
        |e: rbitcoin_query::QueryError| UtxoLookupError::Rpc(rpc_error(ERR_MISC, e.to_string()));
    let mut last_error = "chain view moved";
    for attempt in 0..UTXO_VIEW_SAMPLES {
        let settle0 = rbitcoin_net::pool_settle(Some(ctx.mempool.as_ref()));
        if rbitcoin_net::require_settled(Some(ctx.mempool.as_ref()), settle0).is_err() {
            return Err(UtxoLookupError::Busy("chain view moved"));
        }
        let view = match ctx.query.sample_utxo_view().map_err(misc)? {
            rbitcoin_query::UtxoViewSample::Empty => return Err(UtxoLookupError::Empty),
            rbitcoin_query::UtxoViewSample::Ready(view) => view,
            rbitcoin_query::UtxoViewSample::Busy => {
                retry_utxo_sample(attempt, "chain view moved", &mut last_error);
                continue;
            }
            rbitcoin_query::UtxoViewSample::AnnotationsPending => {
                retry_utxo_sample(attempt, "spend annotations pending", &mut last_error);
                continue;
            }
        };
        let coins = read_utxos_at_view(ctx, &view.chain, outpoints, include_mempool)
            .map_err(UtxoLookupError::Rpc)?;
        #[cfg(debug_assertions)]
        hook.fire(ctx, ChainViewHookPoint::BeforeRecheck);
        let current = view.still_current(&ctx.query).map_err(misc)?;
        if current && rbitcoin_net::require_settled(Some(ctx.mempool.as_ref()), settle0).is_ok() {
            return Ok(PinnedUtxoBatch {
                view: view.chain,
                coins,
            });
        }
        last_error = "chain view moved";
    }
    Err(UtxoLookupError::Busy(last_error))
}

pub fn gettxout(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["txid", "n", "include_mempool"])?;
    let hex = params.req_str(0, "txid")?;
    let n: u32 = params.req_core_int(1, "n")?;
    let include_mempool = params.opt_bool(2, "include_mempool")?.unwrap_or(true);
    let want = parse_hash32_display(hex)?;
    let mut batch = match lookup_utxos_pinned(ctx, &[(want, n)], include_mempool) {
        Ok(batch) => batch,
        Err(UtxoLookupError::Empty) => return Ok(Value::Null),
        Err(UtxoLookupError::Busy(msg)) => return Err(rpc_error(ERR_MISC, msg)),
        Err(UtxoLookupError::Rpc(err)) => return Err(err),
    };
    let Some(coin) = batch.coins.pop().flatten() else {
        return Ok(Value::Null);
    };
    let confs = match coin.height {
        Some(height) => batch.view.height.0.saturating_sub(height).saturating_add(1),
        None => 0,
    };
    Ok(json!({
        "bestblock": hash_hex_display(&batch.view.hash),
        "confirmations": confs,
        "value": sat_btc_json(coin.value as i64),
        "scriptPubKey": script_pubkey_json(&coin.script, rpc_btc_network(ctx.network)),
        "coinbase": coin.coinbase,
    }))
}

/// Core's name for the BIP158 basic filter index (`-blockfilterindex`).
const BASIC_FILTER_INDEX: &str = "basic block filter index";

/// Our name for the `--sh-index` scripthash history index. Core has none.
const SCRIPTHASH_INDEX: &str = "scripthashindex";

pub fn getindexinfo(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["index_name"])?;
    let tip = ctx.query.tip_height().map(|h| h.0).unwrap_or(0);
    let txindex = json!({
        "synced": true,
        "best_block_height": tip,
    });
    // With --block-filter-index, Core lists the filter index too: synced once the committed
    // filters reach the tip, at the last filtered height.
    let filters = if ctx.query.block_filter_enabled() {
        let hwm = ctx
            .query
            .basic_filter_hwm()
            .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
        Some(json!({
            "synced": ctx.query.block_filter_lag_heights() == 0,
            "best_block_height": hwm.unwrap_or(0),
        }))
    } else {
        None
    };
    let scripthash = ctx.query.sh_index_enabled().then(|| {
        let served = ctx
            .query
            .sh_read_enter()
            .and_then(|guard| ctx.query.sh_served_through(&guard));
        json!({
            "synced": served.is_some_and(|(_, at_tip)| at_tip),
            "best_block_height": served.map_or(0, |(height, _)| height),
        })
    });
    let mut all = json!({ "txindex": txindex });
    if let Some(f) = filters {
        all[BASIC_FILTER_INDEX] = f;
    }
    if let Some(s) = scripthash {
        all[SCRIPTHASH_INDEX] = s;
    }
    match params.get(0, "index_name") {
        None | Some(Value::Null) => Ok(all),
        Some(Value::String(name)) => Ok(all
            .get(name)
            .map_or_else(|| json!({}), |entry| json!({ name: entry }))),
        Some(_) => Err(rpc_error(ERR_INVALID_PARAMS, "index_name must be a string")),
    }
}

pub fn getchaintips(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&[])?;
    let tips: Vec<Value> = ctx
        .chain
        .chaintips()
        .into_iter()
        .map(|t| {
            json!({
                "height": t.height,
                "hash": hash_hex_display(&t.hash.to_byte_array()),
                "branchlen": t.branchlen,
                "status": t.status,
            })
        })
        .collect();
    Ok(json!(tips))
}

/// The wait in milliseconds. Core waits without end at 0; here that is the cap.
pub fn wait_timeout_ms(params: &RpcParams, idx: usize, name: &str) -> Result<u64, Value> {
    Ok(match params.opt_u64(idx, name)?.unwrap_or(30_000) {
        0 => super::RPC_WAIT_TIMEOUT_MS,
        ms => ms.min(super::RPC_WAIT_TIMEOUT_MS),
    })
}

pub fn tip_hash_height(ctx: &RpcContext) -> Result<(String, u32), Value> {
    let h = ctx
        .query
        .tip_height()
        .ok_or_else(|| rpc_error(ERR_MISC, "no tip"))?;
    let (_, rec) = ctx
        .query
        .header_at_height(h)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        .ok_or_else(|| rpc_error(ERR_MISC, "tip header missing"))?;
    Ok((hash_hex_display(&rec.hash), h.0))
}

pub fn buried_row(height: u32, at: u32) -> Value {
    // Core `DeploymentActiveAfter`: active for the *next* block after `at`.
    json!({
        "type": "buried",
        "height": height,
        "active": at.saturating_add(1) >= height,
    })
}

/// Buried deployments from the node's `ChainParams` (overlay heights included).
/// The P2MR and leaf version 0xc2 drafts (`hashstone`) have a row only where
/// they have a height (regtest, or a `hashstone@H` overlay): Core leaves out a
/// deployment that is not enabled.
pub fn buried_deployments(params: &rbitcoin_consensus::ChainParams, at: u32) -> Value {
    let mut rows = json!({
        "bip34": buried_row(params.btc.bip34_height, at),
        "bip66": buried_row(params.btc.bip66_height, at),
        "bip65": buried_row(params.btc.bip65_height, at),
        "csv": buried_row(params.csv_height(), at),
        "segwit": buried_row(params.segwit_height(), at),
        "taproot": buried_row(params.taproot_height(), at),
    });
    if params.hashstone_height() != u32::MAX {
        rows["hashstone"] = buried_row(params.hashstone_height(), at);
    }
    rows
}

pub fn getdeploymentinfo(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash"])?;
    core_arg_types(params, &[("blockhash", Some("string"))])?;
    let cp = super::ctx_params(ctx);
    let block = match params.opt_str(0, "blockhash")? {
        Some(hex) => stored_block_header(ctx, &parse_hash32_display(hex)?)?,
        None => {
            let h = ctx
                .query
                .tip_height()
                .ok_or_else(|| rpc_error(ERR_MISC, "no tip"))?;
            chain_header_at(ctx, h)?
        }
    };
    let mut deployments = buried_deployments(&cp, block.height);
    for id in rbitcoin_consensus::versionbits::DeploymentId::ALL {
        if let Some(row) = bip9_row(ctx, &cp, id, &block)? {
            deployments[id.name()] = row;
        }
    }
    Ok(json!({
        "hash": hash_hex_display(&block.rec.hash),
        "height": block.height,
        "deployments": deployments,
    }))
}

fn chain_header_at(ctx: &RpcContext, height: Height) -> Result<rbitcoin_query::ChainHeader, Value> {
    let (_, rec) = ctx
        .query
        .header_at_height(height)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?
        .ok_or_else(|| rpc_error(ERR_MISC, "tip header missing"))?;
    Ok(rbitcoin_query::ChainHeader {
        height: height.0,
        rec,
    })
}

/// Core `LookupBlockIndex`: any stored header, on the active chain or not.
/// The header is the one `hash` names. Its height walks `prev_fk` to the
/// first ancestor in the active-chain index; a height never changes, so a
/// concurrent reorg cannot make it wrong. A side branch longer than
/// [`OFF_CHAIN_WALK_MAX`] errors.
fn stored_block_header(
    ctx: &RpcContext,
    hash: &[u8; 32],
) -> Result<rbitcoin_query::ChainHeader, Value> {
    let misc = |e: rbitcoin_store::StoreError| rpc_error(ERR_MISC, e.to_string());
    let (_, rec) = ctx
        .query
        .get_header_by_hash(hash)
        .map_err(misc)?
        .ok_or_else(|| rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "Block not found"))?;
    let mut cur = rec.clone();
    for steps in 0..=OFF_CHAIN_WALK_MAX {
        if let Some(h) = ctx
            .query
            .confirmed_height_of_hash(&cur.hash)
            .map_err(misc)?
        {
            return Ok(rbitcoin_query::ChainHeader {
                height: h.0 + steps,
                rec,
            });
        }
        if cur.prev_fk.is_null() {
            return Ok(rbitcoin_query::ChainHeader { height: steps, rec });
        }
        cur = ctx.query.get_header(cur.prev_fk).map_err(misc)?;
    }
    Err(rpc_error(ERR_MISC, "side header walk exceeded"))
}

/// Core `SoftForkDescPushBack` for a BIP9 deployment. `None` for a
/// deployment that is never active (Core `DeploymentEnabled`).
fn bip9_row(
    ctx: &RpcContext,
    cp: &rbitcoin_consensus::ChainParams,
    id: rbitcoin_consensus::versionbits::DeploymentId,
    block: &rbitcoin_query::ChainHeader,
) -> Result<Option<Value>, Value> {
    let dep = cp.deployments.get(id);
    if dep.start == rbitcoin_consensus::versionbits::DeploymentStart::NeverActive {
        return Ok(None);
    }
    let info = ctx
        .query
        .deployment_info(cp, id, block)
        .map_err(|e| rpc_error(ERR_MISC, e.to_string()))?;
    let mut bip9 = serde_json::Map::new();
    if info.stats.is_some() {
        bip9.insert("bit".into(), json!(dep.bit));
    }
    bip9.insert("start_time".into(), json!(dep.start.start_time()));
    bip9.insert("timeout".into(), json!(dep.timeout));
    bip9.insert(
        "min_activation_height".into(),
        json!(dep.min_activation_height),
    );
    bip9.insert("status".into(), json!(info.current.name()));
    bip9.insert("since".into(), json!(info.since));
    bip9.insert("status_next".into(), json!(info.next.name()));
    if let Some(stats) = &info.stats {
        let mut statistics = json!({
            "period": stats.period,
            "elapsed": stats.elapsed,
            "count": stats.count,
        });
        if stats.threshold > 0 || stats.possible {
            statistics["threshold"] = json!(stats.threshold);
            statistics["possible"] = json!(stats.possible);
        }
        bip9.insert("statistics".into(), statistics);
        let signalling: String = stats
            .signalling
            .iter()
            .map(|&s| if s { '#' } else { '-' })
            .collect();
        bip9.insert("signalling".into(), json!(signalling));
    }
    let mut row = json!({"type": "bip9"});
    if let Some(height) = info.active_since {
        row["height"] = json!(height);
    }
    row["active"] = json!(info.active_since.is_some_and(|h| h <= block.height + 1));
    row["bip9"] = Value::Object(bip9);
    Ok(Some(row))
}

pub(crate) enum WaitFor {
    Block {
        hash: String,
        timeout_ms: u64,
    },
    Height {
        height: i32,
        timeout_ms: u64,
    },
    New {
        timeout_ms: u64,
        baseline: Option<String>,
    },
}

impl WaitFor {
    pub(crate) fn timeout_ms(&self) -> u64 {
        match self {
            Self::Block { timeout_ms, .. }
            | Self::Height { timeout_ms, .. }
            | Self::New { timeout_ms, .. } => *timeout_ms,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum WaitForMethod {
    Block,
    Height,
    New,
}

impl WaitForMethod {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "waitforblock" => Some(Self::Block),
            "waitforblockheight" => Some(Self::Height),
            "waitfornewblock" => Some(Self::New),
            _ => None,
        }
    }
}

/// Parse a `waitfor*` request once. The HTTP server waits on these fields and
/// dispatch validates with the same parser, so a request that fails parsing
/// here never arms a wait.
pub(crate) fn parse_waitfor(method: WaitForMethod, params: &RpcParams) -> Result<WaitFor, Value> {
    match method {
        WaitForMethod::Block => {
            params.reject_unknown(&["blockhash", "timeout"])?;
            let hash = wanted_block(params)?;
            let timeout_ms = wait_timeout_ms(params, 1, "timeout")?;
            Ok(WaitFor::Block { hash, timeout_ms })
        }
        WaitForMethod::Height => {
            params.reject_unknown(&["height", "timeout"])?;
            let height = params.req_core_int::<i32>(0, "height")?;
            let timeout_ms = wait_timeout_ms(params, 1, "timeout")?;
            Ok(WaitFor::Height { height, timeout_ms })
        }
        WaitForMethod::New => {
            params.reject_unknown(&["timeout", "current_tip"])?;
            let timeout_ms = wait_timeout_ms(params, 0, "timeout")?;
            let baseline = current_tip_baseline(params, 1)?;
            Ok(WaitFor::New {
                timeout_ms,
                baseline,
            })
        }
    }
}

pub fn waitforblock(params: &RpcParams) -> Result<Value, Value> {
    parse_waitfor(WaitForMethod::Block, params)?;
    http_waited_tip()
}

/// The `blockhash` that `waitforblock` waits for, in the form of a tip hash.
pub(crate) fn wanted_block(params: &RpcParams) -> Result<String, Value> {
    let hex = params.req_str(0, "blockhash")?;
    Ok(hash_hex_display(&parse_hash32_display(hex)?))
}

pub fn waitforblockheight(params: &RpcParams) -> Result<Value, Value> {
    parse_waitfor(WaitForMethod::Height, params)?;
    http_waited_tip()
}

/// Core's `waitforblockheight` loop: a tip at or above `want`, so a
/// negative height is reached at genesis.
pub(crate) fn height_reached(tip: u32, want: i32) -> bool {
    i64::from(tip) >= i64::from(want)
}

pub fn waitfornewblock(params: &RpcParams) -> Result<Value, Value> {
    parse_waitfor(WaitForMethod::New, params)?;
    http_waited_tip()
}

/// Core `current_tip`: the block the caller last saw, so a block that arrived
/// between two calls ends the wait instead of landing inside the baseline the
/// node takes when the call starts.
fn current_tip_baseline(params: &RpcParams, idx: usize) -> Result<Option<String>, Value> {
    match params.opt_str(idx, "current_tip")? {
        Some(hex) => Ok(Some(hash_hex_display(&parse_hash32_display(hex)?))),
        None => Ok(None),
    }
}

/// The tip read that ended the HTTP long-poll's wait, or that read's error.
/// That wait is the only tip wait and the only tip read. Without it a
/// `waitfor*` method is unknown, the way [`dispatch`] answers a
/// [`request_task_method`].
fn http_waited_tip() -> Result<Value, Value> {
    if !super::http_wait_satisfied() {
        return Err(rpc_error(ERR_METHOD_NOT_FOUND, "Method not found"));
    }
    let read =
        super::take_http_wait_snap().ok_or_else(|| rpc_error(ERR_MISC, "tip unavailable"))?;
    let (hash, height) = read?;
    Ok(json!({ "hash": hash, "height": height }))
}

fn block_missing_or_misc(e: impl std::fmt::Display) -> Value {
    let s = e.to_string();
    if s.contains("Block not found") {
        rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "Block not found")
    } else {
        rpc_error(ERR_MISC, s)
    }
}

pub fn parse_blockhash_param(params: &RpcParams) -> Result<bitcoin::BlockHash, Value> {
    let hex = params.req_str(0, "blockhash")?;
    let b = parse_hash32_display(hex)?;
    Ok(bitcoin::BlockHash::from_byte_array(b))
}

pub async fn invalidateblock_async(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash"])?;
    let hash = parse_blockhash_param(params)?;
    ctx.chain
        .invalidate_block_async(hash)
        .await
        .map_err(block_missing_or_misc)?;
    Ok(Value::Null)
}

pub fn submitheader(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["hexdata"])?;
    let hex = params.req_str(0, "hexdata")?;
    let header = decode_header_hex(hex)?;
    ctx.chain
        .process_submitted_header(&header)
        .map_err(|e| rpc_error(ERR_VERIFY_ERROR, e))?;
    Ok(Value::Null)
}

pub fn decode_header_hex(hex: &str) -> Result<bitcoin::block::Header, Value> {
    let raw = rbitcoin_primitives::hex_decode(hex)
        .map_err(|_| rpc_error(ERR_DESERIALIZATION, "Block header decode failed"))?;
    if raw.len() >= 80 {
        if let Ok(h) = deserialize::<bitcoin::block::Header>(&raw[..80]) {
            return Ok(h);
        }
    }
    deserialize::<Block>(&raw)
        .map(|b| b.header)
        .map_err(|_| rpc_error(ERR_DESERIALIZATION, "Block header decode failed"))
}

pub async fn reconsiderblock_async(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash"])?;
    let hash = parse_blockhash_param(params)?;
    ctx.chain
        .reconsider_block_async(hash)
        .await
        .map_err(block_missing_or_misc)?;
    Ok(Value::Null)
}

pub async fn preciousblock_async(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["blockhash"])?;
    let hash = parse_blockhash_param(params)?;
    ctx.chain
        .precious_block_async(hash)
        .await
        .map_err(block_missing_or_misc)?;
    Ok(Value::Null)
}
