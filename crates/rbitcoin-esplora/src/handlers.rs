//! Esplora route handlers beyond tip/header/basic tx.

use crate::server::{
    attach_chain_view, bad_request, block_hash_hex, block_not_found, block_store_err, hash_or_400,
    joined, joined_with, json_bytes_reply, json_reply_here, listed_output_count, maybe_attach_view,
    not_found, parse_hash32, parse_path_hash32, parse_scripthash, pin_or_reject, plain_ok,
    scripthash_or_400, shared_json_response, store_err, tx_body_source, tx_not_found, tx_store_err,
    tx_unconfirmed_not_found, tx_unconfirmed_store_err, AppState, AsOf, FlightGuard, FlightSlot,
    GbtCache, GbtFlightOutcome, JoinClient, SharedReply, TxBody, TxidsBuildResult,
};
use crate::tx_json::{
    build_tx_json, build_tx_json_from_tx, confirmed_status_json_in, history_items_to_tx_json,
    tx_status_json_in, utxo_list_body, vout_fields,
};
use axum::body::Bytes;
use axum::extract::{Path, Query as AxumQuery, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bitcoin::address::Address;
use bitcoin::consensus::{deserialize, encode::serialize, Encodable};
use bitcoin::hashes::Hash;
use bitcoin::pow::{CompactTarget, Target};
use bitcoin::{MerkleBlock, Network, OutPoint, Txid};
use rbitcoin_net::{
    joined_read, joined_read_at, joined_read_once, HoldWait, JoinedRead, MempoolHub, ReadRefused,
    RemovalReason,
};
use rbitcoin_primitives::{Fk, Height};

use rbitcoin_query::{
    ChainView, ChainViewKind, HistoryFilter, Query, ScriptHashChainStats, ScriptHashTxSummary,
    ShJoinSlot,
};
use rbitcoin_store::{script_hash, StoreError};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[doc(hidden)]
pub const MULTI_ADDRESS_LIMIT: usize = 300;
/// Esplora mempool history on `/txs` and `/txs/mempool`.
#[doc(hidden)]
pub const MEMPOOL_TX_PAGE: usize = 50;
/// Rows of one `/txs` page in all without `limit`, mempool rows first and
/// confirmed rows after them up to that total: mempool/electrs `e55bd2a`
/// `max_txs`, whose default is `--rest-default-max-mempool-txs`, 50
/// (`src/config.rs:253-257`, read at `src/rest.rs:978` for one script and
/// `:1077` for `POST /scripthashes/txs`).
#[doc(hidden)]
pub const TXS_PAGE: usize = 50;

#[doc(hidden)]
pub type JoinBag = HashMap<[u8; 32], Arc<ShJoinSlot>>;

/// Height of a stored header's last active ancestor, and its own.
/// O(stale branch depth), capped at 10,000 headers. Callers refresh the
/// active height index once before this walk.
fn stored_header_heights(
    query: &Query,
    rec: &rbitcoin_store::HeaderRecord,
) -> Result<(Height, Height), StoreError> {
    let mut rec = rec.clone();
    for depth in 0..10_000u32 {
        if let Some(height) = query.published_height_of_hash(&rec.hash) {
            return Ok((height, Height(height.0 + depth)));
        }
        if rec.prev_fk.is_null() {
            return Ok((Height(0), Height(depth)));
        }
        rec = query.get_header(rec.prev_fk)?;
    }
    Err(StoreError::NotFound)
}

fn stored_header_median_time(
    query: &Query,
    rec: &rbitcoin_store::HeaderRecord,
) -> Result<u32, StoreError> {
    let mut rec = rec.clone();
    let mut times = Vec::with_capacity(11);
    loop {
        times.push(rec.timestamp);
        if times.len() == 11 || rec.prev_fk.is_null() {
            break;
        }
        rec = query.get_header(rec.prev_fk)?;
    }
    let window = rbitcoin_primitives::MedianWindow::new(&times).map_err(StoreError::Corrupt)?;
    Ok(rbitcoin_primitives::median_time_past_times(window))
}

fn stored_block_tx_span(query: &Query, hash: &[u8; 32]) -> Result<(Fk, u32), StoreError> {
    let (header_fk, _) = query
        .connected_block_header(hash)?
        .ok_or(StoreError::NotFound)?;
    query
        .store()
        .header_txs
        .get_range(header_fk)?
        .ok_or(StoreError::NotFound)
}

/// Esplora `GET /block/:hash` JSON for an active or archived stale block hash.
pub fn block_summary_json(
    query: &Query,
    hash: &[u8; 32],
) -> Result<Value, rbitcoin_query::QueryError> {
    let (header_fk, rec) = query
        .connected_block_header(hash)?
        .ok_or(StoreError::NotFound)?;
    let (_, tx_count) = query
        .store()
        .header_txs
        .get_range(header_fk)?
        .ok_or(StoreError::NotFound)?;
    let best_height = query.published_height_of_hash(hash);
    let height = match best_height {
        Some(h) => h,
        None => stored_header_heights(query, &rec)?.1,
    };
    let prev_hash = if rec.prev_fk.is_null() {
        [0u8; 32]
    } else {
        query.store().get_header(rec.prev_fk)?.hash
    };
    let size_weight = match best_height {
        Some(_) => query.block_size_weight(header_fk)?,
        None => query.stamped_block_size_weight(header_fk)?,
    };
    let (size, weight) = size_weight.ok_or(StoreError::NotFound)?;
    let difficulty =
        Target::from_compact(CompactTarget::from_consensus(rec.bits)).difficulty_float();
    let mediantime = match best_height {
        Some(h) => block_median_time(query, h)?,
        None => stored_header_median_time(query, &rec)?,
    };
    Ok(json!({
        "id": block_hash_hex(hash),
        "height": height.0,
        "version": rec.version,
        "timestamp": rec.timestamp,
        "tx_count": tx_count,
        "size": size,
        "weight": weight,
        "merkle_root": block_hash_hex(&rec.merkle_root),
        "previousblockhash": if height.0 == 0 {
            Value::Null
        } else {
            json!(block_hash_hex(&prev_hash))
        },
        "mediantime": mediantime,
        "nonce": rec.nonce,
        "bits": rec.bits,
        "difficulty": difficulty,
    }))
}

/// Block-summary median time.
///
/// [`rbitcoin_query::median_time_past`] owns the window, including an MTP-cache
/// hit. A missing best-chain header in that window stays [`StoreError::NotFound`]:
/// a confirm-parent plan or a warm cache must not fill a hole in that window.
/// `BadPrev` on that gap is the same 404, not HTTP 500.
#[doc(hidden)]
pub fn block_median_time(query: &Query, height: Height) -> Result<u32, StoreError> {
    if best_chain_window_has_a_hole(query, height)? {
        return Err(StoreError::NotFound);
    }
    match rbitcoin_query::median_time_past(query, height) {
        Ok(t) => Ok(t),
        Err(rbitcoin_query::ConfirmError::Store(StoreError::Corrupt(
            "confirm: load incomplete (parent header plan missing above tip)",
        ))) => Err(StoreError::NotFound),
        Err(rbitcoin_query::ConfirmError::Store(e)) => Err(e),
        Err(rbitcoin_query::ConfirmError::Rules(rbitcoin_consensus::ConsensusError::BadPrev)) => {
            Err(StoreError::NotFound)
        }
        Err(rbitcoin_query::ConfirmError::Rules(_)) => {
            Err(StoreError::Corrupt("invariant: empty median time"))
        }
    }
}

/// Any missing header in the 11-block window is a hole. The query median
/// would otherwise read a confirm-parent plan or the MTP ring.
fn best_chain_window_has_a_hole(query: &Query, height: Height) -> Result<bool, StoreError> {
    let start = height.0.saturating_sub(10);
    for h in start..=height.0 {
        if query.header_at_height(Height(h))?.is_none() {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn block_json(State(st): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    let hash = match hash_or_400(&hash_hex) {
        Ok(h) => h,
        Err(r) => return r,
    };
    let q = std::sync::Arc::clone(&st.query);
    spawn_join(move || match block_summary_json(&q, &hash) {
        Ok(v) => json_reply_here(v),
        Err(e) => block_store_err(e),
    })
    .await
}

pub async fn block_raw(State(st): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    let hash = match hash_or_400(&hash_hex) {
        Ok(h) => h,
        Err(r) => return r,
    };
    let q = std::sync::Arc::clone(&st.query);
    spawn_join(move || {
        match q.connected_block_header(&hash) {
            Ok(Some(_)) => {}
            Ok(None) => return block_not_found(),
            Err(e) => return block_store_err(e),
        }
        match q.reconstruct_archived_block(&hash) {
            Ok(Some(block)) => {
                let raw = serialize(&block);
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/octet-stream")],
                    raw,
                )
                    .into_response()
            }
            Ok(None) => block_not_found(),
            Err(e) => block_store_err(e),
        }
    })
    .await
}

// At the tip, `<=` looks up tip+1, which is absent, so next_best stays null.
fn height_below_tip(h: u32, tip: u32) -> bool {
    h < tip
}

pub async fn block_status(State(st): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    let hash = match hash_or_400(&hash_hex) {
        Ok(h) => h,
        Err(r) => return r,
    };
    let q = std::sync::Arc::clone(&st.query);
    spawn_join(move || {
        let rec = match q.get_header_by_hash(&hash) {
            Ok(Some((_, rec))) => rec,
            Ok(None) => return block_not_found(),
            Err(e) => return block_store_err(e),
        };
        // Pinned before the index refresh and the walk: a block that connects
        // meanwhile then sits above this tip, never beside the chain.
        let view = match pin_or_reject(&q, ChainViewKind::Tip, None) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let tip = view.as_ref().map(|v| v.height);
        if let Err(e) = q.confirmed_height_of_hash(&hash) {
            return block_store_err(e);
        }
        let on_chain = q
            .published_height_of_hash(&hash)
            .filter(|h| tip.is_some_and(|tip| *h <= tip));
        let resp = match on_chain {
            None => match stored_header_heights(&q, &rec) {
                // The next blocks of this chain, not connected yet. "Not in
                // the best chain" would tell a client that a reorg took them.
                Ok((fork, _))
                    if tip.is_none_or(|tip| fork >= tip) && !q.was_disconnected(&hash) =>
                {
                    block_not_found()
                }
                Ok((_, h)) => json_reply_here(json!({
                    "in_best_chain": false,
                    "height": h.0,
                    "next_best": null,
                })),
                Err(e) => return block_store_err(e),
            },
            Some(h) => {
                let next_best = if tip.is_some_and(|tip| height_below_tip(h.0, tip.0)) {
                    match q.header_at_height(Height(h.0 + 1)) {
                        Ok(Some((_fk, rec))) => json!(block_hash_hex(&rec.hash)),
                        _ => Value::Null,
                    }
                } else {
                    Value::Null
                };
                json_reply_here(json!({
                    "in_best_chain": true,
                    "height": h.0,
                    "next_best": next_best,
                }))
            }
        };
        maybe_attach_view(resp, view)
    })
    .await
}

/// `f` on the blocking pool with one armed store permit
/// ([`rbitcoin_net::armed_blocking`]). A heavy join that found the turn
/// taken runs `f` again once the turn is free, handed the refused value.
pub(crate) async fn store_blocking<T: Send + 'static>(
    mut f: impl FnMut(Option<T>) -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let sh_hold = crate::server::sh_read_hold();
    rbitcoin_net::armed_blocking(move |refused| {
        let _sh_hold = sh_hold.clone();
        f(refused)
    })
    .await
}

pub async fn block_txid_at(
    State(st): State<AppState>,
    Path((hash_hex, index)): Path<(String, u32)>,
) -> Response {
    spawn_join(move || {
        let hash = match hash_or_400(&hash_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        let (first, count) = match stored_block_tx_span(&st.query, &hash) {
            Ok(span) => span,
            Err(e) => return block_store_err(e),
        };
        if index >= count {
            return (StatusCode::NOT_FOUND, "tx index out of range").into_response();
        }
        match st
            .query
            .store()
            .txs
            .body_txid(Fk(first.0 + u64::from(index)))
        {
            Ok(txid) => plain_ok(block_hash_hex(&txid)),
            Err(e) => block_store_err(e),
        }
    })
    .await
}

/// `GET /blocks` — 10 newest from tip.
pub async fn blocks_tip(State(st): State<AppState>) -> Response {
    spawn_join(move || blocks_from(&st, None)).await
}

/// `GET /blocks/:start_height` — 10 blocks starting at `start_height` downward.
pub async fn blocks_from_height(State(st): State<AppState>, Path(start): Path<u32>) -> Response {
    spawn_join(move || blocks_from(&st, Some(start))).await
}

// `start == tip` assigns that height either way. `start > tip` clamps either way.
fn clamp_block_start(h: u32, tip: u32) -> u32 {
    if h > tip {
        tip
    } else {
        h
    }
}

#[doc(hidden)]
pub fn blocks_from(st: &AppState, start: Option<u32>) -> Response {
    let view = match pin_or_reject(&st.query, ChainViewKind::Tip, None) {
        Ok(Some(v)) => v,
        Ok(None) => return json_reply_here(json!([])),
        Err(r) => return r,
    };
    let tip = view.height.0;
    let mut h = clamp_block_start(start.unwrap_or(tip), tip);
    let mut out = Vec::new();
    for _ in 0..10 {
        let height = Height(h);
        let Ok(Some((_fk, rec))) = st.query.header_at_height(height) else {
            break;
        };
        match block_summary_json(&st.query, &rec.hash) {
            Ok(v) => out.push(v),
            Err(e) => return store_err(e),
        }
        if h == 0 {
            break;
        }
        h -= 1;
    }
    maybe_attach_view(json_reply_here(out), Some(view))
}

pub async fn block_txids(State(st): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    spawn_join(move || {
        let hash = match hash_or_400(&hash_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        let header_fk = match st.query.connected_block_header(&hash) {
            Ok(Some((fk, _))) => fk,
            Ok(None) => return block_not_found(),
            Err(e) => return block_store_err(e),
        };
        match st.query.header_txids(header_fk) {
            Ok(ids) => json_reply_here(ids.iter().map(block_hash_hex).collect::<Vec<_>>()),
            Err(e) => block_store_err(e),
        }
    })
    .await
}

/// `GET /block/:hash/txs/summary` — `[txid, fee, weight, value]` per tx, coinbase first.
pub async fn block_txs_summary(
    State(st): State<AppState>,
    Path(hash_hex): Path<String>,
) -> Response {
    spawn_join(move || {
        let Ok(hash) = parse_path_hash32(&hash_hex) else {
            return not_found();
        };
        match st.query.block_tx_summary(&hash) {
            Ok(Some(rows)) => json_reply_here(
                rows.iter()
                    .map(|r| json!([block_hash_hex(&r.txid), r.fee_sat, r.weight, r.value_sat]))
                    .collect::<Vec<_>>(),
            ),
            Ok(None) => not_found(),
            Err(e) => store_err(e),
        }
    })
    .await
}

/// Optional start index via path: `/block/:hash/txs` or `/block/:hash/txs/:start`.
pub async fn block_txs_start(
    State(st): State<AppState>,
    Path((hash_hex, start)): Path<(String, u32)>,
) -> Response {
    spawn_join(move || block_txs_impl(st.clone(), &hash_hex, start)).await
}

pub async fn block_txs_0(State(st): State<AppState>, Path(hash_hex): Path<String>) -> Response {
    spawn_join(move || block_txs_impl(st.clone(), &hash_hex, 0)).await
}

#[doc(hidden)]
pub fn block_txs_impl(st: AppState, hash_hex: &str, start: u32) -> Response {
    if !start.is_multiple_of(25) {
        return (
            StatusCode::BAD_REQUEST,
            "start_index must be a multiple of 25",
        )
            .into_response();
    }
    let hash = match hash_or_400(hash_hex) {
        Ok(h) => h,
        Err(r) => return r,
    };
    let (first, count) = match stored_block_tx_span(&st.query, &hash) {
        Ok(span) => span,
        Err(e) => return block_store_err(e),
    };
    if start >= count {
        return (StatusCode::NOT_FOUND, "start index out of range").into_response();
    }
    // Pinned after the block was found connected, so it covers the block.
    let view = match pin_or_reject(&st.query, ChainViewKind::Tip, None) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let end = start.saturating_add(25).min(count);
    let mut out = Vec::with_capacity((end - start) as usize);
    for index in start..end {
        let fk = Fk(first.0 + u64::from(index));
        match build_tx_json(&st.query, fk, st.network, view.as_ref()) {
            Ok(v) => out.push(v),
            Err(e) => return block_store_err(e),
        }
    }
    maybe_attach_view(json_reply_here(out), view)
}

pub async fn tx_merkle_proof(State(st): State<AppState>, Path(txid_hex): Path<String>) -> Response {
    spawn_join(move || tx_merkle_proof_sync(st.clone(), txid_hex.clone())).await
}

#[doc(hidden)]
pub fn tx_merkle_proof_sync(st: AppState, txid_hex: String) -> Response {
    let (txid, height, view) = match confirmed_tx_at_tip(&st, &txid_hex) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match st.query.merkle_proof(height, &txid) {
        Ok(proof) => {
            let merkle: Vec<String> = proof.merkle.iter().map(block_hash_hex).collect();
            let body = json_reply_here(json!({
                "block_height": proof.block_height,
                "merkle": merkle,
                "pos": proof.pos,
            }));
            maybe_attach_view(body, Some(view))
        }
        Err(e) => tx_unconfirmed_store_err(e),
    }
}

/// `GET /tx/:txid/raw` — consensus-encoded transaction bytes.
pub async fn tx_raw(State(st): State<AppState>, Path(txid_hex): Path<String>) -> Response {
    spawn_join(move || {
        let txid = match hash_or_400(&txid_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        let (raw, view) = match tx_body_source(&st, &txid) {
            Ok(Some(TxBody::Stored(fk, view))) => match st.query.tx_wire_bytes(fk) {
                Ok(raw) => (raw, Some(view)),
                Err(e) => return tx_store_err(e),
            },
            Ok(Some(TxBody::Mempool(tx))) => (bitcoin::consensus::serialize(&tx), None),
            Ok(None) => return tx_not_found(),
            Err(e) => return tx_store_err(e),
        };
        let resp = (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            raw,
        );
        maybe_attach_view(resp.into_response(), view)
    })
    .await
}

#[cfg(debug_assertions)]
type MerkleblockHook = Box<dyn FnOnce()>;

#[cfg(debug_assertions)]
thread_local! {
    static AFTER_MERKLEBLOCK_BLOCK_READ: std::cell::RefCell<Option<MerkleblockHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `f` once in the next merkleblock proof on this thread, after the
/// proof has read which block is at the transaction's height and before it
/// reads anything else.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn after_next_merkleblock_block_read(f: impl FnOnce() + 'static) {
    AFTER_MERKLEBLOCK_BLOCK_READ.with(|h| *h.borrow_mut() = Some(Box::new(f)));
}

/// `GET /tx/:txid/merkleblock-proof` — BIP37 merkleblock as hex (Blockstream shape).
pub async fn tx_merkleblock_proof(
    State(st): State<AppState>,
    Path(txid_hex): Path<String>,
) -> Response {
    spawn_join(move || tx_merkleblock_proof_sync(st.clone(), txid_hex.clone())).await
}

#[doc(hidden)]
pub fn tx_merkleblock_proof_sync(st: AppState, txid_hex: String) -> Response {
    let (txid, height, view) = match confirmed_tx_at_tip(&st, &txid_hex) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let (header_fk, rec) = match st.query.header_at_height(height) {
        Ok(Some(block)) => block,
        Ok(None) => return tx_unconfirmed_not_found(),
        Err(e) => return tx_unconfirmed_store_err(e),
    };
    #[cfg(debug_assertions)]
    if let Some(f) = AFTER_MERKLEBLOCK_BLOCK_READ.with(|h| h.borrow_mut().take()) {
        f();
    }
    let ids = match st.query.header_txids(header_fk) {
        Ok(v) => v,
        Err(e) => return tx_unconfirmed_store_err(e),
    };
    if !ids.iter().any(|t| t == &txid) {
        return tx_unconfirmed_not_found();
    }
    let header = match st.query.wire_header_from_record(&rec) {
        Ok(h) => h,
        Err(e) => return tx_unconfirmed_store_err(e),
    };
    let txids: Vec<bitcoin::Txid> = ids
        .into_iter()
        .map(bitcoin::Txid::from_byte_array)
        .collect();
    let want = bitcoin::Txid::from_byte_array(txid);
    let mb = MerkleBlock::from_header_txids_with_predicate(&header, &txids, |t| *t == want);
    let mut raw = Vec::new();
    if mb.consensus_encode(&mut raw).is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "merkleblock encode").into_response();
    }
    maybe_attach_view(
        plain_ok(rbitcoin_primitives::hex_encode(&(raw))),
        Some(view),
    )
}

/// The txid, its height and the pinned tip for a proof of a confirmed
/// transaction, else the reply. The pin comes after the height, so it covers
/// the block of a transaction that has just been confirmed.
#[allow(clippy::result_large_err)] // axum Response, same as pin_or_reject
fn confirmed_tx_at_tip(
    st: &AppState,
    txid_hex: &str,
) -> Result<([u8; 32], Height, ChainView), Response> {
    let txid = hash_or_400(txid_hex)?;
    let row = st
        .query
        .tx_fk_by_txid(&txid)
        .and_then(|fk| match fk {
            Some(fk) => Ok(st.query.store().tx_height_get(fk)?.map(|h| (fk, h))),
            None => Ok(None),
        })
        .map_err(tx_unconfirmed_store_err)?;
    let Some((fk, height)) = row else {
        return Err(tx_unconfirmed_not_found());
    };
    let view = pinned_tip(&st.query, None)?;
    match st
        .query
        .store()
        .is_confirmed_strong_at(fk, Some(view.height.0))
    {
        Ok(true) => Ok((txid, Height(height), view)),
        Ok(false) => Err(tx_unconfirmed_not_found()),
        Err(e) => Err(tx_unconfirmed_store_err(e)),
    }
}

/// One confirmed output: script, value, boolean `spent`, creating-tx `status`.
fn output_at_view(
    query: &Query,
    network: Network,
    fk: Fk,
    txid: &[u8; 32],
    vout: u32,
    view: &ChainView,
) -> Result<Value, StoreError> {
    let out = query.tx_output_at_fk(fk, vout)?;
    let spent = query.is_outpoint_spent_at(txid, vout, Some(view.height.0))?;
    let mut obj = vout_fields(&out.script, out.value, network);
    obj["spent"] = json!(spent);
    obj["status"] = tx_status_json_in(query, fk, view)?;
    Ok(obj)
}

fn genesis_coinbase(query: &Query, fk: Fk) -> Result<bool, StoreError> {
    let Some(0) = query.store().tx_height_get(fk)? else {
        return Ok(false);
    };
    query.is_coinbase_create(fk, 0)
}

#[allow(clippy::result_large_err)] // axum Response, same as pin_or_reject
fn pinned_tip(query: &Query, asof: Option<[u8; 32]>) -> Result<ChainView, Response> {
    match pin_or_reject(query, ChainViewKind::Tip, asof)? {
        Some(view) => Ok(view),
        None => Err(not_found()),
    }
}

/// Position lookup shared by the single GET and every batch slot.
/// `Ok(None)` is a missing slot (404 on a GET, `null` in a batch).
fn output_at_height(
    st: &AppState,
    view: &ChainView,
    height: u32,
    index: u32,
    vout: u32,
) -> Result<Option<Value>, StoreError> {
    if height > view.height.0 || (height == 0 && index == 0) {
        return Ok(None);
    }
    let fk = match st.query.tx_fk_at_height(Height(height), index) {
        Ok(fk) => fk,
        Err(StoreError::NotFound) => return Ok(None),
        Err(e) => return Err(e),
    };
    let txid = st.query.store().txs.body_txid(fk)?;
    match output_at_view(&st.query, st.network, fk, &txid, vout, view) {
        Ok(v) => Ok(Some(v)),
        Err(StoreError::NotFound) => Ok(None),
        Err(e) => Err(e),
    }
}

fn json_u32(v: &Value) -> Option<u32> {
    u32::try_from(v.as_u64()?).ok()
}

/// `GET /block-height/{height}/tx/{index}`. Same document as `GET /tx/{txid}`.
pub async fn block_height_tx(
    State(st): State<AppState>,
    Path((height, index)): Path<(u32, u32)>,
    AsOf(asof): AsOf,
) -> Response {
    spawn_join(move || {
        let view = match pinned_tip(&st.query, asof) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if height > view.height.0 {
            return not_found();
        }
        let fk = match st.query.tx_fk_at_height(Height(height), index) {
            Ok(fk) => fk,
            Err(StoreError::NotFound) => return not_found(),
            Err(e) => return store_err(e),
        };
        match build_tx_json(&st.query, fk, st.network, Some(&view)) {
            Ok(v) => maybe_attach_view(json_reply_here(v), Some(view)),
            Err(e) => store_err(e),
        }
    })
    .await
}

/// `GET /block-height/{height}/tx/{index}/out/{vout}`.
pub async fn block_height_tx_out(
    State(st): State<AppState>,
    Path((height, index, vout)): Path<(u32, u32, u32)>,
    AsOf(asof): AsOf,
) -> Response {
    spawn_join(move || {
        let view = match pinned_tip(&st.query, asof) {
            Ok(v) => v,
            Err(r) => return r,
        };
        match output_at_height(&st, &view, height, index, vout) {
            Ok(Some(v)) => maybe_attach_view(json_reply_here(v), Some(view)),
            Ok(None) => not_found(),
            Err(e) => store_err(e),
        }
    })
    .await
}

/// `POST /block-heights/txs/outs`. One pin for every slot.
pub async fn post_block_height_outs(
    State(st): State<AppState>,
    AsOf(asof): AsOf,
    body: Bytes,
) -> Response {
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    spawn_join(move || {
        let parsed: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(_) => return (StatusCode::BAD_REQUEST, "invalid json").into_response(),
        };
        let Some(arr) = parsed.as_array() else {
            return (StatusCode::BAD_REQUEST, "body must be a JSON array").into_response();
        };
        if arr.len() > MULTI_ADDRESS_LIMIT {
            return body_too_long();
        }
        let mut slots = Vec::with_capacity(arr.len());
        for el in arr {
            let Some(triple) = el.as_array().filter(|t| t.len() == 3) else {
                return (StatusCode::BAD_REQUEST, "bad element").into_response();
            };
            let Some(height) = json_u32(&triple[0]) else {
                return (StatusCode::BAD_REQUEST, "bad element").into_response();
            };
            let Some(index) = json_u32(&triple[1]) else {
                return (StatusCode::BAD_REQUEST, "bad element").into_response();
            };
            let Some(vout) = json_u32(&triple[2]) else {
                return (StatusCode::BAD_REQUEST, "bad element").into_response();
            };
            slots.push((height, index, vout));
        }
        let view = match pinned_tip(&st.query, asof) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let mut out = Vec::with_capacity(slots.len());
        for (height, index, vout) in slots {
            match output_at_height(&st, &view, height, index, vout) {
                Ok(v) => out.push(v.unwrap_or(Value::Null)),
                Err(e) => return store_err(e),
            }
        }
        maybe_attach_view(json_reply_here(Value::Array(out)), Some(view))
    })
    .await
}

/// `GET /tx/{txid}/out/{vout}`. Confirmed create only. Mempool spends stay unspent.
pub async fn tx_out(
    State(st): State<AppState>,
    Path((txid_hex, vout)): Path<(String, u32)>,
    AsOf(asof): AsOf,
) -> Response {
    spawn_join(move || {
        let Ok(txid) = parse_path_hash32(&txid_hex) else {
            return not_found();
        };
        let fk = match st.query.tx_fk_by_txid(&txid) {
            Ok(Some(fk)) => fk,
            Ok(None) => return not_found(),
            Err(e) => return store_err(e),
        };
        let view = match pinned_tip(&st.query, asof) {
            Ok(v) => v,
            Err(r) => return r,
        };
        match st
            .query
            .store()
            .is_confirmed_strong_at(fk, Some(view.height.0))
        {
            Ok(true) => {}
            Ok(false) => return not_found(),
            Err(e) => return store_err(e),
        }
        match genesis_coinbase(&st.query, fk) {
            Ok(true) => return not_found(),
            Ok(false) => {}
            Err(e) => return store_err(e),
        }
        match output_at_view(&st.query, st.network, fk, &txid, vout, &view) {
            Ok(v) => maybe_attach_view(json_reply_here(v), Some(view)),
            Err(e) => store_err(e),
        }
    })
    .await
}

pub async fn tx_outspend(
    State(st): State<AppState>,
    Path((txid_hex, vout)): Path<(String, u32)>,
    AsOf(asof): AsOf,
) -> Response {
    spawn_join(move || {
        let txid = match hash_or_400(&txid_hex) {
            Ok(h) => h,
            Err(r) => return r,
        };
        let read = joined(&st, ChainViewKind::Tip, asof, |read| {
            if listed_output_count(read, &txid)?.is_none() {
                return Ok(None);
            }
            // Pinned after the transaction was found, so the view covers the
            // block that has just confirmed it.
            read.pin(ChainViewKind::Tip)?;
            outspend_json(read, &txid, vout).map(|v| Some((v, read.view())))
        });
        match read {
            Ok(Ok(Some((v, view)))) => maybe_attach_view(json_reply_here(v), view),
            Ok(Ok(None)) => tx_not_found(),
            Ok(Err(e)) => tx_store_err(e),
            Err(refused) => refused,
        }
    })
    .await
}

/// Entries in one `?start_index=` page of `GET /tx/:txid/outspends`. An
/// outspends reply with more entries, unpaged or bulk, is built under the
/// node's single heavy turn ([`outspends_heavy_turn`]).
pub const MAX_TX_OUTSPENDS_PAGE: u32 = 10_000;

/// The node's single heavy turn when an outspends reply has more than
/// [`MAX_TX_OUTSPENDS_PAGE`] entries, so only one such reply is built at a
/// time. Taken before any spender is read and held for the whole build.
#[doc(hidden)]
pub fn outspends_heavy_turn(
    query: &Query,
    entries: u64,
) -> Result<Option<rbitcoin_query::scripthash::JoinAdmit>, rbitcoin_query::QueryError> {
    if entries <= u64::from(MAX_TX_OUTSPENDS_PAGE) {
        return Ok(None);
    }
    query.take_heavy_turn().map(Some)
}

#[derive(Deserialize)]
pub struct OutspendsPageQuery {
    pub start_index: Option<String>,
}

/// Upper-bound initial byte estimate for an outspends JSON reply:
/// each confirmed spent slot encodes to at most 263 B plus 1 B comma (264 B),
/// plus array framing (`[]` + `,` = 3 B per inner array + 2 B outer).
/// `finish_outspends_reply` adjusts to the exact built length after encoding
/// (shrinking in the common case).
pub(crate) fn outspends_initial_bytes(slots: u64, arrays: usize) -> usize {
    let slot_bytes = usize::try_from(slots.saturating_mul(264)).unwrap_or(usize::MAX);
    slot_bytes.saturating_add(arrays.saturating_mul(3).saturating_add(2))
}

/// Result of one blocking attempt inside [`run_budgeted_outspends`].
pub(crate) enum OutspendsAttempt {
    Done(Vec<u8>, Option<rbitcoin_query::ChainView>),
    NeedBytes(usize),
    NeedHeavyTurn,
    NeedSettle,
    Reply(Response),
}

/// One read of an outspends attempt, with the heavy turn it holds, if any.
///
/// With a turn it never waits out a hold, so a contended retry does not hold
/// `heavy_sh_join` across one: it drops the turn and answers
/// [`OutspendsAttempt::NeedSettle`]. So does a read the tip moved under.
pub(crate) fn outspends_read(
    st: &AppState,
    asof: Option<[u8; 32]>,
    grant: Option<tokio::sync::OwnedSemaphorePermit>,
    f: impl FnOnce(&JoinedRead<'_>, Option<tokio::sync::OwnedSemaphorePermit>) -> OutspendsAttempt,
) -> OutspendsAttempt {
    if asof.is_some() {
        let view = match pinned_tip(&st.query, asof) {
            Ok(view) => view,
            Err(r) => return OutspendsAttempt::Reply(r),
        };
        return joined_read_at(&st.query, view, |read| f(read, grant)).unwrap_or_else(|refused| {
            OutspendsAttempt::Reply(match refused {
                ReadRefused::Store(e) => tx_store_err(e),
                ReadRefused::Held | ReadRefused::Moved => not_found(),
            })
        });
    }
    let (wait, has_turn) = match grant {
        Some(_) => (HoldWait::Never, true),
        None => (HoldWait::Bounded, false),
    };
    joined_read_once(&st.query, st.mempool.as_deref(), wait, |read| {
        f(read, grant)
    })
    .unwrap_or_else(|refused| match refused {
        ReadRefused::Held if has_turn => OutspendsAttempt::NeedSettle,
        ReadRefused::Moved => OutspendsAttempt::NeedSettle,
        refused => OutspendsAttempt::Reply(tx_store_err(refused.into())),
    })
}

/// Run `f` under `heavy_turn_job` with `grant` so `outspends_heavy_turn`
/// reuses a granted permit without double-acquiring.
pub(crate) fn with_outspends_turn<F>(
    grant: Option<tokio::sync::OwnedSemaphorePermit>,
    f: F,
) -> OutspendsAttempt
where
    F: FnOnce() -> OutspendsAttempt,
{
    let (attempt, refused) = rbitcoin_query::scripthash::heavy_turn_job(grant, f);
    if refused {
        OutspendsAttempt::NeedHeavyTurn
    } else {
        attempt
    }
}

/// Outspends replies whose upper-bound estimate (and final encoded body) fit
/// within this threshold skip `outspends_reply_bytes`, so slow large replies
/// cannot starve small lookups. The listener connection cap bounds total RAM.
#[doc(hidden)]
pub const OUTSPENDS_BUDGET_SKIP_MAX: usize = 64 * 1024;

/// Acquire a permit from `st.outspends_reply_bytes` when `want_bytes` exceeds
/// [`OUTSPENDS_BUDGET_SKIP_MAX`], returning `Ok(None)` for small replies.
/// Never waits on the budget while holding `grant`.
async fn acquire_outspends_permit(
    st: &AppState,
    want_bytes: usize,
    deadline: tokio::time::Instant,
    grant: &mut Option<tokio::sync::OwnedSemaphorePermit>,
    permit: &mut Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, Response> {
    if let Some(p) = permit.take() {
        return Ok(Some(p));
    }
    if want_bytes <= OUTSPENDS_BUDGET_SKIP_MAX {
        return Ok(None);
    }
    if grant.is_some() {
        if let Some(p) = st.outspends_reply_bytes.try_take(want_bytes) {
            return Ok(Some(p));
        }
        drop(grant.take());
    }
    st.outspends_reply_bytes
        .take_or_unpin_until(want_bytes, deadline, || {})
        .await
        .map(Some)
        .ok_or_else(|| (StatusCode::SERVICE_UNAVAILABLE, "reply budget exceeded").into_response())
}

/// Attempts a moving tip may end before an outspends build gives up.
const OUTSPENDS_SETTLES: u32 = 8;

/// Run an outspends build with a dedicated reply-byte budget for large replies
/// (> [`OUTSPENDS_BUDGET_SKIP_MAX`]) and deadlock-free permit ordering:
/// - Small replies (`<= OUTSPENDS_BUDGET_SKIP_MAX`) skip `outspends_reply_bytes`
///   entirely so a slow large reader cannot starve them.
/// - Isolated from `st.reply_bytes` (`/mempool/txids` and `/block-template`).
/// - Never builds past `reserved` (unless `reserved >= outspends_reply_bytes.total()`).
///   If a re-plan grows past `reserved`, returns `NeedBytes` and acquires or
///   adjusts the permit before retrying the build.
/// - Never holds `outspends_reply_bytes` while queued for `heavy_sh_join`: drops
///   the reply permit before awaiting the heavy turn, and refreshes the reply
///   deadline once the turn is granted.
/// - Never waits on `outspends_reply_bytes` while holding `heavy_sh_join`: tries
///   a non-blocking take when holding the turn and drops the turn before waiting.
/// - Takes the heavy turn before the store permit (matching
///   `blocking_heavy_turn`) so queued heavy-turn waiters never hold store
///   permits.
/// - Never runs `SettleGate::wait_even` while holding `heavy_sh_join`: on a
///   retry with a granted turn, an odd settle generation drops the grant and
///   returns `NeedSettle`, waiting with neither permit held.
pub(crate) async fn run_budgeted_outspends<F>(
    st: &AppState,
    initial_bytes: usize,
    mut build: F,
) -> Response
where
    F: FnMut(usize, bool, Option<tokio::sync::OwnedSemaphorePermit>) -> OutspendsAttempt
        + Send
        + 'static,
{
    let mut deadline = st.outspends_reply_bytes.deadline();
    let mut want_bytes = initial_bytes;
    let mut settles = 0;
    let mut grant: Option<tokio::sync::OwnedSemaphorePermit> = None;
    let mut permit: Option<tokio::sync::OwnedSemaphorePermit> = None;
    loop {
        let held_permit =
            match acquire_outspends_permit(st, want_bytes, deadline, &mut grant, &mut permit).await
            {
                Ok(p) => p,
                Err(resp) => return resp,
            };
        let (reserved, at_cap) = match held_permit.as_ref() {
            Some(p) => (
                p.num_permits(),
                p.num_permits() >= st.outspends_reply_bytes.total(),
            ),
            None => (OUTSPENDS_BUDGET_SKIP_MAX, false),
        };
        let store = rbitcoin_net::acquire_armed_store_budget().await;
        let sh_hold = crate::server::sh_read_hold();
        let held_turn = grant.take();
        let Ok((back, attempt, returned_permit)) = tokio::task::spawn_blocking(move || {
            let _store = store;
            let _sh_hold = sh_hold;
            let _g = rbitcoin_net::BlockingRegion::enter();
            let attempt = build(reserved, at_cap, held_turn);
            (build, attempt, held_permit)
        })
        .await
        else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "outspends join failed").into_response();
        };
        build = back;
        match attempt {
            OutspendsAttempt::Done(body, view) => {
                if body.len() <= OUTSPENDS_BUDGET_SKIP_MAX {
                    drop(returned_permit);
                    return maybe_attach_view(crate::server::json_bytes_reply(body), view);
                }
                let p = match returned_permit {
                    Some(p) => p,
                    None => {
                        let Some(p) = st
                            .outspends_reply_bytes
                            .take_or_unpin_until(body.len(), deadline, || {})
                            .await
                        else {
                            return (StatusCode::SERVICE_UNAVAILABLE, "reply budget exceeded")
                                .into_response();
                        };
                        p
                    }
                };
                debug_assert!(
                    body.len() <= p.num_permits()
                        || p.num_permits() >= st.outspends_reply_bytes.total()
                );
                return finish_outspends_reply(st, body, view, p, deadline).await;
            }
            OutspendsAttempt::Reply(resp) => {
                drop(returned_permit);
                return resp;
            }
            OutspendsAttempt::NeedBytes(needed) => {
                want_bytes = needed;
                if let Some(p) = returned_permit {
                    let Some(adjusted) = st
                        .outspends_reply_bytes
                        .adjust_until(p, want_bytes, deadline, || {})
                        .await
                    else {
                        return (StatusCode::SERVICE_UNAVAILABLE, "reply budget exceeded")
                            .into_response();
                    };
                    permit = Some(adjusted);
                }
            }
            OutspendsAttempt::NeedHeavyTurn => {
                drop(returned_permit);
                let Ok(turn) = Arc::clone(&st.query.heavy_sh_join).acquire_owned().await else {
                    return (StatusCode::SERVICE_UNAVAILABLE, "heavy turn closed").into_response();
                };
                deadline = st.outspends_reply_bytes.deadline();
                grant = Some(turn);
            }
            OutspendsAttempt::NeedSettle => {
                drop(returned_permit);
                settles += 1;
                if settles == OUTSPENDS_SETTLES {
                    return tx_store_err(StoreError::Stale("chain view moved"));
                }
                if let Some(mp) = st.mempool.clone() {
                    let store = rbitcoin_net::acquire_armed_store_budget().await;
                    let sh_hold = crate::server::sh_read_hold();
                    let query = Arc::clone(&st.query);
                    let settled = tokio::task::spawn_blocking(move || {
                        let _store = store;
                        let _sh_hold = sh_hold;
                        let _g = rbitcoin_net::BlockingRegion::enter();
                        joined_read_once(&query, Some(&mp), HoldWait::Bounded, |read| {
                            read.needs_settled();
                        })
                    })
                    .await;
                    match settled {
                        Ok(Err(ReadRefused::Held)) => {
                            return tx_store_err(StoreError::Stale("chain view moved"));
                        }
                        Ok(_) => {}
                        Err(_) => {
                            return (StatusCode::INTERNAL_SERVER_ERROR, "outspends join failed")
                                .into_response();
                        }
                    }
                }
            }
        }
    }
}

pub(crate) async fn finish_outspends_reply(
    st: &AppState,
    body: Vec<u8>,
    view: Option<rbitcoin_query::ChainView>,
    permit: tokio::sync::OwnedSemaphorePermit,
    deadline: tokio::time::Instant,
) -> Response {
    let Some(permit) = st
        .outspends_reply_bytes
        .adjust_until(permit, body.len(), deadline, || {})
        .await
    else {
        return (StatusCode::SERVICE_UNAVAILABLE, "reply budget exceeded").into_response();
    };
    let shared = st.outspends_reply_bytes.share(body, permit);
    maybe_attach_view(crate::server::shared_json_response(shared), view)
}

fn build_tx_outspends_attempt(
    st: &AppState,
    txid_hex: &str,
    asof: Option<[u8; 32]>,
    start: Option<u32>,
    reserved: usize,
    at_cap: bool,
    grant: Option<tokio::sync::OwnedSemaphorePermit>,
) -> OutspendsAttempt {
    let txid = match hash_or_400(txid_hex) {
        Ok(h) => h,
        Err(r) => return OutspendsAttempt::Reply(r),
    };
    outspends_read(st, asof, grant, |read, grant| {
        let nout = match listed_output_count(read, &txid) {
            Ok(Some(n)) => n,
            Ok(None) => return OutspendsAttempt::Reply(tx_not_found()),
            Err(e) => return OutspendsAttempt::Reply(tx_store_err(e)),
        };
        let (first, end) = match outspends_page(start, nout) {
            Ok(page) => page,
            Err(r) => return OutspendsAttempt::Reply(r),
        };
        let needed = outspends_initial_bytes(u64::from(end - first), 1);
        if needed > reserved && !at_cap {
            return OutspendsAttempt::NeedBytes(needed);
        }
        with_outspends_turn(grant, || {
            let _turn = match outspends_heavy_turn(&st.query, u64::from(end - first)) {
                Ok(t) => t,
                Err(e) => return OutspendsAttempt::Reply(tx_store_err(e)),
            };
            let mut body = Vec::new();
            // Pinned after the transaction was found, as in [`tx_outspend`].
            let built = read
                .pin(ChainViewKind::Tip)
                .and_then(|_| write_outspends_range(&mut body, read, &txid, first..end));
            if let Err(e) = built {
                return OutspendsAttempt::Reply(tx_store_err(e));
            }
            body.shrink_to_fit();
            OutspendsAttempt::Done(body, read.view())
        })
    })
}

pub async fn tx_outspends(
    State(st): State<AppState>,
    Path(txid_hex): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(page): AxumQuery<OutspendsPageQuery>,
) -> Response {
    let start = match page.start_index.as_deref().map(str::parse::<u32>) {
        None => None,
        Some(Ok(n)) => Some(n),
        Some(Err(_)) => return (StatusCode::BAD_REQUEST, "invalid start_index").into_response(),
    };
    let st_build = st.clone();
    run_budgeted_outspends(&st, 0, move |reserved, at_cap, grant| {
        build_tx_outspends_attempt(&st_build, &txid_hex, asof, start, reserved, at_cap, grant)
    })
    .await
}

/// A confirmed tx's output count from its `create.loc` row. No output is
/// decoded.
#[doc(hidden)]
pub fn confirmed_output_count(query: &Query, fk: Fk) -> Result<u32, StoreError> {
    query
        .store()
        .tx_create_loc_range_batch(&[fk])?
        .into_iter()
        .next()
        .flatten()
        .map(|pair| pair.n_out)
        .ok_or(StoreError::NotFound)
}

/// The vouts `first..end` one `/tx/:txid/outspends` reply covers: every one
/// without `start_index`, as Esplora answers, else one page from there. A
/// `start_index` past the last output is a 404, except 0 on a tx with none.
#[allow(clippy::result_large_err)] // axum Response
#[doc(hidden)]
pub fn outspends_page(start: Option<u32>, nout: u32) -> Result<(u32, u32), Response> {
    match start {
        None => Ok((0, nout)),
        Some(s) if s > 0 && s >= nout => {
            Err((StatusCode::NOT_FOUND, "start index out of range").into_response())
        }
        Some(s) => Ok((s, s.saturating_add(MAX_TX_OUTSPENDS_PAGE).min(nout))),
    }
}

/// Append the JSON array of `txid`'s first `nout` outspends to `out`. Each
/// slot is encoded as it is read, so no `Value` tree is held for the array.
#[doc(hidden)]
pub fn write_outspends(
    out: &mut Vec<u8>,
    read: &JoinedRead<'_>,
    txid: &[u8; 32],
    nout: u32,
) -> Result<(), rbitcoin_query::QueryError> {
    write_outspends_range(out, read, txid, 0..nout)
}

/// Like [`write_outspends`] for `vouts`. Each slot is what
/// [`outspend_json`] answers, but the txid is resolved and the spent slots
/// are read once for the range, and each spending tx's txid and each
/// block's status are read once however many outputs share them.
#[doc(hidden)]
pub fn write_outspends_range(
    out: &mut Vec<u8>,
    read: &JoinedRead<'_>,
    txid: &[u8; 32],
    vouts: std::ops::Range<u32>,
) -> Result<(), rbitcoin_query::QueryError> {
    let (query, view) = (read.query(), read.view());
    let std::ops::Range { start: first, end } = vouts;
    let confirmed = match &view {
        Some(v) => query.first_strong_spenders_at_range(txid, first, end, Some(v.height.0))?,
        None => Vec::new(),
    };
    let mut spend_txids: HashMap<Fk, String> = HashMap::new();
    let mut statuses: HashMap<u32, Value> = HashMap::new();
    out.push(b'[');
    for vout in first..end {
        if vout > first {
            out.push(b',');
        }
        let hit = confirmed
            .get((vout - first) as usize)
            .and_then(Option::as_ref);
        let slot = match (hit, &view) {
            (Some((p, height)), Some(view)) => {
                let spend_txid = match spend_txids.get(&p.spending_tx_fk) {
                    Some(t) => t.clone(),
                    None => {
                        let t = block_hash_hex(&query.store().txs.body_txid(p.spending_tx_fk)?);
                        spend_txids.insert(p.spending_tx_fk, t.clone());
                        t
                    }
                };
                let status = match statuses.get(height) {
                    Some(s) => s.clone(),
                    None => {
                        let s = confirmed_status_json_in(query, *height, view)?;
                        statuses.insert(*height, s.clone());
                        s
                    }
                };
                json!({
                    "spent": true,
                    "txid": spend_txid,
                    "vin": p.spending_vin,
                    "status": status,
                })
            }
            _ => outspend_slot(read, txid, None, vout)?,
        };
        serde_json::to_writer(&mut *out, &slot).expect("Value encodes into a Vec");
    }
    out.push(b']');
    Ok(())
}

/// One outspend slot of `txid` on the view `read` pinned.
pub fn outspend_json(
    read: &JoinedRead<'_>,
    txid: &[u8; 32],
    vout: u32,
) -> Result<Value, rbitcoin_query::QueryError> {
    // The confirmed create whose spends a view reads. As `Query::spenders_at`
    // resolved it: the connected instance, whether or not the tx index serves
    // txid lookups.
    let create = match read.view() {
        Some(_) => read.query().store().get_fk_by_txid_tip(txid)?,
        None => None,
    };
    outspend_slot(read, txid, create, vout)
}

/// [`outspend_json`] for a create already looked up.
fn outspend_slot(
    read: &JoinedRead<'_>,
    txid: &[u8; 32],
    create: Option<Fk>,
    vout: u32,
) -> Result<Value, rbitcoin_query::QueryError> {
    let query = read.query();
    if let (Some(view), Some(create)) = (read.view(), create) {
        let spenders = query.spenders_at_fk(txid, create, vout, Some(view.height.0))?;
        if !spenders.is_empty() {
            let p = &spenders[0];
            let spend_txid = query.store().txs.body_txid(p.spending_tx_fk)?;
            let status = tx_status_json_in(query, p.spending_tx_fk, &view)?;
            return Ok(json!({
                "spent": true,
                "txid": block_hash_hex(&spend_txid),
                "vin": p.spending_vin,
                "status": status,
            }));
        }
    }
    let op = OutPoint {
        txid: Txid::from_byte_array(*txid),
        vout,
    };
    let Some(spend) = read.pool_spender(&op) else {
        return Ok(json!({ "spent": false }));
    };
    let vin = read.pool_tx(&spend).and_then(|tx| {
        tx.input
            .iter()
            .position(|i| i.previous_output == op)
            .map(|i| i as u32)
    });
    Ok(json!({
        "spent": true,
        "txid": block_hash_hex(&spend.to_byte_array()),
        "vin": vin.unwrap_or(0),
        "status": { "confirmed": false },
    }))
}

pub async fn block_template(State(st): State<AppState>) -> Response {
    if st.block_template.is_none() {
        return not_found();
    }
    // A hit is answered under one store permit. A miss drops that permit,
    // waits on the build in progress with none, then samples again and reads
    // the cache unless that build hit the reply-byte budget timeout (in which
    // case callers already waiting on it share the 503 immediately).
    loop {
        let asked_on = match block_template_step(&st, None).await {
            Ok(r) => return r,
            Err(view) => view,
        };
        match st.gbt_build.enter() {
            FlightSlot::Wait(waiter) => match waiter.wait().await {
                Some(GbtFlightOutcome::Reply(tip, reply)) => {
                    // The build can wait for reply budget past a block that
                    // this request came after.
                    if tip == asked_on.hash {
                        return gbt_bytes_response(reply, asked_on);
                    }
                }
                Some(GbtFlightOutcome::BudgetExceeded) => {
                    return (StatusCode::SERVICE_UNAVAILABLE, "reply budget exceeded")
                        .into_response();
                }
                None => {}
            },
            FlightSlot::Lead(guard) => {
                return block_template_step(&st, Some(guard))
                    .await
                    .unwrap_or_else(|_| unreachable!("a build step answers"));
            }
        }
    }
}

enum GbtStep {
    Done(Response),
    /// The tip the cache had no template for.
    Miss(ChainView),
    Built {
        built_at: Instant,
        /// The block the template builds on.
        tip: ChainView,
        updates: u64,
        value: Value,
    },
}

fn json_number_len_bound(n: &serde_json::Number) -> usize {
    if let Some(v) = n.as_u64() {
        v.checked_ilog10().map_or(1, |d| d as usize + 1)
    } else if let Some(v) = n.as_i64() {
        v.unsigned_abs()
            .checked_ilog10()
            .map_or(1, |d| d as usize + 1)
            + 1
    } else {
        24
    }
}

fn json_string_len_bound(s: &str) -> usize {
    let mut len = s.len().saturating_add(2);
    for &b in s.as_bytes() {
        if b == b'"' || b == b'\\' {
            len = len.saturating_add(1);
        } else if b < 32 {
            len = len.saturating_add(5);
        }
    }
    len
}

/// Zero-allocation upper bound on the compact `serde_json::to_vec` length of `v`.
/// Exact for plain ASCII/hex strings and integers (typical block templates).
#[doc(hidden)]
pub fn json_encoded_len_bound(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(n) => json_number_len_bound(n),
        Value::String(s) => json_string_len_bound(s),
        Value::Array(items) => {
            let mut len = 2usize.saturating_add(items.len().saturating_sub(1));
            for item in items {
                len = len.saturating_add(json_encoded_len_bound(item));
            }
            len
        }
        Value::Object(map) => {
            let mut len = 2usize.saturating_add(map.len().saturating_sub(1));
            for (k, item) in map {
                len = len
                    .saturating_add(json_string_len_bound(k))
                    .saturating_add(1)
                    .saturating_add(json_encoded_len_bound(item));
            }
            len
        }
    }
}

fn encode_compact_value(value: &Value, bound: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(bound);
    if serde_json::to_writer(&mut bytes, value).is_err() {
        return b"{}".to_vec();
    }
    bytes.shrink_to_fit();
    bytes
}

async fn encode_value_with_holds(
    value: Value,
    bound: usize,
    permit: tokio::sync::OwnedSemaphorePermit,
    build: Option<FlightGuard<GbtFlightOutcome>>,
) -> Result<
    (
        Vec<u8>,
        tokio::sync::OwnedSemaphorePermit,
        Option<FlightGuard<GbtFlightOutcome>>,
    ),
    (),
> {
    if bound < rbitcoin_electrum::JSON_CPU_MIN {
        return Ok((encode_compact_value(&value, bound), permit, build));
    }
    rbitcoin_consensus::script_pool::run_cpu(move || {
        let bytes = encode_compact_value(&value, bound);
        drop(value);
        (bytes, permit, build)
    })
    .await
    .ok_or(())
}

/// One cache check, and with `build` one build, on a fresh template-tip
/// sample and its store permit. The sample is taken only after the build
/// slot, so it is never older than the wait. The guard moves into the
/// blocking task and into any off-thread `run_cpu` encode alongside the
/// `ReplyBytes` permit, so a dropped request still holds both until the
/// detached job finishes and concurrent waiters share the encoded cache entry
/// or a reply-budget refusal. `Err` is a miss without `build`, and the tip it
/// was on.
async fn block_template_step(
    st: &AppState,
    build: Option<FlightGuard<GbtFlightOutcome>>,
) -> Result<Response, ChainView> {
    let sample =
        rbitcoin_net::sample_template_prev_for_build(st.mempool.as_ref().map(Arc::clone)).await;
    let st_blocking = st.clone();
    let (step, bound, build) = match tokio::task::spawn_blocking(move || {
        let _g = rbitcoin_net::BlockingRegion::enter();
        let step = {
            let _store = rbitcoin_net::hold_store_permit(sample.permit);
            let _prev = sample.armed.map(rbitcoin_net::arm_template_prev_sample);
            block_template_sync(&st_blocking, build.is_some())
        };
        let bound = match &step {
            GbtStep::Built { value, .. } => json_encoded_len_bound(value),
            GbtStep::Done(_) | GbtStep::Miss(_) => 0,
        };
        (step, bound, build)
    })
    .await
    {
        Ok(triple) => triple,
        Err(e) => return Ok((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()),
    };
    let GbtStep::Built {
        built_at,
        tip,
        updates,
        value,
    } = step
    else {
        return match step {
            GbtStep::Done(resp) => Ok(resp),
            GbtStep::Miss(tip) => Err(tip),
            GbtStep::Built { .. } => unreachable!(),
        };
    };
    let prev = st
        .gbt_cache
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take();
    drop(prev);
    let Some(permit) = st
        .reply_bytes
        .take_or_unpin(bound, || st.unpin_reply_caches())
        .await
    else {
        if let Some(guard) = build {
            guard.finish(GbtFlightOutcome::BudgetExceeded);
        }
        return Ok((StatusCode::SERVICE_UNAVAILABLE, "reply budget exceeded").into_response());
    };
    let Ok((bytes, mut permit, build)) = encode_value_with_holds(value, bound, permit, build).await
    else {
        return Ok((StatusCode::INTERNAL_SERVER_ERROR, "json encode join failed").into_response());
    };
    st.reply_bytes.shrink(&mut permit, bytes.len());
    let shared = st.reply_bytes.share(bytes, permit);
    st.publish_gbt_cache(built_at, tip.hash, updates, shared.clone());
    if let Some(guard) = build {
        guard.finish(GbtFlightOutcome::Reply(tip.hash, shared.clone()));
    }
    Ok(gbt_bytes_response(shared, tip))
}

// Exactly 15s is the same hit as the next instant for every tested session.
fn gbt_cache_fresh(elapsed: Duration) -> bool {
    elapsed < Duration::from_secs(15)
}

/// Core `getblocktemplate` reuse: on the same tip, a template is rebuilt for
/// a mempool change only once it is at least 5 s old, so churn cannot force
/// a build per request.
fn gbt_cache_hit(c: &GbtCache, tip: &[u8; 32], updates: u64) -> bool {
    let age = c.at.elapsed();
    c.tip == *tip && gbt_cache_fresh(age) && (c.updates == updates || age < Duration::from_secs(5))
}

/// The cached template for the current tip, or with `build` a new one.
/// [`GbtStep::Miss`] is a miss without `build`. A caller that builds holds
/// [`AppState::gbt_build`], so concurrent misses share one build.
fn block_template_sync(st: &AppState, build: bool) -> GbtStep {
    let Some(fun) = st.block_template.as_ref() else {
        return GbtStep::Done(not_found());
    };
    // The tip and pool generation the cache is checked against.
    let tip = match st.query.pin_chain_view() {
        Ok(Some(view)) => view,
        Ok(None) => {
            return GbtStep::Done((StatusCode::SERVICE_UNAVAILABLE, "no tip").into_response())
        }
        Err(e) => return GbtStep::Done(store_err(e)),
    };
    let updates = st
        .mempool
        .as_ref()
        .map(|m| m.template_updates())
        .unwrap_or(0);
    {
        // Not held across selection, so a hit never waits on a build.
        let cache = st.gbt_cache.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(hit) = cache
            .as_ref()
            .filter(|c| gbt_cache_hit(c, &tip.hash, updates))
            .and_then(|c| c.body.get())
        {
            return GbtStep::Done(gbt_bytes_response(hit, tip));
        }
    }
    if !build {
        return GbtStep::Miss(tip);
    }
    match (fun.0)() {
        Ok(value) => {
            let built_at = Instant::now();
            // A block can connect between the tip read above and the build's.
            let tip = match value.get("previousblockhash").and_then(Value::as_str) {
                Some(prev) if prev != block_hash_hex(&tip.hash) => {
                    let prev = parse_hash32(prev).ok();
                    match prev.map_or(Ok(None), |h| st.query.pin_chain_view_at(&h)) {
                        Ok(Some(view)) => view,
                        Ok(None) => {
                            return GbtStep::Done(store_err(StoreError::Stale("chain view moved")))
                        }
                        Err(e) => return GbtStep::Done(store_err(e)),
                    }
                }
                _ => tip,
            };
            GbtStep::Built {
                built_at,
                tip,
                updates,
                value,
            }
        }
        Err(e) => GbtStep::Done((StatusCode::SERVICE_UNAVAILABLE, e).into_response()),
    }
}

/// `view` is the tip the template builds on.
fn gbt_bytes_response(body: SharedReply, view: ChainView) -> Response {
    let mut resp = attach_chain_view(shared_json_response(body), view);
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

pub async fn spawn_join(mut f: impl FnMut() -> Response + Send + 'static) -> Response {
    match store_blocking(move |_| f()).await {
        Ok(r) => crate::server::ensure_json(r).await,
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// A script's confirmed part of `read`, at the last height the script index
/// has reached: `asof_fn` at a named block, else `live_fn` on the script's
/// join, else `missing` on an empty chain.
fn sh_confirmed<T>(
    st: &AppState,
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    client: Option<&str>,
    asof_fn: impl FnOnce(&Query, &ChainView) -> Result<T, rbitcoin_query::QueryError>,
    live_fn: impl FnOnce(
        &Query,
        &mut Option<Arc<rbitcoin_query::ShJoinSlot>>,
        &ChainView,
    ) -> Result<T, rbitcoin_query::QueryError>,
    missing: T,
) -> Result<T, rbitcoin_query::QueryError> {
    match read.pin(ChainViewKind::ScriptHash)? {
        Some(view) if read.is_at_block() => asof_fn(&st.query, &view),
        Some(view) => st.with_sh_join(client, sh, |slot| live_fn(&st.query, slot, &view)),
        None => Ok(missing),
    }
}

pub async fn address_info(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    AsOf(asof): AsOf,
    JoinClient(client): JoinClient,
) -> Response {
    let sh = match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    spawn_join(move || sh_info_reply(&st, &sh, Some(&addr_s), None, asof, client.as_deref())).await
}

pub async fn scripthash_info(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    AsOf(asof): AsOf,
    JoinClient(client): JoinClient,
) -> Response {
    let sh = match scripthash_or_400(&sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    spawn_join(move || sh_info_reply(&st, &sh, None, Some(&sh_hex), asof, client.as_deref())).await
}

/// `/address/:a` and `/scripthash/:h` totals, run on the blocking pool.
#[doc(hidden)]
pub fn sh_info_reply(
    st: &AppState,
    sh: &[u8; 32],
    address: Option<&str>,
    scripthash_hex: Option<&str>,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    match sh_stats_json(st, sh, address, scripthash_hex, asof, client) {
        Ok((v, view)) => maybe_attach_view(json_reply_here(v), view),
        Err(r) => r,
    }
}

/// Optional query parameters for cursor-paginated `/utxo` (#3084).
#[derive(Deserialize, Default, Clone)]
pub struct UtxoPageQuery {
    pub limit: Option<String>,
    pub after_txid: Option<String>,
    pub after_vout: Option<String>,
}

const UTXO_PAGE_MAX_LIMIT: usize = 500;

#[allow(clippy::result_large_err)]
fn parse_utxo_page_query(
    q: UtxoPageQuery,
) -> Result<Option<(usize, Option<rbitcoin_query::UtxoPageCursor>)>, Response> {
    if q.limit.is_none() && q.after_txid.is_none() && q.after_vout.is_none() {
        return Ok(None);
    }
    let limit = match q.limit.as_deref() {
        None => UTXO_PAGE_MAX_LIMIT,
        Some(s) => match s.parse::<usize>() {
            Ok(n) if (1..=UTXO_PAGE_MAX_LIMIT).contains(&n) => n,
            _ => return Err(bad_request("limit must be an integer between 1 and 500")),
        },
    };
    let cursor = match (q.after_txid.as_deref(), q.after_vout.as_deref()) {
        (None, None) => None,
        (Some(txid_s), Some(vout_s)) => {
            let Ok(txid) = parse_hash32(txid_s) else {
                return Err(bad_request("invalid after_txid"));
            };
            let Ok(vout) = vout_s.parse::<u32>() else {
                return Err(bad_request("invalid after_vout"));
            };
            Some(rbitcoin_query::UtxoPageCursor { txid, vout })
        }
        _ => {
            return Err(bad_request(
                "after_txid and after_vout must both be specified",
            ))
        }
    };
    Ok(Some((limit, cursor)))
}

pub async fn address_utxo(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    axum::extract::Query(page_q): axum::extract::Query<UtxoPageQuery>,
    AsOf(asof): AsOf,
    JoinClient(client): JoinClient,
) -> Response {
    let sh = match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let page = match parse_utxo_page_query(page_q) {
        Ok(p) => p,
        Err(r) => return r,
    };
    match page {
        None => spawn_join(move || utxo_response(&st, &sh, asof, client.as_deref())).await,
        Some((limit, after)) => {
            spawn_join(move || utxo_paged_response(&st, &sh, asof, after, limit)).await
        }
    }
}

pub async fn scripthash_utxo(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    axum::extract::Query(page_q): axum::extract::Query<UtxoPageQuery>,
    AsOf(asof): AsOf,
    JoinClient(client): JoinClient,
) -> Response {
    let sh = match scripthash_or_400(&sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let page = match parse_utxo_page_query(page_q) {
        Ok(p) => p,
        Err(r) => return r,
    };
    match page {
        None => spawn_join(move || utxo_response(&st, &sh, asof, client.as_deref())).await,
        Some((limit, after)) => {
            spawn_join(move || utxo_paged_response(&st, &sh, asof, after, limit)).await
        }
    }
}

#[doc(hidden)]
pub fn utxo_response(
    st: &AppState,
    sh: &[u8; 32],
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    let limit = st.query.utxos_limit();
    let read = joined(st, ChainViewKind::ScriptHash, asof, |read| {
        if read.pin(ChainViewKind::ScriptHash)?.is_none() {
            return Ok((Vec::new(), None, None));
        }
        if let Some(view) = read.view() {
            let pool_spends = max_pool_spends(read, sh);
            if let Some(msg) = st.query.utxo_serve_refusal(sh, &view, pool_spends)? {
                return Ok((Vec::new(), read.view(), Some(msg)));
            }
        }
        st.with_sh_join(client, sh, |slot| {
            rbitcoin_electrum::scripthash_utxos(read, sh, slot, false)
        })
        .map(|list| {
            let over = rbitcoin_query::utxos_over_limit_message(limit, list.len());
            (list, read.view(), over)
        })
    });
    let (list, view, refusal) = match read {
        Ok(Ok(x)) => x,
        Ok(Err(e)) => return store_err(e),
        Err(refused) => return refused,
    };
    if let Some(msg) = refusal {
        return (StatusCode::BAD_REQUEST, msg).into_response();
    }
    maybe_attach_view(
        match utxo_list_body(&st.query, list) {
            Ok(body) => crate::server::json_body_reply(body),
            Err(e) => store_err(e),
        },
        view,
    )
}

fn max_pool_spends(read: &rbitcoin_net::JoinedRead<'_>, sh: &[u8; 32]) -> u32 {
    if read.is_at_block() {
        return 0;
    }
    let mut n = 0usize;
    for item in read.pool_script_txs(sh) {
        let tid = bitcoin::Txid::from_byte_array(item.txid);
        if let Some(tx) = read.pool_tx(&tid) {
            n = n.saturating_add(tx.input.len());
        }
    }
    u32::try_from(n).unwrap_or(u32::MAX)
}

#[doc(hidden)]
pub fn utxo_paged_response(
    st: &AppState,
    sh: &[u8; 32],
    asof: Option<[u8; 32]>,
    after: Option<rbitcoin_query::UtxoPageCursor>,
    limit: usize,
) -> Response {
    let read = joined(st, ChainViewKind::ScriptHash, asof, |read| {
        if read.pin(ChainViewKind::ScriptHash)?.is_none() && after.is_none() {
            return Ok(Ok((Vec::new(), None)));
        }
        match rbitcoin_electrum::scripthash_utxos_paged(read, sh, after, limit) {
            Ok(list) => Ok(Ok((list, read.view()))),
            Err(rbitcoin_query::UtxoPageError::UnknownCursor) => {
                Ok(Err(rbitcoin_query::UtxoPageError::UnknownCursor))
            }
            Err(rbitcoin_query::UtxoPageError::Query(e)) => Err(e),
        }
    });
    let (list, view) = match read {
        Ok(Ok(Ok(x))) => x,
        Ok(Ok(Err(rbitcoin_query::UtxoPageError::UnknownCursor))) => {
            return (StatusCode::UNPROCESSABLE_ENTITY, "after cursor not found").into_response();
        }
        Ok(Ok(Err(rbitcoin_query::UtxoPageError::Query(e)))) | Ok(Err(e)) => return store_err(e),
        Err(refused) => return refused,
    };
    maybe_attach_view(
        match utxo_list_body(&st.query, list) {
            Ok(body) => crate::server::json_body_reply(body),
            Err(e) => store_err(e),
        },
        view,
    )
}

#[allow(clippy::result_unit_err)] // a bad address is (); the caller decides the answer
pub fn resolve_address_sh(addr_s: &str, network: Network) -> Result<[u8; 32], ()> {
    address_sh_or_400(addr_s, network).map_err(|_| ())
}

/// The scripthash of an `/address/:address` segment, or mempool/electrs'
/// 400: `Invalid Bitcoin address` when it does not parse, `Address on
/// invalid network` when it is not for this node's network
/// (mempool/electrs `e55bd2a` `address_to_scripthash`,
/// `src/rest.rs:2088-2124`, and `From<bitcoin::address::ParseError>`,
/// `:2175-2180`). The network check is Bitcoin Core's: a `tb1` address is
/// refused on regtest, where mempool/electrs accepts any test network.
#[allow(clippy::result_large_err)] // axum Response, same as the other handlers
fn address_sh_or_400(addr_s: &str, network: Network) -> Result<[u8; 32], Response> {
    let Ok(addr) = Address::from_str(addr_s) else {
        return Err(bad_request("Invalid Bitcoin address"));
    };
    let Ok(addr) = addr.require_network(network) else {
        return Err(bad_request("Address on invalid network"));
    };
    Ok(script_hash(addr.script_pubkey().as_bytes()))
}

#[doc(hidden)]
#[allow(clippy::result_large_err)] // axum Response, same as the other handlers
pub fn sh_stats_json(
    st: &AppState,
    sh: &[u8; 32],
    address: Option<&str>,
    scripthash_hex: Option<&str>,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Result<(Value, Option<rbitcoin_query::ChainView>), Response> {
    // One join serves both: the mempool stats read the confirmed coins from
    // the slot the chain stats filled at the same pinned view.
    let (chain, pooled, view) = joined(st, ChainViewKind::ScriptHash, asof, |read| {
        let (chain, pooled) = match read.pin(ChainViewKind::ScriptHash)? {
            Some(view) if read.is_at_block() => (
                st.query.scripthash_chain_stats_in(sh, &view)?,
                rbitcoin_electrum::MempoolShStats::default(),
            ),
            view => st.with_sh_join(client, sh, |slot| {
                let chain = match view {
                    Some(view) => st.query.scripthash_chain_stats_slot_in(sh, slot, &view)?,
                    None => ScriptHashChainStats::default(),
                };
                let pooled = if st.mempool.is_none() {
                    rbitcoin_electrum::MempoolShStats::default()
                } else {
                    rbitcoin_electrum::scripthash_mempool_stats_slot(read, sh, slot)?
                };
                Ok::<_, rbitcoin_query::QueryError>((chain, pooled))
            })?,
        };
        Ok((chain, pooled, read.view()))
    })?
    .map_err(store_err)?;
    let chain_stats = json!({
        "tx_count": chain.tx_count,
        "funded_txo_count": chain.funded_txo_count,
        "funded_txo_sum": chain.funded_txo_sum,
        "spent_txo_count": chain.spent_txo_count,
        "spent_txo_sum": chain.spent_txo_sum,
    });
    let mempool_stats = json!({
        "tx_count": pooled.tx_count,
        "funded_txo_count": pooled.funded_txo_count,
        "funded_txo_sum": pooled.funded_txo_sum,
        "spent_txo_count": pooled.spent_txo_count,
        "spent_txo_sum": pooled.spent_txo_sum,
    });
    let mut obj = json!({
        "chain_stats": chain_stats,
        "mempool_stats": mempool_stats,
    });
    if let Some(a) = address {
        obj["address"] = Value::String(a.to_string());
    }
    if let Some(h) = scripthash_hex {
        obj["scripthash"] = Value::String(h.to_string());
    }
    Ok((obj, view))
}

pub async fn scripthash_txs_chain(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_chain_params(&pq, &q, false) {
        Ok(v) => v,
        Err(r) => return r,
    };
    spawn_join(move || chain_page(&st, &sh_hex, None, spec, asof, client.as_deref())).await
}

pub async fn scripthash_txs_chain_cursor(
    State(st): State<AppState>,
    Path((sh_hex, last)): Path<(String, String)>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_chain_params(&pq, &q, true) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let sh = match scripthash_or_400(&sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let Ok(after) = parse_path_hash32(&last) else {
        return not_found();
    };
    spawn_join(move || chain_page_sh(&st, &sh, Some(after), spec, asof, client.as_deref())).await
}

pub async fn address_txs_chain(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_chain_params(&pq, &q, false) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => {
            spawn_join(move || chain_page_sh(&st, &sh, None, spec, asof, client.as_deref())).await
        }
        Err(r) => r,
    }
}

pub async fn address_txs_chain_cursor(
    State(st): State<AppState>,
    Path((addr_s, last)): Path<(String, String)>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_chain_params(&pq, &q, true) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let sh = match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let Ok(after) = parse_path_hash32(&last) else {
        return not_found();
    };
    spawn_join(move || chain_page_sh(&st, &sh, Some(after), spec, asof, client.as_deref())).await
}

/// Combined `/scripthash/:h/txs` = mempool (cap 50) + first chain page.
pub async fn scripthash_txs(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_page_params(&pq, HISTORY_TXS_MAX_LIMIT) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let sh = match scripthash_or_400(&sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let after = match parse_after_txid_query(q) {
        Ok(v) => v,
        Err(r) => return r,
    };
    spawn_join(move || combined_txs(&st, &sh, asof, after, spec, client.as_deref())).await
}

pub async fn address_txs(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_page_params(&pq, HISTORY_TXS_MAX_LIMIT) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let after = match parse_after_txid_query(q) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => {
            spawn_join(move || combined_txs(&st, &sh, asof, after, spec, client.as_deref())).await
        }
        Err(r) => r,
    }
}

#[doc(hidden)]
pub fn chain_page(
    st: &AppState,
    sh_hex: &str,
    after: Option<[u8; 32]>,
    spec: PageSpec,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    let sh = match scripthash_or_400(sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    chain_page_sh(st, &sh, after, spec, asof, client)
}

pub async fn scripthash_txs_summary(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_page_params(&pq, HISTORY_SUMMARY_MAX_LIMIT) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let after = match parse_after_txid_query(q) {
        Ok(v) => v,
        Err(r) => return r,
    };
    spawn_join(move || summary_page(&st, &sh_hex, after, spec, asof, client.as_deref())).await
}

pub async fn scripthash_txs_summary_cursor(
    State(st): State<AppState>,
    Path((sh_hex, last)): Path<(String, String)>,
    AsOf(asof): AsOf,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_page_params(&pq, HISTORY_SUMMARY_MAX_LIMIT) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let sh = match scripthash_or_400(&sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let Ok(after) = parse_path_hash32(&last) else {
        return not_found();
    };
    spawn_join(move || summary_page_sh(&st, &sh, Some(after), spec, asof, client.as_deref())).await
}

pub async fn address_txs_summary(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    AsOf(asof): AsOf,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_page_params(&pq, HISTORY_SUMMARY_MAX_LIMIT) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let after = match parse_after_txid_query(q) {
        Ok(v) => v,
        Err(r) => return r,
    };
    match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => {
            spawn_join(move || summary_page_sh(&st, &sh, after, spec, asof, client.as_deref()))
                .await
        }
        Err(r) => r,
    }
}

pub async fn address_txs_summary_cursor(
    State(st): State<AppState>,
    Path((addr_s, last)): Path<(String, String)>,
    AsOf(asof): AsOf,
    AxumQuery(pq): AxumQuery<PageParams>,
    JoinClient(client): JoinClient,
) -> Response {
    let spec = match parse_page_params(&pq, HISTORY_SUMMARY_MAX_LIMIT) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let sh = match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    let Ok(after) = parse_path_hash32(&last) else {
        return not_found();
    };
    spawn_join(move || summary_page_sh(&st, &sh, Some(after), spec, asof, client.as_deref())).await
}

#[doc(hidden)]
pub fn summary_page(
    st: &AppState,
    sh_hex: &str,
    after: Option<[u8; 32]>,
    spec: PageSpec,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    let sh = match scripthash_or_400(sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    summary_page_sh(st, &sh, after, spec, asof, client)
}

#[doc(hidden)]
pub fn summary_page_sh(
    st: &AppState,
    sh: &[u8; 32],
    after: Option<[u8; 32]>,
    spec: PageSpec,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    let mut filter = spec.filter(after);
    if spec.limit.is_none() {
        filter.limit = Some(HISTORY_SUMMARY_MAX_LIMIT);
    }
    // Only a cursor can be a pooled tx.
    let pool = after.and(st.mempool.as_deref());
    let read = joined_with(st, pool, ChainViewKind::ScriptHash, asof, |read| {
        if !cursor_is_known(read, after)? {
            return Ok(None);
        }
        let page = sh_confirmed(
            st,
            read,
            sh,
            client,
            |q, view| q.scripthash_history_summary_filtered_in(sh, &filter, view),
            |q, slot, view| q.scripthash_history_summary_filtered_slot_in(sh, &filter, slot, view),
            cursor_page(after),
        )?;
        let Some(items) = rows_or_cursor_missing(page) else {
            return Ok(None);
        };
        let rows = match read.view() {
            Some(view) => summaries_json(&st.query, &items, &view)?,
            None => Value::Array(Vec::new()),
        };
        Ok(Some((rows, read.view())))
    });
    match read {
        Ok(Ok(Some((rows, view)))) => maybe_attach_view(json_reply_here(rows), view),
        Ok(Ok(None)) => after_txid_not_found(),
        Ok(Err(e)) => store_err(e),
        Err(refused) => refused,
    }
}

#[doc(hidden)]
pub fn summaries_json(
    query: &Query,
    items: &[ScriptHashTxSummary],
    view: &ChainView,
) -> Result<Value, rbitcoin_query::QueryError> {
    let mut headers: HashMap<u32, Option<(Fk, u32)>> = HashMap::new();
    let mut spans: HashMap<u32, (Fk, u32)> = HashMap::new();
    let mut out = Vec::with_capacity(items.len());
    for it in items {
        let header = if it.height >= 0 {
            let h = it.height as u32;
            match headers.entry(h) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let row = crate::tx_json::header_on_view(query, view, h)?;
                    *e.insert(row.map(|(fk, rec)| (fk, rec.timestamp)))
                }
            }
        } else {
            None
        };
        let time = header.map_or(0, |(_, ts)| ts);
        let mut row = json!({
            "txid": block_hash_hex(&it.txid),
            "value": it.value,
            "height": it.height,
            "time": time,
        });
        if let Some((header_fk, _)) = header.filter(|_| !it.tx_fk.is_null()) {
            let h = it.height as u32;
            let span = match spans.entry(h) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    *e.insert(query.tx_fk_span_of_header(header_fk)?)
                }
            };
            if let Some(pos) =
                rbitcoin_store::HeaderTxsTable::index_in_span(span.0, span.1, it.tx_fk)
            {
                row["tx_position"] = json!(pos);
            }
        }
        out.push(row);
    }
    Ok(Value::Array(out))
}

#[doc(hidden)]
pub fn chain_page_sh(
    st: &AppState,
    sh: &[u8; 32],
    after: Option<[u8; 32]>,
    spec: PageSpec,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    confirmed_page(st, sh, &spec.filter(after), spec, asof, client)
}

/// The script's confirmed page of `filter`, no mempool rows. `spec` is the
/// client's own.
fn confirmed_page(
    st: &AppState,
    sh: &[u8; 32],
    filter: &HistoryFilter,
    spec: PageSpec,
    asof: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    let read = joined_with(st, None, ChainViewKind::ScriptHash, asof, |read| {
        history_page(st, read, sh, filter, spec, &[], client)
    });
    history_reply(read)
}

/// The confirmed rows of a page without `limit`, answered whatever their
/// size: rendered in runs that [`history_items_to_tx_json`] does not count.
fn default_page_json(
    st: &AppState,
    items: &[rbitcoin_query::ScriptHashHistoryItem],
    view: &ChainView,
) -> Result<Vec<Value>, rbitcoin_query::QueryError> {
    let mut rows = Vec::with_capacity(items.len());
    for run in items.chunks(crate::tx_json::HISTORY_TXS_PAGE) {
        let run = history_items_to_tx_json(&st.query, &[], run, st.network, view)?;
        rows.extend(run.unwrap_or_default());
    }
    Ok(rows)
}

/// The script's confirmed page of `filter` after the `pooled` rows, rendered
/// on the view `read` pins. Without the client's `limit` the page is
/// `filter.limit` rows in all, `pooled` included. Only a page the client gave
/// a `limit` can be too large.
fn history_page(
    st: &AppState,
    read: &JoinedRead<'_>,
    sh: &[u8; 32],
    filter: &HistoryFilter,
    spec: PageSpec,
    pooled: &[([u8; 32], i64)],
    client: Option<&str>,
) -> Result<HistoryPage, rbitcoin_query::QueryError> {
    let limit = spec.limit;
    // Rendered on the pinned view, so a row that a block confirmed since the
    // pool was read is only on the chain page.
    let view = read.pin(ChainViewKind::ScriptHash)?;
    let mut out = mempool_rows_json(st, read, pooled)?;
    let rest = match (limit, filter.limit) {
        (None, Some(page)) => page.saturating_sub(out.len()),
        _ => usize::MAX,
    };
    if rest == 0 {
        // The mempool rows fill the page, so no chain is read.
        return Ok(HistoryPage::Rows(out, view));
    }
    // Read by the whole page's length: that decides the create cap, and the
    // mempool must not.
    let page = sh_confirmed(
        st,
        read,
        sh,
        client,
        |q, view| {
            offset_page(q, sh, filter, spec.offset, view, |filter| {
                q.scripthash_history_filtered_in(sh, filter, view)
            })
        },
        |q, slot, view| {
            offset_page(q, sh, filter, spec.offset, view, |filter| {
                q.scripthash_history_filtered_slot_in(sh, filter, slot, view)
            })
        },
        cursor_page(filter.after_txid),
    )?;
    let Some(mut items) = rows_or_cursor_missing(page) else {
        return Ok(HistoryPage::CursorMissing);
    };
    items.truncate(rest);
    let Some(view) = view else {
        return Ok(HistoryPage::Rows(out, None));
    };
    let chain = match limit {
        None => Some(default_page_json(st, &items, &view)?),
        Some(_) => history_items_to_tx_json(&st.query, &out, &items, st.network, &view)?,
    };
    Ok(match chain {
        Some(chain) => {
            out.extend(chain);
            HistoryPage::Rows(out, Some(view))
        }
        None => HistoryPage::TooLarge,
    })
}

/// The page of `filter` that starts at row `offset` of its order. A key with a
/// history list seeks it, any other key reads its whole history through `read`
/// and so takes `--max-sh-creates`.
fn offset_page(
    q: &Query,
    sh: &[u8; 32],
    filter: &HistoryFilter,
    offset: usize,
    view: &ChainView,
    read: impl FnOnce(
        &HistoryFilter,
    ) -> Result<
        rbitcoin_query::FilteredHistory<rbitcoin_query::ScriptHashHistoryItem>,
        rbitcoin_query::QueryError,
    >,
) -> Result<
    rbitcoin_query::FilteredHistory<rbitcoin_query::ScriptHashHistoryItem>,
    rbitcoin_query::QueryError,
> {
    if offset == 0 {
        return read(filter);
    }
    if let Some(rows) = q.scripthash_history_offset_in(sh, filter, offset, view)? {
        return Ok(rbitcoin_query::FilteredHistory {
            rows,
            cursor_missing: false,
        });
    }
    let mut page = read(&HistoryFilter {
        limit: None,
        ..filter.clone()
    })?;
    page.rows.drain(..offset.min(page.rows.len()));
    page.rows.truncate(filter.limit.unwrap_or(usize::MAX));
    Ok(page)
}

enum HistoryPage {
    Rows(Vec<Value>, Option<ChainView>),
    CursorMissing,
    TooLarge,
}

fn history_reply(read: Result<Result<HistoryPage, StoreError>, Response>) -> Response {
    match read {
        Ok(Ok(HistoryPage::Rows(rows, view))) => maybe_attach_view(json_reply_here(rows), view),
        Ok(Ok(HistoryPage::CursorMissing)) => after_txid_not_found(),
        Ok(Ok(HistoryPage::TooLarge)) => page_too_large(),
        Ok(Err(e)) => store_err(e),
        Err(refused) => refused,
    }
}

#[doc(hidden)]
pub fn combined_txs(
    st: &AppState,
    sh: &[u8; 32],
    asof: Option<[u8; 32]>,
    after: Option<[u8; 32]>,
    spec: PageSpec,
    client: Option<&str>,
) -> Response {
    // Oldest first pages the confirmed history only: the mempool is the
    // newest end, on `/txs/mempool`.
    if spec.asc {
        let mut filter = spec.filter(after);
        filter.limit = Some(spec.limit.unwrap_or(TXS_PAGE));
        return confirmed_page(st, sh, &filter, spec, asof, client);
    }
    let read = joined(st, ChainViewKind::ScriptHash, asof, |read| {
        if !cursor_is_known(read, after)? {
            return Ok(HistoryPage::CursorMissing);
        }
        // A confirmed cursor is absent from this script's mempool index, so the
        // chain page is read without mempool tx bodies. A cursor inside the first
        // mempool page keeps only the rows after it. A mempool-only cursor past
        // that page is not a chain cursor. A tx in the pool for some other script
        // must not restart this script's first page.
        let (pooled, chain_after) = match mempool_page(read, sh, after) {
            MempoolPage::OnPage(rows) => (rows, None),
            MempoolPage::PastPage => match after {
                Some(id) if txid_on_chain(&st.query, &id)? => (Vec::new(), after),
                _ => (Vec::new(), None),
            },
            MempoolPage::Absent => (Vec::new(), after),
        };
        let mut filter = spec.filter(chain_after);
        filter.limit = Some(spec.limit.unwrap_or(TXS_PAGE));
        history_page(st, read, sh, &filter, spec, &pooled, client)
    });
    history_reply(read)
}

#[doc(hidden)]
pub enum MultiKind {
    Address,
    Scripthash,
}

#[doc(hidden)]
pub fn body_too_long() -> Response {
    (StatusCode::UNPROCESSABLE_ENTITY, "body too long").into_response()
}

#[allow(clippy::result_large_err)]
#[doc(hidden)]
pub fn parse_multi_scripts(
    network: Network,
    kind: MultiKind,
    body: &[u8],
) -> Result<Vec<[u8; 32]>, Response> {
    let parsed: Vec<String> = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return Err((StatusCode::BAD_REQUEST, format!("invalid json: {e}")).into_response());
        }
    };
    if parsed.len() > MULTI_ADDRESS_LIMIT {
        return Err(body_too_long());
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for s in parsed {
        let sh = match kind {
            MultiKind::Address => resolve_address_sh(&s, network).ok(),
            MultiKind::Scripthash => parse_scripthash(&s).ok(),
        };
        if let Some(sh) = sh {
            if seen.insert(sh) {
                out.push(sh);
            }
        }
    }
    Ok(out)
}

#[doc(hidden)]
pub fn sort_txs_newest_first(rows: &mut [Value]) {
    rows.sort_by(|a, b| {
        let ca = a["status"]["confirmed"].as_bool() == Some(true);
        let cb = b["status"]["confirmed"].as_bool() == Some(true);
        match (ca, cb) {
            (false, true) => std::cmp::Ordering::Less,
            (true, false) => std::cmp::Ordering::Greater,
            _ => {
                let ha = a["status"]["block_height"].as_u64().unwrap_or(0);
                let hb = b["status"]["block_height"].as_u64().unwrap_or(0);
                hb.cmp(&ha).then_with(|| {
                    let ta = a["txid"].as_str().unwrap_or("");
                    let tb = b["txid"].as_str().unwrap_or("");
                    tb.cmp(ta)
                })
            }
        }
    });
}

#[doc(hidden)]
pub fn cursor_page<T>(after: Option<[u8; 32]>) -> rbitcoin_query::FilteredHistory<T> {
    rbitcoin_query::FilteredHistory {
        rows: Vec::new(),
        cursor_missing: after.is_some(),
    }
}

#[doc(hidden)]
pub fn rows_or_cursor_missing<T>(page: rbitcoin_query::FilteredHistory<T>) -> Option<Vec<T>> {
    if page.cursor_missing {
        None
    } else {
        Some(page.rows)
    }
}

fn page_keeps_absent_cursor(after_some: bool, script_count: usize) -> bool {
    after_some && script_count > 1
}

/// One newest window per script. More than one script keeps a cursor that
/// is absent from some of them. One script stays the single-address rule:
/// a foreign cursor is 422.
#[doc(hidden)]
pub fn multi_page_filter(after: Option<[u8; 32]>, script_count: usize) -> HistoryFilter {
    let mut filter = HistoryFilter::esplora_chain_page(after);
    filter.after_absent_keeps_older = page_keeps_absent_cursor(after.is_some(), script_count);
    filter
}

fn accept_script_page<T>(
    page: rbitcoin_query::FilteredHistory<T>,
    keep_absent: bool,
    saw_cursor: &mut bool,
) -> Option<Vec<T>> {
    if page.cursor_missing && !keep_absent {
        return None;
    }
    if !page.cursor_missing {
        *saw_cursor = true;
    }
    Some(page.rows)
}

struct MultiMempoolPage {
    entries: Vec<([u8; 32], i64)>,
    chain_after: Option<[u8; 32]>,
}

fn collect_multi_mempool(
    read: &JoinedRead<'_>,
    scripts: &[[u8; 32]],
    after: Option<[u8; 32]>,
) -> Result<MultiMempoolPage, rbitcoin_query::QueryError> {
    if let Some(id) = after {
        if !scripts.iter().any(|sh| mempool_indexes(read, sh, &id)) {
            return Ok(MultiMempoolPage {
                entries: Vec::new(),
                chain_after: Some(id),
            });
        }
    }
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    for sh in scripts {
        let mut rows = read.pool_script_fees(sh);
        rows.truncate(MEMPOOL_TX_PAGE);
        for (txid, fee) in rows {
            if seen.insert(txid) {
                entries.push((txid, fee));
            }
        }
    }
    entries.sort_by(|a, b| b.0.iter().rev().cmp(a.0.iter().rev()));
    if let Some(id) = after {
        if let Some(pos) = entries.iter().position(|(txid, _)| *txid == id) {
            entries.drain(..=pos);
            entries.truncate(MEMPOOL_TX_PAGE);
            return Ok(MultiMempoolPage {
                entries,
                chain_after: None,
            });
        }
        let chain_after = if txid_on_chain(read.query(), &id)? {
            Some(id)
        } else {
            None
        };
        return Ok(MultiMempoolPage {
            entries: Vec::new(),
            chain_after,
        });
    }
    entries.truncate(MEMPOOL_TX_PAGE);
    Ok(MultiMempoolPage {
        entries,
        chain_after: None,
    })
}

#[cfg(debug_assertions)]
static MULTI_SCRIPT_HOOKS: crate::server::QueryHookSlot = crate::server::QueryHookSlot::new();

/// Run `f` once after the next script page read in a bulk history request on
/// `query`. Debug builds only.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn after_next_multi_script_page(
    query: &Query,
    f: impl FnOnce() + Send + 'static,
) -> crate::server::QueryHookGuard {
    MULTI_SCRIPT_HOOKS.arm(query, Box::new(f))
}

#[cfg(debug_assertions)]
fn fire_after_multi_script_page(query: &Query) {
    MULTI_SCRIPT_HOOKS.fire(query);
}

enum BulkPage<T> {
    Rows(T),
    CursorMissing,
    Stale,
}

/// A row of a merged multi-script page: its order key and how a second
/// script's row of the same tx folds into it.
trait BulkRow {
    /// Height, then position in the block.
    fn key(&self) -> (i64, u64);
    fn txid(&self) -> [u8; 32];
    fn merge(&mut self, other: &Self);
}

impl BulkRow for rbitcoin_query::scripthash::ScriptHashHistoryItem {
    fn key(&self) -> (i64, u64) {
        self.chain_key()
    }

    fn txid(&self) -> [u8; 32] {
        self.txid
    }

    /// The full-tx page keeps the first row: the tx JSON is the same for
    /// every script.
    fn merge(&mut self, _: &Self) {}
}

impl BulkRow for ScriptHashTxSummary {
    fn key(&self) -> (i64, u64) {
        self.chain_key()
    }

    fn txid(&self) -> [u8; 32] {
        self.txid
    }

    /// One row per tx, its value summed over every posted script, as
    /// mempool/electrs `summary_group` (`collate_summaries`).
    fn merge(&mut self, other: &Self) {
        self.value = self.value.saturating_add(other.value);
    }
}

/// The newest `limit` rows of the script pages added so far, one per tx. The
/// rows held between two pages are bounded by `limit`, not by the number of
/// scripts.
struct NewestRows<T> {
    limit: usize,
    /// Position in `rows` by txid.
    at: HashMap<[u8; 32], usize>,
    rows: Vec<T>,
}

impl<T: BulkRow> NewestRows<T> {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            at: HashMap::new(),
            rows: Vec::new(),
        }
    }

    /// Fold one script's page in. A tx cut here stays out: a later script's
    /// row of it has the same key, and the oldest row kept only gets newer.
    fn add_page(&mut self, items: Vec<T>) {
        for item in items {
            match self.at.entry(item.txid()) {
                std::collections::hash_map::Entry::Occupied(at) => {
                    self.rows[*at.get()].merge(&item);
                }
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(self.rows.len());
                    self.rows.push(item);
                }
            }
        }
        if self.rows.len() > self.limit {
            self.sort();
            self.rows.truncate(self.limit);
            self.at = (0..).zip(&self.rows).map(|(i, r)| (r.txid(), i)).collect();
        }
    }

    fn sort(&mut self) {
        self.rows.sort_by_key(|row| std::cmp::Reverse(row.key()));
    }

    /// The rows, newest first.
    fn finish(mut self) -> Vec<T> {
        self.sort();
        self.rows
    }
}

fn collect_bulk_pages<T: BulkRow>(
    query: &Query,
    scripts: &[[u8; 32]],
    filter: &HistoryFilter,
    bag: &mut JoinBag,
    view: &ChainView,
    mut query_script: impl FnMut(
        &Query,
        &[u8; 32],
        &mut Option<Arc<ShJoinSlot>>,
        &ChainView,
    ) -> Result<
        rbitcoin_query::FilteredHistory<T>,
        rbitcoin_query::QueryError,
    >,
) -> Result<BulkPage<Vec<T>>, rbitcoin_query::QueryError> {
    let mut saw_cursor = filter.after_txid.is_none();
    let mut rows = NewestRows::new(filter.limit.unwrap_or(25));
    for sh in scripts {
        let mut slot = bag.remove(sh);
        let page = query_script(query, sh, &mut slot, view);
        if let Some(s) = slot {
            bag.insert(*sh, s);
        }
        let Some(items) =
            accept_script_page(page?, filter.after_absent_keeps_older, &mut saw_cursor)
        else {
            return Ok(BulkPage::CursorMissing);
        };
        rows.add_page(items);
        debug_assert!(rows.rows.len() <= rows.limit, "rows held between scripts");
        #[cfg(debug_assertions)]
        fire_after_multi_script_page(query);
        if !view.still_live(query)? {
            return Ok(BulkPage::Stale);
        }
    }
    if !saw_cursor {
        return Ok(BulkPage::CursorMissing);
    }
    Ok(BulkPage::Rows(rows.finish()))
}

fn tx_confirmed_at_view(
    query: &Query,
    txid: &[u8; 32],
    view: &ChainView,
) -> Result<bool, rbitcoin_query::QueryError> {
    match query.tx_fk_by_txid(txid)? {
        Some(fk) => query
            .store()
            .is_confirmed_strong_at(fk, Some(view.height.0)),
        None => Ok(false),
    }
}

fn build_multi_mempool_rows(
    st: &AppState,
    read: &JoinedRead<'_>,
    entries: &[([u8; 32], i64)],
) -> Result<Vec<Value>, rbitcoin_query::QueryError> {
    let mut rows = mempool_rows_json(st, read, entries)?;
    sort_txs_newest_first(&mut rows);
    Ok(rows)
}

fn sh_bulk_at_view<T: serde::Serialize>(
    st: &AppState,
    pool: Option<&MempoolHub>,
    client: Option<&str>,
    mut body: impl FnMut(
        &JoinedRead<'_>,
        &mut JoinBag,
        Option<&ChainView>,
    ) -> Result<BulkPage<T>, rbitcoin_query::QueryError>,
) -> Response {
    let mut bag = JoinBag::new();
    st.seed_bulk(client, &mut bag);
    let ran = joined_read(&st.query, pool, |read| {
        let view = read.pin(ChainViewKind::ScriptHash)?;
        Ok((body(read, &mut bag, view.as_ref())?, view))
    });
    match ran.and_then(|out| out) {
        Ok((BulkPage::Rows(rows), Some(view))) => {
            st.promote_bulk(client, bag);
            attach_chain_view(json_reply_here(rows), view)
        }
        Ok((BulkPage::Rows(rows), None)) => json_reply_here(rows),
        Ok((BulkPage::CursorMissing, _)) => after_txid_not_found(),
        Ok((BulkPage::Stale, _)) => store_err(StoreError::Stale("chain view moved")),
        Err(e) => store_err(e),
    }
}

#[doc(hidden)]
pub fn multi_txs(
    st: &AppState,
    scripts: Vec<[u8; 32]>,
    after: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    sh_bulk_at_view(st, st.mempool.as_deref(), client, |read, bag, view| {
        if !cursor_is_known(read, after)? {
            return Ok(BulkPage::CursorMissing);
        }
        let mempool = collect_multi_mempool(read, &scripts, after)?;
        let Some(view) = view else {
            return if mempool.chain_after.is_some() {
                Ok(BulkPage::CursorMissing)
            } else {
                build_multi_mempool_rows(st, read, &mempool.entries).map(BulkPage::Rows)
            };
        };
        let chain_after = match (mempool.chain_after, after) {
            (Some(id), _) => Some(id),
            (None, Some(id)) if tx_confirmed_at_view(&st.query, &id, view)? => Some(id),
            _ => None,
        };
        let mut filter = multi_page_filter(chain_after, scripts.len());
        filter.limit = Some(TXS_PAGE);
        let mut rows = if chain_after.is_none() {
            build_multi_mempool_rows(st, read, &mempool.entries)?
        } else {
            Vec::new()
        };
        let rest = TXS_PAGE.saturating_sub(rows.len());
        if rest == 0 {
            // The mempool rows fill the page, so no chain is read.
            return Ok(BulkPage::Rows(rows));
        }
        // Read by the whole page's length, as in [`history_page`].
        let mut chain_items =
            match collect_bulk_pages(&st.query, &scripts, &filter, bag, view, |q, sh, slot, v| {
                q.scripthash_history_filtered_slot_in(sh, &filter, slot, v)
            })? {
                BulkPage::Rows(items) => items,
                BulkPage::CursorMissing => return Ok(BulkPage::CursorMissing),
                BulkPage::Stale => return Ok(BulkPage::Stale),
            };
        chain_items.truncate(rest);
        rows.extend(default_page_json(st, &chain_items, view)?);
        Ok(BulkPage::Rows(rows))
    })
}

#[doc(hidden)]
pub fn multi_summary(
    st: &AppState,
    scripts: Vec<[u8; 32]>,
    after: Option<[u8; 32]>,
    client: Option<&str>,
) -> Response {
    let mut filter = multi_page_filter(after, scripts.len());
    filter.limit = Some(HISTORY_SUMMARY_MAX_LIMIT);
    // Only a cursor can be a pooled tx.
    let pool = after.and(st.mempool.as_deref());
    sh_bulk_at_view(st, pool, client, |read, bag, view| {
        if !cursor_is_known(read, after)? {
            return Ok(BulkPage::CursorMissing);
        }
        let Some(view) = view else {
            return Ok(match after {
                Some(_) => BulkPage::CursorMissing,
                None => BulkPage::Rows(Value::Array(Vec::new())),
            });
        };
        let summary_items =
            match collect_bulk_pages(&st.query, &scripts, &filter, bag, view, |q, sh, slot, v| {
                q.scripthash_history_summary_filtered_slot_in(sh, &filter, slot, v)
            })? {
                BulkPage::Rows(items) => items,
                BulkPage::CursorMissing => return Ok(BulkPage::CursorMissing),
                BulkPage::Stale => return Ok(BulkPage::Stale),
            };
        summaries_json(&st.query, &summary_items, view).map(BulkPage::Rows)
    })
}

#[doc(hidden)]
pub fn post_multi_body(
    st: AppState,
    kind: MultiKind,
    q: AfterTxidQuery,
    body: Bytes,
    summary: bool,
    client: Option<String>,
) -> Response {
    let after = match parse_after_txid_query(q) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    let scripts = match parse_multi_scripts(st.network, kind, &body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let client = client.as_deref();
    if summary {
        multi_summary(&st, scripts, after, client)
    } else {
        multi_txs(&st, scripts, after, client)
    }
}

pub async fn post_addresses_txs(
    State(st): State<AppState>,
    JoinClient(client): JoinClient,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    body: Bytes,
) -> Response {
    spawn_join(move || {
        post_multi_body(
            st.clone(),
            MultiKind::Address,
            q.clone(),
            body.clone(),
            false,
            client.clone(),
        )
    })
    .await
}

pub async fn post_scripthashes_txs(
    State(st): State<AppState>,
    JoinClient(client): JoinClient,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    body: Bytes,
) -> Response {
    spawn_join(move || {
        post_multi_body(
            st.clone(),
            MultiKind::Scripthash,
            q.clone(),
            body.clone(),
            false,
            client.clone(),
        )
    })
    .await
}

pub async fn post_addresses_txs_summary(
    State(st): State<AppState>,
    JoinClient(client): JoinClient,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    body: Bytes,
) -> Response {
    spawn_join(move || {
        post_multi_body(
            st.clone(),
            MultiKind::Address,
            q.clone(),
            body.clone(),
            true,
            client.clone(),
        )
    })
    .await
}

pub async fn post_scripthashes_txs_summary(
    State(st): State<AppState>,
    JoinClient(client): JoinClient,
    AxumQuery(q): AxumQuery<AfterTxidQuery>,
    body: Bytes,
) -> Response {
    spawn_join(move || {
        post_multi_body(
            st.clone(),
            MultiKind::Scripthash,
            q.clone(),
            body.clone(),
            true,
            client.clone(),
        )
    })
    .await
}

pub async fn mempool_info(State(st): State<AppState>) -> Response {
    spawn_join(move || mempool_info_sync(&st)).await
}

#[doc(hidden)]
pub fn mempool_info_sync(st: &AppState) -> Response {
    json_reply_here(mempool_info_json(st.mempool.as_deref()))
}

/// `GET /mempool` body. Request path loads published fee-snapshot totals.
pub fn mempool_info_json(mp: Option<&MempoolHub>) -> Value {
    let Some(mp) = mp else {
        return json!({
            "count": 0,
            "vsize": 0,
            "total_fee": 0,
            "fee_histogram": [],
        });
    };
    let (count, vsize, total_fee) = mp.mempool_live_totals();
    let hist: Vec<Value> = mp
        .fee_histogram()
        .into_iter()
        .map(|(rate_kvb, vs)| {
            let rate_sat_per_vb = (rate_kvb as f64) / 1000.0;
            json!([rate_sat_per_vb, vs])
        })
        .collect();
    json!({
        "count": count,
        "vsize": vsize,
        "total_fee": total_fee,
        "fee_histogram": hist,
    })
}

pub async fn fee_estimates(State(st): State<AppState>) -> Response {
    spawn_join(move || fee_estimates_sync(&st)).await
}

/// sat/vB from the estimator's BTC/kvB, keeping its 1 sat/kvB (0.001 sat/vB)
/// resolution. `None` when the estimator has no answer (negative).
#[doc(hidden)]
pub fn sat_vb(btc_kb: f64) -> Option<f64> {
    (btc_kb >= 0.0).then(|| (btc_kb * 100_000_000.0).round() / 1_000.0)
}

/// Esplora `/fee-estimates`: confirm target → sat/vB. Targets without an
/// estimate are left out (electrs); `None` when no target has one.
#[doc(hidden)]
pub fn fee_estimates_from(pairs: &[(u32, f64)]) -> Option<Value> {
    let map: serde_json::Map<String, Value> = pairs
        .iter()
        .filter_map(|(t, btc_kb)| sat_vb(*btc_kb).map(|v| (t.to_string(), json!(v))))
        .collect();
    (!map.is_empty()).then_some(Value::Object(map))
}

#[doc(hidden)]
pub fn fee_estimates_sync(st: &AppState) -> Response {
    let pairs = st
        .mempool
        .as_ref()
        .map(|m| m.fee_estimates_btc_per_kb())
        .unwrap_or_default();
    fee_estimates_response(&pairs, st.network)
}

/// `Cache-Control` on a 200 `/fee-estimates`: electrs' `TTL_SHORT`
/// (mempool/electrs `e55bd2a` and Blockstream/electrs `a5e1bd6`, `src/rest.rs`).
const FEE_ESTIMATES_CACHE_CONTROL: &str = "public, max-age=10";

/// Esplora `/fee-estimates` answer for the estimator's `(target, BTC/kvB)`
/// pairs. A 200, `{}` included, carries [`FEE_ESTIMATES_CACHE_CONTROL`] as
/// electrs sends it; the mainnet 503 carries no `Cache-Control`, like
/// electrs' error answers.
#[doc(hidden)]
pub fn fee_estimates_response(pairs: &[(u32, f64)], network: Network) -> Response {
    let mut resp = match fee_estimates_from(pairs) {
        Some(v) => json_reply_here(v),
        // LDK aborts startup on a failed fee update and must not be handed an invented rate.
        None if network != Network::Bitcoin => json_reply_here(json!({})),
        None => {
            return (StatusCode::SERVICE_UNAVAILABLE, "fee estimates unavailable").into_response()
        }
    };
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(FEE_ESTIMATES_CACHE_CONTROL),
    );
    resp
}

/// Encoded byte length of a JSON array of `count` 64-char hex txids.
#[doc(hidden)]
pub fn encoded_txids_len(count: usize) -> usize {
    if count == 0 {
        2
    } else {
        count.saturating_mul(67).saturating_add(1)
    }
}

/// Encode `txids` directly into a compact JSON array of lowercase display-order
/// hex strings (`["<64-hex>",...]`) with a single buffer allocation.
#[doc(hidden)]
pub fn encode_txid_array_json(txids: &[Txid]) -> Vec<u8> {
    if txids.is_empty() {
        return b"[]".to_vec();
    }
    let mut out = Vec::with_capacity(encoded_txids_len(txids.len()));
    out.push(b'[');
    for (i, txid) in txids.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.push(b'"');
        out.extend_from_slice(&rbitcoin_primitives::display_hash_hex_bytes(
            txid.to_byte_array(),
        ));
        out.push(b'"');
    }
    out.push(b']');
    out
}

async fn sample_mempool_txids_len_seq(
    mp: &Arc<MempoolHub>,
) -> Result<(usize, u64), tokio::task::JoinError> {
    let mp = Arc::clone(mp);
    tokio::task::spawn_blocking(move || {
        let _g = rbitcoin_net::BlockingRegion::enter();
        mp.mempool_len_and_sequence()
    })
    .await
}

fn cached_mempool_txids(st: &AppState, seq: u64) -> Option<SharedReply> {
    let g = st
        .mempool_txids_cache
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    g.as_ref()
        .filter(|c| c.seq == seq)
        .and_then(|c| c.body.as_ref()?.get())
}

fn max_txids_for_bytes(bytes: usize) -> usize {
    if bytes < 2 {
        0
    } else {
        (bytes - 1) / 67
    }
}

async fn encode_txids_body_with_holds(
    txids: Vec<Txid>,
    permit: tokio::sync::OwnedSemaphorePermit,
    guard: FlightGuard<TxidsBuildResult>,
) -> Result<
    (
        Vec<u8>,
        tokio::sync::OwnedSemaphorePermit,
        FlightGuard<TxidsBuildResult>,
    ),
    (),
> {
    if encoded_txids_len(txids.len()) < rbitcoin_electrum::JSON_CPU_MIN {
        return Ok((encode_txid_array_json(&txids), permit, guard));
    }
    rbitcoin_consensus::script_pool::run_cpu(move || {
        let body = encode_txid_array_json(&txids);
        drop(txids);
        (body, permit, guard)
    })
    .await
    .ok_or(())
}

async fn scan_txids_within_permit(
    st: &AppState,
    mp: &Arc<MempoolHub>,
    mut permit: tokio::sync::OwnedSemaphorePermit,
    mut guard: FlightGuard<TxidsBuildResult>,
    mut seq: u64,
    deadline: tokio::time::Instant,
) -> Result<
    (
        Vec<Txid>,
        u64,
        tokio::sync::OwnedSemaphorePermit,
        FlightGuard<TxidsBuildResult>,
    ),
    (u64, StatusCode, Option<FlightGuard<TxidsBuildResult>>),
> {
    loop {
        let max_txs = if permit.num_permits() >= st.reply_bytes.total() {
            usize::MAX
        } else {
            max_txids_for_bytes(permit.num_permits())
        };
        let mp_scan = Arc::clone(mp);
        let Ok((res, returned_permit, returned_guard)) = tokio::task::spawn_blocking(move || {
            let _g = rbitcoin_net::BlockingRegion::enter();
            let res = mp_scan.try_live_txids_and_sequence(max_txs);
            (res, permit, guard)
        })
        .await
        else {
            return Err((seq, StatusCode::INTERNAL_SERVER_ERROR, None));
        };
        permit = returned_permit;
        guard = returned_guard;
        match res {
            Ok((txids, actual_seq)) => return Ok((txids, actual_seq, permit, guard)),
            Err((actual_count, actual_seq)) => {
                seq = actual_seq;
                let Some(adjusted) = st
                    .reply_bytes
                    .adjust_until(permit, encoded_txids_len(actual_count), deadline, || {
                        st.unpin_reply_caches()
                    })
                    .await
                else {
                    return Err((actual_seq, StatusCode::SERVICE_UNAVAILABLE, Some(guard)));
                };
                permit = adjusted;
            }
        }
    }
}

async fn build_mempool_txids(
    st: &AppState,
    mp: &Arc<MempoolHub>,
    count: usize,
    seq: u64,
    guard: FlightGuard<TxidsBuildResult>,
) -> TxidsBuildResult {
    if let Some(hit) = cached_mempool_txids(st, seq) {
        let res = Ok((seq, hit));
        guard.finish(res.clone());
        return res;
    }
    st.clear_stale_mempool_txids_cache(seq);
    let deadline = st.reply_bytes.deadline();
    let Some(permit) = st
        .reply_bytes
        .take_or_unpin_until(encoded_txids_len(count), deadline, || {
            st.unpin_reply_caches()
        })
        .await
    else {
        guard.finish(Err((seq, StatusCode::SERVICE_UNAVAILABLE)));
        return Err((seq, StatusCode::SERVICE_UNAVAILABLE));
    };
    let (txids, actual_seq, mut permit, guard) =
        match scan_txids_within_permit(st, mp, permit, guard, seq, deadline).await {
            Ok(v) => v,
            Err((err_seq, status, guard)) => {
                if let Some(guard) = guard {
                    guard.finish(Err((err_seq, status)));
                }
                return Err((err_seq, status));
            }
        };
    st.reply_bytes
        .shrink(&mut permit, encoded_txids_len(txids.len()));
    let Ok((body, permit, guard)) = encode_txids_body_with_holds(txids, permit, guard).await else {
        return Err((actual_seq, StatusCode::INTERNAL_SERVER_ERROR));
    };
    let shared = st.reply_bytes.share(body, permit);
    st.publish_mempool_txids_cache(actual_seq, shared.clone());
    let res = Ok((actual_seq, shared));
    guard.finish(res.clone());
    res
}

fn txids_flight_response(res: TxidsBuildResult) -> Response {
    match res {
        Ok((_, reply)) => shared_json_response(reply),
        Err((_, status)) => {
            let msg = if status == StatusCode::SERVICE_UNAVAILABLE {
                "reply budget exceeded"
            } else {
                "mempool txids failed"
            };
            (status, msg).into_response()
        }
    }
}

pub async fn mempool_txids(State(st): State<AppState>) -> Response {
    let Some(mp) = st.mempool.as_ref() else {
        return json_bytes_reply(b"[]".to_vec());
    };
    loop {
        let (count, seq) = match sample_mempool_txids_len_seq(mp).await {
            Ok(v) => v,
            Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        };
        if count == 0 {
            st.clear_stale_mempool_txids_cache(seq);
            return json_bytes_reply(b"[]".to_vec());
        }
        if let Some(hit) = cached_mempool_txids(&st, seq) {
            return shared_json_response(hit);
        }
        match st.mempool_txids_flight.enter() {
            FlightSlot::Wait(waiter) => match waiter.wait().await {
                Some(Ok((built_seq, reply))) if built_seq >= seq => {
                    return shared_json_response(reply);
                }
                Some(Err((refused_seq, status)))
                    if status != StatusCode::SERVICE_UNAVAILABLE || refused_seq >= seq =>
                {
                    return txids_flight_response(Err((refused_seq, status)));
                }
                Some(Ok(_)) | Some(Err(_)) | None => continue,
            },
            FlightSlot::Lead(guard) => {
                let res = build_mempool_txids(&st, mp, count, seq, guard).await;
                return txids_flight_response(res);
            }
        }
    }
}

pub async fn mempool_recent(State(st): State<AppState>) -> Response {
    let Some(mp) = st.mempool.as_ref() else {
        return json_reply_here(json!([]));
    };
    let rows: Vec<Value> = mp
        .recent_accepts()
        .into_iter()
        .map(|r| {
            json!({
                "txid": block_hash_hex(&r.txid.to_byte_array()),
                "fee": r.fee_sat,
                "vsize": r.weight.saturating_add(3) / 4,
                // electrs: the prevouts' sum, so the outputs plus the fee.
                "value": r.value_sat.saturating_add(r.fee_sat),
            })
        })
        .collect();
    json_reply_here(rows)
}

/// Dialect: the committed removals the pool still holds, oldest first.
/// `oldest` is the lowest sequence the list still covers.
pub async fn mempool_removed(State(st): State<AppState>) -> Response {
    spawn_join(move || mempool_removed_sync(&st)).await
}

fn mempool_removed_sync(st: &AppState) -> Response {
    let Some(mp) = st.mempool.as_ref() else {
        return json_reply_here(json!({"oldest": 1, "removed": []}));
    };
    let held = mp.removed_rows();
    let rows: Vec<Value> = held
        .rows
        .iter()
        .map(|r| {
            let mut row = json!({
                "seq": r.seq,
                "txid": block_hash_hex(&r.txid.to_byte_array()),
                "reason": r.reason.as_str(),
            });
            if let RemovalReason::Replaced { by } = r.reason {
                row["by"] = json!(block_hash_hex(&by.to_byte_array()));
            }
            row
        })
        .collect();
    json_reply_here(json!({"oldest": held.oldest, "removed": rows}))
}

/// Mempool-only history (up to 50), dedicated Esplora path.
pub async fn scripthash_txs_mempool(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
) -> Response {
    let sh = match scripthash_or_400(&sh_hex) {
        Ok(sh) => sh,
        Err(r) => return r,
    };
    spawn_join(move || mempool_txs_for_sh(&st, &sh)).await
}

pub async fn address_txs_mempool(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
) -> Response {
    match address_sh_or_400(&addr_s, st.network) {
        Ok(sh) => spawn_join(move || mempool_txs_for_sh(&st, &sh)).await,
        Err(r) => r,
    }
}

#[doc(hidden)]
pub fn mempool_txs_json(
    st: &AppState,
    sh: &[u8; 32],
) -> Result<Vec<Value>, rbitcoin_query::QueryError> {
    joined_read(
        &st.query,
        st.mempool.as_deref(),
        |read| match mempool_page(read, sh, None) {
            MempoolPage::OnPage(rows) => mempool_rows_json(st, read, &rows),
            MempoolPage::Absent | MempoolPage::PastPage => Ok(Vec::new()),
        },
    )?
}

/// Where `after` sits in this script's mempool index.
#[doc(hidden)]
pub enum MempoolPage {
    /// Not in the index. The caller keeps `after` as a chain cursor.
    Absent,
    /// Txid and fee of the rows that stay on the page. A cursor on the page
    /// is already dropped.
    OnPage(Vec<([u8; 32], i64)>),
    /// In the index, past the first [`MEMPOOL_TX_PAGE`] rows. No body loaded.
    PastPage,
}

#[doc(hidden)]
pub fn mempool_indexes(read: &JoinedRead<'_>, sh: &[u8; 32], id: &[u8; 32]) -> bool {
    read.pool_indexes(sh, &Txid::from_byte_array(*id))
}

/// Whether the store holds `id`. A failed lookup is an error, not `false`:
/// a cursor read as unknown would restart a page.
#[doc(hidden)]
pub fn txid_on_chain(query: &Query, id: &[u8; 32]) -> Result<bool, rbitcoin_query::QueryError> {
    Ok(query.tx_fk_by_txid(id)?.is_some())
}

/// Mempool rows that stay on this `/txs` page.
///
/// A cursor outside the index loads nothing. A cursor on the first page
/// keeps the tail. A cursor past that page loads nothing and is [`MempoolPage::PastPage`],
/// so a mempool-only tx is not mistaken for a chain cursor.
#[doc(hidden)]
pub fn mempool_page(read: &JoinedRead<'_>, sh: &[u8; 32], after: Option<[u8; 32]>) -> MempoolPage {
    if let Some(id) = after {
        if !mempool_indexes(read, sh, &id) {
            return MempoolPage::Absent;
        }
    }
    let mut rows = read.pool_script_fees(sh);
    rows.truncate(MEMPOOL_TX_PAGE);
    if let Some(id) = after {
        let Some(i) = rows.iter().position(|(txid, _)| *txid == id) else {
            return MempoolPage::PastPage;
        };
        rows.drain(..=i);
    }
    MempoolPage::OnPage(rows)
}

/// [`push_mempool_tx_json`] for each row, in order.
fn mempool_rows_json(
    st: &AppState,
    read: &JoinedRead<'_>,
    rows: &[([u8; 32], i64)],
) -> Result<Vec<Value>, rbitcoin_query::QueryError> {
    let mut out = Vec::with_capacity(rows.len());
    for &(txid, fee) in rows {
        push_mempool_tx_json(st, read, txid, fee, &mut out)?;
    }
    Ok(out)
}

/// The mempool row's JSON, staying consistent with the view `read` pinned.
///
/// With a pinned `view`, a tx already confirmed at or below `view` belongs to
/// the confirmed page and is skipped here; a tx confirmed only above `view`
/// still renders as unconfirmed from the mempool copy or, once evicted, from
/// Class A at `view`. Without a view, a stored row renders from Class A.
#[doc(hidden)]
pub fn push_mempool_tx_json(
    st: &AppState,
    read: &JoinedRead<'_>,
    txid: [u8; 32],
    fee: i64,
    out: &mut Vec<Value>,
) -> Result<(), rbitcoin_query::QueryError> {
    let view = read.view();
    let mempool_tx = read.pool_tx(&Txid::from_byte_array(txid));
    let stored = st.query.tx_fk_by_txid(&txid)?;
    match (view, stored) {
        (Some(v), Some(fk))
            if st
                .query
                .store()
                .is_confirmed_strong_at(fk, Some(v.height.0))? =>
        {
            return Ok(());
        }
        (None, Some(fk)) => {
            if let Ok(row) = build_tx_json(&st.query, fk, st.network, None) {
                out.push(row);
                return Ok(());
            }
        }
        _ => {}
    }
    if let Some(tx) = mempool_tx {
        let mp = st.mempool.as_deref();
        if let Ok(row) = build_tx_json_from_tx(&st.query, &tx, st.network, Some(fee), mp) {
            out.push(row);
        }
    } else if let (Some(v), Some(fk)) = (view, stored) {
        if st.query.store().is_confirmed_strong(fk)? {
            if let Ok(row) = build_tx_json(&st.query, fk, st.network, Some(&v)) {
                out.push(row);
            }
        }
    }
    Ok(())
}

#[doc(hidden)]
pub fn mempool_txs_for_sh(st: &AppState, sh: &[u8; 32]) -> Response {
    match mempool_txs_json(st, sh) {
        Ok(rows) => json_reply_here(rows),
        Err(e) => store_err(e),
    }
}

/// `limit` and `order` of the paged address and scripthash history
/// routes. Without `order` a page is newest first, without `limit` as long
/// as [`PageSpec::limit`] says.
#[derive(Deserialize, Default, Clone)]
pub struct PageParams {
    pub limit: Option<String>,
    pub order: Option<String>,
    pub offset: Option<String>,
}

/// Largest `limit` of the full-transaction pages (`/txs`, `/txs/chain`):
/// mempool/electrs' largest full-transaction page,
/// `--rest-max-mempool-page-size` (default 1000).
pub const HISTORY_TXS_MAX_LIMIT: usize = 1000;

/// The refusal of a `limit` whose transactions are over
/// [`crate::tx_json::HISTORY_TXS_MAX_BYTES`].
fn page_too_large() -> Response {
    (
        StatusCode::BAD_REQUEST,
        format!(
            "the page's transactions are over {} bytes, use a smaller limit",
            crate::tx_json::HISTORY_TXS_MAX_BYTES
        ),
    )
        .into_response()
}

/// Rows of one `/txs/summary` page without `limit`, single-script and
/// merged, and the largest `limit`: mempool/electrs `e55bd2a`
/// `--rest-default-max-address-summary-txs`, default 5000
/// (`src/config.rs:259-263`, read at `src/rest.rs:1205-1206` and
/// `:1281-1282`).
pub const HISTORY_SUMMARY_MAX_LIMIT: usize = 5000;

/// Rows (`limit`) and direction of one history page. A cursor is keyset:
/// the page holds the rows after that txid in the page's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct PageSpec {
    /// `None` is Esplora's 25, on `/txs` what [`TXS_PAGE`] leaves after
    /// the mempool rows, and on `/txs/summary`
    /// [`HISTORY_SUMMARY_MAX_LIMIT`].
    pub limit: Option<usize>,
    /// Oldest first (height, then position in the block): the exact reverse of
    /// the default newest first.
    pub asc: bool,
    /// Rows before the page in its order, on `/txs/chain` without a cursor.
    pub offset: usize,
}

impl PageSpec {
    #[doc(hidden)]
    pub fn filter(self, after: Option<[u8; 32]>) -> HistoryFilter {
        let mut filter = HistoryFilter::esplora_chain_page(after);
        if let Some(limit) = self.limit {
            filter.limit = Some(limit);
        }
        if self.asc {
            filter.order = rbitcoin_query::scripthash::HistoryOrder::HeightAsc;
        }
        filter
    }
}

/// 400 for a `limit` outside 1 to `max` or not a decimal integer, and for
/// an `order` other than `asc` or `desc`, and for an `offset`, which only
/// `/txs/chain` takes.
#[allow(clippy::result_large_err)] // axum Response
#[doc(hidden)]
pub fn parse_page_params(q: &PageParams, max: usize) -> Result<PageSpec, Response> {
    if q.offset.is_some() {
        return Err(bad_request("offset is supported on /txs/chain only"));
    }
    let limit = match q.limit.as_deref() {
        None => None,
        Some(s) => match s.parse::<usize>() {
            Ok(n) if (1..=max).contains(&n) && s.bytes().all(|b| b.is_ascii_digit()) => Some(n),
            _ => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("limit must be an integer from 1 to {max}"),
                )
                    .into_response())
            }
        },
    };
    let asc = match q.order.as_deref() {
        None | Some("desc") => false,
        Some("asc") => true,
        Some(_) => return Err(bad_request("order must be asc or desc")),
    };
    Ok(PageSpec {
        limit,
        asc,
        offset: 0,
    })
}

/// [`parse_page_params`] of `/txs/chain`. Its cursor is in the path:
/// `after_txid`, the cursor of `/txs` and `/txs/summary`, is a 400 here, as
/// every page of a walk that sends it would otherwise be the first one. An
/// empty value is omitted, as on those routes. `offset` starts the page at a
/// row number, so it is a 400 beside a `cursor`.
#[allow(clippy::result_large_err)] // axum Response
fn parse_chain_params(
    q: &PageParams,
    after: &AfterTxidQuery,
    cursor: bool,
) -> Result<PageSpec, Response> {
    if after.after_txid.as_deref().is_some_and(|s| !s.is_empty()) {
        return Err(bad_request(
            "after_txid is not a parameter of /txs/chain; use /txs/chain/:last_seen_txid",
        ));
    }
    let mut q = q.clone();
    let offset = match q.offset.take().as_deref() {
        None => 0,
        Some(_) if cursor => return Err(bad_request("offset does not combine with a cursor")),
        Some(s) => match s.parse::<u32>() {
            Ok(n) if s.bytes().all(|b| b.is_ascii_digit()) => n as usize,
            _ => {
                return Err(bad_request(
                    "offset must be an integer from 0 to 4294967295",
                ))
            }
        },
    };
    let spec = parse_page_params(&q, HISTORY_TXS_MAX_LIMIT)?;
    Ok(PageSpec { offset, ..spec })
}

#[derive(Deserialize, Default, Clone)]
pub struct AfterTxidQuery {
    pub after_txid: Option<String>,
}

#[doc(hidden)]
pub fn after_txid_not_found() -> Response {
    (StatusCode::UNPROCESSABLE_ENTITY, "after_txid not found").into_response()
}

#[allow(clippy::result_large_err)] // public error enum
#[doc(hidden)]
pub fn parse_after_txid_query(q: AfterTxidQuery) -> Result<Option<[u8; 32]>, Response> {
    match q.after_txid {
        None => Ok(None),
        Some(s) if s.is_empty() => Ok(None),
        Some(s) => parse_hash32(&s)
            .map(Some)
            .map_err(|_| after_txid_not_found()),
    }
}

/// No cursor, or one in the store or the mempool. A failed lookup is an
/// error, not unknown: 422 would tell the client its cursor is gone.
#[doc(hidden)]
pub fn cursor_is_known(
    read: &JoinedRead<'_>,
    after: Option<[u8; 32]>,
) -> Result<bool, rbitcoin_query::QueryError> {
    match after {
        Some(id) => {
            Ok(txid_on_chain(read.query(), &id)? || read.pool_holds(&Txid::from_byte_array(id)))
        }
        None => Ok(true),
    }
}

#[derive(Deserialize)]
pub struct TxidsQuery {
    pub txids: Option<String>,
}

pub async fn get_txs_outspends(
    State(st): State<AppState>,
    AxumQuery(q): AxumQuery<TxidsQuery>,
) -> Response {
    let Some(raw) = q.txids.filter(|s| !s.is_empty()) else {
        return (StatusCode::BAD_REQUEST, "No txids specified").into_response();
    };
    let parts: Vec<&str> = raw.split(',').collect();
    if parts.len() > 50 {
        return (StatusCode::BAD_REQUEST, "Too many txids requested").into_response();
    }
    let ids: Vec<Option<[u8; 32]>> = parts.iter().map(|p| parse_hash32(p).ok()).collect();
    crate::internal::outspends_for_txid_opts(&st, ids).await
}

#[allow(clippy::result_large_err)] // public error enum
#[doc(hidden)]
pub fn decode_tx_hex_str(hex: &str) -> Result<bitcoin::Transaction, Response> {
    let hex = hex.trim().trim_matches('"');
    let raw = match rbitcoin_primitives::hex_decode(hex) {
        Ok(r) => r,
        Err(e) => {
            return Err((StatusCode::BAD_REQUEST, format!("invalid hex: {e}")).into_response());
        }
    };
    match deserialize(&raw) {
        Ok(t) => Ok(t),
        Err(e) => Err((StatusCode::BAD_REQUEST, format!("invalid tx: {e}")).into_response()),
    }
}

/// A refusal is 400 with electrs's body: `sendrawtransaction RPC error: `
/// and the code and message `sendrawtransaction` gives.
pub async fn admit_broadcast(st: AppState, tx: bitcoin::Transaction) -> Response {
    let Some(mp) = st.mempool.as_ref() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "mempool not available").into_response();
    };
    let txid = tx.compute_txid();
    let budget = st.query.api_read_budget();
    match rbitcoin_net::with_store_budget(
        budget,
        rbitcoin_query::ApiSurface::Esplora,
        mp.broadcast_client_async(tx),
    )
    .await
    {
        Ok(_) => plain_ok(block_hash_hex(&txid.to_byte_array())),
        Err(reject) => {
            let rpc_error = json!({ "code": reject.code, "message": reject.message });
            let body = format!("sendrawtransaction RPC error: {rpc_error}");
            (StatusCode::BAD_REQUEST, body).into_response()
        }
    }
}

pub async fn post_tx(State(st): State<AppState>, body: Bytes) -> Response {
    if st.mempool.is_none() {
        return (StatusCode::SERVICE_UNAVAILABLE, "mempool not available").into_response();
    }
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    let hex = std::str::from_utf8(&body).unwrap_or("");
    let tx = match decode_tx_hex_str(hex) {
        Ok(t) => t,
        Err(r) => return r,
    };
    admit_broadcast(st, tx).await
}

#[derive(Deserialize, Default)]
pub struct MaxFeeQuery {
    pub maxfeerate: Option<String>,
}

/// `maxfeerate` (BTC/kvB) → sat/kvB for `POST /txs/test`. mempool/electrs
/// parses it as a number and passes it to bitcoind `testmempoolaccept`, which
/// reads it at satoshi precision: `0.000015` is 1500 sat/kvB. A value bitcoind
/// refuses (more than 8 decimals, 1 BTC/kvB or more) is 400 with its RPC
/// error, as electrs relays it. Omitted is Core's default, `0` is unlimited.
#[allow(clippy::result_large_err)] // axum `Response`
#[doc(hidden)]
pub fn parse_maxfeerate_btc_kvb(q: MaxFeeQuery) -> Result<u64, Response> {
    maxfeerate_sat_kvb(q.maxfeerate, "testmempoolaccept")
}

/// `maxfeerate` (BTC/kvB) as the bitcoind RPC `rpc` reads it. Text that is
/// not a non-negative number is the route's own plain-text 400, as in
/// mempool/electrs; what bitcoind refuses is 400 `{rpc} RPC error: {…}`.
#[allow(clippy::result_large_err)] // axum `Response`
fn maxfeerate_sat_kvb(s: Option<String>, rpc: &str) -> Result<u64, Response> {
    let Some(s) = s.filter(|s| !s.is_empty()) else {
        return Ok(rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB);
    };
    let v: f64 = s
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid maxfeerate").into_response())?;
    if !v.is_finite() || v < 0.0 {
        return Err((StatusCode::BAD_REQUEST, "Invalid maxfeerate").into_response());
    }
    let params = rbitcoin_rpc::methods::RpcParams::positional(vec![Value::Null, json!(v)]);
    rbitcoin_rpc::methods::mempool::opt_maxfeerate_sat_kvb(&params, 1)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("{rpc} RPC error: {e}")).into_response())
}

/// mempool/electrs `MempoolAcceptResult`, as bitcoind `testmempoolaccept`
/// returns it. A package-wide failure carries Core's `package-error`.
fn test_accept_row_json(row: &rbitcoin_net::TestAcceptRow) -> Value {
    let txid = row.txid.to_string();
    let wtxid = row.wtxid.to_string();
    match &row.verdict {
        rbitcoin_net::TestAcceptVerdict::Allowed {
            fee_sat,
            modified_fee_sat,
            weight,
            ..
        } => {
            let vsize = rbitcoin_consensus::policy::vbytes_ceil(*weight);
            let sat_kvb =
                rbitcoin_consensus::policy::fee_rate_sat_per_kvb(*modified_fee_sat, *weight);
            json!({
                "txid": txid,
                "wtxid": wtxid,
                "allowed": true,
                "vsize": vsize,
                "fees": {
                    "base": *fee_sat as f64 / 100_000_000.0,
                    "effective-feerate": sat_kvb as f64 / 100_000_000.0,
                    "effective-includes": [wtxid],
                },
            })
        }
        rbitcoin_net::TestAcceptVerdict::Rejected { reason, .. } => json!({
            "txid": txid,
            "wtxid": wtxid,
            "allowed": false,
            "reject-reason": reason,
        }),
        rbitcoin_net::TestAcceptVerdict::PackageError(msg) => json!({
            "txid": txid,
            "wtxid": wtxid,
            "package-error": msg,
        }),
    }
}

pub async fn post_txs_test(
    State(st): State<AppState>,
    AxumQuery(q): AxumQuery<MaxFeeQuery>,
    body: Bytes,
) -> Response {
    let max_sat_kvb = match parse_maxfeerate_btc_kvb(q) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    let Some(mp) = st.mempool.as_ref() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "mempool not available").into_response();
    };
    {
        let hexes = match package_hexes(&body) {
            Ok(v) => v,
            Err(r) => return r,
        };
        if hexes.is_empty() {
            // mempool/electrs leaves this to bitcoind and relays its error.
            let max = rbitcoin_net::MempoolHub::max_package_count();
            return (
                StatusCode::BAD_REQUEST,
                format!(
                    r#"testmempoolaccept RPC error: {{"code":-8,"message":"Array must contain between 1 and {max} transactions."}}"#
                ),
            )
                .into_response();
        }
        let mut decoded = Vec::with_capacity(hexes.len());
        for (i, hex) in hexes.iter().enumerate() {
            match decode_tx_hex_str(hex) {
                Ok(tx) => decoded.push(tx),
                Err(_) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        format!("Invalid transaction hex for item {i}"),
                    )
                        .into_response();
                }
            }
        }
        let rows = rbitcoin_net::with_store_budget(
            st.query.api_read_budget(),
            rbitcoin_query::ApiSurface::Esplora,
            mp.test_accept_rows_async(decoded, max_sat_kvb),
        )
        .await;
        json_reply_here(rows.iter().map(test_accept_row_json).collect::<Vec<_>>())
    }
}

/// mempool/electrs's checks on a `POST /txs/test` or `POST /txs/package`
/// body before it calls bitcoind: a JSON array of at most 25 hex strings,
/// each of a plausible transaction length.
#[allow(clippy::result_large_err)] // axum `Response`
fn package_hexes(body: &Bytes) -> Result<Vec<String>, Response> {
    let hexes: Vec<String> = serde_json::from_slice(body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid json: {e}")).into_response())?;
    if hexes.len() > 25 {
        return Err((
            StatusCode::BAD_REQUEST,
            "Exceeded maximum of 25 transactions",
        )
            .into_response());
    }
    for (i, hex) in hexes.iter().enumerate() {
        if !(120..800_000).contains(&hex.len()) {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("Invalid transaction size for item {i}"),
            )
                .into_response());
        }
    }
    Ok(hexes)
}

#[derive(Deserialize, Default)]
pub struct PackageQuery {
    pub maxfeerate: Option<String>,
    pub maxburnamount: Option<String>,
}

/// `maxfeerate` (BTC/kvB) → sat/kvB for `POST /txs/package`. mempool/electrs
/// parses it as a number and passes it to bitcoind `submitpackage`, which reads
/// it at satoshi precision: `0.000015` is 1500 sat/kvB. A value bitcoind
/// refuses (more than 8 decimals, 1 BTC/kvB or more) is 400 with its RPC
/// error, as electrs relays it. Omitted is Core's default, `0` is unlimited.
#[doc(hidden)]
#[allow(clippy::result_large_err)] // axum `Response`
pub fn parse_package_maxfeerate(s: Option<String>) -> Result<u64, Response> {
    maxfeerate_sat_kvb(s, "submitpackage")
}

/// `maxburnamount` (BTC) → sat for `POST /txs/package`. mempool/electrs
/// parses it as a number and passes it to bitcoind `submitpackage`, which reads
/// it at satoshi precision: a fraction of a satoshi is 400 with its RPC error,
/// as electrs relays it. Omitted is 0.
#[doc(hidden)]
#[allow(clippy::result_large_err)] // axum `Response`
pub fn parse_maxburnamount_btc(s: Option<String>) -> Result<u64, Response> {
    let Some(s) = s.filter(|s| !s.is_empty()) else {
        return Ok(0);
    };
    let v: f64 = s
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid maxburnamount").into_response())?;
    if !(0.0..f64::INFINITY).contains(&v) {
        return Err((StatusCode::BAD_REQUEST, "Invalid maxburnamount").into_response());
    }
    let params =
        rbitcoin_rpc::methods::RpcParams::positional(vec![Value::Null, Value::Null, json!(v)]);
    rbitcoin_rpc::methods::mempool::opt_maxburn_sat(&params, 2).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("submitpackage RPC error: {e}"),
        )
            .into_response()
    })
}

/// `POST /txs/package`. mempool/electrs relays bitcoind `submitpackage`, so
/// this answers RPC `submitpackage`'s object with 200 once the package is
/// evaluated, a member that failed included. A request bitcoind refuses
/// before evaluation is 400 with its RPC error, as electrs relays it.
pub async fn post_tx_package(
    State(st): State<AppState>,
    AxumQuery(q): AxumQuery<PackageQuery>,
    body: Bytes,
) -> Response {
    let max_sat_kvb = match parse_package_maxfeerate(q.maxfeerate) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let max_burn = match parse_maxburnamount_btc(q.maxburnamount) {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    let Some(mp) = st.mempool.as_ref() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "mempool not available").into_response();
    };
    let hexes = match package_hexes(&body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    for (i, hex) in hexes.iter().enumerate() {
        if rbitcoin_primitives::hex_decode(hex).is_err() {
            return (
                StatusCode::BAD_REQUEST,
                format!("Invalid transaction hex for item {i}"),
            )
                .into_response();
        }
    }
    let hexes: Vec<Value> = hexes.into_iter().map(Value::String).collect();
    match rbitcoin_net::with_store_budget(
        st.query.api_read_budget(),
        rbitcoin_query::ApiSurface::Esplora,
        rbitcoin_rpc::methods::mempool::submitpackage_hex_async(
            mp,
            &hexes,
            max_sat_kvb,
            max_burn,
            false,
        ),
    )
    .await
    {
        Ok(v) => json_reply_here(v),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            format!("submitpackage RPC error: {e}"),
        )
            .into_response(),
    }
}
