//! mempool/electrs `/internal/*` bulk REST and `/mempool/txids/page`.

use crate::handlers::{confirmed_output_count, spawn_join, write_outspends};
#[cfg(unix)]
use crate::handlers::{outspend_json, resolve_address_sh, sh_info_reply};
use crate::server::{
    block_hash_hex, json_reply_here, parse_path_hash32, pin_or_reject, store_err,
    stored_tx_listing, AppState,
};
#[cfg(unix)]
use crate::server::{not_found, parse_hash32, parse_path_scripthash, AsOf};
#[cfg(unix)]
use crate::tx_json::{
    build_tx_json, build_tx_json_from_tx, build_tx_json_from_tx_with_status, tx_status_json,
};
use crate::tx_json::{pool_settle, Listing};
#[cfg(unix)]
use axum::body::Bytes;
use axum::extract::{Path, Query as AxumQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use bitcoin::hashes::Hash;
use bitcoin::Txid;
#[cfg(unix)]
use rbitcoin_net::{MempoolHub, MempoolTxSnapEntry};
use rbitcoin_query::ChainViewKind;
#[cfg(unix)]
use rbitcoin_store::StoreError;
use serde::Deserialize;
#[cfg(unix)]
use serde_json::Value;

#[doc(hidden)]
pub const DEFAULT_MAX_TXS: usize = 10_000;

#[derive(Deserialize)]
pub struct MaxTxs {
    pub max_txs: Option<usize>,
}

#[doc(hidden)]
pub fn cap_max_txs(q: &MaxTxs) -> usize {
    q.max_txs.unwrap_or(DEFAULT_MAX_TXS).min(DEFAULT_MAX_TXS)
}

#[doc(hidden)]
pub fn bad_request(msg: &'static str) -> Response {
    (StatusCode::BAD_REQUEST, msg).into_response()
}

#[cfg(unix)]
#[allow(clippy::result_large_err)] // axum Response
#[doc(hidden)]
pub fn parse_txid_array(body: &[u8]) -> Result<Vec<[u8; 32]>, Response> {
    let v: Value = serde_json::from_slice(body).map_err(|_| bad_request("invalid json"))?;
    let arr = v
        .as_array()
        .ok_or_else(|| bad_request("body must be a JSON array of txid hex"))?;
    let mut out = Vec::with_capacity(arr.len());
    for x in arr {
        let s = x
            .as_str()
            .ok_or_else(|| bad_request("txid must be a hex string"))?;
        let id = parse_hash32(s).map_err(|_| bad_request("unparseable txid"))?;
        out.push(id);
    }
    Ok(out)
}

#[cfg(unix)]
#[doc(hidden)]
pub fn cache_json_str(
    slot: &std::sync::OnceLock<Box<str>>,
    build: impl FnOnce() -> Result<String, ()>,
) -> Option<&str> {
    if let Some(s) = slot.get() {
        return Some(s.as_ref());
    }
    match build() {
        Ok(s) => {
            let _ = slot.set(s.into());
            slot.get().map(|b| b.as_ref())
        }
        Err(()) => None,
    }
}

#[cfg(unix)]
#[doc(hidden)]
pub fn join_cached_objects(parts: &[Option<&str>]) -> String {
    let mut body = String::from("[");
    let mut first = true;
    for p in parts {
        let Some(s) = p else {
            continue;
        };
        if !first {
            body.push(',');
        }
        first = false;
        body.push_str(s);
    }
    body.push(']');
    body
}

#[cfg(unix)]
#[doc(hidden)]
pub fn entry_json_str<'a>(
    st: &AppState,
    mp: &MempoolHub,
    e: &'a MempoolTxSnapEntry,
) -> Option<&'a str> {
    cache_json_str(&e.json, || {
        let v = build_tx_json_from_tx(
            &st.query,
            &e.tx,
            st.network,
            Some(e.fee_sat as i64),
            Some(mp),
        )
        .map_err(|_| ())?;
        serde_json::to_string(&v).map_err(|_| ())
    })
}

#[cfg(unix)]
#[doc(hidden)]
pub fn entry_json(st: &AppState, mp: &MempoolHub, e: &MempoolTxSnapEntry) -> Option<Value> {
    let raw = entry_json_str(st, mp, e)?;
    serde_json::from_str(raw).ok()
}

/// The row for `id`: the stored tx while it is confirmed, else the mempool's
/// copy, else none. A gone row is only none once the pool has settled, else
/// the batch is a 503 (see [`crate::tx_json::require_settled`]).
#[cfg(unix)]
#[doc(hidden)]
pub fn confirmed_or_mempool_tx(
    st: &AppState,
    id: &[u8; 32],
) -> Result<Option<Value>, rbitcoin_query::QueryError> {
    let settle0 = pool_settle(st.mempool.as_deref());
    if let Some(fk) = st.query.tx_fk_by_txid(id)? {
        match stored_tx_listing(st, fk, id, settle0)? {
            // A confirmed row that cannot be built is a store error, not a
            // tx the batch leaves out.
            Listing::Confirmed => return build_tx_json(&st.query, fk, st.network, None).map(Some),
            Listing::Mempool => {}
            Listing::Gone => return Ok(None),
        }
    }
    Ok(mempool_tx_json(st, id))
}

#[cfg(unix)]
#[doc(hidden)]
pub fn mempool_tx_json(st: &AppState, id: &[u8; 32]) -> Option<Value> {
    let mp = st.mempool.as_ref()?;
    let tid = Txid::from_byte_array(*id);
    if let Some(e) = mp.mempool_tx_snapshot().get(&tid) {
        return entry_json(st, mp, e);
    }
    let tx = mp.get_tx(&tid)?;
    let fee = mp.get_live_meta(&tid).map(|(f, _)| f as i64);
    build_tx_json_from_tx(&st.query, &tx, st.network, fee, Some(mp)).ok()
}

#[cfg(unix)]
async fn post_tx_batch(
    st: AppState,
    body: Bytes,
    lookup: fn(&AppState, &[u8; 32]) -> Result<Option<Value>, rbitcoin_query::QueryError>,
) -> Response {
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    spawn_join(move || {
        let ids = match parse_txid_array(&body) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let mut out = Vec::new();
        for id in ids {
            match lookup(&st, &id) {
                Ok(Some(v)) => out.push(v),
                Ok(None) => {}
                Err(e) => return store_err(e),
            }
        }
        json_reply_here(out)
    })
    .await
}

#[cfg(unix)]
pub async fn post_internal_txs(State(st): State<AppState>, body: Bytes) -> Response {
    post_tx_batch(st, body, confirmed_or_mempool_tx).await
}

#[cfg(unix)]
pub async fn post_internal_mempool_txs(State(st): State<AppState>, body: Bytes) -> Response {
    post_tx_batch(st, body, |st, id| Ok(mempool_tx_json(st, id))).await
}

#[cfg(unix)]
#[doc(hidden)]
pub fn mempool_tx_page(st: &AppState, last: Option<&Txid>, max: usize) -> Response {
    let Some(mp) = st.mempool.as_ref() else {
        return json_reply_here(Value::Array(Vec::new()));
    };
    let snap = mp.mempool_tx_snapshot();
    let parts: Vec<Option<&str>> = snap
        .page(last, max)
        .iter()
        .map(|e| entry_json_str(st, mp, e))
        .collect();
    let body = join_cached_objects(&parts);
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

#[cfg(unix)]
pub async fn get_internal_mempool_txs(
    State(st): State<AppState>,
    AxumQuery(q): AxumQuery<MaxTxs>,
) -> Response {
    let max = cap_max_txs(&q);
    spawn_join(move || mempool_tx_page(&st, None, max)).await
}

#[cfg(unix)]
pub async fn get_internal_mempool_txs_all(State(st): State<AppState>) -> Response {
    spawn_join(move || mempool_tx_page(&st, None, usize::MAX)).await
}

#[cfg(unix)]
pub async fn get_internal_mempool_txs_cursor(
    State(st): State<AppState>,
    Path(last): Path<String>,
    AxumQuery(q): AxumQuery<MaxTxs>,
) -> Response {
    let Ok(id) = parse_path_hash32(&last) else {
        return bad_request("unparseable txid");
    };
    let last = Txid::from_byte_array(id);
    let max = cap_max_txs(&q);
    spawn_join(move || mempool_tx_page(&st, Some(&last), max)).await
}

#[doc(hidden)]
pub fn mempool_txid_page(st: &AppState, last: Option<&Txid>, max: usize) -> Vec<String> {
    let Some(mp) = st.mempool.as_ref() else {
        return Vec::new();
    };
    mp.mempool_tx_snapshot()
        .page(last, max)
        .iter()
        .map(|e| block_hash_hex(&e.txid.to_byte_array()))
        .collect()
}

pub async fn get_mempool_txids_page(
    State(st): State<AppState>,
    AxumQuery(q): AxumQuery<MaxTxs>,
) -> Response {
    let max = cap_max_txs(&q);
    spawn_join(move || json_reply_here(mempool_txid_page(&st, None, max))).await
}

pub async fn get_mempool_txids_page_cursor(
    State(st): State<AppState>,
    Path(last): Path<String>,
    AxumQuery(q): AxumQuery<MaxTxs>,
) -> Response {
    let Ok(id) = parse_path_hash32(&last) else {
        return bad_request("unparseable txid");
    };
    let last = Txid::from_byte_array(id);
    let max = cap_max_txs(&q);
    spawn_join(move || json_reply_here(mempool_txid_page(&st, Some(&last), max))).await
}

#[cfg(unix)]
pub async fn get_internal_block_txs(
    State(st): State<AppState>,
    Path(hash_hex): Path<String>,
) -> Response {
    spawn_join(move || {
        let Ok(hash) = parse_path_hash32(&hash_hex) else {
            return not_found();
        };
        let Some((header_fk, rec)) = (match st.query.get_header_by_hash(&hash) {
            Ok(v) => v,
            Err(e) => return store_err(e),
        }) else {
            return not_found();
        };
        let fks = match st.query.header_tx_fks(header_fk, Some(&hash)) {
            Ok(Some(fks)) => fks,
            Ok(None) => return not_found(),
            Err(e) => return store_err(e),
        };
        let block = match st
            .query
            .reconstruct_archived_block_from_parts(rec, fks.clone())
        {
            Ok(b) => b,
            Err(e) => return store_err(e),
        };
        if block.txdata.len() != fks.len() {
            return store_err(StoreError::Corrupt(
                "invariant: reconstruct tx count != header_txs",
            ));
        }
        let mut out = Vec::with_capacity(fks.len());
        for (fk, tx) in fks.into_iter().zip(block.txdata.iter()) {
            let status = match tx_status_json(&st.query, fk) {
                Ok(s) => s,
                Err(e) => return store_err(e),
            };
            match build_tx_json_from_tx_with_status(&st.query, tx, st.network, status, None, None) {
                Ok(v) => out.push(v),
                Err(e) => return store_err(e),
            }
        }
        json_reply_here(out)
    })
    .await
}

/// `GET /address/:a` totals without `--max-sh-creates`, for the socket's
/// trusted caller: an explorer seeding its own running totals for a large
/// script once, pinned with `?asof=`. `--heavy-sh-creates` still takes turns.
/// No join client: the lifted join never lands in a slot a public route
/// could reuse.
#[cfg(unix)]
pub async fn get_internal_address(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    AsOf(asof): AsOf,
) -> Response {
    let Ok(sh) = resolve_address_sh(&addr_s, st.network) else {
        return not_found();
    };
    spawn_join(move || {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        sh_info_reply(&st, &sh, Some(&addr_s), None, asof, None)
    })
    .await
}

/// `GET /scripthash/:h` totals without `--max-sh-creates`. See
/// [`get_internal_address`].
#[cfg(unix)]
pub async fn get_internal_scripthash(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    AsOf(asof): AsOf,
) -> Response {
    let Ok(sh) = parse_path_scripthash(&sh_hex) else {
        return not_found();
    };
    spawn_join(move || {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        sh_info_reply(&st, &sh, None, Some(&sh_hex), asof, None)
    })
    .await
}

/// `GET /internal/address/:a/history`. See [`get_internal_scripthash_history`].
#[cfg(unix)]
pub async fn get_internal_address_history(
    State(st): State<AppState>,
    Path(addr_s): Path<String>,
    AsOf(asof): AsOf,
) -> Response {
    let Ok(sh) = resolve_address_sh(&addr_s, st.network) else {
        return not_found();
    };
    sh_history_stream(st, sh, asof).await
}

/// `GET /internal/scripthash/:h/history`: every confirmed transaction of the
/// script as of the pinned view, as Electrum `get_history` rows
/// (`[{"tx_hash","height"}, ...]`, height then txid bytes). No
/// `--max-sh-creates`: the socket's caller is trusted. The body is written
/// one create wave at a time. A failure after the headers aborts the body
/// without its closing chunk or `]`, so a short list never reads as whole.
#[cfg(unix)]
pub async fn get_internal_scripthash_history(
    State(st): State<AppState>,
    Path(sh_hex): Path<String>,
    AsOf(asof): AsOf,
) -> Response {
    let Ok(sh) = parse_path_scripthash(&sh_hex) else {
        return not_found();
    };
    sh_history_stream(st, sh, asof).await
}

/// The pinned view a history starts from, or the reply that ends the request.
#[cfg(unix)]
enum HistoryStart {
    Pinned(rbitcoin_query::ChainView),
    Reply(Response),
}

/// Pin the view, then answer 200 and write the rows from a task that waits
/// for the body's first poll. The create scan is the walk's first step, so it
/// runs after the response has left the middleware and the request timeout,
/// and it never competes with them for the store-read budget.
#[cfg(unix)]
async fn sh_history_stream(st: AppState, sh: [u8; 32], asof: Option<[u8; 32]>) -> Response {
    let q = std::sync::Arc::clone(&st.query);
    let stall = st.send_stall;
    let started =
        crate::handlers::store_blocking(move |_| match crate::handlers::sh_pin(&st, asof) {
            Ok(Some(view)) => HistoryStart::Pinned(view),
            Ok(None) => HistoryStart::Reply(json_reply_here(Vec::<Value>::new())),
            Err(resp) => HistoryStart::Reply(resp),
        })
        .await;
    let view = match started {
        Ok(HistoryStart::Pinned(view)) => view,
        Ok(HistoryStart::Reply(resp)) => return resp,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    let walk = rbitcoin_query::scripthash::ShHistoryWalk::new(
        &sh,
        &view,
        rbitcoin_query::scripthash::SH_JOIN_WAVE,
    );
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let (start, started) = tokio::sync::oneshot::channel();
    rbitcoin_net::spawn_with_store_budget(write_history(q, walk, tx, stall, started));
    let mut resp = (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        axum::body::Body::new(ChunkBody::new(rx, start)),
    )
        .into_response();
    resp.extensions_mut().insert(view);
    resp
}

/// Once `start` fires, walk one wave per store permit and send its rows. A
/// body dropped before its first poll drops `start`, and nothing is read.
/// The permit and the heavy turn are never held while the channel is full.
/// A reader that leaves a chunk unread for `stall` ends the walk, and its
/// body fails.
#[cfg(unix)]
#[doc(hidden)]
pub async fn write_history(
    q: std::sync::Arc<rbitcoin_query::Query>,
    mut walk: rbitcoin_query::scripthash::ShHistoryWalk,
    tx: tokio::sync::mpsc::Sender<Result<HistoryChunk, std::io::Error>>,
    stall: std::time::Duration,
    start: tokio::sync::oneshot::Receiver<()>,
) {
    if start.await.is_err() {
        return;
    }
    let send = |item| {
        let tx = tx.clone();
        async move { matches!(tokio::time::timeout(stall, tx.send(item)).await, Ok(Ok(()))) }
    };
    let mut open = Some(b'[');
    loop {
        let q = std::sync::Arc::clone(&q);
        // `next_rows` refuses a taken turn before it moves the walk, so the
        // rerun takes the walk back from the refused step.
        let mut first = Some(walk);
        let step = crate::handlers::store_blocking(move |refused| {
            let mut walk = match refused {
                Some((walk, _)) => walk,
                None => first.take().expect("first run takes the walk"),
            };
            let rows = walk.next_rows(&q);
            (walk, rows)
        })
        .await;
        let (next, rows) = match step {
            Ok(step) => step,
            Err(e) => {
                send(Err(std::io::Error::other(e.to_string()))).await;
                return;
            }
        };
        walk = next;
        let rows = match rows {
            Ok(Some(rows)) => rows,
            Ok(None) => {
                let end: &'static [u8] = if open.is_some() { b"[]" } else { b"]" };
                send(Ok(HistoryChunk::Last(Bytes::from_static(end)))).await;
                return;
            }
            Err(e) => {
                send(Err(std::io::Error::other(e.to_string()))).await;
                return;
            }
        };
        if rows.is_empty() {
            continue;
        }
        let mut out = Vec::with_capacity(rows.len().saturating_mul(96));
        for row in rows {
            out.push(open.take().unwrap_or(b','));
            out.extend_from_slice(
                format!(
                    "{{\"tx_hash\":\"{}\",\"height\":{}}}",
                    block_hash_hex(&row.txid),
                    row.height
                )
                .as_bytes(),
            );
        }
        if !send(Ok(HistoryChunk::Rows(Bytes::from(out)))).await {
            return;
        }
    }
}

/// One frame of a history body: rows, or the closing `]`.
#[cfg(unix)]
#[doc(hidden)]
pub enum HistoryChunk {
    Rows(Bytes),
    Last(Bytes),
}

/// A response body fed by [`write_history`]. Its first poll fires `start`.
/// An `Err` frame, or a channel that closes before [`HistoryChunk::Last`],
/// fails it, so a body cut short never ends with its final chunk.
#[cfg(unix)]
#[doc(hidden)]
pub struct ChunkBody {
    rx: tokio::sync::mpsc::Receiver<Result<HistoryChunk, std::io::Error>>,
    start: Option<tokio::sync::oneshot::Sender<()>>,
    ended: bool,
}

#[cfg(unix)]
impl ChunkBody {
    pub fn new(
        rx: tokio::sync::mpsc::Receiver<Result<HistoryChunk, std::io::Error>>,
        start: tokio::sync::oneshot::Sender<()>,
    ) -> Self {
        Self {
            rx,
            start: Some(start),
            ended: false,
        }
    }
}

#[cfg(unix)]
impl http_body::Body for ChunkBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        if self.ended {
            return std::task::Poll::Ready(None);
        }
        if let Some(start) = self.start.take() {
            let _ = start.send(());
        }
        let frame = match std::task::ready!(self.rx.poll_recv(cx)) {
            Some(Ok(HistoryChunk::Rows(rows))) => Ok(rows),
            Some(Ok(HistoryChunk::Last(end))) => {
                self.ended = true;
                Ok(end)
            }
            Some(Err(e)) => Err(e),
            None => Err(std::io::Error::other("history ended before its last row")),
        };
        std::task::Poll::Ready(Some(frame.map(http_body::Frame::data)))
    }
}

/// Most txids one `POST /internal/txs/outspends/by-txid` may name.
pub const MAX_OUTSPENDS_TXIDS: usize = 1_000;

/// Most outspend slots one bulk outspends request may produce, summed over
/// every txid (repeats included). Over it the request is a 400.
pub const MAX_OUTSPENDS_ENTRIES: u64 = 250_000;

#[allow(clippy::result_large_err)] // public error enum
fn plan_outspends_for_txid_opts(
    st: &AppState,
    ids: &[Option<[u8; 32]>],
    settle0: u64,
) -> Result<(Vec<u32>, u64), Response> {
    let mp = st.mempool.as_deref();
    let mut nouts = Vec::with_capacity(ids.len());
    let mut total = 0u64;
    for id in ids {
        let nout = match id {
            None => 0,
            // A stored row that is neither confirmed nor in the mempool is
            // gone, like an unknown txid, once the pool has settled.
            Some(id) => match st.query.tx_fk_by_txid(id) {
                Ok(Some(fk)) => match stored_tx_listing(st, fk, id, settle0) {
                    Ok(Listing::Gone) => 0,
                    Ok(_) => confirmed_output_count(&st.query, fk).map_err(store_err)?,
                    Err(e) => return Err(store_err(e)),
                },
                Ok(None) => mp
                    .and_then(|mp| mp.get_tx(&Txid::from_byte_array(*id)))
                    .map_or(0, |tx| tx.output.len() as u32),
                // A failed lookup is not an unknown txid: `[]` would say
                // nothing spends its outputs.
                Err(e) => return Err(store_err(e)),
            },
        };
        total += u64::from(nout);
        if total > MAX_OUTSPENDS_ENTRIES {
            return Err(bad_request("Too many outputs requested"));
        }
        nouts.push(nout);
    }
    Ok((nouts, total))
}

fn build_outspends_for_txid_opts_attempt(
    st: &AppState,
    ids: &[Option<[u8; 32]>],
    reserved: usize,
    at_cap: bool,
    grant: Option<tokio::sync::OwnedSemaphorePermit>,
) -> crate::handlers::OutspendsAttempt {
    let Some(settle0) =
        crate::handlers::settle_for_outspends_attempt(st.mempool.as_deref(), None, grant.is_some())
    else {
        drop(grant);
        return crate::handlers::OutspendsAttempt::NeedSettle;
    };
    let (nouts, total) = match plan_outspends_for_txid_opts(st, ids, settle0) {
        Ok(p) => p,
        Err(r) => return crate::handlers::OutspendsAttempt::Reply(r),
    };
    let needed = crate::handlers::outspends_initial_bytes(total, ids.len());
    if needed > reserved && !at_cap {
        return crate::handlers::OutspendsAttempt::NeedBytes(needed);
    }
    crate::handlers::with_outspends_turn(grant, || {
        let _turn = match crate::handlers::outspends_heavy_turn(&st.query, total) {
            Ok(t) => t,
            Err(e) => return crate::handlers::OutspendsAttempt::Reply(store_err(e)),
        };
        let view = match pin_or_reject(&st.query, ChainViewKind::Tip, None) {
            Ok(v) => v,
            Err(r) => return crate::handlers::OutspendsAttempt::Reply(r),
        };
        let mp = st.mempool.as_deref();
        let mut body = vec![b'['];
        for (i, (id, &nout)) in ids.iter().zip(&nouts).enumerate() {
            if i > 0 {
                body.push(b',');
            }
            // An unparseable id has `nout == 0`, so it writes `[]`.
            let id = id.as_ref().unwrap_or(&[0; 32]);
            if let Err(e) =
                write_outspends(&mut body, &st.query, mp, id, nout, view.as_ref(), settle0)
            {
                return crate::handlers::OutspendsAttempt::Reply(store_err(e));
            }
        }
        body.push(b']');
        body.shrink_to_fit();
        crate::handlers::OutspendsAttempt::Done(body, view)
    })
}

/// One slot array per id, encoded slot by slot into the body. Output counts
/// are summed first, and the request is refused as soon as the sum passes
/// [`MAX_OUTSPENDS_ENTRIES`], before any slot is built. The plan is re-run
/// inside the build closure on every attempt so `settle0`, listings, and
/// output counts stay fresh across budget and heavy-turn waits, and if the
/// re-plan grows past the reserved upper bound the permit is resized before
/// building.
pub async fn outspends_for_txid_opts(st: &AppState, ids: Vec<Option<[u8; 32]>>) -> Response {
    let st_plan = st.clone();
    let ids_plan = ids.clone();
    let Ok(plan) = crate::handlers::store_blocking(move |_| {
        let settle0 = pool_settle(st_plan.mempool.as_deref());
        plan_outspends_for_txid_opts(&st_plan, &ids_plan, settle0)
    })
    .await
    else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "outspends join failed").into_response();
    };
    let (_nouts, total) = match plan {
        Ok(p) => p,
        Err(r) => return r,
    };
    let initial = crate::handlers::outspends_initial_bytes(total, ids.len());
    let st_build = st.clone();
    crate::handlers::run_budgeted_outspends(st, initial, move |reserved, at_cap, grant| {
        build_outspends_for_txid_opts_attempt(&st_build, &ids, reserved, at_cap, grant)
    })
    .await
}

#[cfg(unix)]
pub async fn outspends_for_txids(st: &AppState, ids: Vec<[u8; 32]>) -> Response {
    outspends_for_txid_opts(st, ids.into_iter().map(Some).collect()).await
}

#[cfg(unix)]
pub async fn post_outspends_by_txid(State(st): State<AppState>, body: Bytes) -> Response {
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    let Ok(parsed) = crate::handlers::store_blocking(move |_| {
        let ids = parse_txid_array(&body)?;
        if ids.len() > MAX_OUTSPENDS_TXIDS {
            return Err(bad_request("Too many txids requested"));
        }
        Ok(ids)
    })
    .await
    else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "outspends join failed").into_response();
    };
    let ids = match parsed {
        Ok(v) => v,
        Err(r) => return r,
    };
    outspends_for_txids(&st, ids).await
}

#[cfg(unix)]
type OutpointEntry = Option<([u8; 32], u32)>;

#[cfg(unix)]
#[allow(clippy::result_large_err)] // public error enum
fn parse_outpoint_array(body: &[u8]) -> Result<Vec<OutpointEntry>, Response> {
    let v: Value = serde_json::from_slice(body).map_err(|_| bad_request("invalid json"))?;
    let Some(arr) = v.as_array() else {
        return Err(bad_request("body must be a JSON array of txid:vout"));
    };
    if arr.len() as u64 > MAX_OUTSPENDS_ENTRIES {
        return Err(bad_request("Too many outputs requested"));
    }
    let out = arr
        .iter()
        .map(|x| {
            let s = x.as_str()?;
            let (tid_s, vout_s) = s.rsplit_once(':')?;
            let txid = parse_hash32(tid_s).ok()?;
            let vout = vout_s.parse::<u32>().ok()?;
            Some((txid, vout))
        })
        .collect();
    Ok(out)
}

#[cfg(unix)]
fn build_outspends_by_outpoint_attempt(
    st: &AppState,
    entries: &[OutpointEntry],
    grant: Option<tokio::sync::OwnedSemaphorePermit>,
) -> crate::handlers::OutspendsAttempt {
    let mp = st.mempool.as_deref();
    // On a retry with a granted turn, never block in `SettleGate::wait_even`
    // while holding `heavy_sh_join`; odd generation drops the grant and waits
    // via `NeedSettle` with neither permit held.
    let Some(settle0) = crate::handlers::settle_for_outspends_attempt(mp, None, grant.is_some())
    else {
        drop(grant);
        return crate::handlers::OutspendsAttempt::NeedSettle;
    };
    crate::handlers::with_outspends_turn(grant, || {
        let _turn = match crate::handlers::outspends_heavy_turn(&st.query, entries.len() as u64) {
            Ok(t) => t,
            Err(e) => return crate::handlers::OutspendsAttempt::Reply(store_err(e)),
        };
        let view = match pin_or_reject(&st.query, ChainViewKind::Tip, None) {
            Ok(v) => v,
            Err(r) => return crate::handlers::OutspendsAttempt::Reply(r),
        };
        #[cfg(all(unix, debug_assertions, feature = "testutil"))]
        outspends_pinned(&st.query);
        let mut body = vec![b'['];
        for (i, entry) in entries.iter().enumerate() {
            if i > 0 {
                body.push(b',');
            }
            let Some((txid, vout)) = entry else {
                body.extend_from_slice(br#"{"spent":false}"#);
                continue;
            };
            let slot = match outspend_json(&st.query, mp, txid, *vout, view.as_ref(), settle0) {
                Ok(s) => s,
                Err(e) => return crate::handlers::OutspendsAttempt::Reply(store_err(e)),
            };
            if serde_json::to_writer(&mut body, &slot).is_err() {
                return crate::handlers::OutspendsAttempt::Reply(
                    (StatusCode::INTERNAL_SERVER_ERROR, "json encode failed").into_response(),
                );
            }
        }
        body.push(b']');
        body.shrink_to_fit();
        crate::handlers::OutspendsAttempt::Done(body, view)
    })
}

#[cfg(unix)]
pub async fn post_outspends_by_outpoint(State(st): State<AppState>, body: Bytes) -> Response {
    if body.len() > st.max_body {
        return (StatusCode::PAYLOAD_TOO_LARGE, "body too large").into_response();
    }
    let Ok(parsed) = crate::handlers::store_blocking(move |_| parse_outpoint_array(&body)).await
    else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "outspends join failed").into_response();
    };
    let entries = match parsed {
        Ok(v) => v,
        Err(r) => return r,
    };
    let valid = entries.iter().filter(|e| e.is_some()).count() as u64;
    let invalid = entries.len() as u64 - valid;
    let initial = crate::handlers::outspends_initial_bytes(valid, 1)
        .saturating_add(usize::try_from(invalid.saturating_mul(16)).unwrap_or(usize::MAX));
    let st_build = st.clone();
    crate::handlers::run_budgeted_outspends(&st, initial, move |_reserved, _at_cap, grant| {
        build_outspends_by_outpoint_attempt(&st_build, &entries, grant)
    })
    .await
}

#[cfg(all(unix, debug_assertions, feature = "testutil"))]
static OUTSPENDS_PIN_HOOKS: crate::server::QueryHookSlot = crate::server::QueryHookSlot::new();

/// Run `hook` once, after the next by-outpoint outspends request on this
/// store has pinned its view and before it reads a slot. Debug builds only.
#[cfg(all(unix, debug_assertions, feature = "testutil"))]
#[doc(hidden)]
pub fn set_outspends_pin_hook_for_test(
    query: &rbitcoin_query::Query,
    hook: Box<dyn FnOnce() + Send>,
) -> crate::server::QueryHookGuard {
    OUTSPENDS_PIN_HOOKS.arm(query, hook)
}

#[cfg(all(unix, debug_assertions, feature = "testutil"))]
fn outspends_pinned(query: &rbitcoin_query::Query) {
    OUTSPENDS_PIN_HOOKS.fire(query);
}
