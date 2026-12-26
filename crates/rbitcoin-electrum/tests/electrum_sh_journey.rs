use crate::Admit;
use bitcoin::hashes::Hash;
use bitcoin::script::ScriptBuf;
use bitcoin::{Amount, OutPoint, Transaction, TxIn, TxOut};
use rbitcoin_consensus::testutil::{
    op_true_out, op_true_script, regtest_genesis, tx_in_rbf, tx_out, tx_v2,
};
use rbitcoin_consensus::{ChainParams, Milestone};
use rbitcoin_electrum::server::*;
use rbitcoin_net::MempoolHub;
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::TxApply;
use rbitcoin_query::{accept_and_connect_block, Query};
use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

#[cfg(debug_assertions)]
use crate::server::electrum_tcp_batch;
use crate::server::{electrum_tcp_call, electrum_tcp_client, electrum_tcp_rpc};

fn local_cfg(params: &ChainParams) -> ElectrumConfig {
    ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), params)
}

fn open_relay_hub(dir: &rbitcoin_query::testutil::TempDir, q: &Arc<Query>) -> Arc<MempoolHub> {
    let hub = MempoolHub::open(dir.join("mempool"), Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    hub
}

fn tmp_store() -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled("electrum-sh")
}

#[doc(hidden)]
pub fn op_true_apply(tag: u8) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0] = tag;
    txid[31] = 0xcb;
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![tag],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    }
}

#[doc(hidden)]
pub fn connect_op_true(q: &Query, height: u32, prev: Fk, parent: [u8; 32]) -> [u8; 32] {
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&height.to_le_bytes());
    merkle[5] = 0xec;
    let hash =
        rbitcoin_store::block_header_hash(1, &parent, &merkle, height + 1, 0x207fffff, height);
    let hdr = HeaderRecord {
        prev_fk: prev,
        version: 1,
        timestamp: height + 1,
        bits: 0x207fffff,
        nonce: height,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    q.connect_block(Height(height), &hdr, &[op_true_apply(height as u8)])
        .unwrap();
    hash
}

#[doc(hidden)]
pub fn class_a_op_true(q: &Query, height: u32, prev: Fk, parent: [u8; 32]) -> [u8; 32] {
    let merkle = [0x11; 32];
    let hash =
        rbitcoin_store::block_header_hash(1, &parent, &merkle, height + 1, 0x207fffff, height);
    let hdr = HeaderRecord {
        prev_fk: prev,
        version: 1,
        timestamp: height + 1,
        bits: 0x207fffff,
        nonce: height,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    q.commit_class_a_only(&hdr, &[op_true_apply(height as u8)])
        .unwrap();
    q.confirm_block(Height(height), &hash).unwrap();
    hash
}

fn mempool_stats(
    q: &Query,
    hub: &rbitcoin_net::MempoolHub,
    sh: &[u8; 32],
) -> rbitcoin_electrum::MempoolShStats {
    rbitcoin_net::joined_read(q, Some(hub), |read| {
        rbitcoin_electrum::scripthash_mempool_stats_slot(read, sh, &mut None)
    })
    .unwrap()
    .unwrap()
}

#[doc(hidden)]
pub fn view_hash(q: &Query) -> ([u8; 32], Height) {
    let params = ChainParams::regtest();
    let cfg = local_cfg(&params);
    let sh = electrum_scripthash_hex(&[0x51]);
    let (out, view) = dispatch_stamped(
        "blockchain.scripthash.get_balance",
        &json!([sh]),
        q,
        &cfg,
        &params,
        None,
        &mut ElectrumConn::new(),
    );
    assert!(out.is_ok(), "{out:?}");
    let v = view.unwrap();
    (v.hash, v.height)
}

#[doc(hidden)]
pub fn stamp_follows_pending(q: &Query, height: u32, prev: Fk, parent: [u8; 32]) {
    let indexed = q.sh_indexed_through_height();
    let hash = class_a_op_true(q, height, prev, parent);
    assert_eq!(q.tip_height(), Some(Height(height)));
    assert_eq!(q.sh_indexed_through_height(), indexed);
    let (pending_hash, pending_h) = view_hash(q);
    assert_eq!(pending_hash, hash);
    assert_eq!(pending_h, Height(height));
    q.apply_sh_pending().unwrap();
    let (durable_hash, durable_h) = view_hash(q);
    assert_eq!(durable_hash, hash);
    assert_eq!(durable_h, Height(height));
}

#[doc(hidden)]
pub fn casa_cap_then_balance_history_unspent(q: &Query) {
    let params = ChainParams::regtest();
    let cfg = local_cfg(&params);
    let sh = electrum_scripthash_hex(&[0x51]);
    q.set_max_sh_creates(2);
    let mut capped = ElectrumConn::new();
    let err = dispatch_with_join(
        "blockchain.scripthash.get_balance",
        &json!([sh]),
        q,
        &cfg,
        &params,
        None,
        &mut capped,
    )
    .unwrap_err();
    assert!(
        err.contains("scripthash join exceeds --max-sh-creates"),
        "{err}"
    );
    let ping = dispatch_with_join(
        "server.ping",
        &json!([]),
        q,
        &cfg,
        &params,
        None,
        &mut capped,
    )
    .unwrap();
    assert!(ping.is_null(), "{ping}");
    q.set_max_sh_creates(0);

    let mut conn = ElectrumConn::new();

    let bal = dispatch_with_join(
        "blockchain.scripthash.get_balance",
        &json!([sh]),
        q,
        &cfg,
        &params,
        None,
        &mut conn,
    )
    .unwrap();
    assert!(bal["confirmed"].as_i64().unwrap() > 0, "{bal}");

    let hist = dispatch_with_join(
        "blockchain.scripthash.get_history",
        &json!([sh]),
        q,
        &cfg,
        &params,
        None,
        &mut conn,
    )
    .unwrap();
    assert!(!hist.as_array().unwrap().is_empty());

    let unspent = dispatch_with_join(
        "blockchain.scripthash.listunspent",
        &json!([sh]),
        q,
        &cfg,
        &params,
        None,
        &mut conn,
    )
    .unwrap();
    assert!(!unspent.as_array().unwrap().is_empty());
}

#[cfg(debug_assertions)]
async fn wait_for_heavy_refusals(q: &Query, target: u64) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while q
            .heavy_turn_refusals
            .load(std::sync::atomic::Ordering::SeqCst)
            < target
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("heavy requests wait on held turn");
}

/// Unpaged joins above `--heavy-sh-creates` refuse while the heavy turn is
/// held and wait on their task without blocking lighter joins. A join at
/// exactly `--heavy-sh-creates` stays light and proceeds while the turn is
/// held.
#[cfg(debug_assertions)]
pub async fn heavy_joins_take_turns(q: Arc<Query>) {
    let params = ChainParams::regtest();
    let mut cfg = local_cfg(&params);
    cfg.batch_window = 4;
    let (tip_tx, _) = broadcast::channel(4);
    let handle = run_electrum(cfg, Arc::clone(&q), params, tip_tx, None)
        .await
        .expect("listen");
    let heavy = electrum_scripthash_hex(&[0x51]);
    let balance = |id: u32, sh: &str| json!({"jsonrpc":"2.0","id":id,"method":"blockchain.scripthash.get_balance","params":[sh]});
    q.set_heavy_sh_creates(1);
    q.set_max_sh_creates(2);
    let mut refused = TcpStream::connect(handle.local_addr).await.unwrap();
    let err = electrum_tcp_rpc(
        &mut refused,
        1,
        "blockchain.scripthash.get_balance",
        json!([heavy]),
    )
    .await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("--max-sh-creates"),
        "{err}"
    );
    q.set_max_sh_creates(0);
    let refused_before = q
        .heavy_turn_refusals
        .load(std::sync::atomic::Ordering::SeqCst);
    let held = std::sync::Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");

    let mut a = TcpStream::connect(handle.local_addr).await.unwrap();
    let mut b = TcpStream::connect(handle.local_addr).await.unwrap();
    let one = |sh: &str| {
        let mut line = serde_json::to_string(&balance(1, sh)).unwrap();
        line.push('\n');
        line
    };
    use tokio::io::AsyncWriteExt;
    a.write_all(one(&heavy).as_bytes()).await.unwrap();
    b.write_all(one(&heavy).as_bytes()).await.unwrap();
    // Both heavy requests must refuse and wait while the turn is held.
    wait_for_heavy_refusals(&q, refused_before + 2).await;
    // Light joins are unaffected while the heavy turn is held.
    let light_a = format!("{:064x}", 0x11);
    let light_b = format!("{:064x}", 0x22);
    let mut l = TcpStream::connect(handle.local_addr).await.unwrap();
    let light_batch = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        electrum_tcp_batch(&mut l, &[balance(3, &light_a), balance(4, &light_b)]),
    )
    .await
    .expect("light joins proceed while heavy turn is held");
    assert_eq!(light_batch.as_array().expect("array").len(), 2);
    drop(held);

    let mut answers = Vec::new();
    for s in [&mut a, &mut b] {
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).await.unwrap();
        answers.push(serde_json::from_str::<Value>(&line).unwrap());
    }
    assert_eq!(answers[0]["result"], answers[1]["result"], "{answers:?}");
    assert!(answers[0]["result"]["confirmed"].as_u64().unwrap() > 0);

    let mut c = TcpStream::connect(handle.local_addr).await.unwrap();
    let batch = electrum_tcp_batch(
        &mut c,
        &[
            balance(1, &heavy),
            balance(2, &heavy),
            balance(3, &light_a),
            balance(4, &light_b),
        ],
    )
    .await;
    let slots = batch.as_array().expect("array");
    assert_eq!(slots.len(), 4, "{batch}");
    assert_eq!(slots[0]["result"], answers[0]["result"], "{batch}");
    assert_eq!(slots[1]["result"], answers[0]["result"], "{batch}");

    assert_eq_heavy_cap_is_light(&q, handle.local_addr, &heavy).await;
    q.set_heavy_sh_creates(rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);
    handle.shutdown().await;
}

#[cfg(debug_assertions)]
async fn assert_eq_heavy_cap_is_light(q: &Query, addr: std::net::SocketAddr, heavy: &str) {
    let creates = q
        .scripthash_create_count(&rbitcoin_primitives::parse_display_hash32(heavy).unwrap())
        .unwrap();
    q.set_heavy_sh_creates(creates);
    let refused_at_eq = q
        .heavy_turn_refusals
        .load(std::sync::atomic::Ordering::SeqCst);
    let held_eq = std::sync::Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    let mut d = TcpStream::connect(addr).await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        electrum_tcp_rpc(
            &mut d,
            1,
            "blockchain.scripthash.get_balance",
            json!([heavy]),
        ),
    )
    .await
    .expect("join at exactly --heavy-sh-creates proceeds while turn is held");
    assert_eq!(
        q.heavy_turn_refusals
            .load(std::sync::atomic::Ordering::SeqCst),
        refused_at_eq,
        "a join at exactly --heavy-sh-creates is light"
    );
    drop(held_eq);
}

/// A batch read reports its own dispatch time, not the wait behind a slow
/// neighbour, and a read that never used the join cache leaves the one an
/// earlier `get_history` built. Holding `heavy_sh_join` makes the slow
/// neighbour without needing a test probe.
#[cfg(debug_assertions)]
pub async fn batch_reads_time_themselves_and_keep_the_join(q: Arc<Query>) {
    let params = ChainParams::regtest();
    let mut cfg = local_cfg(&params);
    cfg.batch_window = 2;
    let (tip_tx, _) = broadcast::channel(4);
    let handle = run_electrum(cfg, Arc::clone(&q), params, tip_tx, None)
        .await
        .expect("listen");
    let sh = electrum_scripthash_hex(&[0x51]);
    let call = |id: u32, method: &str, params: Value| json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});

    q.set_heavy_sh_creates(1);
    let refused_before = q
        .heavy_turn_refusals
        .load(std::sync::atomic::Ordering::SeqCst);
    let held = std::sync::Arc::clone(&q.heavy_sh_join)
        .try_acquire_owned()
        .expect("turn free");
    let mut a = TcpStream::connect(handle.local_addr).await.unwrap();
    let q_rel = Arc::clone(&q);
    let releaser = tokio::spawn(async move {
        wait_for_heavy_refusals(&q_rel, refused_before + 1).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        drop(held);
    });
    batch_trace_arm();
    let t_batch = std::time::Instant::now();
    electrum_tcp_batch(
        &mut a,
        &[
            call(1, "blockchain.scripthash.get_balance", json!([sh])),
            call(2, "blockchain.block.header", json!([0])),
        ],
    )
    .await;
    let batch_wall = t_batch.elapsed();
    releaser.await.unwrap();
    let trace = batch_trace_snapshot();
    let took = |i: usize| {
        trace
            .iter()
            .find_map(|s| match s {
                BatchStep::Timed(j, d) if *j == i => Some(*d),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no time for {i}: {trace:?}"))
    };
    assert!(
        batch_wall >= std::time::Duration::from_millis(200),
        "batch waited on held turn: {batch_wall:?}"
    );
    assert!(
        took(1) < batch_wall / 2,
        "the header read reports its own time, not the wait ahead of it: {trace:?} vs {batch_wall:?}"
    );

    q.set_heavy_sh_creates(rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);
    let _ = q.sample_reset_sh_posting_loads();
    let mut b = TcpStream::connect(handle.local_addr).await.unwrap();
    let missing = format!("{:064x}", 0x77);
    electrum_tcp_batch(
        &mut b,
        &[
            call(1, "blockchain.scripthash.get_history", json!([sh])),
            call(2, "blockchain.transaction.get", json!([missing])),
            call(3, "blockchain.block.header", json!([0])),
        ],
    )
    .await;
    assert!(
        q.sample_reset_sh_posting_loads() >= 1,
        "initial get_history builds the join"
    );
    let again = electrum_tcp_rpc(&mut b, 4, "blockchain.scripthash.get_history", json!([sh])).await;
    assert!(
        again["result"].as_array().is_some_and(|r| !r.is_empty()),
        "{again}"
    );
    assert_eq!(
        q.sample_reset_sh_posting_loads(),
        0,
        "the later get_history reuses the batch's join"
    );
    handle.shutdown().await;
}

#[doc(hidden)]
pub fn spend_coinbase(cbtxid: bitcoin::Txid, fee: u64) -> Transaction {
    tx_v2(
        vec![tx_in_rbf(cbtxid, 0)],
        vec![op_true_out(50_0000_0000 - fee)],
    )
}

fn tx_spending(txid: bitcoin::Txid, value: u64, script: &[u8]) -> Transaction {
    tx_v2(
        vec![tx_in_rbf(txid, 0)],
        vec![tx_out(value, ScriptBuf::from_bytes(script.to_vec()))],
    )
}

#[doc(hidden)]
pub async fn listunspent_skips_unused(
    q: &Arc<Query>,
    hub: &Arc<MempoolHub>,
    spent_cb: &bitcoin::Txid,
) {
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    let (handle, mut stream) = electrum_tcp_client(q, cfg, Some(Arc::clone(hub))).await;
    let unused = electrum_scripthash_hex(&[0x00]);
    let empty = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.listunspent",
        json!([unused]),
    )
    .await
    .unwrap();
    assert!(empty.as_array().unwrap().is_empty());
    let sh = electrum_scripthash_hex(&[0x51]);
    let unspent = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.listunspent",
        json!([sh]),
    )
    .await
    .unwrap();
    let rows = unspent.as_array().unwrap();
    let spent = format!("{spent_cb}");
    assert!(
        rows.iter().all(|r| r["tx_hash"] != spent),
        "mempool-spent coinbase must drop: {rows:?}"
    );
    assert!(
        rows.iter().any(|r| r["height"] == 0),
        "mempool output must remain: {rows:?}"
    );
    handle.shutdown().await;
}

/// A broadcast of a tx already in the pool answers its txid, as electrs in
/// front of Core does (Core `BroadcastTransaction`): the same bytes, and the
/// same txid under another witness. `fresh` is not pooled yet; `relayed`
/// came from a peer. A tx with a missing input is still a reject.
async fn broadcast_of_a_pooled_tx_answers_its_txid(
    q: &Arc<Query>,
    hub: &Arc<MempoolHub>,
    fresh: &Transaction,
    relayed: &Transaction,
) {
    use bitcoin::consensus::encode::serialize_hex;
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    let (handle, mut stream) = electrum_tcp_client(q, cfg, Some(Arc::clone(hub))).await;
    let mut rewitnessed = fresh.clone();
    rewitnessed.input[0].witness.push([0x01]);
    let mut orphan = fresh.clone();
    orphan.input[0].previous_output.txid = bitcoin::Txid::from_byte_array([0x11; 32]);
    let mut broadcast = async |tx: &Transaction| {
        electrum_tcp_call(
            &mut stream,
            "blockchain.transaction.broadcast",
            json!([serialize_hex(tx)]),
        )
        .await
    };
    let want = Ok(json!(fresh.compute_txid().to_string()));
    for (round, tx) in [fresh, fresh, &rewitnessed].into_iter().enumerate() {
        assert_eq!(broadcast(tx).await, want, "broadcast {round}");
    }
    assert!(hub.contains(&fresh.compute_txid()));
    assert_eq!(
        broadcast(relayed).await,
        Ok(json!(relayed.compute_txid().to_string()))
    );
    assert_eq!(
        broadcast(&orphan).await,
        Err("bad-txns-inputs-missingorspent".to_string())
    );
    // A refusal is electrs's daemon-error class; a request we cannot decode is
    // still the generic method error.
    let malformed = electrum_tcp_rpc(
        &mut stream,
        3,
        "blockchain.transaction.broadcast",
        json!(["00"]),
    )
    .await;
    assert_eq!(malformed["error"]["code"], 1, "{malformed}");
    handle.shutdown().await;
}

#[doc(hidden)]
pub async fn fee_histogram_is_sat_per_vbyte_by_bin(q: &Arc<Query>, hub: &Arc<MempoolHub>) {
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    let (handle, mut stream) = electrum_tcp_client(q, cfg, Some(Arc::clone(hub))).await;
    let reply = electrum_tcp_call(&mut stream, "mempool.get_fee_histogram", json!([]))
        .await
        .unwrap();
    handle.shutdown().await;
    let want = hub.fee_histogram();
    assert!(
        want.len() >= 2,
        "need several bins so a running total differs from the bin sizes: {want:?}"
    );
    let rows = reply.as_array().expect("histogram array");
    assert_eq!(rows.len(), want.len(), "{reply}");
    for (row, (rate_kvb, vsize)) in rows.iter().zip(want) {
        let rate = row[0].as_f64().expect("rate is a number");
        let expect = (rate_kvb as f64) / 1000.0;
        assert!((rate - expect).abs() < 1e-9, "{row} vs {rate_kvb}");
        assert_eq!(
            row[1].as_u64(),
            Some(vsize),
            "each bin carries its own vsize: {row}"
        );
    }
}

pub async fn read_push(stream: &mut TcpStream) -> Value {
    let mut reader = BufReader::new(&mut *stream);
    let mut resp = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .unwrap()
    .unwrap();
    serde_json::from_str(&resp).unwrap()
}

pub async fn tip_push_two_clients_and_late(q: Arc<Query>, hub: Option<Arc<MempoolHub>>) {
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = local_cfg(&params);
    let handle = run_electrum(cfg, q, params, tip_tx.clone(), hub)
        .await
        .unwrap();
    let mut first = TcpStream::connect(handle.local_addr).await.unwrap();
    let mut second = TcpStream::connect(handle.local_addr).await.unwrap();
    let sub = electrum_tcp_rpc(&mut first, 1, "blockchain.headers.subscribe", json!([])).await;
    assert!(sub.get("result").is_some(), "{sub}");
    let sub = electrum_tcp_rpc(&mut second, 1, "blockchain.headers.subscribe", json!([])).await;
    assert!(sub.get("result").is_some(), "{sub}");
    tip_tx
        .send(TipNotify {
            height: 3,
            header_hex: "aa".repeat(80),
            reorg_from_height: None,
        })
        .unwrap();
    for stream in [&mut first, &mut second] {
        let push = read_push(stream).await;
        assert_eq!(
            push["method"].as_str(),
            Some("blockchain.headers.subscribe")
        );
    }
    let mut late = TcpStream::connect(handle.local_addr).await.unwrap();
    let caught = electrum_tcp_rpc(&mut late, 1, "blockchain.headers.subscribe", json!([])).await;
    assert!(
        caught.get("result").is_some(),
        "a client that missed the push catches up on the next request: {caught}"
    );
    handle.shutdown().await;
}

#[doc(hidden)]
pub fn connect_script_block(
    q: &Query,
    height: u32,
    prev: Fk,
    parent: [u8; 32],
    extra: Vec<TxApply>,
) -> (Fk, [u8; 32], [u8; 32]) {
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&height.to_le_bytes());
    merkle[5] = 0xec;
    let hash =
        rbitcoin_store::block_header_hash(1, &parent, &merkle, height + 1, 0x207fffff, height);
    let hdr = HeaderRecord {
        prev_fk: prev,
        version: 1,
        timestamp: height + 1,
        bits: 0x207fffff,
        nonce: height,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    let cb = op_true_apply(height as u8);
    let cbtxid = cb.tx.txid;
    let mut txs = vec![cb];
    txs.extend(extra);
    let fk = q.connect_block(Height(height), &hdr, &txs).unwrap();
    (fk, hash, cbtxid)
}

/// Old creates, a tip create, and a tip spend of the oldest coin. A
/// `from_height` above 0 scans that window for every create, so it takes the
/// same create cap as open history. With the cap off it returns the window,
/// and rows of one block come in their order in the block, also in the status.
#[tokio::test]
async fn from_height_window_obeys_the_create_cap() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = local_cfg(&params);
    let sh = electrum_scripthash_hex(&[0x51]);
    let mut prev = Fk::NULL;
    let mut parent = [0u8; 32];
    let mut oldest = [0u8; 32];
    for h in 0..5u32 {
        let (fk, hash, txid) = connect_script_block(&q, h, prev, parent, Vec::new());
        if h == 0 {
            oldest = txid;
        }
        prev = fk;
        parent = hash;
    }
    let (create_fk, _) = q.get_tx_by_txid(&oldest).unwrap().unwrap();
    let mut spend = op_true_apply(0xee);
    spend.inputs = vec![InputRecord {
        prev_txid: oldest,
        parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    let spend_txid = spend.tx.txid;
    let tip = 5u32;
    let mut last = op_true_apply(0x01);
    last.tx.txid[31] = 0xca;
    let last_txid = last.tx.txid;
    let (_fk, _hash, tip_cb) = connect_script_block(&q, tip, prev, parent, vec![spend, last]);

    q.set_max_sh_creates(2);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let open = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([sh]),
    )
    .await
    .unwrap_err();
    assert!(
        open.contains("scripthash join exceeds --max-sh-creates"),
        "{open}"
    );
    let from_zero = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([sh, 0, tip + 1]),
    )
    .await
    .unwrap_err();
    assert!(
        from_zero.contains("scripthash join exceeds --max-sh-creates"),
        "{from_zero}"
    );

    let window_err = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([sh, tip, tip + 1]),
    )
    .await
    .unwrap_err();
    assert!(
        window_err.contains("scripthash join exceeds --max-sh-creates"),
        "{window_err}"
    );

    q.set_max_sh_creates(0);
    let rows = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([sh, tip, tip + 1]),
    )
    .await
    .expect("cap 0 serves the window");
    let hashes_of = |rows: &serde_json::Value| -> Vec<String> {
        let rows = rows.as_array().unwrap().iter();
        rows.map(|r| r["tx_hash"].as_str().unwrap().to_owned())
            .collect()
    };
    let in_block = [tip_cb, spend_txid, last_txid].map(rbitcoin_primitives::display_hash_hex);
    assert_eq!(hashes_of(&rows), in_block);
    let all = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([sh]),
    )
    .await
    .unwrap();
    assert!(hashes_of(&all).ends_with(&in_block), "{all}");
    let status = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh]))
        .await
        .unwrap();
    handle.shutdown().await;
    let mut line = String::new();
    for row in all.as_array().unwrap() {
        line += &format!("{}:{}:", row["tx_hash"].as_str().unwrap(), row["height"]);
    }
    let want = bitcoin::hashes::sha256::Hash::hash(line.as_bytes());
    assert_eq!(status, json!(want.to_string()));
}

/// `blockchain.scripthash.subscribe` keeps a hash only after its status is
/// computed. A status that hits `--max-sh-creates` does not add the hash,
/// and a hash already subscribed stays when a later status fails. The
/// client sees that through `unsubscribe`.
#[tokio::test]
async fn refused_scripthash_subscribe_is_not_kept() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = local_cfg(&params);
    let sh = electrum_scripthash_hex(&[0x51]);
    let sh_bytes = rbitcoin_primitives::parse_display_hash32(&sh).unwrap();
    let quiet = electrum_scripthash_hex(&[0x00]);
    let mut prev = Fk::NULL;
    let mut parent = [0u8; 32];
    for h in 0..3u32 {
        let (fk, hash, _) = connect_script_block(&q, h, prev, parent, Vec::new());
        prev = fk;
        parent = hash;
    }
    assert!(q.scripthash_create_count(&sh_bytes).unwrap() > 2);

    q.set_max_sh_creates(2);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let err = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh]))
        .await
        .unwrap_err();
    assert!(
        err.contains("scripthash join exceeds --max-sh-creates"),
        "{err}"
    );
    let unsub = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.unsubscribe",
        json!([sh]),
    )
    .await
    .unwrap();
    assert_eq!(
        unsub,
        json!(false),
        "a refused subscribe must not stay watched"
    );

    q.set_max_sh_creates(0);
    let status = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh]))
        .await
        .expect("cap 0 serves the status");
    assert!(status.is_string(), "{status}");

    // The session keeps its last join, so read another hash before asking
    // for the capped one again.
    q.set_max_sh_creates(2);
    let quiet_status = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.subscribe",
        json!([quiet]),
    )
    .await
    .expect("an empty scripthash still subscribes under the cap");
    assert!(quiet_status.is_null(), "{quiet_status}");

    let again = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh]))
        .await
        .unwrap_err();
    assert!(
        again.contains("scripthash join exceeds --max-sh-creates"),
        "{again}"
    );
    for held in [&sh, &quiet] {
        let unsub = electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.unsubscribe",
            json!([held]),
        )
        .await
        .unwrap();
        assert_eq!(
            unsub,
            json!(true),
            "a later refused status leaves {held} subscribed"
        );
    }
    handle.shutdown().await;
}

/// A later spend of a different output of a payment is not this script's
/// history. The output that does pay the script still is.
#[tokio::test]
async fn from_height_ignores_a_spend_of_another_output() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = local_cfg(&params);
    let sh = electrum_scripthash_hex(&[0x51]);
    let mut pay = op_true_apply(0xd0);
    pay.tx.output_count = 2;
    pay.tx.txid[31] = 0xce;
    pay.outputs = vec![
        OutputRecord::unspent(1, vec![0x51]),
        OutputRecord::unspent(1, vec![0x00]),
    ];
    let pay_txid = pay.tx.txid;
    let (mut prev, mut parent, _) = connect_script_block(&q, 0, Fk::NULL, [0u8; 32], vec![pay]);
    for h in 1..3u32 {
        let (fk, hash, _) = connect_script_block(&q, h, prev, parent, Vec::new());
        prev = fk;
        parent = hash;
    }
    let (create_fk, _) = q.get_tx_by_txid(&pay_txid).unwrap().unwrap();
    let spend_of = |tag: u8, vout: u32| {
        let mut spend = op_true_apply(tag);
        spend.tx.txid[31] = 0xce;
        spend.outputs = vec![OutputRecord::unspent(1, vec![0x00])];
        spend.inputs = vec![InputRecord {
            prev_txid: pay_txid,
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }];
        spend
    };
    let foreign = spend_of(0xe1, 1);
    let foreign_txid = foreign.tx.txid;
    let (prev, parent, _) = connect_script_block(&q, 3, prev, parent, vec![foreign]);
    let real = spend_of(0xe0, 0);
    let real_txid = real.tx.txid;
    let (_fk, _hash, tip_cb) = connect_script_block(&q, 4, prev, parent, vec![real]);

    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let mut hashes_of = async |from: u32, to: u32| {
        let rows = electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.get_history",
            json!([sh, from, to]),
        )
        .await
        .unwrap();
        rows.as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["tx_hash"].as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let foreign_hex = rbitcoin_primitives::display_hash_hex(foreign_txid);
    let real_hex = rbitcoin_primitives::display_hash_hex(real_txid);
    let tip_hex = rbitcoin_primitives::display_hash_hex(tip_cb);
    let other = hashes_of(3, 4).await;
    assert!(
        !other.iter().any(|h| h == &foreign_hex),
        "spend of the other output is not this script: {other:?}"
    );
    assert_eq!(other.len(), 1, "{other:?}");
    let mine = hashes_of(4, 5).await;
    assert!(mine.iter().any(|h| h == &real_hex), "{mine:?}");
    assert!(mine.iter().any(|h| h == &tip_hex), "{mine:?}");
    assert!(!mine.iter().any(|h| h == &foreign_hex), "{mine:?}");
    handle.shutdown().await;
}

/// Regtest store whose OP_TRUE script has several creates (the heavy one in
/// [`heavy_joins_take_turns`]), plus the mature coinbases it padded with.
fn sh_join_store() -> (rbitcoin_query::testutil::TempDir, Query, Vec<bitcoin::Txid>) {
    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    const N_SPENDS: u32 = 4;
    let (tip, _tip_time, coinbase_txids) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        100 + N_SPENDS,
        N_SPENDS,
    );
    let mut parent = tip.to_byte_array();
    let mut prev = q.tip_header_fk().unwrap().unwrap();
    let base = q.tip_height().unwrap().0;
    for step in 1..3u32 {
        parent = connect_op_true(&q, base + step, prev, parent);
        prev = q.tip_header_fk().unwrap().unwrap();
    }
    stamp_follows_pending(&q, base + 3, prev, parent);
    (dir, q, coinbase_txids)
}

#[tokio::test]
pub async fn electrum_sh_join() {
    let (dir, q, coinbase_txids) = sh_join_store();
    casa_cap_then_balance_history_unspent(&q);

    let q = Arc::new(q);
    #[cfg(debug_assertions)]
    {
        heavy_joins_take_turns(Arc::clone(&q)).await;
        batch_reads_time_themselves_and_keep_the_join(Arc::clone(&q)).await;
    }
    let hub = open_relay_hub(&dir, &q);
    let spends: Vec<_> = coinbase_txids
        .iter()
        .enumerate()
        .map(|(i, cbtxid)| spend_coinbase(*cbtxid, 1_000 + i as u64))
        .collect();
    for spend in &spends[1..] {
        hub.admit(spend).expect("accept spend");
    }
    broadcast_of_a_pooled_tx_answers_its_txid(&q, &hub, &spends[0], &spends[1]).await;
    listunspent_skips_unused(&q, &hub, &coinbase_txids[0]).await;
    fee_histogram_is_sat_per_vbyte_by_bin(&q, &hub).await;
    tip_push_two_clients_and_late(Arc::clone(&q), Some(hub)).await;
}

/// A spend stays unconfirmed for wallets until the visible scripthash height
/// covers its block. A spend whose block that view already covers stays out.
/// A payment to a different script stays in that script's unconfirmed answer,
/// and a spend of a covered parent that is still in the pool counts once.
#[tokio::test]
#[allow(clippy::cognitive_complexity)] // one chain, three wallet answers
async fn unconfirmed_until_sh_visible() {
    const FEE_A: u64 = 1_000;
    const FEE_B: u64 = 2_000;
    const SUBSIDY: u64 = 50_0000_0000;

    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let maturity = params.coinbase_maturity();
    let (mut tip, mut tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        maturity + 1,
        3,
    );
    assert_eq!(q.tip_height(), Some(Height(maturity + 1)));
    assert!(q.enqueues_sh_writebehind());

    let q = Arc::new(q);
    let hub = open_relay_hub(&dir, &q);
    let spend_a = spend_coinbase(cbs[0], FEE_A);
    let spend_b = spend_coinbase(cbs[1], FEE_B);
    let id_a = spend_a.compute_txid().to_byte_array();
    let id_b = spend_b.compute_txid().to_byte_array();
    hub.admit(&spend_a).expect("accept blink spend");
    hub.admit(&spend_b).expect("accept covered spend");

    let sh = rbitcoin_store::script_hash(&[0x51]);
    let hex_a = rbitcoin_primitives::display_hash_hex(id_a);
    let hex_b = rbitcoin_primitives::display_hash_hex(id_b);
    let hist_n = |txid: [u8; 32]| {
        q.scripthash_history(&sh)
            .unwrap()
            .iter()
            .filter(|row| row.txid == txid)
            .count()
    };
    let cfg = local_cfg(&params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, Some(Arc::clone(&hub))).await;
    let wallet_for = async |stream: &mut TcpStream,
                            script: &[u8]|
           -> (i64, i64, Vec<String>, rbitcoin_electrum::MempoolShStats) {
        let hex = electrum_scripthash_hex(script);
        let script_sh = rbitcoin_store::script_hash(script);
        let bal = electrum_tcp_call(stream, "blockchain.scripthash.get_balance", json!([hex]))
            .await
            .unwrap();
        let rows = electrum_tcp_call(stream, "blockchain.scripthash.get_mempool", json!([hex]))
            .await
            .unwrap();
        let ids = rows
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|row| row["tx_hash"].as_str().map(str::to_owned))
            .collect();
        let stats = mempool_stats(&q, &hub, &script_sh);
        // electrs answers the unconfirmed balance from these stats.
        assert_eq!(
            bal["unconfirmed"].as_i64(),
            Some(stats.funded_txo_sum - stats.spent_txo_sum),
            "{bal} {stats:?}"
        );
        (
            bal["confirmed"].as_i64().unwrap(),
            bal["unconfirmed"].as_i64().unwrap(),
            ids,
            stats,
        )
    };
    let wallet = async |stream: &mut TcpStream| wallet_for(stream, &[0x51]).await;
    let connect_spend =
        |tip: bitcoin::BlockHash, tip_time: u32, height: u32, tx: Transaction, enqueue: bool| {
            if !enqueue {
                q.set_sh_index_enabled(false);
            }
            let block = rbitcoin_consensus::mine_regtest_paying(
                tip,
                tip_time + 600,
                height,
                op_true_script(),
                vec![tx],
            );
            accept_and_connect_block(&q, &params, Height(height), &block, Milestone::NONE).unwrap();
            q.set_sh_index_enabled(true);
            block
        };

    let height_b = maturity + 2;
    let block_b = connect_spend(tip, tip_time, height_b, spend_b, true);
    tip = block_b.block_hash();
    tip_time = block_b.header.time;
    assert_eq!(hist_n(id_b), 1, "covered spend is confirmed history once");
    assert_eq!(hist_n(id_a), 0);
    assert!(
        rbitcoin_net::testutil::script_txs(&hub, &sh)
            .iter()
            .any(|row| row.txid == id_b),
        "covered spend stays in the pool when connect does not strip"
    );
    let (confirmed_b, unconfirmed, mempool_ids, stats) = wallet(&mut stream).await;
    assert_eq!(unconfirmed, -(FEE_A as i64), "{mempool_ids:?} {stats:?}");
    assert!(mempool_ids.iter().any(|id| id == &hex_a), "{mempool_ids:?}");
    assert!(
        !mempool_ids.iter().any(|id| id == &hex_b),
        "{mempool_ids:?}"
    );
    assert_eq!(stats.tx_count, 1);
    assert_eq!(stats.funded_txo_sum, (SUBSIDY - FEE_A) as i64);

    let sh_hex = electrum_scripthash_hex(&[0x51]);
    let asof = format!("asof:{}", block_b.block_hash());
    let live_hist = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([&sh_hex]),
    )
    .await
    .unwrap();
    assert!(
        live_hist.to_string().contains(&hex_a),
        "the pooled spend is history until an asof pin: {live_hist}"
    );
    let asof_hist = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([&sh_hex, &asof]),
    )
    .await
    .unwrap();
    assert!(
        !asof_hist.to_string().contains(&hex_a),
        "asof history omits the pool: {asof_hist}"
    );
    let asof_bal = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_balance",
        json!([&sh_hex, &asof]),
    )
    .await
    .unwrap();
    assert_eq!(asof_bal["unconfirmed"], 0, "{asof_bal}");

    let height_a = maturity + 3;
    let block_a = connect_spend(tip, tip_time, height_a, spend_a, false);
    assert_eq!(q.tip_height(), Some(Height(height_a)));
    assert!(q.tx_fk_by_txid_tip(&id_a).unwrap().is_some());
    assert!(
        rbitcoin_net::testutil::script_txs(&hub, &sh)
            .iter()
            .any(|row| row.txid == id_a),
        "blink spend stays in the pool"
    );
    assert_eq!(
        hist_n(id_a),
        0,
        "confirmed history cannot see the blink yet"
    );

    let (confirmed, unconfirmed, mempool_ids, stats) = wallet(&mut stream).await;
    assert_eq!(
        confirmed, confirmed_b,
        "confirmed balance must not include the blink spend yet"
    );
    assert_eq!(
        unconfirmed,
        -(FEE_A as i64),
        "unconfirmed balance must keep the spend until the address view covers its height"
    );
    assert!(
        mempool_ids.iter().any(|id| id == &hex_a),
        "get_mempool must keep the spend until the address view covers it: {mempool_ids:?}"
    );
    assert!(
        !mempool_ids.iter().any(|id| id == &hex_b),
        "a spend the address view already covers stays out of get_mempool"
    );
    assert_eq!(stats.tx_count, 1, "{stats:?}");
    assert_eq!(stats.funded_txo_sum, (SUBSIDY - FEE_A) as i64, "{stats:?}");

    let hash = block_a.block_hash().to_byte_array();
    let (header_fk, _) = q.get_header_by_hash(&hash).unwrap().unwrap();
    q.enqueue_sh_pending(
        &[rbitcoin_query::ConfirmPrepared {
            height: Height(height_a),
            header_fk,
            tx_fks: q.block_tx_fks(Height(height_a)).unwrap(),
            hash,
        }],
        None,
    )
    .unwrap();
    let (confirmed, unconfirmed, mempool_ids, stats) = wallet(&mut stream).await;
    assert_eq!(unconfirmed, 0, "{mempool_ids:?}");
    assert!(
        !mempool_ids.iter().any(|id| id == &hex_a),
        "{mempool_ids:?}"
    );
    assert!(
        !mempool_ids.iter().any(|id| id == &hex_b),
        "{mempool_ids:?}"
    );
    assert_eq!(stats.tx_count, 0, "{stats:?}");
    assert_eq!(stats.funded_txo_sum, 0, "{stats:?}");
    assert_eq!(hist_n(id_a), 1, "confirmed history includes the spend once");
    assert_eq!(hist_n(id_b), 1);
    // The block also pays a new coinbase to this script. The spend's own net is the fee.
    assert_eq!(confirmed, confirmed_b + SUBSIDY as i64 - FEE_A as i64);

    // Payment to a script other than the spent coin. The self-spend fee net
    // above stays; this pins the receive side of an awaiting tx.
    const FEE_PAY: u64 = 3_000;
    let pay_script = [0x52u8];
    let pay_value = SUBSIDY - FEE_PAY;
    let pay = tx_spending(cbs[2], pay_value, &pay_script);
    let id_pay = pay.compute_txid().to_byte_array();
    let hex_pay = rbitcoin_primitives::display_hash_hex(id_pay);
    hub.admit(&pay).expect("accept foreign-script payment");
    let height_pay = height_a + 1;
    let block_pay = connect_spend(
        block_a.block_hash(),
        block_a.header.time,
        height_pay,
        pay,
        false,
    );
    let (confirmed_pay, unconfirmed_pay, ids_pay, stats_pay) =
        wallet_for(&mut stream, &pay_script).await;
    assert_eq!(
        confirmed_pay, 0,
        "the receive is not in the address view yet"
    );
    assert_eq!(
        unconfirmed_pay, pay_value as i64,
        "unconfirmed balance keeps the foreign-script output: {ids_pay:?} {stats_pay:?}"
    );
    assert_eq!(stats_pay.tx_count, 1, "{stats_pay:?}");
    assert_eq!(stats_pay.funded_txo_sum, pay_value as i64, "{stats_pay:?}");
    assert!(
        ids_pay.iter().any(|id| id == &hex_pay),
        "get_mempool keeps the foreign-script payment: {ids_pay:?}"
    );
    let (_, unconfirmed_spent, _, _) = wallet(&mut stream).await;
    assert_eq!(
        unconfirmed_spent, -(SUBSIDY as i64),
        "the spent coin leaves the unconfirmed answer and the self-spend fee net is already settled"
    );

    // Parent block is covered and the parent tx is still in the pool. The
    // child is on the tip ahead of the view, so the delta must net to the
    // child's fee instead of adding the child's output on top of the parent.
    const FEE_CHILD: u64 = 4_000;
    let child_value = SUBSIDY - FEE_B - FEE_CHILD;
    let child = tx_spending(bitcoin::Txid::from_byte_array(id_b), child_value, &[0x51]);
    let id_child = child.compute_txid().to_byte_array();
    let hex_child = rbitcoin_primitives::display_hash_hex(id_child);
    hub.admit(&child)
        .expect("accept spend of a covered parent that is still in the pool");
    let height_child = height_pay + 1;
    let block_child = connect_spend(
        block_pay.block_hash(),
        block_pay.header.time,
        height_child,
        child,
        false,
    );
    assert!(q.tx_fk_by_txid_tip(&id_child).unwrap().is_some());
    assert!(
        rbitcoin_net::testutil::script_txs(&hub, &sh)
            .iter()
            .any(|row| row.txid == id_b),
        "covered parent stays in the pool"
    );
    let (confirmed_child, unconfirmed_child, ids_child, stats_child) = wallet(&mut stream).await;
    assert_eq!(
        confirmed_child, confirmed,
        "the child block is not in the address view yet"
    );
    assert!(
        ids_child.iter().any(|id| id == &hex_child),
        "get_mempool keeps the child until the view covers it: {ids_child:?}"
    );
    assert!(
        !ids_child.iter().any(|id| id == &hex_b),
        "the covered parent stays out of get_mempool: {ids_child:?}"
    );
    assert_eq!(
        unconfirmed_child,
        -(SUBSIDY as i64) - FEE_CHILD as i64,
        "a covered parent still in the pool must not be counted twice: {ids_child:?} {stats_child:?}"
    );
    // The pooled txs of the script the view does not cover are `pay` (it
    // spends `cbs[2]`) and the child. The covered parent is no mempool
    // funding, and its coin is spent once, by the child.
    assert_eq!(
        (
            stats_child.tx_count,
            stats_child.funded_txo_count,
            stats_child.funded_txo_sum
        ),
        (2, 1, child_value as i64),
        "{stats_child:?}"
    );
    assert_eq!(
        (stats_child.spent_txo_count, stats_child.spent_txo_sum),
        (2, (SUBSIDY + SUBSIDY - FEE_B) as i64),
        "{stats_child:?}"
    );

    // Spend `spend_a` (confirmed and covered at `height_a`, still sitting in an
    // unmaintained pool) directly in a mined block without admitting the spend
    // to the pool. `connect_spend(..., true)` enqueues the block and backfills
    // earlier heights into the SH view. `listunspent` must not resurrect
    // `spend_a` as a height-0 coin.
    let spend_a_out = tx_spending(
        bitcoin::Txid::from_byte_array(id_a),
        SUBSIDY - FEE_A - 5_000,
        &[0x52],
    );
    let height_spend_a = height_child + 1;
    let block_spend_a = connect_spend(
        block_child.block_hash(),
        block_child.header.time,
        height_spend_a,
        spend_a_out,
        true,
    );
    assert_eq!(q.sh_visible_through_height(), Some(height_spend_a));
    assert!(
        rbitcoin_net::testutil::script_txs(&hub, &sh)
            .iter()
            .any(|row| row.txid == id_a),
        "covered spent tx stays in the unmaintained pool"
    );
    let cb_spend_a = block_spend_a.txdata[0].compute_txid().to_string();
    let unspent_after = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.listunspent",
        json!([&sh_hex]),
    )
    .await
    .unwrap();
    let unspent_s = unspent_after.to_string();
    assert!(
        unspent_s.contains(&cb_spend_a),
        "listunspent must still return the block's coinbase: {unspent_after}"
    );
    assert!(
        !unspent_s.contains(&hex_a),
        "covered spent tx still in the pool must not reappear as unspent: {unspent_after}"
    );

    handle.shutdown().await;
}

/// A pooled `OP_RETURN` output is in no view of its script, as in
/// mempool/electrs run without `--index-unspendables`: it indexes a mempool
/// output only when `is_spendable` holds (`src/new_index/mempool.rs:563` at
/// `e55bd2a4`).
/// listunspent, the balance, the mempool history and the mempool stats of
/// that script are empty.
#[tokio::test]
async fn pooled_unspendable_output_is_not_unspent() {
    const BURN: u64 = 10_000;
    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let maturity = params.coinbase_maturity();
    let (_tip, _tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        maturity + 1,
        1,
    );
    let q = Arc::new(q);
    let hub = open_relay_hub(&dir, &q);
    let burn_script = vec![0x6a, 0x01, 0x02];
    let mut tx = spend_coinbase(cbs[0], 1_000 + BURN);
    tx.output
        .push(tx_out(BURN, ScriptBuf::from_bytes(burn_script.clone())));
    hub.admit(&tx).expect("accept burn");

    let cfg = local_cfg(&params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, Some(Arc::clone(&hub))).await;
    let hex = electrum_scripthash_hex(&burn_script);
    let mut call = async |method: &str| {
        electrum_tcp_call(&mut stream, method, json!([hex]))
            .await
            .unwrap()
    };
    assert_eq!(call("blockchain.scripthash.listunspent").await, json!([]));
    assert_eq!(
        call("blockchain.scripthash.get_balance").await,
        json!({"confirmed": 0, "unconfirmed": 0})
    );
    assert_eq!(
        call("blockchain.scripthash.get_mempool").await,
        json!([]),
        "electrs indexes no row for it"
    );
    let sh = rbitcoin_store::script_hash(&burn_script);
    let stats = mempool_stats(&q, &hub, &sh);
    assert_eq!(stats.tx_count, 0);
    assert_eq!((stats.funded_txo_count, stats.funded_txo_sum), (0, 0));
    handle.shutdown().await;
}

/// A heavy join waiting for the node's one heavy turn holds neither a
/// blocking-pool thread nor a store-read permit, so with one of each a light
/// read from another client still answers. The heavy join answers once the
/// turn is free.
#[test]
fn heavy_turn_wait_holds_no_thread_or_permit() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    let (_dir, q, _) = sh_join_store();
    q.set_api_read_budget(1);
    q.set_heavy_sh_creates(1);
    q.set_max_sh_creates(0);
    let q = Arc::new(q);
    rt.block_on(async {
        let params = ChainParams::regtest();
        let cfg = local_cfg(&params);
        let (tip_tx, _) = broadcast::channel(4);
        let handle = run_electrum(cfg, Arc::clone(&q), params, tip_tx, None)
            .await
            .expect("listen");
        let heavy = electrum_scripthash_hex(&[0x51]);
        let light = format!("{:064x}", 0x11);
        let turn = Arc::clone(&q.heavy_sh_join).try_acquire_owned().unwrap();

        let mut waiting = TcpStream::connect(handle.local_addr).await.unwrap();
        let mut line = serde_json::to_string(&json!({"jsonrpc":"2.0","id":1,
            "method":"blockchain.scripthash.get_balance","params":[heavy]}))
        .unwrap();
        line.push('\n');
        use tokio::io::AsyncWriteExt;
        waiting.write_all(line.as_bytes()).await.unwrap();
        // The heavy request has refused and gone to wait for the turn.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while q
                .heavy_turn_refusals
                .load(std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the heavy request refuses while the turn is held");

        let mut other = TcpStream::connect(handle.local_addr).await.unwrap();
        let bal = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            electrum_tcp_rpc(
                &mut other,
                2,
                "blockchain.scripthash.get_balance",
                json!([light]),
            ),
        )
        .await
        .expect("a light read must not wait behind the heavy turn");
        assert_eq!(bal["result"]["confirmed"], 0, "{bal}");

        drop(turn);
        let mut answer = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            BufReader::new(&mut waiting).read_line(&mut answer),
        )
        .await
        .expect("the heavy join answers once the turn is free")
        .unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        assert!(
            answer["result"]["confirmed"].as_u64().unwrap() > 0,
            "{answer}"
        );
        handle.shutdown().await;
    });
}

/// Esplora `mempool_stats` by the electrs rule: every coin a pooled tx pays
/// `script` is funded, and every pooled input whose prevout pays `script` is
/// spent, whether that prevout is confirmed or in the pool. `confirmed` holds
/// the prevouts on the chain; a prevout from `pool` is looked up there.
fn electrs_mempool_stats(
    pool: &[&Transaction],
    confirmed: &[(OutPoint, TxOut)],
    script: &[u8],
) -> rbitcoin_electrum::MempoolShStats {
    let prevout = |op: &OutPoint| -> Option<TxOut> {
        confirmed
            .iter()
            .find(|(c, _)| c == op)
            .map(|(_, o)| o.clone())
            .or_else(|| {
                pool.iter()
                    .find(|tx| tx.compute_txid() == op.txid)
                    .and_then(|tx| tx.output.get(op.vout as usize).cloned())
            })
    };
    let mut stats = rbitcoin_electrum::MempoolShStats::default();
    for tx in pool {
        let mut touches = false;
        for o in &tx.output {
            if o.script_pubkey.as_bytes() == script {
                touches = true;
                stats.funded_txo_count += 1;
                stats.funded_txo_sum += o.value.to_sat() as i64;
            }
        }
        for inp in &tx.input {
            if let Some(o) = prevout(&inp.previous_output) {
                if o.script_pubkey.as_bytes() == script {
                    touches = true;
                    stats.spent_txo_count += 1;
                    stats.spent_txo_sum += o.value.to_sat() as i64;
                }
            }
        }
        if touches {
            stats.tx_count += 1;
        }
    }
    stats
}

/// `mempool_stats` counts every pooled output and every pooled spend of the
/// script, as electrs does, including a spend of an output that is itself
/// in the pool. Two cases: an unconfirmed parent, child and grandchild that
/// each pay the script and spend the previous output; and a pooled spend of
/// a confirmed coin of the script followed by a pooled spend of that spend.
/// The unconfirmed balance is `funded_txo_sum - spent_txo_sum` (electrs
/// `blockchain.scripthash.get_balance`), and listunspent holds only the
/// coin nothing spends.
#[tokio::test]
async fn mempool_stats_count_spends_inside_the_pool() {
    const FEE: u64 = 1_000;
    const SUBSIDY: u64 = 50_0000_0000;
    let chain_script = [0x52u8];
    let mixed_script = [0x53u8];
    let elsewhere = [0x54u8];

    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let maturity = params.coinbase_maturity();
    let (tip, tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        maturity + 1,
        2,
    );
    // The confirmed coin of the mixed case.
    let confirmed_pay = tx_spending(cbs[1], SUBSIDY - FEE, &mixed_script);
    let confirmed_coin = (
        OutPoint {
            txid: confirmed_pay.compute_txid(),
            vout: 0,
        },
        confirmed_pay.output[0].clone(),
    );
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        tip_time + 600,
        maturity + 2,
        op_true_script(),
        vec![confirmed_pay.clone()],
    );
    accept_and_connect_block(&q, &params, Height(maturity + 2), &block, Milestone::NONE).unwrap();

    let q = Arc::new(q);
    let hub = open_relay_hub(&dir, &q);

    let parent = tx_spending(cbs[0], SUBSIDY - FEE, &chain_script);
    let child = tx_spending(parent.compute_txid(), SUBSIDY - 2 * FEE, &chain_script);
    let grandchild = tx_spending(child.compute_txid(), SUBSIDY - 3 * FEE, &chain_script);
    // The pooled spend also pays another script, and the onward tx spends
    // both outputs: only the first is a coin of the mixed script.
    const SIDE: u64 = 7_000;
    let mut mixed_spend = tx_spending(
        confirmed_coin.0.txid,
        SUBSIDY - 2 * FEE - SIDE,
        &mixed_script,
    );
    mixed_spend
        .output
        .push(tx_out(SIDE, ScriptBuf::from_bytes(elsewhere.to_vec())));
    let mut mixed_onward = tx_spending(mixed_spend.compute_txid(), SUBSIDY - 3 * FEE, &elsewhere);
    let mut side_input = mixed_onward.input[0].clone();
    side_input.previous_output.vout = 1;
    mixed_onward.input.push(side_input);
    for tx in [&parent, &child, &grandchild, &mixed_spend, &mixed_onward] {
        hub.admit(tx).expect("accept pooled tx");
    }
    let pool = [&parent, &child, &grandchild, &mixed_spend, &mixed_onward];

    let cfg = local_cfg(&params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, Some(Arc::clone(&hub))).await;
    let cases = [
        (
            &chain_script[..],
            &[][..],
            Some(OutPoint {
                txid: grandchild.compute_txid(),
                vout: 0,
            }),
        ),
        (
            &mixed_script[..],
            std::slice::from_ref(&confirmed_coin),
            None,
        ),
    ];
    let mut stats = Vec::new();
    for (script, confirmed, unspent) in cases {
        let want = electrs_mempool_stats(&pool, confirmed, script);
        assert!(want.spent_txo_count > 0, "the fixture spends the script");
        let sh = rbitcoin_store::script_hash(script);
        let got = mempool_stats(&q, &hub, &sh);
        stats.push((script.to_vec(), got, want.clone()));

        let hex = electrum_scripthash_hex(script);
        let bal = electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.get_balance",
            json!([hex]),
        )
        .await
        .unwrap();
        assert_eq!(
            bal["unconfirmed"].as_i64(),
            Some(want.funded_txo_sum - want.spent_txo_sum),
            "{bal}"
        );
        let rows = electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.listunspent",
            json!([hex]),
        )
        .await
        .unwrap();
        let listed: Vec<OutPoint> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|r| OutPoint {
                txid: r["tx_hash"].as_str().unwrap().parse().unwrap(),
                vout: r["tx_pos"].as_u64().unwrap() as u32,
            })
            .collect();
        assert_eq!(listed, unspent.into_iter().collect::<Vec<_>>(), "{rows}");
    }
    for (script, got, want) in &stats {
        eprintln!("script {script:02x?} got {got:?} want {want:?}");
    }
    let (got, want): (Vec<_>, Vec<_>) = stats.into_iter().map(|(_, g, w)| (g, w)).unzip();
    assert_eq!(got, want);
    handle.shutdown().await;
}

/// One transaction paying `spk` with `outputs` outputs.
fn pay_outputs(tag: u8, outputs: u32, spk: &[u8]) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0] = tag;
    txid[31] = 0xd7;
    TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: outputs,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: (0..u64::from(outputs))
            .map(|v| OutputRecord::unspent(v + 1, spk.to_vec()))
            .collect(),
    }
}

/// Two scripts below `--max-sh-creates` (set to 8) in creates. The outputs
/// paying a script have their own bound
/// ([`rbitcoin_query::scripthash::sh_outputs_bound`], 18): at it, more than
/// the cap, `get_balance`, `listunspent` and `get_history` answer; one output
/// past it, all three return the cap's error.
#[test]
fn output_cap_counts_outputs_not_transactions() {
    let (_dir, q) = tmp_store();
    let cap = 8;
    let bound = u32::try_from(rbitcoin_query::scripthash::sh_outputs_bound(cap)).unwrap();
    assert_eq!(bound, 18);
    let half = bound / 2;
    q.set_max_sh_creates(cap);
    assert_eq!(q.max_sh_creates(), cap);
    assert_eq!(
        q.heavy_sh_creates(),
        rbitcoin_query::DEFAULT_HEAVY_SH_CREATES
    );
    let at: &[u8] = &[
        0x00, 0x14, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1,
        0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1,
    ];
    let over: &[u8] = &[
        0x00, 0x14, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2,
        0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2,
    ];
    let (fk, hash, _) = connect_script_block(
        &q,
        0,
        Fk::NULL,
        [0u8; 32],
        vec![pay_outputs(1, half, at), pay_outputs(2, half, at)],
    );
    connect_script_block(
        &q,
        1,
        fk,
        hash,
        vec![pay_outputs(3, half, over), pay_outputs(4, half + 1, over)],
    );
    assert_eq!(
        q.scripthash_create_count(&rbitcoin_store::script_hash(at))
            .unwrap(),
        2
    );
    assert_eq!(
        q.scripthash_create_count(&rbitcoin_store::script_hash(over))
            .unwrap(),
        2
    );
    let params = ChainParams::regtest();
    let cfg = local_cfg(&params);
    let call = |method: &str, script: &[u8]| {
        let mut conn = ElectrumConn::new();
        dispatch_with_join(
            method,
            &json!([electrum_scripthash_hex(script)]),
            &q,
            &cfg,
            &params,
            None,
            &mut conn,
        )
    };
    let expected: u64 = (1..=u64::from(half)).sum::<u64>() * 2;
    let bal = call("blockchain.scripthash.get_balance", at).unwrap();
    assert_eq!(bal["confirmed"], expected, "{bal}");
    let unspent = call("blockchain.scripthash.listunspent", at).unwrap();
    assert_eq!(unspent.as_array().unwrap().len(), bound as usize);

    let refusal = format!(
        "scripthash join exceeds --max-sh-creates (at least {} outputs, cap {cap})",
        bound + 1
    );
    for method in [
        "blockchain.scripthash.get_balance",
        "blockchain.scripthash.listunspent",
        "blockchain.scripthash.get_history",
    ] {
        let err = call(method, over).unwrap_err();
        assert!(err.contains(&refusal), "{method}: {err}");
    }

    // get_history answers for the script at the bound too: a bare call is unpaged,
    // so it takes the same output-counting path as balance and listunspent.
    let hist = call("blockchain.scripthash.get_history", at).unwrap();
    assert_eq!(hist.as_array().unwrap().len(), 2, "{hist}");
}

/// A wallet checks headers against its checkpoint: with a non-zero
/// `cp_height`, `block.header` and `block.headers` add `branch` and `root`
/// over block hashes `0..=cp_height`, display hex, deepest pairing first.
/// `headers` proves its last returned header, adds nothing when it returns
/// none, and keeps the 1.6 list shape. Out of bounds is an error.
#[tokio::test]
async fn checkpoint_proofs_over_tcp() {
    use rbitcoin_primitives::{merkle_branch, merkle_root_from_txids, parse_display_hash32};

    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        12,
        0,
    );
    let hashes: Vec<[u8; 32]> = (0..=12)
        .map(|h| {
            q.wire_header_at_height(Height(h))
                .unwrap()
                .block_hash()
                .to_byte_array()
        })
        .collect();
    let proof_of = |cp: usize, height: usize| {
        let leaves = &hashes[..=cp];
        json!({
            "branch": merkle_branch(leaves, height).iter().map(hash_hex_rev).collect::<Vec<_>>(),
            "root": hash_hex_rev(&merkle_root_from_txids(leaves)),
        })
    };
    let (handle, mut stream) = electrum_tcp_client(&q, local_cfg(&params), None).await;

    let plain = electrum_tcp_call(&mut stream, "blockchain.block.header", json!([5]))
        .await
        .unwrap();
    assert_eq!(
        electrum_tcp_call(&mut stream, "blockchain.block.header", json!([5, 0])).await,
        Ok(plain.clone())
    );
    let at5 = electrum_tcp_call(&mut stream, "blockchain.block.header", json!([5, 8]))
        .await
        .unwrap();
    let mut want = proof_of(8, 5);
    want["header"] = plain;
    assert_eq!(at5, want);
    assert_eq!(
        parse_display_hash32(at5["branch"][0].as_str().unwrap()).unwrap(),
        hashes[4],
        "deepest pairing first, display order"
    );
    let at_cp = electrum_tcp_call(&mut stream, "blockchain.block.header", json!([12, 12]))
        .await
        .unwrap();
    assert_eq!(at_cp["root"], proof_of(12, 12)["root"]);

    let bare = electrum_tcp_call(&mut stream, "blockchain.block.headers", json!([1, 3]))
        .await
        .unwrap();
    assert_eq!(bare["count"], 3, "{bare}");
    assert_eq!(
        electrum_tcp_call(&mut stream, "blockchain.block.headers", json!([1, 3, 0])).await,
        Ok(bare.clone())
    );
    let mut want = bare;
    want["branch"] = proof_of(8, 3)["branch"].clone();
    want["root"] = proof_of(8, 3)["root"].clone();
    assert_eq!(
        electrum_tcp_call(&mut stream, "blockchain.block.headers", json!([1, 3, 8])).await,
        Ok(want),
        "the bare reply plus the last returned header's proof"
    );
    let clamped = electrum_tcp_call(&mut stream, "blockchain.block.headers", json!([10, 5, 12]))
        .await
        .unwrap();
    assert_eq!(clamped["count"], 3, "{clamped}");
    assert_eq!(clamped["branch"], proof_of(12, 12)["branch"]);
    for (args, bare) in [
        (json!([1, 0, 8]), json!([1, 0])),
        (json!([20, 3, 8]), json!([20, 3])),
    ] {
        let with_cp = electrum_tcp_call(&mut stream, "blockchain.block.headers", args.clone())
            .await
            .unwrap();
        let without = electrum_tcp_call(&mut stream, "blockchain.block.headers", bare)
            .await
            .unwrap();
        assert_eq!(with_cp, without, "{args}: no header returned, no proof");
    }
    for (method, args) in [
        ("blockchain.block.header", json!([9, 8])),
        ("blockchain.block.header", json!([5, 13])),
        ("blockchain.block.headers", json!([1, 3, 2])),
        ("blockchain.block.headers", json!([10, 5, 11])),
    ] {
        let err = electrum_tcp_call(&mut stream, method, args.clone())
            .await
            .unwrap_err();
        assert!(
            err.contains("cp_height") && err.contains("chain height 12"),
            "{method} {args}: {err}"
        );
    }

    let mut v16 = TcpStream::connect(handle.local_addr).await.unwrap();
    electrum_tcp_call(&mut v16, "server.version", json!(["c", "1.6"]))
        .await
        .unwrap();
    let list = electrum_tcp_call(&mut v16, "blockchain.block.headers", json!([1, 3, 8]))
        .await
        .unwrap();
    assert_eq!(list["headers"].as_array().map(Vec::len), Some(3), "{list}");
    assert_eq!(list["branch"], proof_of(8, 3)["branch"]);
    drop(stream);
    drop(v16);
    handle.shutdown().await;
}

/// Above `--max-sh-creates` with `--sh-totals`, the mempool stats count the
/// confirmed coins a pooled tx spends from that tx's prevouts, and match
/// the listunspent walk the same script gets with no cap. Without totals the
/// listunspent is refused.
#[test]
fn mempool_stats_over_the_cap_read_the_spenders_prevouts() {
    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let (_tip, _tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        params.coinbase_maturity() + 1,
        1,
    );
    let q = Arc::new(q);
    let hub = MempoolHub::open(dir.join("mempool"), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    hub.admit(&spend_coinbase(cbs[0], 1_000))
        .expect("accept spend");
    let sh = rbitcoin_store::script_hash(&[rbitcoin_primitives::OP_TRUE]);
    let stats = |q: &Query| {
        rbitcoin_net::joined_read(q, Some(&hub), |read| {
            rbitcoin_electrum::scripthash_mempool_stats_slot(read, &sh, &mut None)
        })
        .unwrap()
    };

    q.set_max_sh_creates(0);
    let walked = stats(&q).unwrap();
    assert_eq!(walked.spent_txo_count, 1, "{walked:?}");
    assert!(walked.spent_txo_sum > 0, "{walked:?}");
    q.set_max_sh_creates(2);
    let err = stats(&q).unwrap_err().to_string();
    assert!(err.contains("exceeds --max-sh-creates"), "{err}");
    q.set_sh_totals(true);
    assert_eq!(stats(&q).unwrap(), walked);
}

/// Above `--max-sh-creates` with `--sh-totals`, a pooled spend of a coin
/// whose parent is still in the pool but already in a block the view covers
/// counts once, as it does with no cap: the coin is confirmed at the view.
#[test]
fn mempool_stats_over_the_cap_count_a_spend_of_a_covered_pooled_parent() {
    const FEE: u64 = 1_000;
    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let maturity = params.coinbase_maturity();
    let (tip, tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        maturity + 1,
        1,
    );
    let q = Arc::new(q);
    let hub = MempoolHub::open(dir.join("mempool"), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let parent = spend_coinbase(cbs[0], FEE);
    let parent_id = parent.compute_txid();
    hub.admit(&parent).expect("accept parent");
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        tip_time + 600,
        maturity + 2,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![parent.clone()],
    );
    accept_and_connect_block(&q, &params, Height(maturity + 2), &block, Milestone::NONE).unwrap();
    let sh = rbitcoin_store::script_hash(&[rbitcoin_primitives::OP_TRUE]);
    assert!(
        rbitcoin_net::testutil::script_txs(&hub, &sh)
            .iter()
            .any(|row| row.txid == parent_id.to_byte_array()),
        "the covered parent stays in the pool when connect does not strip"
    );
    let child = tx_spending(parent_id, parent.output[0].value.to_sat() - FEE, &[0x51]);
    hub.admit(&child)
        .expect("accept spend of a covered parent that is still in the pool");
    let stats = |q: &Query| mempool_stats(q, &hub, &sh);

    q.set_max_sh_creates(0);
    let walked = stats(&q);
    assert_eq!(
        (walked.spent_txo_count, walked.spent_txo_sum),
        (1, parent.output[0].value.to_sat() as i64),
        "{walked:?}"
    );
    q.set_max_sh_creates(2);
    q.set_sh_totals(true);
    assert_eq!(stats(&q), walked);
}

/// Above `--max-sh-creates` with `--sh-totals`, the confirmed coins the
/// pooled txs of a script spend are read once per parent for the whole
/// request: two and then four pooled txs spending one parent read its body
/// once, and a tx that adds a second parent reads two. The stats match the
/// listunspent walk the same script gets with no cap. Outpoints of ten
/// parents read ten bodies, with the answers of the outpoint-by-outpoint
/// lookup, and a parent whose read fails ends the lookup with that error
/// after one read.
#[cfg(debug_assertions)]
#[test]
fn mempool_stats_over_the_cap_read_each_parent_once() {
    const FEE: u64 = 1_000;
    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let maturity = params.coinbase_maturity();
    let (tip, tip_time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        maturity + 10,
        10,
    );
    let pay = |cb: bitcoin::Txid, n: u64| {
        let mut tx = spend_coinbase(cb, 0);
        tx.output = (0..n)
            .map(|v| TxOut {
                value: Amount::from_sat(1_000_000 + v),
                script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
            })
            .collect();
        tx
    };
    let p1 = pay(cbs[0], 6);
    let p2 = pay(cbs[1], 1);
    let more: Vec<Transaction> = cbs[2..].iter().map(|cb| pay(*cb, 2)).collect();
    let mut txs = vec![p1.clone(), p2.clone()];
    txs.extend(more.iter().cloned());
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        tip_time + 600,
        maturity + 11,
        ScriptBuf::from_bytes(vec![0x51]),
        txs.clone(),
    );
    accept_and_connect_block(&q, &params, Height(maturity + 11), &block, Milestone::NONE).unwrap();
    let q = Arc::new(q);
    let hub = MempoolHub::open(dir.join("mempool"), Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let spend = |prevs: &[(&Transaction, u32)]| {
        let value: u64 = prevs
            .iter()
            .map(|(tx, v)| tx.output[*v as usize].value.to_sat())
            .sum();
        let mut tx = spend_coinbase(p1.compute_txid(), 0);
        tx.input = prevs
            .iter()
            .map(|(parent, vout)| TxIn {
                previous_output: OutPoint {
                    txid: parent.compute_txid(),
                    vout: *vout,
                },
                ..tx.input[0].clone()
            })
            .collect();
        tx.output[0].value = Amount::from_sat(value - FEE);
        tx
    };
    let sh = rbitcoin_store::script_hash(&[rbitcoin_primitives::OP_TRUE]);
    q.set_sh_totals(true);
    let stats_and_reads = || {
        q.set_max_sh_creates(0);
        let walked = mempool_stats(&q, &hub, &sh);
        q.set_max_sh_creates(2);
        let _budget = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_page_budget(u64::MAX);
        let _ = q.store().txs.sample_reset_body_decodes();
        let capped = mempool_stats(&q, &hub, &sh);
        let reads = q.store().txs.sample_reset_body_decodes();
        assert_eq!(capped, walked);
        (capped.spent_txo_count, capped.spent_txo_sum, reads)
    };
    let coin = |tx: &Transaction, v: usize| tx.output[v].value.to_sat() as i64;
    let mut want_sum = 0;
    for v in 0..2 {
        hub.admit(&spend(&[(&p1, v)])).expect("accept spend");
        want_sum += coin(&p1, v as usize);
    }
    assert_eq!(
        stats_and_reads(),
        (2, want_sum, 1),
        "two pooled txs, one parent"
    );
    for v in 2..4 {
        hub.admit(&spend(&[(&p1, v)])).expect("accept spend");
        want_sum += coin(&p1, v as usize);
    }
    assert_eq!(
        stats_and_reads(),
        (4, want_sum, 1),
        "four pooled txs, one parent"
    );
    hub.admit(&spend(&[(&p1, 4), (&p1, 5), (&p2, 0)]))
        .expect("accept spend of two parents");
    want_sum += coin(&p1, 4) + coin(&p1, 5) + coin(&p2, 0);
    assert_eq!(stats_and_reads(), (7, want_sum, 2), "a second parent");

    // Ten parents, outpoints interleaved across them.
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let mut prevs = Vec::new();
    for v in 0..6u32 {
        for tx in &txs {
            if (v as usize) < tx.output.len() {
                prevs.push((tx.compute_txid().to_byte_array(), v));
            }
        }
    }
    // The pooled txs bound the lookup, not the page budget, which a busy
    // script would pass until they are mined. More parents than
    // `--heavy-sh-creates` take the heavy turn.
    let txs_store = &q.store().txs;
    let _ = txs_store.sample_reset_outputs_at_calls();
    let _budget = rbitcoin_query::sh_spend_reader::set_sh_spend_reader_page_budget(4);
    q.set_heavy_sh_creates(9);
    let held = Arc::clone(&q.heavy_sh_join).try_acquire_owned().unwrap();
    let err = q.sh_confirmed_coins(&sh, &prevs, &view).unwrap_err();
    assert_eq!(err.to_string(), "heavy turn busy");
    drop(held);
    let coins = q.sh_confirmed_coins(&sh, &prevs, &view).unwrap();
    assert_eq!(txs_store.sample_reset_outputs_at_calls(), 10, "ten parents");
    let alone: Vec<Option<i64>> = prevs
        .iter()
        .map(|(txid, vout)| q.sh_confirmed_coin(&sh, txid, *vout, &view).unwrap())
        .collect();
    assert_eq!(coins, alone);
    assert_eq!(coins.iter().flatten().count(), prevs.len());

    // A parent whose read fails: one read, then its error.
    let p1_id = p1.compute_txid().to_byte_array();
    let p1_fk = q.tx_fk_by_txid(&p1_id).unwrap().unwrap();
    let prevs = [
        (p1_id, 0),
        (p1_id, 1),
        (p1_id, 2),
        (p2.compute_txid().to_byte_array(), 0),
    ];
    let refuse = &txs_store.refuse_outputs_at_fk;
    refuse.store(p1_fk.0, std::sync::atomic::Ordering::Relaxed);
    let _ = txs_store.sample_reset_outputs_at_calls();
    let err = q.sh_confirmed_coins(&sh, &prevs, &view).unwrap_err();
    assert_eq!(txs_store.sample_reset_outputs_at_calls(), 1, "{err}");
    assert_eq!(
        err.to_string(),
        "corrupt record: outputs read refused for a test"
    );
    refuse.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Electrum keeps `--max-sh-creates` for a script whose spend history is
/// complete: balance, listunspent and history are refused, while the
/// same unspent list on a thread holding the Esplora guard answers from
/// the spend index.
#[test]
fn a_done_script_stays_capped_on_electrum() {
    use rbitcoin_query::testutil::{fixture_header, fixture_pay};
    let (_dir, q) = tmp_store();
    let script = [0x51, 0x60];
    let (mut prev, mut parent) = (Fk::NULL, None);
    for h in 0u32..=12 {
        let txs = vec![fixture_pay(1000 + h, &script)];
        let hdr = fixture_header(h, 0, prev, parent, &txs);
        prev = q.connect_block(Height(h), &hdr, &txs).unwrap();
        parent = Some(hdr.hash);
    }
    q.set_max_sh_creates(10);
    q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    q.sh_spend_activate(
        rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle::default(),
        &stop,
    )
    .unwrap()
    .expect("scan ran");
    let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    let sh = rbitcoin_store::script_hash(&script);
    assert!(q.sh_spend_history(&sh).unwrap().unwrap().2, "history done");
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let served = {
        let _allow = rbitcoin_query::sh_spend_reader::allow_sh_spend_reader();
        q.scripthash_listunspent_in(&sh, &view).unwrap()
    };
    assert_eq!(served.len(), 13, "the Esplora guard reads the spend index");

    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let hex = electrum_scripthash_hex(&script);
    for method in [
        "blockchain.scripthash.get_balance",
        "blockchain.scripthash.listunspent",
        "blockchain.scripthash.get_history",
    ] {
        let mut conn = ElectrumConn::new();
        let err = dispatch_with_join(method, &json!([hex]), &q, &cfg, &params, None, &mut conn)
            .unwrap_err();
        assert!(
            err.contains("scripthash join exceeds --max-sh-creates (13 creates, cap 10)"),
            "{method}: {err}"
        );
    }
    q.set_max_sh_creates(0);
    let mut conn = ElectrumConn::new();
    let list = dispatch_with_join(
        "blockchain.scripthash.listunspent",
        &json!([hex]),
        &q,
        &cfg,
        &params,
        None,
        &mut conn,
    )
    .unwrap();
    assert_eq!(list.as_array().map(Vec::len), Some(13), "{list}");
}
