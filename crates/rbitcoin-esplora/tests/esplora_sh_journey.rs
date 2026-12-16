async fn cap_refuses_three_creates(q: &Query, app: &Router) {
    let h51 = hex_encode(script_hash(&[0x51]));
    q.set_max_sh_creates(2);
    let (st, body) = oneshot_http(app, get_with_client(&format!("/scripthash/{h51}"), "cap")).await;
    assert_eq!(st, 503, "{body}");
    assert!(
        body.contains("scripthash join exceeds --max-sh-creates (3 creates, cap 2)"),
        "{body}"
    );
    let (st, utxo) =
        oneshot_http(app, get_with_client(&format!("/scripthash/{h51}/utxo"), "cap")).await;
    assert_eq!(st, 503, "unpaged utxo stays capped: {utxo}");
    let (st, txs) = oneshot_http(app, get_with_client(&format!("/scripthash/{h51}/txs"), "cap")).await;
    assert_eq!(st, 200, "paged /txs is served above the cap: {txs}");
    let (st, page) = oneshot_http(
        app,
        get_with_client(&format!("/scripthash/{h51}/txs/chain"), "cap"),
    )
    .await;
    assert_eq!(st, 200, "paged chain is served above the cap: {page}");
    let rows: Value = serde_json::from_str(&page).unwrap();
    assert!(!rows.as_array().unwrap().is_empty(), "{page}");
    let (st, sum) = oneshot_http(
        app,
        get_with_client(&format!("/scripthash/{h51}/txs/summary"), "cap"),
    )
    .await;
    assert_eq!(st, 200, "paged summary is served above the cap: {sum}");
    q.set_max_sh_creates(0);
}

async fn casa_reuses_last_slot(app: &Router, cache: &Mutex<JoinCache>) {
    let sh = script_hash(&[0x51]);
    let h51 = hex_encode(sh);
    let (st, body) = oneshot_http(app, get_with_client(&format!("/scripthash/{h51}"), "casa")).await;
    assert_eq!(st, 200, "{body}");
    let info: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(info["chain_stats"]["tx_count"], 3);
    let (st, utxo) =
        oneshot_http(app, get_with_client(&format!("/scripthash/{h51}/utxo"), "casa")).await;
    assert_eq!(st, 200, "{utxo}");
    let utxos: Value = serde_json::from_str(&utxo).unwrap();
    assert_eq!(utxos.as_array().map(|a| a.len()), Some(3), "{utxo}");
    let (st, txs) =
        oneshot_http(app, get_with_client(&format!("/scripthash/{h51}/txs"), "casa")).await;
    assert_eq!(st, 200, "{txs}");
    assert_eq!(cache.lock().unwrap().last_sh_key("casa"), Some(sh));
}

async fn two_addresses_each_have_one_utxo(app: &Router, a1: &str, a2: &str) {
    let p1 = format!("/address/{a1}/utxo");
    let p2 = format!("/address/{a2}/utxo");
    let ((st1, b1), (st2, b2)) = tokio::join!(
        oneshot_http(app, get_with_client(&p1, "a")),
        oneshot_http(app, get_with_client(&p2, "b")),
    );
    assert_eq!(st1, 200, "{b1}");
    assert_eq!(st2, 200, "{b2}");
    let v1: Value = serde_json::from_str(&b1).unwrap();
    let v2: Value = serde_json::from_str(&b2).unwrap();
    assert_eq!(v1.as_array().map(|a| a.len()), Some(1), "{b1}");
    assert_eq!(v2.as_array().map(|a| a.len()), Some(1), "{b2}");
}

async fn last1_and_second_client(app: &Router, cache: &Mutex<JoinCache>, sh1: [u8; 32], sh2: [u8; 32]) {
    let h1hex = hex_encode(sh1);
    let h2hex = hex_encode(sh2);
    let (st, body) = oneshot_http(app, get_with_client(&format!("/scripthash/{h1hex}"), "c1")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(cache.lock().unwrap().last_sh_key("c1"), Some(sh1));
    let (st, body) =
        oneshot_http(app, get_with_client(&format!("/scripthash/{h1hex}/utxo"), "c1")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(cache.lock().unwrap().last_sh_key("c1"), Some(sh1));
    let (st, body) = oneshot_http(app, get_with_client(&format!("/scripthash/{h2hex}"), "c1")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        cache.lock().unwrap().last_sh_key("c1"),
        Some(sh2),
        "GET B replaces last-1"
    );
    let (st, body) = oneshot_http(app, get_with_client(&format!("/scripthash/{h1hex}"), "c2")).await;
    assert_eq!(st, 200, "{body}");
    {
        let g = cache.lock().unwrap();
        assert_eq!(g.last_sh_key("c1"), Some(sh2));
        assert_eq!(g.last_sh_key("c2"), Some(sh1));
    }
}

/// A newest wallet page does not store a full join. The next page recomputes
/// its window. `last_bulk` stays empty.
async fn bulk_page_leaves_wallet_slot_empty(
    app: &Router,
    cache: &Mutex<JoinCache>,
    sh1: [u8; 32],
    sh2: [u8; 32],
) {
    let h1hex = hex_encode(sh1);
    let h2hex = hex_encode(sh2);
    let t1 = block_hash_hex(&[
        0x11, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0xaa,
    ]);
    let t2 = block_hash_hex(&[
        0x22, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0xaa,
    ]);
    let body = serde_json::to_vec(&json!([&h1hex, &h2hex])).unwrap();
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/scripthashes/txs")
        .header("X-Rbitcoin-Client", "wallet")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.clone()))
        .unwrap();
    let (st, resp) = oneshot_http(app, req).await;
    assert_eq!(st, 200, "{resp}");
    let rows: Value = serde_json::from_str(&resp).unwrap();
    let ids: Vec<&str> = rows
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["txid"].as_str())
        .collect();
    assert_eq!(ids, vec![t2.as_str(), t1.as_str()], "{resp}");
    assert_eq!(cache.lock().unwrap().bulk_len("wallet"), 0);
    let req = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/scripthashes/txs?after_txid={t2}"))
        .header("X-Rbitcoin-Client", "wallet")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body))
        .unwrap();
    let (st, resp) = oneshot_http(app, req).await;
    assert_eq!(st, 200, "{resp}");
    let rows: Value = serde_json::from_str(&resp).unwrap();
    let ids: Vec<&str> = rows
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["txid"].as_str())
        .collect();
    assert_eq!(ids, vec![t1.as_str()], "{resp}");
    assert_eq!(cache.lock().unwrap().bulk_len("wallet"), 0);
}

fn pay_height(h: u32, spk: bitcoin::ScriptBuf) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = 0xaa;
    TxApply {
        tx: TxRecord { txid, version: 2, locktime: 0, input_count: 1, output_count: 1 },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1_0000_0000, spk.to_bytes())],
    }
}

async fn post_wallet_rows(
    app: &Router,
    path: &str,
    body: &[u8],
    after: Option<&str>,
) -> Vec<Value> {
    let uri = match after {
        Some(id) => format!("{path}?after_txid={id}"),
        None => path.to_string(),
    };
    let req = axum::http::Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("X-Rbitcoin-Client", "wallet")
        .body(axum::body::Body::from(body.to_vec()))
        .unwrap();
    let (st, resp) = oneshot_http(app, req).await;
    assert_eq!(st, 200, "{path}: {resp}");
    serde_json::from_str(&resp).unwrap()
}

fn row_txids(rows: &[Value]) -> Vec<&str> {
    rows.iter().filter_map(|v| v["txid"].as_str()).collect()
}

/// Script A has 30 creates, all newer than script B's 30. The merged
/// `/txs` page is 50: all of A and the front of B, then the rest of B. The
/// merged `/txs/summary` page is 5000, so it holds all 60, and a cursor
/// continues in the merged order. One script over the create cap still
/// returns 200 and leaves the wallet join slot empty.
#[tokio::test]
async fn multi_page_is_one_newest_window_per_script() {
    let (_a, spk_a) = regtest_p2wpkh();
    let (_b, spk_b) = regtest_p2wpkh_sk(9);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));
    let (dir, q) = temp_query("multi-window");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut parent = h0.hash;
    let mut older = Vec::new();
    let mut newer = Vec::new();
    for h in 1u32..=60 {
        let (header, cb) = coinbase(h, prev, Some(parent));
        let spk = if h <= 30 { spk_b.clone() } else { spk_a.clone() };
        let pay = pay_height(h, spk);
        let id = block_hash_hex(&pay.tx.txid);
        if h <= 30 {
            older.push(id);
        } else {
            newer.push(id);
        }
        prev = q.connect_block(Height(h), &header, &[cb, pay]).unwrap();
        parent = header.hash;
    }
    let a_new: Vec<&str> = newer.iter().rev().map(String::as_str).collect();
    let b_new: Vec<&str> = older.iter().rev().map(String::as_str).collect();

    q.set_max_sh_creates(100);
    let q = Arc::new(q);
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let app = app_with_join(Arc::clone(&q), Arc::clone(&cache), true);
    let body = serde_json::to_vec(&json!([sh_a, sh_b])).unwrap();

    #[cfg(debug_assertions)]
    let _ = q.store().txs.sample_reset_body_decodes();
    // `/txs` pages are 50 rows in all (no mempool here): A's 30 and the
    // front of B, then the rest of B.
    let mut txs1: Vec<&str> = a_new.clone();
    txs1.extend_from_slice(&b_new[..20]);
    let txs2: Vec<&str> = b_new[20..].to_vec();
    let rows = post_wallet_rows(&app, "/scripthashes/txs", &body, None).await;
    assert_eq!(row_txids(&rows), txs1);
    #[cfg(debug_assertions)]
    assert_eq!(
        q.store().txs.sample_reset_body_decodes(),
        50,
        "page 1 must reconstruct only the 50 surviving confirmed txs"
    );
    assert_eq!(cache.lock().unwrap().bulk_len("wallet"), 0);
    let rows = post_wallet_rows(&app, "/scripthashes/txs", &body, Some(txs1[49])).await;
    assert_eq!(row_txids(&rows), txs2);
    #[cfg(debug_assertions)]
    assert_eq!(
        q.store().txs.sample_reset_body_decodes(),
        10,
        "page 2 must reconstruct only the 10 surviving confirmed txs"
    );
    assert_eq!(cache.lock().unwrap().bulk_len("wallet"), 0);

    // `/txs/summary` pages are 5000 rows: all 60, then from a cursor the
    // rest of the merged order.
    let mut all: Vec<&str> = a_new.clone();
    all.extend_from_slice(&b_new);
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, None).await;
    assert_eq!(row_txids(&rows), all);
    assert!(rows.iter().all(|v| v["value"] == 1_0000_0000));
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, Some(all[24])).await;
    assert_eq!(row_txids(&rows), all[25..].to_vec());
    assert!(rows.iter().all(|v| v["value"] == 1_0000_0000));
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, Some(all[59])).await;
    assert!(row_txids(&rows).is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Shared confirmed batch transactions across many scripts are deduplicated
/// before wire reconstruction: each unique surviving tx is rebuilt once.
#[tokio::test]
async fn multi_shared_confirmed_tx_rebuilds_once() {
    let spks: Vec<bitcoin::ScriptBuf> = (1u8..=20).map(|k| regtest_p2wpkh_sk(k).1).collect();
    let shs: Vec<String> = spks
        .iter()
        .map(|spk| hex_encode(script_hash(spk.as_bytes())))
        .collect();
    let batch_pay = |mark: u8, first_val: u64, other_val: u64| {
        let mut txid = [0u8; 32];
        txid[0] = mark;
        txid[31] = 0xbb;
        let outputs: Vec<OutputRecord> = spks
            .iter()
            .enumerate()
            .map(|(i, spk)| {
                let value = if i == 0 { first_val } else { other_val };
                OutputRecord::unspent(value, spk.to_bytes())
            })
            .collect();
        TxApply {
            tx: TxRecord {
                txid,
                version: 2,
                locktime: 0,
                input_count: 1,
                output_count: outputs.len() as u32,
            },
            inputs: vec![InputRecord {
                prev_txid: [0u8; 32],
                parent: rbitcoin_store::InputParent::Coinbase,
                sequence: u32::MAX,
                script_sig: vec![],
                witness: vec![],
            }],
            outputs,
        }
    };
    let (dir, q) = temp_query("multi-shared-confirmed");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let old_tx = batch_pay(0x11, 111_000, 222_000);
    let old_id = block_hash_hex(&old_tx.tx.txid);
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    let prev = q.connect_block(Height(1), &h1, &[cb1, old_tx]).unwrap();
    let new_tx = batch_pay(0x22, 333_000, 444_000);
    let new_id = block_hash_hex(&new_tx.tx.txid);
    let (h2, cb2) = coinbase(2, prev, Some(h1.hash));
    q.connect_block(Height(2), &h2, &[cb2, new_tx]).unwrap();

    let q = Arc::new(q);
    let app = app_with_join(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())), true);
    let body = serde_json::to_vec(&shs).unwrap();

    #[cfg(debug_assertions)]
    {
        let _ = q.store().txs.sample_reset_body_decodes();
        let _ = q.store().txs.sample_reset_outputs_decoded();
    }
    let rows = post_wallet_rows(&app, "/scripthashes/txs", &body, None).await;
    assert_eq!(row_txids(&rows), vec![new_id.as_str(), old_id.as_str()]);
    #[cfg(debug_assertions)]
    {
        assert_eq!(
            q.store().txs.sample_reset_body_decodes(),
            2,
            "20 scripts sharing 2 txs must reconstruct each tx once"
        );
        assert_eq!(
            q.store().txs.sample_reset_outputs_decoded(),
            40,
            "20 outputs x 2 txs decoded once each"
        );
    }

    let rows = post_wallet_rows(&app, "/scripthashes/txs", &body, Some(&new_id)).await;
    assert_eq!(row_txids(&rows), vec![old_id.as_str()]);
    #[cfg(debug_assertions)]
    {
        assert_eq!(
            q.store().txs.sample_reset_body_decodes(),
            1,
            "cursor page must reconstruct only the surviving tx once"
        );
        assert_eq!(q.store().txs.sample_reset_outputs_decoded(), 20);
    }

    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, None).await;
    assert_eq!(row_txids(&rows), vec![new_id.as_str(), old_id.as_str()]);
    // One row per tx, its value summed over all 20 scripts, as electrs'
    // `summary_group`.
    assert_eq!(rows[0]["value"], 333_000 + 19 * 444_000);
    assert_eq!(rows[1]["value"], 111_000 + 19 * 222_000);
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, Some(&new_id)).await;
    assert_eq!(row_txids(&rows), vec![old_id.as_str()]);
    assert_eq!(rows[0]["value"], 111_000 + 19 * 222_000);

    let _ = std::fs::remove_dir_all(&dir);
}

fn same_height_pay(mark: u8, second: u8, spk: bitcoin::ScriptBuf) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0] = mark;
    txid[1] = second;
    txid[31] = 0xaa;
    let mut pay = pay_height(0, spk);
    pay.tx.txid = txid;
    pay
}

/// Same-height rows are newest first in block order, as electrs
/// (`tx_position` desc), and the next page continues from the last of
/// them. The txids sort neither in block order nor in its reverse, by
/// internal bytes or by display hex.
#[tokio::test]
async fn multi_page_same_height_follows_block_order() {
    let (_a, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let (dir, q) = temp_query("same-height-page");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let w = same_height_pay(0x10, 0x00, spk.clone());
    let c = same_height_pay(0x02, 0x00, spk.clone());
    let v = same_height_pay(0x01, 0xff, spk);
    // Block order w, v, c; newest first c, v, w.
    let ids = [c.tx.txid, v.tx.txid, w.tx.txid].map(|id| block_hash_hex(&id));
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    q.connect_block(Height(1), &h1, &[cb1, w, v, c]).unwrap();
    let q = Arc::new(q);
    let app = app_with_join(q, Arc::new(Mutex::new(JoinCache::default())), true);
    let body = serde_json::to_vec(&json!([sh])).unwrap();
    for path in ["/scripthashes/txs", "/scripthashes/txs/summary"] {
        let rows = post_wallet_rows(&app, path, &body, None).await;
        assert_eq!(row_txids(&rows), ids.iter().map(String::as_str).collect::<Vec<_>>(), "{path}");
        let rows = post_wallet_rows(&app, path, &body, Some(&ids[0])).await;
        assert_eq!(row_txids(&rows), vec![ids[1].as_str(), ids[2].as_str()], "{path} after the first");
        let rows = post_wallet_rows(&app, path, &body, Some(&ids[2])).await;
        assert!(row_txids(&rows).is_empty(), "{path} page 2: {rows:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A cursor of one script keeps the other script's rows older than it in
/// block order, at its own height too. Block 1 holds a1, b1, a2 at
/// positions 1 to 3; after b1 the merged page is a1, then block 0's rows.
/// The txids sort the other way, so a txid bound keeps a2 and drops a1.
#[tokio::test]
async fn multi_cursor_of_one_script_keeps_the_others_older_in_block_order() {
    let (addr_a, spk_a) = regtest_p2wpkh();
    let (addr_b, spk_b) = regtest_p2wpkh_sk(9);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));
    let (dir, q) = temp_query("multi-cursor-block-order");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let a0 = same_height_pay(0x40, 0x00, spk_a.clone());
    let a0_id = block_hash_hex(&a0.tx.txid);
    let prev = q.connect_block(Height(0), &h0, &[cb0, a0]).unwrap();
    let a1 = same_height_pay(0x30, 0x00, spk_a.clone());
    let b1 = same_height_pay(0x20, 0x00, spk_b);
    let a2 = same_height_pay(0x10, 0x00, spk_a);
    let [a1_id, b1_id, a2_id] = [a1.tx.txid, b1.tx.txid, a2.tx.txid].map(|id| block_hash_hex(&id));
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    q.connect_block(Height(1), &h1, &[cb1, a1, b1, a2]).unwrap();
    let q = Arc::new(q);
    let app = app_with_join(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())), true);
    let body = serde_json::to_vec(&json!([sh_a, sh_b])).unwrap();
    for path in ["/scripthashes/txs", "/scripthashes/txs/summary"] {
        let rows = post_wallet_rows(&app, path, &body, None).await;
        assert_eq!(
            row_txids(&rows),
            vec![a2_id.as_str(), b1_id.as_str(), a1_id.as_str(), a0_id.as_str()],
            "{path}"
        );
        let rows = post_wallet_rows(&app, path, &body, Some(&b1_id)).await;
        assert_eq!(row_txids(&rows), vec![a1_id.as_str(), a0_id.as_str()], "{path} after b1");
    }
    // electrs' path cursor on the summary posts (ordpool-electrs `9267405`
    // `src/rest.rs:1209-1224`): the same page as `?after_txid=`.
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    for path in ["/addresses/txs/summary", "/scripthashes/txs/summary"] {
        let body = if path.starts_with("/addresses") {
            serde_json::to_vec(&json!([addr_a.to_string(), addr_b.to_string()])).unwrap()
        } else {
            body.clone()
        };
        let (st, resp) = http_post(handle.local_addr, &format!("{path}/{b1_id}"), &body).await;
        assert_eq!(st, 200, "{path}/:last: {resp}");
        assert_eq!(txids_of(&resp), vec![a1_id.clone(), a0_id.clone()], "{path}/:last");
        let (st, resp) = http_post(handle.local_addr, &format!("{path}/zz"), &body).await;
        assert_eq!((st, resp.as_str()), (422, "after_txid not found"), "{path}/zz");
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Contract with ordpool-electrs 9267405 `summary_group`: one row per tx,
/// its value summed over every posted script (`collate_summaries`,
/// `src/new_index/schema.rs:656-753`). A tx paying 1 BTC to A and 2 BTC to
/// B is one row worth 3 BTC on `POST /scripthashes/txs/summary [A, B]`.
#[tokio::test]
async fn multi_summary_sums_a_shared_tx_over_the_scripts() {
    let (_a, spk_a) = regtest_p2wpkh();
    let (_b, spk_b) = regtest_p2wpkh_sk(9);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));
    let (dir, q) = temp_query("multi-summary-sum");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut both = same_height_pay(0x31, 0x00, spk_a.clone());
    both.outputs = vec![
        OutputRecord::unspent(1_0000_0000, spk_a.to_bytes()),
        OutputRecord::unspent(2_0000_0000, spk_b.to_bytes()),
    ];
    both.tx.output_count = 2;
    let id = block_hash_hex(&both.tx.txid);
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    q.connect_block(Height(1), &h1, &[cb1, both]).unwrap();
    let app = app_with_join(Arc::new(q), Arc::new(Mutex::new(JoinCache::default())), true);
    let body = serde_json::to_vec(&json!([sh_a, sh_b])).unwrap();
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, None).await;
    assert_eq!(row_txids(&rows), vec![id.as_str()]);
    assert_eq!(rows[0]["value"], 3_0000_0000, "{rows:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

async fn untrusted_header_is_ignored(q: Arc<Query>, sh1: [u8; 32]) {
    let h1hex = hex_encode(sh1);
    let public = Arc::new(Mutex::new(JoinCache::default()));
    let pub_app = app_with_join(Arc::clone(&q), Arc::clone(&public), false);
    let plain = axum::http::Request::builder()
        .uri(format!("/scripthash/{h1hex}"))
        .body(axum::body::Body::empty())
        .unwrap();
    let (st_plain, body_plain) = oneshot_http(&pub_app, plain).await;
    let (st, body) =
        oneshot_http(&pub_app, get_with_client(&format!("/scripthash/{h1hex}"), "ignored")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(st_plain, st);
    assert_eq!(
        body_plain, body,
        "public TCP does not read X-Rbitcoin-Client"
    );
    assert!(public.lock().unwrap().last_sh_key("ignored").is_none());

    let loopback = Arc::new(Mutex::new(JoinCache::default()));
    let lb_app = app_with_join(q, Arc::clone(&loopback), false);
    let mut req = get_with_client(&format!("/scripthash/{h1hex}"), "lb");
    req.extensions_mut()
        .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 1))));
    let (st, body) = oneshot_http(&lb_app, req).await;
    assert_eq!(st, 200, "{body}");
    assert!(
        loopback.lock().unwrap().last_sh_key("lb").is_none(),
        "loopback without join_header_trusted ignores X-Rbitcoin-Client"
    );
}

async fn template_cached_until_tip_moves(q: Arc<Query>, prev: Fk, parent: [u8; 32]) {
    let calls = Arc::new(AtomicU64::new(0));
    let c = Arc::clone(&calls);
    let qh = Arc::clone(&q);
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.block_template = Some(BlockTemplateFn(Arc::new(move || {
        let n = c.fetch_add(1, Ordering::Relaxed);
        let tip = qh.tip_height().expect("tip");
        let hash = qh.header_at_height(tip).unwrap().unwrap().1.hash;
        Ok(json!({
            "height": 1,
            "rules": ["segwit"],
            "previousblockhash": block_hash_hex(&hash),
            "gen": n,
        }))
    })));
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let (st, raw, body) = http_get_raw(handle.local_addr, "/block-template").await;
    assert_eq!(st, 200, "{body}");
    assert!(
        raw.to_ascii_lowercase().contains("cache-control: no-store"),
        "{raw}"
    );
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["height"], 1);
    assert_eq!(v["gen"], 0);
    let (st, again) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 200, "{again}");
    let again: Value = serde_json::from_str(&again).unwrap();
    assert_eq!(again["gen"], 0, "cached body stays the first template");
    assert_eq!(calls.load(Ordering::Relaxed), 1, "15s cache");
    let (h3, t3) = coinbase(3, prev, Some(parent));
    q.connect_block(Height(3), &h3, &[t3]).unwrap();
    let (st, _) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 200);
    assert_eq!(calls.load(Ordering::Relaxed), 2, "tip change invalidates");
    handle.shutdown().await;

    let mut cfg = EsploraConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.block_template = Some(BlockTemplateFn(Arc::new(|| Err("no hub".into()))));
    let handle = run_esplora(cfg, q, None).await.expect("listen");
    let (st, body) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains("no hub"), "{body}");
    handle.shutdown().await;
}

/// Core `getblocktemplate` reuse: a mempool change within 5 s keeps the
/// cached template. Concurrent misses share one build instead of each
/// running their own.
async fn template_build_is_shared_and_keeps_through_pool_churn() {
    let (dir, q) = temp_query("gbt-shared");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    let mp = Arc::new(rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap());
    let calls = Arc::new(AtomicU64::new(0));
    let c = Arc::clone(&calls);
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.block_template = Some(BlockTemplateFn(Arc::new(move || {
        let n = c.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(300));
        Ok(json!({"height": 1, "rules": ["segwit"], "gen": n}))
    })));
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&mp)))
        .await
        .expect("listen");
    let addr = handle.local_addr;
    let gets: Vec<_> = (0..8)
        .map(|_| tokio::spawn(async move { http_get(addr, "/block-template").await }))
        .collect();
    for g in gets {
        let (st, body) = g.await.unwrap();
        assert_eq!(st, 200, "{body}");
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1, "concurrent misses share one build");
    mp.note_template_update();
    let (st, body) = http_get(addr, "/block-template").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "a pool change within 5 s keeps the template"
    );
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A miss that waits for another request's build holds no store permit,
/// so a store read is served meanwhile. The builder drops its own permit
/// before selection, as the node's does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn template_waiter_holds_no_store_permit() {
    let (dir, q) = temp_query("gbt-waiter");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let mp = Arc::new(rbitcoin_net::MempoolHub::open(dir.join("mp"), Arc::clone(&q)).unwrap());
    let started = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let (s, g) = (Arc::clone(&started), Arc::clone(&gate));
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.block_template = Some(BlockTemplateFn(Arc::new(move || {
        rbitcoin_net::release_store_permit();
        s.notify_one();
        let (open, cv) = &*g;
        let mut open = open.lock().unwrap();
        while !*open {
            open = cv.wait(open).unwrap();
        }
        Ok(json!({"height": 1}))
    })));
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&mp)))
        .await
        .expect("listen");
    let addr = handle.local_addr;
    let leader = tokio::spawn(async move { http_get(addr, "/block-template").await });
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("the first request builds");
    let waiter = tokio::spawn(async move { http_get(addr, "/block-template").await });
    let deadline = Instant::now() + Duration::from_secs(5);
    while handle.admit.holding() < 2 {
        assert!(Instant::now() < deadline, "the second request was not admitted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Let the waiter reach the build lock.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let read = tokio::time::timeout(Duration::from_secs(3), http_get(addr, "/blocks")).await;
    {
        let (open, cv) = &*gate;
        *open.lock().unwrap() = true;
        cv.notify_all();
    }
    let (st, body) = read.expect("a store read waited behind a template waiter");
    assert_eq!(st, 200, "{body}");
    for r in [leader, waiter] {
        let (st, body) = r.await.unwrap();
        assert_eq!(st, 200, "{body}");
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn template_missing_tip_or_knob() {
    let (dir, empty) = temp_query("gbt-notip");
    let mut cfg = EsploraConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.block_template = Some(BlockTemplateFn(Arc::new(|| Ok(json!({"height": 1})))));
    let handle = run_esplora(cfg, Arc::new(empty), None)
        .await
        .expect("listen");
    let (st, body) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 503, "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);

    let (dir, q) = temp_query("gbt-404");
    let cfg = EsploraConfig::new("127.0.0.1:0".parse().unwrap());
    let handle = run_esplora(cfg, Arc::new(q), None)
        .await
        .expect("listen");
    let (st, body) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 404, "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Cap below the create count: chain stats stay 503, and `/txs` matches
/// `/txs/summary` including each row's net value. With `--sh-totals` and
/// the spend history filled, the stats answer the seeding refusal until
/// the background seed, then 200 with the body the uncapped node gives.
#[tokio::test]
async fn address_page_under_cap_matches_summary() {
    let (addr, spk) = regtest_p2wpkh();
    let script = script_hash(spk.as_bytes());
    let (dir, q) = temp_query("esplora-addr-page");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let pay0 = two_script_pay(0x11, spk.clone());
    let pay0_txid = pay0.tx.txid;
    let h0fk = q.connect_block(Height(0), &h0, &[cb0, pay0]).unwrap();
    let create0 = q.block_tx_fks(Height(0)).unwrap()[1];

    let (h1, cb1) = coinbase(1, h0fk, Some(h0.hash));
    let pay1 = two_script_pay(0x22, spk.clone());
    let pay1_txid = pay1.tx.txid;
    let h1fk = q.connect_block(Height(1), &h1, &[cb1, pay1]).unwrap();

    let (h2, cb2) = coinbase(2, h1fk, Some(h1.hash));
    let pay2 = two_script_pay(0x33, spk);
    let mut spend = two_script_pay(0x44, bitcoin::ScriptBuf::from_bytes(vec![0x00]));
    spend.inputs[0].prev_txid = pay0_txid;
    spend.inputs[0].parent = rbitcoin_store::InputParent::Prevout {
        create_fk: create0,
        vout: 0,
    };
    let spend_txid = spend.tx.txid;
    let pay2_txid = pay2.tx.txid;
    q.connect_block(Height(2), &h2, &[cb2, pay2, spend]).unwrap();
    q.set_max_sh_creates(2);

    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 503, "{body}");
    assert!(
        body.contains("scripthash join exceeds --max-sh-creates"),
        "{body}"
    );

    let (st, txs_body) = http_get(handle.local_addr, &format!("/address/{addr}/txs")).await;
    assert_eq!(st, 200, "{txs_body}");
    let (st, sum_body) = http_get(handle.local_addr, &format!("/address/{addr}/txs/summary")).await;
    assert_eq!(st, 200, "{sum_body}");
    let txs: Vec<Value> = serde_json::from_str(&txs_body).unwrap();
    let sums: Vec<Value> = serde_json::from_str(&sum_body).unwrap();
    let txids: Vec<&str> = txs.iter().map(|v| v["txid"].as_str().unwrap()).collect();
    let sum_ids: Vec<&str> = sums.iter().map(|v| v["txid"].as_str().unwrap()).collect();
    assert_eq!(txids, sum_ids);
    assert_eq!(
        txids,
        vec![
            block_hash_hex(&spend_txid),
            block_hash_hex(&pay2_txid),
            block_hash_hex(&pay1_txid),
            block_hash_hex(&pay0_txid),
        ]
    );
    assert_eq!(sums[0]["value"], -1_0000_0000);
    assert_eq!(sums[1]["value"], 1_0000_0000);
    assert_eq!(sums[2]["value"], 1_0000_0000);
    assert_eq!(sums[3]["value"], 1_0000_0000);

    q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    q.sh_spend_activate(rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    q.set_sh_totals(true);
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(
        (st, body.as_str()),
        (503, rbitcoin_store::error::SH_TOTALS_SEEDING)
    );
    let seeded = q
        .sh_totals_seed_next(Default::default(), &mut NoPace)
        .unwrap();
    assert_eq!(seeded, Some(script));
    let (st, kept) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "{kept}");
    q.set_sh_totals(false);
    q.set_max_sh_creates(0);
    let (st, joined) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "{joined}");
    assert_eq!(kept, joined, "same body as the uncapped join");
    let stats: Value = serde_json::from_str(&kept).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 3, "{kept}");
    assert_eq!(stats["chain_stats"]["spent_txo_count"], 1, "{kept}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The coinbase and header of a second block at `h` on the same parent as
/// [`coinbase`]'s: another coinbase txid and nonce, so another block hash.
fn competing_coinbase(h: u32, prev: Fk, parent_hash: [u8; 32]) -> (HeaderRecord, TxApply) {
    let (mut header, mut cb) = coinbase(h, prev, Some(parent_hash));
    cb.tx.txid[30] = 0x0b;
    header.nonce = h + 0x0b00_0000;
    header.merkle_root = rbitcoin_store::merkle_root_from_txids(&[cb.tx.txid]);
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent_hash,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    (header, cb)
}

/// Block A at height 4 pays the script in `kept` and in `stale_only`; a
/// reorg replaces A by block B at height 4 that confirms `kept` again and
/// pays the script in `fresh`, not in `stale_only`. `chain_stats` count
/// `kept` once and `stale_only` never, from the uncapped join and from the
/// kept totals (`--sh-totals`, seeded while A was the tip), and `/txs` lists
/// each confirmed transaction once.
#[tokio::test]
async fn a_replaced_block_leaves_no_output_in_the_chain_stats() {
    let (addr, spk) = regtest_p2wpkh();
    let script = script_hash(spk.as_bytes());
    let (dir, q) = temp_query("esplora-replaced-block-stats");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut parent = h0.hash;
    for (h, tag) in [(1u32, 0x11u8), (2, 0x22), (3, 0x33)] {
        let (header, cb) = coinbase(h, prev, Some(parent));
        prev = q
            .connect_block(Height(h), &header, &[cb, two_script_pay(tag, spk.clone())])
            .unwrap();
        parent = header.hash;
    }
    let (prev3, parent3) = (prev, parent);
    let kept = two_script_pay(0x44, spk.clone());
    let stale_only = two_script_pay(0x55, spk.clone());
    let fresh = two_script_pay(0x66, spk.clone());
    let (kept_txid, stale_txid, fresh_txid) = (kept.tx.txid, stale_only.tx.txid, fresh.tx.txid);
    let (block_a, cb_a) = coinbase(4, prev3, Some(parent3));
    q.connect_block(Height(4), &block_a, &[cb_a, kept.clone(), stale_only])
        .unwrap();

    // Kept totals above a cap of 2, seeded with A on the chain.
    q.set_max_sh_creates(2);
    q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    q.sh_spend_activate(rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    q.set_sh_totals(true);
    assert!(q.sh_totals.queue_seed(&script), "queued");
    let seeded = q
        .sh_totals_seed_next(Default::default(), &mut NoPace)
        .unwrap();
    assert_eq!(seeded, Some(script));
    let with_a = q.sh_totals.snapshot().records.get(&script).cloned().expect("kept");
    assert_eq!(
        (with_a.tx_count, with_a.funded_txo_count),
        (5, 5),
        "A on the chain: blocks 1..=3, kept, stale_only"
    );

    q.disconnect_tip().unwrap();
    let (block_b, cb_b) = competing_coinbase(4, prev3, parent3);
    assert_ne!(block_b.hash, block_a.hash);
    q.connect_block(Height(4), &block_b, &[cb_b, kept, fresh])
        .unwrap();

    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let (st, from_kept) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "{from_kept}");
    q.set_sh_totals(false);
    q.set_max_sh_creates(0);
    let (st, joined) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "{joined}");
    for (label, body) in [("kept totals", &from_kept), ("join", &joined)] {
        let stats: Value = serde_json::from_str(body).unwrap();
        let chain = &stats["chain_stats"];
        assert_eq!(chain["tx_count"], 5, "{label}: {body}");
        assert_eq!(chain["funded_txo_count"], 5, "{label}: {body}");
        assert_eq!(chain["funded_txo_sum"], 5_0000_0000u64, "{label}: {body}");
        assert_eq!(chain["spent_txo_count"], 0, "{label}: {body}");
        assert_eq!(chain["spent_txo_sum"], 0, "{label}: {body}");
    }
    assert_eq!(from_kept, joined, "same body as the uncapped join");

    let (st, txs_body) = http_get(handle.local_addr, &format!("/address/{addr}/txs")).await;
    assert_eq!(st, 200, "{txs_body}");
    let txids = page_txids(&txs_body);
    assert_eq!(
        txids.iter().filter(|t| **t == block_hash_hex(&kept_txid)).count(),
        1,
        "{txs_body}"
    );
    assert!(txids.contains(&block_hash_hex(&fresh_txid)), "{txs_body}");
    assert!(!txids.contains(&block_hash_hex(&stale_txid)), "{txs_body}");
    assert_eq!(txids.len(), 5, "{txs_body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Above `--max-sh-creates` with a complete spend history, the paged
/// address and scripthash routes answer from the spend index with the body
/// the uncapped node gives, page after page. Without the index the same
/// page is refused.
#[tokio::test]
async fn paged_routes_above_the_cap_answer_from_the_spend_index() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let (dir, q) = temp_query("esplora-sh-spend-reader");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut parent = h0.hash;
    let mut pays = Vec::new();
    for h in 1u32..=30 {
        let (header, cb) = coinbase(h, prev, Some(parent));
        let pay = pay_height(h, spk.clone());
        pays.push(pay.tx.txid);
        prev = q.connect_block(Height(h), &header, &[cb, pay]).unwrap();
        parent = header.hash;
    }
    // 30 creates and the 2 spenders below: above the cap of 14 and at the
    // reader's bound for it, 32 entries.
    q.set_max_sh_creates(14);
    q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    q.sh_spend_activate(rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    // Spends after the scan: two inputs of the script in one tx at 31, one
    // at 32.
    for (h, spent) in [(31u32, vec![0usize, 1]), (32, vec![2])] {
        let (header, cb) = coinbase(h, prev, Some(parent));
        let mut spend = pay_height(h + 1000, bitcoin::ScriptBuf::from_bytes(vec![0x00]));
        spend.inputs = spent
            .iter()
            .map(|i| {
                let fk = q.tx_fk_by_txid(&pays[*i]).unwrap().unwrap();
                InputRecord {
                    prev_txid: pays[*i],
                    parent: rbitcoin_store::InputParent::Prevout { create_fk: fk, vout: 0 },
                    sequence: u32::MAX,
                    script_sig: vec![],
                    witness: vec![],
                }
            })
            .collect();
        spend.tx.input_count = spend.inputs.len() as u32;
        prev = q.connect_block(Height(h), &header, &[cb, spend]).unwrap();
        parent = header.hash;
    }
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    assert!(
        q.sh_spend_history(&script_hash(spk.as_bytes())).unwrap().unwrap().2,
        "history done"
    );

    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let paths = |last: Option<&str>| -> Vec<String> {
        match last {
            None => vec![
                format!("/address/{addr}/txs"),
                format!("/address/{addr}/txs/chain"),
                format!("/address/{addr}/txs/summary"),
                format!("/scripthash/{sh}/txs"),
                format!("/scripthash/{sh}/txs/chain"),
                format!("/scripthash/{sh}/txs/summary"),
            ],
            Some(t) => vec![
                format!("/address/{addr}/txs/chain/{t}"),
                format!("/address/{addr}/txs?after_txid={t}"),
                format!("/scripthash/{sh}/txs/chain/{t}"),
                format!("/scripthash/{sh}/txs/summary?after_txid={t}"),
            ],
        }
    };
    let get_all = |cap: u32, last: Option<String>| {
        let q = Arc::clone(&q);
        let paths = paths(last.as_deref());
        let addr = handle.local_addr;
        async move {
            q.set_max_sh_creates(cap);
            let mut out = Vec::new();
            for p in paths {
                let (st, body) = http_get(addr, &p).await;
                out.push((p, st, body));
            }
            out
        }
    };
    let mut last: Option<String> = None;
    let mut pages = 0;
    loop {
        let read = get_all(14, last.clone()).await;
        let joined = get_all(0, last.clone()).await;
        for ((p, st, body), (_, jst, jbody)) in read.iter().zip(&joined) {
            assert_eq!(*st, 200, "{p}: {body}");
            assert_eq!(*jst, 200, "{p}: {jbody}");
            assert_eq!(body, jbody, "{p}");
        }
        // The cursor walks `/txs/chain`: 25 rows a page (`/txs` is 50).
        let chain = if last.is_none() { 1 } else { 0 };
        let rows: Vec<Value> = serde_json::from_str(&read[chain].2).unwrap();
        pages += 1;
        let Some(tail) = rows.last() else {
            break;
        };
        last = Some(tail["txid"].as_str().unwrap().to_string());
    }
    assert_eq!(pages, 3, "25 rows, then 7, then none");

    q.set_max_sh_creates(14);
    q.set_sh_spend_index(false).unwrap();
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}/txs?limit=25")).await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains("scripthash join exceeds --max-sh-creates"), "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// What [`tracked_address`] built.
struct Tracked {
    dir: rbitcoin_query::testutil::TempDir,
    q: Query,
    /// The last block's fk and hash, and its height.
    tip: (Fk, [u8; 32], u32),
}

/// The path of the page after a txid, ending in `?` or `&`.
type AfterPath = Box<dyn Fn(&str) -> String>;

/// A chain paying `spk` once in each of blocks 1..=`pays`, the spend
/// index on with `cap` as `--max-sh-creates`, then one block spending two
/// of those outputs in one tx and one spending a third (both live), and
/// the history filled.
fn tracked_address(label: &str, spk: &bitcoin::ScriptBuf, pays: u32, cap: u32) -> Tracked {
    let (dir, q) = temp_query(label);
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut parent = h0.hash;
    let mut txids = Vec::new();
    for h in 1u32..=pays {
        let (header, cb) = coinbase(h, prev, Some(parent));
        let pay = pay_height(h, spk.clone());
        txids.push(pay.tx.txid);
        prev = q.connect_block(Height(h), &header, &[cb, pay]).unwrap();
        parent = header.hash;
    }
    q.set_max_sh_creates(cap);
    q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    q.sh_spend_activate(rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    let mut tip = pays;
    for spent in [vec![0usize, 1], vec![2]] {
        tip += 1;
        let (header, cb) = coinbase(tip, prev, Some(parent));
        let mut spend = pay_height(tip + 1000, bitcoin::ScriptBuf::from_bytes(vec![0x00]));
        spend.inputs = spent
            .iter()
            .map(|i| {
                let fk = q.tx_fk_by_txid(&txids[*i]).unwrap().unwrap();
                InputRecord {
                    prev_txid: txids[*i],
                    parent: rbitcoin_store::InputParent::Prevout { create_fk: fk, vout: 0 },
                    sequence: u32::MAX,
                    script_sig: vec![],
                    witness: vec![],
                }
            })
            .collect();
        spend.tx.input_count = spend.inputs.len() as u32;
        prev = q.connect_block(Height(tip), &header, &[cb, spend]).unwrap();
        parent = header.hash;
    }
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    assert!(
        q.sh_spend_history(&script_hash(spk.as_bytes())).unwrap().unwrap().2,
        "history done"
    );
    Tracked {
        dir,
        q,
        tip: (prev, parent, tip),
    }
}

/// The txids of a page body: full transactions or summary rows.
fn page_txids(body: &str) -> Vec<String> {
    let rows: Vec<Value> = serde_json::from_str(body).unwrap_or_else(|_| panic!("{body}"));
    rows.iter()
        .map(|r| r["txid"].as_str().unwrap().to_string())
        .collect()
}

/// `limit` out of range, not a decimal integer, or an `order` other than
/// `asc` and `desc` is 400 with the reason, on every paged route. Without
/// the parameters, and with `order=desc` or `limit` at the default page
/// (50 on `/txs`, 5000 on `/txs/summary`, 25 on `/txs/chain`), the body is
/// the electrs page.
#[tokio::test]
async fn limit_and_order_are_validated_and_default_to_the_esplora_page() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let Tracked { dir, q, .. } = tracked_address("esplora-page-params", &spk, 28, 14);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let last = block_hash_hex(&pay_height(21, spk.clone()).tx.txid);
    let txs_routes = [
        format!("/address/{addr}/txs"),
        format!("/address/{addr}/txs/chain"),
        format!("/address/{addr}/txs/chain/{last}"),
        format!("/scripthash/{sh}/txs"),
        format!("/scripthash/{sh}/txs/chain"),
        format!("/scripthash/{sh}/txs/chain/{last}"),
    ];
    let summary_routes = [
        format!("/address/{addr}/txs/summary"),
        format!("/address/{addr}/txs/summary/{last}"),
        format!("/scripthash/{sh}/txs/summary"),
        format!("/scripthash/{sh}/txs/summary/{last}"),
    ];
    for (routes, max) in [(&txs_routes[..], 1000usize), (&summary_routes[..], 5000)] {
        let range = format!("limit must be an integer from 1 to {max}");
        for r in routes {
            for bad in ["0", "-1", "%2B5", "abc", "", "2.5", &(max + 1).to_string()] {
                let (st, body) = http_get(handle.local_addr, &format!("{r}?limit={bad}")).await;
                assert_eq!((st, body.as_str()), (400, range.as_str()), "{r}?limit={bad}");
            }
            for bad in ["up", "", "ASC", "descending"] {
                let (st, body) = http_get(handle.local_addr, &format!("{r}?order={bad}")).await;
                assert_eq!(
                    (st, body.as_str()),
                    (400, "order must be asc or desc"),
                    "{r}?order={bad}"
                );
            }
            let (st, plain) = http_get(handle.local_addr, r).await;
            assert_eq!(st, 200, "{r}: {plain}");
            // `/txs` is 50 rows in all (no mempool here), `/txs/summary`
            // 5000, `/txs/chain` 25.
            let page = if r.ends_with("/txs") {
                50
            } else if r.contains("/txs/summary") {
                5000
            } else {
                25
            };
            let limit = format!("limit={page}");
            let both = format!("limit={page}&order=desc");
            for same in ["order=desc", limit.as_str(), both.as_str()] {
                let (st, body) = http_get(handle.local_addr, &format!("{r}?{same}")).await;
                assert_eq!(st, 200, "{r}?{same}: {body}");
                assert_eq!(body, plain, "{r}?{same}");
            }
            let (st, body) = http_get(handle.local_addr, &format!("{r}?limit={max}")).await;
            assert_eq!(st, 200, "{r}?limit={max}: {body}");
        }
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every paged route walked with `limit` in both orders, below the cap
/// (the join) and above it (the spend index): each page above the cap is
/// the page below it, the oldest-first walk is the newest-first walk
/// reversed, and each walk is the whole history once, across the history
/// and the live list. A block paying the address between two requests
/// adds its row to the end of an oldest-first walk and leaves a
/// newest-first walk without it, with no row twice and none missing.
#[tokio::test]
async fn limit_and_order_walk_the_whole_history_in_both_directions() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    // 28 creates and 2 spenders: above the cap of 14, under the reader's
    // bound of 32 entries with one more create.
    let Tracked {
        dir,
        q,
        tip: (mut prev, mut parent, mut tip),
    } = tracked_address("esplora-page-walk", &spk, 28, 14);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    // (first page, page after a txid, extra query) per route.
    let routes: Vec<(String, AfterPath)> = vec![
        (format!("/address/{addr}/txs"), {
            let a = addr.to_string();
            Box::new(move |t: &str| format!("/address/{a}/txs?after_txid={t}&"))
        }),
        (format!("/address/{addr}/txs/chain"), {
            let a = addr.to_string();
            Box::new(move |t: &str| format!("/address/{a}/txs/chain/{t}?"))
        }),
        (format!("/address/{addr}/txs/summary"), {
            let a = addr.to_string();
            Box::new(move |t: &str| format!("/address/{a}/txs/summary/{t}?"))
        }),
        (format!("/scripthash/{sh}/txs"), {
            let h = sh.clone();
            Box::new(move |t: &str| format!("/scripthash/{h}/txs?after_txid={t}&"))
        }),
        (format!("/scripthash/{sh}/txs/chain"), {
            let h = sh.clone();
            Box::new(move |t: &str| format!("/scripthash/{h}/txs/chain/{t}?"))
        }),
        (format!("/scripthash/{sh}/txs/summary"), {
            let h = sh.clone();
            Box::new(move |t: &str| format!("/scripthash/{h}/txs/summary?after_txid={t}&"))
        }),
    ];
    let get = |path: String, cap: u32| {
        let q = Arc::clone(&q);
        let a = handle.local_addr;
        async move {
            q.set_max_sh_creates(cap);
            let (st, body) = http_get(a, &path).await;
            assert_eq!(st, 200, "{path} cap {cap}: {body}");
            body
        }
    };
    let (_, all) = http_get(
        handle.local_addr,
        &format!("/scripthash/{sh}/txs/summary?limit=5000"),
    )
    .await;
    let newest_first = page_txids(&all);
    assert_eq!(newest_first.len(), 28 + 2);
    let mut oldest_first = newest_first.clone();
    oldest_first.reverse();
    for (first, after) in &routes {
        for k in [1usize, 4, 7, 30] {
            for (order, want) in [("desc", &newest_first), ("asc", &oldest_first)] {
                let mut walked: Vec<String> = Vec::new();
                let mut path = format!("{first}?limit={k}&order={order}");
                loop {
                    let read = get(path.clone(), 14).await;
                    let joined = get(path.clone(), 0).await;
                    assert_eq!(read, joined, "{path}");
                    let page = page_txids(&read);
                    assert!(page.len() <= k, "{path}");
                    let Some(last) = page.last().cloned() else {
                        break;
                    };
                    walked.extend(page);
                    path = format!("{}limit={k}&order={order}", after(&last));
                }
                assert_eq!(&walked, want, "{first} k={k} order={order}");
            }
        }
    }

    // A block paying the address between the second and third request of
    // each walk: 30 creates and 2 spenders at the end, the reader's bound.
    let mut new_rows = Vec::new();
    let mut walks = Vec::new();
    for order in ["asc", "desc"] {
        let (first, after) = &routes[1];
        let mut walked: Vec<String> = Vec::new();
        let mut path = format!("{first}?limit=4&order={order}");
        let mut requests = 0;
        loop {
            if requests == 2 {
                tip += 1;
                let (header, cb) = coinbase(tip, prev, Some(parent));
                let pay = pay_height(tip, spk.clone());
                new_rows.push(block_hash_hex(&pay.tx.txid));
                prev = q.connect_block(Height(tip), &header, &[cb, pay]).unwrap();
                parent = header.hash;
            }
            let body = get(path.clone(), 14).await;
            requests += 1;
            let page = page_txids(&body);
            let Some(last) = page.last().cloned() else {
                break;
            };
            walked.extend(page);
            path = format!("{}limit=4&order={order}", after(&last));
        }
        walks.push(walked);
    }
    let mut want_asc = oldest_first.clone();
    want_asc.push(new_rows[0].clone());
    assert_eq!(walks[0], want_asc, "asc ends on the new row");
    let mut want_desc = vec![new_rows[0].clone()];
    want_desc.extend(newest_first.iter().cloned());
    assert_eq!(
        walks[1], want_desc,
        "desc keeps the rows older than its cursor, without the newer block"
    );
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `offset` on `/txs/chain` of an address and a scripthash, in both
/// orders: above the cap (the spend index) and below it (the join) every
/// page is the `limit` rows after `offset` of the whole history, and past
/// the end it is empty. An `offset` that is not a decimal integer from 0
/// to the bound at the node's `--max-sh-creates` is 400 naming the bound,
/// and one beside a path cursor is 400. With `--sh-unspent` the bound is
/// `u64::MAX`, and an offset past the end is `[]`.
#[tokio::test]
async fn offset_pages_are_the_slices_of_the_whole_history_in_both_orders() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let Tracked { dir, q, .. } = tracked_address("esplora-page-offset", &spk, 28, 14);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let a = handle.local_addr;
    let (_, all) = http_get(a, &format!("/scripthash/{sh}/txs/summary?limit=5000")).await;
    let newest_first = page_txids(&all);
    assert_eq!(newest_first.len(), 28 + 2);
    let mut oldest_first = newest_first.clone();
    oldest_first.reverse();
    let routes = [
        format!("/address/{addr}/txs/chain"),
        format!("/scripthash/{sh}/txs/chain"),
    ];
    for r in &routes {
        for k in [1usize, 4, 7] {
            for (order, want) in [("desc", &newest_first), ("asc", &oldest_first)] {
                for offset in 0..=want.len() + 1 {
                    let path = format!("{r}?limit={k}&order={order}&offset={offset}");
                    let mut bodies = Vec::new();
                    for cap in [14, 0] {
                        q.set_max_sh_creates(cap);
                        let (st, body) = http_get(a, &path).await;
                        assert_eq!(st, 200, "{path} cap {cap}: {body}");
                        bodies.push(body);
                    }
                    assert_eq!(bodies[0], bodies[1], "{path}: index and join");
                    let rows: Vec<String> = want.iter().skip(offset).take(k).cloned().collect();
                    assert_eq!(page_txids(&bodies[0]), rows, "{path}");
                }
            }
        }
    }

    q.set_max_sh_creates(14);
    let max = rbitcoin_query::sh_spend_reader::sh_history_offset_max(14);
    assert_eq!(max, 14 * 3 * 814);
    let range = format!("offset must be an integer from 0 to {max}");
    let last = &newest_first[3];
    for r in &routes {
        for bad in ["-1", "%2B5", "abc", "", "2.5", &(max + 1).to_string()] {
            let (st, body) = http_get(a, &format!("{r}?offset={bad}")).await;
            assert_eq!((st, body.as_str()), (400, range.as_str()), "{r}?offset={bad}");
        }
        let (st, body) = http_get(a, &format!("{r}?offset={max}")).await;
        assert_eq!((st, body.as_str()), (200, "[]"), "{r}?offset={max}");
        let (st, body) = http_get(a, &format!("{r}/{last}?offset=1")).await;
        assert_eq!(
            (st, body.as_str()),
            (400, "offset does not combine with a cursor"),
            "{r}/{last}?offset=1"
        );
    }

    // With `--sh-unspent` any u64 offset is a page: past the last row it
    // is `[]`, in both orders.
    q.set_sh_unspent(true, u64::MAX);
    let range = format!("offset must be an integer from 0 to {}", u64::MAX);
    for r in &routes {
        for order in ["desc", "asc"] {
            for off in [max + 1, 10 * max, u64::MAX] {
                let path = format!("{r}?order={order}&offset={off}");
                let (st, body) = http_get(a, &path).await;
                assert_eq!((st, body.as_str()), (200, "[]"), "{path}");
            }
            let path = format!("{r}?order={order}&offset=2&limit=3");
            let (st, body) = http_get(a, &path).await;
            assert_eq!(st, 200, "{path}: {body}");
            let want = if order == "desc" { &newest_first } else { &oldest_first };
            assert_eq!(page_txids(&body), want[2..5].to_vec(), "{path}");
        }
        for bad in ["-1", "abc", "18446744073709551616"] {
            let (st, body) = http_get(a, &format!("{r}?offset={bad}")).await;
            assert_eq!((st, body.as_str()), (400, range.as_str()), "{r}?offset={bad}");
        }
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// With a mempool tx paying the address, `/txs?order=asc` pages the
/// confirmed history only, as `/txs/chain?order=asc` does, while the
/// default `/txs` keeps the mempool row in front.
#[tokio::test]
async fn oldest_first_txs_leaves_the_mempool_rows_to_txs_mempool() {
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    let (addr, spk) = regtest_p2wpkh();
    let Tracked {
        dir,
        q,
        tip: (mut prev, mut parent, tip),
    } = tracked_address("esplora-asc-mempool", &spk, 28, 14);
    // Coinbase maturity for the spend of block 1's coinbase below.
    for h in tip + 1..=tip + 100 {
        let (header, cb) = coinbase(h, prev, Some(parent));
        prev = q.connect_block(Height(h), &header, &[cb]).unwrap();
        parent = header.hash;
    }
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&hub)))
        .await
        .expect("listen");
    let mut cb1 = [0u8; 32];
    cb1[0..4].copy_from_slice(&1u32.to_le_bytes());
    cb1[31] = 0xcb;
    let pay = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: bitcoin::Txid::from_byte_array(cb1),
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50_0000_0000 - 1_000),
            script_pubkey: spk.clone(),
        }],
    };
    let (st, body) = http_post(handle.local_addr, "/tx", serialize_hex(&pay).as_bytes()).await;
    assert_eq!(st, 200, "POST /tx: {body}");
    let pending = body;
    let (st, plain) = http_get(handle.local_addr, &format!("/address/{addr}/txs")).await;
    assert_eq!(st, 200, "{plain}");
    assert_eq!(page_txids(&plain)[0], pending, "the mempool row leads /txs");
    for k in [4usize, 25] {
        let (st, txs) =
            http_get(handle.local_addr, &format!("/address/{addr}/txs?order=asc&limit={k}")).await;
        assert_eq!(st, 200, "{txs}");
        let (st, chain) = http_get(
            handle.local_addr,
            &format!("/address/{addr}/txs/chain?order=asc&limit={k}"),
        )
        .await;
        assert_eq!(st, 200, "{chain}");
        assert_eq!(txs, chain, "k={k}");
        assert!(!page_txids(&txs).contains(&pending), "k={k}");
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Above `--max-sh-creates` with a complete spend history, `/utxo` and the
/// stats of the address and the scripthash answer from the spend index
/// with the body the uncapped node gives. `--utxos-limit` refuses a longer
/// unspent list with 400 and electrs' `TooManyUtxos` text, before and
/// after the mempool is laid over it, and only above the cap.
#[tokio::test]
async fn utxo_and_stats_above_the_cap_answer_from_the_spend_index() {
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let Tracked {
        dir,
        q,
        tip: (mut prev, mut parent, tip),
    } = tracked_address("esplora-utxo-reader", &spk, 28, 14);
    // Coinbase maturity for the pooled spend of block 1's coinbase below.
    for h in tip + 1..=tip + 100 {
        let (header, cb) = coinbase(h, prev, Some(parent));
        prev = q.connect_block(Height(h), &header, &[cb]).unwrap();
        parent = header.hash;
    }
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&hub)))
        .await
        .expect("listen");
    let at = handle.local_addr;
    let utxo_routes = [format!("/address/{addr}/utxo"), format!("/scripthash/{sh}/utxo")];
    let routes: Vec<String> = utxo_routes
        .iter()
        .cloned()
        .chain([format!("/address/{addr}"), format!("/scripthash/{sh}")])
        .collect();
    let get_all = |cap: u32| {
        let q = Arc::clone(&q);
        let routes = routes.clone();
        async move {
            q.set_max_sh_creates(cap);
            let mut out = Vec::new();
            for p in routes {
                out.push(http_get(at, &p).await);
            }
            q.set_max_sh_creates(14);
            out
        }
    };
    let read = get_all(14).await;
    let joined = get_all(0).await;
    for ((p, (st, body)), (jst, jbody)) in routes.iter().zip(&read).zip(&joined) {
        assert_eq!(*st, 200, "{p}: {body}");
        assert_eq!(*jst, 200, "{p}: {jbody}");
        assert_eq!(body, jbody, "{p}");
    }
    let utxos: Vec<Value> = serde_json::from_str(&read[0].1).unwrap();
    assert_eq!(utxos.len(), 28 - 3, "three of the 28 coins are spent");
    let stats: Value = serde_json::from_str(&read[2].1).unwrap();
    assert_eq!(stats["chain_stats"]["spent_txo_count"], 3, "{stats}");
    assert_eq!(stats["chain_stats"]["tx_count"], 28 + 2, "{stats}");

    let too_many = |limit: u32| {
        format!("Too many unspent transaction outputs (>{limit}). Contact support to raise limits.")
    };
    let refused = |limit: u32, want: &'static str| {
        let routes = utxo_routes.clone();
        async move {
            for p in routes {
                let (st, body) = http_get(at, &p).await;
                assert_eq!((st, body), (400, too_many(limit)), "{p} {want}");
            }
        }
    };
    q.set_utxos_limit(24);
    refused(24, "25 confirmed coins, limit 24").await;
    let asof = block_hash_hex(&parent);
    for p in &utxo_routes {
        let (st, body) = http_get(at, &format!("{p}?asof={asof}")).await;
        assert_eq!((st, body), (400, too_many(24)), "{p} asof");
    }
    let (st, body) = http_get(at, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "the stats take no limit: {body}");
    q.set_max_sh_creates(0);
    let (st, body) = http_get(at, &utxo_routes[0]).await;
    assert_eq!(st, 200, "below the cap the limit does not apply: {body}");
    q.set_max_sh_creates(14);
    q.set_utxos_limit(25);
    let (st, body) = http_get(at, &utxo_routes[0]).await;
    assert_eq!(st, 200, "at the limit: {body}");

    let mut cb1 = [0u8; 32];
    cb1[0..4].copy_from_slice(&1u32.to_le_bytes());
    cb1[31] = 0xcb;
    let pay = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: bitcoin::Txid::from_byte_array(cb1),
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50_0000_0000 - 1_000),
            script_pubkey: spk.clone(),
        }],
    };
    let (st, body) = http_post(at, "/tx", serialize_hex(&pay).as_bytes()).await;
    assert_eq!(st, 200, "POST /tx: {body}");
    refused(25, "25 confirmed coins and one pooled, limit 25").await;
    q.set_utxos_limit(26);
    let (st, body) = http_get(at, &utxo_routes[1]).await;
    assert_eq!(st, 200, "{body}");
    let utxos: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(utxos.len(), 26, "the pooled coin counts");
    let read = get_all(14).await;
    let joined = get_all(0).await;
    for ((p, (st, body)), (jst, jbody)) in routes.iter().zip(&read).zip(&joined) {
        assert_eq!((*st, body), (*jst, jbody), "{p} with a pooled pay");
    }
    let stats: Value = serde_json::from_str(&read[2].1).unwrap();
    assert_eq!(stats["mempool_stats"]["funded_txo_count"], 1, "{stats}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A read that finds a torn extent key answers 503 `scripthash index
/// rebuilding` (not a 500 from the corrupt record), latches the degraded state,
/// and every other script answers 503 too until the rebuild publishes a head.
#[tokio::test]
async fn torn_key_read_is_503_for_every_script_until_rebuilt() {
    let display = |s: &[u8]| hex_encode(script_hash(s));
    use rbitcoin_query::testutil::{heavy_sh_extent_query, tear_sh_extent_head, SH_HEAVY_SCRIPT};
    let (dir, q, key) = heavy_sh_extent_query("esplora-torn", 0);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, q.clone(), None).await.expect("listen");
    let heavy = format!("/scripthash/{}/txs", display(SH_HEAVY_SCRIPT));
    let other = format!("/scripthash/{}/txs", display(&[0x51]));
    let (st, body) = http_get(handle.local_addr, &heavy).await;
    assert_eq!(st, 200, "{body}");
    tear_sh_extent_head(&q, &key);
    let (st, body) = http_get(handle.local_addr, &heavy).await;
    assert_eq!((st, body.as_str()), (503, "scripthash index rebuilding"));
    assert!(q.sh_degraded(), "the read latched");
    let (st, body) = http_get(handle.local_addr, &other).await;
    assert_eq!((st, body.as_str()), (503, "scripthash index rebuilding"));
    let q2 = q.clone();
    assert!(tokio::task::spawn_blocking(move || q2.rebuild_sh_if_degraded(None))
        .await
        .unwrap()
        .unwrap());
    let (st, body) = http_get(handle.local_addr, &heavy).await;
    assert_eq!(st, 200, "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A request the timeout layer drops (or whose client left) must keep its SH
/// read guard until its blocking read returns, or the rebuild's wipe would run
/// under that read.
#[tokio::test]
async fn dropped_request_keeps_its_sh_guard_until_the_blocking_read_ends() {
    let (dir, q, _key) = rbitcoin_query::testutil::heavy_sh_extent_query("esplora-guard", 0);
    let q = Arc::new(q);
    let state = join_only_state(q.clone(), Arc::new(Mutex::new(JoinCache::default())));
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let held = Arc::new(Mutex::new((entered_tx, release_rx)));
    let app = Router::new()
        .route(
            "/scripthash/{hash}/txs",
            get(move || {
                let held = Arc::clone(&held);
                async move {
                    handlers::spawn_join(move || {
                        let g = held.lock().unwrap();
                        g.0.send(()).unwrap();
                        let _ = g.1.recv();
                        StatusCode::OK.into_response()
                    })
                    .await
                }
            }),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            stamp_chain_view_mw,
        ))
        .layer(tower_http::timeout::TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_millis(300),
        ))
        .with_state(state);
    let path = format!("/scripthash/{}/txs", block_hash_hex(&script_hash(&[0x51])));
    let (st, _) = oneshot_http(&app, get_with_client(&path, "guard")).await;
    assert_eq!(st, 408, "the timeout layer dropped the request");
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the blocking read started");
    assert_eq!(
        q.sh_readers_in_flight(),
        1,
        "the read is still running, so its guard must still be held"
    );
    release_tx.send(()).unwrap();
    let end = Instant::now() + Duration::from_secs(10);
    while q.sh_readers_in_flight() != 0 {
        assert!(Instant::now() < end, "guard never released");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn esplora_sh_join_and_template() {
    let (a1, spk1) = regtest_p2wpkh();
    let (a2, spk2) = regtest_p2wpkh_sk(9);
    let sh1 = script_hash(spk1.as_bytes());
    let sh2 = script_hash(spk2.as_bytes());
    let (dir, q) = temp_query("sh-join");
    let (h0, t0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[t0]).unwrap();
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    let prev = q.connect_block(Height(1), &h1, &[cb1]).unwrap();
    let (h2, cb2) = coinbase(2, prev, Some(h1.hash));
    let prev = q
        .connect_block(
            Height(2),
            &h2,
            &[
                cb2,
                two_script_pay(0x11, spk1),
                two_script_pay(0x22, spk2),
            ],
        )
        .unwrap();
    let q = Arc::new(q);
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let app = app_with_join(Arc::clone(&q), Arc::clone(&cache), true);
    cap_refuses_three_creates(&q, &app).await;
    casa_reuses_last_slot(&app, &cache).await;
    two_addresses_each_have_one_utxo(&app, &a1, &a2).await;
    last1_and_second_client(&app, &cache, sh1, sh2).await;
    bulk_page_leaves_wallet_slot_empty(&app, &cache, sh1, sh2).await;
    untrusted_header_is_ignored(Arc::clone(&q), sh1).await;
    template_cached_until_tip_moves(q, prev, h2.hash).await;
    template_missing_tip_or_knob().await;
    template_build_is_shared_and_keeps_through_pool_churn().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// One GET's status, `Content-Type`, `Retry-After` and body.
async fn refusal_get(addr: SocketAddr, path: &str) -> (u16, Option<String>, Option<String>, String) {
    let (st, text, body) = http_get_raw(addr, path).await;
    (
        st,
        header_value(&text, "content-type"),
        header_value(&text, "retry-after"),
        body,
    )
}

/// Above `--max-sh-creates`, a read the spend index cannot answer yet is
/// 503 `text/plain` with `scripthash spend index: building` and
/// `Retry-After: 60`, on the paged routes in both orders and on the
/// unpaged ones. A cursor that is not this address's history is 422 before
/// that, in both orders and on every cursor route. Once the history is
/// filled the same reads are 200.
#[tokio::test]
async fn reads_above_the_cap_while_the_index_builds_are_503_building() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let (dir, q) = temp_query("esplora-sh-spend-building");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut parent = h0.hash;
    let mut foreign = None;
    // 30 creates: above the cap of 14 and longer than a page of 25.
    for h in 1u32..=30 {
        let (header, cb) = coinbase(h, prev, Some(parent));
        foreign.get_or_insert(cb.tx.txid);
        let pay = pay_height(h, spk.clone());
        prev = q.connect_block(Height(h), &header, &[cb, pay]).unwrap();
        parent = header.hash;
    }
    let foreign = block_hash_hex(&foreign.expect("a coinbase"));
    let own = block_hash_hex(&pay_height(10, spk.clone()).tx.txid);
    q.set_max_sh_creates(14);
    q.set_sh_spend_index(true).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    q.sh_spend_activate(rbitcoin_query::sh_spend_backfill::ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(
        !q.sh_spend_history(&script_hash(spk.as_bytes())).unwrap().unwrap().2,
        "history pending"
    );
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    // `/txs` at its default 50 rows covers the whole history, which a
    // page serves above the cap; 25 rows do not.
    let reads = [
        format!("/address/{addr}/txs?limit=25"),
        format!("/address/{addr}/txs?order=asc"),
        format!("/address/{addr}/txs/chain"),
        format!("/address/{addr}/txs/chain/{own}"),
        format!("/address/{addr}/txs/chain/{own}?order=asc"),
        format!("/address/{addr}/txs/summary?limit=25"),
        format!("/scripthash/{sh}/txs/summary?order=asc&limit=25"),
        format!("/scripthash/{sh}/txs?after_txid={own}&limit=25"),
        format!("/address/{addr}/utxo"),
        format!("/address/{addr}"),
    ];
    for r in &reads {
        let (st, ct, retry, body) = refusal_get(handle.local_addr, r).await;
        assert_eq!(
            (st, body.as_str(), retry.as_deref()),
            (503, "scripthash spend index: building", Some("60")),
            "{r}"
        );
        assert!(ct.as_deref().is_some_and(|c| c.starts_with("text/plain")), "{r}: {ct:?}");
    }
    let foreign_cursors = [
        format!("/address/{addr}/txs/chain/{foreign}"),
        format!("/address/{addr}/txs/chain/{foreign}?order=asc"),
        format!("/address/{addr}/txs?after_txid={foreign}"),
        format!("/address/{addr}/txs?after_txid={foreign}&order=asc"),
        format!("/scripthash/{sh}/txs/summary/{foreign}"),
        format!("/scripthash/{sh}/txs/summary?after_txid={foreign}&order=asc"),
    ];
    for r in &foreign_cursors {
        let (st, body) = http_get(handle.local_addr, r).await;
        assert_eq!((st, body.as_str()), (422, "after_txid not found"), "{r}");
    }
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    for r in &reads {
        let (st, body) = http_get(handle.local_addr, r).await;
        assert_eq!(st, 200, "{r}: {body}");
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// With `--sh-unspent`, `/utxo` of a script above the reader's entry bound
/// answers from its kept set: 503 `scripthash totals not yet kept,
/// seeding` with `Retry-After: 60` until the background seed has run, then
/// the body the uncapped join gives, on the address and the scripthash
/// routes, on the live tip and on `asof` of the tip, with and without the
/// heavy turn. A set kept as a marker without coins is the same 503 until
/// the seed folds it again.
#[tokio::test]
async fn utxo_above_the_entry_bound_answers_from_the_kept_set() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    // 31 creates and 2 spenders: one entry above the bound of 32 for 14.
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-unspent", &spk, 31, 14);
    let q = Arc::new(q);
    q.set_sh_unspent(true, u64::MAX);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let at = handle.local_addr;
    let tip_hash = {
        let tip = q.tip_height().unwrap();
        block_hash_hex(&q.header_at_height(tip).unwrap().unwrap().1.hash)
    };
    let routes = [
        format!("/address/{addr}/utxo"),
        format!("/scripthash/{sh}/utxo"),
        format!("/address/{addr}/utxo?asof={tip_hash}"),
    ];
    let (st, ct, retry, body) = refusal_get(at, &routes[0]).await;
    assert_eq!(
        (st, body.as_str(), retry.as_deref()),
        (503, rbitcoin_store::error::SH_TOTALS_SEEDING, Some("60"))
    );
    assert!(ct.as_deref().is_some_and(|c| c.starts_with("text/plain")), "{ct:?}");
    let seeded = q
        .sh_unspent_seed_next(Default::default(), &mut NoPace)
        .unwrap();
    assert_eq!(seeded, Some(script_hash(spk.as_bytes())));
    for r in &routes {
        let (st, body) = http_get(at, r).await;
        assert_eq!(st, 200, "{r}: {body}");
        q.set_max_sh_creates(0);
        let (jst, joined) = http_get(at, r).await;
        q.set_max_sh_creates(14);
        assert_eq!((st, &body), (jst, &joined), "{r}");
        let utxos: Vec<Value> = serde_json::from_str(&body).unwrap();
        assert_eq!(utxos.len(), 28, "31 coins, 3 spent: {r}");
        // A set above `--heavy-sh-creates` is read holding the heavy turn:
        // the request waits for it and answers the same body.
        q.set_heavy_sh_creates(27);
        let (hst, heavy) = http_get(at, r).await;
        q.set_heavy_sh_creates(rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);
        assert_eq!((hst, &heavy), (st, &body), "{r} under the heavy turn");
    }
    // A marker without coins proves nothing at the view: 503 seeding at
    // once, without the heavy turn, and the seed's fold answers again.
    let shk = script_hash(spk.as_bytes());
    for d in rbitcoin_query::sh_unspent::ShUnspentDepth::ALL {
        let set = q.sh_unspent_load(&shk, d).unwrap().expect("kept");
        let marker = rbitcoin_query::sh_unspent::ShUnspentSet {
            anchor: set.anchor,
            too_many: true,
            coins: Vec::new(),
        };
        q.keep_sh_unspent(&shk, d, &marker).unwrap();
    }
    for r in &routes {
        let (st, _, retry, body) = refusal_get(at, r).await;
        assert_eq!(
            (st, body.as_str(), retry.as_deref()),
            (503, rbitcoin_store::error::SH_TOTALS_SEEDING, Some("60")),
            "{r}"
        );
    }
    assert_eq!(
        q.sh_unspent_seed_next(Default::default(), &mut NoPace)
            .unwrap(),
        Some(shk)
    );
    for r in &routes {
        let (st, body) = http_get(at, r).await;
        assert_eq!(st, 200, "{r}: {body}");
        assert_eq!(serde_json::from_str::<Vec<Value>>(&body).unwrap().len(), 28, "{r}");
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Above `--max-sh-creates`, without kept totals, a script with more
/// unspent outputs than `--utxos-limit` answers 400 "Too many unspent
/// transaction outputs" after one read, which counts its rows past the
/// first share's `--utxos-limit` + 1 without holding them, not 503 and
/// not a second read.
#[tokio::test]
async fn a_utxo_read_past_the_limit_is_400_after_one_read() {
    let (_addr, spk) = regtest_p2wpkh();
    let sh = script_hash(spk.as_bytes());
    let Tracked { dir, q, .. } = tracked_address("esplora-utxo-limit-pass", &spk, 28, 14);
    q.set_utxos_limit(5);
    let q = Arc::new(q);
    let st = AppState {
        reply_bytes: ReplyBytes::with_wait(ESPLORA_REPLY_BYTES, Duration::from_secs(30)),
        ..join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())))
    };
    let resp = handlers::utxo_reply(st.clone(), sh, None, None).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        body.as_ref(),
        b"Too many unspent transaction outputs (>5). Contact support to raise limits."
    );
    assert_eq!(st.reply_bytes.list_reads(), 1);
    assert_eq!(st.reply_bytes.available(), ESPLORA_REPLY_BYTES);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A kept unspent set is held against the same share, at the most coins
/// its fold holds: from the set kept below the tip it adds only the coins
/// still unspent at the view, so it holds the 28 of the answer, not the 31
/// paid before the three spends. A budget whose share covers 28 rows
/// serves them in one read, live and at `asof`; one byte less and the fold
/// stops one past its 27 rows and asks for `--utxos-limit` rows, above the
/// budget: 503 at once, after one read.
#[tokio::test]
async fn a_kept_utxo_set_past_its_share_is_refused() {
    let (_addr, spk) = regtest_p2wpkh();
    let sh = script_hash(spk.as_bytes());
    let Tracked { dir, q, .. } = tracked_address("esplora-kept-share", &spk, 31, 14);
    q.set_sh_unspent(true, u64::MAX);
    let tip = q.header_at_height(q.tip_height().unwrap()).unwrap().unwrap().1.hash;
    let q = Arc::new(q);
    let state = |budget: usize| AppState {
        reply_bytes: ReplyBytes::with_wait(budget, Duration::from_secs(30)),
        ..join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())))
    };
    // The first read queues the seed.
    let seeding = handlers::utxo_reply(state(ESPLORA_REPLY_BYTES), sh, None, None).await;
    assert_eq!(seeding.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        q.sh_unspent_seed_next(Default::default(), &mut NoPace)
            .unwrap(),
        Some(sh)
    );
    let kept = q
        .sh_unspent_load(&sh, rbitcoin_query::sh_unspent::ShUnspentDepth::Shallow)
        .unwrap()
        .expect("kept");
    assert!(kept.anchor.0 < 31, "the fold passes the last pays");
    let hold = rbitcoin_esplora::tx_json::utxo_hold_bound(28);
    for asof in [None, Some(tip)] {
        let fits = state(hold);
        let resp = handlers::utxo_reply(fits.clone(), sh, asof, None).await;
        assert_eq!(resp.status(), StatusCode::OK, "{asof:?}");
        let got = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(serde_json::from_slice::<Vec<Value>>(&got).unwrap().len(), 28);
        assert_eq!(fits.reply_bytes.list_reads(), 1, "{asof:?}");

        let short = state(hold - 1);
        let busy = tokio::time::timeout(
            Duration::from_secs(5),
            handlers::utxo_reply(short.clone(), sh, asof, None),
        )
        .await
        .expect("refused without waiting out the budget's wait");
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE, "{asof:?}");
        let body = axum::body::to_bytes(busy.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.as_ref(), REPLY_BUDGET_EXCEEDED.as_bytes());
        assert_eq!(short.reply_bytes.list_reads(), 1, "{asof:?}");
        assert_eq!(short.reply_bytes.available(), hold - 1);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// `/utxo` of a script above the reader's entry bound is 503 `scripthash
/// spend index: page read budget exceeded` without `Retry-After`, unless
/// kept totals show more unspent outputs than `--utxos-limit`; the
/// history pages of the same script read fewer pages than the budget of the
/// cap and are 200 in both orders, the body the uncapped join gives. At a
/// cap of 1 (a budget of 3 pages, fewer than the spend lists alone) the
/// pages are 503 with the same text.
#[tokio::test]
async fn reads_above_the_entry_bound_are_503_page_read_budget_exceeded() {
    let (addr, spk) = regtest_p2wpkh();
    // 31 creates and 2 spenders: one entry above the bound of 32 for 14.
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-spend-budget", &spk, 31, 14);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let refused = |r: &str, st: u16, ct: Option<String>, retry: Option<String>, body: String| {
        assert_eq!(
            (st, body.as_str(), retry),
            (503, "scripthash spend index: page read budget exceeded", None),
            "{r}"
        );
        assert!(ct.as_deref().is_some_and(|c| c.starts_with("text/plain")), "{r}: {ct:?}");
    };
    let utxo = format!("/address/{addr}/utxo");
    let (st, ct, retry, body) = refusal_get(handle.local_addr, &utxo).await;
    refused(&utxo, st, ct, retry, body);
    // With kept totals the unspent count is known before the lists are
    // read: above `--utxos-limit` the answer is electrs' 400, which no
    // retry changes, on the live tip and on `asof`; at the limit the read
    // budget still decides.
    q.set_sh_totals(true);
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(
        (st, body.as_str()),
        (503, rbitcoin_store::error::SH_TOTALS_SEEDING)
    );
    let seeded = q
        .sh_totals_seed_next(Default::default(), &mut NoPace)
        .unwrap();
    assert_eq!(seeded, Some(script_hash(spk.as_bytes())));
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "{body}");
    let stats: Value = serde_json::from_str(&body).unwrap();
    let unspent = stats["chain_stats"]["funded_txo_count"].as_u64().unwrap()
        - stats["chain_stats"]["spent_txo_count"].as_u64().unwrap();
    assert_eq!(unspent, 28, "31 coins, 3 spent by 2 spenders: {stats}");
    q.set_utxos_limit(27);
    let tip_hash = {
        let tip = q.tip_height().unwrap();
        block_hash_hex(&q.header_at_height(tip).unwrap().unwrap().1.hash)
    };
    for r in [utxo.clone(), format!("{utxo}?asof={tip_hash}")] {
        let (st, body) = http_get(handle.local_addr, &r).await;
        assert_eq!(
            (st, body.as_str()),
            (
                400,
                "Too many unspent transaction outputs (>27). Contact support to raise limits."
            ),
            "{r}"
        );
    }
    q.set_utxos_limit(28);
    let (st, ct, retry, body) = refusal_get(handle.local_addr, &utxo).await;
    refused(&utxo, st, ct, retry, body);
    q.set_sh_totals(false);
    q.set_max_sh_creates(0);
    let (st, body) = http_get(handle.local_addr, &utxo).await;
    assert_eq!(st, 200, "{utxo} uncapped: {body}");
    // `/txs` at its default 50 rows covers all 31 creates, which a page
    // serves above the cap; 25 rows do not.
    let pages = [
        format!("/address/{addr}/txs?limit=25"),
        format!("/address/{addr}/txs/chain?order=asc"),
    ];
    for r in &pages {
        q.set_max_sh_creates(0);
        let uncapped = http_get(handle.local_addr, r).await;
        assert_eq!(uncapped.0, 200, "{r} uncapped: {}", uncapped.1);
        q.set_max_sh_creates(14);
        assert_eq!(http_get(handle.local_addr, r).await, uncapped, "{r} within the budget");
        q.set_max_sh_creates(1);
        let (st, ct, retry, body) = refusal_get(handle.local_addr, r).await;
        refused(r, st, ct, retry, body);
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every refusal's HTTP form: 503, its text, and `Retry-After` where asking
/// again can succeed.
#[tokio::test]
async fn each_spend_index_refusal_has_its_text_and_retry_after() {
    use rbitcoin_store::error::ShSpendRefusal;
    for (r, text, retry) in [
        (ShSpendRefusal::Building, "scripthash spend index: building", Some("60")),
        (
            ShSpendRefusal::PageBudget,
            "scripthash spend index: page read budget exceeded",
            None,
        ),
        (ShSpendRefusal::ViewAhead, "scripthash spend index: view too far ahead", Some("10")),
    ] {
        let resp = store_err(rbitcoin_store::StoreError::ShSpendUnavailable(r));
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{r:?}");
        let got_retry = resp
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .map(|v| v.to_str().unwrap().to_string());
        assert_eq!(got_retry.as_deref(), retry, "{r:?}");
        let ct = resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap().to_string());
        assert!(ct.as_deref().is_some_and(|c| c.starts_with("text/plain")), "{r:?}: {ct:?}");
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], text.as_bytes(), "{r:?}");
    }
}

/// A path cursor that is not 64 hex digits is 422 like `?after_txid=`, and
/// `?after_txid=` on `/txs/chain` is 400: that route takes its cursor in the
/// path.
#[tokio::test]
async fn bad_path_cursors_are_422_and_after_txid_on_txs_chain_is_400() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let Tracked { dir, q, .. } = tracked_address("esplora-cursor-shape", &spk, 20, 14);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let own = block_hash_hex(&pay_height(3, spk.clone()).tx.txid);
    for bad in ["zz", "00", &"g".repeat(64)] {
        for r in [
            format!("/address/{addr}/txs/chain/{bad}"),
            format!("/scripthash/{sh}/txs/chain/{bad}"),
            format!("/address/{addr}/txs/summary/{bad}"),
            format!("/scripthash/{sh}/txs/summary/{bad}"),
        ] {
            let (st, body) = http_get(handle.local_addr, &r).await;
            assert_eq!((st, body.as_str()), (422, "after_txid not found"), "{r}");
        }
    }
    for r in [
        format!("/address/{addr}/txs/chain?after_txid={own}"),
        format!("/scripthash/{sh}/txs/chain?after_txid={own}"),
        format!("/address/{addr}/txs/chain/{own}?after_txid={own}"),
        format!("/scripthash/{sh}/txs/chain/{own}?after_txid={own}"),
    ] {
        let (st, body) = http_get(handle.local_addr, &r).await;
        assert_eq!(
            (st, body.as_str()),
            (
                400,
                "after_txid is not a parameter of /txs/chain; use /txs/chain/:last_seen_txid"
            ),
            "{r}"
        );
    }
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}/txs/chain/{own}")).await;
    assert_eq!(st, 200, "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A pacer without a clock or read counters that never sleeps.
struct NoPace;

impl rbitcoin_query::sh_spend_backfill::ShSpendPacer for NoPace {
    fn io(&mut self) -> Option<rbitcoin_query::sh_spend_backfill::ProcIo> {
        None
    }
    fn elapsed(&mut self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
    fn cancelled(&self) -> bool {
        false
    }
}

/// With `--sh-totals`, the stats of a script above `--max-sh-creates`
/// without kept totals are 503 `text/plain` with exactly `scripthash totals
/// not yet kept, seeding` and `Retry-After: 60` on `/address` and
/// `/scripthash`. A full seed queue answers the same and queues nothing;
/// with room, both reads queue the script once and no read seeds. After
/// the background seed the same reads are 200 with the body the uncapped
/// node gives.
#[tokio::test]
async fn stats_above_the_cap_without_kept_totals_are_503_seeding() {
    use rbitcoin_query::sh_totals::SH_TOTALS_SEED_QUEUE;
    use rbitcoin_store::error::SH_TOTALS_SEEDING;
    let (addr, spk) = regtest_p2wpkh();
    let script = script_hash(spk.as_bytes());
    let sh = hex_encode(script);
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-totals-seeding", &spk, 31, 14);
    q.set_sh_totals(true);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let reads = [format!("/address/{addr}"), format!("/scripthash/{sh}")];
    let seeding = |r: &str, (st, ct, retry, body): (u16, Option<String>, Option<String>, String)| {
        assert_eq!(
            (st, body.as_str(), retry.as_deref()),
            (503, "scripthash totals not yet kept, seeding", Some("60")),
            "{r}"
        );
        assert!(ct.as_deref().is_some_and(|c| c.starts_with("text/plain")), "{r}: {ct:?}");
    };
    assert_eq!(SH_TOTALS_SEEDING, "scripthash totals not yet kept, seeding");

    // A queue full of other scripts.
    for i in 0..SH_TOTALS_SEED_QUEUE {
        assert!(q.sh_totals.queue_seed(&[i as u8; 32]), "room for {i}");
    }
    for r in &reads {
        seeding(r, refusal_get(handle.local_addr, r).await);
    }
    assert_eq!(q.sh_totals.seeds_pending(), SH_TOTALS_SEED_QUEUE, "not queued");
    // Untracked scripts leave the queue without a seed.
    for _ in 0..SH_TOTALS_SEED_QUEUE {
        assert!(q.sh_totals_seed_next(Default::default(), &mut NoPace).unwrap().is_some());
    }
    assert_eq!(q.sh_totals.seeds_pending(), 0);
    assert!(q.sh_totals.snapshot().records.is_empty());

    for r in &reads {
        seeding(r, refusal_get(handle.local_addr, r).await);
    }
    assert_eq!(q.sh_totals.seeds_pending(), 1, "queued once");
    assert!(q.sh_totals.snapshot().records.is_empty(), "no read seeds");
    let seeded = q
        .sh_totals_seed_next(Default::default(), &mut NoPace)
        .unwrap();
    assert_eq!(seeded, Some(script));
    assert_eq!(q.sh_totals.seeds_pending(), 0);
    let mut bodies = Vec::new();
    for r in &reads {
        let (st, body) = http_get(handle.local_addr, r).await;
        assert_eq!(st, 200, "{r}: {body}");
        bodies.push(body);
    }
    q.set_sh_totals(false);
    q.set_max_sh_creates(0);
    for (r, kept) in reads.iter().zip(&bodies) {
        let (st, joined) = http_get(handle.local_addr, r).await;
        assert_eq!((st, &joined), (200, kept), "{r}: same body as the uncapped join");
    }
    let stats: Value = serde_json::from_str(&bodies[0]).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 31, "{stats}");
    assert_eq!(stats["chain_stats"]["spent_txo_count"], 3, "{stats}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// With `--sh-totals`, the background seed keeps the totals of a tracked
/// script above `--max-sh-creates` before any read asks for them: the first
/// `/address` and `/scripthash` reads are 200 with the body the uncapped
/// node gives.
#[tokio::test]
async fn tracked_stats_above_the_cap_answer_without_an_earlier_read() {
    let (addr, spk) = regtest_p2wpkh();
    let script = script_hash(spk.as_bytes());
    let sh = hex_encode(script);
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-totals-pass", &spk, 31, 14);
    q.set_sh_totals(true);
    let q = Arc::new(q);
    // Seed until nothing is left: one script at a time, or the shared
    // pass the cost picks for the tracked scripts.
    while q.sh_totals_seed_next(Default::default(), &mut NoPace).unwrap().is_some()
        || q.sh_totals_pass_pending()
    {}
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let reads = [format!("/address/{addr}"), format!("/scripthash/{sh}")];
    let mut bodies = Vec::new();
    for r in &reads {
        let (st, body) = http_get(handle.local_addr, r).await;
        assert_eq!(st, 200, "{r}: {body}");
        bodies.push(body);
    }
    assert_eq!(q.sh_totals.seeds_pending(), 0, "no read queued a seed");
    q.set_sh_totals(false);
    q.set_max_sh_creates(0);
    for (r, kept) in reads.iter().zip(&bodies) {
        let (st, joined) = http_get(handle.local_addr, r).await;
        assert_eq!((st, &joined), (200, kept), "{r}: same body as the uncapped join");
    }
    let stats: Value = serde_json::from_str(&bodies[0]).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 31, "{stats}");
    assert_eq!(stats["chain_stats"]["spent_txo_count"], 3, "{stats}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// With `--sh-totals`, stats reads of a script above `--max-sh-creates`
/// that the client abandons after 50 ms, and one more it waits for, start
/// no scripthash join: no work keeps running for a client that has gone,
/// and abandoned reads cannot pile joins up side by side.
#[tokio::test(flavor = "multi_thread")]
async fn abandoned_stats_reads_start_no_join() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-totals-abandoned", &spk, 31, 14);
    q.set_sh_totals(true);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    q.sh_join_probe.arm();
    let reads = [format!("/address/{addr}"), format!("/scripthash/{sh}")];
    for _ in 0..4 {
        for r in &reads {
            let abandoned = tokio::time::timeout(
                std::time::Duration::from_millis(50),
                http_get(handle.local_addr, r),
            )
            .await;
            drop(abandoned);
        }
    }
    let (st, body) = http_get(handle.local_addr, &reads[0]).await;
    q.sh_join_probe.disarm();
    assert_eq!(
        (q.sh_join_probe.entered(), q.sh_join_probe.peaks()),
        ((0, 0), (0, 0)),
        "(light, heavy) joins started and their peak overlap"
    );
    assert_eq!(
        (st, body.as_str()),
        (503, rbitcoin_store::error::SH_TOTALS_SEEDING)
    );
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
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

/// Three scripts far below the default `--max-sh-creates` in creates. The
/// cap also bounds the outputs paying the script, through the unpaged
/// outputs bound derived from it
/// ([`rbitcoin_query::scripthash::sh_outputs_bound`]): at the cap
/// in outputs and one output past it, chain stats and `/utxo` answer; one
/// output past the bound, both are 503 with the cap's text.
#[tokio::test]
async fn output_cap_counts_outputs_not_transactions() {
    let cap = rbitcoin_query::DEFAULT_MAX_SH_CREATES;
    let bound = rbitcoin_query::scripthash::sh_outputs_bound(cap);
    assert_eq!(bound, 23076, "N * 3 * 10 / 13 at the default cap, as COMPAT.md states");
    let half = cap / 2;
    let at: &[u8] = &[0x00, 0x14, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1,
        0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1];
    let over: &[u8] = &[0x00, 0x14, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2,
        0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2];
    let past: &[u8] = &[0x00, 0x14, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3,
        0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3, 0xb3];
    // `past` is paid by two transactions of the cap in outputs each (no
    // transaction past the cap) and a third carrying the rest of bound + 1.
    let rest = u32::try_from(bound + 1 - 2 * u64::from(cap)).unwrap();
    assert!(rest > 0 && rest <= cap, "bound {bound} needs a third transaction within the cap");
    let (dir, q) = temp_query("esplora-output-cap");
    assert_eq!(q.max_sh_creates(), cap);
    assert_eq!(q.heavy_sh_creates(), rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let h0fk = q
        .connect_block(
            Height(0),
            &h0,
            &[cb0, pay_outputs(1, half, at), pay_outputs(2, half, at)],
        )
        .unwrap();
    let (h1, cb1) = coinbase(1, h0fk, Some(h0.hash));
    let h1fk = q
        .connect_block(
            Height(1),
            &h1,
            &[cb1, pay_outputs(3, half, over), pay_outputs(4, half + 1, over)],
        )
        .unwrap();
    let (h2, cb2) = coinbase(2, h1fk, Some(h1.hash));
    q.connect_block(
        Height(2),
        &h2,
        &[cb2, pay_outputs(5, cap, past), pay_outputs(6, cap, past), pay_outputs(7, rest, past)],
    )
    .unwrap();
    let sh_at = hex_encode(script_hash(at));
    let sh_over = hex_encode(script_hash(over));
    let sh_past = hex_encode(script_hash(past));
    assert_eq!(q.scripthash_create_count(&script_hash(at)).unwrap(), 2);
    assert_eq!(q.scripthash_create_count(&script_hash(over)).unwrap(), 2);
    assert_eq!(q.scripthash_create_count(&script_hash(past)).unwrap(), 3);

    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_at}")).await;
    assert_eq!(st, 200, "{body}");
    let info: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(info["chain_stats"]["tx_count"], 2);
    assert_eq!(info["chain_stats"]["funded_txo_count"], cap);
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_at}/utxo")).await;
    assert_eq!(st, 200);
    let utxos: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(utxos.as_array().unwrap().len(), cap as usize);

    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_over}")).await;
    assert_eq!(st, 200, "{body}");
    let info: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(info["chain_stats"]["tx_count"], 2);
    assert_eq!(info["chain_stats"]["funded_txo_count"], cap + 1);
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_over}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    let utxos: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(utxos.as_array().unwrap().len(), cap as usize + 1);

    let refusal = format!(
        "scripthash join exceeds --max-sh-creates (at least {} outputs, cap {cap})",
        bound + 1
    );
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_past}")).await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains(&refusal), "{body}");
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_past}/utxo")).await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains(&refusal), "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A transaction paying the script once among more outputs than the
/// outputs bound of `--max-sh-creates` (set to 4, bound 9) is refused
/// before its decode: chain stats are 503 with the transaction-wide text,
/// not a 500.
#[tokio::test]
async fn transaction_past_the_output_cap_is_503() {
    let paid: &[u8] = &[0x00, 0x14, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3,
        0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3];
    let other: &[u8] = &[0x00, 0x14, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4,
        0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4];
    let (dir, q) = temp_query("esplora-tx-output-cap");
    q.set_max_sh_creates(4);
    assert_eq!(rbitcoin_query::scripthash::sh_outputs_bound(4), 9);
    let mut mixed = pay_outputs(1, 10, other);
    mixed.outputs[0] = OutputRecord::unspent(1, paid.to_vec());
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0, mixed]).unwrap();
    let sh = hex_encode(script_hash(paid));

    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh}")).await;
    assert_eq!(st, 503, "{body}");
    assert!(
        body.contains(
            "scripthash join exceeds --max-sh-creates (a transaction paying the script has 10 outputs, cap 4)"
        ),
        "{body}"
    );
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `/utxo` reply of one request.
async fn utxo_reply(st: &AppState, sh: &[u8; 32]) -> Response {
    handlers::utxo_reply(st.clone(), *sh, None, None).await
}

/// A `/utxo` reply is charged to the reply budget for its rows and body
/// (`utxo_hold_bound`) before its list is read, holds its real length while
/// a client does not read it, and gives it back once read and dropped. A
/// second `/utxo` that does not fit beside it waits out the budget's wait
/// and answers 503 `reply budget exceeded` with `Retry-After`, charging
/// nothing, and has read no list while it waited.
#[tokio::test]
async fn a_unread_utxo_body_holds_its_share_and_a_second_answers_503() {
    let (_addr, spk) = regtest_p2wpkh();
    let sh = script_hash(spk.as_bytes());
    let Tracked { dir, q, .. } = tracked_address("esplora-utxo-share", &spk, 28, 14);
    let q = Arc::new(q);
    let state = |budget: usize, wait: Duration| AppState {
        reply_bytes: ReplyBytes::with_wait(budget, wait),
        ..join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())))
    };
    let big = state(ESPLORA_REPLY_BYTES, Duration::from_secs(30));
    // Without kept totals the first share covers `--utxos-limit` + 1 rows;
    // the read shrinks it to the rows it found before the encode.
    let read = handlers::utxo_reply_unencoded(big.clone(), sh, None, None).await;
    let charged = ESPLORA_REPLY_BYTES - big.reply_bytes.available();
    let resp = ensure_json(read).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let want = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let rows = serde_json::from_slice::<Vec<Value>>(&want).unwrap().len();
    assert!(rows >= 20, "{rows} coins");
    assert!(rows < q.utxos_limit() as usize, "{rows} coins");
    assert_eq!(charged, rbitcoin_esplora::tx_json::utxo_hold_bound(rows));
    let body_bound = rbitcoin_esplora::tx_json::utxo_body_len_bound(rows);
    assert!(want.len() <= body_bound, "{} above the bound {body_bound}", want.len());
    let bound = rbitcoin_esplora::tx_json::utxo_hold_bound(rows);

    let st = state(bound, Duration::from_millis(200));
    let held = utxo_reply(&st, &sh).await;
    assert_eq!(held.status(), StatusCode::OK);
    assert_eq!(st.reply_bytes.list_reads(), 1);
    assert_eq!(st.reply_bytes.available(), bound - want.len());
    let busy = utxo_reply(&st, &sh).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(st.reply_bytes.list_reads(), 1, "the waiting request read a list");
    assert_eq!(
        busy.headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()),
        Some("30")
    );
    let body = axum::body::to_bytes(busy.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body.as_ref(), REPLY_BUDGET_EXCEEDED.as_bytes());
    assert_eq!(st.reply_bytes.available(), bound - want.len());
    let read = axum::body::to_bytes(held.into_body(), usize::MAX).await.unwrap();
    assert_eq!(read, want);
    // The slices read share the reply's bytes: written and dropped, they
    // give the share back.
    drop(read);
    assert_eq!(st.reply_bytes.available(), bound);
    let again = utxo_reply(&st, &sh).await;
    assert_eq!(again.status(), StatusCode::OK);
    drop(again);
    assert_eq!(st.reply_bytes.available(), bound);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `/utxo` reply whose rows and body may hold more than the whole reply
/// budget is refused at once with the budget's 503, `Retry-After` and
/// marker, not charged a capped share it could outgrow; one that fits is
/// served.
#[tokio::test]
async fn a_utxo_body_above_the_whole_budget_is_refused() {
    let (_addr, spk) = regtest_p2wpkh();
    let sh = script_hash(spk.as_bytes());
    let Tracked { dir, q, .. } = tracked_address("esplora-utxo-over", &spk, 28, 14);
    let q = Arc::new(q);
    let state = |budget: usize| AppState {
        reply_bytes: ReplyBytes::with_wait(budget, Duration::from_secs(30)),
        ..join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())))
    };
    let big = state(ESPLORA_REPLY_BYTES);
    let resp = utxo_reply(&big, &sh).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let want = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let rows = serde_json::from_slice::<Vec<Value>>(&want).unwrap().len();
    let bound = rbitcoin_esplora::tx_json::utxo_hold_bound(rows);

    let small = state(bound - 1);
    let busy = tokio::time::timeout(Duration::from_secs(5), utxo_reply(&small, &sh))
        .await
        .expect("refused without waiting out the budget's wait");
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        busy.headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()),
        Some("30")
    );
    let body = axum::body::to_bytes(busy.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body.as_ref(), REPLY_BUDGET_EXCEEDED.as_bytes());
    assert_eq!(small.reply_bytes.available(), bound - 1);

    let exact = state(bound);
    let ok = utxo_reply(&exact, &sh).await;
    assert_eq!(ok.status(), StatusCode::OK);
    let got = axum::body::to_bytes(ok.into_body(), usize::MAX).await.unwrap();
    assert_eq!(got, want);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `/utxo` read whose first share, one row per create, is below the
/// rows the script holds counts them without holding them and reads the
/// list once more at that count: two passes, and the reply is whole. A
/// budget that covers the first share but not the count answers 503 after
/// the first pass, holding nothing.
#[tokio::test]
async fn a_utxo_read_past_its_first_share_reads_once_more() {
    let spk: &[u8] = &[0x00, 0x14, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3,
        0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3];
    let sh = script_hash(spk);
    let (dir, q) = temp_query("esplora-utxo-passes");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0, pay_outputs(1, 40, spk)])
        .unwrap();
    assert_eq!(q.scripthash_create_count(&sh).unwrap(), 1);
    let q = Arc::new(q);
    let state = |budget: usize| AppState {
        reply_bytes: ReplyBytes::with_wait(budget, Duration::from_millis(200)),
        ..join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())))
    };
    let st = state(ESPLORA_REPLY_BYTES);
    let resp = utxo_reply(&st, &sh).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let got = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    assert_eq!(serde_json::from_slice::<Vec<Value>>(&got).unwrap().len(), 40);
    assert_eq!(st.reply_bytes.list_reads(), 2);
    // The slices read share the reply's bytes: dropped, they give it back.
    drop(got);
    assert_eq!(st.reply_bytes.available(), ESPLORA_REPLY_BYTES);

    let short = state(rbitcoin_esplora::tx_json::utxo_hold_bound(40) - 1);
    let busy = utxo_reply(&short, &sh).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(busy.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body.as_ref(), REPLY_BUDGET_EXCEEDED.as_bytes());
    assert_eq!(short.reply_bytes.list_reads(), 1);
    assert_eq!(
        short.reply_bytes.available(),
        rbitcoin_esplora::tx_json::utxo_hold_bound(40) - 1
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// `/internal/scripthash/:hash/pages` names each spend list by its own
/// list: the tracked address's spends come after the scan, so its live
/// spends list holds them and its spend history list does not.
#[cfg(unix)]
#[tokio::test]
async fn the_pages_route_names_history_and_live_by_their_own_lists() {
    use rbitcoin_store::scripthash_range::ShListKind;
    let (_addr, spk) = regtest_p2wpkh();
    let sh = script_hash(spk.as_bytes());
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-pages", &spk, 28, 14);
    let q = Arc::new(q);
    let layout = q.sh_list_layout(&sh).unwrap();
    let (history, live) = layout.spend.expect("index on");
    assert_eq!(history.kind, ShListKind::Absent, "{layout:?}");
    assert_ne!(live.kind, ShListKind::Absent, "{layout:?}");
    let st = join_only_state(Arc::clone(&q), Arc::new(Mutex::new(JoinCache::default())));
    let resp = rbitcoin_esplora::internal::get_internal_scripthash_pages(
        axum::extract::State(st),
        axum::extract::Path(rbitcoin_primitives::hex_encode(sh)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let got: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(got["spend_history"]["kind"], "absent", "{got}");
    assert_ne!(got["spend_live"]["kind"], "absent", "{got}");
    assert_eq!(got["spend_live"]["ovf"], live.ovf, "{got}");
    assert_eq!(got["creates"]["kind"], "slab", "{got}");
    drop(q);
    let _ = dir;
}
