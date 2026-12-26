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

/// Script A has 30 creates, all newer than script B's 30. The merged `/txs`
/// page is 50: all of A and the front of B. The second page is the rest of B.
/// The merged `/txs/summary` page is 5000, so it holds all 60, and a cursor
/// continues in the merged order. One script over the create cap still
/// returns 200 and leaves the wallet join slot empty.
#[tokio::test]
async fn multi_page_is_one_newest_window_per_script() {
    let (_a, spk_a) = regtest_p2wpkh();
    let (_b, spk_b) = regtest_p2wpkh_sk(9);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));
    let (_dir, q) = temp_query("multi-window");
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
    let page1: Vec<&str> = a_new[..25].to_vec();
    let mut page2: Vec<&str> = a_new[25..].to_vec();
    page2.extend_from_slice(&b_new[..20]);
    let page3: Vec<&str> = b_new[20..].to_vec();

    q.set_max_sh_creates(100);
    let q = Arc::new(q);
    let cache = Arc::new(Mutex::new(JoinCache::default()));
    let app = app_with_join(Arc::clone(&q), Arc::clone(&cache), true);
    let body = serde_json::to_vec(&json!([sh_a, sh_b])).unwrap();

    #[cfg(debug_assertions)]
    let _ = q.store().txs.sample_reset_body_decodes();
    let all: Vec<&str> = [&page1[..], &page2[..], &page3[..]].concat();
    let rows = post_wallet_rows(&app, "/scripthashes/txs", &body, None).await;
    assert_eq!(row_txids(&rows), all[..50]);
    #[cfg(debug_assertions)]
    assert_eq!(
        q.store().txs.sample_reset_body_decodes(),
        50,
        "page 1 must reconstruct only the 50 surviving confirmed txs"
    );
    assert_eq!(cache.lock().unwrap().bulk_len("wallet"), 0);
    let rows = post_wallet_rows(&app, "/scripthashes/txs", &body, Some(all[49])).await;
    assert_eq!(row_txids(&rows), all[50..]);
    #[cfg(debug_assertions)]
    assert_eq!(
        q.store().txs.sample_reset_body_decodes(),
        10,
        "page 2 must reconstruct only the 10 surviving confirmed txs"
    );

    // `/txs/summary` pages are 5000 rows: all 60 in the merged order, and
    // from a cursor the rest of that order.
    let mut all: Vec<&str> = a_new.clone();
    all.extend_from_slice(&b_new);
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, None).await;
    assert_eq!(row_txids(&rows), all);
    assert!(rows.iter().all(|v| v["value"] == 1_0000_0000));
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, Some(page1[24])).await;
    assert_eq!(row_txids(&rows), all[25..].to_vec());
    assert!(rows.iter().all(|v| v["value"] == 1_0000_0000));
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, Some(page2[24])).await;
    assert_eq!(row_txids(&rows), page3);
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
    let (_dir, q) = temp_query("multi-shared-confirmed");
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

    // One row per tx, its value summed over all 20 scripts, as
    // mempool/electrs `summary_group`.
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, None).await;
    assert_eq!(row_txids(&rows), vec![new_id.as_str(), old_id.as_str()]);
    assert_eq!(rows[0]["value"], 333_000 + 19 * 444_000);
    assert_eq!(rows[1]["value"], 111_000 + 19 * 222_000);
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &body, Some(&new_id)).await;
    assert_eq!(row_txids(&rows), vec![old_id.as_str()]);
    assert_eq!(rows[0]["value"], 111_000 + 19 * 222_000);
    // The first script posted alone keeps its own value.
    let first = serde_json::to_vec(&shs[..1]).unwrap();
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &first, None).await;
    assert_eq!(row_txids(&rows), vec![new_id.as_str(), old_id.as_str()]);
    assert_eq!(rows[0]["value"], 333_000);
    assert_eq!(rows[1]["value"], 111_000);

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

/// The rows of one block are listed last first, by position and not by
/// txid, over two scripts and across a page boundary. Each cursor is missing
/// from one script, whose later row of the block must not come back.
#[tokio::test]
async fn multi_page_same_height_follows_block_order() {
    let (_a, spk_a) = regtest_p2wpkh();
    let (_b, spk_b) = regtest_p2wpkh_sk(9);
    let shs = [&spk_a, &spk_b].map(|spk| hex_encode(script_hash(spk.as_bytes())));
    let (_dir, q) = temp_query("same-height-page");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let pays = [
        same_height_pay(0x10, 0x00, spk_a.clone()),
        same_height_pay(0x02, 0x00, spk_b.clone()),
        same_height_pay(0x01, 0xff, spk_a),
        same_height_pay(0x07, 0x00, spk_b),
    ];
    let mut newest: Vec<String> = pays.iter().map(|p| block_hash_hex(&p.tx.txid)).collect();
    newest.reverse();
    let newest: Vec<&str> = newest.iter().map(String::as_str).collect();
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    let block: Vec<TxApply> = std::iter::once(cb1).chain(pays).collect();
    q.connect_block(Height(1), &h1, &block).unwrap();
    let q = Arc::new(q);
    let app = app_with_join(q, Arc::new(Mutex::new(JoinCache::default())), true);
    let body = serde_json::to_vec(&json!(shs)).unwrap();
    for path in ["/scripthashes/txs", "/scripthashes/txs/summary"] {
        let rows = post_wallet_rows(&app, path, &body, None).await;
        assert_eq!(row_txids(&rows), newest, "{path}");
        for (at, cursor) in newest.iter().enumerate() {
            let rows = post_wallet_rows(&app, path, &body, Some(cursor)).await;
            assert_eq!(row_txids(&rows), newest[at + 1..], "{path} after row {at}");
        }
    }
}

/// mempool/electrs `e55bd2a` `summary_group` collates the history rows of
/// every posted script by txid and sums funding minus spending over all of
/// them (`collate_summaries`, `src/new_index/schema.rs:657-754`). A tx that
/// spends 5 BTC of A and pays 3 BTC to B and 1 BTC back to A is one row
/// worth -1 BTC on `POST /scripthashes/txs/summary [A, B]`; the 5 BTC
/// funding of A is one row worth 5 BTC. Each script posted alone keeps its
/// own net value.
#[tokio::test]
async fn multi_summary_sums_a_shared_tx_over_the_scripts() {
    let (_a, spk_a) = regtest_p2wpkh();
    let (_b, spk_b) = regtest_p2wpkh_sk(9);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));
    let (_dir, q) = temp_query("multi-summary-sum");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut fund = same_height_pay(0x31, 0x00, spk_a.clone());
    fund.outputs = vec![OutputRecord::unspent(5_0000_0000, spk_a.to_bytes())];
    let fund_txid = fund.tx.txid;
    let prev = q.connect_block(Height(0), &h0, &[cb0, fund]).unwrap();
    let fund_fk = q.block_tx_fks(Height(0)).unwrap()[1];
    let mut spend = same_height_pay(0x32, 0x00, spk_a.clone());
    spend.inputs[0].prev_txid = fund_txid;
    spend.inputs[0].parent = rbitcoin_store::InputParent::Prevout {
        create_fk: fund_fk,
        vout: 0,
    };
    spend.outputs = vec![
        OutputRecord::unspent(3_0000_0000, spk_b.to_bytes()),
        OutputRecord::unspent(1_0000_0000, spk_a.to_bytes()),
    ];
    spend.tx.output_count = 2;
    let spend_txid = spend.tx.txid;
    let (h1, cb1) = coinbase(1, prev, Some(h0.hash));
    q.connect_block(Height(1), &h1, &[cb1, spend]).unwrap();
    let app = app_with_join(Arc::new(q), Arc::new(Mutex::new(JoinCache::default())), true);
    let ids = [spend_txid, fund_txid].map(|id| block_hash_hex(&id));

    let both = serde_json::to_vec(&json!([sh_a, sh_b])).unwrap();
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &both, None).await;
    assert_eq!(row_txids(&rows), vec![ids[0].as_str(), ids[1].as_str()]);
    assert_eq!(rows[0]["value"], -1_0000_0000, "{rows:?}");
    assert_eq!(rows[1]["value"], 5_0000_0000, "{rows:?}");
    let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &both, Some(&ids[0])).await;
    assert_eq!(row_txids(&rows), vec![ids[1].as_str()]);
    assert_eq!(rows[0]["value"], 5_0000_0000, "{rows:?}");

    for (sh, net) in [(&sh_a, -4_0000_0000i64), (&sh_b, 3_0000_0000)] {
        let one = serde_json::to_vec(&json!([sh])).unwrap();
        let rows = post_wallet_rows(&app, "/scripthashes/txs/summary", &one, None).await;
        assert_eq!(rows[0]["txid"], ids[0].as_str(), "{rows:?}");
        assert_eq!(rows[0]["value"], net, "{sh}: {rows:?}");
    }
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
}

async fn template_missing_tip_or_knob() {
    let (_dir, empty) = temp_query("gbt-notip");
    let mut cfg = EsploraConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.block_template = Some(BlockTemplateFn(Arc::new(|| Ok(json!({"height": 1})))));
    let handle = run_esplora(cfg, Arc::new(empty), None)
        .await
        .expect("listen");
    let (st, body) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 503, "{body}");
    handle.shutdown().await;

    let (_dir, q) = temp_query("gbt-404");
    let cfg = EsploraConfig::new("127.0.0.1:0".parse().unwrap());
    let handle = run_esplora(cfg, Arc::new(q), None)
        .await
        .expect("listen");
    let (st, body) = http_get(handle.local_addr, "/block-template").await;
    assert_eq!(st, 404, "{body}");
    handle.shutdown().await;
}

/// Cap below the create count: chain stats stay 503, and `/txs` matches
/// `/txs/summary` including each row's net value.
#[tokio::test]
async fn address_page_under_cap_matches_summary() {
    let (addr, spk) = regtest_p2wpkh();
    let (_dir, q) = temp_query("esplora-addr-page");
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

    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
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
    handle.shutdown().await;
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
/// `kept` once and `stale_only` never, and `/txs` lists each confirmed
/// transaction once.
#[tokio::test]
async fn a_replaced_block_leaves_no_output_in_the_chain_stats() {
    let (addr, spk) = regtest_p2wpkh();
    let (_dir, q) = temp_query("esplora-replaced-block-stats");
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

    q.disconnect_tip().unwrap();
    let (block_b, cb_b) = competing_coinbase(4, prev3, parent3);
    assert_ne!(block_b.hash, block_a.hash);
    q.connect_block(Height(4), &block_b, &[cb_b, kept, fresh])
        .unwrap();

    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}")).await;
    assert_eq!(st, 200, "{body}");
    let stats: Value = serde_json::from_str(&body).unwrap();
    let chain = &stats["chain_stats"];
    assert_eq!(chain["tx_count"], 5, "{body}");
    assert_eq!(chain["funded_txo_count"], 5, "{body}");
    assert_eq!(chain["funded_txo_sum"], 5_0000_0000u64, "{body}");
    assert_eq!(chain["spent_txo_count"], 0, "{body}");
    assert_eq!(chain["spent_txo_sum"], 0, "{body}");

    let (st, txs_body) = http_get(handle.local_addr, &format!("/address/{addr}/txs")).await;
    assert_eq!(st, 200, "{txs_body}");
    let txs: Vec<Value> = serde_json::from_str(&txs_body).unwrap();
    let txids: Vec<&str> = txs.iter().map(|v| v["txid"].as_str().unwrap()).collect();
    let kept_hex = block_hash_hex(&kept_txid);
    assert_eq!(txids.iter().filter(|t| **t == kept_hex).count(), 1, "{txs_body}");
    assert!(txids.contains(&block_hash_hex(&fresh_txid).as_str()), "{txs_body}");
    assert!(!txids.contains(&block_hash_hex(&stale_txid).as_str()), "{txs_body}");
    assert_eq!(txids.len(), 5, "{txs_body}");
    handle.shutdown().await;
}

/// A read that finds a torn extent key answers 503 `scripthash index
/// rebuilding` (not a 500 from the corrupt record), latches the degraded state,
/// and every other script answers 503 too until the rebuild publishes a head.
#[tokio::test]
async fn torn_key_read_is_503_for_every_script_until_rebuilt() {
    let display = |s: &[u8]| hex_encode(script_hash(s));
    use rbitcoin_query::testutil::{heavy_sh_extent_query, tear_sh_extent_head, SH_HEAVY_SCRIPT};
    let (_dir, q, key) = heavy_sh_extent_query("esplora-torn", 0);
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
}

/// A request the timeout layer drops (or whose client left) must keep its SH
/// read guard until its blocking read returns, or the rebuild's wipe would run
/// under that read.
#[tokio::test]
async fn dropped_request_keeps_its_sh_guard_until_the_blocking_read_ends() {
    let (_dir, q, _key) = rbitcoin_query::testutil::heavy_sh_extent_query("esplora-guard", 0);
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
}

#[tokio::test]
async fn esplora_sh_join_and_template() {
    let (a1, spk1) = regtest_p2wpkh();
    let (a2, spk2) = regtest_p2wpkh_sk(9);
    let sh1 = script_hash(spk1.as_bytes());
    let sh2 = script_hash(spk2.as_bytes());
    let (_dir, q) = temp_query("sh-join");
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

/// `--max-sh-creates` (set to 8) admits a script on its creates; the
/// outputs paying it have their own bound
/// ([`rbitcoin_query::scripthash::sh_outputs_bound`], 18). Both scripts have
/// 8 creates. The one with 16 outputs, more than the cap, answers on every
/// address route, a page shorter than its history included. The one with 19
/// is 503 with the cap's text wherever every create is read.
#[tokio::test]
async fn output_cap_counts_outputs_not_transactions() {
    let cap = 8;
    let within: &[u8] = &[0x00, 0x14, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1,
        0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1, 0xa1];
    let past: &[u8] = &[0x00, 0x14, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2,
        0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2, 0xb2];
    let (_dir, q) = temp_query("esplora-output-cap");
    q.set_max_sh_creates(cap);
    assert_eq!(rbitcoin_query::scripthash::sh_outputs_bound(cap), 18);
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    let mut txs = vec![cb0];
    txs.extend((1..=8).map(|tag| pay_outputs(tag, 2, within)));
    let h0fk = q.connect_block(Height(0), &h0, &txs).unwrap();
    let (h1, cb1) = coinbase(1, h0fk, Some(h0.hash));
    let mut txs = vec![cb1, pay_outputs(9, 5, past)];
    txs.extend((10..=16).map(|tag| pay_outputs(tag, 2, past)));
    q.connect_block(Height(1), &h1, &txs).unwrap();
    for script in [within, past] {
        assert_eq!(q.scripthash_create_count(&script_hash(script)).unwrap(), cap);
    }

    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
    let get = |script: &[u8], route: &str| {
        let path = format!("/scripthash/{}{route}", hex_encode(script_hash(script)));
        async move { http_get(handle.local_addr, &path).await }
    };
    let (st, body) = get(within, "").await;
    assert_eq!(st, 200, "{body}");
    let info: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(info["chain_stats"]["tx_count"], 8);
    assert_eq!(info["chain_stats"]["funded_txo_count"], 16);
    for (route, rows) in [
        ("/utxo", 16),
        ("/txs", 8),
        ("/txs?limit=5", 5),
        ("/txs?order=asc&limit=5", 5),
        ("/txs/chain", 8),
        ("/txs/chain?limit=5", 5),
        ("/txs/chain?order=asc&limit=5", 5),
        ("/txs/summary", 8),
        ("/txs/summary?limit=5", 5),
        ("/txs/summary?order=asc&limit=5", 5),
    ] {
        let (st, body) = get(within, route).await;
        assert_eq!(st, 200, "{route}: {body}");
        let answer: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(answer.as_array().unwrap().len(), rows, "{route}");
    }

    let refusal = "scripthash join exceeds --max-sh-creates (at least 19 outputs, cap 8)";
    for route in [
        "",
        "/utxo",
        "/txs?limit=5",
        "/txs/chain?limit=5",
        "/txs/chain?order=asc&limit=5",
        "/txs/summary?limit=5",
    ] {
        let (st, body) = get(past, route).await;
        assert_eq!(st, 503, "{route}: {body}");
        assert!(body.contains(refusal), "{route}: {body}");
    }
    handle.shutdown().await;
}

/// A transaction paying the script once among more outputs than the outputs
/// bound of `--max-sh-creates` (set to 4, bound 9) is refused before its
/// decode: chain stats are 503 with the transaction-wide text, not a 500.
/// One with as many outputs as the bound answers.
#[tokio::test]
async fn transaction_past_the_output_cap_is_503() {
    let paid: &[u8] = &[0x00, 0x14, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3,
        0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3, 0xc3];
    let other: &[u8] = &[0x00, 0x14, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4,
        0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4, 0xd4];
    let (_dir, q) = temp_query("esplora-tx-output-cap");
    q.set_max_sh_creates(4);
    let at: &[u8] = &[0x53];
    let once = |tag, outputs, script: &[u8]| {
        let mut t = pay_outputs(tag, outputs, other);
        t.outputs[0] = OutputRecord::unspent(1, script.to_vec());
        t
    };
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0, once(1, 10, paid), once(2, 9, at)]).unwrap();
    let sh = hex_encode(script_hash(paid));
    let sh_at = hex_encode(script_hash(at));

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
    let (st, body) = http_get(handle.local_addr, &format!("/scripthash/{sh_at}")).await;
    assert_eq!(st, 200, "{body}");
    handle.shutdown().await;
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
    let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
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
    let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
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
        // `/txs/chain` has the shortest page, so its last row is the cursor.
        let chain = read.iter().find(|r| r.0.contains("/txs/chain")).unwrap();
        let rows: Vec<Value> = serde_json::from_str(&chain.2).unwrap();
        pages += 1;
        let Some(tail) = rows.last() else {
            break;
        };
        last = Some(tail["txid"].as_str().unwrap().to_string());
    }
    assert_eq!(pages, 3, "25 rows, then 7, then none");

    q.set_max_sh_creates(14);
    // The multi-script routes do not read the index.
    for path in ["/scripthashes/txs", "/scripthashes/txs/summary"] {
        let (st, body) = http_post(handle.local_addr, path, format!("[\"{sh}\"]").as_bytes()).await;
        assert_eq!(st, 503, "{path}: {body}");
        assert!(body.contains("scripthash join exceeds --max-sh-creates"), "{path}: {body}");
    }
    q.set_sh_spend_index(false).unwrap();
    let (st, body) = http_get(handle.local_addr, &format!("/address/{addr}/txs")).await;
    assert_eq!(st, 503, "{body}");
    assert!(body.contains("scripthash join exceeds --max-sh-creates"), "{body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// `limit` out of range, not a decimal integer, or an `order` other than
/// `asc` and `desc` is 400 with the reason, on every paged route. Without
/// the parameters, and with `order=desc` or `limit=25`, the body is the default page.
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
            let page = if r.ends_with("/txs") {
                50
            } else if r.contains("/txs/summary") {
                5000
            } else {
                25
            };
            for same in [
                "order=desc".to_string(),
                format!("limit={page}"),
                format!("limit={page}&order=desc"),
            ] {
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
        for k in [4usize, 30] {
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

/// A tx for the pool: it spends the coinbase of block 1 and pays `spk`.
fn spend_first_coinbase(spk: &bitcoin::ScriptBuf) -> bitcoin::Transaction {
    use bitcoin::hashes::Hash;
    let mut cb1 = [0u8; 32];
    cb1[0..4].copy_from_slice(&1u32.to_le_bytes());
    cb1[31] = 0xcb;
    bitcoin::Transaction {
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
    }
}

/// `offset` on `/txs/chain` of an address and a scripthash, in both
/// orders: above the cap (the spend index) and below it (the join) every
/// page is the `limit` rows after `offset` of the whole history, and past
/// the end it is empty. An `offset` that is not a decimal integer from 0
/// to the bound at the node's `--max-sh-creates` is 400 naming the bound,
/// and one beside a path cursor is 400, with `--sh-unspent` as without.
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
        for k in [1usize, 7] {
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
    for unspent in [false, true] {
        q.set_sh_unspent(unspent, u64::MAX);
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
    }

    // The other history routes have no offset and say so.
    for r in ["txs", "txs/summary"] {
        let path = format!("/scripthash/{sh}/{r}?offset=1");
        let (st, body) = http_get(a, &path).await;
        let want = "offset is supported on /txs/chain only";
        assert_eq!((st, body.as_str()), (400, want), "{path}");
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
    let pay = spend_first_coinbase(&spk);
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

/// The byte limit of `/txs` counts the mempool rows in front: a page that
/// fits alone is 400 once a mempool tx pays the address. A page of 25 is
/// served either way.
#[tokio::test]
async fn the_byte_limit_of_txs_counts_its_mempool_rows() {
    use bitcoin::consensus::encode::serialize_hex;
    use rbitcoin_esplora::tx_json::HISTORY_TXS_MAX_BYTES;
    use rbitcoin_query::testutil::fixture_pay;
    let (addr, spk) = regtest_p2wpkh();
    let Tracked {
        dir,
        q,
        tip: (mut prev, mut parent, tip),
    } = tracked_address("esplora-pool-bytes", &spk, 28, 14);
    // Scripts this long are over the read budget of a page above the cap.
    q.set_max_sh_creates(0);
    let long_pay = |tag: u32| {
        let mut tx = fixture_pay(tag, spk.as_bytes());
        let mut long = tx.outputs[0].clone();
        long.script = vec![0x61; 16_250];
        tx.outputs.push(long);
        tx.tx.output_count = 2;
        tx
    };
    // Coinbase maturity for the mempool tx. The last of these blocks holds
    // four more long rows, which only the page without a limit reaches.
    for h in tip + 1..=tip + 100 {
        let (header, cb) = coinbase(h, prev, Some(parent));
        let mut txs = vec![cb];
        if h == tip + 100 {
            txs.extend((0..4).map(|i| long_pay(i + 6_000)));
        }
        prev = q.connect_block(Height(h), &header, &txs).unwrap();
        parent = header.hash;
    }
    // The newest block holds the 26 confirmed rows of the page. An `OP_NOP`
    // of a script is nine bytes of reply: 26 of these scripts are 3.8 MB.
    // The mempool tx has 1,500 outputs of over 200 bytes each.
    let (header, cb) = coinbase(tip + 101, prev, Some(parent));
    let mut txs = vec![cb];
    txs.extend((0..26).map(|i| long_pay(i + 5_000)));
    q.connect_block(Height(tip + 101), &header, &txs).unwrap();
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, q, Some(hub)).await.expect("listen");

    let max = usize::try_from(HISTORY_TXS_MAX_BYTES).unwrap();
    let page = format!("/address/{addr}/txs?limit=26");
    let (st, alone) = http_get(handle.local_addr, &page).await;
    assert_eq!((st, page_txids(&alone).len()), (200, 26));
    let mut pay = spend_first_coinbase(&spk);
    pay.output[0].value -= bitcoin::Amount::from_sat(2_000_000);
    let small = bitcoin::TxOut {
        value: bitcoin::Amount::from_sat(1_000),
        script_pubkey: spk.clone(),
    };
    pay.output.extend(vec![small; 1_500]);
    let raw = serialize_hex(&pay);
    let (st, pending) = http_post(handle.local_addr, "/tx", raw.as_bytes()).await;
    assert_eq!(st, 200, "POST /tx: {pending}");
    let (st, over) = http_get(handle.local_addr, &page).await;
    assert!(alone.len() < max, "{} bytes alone", alone.len());
    assert_eq!(st, 400, "{} bytes", over.len());
    let (st, default) = http_get(handle.local_addr, &format!("/address/{addr}/txs")).await;
    assert_eq!(st, 200, "a page without a limit");
    let ids = page_txids(&default);
    assert_eq!((ids.len(), &ids[0]), (50, &pending));
    let rows: Vec<Value> = serde_json::from_str(&default).unwrap();
    let confirmed = serde_json::to_string(&rows[1..]).unwrap();
    assert!(confirmed.len() > max, "{} bytes confirmed", confirmed.len());
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A page of more than 25 full transactions is served up to a reply of
/// exactly the byte limit, the brackets and commas of the array included.
/// One byte more is 400.
#[tokio::test]
async fn a_long_page_is_served_up_to_the_last_byte_of_its_limit() {
    use rbitcoin_esplora::tx_json::HISTORY_TXS_MAX_BYTES;
    use rbitcoin_query::testutil::{fixture_header, fixture_pay, tiny_query_labeled};
    let paid = [0x51u8];
    // The page of 26 transactions whose last one has `script` as an output.
    let page = |script: Vec<u8>| async move {
        let (_dir, q) = tiny_query_labeled("esplora-page-last-byte");
        let txs: Vec<_> = (0..26u32)
            .map(|i| {
                let mut tx = fixture_pay(i + 1, &paid);
                let mut long = tx.outputs[0].clone();
                long.script = if i == 25 { script.clone() } else { vec![0x61; 17_000] };
                tx.outputs.push(long);
                tx.tx.output_count = 2;
                tx
            })
            .collect();
        let header = fixture_header(0, 0, Fk::NULL, None, &txs);
        q.connect_block(Height(0), &header, &txs).unwrap();
        let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
        let handle = run_esplora(cfg, Arc::new(q), None).await.expect("listen");
        let sh = hex_encode(script_hash(&paid));
        let path = format!("/scripthash/{sh}/txs/chain?limit=26");
        let reply = http_get(handle.local_addr, &path).await;
        handle.shutdown().await;
        reply
    };
    // In a script, `OP_NOP` is nine bytes of reply (two of hex, seven of
    // assembly) and `OP_IF` eight, so the two add any number of bytes.
    let longer_by = |bytes: usize| {
        let nops = bytes.div_ceil(9);
        let mut script = vec![0x61u8; 11_000 + nops];
        script[..nops * 9 - bytes].fill(0x63);
        script
    };
    let max = usize::try_from(HISTORY_TXS_MAX_BYTES).unwrap();
    let (st, short) = page(longer_by(0)).await;
    assert_eq!((st, page_txids(&short).len()), (200, 26));
    let room = max - short.len();
    let (st, full) = page(longer_by(room)).await;
    assert_eq!((st, full.len()), (200, max), "exactly the limit");
    let (st, over) = page(longer_by(room + 1)).await;
    assert_eq!(st, 400, "one byte more: {} bytes", over.len());
    assert_eq!(
        over,
        format!("the page's transactions are over {max} bytes, use a smaller limit")
    );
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
    // Chain and mempool stats of one request share one join: the create
    // list is read once, above the cap the spend lists once as well.
    let loads = || {
        q.sample_reset_sh_posting_loads()
            + q.sh_spend_list_loads.swap(0, std::sync::atomic::Ordering::Relaxed)
    };
    for (cap, want) in [(14, 2), (0, 1)] {
        q.set_max_sh_creates(cap);
        loads();
        let (st, body) = http_get(at, &routes[2]).await;
        assert_eq!((st, &body), (200, &read[2].1));
        assert_eq!(loads(), want, "cap {cap}");
    }
    q.set_max_sh_creates(14);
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
    // Kept totals answer the chain half and leave the shared join empty.
    // Without the tx index the mempool half reads the confirmed coins itself.
    q.set_sh_totals(true);
    while q.sh_totals_seed_next(Default::default(), &mut NoPace).unwrap().is_some() {}
    assert!(!q.sh_totals.snapshot().records.is_empty(), "kept");
    q.set_tx_index(false);
    for (p, (st, body)) in routes.iter().zip(&read).skip(2) {
        assert_eq!(http_get(at, p).await, (*st, body.clone()), "{p} kept totals, no tx index");
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Replace the tip block at `height` by one that pays `spk` `pays` times.
#[cfg(debug_assertions)]
fn replace_tip(q: &Query, height: u32, spk: bitcoin::ScriptBuf, pays: u32) {
    let old = q.header_at_height(Height(height)).unwrap().unwrap().1;
    q.disconnect_tip().unwrap();
    let (prev, parent) = q.header_at_height(Height(height - 1)).unwrap().unwrap();
    let (mut header, cb) = coinbase(height, prev, Some(parent.hash));
    header.nonce += pays;
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &parent.hash,
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    assert_ne!(header.hash, old.hash);
    let mut txs = vec![cb];
    txs.extend((0..pays).map(|n| pay_height(500 + n, spk.clone())));
    q.connect_block(Height(height), &header, &txs).unwrap();
}

#[cfg(debug_assertions)]
fn ten_rows(asc: bool) -> handlers::PageSpec {
    handlers::PageSpec {
        limit: Some(10),
        asc,
        offset: 0,
    }
}

/// The tip block is replaced after a read above `--max-sh-creates` took its
/// rows and before the reply leaves. Every route reads again and answers for
/// the block that is on the chain now, with the body the uncapped node gives:
/// the new block's payment is there and the replaced spend is not. The page
/// after a cursor goes on through the same reorg: the pages from there name
/// every later transaction once.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "current_thread")]
async fn a_block_replaced_during_a_read_above_the_cap_is_read_again() {
    use rbitcoin_query::chain_view::before_next_still_live;
    type Read = fn(&AppState, &[u8; 32], Option<[u8; 32]>, bool) -> Response;
    async fn text(resp: Response) -> String {
        let resp = ensure_json(resp).await;
        let st = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8(bytes.to_vec()).unwrap();
        assert_eq!(st, 200, "{body}");
        body
    }
    let (_, spk) = regtest_p2wpkh();
    let sh = script_hash(spk.as_bytes());
    let pages: [(&str, Read); 3] = [
        ("txs", |st, sh, after, asc| {
            handlers::combined_txs(st, sh, None, after, ten_rows(asc), None)
        }),
        ("txs/chain", |st, sh, after, asc| {
            handlers::chain_page_sh(st, sh, after, ten_rows(asc), None, None)
        }),
        ("txs/summary", |st, sh, after, asc| {
            handlers::summary_page_sh(st, sh, after, ten_rows(asc), None, None)
        }),
    ];
    let whole: [(&str, Read); 2] = [
        ("utxo", |st, sh, _, _| handlers::utxo_response(st, sh, None, None)),
        ("stats", |st, sh, _, _| {
            match handlers::sh_stats_json(st, sh, None, None, None, None) {
                Ok((stats, _)) => axum::Json(stats).into_response(),
                Err(refused) => refused,
            }
        }),
    ];
    for (name, read) in pages.into_iter().chain(whole) {
        let Tracked { dir, q, tip } = tracked_address("esplora-reorg-in-read", &spk, 28, 14);
        let st = test_app_state(Arc::new(q));
        let replaced = text(read(&st, &sh, None, false)).await;
        let new_spk = spk.clone();
        before_next_still_live(move |q| replace_tip(q, tip.2, new_spk, 1));
        let got = text(read(&st, &sh, None, false)).await;
        assert_ne!(got, replaced, "{name}: the block was replaced");
        st.query.set_max_sh_creates(0);
        assert_eq!(got, text(read(&st, &sh, None, false)).await, "{name}");
        drop(st);
        let _ = std::fs::remove_dir_all(&dir);
    }
    let Tracked { dir, q, tip } = tracked_address("esplora-reorg-in-walk", &spk, 28, 14);
    let st = test_app_state(Arc::new(q));
    let mut round = 0;
    for (name, read) in pages {
        for asc in [false, true] {
            round += 1;
            st.query.set_max_sh_creates(14);
            let mut rows = page_txids(&text(read(&st, &sh, None, asc)).await);
            let first = rows[9].clone();
            let mut walked = Vec::new();
            let new_spk = spk.clone();
            before_next_still_live(move |q| replace_tip(q, tip.2, new_spk, round));
            while rows.len() == 10 {
                let after = parse_hash32(&rows[9]).unwrap();
                rows = page_txids(&text(read(&st, &sh, Some(after), asc)).await);
                walked.extend(rows.iter().cloned());
            }
            st.query.set_max_sh_creates(0);
            let view = st.query.pin_sh_chain_view().unwrap().unwrap();
            let mut all: Vec<String> = st
                .query
                .scripthash_history_in(&sh, &view)
                .unwrap()
                .iter()
                .map(|row| block_hash_hex(&row.txid))
                .collect();
            if !asc {
                all.reverse();
            }
            let at = all.iter().position(|id| *id == first).unwrap();
            assert_eq!(walked, all[at + 1..], "{name} asc={asc}");
        }
    }
    drop(st);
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
    let reads = [
        format!("/address/{addr}/txs"),
        format!("/address/{addr}/txs?order=asc"),
        format!("/address/{addr}/txs/chain"),
        format!("/address/{addr}/txs/chain/{own}"),
        format!("/address/{addr}/txs/chain/{own}?order=asc"),
        format!("/address/{addr}/txs/summary"),
        format!("/scripthash/{sh}/txs/summary?order=asc"),
        format!("/scripthash/{sh}/txs?after_txid={own}"),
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
    let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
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
    let set = q.sh_unspent_load(&shk).unwrap().expect("kept");
    let marker = rbitcoin_query::sh_unspent::ShUnspentSet {
        anchor: set.anchor,
        too_many: true,
        coins: Vec::new(),
    };
    q.keep_sh_unspent(&shk, &marker).unwrap();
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
    let pages = [
        format!("/address/{addr}/txs"),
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
    while q.sh_totals_seed_next(Default::default(), &mut NoPace).unwrap().is_some() {}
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
/// that the client abandons after 50 ms, and one more it waits for, decode
/// no transaction, so they start no scripthash join: no work keeps running
/// for a client that has gone, and abandoned reads cannot pile joins up side by side.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn abandoned_stats_reads_start_no_join() {
    let (addr, spk) = regtest_p2wpkh();
    let sh = hex_encode(script_hash(spk.as_bytes()));
    let Tracked { dir, q, .. } = tracked_address("esplora-sh-totals-abandoned", &spk, 31, 14);
    q.set_sh_totals(true);
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let _ = q.sample_reset_sh_decode_wave_peak();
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
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 0, "decoded");
    assert_eq!(
        (st, body.as_str()),
        (503, rbitcoin_store::error::SH_TOTALS_SEEDING)
    );
    q.set_max_sh_creates(0);
    let (st, body) = http_get(handle.local_addr, &reads[0]).await;
    assert_eq!(st, 200, "{body}");
    assert!(
        q.sample_reset_sh_decode_wave_peak() > 0,
        "a join decodes its transactions"
    );
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
