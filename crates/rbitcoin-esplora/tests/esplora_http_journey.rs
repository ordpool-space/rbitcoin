use rbitcoin_consensus::testutil::{op_true_out, op_true_script, tx_in_max, tx_in_out_rbf};

async fn start_relay_esplora(
    dir: &std::path::Path,
    q: &Arc<Query>,
) -> (Arc<rbitcoin_net::MempoolHub>, EsploraHandle) {
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(q)).unwrap();
    hub.set_relay_enabled(true);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(q), Some(Arc::clone(&hub)))
        .await
        .expect("listen");
    (hub, handle)
}

struct HttpPad {
    q: Arc<Query>,
    hub: Arc<rbitcoin_net::MempoolHub>,
    addr: SocketAddr,
    /// Coinbase txids by height.
    cbs: Vec<[u8; 32]>,
    hashes: Vec<[u8; 32]>,
    tip_fk: Fk,
}

impl HttpPad {
    fn tip(&self) -> u32 {
        u32::try_from(self.hashes.len() - 1).unwrap()
    }

    fn connect(&mut self, extra: Vec<TxApply>) {
        let h = u32::try_from(self.hashes.len()).unwrap();
        let (header, cb) = coinbase(h, self.tip_fk, self.hashes.last().copied());
        let mut txs = vec![cb];
        txs.extend(extra);
        self.cbs.push(txs[0].tx.txid);
        self.hashes.push(header.hash);
        self.tip_fk = self.q.connect_block(Height(h), &header, &txs).unwrap();
    }
}

fn txids_of(body: &str) -> Vec<String> {
    let rows: Vec<Value> = serde_json::from_str(body).unwrap();
    rows.iter()
        .filter_map(|v| v["txid"].as_str().map(str::to_owned))
        .collect()
}

fn pay_txid(tag: u8) -> [u8; 32] {
    two_script_pay(tag, bitcoin::ScriptBuf::new()).tx.txid
}

async fn empty_chain_has_no_tip(addr: SocketAddr) {
    let (st, raw, _) = http_get_raw(addr, "/blocks/tip/height").await;
    assert_eq!(st, 503);
    assert!(
        header_value(&raw, HDR_CHAIN_TIP).is_none(),
        "empty chain must omit the tip header"
    );
    let (st, _) = http_get(addr, "/blocks/tip/hash").await;
    assert_eq!(st, 503);
    for path in ["/scripthashes/txs", "/scripthashes/txs/summary"] {
        let (st, raw, body) = http_post_raw(addr, path, b"[]").await;
        assert_eq!((st, body.as_str()), (200, "[]"), "{path}");
        assert!(
            header_value(&raw, HDR_CHAIN_TIP).is_none(),
            "{path} on empty chain must omit the tip header"
        );
    }
}

async fn tip_headers_and_powered_by(pad: &HttpPad) {
    let (st, raw, body) = http_get_raw(pad.addr, "/blocks/tip/hash").await;
    assert_eq!(st, 200, "hash body={body}");
    let tip = header_value(&raw, HDR_CHAIN_TIP).expect("X-Bitcoin-Chain-Tip");
    let height = header_value(&raw, HDR_CHAIN_TIP_HEIGHT).expect("height");
    assert_eq!(tip, body);
    assert_eq!(tip, block_hash_hex(pad.hashes.last().unwrap()));
    assert_eq!(height, pad.tip().to_string());
    let expose = header_value(&raw, "access-control-expose-headers").unwrap_or_default();
    assert!(
        expose.to_ascii_lowercase().contains("x-bitcoin-chain-tip"),
        "CORS must expose the tip header: {expose}"
    );

    let (st, raw, body) = http_get_raw(pad.addr, "/blocks/tip/height").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body, pad.tip().to_string());
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(tip.as_str())
    );
    let powered = header_value(&raw, "x-powered-by").expect("X-Powered-By");
    assert!(
        powered.starts_with("rbitcoin-esplora/"),
        "prefix: {powered}"
    );
    let hex_run = powered
        .bytes()
        .collect::<Vec<_>>()
        .windows(5)
        .any(|w| w.iter().all(|b| b.is_ascii_hexdigit()));
    assert!(hex_run, "need ≥5 hex for mempool failover: {powered}");

    let (st, body) = http_get(pad.addr, "/no/such/path").await;
    assert_eq!(st, 404, "404 body={body}");
    assert!(body.to_ascii_lowercase().contains("not found") || body.contains("Not Found"));
}

/// `/txs/chain` takes its cursor in the path. Ignored, the parameter would
/// make every page of a walk the first one.
async fn chain_refuses_after_txid(addr: SocketAddr, sh1: &str, t3: &str) {
    let (address, _) = regtest_p2wpkh();
    for path in [
        format!("/scripthash/{sh1}/txs/chain"),
        format!("/scripthash/{sh1}/txs/chain/{t3}"),
        format!("/address/{address}/txs/chain"),
        format!("/address/{address}/txs/chain/{t3}"),
    ] {
        let (st, body) = http_get(addr, &format!("{path}?after_txid={t3}")).await;
        assert_eq!(st, 400, "{path}: {body}");
        assert_eq!(
            body, "after_txid is not a parameter of /txs/chain; use /txs/chain/:last_seen_txid",
            "{path}"
        );
    }
    let (st, first) = http_get(addr, &format!("/scripthash/{sh1}/txs/chain")).await;
    assert_eq!(st, 200, "{first}");
    let (st, body) = http_get(addr, &format!("/scripthash/{sh1}/txs/chain?after_txid=")).await;
    assert_eq!((st, body), (200, first), "an empty value is omitted");
    // The summary path cursor ignores the parameter, repeated or not.
    for path in [
        format!("/scripthash/{sh1}/txs/summary/{t3}"),
        format!("/address/{address}/txs/summary/{t3}"),
    ] {
        let page = http_get(addr, &path).await;
        assert_eq!(page.0, 200, "{path}: {}", page.1);
        let ignored = http_get(addr, &format!("{path}?after_txid=a&after_txid=b")).await;
        assert_eq!(ignored, page, "{path}");
    }
}

/// `sh1` got t1 then t3; `sh2` got t2 in between.
async fn wallet_pages_after_txid(addr: SocketAddr, sh1: &str) {
    let [t1, t3] = [0x11, 0x33].map(|tag| block_hash_hex(&pay_txid(tag)));
    let (st, body) = http_get(addr, &format!("/scripthash/{sh1}/txs")).await;
    assert_eq!(st, 200, "{body}");
    let all: Vec<Value> = serde_json::from_str(&body).unwrap();
    let ids: Vec<&str> = all.iter().filter_map(|v| v["txid"].as_str()).collect();
    assert_eq!(ids, vec![t3.as_str(), t1.as_str()]);
    let (st, body) = http_get(addr, &format!("/scripthash/{sh1}/txs?after_txid={t3}")).await;
    assert_eq!(st, 200, "{body}");
    let page: Vec<Value> = serde_json::from_str(&body).unwrap();
    let ids: Vec<&str> = page.iter().filter_map(|v| v["txid"].as_str()).collect();
    assert_eq!(ids, vec![t1.as_str()]);
    let (st, body) = http_get(
        addr,
        &format!("/scripthash/{sh1}/txs/summary?after_txid={t3}"),
    )
    .await;
    assert_eq!(st, 200, "{body}");
    let sum: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(sum[0]["txid"], t1);
    assert_eq!(sum[0]["tx_position"], 1, "pay sits after the coinbase: {sum:?}");
    assert!(!sum.iter().any(|v| v["txid"] == t3));

    let unknown = "ff".repeat(32);
    for path in [
        format!("/scripthash/{sh1}/txs?after_txid={unknown}"),
        format!("/scripthash/{sh1}/txs/summary?after_txid={unknown}"),
    ] {
        let (st, body) = http_get(addr, &path).await;
        assert_eq!(st, 422, "{path}: {body}");
        assert!(body.contains("after_txid not found"), "{body}");
    }
    let (st, body) = http_get(addr, &format!("/scripthash/{sh1}/txs?after_txid=zz")).await;
    assert_eq!(st, 422, "{body}");
    chain_refuses_after_txid(addr, sh1, &t3).await;
    let (st, body) = http_get(addr, &format!("/scripthash/{sh1}/txs/chain/{t3}")).await;
    assert_eq!(st, 200, "{body}");
    let page: Vec<Value> = serde_json::from_str(&body).unwrap();
    let ids: Vec<&str> = page.iter().filter_map(|v| v["txid"].as_str()).collect();
    assert_eq!(ids, vec![t1.as_str()]);

    foreign_chain_cursor_is_not_this_page(addr, sh1, &t1, &t3).await;
}

/// Combined `/txs` with a confirmed cursor is the chain page: the mempool tx
/// stays off the body. A mempool cursor keeps only the mempool tail, then
/// that same confirmed page. An unknown cursor stays 422.
async fn chain_cursor_matches_chain_page(pad: &HttpPad, mempool_tx: &bitcoin::Transaction) {
    let sh = hex_encode(script_hash(&[0x51]));
    let mem_hex = display_txid(mempool_tx.compute_txid());
    let confirmed = block_hash_hex(pad.cbs.last().expect("tip coinbase"));

    let (st, chain) = http_get(
        pad.addr,
        &format!("/scripthash/{sh}/txs/chain/{confirmed}?limit=50"),
    )
    .await;
    assert_eq!(st, 200, "{chain}");
    let (st, combined) = http_get(
        pad.addr,
        &format!("/scripthash/{sh}/txs?after_txid={confirmed}"),
    )
    .await;
    assert_eq!(st, 200, "{combined}");
    assert_eq!(combined, chain, "confirmed cursor is the chain page");
    assert!(
        !combined.contains(&mem_hex),
        "mempool tx on a confirmed cursor: {combined}"
    );

    let (st, first_chain) = http_get(pad.addr, &format!("/scripthash/{sh}/txs/chain?limit=50")).await;
    assert_eq!(st, 200, "{first_chain}");
    let (st, after_mem) = http_get(
        pad.addr,
        &format!("/scripthash/{sh}/txs?after_txid={mem_hex}"),
    )
    .await;
    assert_eq!(st, 200, "{after_mem}");
    assert_eq!(
        after_mem, first_chain,
        "one mempool tx leaves an empty tail, then the confirmed page"
    );
    assert!(!after_mem.contains(&mem_hex), "{after_mem}");

    let unknown = "ff".repeat(32);
    let (st, body) = http_get(
        pad.addr,
        &format!("/scripthash/{sh}/txs?after_txid={unknown}"),
    )
    .await;
    assert_eq!(st, 422, "{body}");
    assert!(body.contains("after_txid not found"), "{body}");
}

async fn foreign_chain_cursor_is_not_this_page(addr: SocketAddr, sh1: &str, t1: &str, t3: &str) {
    let t2 = block_hash_hex(&pay_txid(0x22));
    for path in [
        format!("/scripthash/{sh1}/txs?after_txid={t2}"),
        format!("/scripthash/{sh1}/txs/summary?after_txid={t2}"),
        format!("/scripthash/{sh1}/txs/chain/{t2}"),
    ] {
        let (st, body) = http_get(addr, &path).await;
        assert_eq!(st, 422, "{path}: {body}");
        assert!(body.contains("after_txid not found"), "{body}");
        assert!(!body.contains(t1) && !body.contains(t3), "{path}: {body}");
    }
}

async fn post_stamped_rows(pad: &HttpPad, path: &str, body: &[u8]) -> Vec<Value> {
    let tip_hash = block_hash_hex(pad.hashes.last().unwrap());
    let tip_height = pad.tip().to_string();
    let (st, raw, resp) = http_post_raw(pad.addr, path, body).await;
    assert_eq!(st, 200, "{path}: {resp}");
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(tip_hash.as_str()),
        "{path}: tip hash header"
    );
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(),
        Some(tip_height.as_str()),
        "{path}: tip height header"
    );
    serde_json::from_str(&resp).unwrap()
}

async fn wallet_posts_scripthashes(pad: &HttpPad, a: [&str; 2], sh: [&str; 2]) {
    let addr = pad.addr;
    let [t1, t2, t3] = [0x11, 0x22, 0x33].map(|tag| block_hash_hex(&pay_txid(tag)));
    let unknown = "ff".repeat(32);
    let body = serde_json::to_vec(&json!(sh)).unwrap();
    let addrs_body = serde_json::to_vec(&json!(a)).unwrap();
    let rows = post_stamped_rows(pad, "/scripthashes/txs", &body).await;
    let ids: Vec<&str> = rows.iter().filter_map(|v| v["txid"].as_str()).collect();
    assert_eq!(ids, vec![t3.as_str(), t2.as_str(), t1.as_str()], "{rows:?}");
    let rows = post_stamped_rows(pad, "/addresses/txs", &addrs_body).await;
    assert_eq!(rows[0]["txid"], t3);
    let rows = post_stamped_rows(pad, "/scripthashes/txs/summary", &body).await;
    assert_eq!(rows[0]["txid"], t3);
    assert_eq!(rows[1]["txid"], t2);
    let rows = post_stamped_rows(pad, "/addresses/txs/summary", &addrs_body).await;
    assert_eq!(rows[0]["txid"], t3);
    for path in [
        format!("/scripthashes/txs?after_txid={t3}"),
        format!("/scripthashes/txs/summary?after_txid={t3}"),
    ] {
        let rows = post_stamped_rows(pad, &path, &body).await;
        assert_eq!(rows[0]["txid"], t2, "{path}");
        assert!(!rows.iter().any(|v| v["txid"] == t3), "{path}");
    }
    let foreign = block_hash_hex(&pad.cbs[1]);
    for cursor in [&unknown, &foreign] {
        let (st, resp) = http_post(
            addr,
            &format!("/scripthashes/txs?after_txid={cursor}"),
            &body,
        )
        .await;
        assert_eq!(st, 422, "{resp}");
        assert!(resp.contains("after_txid not found"), "{resp}");
    }
    cursor_outside_one_script_is_422(addr, a[0], sh[0], &t1, &t2, &t3).await;
    let exactly: Vec<String> = (0..300).map(|_| "aa".repeat(32)).collect();
    let (st, resp) = http_post(
        addr,
        "/scripthashes/txs",
        &serde_json::to_vec(&exactly).unwrap(),
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert!(!resp.contains("body too long"), "{resp}");
    let too: Vec<String> = (0..301).map(|_| "aa".repeat(32)).collect();
    let (st, resp) = http_post(
        addr,
        "/scripthashes/txs",
        &serde_json::to_vec(&too).unwrap(),
    )
    .await;
    assert_eq!(st, 422, "{resp}");
    assert!(resp.contains("body too long"), "{resp}");
}

/// electrs reads `/scripthash/:hash` as `sha256(scriptPubKey)` hex in digest
/// order. The byte-reversed (Electrum) spelling names another script.
async fn scripthash_path_is_digest_order(addr: SocketAddr, address: &str, spk: &[u8]) {
    let digest = script_hash(spk);
    let mut reversed = digest;
    reversed.reverse();
    let tx_count = |body: &str| {
        let v: Value = serde_json::from_str(body).unwrap();
        v["chain_stats"]["tx_count"].as_u64().unwrap()
    };
    let (st, by_address) = http_get(addr, &format!("/address/{address}")).await;
    assert_eq!(st, 200, "{by_address}");
    let (st, plain) = http_get(addr, &format!("/scripthash/{}", hex_encode(digest))).await;
    assert_eq!(st, 200, "{plain}");
    let (st, flipped) = http_get(addr, &format!("/scripthash/{}", hex_encode(reversed))).await;
    assert_eq!(st, 200, "{flipped}");
    assert!(tx_count(&by_address) > 0, "{by_address}");
    assert_eq!(tx_count(&plain), tx_count(&by_address), "{plain}");
    assert_eq!(tx_count(&flipped), 0, "{flipped}");
}

async fn cursor_outside_one_script_is_422(
    addr: SocketAddr,
    address: &str,
    sh: &str,
    t1: &str,
    t2: &str,
    t3: &str,
) {
    let only = serde_json::to_vec(&json!([sh])).unwrap();
    let (st, resp) = http_post(addr, &format!("/scripthashes/txs?after_txid={t2}"), &only).await;
    assert_eq!(st, 422, "{resp}");
    assert!(resp.contains("after_txid not found"), "{resp}");
    assert!(!resp.contains(t1) && !resp.contains(t3), "{resp}");
    let (st, resp) = http_get(addr, &format!("/address/{address}/txs?after_txid={t2}")).await;
    assert_eq!(st, 422, "{resp}");
    assert!(resp.contains("after_txid not found"), "{resp}");
}

/// Packed SH `/txs` runs on `spawn_blocking`, so tip height still answers on
/// the test's single worker.
async fn tip_height_overlaps_scripthash_txs(pad: &HttpPad) {
    let addr = pad.addr;
    let t0 = Instant::now();
    let txs_path = format!("/scripthash/{}/txs", hex_encode(script_hash(&[0x51])));
    let h_txs = tokio::spawn(async move { http_get(addr, &txs_path).await });
    let h_tip = tokio::spawn(async move { http_get(addr, "/blocks/tip/height").await });
    let (txs, tip) = tokio::join!(h_txs, h_tip);
    let (st_txs, _) = txs.unwrap();
    let (st_tip, body_tip) = tip.unwrap();
    assert_eq!(st_txs, 200);
    assert_eq!(st_tip, 200, "{body_tip}");
    assert_eq!(body_tip, pad.tip().to_string());
    assert!(t0.elapsed().as_secs() < 2);
}

/// `POST /tx` of a tx already in the pool is 200 and its txid, as Esplora in
/// front of Core answers (Core `BroadcastTransaction`): the same bytes, and
/// the same txid under another witness. A tx with a missing input is still
/// 400.
async fn repost_answers_the_txid(pad: &HttpPad, spend: &bitcoin::Transaction) {
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    let txid = spend.compute_txid();
    let mut rewitnessed = spend.clone();
    rewitnessed.input[0].witness.push([0x01]);
    for raw in [serialize_hex(spend), serialize_hex(&rewitnessed)] {
        let (st, body) = http_post(pad.addr, "/tx", raw.as_bytes()).await;
        assert_eq!((st, body.as_str()), (200, display_txid(txid).as_str()));
    }
    let mut orphan = spend.clone();
    orphan.input[0].previous_output.txid = bitcoin::Txid::from_byte_array([0x11; 32]);
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&orphan).as_bytes()).await;
    assert_eq!(st, 400, "{body}");
}

/// A mempool-only spend is full Esplora JSON (not a stub) on every route.
async fn mempool_spend_is_full_json(pad: &HttpPad) -> bitcoin::Transaction {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    

    let addr = pad.addr;
    let spend = tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(pad.cbs[0]), 0)], vec![op_true_out(50_0000_0000 - 1_000)]);
    let (st, body) = http_post(addr, "/tx", serialize_hex(&spend).as_bytes()).await;
    assert_eq!(st, 200, "POST /tx: {body}");
    let txid_hex = display_txid(spend.compute_txid());
    assert_eq!(body, txid_hex);
    assert!(pad.hub.contains(&spend.compute_txid()));
    assert!(
        pad.hub.is_local_origin(&spend.compute_txid()),
        "POST /tx is a local submit"
    );
    let sh_hex = hex_encode(script_hash(&[0x51]));

    let (st, body) = http_get(addr, &format!("/scripthash/{sh_hex}/txs/mempool")).await;
    assert_eq!(st, 200, "{body}");
    let arr: Value = serde_json::from_str(&body).unwrap();
    let row = arr
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["txid"] == txid_hex)
        .expect("mempool list contains spend");
    for key in ["vin", "vout", "size", "weight"] {
        assert!(row.get(key).is_some(), "stub omitted {key}: {row}");
    }
    assert_eq!(row["status"]["confirmed"], false);
    assert_eq!(row["fee"], 1_000);

    let (st, body) = http_get(addr, &format!("/scripthash/{sh_hex}/txs")).await;
    assert_eq!(st, 200, "{body}");
    let arr: Value = serde_json::from_str(&body).unwrap();
    let row = arr
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["txid"] == txid_hex)
        .expect("combined /txs contains spend");
    assert!(row.get("vin").is_some(), "combined stub omitted vin: {row}");

    let (st, body) = http_get(addr, &format!("/tx/{txid_hex}")).await;
    assert_eq!(st, 200, "GET /tx mempool-only: {body}");
    let full: Value = serde_json::from_str(&body).unwrap();
    for key in ["vin", "vout", "size", "weight"] {
        assert!(full.get(key).is_some(), "GET /tx omitted {key}: {full}");
    }
    assert_eq!(full["status"]["confirmed"], false);
    let (st, body) = http_get(addr, &format!("/tx/{txid_hex}/status")).await;
    assert_eq!(st, 200, "GET /tx status mempool-only: {body}");
    let status: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status["confirmed"], false);

    spend
}

/// The spent coinbase shows the mempool spend; `?asof=` hides it.
async fn mempool_spend_outspends_and_hex(pad: &HttpPad, spend: &bitcoin::Transaction) {
    use bitcoin::consensus::encode::serialize_hex;

    let addr = pad.addr;
    let txid_hex = display_txid(spend.compute_txid());
    let cb0 = block_hash_hex(&pad.cbs[0]);
    let (st, body) = http_get(addr, &format!("/tx/{cb0}/outspend/0")).await;
    assert_eq!(st, 200, "mempool-spent confirmed coin: {body}");
    let os: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(os["spent"], true, "{os}");
    assert_eq!(os["txid"], txid_hex);
    assert_eq!(os["status"]["confirmed"], false);
    let (st, body) = http_get(addr, &format!("/tx/{txid_hex}/outspend/0")).await;
    assert_eq!(st, 200, "mempool-only create outspend: {body}");
    let os: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(os["spent"], false, "{os}");
    for path in [
        format!("/tx/{cb0}/outspend/4294967295"),
        format!("/tx/{txid_hex}/outspend/4294967295"),
    ] {
        let (st, body) = http_get(addr, &path).await;
        assert_eq!(st, 200, "vout past the outputs: {path} {body}");
        assert_eq!(body, r#"{"spent":false}"#, "{path}");
    }
    let asof0 = block_hash_hex(&pad.hashes[0]);
    let (st, body) = http_get(addr, &format!("/tx/{cb0}/outspend/0?asof={asof0}")).await;
    assert_eq!(st, 200, "asof outspend: {body}");
    let os: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(os["spent"], false, "asof omits mempool spend: {os}");

    let (st, hex_body) = http_get(addr, &format!("/tx/{txid_hex}/hex")).await;
    assert_eq!(st, 200, "{hex_body}");
    assert_eq!(hex_body, serialize_hex(spend));
    let (st, _) = http_get(addr, &format!("/tx/{txid_hex}/raw")).await;
    assert_eq!(st, 200);
}

async fn junk_paths_asof_and_post(addr: SocketAddr, genesis: &[u8; 32]) {
    let h0hex = block_hash_hex(genesis);
    for (path, want) in [
        ("/block/zz".to_string(), 400),
        ("/tx/aa".into(), 400),
        ("/scripthash/aa".into(), 400),
        ("/block-height/nope".into(), 400),
        ("/address/not-an-address".into(), 400),
        (format!("/tx/{h0hex}/outspend/nope"), 400),
        (format!("/tx/{}/outspend/0", "ab".repeat(32)), 404),
        ("/blocks/nope".into(), 400),
        (format!("/tx/{h0hex}?asof={h0hex}"), 404),
        (format!("/mempool?asof={h0hex}"), 404),
        (format!("/mempool?%61sof={h0hex}"), 404),
        (format!("/tx/{h0hex}/status?asof=zz"), 404),
        (format!("/tx/{h0hex}/status?asof="), 404),
        ("/tx/aa/status?asof=nothex".into(), 404),
        ("/tx".into(), 405),
    ] {
        let (st, body) = http_get(addr, &path).await;
        assert_eq!(st, want, "{path}: {body}");
    }

    let not_hex = format!("[\"{}\"]", "zz".repeat(60));
    for (path, body, want) in [
        ("/tx", &b"zz"[..], Some("invalid hex")),
        ("/tx", b"", None),
        ("/txs/package", b"{}", Some("invalid json")),
        ("/txs/package", b"not-json", Some("invalid json")),
        ("/txs/package", b"[1]", Some("invalid json")),
        ("/txs/package", b"[\"00\"]", Some("Invalid transaction size for item 0")),
        ("/txs/package", not_hex.as_bytes(), Some("Invalid transaction hex for item 0")),
        (
            "/txs/package",
            b"[]",
            Some(r#"submitpackage RPC error: {"code":-8,"message":"Array must contain between 1 and 25 transactions."}"#),
        ),
    ] {
        let (st, resp) = http_post(addr, path, body).await;
        assert_eq!(st, 400, "{path}: {resp}");
        if let Some(needle) = want {
            assert!(resp.contains(needle), "{path}: {resp}");
        }
    }

    let sh = hex_encode(script_hash(&[0x51]));
    let (st, body) = http_get(
        addr,
        &format!("/scripthash/{sh}/txs/summary?asof={h0hex}"),
    )
    .await;
    assert_eq!(st, 200, "summary accepts ?asof=: {body}");
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert!(
        rows.iter().any(|r| r["tx_position"] == 0),
        "genesis coinbase is position 0: {body}"
    );
}

/// A same-height replace restamps a scripthash read. `/mempool` never pins a view.
async fn tip_coinbase_output(pad: &HttpPad) -> (String, Value, String) {
    let h = pad.tip();
    let out_path = format!("/block-height/{h}/tx/0/out/0");
    let (st, body) = http_get(pad.addr, &out_path).await;
    assert_eq!(st, 200, "tip coinbase output: {body}");
    let out: Value = serde_json::from_str(&body).unwrap();
    let missing = format!("/block-height/{h}/tx/1/out/0");
    let (st, gap) = http_get(pad.addr, &missing).await;
    assert_eq!(st, 404, "coinbase-only block has no index 1: {gap}");
    (out_path, out, missing)
}

async fn same_height_replace_restamps(pad: &mut HttpPad) {
    let (out_path, before, missing) = tip_coinbase_output(pad).await;
    let old_hash = block_hash_hex(pad.hashes.last().unwrap());
    assert_eq!(before["status"]["block_hash"], old_hash, "{before}");
    assert_eq!(before["scriptpubkey"], "51", "{before}");

    let sh_hex = hex_encode(script_hash(&[0x51]));
    let path = format!("/scripthash/{sh_hex}/utxo");
    let (st, raw_a, _) = http_get_raw(pad.addr, &path).await;
    assert_eq!(st, 200, "utxo A");
    let tip_a = header_value(&raw_a, HDR_CHAIN_TIP).expect("tip A");
    assert_eq!(tip_a, block_hash_hex(pad.hashes.last().unwrap()));

    pad.q.disconnect_tip().unwrap();
    let h = pad.tip();
    pad.hashes.pop();
    pad.cbs.pop();
    let parent = *pad.hashes.last().unwrap();
    let prev_fk = pad.q.tip_header_fk().unwrap().unwrap();
    let (mut hb, tb) = coinbase(h, prev_fk, Some(parent));
    hb.nonce = hb.nonce.wrapping_add(1);
    hb.hash = rbitcoin_store::block_header_hash(
        hb.version,
        &parent,
        &hb.merkle_root,
        hb.timestamp,
        hb.bits,
        hb.nonce,
    );
    pad.cbs.push(tb.tx.txid);
    pad.hashes.push(hb.hash);
    pad.tip_fk = pad.q.connect_block(Height(h), &hb, &[tb]).unwrap();

    let (st, raw_b, _) = http_get_raw(pad.addr, &path).await;
    assert_eq!(st, 200, "utxo B");
    let tip_b = header_value(&raw_b, HDR_CHAIN_TIP).expect("tip B");
    assert_eq!(tip_b, block_hash_hex(&hb.hash));
    assert_ne!(tip_a, tip_b);

    let (st, body) = http_get(pad.addr, &out_path).await;
    assert_eq!(st, 200, "replaced tip still has index 0: {body}");
    let after: Value = serde_json::from_str(&body).unwrap();
    let new_hash = block_hash_hex(&hb.hash);
    assert_eq!(after["status"]["block_hash"], new_hash, "{after}");
    assert_ne!(after["status"]["block_hash"], old_hash);
    assert_eq!(after["scriptpubkey"], before["scriptpubkey"], "{after}");
    assert_eq!(after["value"], before["value"], "{after}");
    assert_eq!(after["spent"], false, "{after}");
    let (st, body) = http_get(pad.addr, &missing).await;
    assert_eq!(st, 404, "replaced block still has no index 1: {body}");

    let (st, raw, body) = http_get_raw(pad.addr, "/mempool").await;
    assert_eq!(
        st, 200,
        "mempool must not 503 on same-height replace: {body}"
    );
    assert!(
        header_value(&raw, HDR_CHAIN_TIP).is_none(),
        "mempool must not pin/stamp a chain view"
    );
}

/// Once the tip is past the prune window, old tx JSON is partial and raw is 404.
async fn pruned_tail_is_partial_json(pad: &mut HttpPad) {
    while pad.hashes.len() < 300 {
        pad.connect(vec![]);
    }
    pad.q.set_prune_seqsigwit(true).unwrap();
    pad.q.apply_prune_seqsigwit_tip().unwrap();

    let tx0 = block_hash_hex(&pad.cbs[0]);
    let (st, body) = http_get(pad.addr, &format!("/tx/{tx0}")).await;
    assert_eq!(st, 200, "{body}");
    let (st, by_pos) = http_get(pad.addr, "/block-height/0/tx/0").await;
    assert_eq!(st, 200, "pruned position tx: {by_pos}");
    assert_eq!(by_pos, body, "pruned position tx matches GET /tx");
    let row: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(row["txid"], tx0);
    assert_eq!(row["pruned"], true);
    assert_eq!(row["vin"][0]["is_coinbase"], true, "{row}");
    assert!(row["vin"][0].get("witness").is_none(), "{row}");
    assert!(row.get("vout").is_some());

    let (st, body) = http_get(pad.addr, &format!("/tx/{tx0}/raw")).await;
    assert_eq!(st, 404, "{body}");
    assert!(body.contains("pruned"), "{body}");

    let h0 = block_hash_hex(&pad.hashes[0]);
    let (st, body) = http_get(pad.addr, &format!("/block/{h0}/txs")).await;
    assert_eq!(st, 200, "{body}");
    let arr: Value = serde_json::from_str(&body).unwrap();
    assert!(
        arr.as_array()
            .unwrap()
            .iter()
            .any(|t| t["txid"] == tx0 && t["pruned"] == true),
        "{body}"
    );

    let summary = format!("/block/{h0}/txs/summary");
    let (st, body) = http_get(pad.addr, &summary).await;
    assert_eq!(st, 200, "stamped pruned block: {body}");
    let rows: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rows[0][0], tx0, "{body}");
    assert_eq!(rows[0][3], 50_0000_0000u64, "{body}");
    let cb0 = pad.q.block_tx_fks(Height(0)).unwrap()[0];
    pad.q
        .store()
        .write_txstat_row(
            cb0,
            &rbitcoin_store::TxStatRow {
                fee_sat: 0,
                base: 0,
                wit_extra: 0,
            },
        )
        .unwrap();
    let (st, body) = http_get(pad.addr, &summary).await;
    assert_eq!((st, body.as_str()), (404, "pruned"), "unstamped pruned block");
}

/// More than 50 mempool txs on one script page in one order, display-hex
/// descending, on `GET` and `POST`. The 50th is the cursor to the rest, and
/// the last is the cursor to the confirmed page.
#[tokio::test(flavor = "current_thread")]
async fn mempool_cursors_walk_one_script_past_the_first_page() {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    

    let (dir, q) = temp_query("mempool-past-page");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..152u32 {
        pad.connect(Vec::new());
    }
    let sh = hex_encode(script_hash(&[0x51]));
    let mut admitted = Vec::new();
    for i in 0..51u32 {
        let tx = tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(pad.cbs[i as usize]), 0)], vec![op_true_out(50_0000_0000 - 2_000 - u64::from(i))]);
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx {i}: {body}");
        admitted.push(tx.compute_txid().to_byte_array());
    }
    let mut desc: Vec<String> = admitted.iter().map(block_hash_hex).collect();
    desc.sort_by(|a, b| b.cmp(a));
    let past = desc.last().unwrap().clone();
    let (st, chain) = http_get(pad.addr, &format!("/scripthash/{sh}/txs/chain?limit=50")).await;
    assert_eq!(st, 200, "{chain}");
    let (st, combined) =
        http_get(pad.addr, &format!("/scripthash/{sh}/txs?after_txid={past}")).await;
    assert_eq!(st, 200, "{combined}");
    assert_eq!(
        combined, chain,
        "the last mempool cursor is the confirmed page"
    );
    let one = serde_json::to_vec(&json!([sh])).unwrap();
    let (on_page, more) = desc.split_at(handlers::MEMPOOL_TX_PAGE);
    let (st, mem) = http_get(pad.addr, &format!("/scripthash/{sh}/txs/mempool")).await;
    assert_eq!(st, 200, "{mem}");
    assert_eq!(txids_of(&mem), on_page);
    let mut second = more.to_vec();
    second.extend(txids_of(&chain));
    second.truncate(handlers::MEMPOOL_TX_PAGE);
    for (after, want) in [
        (String::new(), on_page),
        (format!("?after_txid={}", on_page.last().unwrap()), &second),
        (format!("?after_txid={past}"), &txids_of(&chain)),
    ] {
        let (st, got) = http_get(pad.addr, &format!("/scripthash/{sh}/txs{after}")).await;
        assert_eq!(st, 200, "{got}");
        assert_eq!(txids_of(&got), want, "GET {after}");
        let (st, posted) =
            http_post(pad.addr, &format!("/scripthashes/txs{after}"), &one).await;
        assert_eq!(st, 200, "{posted}");
        assert_eq!(posted, got, "POST {after} is the same page");
    }
    let first = desc[0].clone();
    let (st, page) = http_post(pad.addr, "/scripthashes/txs", &one).await;
    assert_eq!(st, 200, "{page}");
    let page_ids = txids_of(&page);
    assert!(page_ids.iter().any(|id| id == &first), "{page}");
    let (st, tail) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={first}"),
        &one,
    )
    .await;
    assert_eq!(st, 200, "{tail}");
    let tail_ids = txids_of(&tail);
    assert!(!tail_ids.iter().any(|id| id == &first), "{tail}");
    let mid = block_hash_hex(&pad.cbs[80]);
    let (st, chain) = http_get(pad.addr, &format!("/scripthash/{sh}/txs/chain/{mid}?limit=50")).await;
    assert_eq!(st, 200, "{chain}");
    let (st, posted) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={mid}"),
        &one,
    )
    .await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(posted, chain, "a chain cursor drops the mempool page");
    let foreign = hex_encode(script_hash(&[0x00]));
    let (st, missing) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={first}"),
        &serde_json::to_vec(&json!([foreign])).unwrap(),
    )
    .await;
    assert_eq!(st, 422, "{missing}");
    assert!(missing.contains("after_txid not found"), "{missing}");

    handle.shutdown().await;
}

/// Bulk `/addresses/txs` and `/scripthashes/txs` deduplicate, sort, apply
/// `after_txid`, and cap mempool rows at [`handlers::MEMPOOL_TX_PAGE`] before
/// building any tx JSON.
#[tokio::test(flavor = "current_thread")]
async fn multi_mempool_dedups_skips_and_caps_before_json_build() {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    use bitcoin::ScriptBuf;

    let (dir, q) = temp_query("multi-mempool-cap");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };

    let shared_pairs: Vec<(String, ScriptBuf)> = (1u8..=20).map(regtest_p2wpkh_sk).collect();
    let shared_addrs: Vec<String> = shared_pairs.iter().map(|(a, _)| a.clone()).collect();
    let shared_shs: Vec<String> = shared_pairs
        .iter()
        .map(|(_, spk)| hex_encode(script_hash(spk.as_bytes())))
        .collect();
    let (_, spk_a) = regtest_p2wpkh_sk(21);
    let (_, spk_b) = regtest_p2wpkh_sk(22);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));

    let mut fan_txid = [0u8; 32];
    fan_txid[0] = 0x40;
    fan_txid[31] = 0xaa;
    let fan_tx = TxApply {
        tx: TxRecord {
            txid: fan_txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 61,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: (0..61)
            .map(|_| OutputRecord::unspent(5_000_000, vec![0x51]))
            .collect(),
    };
    pad.connect(Vec::new());
    let c_old = two_script_pay(0x41, shared_pairs[0].1.clone());
    let c_old_id = block_hash_hex(&c_old.tx.txid);
    pad.connect(vec![fan_tx, c_old]);
    let c_new = two_script_pay(0x42, shared_pairs[0].1.clone());
    let c_new_id = block_hash_hex(&c_new.tx.txid);
    pad.connect(vec![c_new]);

    // One mempool batch tx paying all 20 distinct addresses.
    let shared_mp_tx = tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(fan_txid), 0)], shared_pairs
            .iter()
            .map(|(_, spk)| tx_out(249_900, spk.clone()))
            .collect());
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&shared_mp_tx).as_bytes()).await;
    assert_eq!(st, 200, "POST /tx shared: {body}");
    let shared_mp_id = shared_mp_tx.compute_txid().to_string();

    let shared_addrs_body = serde_json::to_vec(&shared_addrs).unwrap();
    #[cfg(debug_assertions)]
    let _ = pad.q.store().txs.sample_reset_body_decodes();
    let (st, resp) = http_post(pad.addr, "/addresses/txs", &shared_addrs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        txids_of(&resp),
        vec![shared_mp_id.clone(), c_new_id.clone(), c_old_id.clone()]
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        3,
        "20 scripts sharing 1 mempool tx + 2 confirmed txs must decode 3 bodies total"
    );

    let (st, resp) = http_post(
        pad.addr,
        &format!("/addresses/txs?after_txid={shared_mp_id}"),
        &shared_addrs_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(txids_of(&resp), vec![c_new_id.clone(), c_old_id.clone()]);
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        2,
        "mempool cursor leaving 0 mempool rows must build 0 mempool txs"
    );

    let (st, resp) = http_post(
        pad.addr,
        &format!("/addresses/txs?after_txid={c_new_id}"),
        &shared_addrs_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(txids_of(&resp), vec![c_old_id.clone()]);
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        1,
        "confirmed cursor must skip mempool builds entirely"
    );

    // 60 distinct mempool txs across two scripts (30 each).
    let mut distinct_mp = Vec::with_capacity(60);
    for i in 0..60usize {
        let spk = if i < 30 { spk_a.clone() } else { spk_b.clone() };
        let tx = tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(fan_txid), (1 + i) as u32)], vec![tx_out(5_000_000 - 2_000 - i as u64, spk)]);
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx distinct {i}: {body}");
        distinct_mp.push(tx.compute_txid().to_string());
    }
    distinct_mp.sort_by(|a, b| b.cmp(a));

    let pair_body = serde_json::to_vec(&json!([&sh_a, &sh_b])).unwrap();
    #[cfg(debug_assertions)]
    let _ = pad.q.store().txs.sample_reset_body_decodes();
    let (st, resp) = http_post(pad.addr, "/scripthashes/txs", &pair_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        txids_of(&resp),
        distinct_mp[..handlers::MEMPOOL_TX_PAGE],
        "merged mempool page must cap at MEMPOOL_TX_PAGE"
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        handlers::MEMPOOL_TX_PAGE as u64,
        "capped mempool page must build only MEMPOOL_TX_PAGE txs"
    );

    let cursor_50 = &distinct_mp[handlers::MEMPOOL_TX_PAGE - 1];
    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={cursor_50}"),
        &pair_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        txids_of(&resp),
        distinct_mp[handlers::MEMPOOL_TX_PAGE..],
        "after_txid at the 50th mempool row paginates the remaining 10"
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        10,
        "second mempool page must build only the 10 surviving txs"
    );

    let last_mp = distinct_mp.last().unwrap();
    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={last_mp}"),
        &pair_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert!(txids_of(&resp).is_empty(), "{resp}");
    #[cfg(debug_assertions)]
    assert_eq!(pad.q.store().txs.sample_reset_body_decodes(), 0);

    // Mixed 61 mempool + 2 confirmed rows across three scripts.
    let mut mixed_mp = distinct_mp.clone();
    mixed_mp.push(shared_mp_id.clone());
    mixed_mp.sort_by(|a, b| b.cmp(a));
    let (full, more) = mixed_mp.split_at(handlers::MEMPOOL_TX_PAGE);
    let mut second = more.to_vec();
    second.push(c_new_id.clone());
    second.push(c_old_id.clone());
    let mixed_body = serde_json::to_vec(&json!([&sh_a, &sh_b, &shared_shs[0]])).unwrap();
    let (st, resp) = http_post(pad.addr, "/scripthashes/txs", &mixed_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(txids_of(&resp), full, "mempool rows fill the page");
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        handlers::MEMPOOL_TX_PAGE as u64,
        "a page full of mempool rows must build no confirmed tx"
    );
    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={}", full[full.len() - 1]),
        &mixed_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        txids_of(&resp),
        second,
        "the confirmed rows follow the last mempool rows"
    );
    #[cfg(debug_assertions)]
    assert_eq!(pad.q.store().txs.sample_reset_body_decodes(), 13);

    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={c_new_id}"),
        &mixed_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(txids_of(&resp), vec![c_old_id.clone()]);
    #[cfg(debug_assertions)]
    assert_eq!(
        pad.q.store().txs.sample_reset_body_decodes(),
        1,
        "confirmed cursor on mixed scripts must skip all 61 mempool txs"
    );

    handle.shutdown().await;
}

/// A single script with more than `MEMPOOL_TX_PAGE` mempool txs must be sorted
/// by display-hex descending before truncating, and `?after_txid=` must still
/// find cursors anywhere in that script's mempool set.
#[tokio::test(flavor = "current_thread")]
async fn multi_mempool_single_script_sorts_before_truncating() {
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;

    let (dir, q) = temp_query("multi-mempool-single-sort");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    let (_, spk_a) = regtest_p2wpkh_sk(31);
    let (_, spk_b) = regtest_p2wpkh_sk(32);
    let sh_a = hex_encode(script_hash(spk_a.as_bytes()));
    let sh_b = hex_encode(script_hash(spk_b.as_bytes()));

    let mut fan_txid = [0u8; 32];
    fan_txid[0] = 0x50;
    fan_txid[31] = 0xbb;
    let fan_tx = TxApply {
        tx: TxRecord {
            txid: fan_txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 65,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: (0..65)
            .map(|_| OutputRecord::unspent(5_000_000, vec![0x51]))
            .collect(),
    };
    pad.connect(Vec::new());
    let c_old = two_script_pay(0x51, spk_a.clone());
    let c_old_id = block_hash_hex(&c_old.tx.txid);
    pad.connect(vec![fan_tx, c_old]);

    let mut mp_a = Vec::with_capacity(60);
    for i in 0..60usize {
        let tx = tx_v2(
            vec![tx_in_rbf(bitcoin::Txid::from_byte_array(fan_txid), i as u32)],
            vec![tx_out(5_000_000 - 2_000 - i as u64, spk_a.clone())],
        );
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx a[{i}]: {body}");
        mp_a.push(tx.compute_txid().to_string());
    }
    mp_a.sort_by(|a, b| b.cmp(a));

    let single_body = serde_json::to_vec(&json!([&sh_a])).unwrap();
    let (st, resp) = http_post(pad.addr, "/scripthashes/txs", &single_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        txids_of(&resp),
        mp_a[..handlers::MEMPOOL_TX_PAGE],
        "page 1 for a single script with 60 mempool txs must return the top 50 display-hex DESC"
    );

    let cursor_1 = &mp_a[0];
    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={cursor_1}"),
        &single_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        txids_of(&resp),
        mp_a[1..=handlers::MEMPOOL_TX_PAGE],
        "after_txid at the top mempool tx must return rows 1..=50"
    );

    let cursor_50 = &mp_a[handlers::MEMPOOL_TX_PAGE - 1];
    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={cursor_50}"),
        &single_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    let mut expected_p2 = mp_a[handlers::MEMPOOL_TX_PAGE..].to_vec();
    expected_p2.push(c_old_id.clone());
    assert_eq!(
        txids_of(&resp),
        expected_p2,
        "after_txid at the 50th mempool tx must return the remaining 10 plus confirmed row"
    );

    // Add 5 mempool txs on a second script and verify merged pagination.
    let mut all_mp = mp_a.clone();
    for i in 0..5usize {
        let tx = tx_v2(
            vec![tx_in_rbf(
                bitcoin::Txid::from_byte_array(fan_txid),
                (60 + i) as u32,
            )],
            vec![tx_out(5_000_000 - 2_000 - i as u64, spk_b.clone())],
        );
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx b[{i}]: {body}");
        all_mp.push(tx.compute_txid().to_string());
    }
    all_mp.sort_by(|a, b| b.cmp(a));
    let pair_body = serde_json::to_vec(&json!([&sh_a, &sh_b])).unwrap();
    let (st, resp) = http_post(pad.addr, "/scripthashes/txs", &pair_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(txids_of(&resp), all_mp[..handlers::MEMPOOL_TX_PAGE]);

    let cursor_50_all = &all_mp[handlers::MEMPOOL_TX_PAGE - 1];
    let (st, resp) = http_post(
        pad.addr,
        &format!("/scripthashes/txs?after_txid={cursor_50_all}"),
        &pair_body,
    )
    .await;
    assert_eq!(st, 200, "{resp}");
    let mut expected_all_p2 = all_mp[handlers::MEMPOOL_TX_PAGE..].to_vec();
    expected_all_p2.push(c_old_id);
    assert_eq!(txids_of(&resp), expected_all_p2);

    handle.shutdown().await;
}

/// `vsize` on `/mempool/recent` and `/mempool` is BIP141 vsize,
/// `ceil(weight / 4)`, as Bitcoin Core rounds it (COMPAT rule 1), and
/// `/mempool` sums it per tx. mempool/electrs e55bd2a floors it
/// (`src/util/fees.rs:16`, `tx.weight().to_wu() / 4`); Blockstream/electrs
/// a5e1bd6 rounds up (`src/util/fees.rs:26`). Each child spends a P2WSH
/// output with a witness, so its weight is not a multiple of 4: ceil and
/// floor differ per tx, and the sum of the per-tx ceilings is larger than
/// the ceiling of the summed weight.
#[tokio::test(flavor = "current_thread")]
async fn mempool_vsize_rounds_up_as_core() {
    use bitcoin::absolute::LockTime;
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness};

    let (dir, q) = temp_query("mempool-vsize");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..102u32 {
        pad.connect(Vec::new());
    }
    let witness_script = op_true_script();
    let p2wsh = ScriptBuf::new_p2wsh(&witness_script.wscript_hash());
    let parent = tx_v2(vec![tx_in_max(bitcoin::Txid::from_byte_array(pad.cbs[1]), 0)], vec![
            tx_out(25_0000_0000, p2wsh.clone()),
            tx_out(25_0000_0000 - 2_000, p2wsh),
        ]);
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&parent).as_bytes()).await;
    assert_eq!(st, 200, "POST /tx parent: {body}");
    let children: Vec<Transaction> = (0..2u32)
        .map(|vout| Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: parent.compute_txid(),
                    vout,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(&[witness_script.as_bytes()]),
            }],
            output: vec![TxOut {
                value: parent.output[vout as usize].value - Amount::from_sat(3_000),
                script_pubkey: op_true_script(),
            }],
        })
        .collect();
    let weights: Vec<u64> = std::iter::once(&parent)
        .chain(&children)
        .map(|tx| tx.weight().to_wu())
        .collect();
    for (i, w) in weights.iter().enumerate().skip(1) {
        assert_ne!(w % 4, 0, "child {i} weight {w} must not divide by 4");
    }
    let per_tx_sum: u64 = weights.iter().map(|w| w.div_ceil(4)).sum();
    let summed_once = weights.iter().sum::<u64>().div_ceil(4);
    assert!(
        per_tx_sum > summed_once,
        "fixture must tell the per-tx sum ({per_tx_sum}) from one rounding ({summed_once})"
    );
    for child in &children {
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(child).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx child: {body}");
    }

    let (st, body) = http_get(pad.addr, "/mempool/recent").await;
    assert_eq!(st, 200, "{body}");
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    for (child, w) in children.iter().zip(&weights[1..]) {
        let row = rows
            .iter()
            .find(|r| r["txid"] == child.compute_txid().to_string())
            .unwrap_or_else(|| panic!("child missing: {body}"));
        assert_eq!(row["vsize"], w.div_ceil(4), "ceil(weight/4): {body}");
    }

    let (st, body) = http_get(pad.addr, "/mempool").await;
    assert_eq!(st, 200, "{body}");
    let info: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        info["vsize"], per_tx_sum,
        "/mempool vsize sums each tx's ceil(weight/4): {body}"
    );

    handle.shutdown().await;
}

/// Position and outpoint output objects. Genesis and a mempool-only tx are
/// absent. A mempool spend of a confirmed coin leaves `spent: false`.
async fn confirmed_output_by_position(pad: &HttpPad) {
    let addr = pad.addr;
    let (st, body) = http_get(addr, "/block-height/2/tx/0/out/0").await;
    assert_eq!(st, 200, "unspent coinbase output: {body}");
    let out: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(out["spent"], false, "{out}");
    assert_eq!(out["value"], json!(50_0000_0000u64), "{out}");
    assert_eq!(out["scriptpubkey"], "51", "{out}");
    assert!(out.get("scriptpubkey_address").is_none(), "{out}");
    assert_eq!(out["status"]["confirmed"], true, "{out}");
    assert_eq!(out["status"]["block_height"], 2, "{out}");
    let cb2 = block_hash_hex(&pad.cbs[2]);
    let (st, by_txid) = http_get(addr, &format!("/tx/{cb2}/out/0")).await;
    assert_eq!(st, 200, "{by_txid}");
    assert_eq!(by_txid, body, "outpoint route matches the position route");
    output_misses_are_absent(addr, &block_hash_hex(&pad.cbs[0]), &cb2).await;
    mempool_spend_stays_unspent(pad).await;
}

async fn output_misses_are_absent(addr: SocketAddr, genesis: &str, cb2: &str) {
    let (st, body) = http_get(addr, "/block-height/0/tx/0/out/0").await;
    assert_eq!(st, 404, "genesis coinbase by position: {body}");
    let (st, body) = http_get(addr, &format!("/tx/{genesis}/out/0")).await;
    assert_eq!(st, 404, "genesis coinbase by txid: {body}");

    let (st, body) = http_get(addr, "/block-height/1/tx/2/out/0").await;
    assert_eq!(st, 404, "index past the block: {body}");
    let (st, body) = http_get(addr, "/block-height/2/tx/0/out/1").await;
    assert_eq!(st, 404, "vout past the tx: {body}");
    let (st, body) = http_get(addr, "/block-height/99999/tx/0/out/0").await;
    assert_eq!(st, 404, "height past the tip: {body}");

    let (st, body) = http_get(addr, "/block-height/2/tx/nope/out/0").await;
    assert_eq!(st, 400, "non-integer index: {body}");
    let (st, body) = http_get(addr, &format!("/tx/{cb2}/out/nope")).await;
    assert_eq!(st, 400, "non-integer vout: {body}");
}

async fn mempool_spend_stays_unspent(pad: &HttpPad) {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    

    let addr = pad.addr;
    let spend = tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(pad.cbs[1]), 0)], vec![op_true_out(50_0000_0000 - 1_000)]);
    let (st, body) = http_post(addr, "/tx", serialize_hex(&spend).as_bytes()).await;
    assert_eq!(st, 200, "POST spend of height-1 coinbase: {body}");
    let (st, body) = http_get(addr, "/block-height/1/tx/0/out/0").await;
    assert_eq!(st, 200, "mempool spend stays an output: {body}");
    let out: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(out["spent"], false, "mempool spend must not flip spent: {out}");
    assert_eq!(out["scriptpubkey"], "51", "{out}");
    assert_eq!(out["value"], json!(50_0000_0000u64), "{out}");
    let spend_hex = display_txid(spend.compute_txid());
    let (st, body) = http_get(addr, &format!("/tx/{spend_hex}/out/0")).await;
    assert_eq!(st, 404, "mempool-only tx has no output object: {body}");
}

/// Whole tx at a block position matches `GET /tx/{txid}` with no asof.
/// Genesis is returned here; the output routes 404 it.
async fn tx_by_position_matches_get_tx(pad: &HttpPad) {
    let pay = block_hash_hex(&pay_txid(0x11));
    let (st, by_id) = http_get(pad.addr, &format!("/tx/{pay}")).await;
    assert_eq!(st, 200, "{by_id}");
    let (st, by_pos) = http_get(pad.addr, "/block-height/1/tx/1").await;
    assert_eq!(st, 200, "position tx: {by_pos}");
    assert_eq!(by_pos, by_id, "position tx matches GET /tx");

    let (st, body) = http_get(pad.addr, "/block-height/1/tx/2").await;
    assert_eq!(st, 404, "index past the block: {body}");
    let (st, body) = http_get(pad.addr, "/block-height/99999/tx/0").await;
    assert_eq!(st, 404, "height past the tip: {body}");
    let (st, body) = http_get(pad.addr, "/block-height/1/tx/nope").await;
    assert_eq!(st, 400, "non-integer index: {body}");

    let genesis = block_hash_hex(&pad.cbs[0]);
    let (st, by_id) = http_get(pad.addr, &format!("/tx/{genesis}")).await;
    assert_eq!(st, 200, "{by_id}");
    let (st, by_pos) = http_get(pad.addr, "/block-height/0/tx/0").await;
    assert_eq!(st, 200, "genesis full tx by position: {by_pos}");
    assert_eq!(by_pos, by_id, "genesis position matches GET /tx");
}

/// Batch keeps order, repeats duplicates, and rejects a bad element or a long body.
async fn batch_outputs_keep_order(pad: &HttpPad) {
    let addr = pad.addr;
    let (st, body) = http_post(addr, "/block-heights/txs/outs", b"[]").await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body, "[]");

    let mix = serde_json::to_vec(&json!([[4, 0, 0], [4, 0, 0], [4, 9, 0], [999, 0, 0]])).unwrap();
    let (st, body) = http_post(addr, "/block-heights/txs/outs", &mix).await;
    assert_eq!(st, 200, "{body}");
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(rows.len(), 4, "{body}");
    assert_eq!(rows[0]["spent"], false, "unspent coinbase: {body}");
    assert_eq!(rows[0]["scriptpubkey"], "51", "{body}");
    assert_eq!(rows[0]["value"], json!(50_0000_0000u64), "{body}");
    assert_eq!(rows[1], rows[0], "duplicate slot repeats: {body}");
    assert!(rows[2].is_null(), "missing index: {body}");
    assert!(rows[3].is_null(), "missing height: {body}");

    let (st, body) = http_post(addr, "/block-heights/txs/outs", b"{\"no\":1}").await;
    assert_eq!(st, 400, "{body}");
    let (st, body) = http_post(addr, "/block-heights/txs/outs", b"[[1,2]]").await;
    assert_eq!(st, 400, "{body}");
    let (st, body) = http_post(addr, "/block-heights/txs/outs", b"[[1,2,\"x\"]]").await;
    assert_eq!(st, 400, "{body}");
    assert!(!body.contains("scriptpubkey"), "400 must not return a partial array: {body}");

    let mut long = Vec::new();
    for _ in 0..301 {
        long.push(json!([2, 0, 0]));
    }
    let raw = serde_json::to_vec(&Value::Array(long)).unwrap();
    let (st, body) = http_post(addr, "/block-heights/txs/outs", &raw).await;
    assert_eq!(st, 422, "{body}");
    assert!(body.contains("body too long"), "{body}");
}

/// One TCP Esplora on one hub: an empty chain, then a mature pad a wallet
/// pages, a mempool spend, junk requests, a same-height tip replace, and a
/// pruned tail once the chain grows past the prune window.
#[tokio::test(flavor = "current_thread")]
async fn esplora_tcp_wallet_mempool_and_replace() {
    let (a1, spk1) = regtest_p2wpkh();
    let (a2, spk2) = regtest_p2wpkh_sk(9);
    let sh1 = hex_encode(script_hash(spk1.as_bytes()));
    let sh2 = hex_encode(script_hash(spk2.as_bytes()));

    let (dir, q) = temp_query("esplora-tcp");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    empty_chain_has_no_tip(handle.local_addr).await;

    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for h in 0..101u32 {
        let pay = match h {
            1 => vec![two_script_pay(0x11, spk1.clone())],
            2 => vec![two_script_pay(0x22, spk2.clone())],
            3 => vec![two_script_pay(0x33, spk1.clone())],
            _ => vec![],
        };
        pad.connect(pay);
    }
    tip_headers_and_powered_by(&pad).await;
    wallet_pages_after_txid(pad.addr, &sh1).await;
    wallet_posts_scripthashes(&pad, [&a1, &a2], [&sh1, &sh2]).await;
    scripthash_path_is_digest_order(pad.addr, &a1, spk1.as_bytes()).await;
    tip_height_overlaps_scripthash_txs(&pad).await;
    let spend = mempool_spend_is_full_json(&pad).await;
    repost_answers_the_txid(&pad, &spend).await;
    chain_cursor_matches_chain_page(&pad, &spend).await;
    mempool_spend_outspends_and_hex(&pad, &spend).await;
    confirmed_output_by_position(&pad).await;
    tx_by_position_matches_get_tx(&pad).await;
    batch_outputs_keep_order(&pad).await;
    junk_paths_asof_and_post(pad.addr, &pad.hashes[0]).await;
    same_height_replace_restamps(&mut pad).await;
    pruned_tail_is_partial_json(&mut pad).await;

    handle.shutdown().await;
}

/// `max_connections` bounds the listener, not each route. Requests held on
/// one route fill it; a request on another route waits, and runs once a
/// slot frees.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn esplora_max_connections_spans_every_route() {
    const MAX: usize = 4;
    let (_dir, q) = temp_query("esplora-max-conn");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = MAX;
    // A GET /blocks takes a listener slot, then waits on the one store
    // permit the test holds. A stalled body holds no slot: it is read before
    // the request is admitted.
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let store = q.api_read_budget().acquire(rbitcoin_query::ApiSurface::Rpc).await;
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    let mut held = Vec::new();
    for _ in 0..MAX {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = "GET /blocks HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
        stream.write_all(req.as_bytes()).await.unwrap();
        held.push(stream);
    }
    // Every held GET has a slot before the probe starts. A late holder must
    // not be the request that bumps `waiting`.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = handle.admit.notified();
        if handle.admit.holding() >= MAX {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "held GETs did not fill the listener");
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("held GETs did not fill the listener");
        }
    }
    let before = handle.admit.waiting();
    let get = tokio::spawn(async move { http_get(addr, "/blocks/tip/height").await });
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = handle.admit.notified();
        if !get.is_finished() && handle.admit.waiting() > before {
            break;
        }
        if get.is_finished() {
            panic!("GET was served while the listener slots were held");
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(
            !left.is_zero(),
            "a full listener did not queue the request"
        );
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("a full listener did not queue the request");
        }
    }
    let tip = get;
    // Releasing the store permit lets the held requests finish, and a freed
    // slot serves that same request.
    drop(store);
    let (st, body) = tokio::time::timeout(Duration::from_secs(10), tip)
        .await
        .expect("a freed slot serves the waiting request")
        .unwrap();
    assert_eq!((st, body.as_str()), (200, "0"));
    handle.shutdown().await;
}

/// The request timeout covers the wait for a slot as well as the work, so a
/// queue of slow requests ahead cannot hold a later one past one timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn esplora_request_timeout_covers_the_wait_for_a_slot() {
    let (_dir, q) = temp_query("esplora-queue-timeout");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = 1;
    cfg.limits.idle_timeout = Duration::from_secs(1);
    // A GET /blocks takes a listener slot, then waits on the one store
    // permit the test holds. A stalled body holds no slot: it is read before
    // the request is admitted.
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let _store = q.api_read_budget().acquire(rbitcoin_query::ApiSurface::Rpc).await;
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    // Five GET /blocks queue for the one slot; each holds it until the
    // timeout once admitted.
    let mut held = Vec::new();
    for _ in 0..5 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = "GET /blocks HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
        stream.write_all(req.as_bytes()).await.unwrap();
        held.push(stream);
        let want = held.len();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let notified = handle.admit.notified();
            if handle.admit.arrived() >= want {
                break;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "held request never reached the listener ({}/{})",
                handle.admit.arrived(),
                want
            );
            if tokio::time::timeout(left, notified).await.is_err() {
                panic!(
                    "held request never reached the listener ({}/{})",
                    handle.admit.arrived(),
                    want
                );
            }
        }
    }
    let sent = Instant::now();
    let (st, _) = tokio::time::timeout(
        Duration::from_secs(10),
        http_get(addr, "/blocks/tip/height"),
    )
    .await
    .expect("no answer within 10s");
    let took = sent.elapsed();
    // The held requests' deadlines started before this one's, so their 408s
    // can free the slot just in time: either answer is within one timeout.
    assert!(
        st == 200 || st == 408,
        "the wait ends in an answer or the request timeout, got {st}"
    );
    assert!(
        took < Duration::from_millis(2500),
        "a request waited {took:?} behind the queue, past one 1s timeout"
    );
    drop(held);
    handle.shutdown().await;
}

/// A client that leaves while queued is no longer waiting. The slot stays
/// with the request that holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_admit_waiter_clears_waiting() {
    let (_dir, q) = temp_query("esplora-drop-waiter");
    let (h0, cb0) = coinbase(0, Fk::NULL, None);
    q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let mut cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    cfg.limits.max_connections = 1;
    // A GET /blocks takes a listener slot, then waits on the one store
    // permit the test holds. A stalled body holds no slot: it is read before
    // the request is admitted.
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let _store = q.api_read_budget().acquire(rbitcoin_query::ApiSurface::Rpc).await;
    let handle = run_esplora(cfg, Arc::clone(&q), None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    let mut held = TcpStream::connect(addr).await.unwrap();
    held.write_all(b"GET /blocks HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = handle.admit.notified();
        if handle.admit.holding() >= 1 {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "held GET did not take the listener slot");
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("held GET did not take the listener slot");
        }
    }
    let before = handle.admit.waiting();
    let mut waiter = TcpStream::connect(addr).await.unwrap();
    waiter
        .write_all(b"GET /blocks/tip/height HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = handle.admit.notified();
        if handle.admit.waiting() > before {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(
            !left.is_zero(),
            "a full listener did not queue the request"
        );
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("a full listener did not queue the request");
        }
    }
    drop(waiter);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = handle.admit.notified();
        if handle.admit.waiting() == before {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(
            !left.is_zero(),
            "dropped request left waiting at {}",
            handle.admit.waiting()
        );
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!(
                "dropped request left waiting at {}",
                handle.admit.waiting()
            );
        }
    }
    assert_eq!(handle.admit.holding(), 1);
    drop(held);
    handle.shutdown().await;
}

/// A real one-input transaction as a store apply, so the same txid can be
/// stored by a block and later offered to the mempool.
fn stored_spend(tx: &bitcoin::Transaction, prev: [u8; 32]) -> TxApply {
    use bitcoin::hashes::Hash;
    TxApply {
        tx: TxRecord {
            txid: tx.compute_txid().to_byte_array(),
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: u32::try_from(tx.output.len()).unwrap(),
        },
        inputs: vec![InputRecord {
            prev_txid: prev,
            parent: rbitcoin_store::InputParent::Unlinked {
                vout: tx.input[0].previous_output.vout,
            },
            sequence: tx.input[0].sequence.to_consensus_u32(),
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: tx
            .output
            .iter()
            .map(|o| OutputRecord::unspent(o.value.to_sat(), o.script_pubkey.to_bytes()))
            .collect(),
    }
}

/// `/tx/:txid` and its status, hex, raw, outspends and outspend routes.
async fn tx_routes(addr: SocketAddr, txid: &str) -> Vec<(String, u16, String)> {
    let mut out = Vec::new();
    for suffix in ["", "/status", "/hex", "/raw", "/outspends", "/outspend/0"] {
        let path = format!("/tx/{txid}{suffix}");
        let (st, body) = http_get(addr, &path).await;
        out.push((path, st, body));
    }
    out
}

/// Malformed and unknown path segments answer with mempool/electrs
/// `e55bd2a`'s status and plain-text body (`src/rest.rs`). Address:
/// `Invalid Bitcoin address` (`From<bitcoin::address::ParseError>`,
/// `:2175-2180`) and `Address on invalid network` (`address_to_scripthash`,
/// `:2088-2124`), parsed before a path cursor, which electrs drops.
/// Scripthash: `Invalid hex string` (`From<FromHexError>`, `:2164-2169`) and
/// `Invalid scripthash` (`parse_scripthash`, `:2126-2133`). Txid and block
/// hash: `Invalid hex hash` (`From<HexToArrayError>`, `:2170-2174`), a `0x`
/// prefix included. Unknown: `Block not found` and `tx index out of range`
/// (`:837-916`), `Transaction not found` (`:1375`, `:1419`, `:1493`) and
/// `Transaction not found or is unconfirmed` (`:1445`, `:1461`).
///
/// COMPAT rows that win over electrs: a testnet address on regtest is
/// refused as Bitcoin Core refuses it, and an unknown
/// `/tx/:txid/outspend/:vout` or `/block/:hash/status` stays 404 where
/// electrs answers 200.
#[tokio::test(flavor = "current_thread")]
async fn malformed_and_unknown_segments_answer_as_electrs() {
    let (_dir, q) = temp_query("electrs-error-texts");
    let q = Arc::new(q);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), None).await.expect("listen");
    let addr = handle.local_addr;
    let mut tip = Fk::NULL;
    let mut last = None;
    let mut hashes = Vec::new();
    for h in 0..3u32 {
        let (header, cb) = coinbase(h, tip, last);
        tip = q.connect_block(Height(h), &header, &[cb]).unwrap();
        last = Some(header.hash);
        hashes.push(header.hash);
    }
    let expect = |path: String, st: u16, body: &'static str| (path, st, body);
    let mut cases = Vec::new();
    let mainnet = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa";
    // BIP173's testnet P2WPKH: valid on testnet, not on regtest (`bcrt`).
    let testnet = "tb1qw508d6qejxtdg4y5r3zarvary0c5xw7kxpjzsx";
    for suffix in [
        "",
        "/utxo",
        "/txs",
        "/txs/chain",
        "/txs/chain/zz",
        "/txs/mempool",
        "/txs/summary",
        "/txs/summary/zz",
    ] {
        cases.push(expect(
            format!("/address/xyz{suffix}"),
            400,
            "Invalid Bitcoin address",
        ));
        for other in [mainnet, testnet] {
            cases.push(expect(
                format!("/address/{other}{suffix}"),
                400,
                "Address on invalid network",
            ));
        }
        cases.push(expect(format!("/scripthash/zz{suffix}"), 400, "Invalid hex string"));
        cases.push(expect(format!("/scripthash/abc{suffix}"), 400, "Invalid hex string"));
        cases.push(expect(format!("/scripthash/abcd{suffix}"), 400, "Invalid scripthash"));
        cases.push(expect(
            format!("/scripthash/0x{}{suffix}", "cd".repeat(32)),
            400,
            "Invalid hex string",
        ));
    }
    let short = "ab".repeat(31);
    let prefixed = format!("0x{}", "ab".repeat(32));
    let unknown = "ee".repeat(32);
    for bad in ["zz", short.as_str(), prefixed.as_str()] {
        for suffix in [
            "", "/header", "/raw", "/status", "/txids", "/txid/0", "/txs", "/txs/0",
        ] {
            cases.push(expect(format!("/block/{bad}{suffix}"), 400, "Invalid hex hash"));
        }
        for suffix in [
            "", "/hex", "/raw", "/status", "/outspends", "/outspend/0", "/merkle-proof",
            "/merkleblock-proof",
        ] {
            cases.push(expect(format!("/tx/{bad}{suffix}"), 400, "Invalid hex hash"));
        }
    }
    for suffix in [
        "", "/header", "/raw", "/status", "/txids", "/txid/0", "/txs", "/txs/0",
    ] {
        cases.push(expect(format!("/block/{unknown}{suffix}"), 404, "Block not found"));
    }
    // A path cursor and the rbitcoin-only routes keep 404 `Not Found`. The
    // coinbase of block 1 is a real txid, so its `0x` form fails only on
    // the prefix.
    let coinbase_txid = block_hash_hex(&q.block_txids(Height(1)).unwrap()[0]);
    let real_prefixed = format!("0x{coinbase_txid}");
    let sh = "cd".repeat(32);
    let regtest = "bcrt1qw508d6qejxtdg4y5r3zarvary0c5xw7kygt080";
    for cursor in ["zz", short.as_str(), real_prefixed.as_str()] {
        for owner in [format!("/address/{regtest}"), format!("/scripthash/{sh}")] {
            for list in ["chain", "summary"] {
                cases.push(expect(format!("{owner}/txs/{list}/{cursor}"), 404, "Not Found"));
            }
        }
        cases.push(expect(format!("/tx/{cursor}/out/0"), 404, "Not Found"));
        cases.push(expect(
            format!("/mempool/txids/page/{cursor}"),
            400,
            "unparseable txid",
        ));
    }
    cases.push(expect(
        format!("/block/0x{}/txs/summary", block_hash_hex(&hashes[1])),
        404,
        "Not Found",
    ));
    let known = block_hash_hex(&hashes[1]);
    cases.push(expect(
        format!("/block/{known}/txid/1"),
        404,
        "tx index out of range",
    ));
    for suffix in ["", "/hex", "/raw", "/outspends", "/outspend/0"] {
        cases.push(expect(
            format!("/tx/{unknown}{suffix}"),
            404,
            "Transaction not found",
        ));
    }
    for suffix in ["/merkle-proof", "/merkleblock-proof"] {
        cases.push(expect(
            format!("/tx/{unknown}{suffix}"),
            404,
            "Transaction not found or is unconfirmed",
        ));
    }
    let mut wrong = Vec::new();
    for (path, st, body) in &cases {
        let (got_st, got_body) = http_get(addr, path).await;
        if (got_st, got_body.as_str()) != (*st, *body) {
            wrong.push(format!("{path}: {got_st} {got_body:?}, want {st} {body:?}"));
        }
    }
    assert!(wrong.is_empty(), "{} of {}:\n{}", wrong.len(), cases.len(), wrong.join("\n"));
    handle.shutdown().await;
}

/// A transaction that was in a block, is no longer on the active chain, and is
/// not in the mempool is gone: 404 on every `/tx/:txid` route that returns
/// the transaction. On `/status` it answers `200 {"confirmed":false}`, as a
/// txid that is neither stored nor in the mempool does, and as electrs does
/// for both.
#[tokio::test(flavor = "current_thread")]
async fn reorged_out_tx_is_gone_unless_the_mempool_holds_it() {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    

    let (dir, q) = temp_query("reorged-out-tx");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..102u32 {
        pad.connect(Vec::new());
    }
    let cbs = pad.cbs.clone();
    let spend = |cb: usize, tweak: u64| tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(cbs[cb]), 0)], vec![
            op_true_out(20_0000_0000),
            op_true_out(30_0000_0000 - 2_000 - tweak),
        ]);
    // `conflicted` loses its input to `other`. `dropped` is reorged out and
    // spends a coin nobody else takes, so the mempool can hold it again.
    let conflicted = spend(0, 0);
    let other = spend(0, 1);
    let dropped = spend(1, 0);
    let ids = [&conflicted, &dropped].map(|t| display_txid(t.compute_txid()));
    pad.connect(vec![
        stored_spend(&conflicted, pad.cbs[0]),
        stored_spend(&dropped, pad.cbs[1]),
    ]);
    for id in &ids {
        for (path, st, body) in tx_routes(pad.addr, id).await {
            assert_eq!(st, 200, "confirmed {path}: {body}");
        }
        let (_, body) = http_get(pad.addr, &format!("/tx/{id}/status")).await;
        let status: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(status["confirmed"], true, "{body}");
    }

    // Reorg: the block goes, a block with `other` takes its place.
    pad.q.disconnect_tip().unwrap();
    let old_tip = pad.hashes.pop().unwrap();
    pad.cbs.pop();
    let h = pad.tip() + 1;
    let parent_hash = *pad.hashes.last().unwrap();
    let parent_fk = pad.q.header_at_height(Height(pad.tip())).unwrap().unwrap().0;
    let (mut alt, alt_cb) = coinbase(h, parent_fk, Some(parent_hash));
    alt.nonce += 1;
    alt.hash = rbitcoin_store::block_header_hash(
        alt.version,
        &parent_hash,
        &alt.merkle_root,
        alt.timestamp,
        alt.bits,
        alt.nonce,
    );
    assert_ne!(alt.hash, old_tip);
    pad.cbs.push(alt_cb.tx.txid);
    pad.hashes.push(alt.hash);
    pad.tip_fk = pad
        .q
        .connect_block(Height(h), &alt, &[alt_cb, stored_spend(&other, cbs[0])])
        .unwrap();

    for id in &ids {
        for (path, st, body) in tx_routes(pad.addr, id).await {
            if path.ends_with("/status") {
                assert_eq!(
                    (st, body.as_str()),
                    (200, r#"{"confirmed":false}"#),
                    "reorged out, not in the mempool: {path}"
                );
            } else {
                assert_eq!(st, 404, "reorged out, not in the mempool: {path}: {body}");
            }
        }
    }
    let unknown = "ee".repeat(32);
    for (path, st, body) in tx_routes(pad.addr, &unknown).await {
        if path.ends_with("/status") {
            assert_eq!((st, body.as_str()), (200, r#"{"confirmed":false}"#));
        } else {
            assert_eq!(
                (st, body.as_str()),
                (404, "Transaction not found"),
                "never seen: {path}"
            );
        }
    }

    // A read that found the row confirmed just before the reorg pins its view
    // after it. The row is not served on that view.
    let row = rbitcoin_esplora::server::parse_hash32(&ids[1]).unwrap();
    let row = pad.q.tx_fk_by_txid(&row).unwrap().expect("stored row");
    let moved = rbitcoin_net::joined_read(&pad.q, Some(&pad.hub), |read| {
        rbitcoin_esplora::server::view_over(read, &[row])
    });
    assert!(matches!(moved, Err(rbitcoin_store::StoreError::Stale(_))), "{moved:?}");

    // The mempool takes the non-conflicting one back: pending, not gone.
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&dropped).as_bytes()).await;
    assert_eq!(st, 200, "re-broadcast: {body}");
    for (path, st, body) in tx_routes(pad.addr, &ids[1]).await {
        assert_eq!(st, 200, "in the mempool: {path}: {body}");
        if path.ends_with("/status") {
            assert_eq!(body, r#"{"confirmed":false}"#);
        }
        if path.ends_with("/hex") {
            assert_eq!(body, serialize_hex(&dropped));
        }
        if path.ends_with("/outspends") {
            assert_eq!(body, r#"[{"spent":false},{"spent":false}]"#);
        }
    }
    let (_, body) = http_get(pad.addr, &format!("/tx/{}", ids[1])).await;
    let full: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(full["status"]["confirmed"], false, "{body}");
    // The conflicted one stays gone.
    let (st, body) = http_get(pad.addr, &format!("/tx/{}/status", ids[0])).await;
    assert_eq!((st, body.as_str()), (200, r#"{"confirmed":false}"#));
    let (st, _) = http_get(pad.addr, &format!("/tx/{}", ids[0])).await;
    assert_eq!(st, 404);

    // A pinned `asof` view never reads the mempool, so it keeps its answer.
    let asof = block_hash_hex(&pad.hashes[0]);
    let (st, body) = http_get(pad.addr, &format!("/tx/{}/status?asof={asof}", ids[1])).await;
    assert_eq!((st, body.as_str()), (200, r#"{"confirmed":false}"#));
    let (st, _) = http_get(pad.addr, &format!("/tx/{unknown}/status?asof={asof}")).await;
    assert_eq!(st, 404, "asof never answers for a txid the store never saw");
    let encoded = format!("%{:x}{}", asof.as_bytes()[0], &asof[1..]);
    let (st, body) = http_get(pad.addr, &format!("/tx/{}/status?asof={encoded}", ids[1])).await;
    assert_eq!((st, body.as_str()), (200, r#"{"confirmed":false}"#));
    // A transaction that is not confirmed at that block has no outputs there:
    // one in the mempool, and one of the next block.
    let (next, _) = pad.q.header_at_height(Height(1)).unwrap().unwrap();
    let next = block_hash_hex(&pad.q.header_txids(next).unwrap()[0]);
    for id in [&ids[1], &next] {
        for route in ["outspend/0", "outspends"] {
            let path = format!("/tx/{id}/{route}?asof={asof}");
            let got = http_get(pad.addr, &path).await;
            assert_eq!(got, (404, "Transaction not found".into()), "{path}");
        }
    }

    handle.shutdown().await;
}

/// A 102 block chain with the listener and a mempool, and `spend_tx` coins.
async fn reorg_pad(
    label: &str,
) -> (
    rbitcoin_query::testutil::TempDir,
    HttpPad,
    rbitcoin_esplora::server::EsploraHandle,
) {
    let (dir, q) = temp_query(label);
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..102u32 {
        pad.connect(Vec::new());
    }
    (dir, pad, handle)
}

/// On a pruned node the by-txid batch serves a pruned tx as the same
/// partial `GET /tx` gives, and still lists every other found tx: a pruned
/// spend, a pruned coinbase, and a live child of the pruned spend.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn by_txid_batch_serves_pruned_rows_beside_live_ones() {
    use bitcoin::hashes::Hash;
    let (_dir, mut pad, handle) = reorg_pad("by-txid-pruned").await;
    let spend = spend_tx(&pad, 0);
    let spend_id = spend.compute_txid().to_byte_array();
    pad.connect(vec![stored_spend(&spend, pad.cbs[0])]);
    while pad.hashes.len() < 420 {
        pad.connect(vec![]);
    }
    let mut child = spend_tx(&pad, 0);
    child.input[0].previous_output = bitcoin::OutPoint {
        txid: spend.compute_txid(),
        vout: 0,
    };
    child.output.truncate(1);
    child.output[0].value = bitcoin::Amount::from_sat(20_0000_0000 - 1_000);
    let child_id = child.compute_txid().to_byte_array();
    pad.connect(vec![stored_spend(&child, spend_id)]);
    pad.q.set_prune_seqsigwit(true).unwrap();
    pad.q.apply_prune_seqsigwit_tip().unwrap();

    let ids = [spend_id, pad.cbs[0], [0x11; 32], child_id];
    let hex: Vec<String> = ids.iter().map(|id| format!("\"{}\"", block_hash_hex(id))).collect();
    let body = format!("[{}]", hex.join(","));
    let resp = rbitcoin_esplora::internal::post_internal_txs(
        State(app_state(&pad)),
        axum::body::Bytes::from(body),
    )
    .await;
    let st = resp.status();
    let raw = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&raw);
    assert_eq!(st, 200, "pruned by-txid batch: {text}");
    let rows: Value = serde_json::from_str(&text).unwrap();
    let got: Vec<_> = rows.as_array().unwrap().iter().map(|r| r["txid"].clone()).collect();
    let want_ids = [spend_id, pad.cbs[0], child_id];
    let want: Vec<Value> = want_ids
        .iter()
        .map(|id| Value::from(block_hash_hex(id)))
        .collect();
    assert_eq!(got, want, "{text}");
    assert_eq!(rows[0]["pruned"], true, "the spend is pruned: {text}");
    assert_eq!(rows[1]["pruned"], true, "the coinbase is pruned: {text}");
    assert_eq!(rows[1]["vin"][0]["is_coinbase"], true, "{text}");
    assert!(rows[2].get("pruned").is_none(), "the child is live: {text}");
    assert_eq!(rows[2]["vin"][0]["txid"], block_hash_hex(&spend_id), "{text}");
    for (row, id) in rows.as_array().unwrap().iter().zip(&want_ids) {
        let (st, one) = http_get(pad.addr, &format!("/tx/{}", block_hash_hex(id))).await;
        assert_eq!(st, 200, "{one}");
        let one: Value = serde_json::from_str(&one).unwrap();
        assert_eq!(&one, row, "batch row matches GET /tx");
    }

    handle.shutdown().await;
}

/// A two-output spend of coinbase `cb`.
fn spend_tx(pad: &HttpPad, cb: usize) -> bitcoin::Transaction {
    
    use bitcoin::hashes::Hash;
    
    
    tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(pad.cbs[cb]), 0)], vec![
            op_true_out(20_0000_0000),
            op_true_out(30_0000_0000 - 2_000),
        ])
}

/// `tx` stored by a block with a witness, as a copy of it that the mempool
/// does not hold.
fn stored_with_witness(tx: &bitcoin::Transaction, prev: [u8; 32], item: Vec<u8>) -> TxApply {
    let mut apply = stored_spend(tx, prev);
    apply.inputs[0].witness = vec![item];
    apply
}

/// Connect a block like [`HttpPad::connect`] whose header differs by `salt`,
/// so it is not the block an earlier disconnect removed.
fn connect_salted(pad: &mut HttpPad, extra: Vec<TxApply>, salt: u32) {
    let h = u32::try_from(pad.hashes.len()).unwrap();
    let (mut header, cb) = coinbase(h, pad.tip_fk, pad.hashes.last().copied());
    header.nonce += salt;
    header.hash = rbitcoin_store::block_header_hash(
        header.version,
        &pad.hashes.last().copied().unwrap(),
        &header.merkle_root,
        header.timestamp,
        header.bits,
        header.nonce,
    );
    let mut txs = vec![cb];
    txs.extend(extra);
    pad.cbs.push(txs[0].tx.txid);
    pad.hashes.push(header.hash);
    pad.tip_fk = pad.q.connect_block(Height(h), &header, &txs).unwrap();
}

/// The pad after its tip was disconnected through the store.
fn forget_tip(pad: &mut HttpPad) {
    pad.hashes.pop();
    pad.cbs.pop();
    pad.tip_fk = pad
        .q
        .header_at_height(Height(pad.tip()))
        .unwrap()
        .unwrap()
        .0;
}

fn app_state(pad: &HttpPad) -> AppState {
    app_state_for(Arc::clone(&pad.q), Some(Arc::clone(&pad.hub)))
}

fn app_state_for(query: Arc<Query>, mempool: Option<Arc<rbitcoin_net::MempoolHub>>) -> AppState {
    AppState {
        query,
        network: Network::Regtest,
        mempool,
        max_body: 1 << 20,
        sh_join: Arc::new(Mutex::new(JoinCache::default())),
        join_header_trusted: false,
        block_template: None,
        gbt_cache: Arc::new(Mutex::new(None)),
        gbt_build: Arc::new(GbtFlight::default()),
        reply_bytes: ReplyBytes::new(ESPLORA_REPLY_BYTES),
        outspends_reply_bytes: ReplyBytes::new(ESPLORA_OUTSPENDS_REPLY_BYTES),
        mempool_txids_cache: Arc::new(Mutex::new(None)),
        mempool_txids_flight: Arc::new(MempoolTxidsFlight::default()),
        send_stall: Duration::from_secs(120),
    }
}

/// A tx that was reorged out and is back in the mempool is served from the
/// mempool. The stored row of the same txid can have another witness (a
/// re-signed spend), and its size, weight and bytes are not what the mempool
/// holds.
#[tokio::test(flavor = "current_thread")]
async fn reorged_out_tx_in_the_mempool_serves_the_mempool_copy() {
    use bitcoin::consensus::encode::serialize_hex;
    let (_dir, mut pad, handle) = reorg_pad("reorg-mempool-copy").await;
    let tx = spend_tx(&pad, 0);
    let id = display_txid(tx.compute_txid());
    pad.connect(vec![stored_with_witness(&tx, pad.cbs[0], vec![0xdd; 100])]);
    let (st, stored_hex) = http_get(pad.addr, &format!("/tx/{id}/hex")).await;
    assert_eq!(st, 200, "{stored_hex}");
    assert_ne!(stored_hex, serialize_hex(&tx), "the stored copy has a witness");
    let (_, body) = http_get(pad.addr, &format!("/tx/{id}")).await;
    let stored_json: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(stored_json["status"]["confirmed"], true, "{body}");
    assert!(stored_json["weight"].as_u64().unwrap() > tx.weight().to_wu());

    pad.q.disconnect_tip().unwrap();
    pad.hub.admit(&tx).expect("back in the mempool");

    let (st, hex) = http_get(pad.addr, &format!("/tx/{id}/hex")).await;
    assert_eq!((st, hex), (200, serialize_hex(&tx)));
    let (_, body) = http_get(pad.addr, &format!("/tx/{id}")).await;
    let full: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(full["status"]["confirmed"], false, "{body}");
    assert_eq!(full["size"].as_u64(), Some(tx.total_size() as u64), "{body}");
    assert_eq!(full["weight"].as_u64(), Some(tx.weight().to_wu()), "{body}");
    #[cfg(unix)]
    {
        use bitcoin::hashes::Hash;
        let (bulk, _) = rbitcoin_esplora::internal::confirmed_or_mempool_txs(
            &app_state(&pad),
            &[tx.compute_txid().to_byte_array()],
        )
        .unwrap();
        let bulk = bulk.first().expect("the bulk route serves it");
        assert_eq!(bulk["weight"].as_u64(), Some(tx.weight().to_wu()), "{bulk}");
        assert_eq!(bulk["status"]["confirmed"], false, "{bulk}");
    }
    let resp = handlers::tx_raw(State(app_state(&pad)), axum::extract::Path(id.clone())).await;
    assert_eq!(resp.status(), 200);
    let raw = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        raw.as_ref(),
        bitcoin::consensus::serialize(&tx),
        "raw serves the mempool copy"
    );

    handle.shutdown().await;
}

/// While a connect, disconnect or reorg holds the pool (`template_hold`, odd
/// settle generation), a transaction of a disconnected block is neither
/// confirmed nor in the mempool yet. Every tx route answers 503 for it, not
/// the answer for a dropped tx, and once the pool has settled the routes
/// that return the transaction answer 404 and `/status` `confirmed: false`.
#[tokio::test(flavor = "current_thread")]
async fn unlisted_tx_is_503_while_a_reorg_holds_the_pool() {
    let (_dir, mut pad, handle) = reorg_pad("reorg-window").await;
    let tx = spend_tx(&pad, 0);
    let id = display_txid(tx.compute_txid());
    pad.connect(vec![stored_spend(&tx, pad.cbs[0])]);
    pad.q.disconnect_tip().unwrap();

    // Past the wait bound: a hold this long is answered 503.
    pad.hub.set_settle_wait_max(std::time::Duration::ZERO);
    let hold = pad.hub.template_hold();
    for (path, st, body) in tx_routes(pad.addr, &id).await {
        assert_eq!((st, body.as_str()), (503, "chain view moved"), "{path}");
    }
    // A txid the store never saw is unconfirmed at any time. The routes that
    // need the transaction do not call it missing: a block that is
    // connecting can hold it.
    let unseen = "ee".repeat(32);
    let bulk = format!("/txs/outspends?txids={unseen}");
    for (path, st, body) in tx_routes(pad.addr, &unseen).await {
        if path.ends_with("/status") {
            assert_eq!((st, body.as_str()), (200, r#"{"confirmed":false}"#), "{path}");
        } else {
            assert_eq!((st, body.as_str()), (503, "chain view moved"), "{path}");
        }
    }
    assert_eq!(http_get(pad.addr, &bulk).await, (503, "chain view moved".into()));
    drop(hold);
    assert_eq!(http_get(pad.addr, &bulk).await, (200, "[[]]".into()));
    for (path, st, body) in tx_routes(pad.addr, &id).await {
        if path.ends_with("/status") {
            assert_eq!((st, body.as_str()), (200, r#"{"confirmed":false}"#), "{path}");
        } else {
            assert_eq!((st, body.as_str()), (404, "Transaction not found"), "{path}");
        }
    }

    handle.shutdown().await;
}

/// In the same window the disconnected spend of a coin is neither confirmed
/// nor back in the mempool. Outspends and the script's UTXO list answer 503
/// instead of calling the coin unspent, and the script's history pages
/// instead of leaving the spend out. They answer once the pool settles.
#[tokio::test(flavor = "current_thread")]
async fn spent_coin_is_503_not_unspent_while_a_reorg_holds_the_pool() {
    let (_dir, mut pad, handle) = reorg_pad("reorg-window-spends").await;
    let tx = spend_tx(&pad, 0);
    use bitcoin::hashes::Hash;
    let cb = display_txid(bitcoin::Txid::from_byte_array(pad.cbs[0]));
    let sh = hex_encode(script_hash(&[0x51]));
    pad.connect(vec![stored_spend(&tx, pad.cbs[0])]);
    pad.q.disconnect_tip().unwrap();
    let routes = [
        format!("/tx/{cb}/outspend/0"),
        format!("/tx/{cb}/outspends"),
        format!("/scripthash/{sh}/utxo"),
        format!("/scripthash/{sh}"),
        format!("/scripthash/{sh}/txs"),
        format!("/scripthash/{sh}/txs/mempool"),
    ];
    let many = json!([sh]).to_string();

    pad.hub.set_settle_wait_max(std::time::Duration::ZERO);
    let hold = pad.hub.template_hold();
    for path in &routes {
        let (st, body) = http_get(pad.addr, path).await;
        assert_eq!((st, body.as_str()), (503, "chain view moved"), "{path}");
    }
    let (st, body) = http_post(pad.addr, "/scripthashes/txs", many.as_bytes()).await;
    assert_eq!((st, body.as_str()), (503, "chain view moved"));
    // The confirmed pages do not meet the pool, so they go on.
    for page in ["txs/chain", "txs/summary"] {
        let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/{page}")).await;
        assert_eq!(st, 200, "{page}: {body}");
    }
    drop(hold);
    for path in &routes[4..] {
        let (st, body) = http_get(pad.addr, path).await;
        assert_eq!(st, 200, "{path}: {body}");
    }
    let (st, body) = http_post(pad.addr, "/scripthashes/txs", many.as_bytes()).await;
    assert_eq!(st, 200, "{body}");
    let (st, body) = http_get(pad.addr, &routes[0]).await;
    assert_eq!((st, body.as_str()), (200, r#"{"spent":false}"#));
    let (st, body) = http_get(pad.addr, &routes[2]).await;
    assert_eq!(st, 200, "{body}");
    assert!(body.contains(&cb), "the coin is back: {body}");

    pad.hub.admit(&tx).expect("the spend re-enters the pool");
    let (st, body) = http_get(pad.addr, &routes[0]).await;
    assert_eq!(st, 200, "{body}");
    let slot: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    assert_eq!(slot["status"]["confirmed"], false, "{body}");

    handle.shutdown().await;
}

/// A read at a named block (`?asof=`) answers from that block and never meets
/// the pool, so a connect hold does not make it wait.
#[tokio::test(flavor = "current_thread")]
async fn reads_at_a_named_block_do_not_wait_out_a_hold() {
    use bitcoin::hashes::Hash;
    let (_dir, pad, handle) = reorg_pad("asof-hold").await;
    let asof = block_hash_hex(&pad.hashes[pad.hashes.len() - 1]);
    let sh = hex_encode(script_hash(&[0x51]));
    let cb = display_txid(bitcoin::Txid::from_byte_array(pad.cbs[0]));
    for path in [
        format!("/scripthash/{sh}/utxo?asof={asof}"),
        format!("/scripthash/{sh}?asof={asof}"),
        format!("/tx/{cb}/outspend/0?asof={asof}"),
        format!("/tx/{cb}/outspends?asof={asof}"),
        format!("/tx/{cb}/status?asof={asof}"),
    ] {
        let hold = pad.hub.template_hold();
        let t0 = std::time::Instant::now();
        let (st, body) = http_get(pad.addr, &path).await;
        let took = t0.elapsed();
        drop(hold);
        assert_eq!(st, 200, "{path}: {body}");
        assert!(
            took < std::time::Duration::from_secs(2),
            "{path} waited out the hold: {took:?}"
        );
    }
    handle.shutdown().await;
}

/// A `/utxo` read that arrives while a connect holds the pool waits, then
/// pins the tip that connect left. Pinning first and waiting after joined the
/// old tip's coins with the new pool, so a coin spent in the connected block
/// read unspent (#2147 review).
#[tokio::test(flavor = "current_thread")]
async fn a_utxo_read_across_a_connect_pins_the_new_tip() {
    use bitcoin::hashes::Hash;
    let (_dir, mut pad, handle) = reorg_pad("utxo-across-connect").await;
    let tx = spend_tx(&pad, 0);
    let cb = display_txid(bitcoin::Txid::from_byte_array(pad.cbs[0]));
    let path = format!("/scripthash/{}/utxo", hex_encode(script_hash(&[0x51])));
    let (st, body) = http_get(pad.addr, &path).await;
    assert_eq!(st, 200, "{body}");
    assert!(body.contains(&cb), "the coin is unspent before: {body}");

    let hub = Arc::clone(&pad.hub);
    let hold = hub.template_hold();
    let addr = pad.addr;
    let read = tokio::spawn(async move { http_get(addr, &path).await });
    // The read parks in its settle wait on a blocking thread.
    let t0 = std::time::Instant::now();
    while hub.settle_waiters() == 0 {
        assert!(
            !read.is_finished() && t0.elapsed() < std::time::Duration::from_secs(5),
            "the read did not park in its settle wait"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    pad.connect(vec![stored_spend(&tx, pad.cbs[0])]);
    drop(hold);
    let (st, body) = read.await.unwrap();
    assert_eq!(st, 200, "{body}");
    assert!(
        !body.contains(&cb),
        "a coin spent in the connected block read unspent: {body}"
    );

    handle.shutdown().await;
}

/// A block connected after the view was pinned spends the coin above the
/// view, and its spend has already left the pool. The read is not an answer:
/// it runs again on the new tip, and finds the spend there.
#[cfg(all(unix, debug_assertions))]
#[tokio::test(flavor = "current_thread")]
async fn outspend_after_a_connect_past_the_pinned_view_is_not_unspent() {
    use bitcoin::hashes::Hash;
    let (_dir, pad, handle) = reorg_pad("outspend-after-pin").await;
    let tx = spend_tx(&pad, 0);
    let cb = pad.cbs[0];
    let h = u32::try_from(pad.hashes.len()).unwrap();
    let (header, coinbase_tx) = coinbase(h, pad.tip_fk, pad.hashes.last().copied());
    let txs = vec![coinbase_tx, stored_spend(&tx, cb)];
    let (q, hub) = (Arc::clone(&pad.q), Arc::clone(&pad.hub));
    let _hook = rbitcoin_esplora::internal::set_outspends_pin_hook_for_test(
        &pad.q,
        Box::new(move || {
            let hold = hub.template_hold();
            q.connect_block(Height(h), &header, &txs).unwrap();
            drop(hold);
        }),
    );
    let outpoint = format!("{}:0", display_txid(bitcoin::Txid::from_byte_array(cb)));
    let resp = rbitcoin_esplora::internal::post_outspends_by_outpoint(
        State(app_state(&pad)),
        Bytes::from(json!([outpoint]).to_string()),
    )
    .await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.extensions().get::<rbitcoin_query::ChainView>().map(|v| v.height), Some(Height(h)));
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let rows: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(rows[0]["spent"], true, "{rows}");
    assert_eq!(rows[0]["status"]["block_height"], h, "{rows}");

    handle.shutdown().await;
}

/// Blocks connect and disconnect while `/scripthash/:h/txs` is read over and
/// over. The payment they confirm is listed once in every page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tx_confirmed_during_a_txs_read_is_listed_once() {
    use bitcoin::hashes::Hash;
    const PAYS: usize = 30;
    let (_dir, mut pad, handle) = reorg_pad("txs-once").await;
    let sats = 50_0000_0000 / PAYS as u64;
    let prev = tx_in_rbf(bitcoin::Txid::from_byte_array(pad.cbs[0]), 0);
    let fan = tx_v2(vec![prev], (0..PAYS).map(|_| op_true_out(sats - 1_000)).collect());
    let fan_id = fan.compute_txid();
    pad.connect(vec![stored_spend(&fan, pad.cbs[0])]);
    let spk = bitcoin::ScriptBuf::from_bytes(vec![0x5f]);
    let pays: Vec<_> = (0..PAYS as u32)
        .map(|vout| tx_v2(vec![tx_in_rbf(fan_id, vout)], vec![tx_out(sats - 5_000, spk.clone())]))
        .collect();
    for tx in &pays {
        pad.hub.admit(tx).expect("spend of a confirmed output");
    }

    let rt = tokio::runtime::Handle::current();
    let addr = pad.addr;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = Arc::clone(&stop);
    let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pages_read = Arc::clone(&read);
    let reader = std::thread::spawn(move || {
        let path = format!("/scripthash/{}/txs", hex_encode(script_hash(&[0x5f])));
        let mut pages = 0;
        while !done.load(std::sync::atomic::Ordering::Relaxed) {
            let (status, body) = rt.block_on(http_get(addr, &path));
            // A disconnect can end the view a page is pinned to.
            if status == 503 {
                continue;
            }
            assert_eq!(status, 200, "{body}");
            let mut ids = txids_of(&body);
            let listed = ids.len();
            ids.sort();
            ids.dedup();
            assert_eq!(ids.len(), listed, "page {pages} lists a tx twice");
            assert_eq!(listed, PAYS, "page {pages}");
            pages += 1;
            pages_read.store(pages, std::sync::atomic::Ordering::Relaxed);
        }
    });
    for round in 0..8u32 {
        let confirmed = stored_spend(&pays[0], fan_id.to_byte_array());
        connect_salted(&mut pad, vec![confirmed], round);
        let before = read.load(std::sync::atomic::Ordering::Relaxed);
        // The view stays put until a page is in, so a slow host reads one too.
        while read.load(std::sync::atomic::Ordering::Relaxed) == before && !reader.is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        pad.q.disconnect_tip().unwrap();
        forget_tip(&mut pad);
        if reader.is_finished() {
            break;
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    reader.join().unwrap();
    handle.shutdown().await;
}

/// `tx_status` reads the status on the view it pinned and asks the mempool
/// only for an unconfirmed answer. A tx dropped after the row was found is
/// `200 {"confirmed":false}` once the pool is unchanged, as any txid the
/// mempool lacks. When the pool moved since the request began, that answer
/// is dropped and the status is read again: 503 while the pool is still held.
#[tokio::test(flavor = "current_thread")]
async fn status_of_a_tx_dropped_mid_request_is_read_again() {
    let (_dir, mut pad, handle) = reorg_pad("status-mid-request").await;
    let st = app_state(&pad);
    let ran = std::cell::Cell::new(0u32);
    let id = |tx: &bitcoin::Transaction| {
        use bitcoin::hashes::Hash;
        tx.compute_txid().to_byte_array()
    };

    // The block is disconnected after the row is found, before the pin.
    let first = spend_tx(&pad, 0);
    let apply = stored_spend(&first, pad.cbs[0]);
    connect_salted(&mut pad, vec![apply], 1);
    let q = Arc::clone(&pad.q);
    let resp = rbitcoin_esplora::server::tx_status_reply(&st, &id(&first), None, || {
        ran.set(ran.get() + 1);
        q.disconnect_tip().unwrap();
    });
    assert_eq!(resp.status(), 200, "gone, pool unchanged");
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), br#"{"confirmed":false}"#);
    forget_tip(&mut pad);

    // A disconnect holds the pool from the same gap on.
    let second = spend_tx(&pad, 1);
    let apply = stored_spend(&second, pad.cbs[1]);
    connect_salted(&mut pad, vec![apply], 2);
    let (q, hub) = (Arc::clone(&pad.q), Arc::clone(&pad.hub));
    let mut hold = None;
    hub.set_settle_wait_max(std::time::Duration::ZERO);
    let resp = rbitcoin_esplora::server::tx_status_reply(&st, &id(&second), None, || {
        ran.set(ran.get() + 1);
        hold = Some(hub.template_hold());
        q.disconnect_tip().unwrap();
    });
    assert_eq!(resp.status(), 503, "the pool moved and is still held");
    drop(hold);
    hub.set_settle_wait_max(rbitcoin_net::SETTLE_WAIT_MAX);
    let resp = rbitcoin_esplora::server::tx_status_reply(&st, &id(&second), None, || {});
    assert_eq!(resp.status(), 200, "settled");
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), br#"{"confirmed":false}"#);
    forget_tip(&mut pad);

    // With the mempool holding the tx the same gap answers unconfirmed.
    let third = spend_tx(&pad, 2);
    let apply = stored_spend(&third, pad.cbs[2]);
    connect_salted(&mut pad, vec![apply], 3);
    let (q, hub) = (Arc::clone(&pad.q), Arc::clone(&pad.hub));
    let resp = rbitcoin_esplora::server::tx_status_reply(&st, &id(&third), None, || {
        ran.set(ran.get() + 1);
        q.disconnect_tip().unwrap();
        hub.admit(&third).expect("back in the mempool");
    });
    assert_eq!(resp.status(), 200);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), br#"{"confirmed":false}"#);
    forget_tip(&mut pad);

    assert_eq!(ran.get(), 3, "every gap ran");
    handle.shutdown().await;
}

/// Bulk `/addresses/txs`, `/scripthashes/txs`, and their `/summary` variants
/// pin one `ChainView` across every script, use it for confirmed tx
/// reconstruction and mempool de-duplication, and stamp that exact view on
/// the HTTP response. Tip extensions mid-loop never mix heights under an
/// earlier tip stamp, and reorgs mid-loop retry cleanly or fail closed.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "current_thread")]
async fn bulk_history_pins_one_chain_view_across_tip_extension_and_reorg() {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    use bitcoin::{Amount, ScriptBuf};

    let (dir, q) = temp_query("bulk-pin-view");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q: Arc::clone(&q),
        hub: Arc::clone(&hub),
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };

    let (addr_a, spk_a) = regtest_p2wpkh_sk(1);
    let (addr_b, spk_b) = regtest_p2wpkh_sk(2);
    let sh_a_raw = script_hash(spk_a.as_bytes());
    let sh_b_raw = script_hash(spk_b.as_bytes());
    let sh_a = hex_encode(sh_a_raw);
    let sh_b = hex_encode(sh_b_raw);
    let addrs_body = serde_json::to_vec(&json!([&addr_a, &addr_b])).unwrap();
    let shs_body = serde_json::to_vec(&json!([&sh_a, &sh_b])).unwrap();

    let mut fan_txid = [0u8; 32];
    fan_txid[0] = 0x50;
    fan_txid[31] = 0xaa;
    let fan_tx = TxApply {
        tx: TxRecord {
            txid: fan_txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 4,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![
            OutputRecord::unspent(5_000_000, vec![0x51]),
            OutputRecord::unspent(5_000_000, vec![0x51]),
            OutputRecord::unspent(5_000_000, vec![0x51]),
            OutputRecord::unspent(5_000_000, vec![0x51]),
        ],
    };
    pad.connect(Vec::new());
    let tx_a1 = two_script_pay(0x11, spk_a.clone());
    let tx_b1 = two_script_pay(0x12, spk_b.clone());
    let id_a1 = block_hash_hex(&tx_a1.tx.txid);
    let id_b1 = block_hash_hex(&tx_b1.tx.txid);
    pad.connect(vec![fan_tx, tx_a1, tx_b1]);
    let hash1 = pad.hashes[1];

    let mp_pay = |vout: u32, spk: &ScriptBuf| tx_v2(vec![tx_in_rbf(bitcoin::Txid::from_byte_array(fan_txid), vout)], vec![tx_out(4_998_000, spk.clone())]);
    let tx_m = mp_pay(0, &spk_a);
    let id_m = tx_m.compute_txid().to_string();
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx_m).as_bytes()).await;
    assert_eq!(st, 200, "broadcast tx_m: {body}");

    // Beat 1a: block 2 connects mid-loop between script A and script B during
    // `POST /addresses/txs`, confirming `tx_m` (removing it from mempool) and
    // funding B with `tx_b2`. The response must belong solely to view 1.
    let (h2, cb2) = coinbase(2, pad.tip_fk, Some(hash1));
    let hash2 = h2.hash;
    let tx_b2 = two_script_pay(0x22, spk_b.clone());
    let id_b2 = block_hash_hex(&tx_b2.tx.txid);
    let tx_m_stored = stored_spend(&tx_m, fan_txid);
    let tx_m_txid = tx_m.compute_txid();
    let q_hook = Arc::clone(&q);
    let hub_hook = Arc::clone(&hub);
    let _hook = handlers::after_next_multi_script_page(&q, move || {
        q_hook
            .connect_block(Height(2), &h2, &[cb2, tx_m_stored, tx_b2])
            .unwrap();
        assert_eq!(hub_hook.remove_for_block(&[tx_m_txid]), 1);
    });
    let (st, raw, resp) = http_post_raw(pad.addr, "/addresses/txs", &addrs_body).await;
    assert_eq!(q.tip_height(), Some(Height(2)), "block 2 landed mid-loop");
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(),
        Some("1"),
        "{raw}"
    );
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(block_hash_hex(&hash1).as_str()),
        "{raw}"
    );
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert!(
        !rows.iter().any(|r| r["txid"] == id_b2),
        "height-2 tx for script B leaked under height-1 stamp: {resp}"
    );
    for r in &rows {
        if r["status"]["confirmed"] == true {
            assert!(
                r["status"]["block_height"].as_u64().unwrap() <= 1,
                "confirmed row above stamped height 1: {r}"
            );
            assert_eq!(
                r["status"]["block_hash"].as_str(),
                Some(block_hash_hex(&hash1).as_str()),
                "{r}"
            );
        }
    }
    let assert_confirmed_at = |rows: &[Value], txid: &str, height: u64, hash: &[u8; 32]| {
        let row = rows
            .iter()
            .find(|r| r["txid"] == txid)
            .unwrap_or_else(|| panic!("missing confirmed tx {txid}: {rows:?}"));
        assert_eq!(row["status"]["confirmed"], true, "{row}");
        assert_eq!(row["status"]["block_height"], height, "{row}");
        assert_eq!(row["status"]["block_hash"], block_hash_hex(hash), "{row}");
    };
    let m_row = rows
        .iter()
        .find(|r| r["txid"] == id_m)
        .expect("tx_m stays visible as unconfirmed at view 1");
    assert_eq!(
        m_row["status"]["confirmed"], false,
        "tx confirmed at height 2 must not read confirmed under height-1 stamp: {m_row}"
    );
    assert_confirmed_at(&rows, &id_a1, 1, &hash1);
    assert_confirmed_at(&rows, &id_b1, 1, &hash1);

    // Follow-up POST at height 2 sees both `tx_m` and `tx_b2` confirmed at 2.
    pad.hashes.push(hash2);
    pad.cbs.push(q.header_txids(q.header_at_height(Height(2)).unwrap().unwrap().0).unwrap()[0]);
    pad.tip_fk = q.header_at_height(Height(2)).unwrap().unwrap().0;
    let (st, raw, resp) = http_post_raw(pad.addr, "/addresses/txs", &addrs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(), Some("2"));
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(block_hash_hex(&hash2).as_str())
    );
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert_eq!(rows.iter().filter(|r| r["txid"] == id_m).count(), 1, "{resp}");
    assert_confirmed_at(&rows, &id_m, 2, &hash2);
    assert_confirmed_at(&rows, &id_b2, 2, &hash2);

    // Beat 1b: unmaterialized SH watermark still returns mempool rows and
    // rejects confirmed chain cursors; an unconfirmed mempool cursor skips
    // itself; once confirmed at view 3 (before mempool removal finishes), the
    // tx appears once with its broadcast outpoint and `?after_txid` never
    // re-emits it.
    let tx_m2 = mp_pay(1, &spk_a);
    let id_m2 = tx_m2.compute_txid().to_string();
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx_m2).as_bytes()).await;
    assert_eq!(st, 200, "broadcast tx_m2: {body}");
    let tx_m0 = (0u64..)
        .map(|n| {
            let mut tx = mp_pay(3, &spk_a);
            tx.output[0].value = Amount::from_sat(4_998_000 - n);
            tx
        })
        .find(|tx| tx.compute_txid().to_string() > id_m2)
        .unwrap();
    let id_m0 = tx_m0.compute_txid().to_string();
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx_m0).as_bytes()).await;
    assert_eq!(st, 200, "broadcast tx_m0: {body}");
    let tx_m3 = (0u64..)
        .map(|n| {
            let mut tx = mp_pay(2, &spk_b);
            tx.output[0].value = Amount::from_sat(4_998_000 - n);
            tx
        })
        .find(|tx| tx.compute_txid().to_string() < id_m2)
        .unwrap();
    let id_m3 = tx_m3.compute_txid().to_string();
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx_m3).as_bytes()).await;
    assert_eq!(st, 200, "broadcast tx_m3: {body}");

    q.set_sh_indexed_through_height(None);
    let (st, raw, resp) = http_post_raw(pad.addr, "/addresses/txs", &addrs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert!(header_value(&raw, HDR_CHAIN_TIP).is_none(), "{raw}");
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert!(
        rows.iter()
            .any(|r| r["txid"] == id_m2 && r["status"]["confirmed"] == false),
        "mempool row dropped when SH watermark unmaterialized: {resp}"
    );
    assert!(
        rows.iter().all(|r| r["status"]["confirmed"] == false),
        "confirmed row leaked when SH watermark unmaterialized: {resp}"
    );
    let (st, _, _) =
        http_post_raw(pad.addr, &format!("/addresses/txs?after_txid={id_a1}"), &addrs_body).await;
    assert_eq!(st, 422);
    let (st, _, _) = http_post_raw(
        pad.addr,
        &format!("/scripthashes/txs/summary?after_txid={id_a1}"),
        &shs_body,
    )
    .await;
    assert_eq!(st, 422);
    q.set_sh_indexed_through_height(Some(2));

    let (st, _, resp) =
        http_post_raw(pad.addr, &format!("/addresses/txs?after_txid={id_m2}"), &addrs_body).await;
    assert_eq!(st, 200, "{resp}");
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert!(!rows.iter().any(|r| r["txid"] == id_m0), "{resp}");
    assert!(!rows.iter().any(|r| r["txid"] == id_m2), "{resp}");
    assert!(rows.iter().any(|r| r["txid"] == id_m3), "{resp}");
    assert!(rows.iter().any(|r| r["txid"] == id_m), "{resp}");

    let tx_m2_stored = stored_spend(&tx_m2, fan_txid);
    pad.connect(vec![tx_m2_stored]);
    let hash3 = pad.hashes[3];
    let (st, raw, resp) = http_post_raw(pad.addr, "/addresses/txs", &addrs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(), Some("3"));
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(block_hash_hex(&hash3).as_str())
    );
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert_eq!(
        rows.iter().filter(|r| r["txid"] == id_m2).count(),
        1,
        "confirmed tx still in mempool must not duplicate: {resp}"
    );
    let m2_row = rows.iter().find(|r| r["txid"] == id_m2).unwrap();
    assert_eq!(m2_row["status"]["confirmed"], true);
    assert_eq!(m2_row["vin"][0]["vout"], 1, "{m2_row}");

    let (st, raw, resp) =
        http_post_raw(pad.addr, &format!("/addresses/txs?after_txid={id_m2}"), &addrs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(), Some("3"));
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert!(
        !rows.iter().any(|r| r["txid"] == id_m2),
        "after_txid must not re-emit a tx confirmed while still in mempool: {resp}"
    );
    assert!(
        !rows.iter().any(|r| r["txid"] == id_m0 || r["txid"] == id_m3),
        "confirmed cursor must not repeat unconfirmed mempool rows: {resp}"
    );
    assert!(rows.iter().any(|r| r["txid"] == id_m), "{resp}");
    hub.remove_for_block(&[
        tx_m0.compute_txid(),
        tx_m2.compute_txid(),
        tx_m3.compute_txid(),
    ]);

    // Beat 1c: block 4 connects mid-loop during `POST /scripthashes/txs/summary`
    // funding both A and B. Neither height-4 row may appear under height-3 stamp.
    let (h4, cb4) = coinbase(4, pad.tip_fk, Some(hash3));
    let hash4 = h4.hash;
    let h4_time = h4.timestamp;
    let tx_a4 = two_script_pay(0x41, spk_a.clone());
    let tx_b4 = two_script_pay(0x42, spk_b.clone());
    let id_a4 = block_hash_hex(&tx_a4.tx.txid);
    let id_b4 = block_hash_hex(&tx_b4.tx.txid);
    let q_hook = Arc::clone(&q);
    let _hook = handlers::after_next_multi_script_page(&q, move || {
        q_hook
            .connect_block(Height(4), &h4, &[cb4, tx_a4, tx_b4])
            .unwrap();
    });
    let (st, raw, resp) = http_post_raw(pad.addr, "/scripthashes/txs/summary", &shs_body).await;
    assert_eq!(q.tip_height(), Some(Height(4)), "block 4 landed mid-loop");
    assert_eq!(st, 200, "{resp}");
    assert_eq!(header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(), Some("3"));
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(block_hash_hex(&hash3).as_str())
    );
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert!(
        rows.iter().all(|r| r["height"].as_i64().unwrap() <= 3),
        "height-4 summary row leaked under height-3 stamp: {resp}"
    );
    assert!(rows.iter().any(|r| r["txid"] == id_a1), "{resp}");
    assert!(rows.iter().any(|r| r["txid"] == id_b1), "{resp}");
    assert!(!rows.iter().any(|r| r["txid"] == id_a4 || r["txid"] == id_b4));
    let (st, raw, resp) = http_post_raw(pad.addr, "/scripthashes/txs/summary", &shs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(header_value(&raw, HDR_CHAIN_TIP_HEIGHT).as_deref(), Some("4"));
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(block_hash_hex(&hash4).as_str())
    );
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    for id in [&id_a4, &id_b4] {
        let row = rows
            .iter()
            .find(|r| r["txid"] == id.as_str())
            .expect("height-4 summary row");
        assert_eq!(row["height"], 4);
        assert_eq!(row["time"], h4_time);
    }

    // Beat 2a: direct `multi_txs` retries cleanly on a mid-loop reorg 4A -> 4B
    // and attaches the 4B ChainView without mixing branches.
    let st_app = app_state(&pad);
    let (h4b, cb4b) = coinbase(104, pad.tip_fk, Some(hash3));
    let hash4b = h4b.hash;
    let h4b_time = h4b.timestamp;
    let tx_a4b = two_script_pay(0x51, spk_a.clone());
    let tx_b4b = two_script_pay(0x52, spk_b.clone());
    let id_a4b = block_hash_hex(&tx_a4b.tx.txid);
    let id_b4b = block_hash_hex(&tx_b4b.tx.txid);
    let q_hook = Arc::clone(&q);
    let _hook = handlers::after_next_multi_script_page(&q, move || {
        q_hook.disconnect_tip().unwrap();
        q_hook
            .connect_block(Height(4), &h4b, &[cb4b, tx_a4b, tx_b4b])
            .unwrap();
    });
    let resp = rbitcoin_esplora::server::ensure_json(handlers::multi_txs(
        &st_app,
        vec![sh_a_raw, sh_b_raw],
        None,
        None,
    ))
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let view = resp
        .extensions()
        .get::<rbitcoin_query::ChainView>()
        .copied()
        .expect("multi_txs must attach its ChainView");
    assert_eq!(view.height, Height(4));
    assert_eq!(view.hash, hash4b);
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let rows: Vec<Value> = serde_json::from_slice(&body).unwrap();
    assert!(rows.iter().any(|r| r["txid"] == id_a4b), "{rows:?}");
    assert!(rows.iter().any(|r| r["txid"] == id_b4b), "{rows:?}");
    assert!(
        !rows.iter().any(|r| r["txid"] == id_a4 || r["txid"] == id_b4),
        "old branch rows mixed into retried multi_txs: {rows:?}"
    );
    for id in [&id_a4b, &id_b4b] {
        let row = rows.iter().find(|r| r["txid"] == id.as_str()).unwrap();
        assert_eq!(row["status"]["block_hash"], block_hash_hex(&hash4b));
    }

    // Beat 2b: direct `multi_summary` retries cleanly on a mid-loop reorg
    // 4B -> 4C and attaches the 4C ChainView without mixing branches.
    let stale_4b = q.pin_sh_chain_view().unwrap().unwrap();
    let (h4c, cb4c) = coinbase(204, pad.tip_fk, Some(hash3));
    let hash4c = h4c.hash;
    let h4c_time = h4c.timestamp;
    let tx_a4c = two_script_pay(0x61, spk_a.clone());
    let tx_b4c = two_script_pay(0x62, spk_b.clone());
    let id_a4c = block_hash_hex(&tx_a4c.tx.txid);
    let id_b4c = block_hash_hex(&tx_b4c.tx.txid);
    let q_hook = Arc::clone(&q);
    let _hook = handlers::after_next_multi_script_page(&q, move || {
        q_hook.disconnect_tip().unwrap();
        q_hook
            .connect_block(Height(4), &h4c, &[cb4c, tx_a4c, tx_b4c])
            .unwrap();
    });
    let resp = rbitcoin_esplora::server::ensure_json(handlers::multi_summary(
        &st_app,
        vec![sh_a_raw, sh_b_raw],
        None,
        None,
    ))
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let view = resp
        .extensions()
        .get::<rbitcoin_query::ChainView>()
        .copied()
        .expect("multi_summary must attach its ChainView");
    assert_eq!(view.height, Height(4));
    assert_eq!(view.hash, hash4c);
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let rows: Vec<Value> = serde_json::from_slice(&body).unwrap();
    assert!(rows.iter().any(|r| r["txid"] == id_a4c), "{rows:?}");
    assert!(rows.iter().any(|r| r["txid"] == id_b4c), "{rows:?}");
    assert!(
        !rows.iter().any(|r| r["txid"] == id_a4b || r["txid"] == id_b4b),
        "old branch rows mixed into retried multi_summary: {rows:?}"
    );
    for id in [&id_a4c, &id_b4c] {
        let row = rows.iter().find(|r| r["txid"] == id.as_str()).unwrap();
        assert_eq!(row["time"], h4c_time);
    }
    let h1_time = q.header_at_height(Height(1)).unwrap().unwrap().1.timestamp;
    let stale_ancestor = handlers::summaries_json(
        &q,
        &[rbitcoin_query::ScriptHashTxSummary {
            txid: [0; 32],
            value: 1,
            height: 1,
            tx_fk: Fk::NULL,
        }],
        &stale_4b,
    )
    .unwrap();
    assert_eq!(stale_ancestor[0]["time"], h1_time, "{stale_ancestor}");
    assert_ne!(h4b_time, h4c_time);
    let stale_tip = handlers::summaries_json(
        &q,
        &[rbitcoin_query::ScriptHashTxSummary {
            txid: [0; 32],
            value: 1,
            height: 4,
            tx_fk: Fk::NULL,
        }],
        &stale_4b,
    )
    .unwrap();
    assert_eq!(stale_tip[0]["time"], h4b_time, "{stale_tip}");

    // Beat 2c: HTTP `POST /scripthashes/txs` fails closed with 503 on a
    // mid-loop reorg 4C -> 4D instead of returning mixed branches.
    let (h4d, cb4d) = coinbase(304, pad.tip_fk, Some(hash3));
    let hash4d = h4d.hash;
    let tx_a4d = two_script_pay(0x71, spk_a);
    let tx_b4d = two_script_pay(0x72, spk_b);
    let id_a4d = block_hash_hex(&tx_a4d.tx.txid);
    let id_b4d = block_hash_hex(&tx_b4d.tx.txid);
    let q_hook = Arc::clone(&q);
    let _hook = handlers::after_next_multi_script_page(&q, move || {
        q_hook.disconnect_tip().unwrap();
        q_hook
            .connect_block(Height(4), &h4d, &[cb4d, tx_a4d, tx_b4d])
            .unwrap();
    });
    let (st, raw, body) = http_post_raw(pad.addr, "/scripthashes/txs", &shs_body).await;
    assert_eq!(st, 503, "mid-loop reorg over HTTP must fail closed: {body}");
    assert!(
        header_value(&raw, HDR_CHAIN_TIP).is_none(),
        "503 must omit tip header: {raw}"
    );
    let (st, raw, resp) = http_post_raw(pad.addr, "/scripthashes/txs", &shs_body).await;
    assert_eq!(st, 200, "{resp}");
    assert_eq!(
        header_value(&raw, HDR_CHAIN_TIP).as_deref(),
        Some(block_hash_hex(&hash4d).as_str())
    );
    let rows: Vec<Value> = serde_json::from_str(&resp).unwrap();
    assert!(rows.iter().any(|r| r["txid"] == id_a4d), "{resp}");
    assert!(rows.iter().any(|r| r["txid"] == id_b4d), "{resp}");
    assert!(!rows.iter().any(|r| r["txid"] == id_a4c || r["txid"] == id_b4c));

    handle.shutdown().await;
}

/// Contract with mempool/electrs e55bd2a (Blockstream/electrs a5e1bd6 the
/// same): a `/mempool/recent` row's `value` is the sum of the tx's prevout
/// values (`src/new_index/mempool.rs:529`,
/// `prevouts.values().map(|prevout| prevout.value.to_sat()).sum()`), so it
/// is the outputs plus the fee.
#[tokio::test(flavor = "current_thread")]
async fn mempool_recent_value_is_the_input_sum() {
    
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    
    use bitcoin::ScriptBuf;

    let (dir, q) = temp_query("mempool-recent-value");
    let q = Arc::new(q);
    let (hub, handle) = start_relay_esplora(&dir, &q).await;
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..102u32 {
        pad.connect(Vec::new());
    }
    let tx = tx_v2(vec![tx_in_max(bitcoin::Txid::from_byte_array(pad.cbs[1]), 0)], vec![
            op_true_out(30_0000_0000),
            tx_out(20_0000_0000 - 3_000, ScriptBuf::from_bytes(vec![0x52])),
        ]);
    let (st, body) = http_post(pad.addr, "/tx", serialize_hex(&tx).as_bytes()).await;
    assert_eq!(st, 200, "POST /tx: {body}");
    let (st, body) = http_get(pad.addr, "/mempool/recent").await;
    assert_eq!(st, 200, "{body}");
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(rows[0]["txid"], tx.compute_txid().to_string(), "{body}");
    assert_eq!(rows[0]["fee"], 3_000, "{body}");
    assert_eq!(rows[0]["value"], 50_0000_0000u64, "inputs, not outputs: {body}");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A regtest [`rbitcoin_net::ChainHub`] whose blocks connect through
/// `connect_at` with a maintained pool, served over HTTP and one Electrum
/// session. Block 102 holds `fund`, which pays `FUNDED_SCRIPT`; the pool
/// holds `pooled`. [`ChainPad::spend_block`] is the next block, spending
/// `fund:0` without the pool ever seeing that spend.
#[cfg(debug_assertions)]
struct ChainPad {
    dir: rbitcoin_query::testutil::TempDir,
    chain: Arc<rbitcoin_net::ChainHub>,
    mp: Arc<rbitcoin_net::MempoolHub>,
    addr: SocketAddr,
    handle: rbitcoin_esplora::server::EsploraHandle,
    electrum: tokio::io::BufReader<tokio::io::DuplexStream>,
    /// The session ends when its tip channel closes.
    _electrum_tips: tokio::sync::broadcast::Sender<rbitcoin_electrum::server::TipNotify>,
    fund: bitcoin::Transaction,
    pooled: bitcoin::Transaction,
}

/// Anyone can spend it (`OP_2`), and no coinbase of the pad pays it.
#[cfg(debug_assertions)]
const FUNDED_SCRIPT: [u8; 1] = [0x52];

#[cfg(debug_assertions)]
fn op_true_spend(prev: bitcoin::OutPoint, value: u64, script: &[u8]) -> bitcoin::Transaction {
    use bitcoin::absolute::LockTime;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness};
    Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: prev,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(value),
            script_pubkey: ScriptBuf::from_bytes(script.to_vec()),
        }],
    }
}

#[cfg(debug_assertions)]
impl ChainPad {
    async fn open(label: &str) -> Self {
        let label = label.to_owned();
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _ = tx.send(Self::mine_pad(&label));
        });
        let (dir, chain, mp, fund, pooled) = rx.await.expect("the pad is mined");
        let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
        let handle = run_esplora(cfg, Arc::clone(&chain.query), Some(Arc::clone(&mp)))
            .await
            .expect("listen");
        let params = rbitcoin_consensus::ChainParams::regtest();
        let ecfg = rbitcoin_electrum::server::ElectrumConfig::for_params(
            "127.0.0.1:0".parse().unwrap(),
            &params,
        );
        let (client, server) = tokio::io::duplex(1 << 16);
        let (tip_tx, tip_rx) = tokio::sync::broadcast::channel(4);
        tokio::spawn(rbitcoin_electrum::server::handle_client(
            server,
            "127.0.0.1:9".parse().unwrap(),
            Arc::clone(&chain.query),
            Arc::new(ecfg),
            Arc::new(params),
            tip_rx,
            Some(Arc::clone(&mp)),
            rbitcoin_electrum::server::ElectrumStop::new(false),
        ));
        Self {
            dir,
            addr: handle.local_addr,
            handle,
            chain,
            mp,
            electrum: tokio::io::BufReader::new(client),
            _electrum_tips: tip_tx,
            fund,
            pooled,
        }
    }

    /// On a plain thread: block connects run on `tip-accept`, and no runtime
    /// thread may wait for that.
    #[allow(clippy::type_complexity)] // the fixture parts, sent once to `open` over a channel
    fn mine_pad(
        label: &str,
    ) -> (
        rbitcoin_query::testutil::TempDir,
        Arc<rbitcoin_net::ChainHub>,
        Arc<rbitcoin_net::MempoolHub>,
        bitcoin::Transaction,
        bitcoin::Transaction,
    ) {
        let (dir, chain) = rbitcoin_net::chain::tiny_regtest_hub_labeled(label);
        let chain = chain.into_arc();
        chain.ensure_genesis().unwrap();
        let mp = rbitcoin_net::MempoolHub::open(dir.path().join("mp"), Arc::clone(&chain.query))
            .unwrap();
        assert!(chain.attach_mempool(Arc::clone(&mp)).is_ok());
        let gen = chain.tip_hash().unwrap();
        let now = chain.clock.now_secs() as u32;
        chain
            .accept_block(rbitcoin_consensus::mine_empty_regtest(gen, now, 1))
            .unwrap();
        chain.confirm_empty_regtest(100).unwrap();
        assert!(mp.pool_maintained(), "blocks strip the pool");
        let coinbase = |h: u32| bitcoin::OutPoint {
            txid: chain
                .query
                .reconstruct_block_at_height(Height(h))
                .unwrap()
                .txdata[0]
                .compute_txid(),
            vout: 0,
        };
        let fund = op_true_spend(coinbase(1), 49_9999_0000, &FUNDED_SCRIPT);
        let block = Self::next_block(&chain, vec![fund.clone()]);
        chain.accept_block(block).unwrap();
        let pooled = op_true_spend(coinbase(2), 49_9999_0000, &[0x51]);
        mp.admit(&pooled).expect("a mature coinbase spend");
        (dir, chain, mp, fund, pooled)
    }

    fn next_block(chain: &rbitcoin_net::ChainHub, txs: Vec<bitcoin::Transaction>) -> bitcoin::Block {
        let prev = chain.tip_hash().unwrap();
        let time = chain.tip_header().unwrap().time.saturating_add(1);
        let height = chain.tip_height().unwrap().saturating_add(1);
        rbitcoin_consensus::mine_regtest_paying(
            prev,
            time,
            height,
            bitcoin::ScriptBuf::from_bytes(vec![0x51]),
            txs,
        )
    }

    /// The next block: it spends `fund:0` and returns the spend.
    fn spend_block(&self) -> (bitcoin::Block, bitcoin::Transaction) {
        let prev = bitcoin::OutPoint {
            txid: self.fund.compute_txid(),
            vout: 0,
        };
        let spend = op_true_spend(prev, 49_9998_0000, &[0x51]);
        (Self::next_block(&self.chain, vec![spend.clone()]), spend)
    }

    /// Connect `block` on another thread with the latch armed at `at`, and
    /// return once the connect is parked there.
    fn connect_parked(&self, block: bitcoin::Block, at: rbitcoin_net::chain::ParkAt) -> Parked {
        let chain = Arc::clone(&self.chain);
        self.park(at, move || {
            chain.accept_block(block).expect("the block connects");
        })
    }

    /// Run `step` on another thread with the latch armed at `at`, and return
    /// once it is parked there.
    fn park(&self, at: rbitcoin_net::chain::ParkAt, step: impl FnOnce() + Send + 'static) -> Parked {
        self.chain.test_park.arm(at);
        let parked = Parked {
            chain: Arc::clone(&self.chain),
            join: Some(std::thread::spawn(step)),
        };
        assert!(
            self.chain.test_park.wait_parked(Duration::from_secs(10)),
            "the step did not reach {at:?}"
        );
        parked
    }

    fn funded_sh(&self) -> String {
        hex_encode(script_hash(&FUNDED_SCRIPT))
    }

    async fn electrum_call(&mut self, id: u32, method: &str, params: Value) -> Value {
        use tokio::io::AsyncBufReadExt;
        let req = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        let mut line = serde_json::to_string(&req).unwrap();
        line.push('\n');
        self.electrum
            .get_mut()
            .write_all(line.as_bytes())
            .await
            .unwrap();
        let mut reply = String::new();
        tokio::time::timeout(Duration::from_secs(10), self.electrum.read_line(&mut reply))
            .await
            .expect("an Electrum reply")
            .unwrap();
        serde_json::from_str(&reply).unwrap()
    }

    /// The directory goes last: the chain and the pool still hold files
    /// in it until they drop.
    async fn close(self) {
        let ChainPad {
            dir,
            chain,
            mp,
            handle,
            electrum,
            _electrum_tips,
            ..
        } = self;
        handle.shutdown().await;
        drop((electrum, _electrum_tips, chain, mp));
        drop(dir);
    }
}

/// A connect or disconnect parked on the latch. Dropping it, also when an
/// assertion fails while it is parked, lets the step go on, so a failing
/// test never leaves a chain thread parked.
#[cfg(debug_assertions)]
struct Parked {
    chain: Arc<rbitcoin_net::ChainHub>,
    join: Option<std::thread::JoinHandle<()>>,
}

#[cfg(debug_assertions)]
impl Parked {
    /// Let the step go on and wait for it to finish.
    fn release(mut self) {
        self.chain.test_park.release();
        if let Some(join) = self.join.take() {
            join.join().expect("the parked step finishes");
        }
    }
}

#[cfg(debug_assertions)]
impl Drop for Parked {
    /// Let the step go on and wait for it, so a failed assertion never
    /// removes the fixture under a running connect. The step's own result
    /// is dropped: the test is already failing.
    fn drop(&mut self) {
        if let Some(join) = self.join.take() {
            self.chain.test_park.release();
            let _ = join.join();
        }
    }
}

/// While a block is still being validated, nothing a coin read joins has
/// moved: the store serves the old tip and the pool is not stripped. Funded
/// script stats, its UTXO list, an unspent outspend, a pooled tx and the
/// Electrum balance and listunspent answer that state, even with the
/// settle wait at zero, instead of 503 "chain view moved" for the whole
/// connect.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coin_reads_answer_the_old_tip_while_a_block_validates() {
    let mut pad = ChainPad::open("settle-validate").await;
    pad.mp.set_settle_wait_max(Duration::ZERO);
    let (block, _) = pad.spend_block();
    let fund = display_txid(pad.fund.compute_txid());
    let pooled = display_txid(pad.pooled.compute_txid());
    let sh = pad.funded_sh();
    let connect = pad.connect_parked(block, rbitcoin_net::chain::ParkAt::ConnectBeforeWrite);

    // Every answer first, so a failure names each read that did not answer.
    let mut wrong = Vec::new();
    let (st, body) = http_get(pad.addr, "/blocks/tip/height").await;
    if (st, body.as_str()) != (200, "102") {
        wrong.push(format!("tip height: {st} {body}"));
    }
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}")).await;
    let stats: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    if st != 200
        || stats["chain_stats"]["funded_txo_count"] != 1
        || stats["chain_stats"]["spent_txo_count"] != 0
    {
        wrong.push(format!("/scripthash stats: {st} {body}"));
    }
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    let utxo: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    if st != 200 || utxo.as_array().map(Vec::len) != Some(1) || utxo[0]["txid"] != fund {
        wrong.push(format!("/scripthash utxo: {st} {body}"));
    }
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    if (st, body.as_str()) != (200, r#"{"spent":false}"#) {
        wrong.push(format!("/outspend: {st} {body}"));
    }
    let (st, body) = http_get(pad.addr, &format!("/tx/{pooled}/status")).await;
    if (st, body.as_str()) != (200, r#"{"confirmed":false}"#) {
        wrong.push(format!("pooled /status: {st} {body}"));
    }
    let esh = rbitcoin_electrum::server::electrum_scripthash_hex(&FUNDED_SCRIPT);
    let bal = pad
        .electrum_call(1, "blockchain.scripthash.get_balance", json!([esh]))
        .await;
    if bal["result"]["confirmed"] != 49_9999_0000u64 {
        wrong.push(format!("electrum get_balance: {bal}"));
    }
    let unspent = pad
        .electrum_call(2, "blockchain.scripthash.listunspent", json!([esh]))
        .await;
    if unspent["result"][0]["tx_hash"] != fund || unspent["result"][0]["height"] != 102 {
        wrong.push(format!("electrum listunspent: {unspent}"));
    }
    assert!(wrong.is_empty(), "reads during validation:\n{}", wrong.join("\n"));

    connect.release();
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!(st, 200, "{body}");
    let slot: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    assert_eq!(slot["status"]["block_height"], 103, "{body}");
    stats_read_one_join(&pad);
    pad.close().await;
}

/// `/scripthash/:h` totals join the script once. Mempool stats do not add a
/// second join: a confirmed spend is one Class A output read, and a script
/// with no pooled tx reads no join. `FUNDED_SCRIPT` has no pooled tx; `0x51`
/// has one, which spends the coinbase of height 2.
#[cfg(debug_assertions)]
fn stats_read_one_join(pad: &ChainPad) {
    use rbitcoin_store::tx_table::{reset_spend_meta_read_counts, spend_meta_read_counts};
    let q = &pad.chain.query;
    let st = app_state_for(Arc::clone(q), Some(Arc::clone(&pad.mp)));
    let none = json!({
        "tx_count": 0, "funded_txo_count": 0, "funded_txo_sum": 0,
        "spent_txo_count": 0, "spent_txo_sum": 0,
    });
    let pooled = json!({
        "tx_count": 1, "funded_txo_count": 1, "funded_txo_sum": 49_9999_0000u64,
        "spent_txo_count": 1, "spent_txo_sum": 50_0000_0000u64,
    });
    for (script, want) in [(&FUNDED_SCRIPT[..], &none), (&[0x51][..], &pooled)] {
        let sh = script_hash(script);
        let view = q.pin_sh_chain_view().unwrap().unwrap();
        reset_spend_meta_read_counts();
        q.scripthash_chain_stats_slot_in(&sh, &mut None, &view).unwrap();
        let one_join = spend_meta_read_counts();
        assert!(one_join.0 > 0, "a join reads spend metadata");
        reset_spend_meta_read_counts();
        let (v, _) =
            rbitcoin_esplora::handlers::sh_stats_json(&st, &sh, None, None, None, None).unwrap();
        assert_eq!(spend_meta_read_counts(), one_join, "{script:?}: one join for both stats");
        assert_eq!(&v["mempool_stats"], want, "{script:?}: {v}");
    }
    reset_spend_meta_read_counts();
    let alone = rbitcoin_net::joined_read(q, Some(&pad.mp), |read| {
        rbitcoin_electrum::scripthash_mempool_stats_slot(read, &script_hash(&FUNDED_SCRIPT), &mut None)
    })
    .unwrap()
    .unwrap();
    assert_eq!(alone, rbitcoin_electrum::MempoolShStats::default());
    assert_eq!(spend_meta_read_counts().0, 0, "no pooled tx, no join");
}

/// A settle refusal is transient, so the 503 tells the client when to ask
/// again (`Retry-After`, RFC 9110 10.2.3) instead of leaving it to guess.
#[tokio::test(flavor = "current_thread")]
async fn a_settle_refusal_says_when_to_retry() {
    let (_dir, pad, handle) = reorg_pad("settle-retry-after").await;
    let sh = hex_encode(script_hash(&[0x51]));
    pad.hub.set_settle_wait_max(Duration::ZERO);
    let hold = pad.hub.template_hold();
    let (st, raw, body) = http_get_raw(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    drop(hold);
    assert_eq!((st, body.as_str()), (503, "chain view moved"));
    assert_eq!(header_value(&raw, "retry-after").as_deref(), Some("1"), "{raw}");
    handle.shutdown().await;
}

/// A pool compaction renumbers the slots each pooled tx's row sits in, and a
/// later strip marks the confirmed tx's slot DEAD on disk. After a restart a
/// pooled spender is still there: outspend names it rather than
/// `{"spent":false}`, and `/utxo` lists its output once.
#[tokio::test(flavor = "current_thread")]
async fn a_compacted_pool_keeps_its_spenders_across_a_restart() {
    use bitcoin::hashes::Hash;
    use bitcoin::{OutPoint, Transaction};
    let (dir, mut pad, handle) = reorg_pad("compact-restart").await;
    for _ in 0..4 {
        pad.connect(Vec::new());
    }
    // Slots follow admission: `first` holds slot 0 and confirms before the
    // compaction, so every survivor moves.
    let first = spend_tx(&pad, 0);
    let moved = spend_tx(&pad, 1);
    let parent = spend_tx(&pad, 2);
    let child = tx_v2(vec![tx_in_out_rbf(OutPoint::new(parent.compute_txid(), 0))], vec![op_true_out(20_0000_0000 - 2_000)]);
    let last = spend_tx(&pad, 3);
    for tx in [&first, &moved, &parent, &child, &last] {
        pad.hub.admit(tx).expect("admit");
    }
    let strip = |pad: &mut HttpPad, tx: &Transaction, cb: usize| {
        pad.connect(vec![stored_spend(tx, pad.cbs[cb])]);
        let spent: Vec<OutPoint> = tx.input.iter().map(|i| i.previous_output).collect();
        assert_eq!(pad.hub.remove_for_block_spent(&[tx.compute_txid()], &spent), 1);
    };
    strip(&mut pad, &first, 0);
    pad.hub.compact().unwrap();
    let stats = pad.hub.lock_read().compact_stats();
    assert_eq!((stats.runs, stats.rebuilds), (1, 0), "renumbered in place");
    strip(&mut pad, &moved, 1);
    pad.hub.flush().unwrap();

    // Restart: a new pool over the same files, a new listener.
    handle.shutdown().await;
    let q = Arc::clone(&pad.q);
    pad.hub = rbitcoin_net::MempoolHub::open(dir.join("mp"), Arc::clone(&q)).unwrap();
    pad.hub.set_relay_enabled(true);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, q, Some(Arc::clone(&pad.hub)))
        .await
        .expect("listen");
    let addr = handle.local_addr;
    assert_eq!(pad.hub.live_count(), 3);

    let txid = |tx: &Transaction| display_txid(tx.compute_txid());
    let cb2 = display_txid(bitcoin::Txid::from_byte_array(pad.cbs[2]));
    for (coin, spender) in [(cb2, &parent), (txid(&parent), &child)] {
        let (st, body) = http_get(addr, &format!("/tx/{coin}/outspend/0")).await;
        assert_eq!(st, 200, "{coin}: {body}");
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["spent"], true, "{coin}: {body}");
        assert_eq!(v["txid"], txid(spender), "{coin}: {body}");
    }
    let sh = hex_encode(script_hash(&[0x51]));
    let (st, body) = http_get(addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    let listed = |tx: &Transaction, vout: u32| {
        rows.iter()
            .filter(|r| r["txid"] == txid(tx) && r["vout"] == vout)
            .count()
    };
    assert_eq!(listed(&child, 0), 1, "{body}");
    assert_eq!(listed(&parent, 1), 1, "{body}");
    assert_eq!(listed(&parent, 0), 0, "spent in the pool: {body}");

    handle.shutdown().await;
}

#[cfg(debug_assertions)]
impl ChainPad {
    /// `fund:0` spent to `FUNDED_SCRIPT` again, admitted to the pool, and
    /// the next block confirming it.
    fn pooled_respend_block(&self) -> (bitcoin::Block, bitcoin::Transaction) {
        let prev = bitcoin::OutPoint {
            txid: self.fund.compute_txid(),
            vout: 0,
        };
        let spend = op_true_spend(prev, 49_9998_0000, &FUNDED_SCRIPT);
        self.mp.admit(&spend).expect("the spend enters the pool");
        (Self::next_block(&self.chain, vec![spend.clone()]), spend)
    }
}

/// A pooled spend and its child that the followed `--connect` peer no longer
/// has: they answer from `/tx`, and the coin is missing from `/utxo`. After
/// one `notfound` nothing changes. After the second, 120 s later, both are
/// gone from the pool, the coin is back in `/utxo` and unspent, and
/// `/mempool/removed` names the reason.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spend_the_followed_peer_dropped_frees_its_coin() {
    use bitcoin::p2p::message::NetworkMessage;
    use bitcoin::p2p::message_blockdata::Inventory;
    use rbitcoin_net::mempool_sync::{LIVENESS_RECHECK_SECS, LIVENESS_REPLY_WAIT_SECS};
    use std::sync::atomic::Ordering::Relaxed;

    let pad = ChainPad::open("peer-dropped-spend").await;
    let fund = bitcoin::OutPoint {
        txid: pad.fund.compute_txid(),
        vout: 0,
    };
    let spend = op_true_spend(fund, 49_9998_0000, &[0x51]);
    pad.mp.admit(&spend).expect("the spend enters the pool");
    let child = op_true_spend(
        bitcoin::OutPoint {
            txid: spend.compute_txid(),
            vout: 0,
        },
        49_9997_0000,
        &[0x51],
    );
    pad.mp.admit(&child).expect("the child enters the pool");
    let sh = pad.funded_sh();

    pad.mp.set_relay_enabled(true);
    pad.chain.set_peer_mempool_sync(true);
    let mut now = pad.chain.clock.now_secs() + 1_000;
    let peers = rbitcoin_net::peers::PeerHub::new();
    peers.set_mock_now(now);
    pad.mp.mock_now.store(now, Relaxed);
    let addr = SocketAddr::from(([127, 0, 0, 1], 1));
    peers
        .connect_addrs
        .lock()
        .unwrap()
        .push(rbitcoin_net::NetAddr::Ip(addr));
    let none = bitcoin::p2p::ServiceFlags::NONE;
    let ver = bitcoin::p2p::message_network::VersionMessage {
        version: 70016,
        services: bitcoin::p2p::ServiceFlags::NETWORK | bitcoin::p2p::ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: bitcoin::p2p::address::Address::new(&addr, none),
        sender: bitcoin::p2p::address::Address::new(&addr, none),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 0,
        relay: true,
    };
    let conn = rbitcoin_net::peers::PeerConnType::Manual;
    let peer = peers.register(addr, addr, &ver, false, conn);
    peer.set_wtxid_relay();
    peer.mark_handshake_complete();
    let mut follow = rbitcoin_net::peer::PeerFollowState::new();
    let (out_tx, mut rx) = rbitcoin_net::send_queue::peer_out_channel();

    // The peer lists the pad's own pooled tx and leaves out the other two.
    let listed = [Inventory::WTx(pad.pooled.compute_wtxid())];
    let gone = [spend.compute_wtxid(), child.compute_wtxid()].map(Inventory::WTx);
    let mut asks = Vec::new();
    for (round, wait) in [0, LIVENESS_REPLY_WAIT_SECS, LIVENESS_RECHECK_SECS]
        .into_iter()
        .enumerate()
    {
        now += wait;
        pad.mp.mock_now.store(now, Relaxed);
        rbitcoin_net::peer::on_heartbeat(
            &pad.chain,
            &out_tx,
            &mut follow,
            Some(&peer),
            &mut None,
            &mut None,
            &mut None,
            false,
            false,
        )
        .await
        .unwrap();
        let mut asked: Vec<Inventory> = Vec::new();
        while let Ok(m) = rx.try_recv() {
            match m.expect_msg() {
                NetworkMessage::GetData(items) => asked.extend(items),
                NetworkMessage::MemPool => {
                    assert_eq!(round, 0, "one list request");
                    rbitcoin_net::peer::on_inv(
                        &pad.chain,
                        &out_tx,
                        &mut follow,
                        Some(&peer),
                        &listed,
                    )
                    .await
                    .unwrap();
                }
                _ => {}
            }
        }
        if round == 0 {
            assert!(asked.is_empty(), "nothing asked before the reply");
            continue;
        }
        asks.push(asked.len());
        assert!(gone.iter().all(|g| asked.contains(g)), "round {round}");
        let utxo_path = format!("/scripthash/{sh}/utxo");
        let (st, body) = http_get(pad.addr, &utxo_path).await;
        assert_eq!((st, body.as_str()), (200, "[]"), "spent before {round}");
        rbitcoin_net::peer::on_notfound(&pad.chain, Some(&peer), &gone);
    }
    assert_eq!(asks, [2, 2], "the listed tx is never asked");

    for tx in [&spend, &child] {
        let id = display_txid(tx.compute_txid());
        let (st, body) = http_get(pad.addr, &format!("/tx/{id}")).await;
        assert_eq!(st, 404, "{body}");
    }
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    let utxo: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(utxo.as_array().map(Vec::len), Some(1), "{body}");
    let fund_id = display_txid(fund.txid);
    assert_eq!(utxo[0]["txid"], fund_id, "{body}");
    assert_eq!(utxo[0]["status"]["confirmed"], true, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund_id}/outspend/0")).await;
    assert_eq!((st, body.as_str()), (200, r#"{"spent":false}"#));
    let (st, body) = http_get(pad.addr, "/mempool/removed").await;
    assert_eq!(st, 200, "{body}");
    let removed: Value = serde_json::from_str(&body).unwrap();
    let rows = removed["removed"].as_array().unwrap();
    assert_eq!(rows.len(), 2, "{body}");
    assert!(rows.iter().all(|r| r["reason"] == "peerdropped"), "{body}");
    assert!(pad.mp.contains(&pad.pooled.compute_txid()));
    pad.close().await;
}

/// Between the tip move and the end of the pool strip the store is at the
/// new tip while the pool still holds the block's transactions. No read
/// answers from that mix: no `{"spent":false}` for the coin the block spent,
/// no 404 for the transaction it confirmed, and no output listed twice
/// (confirmed and pooled) in `/utxo`. Guarded reads refuse with
/// `Retry-After` past the wait bound.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_false_unspent_between_the_tip_move_and_the_strip() {
    reads_between_the_tip_move_and_the_strip(
        "settle-strip-window",
        rbitcoin_net::chain::ParkAt::ConnectBeforeStrip,
    )
    .await;
}

/// The same reads parked directly after the confirm commit that moved the
/// tip, before the connect's own `open()` ahead of the strip. Only the
/// tip-move hook inside the commit has opened the window here, so this pins
/// that it fires: without it a fresh read joins the new tip with the
/// unstripped pool.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_false_unspent_right_after_the_tip_move() {
    reads_between_the_tip_move_and_the_strip(
        "settle-after-tip-move",
        rbitcoin_net::chain::ParkAt::ConnectAfterTipMove,
    )
    .await;
}

#[cfg(debug_assertions)]
async fn reads_between_the_tip_move_and_the_strip(label: &str, at: rbitcoin_net::chain::ParkAt) {
    let mut pad = ChainPad::open(label).await;
    let (block, spend) = pad.pooled_respend_block();
    let fund = display_txid(pad.fund.compute_txid());
    let spent_by = display_txid(spend.compute_txid());
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    let connect = pad.connect_parked(block, at);
    assert_eq!(pad.chain.tip_height(), Some(103), "the tip moved");
    assert!(pad.mp.contains(&spend.compute_txid()), "the pool is not stripped");

    // The block's spend is confirmed at the new tip, so the outspend may
    // answer it. It must never say unspent.
    for path in [
        format!("/tx/{fund}/outspend/0"),
        format!("/tx/{fund}/outspends"),
    ] {
        let (st, body) = http_get(pad.addr, &path).await;
        assert_eq!(st, 200, "{path}: {body}");
        let v: Value = serde_json::from_str(&body).unwrap();
        let slot = if v.is_array() { &v[0] } else { &v };
        assert_eq!(slot["spent"], true, "{path}: {body}");
        assert_eq!(slot["txid"], spent_by, "{path}: {body}");
        assert_eq!(slot["status"]["confirmed"], true, "{path}: {body}");
        assert_eq!(slot["status"]["block_height"], 103, "{path}: {body}");
    }
    // Listing the funded script would join the new tip's coin with the
    // pooled copy of its transaction.
    for path in [format!("/scripthash/{sh}/utxo"), format!("/scripthash/{sh}")] {
        let (st, raw, body) = http_get_raw(pad.addr, &path).await;
        assert_eq!((st, body.as_str()), (503, "chain view moved"), "{path}");
        assert_eq!(header_value(&raw, "retry-after").as_deref(), Some("1"), "{path}");
    }
    let (st, body) = http_get(pad.addr, &format!("/tx/{spent_by}/status")).await;
    assert_eq!(st, 200, "the confirming tx is never 404: {body}");
    let status: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status["confirmed"], true, "{body}");
    let esh = rbitcoin_electrum::server::electrum_scripthash_hex(&FUNDED_SCRIPT);
    for (id, method) in [
        (1, "blockchain.scripthash.get_balance"),
        (2, "blockchain.scripthash.listunspent"),
    ] {
        let r = pad.electrum_call(id, method, json!([esh])).await;
        assert_eq!(r["error"]["message"], "chain view moved", "{method}: {r}");
    }
    assert_eq!(rbitcoin_net::testutil::settle_gen(&pad.mp) % 2, 1, "the window is open");

    connect.release();
    pad.close().await;
}

/// The straddle the window exists for: an outspend read pins the old tip,
/// then a whole connect runs (tip move, strip) before the read looks at the
/// pool. The coin's spend is above the pinned view and has left the pool,
/// so the joined answer would be `{"spent":false}`. The settle generation
/// moved across the read, so it is read again and finds the block's spend.
#[cfg(all(unix, debug_assertions))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outspend_read_straddling_a_connect_is_read_again_not_unspent() {
    let pad = ChainPad::open("settle-straddle").await;
    let (block, spend) = pad.pooled_respend_block();
    let chain = Arc::clone(&pad.chain);
    let _hook = rbitcoin_esplora::internal::set_outspends_pin_hook_for_test(
        &pad.chain.query,
        Box::new(move || {
            std::thread::spawn(move || chain.accept_block(block).expect("connects"))
                .join()
                .unwrap();
        }),
    );
    let outpoint = format!("{}:0", display_txid(pad.fund.compute_txid()));
    let st = app_state_for(Arc::clone(&pad.chain.query), Some(Arc::clone(&pad.mp)));
    let resp = rbitcoin_esplora::internal::post_outspends_by_outpoint(
        State(st),
        Bytes::from(json!([outpoint]).to_string()),
    )
    .await;
    assert_eq!(resp.status(), 200);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let rows: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(rows[0]["txid"], display_txid(spend.compute_txid()), "{rows}");
    assert_eq!(rows[0]["status"]["block_height"], 103, "{rows}");
    assert_eq!(pad.chain.tip_height(), Some(103), "the connect ran");
    assert!(!pad.mp.contains(&spend.compute_txid()), "and stripped");
    pad.close().await;
}

/// A disconnect keeps the whole hold: until the disconnected block's
/// transactions are back in the pool, the coin they spent must not read
/// unspent. Guarded reads refuse; once they are back the spend shows as
/// unconfirmed.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coin_reads_refuse_until_a_disconnect_reaccepts() {
    let mut pad = ChainPad::open("settle-disconnect").await;
    let (block, spend) = pad.pooled_respend_block();
    let chain = Arc::clone(&pad.chain);
    std::thread::spawn(move || chain.accept_block(block).expect("connects"))
        .join()
        .unwrap();
    let fund = display_txid(pad.fund.compute_txid());
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    let chain = Arc::clone(&pad.chain);
    let disconnect = pad.park(
        rbitcoin_net::chain::ParkAt::DisconnectBeforeReaccept,
        move || {
            chain.disconnect_to(&chain.connect_lock.lock(), 102).expect("disconnects");
        },
    );
    assert!(!pad.mp.contains(&spend.compute_txid()), "not back yet");
    for path in [
        format!("/tx/{fund}/outspend/0"),
        format!("/scripthash/{sh}/utxo"),
        format!("/scripthash/{sh}"),
        format!("/tx/{}", display_txid(spend.compute_txid())),
    ] {
        let (st, raw, body) = http_get_raw(pad.addr, &path).await;
        assert_eq!((st, body.as_str()), (503, "chain view moved"), "{path}");
        assert_eq!(header_value(&raw, "retry-after").as_deref(), Some("1"), "{path}");
    }
    // A script nothing pays yet is refused too: its first payment can be the
    // transaction that is in neither place.
    let unpaid = hex_encode(script_hash(&[0x5f]));
    for path in [
        format!("/scripthash/{unpaid}/utxo"),
        format!("/scripthash/{unpaid}"),
    ] {
        let (st, body) = http_get(pad.addr, &path).await;
        assert_eq!((st, body.as_str()), (503, "chain view moved"), "{path}");
    }
    let esh = rbitcoin_electrum::server::electrum_scripthash_hex(&FUNDED_SCRIPT);
    for (id, method) in [
        (1, "blockchain.scripthash.get_balance"),
        (2, "blockchain.scripthash.listunspent"),
        (3, "blockchain.scripthash.get_history"),
    ] {
        let r = pad.electrum_call(id, method, json!([esh])).await;
        assert_eq!(r["error"]["message"], "chain view moved", "{method}: {r}");
    }
    disconnect.release();
    assert!(pad.mp.contains(&spend.compute_txid()), "back in the pool");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!(st, 200, "{body}");
    let slot: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    assert_eq!(slot["status"]["confirmed"], false, "{body}");
    pad.close().await;
}

/// A read that arrives between the tip move and the strip waits for the
/// strip and answers the stripped state: the coin listed once, and
/// `mempool_stats` not counting the just-confirmed transaction again.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_in_the_strip_window_waits_for_the_stripped_pool() {
    let pad = ChainPad::open("settle-strip-wait").await;
    let (block, spend) = pad.pooled_respend_block();
    let fund = display_txid(pad.fund.compute_txid());
    let spent_by = display_txid(spend.compute_txid());
    let sh = pad.funded_sh();
    let connect = pad.connect_parked(block, rbitcoin_net::chain::ParkAt::ConnectBeforeStrip);
    pad.mp.set_settle_wait_max(Duration::from_secs(30));
    let addr = pad.addr;
    let utxo_path = format!("/scripthash/{sh}/utxo");
    let read = tokio::spawn(async move { http_get(addr, &utxo_path).await });
    let t0 = Instant::now();
    while pad.mp.settle_waiters() == 0 {
        assert!(
            !read.is_finished() && t0.elapsed() < Duration::from_secs(10),
            "the read did not park in its settle wait"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    connect.release();
    let (st, body) = read.await.unwrap();
    assert_eq!(st, 200, "{body}");
    let utxo: Value = serde_json::from_str(&body).unwrap();
    let rows = utxo.as_array().unwrap();
    assert_eq!(rows.len(), 1, "one coin, listed once: {body}");
    assert_eq!(rows[0]["txid"], spent_by, "{body}");
    assert_eq!(rows[0]["status"]["confirmed"], true, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}")).await;
    assert_eq!(st, 200, "{body}");
    let stats: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 2, "{body}");
    assert_eq!(stats["chain_stats"]["spent_txo_count"], 1, "{body}");
    assert_eq!(stats["mempool_stats"]["tx_count"], 0, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!(st, 200, "{body}");
    let slot: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    assert_eq!(slot["status"]["confirmed"], true, "{body}");
    pad.close().await;
}

/// Once the pool is stripped the connect has nothing a coin read could
/// join wrongly, so the fee history it records next does not hold reads:
/// parked right before it, with the settle wait at zero, `/utxo` and the
/// outspend answer the new tip.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_answer_while_the_connect_records_fee_history() {
    let pad = ChainPad::open("settle-fee-history").await;
    let (block, spend) = pad.pooled_respend_block();
    let fund = display_txid(pad.fund.compute_txid());
    let spent_by = display_txid(spend.compute_txid());
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    let connect = pad.connect_parked(
        block,
        rbitcoin_net::chain::ParkAt::ConnectBeforeFeeHistory,
    );
    assert!(!pad.mp.contains(&spend.compute_txid()), "the pool is stripped");
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    let utxo: Value = serde_json::from_str(&body).unwrap();
    let rows = utxo.as_array().unwrap();
    assert_eq!(rows.len(), 1, "one coin, listed once: {body}");
    assert_eq!(rows[0]["txid"], spent_by, "{body}");
    assert_eq!(rows[0]["status"]["confirmed"], true, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!(st, 200, "{body}");
    let slot: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    connect.release();
    pad.close().await;
}

/// A batch confirm (`confirm_write`) closes its window once the pool strip
/// is done, so the fee history it records next does not hold reads either.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_answer_while_a_batch_confirm_records_fee_history() {
    let pad = ChainPad::open("settle-batch-fee-history").await;
    let (block, spend) = pad.pooled_respend_block();
    let fund = display_txid(pad.fund.compute_txid());
    let spent_by = display_txid(spend.compute_txid());
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    let chain = Arc::clone(&pad.chain);
    let confirm = pad.park(
        rbitcoin_net::chain::ParkAt::ConfirmBeforeFeeHistory,
        move || {
            let height = Height(chain.tip_height().unwrap() + 1);
            let loaded = chain
                .confirm_wire_load_phase(&[(height, block)])
                .expect("load")
                .expect("contiguous");
            let scripted =
                rbitcoin_query::confirm_scripts_phase(loaded.batch).expect("scripts");
            chain.confirm_write(scripted.batch).expect("write");
        },
    );
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    let utxo: Value = serde_json::from_str(&body).unwrap();
    let rows = utxo.as_array().unwrap();
    assert_eq!(rows.len(), 1, "one coin, listed once: {body}");
    assert_eq!(rows[0]["txid"], spent_by, "{body}");
    assert_eq!(rows[0]["status"]["confirmed"], true, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!(st, 200, "{body}");
    let slot: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    assert!(!pad.mp.contains(&spend.compute_txid()), "the pool is stripped");
    confirm.release();
    pad.close().await;
}

/// A branch that only extends the tip has nothing to disconnect, so its
/// blocks connect like single ones: while a block is still checked, coin
/// reads answer the old tip instead of waiting for the whole branch.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_branch_that_only_extends_the_tip_does_not_hold_reads_while_it_validates() {
    let pad = ChainPad::open("settle-branch-extend").await;
    let (block, _spend) = pad.spend_block();
    let fund = display_txid(pad.fund.compute_txid());
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    let chain = Arc::clone(&pad.chain);
    let connect = pad.park(rbitcoin_net::chain::ParkAt::ConnectBeforeWrite, move || {
        chain
            .accept_branch(&[Arc::new(block)])
            .expect("the branch connects");
    });
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    assert!(body.contains(&fund), "the old tip's coin: {body}");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!((st, body.as_str()), (200, r#"{"spent":false}"#));
    connect.release();
    assert_eq!(pad.chain.tip_height(), Some(103), "the branch connected");
    pad.close().await;
}

/// A block that fails validation never moves the tip, so it does not stop
/// at the step that follows a tip move: the connect returns its error.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_block_does_not_stop_after_a_tip_move() {
    use bitcoin::hashes::Hash;
    let pad = ChainPad::open("settle-rejected-no-tip-move").await;
    let missing = bitcoin::OutPoint {
        txid: bitcoin::Txid::from_byte_array([0x5a; 32]),
        vout: 0,
    };
    let block = ChainPad::next_block(
        &pad.chain,
        vec![op_true_spend(missing, 1_0000, &[0x51])],
    );
    pad.chain
        .test_park
        .arm(rbitcoin_net::chain::ParkAt::ConnectAfterTipMove);
    let chain = Arc::clone(&pad.chain);
    let connect = std::thread::spawn(move || chain.accept_block(block));
    let t0 = Instant::now();
    while !connect.is_finished() && t0.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let returned = connect.is_finished();
    pad.chain.test_park.release();
    let result = connect.join().expect("the connect thread");
    assert!(returned, "the rejected block stopped after a tip move it never made");
    assert!(result.is_err(), "the block spends a missing coin: {result:?}");
    assert_eq!(pad.chain.tip_height(), Some(102), "the tip did not move");
    pad.close().await;
}

/// A branch block that fails after its tip move leaves the branch to undo
/// it. Reads stay held from that tip move until the restore has put the
/// pool back, so no read joins the moved tip with the unstripped pool.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_branch_block_failing_after_its_tip_move_keeps_reads_held_for_the_restore() {
    let pad = ChainPad::open("settle-branch-fault").await;
    let (block, _spend) = pad.pooled_respend_block();
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    pad.chain.test_park.fail_next_after_tip_move();
    let chain = Arc::clone(&pad.chain);
    let connect = pad.park(rbitcoin_net::chain::ParkAt::BranchBeforeRestore, move || {
        let err = chain
            .accept_branch(&[Arc::new(block)])
            .expect_err("the injected fault");
        assert!(err.is_local_fault(), "{err}");
    });
    let (st, raw, body) = http_get_raw(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!((st, body.as_str()), (503, "chain view moved"), "{raw}");
    connect.release();
    assert_eq!(pad.chain.tip_height(), Some(102), "the restore put the old tip back");
    pad.close().await;
}

/// A batch strip that cannot read a confirmed block back still leaves no
/// confirmed or conflicting transaction in the pool when it lets reads go
/// on: the pool is checked against the chain instead.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_strip_that_cannot_read_its_block_still_clears_the_pool() {
    let pad = ChainPad::open("settle-strip-read-fault").await;
    let (block, spend) = pad.pooled_respend_block();
    let block_hash = bitcoin::hashes::Hash::to_byte_array(block.block_hash());
    let fund = display_txid(pad.fund.compute_txid());
    let spent_by = display_txid(spend.compute_txid());
    let sh = pad.funded_sh();
    pad.mp.set_settle_wait_max(Duration::ZERO);
    pad.chain.test_park.fail_next_strip_read();
    let chain = Arc::clone(&pad.chain);
    let confirm = pad.park(
        rbitcoin_net::chain::ParkAt::ConfirmBeforeFeeHistory,
        move || {
            let height = Height(chain.tip_height().unwrap() + 1);
            let loaded = chain
                .confirm_wire_load_phase(&[(height, block)])
                .expect("load")
                .expect("contiguous");
            let scripted =
                rbitcoin_query::confirm_scripts_phase(loaded.batch).expect("scripts");
            chain.confirm_write(scripted.batch).expect("write");
        },
    );
    assert!(!pad.mp.contains(&spend.compute_txid()), "the confirmed tx left the pool");
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{body}");
    let utxo: Value = serde_json::from_str(&body).unwrap();
    let rows = utxo.as_array().unwrap();
    assert_eq!(rows.len(), 1, "one coin, listed once: {body}");
    assert_eq!(rows[0]["txid"], spent_by, "{body}");
    assert_eq!(rows[0]["status"]["confirmed"], true, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/tx/{fund}/outspend/0")).await;
    assert_eq!(st, 200, "{body}");
    let slot: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(slot["spent"], true, "{body}");
    confirm.release();
    assert_eq!(pad.chain.test_park.strip_read_faults(), 1, "the strip read failed");
    // Read after the release: the parked confirm holds the template mark.
    assert_eq!(
        pad.mp.template_prev(),
        Some(block_hash),
        "templates build on the batch's tip"
    );
    pad.close().await;
}

/// mempool/electrs `e55bd2a` answers `/address/:a/txs`, `/scripthash/:h/txs`
/// and `POST /scripthashes/txs` with at most `max_txs` rows in all, default
/// `--rest-default-max-mempool-txs` 50 (`src/config.rs:253-257`): the
/// mempool rows first, then confirmed rows up to that total
/// (`src/rest.rs:1011-1020` for one script, `:1110-1119` for the post). A
/// confirmed cursor continues with 50 confirmed rows, and 50 mempool rows
/// leave no confirmed row.
#[tokio::test(flavor = "current_thread")]
async fn txs_page_is_fifty_rows_in_all_as_electrs() {
    use bitcoin::absolute::LockTime;
    use bitcoin::consensus::encode::serialize_hex;
    use bitcoin::hashes::Hash;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness};

    let (dir, q) = temp_query("txs-page-fifty");
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    hub.set_relay_enabled(true);
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&hub)))
        .await
        .expect("listen");
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..160u32 {
        pad.connect(Vec::new());
    }
    let sh = hex_encode(script_hash(&[0x51]));
    let one = serde_json::to_vec(&json!([sh])).unwrap();
    let confirmed = |body: &str| -> (usize, usize) {
        let rows: Vec<Value> = serde_json::from_str(body).unwrap();
        let conf = rows
            .iter()
            .filter(|r| r["status"]["confirmed"] == true)
            .count();
        (rows.len() - conf, conf)
    };

    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(confirmed(&body), (0, 50), "no mempool: 50 confirmed");
    let last = txids_of(&body).pop().unwrap();
    let (st, next) =
        http_get(pad.addr, &format!("/scripthash/{sh}/txs?after_txid={last}")).await;
    assert_eq!(st, 200, "{next}");
    assert_eq!(confirmed(&next), (0, 50), "confirmed cursor: 50 confirmed");
    let (st, posted) = http_post(pad.addr, "/scripthashes/txs", &one).await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(confirmed(&posted), (0, 50), "POST: 50 confirmed");
    let oldest: Vec<String> = pad.cbs.iter().map(block_hash_hex).collect();
    let (st, asc) = http_get(pad.addr, &format!("/scripthash/{sh}/txs?order=asc")).await;
    assert_eq!(st, 200, "{asc}");
    assert_eq!(txids_of(&asc), oldest[..50], "asc: the 50 oldest");
    let (st, asc) = http_get(
        pad.addr,
        &format!("/scripthash/{sh}/txs?order=asc&after_txid={}", oldest[49]),
    )
    .await;
    assert_eq!(st, 200, "{asc}");
    assert_eq!(txids_of(&asc), oldest[50..100], "asc cursor: the next 50");

    // Each spends one mature coinbase back to the script; the first 30 pay a
    // second script too.
    let second = ScriptBuf::from_bytes(vec![0x52]);
    let spends: Vec<Transaction> = (0..50)
        .map(|i| Transaction {
            version: TxVersion::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint {
                    txid: bitcoin::Txid::from_byte_array(pad.cbs[i]),
                    vout: 0,
                },
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::new(),
            }],
            output: [ScriptBuf::from_bytes(vec![0x51]), second.clone()]
                .into_iter()
                .take(if i < 30 { 2 } else { 1 })
                .map(|script_pubkey| TxOut {
                    value: Amount::from_sat((50_0000_0000 - 2_000) / if i < 30 { 2 } else { 1 }),
                    script_pubkey,
                })
                .collect(),
        })
        .collect();
    for (i, tx) in spends[..3].iter().enumerate() {
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(tx).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx {i}: {body}");
    }
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(confirmed(&body), (3, 47), "3 mempool, then 47 confirmed");
    let (st, asc) = http_get(pad.addr, &format!("/scripthash/{sh}/txs?order=asc")).await;
    assert_eq!(st, 200, "{asc}");
    assert_eq!(txids_of(&asc), oldest[..50], "asc has no mempool rows");
    let (st, posted) = http_post(pad.addr, "/scripthashes/txs", &one).await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(confirmed(&posted), (3, 47), "POST: 3 mempool, then 47 confirmed");

    for (i, tx) in spends[3..].iter().enumerate() {
        let (st, body) = http_post(pad.addr, "/tx", serialize_hex(tx).as_bytes()).await;
        assert_eq!(st, 200, "POST /tx {i}: {body}");
    }
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(confirmed(&body), (50, 0), "50 mempool rows fill the page");
    let (st, posted) = http_post(pad.addr, "/scripthashes/txs", &one).await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(confirmed(&posted), (50, 0), "POST: 50 mempool rows fill the page");

    // Under a cap that refuses this script's chain, the full page is still
    // answered: its mempool rows need no chain read.
    pad.q.set_max_sh_creates(1);
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs/chain")).await;
    assert_eq!(st, 503, "{body}");
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(confirmed(&body), (50, 0), "a full page reads no chain");
    let (st, posted) = http_post(pad.addr, "/scripthashes/txs", &one).await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(confirmed(&posted), (50, 0), "POST: a full page reads no chain");

    // Mempool rows leave less than 25 rows of the page. A script of 22
    // creates is still no longer than a page, whatever the cap.
    pad.connect((1..=22).map(|tag| two_script_pay(tag, second.clone())).collect());
    pad.q.set_max_sh_creates(21);
    let sh2 = hex_encode(script_hash(second.as_bytes()));
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh2}/txs")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(confirmed(&body), (30, 20), "30 mempool, then 20 of 22");
    let two = serde_json::to_vec(&json!([sh2])).unwrap();
    let (st, posted) = http_post(pad.addr, "/scripthashes/txs", &two).await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(confirmed(&posted), (30, 20), "POST: 30 mempool, then 20 of 22");

    // A block the pool has not followed yet holds all 50 of its txs. They
    // are confirmed rows of the page, not an empty mempool part.
    pad.q.set_max_sh_creates(0);
    let mined = spends
        .iter()
        .zip(&pad.cbs)
        .map(|(tx, cb)| stored_spend(tx, *cb))
        .collect();
    pad.connect(mined);
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(confirmed(&body), (0, 50), "pooled txs the chain holds");
    let (st, posted) = http_post(pad.addr, "/scripthashes/txs", &one).await;
    assert_eq!(st, 200, "{posted}");
    assert_eq!(confirmed(&posted), (0, 50), "POST: pooled txs the chain holds");
    assert_eq!(txids_of(&posted), txids_of(&body), "GET and POST agree");
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// mempool/electrs `e55bd2a` answers `/txs/summary` with
/// `--rest-default-max-address-summary-txs` rows, default 5000
/// (`src/config.rs:259-263`; read at `src/rest.rs:1205-1206` for one
/// script and `:1281-1282` for `POST /scripthashes/txs/summary`). A script
/// with 60 confirmed txs gets all 60 on the first page, and the rest of
/// them after a cursor, from both cursor forms and from a post.
#[tokio::test(flavor = "current_thread")]
async fn txs_summary_page_is_electrs_5000() {
    assert_eq!(handlers::HISTORY_SUMMARY_MAX_LIMIT, 5000);
    let (dir, q) = temp_query("txs-summary-5000");
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let cfg = EsploraConfig::with_network("127.0.0.1:0".parse().unwrap(), Network::Regtest);
    let handle = run_esplora(cfg, Arc::clone(&q), Some(Arc::clone(&hub)))
        .await
        .expect("listen");
    let mut pad = HttpPad {
        q,
        hub,
        addr: handle.local_addr,
        cbs: Vec::new(),
        hashes: Vec::new(),
        tip_fk: Fk::NULL,
    };
    for _ in 0..60u32 {
        pad.connect(Vec::new());
    }
    let sh = hex_encode(script_hash(&[0x51]));
    let newest: Vec<String> = pad.cbs.iter().rev().map(block_hash_hex).collect();
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/txs/summary")).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(txids_of(&body).len(), 60, "first page rows");
    assert_eq!(txids_of(&body), newest, "first page");
    let cursor = &newest[9];
    for path in [
        format!("/scripthash/{sh}/txs/summary/{cursor}"),
        format!("/scripthash/{sh}/txs/summary?after_txid={cursor}"),
    ] {
        let (st, body) = http_get(pad.addr, &path).await;
        assert_eq!(st, 200, "{body}");
        assert_eq!(txids_of(&body).len(), 50, "{path} rows");
        assert_eq!(txids_of(&body), newest[10..].to_vec(), "{path}");
    }
    let one = serde_json::to_vec(&json!([sh])).unwrap();
    let (st, body) = http_post(pad.addr, "/scripthashes/txs/summary", &one).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(txids_of(&body).len(), 60, "POST rows");
    assert_eq!(txids_of(&body), newest, "POST");
    let (st, body) = http_post(pad.addr, &format!("/scripthashes/txs/summary?after_txid={cursor}"), &one).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(txids_of(&body).len(), 50, "POST cursor rows");
    assert_eq!(txids_of(&body), newest[10..].to_vec(), "POST cursor");

    // Three scripts, one block: `a` is paid by the oldest 5000 txs, `b` by
    // the two newest, which push the two oldest off the page. `c` is paid
    // again by one of those two, which stays off, and by two rows that stay
    // on, which sum both scripts.
    let [a, b, c] = [0x52u8, 0x53, 0x54].map(|op| bitcoin::ScriptBuf::from_bytes(vec![op]));
    let pays: Vec<TxApply> = (1..=5002u16)
        .map(|n| {
            let mut ta = two_script_pay(0, if n <= 5000 { a.clone() } else { b.clone() });
            ta.tx.txid[..2].copy_from_slice(&n.to_be_bytes());
            if [1, 3, 5000].contains(&n) {
                ta.tx.output_count = 2;
                ta.outputs.push(OutputRecord::unspent(7, c.to_bytes()));
            }
            ta
        })
        .collect();
    let want: Vec<(String, i64)> = (3..=5002usize)
        .rev()
        .map(|n| {
            let both = if [3, 5000].contains(&n) { 7 } else { 0 };
            (block_hash_hex(&pays[n - 1].tx.txid), 1_0000_0000 + both)
        })
        .collect();
    pad.connect(pays);
    let shs = [&a, &b, &c].map(|spk| hex_encode(script_hash(spk.as_bytes())));
    for order in [[0, 1, 2], [2, 1, 0]] {
        let body = serde_json::to_vec(&json!(order.map(|i: usize| &shs[i]))).unwrap();
        let (st, body) = http_post(pad.addr, "/scripthashes/txs/summary", &body).await;
        assert_eq!(st, 200, "{body}");
        let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
        let got: Vec<(String, i64)> = rows
            .iter()
            .map(|r| (r["txid"].as_str().unwrap().to_owned(), r["value"].as_i64().unwrap()))
            .collect();
        assert!(got == want, "{order:?}: {} rows, {:?}", got.len(), got.first());
    }
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "current_thread")]
async fn utxo_cursor_paging_and_limits() {
    use bitcoin::OutPoint;
    let (_dir, mut pad, handle) = reorg_pad("utxo-cursor-paging").await;
    for _ in 0..4 {
        pad.connect(Vec::new());
    }
    let sh = hex_encode(script_hash(&[0x51]));

    // Unpaged `/utxo` returns 400 when live UTXOs exceed `--utxos-limit`.
    pad.hub.query.set_utxos_limit(2);
    let (st, body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 400, "{body}");
    assert!(
        body.contains("Too many unspent transaction outputs (>2)"),
        "{body}"
    );

    // Bad query parameters answer 400.
    for bad in [
        format!("/scripthash/{sh}/utxo?limit=0"),
        format!("/scripthash/{sh}/utxo?limit=501"),
        format!("/scripthash/{sh}/utxo?limit=abc"),
        format!("/scripthash/{sh}/utxo?limit=2&after_txid={}", "00".repeat(32)),
        format!("/scripthash/{sh}/utxo?limit=2&after_vout=0"),
        format!("/scripthash/{sh}/utxo?limit=2&after_txid=zz&after_vout=0"),
        format!("/scripthash/{sh}/utxo?limit=2&order=foo"),
    ] {
        let (st, body) = http_get(pad.addr, &bad).await;
        assert_eq!(st, 400, "{bad}: {body}");
        if bad.ends_with("order=foo") {
            assert_eq!(body, "order must be asc or desc");
        }
    }

    // Unknown cursor answers 422.
    let (st, body) = http_get(
        pad.addr,
        &format!(
            "/scripthash/{sh}/utxo?limit=2&after_txid={}&after_vout=0",
            "11".repeat(32)
        ),
    )
    .await;
    assert_eq!(st, 422, "{body}");

    // Admit a mempool spend of coin 0 paying back to `0x51`:
    // confirmed coin 0 must be skipped BEFORE counting `limit`, and the
    // unconfirmed spend output must sort after the remaining confirmed coins.
    let pool_sp = spend_tx(&pad, 0);
    pad.hub.admit(&pool_sp).expect("admit pool spend");
    let pool_op = OutPoint::new(pool_sp.compute_txid(), 0);
    assert!(pad.hub.contains(&pool_op.txid));

    // Walk ALL pages with limit=7 (bypassing `--utxos-limit=2` AND `--max-sh-creates`).
    pad.hub.query.set_max_sh_creates(1);
    let mut collected: Vec<(String, u32, bool)> = Vec::new();
    let mut cursor: Option<(String, u32)> = None;
    for _ in 0..200 {
        let url = match &cursor {
            None => format!("/scripthash/{sh}/utxo?limit=7"),
            Some((txid, vout)) => {
                format!("/scripthash/{sh}/utxo?limit=7&after_txid={txid}&after_vout={vout}")
            }
        };
        let (st, body) = http_get(pad.addr, &url).await;
        assert_eq!(st, 200, "{url}: {body}");
        let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
        if rows.is_empty() {
            break;
        }
        assert!(rows.len() <= 7, "{body}");
        for r in &rows {
            collected.push((
                r["txid"].as_str().unwrap().to_owned(),
                r["vout"].as_u64().unwrap() as u32,
                r["status"]["confirmed"].as_bool().unwrap(),
            ));
        }
        if rows.len() < 7 {
            break;
        }
        let last = rows.last().unwrap();
        cursor = Some((
            last["txid"].as_str().unwrap().to_owned(),
            last["vout"].as_u64().unwrap() as u32,
        ));
    }

    // Confirm unpaged (with limit=0) returns the exact same set, and mempool coin is last.
    pad.hub.query.set_utxos_limit(0);
    pad.hub.query.set_max_sh_creates(0);
    let (st, full_body) = http_get(pad.addr, &format!("/scripthash/{sh}/utxo")).await;
    assert_eq!(st, 200, "{full_body}");
    let full_rows: Vec<Value> = serde_json::from_str(&full_body).unwrap();
    let expected: Vec<(String, u32, bool)> = full_rows
        .iter()
        .map(|r| {
            (
                r["txid"].as_str().unwrap().to_owned(),
                r["vout"].as_u64().unwrap() as u32,
                r["status"]["confirmed"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(collected.len(), expected.len(), "paged vs full len");
    assert!(
        collected.iter().any(|(_, _, conf)| !*conf),
        "paged walk must include unconfirmed mempool output"
    );
    assert!(
        !collected.last().unwrap().2,
        "mempool output must sort after confirmed coins"
    );
    let mut c_set = collected.clone();
    let mut e_set = expected.clone();
    c_set.sort();
    e_set.sort();
    assert_eq!(
        c_set, e_set,
        "paged walk must match unpaged UTXO set exactly"
    );

    // `order=desc` walks the exact reverse: mempool first descending, then
    // confirmed newest-first (including across the mempool -> confirmed boundary).
    pad.hub.query.set_utxos_limit(2);
    pad.hub.query.set_max_sh_creates(1);
    let mut desc_rows: Vec<(String, u32, bool)> = Vec::new();
    let mut desc_cursor: Option<(String, u32)> = None;
    for _ in 0..200 {
        let url = match &desc_cursor {
            None => format!("/scripthash/{sh}/utxo?limit=2&order=desc"),
            Some((txid, vout)) => {
                format!(
                    "/scripthash/{sh}/utxo?limit=2&order=desc&after_txid={txid}&after_vout={vout}"
                )
            }
        };
        let (st, body) = http_get(pad.addr, &url).await;
        assert_eq!(st, 200, "{url}: {body}");
        let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
        if rows.is_empty() {
            break;
        }
        assert!(rows.len() <= 2, "{body}");
        for r in &rows {
            desc_rows.push((
                r["txid"].as_str().unwrap().to_owned(),
                r["vout"].as_u64().unwrap() as u32,
                r["status"]["confirmed"].as_bool().unwrap(),
            ));
        }
        if rows.len() < 2 {
            break;
        }
        let last = rows.last().unwrap();
        desc_cursor = Some((
            last["txid"].as_str().unwrap().to_owned(),
            last["vout"].as_u64().unwrap() as u32,
        ));
    }
    let asc_rev: Vec<_> = collected.iter().rev().cloned().collect();
    assert_eq!(desc_rows, asc_rev, "order=desc must be exact reverse of asc");
    assert!(
        !desc_rows[0].2,
        "mempool output must come first under order=desc"
    );

    // `?asof=` with `order=desc` omits mempool rows.
    let (st, tip_hash) = http_get(pad.addr, "/blocks/tip/hash").await;
    assert_eq!(st, 200, "{tip_hash}");
    let (st, asof_body) = http_get(
        pad.addr,
        &format!("/scripthash/{sh}/utxo?asof={tip_hash}&order=desc"),
    )
    .await;
    assert_eq!(st, 200, "{asof_body}");
    let asof_rows: Vec<Value> = serde_json::from_str(&asof_body).unwrap();
    assert!(
        asof_rows
            .iter()
            .all(|r| r["status"]["confirmed"].as_bool().unwrap()),
        "asof + order=desc must omit mempool rows"
    );

    handle.shutdown().await;
}
