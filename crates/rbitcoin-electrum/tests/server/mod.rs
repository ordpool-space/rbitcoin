use crate::Admit;
use rbitcoin_consensus::ChainParams;
use rbitcoin_electrum::server::*;
use rbitcoin_net::MempoolHub;
use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::Query;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::broadcast;

use rbitcoin_query::testutil::FixtureChain;

use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

fn tmp_store() -> (rbitcoin_query::testutil::TempDir, Query) {
    rbitcoin_query::testutil::tiny_query_labeled("electrum")
}

#[allow(clippy::cognitive_complexity)] // one fixture, many parser arms
#[tokio::test]
async fn config_helpers_and_param_parsers() {
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    assert_eq!(cfg.genesis_hash_hex, params.genesis_hash.to_string());
    assert!(cfg.banner.contains("rbitcoin"));
    assert_eq!(
        cfg.tweaks_min_dust,
        rbitcoin_electrum::tweaks::DEFAULT_TWEAKS_MIN_DUST
    );

    let sh = electrum_scripthash_hex(&[0x51]);
    assert_eq!(sh.len(), 64);

    assert_eq!(param_u32(&json!([3]), 0).unwrap(), 3);
    assert_eq!(param_u32(&json!(["7"]), 0).unwrap(), 7);
    assert!(param_u32(&json!([]), 0).is_err());
    assert!(param_u32(&json!([true]), 0).is_err());
    assert!(param_u32(&json!([Value::Null]), 0).is_err());
    assert!(param_u32(&json!({"0": 1}), 0).is_err());
    assert!(param_u32(&json!([1.5]), 0).is_err());
    assert!(
        param_u32(&json!([1u64 << 32]), 0).is_err(),
        "u32 overflow must not wrap"
    );
    assert_eq!(param_u32(&json!([u32::MAX as u64]), 0).unwrap(), u32::MAX);
    assert!(param_i64(&json!([true]), 0).is_err());
    assert!(param_str(&json!([false]), 0).is_err());
    assert!(param_str(&json!({}), 0).is_err());
    for bad in ["{", "", "not-json"] {
        assert!(matches!(
            parse_electrum_request_line(bad),
            RequestLine::Invalid
        ));
    }
    let RequestLine::Value(ping_line) =
        parse_electrum_request_line(r#"{"id":1,"method":"server.ping"}"#)
    else {
        panic!("ping parses");
    };
    assert_eq!(ping_line["method"], "server.ping");
    assert!(matches!(
        parse_electrum_request_line("[1]"),
        RequestLine::Value(v) if v.is_array()
    ));
    // A batch past the cap is refused from a count of its items, before any
    // item becomes a `Value` (a 1 MiB line of `0,` is ~500k of them).
    let at_cap = format!("[{}]", vec!["0"; MAX_BATCH_ITEMS].join(","));
    assert!(matches!(
        parse_electrum_request_line(&at_cap),
        RequestLine::Value(v) if v.as_array().map(Vec::len) == Some(MAX_BATCH_ITEMS)
    ));
    let past_cap = format!(" [{}]", vec!["0"; MAX_BATCH_ITEMS + 1].join(","));
    assert!(matches!(
        parse_electrum_request_line(&past_cap),
        RequestLine::BatchTooLarge
    ));
    // Counted before parsing: a past-cap line with a malformed tail is still
    // too large. A parse-then-count would call it a parse error.
    let cut = format!("[{},", vec!["0"; MAX_BATCH_ITEMS + 1].join(","));
    assert!(matches!(
        parse_electrum_request_line(&cut),
        RequestLine::BatchTooLarge
    ));
    let short_cut = "[0,0,0,";
    assert!(matches!(
        parse_electrum_request_line(short_cut),
        RequestLine::Invalid
    ));
    assert_eq!(param_i64(&json!([-1]), 0).unwrap(), -1);
    assert_eq!(param_i64(&json!(["10"]), 0).unwrap(), 10);
    assert_eq!(param_str(&json!(["hi"]), 0).unwrap(), "hi");
    assert!(param_str(&json!([1]), 0).is_err());

    let (dir, q) = tmp_store();
    q.set_sh_index_enabled(false);
    let q = Arc::new(q);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let sh = electrum_scripthash_hex(&[0x51]);
    let err = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_balance",
        json!([sh]),
    )
    .await
    .unwrap_err();
    assert_eq!(err, rbitcoin_query::SCRIPTHASH_INDEX_DISABLED);
    let ping = electrum_tcp_call(&mut stream, "server.ping", json!([]))
        .await
        .unwrap();
    assert_eq!(ping, Value::Null);
    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);

    let mut sh_bytes = [0u8; 32];
    sh_bytes[0] = 0xaa;
    let sh_hex = hash_hex_rev(&sh_bytes);
    let parsed = param_scripthash(&json!([sh_hex]), 0).unwrap();
    assert_eq!(parsed, sh_bytes);
    assert!(param_scripthash(&json!(["aa"]), 0).is_err());

    let tid = param_txid(&json!([sh_hex]), 0).unwrap();
    assert_eq!(tid, sh_bytes);
    assert!(param_txid(&json!(["aabb"]), 0).is_err());
    assert!(param_txid(&json!(["zz".repeat(32)]), 0).is_err());

    // get_history window: 1-arg open + mempool; finite to excludes mempool.
    let (f, mp) = parse_get_history_window(&json!([sh_hex])).unwrap();
    assert_eq!(f.from_height, 0);
    assert!(f.to_height.is_none());
    assert!(mp);
    let (f, mp) = parse_get_history_window(&json!([sh_hex, 5])).unwrap();
    assert_eq!(f.from_height, 5);
    assert!(f.to_height.is_none());
    assert!(mp);
    let (f, mp) = parse_get_history_window(&json!([sh_hex, 2, -1])).unwrap();
    assert_eq!(f.from_height, 2);
    assert!(f.to_height.is_none());
    assert!(mp);
    let (f, mp) = parse_get_history_window(&json!([sh_hex, 1, 10])).unwrap();
    assert_eq!(f.from_height, 1);
    assert_eq!(f.to_height, Some(10));
    assert!(!mp);
    let asof_hex = "ab".repeat(32);
    let tagged = format!("asof:{asof_hex}");
    let (rest, h) = take_trailing_asof(
        "blockchain.scripthash.get_balance",
        &json!([sh_hex, tagged]),
    )
    .unwrap();
    assert!(h.is_some());
    assert_eq!(rest, json!([sh_hex]));
    let (rest_win, h_win) = take_trailing_asof(
        "blockchain.scripthash.get_history",
        &json!([sh_hex, 1, 10, tagged]),
    )
    .unwrap();
    assert!(h_win.is_some());
    assert_eq!(rest_win, json!([sh_hex, 1, 10]));
    let (rest_tx, h_tx) =
        take_trailing_asof("blockchain.transaction.get", &json!([sh_hex, tagged])).unwrap();
    assert!(h_tx.is_some());
    assert_eq!(rest_tx, json!([sh_hex]));
    let (rest_merkle, h_merkle) = take_trailing_asof(
        "blockchain.transaction.get_merkle",
        &json!([sh_hex, 0, tagged]),
    )
    .unwrap();
    assert!(h_merkle.is_some());
    assert_eq!(rest_merkle, json!([sh_hex, 0]));
    let (_, none) =
        take_trailing_asof("blockchain.scripthash.get_balance", &json!([sh_hex])).unwrap();
    assert!(none.is_none());
    let (_, not_hex) = take_trailing_asof(
        "blockchain.scripthash.get_balance",
        &json!([sh_hex, asof_hex]),
    )
    .unwrap();
    assert!(
        not_hex.is_none(),
        "bare trailing hex must not be asof (future positional hash args)"
    );
    let (_, leftover_obj) = take_trailing_asof(
        "blockchain.scripthash.get_balance",
        &json!([sh_hex, { "other": true }]),
    )
    .unwrap();
    assert!(leftover_obj.is_none());
    assert!(take_trailing_asof(
        "blockchain.scripthash.get_balance",
        &json!([sh_hex, "asof:zz"])
    )
    .unwrap_err()
    .contains("asof:<32-byte hex>"));
    let asof_tag = format!("asof:{}", "ab".repeat(32));
    let (_, ignored) =
        take_trailing_asof("blockchain.block.header", &json!([0, asof_tag])).unwrap();
    assert!(
        ignored.is_none(),
        "asof tag on a method that does not accept asof is leftover params, not a view"
    );
    assert!(parse_get_history_window(&json!({}))
        .unwrap_err()
        .contains("array"));

    assert!(parse_get_history_window(&json!([sh_hex, 10, 5]))
        .unwrap_err()
        .contains("from_height"));
    assert!(parse_get_history_window(&json!([sh_hex, 0, -2]))
        .unwrap_err()
        .contains("to_height"));
    let (f, mp) = parse_get_history_window(&json!([sh_hex, 0, 0])).unwrap();
    assert_eq!(f.from_height, 0);
    assert_eq!(f.to_height, Some(0));
    assert!(!mp, "to_height 0 is an empty confirmed window");
    let (f, mp) = parse_get_history_window(&json!([sh_hex, 5, 5])).unwrap();
    assert_eq!(f.from_height, 5);
    assert_eq!(f.to_height, Some(5));
    assert!(!mp);

    assert!(scripthash_status(&[]).is_empty());
    let one = scripthash_status(&[rbitcoin_query::ScriptHashHistoryItem {
        height: 1,
        txid: [1u8; 32],
        tx_fk: Fk::NULL,
        fee: None,
    }]);
    let preimage = format!("{}:1:", txid_hex(&[1u8; 32]));
    assert_eq!(
        one,
        rbitcoin_primitives::hex_encode(
            bitcoin::hashes::sha256::Hash::hash(preimage.as_bytes()).to_byte_array()
        ),
        "confirmed row status is tx_hash:height: with no block hash"
    );

    use bitcoin::hashes::Hash;
    let hdr = bitcoin::block::Header {
        version: bitcoin::block::Version::ONE,
        prev_blockhash: bitcoin::BlockHash::from_byte_array([0; 32]),
        merkle_root: bitcoin::TxMerkleNode::from_byte_array([0; 32]),
        time: 0,
        bits: bitcoin::CompactTarget::from_consensus(0x207fffff),
        nonce: 0,
    };
    let hex = header_hex(&hdr);
    assert_eq!(hex.len(), 160);

    assert_eq!(tick_scan(Some(1), Some(1)), None);
    assert_eq!(tick_scan(Some(0), Some(2)), Some(Some(vec![1, 2])));
    assert_eq!(tick_scan(Some(0), Some(32)), Some(Some((1..=32).collect())));
    assert_eq!(
        tick_scan(Some(0), Some(33)),
        Some(None),
        "gap above TICK_SCAN_MAX_GAP restatuses all"
    );
    assert_eq!(tick_scan(Some(2), Some(1)), Some(None));
    assert_eq!(tick_scan(None, Some(0)), Some(None));
    let mut last = HashMap::new();
    let mut subs = HashSet::new();
    let sh = [9u8; 32];
    subs.insert(sh);
    let first = take_new_status(&mut last, &subs, sh, "aa".into()).unwrap();
    assert_eq!(first, "aa");
    assert!(take_new_status(&mut last, &subs, sh, "aa".into()).is_none());
    assert_eq!(
        take_new_status(&mut last, &subs, sh, "bb".into()).unwrap(),
        "bb"
    );
}

#[test]
fn drop_unsubscribed_status_clears_idle_hashes() {
    let mut last = HashMap::new();
    let gone = [1u8; 32];
    let keep = [2u8; 32];
    last.insert(gone, "x".into());
    last.insert(keep, "y".into());
    let mut subs = HashSet::new();
    subs.insert(keep);
    drop_unsubscribed_status(&mut last, &subs);
    assert_eq!(last.get(&keep), Some(&"y".to_string()));
    assert!(!last.contains_key(&gone));
}

#[test]
fn restatus_notes_scans_intermediate_tick_heights() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = tmp_store();
    let merkle = [0x51; 32];
    let h0 = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: merkle,
        hash: merkle,
        size: 0,
        weight: 0,
    };
    let mut txid0 = [0u8; 32];
    txid0[0] = 0xa0;
    let ta0 = TxApply {
        tx: TxRecord {
            txid: txid0,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![0],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    };
    let hfk0 = q.connect_block(Height(0), &h0, &[ta0]).unwrap();
    let hash1 = rbitcoin_store::block_header_hash(1, &merkle, &[0x11; 32], 2, 0x207fffff, 1);
    let h1 = HeaderRecord {
        prev_fk: hfk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: [0x11; 32],
        hash: hash1,
        size: 0,
        weight: 0,
    };
    let mut txid1 = [0u8; 32];
    txid1[0] = 0xa1;
    q.connect_block(
        Height(1),
        &h1,
        &[TxApply {
            tx: TxRecord {
                txid: txid1,
                version: 1,
                locktime: 0,
                input_count: 1,
                output_count: 1,
            },
            inputs: vec![InputRecord {
                prev_txid: [0u8; 32],
                parent: rbitcoin_store::InputParent::Coinbase,
                sequence: u32::MAX,
                script_sig: vec![1],
                witness: vec![],
            }],
            outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x00])],
        }],
    )
    .unwrap();
    q.apply_sh_pending().unwrap();
    let sh = rbitcoin_store::script_hash(&[0x51]);
    // The load and build meters are debug-only; release builds check the
    // answers alone.
    #[cfg(debug_assertions)]
    {
        let _ = q.sample_reset_sh_posting_loads();
        let _ = q.sample_reset_block_touch_builds();
    }
    let only_tip = restatus_notes(&q, None, &[sh], Some(&[1]));
    assert!(
        only_tip.is_empty(),
        "height 1 does not touch the OP_TRUE script"
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        q.sample_reset_sh_posting_loads(),
        0,
        "an untouched subscription loads no posting list"
    );
    let again = restatus_notes(&q, None, &[sh], Some(&[1]));
    assert!(again.is_empty());
    #[cfg(debug_assertions)]
    assert_eq!(
        q.sample_reset_block_touch_builds(),
        1,
        "every connection shares one touch set per block"
    );
    let range = restatus_notes(&q, None, &[sh], Some(&[1, 0]));
    assert_eq!(range.len(), 1, "range must include the height-0 create");
    // A height whose touch set cannot be read (no block at 7) could have
    // touched any script, so every subscription is read again.
    let unreadable = restatus_notes(&q, None, &[sh], Some(&[1, 7]));
    assert_eq!(
        unreadable.len(),
        1,
        "an unreadable touch set counted as untouched"
    );
}

/// A degraded or rebuilding scripthash index reads as empty history. The
/// subscription push must hold (None: the caller reads every sub again once the
/// index serves) instead of telling a wallet its address emptied.
#[test]
fn settled_restatus_holds_while_sh_index_degraded() {
    let (_dir, q) = tmp_store();
    let sh = rbitcoin_store::script_hash(&[0x51]);
    assert!(settled_restatus_notes(&q, None, &[sh], None).is_some());
    q.mark_sh_degraded("test fault");
    assert!(
        settled_restatus_notes(&q, None, &[sh], None).is_none(),
        "degraded index must not produce statuses"
    );
}

/// A history read that finds a torn extent key answers `scripthash index
/// rebuilding` itself (not a corrupt-record error), latches the degraded state
/// so every other script is refused too, and holds the subscription push. The
/// same read after the rebuild answers.
#[tokio::test]
async fn torn_key_read_answers_rebuilding_and_latches_for_every_script() {
    let (_dir, q, _key) = rbitcoin_query::testutil::heavy_sh_extent_query("electrum-torn", 0);
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (handle, _first) = electrum_tcp_client(&q, cfg, None).await;
    // A fresh connection per read: a connection keeps its own join cache, which
    // would serve the pre-tear answer at the same tip.
    async fn history(addr: std::net::SocketAddr, script: &[u8]) -> Result<Value, String> {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.get_history",
            json!([electrum_scripthash_hex(script)]),
        )
        .await
    }
    let heavy = rbitcoin_query::testutil::SH_HEAVY_SCRIPT;
    let healthy = history(handle.local_addr, heavy).await.unwrap();
    assert!(healthy.as_array().is_some_and(|h| h.len() > 200));
    rbitcoin_query::testutil::tear_sh_extent_head(&q, &rbitcoin_store::script_hash(heavy));
    assert_eq!(
        history(handle.local_addr, heavy).await.unwrap_err(),
        "scripthash index rebuilding"
    );
    assert!(q.sh_degraded(), "the read latched");
    assert_eq!(
        history(handle.local_addr, &[0x51]).await.unwrap_err(),
        "scripthash index rebuilding"
    );
    let sh = rbitcoin_store::script_hash(heavy);
    assert!(settled_restatus_notes(&q, None, &[sh], None).is_none());
    assert!(q.rebuild_sh_if_degraded(None).unwrap());
    assert_eq!(history(handle.local_addr, heavy).await.unwrap(), healthy);
    assert!(settled_restatus_notes(&q, None, &[sh], None).is_some());
    handle.shutdown().await;
}

/// `scripthash.unsubscribe` only edits the connection's own set. A rebuild must
/// not keep a wallet from dropping a subscription, while the reads stay refused.
#[tokio::test]
async fn unsubscribe_works_while_the_index_rebuilds() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let arg = json!([electrum_scripthash_hex(&[0x51])]);
    electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", arg.clone())
        .await
        .unwrap();
    q.mark_sh_degraded("test fault");
    assert_eq!(
        electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.get_history",
            arg.clone()
        )
        .await
        .unwrap_err(),
        "scripthash index rebuilding"
    );
    assert_eq!(
        electrum_tcp_call(
            &mut stream,
            "blockchain.scripthash.unsubscribe",
            arg.clone()
        )
        .await
        .unwrap(),
        json!(true)
    );
    // The subscription is gone: a second unsubscribe finds nothing to drop.
    assert_eq!(
        electrum_tcp_call(&mut stream, "blockchain.scripthash.unsubscribe", arg)
            .await
            .unwrap(),
        json!(false)
    );
    handle.shutdown().await;
}

/// With `--sh-index` off the unsubscribe still answers the disabled error.
#[tokio::test]
async fn unsubscribe_is_refused_when_the_sh_index_is_off() {
    let (_dir, q) = tmp_store();
    q.set_sh_index_enabled(false);
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let err = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.unsubscribe",
        json!([electrum_scripthash_hex(&[0x51])]),
    )
    .await
    .unwrap_err();
    assert_eq!(err, "scripthash index disabled");
    handle.shutdown().await;
}

/// A read whose guard went stale answers 503 and its join cache goes with it.
/// The join may be short (creates were still queued when a fault cleared
/// them), and a cache hit at the same tip would serve it after the rebuild.
#[test]
fn stale_read_discards_the_join_it_filled() {
    let (_dir, q) = tmp_store();
    let mut conn = ElectrumConn::new();
    conn.sh_join = Some(rbitcoin_query::testutil::sh_join_slot_small());
    let guard = q.sh_read_enter();
    assert!(guard.is_some());
    // A fault (or any unlink batch) begins while the read runs.
    q.mark_sh_degraded("test fault");
    let out = settle_sh_dispatch(guard, &q, &mut conn, Ok(json!("short")));
    assert_eq!(out.unwrap_err(), "scripthash index rebuilding");
    assert!(conn.sh_join.is_none(), "the short join is not cached");

    // A read that stayed valid keeps both its answer and its join.
    let (_dir2, healthy) = tmp_store();
    conn.sh_join = Some(rbitcoin_query::testutil::sh_join_slot_small());
    let guard = healthy.sh_read_enter();
    let out = settle_sh_dispatch(guard, &healthy, &mut conn, Ok(json!("whole")));
    assert_eq!(out.unwrap(), json!("whole"));
    assert!(conn.sh_join.is_some());
}

/// A subscriber tick while the index cannot serve schedules a full re-read for
/// when it can, and does not read.
#[test]
fn sh_tick_waits_out_a_degraded_index_then_rereads_every_sub() {
    let (_dir, q) = tmp_store();
    let mut rescan = false;
    assert!(!sh_tick_blocked(&q, &mut rescan), "healthy: read");
    assert!(!rescan);
    q.mark_sh_degraded("test fault");
    assert!(sh_tick_blocked(&q, &mut rescan), "degraded: skip");
    assert!(rescan, "every sub is read again once it serves");
}

#[test]
fn negotiate_protocol_intersection_and_asof_dialect() {
    assert_eq!(negotiate_protocol(&json!([])).unwrap(), PROTOCOL_MAX);
    assert_eq!(negotiate_protocol(&json!(["c"])).unwrap(), PROTOCOL_MAX);
    assert_eq!(negotiate_protocol(&json!(["c", "1.4"])).unwrap(), "1.4");
    assert_eq!(negotiate_protocol(&json!(["c", "1.4.2"])).unwrap(), "1.4.2");
    assert_eq!(
        negotiate_protocol(&json!(["c", ["1.4", "1.4.2"]])).unwrap(),
        "1.4.2"
    );
    assert_eq!(
        negotiate_protocol(&json!(["c", PROTOCOL_ASOF])).unwrap(),
        PROTOCOL_ASOF
    );
    assert_eq!(
        negotiate_protocol(&json!(["c", ["1.4", PROTOCOL_ASOF]])).unwrap(),
        PROTOCOL_ASOF
    );
    assert_eq!(negotiate_protocol(&json!(["c", "1.6"])).unwrap(), "1.6");
    assert!(negotiate_protocol(&json!(["c", "1.7"]))
        .unwrap_err()
        .contains("unsupported"));
    assert!(negotiate_protocol(&json!(["c", ["1.6.1", "1.7"]]))
        .unwrap_err()
        .contains("unsupported"));
    assert!(negotiate_protocol(&json!(["c", "1.3"]))
        .unwrap_err()
        .contains("unsupported"));
    assert_eq!(negotiate_protocol(&json!(["c", "1.5"])).unwrap(), "1.5");
    assert_eq!(
        negotiate_protocol(&json!(["c", ["1.3", "1.5"]])).unwrap(),
        "1.5"
    );
}

/// Protocol 1.4 returns one concatenated header hex. 1.6 returns a header list.
#[test]
fn block_headers_use_hex_until_protocol_1_6() {
    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let mut v14 = ElectrumConn::new();
    dispatch_with_join(
        "server.version",
        &json!(["c", "1.4"]),
        &q,
        &cfg,
        &params,
        None,
        &mut v14,
    )
    .unwrap();
    let old = dispatch_with_join(
        "blockchain.block.headers",
        &json!([0, 1]),
        &q,
        &cfg,
        &params,
        None,
        &mut v14,
    )
    .unwrap();
    assert_eq!(old["hex"], "");
    assert!(old.get("headers").is_none(), "{old}");
    let mut v16 = ElectrumConn::new();
    dispatch_with_join(
        "server.version",
        &json!(["c", "1.6"]),
        &q,
        &cfg,
        &params,
        None,
        &mut v16,
    )
    .unwrap();
    let cur = dispatch_with_join(
        "blockchain.block.headers",
        &json!([0, 1]),
        &q,
        &cfg,
        &params,
        None,
        &mut v16,
    )
    .unwrap();
    assert_eq!(cur["headers"], json!([]));
    assert!(cur.get("hex").is_none(), "{cur}");
}

/// On a chain with headers, `cp_height` 0 answers exactly as an omitted
/// `cp_height`, and a non-zero one is refused even though the header exists.
#[test]
fn block_header_cp_height_on_populated_chain() {
    use rbitcoin_consensus::Milestone;
    use rbitcoin_query::accept_and_connect_block;

    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    let _ = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        3,
        0,
    );
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let mut conn = ElectrumConn::new();
    let mut call = |method: &str, args: Value| {
        dispatch_with_join(method, &args, &q, &cfg, &params, None, &mut conn)
    };
    let header = call("blockchain.block.header", json!([2])).unwrap();
    assert_eq!(header.as_str().map(str::len), Some(160), "{header}");
    assert_eq!(call("blockchain.block.header", json!([2, 0])), Ok(header));
    let headers = call("blockchain.block.headers", json!([1, 3])).unwrap();
    assert_eq!(headers["count"], 3, "{headers}");
    assert_eq!(
        call("blockchain.block.headers", json!([1, 3, 0])),
        Ok(headers)
    );
    for (method, args) in [
        ("blockchain.block.header", json!([2, 5])),
        ("blockchain.block.headers", json!([1, 3, 5])),
    ] {
        let err = call(method, args).unwrap_err();
        assert!(err.contains("cp_height"), "{method}: {err}");
    }
}

/// One line, one byte at a time. A `BufReader` can pull the next server line
/// into its buffer and drop it, so a later read sees the wrong message.
async fn read_exact_line(stream: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = tokio::time::timeout(std::time::Duration::from_secs(3), stream.read(&mut byte))
            .await
            .expect("timeout")
            .unwrap();
        assert_ne!(n, 0, "electrum peer closed");
        buf.push(byte[0]);
        if byte[0] == b'\n' {
            break;
        }
    }
    String::from_utf8(buf).unwrap()
}

pub(crate) async fn electrum_tcp_rpc(
    stream: &mut TcpStream,
    id: u32,
    method: &str,
    params: Value,
) -> Value {
    let req = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
    let mut line = serde_json::to_string(&req).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    let resp = read_exact_line(stream).await;
    serde_json::from_str(&resp).unwrap()
}

/// A listener from [`run_electrum`] on `q` and one client connected to it.
pub(crate) async fn electrum_tcp_client(
    q: &Arc<Query>,
    cfg: ElectrumConfig,
    mempool: Option<Arc<MempoolHub>>,
) -> (ElectrumHandle, TcpStream) {
    let (tip_tx, _) = broadcast::channel(4);
    let handle = run_electrum(cfg, Arc::clone(q), ChainParams::regtest(), tip_tx, mempool)
        .await
        .unwrap();
    let stream = TcpStream::connect(handle.local_addr).await.unwrap();
    (handle, stream)
}

/// One request's result, or its error message.
pub(crate) async fn electrum_tcp_call(
    stream: &mut TcpStream,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let reply = electrum_tcp_rpc(stream, 1, method, params).await;
    match reply.get("error") {
        Some(e) => Err(e["message"].as_str().expect("error message").to_owned()),
        None => Ok(reply["result"].clone()),
    }
}

fn dotted_at_least(version: &str, min: &[u64]) -> bool {
    let parts: Option<Vec<u64>> = version.split('.').map(|p| p.parse().ok()).collect();
    parts.is_some_and(|p| p.as_slice() >= min)
}

/// `server.version[0]` as the wallets that branch on it read it.
/// Sparrow `ElectrumServer.getServerCapability` (lowercased): batches when it
/// contains `electrumx`, or starts with `electrs/` and the version before the
/// first `-` is at least 0.9.0. BlueWallet `BlueElectrum.ts` (case-sensitive):
/// a string starting `ElectrumPersonalServer`, `electrs` or `Fulcrum` stops
/// batching unless the first space-separated word is `electrs` at 0.9.0 or
/// `Fulcrum` at 1.9.0 or later. Cake `getNodeIsElectrs` (lowercased) probes
/// tweaks only when it contains `electrs`.
fn assert_wallets_read(server: &str) {
    let lower = server.to_ascii_lowercase();
    let sparrow = lower.contains("electrumx")
        || lower
            .strip_prefix("electrs/")
            .is_some_and(|rest| dotted_at_least(rest.split('-').next().unwrap_or(""), &[0, 9, 0]));
    assert!(
        sparrow,
        "Sparrow would send one request per line for {server:?}"
    );
    let mut words = server.split(' ');
    let implementation = words.next().unwrap_or("");
    let version = words.next().unwrap_or("");
    let bluewallet = !["ElectrumPersonalServer", "electrs", "Fulcrum"]
        .iter()
        .any(|p| server.starts_with(p))
        || match implementation {
            "electrs" => dotted_at_least(version, &[0, 9, 0]),
            "Fulcrum" => dotted_at_least(version, &[1, 9, 0]),
            _ => false,
        };
    assert!(bluewallet, "BlueWallet would stop batching for {server:?}");
    assert!(
        lower.contains("electrs"),
        "Cake would skip the tweaks probe for {server:?}"
    );
}

pub(crate) async fn electrum_tcp_batch(stream: &mut TcpStream, items: &[Value]) -> Value {
    let mut line = serde_json::to_string(items).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    serde_json::from_str(&read_exact_line(stream).await).unwrap()
}

#[allow(clippy::cognitive_complexity)] // one TCP client, every batch arm
#[tokio::test]
async fn batch_line_answers_every_item_in_one_array() {
    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let banner = cfg.banner.clone();
    let max_line = cfg.max_line_bytes();
    let handle = run_electrum(cfg, Arc::new(q), params, tip_tx, None)
        .await
        .expect("listen");
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();

    let batch = electrum_tcp_batch(
        &mut stream,
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"server.version","params":["Sparrow",["1.3","1.4.2"]]}),
            json!({"jsonrpc":"2.0","id":"two","method":"server.ping","params":[]}),
            json!({"jsonrpc":"2.0","id":3,"method":"no.such.method","params":[]}),
            json!({"jsonrpc":"2.0","id":4,"method":"blockchain.tweaks.subscribe","params":[0,1,false]}),
            json!({"jsonrpc":"2.0","id":5,"method":"blockchain.silentpayments.subscribe","params":[]}),
            json!({"jsonrpc":"2.0","id":6,"method":"server.banner","params":[]}),
        ],
    )
    .await;
    let items = batch
        .as_array()
        .expect("a batch line is answered by one array");
    let ids: Vec<&Value> = items.iter().map(|v| &v["id"]).collect();
    assert_eq!(
        ids,
        [
            &json!(1),
            &json!("two"),
            &json!(3),
            &json!(4),
            &json!(5),
            &json!(6)
        ],
        "{batch}"
    );
    assert!(items.iter().all(|v| v["jsonrpc"] == "2.0"), "{batch}");
    assert_wallets_read(items[0]["result"][0].as_str().unwrap());
    assert_eq!(
        items[0]["result"][1], "1.4.2",
        "Sparrow offers [1.3, 1.4.2]"
    );
    assert!(items[1]["result"].is_null() && items[1].get("error").is_none());
    assert!(
        items[2]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("unknown method"),
        "{batch}"
    );
    for streaming in &items[3..5] {
        assert!(streaming.get("result").is_none(), "{streaming}");
        assert!(
            streaming["error"]["message"]
                .as_str()
                .unwrap()
                .contains("batch"),
            "{streaming}"
        );
    }
    assert_eq!(items[5]["result"].as_str(), Some(banner.as_str()));
    let ping = electrum_tcp_rpc(&mut stream, 7, "server.ping", json!([])).await;
    assert_eq!(
        ping["id"], 7,
        "a rejected stream must not write lines after the batch: {ping}"
    );

    stream.write_all(b"[]\n").await.unwrap();
    let empty: Value = serde_json::from_str(&read_exact_line(&mut stream).await).unwrap();
    assert_eq!(
        empty,
        json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"empty batch"}})
    );

    let page: Vec<Value> = (0..100u32)
        .map(|i| {
            json!({"jsonrpc":"2.0","id":i,"method":"blockchain.scripthash.get_balance",
                   "params":[format!("{i:064x}")]})
        })
        .collect();
    assert!(serde_json::to_string(&page).unwrap().len() < max_line);
    let answered = electrum_tcp_batch(&mut stream, &page).await;
    let answered = answered.as_array().expect("array");
    assert_eq!(answered.len(), 100);
    for (i, v) in answered.iter().enumerate() {
        assert_eq!(v["id"], i, "{v}");
        assert!(v.get("result").is_some() != v.get("error").is_some(), "{v}");
    }

    let mut oversize: Vec<Value> = (0..MAX_BATCH_ITEMS)
        .map(|i| json!({"jsonrpc":"2.0","id":i,"method":"server.ping","params":[]}))
        .collect();
    let full = electrum_tcp_batch(&mut stream, &oversize).await;
    assert_eq!(full.as_array().map(Vec::len), Some(MAX_BATCH_ITEMS));
    oversize.push(json!({"jsonrpc":"2.0","id":"over","method":"server.ping","params":[]}));
    assert_eq!(
        electrum_tcp_batch(&mut stream, &oversize).await,
        json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}})
    );
    let ping = electrum_tcp_rpc(&mut stream, 8, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 8);

    let mixed = electrum_tcp_batch(
        &mut stream,
        &[
            json!({"jsonrpc":"2.0","method":"server.ping","params":[]}),
            json!({"jsonrpc":"2.0","id":null,"method":"server.ping","params":[]}),
            json!(1),
            json!("x"),
        ],
    )
    .await;
    let invalid = json!({"code":-32600,"message":"Invalid Request"});
    assert_eq!(
        mixed,
        json!([
            {"jsonrpc":"2.0","id":null,"result":null},
            {"jsonrpc":"2.0","id":null,"error":invalid},
            {"jsonrpc":"2.0","id":null,"error":invalid},
        ]),
        "a notification gets no slot; an explicit null id does"
    );

    let notes = [
        json!({"jsonrpc":"2.0","method":"server.ping","params":[]}),
        json!({"jsonrpc":"2.0","method":"blockchain.tweaks.subscribe","params":[0,1,false]}),
    ];
    let mut line = serde_json::to_string(&notes).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    let ping = electrum_tcp_rpc(&mut stream, 9, "server.ping", json!([])).await;
    assert_eq!(
        ping,
        json!({"jsonrpc":"2.0","id":9,"result":null}),
        "a batch of notifications writes nothing"
    );

    let noted = format!("{:064x}", 0xabc);
    let watched = format!("{:064x}", 0xdef);
    let subs = [
        json!({"jsonrpc":"2.0","method":"blockchain.scripthash.subscribe","params":[noted]}),
        json!({"jsonrpc":"2.0","id":10,"method":"blockchain.scripthash.subscribe","params":[watched]}),
    ];
    let reply = electrum_tcp_batch(&mut stream, &subs).await;
    assert_eq!(reply.as_array().map(Vec::len), Some(1), "{reply}");
    assert!(reply[0].get("result").is_some(), "{reply}");
    let unsub = "blockchain.scripthash.unsubscribe";
    let was = electrum_tcp_rpc(&mut stream, 11, unsub, json!([watched])).await;
    assert_eq!(was["result"], json!(true), "{was}");
    let was = electrum_tcp_rpc(&mut stream, 12, unsub, json!([noted])).await;
    assert_eq!(
        was["result"],
        json!(false),
        "a notification is skipped, so it subscribes nothing: {was}"
    );

    handle.shutdown().await;
}

/// A read-only batch still completes when the node-wide budget is 1.
/// Holding that permit stalls the batch; releasing it lets the batch finish.
#[tokio::test]
async fn read_only_batch_completes_when_the_store_budget_is_one() {
    let (_dir, q) = tmp_store();
    q.set_api_read_budget(1);
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.batch_window = 4;
    let handle = run_electrum(cfg, Arc::clone(&q), params, tip_tx, None)
        .await
        .expect("listen");
    let items: Vec<Value> = (0..3)
        .map(|id| {
            json!({"jsonrpc":"2.0","id":id,"method":"blockchain.scripthash.get_balance",
                   "params":[format!("{id:064x}")]})
        })
        .collect();
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        electrum_tcp_batch(&mut stream, &items),
    )
    .await
    .expect("budget 1 serializes the batch; it must not fail")
    .as_array()
    .expect("batch array")
    .clone();
    assert_eq!(reply.len(), 3, "{reply:?}");

    // Another surface holds the one permit.
    let hold = q
        .api_read_budget()
        .acquire(rbitcoin_query::ApiSurface::Rpc)
        .await;
    let mut stalled = TcpStream::connect(handle.local_addr).await.unwrap();
    let mut line = serde_json::to_string(&items).unwrap();
    line.push('\n');
    stalled.write_all(line.as_bytes()).await.unwrap();
    let early =
        tokio::time::timeout(Duration::from_millis(200), read_exact_line(&mut stalled)).await;
    assert!(early.is_err(), "the batch must wait for the held permit");
    drop(hold);
    let late = tokio::time::timeout(Duration::from_secs(5), read_exact_line(&mut stalled))
        .await
        .expect("batch finishes after the permit is released");
    let parsed: Value = serde_json::from_str(&late).unwrap();
    assert_eq!(parsed.as_array().expect("array").len(), 3, "{parsed}");
    handle.shutdown().await;
}

/// A subscription restatus waits for the store budget on the connection task.
/// The only blocking-pool thread stays free for other work during that wait.
#[test]
fn subscription_restatus_waits_without_a_pool_thread() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let (dir, q) = tmp_store();
        q.set_api_read_budget(1);
        let q = Arc::new(q);
        // Another surface holds the one permit.
        let hold = q
            .api_read_budget()
            .acquire(rbitcoin_query::ApiSurface::Rpc)
            .await;
        let (_read, write) = tokio::io::duplex(256);
        let mut writer = ConnWrite::new(write, Duration::from_secs(2));
        let subs = HashSet::new();
        let mut last = HashMap::new();
        let q2 = Arc::clone(&q);
        let notes = tokio::spawn(async move {
            emit_sh_notes(&mut writer, &q2, None, &subs, &mut last, None).await
        });
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !notes.is_finished(),
            "restatus ran while the store permit was held"
        );
        let probe = tokio::time::timeout(Duration::from_secs(2), tokio::task::spawn_blocking(|| 7))
            .await
            .expect("the budget wait must leave the blocking pool free")
            .expect("probe join");
        assert_eq!(probe, 7);
        assert!(
            !notes.is_finished(),
            "restatus took the pool thread to wait"
        );
        drop(hold);
        tokio::time::timeout(Duration::from_secs(2), notes)
            .await
            .expect("restatus finishes after the permit is released")
            .expect("join")
            .expect("restatus");
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[cfg(debug_assertions)]
fn get_balance(id: usize) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"blockchain.scripthash.get_balance",
           "params":[format!("{id:064x}")]})
}

#[cfg(debug_assertions)]
fn spawned(trace: &[BatchStep]) -> Vec<usize> {
    trace
        .iter()
        .filter_map(|s| match s {
            BatchStep::Spawn(i) => Some(*i),
            _ => None,
        })
        .collect()
}

#[cfg(debug_assertions)]
fn written(trace: &[BatchStep]) -> Vec<usize> {
    trace
        .iter()
        .filter_map(|s| match s {
            BatchStep::Write(i) => Some(*i),
            _ => None,
        })
        .collect()
}

#[cfg(debug_assertions)]
fn at(trace: &[BatchStep], step: BatchStep) -> usize {
    trace
        .iter()
        .position(|s| *s == step)
        .unwrap_or_else(|| panic!("{step:?} missing from {trace:?}"))
}

/// A connection over a 64 KiB duplex to a store holding one transaction
/// whose output script is `script` bytes, batched `window` reads at a time.
/// Returns the client, the store dir, the transaction's id hex, and the
/// tip sender, which keeps the connection open.
#[cfg(debug_assertions)]
fn big_tx_conn(
    script: usize,
    window: usize,
) -> (
    BufReader<tokio::io::DuplexStream>,
    rbitcoin_query::testutil::TempDir,
    String,
    broadcast::Sender<TipNotify>,
) {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (dir, q) = tmp_store();
    let mut hash = [0u8; 32];
    hash[0] = 0x46;
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: hash,
        hash,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[31] = 0xbb;
    let ta = TxApply {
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
            script_sig: vec![0],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x6a; script])],
    };
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    let params = ChainParams::regtest();
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.batch_window = window;
    let (tip_tx, tip_rx) = broadcast::channel(4);
    let (client, server) = tokio::io::duplex(1 << 16);
    tokio::spawn(handle_client(
        server,
        "127.0.0.1:9".parse().unwrap(),
        Arc::new(q),
        Arc::new(cfg),
        Arc::new(params),
        tip_rx,
        None,
        ElectrumStop::new(false),
    ));
    let mut shown = txid;
    shown.reverse();
    (
        BufReader::new(client),
        dir,
        rbitcoin_primitives::hex_encode(shown),
        tip_tx,
    )
}

/// `n` `transaction.get` items for `txid_hex` as one batch line.
fn tx_get_batch(txid_hex: &str, n: usize) -> String {
    let items: Vec<Value> = (0..n)
        .map(|id| json!({"jsonrpc":"2.0","id":id,"method":"blockchain.transaction.get","params":[txid_hex]}))
        .collect();
    let mut line = serde_json::to_string(&items).unwrap();
    line.push('\n');
    line
}

/// A batch whose client stops reading holds a bounded amount of finished
/// replies. Four `transaction.get` reads of a transaction whose hex is
/// larger than `BATCH_HELD_BYTES` run in a window of four while the client
/// reads nothing: one reply is held, the others run again at their slots,
/// and every slot still arrives, in order.
#[cfg(debug_assertions)]
#[tokio::test]
async fn stalled_batch_holds_bounded_reply_bytes() {
    let (mut client, dir, txid_hex, _tip_tx) = big_tx_conn(600_000, 4);
    let line = tx_get_batch(&txid_hex, 4);
    let _ = take_batch_held_peak();
    batch_trace_arm();
    client.get_mut().write_all(line.as_bytes()).await.unwrap();
    // Read nothing while the reads finish: the first slot's write stalls.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(10), client.read_line(&mut reply))
        .await
        .expect("the batch reply")
        .unwrap();
    let reply: Value = serde_json::from_str(&reply).unwrap();
    let ids: Vec<Value> = reply
        .as_array()
        .expect("one array")
        .iter()
        .map(|v| v["id"].clone())
        .collect();
    assert_eq!(ids, [json!(0), json!(1), json!(2), json!(3)]);
    for slot in reply.as_array().unwrap() {
        assert!(
            slot["result"]
                .as_str()
                .is_some_and(|hex| hex.len() > BATCH_HELD_BYTES),
            "each slot is the transaction"
        );
    }
    let one = reply[0]["result"].as_str().unwrap().len() + 2;
    let peak = take_batch_held_peak();
    assert_eq!(peak, one, "one reply held at a time");
    // The first reply to finish is held alone, so at most three run again.
    let trace = batch_trace_snapshot();
    let again = trace
        .iter()
        .filter(|s| matches!(s, BatchStep::Again(_)))
        .count();
    assert!((1..=3).contains(&again), "{trace:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Held reply bytes go down as slots are written: eight ~300 KB replies in a
/// window of three, read as they come, never hold past `BATCH_HELD_BYTES`,
/// so no read runs again.
#[cfg(debug_assertions)]
#[tokio::test]
async fn read_batch_releases_held_bytes_as_slots_are_written() {
    let (mut client, dir, txid_hex, _tip_tx) = big_tx_conn(150_000, 3);
    let line = tx_get_batch(&txid_hex, 8);
    batch_trace_arm();
    client.get_mut().write_all(line.as_bytes()).await.unwrap();
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(10), client.read_line(&mut reply))
        .await
        .expect("the batch reply")
        .unwrap();
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply.as_array().map(Vec::len), Some(8));
    let trace = batch_trace_snapshot();
    assert!(
        !trace.iter().any(|s| matches!(s, BatchStep::Again(_))),
        "three replies fit, so none ran again: {trace:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn batch_window_is_half_the_blocking_pool() {
    assert_eq!(batch_window(1), 1);
    assert_eq!(batch_window(MIN_BLOCKING_POOL), 2);
    assert_eq!(batch_window(12), 6);
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    assert_eq!(cfg.batch_window, 2, "the smallest pool the node builds");
}

/// Read-only batch items run up to the configured window at a time and land
/// in request order. A subscribe waits for every earlier read to be written,
/// runs alone, and later items see what it did. The connection task runs on
/// this thread (current-thread runtime), so the armed trace sees its steps.
#[cfg(debug_assertions)]
#[tokio::test]
async fn batch_reads_overlap_and_land_in_request_order() {
    for window in [1, 2, 4] {
        reads_overlap_in_window(window).await;
    }
}

#[cfg(debug_assertions)]
#[allow(clippy::cognitive_complexity)] // one batch, every scheduling rule
async fn reads_overlap_in_window(window: usize) {
    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.batch_window = window;
    let handle = run_electrum(cfg, Arc::new(q), params, tip_tx, None)
        .await
        .expect("listen");
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();

    let watched = format!("{:064x}", 0xabc);
    let mut items: Vec<Value> = (0..6).map(get_balance).collect();
    items.push(json!({"jsonrpc":"2.0","id":6,"method":"blockchain.scripthash.subscribe","params":[watched]}));
    items.extend((7..10).map(get_balance));
    items.push(json!({"jsonrpc":"2.0","id":10,"method":"blockchain.scripthash.unsubscribe","params":[watched]}));
    items.push(
        json!({"jsonrpc":"2.0","method":"blockchain.scripthash.get_balance","params":[watched]}),
    );
    items.push(json!(12));

    batch_trace_arm();
    let reply = electrum_tcp_batch(&mut stream, &items).await;
    let trace = batch_trace_snapshot();

    let ids: Vec<Value> = reply
        .as_array()
        .expect("one array line")
        .iter()
        .map(|v| v["id"].clone())
        .collect();
    let mut want: Vec<Value> = (0..=10).map(|i| json!(i)).collect();
    want.push(Value::Null);
    assert_eq!(ids, want, "{reply}");
    assert_eq!(
        reply[10]["result"],
        json!(true),
        "the subscribe ran before the unsubscribe: {reply}"
    );

    assert_eq!(written(&trace), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12]);
    assert_eq!(spawned(&trace), [0, 1, 2, 3, 4, 5, 7, 8, 9], "{trace:?}");
    let mut open = 0usize;
    let mut peak = 0usize;
    for step in &trace {
        match step {
            BatchStep::Spawn(_) => open += 1,
            BatchStep::Write(i) if spawned(&trace).contains(i) => open -= 1,
            _ => {}
        }
        peak = peak.max(open);
    }
    assert_eq!(peak, window, "{trace:?}");
    assert_eq!(
        at(&trace, BatchStep::Spawn(1)) < at(&trace, BatchStep::Write(0)),
        window > 1,
        "reads overlap only in a window above one: {trace:?}"
    );
    for barrier in [6, 10] {
        assert!(
            at(&trace, BatchStep::Write(barrier - 1)) < at(&trace, BatchStep::Serial(barrier)),
            "{barrier} waits for earlier reads: {trace:?}"
        );
    }
    assert!(
        at(&trace, BatchStep::Write(6)) < at(&trace, BatchStep::Spawn(7)),
        "reads after a subscribe start after it: {trace:?}"
    );

    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A client that stops reading stops the batch: the server writes slot i
/// before it starts read i + window.
#[cfg(debug_assertions)]
#[tokio::test]
async fn stalled_batch_reader_holds_reads_to_the_window() {
    for window in [1, 3] {
        stalled_reader_in_window(window).await;
    }
}

#[cfg(debug_assertions)]
async fn stalled_reader_in_window(window: usize) {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    struct OnceRead(Vec<u8>);
    impl AsyncRead for OnceRead {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if this.0.is_empty() {
                return Poll::Pending;
            }
            let n = this.0.len().min(buf.remaining());
            buf.put_slice(&this.0[..n]);
            this.0.drain(..n);
            Poll::Ready(Ok(()))
        }
    }
    /// Takes the first write, then never another.
    struct OneWrite {
        took: bool,
        stalled: Arc<AtomicBool>,
        wake: Arc<tokio::sync::Notify>,
    }
    impl AsyncWrite for OneWrite {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let this = self.get_mut();
            if this.took {
                this.stalled.store(true, Ordering::SeqCst);
                this.wake.notify_waiters();
                return Poll::Pending;
            }
            this.took = true;
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    struct Duplex(OnceRead, OneWrite);
    impl AsyncRead for Duplex {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
        }
    }
    impl AsyncWrite for Duplex {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.get_mut().1).poll_write(cx, buf)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().1).poll_flush(cx)
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().1).poll_shutdown(cx)
        }
    }

    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.batch_window = window;
    let items: Vec<Value> = (0..20).map(get_balance).collect();
    let mut line = serde_json::to_vec(&items).unwrap();
    line.push(b'\n');
    let stalled = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(tokio::sync::Notify::new());
    let (_tip_tx, tip_rx) = broadcast::channel(1);
    batch_trace_arm();
    let task = tokio::spawn(handle_client(
        Duplex(
            OnceRead(line),
            OneWrite {
                took: false,
                stalled: Arc::clone(&stalled),
                wake: Arc::clone(&wake),
            },
        ),
        "127.0.0.1:9".parse().unwrap(),
        Arc::new(q),
        Arc::new(cfg),
        Arc::new(params),
        tip_rx,
        None,
        ElectrumStop::new(false),
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = wake.notified();
        if stalled.load(Ordering::SeqCst) {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "the second slot was never written");
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("the second slot was never written");
        }
    }
    let trace = batch_trace_snapshot();
    task.abort();
    assert_eq!(written(&trace), [0, 1], "{trace:?}");
    assert_eq!(
        spawned(&trace),
        (0..=window).collect::<Vec<_>>(),
        "slot 0 is written before read {window} starts, and slot 1 blocks the rest: {trace:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A batch reply goes to the socket one slot per write, so a client that
/// reads slowly holds the server to about one reply, not the whole array.
#[tokio::test]
async fn batch_reply_is_written_one_slot_at_a_time() {
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    struct OnceRead(Vec<u8>);
    impl AsyncRead for OnceRead {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if this.0.is_empty() {
                return Poll::Pending;
            }
            let n = this.0.len().min(buf.remaining());
            buf.put_slice(&this.0[..n]);
            this.0.drain(..n);
            Poll::Ready(Ok(()))
        }
    }
    #[derive(Default)]
    struct Seen {
        bytes: Vec<u8>,
        largest_write: usize,
    }
    struct Recorder {
        seen: Arc<Mutex<Seen>>,
        wake: Arc<tokio::sync::Notify>,
    }
    impl AsyncWrite for Recorder {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let this = self.get_mut();
            let mut seen = this.seen.lock().unwrap();
            seen.largest_write = seen.largest_write.max(buf.len());
            seen.bytes.extend_from_slice(buf);
            drop(seen);
            this.wake.notify_waiters();
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    struct Duplex(OnceRead, Recorder);
    impl AsyncRead for Duplex {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
        }
    }
    impl AsyncWrite for Duplex {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.get_mut().1).poll_write(cx, buf)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().1).poll_flush(cx)
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().1).poll_shutdown(cx)
        }
    }

    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.banner = "b".repeat(64 * 1024);
    let slots = 40;
    let batch: Vec<Value> = (0..slots)
        .map(|i| json!({"jsonrpc":"2.0","id":i,"method":"server.banner","params":[]}))
        .collect();
    let mut line = serde_json::to_vec(&batch).unwrap();
    line.push(b'\n');
    let seen = Arc::new(Mutex::new(Seen::default()));
    let wake = Arc::new(tokio::sync::Notify::new());
    let (_tip_tx, tip_rx) = broadcast::channel(1);
    let task = tokio::spawn(handle_client(
        Duplex(
            OnceRead(line),
            Recorder {
                seen: Arc::clone(&seen),
                wake: Arc::clone(&wake),
            },
        ),
        "127.0.0.1:9".parse().unwrap(),
        Arc::new(q),
        Arc::new(cfg),
        Arc::new(params),
        tip_rx,
        None,
        ElectrumStop::new(false),
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notified = wake.notified();
        if seen.lock().unwrap().bytes.ends_with(b"]\n") {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "batch reply never finished");
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("batch reply never finished");
        }
    }
    task.abort();
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen.bytes.iter().filter(|b| **b == b'\n').count(),
        1,
        "still one line"
    );
    let reply: Value = serde_json::from_slice(&seen.bytes).unwrap();
    let reply = reply.as_array().unwrap();
    assert_eq!(reply.len(), slots);
    assert!(reply.iter().enumerate().all(|(i, v)| v["id"] == i));
    assert!(
        seen.largest_write < 2 * 64 * 1024,
        "largest write {} bytes for a {} byte reply",
        seen.largest_write,
        seen.bytes.len()
    );
}

#[allow(clippy::cognitive_complexity)] // one TCP client, static methods + no-hub fees
#[tokio::test]
async fn accept_client_ping_and_shutdown() {
    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let q = std::sync::Arc::new(q);
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let banner = cfg.banner.clone();
    let handle = run_electrum(cfg, q, params, tip_tx, None)
        .await
        .expect("listen");

    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let v = electrum_tcp_rpc(&mut stream, 1, "server.ping", json!([])).await;
    assert_eq!(v["id"], 1);
    assert!(v.get("result").is_some());
    assert!(
        v.get("chain_tip").is_none(),
        "ping must not grow chain_tip: {v}"
    );

    stream.write_all(b"\n").await.unwrap();
    stream
        .write_all(b"{\"id\":2,\"method\":\"server.ping\",}\n")
        .await
        .unwrap();
    let bad: Value = serde_json::from_str(&read_exact_line(&mut stream).await).unwrap();
    assert_eq!(
        bad,
        json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}})
    );
    let pong = electrum_tcp_rpc(&mut stream, 2, "server.ping", json!([])).await;
    assert_eq!(pong, json!({"jsonrpc":"2.0","id":2,"result":null}));
    let v = electrum_tcp_rpc(&mut stream, 2, "server.version", json!([])).await;
    assert_eq!(v["id"], 2);
    let ver = v["result"].as_array().expect("version array");
    assert_eq!(ver.len(), 2);
    let cake_server = ver[0].as_str().expect("server.version[0] string");
    assert!(
        cake_server.to_ascii_lowercase().contains("rbitcoin"),
        "version[0] must still identify rbitcoin, got {cake_server:?}"
    );
    assert!(
        cake_server.contains(env!("CARGO_PKG_VERSION")),
        "version[0] must track workspace.package.version, got {cake_server:?}"
    );
    assert_wallets_read(cake_server);
    assert_eq!(ver[1], PROTOCOL_MAX);

    let features = electrum_tcp_rpc(&mut stream, 3, "server.features", json!([])).await;
    let features = &features["result"];
    assert_eq!(features["protocol_min"], PROTOCOL_MIN);
    assert_eq!(features["protocol_max"], PROTOCOL_MAX);
    assert_eq!(features["server_version"], ver[0]);
    assert_eq!(features["silent_payments"], json!([0]));
    assert_eq!(features["tweaks"], json!(true));
    assert_eq!(features["chain_tip"], json!(true));
    assert_eq!(features["asof"], json!(true));
    assert_eq!(features["asof_protocol"], PROTOCOL_ASOF);
    assert_eq!(features["hosts"], json!({}));

    let probe = electrum_tcp_rpc(
        &mut stream,
        4,
        "blockchain.tweaks.subscribe",
        json!([0, 1, false]),
    )
    .await;
    assert_eq!(probe["result"], json!({"0": {}}));
    let done: Value = serde_json::from_str(&read_exact_line(&mut stream).await).unwrap();
    assert_eq!(done["method"], "blockchain.tweaks.subscribe");
    assert_eq!(done["params"][0]["message"], "done");

    let banner_v = electrum_tcp_rpc(&mut stream, 5, "server.banner", json!([])).await;
    assert_eq!(banner_v["result"].as_str().unwrap(), banner);

    let don = electrum_tcp_rpc(&mut stream, 6, "server.donation_address", json!([])).await;
    assert!(don["result"].as_str().is_some());

    let peers = electrum_tcp_rpc(&mut stream, 7, "server.peers.subscribe", json!([])).await;
    assert_eq!(peers["result"], json!([]));

    let fee = electrum_tcp_rpc(&mut stream, 8, "blockchain.relayfee", json!([])).await;
    assert!(fee["result"].as_f64().is_some());

    let est = electrum_tcp_rpc(&mut stream, 9, "blockchain.estimatefee", json!([6])).await;
    assert_eq!(est["result"].as_f64(), Some(-1.0));

    let hist = electrum_tcp_rpc(&mut stream, 10, "mempool.get_fee_histogram", json!([])).await;
    assert_eq!(hist["result"], json!([]));

    let unk = electrum_tcp_rpc(&mut stream, 11, "no.such.method", json!([])).await;
    assert!(
        unk["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("unknown method")
            || unk["error"]
                .as_str()
                .unwrap_or("")
                .contains("unknown method"),
        "{unk}"
    );

    let bad = electrum_tcp_rpc(
        &mut stream,
        12,
        "blockchain.transaction.broadcast",
        json!(["zz"]),
    )
    .await;
    assert!(bad.get("error").is_some(), "{bad}");
    let bad_hex = electrum_tcp_rpc(
        &mut stream,
        13,
        "blockchain.transaction.broadcast",
        json!(["01000000000000000000"]),
    )
    .await;
    assert!(bad_hex.get("error").is_some(), "{bad_hex}");

    // The port is free once shutdown returns, so a restart can bind it.
    let addr = handle.local_addr;
    handle.shutdown().await;
    assert!(
        std::net::TcpListener::bind(addr).is_ok(),
        "electrum listener open after shutdown"
    );
}

#[tokio::test]
async fn electrum_fee_reports_follow_configured_and_enforced_floor() {
    let (dir, q) = tmp_store();
    let q = std::sync::Arc::new(q);
    let mp =
        MempoolHub::open_with_weight(dir.join("mempool"), std::sync::Arc::clone(&q), 0).unwrap();
    mp.set_min_relay_sat_kvb(2_500);
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, q, params, tip_tx, Some(mp))
        .await
        .expect("listen");
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let info = electrum_tcp_rpc(&mut stream, 1, "mempool.get_info", json!([])).await;
    let relay = electrum_tcp_rpc(&mut stream, 2, "blockchain.relayfee", json!([])).await;
    let sats = |v: &Value| (v.as_f64().unwrap() * 100_000_000.0).round() as u64;
    assert_eq!(sats(&info["result"]["minrelaytxfee"]), 2_500, "{info}");
    assert_eq!(sats(&info["result"]["mempoolminfee"]), 2_600, "{info}");
    assert_eq!(sats(&info["result"]["incrementalrelayfee"]), 100, "{info}");
    assert_eq!(sats(&relay["result"]), 2_600, "{relay}");
    handle.shutdown().await;
}

/// On a 1-worker runtime, ping must complete while another socket is inside
/// a real blocking store query (`blockchain.block.headers`).
#[tokio::test(flavor = "current_thread")]
async fn ping_overlaps_blocking_headers_on_one_worker() {
    use rbitcoin_consensus::Milestone;
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;
    use std::sync::atomic::AtomicU64;

    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    accept_and_connect_block(&q, &params, Height::GENESIS, &genesis, Milestone::NONE).unwrap();
    // Enough headers that a serial walk stays in-flight after ping is scheduled.
    let _ = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        80,
        0,
    );
    let q = Arc::new(q);
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, q, params, tip_tx, None)
        .await
        .expect("listen");
    let addr = handle.local_addr;

    let mut a = TcpStream::connect(addr).await.unwrap();
    let mut b = TcpStream::connect(addr).await.unwrap();
    let a_started = Arc::new(AtomicBool::new(false));
    let a_done_us = Arc::new(AtomicU64::new(0));
    let b_done_us = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();

    let a_started_c = Arc::clone(&a_started);
    let a_done_c = Arc::clone(&a_done_us);
    let ha = tokio::spawn(async move {
        let req = json!({
            "jsonrpc":"2.0","id":10,
            "method":"blockchain.block.headers","params":[0, 2016]
        });
        let mut line = serde_json::to_string(&req).unwrap();
        line.push('\n');
        a.write_all(line.as_bytes()).await.unwrap();
        a_started_c.store(true, Ordering::SeqCst);
        let mut reader = BufReader::new(a);
        let mut resp = String::new();
        reader.read_line(&mut resp).await.unwrap();
        a_done_c.store(t0.elapsed().as_micros() as u64, Ordering::SeqCst);
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["id"], 10);
        assert!(v["result"]["count"].as_u64().unwrap() > 50);
    });

    let a_started_c = Arc::clone(&a_started);
    let b_done_c = Arc::clone(&b_done_us);
    let hb = tokio::spawn(async move {
        while !a_started_c.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let req = json!({"jsonrpc":"2.0","id":11,"method":"server.ping","params":[]});
        let mut line = serde_json::to_string(&req).unwrap();
        line.push('\n');
        b.write_all(line.as_bytes()).await.unwrap();
        let mut reader = BufReader::new(b);
        let mut resp = String::new();
        reader.read_line(&mut resp).await.unwrap();
        b_done_c.store(t0.elapsed().as_micros() as u64, Ordering::SeqCst);
        let v: Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["id"], 11);
        assert!(v.get("result").is_some());
    });

    ha.await.expect("headers task");
    hb.await.expect("ping task");
    let a_done = a_done_us.load(Ordering::SeqCst);
    let b_done = b_done_us.load(Ordering::SeqCst);
    assert!(
        b_done < a_done,
        "ping finished at {b_done}µs, headers at {a_done}µs (expected overlap)"
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn api_log_records_electrum_method() {
    let (dir, q) = tmp_store();
    let log_path = dir.join("api.jsonl");
    rbitcoin_log::init_api_log(&log_path).unwrap();
    let params = ChainParams::regtest();
    let q = std::sync::Arc::new(q);
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, q, params, tip_tx, None)
        .await
        .expect("listen");

    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let req = json!({"jsonrpc":"2.0","id":1,"method":"server.ping","params":[]});
    let mut line = serde_json::to_string(&req).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut resp = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .expect("timeout")
    .unwrap();
    handle.shutdown().await;
    rbitcoin_log::close_api_log();
    let body = std::fs::read_to_string(&log_path).unwrap();
    assert!(
        body.contains("\"method\":\"server.ping\""),
        "api log missing ping: {body}"
    );
    assert!(body.contains("\"surface\":\"electrum\""));
}

/// `get_merkle` pinned by `asof:` at the tip serves the tip's proof. A
/// height above the pin is not on the pinned chain. On the same connection,
/// `subscribe` after a windowed `get_history` reports full-history status.
#[tokio::test]
async fn asof_get_merkle_serves_heights_through_the_pin() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = tmp_store();
    let mut prev = Fk::NULL;
    let mut parent_hash: Option<[u8; 32]> = None;
    for h in 0..4u32 {
        let version = 1;
        let timestamp = h + 1;
        let bits = 0x207fffff;
        let nonce = h;
        let mut merkle = [0u8; 32];
        merkle[0..4].copy_from_slice(&h.to_le_bytes());
        merkle[5] = 0xee;
        let hash = match parent_hash {
            None => merkle,
            Some(ph) => {
                rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
            }
        };
        let header = HeaderRecord {
            prev_fk: prev,
            version,
            timestamp,
            bits,
            nonce,
            merkle_root: merkle,
            hash,
            size: 0,
            weight: 0,
        };
        let mut txid = [0u8; 32];
        txid[0..4].copy_from_slice(&h.to_le_bytes());
        txid[31] = 0xcb;
        let ta = TxApply {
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
                script_sig: vec![h as u8],
                witness: vec![],
            }],
            outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
        };
        parent_hash = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }

    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let tip_hash = parent_hash.unwrap();
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&3u32.to_le_bytes());
    txid[31] = 0xcb;
    let asof = format!("asof:{}", hash_hex_rev(&tip_hash));
    let at_tip = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.get_merkle",
        json!([txid_hex(&txid), 3, &asof]),
    )
    .await
    .expect("merkle at the pinned height");
    assert_eq!(at_tip["block_height"], 3);
    assert_eq!(at_tip["pos"], 0);
    let above = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.get_merkle",
        json!([txid_hex(&txid), 4, &asof]),
    )
    .await
    .unwrap_err();
    assert!(above.contains("asof not on chain"), "{above}");

    // The full `get_history` fills the connection's `sh_join` slot. The
    // windowed one and `subscribe` both read that slot; the status still
    // covers every row.
    let sh = electrum_scripthash_hex(&[0x51]);
    let all = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([&sh]),
    )
    .await
    .unwrap();
    assert_eq!(all.as_array().unwrap().len(), 4, "{all}");
    let windowed = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_history",
        json!([&sh, 1, 3]),
    )
    .await
    .unwrap();
    assert_eq!(windowed.as_array().unwrap().len(), 2, "{windowed}");
    let status = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([&sh]))
        .await
        .unwrap();
    let mut sh_bytes = rbitcoin_primitives::hex_decode(&sh).unwrap();
    sh_bytes.reverse();
    let full = q.scripthash_history(&sh_bytes.try_into().unwrap()).unwrap();
    assert_eq!(full.len(), 4);
    assert_eq!(status, json!(scripthash_status(&full)));

    handle.shutdown().await;
    let _ = prev;
}

/// One block paying `0x51`, a pool, and a connection over a pipe that has
/// subscribed to that script and read its confirmed status. The tests pause
/// the clock, so a tick fires only when one advances it.
struct PoolPad {
    dir: rbitcoin_query::testutil::TempDir,
    q: Arc<Query>,
    mp: Arc<MempoolHub>,
    tip_tx: broadcast::Sender<TipNotify>,
    client: BufReader<tokio::io::DuplexStream>,
    sh: String,
}

impl PoolPad {
    async fn read(&mut self) -> Value {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(5), self.client.read_line(&mut line))
            .await
            .expect("a line from the server")
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn call(&mut self, id: u32, method: &str, params: Value) -> Value {
        let req = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        let mut line = serde_json::to_string(&req).unwrap();
        line.push('\n');
        self.client
            .get_mut()
            .write_all(line.as_bytes())
            .await
            .unwrap();
        self.read().await
    }
}

/// A one-block store and a pool, served on a connection with no subscription.
async fn pool_pad() -> PoolPad {
    pool_pad_with_idle(None).await
}

/// [`pool_pad`] with an optional idle read timeout.
async fn pool_pad_with_idle(idle: Option<Duration>) -> PoolPad {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (dir, q) = tmp_store();
    let mut hash = [0u8; 32];
    hash[0] = 0x44;
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: hash,
        hash,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[31] = 0xce;
    let ta = TxApply {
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
            script_sig: vec![0],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x51])],
    };
    q.connect_block(Height(0), &header, &[ta]).unwrap();
    let params = ChainParams::regtest();
    let q = Arc::new(q);
    let mp = MempoolHub::open(dir.join("mempool"), Arc::clone(&q)).unwrap();
    let (tip_tx, tip_rx) = broadcast::channel(4);
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    if let Some(idle) = idle {
        cfg.limits.idle_timeout = idle;
    }
    let (client, server) = tokio::io::duplex(1 << 16);
    tokio::spawn(handle_client(
        server,
        "127.0.0.1:9".parse().unwrap(),
        Arc::clone(&q),
        Arc::new(cfg),
        Arc::new(params),
        tip_rx,
        Some(Arc::clone(&mp)),
        ElectrumStop::new(false),
    ));
    PoolPad {
        dir,
        q,
        mp,
        tip_tx,
        client: BufReader::new(client),
        sh: electrum_scripthash_hex(&[0x51]),
    }
}

/// [`pool_pad`] with the block's output script subscribed.
async fn held_pool_pad() -> PoolPad {
    let mut pad = pool_pad().await;
    let sh = pad.sh.clone();
    let first = pad
        .call(1, "blockchain.scripthash.subscribe", json!([sh]))
        .await;
    assert!(!first["result"].as_str().unwrap().is_empty(), "{first}");
    pad
}

/// A silent client that holds one scripthash subscription is closed at the
/// idle timeout. The scripthash tick ends every select pass while the
/// subscription exists; a fresh timeout per pass would restart the window
/// forever.
#[tokio::test]
async fn silent_subscribed_client_is_closed_at_the_idle_timeout() {
    let mut pad = pool_pad_with_idle(Some(Duration::from_millis(200))).await;
    let sh = pad.sh.clone();
    let first = pad
        .call(1, "blockchain.scripthash.subscribe", json!([sh]))
        .await;
    assert!(first["result"].is_string(), "{first}");
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(3), pad.client.read_line(&mut line))
        .await
        .expect("a subscribed idle session must close within the idle timeout")
        .unwrap();
    assert_eq!(n, 0, "unexpected line: {line}");
}

/// A tip event half-way through the idle window does not restart it.
#[tokio::test(start_paused = true)]
async fn tip_event_keeps_the_idle_read_deadline() {
    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let peer = "127.0.0.1:1".parse().unwrap();
    let mut cfg = ElectrumConfig::for_params(peer, &params);
    cfg.limits.idle_timeout = Duration::from_millis(100);
    let (_client, server) = tokio::io::duplex(64);
    let (tip_tx, tip_rx) = broadcast::channel(1);
    let session = handle_client(
        server,
        peer,
        Arc::new(q),
        Arc::new(cfg),
        Arc::new(params),
        tip_rx,
        None,
        ElectrumStop::new(false),
    );
    let (result, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_millis(125), session),
        async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            tip_tx
                .send(TipNotify {
                    height: 0,
                    header_hex: "00".repeat(80),
                    reorg_from_height: None,
                })
                .unwrap();
        },
    );
    assert_eq!(
        result
            .expect("the session outlived its idle deadline")
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::TimedOut,
    );
}

/// Replace block 0 with one paying `0x00`, so the scripthash watermark ends
/// where it started and only a read held back for the pool can notice.
fn replace_block(q: &Query) {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    q.disconnect_tip().unwrap();
    let mut hash = [0u8; 32];
    hash[0] = 0x45;
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: hash,
        hash,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[0] = 0x98;
    txid[31] = 0xcf;
    let ta = TxApply {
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
            script_sig: vec![1],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x00])],
    };
    q.connect_block(Height(0), &header, &[ta]).unwrap();
}

/// The server polls ticks and events before the next request, so a ping
/// answered with nothing ahead of it means those reads pushed nothing. Once
/// the pool is released, the next tick pushes the dropped script's null.
async fn ping_then_null_push(pad: &mut PoolPad, hold: rbitcoin_net::tx_relay::TemplateHold<'_>) {
    assert_eq!(pad.mp.pool_settle_gen() % 2, 1, "the hold is out");
    let ping = pad.call(9, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 9, "pushed while the pool was held: {ping}");
    drop(hold);
    assert_eq!(pad.mp.pool_settle_gen() % 2, 0, "the hold is back");
    tokio::time::advance(Duration::from_millis(60)).await;
    let push = pad.read().await;
    assert_eq!(push["method"], "blockchain.scripthash.subscribe", "{push}");
    assert_eq!(push["params"][0], json!(pad.sh), "{push}");
    assert_eq!(push["params"][1], Value::Null, "{push}");
}

fn coin_read_calls(sh: &Value) -> [(&'static str, Value); 3] {
    let mut txid = [0u8; 32];
    txid[31] = 0xce;
    let op = json!([rbitcoin_primitives::display_hash_hex(txid), 0]);
    [
        ("blockchain.scripthash.listunspent", json!([sh])),
        ("blockchain.scripthash.get_balance", json!([sh])),
        ("blockchain.outpoint.get_status", op),
    ]
}

/// Every block connect holds the pool for a moment. A coin read that arrives
/// then waits for the hold to end and answers, instead of failing about once
/// per block (#2139).
#[tokio::test]
async fn coin_reads_wait_out_a_short_connect_hold() {
    let mut pad = pool_pad().await;
    let calls = coin_read_calls(&json!(pad.sh.clone()));
    for (i, (method, params)) in calls.iter().enumerate() {
        let mp = Arc::clone(&pad.mp);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let hold = mp.template_hold();
            held_tx.send(()).unwrap();
            // Until the read parks in its wait. A read that does not wait
            // answers while the pool is held.
            let t0 = std::time::Instant::now();
            while mp.settle_waiters() == 0 && t0.elapsed() < std::time::Duration::from_secs(5) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            drop(hold);
        });
        held_rx.recv().unwrap();
        let r = pad.call(i as u32, method, params.clone()).await;
        holder.join().unwrap();
        assert!(r["error"].is_null(), "{method} across a hold: {r}");
    }
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A coin read with a trailing `asof:` answers from the block it names and
/// never meets the pool, so a connect hold does not make it wait.
#[tokio::test]
async fn coin_reads_at_a_named_block_do_not_wait_out_a_hold() {
    let mut pad = pool_pad().await;
    pad.mp.set_settle_wait_max(Duration::from_secs(3));
    let mut tip = [0u8; 32];
    tip[0] = 0x44;
    let asof = format!("asof:{}", rbitcoin_primitives::display_hash_hex(tip));
    let sh = pad.sh.clone();
    let mp = Arc::clone(&pad.mp);
    for (i, method) in [
        "blockchain.scripthash.listunspent",
        "blockchain.scripthash.get_balance",
    ]
    .into_iter()
    .enumerate()
    {
        let hold = mp.template_hold();
        let t0 = std::time::Instant::now();
        let r = pad.call(i as u32, method, json!([sh, asof])).await;
        let took = t0.elapsed();
        drop(hold);
        assert!(r["error"].is_null(), "{method} asof across a hold: {r}");
        assert!(
            took < Duration::from_millis(1500),
            "{method} asof waited out the hold: {took:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// While a disconnect or reorg holds the pool (`template_hold`, the full
/// hold), a coin whose spend is re-entering it would read unspent. A hold
/// that outlasts the wait bound (zero here) refuses listunspent, balance and
/// outpoint status until the pool settles, then they answer. A block connect
/// holds reads only from its tip move to its strip
/// (`no_false_unspent_between_the_tip_move_and_the_strip`,
/// `coin_reads_refuse_until_a_disconnect_reaccepts` in the Esplora suite run
/// the real connect and disconnect).
#[tokio::test]
async fn coin_reads_refuse_while_the_pool_is_held() {
    let mut pad = pool_pad().await;
    let calls = coin_read_calls(&json!(pad.sh.clone()));
    let mp = Arc::clone(&pad.mp);
    mp.set_settle_wait_max(std::time::Duration::ZERO);
    let hold = mp.template_hold();
    for (i, (method, params)) in calls.iter().enumerate() {
        let r = pad.call(i as u32, method, params.clone()).await;
        assert_eq!(
            r["error"]["message"], "chain view moved",
            "{method} while held: {r}"
        );
    }
    drop(hold);
    let unspent = pad.call(10, calls[0].0, calls[0].1.clone()).await;
    assert_eq!(unspent["result"][0]["value"], 1, "{unspent}");
    let bal = pad.call(11, calls[1].0, calls[1].1.clone()).await;
    assert_eq!(bal["result"]["confirmed"], 1, "{bal}");
    let status = pad.call(12, calls[2].0, calls[2].1.clone()).await;
    assert_eq!(status["result"], json!({"funder_height": 0}), "{status}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A block that connects while a balance read runs moves the settle
/// generation, so that read is refused. The read samples again, pins the
/// tip the connect left, and answers (#2160).
#[cfg(debug_assertions)]
#[tokio::test]
async fn balance_read_across_a_connect_answers_at_the_new_tip() {
    let mut pad = pool_pad().await;
    let mp = Arc::clone(&pad.mp);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::BalanceConfirmed, move |q| {
        let hold = mp.template_hold();
        pad_block(q, 1, 0, &[pad_coinbase(1, 0)]);
        drop(hold);
        Ok(())
    });
    let sh = pad.sh.clone();
    let bal = pad
        .call(1, "blockchain.scripthash.get_balance", json!([sh]))
        .await;
    assert_eq!(bal["result"]["confirmed"], 2, "{bal}");
    assert_eq!(bal["chain_tip_height"], 1, "{bal}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A reorg during a balance read kills its view and moves the settle
/// generation. The read pins again only on a new sample: one more read, not
/// first a re-read the stale sample refuses. A read with no tip move reads
/// once (#2160).
#[cfg(debug_assertions)]
#[tokio::test]
async fn balance_read_across_a_reorg_pins_again_on_a_new_sample() {
    let mut pad = pool_pad().await;
    pad_block(&pad.q, 1, 0, &[pad_coinbase(1, 0)]);
    let (_, original) = pad.q.header_at_height(Height(1)).unwrap().unwrap();
    let mp = Arc::clone(&pad.mp);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::BalanceConfirmed, move |q| {
        let hold = mp.template_hold();
        let replaced = replace_block_1(q);
        drop(hold);
        replaced
    });
    let reads = Arc::new(std::sync::atomic::AtomicU32::new(0));
    for _ in 0..2 {
        let reads = Arc::clone(&reads);
        set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::BalanceConfirmed, move |_| {
            reads.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
    }
    let sh = pad.sh.clone();
    for (id, reads_after) in [(1, 1), (2, 2)] {
        let bal = pad
            .call(id, "blockchain.scripthash.get_balance", json!([sh]))
            .await;
        assert_eq!(bal["result"]["confirmed"], 2, "{bal}");
        let (_, replaced) = pad.q.header_at_height(Height(1)).unwrap().unwrap();
        assert_ne!(replaced.hash, original.hash, "block 1 was not replaced");
        assert_eq!(
            bal["chain_tip"],
            rbitcoin_primitives::display_hash_hex(replaced.hash),
            "{bal}"
        );
        assert_eq!(
            reads.load(Ordering::SeqCst),
            reads_after,
            "balance reads after the reorg"
        );
    }
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A balance read that fails for another reason is not read again, even
/// when a block connected during it moved the settle generation. Only a
/// settle refusal earns the one retry (#2160).
#[cfg(debug_assertions)]
#[tokio::test]
async fn balance_read_error_across_a_connect_is_not_retried() {
    let mut pad = pool_pad().await;
    let mp = Arc::clone(&pad.mp);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::BalanceConfirmed, move |q| {
        let hold = mp.template_hold();
        pad_block(q, 1, 0, &[pad_coinbase(1, 0)]);
        drop(hold);
        Err("balance read failed".into())
    });
    let sh = pad.sh.clone();
    let bal = pad
        .call(1, "blockchain.scripthash.get_balance", json!([sh]))
        .await;
    assert_eq!(bal["error"]["message"], "balance read failed", "{bal}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// Electrum reads count against Electrum's ceiling of the store-read
/// budget. With a budget of two and the other surfaces on, Electrum may hold
/// one permit: with it held, a read waits although the budget has room, so
/// Electrum clients alone never hold every permit; it answers once the
/// permit is free.
#[tokio::test]
async fn electrum_reads_wait_at_their_ceiling_of_the_store_budget() {
    use rbitcoin_query::ApiSurface::Electrum;

    let mut pad = pool_pad().await;
    pad.q.set_api_read_budget(2);
    let budget = pad.q.api_read_budget();
    assert_eq!(budget.ceil(Electrum), 1, "one short of a budget of two");
    let held = budget.acquire(Electrum).await;
    let req = json!({"jsonrpc":"2.0","id":1,"method":"blockchain.scripthash.get_balance",
        "params":[pad.sh.clone()]});
    let mut line = serde_json::to_string(&req).unwrap();
    line.push('\n');
    pad.client
        .get_mut()
        .write_all(line.as_bytes())
        .await
        .unwrap();
    let mut early = String::new();
    let waited =
        tokio::time::timeout(Duration::from_millis(300), pad.client.read_line(&mut early)).await;
    assert!(waited.is_err(), "answered at the ceiling: {early}");
    assert_eq!(budget.available(), 1, "the budget has room");
    assert_eq!(budget.waiting(Electrum), 1);
    drop(held);
    let bal = pad.read().await;
    assert_eq!(bal["result"]["confirmed"], 1, "{bal}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A reorg holds the template mark until its disconnected txs are back in
/// the pool. A tick that sees the watermark walk back in that hold pushes
/// nothing.
#[tokio::test(start_paused = true)]
async fn tick_waits_for_the_pool_after_a_reorg() {
    let mut pad = held_pool_pad().await;
    let mp = Arc::clone(&pad.mp);
    let hold = mp.template_hold();
    pad.q.disconnect_tip().unwrap();
    tokio::time::advance(Duration::from_millis(60)).await;
    ping_then_null_push(&mut pad, hold).await;
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A tip event of an earlier reorg can be read while a later one holds the
/// pool. That restatus waits too, and the next tick reads it again.
#[tokio::test(start_paused = true)]
async fn tip_restatus_waits_for_a_held_pool() {
    let mut pad = held_pool_pad().await;
    let mp = Arc::clone(&pad.mp);
    let hold = mp.template_hold();
    replace_block(&pad.q);
    pad.tip_tx
        .send(TipNotify {
            height: 0,
            header_hex: "aa".repeat(80),
            reorg_from_height: Some(0),
        })
        .unwrap();
    ping_then_null_push(&mut pad, hold).await;
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A request split across two reads survives scripthash ticks that win the
/// session's wait between them, and gets its reply.
#[tokio::test(start_paused = true)]
async fn request_split_across_ticks_is_answered() {
    let mut pad = held_pool_pad().await;
    let line = "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"server.ping\",\"params\":[]}\n";
    let (head, tail) = line.split_at(line.len() / 2);
    pad.client
        .get_mut()
        .write_all(head.as_bytes())
        .await
        .unwrap();
    for _ in 0..3 {
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(60)).await;
    }
    pad.client
        .get_mut()
        .write_all(tail.as_bytes())
        .await
        .unwrap();
    let reply = pad.read().await;
    assert_eq!(reply["id"], 7, "{reply}");
    assert_eq!(reply["result"], Value::Null, "{reply}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A pool admit announced while a reorg holds the pool restatuses on the
/// next tick.
#[tokio::test(start_paused = true)]
async fn announce_restatus_waits_for_a_held_pool() {
    use bitcoin::hashes::Hash;

    let mut pad = held_pool_pad().await;
    let mp = Arc::clone(&pad.mp);
    let hold = mp.template_hold();
    replace_block(&pad.q);
    let mut sh = rbitcoin_primitives::hex_decode(&pad.sh).unwrap();
    sh.reverse();
    pad.mp
        .announce
        .send(rbitcoin_net::tx_relay::MempoolAnnounce {
            txid: bitcoin::Txid::from_byte_array([0x45; 32]),
            replaced: vec![],
            replaced_scripthashes: vec![],
            scripthashes: vec![sh.try_into().unwrap()],
            outpoints: Default::default(),
        })
        .unwrap();
    ping_then_null_push(&mut pad, hold).await;
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A lagged mempool announce channel while a reorg holds the pool defers the
/// scripthash rescan to the next tick once the hold releases.
#[tokio::test(start_paused = true)]
async fn lagged_announce_restatus_waits_for_a_held_pool() {
    use bitcoin::hashes::Hash;

    let mut pad = held_pool_pad().await;
    let mp = Arc::clone(&pad.mp);
    let hold = mp.template_hold();
    replace_block(&pad.q);
    for i in 0u32..260 {
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&i.to_le_bytes());
        pad.mp
            .announce
            .send(rbitcoin_net::tx_relay::MempoolAnnounce {
                txid: bitcoin::Txid::from_byte_array(txid),
                replaced: vec![],
                replaced_scripthashes: vec![],
                scripthashes: vec![],
                outpoints: Default::default(),
            })
            .unwrap();
    }
    ping_then_null_push(&mut pad, hold).await;
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// Resubscribing before reconciling on lag keeps a single concurrent announce
/// from overwriting the oldest retained slot and trapping the session in
/// repeated full rescans ahead of client requests.
#[tokio::test]
async fn lagged_announce_resubscribes_before_reconciling() {
    use bitcoin::hashes::Hash;
    use rbitcoin_query::ApiSurface;

    let mut pad = held_pool_pad().await;
    pad.q.set_api_read_budget(1);
    let budget = pad.q.api_read_budget();
    let held = budget.acquire(ApiSurface::Rpc).await;
    let empty_ann = |i: u32| {
        let mut txid = [0u8; 32];
        txid[..4].copy_from_slice(&i.to_le_bytes());
        rbitcoin_net::tx_relay::MempoolAnnounce {
            txid: bitcoin::Txid::from_byte_array(txid),
            replaced: vec![],
            replaced_scripthashes: vec![],
            scripthashes: vec![],
            outpoints: Default::default(),
        }
    };
    for i in 0u32..260 {
        pad.mp.announce.send(empty_ann(i)).unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while budget.waiting(ApiSurface::Electrum) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "lag reconcile never parked on api_read_budget"
        );
        tokio::task::yield_now().await;
    }
    // One more accept while the reconcile is parked would overwrite slot 0 of
    // the full buffer and trigger `Lagged(1)` again if the receiver stayed at
    // the stale tail.
    pad.mp.announce.send(empty_ann(999)).unwrap();
    drop(held);
    let held_after = budget.acquire(ApiSurface::Rpc).await;
    let ping = pad.call(99, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 99, "concurrent accept retriggered lag: {ping}");
    drop(held_after);
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A confirmed outpoint the pool can spend: one 99 000 sat `OP_TRUE`
/// output, funded at height 2 from the height-1 coinbase.
fn pad_funded_outpoint(q: &Query) -> bitcoin::OutPoint {
    use bitcoin::hashes::Hash;
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{InputParent, InputRecord, OutputRecord, TxRecord};

    let mut cb1 = pad_coinbase(1, 0);
    cb1.outputs = vec![OutputRecord::unspent(100_000, vec![0x51])];
    let cb1_txid = cb1.tx.txid;
    pad_block(q, 1, 0, &[cb1]);
    let cb1_fk = q.block_tx_fks(Height(1)).unwrap()[0];
    let mut funding_txid = [0u8; 32];
    funding_txid[0] = 0x5f;
    let funding = TxApply {
        tx: TxRecord {
            txid: funding_txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: cb1_txid,
            parent: InputParent::Prevout {
                create_fk: cb1_fk,
                vout: 0,
            },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(99_000, vec![0x51])],
    };
    pad_block(q, 2, 0, &[pad_coinbase(2, 0), funding]);
    bitcoin::OutPoint {
        txid: bitcoin::Txid::from_byte_array(funding_txid),
        vout: 0,
    }
}

/// A pool tx spending `op` into one `sat` output paying `OP_2`.
fn pad_spend(op: bitcoin::OutPoint, sat: u64) -> bitcoin::Transaction {
    use bitcoin::absolute::LockTime;
    use bitcoin::script::ScriptBuf;
    use bitcoin::transaction::Version as TxVersion;
    use bitcoin::{Amount, Sequence, Transaction, TxIn, TxOut, Witness};
    Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: op,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(sat),
            script_pubkey: ScriptBuf::from_bytes(vec![0x52]),
        }],
    }
}

/// `blockchain.outpoint.get_status` answers the Electrum 1.7 status. A pool
/// tx's height is 0, or -1 when it spends a pool tx. An outpoint no tx
/// creates is `{}`.
#[tokio::test]
async fn outpoint_status_is_the_1_7_shape() {
    use bitcoin::hashes::Hash;
    use bitcoin::OutPoint;

    let mut pad = pool_pad().await;
    let funded = pad_funded_outpoint(&pad.q);
    pad.mp.set_relay_enabled(true);
    let parent = pad_spend(funded, 90_000);
    pad.mp.admit(&parent).expect("accept parent");
    let parent_out = OutPoint::new(parent.compute_txid(), 0);
    let child = pad_spend(parent_out, 80_000);
    pad.mp.admit(&child).expect("accept child");
    let child_out = OutPoint::new(child.compute_txid(), 0);
    let cases = [
        (
            funded,
            json!({"funder_height": 2, "spender_txhash": parent.compute_txid().to_string(),
                   "spender_height": 0}),
        ),
        (
            parent_out,
            json!({"funder_height": 0, "spender_txhash": child.compute_txid().to_string(),
                   "spender_height": -1}),
        ),
        (child_out, json!({"funder_height": -1})),
        (OutPoint::new(funded.txid, 1), json!({})),
        (OutPoint::new(child.compute_txid(), 1), json!({})),
        (
            OutPoint::new(bitcoin::Txid::from_byte_array([0x11; 32]), 0),
            json!({}),
        ),
    ];
    for (id, (op, want)) in cases.into_iter().enumerate() {
        let got = pad
            .call(
                id as u32,
                "blockchain.outpoint.get_status",
                json!([op.txid.to_string(), op.vout]),
            )
            .await;
        assert_eq!(got["result"], want, "{op}: {got}");
    }
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A block that takes a pool parent out of the pool moves its pool child's
/// height from -1 to 0, so the tip pushes the child's outpoint though the
/// block does not touch it.
#[tokio::test]
async fn tip_pushes_a_pool_funder_whose_parent_left_the_pool() {
    use bitcoin::OutPoint;

    let mut pad = pool_pad().await;
    let funded = pad_funded_outpoint(&pad.q);
    pad.mp.set_relay_enabled(true);
    let parent = pad_spend(funded, 90_000);
    pad.mp.admit(&parent).expect("accept parent");
    let child = pad_spend(OutPoint::new(parent.compute_txid(), 0), 80_000);
    pad.mp.admit(&child).expect("accept child");
    let hex = child.compute_txid().to_string();
    let sub = pad
        .call(1, "blockchain.outpoint.subscribe", json!([hex.clone(), 0]))
        .await;
    assert_eq!(sub["result"], json!({"funder_height": -1}), "{sub}");
    assert_eq!(pad.mp.remove_for_block(&[parent.compute_txid()]), 1);
    pad_block(&pad.q, 3, 0, &[pad_coinbase(3, 0)]);
    pad_tip(&pad, 3, None);
    let push = pad.read().await;
    assert_eq!(
        push,
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.outpoint.subscribe",
            "params": [hex, 0, {"funder_height": 0}],
        })
    );
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// An accept that creates a subscribed outpoint pushes it at once, and so
/// does the replacement that takes its funder out of the pool.
#[tokio::test]
async fn accept_pushes_a_subscribed_outpoint_it_creates_or_replaces() {
    use bitcoin::OutPoint;

    let mut pad = pool_pad().await;
    let funded = pad_funded_outpoint(&pad.q);
    pad.mp.set_relay_enabled(true);
    let parent = pad_spend(funded, 90_000);
    let hex = parent.compute_txid().to_string();
    let sub = pad
        .call(1, "blockchain.outpoint.subscribe", json!([hex.clone(), 0]))
        .await;
    assert_eq!(sub["result"], json!({}), "{sub}");
    let push = |status: Value| {
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.outpoint.subscribe",
            "params": [hex.clone(), 0, status],
        })
    };
    pad.mp.admit(&parent).expect("accept parent");
    assert_eq!(pad.read().await, push(json!({"funder_height": 0})));
    let replacement = pad_spend(funded, 85_000);
    pad.mp.admit(&replacement).expect("accept replacement");
    assert_eq!(pad.read().await, push(json!({})));
    let other = OutPoint::new(replacement.compute_txid(), 0);
    let ping = pad.call(2, "server.ping", json!([])).await;
    assert_eq!(
        ping["id"], 2,
        "pushed {other}, which nobody subscribed: {ping}"
    );
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A disconnect that takes out an outpoint's funder while its pool spender
/// stays is refused until the pool settles, whether it lands before the
/// funder read or after it.
#[cfg(debug_assertions)]
#[tokio::test]
async fn outpoint_whose_funder_a_disconnect_took_out_waits_for_the_pool() {
    for step in [
        OutpointReadStep::StatusStart,
        OutpointReadStep::StatusSpender,
    ] {
        let pad = pool_pad().await;
        let funded = pad_funded_outpoint(&pad.q);
        pad.mp.set_relay_enabled(true);
        pad.mp
            .admit(&pad_spend(funded, 90_000))
            .expect("accept spender");
        let mp = Arc::clone(&pad.mp);
        set_outpoint_read_hook_for_test(&pad.q, step, move |q| {
            q.disconnect_tip().map_err(|e| e.to_string())?;
            drop(mp.template_hold());
            Ok(())
        });
        let status = outpoint_status(
            &pad.q,
            Some(pad.mp.as_ref()),
            &json!([funded.txid.to_string(), 0]),
        )
        .map(|s| s.to_json());
        assert_eq!(status, Err("chain view moved".into()), "{step:?}");
        let _ = std::fs::remove_dir_all(&pad.dir);
    }
}

/// An outpoint-only lag recovery whose pool check overlaps a held pool or whose
/// unspent status read fails `require_settled` retries on the session tick and
/// pushes the freed status without waiting for a new block tip.
#[cfg(debug_assertions)]
#[tokio::test(start_paused = true)]
async fn lagged_outpoint_rescan_retries_after_settle_refusal() {
    use bitcoin::hashes::Hash;

    let mut pad = pool_pad().await;
    let watched_op = pad_funded_outpoint(&pad.q);
    pad.mp.set_relay_enabled(true);
    let watched_hex = watched_op.txid.to_string();
    let spend = |sat: u64| pad_spend(watched_op, sat);
    let overflow_announce = |mp: &MempoolHub| {
        for i in 0u32..260 {
            let mut txid = [0u8; 32];
            txid[..4].copy_from_slice(&i.to_le_bytes());
            mp.announce
                .send(rbitcoin_net::tx_relay::MempoolAnnounce {
                    txid: bitcoin::Txid::from_byte_array(txid),
                    replaced: vec![],
                    replaced_scripthashes: vec![],
                    scripthashes: vec![],
                    outpoints: Default::default(),
                })
                .unwrap();
        }
    };

    // Beat 1: lag while the pool is held defers the outpoint check until the
    // hold drops and the tick retries, with no scripthash subs and no tip.
    let spender_a = spend(90_000);
    pad.mp.admit(&spender_a).expect("accept spender_a");
    let sub = pad
        .call(
            1,
            "blockchain.outpoint.subscribe",
            json!([watched_hex.clone(), 0]),
        )
        .await;
    assert_eq!(
        sub["result"]["spender_txhash"],
        spender_a.compute_txid().to_string(),
        "{sub}"
    );
    let mp = Arc::clone(&pad.mp);
    let hold = mp.template_hold();
    assert_eq!(pad.mp.remove_expired_roots(&[spender_a.compute_txid()]), 1);
    overflow_announce(&pad.mp);
    let ping = pad.call(2, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 2, "pushed while the pool was held: {ping}");
    drop(hold);
    tokio::time::advance(Duration::from_millis(60)).await;
    let push = pad.read().await;
    assert_eq!(
        push,
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.outpoint.subscribe",
            "params": [watched_hex.clone(), 0, {"funder_height": 2}],
        })
    );

    // Beat 2: settle generation moves mid-read inside `outpoint_status`, so
    // `require_settled` refuses the unspent answer during lag recovery; the
    // next tick retries and pushes the unspent status with no new tip.
    let spender_b = spend(85_000);
    pad.mp.admit(&spender_b).expect("accept spender_b");
    let push = pad.read().await;
    assert_eq!(
        push["params"][2]["spender_txhash"],
        spender_b.compute_txid().to_string(),
        "{push}"
    );
    let mp_hook = Arc::clone(&pad.mp);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::StatusSpender, move |_| {
        drop(mp_hook.template_hold());
        Ok(())
    });
    assert_eq!(pad.mp.remove_expired_roots(&[spender_b.compute_txid()]), 1);
    overflow_announce(&pad.mp);
    let ping = pad.call(3, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 3, "pushed despite settle refusal: {ping}");
    tokio::time::advance(Duration::from_millis(60)).await;
    let push = pad.read().await;
    assert_eq!(
        push,
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.outpoint.subscribe",
            "params": [watched_hex, 0, {"funder_height": 2}],
        })
    );

    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// An announce pushes the status of each listed outpoint the connection
/// subscribed, on a connection with no scripthash subscription. A replaced
/// spend frees its outpoint, so the push says unspent.
#[tokio::test]
async fn announce_pushes_only_subscribed_outpoints() {
    use bitcoin::hashes::Hash;
    use bitcoin::{OutPoint, Txid};

    let mut pad = pool_pad().await;
    let watched = OutPoint {
        txid: Txid::from_byte_array([0x11; 32]),
        vout: 1,
    };
    let other = OutPoint {
        txid: Txid::from_byte_array([0x22; 32]),
        vout: 0,
    };
    let hex = watched.txid.to_string();
    let sub = pad
        .call(1, "blockchain.outpoint.subscribe", json!([hex.clone(), 1]))
        .await;
    assert_eq!(sub["result"], json!({}), "{sub}");
    let announce = |outpoints: Vec<OutPoint>| rbitcoin_net::tx_relay::MempoolAnnounce {
        txid: Txid::from_byte_array([0x45; 32]),
        replaced: vec![Txid::from_byte_array([0x46; 32])],
        replaced_scripthashes: vec![],
        scripthashes: vec![],
        outpoints: outpoints.into(),
    };

    pad.mp.announce.send(announce(vec![other])).unwrap();
    let ping = pad.call(2, "server.ping", json!([])).await;
    assert_eq!(
        ping["id"], 2,
        "pushed an outpoint nobody subscribed: {ping}"
    );

    pad.mp
        .announce
        .send(announce(vec![other, watched]))
        .unwrap();
    let push = pad.read().await;
    assert_eq!(
        push,
        json!({
            "jsonrpc": "2.0",
            "method": "blockchain.outpoint.subscribe",
            "params": [hex, 1, {}],
        })
    );
    let ping = pad.call(3, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 3, "one push per subscribed outpoint: {ping}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

/// A new block restatuses only the subscribed outpoints it creates or
/// spends. An outpoint the block does not touch gets no lookup and no push.
#[tokio::test]
async fn tip_pushes_only_outpoints_the_block_touches() {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let mut pad = pool_pad().await;
    let untouched = "11".repeat(32);
    let mut cb1 = [0u8; 32];
    cb1[0] = 0x71;
    cb1[31] = 0xd1;
    let created = {
        let mut r = cb1;
        r.reverse();
        rbitcoin_primitives::hex_encode(r)
    };
    for (id, (hex, vout)) in [(untouched.clone(), 1), (created.clone(), 0)]
        .into_iter()
        .enumerate()
    {
        let sub = pad
            .call(
                id as u32 + 1,
                "blockchain.outpoint.subscribe",
                json!([hex, vout]),
            )
            .await;
        assert_eq!(sub["result"], json!({}), "{sub}");
    }
    let (fk0, rec0) = pad.q.header_at_height(Height(0)).unwrap().unwrap();
    let merkle = rbitcoin_store::merkle_root_from_txids(&[cb1]);
    let hash = rbitcoin_store::block_header_hash(1, &rec0.hash, &merkle, 2, 0x207fffff, 0);
    let header = HeaderRecord {
        prev_fk: fk0,
        version: 1,
        timestamp: 2,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    let ta = TxApply {
        tx: TxRecord {
            txid: cb1,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![1, 1],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x51])],
    };
    pad.q.connect_block(Height(1), &header, &[ta]).unwrap();
    pad.tip_tx
        .send(TipNotify {
            height: 1,
            header_hex: "00".repeat(80),
            reorg_from_height: None,
        })
        .unwrap();
    let push = pad.read().await;
    assert_eq!(push["method"], "blockchain.outpoint.subscribe", "{push}");
    assert_eq!(push["params"][0], created, "{push}");
    assert_eq!(push["params"][2], json!({"funder_height": 1}), "{push}");
    let ping = pad.call(9, "server.ping", json!([])).await;
    assert_eq!(
        ping["id"], 9,
        "pushed an outpoint the block did not touch: {ping}"
    );
    let _ = std::fs::remove_dir_all(&pad.dir);
}

#[cfg(debug_assertions)]
/// The pool pad's block-0 coinbase txid, display hex, and fk.
fn pad_genesis(q: &Query) -> ([u8; 32], String, Fk) {
    let mut txid = [0u8; 32];
    txid[31] = 0xce;
    let mut r = txid;
    r.reverse();
    let fk = q.block_tx_fks(Height(0)).unwrap()[0];
    (txid, rbitcoin_primitives::hex_encode(r), fk)
}

/// A coinbase tagged by `height` and `tag`, paying `0x51`.
fn pad_coinbase(height: u32, tag: u8) -> rbitcoin_query::TxApply {
    use rbitcoin_store::{InputRecord, OutputRecord, TxRecord};
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&height.to_le_bytes());
    txid[30] = tag;
    txid[31] = 0xcb;
    rbitcoin_query::TxApply {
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
            script_sig: vec![1, tag],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x51])],
    }
}

#[cfg(debug_assertions)]
/// A spend of the pad's block-0 coinbase output 0.
fn pad_genesis_spend(q: &Query) -> rbitcoin_query::TxApply {
    use rbitcoin_store::{InputRecord, OutputRecord, TxRecord};
    let (prev_txid, _, create_fk) = pad_genesis(q);
    let mut txid = [0u8; 32];
    txid[0] = 0x5e;
    rbitcoin_query::TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid,
            parent: rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x52])],
    }
}

/// Connect `txs` at `height` on the current tip. `tag` sets the nonce, so
/// two blocks at one height differ.
fn pad_block(q: &Query, height: u32, tag: u8, txs: &[rbitcoin_query::TxApply]) {
    let (prev_fk, prev) = q.header_at_height(Height(height - 1)).unwrap().unwrap();
    let txids: Vec<[u8; 32]> = txs.iter().map(|t| t.tx.txid).collect();
    let merkle = rbitcoin_store::merkle_root_from_txids(&txids);
    let nonce = u32::from(tag);
    let ts = height + 1;
    let hash = rbitcoin_store::block_header_hash(1, &prev.hash, &merkle, ts, 0x207fffff, nonce);
    let header = rbitcoin_store::HeaderRecord {
        prev_fk,
        version: 1,
        timestamp: ts,
        bits: 0x207fffff,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    q.connect_block(Height(height), &header, txs).unwrap();
}

fn pad_tip(pad: &PoolPad, height: u32, reorg_from_height: Option<u32>) {
    pad.tip_tx
        .send(TipNotify {
            height,
            header_hex: "00".repeat(80),
            reorg_from_height,
        })
        .unwrap();
}

/// A lagged tip channel can hide a same-height reorg, so the lag itself
/// restatuses every subscription before the queued tips push their headers.
#[tokio::test]
async fn tip_after_a_lag_restatuses_every_outpoint() {
    let mut pad = pool_pad().await;
    let untouched = "11".repeat(32);
    let sub = pad
        .call(1, "blockchain.outpoint.subscribe", json!([untouched, 1]))
        .await;
    assert_eq!(sub["result"], json!({}), "{sub}");
    pad.call(2, "blockchain.headers.subscribe", json!([])).await;
    for h in 1..=5 {
        pad_block(&pad.q, h, 0, &[pad_coinbase(h, 0)]);
    }
    pad.q.set_api_read_budget(1);
    let held = pad
        .q
        .api_read_budget()
        .acquire(rbitcoin_query::ApiSurface::Rpc)
        .await;
    pad_tip(&pad, 1, None);
    // The header push comes first; the touch read then waits on the permit.
    let push = pad.read().await;
    assert_eq!(push["params"][0]["height"], 1, "{push}");
    // Five more than the handler has read: the lost one is the reorg.
    pad_tip(&pad, 1, Some(1));
    for h in 2..=5 {
        pad_tip(&pad, h, None);
    }
    drop(held);
    let push = pad.read().await;
    assert_eq!(
        push["method"], "blockchain.outpoint.subscribe",
        "the lag skipped an untouched outpoint: {push}"
    );
    let push = pad.read().await;
    assert_eq!(push["params"][0]["height"], 2, "{push}");
    // The queued events are below the tip the lag restatused at: they push
    // their headers and nothing else.
    for h in 3..=5 {
        let push = pad.read().await;
        assert_eq!(push["params"][0]["height"], h, "{push}");
    }
    let _ = std::fs::remove_dir_all(&pad.dir);
}

#[cfg(debug_assertions)]
fn fail_read(_: &Query) -> Result<(), String> {
    Err("armed".into())
}

/// A status read that fails at one tip is read again at the next, though
/// the next block does not touch the outpoint and another outpoint was
/// subscribed in between.
#[cfg(debug_assertions)]
#[tokio::test]
async fn failed_outpoint_read_is_retried_at_the_next_tip() {
    let mut pad = pool_pad().await;
    let (_, genesis, _) = pad_genesis(&pad.q);
    let sub = pad
        .call(
            1,
            "blockchain.outpoint.subscribe",
            json!([genesis.clone(), 0]),
        )
        .await;
    assert_eq!(sub["result"], json!({"funder_height": 0}), "{sub}");
    let spend = pad_genesis_spend(&pad.q);
    let spender = rbitcoin_primitives::display_hash_hex(spend.tx.txid);
    pad_block(&pad.q, 1, 0, &[pad_coinbase(1, 0), spend]);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::StatusStart, fail_read);
    pad_tip(&pad, 1, None);
    let ping = pad.call(2, "server.ping", json!([])).await;
    assert_eq!(ping["id"], 2, "the failed read pushed: {ping}");
    let other = pad
        .call(
            3,
            "blockchain.outpoint.subscribe",
            json!(["11".repeat(32), 1]),
        )
        .await;
    assert_eq!(other["result"], json!({}), "{other}");
    pad_block(&pad.q, 2, 0, &[pad_coinbase(2, 0)]);
    pad_tip(&pad, 2, None);
    // Both subscriptions are restatused, in no fixed order.
    let mut lines = vec![pad.call(4, "server.ping", json!([])).await];
    while lines.last().is_some_and(|l| l["id"] != 4) {
        lines.push(pad.read().await);
    }
    let push = lines
        .iter()
        .find(|l| l["params"][0] == genesis)
        .unwrap_or_else(|| panic!("no push for the failed read: {lines:?}"));
    assert_eq!(push["method"], "blockchain.outpoint.subscribe", "{push}");
    assert_eq!(
        push["params"][2],
        json!({"funder_height": 0, "spender_txhash": spender, "spender_height": 1}),
        "{push}"
    );
    let _ = std::fs::remove_dir_all(&pad.dir);
}

#[cfg(debug_assertions)]
fn replace_block_1(q: &Query) -> Result<(), String> {
    q.disconnect_tip().map_err(|e| e.to_string())?;
    pad_block(q, 1, 0xb0, &[pad_coinbase(1, 0xb0)]);
    Ok(())
}

/// A touch set is the block whose header was read: its spends, not those of
/// a block that replaced it before the set was built.
#[cfg(debug_assertions)]
#[tokio::test]
async fn touch_set_is_the_block_whose_header_was_read() {
    let mut pad = pool_pad().await;
    let (_, genesis, _) = pad_genesis(&pad.q);
    let sub = pad
        .call(
            1,
            "blockchain.outpoint.subscribe",
            json!([genesis.clone(), 0]),
        )
        .await;
    assert_eq!(sub["result"], json!({"funder_height": 0}), "{sub}");
    let spend = pad_genesis_spend(&pad.q);
    pad_block(&pad.q, 1, 0, &[pad_coinbase(1, 0), spend]);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::TouchHeader, replace_block_1);
    pad_tip(&pad, 1, None);
    let push = pad.call(2, "server.ping", json!([])).await;
    assert_eq!(
        push["method"], "blockchain.outpoint.subscribe",
        "the block that spent the outpoint did not touch it: {push}"
    );
    assert_eq!(push["params"][0], genesis, "{push}");
    let _ = std::fs::remove_dir_all(&pad.dir);
}

#[cfg(debug_assertions)]
fn disconnect_spender(q: &Query) -> Result<(), String> {
    q.disconnect_tip().map_err(|e| e.to_string())
}

/// A confirmed spender disconnected between the spender and height reads
/// is not reported as a spend at height 0.
#[cfg(debug_assertions)]
#[tokio::test]
async fn spender_disconnected_mid_read_is_not_a_height_0_spend() {
    let pad = pool_pad().await;
    let (_, genesis, _) = pad_genesis(&pad.q);
    let spend = pad_genesis_spend(&pad.q);
    pad_block(&pad.q, 1, 0, &[pad_coinbase(1, 0), spend]);
    set_outpoint_read_hook_for_test(&pad.q, OutpointReadStep::StatusSpender, disconnect_spender);
    let status = outpoint_status(&pad.q, None, &json!([genesis, 0]))
        .unwrap()
        .to_json();
    assert_eq!(
        status,
        json!({"funder_height": 0}),
        "a spend the chain no longer has"
    );
    let _ = std::fs::remove_dir_all(&pad.dir);
}

#[tokio::test]
async fn chain_view_reorg_notifies_dropped_scripthash() {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = tmp_store();
    let mut hash = [0u8; 32];
    hash[0] = 0x42;
    let header = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 0,
        merkle_root: hash,
        hash,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[31] = 0xcb;
    let ta = TxApply {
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
            script_sig: vec![0],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x51])],
    };
    let hfk0 = q.connect_block(Height(0), &header, &[ta]).unwrap();
    let sh = electrum_scripthash_hex(&[0x51]);

    let params = ChainParams::regtest();
    let q = std::sync::Arc::new(q);
    let (tip_tx, _) = broadcast::channel(2);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, std::sync::Arc::clone(&q), params, tip_tx.clone(), None)
        .await
        .unwrap();
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let mut line = serde_json::to_string(&json!({
        "jsonrpc":"2.0","id":1,"method":"blockchain.scripthash.subscribe","params":[sh]
    }))
    .unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut resp = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .unwrap()
    .unwrap();
    let first: Value = serde_json::from_str(&resp).unwrap();
    let status0 = first["result"].as_str().unwrap().to_string();
    assert!(!status0.is_empty());
    let _ = hfk0;
    // A never-used script answers null, and that null is remembered: the
    // reorg below restatuses every sub, and this one must not be pushed.
    let fresh = electrum_scripthash_hex(&[0x52]);
    let mut line = serde_json::to_string(&json!({
        "jsonrpc":"2.0","id":2,"method":"blockchain.scripthash.subscribe","params":[fresh]
    }))
    .unwrap();
    line.push('\n');
    reader.get_mut().write_all(line.as_bytes()).await.unwrap();
    resp.clear();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .unwrap()
    .unwrap();
    let fresh_reply: Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(fresh_reply["id"], 2, "{fresh_reply}");
    assert_eq!(fresh_reply["result"], Value::Null, "{fresh_reply}");

    q.disconnect_tip().unwrap();
    let mut hash_b = [0u8; 32];
    hash_b[0] = 0x43;
    let header_b = HeaderRecord {
        prev_fk: Fk::NULL,
        version: 1,
        timestamp: 1,
        bits: 0x207fffff,
        nonce: 1,
        merkle_root: hash_b,
        hash: hash_b,
        size: 0,
        weight: 0,
    };
    let mut txid_b = [0u8; 32];
    txid_b[0] = 0x99;
    txid_b[31] = 0xcd;
    let ta_b = TxApply {
        tx: TxRecord {
            txid: txid_b,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![1],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![0x00])],
    };
    q.connect_block(Height(0), &header_b, &[ta_b]).unwrap();
    tip_tx
        .send(TipNotify {
            height: 0,
            header_hex: "aa".repeat(80),
            reorg_from_height: Some(0),
        })
        .unwrap();
    resp.clear();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .expect("reorg must restatus even when the new block misses the scripthash")
    .unwrap();
    let push: Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(
        push["method"].as_str(),
        Some("blockchain.scripthash.subscribe")
    );
    assert_eq!(push["params"][0], json!(sh), "{push}");
    assert_eq!(
        push["params"][1],
        Value::Null,
        "the reorg dropped the script's only tx, so its status is null: {push}"
    );
    // The connection is serial: a redundant push for the fresh script would
    // arrive before this ping's reply.
    let mut line = serde_json::to_string(&json!({
        "jsonrpc":"2.0","id":3,"method":"server.ping","params":[]
    }))
    .unwrap();
    line.push('\n');
    reader.get_mut().write_all(line.as_bytes()).await.unwrap();
    resp.clear();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .unwrap()
    .unwrap();
    let next: Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(
        next["id"], 3,
        "no push for the still-empty fresh script: {next}"
    );

    // Header notify is written before the scripthash restatus, so it is the
    // barrier: the silence window starts after this tip handler has begun.
    let mut line = serde_json::to_string(&json!({
        "jsonrpc":"2.0","id":4,"method":"blockchain.headers.subscribe","params":[]
    }))
    .unwrap();
    line.push('\n');
    reader.get_mut().write_all(line.as_bytes()).await.unwrap();
    resp.clear();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .unwrap()
    .unwrap();
    let hdr_sub: Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(hdr_sub["id"], 4, "{hdr_sub}");
    assert!(hdr_sub.get("result").is_some(), "{hdr_sub}");

    tip_tx
        .send(TipNotify {
            height: 0,
            header_hex: "bb".repeat(80),
            reorg_from_height: Some(0),
        })
        .unwrap();
    resp.clear();
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        reader.read_line(&mut resp),
    )
    .await
    .expect("second tip must notify headers")
    .unwrap();
    let hdr_push: Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(
        hdr_push["method"].as_str(),
        Some("blockchain.headers.subscribe"),
        "{hdr_push}"
    );
    resp.clear();
    let again = tokio::time::timeout(
        std::time::Duration::from_millis(400),
        reader.read_line(&mut resp),
    )
    .await;
    assert!(
        again.is_err(),
        "emptied history stays null and is not pushed again: {resp}"
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn line_reader_accepts_under_limit() {
    use std::io::Cursor;
    let mut r = LineReader::new(Cursor::new(b"{\"id\":1}\nnext\n".as_slice()), 1024);
    let line = r.read_line().await.unwrap().unwrap();
    assert_eq!(line, "{\"id\":1}");
    let line2 = r.read_line().await.unwrap().unwrap();
    assert_eq!(line2, "next");
}

/// A partial line with no newline is the bytes read, including a buffer that
/// fills the cap exactly. A shorter tail is still that tail.
#[tokio::test]
async fn line_reader_keeps_a_partial_line_through_the_cap() {
    use std::io::Cursor;
    let mut exact = LineReader::new(Cursor::new(b"AAAA".as_slice()), 4);
    let line = exact.read_line().await.unwrap().unwrap();
    assert_eq!(line, "AAAA");
    let mut short = LineReader::new(Cursor::new(b"AA".as_slice()), 4);
    let line = short.read_line().await.unwrap().unwrap();
    assert_eq!(line, "AA");
}

/// The cap counts the bytes a dropped `read_line` already took. A line that
/// ends exactly at the cap after a drop is that whole line; one byte more is
/// `InvalidData`, which the session answers with `-32600 request line too
/// long` (owned by `electrum_protocol.rs` in rbitcoin-test).
#[tokio::test(start_paused = true)]
async fn line_reader_caps_a_line_across_a_dropped_read() {
    async fn after_dropped_head(tail: &[u8]) -> std::io::Result<Option<String>> {
        let (mut client, server) = tokio::io::duplex(64);
        let mut r = LineReader::new(server, 8);
        client.write_all(b"abcd").await.unwrap();
        let head = tokio::time::timeout(Duration::from_millis(1), r.read_line()).await;
        assert!(head.is_err(), "no newline yet: {head:?}");
        client.write_all(tail).await.unwrap();
        r.read_line().await
    }

    let at_cap = after_dropped_head(b"efg\n").await.unwrap();
    assert_eq!(at_cap.as_deref(), Some("abcdefg"));
    let over = after_dropped_head(b"efgh\n").await.unwrap_err();
    assert_eq!(over.kind(), std::io::ErrorKind::InvalidData, "{over}");
}

/// A connection on a listener whose broadcast hex cap is `max_hex`. The
/// request line limit is raised so the hex cap answers first.
async fn broadcast_client(q: &Arc<Query>, max_hex: usize) -> (ElectrumHandle, TcpStream) {
    let mut cfg =
        ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    cfg.max_broadcast_hex = max_hex;
    cfg.limits.max_request_bytes = 9_000_000;
    electrum_tcp_client(q, cfg, None).await
}

#[tokio::test]
async fn broadcast_hex_cap_enforced() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);

    let (handle, mut stream) = broadcast_client(&q, 16).await;
    let err = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast",
        json!(["aa".repeat(20)]),
    )
    .await
    .unwrap_err();
    assert!(err.contains("too large"), "{err}");
    let pkg_err = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast_package",
        json!([["aa".repeat(20)]]),
    )
    .await
    .unwrap_err();
    assert!(pkg_err.contains("too large"), "{pkg_err}");
    let test_err = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.testmempoolaccept",
        json!([["aa".repeat(20)]]),
    )
    .await
    .unwrap_err();
    assert!(test_err.contains("too large"), "{test_err}");
    let exact_hex = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast",
        json!(["00".repeat(8)]),
    )
    .await
    .unwrap_err();
    assert!(
        !exact_hex.contains("transaction hex too large"),
        "{exact_hex}"
    );
    handle.shutdown().await;

    let (handle, mut stream) = broadcast_client(&q, 4).await;
    let exact_pkg = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast_package",
        json!([["0000"]]),
    )
    .await
    .unwrap_err();
    assert!(!exact_pkg.contains("package hex too large"), "{exact_pkg}");
    handle.shutdown().await;

    let (handle, mut stream) = broadcast_client(&q, 8_000_004).await;
    let at_decode_cap = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast",
        json!(["00".repeat(4_000_000)]),
    )
    .await
    .unwrap_err();
    assert!(
        !at_decode_cap.contains("transaction too large"),
        "{at_decode_cap}"
    );
    let over_decode = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast",
        json!(["00".repeat(4_000_001)]),
    )
    .await
    .unwrap_err();
    assert!(
        over_decode.contains("transaction too large"),
        "{over_decode}"
    );
    handle.shutdown().await;
}

/// Twenty-six members is over the package count. The refusal is the package
/// error, with no mempool open. A `testmempoolaccept` that decodes needs the
/// mempool, so without one it is refused.
#[tokio::test]
async fn package_over_the_count_is_refused_before_the_fee_walk() {
    use bitcoin::consensus::encode::serialize;
    use bitcoin::transaction::Version;
    use bitcoin::{Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Witness};
    let tx = Transaction {
        version: Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint::null(),
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![TxOut {
            value: Amount::from_sat(1_000),
            script_pubkey: ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let hex = rbitcoin_primitives::hex_encode(serialize(&tx));
    let members: Vec<_> = (0..26).map(|_| json!(hex.clone())).collect();
    let (_dir, q) = tmp_store();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest());
    let (handle, mut stream) = electrum_tcp_client(&Arc::new(q), cfg, None).await;
    let err = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.broadcast_package",
        json!([members]),
    )
    .await
    .expect_err("26 members are over the package count");
    assert!(err.contains("package too large"), "{err}");
    let err = electrum_tcp_call(
        &mut stream,
        "blockchain.transaction.testmempoolaccept",
        json!([[hex]]),
    )
    .await
    .expect_err("testmempoolaccept needs a mempool");
    assert_eq!(err, "mempool not available");
    handle.shutdown().await;
}

/// A `blockchain.tweaks.subscribe` stream waits for its next wave as long
/// as the read idle window, not the shorter write stall bound.
#[tokio::test]
async fn tweaks_wave_wait_uses_the_read_idle_window() {
    let (_client, server) = tokio::io::duplex(1024);
    let (server_r, server_w) = tokio::io::split(server);
    let mut reader = LineReader::new(server_r, DEFAULT_MAX_LINE_BYTES);
    let mut writer = rbitcoin_electrum::server::ConnWrite::new(server_w, Duration::from_millis(20))
        .with_read_idle(Duration::from_secs(10));
    let mut wave = tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Err("slow wave".to_string())
    });
    let got = tweaks_wait_wave_or_ping(&mut reader, &mut writer, &mut wave)
        .await
        .expect("the wave is waited for, not timed out");
    assert!(matches!(got, TweaksWait::Wave(Err(_))));
}

#[test]
fn serve_limits_public_proxy_defaults() {
    let lim = ServeLimits::for_public_proxy();
    assert_eq!(lim.max_connections, DEFAULT_MAX_CONNECTIONS);
    assert_eq!(lim.max_request_bytes, DEFAULT_MAX_REQUEST_BYTES);
    assert_eq!(
        lim.idle_timeout,
        Duration::from_secs(DEFAULT_IDLE_TIMEOUT_SECS)
    );
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("0.0.0.0:50001".parse().unwrap(), &params);
    assert_eq!(
        cfg.limits,
        ServeLimits {
            idle_timeout: Duration::from_secs(DEFAULT_ELECTRUM_IDLE_TIMEOUT_SECS),
            ..lim
        }
    );
    assert_eq!(
        cfg.write_stall,
        Duration::from_secs(DEFAULT_IDLE_TIMEOUT_SECS)
    );
    assert_eq!(cfg.max_connections(), DEFAULT_MAX_CONNECTIONS);
    assert_eq!(cfg.max_line_bytes(), DEFAULT_MAX_LINE_BYTES);
}

#[tokio::test]
async fn tweaks_subscribe_dones_when_the_first_wave_finishes_count() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = tmp_store();
    let mut prev = Fk::NULL;
    let mut parent_hash: Option<[u8; 32]> = None;
    for h in 0..5u32 {
        let mut merkle = [0u8; 32];
        merkle[0..4].copy_from_slice(&h.to_le_bytes());
        merkle[5] = 0xec;
        let hash = match parent_hash {
            None => merkle,
            Some(ph) => rbitcoin_store::block_header_hash(1, &ph, &merkle, h + 1, 0x207fffff, h),
        };
        let header = HeaderRecord {
            prev_fk: prev,
            version: 1,
            timestamp: h + 1,
            bits: 0x207fffff,
            nonce: h,
            merkle_root: merkle,
            hash,
            size: 0,
            weight: 0,
        };
        let mut txid = [0u8; 32];
        txid[0..4].copy_from_slice(&h.to_le_bytes());
        txid[31] = 0xcb;
        let ta = TxApply {
            tx: TxRecord {
                txid,
                version: 1,
                locktime: 0,
                input_count: 1,
                output_count: 1,
            },
            inputs: vec![InputRecord::coinbase(u32::MAX, vec![h as u8], vec![])],
            outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
        };
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
        parent_hash = Some(hash);
    }

    let params = ChainParams::regtest();
    let q = std::sync::Arc::new(q);
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, q, params, tip_tx, None)
        .await
        .expect("listen");

    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    async fn read_json(reader: &mut BufReader<&mut TcpStream>) -> Value {
        let mut resp = String::new();
        tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut resp))
            .await
            .unwrap_or_else(|_| panic!("tweaks stream: timed out"))
            .unwrap();
        serde_json::from_str(&resp).unwrap_or_else(|e| panic!("tweaks stream parse {e}: {resp}"))
    }
    async fn subscribe(stream: &mut TcpStream, id: &str, start: u32, count: u32) {
        let req = json!({
            "jsonrpc":"2.0","id": id,
            "method":"blockchain.tweaks.subscribe",
            "params":[start, count, false]
        });
        let mut line = serde_json::to_string(&req).unwrap();
        line.push('\n');
        stream.write_all(line.as_bytes()).await.unwrap();
    }

    subscribe(&mut stream, "scan", 1, 1).await;
    let mut reader = BufReader::new(&mut stream);

    let result = read_json(&mut reader).await;
    assert_eq!(result["id"], "scan");
    let map = result["result"].as_object().expect("result map");
    assert_eq!(map.len(), 1, "wave 0 result is one height, got {map:?}");
    assert!(map.contains_key("1"), "{map:?}");

    let done = read_json(&mut reader).await;
    assert_eq!(done["method"], "blockchain.tweaks.subscribe");
    assert_eq!(
        done["params"][0]["message"], "done",
        "count that fits in wave 0 must done, got {done}"
    );

    drop(reader);
    subscribe(&mut stream, "scan2", 2, 1).await;
    let mut reader = BufReader::new(&mut stream);
    let result2 = read_json(&mut reader).await;
    assert_eq!(result2["id"], "scan2");
    let map2 = result2["result"].as_object().expect("resubscribe result");
    assert!(
        map2.contains_key("2"),
        "Cake noData path resubscribes on the same socket, got {map2:?}"
    );

    let done2 = read_json(&mut reader).await;
    assert_eq!(done2["params"][0]["message"], "done");

    handle.shutdown().await;
}

/// Chunk already due, heights still left: `done` with no further wave, and a
/// follow loop that was entered writes one wave and stops.
#[tokio::test]
async fn elapsed_tweaks_chunk_seals_while_heights_remain() {
    let (_dir, q) = tmp_store();
    let q = std::sync::Arc::new(q);
    let chain = std::sync::Arc::new(ChainParams::mainnet());
    let started = Instant::now()
        .checked_sub(rbitcoin_electrum::tweaks::SUBSCRIBE_CHUNK)
        .expect("monotonic clock is older than one tweaks chunk");
    let peer: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let limits = rbitcoin_electrum::tweaks::subscribe_serve_limits(false);
    let idle = Duration::from_secs(1);
    let last = 3_000u32;

    let (client, server) = tokio::io::duplex(1024 * 1024);
    let (server_r, server_w) = tokio::io::split(server);
    let mut server_r = LineReader::new(server_r, DEFAULT_MAX_LINE_BYTES);
    let mut server_w = rbitcoin_electrum::server::ConnWrite::new(server_w, idle);
    let mut next = 0u32;
    tokio::time::timeout(
        Duration::from_secs(3),
        serve_tweaks_rest(
            &mut server_r,
            &mut server_w,
            &q,
            &chain,
            &peer,
            last,
            limits,
            0,
            started,
            &mut next,
        ),
    )
    .await
    .expect("wave-0 seal")
    .unwrap();
    drop(server_r);
    drop(server_w);
    let mut client = BufReader::new(client);
    let mut line = String::new();
    client.read_line(&mut line).await.unwrap();
    let done: Value = serde_json::from_str(&line).expect("done json");
    assert_eq!(
        done["params"][0]["message"], "done",
        "a due chunk writes done without another height wave"
    );
    line.clear();
    assert_eq!(
        client.read_line(&mut line).await.unwrap(),
        0,
        "no height line after done"
    );

    let (client, server) = tokio::io::duplex(1024 * 1024);
    let (server_r, server_w) = tokio::io::split(server);
    let mut server_r = LineReader::new(server_r, DEFAULT_MAX_LINE_BYTES);
    let mut server_w = rbitcoin_electrum::server::ConnWrite::new(server_w, idle);
    let mut next = 0u32;
    tokio::time::timeout(
        Duration::from_secs(3),
        serve_tweaks_follow_waves(
            &mut server_r,
            &mut server_w,
            &q,
            &chain,
            &peer,
            last,
            limits,
            0,
            started,
            &mut next,
        ),
    )
    .await
    .expect("follow seal")
    .unwrap();
    drop(server_r);
    drop(server_w);
    let mut client = BufReader::new(client);
    line.clear();
    client.read_line(&mut line).await.unwrap();
    let wave: Value = serde_json::from_str(&line).expect("wave json");
    let keys = wave["params"][0].as_object().expect("height map").len();
    assert_eq!(keys, rbitcoin_electrum::tweaks::EMPTY_WAVE_HEIGHTS as usize);
    line.clear();
    assert_eq!(
        client.read_line(&mut line).await.unwrap(),
        0,
        "a due chunk does not write the next wave"
    );
}

#[tokio::test]
async fn tweaks_subscribe_pre_taproot_collapses_empty_heights() {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (_dir, q) = tmp_store();
    let mut prev = Fk::NULL;
    let mut parent_hash: Option<[u8; 32]> = None;
    for h in 0..5u32 {
        let mut merkle = [0u8; 32];
        merkle[0..4].copy_from_slice(&h.to_le_bytes());
        merkle[5] = 0xec;
        let hash = match parent_hash {
            None => merkle,
            Some(ph) => rbitcoin_store::block_header_hash(1, &ph, &merkle, h + 1, 0x207fffff, h),
        };
        let header = HeaderRecord {
            prev_fk: prev,
            version: 1,
            timestamp: h + 1,
            bits: 0x207fffff,
            nonce: h,
            merkle_root: merkle,
            hash,
            size: 0,
            weight: 0,
        };
        let mut txid = [0u8; 32];
        txid[0..4].copy_from_slice(&h.to_le_bytes());
        txid[31] = 0xcb;
        let ta = TxApply {
            tx: TxRecord {
                txid,
                version: 1,
                locktime: 0,
                input_count: 1,
                output_count: 1,
            },
            inputs: vec![InputRecord::coinbase(u32::MAX, vec![h as u8], vec![])],
            outputs: vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
        };
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
        parent_hash = Some(hash);
    }

    let params = ChainParams::mainnet();
    let q = std::sync::Arc::new(q);
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, q, params, tip_tx, None)
        .await
        .expect("listen");

    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let req = json!({
        "jsonrpc":"2.0","id":"scan",
        "method":"blockchain.tweaks.subscribe",
        "params":[0, 5, false]
    });
    let mut line = serde_json::to_string(&req).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(&mut stream);

    async fn read_json(reader: &mut BufReader<&mut TcpStream>) -> Value {
        let mut resp = String::new();
        tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut resp))
            .await
            .unwrap_or_else(|_| panic!("tweaks stream: timed out"))
            .unwrap();
        serde_json::from_str(&resp).unwrap_or_else(|e| panic!("tweaks stream parse {e}: {resp}"))
    }

    let result = read_json(&mut reader).await;
    assert_eq!(result["id"], "scan");
    let map = result["result"].as_object().expect("result map");
    assert_eq!(map.len(), 1, "probe/result stays one height, got {map:?}");
    assert!(map.contains_key("0"), "{map:?}");

    let n = read_json(&mut reader).await;
    assert_eq!(n["method"], "blockchain.tweaks.subscribe");
    let p = n["params"][0].as_object().expect("collapsed notify");
    assert_eq!(p.len(), 4, "heights 1..=4 in one notify, got {p:?}");
    for h in 1u32..=4 {
        assert!(p.contains_key(&h.to_string()), "{p:?}");
        assert!(p[&h.to_string()].as_object().unwrap().is_empty());
    }

    let done = read_json(&mut reader).await;
    assert_eq!(done["method"], "blockchain.tweaks.subscribe");
    assert_eq!(done["params"][0]["message"], "done");

    handle.shutdown().await;
}

#[allow(clippy::cognitive_complexity)] // one store, every method's missing/wrong-type params
#[tokio::test]
async fn param_type_edges_and_subscribe_cap() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.max_scripthash_subs = 1;
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let sh = electrum_scripthash_hex(&[0x51]);
    let sh2 = electrum_scripthash_hex(&[0x52]);

    for (method, args, needle) in [
        ("blockchain.block.header", json!([]), "expected number"),
        ("blockchain.block.header", json!([true]), "expected number"),
        ("blockchain.block.headers", json!([]), "expected number"),
        ("blockchain.block.header", json!([0, 5]), "cp_height"),
        ("blockchain.block.headers", json!([0, 1, 5]), "cp_height"),
        (
            "blockchain.block.header",
            json!([0, true]),
            "expected number",
        ),
        (
            "blockchain.scripthash.get_history",
            json!([]),
            "expected string",
        ),
        (
            "blockchain.scripthash.get_history",
            json!([1]),
            "expected string",
        ),
        (
            "blockchain.scripthash.get_balance",
            json!(["aa"]),
            "failed to parse hex",
        ),
        (
            "blockchain.scripthash.listunspent",
            json!([true]),
            "expected string",
        ),
        (
            "blockchain.scripthash.subscribe",
            json!([]),
            "expected string",
        ),
        (
            "blockchain.scripthash.unsubscribe",
            json!(["zz".repeat(32)]),
            "failed to parse hex digit",
        ),
        (
            "blockchain.scripthash.get_mempool",
            json!({}),
            "expected string",
        ),
        (
            "blockchain.transaction.get",
            json!(["aabb"]),
            "failed to parse hex",
        ),
        (
            "blockchain.transaction.get_merkle",
            json!([sh]),
            "expected number",
        ),
        (
            "blockchain.transaction.broadcast",
            json!([]),
            "expected string",
        ),
        (
            "blockchain.transaction.broadcast",
            json!([1]),
            "expected string",
        ),
        (
            "blockchain.transaction.broadcast_package",
            json!([]),
            "expected array of hex txs",
        ),
        (
            "blockchain.transaction.broadcast_package",
            json!([1]),
            "expected array of hex txs",
        ),
        (
            "blockchain.transaction.broadcast_package",
            json!([[1]]),
            "tx must be hex",
        ),
        (
            "blockchain.transaction.broadcast_package",
            json!([["zz"]]),
            "invalid char, failed to create bytes from hex",
        ),
        (
            "blockchain.transaction.broadcast_package",
            json!([["00"]]),
            "IO error",
        ),
        (
            "blockchain.outpoint.get_status",
            json!([]),
            "expected string",
        ),
        (
            "blockchain.outpoint.subscribe",
            json!([sh]),
            "param 1 expected number",
        ),
        (
            "blockchain.outpoint.unsubscribe",
            json!([true, 0]),
            "expected string",
        ),
        (
            "blockchain.silentpayments.subscribe",
            json!([]),
            "expected string",
        ),
        (
            "blockchain.silentpayments.unsubscribe",
            json!([1, 2]),
            "expected string",
        ),
        (
            "blockchain.transaction.id_from_pos",
            json!([]),
            "expected number",
        ),
        ("no.such.method", json!([]), "unknown method"),
    ] {
        let err = electrum_tcp_call(&mut stream, method, args.clone())
            .await
            .unwrap_err();
        assert!(
            err.contains(needle),
            "{method} {args}: expected {needle:?} in {err}"
        );
    }

    let asof = format!("asof:{}", "ab".repeat(32));
    let err = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.get_balance",
        json!([sh, asof]),
    )
    .await
    .unwrap_err();
    assert!(
        err.contains("asof not on chain"),
        "unknown asof hash: {err}"
    );

    electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh]))
        .await
        .unwrap();
    let err = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh2]))
        .await
        .unwrap_err();
    assert!(err.contains("too many scripthash"), "{err}");
    let again = electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh]))
        .await
        .unwrap();
    assert_eq!(again, Value::Null, "empty store: no history, null status");
    let dropped = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.unsubscribe",
        json!([sh]),
    )
    .await
    .unwrap();
    assert_eq!(dropped, json!(true));
    let missing = electrum_tcp_call(
        &mut stream,
        "blockchain.scripthash.unsubscribe",
        json!([sh]),
    )
    .await
    .unwrap();
    assert_eq!(missing, json!(false));
    electrum_tcp_call(&mut stream, "blockchain.scripthash.subscribe", json!([sh2]))
        .await
        .unwrap();

    handle.shutdown().await;
}

#[test]
fn sp_chunk_end_covers_one_height_and_stops_at_the_tip() {
    use rbitcoin_electrum::silent_scan::SP_SCAN_CHUNK;
    let chunk = SP_SCAN_CHUNK;
    assert_eq!(sp_chunk_end(0, chunk, chunk), chunk - 1);
    assert_eq!(sp_chunk_end(chunk, chunk, chunk), chunk);
    assert_eq!(sp_chunk_end(4, 4, chunk), 4);
    assert_eq!(sp_chunk_end(0, 1, chunk), 1);
    assert_eq!(sp_chunk_end(u32::MAX - 1, u32::MAX, chunk), u32::MAX);
    assert_eq!(sp_chunk_end(8, 100, 4), 11);
    assert_eq!(sp_chunk_end(8, 100, 1), 8);
}

/// One line from the server side of a duplex, as JSON.
async fn sp_next_line<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(20), reader.read_line(&mut line))
        .await
        .expect("a line within the deadline")
        .expect("read");
    assert_ne!(n, 0, "the server closed the connection");
    serde_json::from_str(&line).expect("json line")
}

/// Notes of one scan through the first `progress` 1.0. Returns every history
/// entry and the progress values in order.
async fn sp_read_history<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    subscription: &Value,
) -> (Vec<Value>, Vec<f64>) {
    let mut history = Vec::new();
    let mut progress = Vec::new();
    loop {
        let note = sp_next_line(reader).await;
        assert_eq!(
            note["method"], "blockchain.silentpayments.subscribe",
            "{note}"
        );
        let params = note["params"]
            .as_array()
            .unwrap_or_else(|| panic!("Frigate notes carry positional params: {note}"));
        assert_eq!(params.len(), 3, "{note}");
        assert_eq!(
            &params[0], subscription,
            "the note names the subscribe result"
        );
        let p = params[1].as_f64().expect("progress");
        history.extend(params[2].as_array().expect("history").iter().cloned());
        progress.push(p);
        if p >= 1.0 {
            return (history, progress);
        }
    }
}

/// Bytes the server can write ahead of a client that stopped reading: less
/// than one history note.
const SP_STALL_BUF: usize = 64;

struct SpSession {
    client: BufReader<tokio::io::DuplexStream>,
    send: tokio::io::DuplexStream,
    tip_tx: broadcast::Sender<TipNotify>,
    task: tokio::task::JoinHandle<Result<(), std::io::Error>>,
}

impl SpSession {
    /// Write `lines` at once and read one reply per line. Requests that are
    /// already read are answered before the session takes a scan step.
    async fn ask(&mut self, lines: &[String]) -> Vec<Value> {
        self.send
            .write_all(lines.concat().as_bytes())
            .await
            .unwrap();
        let mut replies = Vec::with_capacity(lines.len());
        for _ in lines {
            let reply = sp_next_line(&mut self.client).await;
            assert!(
                reply.get("method").is_none(),
                "a reply, not a note: {reply}"
            );
            replies.push(reply);
        }
        replies
    }

    /// Wait until the first history note is being written. On a session
    /// with a [`SP_STALL_BUF`] pipe it stays in that write, and takes no
    /// later step, until the client reads again.
    async fn stall_in_first_note(&mut self) {
        let started = tokio::time::timeout(Duration::from_secs(20), self.client.fill_buf())
            .await
            .expect("a note within the deadline")
            .expect("read");
        assert!(!started.is_empty(), "the server closed the connection");
    }

    /// Nothing is pending: the next line is the reply to a ping.
    async fn assert_quiet(&mut self, id: u32) {
        let ping = json!({"jsonrpc":"2.0","id":id,"method":"server.ping","params":[]});
        self.send
            .write_all(format!("{ping}\n").as_bytes())
            .await
            .unwrap();
        let pong = sp_next_line(&mut self.client).await;
        assert_eq!(pong["id"], id, "nothing was pending: {pong}");
    }

    /// The client hangs up and the session ends.
    async fn hang_up(self) {
        let Self {
            client, send, task, ..
        } = self;
        drop((client, send));
        let _ = task.await;
    }
}

fn sp_session(q: &Arc<Query>) -> SpSession {
    sp_session_with(q, sp_cfg(), 1 << 16)
}

/// A session on `cfg`. Replies and notes pass through a pipe of
/// `reply_buf` bytes; requests through a large one.
fn sp_session_with(q: &Arc<Query>, cfg: ElectrumConfig, reply_buf: usize) -> SpSession {
    let (send, requests) = tokio::io::duplex(1 << 16);
    let (replies, client) = tokio::io::duplex(reply_buf);
    let (tip_tx, tip_rx) = broadcast::channel(8);
    let task = tokio::spawn(handle_client(
        tokio::io::join(requests, replies),
        "127.0.0.1:9".parse().unwrap(),
        Arc::clone(q),
        Arc::new(cfg),
        Arc::new(ChainParams::regtest()),
        tip_rx,
        None,
        ElectrumStop::new(false),
    ));
    SpSession {
        client: BufReader::new(client),
        send,
        tip_tx,
        task,
    }
}

/// The listener configuration of the silent-payment tests.
fn sp_cfg() -> ElectrumConfig {
    ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &ChainParams::regtest())
}

/// [`sp_cfg`] with history scan steps of four heights, for short chains.
fn sp_cfg_short_steps() -> ElectrumConfig {
    let mut cfg = sp_cfg();
    cfg.sp_scan_chunk = 4;
    cfg
}

/// [`sp_cfg_short_steps`] with `slots` history scans across connections.
fn sp_cfg_slots(slots: usize) -> ElectrumConfig {
    let mut cfg = sp_cfg_short_steps();
    cfg.sp_scan_slots = Arc::new(tokio::sync::Semaphore::new(slots));
    cfg
}

/// Heights `0..=last`, each paying wallet 0: every history step has a note.
fn sp_chain_paying_every_height(label: &str, last: u32) -> crate::silent_scan::SpChain {
    let paid: Vec<u32> = (0..=last).collect();
    crate::silent_scan::SpChain::new(label, last, &paid)
}

fn sp_heights(history: &[Value]) -> Vec<u64> {
    history
        .iter()
        .map(|h| h["height"].as_u64().unwrap())
        .collect()
}

fn sp_tip(height: u32, reorg_from_height: Option<u32>) -> TipNotify {
    TipNotify {
        height,
        header_hex: String::new(),
        reorg_from_height,
    }
}

fn sp_accepted(reply: &Value) {
    assert!(
        reply.get("error").is_none() && reply["result"]["address"].is_string(),
        "{reply}"
    );
}

fn sp_refused(reply: &Value, needle: &str) {
    let message = reply["error"]["message"]
        .as_str()
        .unwrap_or_else(|| panic!("refused: {reply}"));
    assert!(message.contains(needle), "{reply}");
}

/// Sparrow's shape: the start is the wallet birthday in seconds, and the
/// payment is far more than one scan chunk below the tip. The scan runs
/// beside the session, so a request sent with the subscribe is answered
/// before the history instead of after it.
#[tokio::test]
async fn sp_timestamp_start_finds_a_payment_older_than_one_chunk() {
    use crate::silent_scan::{SpChain, SP_CHAIN_T0};

    // The older payment is more than one scan chunk below the tip.
    let cfg = sp_cfg_short_steps();
    let last = cfg.sp_scan_chunk + 30;
    let chain = SpChain::new("el-sp-old", last, &[10, last - 1]);
    let mut s = sp_session_with(&chain.q, cfg, 1 << 16);
    // Two hours after block 10 is twelve blocks later.
    let birthday = SP_CHAIN_T0 + (10 + 12) * 600;
    let lines = format!(
        "{}\n{}\n",
        json!({"jsonrpc":"2.0","id":1,"method":"blockchain.silentpayments.subscribe","params":chain.sub(json!(birthday))}),
        json!({"jsonrpc":"2.0","id":2,"method":"server.ping","params":[]}),
    );
    s.send.write_all(lines.as_bytes()).await.unwrap();

    let reply = sp_next_line(&mut s.client).await;
    assert_eq!(reply["id"], 1, "{reply}");
    assert!(reply.get("error").is_none(), "{reply}");
    assert_eq!(reply["result"]["start_height"], 10, "{reply}");
    assert_eq!(reply["result"]["labels"], json!([0]), "{reply}");
    let pong = sp_next_line(&mut s.client).await;
    assert_eq!(
        pong["id"], 2,
        "a request must not wait for the history: {pong}"
    );

    let (history, progress) = sp_read_history(&mut s.client, &reply["result"]).await;
    let heights: Vec<u64> = history
        .iter()
        .map(|h| h["height"].as_u64().unwrap())
        .collect();
    assert_eq!(heights, vec![10, u64::from(last) - 1], "{history:?}");
    assert_eq!(history[0]["tx_hash"].as_str().unwrap().len(), 64);
    assert_eq!(history[0]["tweak_key"].as_str().unwrap().len(), 66);
    assert!(
        progress.len() >= 2,
        "history arrives in parts: {progress:?}"
    );
    let (done, parts) = progress.split_last().unwrap();
    assert_eq!(*done, 1.0);
    assert!(
        parts.iter().all(|p| *p > 0.0 && *p < 1.0) && parts.is_sorted(),
        "{progress:?}"
    );
}

/// A scan that keeps producing steps past one idle window is not closed
/// mid-history: each step is the subscribe's response, so it restarts the
/// window. A deadline armed once for the request would cut the history.
#[tokio::test(start_paused = true)]
async fn sp_scan_steps_outlive_the_idle_window() {
    use crate::silent_scan::SpChain;
    use rbitcoin_query::ApiSurface::{Electrum, Rest, Rpc};

    let chain = SpChain::new("el-sp-idle", 3, &[]);
    // Two permits: the subscribe's start read and one scan step at a time.
    // The test holds both after the reply, so each release runs one step.
    chain.q.set_api_read_budget(2);
    let budget = chain.q.api_read_budget();
    let mut held = budget.acquire(Rpc).await;
    let mut cfg = sp_cfg();
    cfg.sp_scan_chunk = 1;
    cfg.limits.idle_timeout = Duration::from_millis(800);
    let mut s = sp_session_with(&chain.q, cfg, SP_STALL_BUF);
    s.send
        .write_all(sp_subscribe_line(1, chain.sub(json!(0))).as_bytes())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), s.client.fill_buf())
        .await
        .unwrap()
        .unwrap();
    let other = budget.try_acquire(Rest).unwrap();
    let reply = sp_next_line(&mut s.client).await;
    sp_accepted(&reply);
    // Every release lets one step through well inside the idle window, but
    // the four together outlast it.
    let pace_steps = async {
        let queued_by = Instant::now() + Duration::from_secs(20);
        for _ in 0..4 {
            while budget.waiting(Electrum) == 0 {
                assert!(Instant::now() < queued_by);
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            drop(held);
            held = budget.acquire(Rpc).await;
        }
        drop((held, other));
    };
    let ((), (history, progress)) =
        tokio::join!(pace_steps, sp_read_history(&mut s.client, &reply["result"]));
    assert!(history.is_empty(), "{history:?}");
    assert_eq!(progress.last().copied(), Some(1.0), "{progress:?}");
    s.assert_quiet(2).await;
}

/// A block connected while the history is scanned is part of the history.
/// Its tip event reached a session that had no live subscription yet.
#[tokio::test]
async fn sp_scan_reaches_blocks_connected_after_the_subscribe() {
    let mut chain = sp_chain_paying_every_height("el-sp-grow", 15);
    let mut s = sp_session_with(&chain.q, sp_cfg_short_steps(), SP_STALL_BUF);
    let reply = s.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await;
    // The client reads only the reply: the last step is not taken yet.
    chain.extend(20, &[18]);
    s.tip_tx.send(sp_tip(20, None)).unwrap();
    let (history, progress) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    let mut want: Vec<u64> = (0..=15).collect();
    want.push(18);
    assert_eq!(sp_heights(&history), want, "height 15 is not the tip");
    let (_, parts) = progress.split_last().unwrap();
    assert!(parts.iter().all(|p| *p < 1.0), "{progress:?}");
}

/// A session that ends drops its scans, and their slots free.
#[tokio::test]
async fn sp_scan_stops_when_the_session_drops_it() {
    let chain = sp_chain_paying_every_height("el-sp-drop", 15);
    let cfg = sp_cfg_slots(1);
    let mut gone = sp_session_with(&chain.q, cfg.clone(), SP_STALL_BUF);
    sp_accepted(&gone.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await[0]);
    let mut next = sp_session_with(&chain.q, cfg, 1 << 16);
    let refused = next
        .ask(&[sp_subscribe_line(1, chain.sub_for(1, json!(0)))])
        .await;
    sp_refused(&refused[0], "scan limit");

    // The client hangs up with three steps of the scan unread.
    gone.hang_up().await;
    sp_accepted(
        &next
            .ask(&[sp_subscribe_line(2, chain.sub_for(1, json!(0)))])
            .await[0],
    );
}

/// One connection runs at most `MAX_SP_SCANS_PER_CONN` history scans; its
/// other subscribes are accepted and wait for one of its slots. Two stalled
/// clients with five and three addresses fit in six slots, where without the
/// per-connection cap the first alone would take five.
#[tokio::test]
async fn sp_scans_per_connection_leave_slots_for_others() {
    let chain = sp_chain_paying_every_height("el-sp-per-conn", 15);
    let cfg = sp_cfg_slots(6);
    let mut one = sp_session_with(&chain.q, cfg.clone(), SP_STALL_BUF);
    let lines: Vec<String> = (0..5u8)
        .map(|w| sp_subscribe_line(u32::from(w) + 1, chain.sub_for(w, json!(0))))
        .collect();
    for reply in one.ask(&lines).await {
        sp_accepted(&reply);
    }
    let mut two = sp_session_with(&chain.q, cfg, SP_STALL_BUF);
    let lines: Vec<String> = (5..8u8)
        .map(|w| sp_subscribe_line(u32::from(w) + 1, chain.sub_for(w, json!(0))))
        .collect();
    for reply in two.ask(&lines).await {
        sp_accepted(&reply);
    }
}

/// Subscribes that wait for a slot are scanned when the connection's
/// earlier scans finish: five addresses on one reading client each get a
/// whole history. Wallet 0, the one the chain pays, subscribes last, so its
/// scan waits, and its history still holds every paid height.
#[tokio::test]
async fn sp_waiting_subscribes_scan_in_turn() {
    let chain = sp_chain_paying_every_height("el-sp-turns", 15);
    let mut s = sp_session_with(&chain.q, sp_cfg_slots(32), 1 << 16);
    let lines: Vec<String> = [1u8, 2, 3, 4, 0]
        .iter()
        .enumerate()
        .map(|(i, w)| sp_subscribe_line(i as u32 + 1, chain.sub_for(*w, json!(0))))
        .collect();
    let replies = s.ask(&lines).await;
    let paid_sub = replies[4]["result"].clone();
    let mut open: Vec<Value> = replies
        .iter()
        .map(|r| {
            sp_accepted(r);
            r["result"].clone()
        })
        .collect();
    let mut paid = Vec::new();
    while !open.is_empty() {
        let note = sp_next_line(&mut s.client).await;
        let params = note["params"].as_array().expect("positional note");
        let history = params[2].as_array().expect("history");
        if params[0] == paid_sub {
            paid.extend(history.iter().cloned());
        } else {
            assert!(history.is_empty(), "only wallet 0 is paid: {note}");
        }
        if params[1].as_f64() == Some(1.0) {
            open.retain(|sub| sub != &params[0]);
        }
    }
    assert_eq!(sp_heights(&paid), (0..=15).collect::<Vec<u64>>());
}

/// A waiting subscribe is a subscription: subscribing its address again
/// keeps the earlier start, and unsubscribing it means it is never scanned.
#[tokio::test]
async fn sp_waiting_subscribe_keeps_its_start_and_can_be_dropped() {
    let chain = sp_chain_paying_every_height("el-sp-wait-edit", 15);
    let mut s = sp_session_with(&chain.q, sp_cfg_slots(32), 1 << 16);
    let mut lines: Vec<String> = (0..5u8)
        .map(|w| sp_subscribe_line(u32::from(w) + 1, chain.sub_for(w, json!(0))))
        .collect();
    // Wallets 3 and 4 wait. Wallet 3 again with a later start; wallet 4 gone.
    lines.push(sp_subscribe_line(6, chain.sub_for(3, json!(5))));
    lines.push(sp_unsubscribe_line(7, chain.sub_for(4, json!(0))));
    let replies = s.ask(&lines).await;
    assert_eq!(
        replies[5]["result"]["start_height"], 0,
        "the waiting subscription keeps its start: {}",
        replies[5]
    );
    let dropped = replies[4]["result"].clone();
    let mut open: Vec<Value> = replies[..4].iter().map(|r| r["result"].clone()).collect();
    while !open.is_empty() {
        let note = sp_next_line(&mut s.client).await;
        let params = note["params"].as_array().expect("positional note");
        assert_ne!(
            params[0], dropped,
            "an unsubscribed waiting address scanned"
        );
        if params[1].as_f64() == Some(1.0) {
            open.retain(|sub| sub != &params[0]);
        }
    }
    // Wallet 4 has no payments: its only note would be its last. Its scan
    // would take a freed slot at once and cover 16 heights in a few steps.
    let mut line = String::new();
    let late =
        tokio::time::timeout(Duration::from_millis(500), s.client.read_line(&mut line)).await;
    assert!(late.is_err(), "a note after the histories: {line}");
}

/// History scans are capped across connections. A subscribe past the cap is
/// refused in its reply. Subscribing again hands a scan's slot on, and a
/// scan that reaches the tip frees its slot.
#[tokio::test]
async fn sp_scans_are_capped_across_connections() {
    let chain = sp_chain_paying_every_height("el-sp-slots", 15);
    let cfg = sp_cfg_slots(2);
    // Two clients stop reading after the reply. Each scan holds a slot.
    let mut one = sp_session_with(&chain.q, cfg.clone(), SP_STALL_BUF);
    sp_accepted(&one.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await[0]);
    let mut two = sp_session_with(&chain.q, cfg.clone(), SP_STALL_BUF);
    let again = two
        .ask(&[
            sp_subscribe_line(1, chain.sub(json!(0))),
            sp_subscribe_line(2, chain.sub(json!(0))),
        ])
        .await;
    sp_accepted(&again[0]);
    sp_accepted(&again[1]);
    let mut three = sp_session_with(&chain.q, cfg.clone(), 1 << 16);
    let refused = three
        .ask(&[sp_subscribe_line(1, chain.sub_for(1, json!(0)))])
        .await;
    sp_refused(&refused[0], "scan limit");

    one.hang_up().await;
    let reply = three
        .ask(&[sp_subscribe_line(2, chain.sub_for(1, json!(0)))])
        .await;
    sp_accepted(&reply[0]);
    let (history, _) = sp_read_history(&mut three.client, &reply[0]["result"]).await;
    assert!(history.is_empty(), "{history:?}");
    three.assert_quiet(3).await;
    let mut four = sp_session_with(&chain.q, cfg, 1 << 16);
    sp_accepted(
        &four
            .ask(&[sp_subscribe_line(1, chain.sub_for(2, json!(0)))])
            .await[0],
    );
}

/// Tip events are a hint. A session that missed one, or got it before the
/// history finished, still scans every height once.
#[tokio::test]
async fn sp_tip_note_covers_every_height_since_the_last_scan() {
    use crate::silent_scan::SpChain;

    let mut chain = SpChain::new("el-sp-tip", 3, &[]);
    let mut s = sp_session(&chain.q);
    let line = format!(
        "{}\n",
        json!({"jsonrpc":"2.0","id":1,"method":"blockchain.silentpayments.subscribe","params":chain.sub(json!(0))}),
    );
    s.send.write_all(line.as_bytes()).await.unwrap();
    let reply = sp_next_line(&mut s.client).await;
    let (history, _) = sp_read_history(&mut s.client, &reply["result"]).await;
    assert!(history.is_empty(), "{history:?}");

    // Heights 4 and 5 connect. Only the event for 5 arrives.
    chain.extend(5, &[4]);
    let tip = |height: u32| TipNotify {
        height,
        header_hex: String::new(),
        reorg_from_height: None,
    };
    s.tip_tx.send(tip(5)).unwrap();
    let (history, progress) = sp_read_history(&mut s.client, &reply["result"]).await;
    assert_eq!(progress, vec![1.0]);
    assert_eq!(history.len(), 1, "{history:?}");
    assert_eq!(history[0]["height"], 4);

    // A late event for a height already scanned sends nothing.
    s.tip_tx.send(tip(4)).unwrap();
    let ping = format!(
        "{}\n",
        json!({"jsonrpc":"2.0","id":7,"method":"server.ping","params":[]})
    );
    s.send.write_all(ping.as_bytes()).await.unwrap();
    let pong = sp_next_line(&mut s.client).await;
    assert_eq!(pong["id"], 7, "height 4 was sent once already: {pong}");

    // A reorg replaces height 5 with a paying block's branch: rescan it.
    s.tip_tx
        .send(TipNotify {
            height: 5,
            header_hex: String::new(),
            reorg_from_height: Some(3),
        })
        .unwrap();
    let (history, _) = sp_read_history(&mut s.client, &reply["result"]).await;
    assert_eq!(history.len(), 1, "{history:?}");
    assert_eq!(history[0]["height"], 4);
}

/// Notes until every subscription in `subs` has reached progress 1.0.
/// History by address.
async fn sp_read_all_done<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    subs: &[&Value],
) -> HashMap<String, Vec<Value>> {
    let mut history: HashMap<String, Vec<Value>> = HashMap::new();
    let mut done = HashSet::new();
    while done.len() < subs.len() {
        let note = sp_next_line(reader).await;
        let params = note["params"].as_array().expect("positional params");
        assert!(
            subs.contains(&&params[0]),
            "the note names a subscribe result: {note}"
        );
        let address = params[0]["address"].as_str().unwrap().to_string();
        history
            .entry(address.clone())
            .or_default()
            .extend(params[2].as_array().unwrap().iter().cloned());
        if params[1].as_f64().unwrap() >= 1.0 {
            done.insert(address);
        }
    }
    history
}

fn sp_subscribe_line(id: u32, params: Value) -> String {
    format!(
        "{}\n",
        json!({"jsonrpc":"2.0","id":id,"method":"blockchain.silentpayments.subscribe","params":params})
    )
}

/// Sparrow opens several wallets on one connection. Each address keeps its
/// own history scan and its own tip notes.
#[tokio::test]
async fn sp_two_addresses_share_a_connection() {
    use crate::silent_scan::SpChain;

    let mut chain = SpChain::new("el-sp-two", 0, &[]);
    chain.extend_paying(3, &[(1, 0), (2, 1)]);
    let mut s = sp_session(&chain.q);
    let lines = format!(
        "{}{}",
        sp_subscribe_line(1, chain.sub_for(0, json!(0))),
        sp_subscribe_line(2, chain.sub_for(1, json!(0))),
    );
    s.send.write_all(lines.as_bytes()).await.unwrap();
    let first = sp_next_line(&mut s.client).await;
    let second = sp_next_line(&mut s.client).await;
    assert_eq!((&first["id"], &second["id"]), (&json!(1), &json!(2)));
    let (a, b) = (&first["result"], &second["result"]);
    assert_ne!(a["address"], b["address"]);
    let history = sp_read_all_done(&mut s.client, &[a, b]).await;
    let heights = |sub: &Value, history: &HashMap<String, Vec<Value>>| -> Vec<u64> {
        history[sub["address"].as_str().unwrap()]
            .iter()
            .map(|h| h["height"].as_u64().unwrap())
            .collect()
    };
    assert_eq!(heights(a, &history), vec![1]);
    assert_eq!(heights(b, &history), vec![2]);

    // Both are live: one block pays each.
    chain.extend_paying(5, &[(4, 1), (5, 0)]);
    s.tip_tx
        .send(TipNotify {
            height: 5,
            header_hex: String::new(),
            reorg_from_height: None,
        })
        .unwrap();
    let history = sp_read_all_done(&mut s.client, &[a, b]).await;
    assert_eq!(heights(a, &history), vec![5]);
    assert_eq!(heights(b, &history), vec![4]);

    // An unsubscribe ends one and leaves the other.
    let unsub = format!(
        "{}\n",
        json!({"jsonrpc":"2.0","id":3,"method":"blockchain.silentpayments.unsubscribe","params":chain.sub_for(0, json!(0))})
    );
    s.send.write_all(unsub.as_bytes()).await.unwrap();
    let gone = sp_next_line(&mut s.client).await;
    assert_eq!(gone["result"], a["address"], "{gone}");
    chain.extend_paying(7, &[(6, 0), (7, 1)]);
    s.tip_tx
        .send(TipNotify {
            height: 7,
            header_hex: String::new(),
            reorg_from_height: None,
        })
        .unwrap();
    let history = sp_read_all_done(&mut s.client, &[b]).await;
    assert_eq!(heights(b, &history), vec![7]);
}

/// A connection's subscriptions are capped by the listener's configuration.
/// Subscribing again to an address it already has is not counted.
#[tokio::test]
async fn sp_subscriptions_are_capped_per_connection() {
    use crate::silent_scan::SpChain;

    assert_eq!(sp_cfg().max_sp_subs, DEFAULT_MAX_SP_SUBS);
    assert_eq!(DEFAULT_MAX_SP_SUBS, 16);

    let chain = SpChain::new("el-sp-cap", 1, &[]);
    let capped = |max_subs: usize| {
        let mut cfg = sp_cfg();
        cfg.max_sp_subs = max_subs;
        sp_session_with(&chain.q, cfg, 1 << 16)
    };
    let mut s = capped(3);
    let lines: Vec<String> = [0, 1, 2, 3, 0]
        .into_iter()
        .zip(1..)
        .map(|(wallet, id)| sp_subscribe_line(id, chain.sub_for(wallet, json!(0))))
        .collect();
    let replies = s.ask(&lines).await;
    for reply in &replies[..3] {
        sp_accepted(reply);
    }
    sp_refused(&replies[3], "subscription limit reached (3)");
    sp_accepted(&replies[4]);

    // A higher cap on the listener admits the address.
    let mut s = capped(4);
    for reply in s.ask(&lines[..4]).await {
        sp_accepted(&reply);
    }
}

/// Frigate: a subscribe to an address the connection has must not narrow
/// its coverage. The earlier start stays and is the one returned.
#[tokio::test]
async fn sp_resubscribe_keeps_the_earlier_start() {
    use crate::silent_scan::SpChain;

    let chain = SpChain::new("el-sp-widen", 9, &[]);
    let mut s = sp_session(&chain.q);
    let replies = s
        .ask(&[
            sp_subscribe_line(1, chain.sub_for(0, json!(4))),
            // Still scanning: a later start keeps 4.
            sp_subscribe_line(2, chain.sub_for(0, json!(7))),
            // Another address is not bound by it.
            sp_subscribe_line(3, chain.sub_for(1, json!(7))),
            // An earlier start widens.
            sp_subscribe_line(4, chain.sub_for(0, json!(2))),
        ])
        .await;
    let starts: Vec<&Value> = replies
        .iter()
        .map(|r| &r["result"]["start_height"])
        .collect();
    assert_eq!(starts, [4, 4, 7, 2], "{replies:?}");

    // Live: the history is sent, and a later start still keeps 2.
    sp_read_all_done(
        &mut s.client,
        &[&replies[3]["result"], &replies[2]["result"]],
    )
    .await;
    let live = s
        .ask(&[sp_subscribe_line(5, chain.sub_for(0, json!(9)))])
        .await;
    assert_eq!(live[0]["result"]["start_height"], 2, "{live:?}");
}

/// `"FROM-TO"` scans that range and no further. The subscription is then
/// live for blocks connected after it.
#[tokio::test]
async fn sp_range_start_scans_only_the_range() {
    use crate::silent_scan::SpChain;

    let mut chain = SpChain::new("el-sp-range", 9, &[2, 5, 8]);
    let mut s = sp_session(&chain.q);
    s.send
        .write_all(sp_subscribe_line(1, chain.sub(json!("1-5"))).as_bytes())
        .await
        .unwrap();
    let reply = sp_next_line(&mut s.client).await;
    assert_eq!(reply["result"]["start_height"], 1, "{reply}");
    let (history, _) = sp_read_history(&mut s.client, &reply["result"]).await;
    let heights: Vec<u64> = history
        .iter()
        .map(|h| h["height"].as_u64().unwrap())
        .collect();
    assert_eq!(heights, vec![2, 5], "height 8 is past the range");

    chain.extend(10, &[10]);
    s.tip_tx
        .send(TipNotify {
            height: 10,
            header_hex: String::new(),
            reorg_from_height: None,
        })
        .unwrap();
    let (history, _) = sp_read_history(&mut s.client, &reply["result"]).await;
    let heights: Vec<u64> = history
        .iter()
        .map(|h| h["height"].as_u64().unwrap())
        .collect();
    assert_eq!(heights, vec![10], "heights 6 to 9 were not asked for");
}

/// A reorg while the history is scanned replaces heights the scan already
/// sent. The scan goes back to the first of them. A fork above what was
/// sent goes on from the first height not sent, and a tip event that is not
/// a reorg leaves the scan alone.
#[tokio::test]
async fn sp_reorg_restarts_a_running_scan_above_the_fork() {
    let chain = sp_chain_paying_every_height("el-sp-reorg", 15);
    let every: Vec<u64> = (0..=15).collect();
    let again_from_2: Vec<u64> = (0..=3).chain(2..=15).collect();
    for (fork, want) in [
        (Some(1), again_from_2),
        (Some(14), every.clone()),
        (None, every),
    ] {
        let mut s = sp_session_with(&chain.q, sp_cfg_short_steps(), SP_STALL_BUF);
        let reply = s.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await;
        // Heights 0 to 3 are being sent.
        s.stall_in_first_note().await;
        s.tip_tx.send(sp_tip(15, fork)).unwrap();
        let (history, progress) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
        assert_eq!(sp_heights(&history), want, "fork {fork:?}");
        let (_, parts) = progress.split_last().unwrap();
        assert!(parts.iter().all(|p| *p < 1.0), "{progress:?}");
    }
}

/// The end of a range is coverage too: a re-subscribe keeps the later end,
/// and an open subscription stays open.
#[tokio::test]
async fn sp_resubscribe_keeps_the_later_end() {
    use crate::silent_scan::SpChain;

    let mut chain = SpChain::new("el-sp-end", 0, &[]);
    chain.extend_paying(9, &[(2, 0), (8, 0), (1, 1), (6, 1), (7, 1), (9, 1)]);
    let mut s = sp_session(&chain.q);
    let replies = s
        .ask(&[
            // Open, then a range: still open.
            sp_subscribe_line(1, chain.sub_for(0, json!(2))),
            sp_subscribe_line(2, chain.sub_for(0, json!("5-7"))),
            // Two ranges: the earlier start and the later end.
            sp_subscribe_line(3, chain.sub_for(1, json!("4-6"))),
            sp_subscribe_line(4, chain.sub_for(1, json!("1-3"))),
        ])
        .await;
    let (open, ranged) = (&replies[1]["result"], &replies[3]["result"]);
    let history = sp_read_all_done(&mut s.client, &[open, ranged]).await;
    let heights = |sub: &Value| sp_heights(&history[sub["address"].as_str().unwrap()]);
    assert_eq!(heights(open), [2, 8]);
    assert_eq!(heights(ranged), [1, 6]);

    let widened = s
        .ask(&[sp_subscribe_line(5, chain.sub_for(1, json!("5-8")))])
        .await;
    let (history, _) = sp_read_history(&mut s.client, &widened[0]["result"]).await;
    assert_eq!(sp_heights(&history), [1, 6, 7]);
    // A range, then open: open.
    let opened = s
        .ask(&[sp_subscribe_line(6, chain.sub_for(1, json!(9)))])
        .await;
    let (history, _) = sp_read_history(&mut s.client, &opened[0]["result"]).await;
    assert_eq!(sp_heights(&history), [1, 6, 7, 9]);
}

fn sp_unsubscribe_line(id: u32, params: Value) -> String {
    format!(
        "{}\n",
        json!({"jsonrpc":"2.0","id":id,"method":"blockchain.silentpayments.unsubscribe","params":params})
    )
}

/// An unsubscribe stops the history scan it names, and its slot frees.
/// One for another address leaves the scan running.
#[tokio::test]
async fn sp_unsubscribe_drops_a_running_scan() {
    let chain = sp_chain_paying_every_height("el-sp-unsub", 15);
    let cfg = sp_cfg_slots(1);
    let mut other = sp_session_with(&chain.q, cfg.clone(), SP_STALL_BUF);
    let replies = other
        .ask(&[
            sp_subscribe_line(1, chain.sub(json!(0))),
            sp_unsubscribe_line(2, chain.sub_for(1, json!(0))),
        ])
        .await;
    sp_accepted(&replies[0]);
    assert_ne!(replies[1]["result"], replies[0]["result"]["address"]);
    let mut next = sp_session_with(&chain.q, cfg.clone(), 1 << 16);
    let refused = next
        .ask(&[sp_subscribe_line(1, chain.sub_for(2, json!(0)))])
        .await;
    sp_refused(&refused[0], "scan limit");
    other.hang_up().await;

    let mut matched = sp_session_with(&chain.q, cfg, SP_STALL_BUF);
    let replies = matched
        .ask(&[
            sp_subscribe_line(1, chain.sub(json!(0))),
            sp_unsubscribe_line(2, chain.sub(json!(0))),
        ])
        .await;
    sp_accepted(&replies[0]);
    assert_eq!(replies[1]["result"], replies[0]["result"]["address"]);
    sp_accepted(
        &next
            .ask(&[sp_subscribe_line(2, chain.sub_for(2, json!(0)))])
            .await[0],
    );
}

/// A tip still pushes a payment after an unsubscribe for a different address.
/// The matching unsubscribe stops that push.
#[tokio::test]
async fn silentpayments_unsubscribe_stops_only_the_matching_address() {
    use crate::silent_scan::SpChain;

    let mut chain = SpChain::new("el-sp-unsub-tip", 0, &[0]);
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let handle = run_electrum(cfg, Arc::clone(&chain.q), params, tip_tx.clone(), None)
        .await
        .expect("listen");
    let scan_hex = chain.scan_hex.clone();
    let spend_hex = chain.spend_hex.clone();
    // Another spend key: a different address under the same scan key.
    let wrong_hex = "025cc9856d6f8375350e123978daac200c260cb5b5ae83106cab90484dcd8fcf36";

    async fn subscribe_sp(stream: &mut TcpStream, scan: &str, spend: &str) {
        let res = electrum_tcp_rpc(
            stream,
            1,
            "blockchain.silentpayments.subscribe",
            json!([scan, spend, 0]),
        )
        .await;
        assert!(res.get("error").is_none(), "{res}");
        let hist = read_exact_line(stream).await;
        assert!(hist.contains("tx_hash"), "{hist}");
    }

    let mut mismatch = TcpStream::connect(handle.local_addr).await.unwrap();
    subscribe_sp(&mut mismatch, &scan_hex, &spend_hex).await;
    let other = electrum_tcp_rpc(
        &mut mismatch,
        2,
        "blockchain.silentpayments.unsubscribe",
        json!([scan_hex, wrong_hex]),
    )
    .await;
    assert!(other.get("error").is_none(), "{other}");
    let headers =
        electrum_tcp_rpc(&mut mismatch, 3, "blockchain.headers.subscribe", json!([])).await;
    assert!(headers["result"]["hex"].is_string(), "{headers}");

    let mut matched = TcpStream::connect(handle.local_addr).await.unwrap();
    subscribe_sp(&mut matched, &scan_hex, &spend_hex).await;
    let gone = electrum_tcp_rpc(
        &mut matched,
        2,
        "blockchain.silentpayments.unsubscribe",
        json!([scan_hex, spend_hex]),
    )
    .await;
    assert!(gone.get("error").is_none(), "{gone}");
    let headers =
        electrum_tcp_rpc(&mut matched, 3, "blockchain.headers.subscribe", json!([])).await;
    assert!(headers["result"]["hex"].is_string(), "{headers}");

    // A block that pays the address connects.
    chain.extend(1, &[1]);
    tip_tx
        .send(TipNotify {
            height: 1,
            header_hex: "aa".into(),
            reorg_from_height: None,
        })
        .unwrap();

    let mismatch_hdr = read_exact_line(&mut mismatch).await;
    assert!(
        mismatch_hdr.contains("blockchain.headers.subscribe"),
        "{mismatch_hdr}"
    );
    let still = read_exact_line(&mut mismatch).await;
    assert!(
        still.contains("blockchain.silentpayments.subscribe") && still.contains("tx_hash"),
        "{still}"
    );
    let matched_hdr = read_exact_line(&mut matched).await;
    assert!(
        matched_hdr.contains("blockchain.headers.subscribe"),
        "{matched_hdr}"
    );
    let mut byte = [0u8; 1];
    let extra = tokio::time::timeout(Duration::from_millis(300), matched.read(&mut byte)).await;
    assert!(extra.is_err(), "matching unsubscribe still pushed a note");
    let pong = electrum_tcp_rpc(&mut matched, 4, "server.ping", json!([])).await;
    assert!(pong.get("error").is_none(), "{pong}");

    handle.shutdown().await;
}

/// A silent-payment scan reads the tweak index, not the scripthash index.
/// With `--sh-index` off a session still subscribes, finds the payment and
/// unsubscribes.
#[tokio::test]
async fn sp_subscribe_and_unsubscribe_serve_with_the_sh_index_off() {
    use crate::silent_scan::SpChain;

    let chain = SpChain::new("el-sp-no-sh", 2, &[1]);
    chain.q.set_sh_index_enabled(false);
    let mut s = sp_session(&chain.q);
    s.send
        .write_all(sp_subscribe_line(1, chain.sub(json!(0))).as_bytes())
        .await
        .unwrap();
    let reply = sp_next_line(&mut s.client).await;
    assert!(reply.get("error").is_none(), "{reply}");
    let (history, _) = sp_read_history(&mut s.client, &reply["result"]).await;
    assert_eq!(history.len(), 1, "{history:?}");
    assert_eq!(history[0]["height"], 1, "{history:?}");

    let unsub = format!(
        "{}\n",
        json!({"jsonrpc":"2.0","id":2,"method":"blockchain.silentpayments.unsubscribe","params":chain.sub(json!(0))})
    );
    s.send.write_all(unsub.as_bytes()).await.unwrap();
    let gone = sp_next_line(&mut s.client).await;
    assert_eq!(gone["result"], reply["result"]["address"], "{gone}");
}

/// Two pruned blocks with no sealed tweak rows: each height reads from its
/// keep file. The file of height 1 is gone.
fn sp_pruned_chain_missing_height_1() -> (rbitcoin_query::testutil::TempDir, Arc<Query>) {
    use rbitcoin_query::TxApply;
    use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};

    let (dir, q) = tmp_store();
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    let mut script = vec![0x51, 0x20];
    script.extend_from_slice(&[0x11; 32]);
    let mut prev = (Fk::NULL, None::<[u8; 32]>);
    for h in 0..2u32 {
        let mut merkle = [0x44; 32];
        merkle[0] = h as u8;
        let hash = match prev.1 {
            None => merkle,
            Some(parent) => {
                rbitcoin_store::block_header_hash(1, &parent, &merkle, 1, 0x207fffff, 0)
            }
        };
        let header = HeaderRecord {
            prev_fk: prev.0,
            version: 1,
            timestamp: 1,
            bits: 0x207fffff,
            nonce: 0,
            merkle_root: merkle,
            hash,
            size: 0,
            weight: 0,
        };
        let fk = q
            .connect_block(
                Height(h),
                &header,
                &[TxApply {
                    tx: TxRecord {
                        txid: merkle,
                        version: 1,
                        locktime: 0,
                        input_count: 1,
                        output_count: 1,
                    },
                    inputs: vec![InputRecord::coinbase(u32::MAX, vec![0x00], vec![])],
                    outputs: vec![OutputRecord::unspent(50_0000_0000, script.clone())],
                }],
            )
            .unwrap();
        prev = (fk, Some(hash));
    }
    std::fs::remove_file(q.store().path().join("seqsigwit.keep/1.ssw")).unwrap();
    q.clear_seqsigwit_ram_window();
    (dir, Arc::new(q))
}

const SP_MISS_SCAN: &str = "0f694e068028a717f8af6b9411f9a133dd3565258714cc226594b34db90c1f2c";
const SP_MISS_SPEND: &str = "025cc9856d6f8375350e123978daac200c260cb5b5ae83106cab90484dcd8fcf36";

/// A pruned height whose keep file is gone is an error. A start there is
/// refused in the reply, and starts no scan and takes no slot: with one scan
/// slot, the next connection's subscribe is accepted. A scan that reaches
/// the height ends with an error note: it must not report progress 1.0 with
/// an empty history, or the client walks past the height.
#[tokio::test]
async fn pruned_scan_miss_is_not_an_empty_history() {
    let (_dir, q) = sp_pruned_chain_missing_height_1();
    let cfg = sp_cfg_slots(1);
    let mut s = sp_session_with(&q, cfg.clone(), 1 << 16);
    let refused = s
        .ask(&[sp_subscribe_line(
            7,
            json!([SP_MISS_SCAN, SP_MISS_SPEND, 1]),
        )])
        .await;
    assert_eq!(refused[0]["id"], 7, "{refused:?}");
    assert!(refused[0].get("result").is_none(), "{refused:?}");
    sp_refused(&refused[0], "window miss");

    // Height 0 reads, so the scan starts.
    let mut next = sp_session_with(&q, cfg, 1 << 16);
    let reply = next
        .ask(&[sp_subscribe_line(
            8,
            json!([SP_MISS_SCAN, SP_MISS_SPEND, 0]),
        )])
        .await;
    sp_accepted(&reply[0]);
    let note = sp_next_line(&mut next.client).await;
    assert_eq!(
        note["method"], "blockchain.silentpayments.subscribe",
        "{note}"
    );
    assert_eq!(note["params"]["subscription"], reply[0]["result"], "{note}");
    let message = note["params"]["error"]["message"].as_str().unwrap_or("");
    assert!(message.contains("window miss"), "{note}");
    // The failed scan is not a live subscription.
    next.tip_tx.send(sp_tip(1, None)).unwrap();
    next.assert_quiet(9).await;
    s.hang_up().await;
    next.hang_up().await;
    drop(q);
}

/// A history that ends below the tip reads the heights above it before the
/// address goes live. A keep-file miss there is the error note, and the
/// address does not go live: live, it would count height 1 as scanned.
#[tokio::test]
async fn sp_catch_up_miss_does_not_go_live() {
    let (_dir, q) = sp_pruned_chain_missing_height_1();
    let mut s = sp_session_with(&q, sp_cfg(), SP_STALL_BUF);
    let features = json!({"jsonrpc":"2.0","id":2,"method":"server.features","params":[]});
    let lines = format!(
        "{}{features}\n",
        sp_subscribe_line(1, json!([SP_MISS_SCAN, SP_MISS_SPEND, "0-1"]))
    );
    s.send.write_all(lines.as_bytes()).await.unwrap();
    let reply = sp_next_line(&mut s.client).await;
    sp_accepted(&reply);
    // The session stays in the features reply. The chain forks at 0 and its
    // tip drops to 0, so the scan starts again and ends at 0.
    s.tip_tx.send(sp_tip(0, Some(0))).unwrap();
    assert_eq!(sp_next_line(&mut s.client).await["id"], 2);
    let (history, progress) = sp_read_history(&mut s.client, &reply["result"]).await;
    assert!(history.is_empty(), "{history:?}");
    assert_eq!(progress, [1.0]);
    // The catch-up reads height 1, the store tip.
    let note = sp_next_line(&mut s.client).await;
    assert_eq!(note["params"]["subscription"], reply["result"], "{note}");
    let message = note["params"]["error"]["message"].as_str().unwrap_or("");
    assert!(message.contains("window miss"), "{note}");
    // A live subscription would read height 1 again after this reorg.
    s.tip_tx.send(sp_tip(1, Some(0))).unwrap();
    s.assert_quiet(3).await;
    s.hang_up().await;
    drop(q);
}

/// A live subscription whose new height cannot be read gets the error
/// note and ends. Left live, it would count height 1 as scanned.
#[tokio::test]
async fn sp_tip_miss_ends_the_live_subscription() {
    let (_dir, q) = sp_pruned_chain_missing_height_1();
    let mut s = sp_session(&q);
    let reply = s
        .ask(&[sp_subscribe_line(
            1,
            json!([SP_MISS_SCAN, SP_MISS_SPEND, "0-0"]),
        )])
        .await;
    sp_accepted(&reply[0]);
    // The range ends at 0: no catch-up read. Live at the tip, 1.
    let (history, progress) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert!(history.is_empty(), "{history:?}");
    assert_eq!(progress, [1.0]);
    // A reorg above 0: the live subscription reads height 1.
    s.tip_tx.send(sp_tip(1, Some(0))).unwrap();
    let note = sp_next_line(&mut s.client).await;
    assert_eq!(note["params"]["subscription"], reply[0]["result"], "{note}");
    let message = note["params"]["error"]["message"].as_str().unwrap_or("");
    assert!(message.contains("window miss"), "{note}");
    // Ended: the same event reads nothing.
    s.tip_tx.send(sp_tip(1, Some(0))).unwrap();
    s.assert_quiet(2).await;
    s.hang_up().await;
    drop(q);
}

/// A late event for a lower height rewinds nothing. A reorg to a lower tip
/// does: the blocks that connect above it again are scanned.
#[tokio::test]
async fn sp_reorg_to_a_lower_tip_rewinds_the_scan() {
    use crate::silent_scan::SpChain;

    let chain = SpChain::new("el-sp-lower", 10, &[9]);
    let mut s = sp_session(&chain.q);
    let reply = s.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await;
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(sp_heights(&history), [9]);

    s.tip_tx.send(sp_tip(5, None)).unwrap();
    s.tip_tx.send(sp_tip(10, None)).unwrap();
    s.assert_quiet(2).await;

    // The chain forks at 6 and its new tip is 8. Heights 9 and 10 connect
    // again, and 9 pays.
    s.tip_tx.send(sp_tip(8, Some(6))).unwrap();
    s.tip_tx.send(sp_tip(10, None)).unwrap();
    let (history, progress) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(progress, [1.0]);
    assert_eq!(sp_heights(&history), [9]);
    s.assert_quiet(3).await;
}

/// A lagged tip channel can drop a reorg. The last tip the session handled
/// is no longer on the chain, so the session treats the lag as a reorg below
/// its live subscriptions and scans again: height 9's payment, already sent,
/// is sent again from the new chain.
#[tokio::test]
async fn sp_lagged_tip_events_rescan_below_a_replaced_tip() {
    use crate::silent_scan::SpChain;

    let chain = SpChain::new("el-sp-lag", 10, &[9]);
    let mut s = sp_session(&chain.q);
    let reply = s.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await;
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(sp_heights(&history), [9]);

    // A tip at 10 whose block the chain no longer holds.
    let mut gone = chain.q.wire_header_at_height(Height(10)).unwrap();
    gone.nonce = gone.nonce.wrapping_add(1);
    s.tip_tx
        .send(TipNotify {
            height: 10,
            header_hex: header_hex(&gone),
            reorg_from_height: None,
        })
        .unwrap();
    s.assert_quiet(2).await;

    // More events than the channel holds, all at the real tip. The session
    // only sees the lag, and its last tip is no longer on the chain.
    let tip = TipNotify {
        height: 10,
        header_hex: header_hex(&chain.q.wire_header_at_height(Height(10)).unwrap()),
        reorg_from_height: None,
    };
    for _ in 0..12 {
        s.tip_tx.send(tip.clone()).unwrap();
    }
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(
        sp_heights(&history),
        [9],
        "the lag rescans below the lost tip"
    );
    s.assert_quiet(2).await;

    // The last tip handled is the real one now: another lag only extended
    // it, and nothing is scanned again.
    for _ in 0..12 {
        s.tip_tx.send(tip.clone()).unwrap();
    }
    s.assert_quiet(3).await;

    // An older event does not lower the mark. The tip at 10 is replaced
    // again, then a late event for 5 (still on the chain) arrives: the next
    // lag still tests 10 and rescans.
    s.tip_tx
        .send(TipNotify {
            height: 10,
            header_hex: header_hex(&gone),
            reorg_from_height: None,
        })
        .unwrap();
    s.assert_quiet(4).await;
    let mut lower = tip.clone();
    lower.height = 5;
    lower.header_hex = header_hex(&chain.q.wire_header_at_height(Height(5)).unwrap());
    s.tip_tx.send(lower).unwrap();
    s.assert_quiet(5).await;
    for _ in 0..12 {
        s.tip_tx.send(tip.clone()).unwrap();
    }
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(
        sp_heights(&history),
        [9],
        "a lag after an older event rescans"
    );
}

/// When the replaced tip's header is still stored, a lag rescans from its
/// real fork, not from a guess six blocks down: the payment at 5, below
/// the fork at 7, is not sent again.
#[tokio::test]
async fn sp_lag_rescans_from_the_stored_fork_of_a_replaced_tip() {
    use crate::silent_scan::SpChain;

    let chain = SpChain::new("el-sp-lag-fork", 10, &[5, 9]);
    let mut s = sp_session(&chain.q);
    let reply = s.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await;
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(sp_heights(&history), [5, 9]);

    // A stale tip at 8 on top of 7, stored as a disconnected block's header.
    use bitcoin::hashes::Hash;
    let (fk7, _) = chain.q.header_at_height(Height(7)).unwrap().unwrap();
    let mut stale = chain.q.wire_header_at_height(Height(8)).unwrap();
    stale.nonce = stale.nonce.wrapping_add(1);
    chain
        .q
        .put_header(&rbitcoin_store::HeaderRecord {
            prev_fk: fk7,
            version: stale.version.to_consensus(),
            timestamp: stale.time,
            bits: stale.bits.to_consensus(),
            nonce: stale.nonce,
            merkle_root: stale.merkle_root.to_byte_array(),
            hash: stale.block_hash().to_byte_array(),
            size: 0,
            weight: 0,
        })
        .unwrap();
    s.tip_tx
        .send(TipNotify {
            height: 8,
            header_hex: header_hex(&stale),
            reorg_from_height: None,
        })
        .unwrap();
    s.assert_quiet(2).await;
    let tip = TipNotify {
        height: 10,
        header_hex: header_hex(&chain.q.wire_header_at_height(Height(10)).unwrap()),
        reorg_from_height: None,
    };
    for _ in 0..12 {
        s.tip_tx.send(tip.clone()).unwrap();
    }
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(
        sp_heights(&history),
        [9],
        "the rescan starts above the fork at 7"
    );
    s.assert_quiet(3).await;
}

/// A live subscription can scan past the last tip event the session handled
/// (its history scan reads the store's tip). A lag whose last handled tip is
/// still on the chain did not check the heights above it, so those are
/// scanned again: a reorg there may be among the lost events.
#[tokio::test]
async fn sp_lag_rescans_above_the_last_handled_tip() {
    use crate::silent_scan::SpChain;

    let chain = SpChain::new("el-sp-lag-above", 10, &[9]);
    let mut s = sp_session(&chain.q);
    let reply = s.ask(&[sp_subscribe_line(1, chain.sub(json!(0)))]).await;
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(sp_heights(&history), [9]);

    // The session handles a tip event for 5, below what the scan reached.
    let at = |h: u32| TipNotify {
        height: h,
        header_hex: header_hex(&chain.q.wire_header_at_height(Height(h)).unwrap()),
        reorg_from_height: None,
    };
    s.tip_tx.send(at(5)).unwrap();
    s.assert_quiet(2).await;
    for _ in 0..12 {
        s.tip_tx.send(at(5)).unwrap();
    }
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(
        sp_heights(&history),
        [9],
        "heights above the last tip are scanned again"
    );
    s.assert_quiet(3).await;
}

/// A running scan reads ahead of the steps the session has taken, past the
/// last tip event it handled. A lag can hide a reorg of those heights while
/// that tip stays on the chain, so the scan reads them again: height 9's
/// payment, which only the new chain has, is sent.
#[tokio::test]
async fn sp_lag_restarts_a_scan_that_read_past_the_last_handled_tip() {
    let paid: Vec<u32> = (0..=8).collect();
    let mut chain = crate::silent_scan::SpChain::new("el-sp-lag-scan", 10, &paid);
    let mut s = sp_session_with(&chain.q, sp_cfg_short_steps(), SP_STALL_BUF);
    let at = |q: &Query, h: u32| TipNotify {
        height: h,
        header_hex: header_hex(&q.wire_header_at_height(Height(h)).unwrap()),
        reorg_from_height: None,
    };
    s.tip_tx.send(at(&chain.q, 5)).unwrap();
    s.assert_quiet(2).await;

    let reply = s
        .ask(&[sp_subscribe_line(1, chain.sub(json!("0-10")))])
        .await;
    // The session stalls writing the first step's note. The scan has the
    // next step queued and has read heights 8 to 10 from the old chain.
    s.stall_in_first_note().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    chain.rewind(9);
    chain.extend(10, &[9]);
    for _ in 0..12 {
        s.tip_tx.send(at(&chain.q, 10)).unwrap();
    }
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(
        sp_heights(&history),
        (0..=9).collect::<Vec<u64>>(),
        "the scan reads heights 9 and 10 again from the new chain"
    );
}

/// A range scan cut short by a reorg ends at the new tip. Blocks that
/// connect inside the range before that scan finishes had no live
/// subscription to notify, so the finishing step reads them.
#[tokio::test]
async fn sp_range_scan_reads_a_block_connected_inside_the_range() {
    let chain = sp_chain_paying_every_height("el-sp-range-grow", 15);
    let mut s = sp_session_with(&chain.q, sp_cfg_short_steps(), SP_STALL_BUF);
    let reply = s
        .ask(&[sp_subscribe_line(1, chain.sub(json!("0-15")))])
        .await;
    s.stall_in_first_note().await;
    // The chain forks at 4 and its tip drops to 9. Heights 10 to 15 connect
    // again.
    s.tip_tx.send(sp_tip(9, Some(4))).unwrap();
    s.tip_tx.send(sp_tip(15, None)).unwrap();
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(sp_heights(&history), (0..=9).collect::<Vec<u64>>());
    let (rest, progress) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(progress, [1.0]);
    assert_eq!(sp_heights(&rest), (10..=15).collect::<Vec<u64>>());
    s.assert_quiet(2).await;
}

/// Past the end of a range nothing is read: the client did not ask for it.
#[tokio::test]
async fn sp_range_scan_does_not_read_past_its_end() {
    let mut chain = sp_chain_paying_every_height("el-sp-range-end", 9);
    let mut s = sp_session_with(&chain.q, sp_cfg_short_steps(), SP_STALL_BUF);
    let reply = s
        .ask(&[sp_subscribe_line(1, chain.sub(json!("0-9")))])
        .await;
    // Heights 10 to 12 connect before the scan finishes. 11 pays.
    chain.extend(12, &[11]);
    s.tip_tx.send(sp_tip(12, None)).unwrap();
    let (history, _) = sp_read_history(&mut s.client, &reply[0]["result"]).await;
    assert_eq!(sp_heights(&history), (0..=9).collect::<Vec<u64>>());
    s.assert_quiet(2).await;
}

/// A client that never reads must not hold the request. The write itself
/// returns; the connection task drops on that error.
#[tokio::test]
async fn stalled_electrum_write_is_closed() {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::AsyncWrite;

    struct PendingWriter;
    impl AsyncWrite for PendingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Pending
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Pending
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    let mut writer = PendingWriter;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        rbitcoin_electrum::server::write_line(
            &mut writer,
            json!({"jsonrpc":"2.0","id": 1, "result": null}),
            std::time::Duration::from_millis(40),
        ),
    )
    .await
    .expect("a stalled write returns before the test bound");
    let err = result.expect_err("stalled write is an error");
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
}

/// A scripthash status push that the client never reads ends the connection.
/// The push is the only write after subscribe: the chain height does not move,
/// so the periodic rescan has nothing new to send.
#[tokio::test]
async fn stalled_scripthash_push_ends_the_connection() {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    struct ScriptedRead {
        data: Vec<u8>,
        pos: usize,
    }
    impl AsyncRead for ScriptedRead {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if this.pos >= this.data.len() {
                return Poll::Pending;
            }
            let n = (this.data.len() - this.pos).min(buf.remaining());
            buf.put_slice(&this.data[this.pos..this.pos + n]);
            this.pos += n;
            Poll::Ready(Ok(()))
        }
    }

    struct StallWriter {
        got: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
        stall: std::sync::Arc<std::sync::atomic::AtomicBool>,
        wake: std::sync::Arc<tokio::sync::Notify>,
    }
    impl AsyncWrite for StallWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.stall.load(std::sync::atomic::Ordering::SeqCst) {
                return Poll::Pending;
            }
            self.got.lock().unwrap().extend_from_slice(buf);
            self.wake.notify_waiters();
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct Pair<R, W> {
        reader: R,
        writer: W,
    }
    impl<R: AsyncRead + Unpin, W: Unpin> AsyncRead for Pair<R, W> {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().reader).poll_read(cx, buf)
        }
    }
    impl<R: Unpin, W: AsyncWrite + Unpin> AsyncWrite for Pair<R, W> {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.get_mut().writer).poll_write(cx, buf)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().writer).poll_flush(cx)
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().writer).poll_shutdown(cx)
        }
    }

    let (dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let genesis = bitcoin::blockdata::constants::genesis_block(bitcoin::Network::Regtest);
    rbitcoin_query::accept_and_connect_block(
        &q,
        &params,
        rbitcoin_primitives::Height::GENESIS,
        &genesis,
        rbitcoin_consensus::Milestone::NONE,
    )
    .unwrap();
    let last = 1 + params.coinbase_maturity();
    let (_tip, _time, cbs) = rbitcoin_query::pad_empty_from(
        &q,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        last,
        1,
    );
    let q = std::sync::Arc::new(q);
    let hub = std::sync::Arc::new(
        MempoolHub::open(dir.join("mempool"), std::sync::Arc::clone(&q)).unwrap(),
    );
    hub.set_relay_enabled(true);

    let sh = electrum_scripthash_hex(&[0x51]);
    let line = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"blockchain.scripthash.subscribe\",\"params\":[\"{sh}\"]}}\n"
    );
    let stall = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let wake = std::sync::Arc::new(tokio::sync::Notify::new());
    let stream = Pair {
        reader: ScriptedRead {
            data: line.into_bytes(),
            pos: 0,
        },
        writer: StallWriter {
            got: std::sync::Arc::clone(&got),
            stall: std::sync::Arc::clone(&stall),
            wake: std::sync::Arc::clone(&wake),
        },
    };
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.write_stall = std::time::Duration::from_millis(80);
    let (tip_tx, tip_rx) = tokio::sync::broadcast::channel(1);
    let stop = ElectrumStop::new(false);
    let task = tokio::spawn(handle_client(
        stream,
        "127.0.0.1:9".parse().unwrap(),
        std::sync::Arc::clone(&q),
        std::sync::Arc::new(cfg),
        std::sync::Arc::new(params),
        tip_rx,
        Some(std::sync::Arc::clone(&hub)),
        stop,
    ));
    let _tip_tx = tip_tx;

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let notified = wake.notified();
        let buf = got.lock().unwrap().clone();
        if String::from_utf8_lossy(&buf).contains("\"id\":1") {
            break;
        }
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(
            !left.is_zero(),
            "subscribe reply must land before the push stalls"
        );
        if tokio::time::timeout(left, notified).await.is_err() {
            panic!("subscribe reply must land before the push stalls");
        }
    }
    stall.store(true, std::sync::atomic::Ordering::SeqCst);

    let tx = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint {
                txid: cbs[0],
                vout: 0,
            },
            script_sig: bitcoin::ScriptBuf::new(),
            sequence: bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50_0000_0000 - 10_000),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    hub.admit(&tx)
        .expect("mempool spend of the subscribed script");
    let joined = tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .expect("stalled push ends the connection task");
    let err = joined
        .expect("connection task")
        .expect_err("stalled push is an error");
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    assert!(
        err.to_string().contains("write timeout"),
        "the push timeout must end the task, got {err}"
    );
    let _ = dir;
}

/// `store(true)` ends a parked client without waiting out the stop poll.
#[tokio::test]
async fn client_stop_wakes_without_the_hundred_ms_poll() {
    tokio::time::pause();
    let (client, server) = tokio::io::duplex(64);
    let stop = ElectrumStop::new(false);
    let params = ChainParams::regtest();
    let (dir, q) = tmp_store();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (_tip_tx, tip_rx) = broadcast::channel(1);
    let task = tokio::spawn(handle_client(
        server,
        "127.0.0.1:9".parse().unwrap(),
        Arc::new(q),
        Arc::new(cfg),
        Arc::new(params),
        tip_rx,
        None,
        Arc::clone(&stop),
    ));
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    stop.store(true);
    tokio::time::resume();
    let joined = tokio::time::timeout(Duration::from_secs(2), task).await;
    joined
        .expect("client did not stop")
        .expect("client task")
        .expect("stop ends the client");
    drop(client);
    let _ = dir;
}

/// `shutdown` stores the stop bit before the accept task drops. The listener
/// gauge is off, not down.
#[tokio::test]
async fn shutdown_marks_the_listener_off() {
    use std::sync::atomic::AtomicU8;
    let state = Arc::new(AtomicU8::new(LISTEN_DOWN));
    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let mut cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    cfg.listen_state = Some(Arc::clone(&state));
    let (tip_tx, _) = broadcast::channel(1);
    let handle = run_electrum(cfg, Arc::new(q), params, tip_tx, None)
        .await
        .expect("listen");
    let deadline = Instant::now() + Duration::from_secs(2);
    while state.load(Ordering::SeqCst) != LISTEN_UP {
        assert!(Instant::now() < deadline, "listener did not come up");
        tokio::task::yield_now().await;
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    handle.shutdown().await;
    assert_eq!(state.load(Ordering::SeqCst), LISTEN_OFF);
}

/// Mempool verbose fields match the encoded transaction.
#[test]
fn mempool_verbose_tx_fields_match_the_encoded_tx() {
    use bitcoin::hashes::Hash;
    let (_dir, query) = tmp_store();
    let tx = bitcoin::Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint::null(),
            script_sig: bitcoin::ScriptBuf::from_bytes(vec![0x01, 0x02]),
            sequence: bitcoin::Sequence::MAX,
            witness: bitcoin::Witness::from_slice(&[b"abcd" as &[u8]]),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let raw = bitcoin::consensus::serialize(&tx);
    let txid = tx.compute_txid().to_byte_array();
    let network = bitcoin::Network::Regtest;
    let from_tx = verbose_tx_from_tx(&query, &tx, &txid, None, network);
    assert_eq!(from_tx["hex"], rbitcoin_primitives::hex_encode(&raw));
    assert_eq!(from_tx["confirmations"], 0);
    assert_eq!(from_tx["vin"][0]["sequence"], 0xffff_ffffu32);
    assert_eq!(
        from_tx["hash"].as_str().unwrap(),
        hash_hex_rev(&tx.compute_wtxid().to_byte_array())
    );
    assert_ne!(from_tx["hash"], from_tx["txid"]);

    let prev = bitcoin::Txid::from_byte_array([0x11; 32]);
    let witnessed = bitcoin::TxIn {
        previous_output: bitcoin::OutPoint {
            txid: prev,
            vout: 1,
        },
        script_sig: bitcoin::ScriptBuf::new(),
        sequence: bitcoin::Sequence::MAX,
        witness: bitcoin::Witness::from_slice(&[b"abcd" as &[u8]]),
    };
    let vin = verbose_vin(&witnessed);
    assert_eq!(vin["txinwitness"][0], "61626364");
    let bare = bitcoin::TxIn {
        previous_output: bitcoin::OutPoint {
            txid: prev,
            vout: 1,
        },
        script_sig: bitcoin::ScriptBuf::new(),
        sequence: bitcoin::Sequence::MAX,
        witness: bitcoin::Witness::new(),
    };
    assert!(verbose_vin(&bare).get("txinwitness").is_none());
}

#[test]
fn verbose_tx_prints_tx_version_unsigned() {
    use bitcoin::hashes::Hash;
    let (_dir, query) = tmp_store();
    let tx = bitcoin::Transaction {
        version: bitcoin::transaction::Version::non_standard(-1),
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![bitcoin::TxIn {
            previous_output: bitcoin::OutPoint::null(),
            script_sig: bitcoin::ScriptBuf::from_bytes(vec![0x01, 0x02]),
            sequence: bitcoin::Sequence::MAX,
            witness: bitcoin::Witness::new(),
        }],
        output: vec![bitcoin::TxOut {
            value: bitcoin::Amount::from_sat(50),
            script_pubkey: bitcoin::ScriptBuf::from_bytes(vec![0x51]),
        }],
    };
    let txid = tx.compute_txid().to_byte_array();
    let got = verbose_tx_from_tx(&query, &tx, &txid, None, bitcoin::Network::Regtest);
    assert_eq!(got["version"], 4294967295u32, "{got}");
}

mod surface_tests;

/// Any client can open connections, so connect and disconnect log at DEBUG.
/// At INFO they let an unauthenticated client fill the operator's log.
#[tokio::test]
async fn connect_and_disconnect_log_below_info() {
    use rbitcoin_log::Level;
    let (_dir, q) = tmp_store();
    let params = ChainParams::regtest();
    let (tip_tx, _) = broadcast::channel(4);
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    rbitcoin_log::capture_logs(true);
    let handle = run_electrum(cfg, Arc::new(q), params, tip_tx, None)
        .await
        .expect("listen");
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let pong = electrum_tcp_rpc(&mut stream, 1, "server.ping", json!([])).await;
    assert!(pong.get("error").is_none(), "{pong}");
    drop(stream);
    let mut logs = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !logs
        .iter()
        .any(|(_, m): &(Level, String)| m.starts_with("electrum: disconnect"))
    {
        assert!(Instant::now() < deadline, "no disconnect line: {logs:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
        logs.extend(rbitcoin_log::take_logs());
    }
    rbitcoin_log::capture_logs(false);
    handle.shutdown().await;
    let lines: Vec<_> = logs
        .iter()
        .filter(|(_, m)| {
            m.starts_with("electrum: connect") || m.starts_with("electrum: disconnect")
        })
        .collect();
    assert_eq!(lines.len(), 2, "{logs:?}");
    assert!(lines.iter().all(|(l, _)| *l == Level::Debug), "{lines:?}");
}

/// A client causes any socket error by closing or resetting, so that end logs
/// at DEBUG. A dispatch that panicked is this side's fault and stays at WARN.
#[tokio::test]
async fn panicked_electrum_disconnect_logs_at_warn() {
    use rbitcoin_log::Level;
    let peer: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
    let joined = tokio::spawn(async { panic!("handler bug") })
        .await
        .expect_err("the task panicked");
    rbitcoin_log::capture_logs(true);
    rbitcoin_electrum::server::log_disconnect(peer, &Ok(()));
    rbitcoin_electrum::server::log_disconnect(peer, &Err(std::io::ErrorKind::UnexpectedEof.into()));
    rbitcoin_electrum::server::log_disconnect(peer, &Err(std::io::Error::other(joined)));
    let levels: Vec<Level> = rbitcoin_log::take_logs()
        .into_iter()
        .map(|(l, _)| l)
        .collect();
    rbitcoin_log::capture_logs(false);
    assert_eq!(levels, [Level::Debug, Level::Debug, Level::Warn]);
}

#[tokio::test]
async fn transaction_get_unknown_txid_reports_core_not_found() {
    let (_dir, q) = tmp_store();
    let q = Arc::new(q);
    let params = ChainParams::regtest();
    let cfg = ElectrumConfig::for_params("127.0.0.1:0".parse().unwrap(), &params);
    let (handle, mut stream) = electrum_tcp_client(&q, cfg, None).await;
    let missing = "2222222222222222222222222222222222222222222222222222222222222222";
    let reply = electrum_tcp_rpc(
        &mut stream,
        1,
        "blockchain.transaction.get",
        json!([missing, true]),
    )
    .await;
    assert_eq!(reply["jsonrpc"], "2.0");
    assert_eq!(reply["id"], 1);
    assert_eq!(reply["error"]["code"], 2);
    assert_eq!(
        reply["error"]["message"],
        "No such mempool or blockchain transaction. Use gettransaction for wallet transactions."
    );
    handle.shutdown().await;
}
