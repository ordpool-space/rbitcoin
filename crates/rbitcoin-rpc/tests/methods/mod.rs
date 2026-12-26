use rbitcoin_consensus::testutil::{
    op_true_script, regtest_genesis, seal_merkle, tx_in, tx_in_max, tx_in_out_max, tx_in_out_rbf,
    tx_in_rbf, tx_out, tx_v2,
};

fn rpc_ok(ctx: &RpcContext, method: &str, params: impl Into<RpcParams>) -> Value {
    dispatch(ctx, method, params).unwrap()
}

fn rpc_ok0(ctx: &RpcContext, method: &str) -> Value {
    dispatch(ctx, method, vec![]).unwrap()
}

fn rpc_err(ctx: &RpcContext, method: &str, params: impl Into<RpcParams>) -> Value {
    dispatch(ctx, method, params).unwrap_err()
}

use crate::Admit;
use bitcoin::consensus::{deserialize, encode::serialize_hex};
use bitcoin::hashes::Hash;
use bitcoin::{Block, BlockHash, ScriptBuf, Transaction};
use rbitcoin_net::MempoolHub;
use rbitcoin_primitives::Network;
use rbitcoin_query::Query;
use rbitcoin_rpc::methods::chain::*;
use rbitcoin_rpc::methods::mempool::*;
use rbitcoin_rpc::methods::mine::*;
use rbitcoin_rpc::methods::rest::dispatch_rest;
use rbitcoin_rpc::methods::*;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bitcoin::{Address, Amount, Network as BtcNetwork, Txid};
use rbitcoin_primitives::Height;

use bitcoin::absolute::LockTime;
use bitcoin::consensus::encode::serialize;
use bitcoin::transaction::Version as TxVersion;
use bitcoin::{OutPoint, Sequence, TxIn, TxOut, Witness};
use rbitcoin_net::{PeerConnType, PeerHub};
use rbitcoin_store::testutil::TempDir;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::str::FromStr;
use std::time::Duration;

use rbitcoin_consensus::testutil::op_true_out;

fn mature_ctx() -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    ctx_from_mature_pad(300_000_000)
}

fn gen_one(ctx: &RpcContext) -> Value {
    rpc_ok(ctx, "generate", vec![json!(1)])
}

fn assert_rest_ok(status: axum::http::StatusCode, body: &str) {
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
}

fn assert_rest_not_found(status: axum::http::StatusCode, body: &str) {
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND, "{body}");
}

fn send_raw_ok(ctx: &RpcContext, hex: &str) -> Value {
    rpc_ok(ctx, "sendrawtransaction", vec![json!(hex)])
}

fn assert_err_code(
    ctx: &RpcContext,
    method: &str,
    params: impl Into<RpcParams>,
    code: i64,
) -> Value {
    let err = dispatch(ctx, method, params).unwrap_err();
    assert_eq!(err["code"], code, "{method}: {err}");
    err
}

fn ctx_empty() -> (RpcContext, TempDir) {
    let dir = TempDir::labeled("rpc-meth").expect("temp dir");
    let ctx = open_ctx(&dir);
    (ctx, dir)
}

fn open_ctx(dir: &TempDir) -> RpcContext {
    let chain = Arc::new(rbitcoin_net::testutil::regtest_hub(
        Query::open_or_create_tiny(dir.join("store")).unwrap(),
    ));
    let q = Arc::clone(&chain.query);
    let mp =
        MempoolHub::open_with_weight(dir.join("mempool"), Arc::clone(&q), 300_000_000).unwrap();
    mp.set_relay_enabled(true);
    RpcContext {
        query: q,
        mempool: mp,
        network: Network::Regtest,
        start: Instant::now() - Duration::from_secs(42),
        stop: rbitcoin_rpc::methods::StopFlag::new(false),
        subversion: rbitcoin_primitives::rbitcoin_subversion(
            env!("CARGO_PKG_VERSION"),
            &["testnode0"],
        )
        .unwrap(),
        regtest: None,
        peers: rbitcoin_net::PeerHub::new(),
        chain,
        addrman: Arc::new(std::sync::Mutex::new(rbitcoin_net::AddrMan::default())),

        logpath: String::new(),
        active: Arc::new(std::sync::Mutex::new(RpcActive::default())),

        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    }
}

/// The server's split (`exec_one_async`): a request-task method runs
/// `dispatch_tip_connect` on a runtime, a tip wait runs in `rpc_post`, and
/// every other method runs `dispatch`.
fn dispatch(ctx: &RpcContext, method: &str, params: impl Into<RpcParams>) -> Result<Value, Value> {
    if matches!(
        method,
        "waitforblock" | "waitforblockheight" | "waitfornewblock"
    ) {
        return http_tip_wait(ctx, method, params.into());
    }
    if !request_task_method(method) {
        return rbitcoin_rpc::methods::dispatch(ctx, method, params);
    }
    let ctx = Arc::new(ctx_shared(ctx));
    request_task_runtime().block_on(dispatch_tip_connect(&ctx, method, params.into()))
}

fn http_tip_wait(ctx: &RpcContext, method: &str, params: RpcParams) -> Result<Value, Value> {
    let params = match params.named {
        None => Value::Array(params.pos),
        Some(mut named) => {
            named.insert("args".into(), Value::Array(params.pos));
            Value::Object(named)
        }
    };
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let state = crate::server::gbt_app(Arc::new(ctx_shared(ctx)));
    let mut reply: Value = request_task_runtime().block_on(async {
        let response = rbitcoin_rpc::server::rpc_post(
            axum::extract::State(state),
            axum::extract::Request::new(axum::body::Body::from(body.to_string())),
        )
        .await;
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json-rpc reply")
    });
    match reply["error"].take() {
        Value::Null => Ok(reply["result"].take()),
        err => Err(err),
    }
}

fn request_task_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    })
}

/// Genesis plus empty blocks `1..=102` (genesis time + 600s). `collect_coinbases`
/// does not change those block bytes, so the height-102 mempool tests share one pad.
struct Empty102Pad {
    store: std::path::PathBuf,
    _dir: TempDir,
    coinbases: Vec<Txid>,
}

fn empty_102_pad() -> &'static Empty102Pad {
    use std::sync::OnceLock;
    static PAD: OnceLock<Empty102Pad> = OnceLock::new();
    PAD.get_or_init(|| {
        let (ctx, dir) = ctx_empty();
        let params = rbitcoin_consensus::ChainParams::regtest();
        let genesis = regtest_genesis();
        rbitcoin_query::accept_and_connect_block(
            &ctx.query,
            &params,
            Height::GENESIS,
            &genesis,
            rbitcoin_consensus::Milestone::NONE,
        )
        .unwrap();
        let (_tip, _time, coinbases) = rbitcoin_query::pad_empty_from(
            &ctx.query,
            &params,
            genesis.block_hash(),
            genesis.header.time,
            1,
            102,
            2,
        );
        ctx.query.flush().expect("flush empty-102 pad");
        Empty102Pad {
            store: dir.path().join("store"),
            _dir: dir,
            coinbases,
        }
    })
}

fn ctx_from_empty_102() -> (RpcContext, TempDir, Vec<Txid>) {
    let dir = TempDir::labeled("rpc-meth").expect("temp dir");
    let dest = dir.path().join("store");
    rbitcoin_store::testutil::copy_store_tree(&empty_102_pad().store, &dest);
    let ctx = open_ctx(&dir);
    ctx.query.flush().expect("flush empty-102 copy");
    assert_eq!(ctx.query.tip_height(), Some(Height(102)));
    (ctx, dir, empty_102_pad().coinbases.clone())
}

fn named(obj: Value) -> RpcParams {
    RpcParams::named(obj.as_object().cloned().expect("object"))
}

#[allow(clippy::cognitive_complexity)] // one fixture, many decode arms
#[test]
fn decode_rpc_subset() {
    use bitcoin::consensus::encode::serialize_hex;

    let (ctx, _dir) = ctx_empty();
    let help = rpc_ok0(&ctx, "help");
    let help_text = help.as_str().unwrap();
    for name in ["decoderawtransaction", "decodescript", "validateaddress"] {
        assert!(help_text.lines().any(|l| l == name), "help missing {name}");
    }

    let script_sig = op_true_script();
    let legacy = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([1; 32]),
                vout: 0,
            },
            script_sig: script_sig.clone(),
            sequence: Sequence::MAX,
            witness: Witness::new(),
        }],
        output: vec![op_true_out(50_000)],
    };
    let legacy_hex = serialize_hex(&legacy);
    let dec = rpc_ok(&ctx, "decoderawtransaction", vec![json!(legacy_hex)]);
    assert_eq!(dec["version"], json!(2));
    assert_eq!(dec["vin"][0]["vout"], json!(0));
    assert_eq!(
        dec["vin"][0]["scriptSig"]["hex"],
        json!(rbitcoin_primitives::hex_encode(script_sig.as_bytes()))
    );
    assert!(dec["vin"][0]["scriptSig"]["asm"]
        .as_str()
        .unwrap()
        .contains("1"));
    assert_eq!(dec["vout"][0]["scriptPubKey"]["type"], json!("nonstandard"));
    assert!(dec["size"].as_u64().unwrap() > 0);
    assert!(dec["weight"].as_u64().unwrap() > 0);
    assert!(dec.get("vin").unwrap()[0].get("txinwitness").is_none());

    let extra = dispatch(
        &ctx,
        "decoderawtransaction",
        vec![json!(format!("{legacy_hex}00"))],
    )
    .unwrap_err();
    assert_eq!(extra["code"], ERR_DESERIALIZATION);
    assert_eq!(extra["message"], json!("TX decode failed"));

    let mut wit = Witness::new();
    wit.push([0xAAu8]);
    let witness_tx = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: Txid::from_byte_array([2; 32]),
                vout: 1,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::MAX,
            witness: wit,
        }],
        output: vec![op_true_out(1_000)],
    };
    let wit_hex = serialize_hex(&witness_tx);
    let wit_ok = dispatch(
        &ctx,
        "decoderawtransaction",
        vec![json!(wit_hex.clone()), json!(true)],
    )
    .unwrap();
    assert_eq!(wit_ok["vin"][0]["txinwitness"], json!(["aa"]));
    let wit_forced = dispatch(
        &ctx,
        "decoderawtransaction",
        vec![json!(wit_hex), json!(false)],
    )
    .unwrap_err();
    assert_eq!(wit_forced["code"], ERR_DESERIALIZATION);
    assert_eq!(wit_forced["message"], json!("TX decode failed"));

    let p2wpkh = Address::from_str("bcrt1qw508d6qejxtdg4y5r3zarvary0c5xw7kygt080")
        .unwrap()
        .require_network(BtcNetwork::Regtest)
        .unwrap();
    let spk_hex = rbitcoin_primitives::hex_encode(p2wpkh.script_pubkey().as_bytes());
    let script = rpc_ok(&ctx, "decodescript", vec![json!(spk_hex.clone())]);
    assert_eq!(script["type"], json!("witness_v0_keyhash"));
    assert_eq!(script["address"], json!(p2wpkh.to_string()));
    assert!(script.get("hex").is_none(), "{script}");
    assert!(script.get("p2sh").is_some(), "{script}");
    assert!(script.get("segwit").is_none());

    let op_true = rpc_ok(&ctx, "decodescript", vec![json!("51")]);
    assert_eq!(op_true["type"], json!("nonstandard"));
    assert!(op_true.get("address").is_none());

    let valid = rpc_ok(&ctx, "validateaddress", vec![json!(p2wpkh.to_string())]);
    assert_eq!(valid["isvalid"], json!(true));
    assert_eq!(valid["address"], json!(p2wpkh.to_string()));
    assert_eq!(valid["scriptPubKey"], json!(spk_hex));
    assert_eq!(valid["isscript"], json!(false));
    assert_eq!(valid["iswitness"], json!(true));
    assert_eq!(valid["witness_version"], json!(0));
    assert!(valid["witness_program"].as_str().unwrap().len() == 40);
    assert!(valid.get("error_locations").is_none());

    let p2sh = dispatch(
        &ctx,
        "validateaddress",
        vec![json!("2MzQwSSnBHWHqSAqtTVQ6v47XtaisrJa1Vc")],
    )
    .unwrap();
    assert_eq!(p2sh["isvalid"], json!(true));
    assert_eq!(p2sh["isscript"], json!(true));
    assert_eq!(p2sh["iswitness"], json!(false));

    let junk = rpc_ok(&ctx, "validateaddress", vec![json!("not-an-address")]);
    assert_eq!(junk, json!({"isvalid": false}));

    let mainnet = dispatch(
        &ctx,
        "validateaddress",
        vec![json!("bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4")],
    )
    .unwrap();
    assert_eq!(mainnet, json!({"isvalid": false}));

    let p2tr_spk = ScriptBuf::from_bytes(
        rbitcoin_primitives::hex_decode(
            "512079be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
        )
        .unwrap(),
    );
    let p2tr = Address::from_script(&p2tr_spk, BtcNetwork::Regtest).expect("p2tr address");
    let tr = rpc_ok(&ctx, "validateaddress", vec![json!(p2tr.to_string())]);
    assert_eq!(tr["isscript"], json!(true), "{tr}");
    assert_eq!(tr["iswitness"], json!(true));
    assert_eq!(tr["witness_version"], json!(1));

    let p2a_spk = ScriptBuf::from_bytes(vec![0x51, 0x02, 0x4e, 0x73]);
    let p2a = Address::from_script(&p2a_spk, BtcNetwork::Regtest).expect("p2a address");
    let anchor = rpc_ok(&ctx, "validateaddress", vec![json!(p2a.to_string())]);
    assert_eq!(anchor["isscript"], json!(true), "{anchor}");
    assert_eq!(anchor["iswitness"], json!(true));
    assert!(anchor.get("witness_version").is_none(), "{anchor}");
    assert!(anchor.get("witness_program").is_none(), "{anchor}");

    let v16 = "bcrt1sx6p8njlx7h9mc2agz4yg82dzne23050ncq72cneeecez2pst8mahn8xecsf8g6hzx94420";
    let program =
        "368279cbe6f5cbbc2ba8154883a9a29e5517d1f3c03cac4f39ce3225060b3efb799cd9c412746ae2";
    let unknown = rpc_ok(&ctx, "validateaddress", vec![json!(v16)]);
    assert_eq!(
        unknown,
        json!({
            "isvalid": true,
            "address": v16,
            "scriptPubKey": format!("6028{program}"),
            "iswitness": true,
            "witness_version": 16,
            "witness_program": program,
        })
    );

    assert_err_code(&ctx, "createrawtransaction", vec![], ERR_METHOD_NOT_FOUND);
}

const G_X: &str = "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
const G_Y: &str = "483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8";

#[test]
fn decodescript_desc_and_script_types_match_core() {
    let ff = "ff".repeat(32);
    let key = format!("02{G_X}");
    let push_key = format!("21{key}");
    let hybrid = format!("06{G_X}{G_Y}");
    let desc_rows: Vec<(String, String)> = vec![
        (
            "0014751e76e8199196d454941c45d1b3a323f1433bd6".into(),
            "addr(bcrt1qw508d6qejxtdg4y5r3zarvary0c5xw7kygt080)#8pk5s7ya".into(),
        ),
        (
            "76a914751e76e8199196d454941c45d1b3a323f1433bd688ac".into(),
            "addr(mrCDrCybB6J1vRfbwM5hemdJz73FwDBC8r)#wdmryvnu".into(),
        ),
        (
            "a914751e76e8199196d454941c45d1b3a323f1433bd687".into(),
            "addr(2N3vVYSK5XRgVSGWy21PnsRmBUywSQNdCsf)#zknva3nk".into(),
        ),
        (
            format!("0020{G_X}"),
            "addr(bcrt1q0xlxvlhemja6c4dqv22uapctqupfhlxm9h8z3k2e72q4k9hcz7vqjsgj9x)#7tlcs788"
                .into(),
        ),
        (format!("5120{G_X}"), format!("rawtr({G_X})#xsjqcczm")),
        (
            format!("5120{ff}"),
            "addr(bcrt1plllllllllllllllllllllllllllllllllllllllllllllllllllse0lp4e)#f6jd6wfe"
                .into(),
        ),
        (format!("{push_key}ac"), format!("pk({key})#gn28ywm7")),
        (
            format!("4104{G_X}{G_Y}ac"),
            format!("pk(04{G_X}{G_Y})#fsjyjr2x"),
        ),
        (format!("2103{ff}ac"), format!("pk(03{ff})#3se6jdc6")),
        (
            format!("41{hybrid}ac"),
            format!("raw(41{hybrid}ac)#qhj9gd8d"),
        ),
        (
            format!("4107{G_X}{G_Y}ac"),
            format!("raw(4107{G_X}{G_Y}ac)#z2cdvzds"),
        ),
        (
            format!("52{push_key}2103{G_X}52ae"),
            format!("multi(2,{key},03{G_X})#lex50jse"),
        ),
        (
            format!("51{}0111ae", push_key.repeat(17)),
            format!("multi(1,{})#58a7llg3", vec![key.as_str(); 17].join(",")),
        ),
        (
            format!("5141{hybrid}51ae"),
            format!("raw(5141{hybrid}51ae)#q4j8lzl0"),
        ),
        (
            format!("514107{G_X}{G_Y}51ae"),
            format!("raw(514107{G_X}{G_Y}51ae)#tlfhm7k4"),
        ),
        (
            format!("53{push_key}{push_key}52ae"),
            format!("raw(53{push_key}{push_key}52ae)#lgpsxqz8"),
        ),
        ("51024e73".into(), "addr(bcrt1pfeesnyr2tx)#swxgse0y".into()),
        ("5202abcd".into(), "addr(bcrt1z40xsz44l6p)#pj7n4prx".into()),
        ("51".into(), "raw(51)#8lvh9jxk".into()),
        ("6a04deadbeef".into(), "raw(6a04deadbeef)#uxzjket7".into()),
    ];
    let (mut ctx, _dir) = ctx_empty();
    for (hex, desc) in &desc_rows {
        let script = rpc_ok(&ctx, "decodescript", vec![json!(hex)]);
        assert_eq!(script["desc"], json!(desc), "{hex}");
    }

    let keys = |n: usize| push_key.repeat(n);
    let program = |version: &str, len: usize| format!("{version}{len:02x}{}", "ab".repeat(len));
    let type_rows: Vec<(String, &str)> = vec![
        // multisig
        ("5101ab51ae".into(), "nonstandard"),
        (format!("51{push_key}aeae"), "nonstandard"),
        (format!("51{push_key}0101ae"), "nonstandard"),
        (format!("514c{push_key}51ae"), "multisig"),
        (format!("51{}0111ae", keys(17)), "multisig"),
        (format!("51{}0114ae", keys(20)), "multisig"),
        (format!("51{}0115ae", keys(21)), "nonstandard"),
        (format!("0111{}0111ae", keys(17)), "multisig"),
        (format!("514106{G_X}{G_Y}51ae"), "multisig"),
        // witness programs
        (program("00", 2), "nonstandard"),
        (program("00", 21), "nonstandard"),
        (program("00", 40), "nonstandard"),
        (program("00", 20), "witness_v0_keyhash"),
        (program("00", 32), "witness_v0_scripthash"),
        (program("51", 2), "witness_unknown"),
        ("51024e73".into(), "anchor"),
        (program("60", 40), "witness_unknown"),
        (program("51", 41), "nonstandard"),
        // pubkey
        (format!("2102{G_X}ac"), "pubkey"),
        (format!("2103{ff}ac"), "pubkey"),
        (format!("4104{G_X}{G_Y}ac"), "pubkey"),
        (format!("4106{G_X}{G_Y}ac"), "pubkey"),
        (format!("4107{G_X}{G_Y}ac"), "pubkey"),
        (format!("2100{G_X}ac"), "nonstandard"),
        (format!("2105{G_X}ac"), "nonstandard"),
        (format!("2104{G_X}ac"), "nonstandard"),
        (format!("4102{G_X}{G_Y}ac"), "nonstandard"),
        (format!("4c2102{G_X}ac"), "nonstandard"),
        // nulldata
        ("6a".into(), "nulldata"),
        ("6a0051504f60".into(), "nulldata"),
        ("6a4c01cd".into(), "nulldata"),
        (format!("6a4c64{}", "ab".repeat(100)), "nulldata"),
        ("6a4d0100ab".into(), "nulldata"),
        ("6a4e01000000ab".into(), "nulldata"),
        (format!("6a4d0902{}", "ab".repeat(521)), "nulldata"),
        ("6a61".into(), "nonstandard"),
        ("6aac".into(), "nonstandard"),
        ("6a6a".into(), "nonstandard"),
        ("6a01abac".into(), "nonstandard"),
        ("6a01".into(), "nonstandard"),
        ("6a4c".into(), "nonstandard"),
        ("6a4d0500ab".into(), "nonstandard"),
        ("6a4e05000000ab".into(), "nonstandard"),
    ];
    for (hex, ty) in &type_rows {
        let script = rpc_ok(&ctx, "decodescript", vec![json!(hex)]);
        assert_eq!(script["type"], json!(ty), "{hex}");
    }

    ctx.network = Network::Mainnet;
    let mainnet = dispatch(
        &ctx,
        "decodescript",
        vec![json!("0014751e76e8199196d454941c45d1b3a323f1433bd6")],
    )
    .unwrap();
    assert_eq!(
        mainnet["desc"],
        json!("addr(bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4)#uyjndxcw")
    );
}

#[test]
fn getorphantxs_is_hidden_and_lists_parked() {
    let (ctx, _dir) = ctx_empty();
    let help_all = rpc_ok0(&ctx, "help");
    let s = help_all.as_str().unwrap();
    assert!(
        !s.lines().any(|l| l == "getorphantxs"),
        "getorphantxs must stay hidden from help()"
    );
    let one = rpc_ok(&ctx, "help", vec![json!("getorphantxs")]);
    let one_s = one.as_str().unwrap();
    assert!(one_s.contains("getorphantxs"));
    assert!(!one_s.contains("unknown command: getorphantxs"));

    let empty = rpc_ok0(&ctx, "getorphantxs");
    assert_eq!(empty, json!([]));

    let bool_err = assert_err_code(&ctx, "getorphantxs", vec![json!(true)], ERR_TYPE_ERROR);
    assert!(bool_err["message"]
        .as_str()
        .unwrap()
        .contains("Verbosity was boolean but only integer allowed"));
    let bad = assert_err_code(&ctx, "getorphantxs", vec![json!(-1)], ERR_INVALID_PARAMETER);
    assert!(bad["message"]
        .as_str()
        .unwrap()
        .contains("Invalid verbosity value -1"));

    let mp = &ctx.mempool;
    let tx = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([9u8; 32]), 0)],
        vec![op_true_out(1_000)],
    );
    let err = mp
        .admit_from(&tx, rbitcoin_net::TxOrigin::Relay(Some(3)))
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_net::AcceptError::Orphaned { .. }),
        "{err}"
    );
    let ids = rpc_ok0(&ctx, "getorphantxs");
    let txid = hash_hex_display(&tx.compute_txid().to_byte_array());
    assert_eq!(ids, json!([txid]));
    let v1 = rpc_ok(&ctx, "getorphantxs", vec![json!(1)]);
    assert_eq!(v1[0]["txid"], json!(txid));
    assert_eq!(v1[0]["from"], json!([3]));
    assert_eq!(v1[0]["vsize"], tx.vsize());
    assert_eq!(v1[0]["vsize_bip141"], tx.vsize());
    assert!(v1[0].get("vsize_adjusted").is_none());
    assert!(v1[0].get("hex").is_none());
    let v2 = rpc_ok(&ctx, "getorphantxs", vec![json!(2)]);
    assert!(v2[0]["hex"].as_str().unwrap().len() > 20);
}

/// Filter header in display (reversed) order, as `getblockfilter` prints it.
fn filter_header_hex(filter_hex: &str, parent_header_hex: &str) -> String {
    use bitcoin::bip158::{BlockFilter, FilterHeader};
    let parent: FilterHeader = parent_header_hex.parse().unwrap();
    let filter = BlockFilter::new(&rbitcoin_primitives::hex_decode(filter_hex).unwrap());
    filter.filter_header(&parent).to_string()
}

#[test]
fn getindexinfo_lists_the_basic_filter_index_when_enabled() {
    let (ctx, _dir, _hub) = mature_ctx();
    ctx.query.set_sh_index_enabled(false);
    let tip = rpc_ok0(&ctx, "getblockcount");
    let name = json!("basic block filter index");

    let off = rpc_ok0(&ctx, "getindexinfo");
    assert_eq!(
        off,
        json!({ "txindex": { "synced": true, "best_block_height": tip } })
    );
    assert_eq!(rpc_ok(&ctx, "getindexinfo", vec![name.clone()]), json!({}));

    ctx.query.set_block_filter_index(true).unwrap();
    let empty = rpc_ok0(&ctx, "getindexinfo");
    assert_eq!(
        empty["basic block filter index"],
        json!({ "synced": false, "best_block_height": 0 }),
        "{empty}"
    );

    // Seal every height up to the tip, parents first, as the index builder commits them.
    let tip_height = u32::try_from(tip.as_u64().unwrap()).unwrap();
    for h in 0..=tip_height {
        let hash = rpc_ok(&ctx, "getblockhash", vec![json!(h)]);
        let f = rpc_ok(&ctx, "getblockfilter", vec![hash]);
        let body = rbitcoin_primitives::hex_decode(f["filter"].as_str().unwrap()).unwrap();
        let fk = ctx
            .query
            .store()
            .confirmed
            .get(Height(h))
            .unwrap()
            .expect("best-chain header");
        let sealed = ctx
            .query
            .commit_window_filters(h, &[(bitcoin::bip158::BlockFilter::new(&body), fk)])
            .unwrap();
        assert_eq!(sealed, 1, "height {h}");
    }
    let built = json!({ "synced": true, "best_block_height": tip });
    let all = rpc_ok0(&ctx, "getindexinfo");
    assert_eq!(all["basic block filter index"], built, "{all}");
    assert_eq!(all["txindex"]["best_block_height"], tip);
    assert_eq!(
        rpc_ok(&ctx, "getindexinfo", vec![name]),
        json!({ "basic block filter index": built })
    );
    assert_eq!(
        rpc_ok(&ctx, "getindexinfo", vec![json!("txindex")]),
        json!({ "txindex": { "synced": true, "best_block_height": tip } })
    );
}

fn scripthash_index_info(ctx: &RpcContext) -> Value {
    let named = rpc_ok(ctx, "getindexinfo", vec![json!("scripthashindex")]);
    named["scripthashindex"].clone()
}

/// Scripthash index visibility, queued write-behind tip sync, trailing blocks
/// connected while disabled, and frozen/degraded refusal on one chain.
#[test]
fn getindexinfo_scripthash_index_lifecycle() {
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    rpc_ok(&ctx, "generate", vec![json!(3)]);
    let tip = rpc_ok0(&ctx, "getblockcount");
    let txindex = json!({ "synced": true, "best_block_height": tip });
    let name = json!("scripthashindex");

    ctx.query.set_sh_index_enabled(false);
    assert_eq!(rpc_ok0(&ctx, "getindexinfo"), json!({ "txindex": txindex }));
    assert_eq!(rpc_ok(&ctx, "getindexinfo", vec![name.clone()]), json!({}));

    ctx.query.set_sh_index_enabled(true);
    let built = json!({ "synced": true, "best_block_height": tip });
    assert_eq!(
        rpc_ok0(&ctx, "getindexinfo"),
        json!({ "txindex": txindex, "scripthashindex": built })
    );
    assert_eq!(
        rpc_ok(&ctx, "getindexinfo", vec![name]),
        json!({ "scripthashindex": built })
    );
    assert_eq!(
        rpc_ok(&ctx, "getindexinfo", vec![json!("txindex")]),
        json!({ "txindex": txindex })
    );

    // Queued write-behind at height 4 is synced before durable flush.
    let block = dispatch(
        &ctx,
        "generateblock",
        vec![json!("raw(51)"), json!([]), json!(false)],
    )
    .unwrap();
    assert_eq!(
        rpc_ok(&ctx, "submitblock", vec![block["hex"].clone()]),
        Value::Null
    );
    assert_eq!(rpc_ok0(&ctx, "getblockcount"), json!(4));
    assert_eq!(
        ctx.query.sh_indexed_through_height(),
        Some(3),
        "height 4 is still queued"
    );
    assert_eq!(
        scripthash_index_info(&ctx),
        json!({ "synced": true, "best_block_height": 4 })
    );

    // Blocks connected while disabled leave scripthash trailing behind txindex.
    ctx.query.set_sh_index_enabled(false);
    rpc_ok(&ctx, "generate", vec![json!(2)]);
    ctx.query.set_sh_index_enabled(true);
    let tip6 = rpc_ok0(&ctx, "getblockcount");
    let all = rpc_ok0(&ctx, "getindexinfo");
    assert_eq!(
        all["scripthashindex"],
        json!({ "synced": false, "best_block_height": 3 }),
        "{all}"
    );
    assert_eq!(
        all["txindex"],
        json!({ "synced": true, "best_block_height": tip6 })
    );

    // Frozen and degraded readers refuse reads: not synced, height 0.
    let refused = json!({ "synced": false, "best_block_height": 0 });
    let unlink_batch = ctx.query.freeze_sh_readers();
    assert_eq!(scripthash_index_info(&ctx), refused, "frozen");
    drop(unlink_batch);
    assert!(ctx.query.sh_degraded());
    assert_eq!(scripthash_index_info(&ctx), refused, "degraded");

    // Direct IBD indexes scripthash only at the tip finalize: no rows yet, not even at genesis.
    let dir = TempDir::labeled("rpc-gen").expect("temp dir");
    let hub = open_regtest_hub(
        dir.join("store"),
        rbitcoin_consensus::ChainParams::regtest(),
    );
    hub.query.enter_direct_index_mode().unwrap();
    hub.ensure_genesis().unwrap();
    let (ctx, _dir, _hub) = regtest_ctx(dir, hub, 300_000_000, true);
    let empty = json!({ "synced": false, "best_block_height": 0 });
    assert_eq!(rpc_ok0(&ctx, "getblockcount"), json!(0));
    assert_eq!(scripthash_index_info(&ctx), empty, "genesis");
    rpc_ok(&ctx, "generate", vec![json!(3)]);
    assert_eq!(scripthash_index_info(&ctx), empty, "three blocks on");
}

#[test]
fn getblockfilter_rebuilds_unsealed_and_chains_from_a_sealed_parent() {
    use bitcoin::bip158::BlockFilter;

    let (ctx, _dir, hub) = mature_ctx();
    ctx.query.set_block_filter_index(true).unwrap();
    assert_eq!(ctx.query.filter_index_next(), Some(0));

    let missing = assert_err_code(
        &ctx,
        "getblockfilter",
        vec![json!("11".repeat(32))],
        ERR_INVALID_ADDRESS_OR_KEY,
    );
    assert_eq!(missing["message"], "Block not found");

    let tip = rpc_ok0(&ctx, "getbestblockhash");
    let behind = assert_err_code(&ctx, "getblockfilter", vec![tip], ERR_MISC);
    assert_eq!(
        behind["message"],
        "Filter not found. Block filters are still in the process of being indexed."
    );

    let genesis = rpc_ok(&ctx, "getblockhash", vec![json!(0)]);
    let height1 = rpc_ok(&ctx, "getblockhash", vec![json!(1)]);
    let height2 = rpc_ok(&ctx, "getblockhash", vec![json!(2)]);
    let g = rpc_ok(&ctx, "getblockfilter", vec![genesis.clone()]);
    assert_eq!(
        g["header"], "485e301e4509d7f0d954bf5b529f3ecef68c5191fd0e635f775c1d0266dc5a2b",
        "regtest genesis filter header in Core display order (#2355)"
    );
    let zero = "00".repeat(32);
    assert_eq!(
        g["header"],
        json!(filter_header_hex(g["filter"].as_str().unwrap(), &zero)),
        "genesis filter header chains from the zero prev-header"
    );
    let gap = rpc_err(&ctx, "getblockfilter", vec![height1.clone()]);
    assert_eq!(
        gap["message"],
        "Filter not found. Block filters are still in the process of being indexed.",
        "{gap}"
    );

    let body = rbitcoin_primitives::hex_decode(g["filter"].as_str().unwrap()).unwrap();
    let fk = ctx
        .query
        .store()
        .confirmed
        .get(Height(0))
        .unwrap()
        .expect("genesis header");
    assert_eq!(
        ctx.query
            .commit_window_filters(0, &[(BlockFilter::new(&body), fk)])
            .unwrap(),
        1
    );
    let one = rpc_ok(&ctx, "getblockfilter", vec![height1]);
    assert_eq!(
        one["header"],
        json!(filter_header_hex(
            one["filter"].as_str().unwrap(),
            g["header"].as_str().unwrap(),
        )),
        "height 1 is built once its parent filter header is sealed, got {one}"
    );
    let still = rpc_err(&ctx, "getblockfilter", vec![height2.clone()]);
    assert_eq!(
        still["message"],
        "Filter not found. Block filters are still in the process of being indexed.",
        "{still}"
    );

    // Height 3's parent is height 2. Invalidating height 2 leaves both stale,
    // forked from height 1, whose filter is not sealed yet.
    let height3 = rpc_ok(&ctx, "getblockhash", vec![json!(3)]);
    rpc_ok(&ctx, "invalidateblock", vec![height2.clone()]);
    let stale_gap = rpc_err(&ctx, "getblockfilter", vec![height3.clone()]);
    assert_eq!(
        stale_gap["message"],
        "Filter not found. Block filters are still in the process of being indexed.",
        "{stale_gap}"
    );

    let one_body = rbitcoin_primitives::hex_decode(one["filter"].as_str().unwrap()).unwrap();
    let one_fk = ctx
        .query
        .store()
        .confirmed
        .get(Height(1))
        .unwrap()
        .expect("height 1 header");
    assert_eq!(
        ctx.query
            .commit_window_filters(1, &[(BlockFilter::new(&one_body), one_fk)])
            .unwrap(),
        1
    );
    let stale_two = rpc_ok(&ctx, "getblockfilter", vec![height2]);
    assert_eq!(
        stale_two["header"],
        json!(filter_header_hex(
            stale_two["filter"].as_str().unwrap(),
            one["header"].as_str().unwrap(),
        )),
        "a stale block builds from its sealed best-chain parent, got {stale_two}"
    );
    let stale_three = rpc_ok(&ctx, "getblockfilter", vec![height3.clone()]);
    assert_eq!(
        stale_three["header"],
        json!(filter_header_hex(
            stale_three["filter"].as_str().unwrap(),
            stale_two["header"].as_str().unwrap(),
        )),
        "a stale grandchild walks back to the sealed fork point, got {stale_three}"
    );
    // Height 3 is the tip of a two-block stale branch. A bound of two
    // rebuilds both and gives the RPC answer. A bound of one or zero is
    // refused from the headers, before any body is rebuilt.
    let three_hash = BlockHash::from_str(height3.as_str().unwrap())
        .unwrap()
        .to_byte_array();
    let (filter, header) = ctx
        .query
        .basic_filter_for_hash_within(&three_hash, 2)
        .unwrap()
        .expect("stale height 3");
    assert_eq!(
        json!(rbitcoin_primitives::hex_encode(&filter)),
        stale_three["filter"]
    );
    assert_eq!(json!(header.to_string()), stale_three["header"]);
    for bound in [0, 1] {
        match ctx.query.basic_filter_for_hash_within(&three_hash, bound) {
            Err(rbitcoin_store::StoreError::Rejected(m)) => {
                assert_eq!(m, rbitcoin_query::block_filter::FILTER_STALE_TOO_DEEP)
            }
            other => panic!("bound {bound} must refuse two stale blocks, got {other:?}"),
        }
    }
    assert!(rbitcoin_query::block_filter::FILTER_STALE_TOO_DEEP
        .contains(&rbitcoin_query::block_filter::MAX_STALE_FILTER_WALK.to_string()));

    // Core #36613: the tip is height 1 again and its filter is sealed. A
    // header submitted on it is a known block that never connected.
    let header_only = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        hub.tip_header().unwrap().time + 60,
        hub.tip_height().unwrap() + 1,
        op_true_script(),
        vec![],
    );
    rpc_ok(&ctx, "submitheader", vec![json!(block_hex(&header_only))]);
    let never = dispatch(
        &ctx,
        "getblockfilter",
        vec![json!(header_only.block_hash().to_string())],
    )
    .unwrap_err();
    assert_eq!(never["code"], ERR_INVALID_ADDRESS_OR_KEY, "{never}");
    assert_eq!(
        never["message"], "Filter not found. Block was not connected to active chain.",
        "{never}"
    );
}

/// Empty-store blockchain/mempool/help/getrpcinfo basics, named parameters,
/// descriptor helpers, `genesis_coinbase_txid`, `RpcActive`, and mixed params.
#[test]
fn empty_store_basics_help_named_params_and_descriptors() {
    let (ctx, dir) = ctx_empty();

    // Empty-store blockchain, mempool, and GBT responses.
    assert_eq!(rpc_ok0(&ctx, "getblockcount"), json!(0));
    let info = rpc_ok0(&ctx, "getblockchaininfo");
    assert_eq!(info["chain"], "regtest");
    assert_eq!(info["blocks"], 0);
    assert_eq!(info["initialblockdownload"], true);
    assert_eq!(info["chainwork"], "00".repeat(32));
    let store_bytes = dir_file_bytes(&dir.join("store"));
    assert!(store_bytes > 0);
    assert_eq!(info["size_on_disk"].as_u64().unwrap(), store_bytes);
    assert_eq!(info["verificationprogress"], 1.0);
    let mem = rpc_ok0(&ctx, "getmempoolinfo");
    assert_eq!(mem["size"], 0);
    assert_eq!(mem["loaded"], true);
    assert_eq!(mem["permitbaremultisig"], true);
    assert_eq!(mem["orphanage"]["size"], 0);
    assert_eq!(mem["orphanage"]["bytes"], 0);
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([]));
    assert_eq!(rpc_ok(&ctx, "getrawmempool", vec![json!(true)]), json!({}));
    let seq = rpc_ok(&ctx, "getrawmempool", vec![json!(false), json!(true)]);
    assert_eq!(seq["txids"], json!([]));
    assert_eq!(seq["mempool_sequence"].as_u64().unwrap(), 1);
    let gbt = rpc_err(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert!(
        gbt["message"].as_str().unwrap_or("").contains("no tip"),
        "{gbt}"
    );
    assert_ne!(gbt["code"], -10, "{gbt}");

    check_empty_store_help_and_named_params(&ctx);
    check_empty_store_genesis_txid_and_rpc_active(&ctx);
}

fn check_empty_store_help_and_named_params(ctx: &RpcContext) {
    let help_all = rpc_ok0(ctx, "help");
    let s = help_all.as_str().unwrap();
    assert!(s.contains("getblockchaininfo"));
    assert!(s.contains("estimatesmartfee"));
    let rpcinfo = rpc_ok0(ctx, "getrpcinfo");
    assert!(rpcinfo["methods"].as_array().unwrap().len() >= 10);
    assert!(rpcinfo["uptime"].as_u64().unwrap() >= 42);
    assert_eq!(rpcinfo["active_commands"][0]["method"], json!("getrpcinfo"));
    assert!(rpcinfo["active_commands"][0]["duration"].as_u64().unwrap() < 1_000_000);
    let sub = rpc_ok0(ctx, "getnetworkinfo")["subversion"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(sub.ends_with("(testnode0)/"), "{sub}");

    assert_eq!(
        dispatch(ctx, "getblockcount", RpcParams::named(Default::default())).unwrap(),
        json!(0)
    );
    let h = dispatch(ctx, "help", named(json!({"command": "getblockchaininfo"}))).unwrap();
    assert!(
        h.as_str().unwrap().starts_with("getblockchaininfo\n"),
        "{h}"
    );
    let unknown = assert_err_code(
        ctx,
        "help",
        named(json!({"random": "getblockchaininfo"})),
        ERR_INVALID_PARAMETER,
    );
    assert!(
        unknown["message"]
            .as_str()
            .unwrap()
            .contains("Unknown named parameter"),
        "{unknown}"
    );
    let gh = dispatch(ctx, "getblockhash", named(json!({"height": 0}))).unwrap_err();
    assert_ne!(
        gh["message"].as_str().unwrap_or(""),
        "named params not supported; use array"
    );
    assert_eq!(gh["code"], ERR_INVALID_PARAMETER);
    assert_eq!(
        dispatch(ctx, "getblock", RpcParams::named(Default::default())).unwrap_err()["code"],
        ERR_INVALID_PARAMS
    );

    let pk = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
    assert!(parse_wrapped_multi(&format!("sh(wsh(multi(1,{pk})))"))
        .expect("wrapped")
        .is_p2sh());
    assert!(parse_wrapped_multi(&format!("wsh(multi(1,{pk}))"))
        .unwrap()
        .is_p2wsh());
    assert!(parse_wrapped_multi(&format!("sh(multi(1,{pk}))"))
        .unwrap()
        .is_p2sh());
    let spk = parse_combo_descriptor(ctx, &format!("combo({pk})")).expect("combo");
    let want = Address::from_str("bcrt1qw508d6qejxtdg4y5r3zarvary0c5xw7kygt080")
        .unwrap()
        .require_network(BtcNetwork::Regtest)
        .unwrap()
        .script_pubkey();
    assert_eq!(spk, want);
    let uncompressed = "0408ef68c46d20596cc3f6ddf7c8794f71913add807f1dc55949fa805d764d191c0b7ce6894c126fce0babc6663042f3dde9b0cf76467ea315514e5a6731149c67";
    assert!(
        parse_combo_descriptor(ctx, &format!("combo({uncompressed})"))
            .expect("combo unc")
            .is_p2pkh()
    );
}

fn check_empty_store_genesis_txid_and_rpc_active(ctx: &RpcContext) {
    assert_eq!(
        genesis_coinbase_txid(ctx),
        rbitcoin_consensus::ChainParams::regtest().genesis_coinbase_txid
    );
    let testnet5 = ctx_on_network(ctx, Network::Testnet5);
    assert_eq!(
        genesis_coinbase_txid(&testnet5),
        rbitcoin_consensus::ChainParams::testnet5().genesis_coinbase_txid
    );
    let marked = [0x11; 32];
    ctx.query.set_genesis_coinbase_txid(marked);
    assert_eq!(genesis_coinbase_txid(ctx), marked);

    assert_eq!(ERR_DESERIALIZATION, -22);
    let mut active = RpcActive::default();
    assert!(active.is_empty());
    assert_eq!(active.len(), 0);
    let slow = active.enter("slow");
    let _fast = active.enter("fast");
    assert_eq!(active.len(), 2);
    assert!(!active.is_empty());
    active.leave(slow);
    let names: Vec<String> = active.snapshot().into_iter().map(|(m, _)| m).collect();
    assert_eq!(names, vec!["fast".to_string()]);
    let mixed = RpcParams::from_json(&json!({"args": ["from-pos"], "verbose": true})).unwrap();
    assert_eq!(
        mixed.get(0, "hexstring").and_then(|v| v.as_str()),
        Some("from-pos")
    );
    assert_eq!(mixed.opt_bool(1, "verbose").unwrap(), Some(true));
    let named_only = RpcParams::named(json!({"verbose": true}).as_object().unwrap().clone());
    assert!(named_only.get(0, "hexstring").is_none());
}

fn chainwork_f64(hex: &str) -> f64 {
    let b = rbitcoin_primitives::hex_decode(hex).unwrap();
    b.iter().fold(0.0, |a, x| a * 256.0 + f64::from(*x))
}

fn dir_file_bytes(root: &std::path::Path) -> u64 {
    fn walk(p: &std::path::Path, acc: &mut u64) {
        let Ok(rd) = std::fs::read_dir(p) else {
            return;
        };
        for ent in rd.flatten() {
            let path = ent.path();
            let Ok(meta) = ent.metadata() else {
                continue;
            };
            if meta.is_dir() {
                walk(&path, acc);
            } else if meta.is_file() {
                *acc = acc.saturating_add(meta.len());
            }
        }
    }
    let mut n = 0;
    walk(root, &mut n);
    n
}

#[test]
fn trust_peer_warning_line() {
    let (mut ctx, _dir, _hub) = mature_ctx();
    let no_disagreement = |method: &str, params: Vec<Value>| {
        let info = dispatch(&ctx, method, params).unwrap();
        let text = info["warnings"].to_string();
        assert!(
            !text.contains("disagreement"),
            "{method} flag off has no trust warning: {text}"
        );
    };
    no_disagreement("getnetworkinfo", vec![]);
    no_disagreement("getblockchaininfo", vec![]);
    let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    if let Some(w) = gbt.get("warnings") {
        let arr = w
            .as_array()
            .unwrap_or_else(|| panic!("warnings is an array or absent: {gbt}"));
        assert!(!arr.is_empty(), "an empty warnings array is omitted: {gbt}");
        assert!(
            !arr.iter()
                .any(|x| x.as_str().unwrap_or("").contains("disagreement")),
            "flag off has no trust warning: {gbt}"
        );
    }

    let addr: std::net::SocketAddr = "1.2.3.4:8333".parse().unwrap();
    let peers = rbitcoin_net::PeerHub::new();
    peers.set_trust_peer(Some(rbitcoin_net::NetAddr::Ip(addr)), None);
    ctx.peers = peers;
    ctx.query.set_trust_peer(true);
    let needle = "disagreements from trust-peer 1.2.3.4:8333 are warnings";
    for (method, params) in [
        ("getnetworkinfo", vec![]),
        ("getblockchaininfo", vec![]),
        ("getblocktemplate", vec![json!({"rules": ["segwit"]})]),
    ] {
        let info = dispatch(&ctx, method, params).unwrap();
        assert!(info.get("trustpeer").is_none(), "{method} adds no JSON key");
        let warnings = info["warnings"]
            .as_array()
            .unwrap_or_else(|| panic!("{method} warnings is an array: {info}"));
        let hits = warnings
            .iter()
            .filter(|w| w.as_str().unwrap_or("").contains("disagreement"))
            .count();
        assert_eq!(hits, 1, "{method} {warnings:?}");
        assert!(
            warnings.iter().any(|w| w.as_str() == Some(needle)),
            "{method} {warnings:?}"
        );
    }
}

#[test]
fn getnetworkinfo_networks_version_and_localrelay() {
    use rbitcoin_net::{AddrMan, Dialer, NetProxies, OnlyNet, PeerHub};
    let row = |name: &str, reachable: bool, proxy: &str, randomize: bool| {
        json!({
            "name": name,
            "limited": !reachable,
            "reachable": reachable,
            "proxy": proxy,
            "proxy_randomize_credentials": randomize,
        })
    };
    let networks = |ctx: &RpcContext| rpc_ok0(ctx, "getnetworkinfo")["networks"].clone();
    let (mut ctx, _dir) = ctx_empty();
    assert_eq!(
        networks(&ctx),
        json!([
            row("ipv4", true, "", false),
            row("ipv6", true, "", false),
            row("onion", false, "", false),
            row("i2p", false, "", false),
            row("cjdns", false, "", false),
        ])
    );

    let (socks, onion, sam) = ("127.0.0.1:9050", "127.0.0.1:9150", "127.0.0.1:7656");
    let mut book = AddrMan::new();
    book.set_onion_reachable(true);
    book.set_i2p_reachable(true);
    ctx.addrman = Arc::new(std::sync::Mutex::new(book));
    let peers = PeerHub::new();
    peers.set_proxies(NetProxies {
        dialer: Dialer::with_proxies(
            Some(socks.parse().unwrap()),
            Some(onion.parse().unwrap()),
            false,
        ),
        i2p_sam: Some(sam.parse().unwrap()),
    });
    ctx.peers = Arc::clone(&peers);
    assert_eq!(
        networks(&ctx),
        json!([
            row("ipv4", true, socks, false),
            row("ipv6", true, socks, false),
            row("onion", true, onion, false),
            row("i2p", true, sam, false),
            row("cjdns", false, "", false),
        ])
    );

    ctx.addrman
        .lock()
        .unwrap()
        .set_only_net(vec![OnlyNet::Ipv4]);
    peers.set_proxies(NetProxies {
        dialer: Dialer::with_proxies(Some(socks.parse().unwrap()), None, true),
        i2p_sam: Some(sam.parse().unwrap()),
    });
    assert_eq!(
        networks(&ctx),
        json!([
            row("ipv4", true, socks, true),
            row("ipv6", false, socks, true),
            row("onion", false, socks, true),
            row("i2p", false, sam, false),
            row("cjdns", false, "", false),
        ])
    );

    // `version` follows `client_version`, and `localrelay` tracks `mempool.relay_enabled()`
    // without blocking decode.
    let (mut ctx, _dir2) = ctx_empty();
    let def = rpc_ok0(&ctx, "getnetworkinfo");
    assert_eq!(def["version"], 190_000, "{def}");
    ctx.client_version = 310_000;
    assert_eq!(rpc_ok0(&ctx, "getnetworkinfo")["version"], 310_000);
    ctx.mempool.set_relay_enabled(false);
    assert_eq!(rpc_ok0(&ctx, "getnetworkinfo")["localrelay"], false);
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([]));
    let e = rpc_err(&ctx, "sendrawtransaction", vec![json!("00")]);
    assert!(
        !e["message"]
            .as_str()
            .unwrap_or("")
            .contains("relay disabled"),
        "decode of 00 is not serving-only refuse, got {e}"
    );
    ctx.mempool.set_relay_enabled(true);
    assert_eq!(rpc_ok0(&ctx, "getnetworkinfo")["localrelay"], true);
}

/// A restart catch-up does not strip the pool, so a mined tx stays in it until
/// maintenance starts. Its reads say it is mined, or refuse.
#[test]
fn a_catch_up_pool_does_not_report_a_mined_tx_as_pooled() {
    let (ctx, _dir, hub) = ctx_from_mature_pad_relay(300_000_000, false);
    let (hex, mined) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 1_000);
    let txid = mined.compute_txid();
    send_raw_ok(&ctx, &hex);
    let child = tx_v2(
        vec![tx_in_rbf(txid, 0)],
        vec![tx_out(50_0000_0000 - 3_000, op_true_script())],
    );
    let child_id = child.compute_txid().to_string();
    send_raw_ok(&ctx, &serialize_hex(&child));

    let tip = hub.tip_header().unwrap();
    let block = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        tip.time + 1,
        hub.tip_height().unwrap() + 1,
        op_true_script(),
        vec![mined],
    );
    let hash = block.block_hash().to_string();
    hub.accept_block(block).unwrap();
    assert!(
        ctx.mempool.contains(&txid),
        "the leftover this test is about"
    );

    let id = json!(txid.to_string());
    let raw = rpc_ok(&ctx, "getrawtransaction", vec![id.clone(), json!(true)]);
    assert_eq!(raw["blockhash"], json!(hash), "{raw}");
    assert_eq!(raw["confirmations"], json!(1), "{raw}");
    assert_eq!(raw["in_mempool"], json!(false), "{raw}");
    // Its block can be pruned while the pool still has the transaction.
    ctx.query
        .set_pruneheight(hub.tip_height().map(Height))
        .unwrap();
    let pruned = rpc_ok(&ctx, "getrawtransaction", vec![id.clone(), json!(true)]);
    assert_eq!(pruned, raw);
    let (status, body) = rest_text(&ctx, &format!("/rest/tx/{txid}.hex"), "");
    assert_eq!((status.as_u16(), body.trim()), (200, hex.as_str()));
    ctx.query.set_pruneheight(None).unwrap();
    let raw = rpc_ok(
        &ctx,
        "getrawtransaction",
        vec![json!(child_id), json!(true)],
    );
    assert_eq!(raw["in_mempool"], json!(true), "{raw}");
    for method in [
        "getmempoolentry",
        "getmempoolancestors",
        "getmempooldescendants",
        "getmempoolcluster",
    ] {
        assert_err_code(
            &ctx,
            method,
            vec![id.clone()],
            ERR_CLIENT_IN_INITIAL_DOWNLOAD,
        );
    }
    for method in [
        "getmempoolinfo",
        "getmempoolfeeratediagram",
        "getrawmempool",
    ] {
        assert_err_code(&ctx, method, vec![], ERR_CLIENT_IN_INITIAL_DOWNLOAD);
    }
    let spent = json!([{ "txid": id, "vout": 0 }]);
    assert_err_code(
        &ctx,
        "gettxspendingprevout",
        vec![spent.clone()],
        ERR_CLIENT_IN_INITIAL_DOWNLOAD,
    );

    assert!(ctx.mempool.begin_pool_maintenance());
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([child_id]));
    assert_eq!(rpc_ok0(&ctx, "getmempoolinfo")["size"], json!(1));
    let row = rpc_ok(&ctx, "gettxspendingprevout", vec![spent]);
    assert_eq!(row[0]["spendingtxid"], json!(child_id), "{row}");
}

/// Relay-off and `-blocksonly` mempool admission, listing, template, and
/// `generate` lifecycle (both unmaintained and paused-after-maintenance pools).
#[test]
fn relay_off_and_blocksonly_pool_lifecycle() {
    // Unmaintained pool (relay started off): empty serves template, non-empty
    // refuses listing/template and mines coinbase-only; blocksonly mines and
    // removes via `commit_generated_txids`.
    let (mut ctx, _dir, _hub) = ctx_from_mature_pad_relay(300_000_000, false);
    assert_eq!(rpc_ok0(&ctx, "getnetworkinfo")["localrelay"], false);
    assert!(
        rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})])
            .get("height")
            .is_some()
    );
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 1_000);
    let txid = spend.compute_txid();
    assert_eq!(send_raw_ok(&ctx, &hex), json!(txid.to_string()));
    let hashes = gen_one(&ctx);
    let block = rpc_ok(&ctx, "getblock", vec![hashes[0].clone()]);
    assert_eq!(block["nTx"].as_u64(), Some(1), "{block}");
    assert!(ctx.mempool.contains(&txid));
    assert_eq!(
        rpc_err(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})])["code"],
        -10
    );
    assert_eq!(rpc_err(&ctx, "getrawmempool", vec![])["code"], -10);

    ctx.blocksonly = true;
    assert!(
        !ctx.mempool.pool_maintained(),
        "strip is on, so this no longer pins commit_generated_txids"
    );
    let hashes = gen_one(&ctx);
    let block = rpc_ok(&ctx, "getblock", vec![hashes[0].clone()]);
    assert_eq!(block["nTx"].as_u64(), Some(2), "{block}");
    assert!(!ctx.mempool.contains(&txid), "mined tx still live");
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([]));

    // Maintained pool: over-cap generate leaves pool intact; pausing relay keeps
    // maintenance; blocksonly lists and mines while refusing template with a
    // blocksonly message (not -10).
    let (mut ctx, _dir2, _hub2) = mature_ctx();
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 1_000);
    let txid = spend.compute_txid();
    send_raw_ok(&ctx, &hex);
    let err = rpc_err(&ctx, "generate", vec![json!(10_001)]);
    assert!(
        ctx.mempool.contains(&txid),
        "failed generate wiped pool: {err}"
    );
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([txid.to_string()]));

    ctx.mempool.set_relay_enabled(false);
    assert!(!ctx.mempool.relay_enabled());
    let hashes = gen_one(&ctx);
    let block = rpc_ok(&ctx, "getblock", vec![hashes[0].clone()]);
    assert_eq!(block["nTx"].as_u64(), Some(2), "{block}");
    assert!(!ctx.mempool.contains(&txid));
    assert!(
        rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})])
            .get("height")
            .is_some()
    );
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([]));

    ctx.blocksonly = true;
    ctx.mempool.set_relay_enabled(true);
    let (hex2, spend2) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, op_true_script());
    let txid2 = spend2.compute_txid();
    assert_eq!(send_raw_ok(&ctx, &hex2), json!(txid2.to_string()));
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([txid2.to_string()]));
    let gbt = rpc_err(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert_ne!(gbt["code"], -10, "{gbt}");
    assert!(
        gbt["message"].as_str().unwrap_or("").contains("blocksonly"),
        "{gbt}"
    );
    // Core refuses the arguments before the method runs.
    let unknown = named(json!({"request": {}}));
    assert_err_code(&ctx, "getblocktemplate", unknown, ERR_INVALID_PARAMETER);
    let string = vec![json!("segwit")];
    assert_err_code(&ctx, "getblocktemplate", string, ERR_TYPE_ERROR);
    let hashes = gen_one(&ctx);
    let block = rpc_ok(&ctx, "getblock", vec![hashes[0].clone()]);
    assert_eq!(block["nTx"].as_u64(), Some(2), "{block}");
    assert!(!ctx.mempool.contains(&txid2));
}

#[test]
fn template_follows_tip_and_fork_changes() {
    let (ctx, _dir, hub) = mature_ctx();
    // Hub-connected blocks advance the template height.
    rpc_ok(&ctx, "generate", vec![json!(2)]);
    let tip = rpc_ok0(&ctx, "getbestblockhash");
    let blk = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(1)]);
    let parent = blk["previousblockhash"].clone();
    let height = blk["height"].as_u64().unwrap();
    let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert_eq!(gbt["height"].as_u64(), Some(height + 1), "{gbt}");
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([]));

    // Template follows the stripped tip mark when set behind the chain tip.
    let (_, genesis) = ctx
        .query
        .header_at_height(Height(0))
        .unwrap()
        .expect("genesis");
    ctx.mempool.note_template_prev(genesis.hash);
    let stripped = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    let prev = stripped["previousblockhash"].as_str().unwrap();
    assert_ne!(prev, tip.as_str().unwrap(), "{stripped}");
    assert_eq!(stripped["height"].as_u64(), Some(1), "{stripped}");
    assert!(
        stripped["longpollid"].as_str().unwrap().starts_with(prev),
        "{stripped}"
    );

    // Invalidate moves the template onto the parent.
    rpc_ok(&ctx, "invalidateblock", vec![tip]);
    let after_inv = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert_eq!(after_inv["previousblockhash"], parent, "{after_inv}");
    assert_eq!(after_inv["height"].as_u64(), Some(height), "{after_inv}");

    // Header rewind moves the template back another block.
    let grandparent = rpc_ok(&ctx, "getblock", vec![parent, json!(1)])["previousblockhash"].clone();
    hub.rewind_to_height(u32::try_from(height - 2).unwrap())
        .unwrap();
    let after_rewind = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert_eq!(
        after_rewind["previousblockhash"], grandparent,
        "{after_rewind}"
    );
    assert_eq!(
        after_rewind["height"].as_u64(),
        Some(height - 1),
        "{after_rewind}"
    );
}

/// The block that holds the pool transactions can be accepted while a later
/// block in the same `generate` fails. Those txids have to be gone already:
/// the next `generate` would select them again and could not connect them.
#[cfg(debug_assertions)]
#[test]
fn generate_later_block_failure_still_drops_the_mined_tx() {
    let (mut ctx, dir, hub) = ctx_from_mature_pad_relay(300_000_000, false);
    ctx.blocksonly = true;
    assert!(
        !ctx.mempool.pool_maintained(),
        "strip is on, so this no longer pins commit_generated_txids"
    );
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 1_000);
    let txid = spend.compute_txid();
    send_raw_ok(&ctx, &hex);
    let before = rpc_ok0(&ctx, "getblockcount").as_u64().unwrap();
    hub.generate_fail_before.store(1, Ordering::Relaxed);
    let err = rpc_err(&ctx, "generate", vec![json!(2)]);
    hub.generate_fail_before.store(0, Ordering::Relaxed);
    assert!(
        !ctx.mempool.contains(&txid),
        "accepted block left its tx in the pool: {err}"
    );
    let raw = rpc_ok0(&ctx, "getrawmempool");
    assert_eq!(raw, json!([]), "{raw}");
    let height = rpc_ok0(&ctx, "getblockcount").as_u64().unwrap();
    assert_eq!(
        height,
        before + 1,
        "only the block with the tx was accepted"
    );
    let tip = rpc_ok0(&ctx, "getbestblockhash");
    let block = rpc_ok(&ctx, "getblock", vec![tip]);
    assert_eq!(block["nTx"].as_u64(), Some(2), "{block}");
    let hashes = gen_one(&ctx);
    let hash = hashes[0].as_str().unwrap();
    let next = rpc_ok(&ctx, "getblock", vec![json!(hash)]);
    assert_eq!(next["nTx"].as_u64(), Some(1), "{next}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Single-txid mempool RPC must not scan/clone the live set.
#[test]
fn mempool_txid_lookups_do_not_list_live() {
    use rbitcoin_consensus::{ChainParams, Milestone};
    use rbitcoin_primitives::Height;
    use rbitcoin_query::accept_and_connect_block;

    let (ctx, _dir) = ctx_empty();
    let params = ChainParams::regtest();
    let genesis = regtest_genesis();
    accept_and_connect_block(
        &ctx.query,
        &params,
        Height::GENESIS,
        &genesis,
        Milestone::NONE,
    )
    .unwrap();
    const N_SPENDS: u32 = 3;
    let (_tip, _tip_time, coinbase_txids) = rbitcoin_query::pad_empty_from(
        &ctx.query,
        &params,
        genesis.block_hash(),
        genesis.header.time,
        1,
        100 + N_SPENDS,
        N_SPENDS,
    );
    let mp = &ctx.mempool;
    mp.set_relay_enabled(true);
    let spk = op_true_script();
    let mut live = Vec::new();
    for (i, cbtxid) in coinbase_txids.iter().enumerate() {
        let fee = 1_000u64 + i as u64;
        let tx = tx_v2(
            vec![tx_in_rbf(*cbtxid, 0)],
            vec![tx_out(50_0000_0000 - fee, spk.clone())],
        );
        mp.admit(&tx).expect("accept");
        live.push(tx);
    }
    let want = live[1].compute_txid();
    let want_hex = hash_hex_display(&want.to_byte_array());
    let _ = mp.sample_reset_perf();

    let entry = rpc_ok(&ctx, "getmempoolentry", vec![json!(want_hex.clone())]);
    assert!(entry["weight"].as_u64().unwrap() > 0);
    let raw = rpc_ok(&ctx, "getrawtransaction", vec![json!(want_hex.clone())]);
    assert!(raw.as_str().unwrap().len() > 20);
    let verb = dispatch(
        &ctx,
        "getrawtransaction",
        vec![json!(want_hex), json!(true)],
    )
    .unwrap();
    assert_eq!(verb["txid"], format!("{want}"));

    let s = mp.sample_reset_perf();
    assert_eq!(s.list_live, 0, "getrawtransaction must not list_live");
    assert_eq!(
        s.list_live_meta, 0,
        "getmempoolentry must not list_live_meta"
    );

    let miss = rpc_err(&ctx, "getmempoolentry", vec![json!("00".repeat(32))]);
    assert_eq!(miss["message"], "Transaction not in mempool");
    let miss_raw = rpc_err(&ctx, "getrawtransaction", vec![json!("11".repeat(32))]);
    assert_eq!(
        miss_raw["message"],
        "No such mempool or blockchain transaction. Use gettransaction for wallet transactions."
    );
    assert_eq!(miss_raw["code"], ERR_INVALID_ADDRESS_OR_KEY);
}

/// One `OP_TRUE` output spending `prev:0`.
fn op_true_spend(prev: Txid, sequence: bitcoin::Sequence, value: u64) -> Transaction {
    tx_v2(vec![tx_in(prev, 0, sequence)], vec![op_true_out(value)])
}

/// A signaling parent and an opt-out child. Graph fields follow the cluster,
/// and the child inherits `bip125-replaceable` from its in-mempool parent.
/// Returns `(parent txid, child txid hex)`.
fn cluster_entries_beat(ctx: &RpcContext, mp: &Arc<MempoolHub>, coinbase: Txid) -> (Txid, String) {
    use bitcoin::Sequence;
    let parent = op_true_spend(
        coinbase,
        Sequence::ENABLE_RBF_NO_LOCKTIME,
        50_0000_0000 - 1_000,
    );
    mp.admit(&parent).expect("parent");
    let child = op_true_spend(parent.compute_txid(), Sequence::MAX, 50_0000_0000 - 3_000);
    mp.admit(&child).expect("child");

    let parent_hex = hash_hex_display(&parent.compute_txid().to_byte_array());
    let child_hex = hash_hex_display(&child.compute_txid().to_byte_array());
    let parent_entry = rpc_ok(ctx, "getmempoolentry", vec![json!(parent_hex.clone())]);
    let child_entry = rpc_ok(ctx, "getmempoolentry", vec![json!(child_hex.clone())]);
    assert_eq!(parent_entry["ancestorcount"], 1);
    assert_eq!(parent_entry["descendantcount"], 2);
    assert_eq!(child_entry["ancestorcount"], 2);
    assert_eq!(child_entry["descendantcount"], 1);
    assert_eq!(parent_entry["unbroadcast"], false);
    assert_eq!(child_entry["unbroadcast"], false);
    assert_eq!(parent_entry["depends"], json!([]));
    assert_eq!(parent_entry["spentby"], json!([child_hex.clone()]));
    assert_eq!(child_entry["depends"], json!([parent_hex.clone()]));
    assert_eq!(child_entry["spentby"], json!([]));
    assert_eq!(parent_entry["bip125-replaceable"], true);
    assert_eq!(
        child_entry["bip125-replaceable"], true,
        "an opt-out child of a signaling parent is replaceable"
    );

    let verbose = rpc_ok(ctx, "getrawmempool", vec![json!(true)]);
    assert_eq!(verbose[&parent_hex], parent_entry);
    assert_eq!(verbose[&child_hex], child_entry);
    let _ = mp.sample_reset_perf();
    let ancestors = dispatch(
        ctx,
        "getmempoolancestors",
        vec![json!(child_hex.clone()), json!(true)],
    )
    .unwrap();
    assert_eq!(ancestors[&parent_hex], parent_entry);
    let descendants = dispatch(
        ctx,
        "getmempooldescendants",
        vec![json!(parent_hex), json!(true)],
    )
    .unwrap();
    assert_eq!(descendants[&child_hex], child_entry);
    assert_eq!(mp.sample_reset_perf().list_live_meta, 0);
    (parent.compute_txid(), child_hex)
}

/// Local opt-out sendraw: unbroadcast until a peer getdata completes, and
/// `bip125-replaceable` is false. Full RBF still replaces it.
fn opt_out_local_beat(ctx: &RpcContext, mp: &MempoolHub, coinbase: Txid, p2p_parent: Txid) {
    let local = op_true_spend(coinbase, bitcoin::Sequence::MAX, 50_0000_0000 - 3_000);
    let sent = dispatch(
        ctx,
        "sendrawtransaction",
        vec![json!(serialize_hex(&local))],
    )
    .unwrap();
    let local_hex = hash_hex_display(&local.compute_txid().to_byte_array());
    assert_eq!(sent, json!(local_hex.clone()));
    assert!(mp.is_local_origin(&local.compute_txid()));
    assert!(!mp.is_local_origin(&p2p_parent));

    let info = rpc_ok0(ctx, "getmempoolinfo");
    assert_eq!(info["unbroadcastcount"], 1);
    let local_entry = rpc_ok(ctx, "getmempoolentry", vec![json!(local_hex.clone())]);
    assert_eq!(local_entry["unbroadcast"], true);
    assert_eq!(local_entry["ancestorcount"], 1);
    assert_eq!(local_entry["bip125-replaceable"], false);

    let _ = mp.take_servable_tx_or_busy(&local.compute_wtxid());
    let info = rpc_ok0(ctx, "getmempoolinfo");
    assert_eq!(
        info["unbroadcastcount"], 0,
        "getdata/serve must clear unbroadcast"
    );
    let local_entry = rpc_ok(ctx, "getmempoolentry", vec![json!(local_hex.clone())]);
    assert_eq!(local_entry["unbroadcast"], false);

    let replacement = op_true_spend(coinbase, bitcoin::Sequence::MAX, 50_0000_0000 - 6_000);
    let replaced = dispatch(
        ctx,
        "sendrawtransaction",
        vec![json!(serialize_hex(&replacement))],
    )
    .unwrap();
    assert_eq!(
        replaced,
        json!(hash_hex_display(
            &replacement.compute_txid().to_byte_array()
        ))
    );
    assert_err_code(
        ctx,
        "getmempoolentry",
        vec![json!(local_hex)],
        ERR_INVALID_ADDRESS_OR_KEY,
    );
}

/// Graph fields come from the cluster, not stub 1/0. Local sendraw is
/// unbroadcast until a peer getdata completes. `bip125-replaceable` is Core's
/// signal: the tx or an in-mempool ancestor has a sequence at or below
/// `0xfffffffd`. Full RBF still replaces an opt-out tx.
#[test]
fn mempool_graph_fields_follow_cluster_and_unbroadcast() {
    let (ctx, _dir, coinbase_txids) = ctx_from_empty_102();
    let mp = &ctx.mempool;
    mp.set_relay_enabled(true);

    let (parent, child_hex) = cluster_entries_beat(&ctx, mp, coinbase_txids[0]);
    let info = rpc_ok0(&ctx, "getmempoolinfo");
    assert_eq!(
        info["unbroadcastcount"], 0,
        "P2P-style accept is not a local unbroadcast"
    );

    opt_out_local_beat(&ctx, mp, coinbase_txids[1], parent);

    let _ = mp.sample_reset_perf();
    let _ = rpc_ok(&ctx, "getmempoolentry", vec![json!(child_hex)]);
    let s = mp.sample_reset_perf();
    assert_eq!(s.list_live_meta, 0, "graph fields must not list_live_meta");
}

#[test]
fn verbose_descendants_keep_both_rows_when_the_branch_expires_during_render() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (_, root) = mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
    let child = op_true_child(&root, 0, 1_000, 1);
    let grandchild = op_true_child(&child, 0, 1_000, 2);
    let root_id = send_tx(&ctx, &root);
    let child_id = send_tx(&ctx, &child);
    let grandchild_id = send_tx(&ctx, &grandchild);

    let mp = Arc::clone(&ctx.mempool);
    let expired = child.compute_txid();
    after_next_relative(move || assert_eq!(mp.remove_expired_roots(&[expired]), 2));
    let rows = dispatch(
        &ctx,
        "getmempooldescendants",
        vec![json!(root_id), json!(true)],
    )
    .unwrap();
    assert_eq!(ctx.mempool.live_count(), 1);
    assert_eq!(rows[child_id]["weight"], child.weight().to_wu());
    assert_eq!(rows[grandchild_id]["weight"], grandchild.weight().to_wu());
}

#[test]
fn verbose_mempool_snapshot_parity_single_linearization_and_no_torn_rows() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (_, root) = mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
    let child = op_true_child(&root, 0, 1_000, 1);
    let grandchild = op_true_child(&child, 0, 1_000, 2);
    let root_id = send_tx(&ctx, &root);
    let child_id = send_tx(&ctx, &child);
    let grandchild_id = send_tx(&ctx, &grandchild);
    let _ = rpc_ok(
        &ctx,
        "prioritisetransaction",
        vec![json!(child_id), json!(0), json!(500)],
    );

    #[cfg(debug_assertions)]
    ctx.mempool
        .verbose_cluster_linearizations
        .store(0, std::sync::atomic::Ordering::SeqCst);
    let raw = rpc_ok(&ctx, "getrawmempool", vec![json!(true)]);
    #[cfg(debug_assertions)]
    assert_eq!(
        ctx.mempool
            .verbose_cluster_linearizations
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "3-tx cluster must be linearized exactly once per verbose snapshot"
    );
    let rest_val = rbitcoin_rpc::methods::rest::mempool_contents(&ctx, "verbose=true")
        .ok()
        .expect("rest mempool/contents");
    assert_eq!(
        raw, rest_val,
        "REST mempool/contents must match getrawmempool"
    );
    for id in [&root_id, &child_id, &grandchild_id] {
        let entry = rpc_ok(&ctx, "getmempoolentry", vec![json!(id)]);
        assert_eq!(
            raw[id], entry,
            "getrawmempool row must match getmempoolentry"
        );
    }
    let anc = rpc_ok(
        &ctx,
        "getmempoolancestors",
        vec![json!(grandchild_id), json!(true)],
    );
    assert_eq!(anc[&root_id], raw[&root_id]);
    assert_eq!(anc[&child_id], raw[&child_id]);
    let desc = rpc_ok(
        &ctx,
        "getmempooldescendants",
        vec![json!(root_id), json!(true)],
    );
    assert_eq!(desc[&child_id], raw[&child_id]);
    assert_eq!(desc[&grandchild_id], raw[&grandchild_id]);

    // Concurrent admit (unbroadcast) and expiry during snapshot must never
    // emit a torn row: any snapshot containing a live row must agree on
    // unbroadcast, depends/spentby membership, ancestor/descendant bounds,
    // and fee_delta.
    let mp = Arc::clone(&ctx.mempool);
    let child_tid = child.compute_txid();
    let grandchild_tid = grandchild.compute_txid();
    let (_, late_tx) = spend_generated_coinbase(
        &ctx,
        2,
        generated_coinbase_value(&ctx, 2) - 1_000,
        op_true_script(),
    );
    let late_tid = late_tx.compute_txid();
    let late_hex = late_tid.to_string();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let snaps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_r = Arc::clone(&stop);
    let barrier_r = Arc::clone(&barrier);
    let snaps_r = Arc::clone(&snaps);
    let mp_r = Arc::clone(&mp);
    let reader = std::thread::spawn(move || {
        barrier_r.wait();
        while !stop_r.load(std::sync::atomic::Ordering::Relaxed)
            || snaps_r.load(std::sync::atomic::Ordering::Relaxed) < 50
        {
            let rows = mp_r.verbose_mempool_snapshot(None);
            let present: std::collections::HashSet<_> = rows.iter().map(|r| r.txid).collect();
            for row in &rows {
                assert!(row.weight > 0, "torn row: zero weight");
                assert!(row.accept_height > 0, "torn row: zero height");
                assert_ne!(
                    row.wtxid,
                    bitcoin::Wtxid::from_byte_array([0u8; 32]),
                    "torn row: empty wtxid"
                );
                if row.txid == late_tid {
                    assert!(
                        row.unbroadcast,
                        "atomic snapshot must never show unbroadcast:false for local admit"
                    );
                }
                if row.txid == child_tid {
                    assert_eq!(row.fee_delta, 500, "fee_delta must match graph state");
                }
                for dep in &row.depends {
                    assert!(present.contains(dep), "torn depends missing from snapshot");
                }
                for kid in &row.spentby {
                    assert!(present.contains(kid), "torn spentby missing from snapshot");
                }
                assert!(row.ancestorcount > row.depends.len() as u64);
                assert!(row.descendantcount > row.spentby.len() as u64);
            }
            if present.contains(&child_tid) {
                assert!(present.contains(&grandchild_tid));
            }
            snaps_r.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    });
    barrier.wait();
    assert_eq!(send_tx(&ctx, &late_tx), late_hex);
    assert_eq!(mp.remove_expired_roots(&[child_tid]), 2);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    reader.join().unwrap();
    assert!(snaps.load(std::sync::atomic::Ordering::Relaxed) >= 50);
}

#[cfg(debug_assertions)]
#[test]
fn verbose_mempool_snapshot_releases_lock_before_row_computation() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (_, root) = mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
    let child = op_true_child(&root, 0, 1_000, 1);
    let grandchild = op_true_child(&child, 0, 1_000, 2);
    let root_tid = root.compute_txid();
    let child_tid = child.compute_txid();
    let grandchild_tid = grandchild.compute_txid();
    send_tx(&ctx, &root);
    send_tx(&ctx, &child);
    send_tx(&ctx, &grandchild);
    let (_, late_tx) = spend_generated_coinbase(
        &ctx,
        2,
        generated_coinbase_value(&ctx, 2) - 1_000,
        op_true_script(),
    );
    let late_tid = late_tx.compute_txid();

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    ctx.mempool.set_after_verbose_copy(move || {
        entered_tx.send(()).unwrap();
        resume_rx
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("writer blocked on inner lock while verbose rows were being computed");
    });

    let mp_w = Arc::clone(&ctx.mempool);
    let late_tx_w = late_tx.clone();
    let writer = std::thread::spawn(move || {
        entered_rx.recv().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(mp_w.accept_tx_from_async(late_tx_w, rbitcoin_net::TxOrigin::Relay(None)))
            .expect("admit late_tx");
        assert_eq!(mp_w.remove_expired_roots(&[child_tid]), 2);
        resume_tx.send(()).unwrap();
    });

    let rows = ctx.mempool.verbose_mempool_snapshot(None);
    writer.join().unwrap();

    let by_id: std::collections::HashMap<_, _> = rows.iter().map(|r| (r.txid, r)).collect();
    assert_eq!(rows.len(), 3, "snapshot must reflect pre-write 3-tx chain");
    assert!(by_id.contains_key(&root_tid));
    assert!(by_id.contains_key(&child_tid));
    assert!(by_id.contains_key(&grandchild_tid));
    assert!(
        !by_id.contains_key(&late_tid),
        "snapshot must not include tx admitted after copy"
    );
    assert_eq!(by_id[&root_tid].descendantcount, 3);
    assert_eq!(by_id[&child_tid].ancestorcount, 2);
    assert_eq!(by_id[&child_tid].descendantcount, 2);
    assert_eq!(by_id[&grandchild_tid].ancestorcount, 3);
}

#[test]
fn getmempoolentry_vsize_ceils_weight() {
    use bitcoin::Transaction;

    let (ctx, _dir, coinbase_txids) = ctx_from_empty_102();
    let mp = &ctx.mempool;
    mp.set_relay_enabled(true);
    let wit_script = op_true_script();
    let p2wsh = ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(wit_script.as_bytes()));
    let fund = tx_v2(
        vec![tx_in_rbf(coinbase_txids[0], 0)],
        vec![tx_out(50_0000_0000 - 1_000, p2wsh)],
    );
    mp.admit(&fund).expect("fund");
    let spend = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: fund.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[wit_script.to_bytes()]),
        }],
        output: vec![op_true_out(50_0000_0000 - 2_000)],
    };
    mp.admit(&spend).expect("p2wsh spend");
    let weight = spend.weight().to_wu();
    assert_ne!(
        weight % 4,
        0,
        "witness remainder distinguishes floor vs ceil"
    );
    let want = bitcoin::Weight::from_wu(weight).to_vbytes_ceil();
    let fund_v = bitcoin::Weight::from_wu(fund.weight().to_wu()).to_vbytes_ceil();
    let hex = hash_hex_display(&spend.compute_txid().to_byte_array());
    let entry = rpc_ok(&ctx, "getmempoolentry", vec![json!(hex.clone())]);
    assert_eq!(entry["vsize"], want);
    assert_eq!(entry["ancestorsize"], fund_v + want);
    assert_eq!(entry["descendantsize"], want);
    assert_ne!(entry["vsize"], weight / 4);
    let verbose = rpc_ok(&ctx, "getrawmempool", vec![json!(true)]);
    assert_eq!(verbose[&hex]["vsize"], want);
    assert_eq!(
        entry, verbose[&hex],
        "getmempoolentry must match verbose getrawmempool (including wtxid)"
    );
    let ids = rpc_ok0(&ctx, "getrawmempool");
    let arr = ids.as_array().expect("txid array");
    let mut sorted = arr.clone();
    sorted.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    assert_eq!(
        arr, &sorted,
        "non-verbose getrawmempool is display-hex sorted"
    );
}

#[tokio::test]
async fn rpc_tip_waits_for_received_work_and_fails_closed_on_abort() {
    let (ctx, _dir, hub) = ctx_regtest_hub();
    assert!(hub.register_ibd_tip_readers().is_none());
    hub.set_rpc_wait_tip_idle(true);
    assert!(hub.register_ibd_tip_readers().is_none(), "lane-only mode");
    hub.enable_rpc_wait_received_blocks();
    hub.set_max_tip_age_secs(1 << 62);
    assert!(!hub.in_ibd());
    let ctx = Arc::new(ctx);
    for method in ["getblockcount", "getbestblockhash"] {
        let readers = hub.register_ibd_tip_readers().unwrap();
        let rpc = Arc::clone(&ctx);
        let read = std::thread::spawn(move || dispatch(&rpc, method, vec![]));
        tokio::time::timeout(Duration::from_secs(5), readers.requested())
            .await
            .expect("RPC did not wait for IBD");
        hub.resume_rpc_tip_reads_for_follow();
        readers.release_if_idle(|| false);
        assert!(!read.is_finished());
        drop(readers);
        assert!(
            dispatch(&ctx, method, vec![]).is_err(),
            "a read just after abort must also fail"
        );
        hub.resume_rpc_tip_reads_for_follow();
        assert!(
            read.join().unwrap().is_err(),
            "a reader from the aborted session must still fail"
        );
        assert!(
            dispatch(&ctx, method, vec![]).is_ok(),
            "fresh tip-follow reads must recover without a new IBD session"
        );
        let readers = hub.register_ibd_tip_readers().unwrap();
        let rpc = Arc::clone(&ctx);
        let read = std::thread::spawn(move || dispatch(&rpc, method, vec![]));
        tokio::time::timeout(Duration::from_secs(5), readers.requested())
            .await
            .expect("second RPC did not wait for IBD");
        readers.finish();
        assert!(read.join().unwrap().is_ok(), "clean IBD shutdown");
        assert!(dispatch(&ctx, method, vec![]).is_ok(), "after IBD");
    }
    let _readers = hub.register_ibd_tip_readers().unwrap();
    assert!(matches!(
        hub.wait_received_tip_for_rpc(Duration::ZERO),
        Err(rbitcoin_net::error::NetError::Timeout)
    ));
}

fn ctx_regtest_hub() -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    ctx_regtest_hub_with_weight(300_000_000)
}

fn ctx_regtest_hub_with_weight(max_wu: u64) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    ctx_regtest_hub_on(rbitcoin_consensus::ChainParams::regtest(), max_wu)
}

fn ctx_regtest_hub_on(
    params: rbitcoin_consensus::ChainParams,
    max_wu: u64,
) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    let dir = TempDir::labeled("rpc-gen").expect("temp dir");
    let hub = open_regtest_hub(dir.join("store"), params);
    hub.ensure_genesis().unwrap();
    regtest_ctx(dir, hub, max_wu, true)
}

/// One 101-block regtest chain for tests that only need a mature coinbase.
/// Each caller copies the store and opens a fresh mempool.
fn mature_regtest_pad() -> &'static MatureRegtestPad {
    use std::sync::OnceLock;
    static PAD: OnceLock<MatureRegtestPad> = OnceLock::new();
    PAD.get_or_init(|| {
        let (ctx, dir, hub) = ctx_regtest_hub();
        rpc_ok(&ctx, "generate", vec![json!(101)]);
        ctx.query.flush().expect("flush mature pad");
        let store = dir.path().join("store");
        MatureRegtestPad {
            store,
            _dir: dir,
            _hub: hub,
        }
    })
}

struct MatureRegtestPad {
    store: std::path::PathBuf,
    _dir: TempDir,
    _hub: Arc<rbitcoin_net::ChainHub>,
}

fn ctx_from_mature_pad(max_wu: u64) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    ctx_from_mature_pad_relay(max_wu, true)
}

fn ctx_from_mature_pad_relay(
    max_wu: u64,
    relay: bool,
) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    ctx_from_mature_pad_with(rbitcoin_consensus::ChainParams::regtest(), max_wu, relay)
}

fn ctx_from_mature_pad_on(
    params: rbitcoin_consensus::ChainParams,
    max_wu: u64,
) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    ctx_from_mature_pad_with(params, max_wu, true)
}

fn ctx_from_mature_pad_with(
    params: rbitcoin_consensus::ChainParams,
    max_wu: u64,
    relay: bool,
) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    let dir = TempDir::labeled("rpc-gen").expect("temp dir");
    let dest = dir.path().join("store");
    rbitcoin_store::testutil::copy_store_tree(&mature_regtest_pad().store, &dest);
    let hub = open_regtest_hub(&dest, params);
    hub.ensure_genesis().unwrap();
    regtest_ctx(dir, hub, max_wu, relay)
}

fn open_regtest_hub(
    store: impl AsRef<std::path::Path>,
    params: rbitcoin_consensus::ChainParams,
) -> Arc<rbitcoin_net::ChainHub> {
    rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(store).unwrap(),
        params,
        rbitcoin_consensus::Milestone::NONE,
    )
    .into_arc()
}

fn regtest_ctx(
    dir: TempDir,
    hub: Arc<rbitcoin_net::ChainHub>,
    max_wu: u64,
    relay: bool,
) -> (RpcContext, TempDir, Arc<rbitcoin_net::ChainHub>) {
    let mp = MempoolHub::open_with_weight(dir.join("mempool"), hub.query.clone(), max_wu).unwrap();
    // The node names the network genesis before it serves RPC. Unset, that
    // height-0 coinbase stays an ordinary output (synthetic chains).
    hub.query.set_genesis_coinbase_txid(
        rbitcoin_consensus::ChainParams::regtest().genesis_coinbase_txid,
    );
    // The node attaches this pool before it serves RPC. Connects and
    // disconnects move the template mark on that same pool.
    assert!(hub.attach_mempool(Arc::clone(&mp)).is_ok());
    if relay {
        mp.set_relay_enabled(true);
    }
    let ctx = RpcContext {
        query: hub.query.clone(),
        mempool: mp,
        network: Network::Regtest,
        start: Instant::now(),
        stop: rbitcoin_rpc::methods::StopFlag::new(false),
        subversion: rbitcoin_primitives::rbitcoin_subversion(
            env!("CARGO_PKG_VERSION"),
            &[] as &[&str],
        )
        .unwrap(),
        regtest: Some(Arc::new(HubRegtest(Arc::clone(&hub)))),
        peers: rbitcoin_net::PeerHub::new(),
        chain: Arc::clone(&hub),
        addrman: Arc::new(std::sync::Mutex::new(rbitcoin_net::AddrMan::default())),

        logpath: String::new(),
        active: Arc::new(std::sync::Mutex::new(RpcActive::default())),

        blocksonly: false,
        package_dialect: false,
        client_version: 190_000,
    };
    (ctx, dir, hub)
}

fn p2wpkh_regtest() -> (String, ScriptBuf) {
    use bitcoin::{Address, WPubkeyHash};
    let wpkh = WPubkeyHash::from_byte_array([0x75; 20]);
    let script = ScriptBuf::new_p2wpkh(&wpkh);
    let addr = Address::from_script(&script, BtcNetwork::Regtest)
        .expect("p2wpkh script is a valid address");
    (addr.to_string(), script)
}

fn assert_getblock_core_header_keys(obj: &Value, header: &Value) {
    assert!(obj["difficulty"].as_f64().is_some(), "difficulty: {obj}");
    assert_eq!(obj["difficulty"], header["difficulty"]);
    let vh = obj["versionHex"].as_str().expect("versionHex");
    assert_eq!(vh.len(), 8);
    assert_eq!(vh, header["versionHex"].as_str().unwrap());
    let cw = obj["chainwork"].as_str().expect("chainwork");
    assert_eq!(cw.len(), 64);
    assert_eq!(cw, header["chainwork"].as_str().unwrap());
}

/// `getblock` verbosities 1..=4 (active and stale after `invalidateblock`):
/// size/strippedsize/weight, fee, `coinbase_tx` (plus segwit witness/u32 version
/// formatting), and `vin[].prevout`.
#[test]
fn getblock_verbosity_size_prevout_coinbase_tx_and_stale() {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::{Sequence, TxIn, Witness};

    // Segwit coinbase reserved value and uint32 version in `coinbase_tx_json`.
    let segwit_cb = Transaction {
        version: bitcoin::transaction::Version(-1),
        lock_time: bitcoin::absolute::LockTime::from_consensus(7),
        input: vec![TxIn {
            script_sig: ScriptBuf::from_bytes(vec![0x01, 0x66]),
            sequence: Sequence(0xffff_fffe),
            witness: Witness::from_slice(&[[0u8; 32]]),
            ..Default::default()
        }],
        output: vec![],
    };
    assert_eq!(
        coinbase_tx_json(&segwit_cb),
        json!({
            "version": 0xffff_ffffu32,
            "locktime": 7,
            "sequence": 0xffff_fffeu32,
            "coinbase": "0166",
            "witness": "00".repeat(32),
        })
    );

    let (ctx, _dir, _hub) = mature_ctx();
    let parent_sat = generated_coinbase_value(&ctx, 1);
    let (hex, _) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
    send_raw_ok(&ctx, &hex);
    let tip = gen_one(&ctx)[0].clone();
    let parent_hash = rpc_ok(&ctx, "getblockhash", vec![json!(1)]);
    let parent = rpc_ok(&ctx, "getblock", vec![parent_hash, json!(2)]);

    // Verbosity 0..=2 size/weight/strippedsize, coinbase fields, confirmed raw tx, and fee.
    let v2 = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(2)]);
    let coinbase = &v2["tx"][0];
    assert!(
        coinbase["vin"][0].get("coinbase").is_some(),
        "coinbase vin must use Bitcoin Core's coinbase field: {coinbase}"
    );
    assert!(
        coinbase["vin"][0].get("txid").is_none(),
        "coinbase vin must not expose a normal prevout: {coinbase}"
    );
    let confirmed = dispatch(
        &ctx,
        "getrawtransaction",
        vec![coinbase["txid"].clone(), json!(true)],
    )
    .unwrap();
    assert_eq!(confirmed["confirmations"], json!(1));
    assert_eq!(confirmed["blockhash"], tip);
    assert_eq!(confirmed["blocktime"], confirmed["time"]);
    let raw = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(0)]);
    let block: bitcoin::Block =
        deserialize(&rbitcoin_primitives::hex_decode(raw.as_str().unwrap()).unwrap()).unwrap();
    assert_eq!(v2["size"].as_u64().unwrap(), block.total_size() as u64);
    assert_eq!(v2["weight"].as_u64().unwrap(), block.weight().to_wu());
    assert_eq!(
        v2["strippedsize"].as_u64().unwrap(),
        (block.weight().to_wu() - block.total_size() as u64) / 3
    );
    let v1 = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(1)]);
    for field in ["size", "strippedsize", "weight"] {
        assert!(v1[field].is_u64(), "v1 {field} missing: {v1}");
        assert_eq!(v1[field], v2[field], "v1 vs v2 {field}");
    }
    let txs = v2["tx"].as_array().unwrap();
    assert!(txs[0].get("fee").is_none(), "coinbase must omit fee: {v2}");
    let fee = txs[1]["fee"].as_f64().expect("spend fee");
    assert!((fee - (1_000.0 / 1e8)).abs() < 1e-10, "fee={fee} v2={v2}");
    assert_btc_amount(&txs[1]["fee"], 1_000.0 / 1e8);
    assert!(txs[1]["vin"][0].get("prevout").is_none(), "{v2}");

    // Verbosity 1..=4 coinbase_tx and prevout while active.
    let want_cb = expected_coinbase_tx(&v2["tx"][0]);
    for verbosity in [1, 2, 3] {
        let blk = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(verbosity)]);
        assert_eq!(blk["coinbase_tx"], want_cb, "verbosity {verbosity}: {blk}");
    }
    for verbosity in [3, 4] {
        let v3 = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(verbosity)]);
        assert_no_fee_or_prevout(&v3["tx"][0]);
        assert_confirmed_spend_v2(&v3["tx"][1], &parent);
    }

    // After invalidateblock: size/strippedsize/weight, coinbase_tx, and prevout persist.
    rpc_ok(&ctx, "invalidateblock", vec![tip.clone()]);
    assert_stale_getblock_fields(&ctx, &tip, &v1, &want_cb, &parent);
}

fn assert_stale_getblock_fields(
    ctx: &RpcContext,
    tip: &Value,
    active_v1: &Value,
    want_cb: &Value,
    parent: &Value,
) {
    for verbosity in [1, 2, 3] {
        let stale = rpc_ok(ctx, "getblock", vec![tip.clone(), json!(verbosity)]);
        assert_eq!(stale["confirmations"], json!(-1), "{stale}");
        for field in ["size", "strippedsize", "weight"] {
            assert!(
                stale[field].is_u64(),
                "v{verbosity} {field} missing: {stale}"
            );
            assert_eq!(stale[field], active_v1[field], "v{verbosity} {field}");
        }
        if verbosity == 3 {
            assert_eq!(stale["coinbase_tx"], *want_cb, "{stale}");
            assert_confirmed_spend_v2(&stale["tx"][1], parent);
        }
    }
}

/// Core `ValueFromAmount`: every BTC amount and BTC/kvB rate is a JSON number
/// with exactly eight decimals, never `50.0`, `49.99999`, or `1e-6`.
#[test]
fn btc_amounts_print_eight_decimals() {
    let (ctx, _dir, _hub) = mature_ctx();
    let text = |v: &Value| serde_json::to_string(v).unwrap();
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 1_000);
    let txid = json!(spend.compute_txid().to_string());
    send_raw_ok(&ctx, &hex);
    let mempool_out = rpc_ok(&ctx, "gettxout", vec![txid.clone(), json!(0)]);
    assert_eq!(text(&mempool_out["value"]), "49.99999000", "{mempool_out}");
    let raw = rpc_ok(&ctx, "getrawtransaction", vec![txid, json!(true)]);
    assert_eq!(text(&raw["vout"][0]["value"]), "49.99999000", "{raw}");
    let (dust_hex, _) = spend_generated_coinbase(&ctx, 2, 100, op_true_script());
    let decoded = rpc_ok(&ctx, "decoderawtransaction", vec![json!(dust_hex)]);
    assert_eq!(
        text(&decoded["vout"][0]["value"]),
        "0.00000100",
        "{decoded}"
    );

    let hash = rpc_ok(&ctx, "getblockhash", vec![json!(2)]);
    let blk = rpc_ok(&ctx, "getblock", vec![hash, json!(2)]);
    let coinbase = &blk["tx"][0];
    assert_eq!(text(&coinbase["vout"][0]["value"]), "50.00000000", "{blk}");
    let confirmed = rpc_ok(&ctx, "gettxout", vec![coinbase["txid"].clone(), json!(0)]);
    assert_eq!(text(&confirmed["value"]), "50.00000000", "{confirmed}");

    let net = rpc_ok0(&ctx, "getnetworkinfo");
    assert_eq!(text(&net["relayfee"]), "0.00000100", "{net}");
    assert_eq!(text(&net["incrementalfee"]), "0.00000100", "{net}");

    let mp = &ctx.mempool;
    for height in 1..=2_100 {
        let block = rbitcoin_net::fee_history::HistoricalFeeBlock {
            p10_sat_kvb: Some(1_050),
            txstat_bytes: 8,
        };
        mp.insert_backfill_fee_block(height, block, None);
    }
    mp.mark_fee_dirty();
    let smart = rpc_ok(&ctx, "estimatesmartfee", vec![json!(2)]);
    assert_eq!(text(&smart["feerate"]), "0.00001050", "{smart}");
    let raw_fee = rpc_ok(&ctx, "estimaterawfee", vec![json!(2)]);
    assert_eq!(text(&raw_fee["feerate"]), "0.00001050", "{raw_fee}");
}

/// Core `coinbase_tx` from a verbosity 2 coinbase row.
fn expected_coinbase_tx(cb: &Value) -> Value {
    let vin = &cb["vin"][0];
    let mut want = json!({
        "version": cb["version"],
        "locktime": cb["locktime"],
        "sequence": vin["sequence"],
        "coinbase": vin["coinbase"],
    });
    if let Some(w) = vin["txinwitness"].as_array().and_then(|s| s.first()) {
        want["witness"] = w.clone();
    }
    want
}

/// A reorg can seat another block at the requested hash's height (or its
/// parent height) between lookups: `getblock` still returns the requested
/// hash's own body, prevouts, coinbase, and `previousblockhash`.
#[test]
fn getblock_mid_reorg_and_header_parent_preservation() {
    // 1. Confirmed slot at the requested height replaced: body/prevouts/coinbase stay intact.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let parent_sat = generated_coinbase_value(&ctx, 1);
        let (hex, spend) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
        send_raw_ok(&ctx, &hex);
        let tip = gen_one(&ctx)[0].clone();
        let before = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(3)]);
        let height = Height(before["height"].as_u64().unwrap() as u32);
        let (other_fk, _) = ctx
            .query
            .header_at_height(Height(height.0 - 1))
            .unwrap()
            .unwrap();
        ctx.query
            .store()
            .confirmed
            .set(&rbitcoin_store::ClassCWrite::new(), height, other_fk)
            .unwrap();
        let spend_txid = hash_hex_display(&spend.compute_txid().to_byte_array());
        for verbosity in [1, 3] {
            let mid = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(verbosity)]);
            assert_eq!(mid["hash"], tip, "{mid}");
            assert_eq!(mid["confirmations"], json!(-1), "{mid}");
            assert_eq!(mid["merkleroot"], before["merkleroot"], "{mid}");
            assert_eq!(mid["coinbase_tx"], before["coinbase_tx"], "{mid}");
            let txs = mid["tx"].as_array().unwrap();
            let second = if verbosity == 1 {
                txs[1].clone()
            } else {
                txs[1]["txid"].clone()
            };
            assert_eq!(second, json!(spend_txid), "{mid}");
            if verbosity == 3 {
                assert_eq!(
                    mid["tx"][1]["vin"][0]["prevout"],
                    before["tx"][1]["vin"][0]["prevout"]
                );
            }
        }
    }

    // 2. Confirmed slot at height-1 replaced: previousblockhash is still the header's parent.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let tip = gen_one(&ctx)[0].clone();
        let before = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(1)]);
        let height = Height(before["height"].as_u64().unwrap() as u32);
        let (other_fk, _) = ctx
            .query
            .header_at_height(Height(height.0 - 2))
            .unwrap()
            .unwrap();
        ctx.query
            .store()
            .confirmed
            .set(
                &rbitcoin_store::ClassCWrite::new(),
                Height(height.0 - 1),
                other_fk,
            )
            .unwrap();
        for verbosity in [1, 2] {
            let blk = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(verbosity)]);
            assert_eq!(
                blk["previousblockhash"], before["previousblockhash"],
                "verbosity {verbosity}: {blk}"
            );
        }
    }
}

/// `getblock` tip/nextblock/confirmations reads: reflects a tip mined during
/// the read, fails with `-32603` when the tip read fails, and reports `-1`
/// with no `nextblockhash` when the confirmed slot holds a foreign branch.
#[test]
fn getblock_tip_reorg_and_read_error_neighborhood() {
    let (ctx, _dir, _hub) = mature_ctx();
    let tip_hash = rpc_ok0(&ctx, "getbestblockhash");
    let tip_h = rpc_ok0(&ctx, "getblockcount").as_u64().unwrap();
    for (n, verbosity) in [1, 2].into_iter().enumerate() {
        on_next_chain_view(ChainViewHookPoint::BeforeRecheck, |ctx: &RpcContext| {
            gen_one(ctx);
        });
        let blk = rpc_ok(&ctx, "getblock", vec![tip_hash.clone(), json!(verbosity)]);
        let next = rpc_ok(&ctx, "getblockhash", vec![json!(tip_h + 1)]);
        assert_eq!(blk["nextblockhash"], next, "verbosity {verbosity}: {blk}");
        assert_eq!(
            blk["confirmations"],
            json!(n + 2),
            "verbosity {verbosity}: {blk}"
        );
    }

    let h1 = rpc_ok(&ctx, "getblockhash", vec![json!(1)]);
    for verbosity in [1, 2] {
        on_next_chain_view(ChainViewHookPoint::BeforeRecheck, |ctx: &RpcContext| {
            ctx.query.fail_next_header_read_cancelled()
        });
        let e = dispatch(&ctx, "getblock", vec![h1.clone(), json!(verbosity)])
            .expect_err("a failed tip read must fail the call");
        assert_eq!(e["code"], ERR_INTERNAL, "verbosity {verbosity}: {e}");
    }

    let (foreign, _) = ctx.query.header_at_height(Height(3)).unwrap().unwrap();
    ctx.query
        .store()
        .confirmed
        .set(&rbitcoin_store::ClassCWrite::new(), Height(2), foreign)
        .unwrap();
    for verbosity in [1, 2] {
        let blk = rpc_ok(&ctx, "getblock", vec![h1.clone(), json!(verbosity)]);
        assert_eq!(
            blk["confirmations"],
            json!(-1),
            "verbosity {verbosity}: {blk}"
        );
        assert!(blk.get("nextblockhash").is_none(), "{blk}");
    }
}

/// Corrupted parent `create.loc` (`n_out = 255`) and an `input.body` edge
/// past the parent's outputs both return Core's undo error at verbosities 2/3
/// while verbosity 0 still returns the raw block.
#[test]
fn getblock_unreadable_undo_and_unresolved_prevout_error() {
    for corrupt_edge in [false, true] {
        let (ctx, dir, _hub) = mature_ctx();
        let parent_sat = generated_coinbase_value(&ctx, 1);
        let (hex, _) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
        send_raw_ok(&ctx, &hex);
        let tip = gen_one(&ctx)[0].clone();
        if corrupt_edge {
            let cb_fk = generated_coinbase_fk(&ctx, 1);
            let mut edge = cb_fk.0.to_le_bytes();
            edge[5..].copy_from_slice(&[7, 0, 0]);
            rewrite_edge_naming(&dir, cb_fk, edge);
        } else {
            let parent_cb = generated_coinbase_txid(&ctx, 1);
            set_create_n_out(&ctx, &dir, &parent_cb, 0xff);
        }
        assert_undo_unreadable(&ctx, &tip);
    }
}

/// Overwrite one create's `n_out` byte in `create.loc` (`txout_strides:u8`,
/// `n_out:u8`). Strides are kept, so every later create still reads.
fn set_create_n_out(ctx: &RpcContext, dir: &TempDir, txid: &[u8; 32], n_out: u8) {
    let (fk, _) = ctx.query.get_tx_by_txid(txid).unwrap().unwrap();
    let loc = walk_for(&dir.join("store"), "create.loc").expect("create.loc");
    let n_out_at = rbitcoin_store::delta_loc::loc_file_off(fk.0, 2) + 1;
    let f = std::fs::OpenOptions::new().write(true).open(loc).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&f, &[n_out], n_out_at).unwrap();
}

/// Core `blockToJSON`: undo that does not read fails the whole call with
/// `RPC_INTERNAL_ERROR`. Verbosity 0 needs no undo and still answers.
fn assert_undo_unreadable(ctx: &RpcContext, tip: &Value) {
    for verbosity in [2, 3] {
        let e = dispatch(ctx, "getblock", vec![tip.clone(), json!(verbosity)])
            .expect_err("unreadable undo must fail the call");
        assert_eq!(e["code"], ERR_INTERNAL, "verbosity {verbosity}: {e}");
        assert_eq!(
            e["message"],
            "Undo data expected but can't be read. This could be due to disk corruption or a conflict with a pruning event.",
            "{e}"
        );
    }
    let raw = dispatch(ctx, "getblock", vec![tip.clone(), json!(0)]);
    assert!(raw.is_ok(), "the block's own body still reads: {raw:?}");
}

fn generated_coinbase_fk(ctx: &RpcContext, height: u32) -> rbitcoin_primitives::Fk {
    let txid = generated_coinbase_txid(ctx, height);
    ctx.query.get_tx_by_txid(&txid).unwrap().unwrap().0
}

/// Overwrite the one `input.body` edge that names `parent:0` (8 bytes per
/// input: parent fk u40 LE, vout u24 LE). The file is pre-allocated with
/// trailing zeros, so the edge is found by its bytes.
fn rewrite_edge_naming(dir: &TempDir, parent: rbitcoin_primitives::Fk, edge: [u8; 8]) {
    let mut want = parent.0.to_le_bytes();
    want[5..].fill(0);
    let path = walk_for(&dir.join("store"), "input.body").expect("input.body");
    let bytes = std::fs::read(&path).unwrap();
    let hits: Vec<usize> = bytes
        .windows(8)
        .enumerate()
        .filter(|(_, w)| *w == want)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(hits.len(), 1, "one edge names {parent:?}: {hits:?}");
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&f, &edge, hits[0] as u64).unwrap();
}

/// Verbosity 2 needs each parent output's value for `fee`, and nothing else.
/// A parent whose own prevout edge does not decode still gives the fee.
/// Verbosity 3 and `getrawtransaction` verbosity 2 print `prevout.generated`
/// from that edge, so they fail with Core's undo error.
#[test]
fn getblock_verbosity_2_reads_only_parent_outputs() {
    let (ctx, dir, _hub) = mature_ctx();
    let (addr, _) = p2wpkh_regtest();
    let parent_sat = generated_coinbase_value(&ctx, 1);
    let (parent_hex, parent) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
    dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr), json!([parent_hex])],
    )
    .unwrap();
    let (child_hex, child) = spend_outpoint(&parent, 0, 2_000);
    let tip = rpc_ok(&ctx, "generateblock", vec![json!(addr), json!([child_hex])])["hash"].clone();
    // A null parent with a nonzero vout does not decode.
    rewrite_edge_naming(
        &dir,
        generated_coinbase_fk(&ctx, 1),
        [0, 0, 0, 0, 0, 7, 0, 0],
    );

    let v2 = dispatch(&ctx, "getblock", vec![tip.clone(), json!(2)])
        .unwrap_or_else(|e| panic!("the fee reads only parent outputs: {e}"));
    assert_btc_amount(&v2["tx"][1]["fee"], 2_000.0 / 1e8);
    let v3 = rpc_err(&ctx, "getblock", vec![tip.clone(), json!(3)]);
    assert_eq!(v3["code"], ERR_INTERNAL, "{v3}");
    let txid = hash_hex_display(&child.compute_txid().to_byte_array());
    let raw = rpc_err(&ctx, "getrawtransaction", vec![json!(txid), json!(2), tip]);
    assert_eq!(raw["code"], ERR_INTERNAL, "{raw}");
}

/// One-input spend of `prev:vout` to OP_TRUE, paying `fee` sats.
fn spend_outpoint(prev: &Transaction, vout: u32, fee: u64) -> (String, Transaction) {
    let spend = Transaction {
        version: bitcoin::transaction::Version::TWO,
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![tx_in_max(prev.compute_txid(), vout)],
        output: vec![TxOut {
            value: prev.output[vout as usize].value - Amount::from_sat(fee),
            script_pubkey: op_true_script(),
        }],
    };
    (
        rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&spend)),
        spend,
    )
}

/// Core keeps undo for a block a reorg disconnected, so a spend of an output
/// created earlier in that same block keeps its `fee` and `prevout`
/// (`generated: false`, this block's height), active and after
/// `invalidateblock`, from `getblock` and `getrawtransaction`.
#[test]
fn getblock_same_block_spend_prevout_active_and_disconnected() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (addr, _) = p2wpkh_regtest();
    let parent_sat = generated_coinbase_value(&ctx, 1);
    let (parent_hex, parent) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
    let (child_hex, child) = spend_outpoint(&parent, 0, 1_000);
    let tip = dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr), json!([parent_hex, child_hex])],
    )
    .unwrap()["hash"]
        .clone();
    let height = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(1)])["height"].clone();
    let child_txid = hash_hex_display(&child.compute_txid().to_byte_array());
    let check = |label: &str| {
        let blk = rpc_ok(&ctx, "getblock", vec![tip.clone(), json!(3)]);
        let row = &blk["tx"][2];
        assert_eq!(row["txid"], json!(child_txid), "{label}: {blk}");
        assert_btc_amount(&row["fee"], 1_000.0 / 1e8);
        let prevout = &row["vin"][0]["prevout"];
        assert_eq!(prevout["generated"], json!(false), "{label}: {prevout}");
        assert_eq!(prevout["height"], height, "{label}: {prevout}");
        assert_btc_amount(&prevout["value"], (parent_sat - 1_000) as f64 / 1e8);
        assert_eq!(
            prevout["scriptPubKey"]["hex"],
            json!("51"),
            "{label}: {prevout}"
        );
        let raw = dispatch(
            &ctx,
            "getrawtransaction",
            vec![json!(child_txid), json!(2), tip.clone()],
        )
        .unwrap();
        assert_eq!(raw["vin"][0]["prevout"], *prevout, "{label}: {raw}");
        assert_eq!(raw["fee"], row["fee"], "{label}: {raw}");
        blk["confirmations"].clone()
    };
    assert_eq!(check("active"), json!(1));
    // Fence miss while the block is still active still places the parent.
    ctx.query
        .store()
        .height_fence_pop_tip(Height(height.as_u64().unwrap() as u32));
    assert_eq!(check("fence-miss"), json!(1));
    rpc_ok(&ctx, "invalidateblock", vec![tip.clone()]);
    assert_eq!(check("disconnected"), json!(-1));
}

/// The stale-branch walk counts `walk_max` blocks below the requested one. A
/// branch exactly that deep still reaches its active ancestor; one block
/// deeper does not place the parent, which callers report as Core's `-32603`.
#[test]
fn off_chain_create_height_walk_reaches_the_cap() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (addr, _) = p2wpkh_regtest();
    let parent_sat = generated_coinbase_value(&ctx, 1);
    let (parent_hex, parent) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
    let first = dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr), json!([parent_hex])],
    )
    .unwrap()["hash"]
        .clone();
    let height = rpc_ok(&ctx, "getblock", vec![first.clone(), json!(1)])["height"]
        .as_u64()
        .unwrap() as u32;
    let (child_hex, _) = spend_outpoint(&parent, 0, 1_000);
    let second =
        rpc_ok(&ctx, "generateblock", vec![json!(addr), json!([child_hex])])["hash"].clone();
    rpc_ok(&ctx, "invalidateblock", vec![first]);
    let hash = parse_hash32_display(second.as_str().unwrap()).unwrap();
    let (second_fk, _) = ctx.query.get_header_by_hash(&hash).unwrap().unwrap();
    let parent_txid = parent.compute_txid().to_byte_array();
    let (parent_fk, _) = ctx.query.get_tx_by_txid(&parent_txid).unwrap().unwrap();
    // Two stale blocks, then the active ancestor two blocks down.
    let at_cap = off_chain_create_height(&ctx, second_fk, parent_fk, 2).unwrap();
    assert_eq!(at_cap, Some(height));
    let past_cap = off_chain_create_height(&ctx, second_fk, parent_fk, 1).unwrap();
    assert_eq!(past_cap, None);
}

fn object_keys(v: &serde_json::Value) -> Vec<&str> {
    v.as_object()
        .expect("header object")
        .keys()
        .map(String::as_str)
        .collect()
}

/// `serde_json::Map` walks in sorted order (`preserve_order` is off). This is
/// the order `keys()` and `to_string` show for an active header with no
/// previous or next hash.
const HEADER_KEYS_ACTIVE: &[&str] = &[
    "bits",
    "chainwork",
    "confirmations",
    "difficulty",
    "hash",
    "height",
    "mediantime",
    "merkleroot",
    "nTx",
    "nonce",
    "target",
    "time",
    "version",
    "versionHex",
];

#[test]
fn getblock_named_verbose_genesis_and_hex() {
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    let genesis = rpc_ok(&ctx, "getblockhash", vec![json!(0)]);
    let named = named(json!({"blockhash": genesis.clone(), "verbose": true}));
    let v = dispatch(&ctx, "getblock", named).unwrap();
    assert!(
        v.get("previousblockhash").is_none(),
        "genesis omits previousblockhash: {v}"
    );
    assert_eq!(v["tx"].as_array().unwrap().len(), 1);
    let hex = rpc_ok(&ctx, "getblock", vec![genesis.clone(), json!(0)]);
    assert!(hex.as_str().unwrap().len() > 160);
    let genesis_hdr = rpc_ok(&ctx, "getblockheader", vec![genesis.clone()]);
    assert!(
        genesis_hdr.get("previousblockhash").is_none(),
        "{genesis_hdr}"
    );
    assert_eq!(
        object_keys(&genesis_hdr),
        HEADER_KEYS_ACTIVE,
        "{genesis_hdr}"
    );
    assert_eq!(genesis_hdr["target"].as_str().unwrap().len(), 64);
    let info = rpc_ok0(&ctx, "getblockchaininfo");
    assert_eq!(info["bits"], genesis_hdr["bits"]);
    assert_eq!(info["target"], genesis_hdr["target"]);
    let diff = serde_json::to_string(&rpc_ok0(&ctx, "getdifficulty")).unwrap();
    assert!(!diff.contains('e') && !diff.contains('E'), "{diff}");
    dispatch(
        &ctx,
        "generatetoaddress",
        vec![json!(1), json!(p2wpkh_regtest().0)],
    )
    .unwrap();
    let parent = rpc_ok(&ctx, "getblockheader", vec![genesis]);
    assert!(parent["nextblockhash"].as_str().is_some(), "{parent}");
    let mut parent_keys = HEADER_KEYS_ACTIVE.to_vec();
    parent_keys.push("nextblockhash");
    parent_keys.sort_unstable();
    assert_eq!(object_keys(&parent), parent_keys, "{parent}");
    let tip = rpc_ok0(&ctx, "getbestblockhash");
    let tip_hdr = rpc_ok(&ctx, "getblockheader", vec![tip.clone()]);
    assert!(tip_hdr.get("nextblockhash").is_none(), "{tip_hdr}");
    let mut tip_keys = HEADER_KEYS_ACTIVE.to_vec();
    tip_keys.push("previousblockhash");
    tip_keys.sort_unstable();
    assert_eq!(object_keys(&tip_hdr), tip_keys, "{tip_hdr}");
    let parent_hash = tip_hdr["previousblockhash"].clone();
    rpc_ok(&ctx, "invalidateblock", vec![tip.clone()]);
    let gone = rpc_ok(&ctx, "getblockheader", vec![tip.clone()]);
    assert_eq!(gone["confirmations"], json!(-1), "{gone}");
    assert_eq!(gone["previousblockhash"], parent_hash);
    let body = rpc_ok(&ctx, "getblock", vec![tip, json!(1)]);
    assert_eq!(body["confirmations"], json!(-1), "{body}");
    assert!(!body["tx"].as_array().unwrap().is_empty(), "{body}");

    check_miniwallet_raw_scan_and_gettxout();
}

fn check_miniwallet_raw_scan_and_gettxout() {
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    let hashes = dispatch(
        &ctx,
        "generatetodescriptor",
        vec![json!(2), json!("raw(51)")],
    )
    .unwrap();
    assert_eq!(hashes.as_array().unwrap().len(), 2);
    assert_eq!(rpc_ok0(&ctx, "getblockcount"), json!(2));
    let tip = rpc_ok0(&ctx, "getbestblockhash");
    let blk = rpc_ok(&ctx, "getblock", vec![tip, json!(1)]);
    let txid = blk["tx"].as_array().unwrap()[0].as_str().unwrap();
    let utxo = rpc_ok(&ctx, "gettxout", vec![json!(txid), json!(0)]);
    assert!(utxo["confirmations"].as_u64().unwrap() >= 1);
    assert_eq!(utxo["coinbase"], true);
    assert_eq!(utxo["scriptPubKey"]["hex"], "51");
    let tips = rpc_ok0(&ctx, "getchaintips");
    assert_eq!(tips[0]["status"], "active");
    assert_eq!(tips[0]["height"], 2);
    assert_eq!(
        rpc_ok(&ctx, "waitforblockheight", vec![json!(2), json!(100)])["height"],
        2
    );
    let idx = rpc_ok0(&ctx, "getindexinfo");
    assert_eq!(idx["txindex"]["synced"], true);
    assert_eq!(idx["txindex"]["best_block_height"], 2);
    assert_eq!(
        rpc_ok(&ctx, "getindexinfo", vec![json!("txindex")])["txindex"]["synced"],
        true
    );
    assert_eq!(
        rpc_ok(&ctx, "getindexinfo", vec![json!("coinstatsindex")]),
        json!({})
    );
}

/// A stored header whose `bits` decode to a zero target carries all-ones
/// work, as a corrupted record can. Chainwork through it saturates like
/// `sum_header_work` instead of wrapping (or panicking in a debug build):
/// on a side branch, and on the active chain, where the cold chain-work
/// prefix is the first sum to reach it.
#[test]
fn corrupt_header_chainwork_saturates() {
    let (ctx, _dir, hub) = ctx_regtest_hub();
    let mined = rpc_ok(&ctx, "generate", vec![json!(3)]);
    let (parent_fk, parent) = ctx.query.header_at_height(Height(1)).unwrap().unwrap();
    let mut bad = rbitcoin_store::HeaderRecord {
        prev_fk: parent_fk,
        bits: 0,
        ..parent.clone()
    };
    bad.hash = wire_header_from_record(&bad, parent.hash)
        .block_hash()
        .to_byte_array();
    let bad_fk = ctx.query.put_header(&bad).unwrap();
    let saturated = json!("ff".repeat(32));
    let bad_hex = BlockHash::from_byte_array(bad.hash).to_string();
    let header = rpc_ok(&ctx, "getblockheader", vec![json!(bad_hex)]);
    assert_eq!(header["chainwork"], saturated, "{header}");
    ctx.query
        .store()
        .confirmed
        .set(&rbitcoin_store::ClassCWrite::new(), Height(2), bad_fk)
        .unwrap();
    hub.test_clear_chain_work_prefix();
    let start = mined[0].as_str().unwrap();
    let (status, body) = rest_text(&ctx, &format!("/rest/headers/2/{start}.json"), "");
    assert_rest_ok(status, &body);
    let rows: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(rows[1]["hash"], json!(bad_hex), "{body}");
    assert_eq!(rows[1]["chainwork"], saturated, "{body}");
    let above = rpc_ok(&ctx, "getblockheader", vec![mined[2].clone()]);
    assert_eq!(above["chainwork"], saturated, "{above}");
}

/// Core `mediantime` on an inactive header is the median of that header and
/// up to 10 ancestors, not the header's own timestamp.
#[test]
fn inactive_header_mediantime_is_branch_median() {
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    let addr = p2wpkh_regtest().0;
    let mut hashes = Vec::new();
    for i in 0..14u32 {
        // Height 3 (i == 2) sits above the 11-block window of height 14; pulling
        // a 12th timestamp into the median would shift the result upward.
        let t = if i == 2 {
            1_700_050_000u64
        } else {
            1_700_000_000u64 + u64::from(i) * 1_000
        };
        rpc_ok(&ctx, "setmocktime", vec![json!(t)]);
        let mined = rpc_ok(&ctx, "generatetoaddress", vec![json!(1), json!(addr)]);
        hashes.push(mined.as_array().unwrap()[0].clone());
    }
    let old_tip = hashes[13].clone();
    rpc_ok(&ctx, "invalidateblock", vec![hashes[11].clone()]);
    let gone = rpc_ok(&ctx, "getblockheader", vec![old_tip.clone()]);
    assert_eq!(gone["confirmations"], json!(-1), "{gone}");
    assert_eq!(gone["height"], json!(14), "{gone}");
    assert_eq!(gone["previousblockhash"], hashes[12], "{gone}");
    // Heights 4..=14 (i = 3..=13). Sorted median is height 9 (i = 8): 1_700_008_000.
    assert_eq!(gone["mediantime"], json!(1_700_008_000u64), "{gone}");
    let body = rpc_ok(&ctx, "getblock", vec![old_tip, json!(1)]);
    assert_eq!(body["confirmations"], json!(-1), "{body}");
    assert_eq!(body["mediantime"], gone["mediantime"], "{body}");
    // Short inactive branch reaching genesis stops at h == 0.
    rpc_ok(&ctx, "invalidateblock", vec![hashes[0].clone()]);
    let h2 = rpc_ok(&ctx, "getblockheader", vec![hashes[1].clone()]);
    assert_eq!(h2["confirmations"], json!(-1), "{h2}");
    assert_eq!(h2["mediantime"], json!(1_700_000_000u64), "{h2}");
}

/// A tip wait answers with the read that ended it. A tip that moves after
/// that read, while the call waits for its next store permit, is not the
/// answer.
#[test]
fn tip_wait_answers_with_the_read_that_ended_it() {
    // 1. The read finds no tip. Genesis lands next.
    {
        let (ctx, _dir) = ctx_empty();
        let reply =
            http_wait_moved_after_read(ctx, "waitforblockheight", json!([1, 60_000]), |ctx| {
                ctx.chain.ensure_genesis().unwrap();
            });
        assert!(rpc_message(&reply["error"]).contains("no tip"), "{reply}");
    }

    // 2. The read sees the target height. The tip is invalidated next.
    {
        let (ctx, _dir, hub) = ctx_regtest_hub();
        rpc_ok(&ctx, "generate", vec![json!(2)]);
        let tip = hub.tip_hash().expect("hash");
        let reply =
            http_wait_moved_after_read(ctx, "waitforblockheight", json!([2, 60_000]), move |_| {
                request_task_runtime()
                    .block_on(hub.invalidate_block_async(tip))
                    .expect("invalidate tip");
            });
        assert_eq!(reply["result"]["height"], 2, "{reply}");
        assert_eq!(reply["result"]["hash"], json!(tip.to_string()), "{reply}");
    }

    // 3. `waitfornewblock` finds no starting tip. Genesis lands next.
    {
        let (ctx, _dir) = ctx_empty();
        let reply = http_wait_moved_after_read(ctx, "waitfornewblock", json!([60_000]), |ctx| {
            ctx.chain.ensure_genesis().unwrap();
        });
        assert!(rpc_message(&reply["error"]).contains("no tip"), "{reply}");
    }
}

/// Posts `method` with the store budget held, lets its first tip read
/// through, runs `act` while the call waits for its next store permit, and
/// returns the JSON-RPC reply.
fn http_wait_moved_after_read(
    ctx: RpcContext,
    method: &str,
    params: Value,
    act: impl FnOnce(&RpcContext) + Send + 'static,
) -> Value {
    use rbitcoin_query::ApiSurface;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let ctx = Arc::new(ctx);
        ctx.query.set_api_read_budget(1);
        let budget = ctx.query.api_read_budget();
        let mut hold = budget.acquire(ApiSurface::Rpc).await;
        let state = crate::server::gbt_app(Arc::clone(&ctx));
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let waiter = tokio::spawn(rbitcoin_rpc::server::rpc_post(
            axum::extract::State(state),
            axum::extract::Request::new(axum::body::Body::from(body.to_string())),
        ));
        let waiting = |n: usize| {
            let budget = Arc::clone(&budget);
            async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    while budget.waiting(ApiSurface::Rpc) < n {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .expect("the call waits on the store budget");
            }
        };
        waiting(1).await;
        // Queue behind the read before releasing it, so the permit comes back
        // here before the call can take it again for dispatch.
        let next = tokio::spawn({
            let budget = Arc::clone(&budget);
            async move { budget.acquire(ApiSurface::Rpc).await }
        });
        waiting(2).await;
        drop(hold);
        hold = next.await.unwrap();
        waiting(1).await;
        // `act` blocks on the tip-accept lane, which refuses a tokio thread.
        let act_ctx = Arc::clone(&ctx);
        std::thread::spawn(move || act(&act_ctx)).join().unwrap();
        drop(hold);
        let response = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the wait answered")
            .unwrap();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    })
}

/// Tip waits: missing tip fails immediately without sleeping, `invalidateblock`
/// wakes `waitfornewblock`, and `note_template_update` wakes GBT longpoll.
#[test]
fn tip_wait_missing_tip_invalidate_and_gbt_longpoll_wake() {
    // 1. Missing tip errors immediately without waiting out the timeout.
    {
        let (ctx, _dir) = ctx_empty();
        let t0 = Instant::now();
        let err = rpc_err(&ctx, "waitforblockheight", vec![json!(1), json!(5_000)]);
        assert!(
            t0.elapsed() < Duration::from_millis(200),
            "waitforblockheight slept out a missing tip: {:?}",
            t0.elapsed()
        );
        assert!(rpc_message(&err).contains("no tip"), "{err}");
    }

    // 2. Invalidating the tip wakes `waitfornewblock` with the lower height.
    {
        let (ctx, _dir, hub) = ctx_regtest_hub();
        rpc_ok(&ctx, "generate", vec![json!(2)]);
        let height = hub.tip_height().expect("height");
        let tip = hub.tip_hash().expect("hash");
        let got = http_wait_woken_by(ctx, "waitfornewblock", json!([60_000]), move || {
            request_task_runtime()
                .block_on(hub.invalidate_block_async(tip))
                .expect("invalidate tip");
        });
        assert!(got["error"].is_null(), "{got}");
        assert!(
            got["result"]["height"].as_u64().unwrap() < u64::from(height),
            "{got}"
        );
    }

    // 3. A mempool template bump wakes a GBT longpoll whose tip has not moved.
    {
        let (ctx, _dir, _hub) = ctx_regtest_hub();
        let id = dispatch(
            &ctx,
            "getblocktemplate",
            vec![json!({ "rules": ["segwit"] })],
        )
        .unwrap()["longpollid"]
            .as_str()
            .unwrap()
            .to_string();
        let mp = Arc::clone(&ctx.mempool);
        let got = http_wait_woken_by(
            ctx,
            "getblocktemplate",
            json!([{ "rules": ["segwit"], "longpollid": id }]),
            move || mp.note_template_update(),
        );
        assert!(got["result"]["height"].is_number(), "{got}");
        assert_ne!(
            got["result"]["longpollid"].as_str(),
            Some(id.as_str()),
            "the reply carries the template update that woke it: {got}"
        );
    }
}

/// Invalidating the tip must not publish the stump on either the hub tip
/// broadcast or the mempool template watch when a heavier held branch is
/// still applied afterwards. A one-shot wait returns the replacement fork.
#[test]
fn invalidate_publishes_the_replacement_fork_not_the_stump() {
    let (ctx, _dir, hub) = ctx_regtest_hub();
    gen_one(&ctx);
    let start = hub.tip_hash().expect("tip");
    let mp = Arc::clone(&ctx.mempool);
    assert!(mp.begin_pool_maintenance());
    assert_eq!(mp.template_prev(), Some(start.to_byte_array()));
    let genesis = hub.block_at_height(0).unwrap().unwrap().block_hash();
    let t0 = hub.tip_header().unwrap().time;
    let spk = op_true_script();
    let side = rbitcoin_consensus::mine_regtest_paying(genesis, t0 + 10, 1, spk.clone(), vec![]);
    let side_tip =
        rbitcoin_consensus::mine_regtest_paying(side.block_hash(), t0 + 11, 2, spk, vec![]);
    let fork_tip = side_tip.block_hash();
    assert_ne!(side.block_hash(), start);
    hub.hold_body(Arc::new(side), false);
    hub.hold_body(Arc::new(side_tip), false);
    let mut tips = hub.subscribe_tips();
    let genesis_raw = genesis.to_byte_array();
    let saw_stump = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    // The scope joins the watcher, also when the wait panics.
    struct StopOnDrop(Arc<AtomicBool>);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    std::thread::scope(|scope| {
        let stop_watcher = StopOnDrop(Arc::clone(&stop));
        let mp = Arc::clone(&mp);
        let saw_stump = Arc::clone(&saw_stump);
        let stop_watch = Arc::clone(&stop);
        scope.spawn(move || {
            while !stop_watch.load(Ordering::Relaxed) {
                if mp.template_prev() == Some(genesis_raw) {
                    saw_stump.store(true, Ordering::Relaxed);
                }
                std::thread::yield_now();
            }
        });
        let invalidator = Arc::clone(&hub);
        let got = http_wait_woken_by(ctx, "waitfornewblock", json!([60_000]), move || {
            request_task_runtime()
                .block_on(invalidator.invalidate_block_async(start))
                .expect("invalidate tip");
        });
        drop(stop_watcher);
        let fork_hex = rbitcoin_rpc::methods::hash_hex_display(&fork_tip.to_byte_array());
        assert_eq!(got["result"]["hash"], fork_hex, "{got}");
    });
    let mut saw = Vec::new();
    while let Ok(ev) = tips.try_recv() {
        saw.push(ev.hash);
    }
    assert!(
        !saw.contains(&genesis),
        "invalidate published the stump before the replacement fork: {saw:?}"
    );
    assert_eq!(saw.last().copied(), Some(fork_tip), "{saw:?}");
    assert!(
        !saw_stump.load(Ordering::Relaxed),
        "invalidate published the stump on the template watch"
    );
    assert_eq!(mp.template_prev(), Some(fork_tip.to_byte_array()));
}

/// Holds a 3-block competing fork branching off height 99; returns `(fork_tip, block_100_hash)`.
fn hold_three_block_fork_at_99(hub: &rbitcoin_net::ChainHub) -> (BlockHash, BlockHash) {
    let parent = hub.block_at_height(99).unwrap().unwrap();
    let t0 = parent.header.time;
    let spk = op_true_script();
    let b0 = rbitcoin_consensus::mine_regtest_paying(
        parent.block_hash(),
        t0 + 10,
        100,
        spk.clone(),
        vec![],
    );
    let b1 =
        rbitcoin_consensus::mine_regtest_paying(b0.block_hash(), t0 + 11, 101, spk.clone(), vec![]);
    let b2 = rbitcoin_consensus::mine_regtest_paying(b1.block_hash(), t0 + 12, 102, spk, vec![]);
    let fork_tip = b2.block_hash();
    for b in [b0, b1, b2] {
        hub.hold_body(Arc::new(b), false);
    }
    let cut = hub.block_at_height(100).unwrap().unwrap().block_hash();
    (fork_tip, cut)
}

/// Invalidating across a heavier held fork: (1) evicting a mature mempool tx
/// on the stump still wakes a one-shot wait with the replacement fork; (2) on
/// a catch-up (relay-off) pool, `getblocktemplate` builds on the fork tip.
#[test]
fn invalidate_reorg_evicts_mempool_and_updates_catch_up_pool() {
    {
        let (ctx, _dir, hub) = mature_ctx();
        let mp = Arc::clone(&ctx.mempool);
        assert!(mp.begin_pool_maintenance());
        let (fork_tip, cut) = hold_three_block_fork_at_99(&hub);
        let spend = mature_coinbase_spend(&ctx, 49_9999_0000, op_true_script()).1;
        mp.admit(&spend).expect("mature coinbase spend");
        let invalidator = Arc::clone(&hub);
        let got = http_wait_woken_by(ctx, "waitfornewblock", json!([60_000]), move || {
            request_task_runtime()
                .block_on(invalidator.invalidate_block_async(cut))
                .expect("invalidate below maturity");
        });
        let fork_hex = rbitcoin_rpc::methods::hash_hex_display(&fork_tip.to_byte_array());
        assert_eq!(got["result"]["hash"], fork_hex, "{got}");
        assert_eq!(hub.tip_hash(), Some(fork_tip));
        assert_eq!(mp.template_prev(), Some(fork_tip.to_byte_array()));
    }

    {
        let (ctx, _dir, hub) = ctx_from_mature_pad_relay(300_000_000, false);
        let mp = Arc::clone(&ctx.mempool);
        assert!(!mp.pool_maintained());
        assert!(!mp.relay_enabled());
        let (fork_tip, cut) = hold_three_block_fork_at_99(&hub);
        request_task_runtime()
            .block_on(hub.invalidate_block_async(cut))
            .expect("invalidate");
        assert_eq!(hub.tip_hash(), Some(fork_tip));
        assert!(!mp.pool_maintained(), "maintenance hid the fork point");
        let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
        let fork_hex = rbitcoin_rpc::methods::hash_hex_display(&fork_tip.to_byte_array());
        assert_eq!(gbt["previousblockhash"], fork_hex, "{gbt}");
        assert_eq!(gbt["height"].as_u64(), Some(103), "{gbt}");
        // Later connects do not move the slot of a pool that is not
        // maintained, so the reorg leaves it empty and the store tip answers.
        assert_eq!(mp.template_prev(), None);
        let mined = hub.confirm_empty_regtest(1);
        assert!(mined.is_ok(), "{mined:?}");
        let next = hub.tip_hash().unwrap();
        assert_ne!(next, fork_tip);
        let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
        let next_hex = rbitcoin_rpc::methods::hash_hex_display(&next.to_byte_array());
        assert_eq!(gbt["previousblockhash"], next_hex, "{gbt}");
    }
}

/// Sends `method` through the HTTP handler, runs `act` once the call's first
/// reads are over, and returns the JSON-RPC reply. The call's own deadline is
/// at least a minute out, so a reply inside 10 s means `act` woke it.
fn http_wait_woken_by(
    ctx: RpcContext,
    method: &str,
    params: Value,
    act: impl FnOnce() + Send + 'static,
) -> Value {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        let ctx = Arc::new(ctx);
        ctx.query.set_api_read_budget(1);
        let budget = ctx.query.api_read_budget();
        let hold = budget.acquire(rbitcoin_query::ApiSurface::Rpc).await;
        let state = crate::server::gbt_app(Arc::clone(&ctx));
        let body = json!({ "jsonrpc": "1.0", "id": 1, "method": method, "params": params });
        let waiter = tokio::spawn(async move {
            rbitcoin_rpc::server::rpc_post(
                axum::extract::State(state),
                axum::extract::Request::new(axum::body::Body::from(body.to_string())),
            )
            .await
        });
        crate::server::pass_first_tip_reads(&ctx, hold).await;
        // `act` blocks on a runtime, which panics on a tokio thread.
        let act = std::thread::spawn(act);
        tokio::task::spawn_blocking(move || act.join())
            .await
            .expect("join")
            .expect("act");
        let response = tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .unwrap_or_else(|_| panic!("{method} still parked 10 s after the action"))
            .expect("join");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json-rpc reply")
    })
}

/// Disconnected Class A rows are not UTXOs (`gettxout` is null), and verbose
/// `getrawtransaction` / REST tx omit block fields both after `invalidateblock`
/// and mid-disconnect (before the height fence pops, including if another block
/// seats at that height).
#[test]
fn disconnected_tx_gettxout_and_verbose_getrawtransaction() {
    // 1. After invalidateblock: gettxout is null; verbose getrawtransaction & REST omit block fields.
    {
        let (ctx, _dir, _hub) = ctx_regtest_hub();
        let (addr, _) = p2wpkh_regtest();
        rpc_ok(&ctx, "generatetoaddress", vec![json!(2), json!(addr)]);
        let tip = rpc_ok0(&ctx, "getbestblockhash")
            .as_str()
            .unwrap()
            .to_string();
        let blk = rpc_ok(&ctx, "getblock", vec![json!(tip.clone()), json!(2)]);
        let cb_txid = blk["tx"][0]["txid"].as_str().unwrap().to_string();
        let live = dispatch(
            &ctx,
            "gettxout",
            vec![json!(cb_txid.clone()), json!(0), json!(false)],
        )
        .unwrap();
        assert_eq!(live["coinbase"], true, "{live}");
        let connected = dispatch(
            &ctx,
            "getrawtransaction",
            vec![json!(cb_txid.clone()), json!(true)],
        )
        .unwrap();
        assert_eq!(connected["confirmations"], json!(1), "{connected}");
        assert_eq!(connected["blockhash"], json!(tip), "{connected}");

        rpc_ok(&ctx, "invalidateblock", vec![json!(tip)]);
        let gone = dispatch(
            &ctx,
            "gettxout",
            vec![json!(cb_txid.clone()), json!(0), json!(false)],
        )
        .unwrap();
        assert!(
            gone.is_null(),
            "disconnected Class A row must not be a UTXO: {gone}"
        );
        let orphan = dispatch(
            &ctx,
            "getrawtransaction",
            vec![json!(cb_txid.clone()), json!(true)],
        )
        .unwrap_or_else(|e| panic!("verbose on a disconnected tx must not error: {e}"));
        assert_eq!(orphan["txid"], json!(cb_txid), "{orphan}");
        assert_eq!(orphan["in_mempool"], json!(false), "{orphan}");
        for field in ["confirmations", "blockhash", "blocktime", "time"] {
            assert!(orphan.get(field).is_none(), "{field}: {orphan}");
        }
        let hex = dispatch(
            &ctx,
            "getrawtransaction",
            vec![json!(cb_txid.clone()), json!(false)],
        )
        .unwrap();
        assert_eq!(orphan["hex"], hex, "{orphan}");
        let rest = dispatch_rest(&ctx, &format!("/rest/tx/{cb_txid}.json"), "", &[]);
        assert_eq!(
            rest.status,
            axum::http::StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&rest.body)
        );
        let body: serde_json::Value = serde_json::from_slice(&rest.body).unwrap();
        assert_eq!(body["txid"], json!(cb_txid), "{body}");
        assert!(body.get("confirmations").is_none(), "{body}");
    }

    // 2. Mid-disconnect (confirmed cleared before fence pops, and replaced by another block).
    {
        let (ctx, _dir, _hub) = ctx_regtest_hub();
        let (addr, _) = p2wpkh_regtest();
        rpc_ok(&ctx, "generatetoaddress", vec![json!(2), json!(addr)]);
        let tip = rpc_ok0(&ctx, "getbestblockhash")
            .as_str()
            .unwrap()
            .to_string();
        let blk = rpc_ok(&ctx, "getblock", vec![json!(tip.clone()), json!(2)]);
        let cb_txid = blk["tx"][0]["txid"].as_str().unwrap().to_string();
        let height = Height(blk["height"].as_u64().unwrap() as u32);
        ctx.query
            .store()
            .confirmed
            .disconnect_tip(&rbitcoin_store::ClassCWrite::new(), height)
            .unwrap();
        let mid = dispatch(
            &ctx,
            "getrawtransaction",
            vec![json!(cb_txid.clone()), json!(true)],
        )
        .unwrap_or_else(|e| panic!("verbose mid-disconnect must not error: {e}"));
        assert_eq!(mid["txid"], json!(cb_txid), "{mid}");
        for field in ["confirmations", "blockhash", "blocktime", "time"] {
            assert!(mid.get(field).is_none(), "{field}: {mid}");
        }
        let (other_fk, other) = ctx
            .query
            .header_at_height(Height(height.0 - 1))
            .unwrap()
            .unwrap();
        ctx.query
            .store()
            .confirmed
            .set(&rbitcoin_store::ClassCWrite::new(), height, other_fk)
            .unwrap();
        let replaced = dispatch(
            &ctx,
            "getrawtransaction",
            vec![json!(cb_txid.clone()), json!(true)],
        )
        .unwrap_or_else(|e| panic!("verbose after replacement must not error: {e}"));
        assert_ne!(
            replaced["blockhash"],
            json!(hash_hex_display(&other.hash)),
            "{replaced}"
        );
        for field in ["confirmations", "blockhash", "blocktime", "time"] {
            assert!(replaced.get(field).is_none(), "{field}: {replaced}");
        }
    }
}

const TX_NOT_FOUND: &str =
    "No such mempool or blockchain transaction. Use gettransaction for wallet transactions.";
const TX_NOT_IN_BLOCK: &str =
    "No such transaction found in the provided block. Use gettransaction for wallet transactions.";
const TX_PRUNED: &str = "No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions.";

fn assert_raw_tx_error(err: &Value, code: i64, message: &str) {
    assert_eq!(err["code"], code, "{err}");
    assert_eq!(err["message"], message, "{err}");
    assert!(err.get("txid").is_none(), "{err}");
    assert!(err.get("hex").is_none(), "{err}");
}

fn assert_raw_tx_not_in_block(ctx: &RpcContext, txid: &str, verbose: Value, block: &str) {
    let err = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), verbose, json!(block)],
    )
    .unwrap_err();
    assert_raw_tx_error(&err, ERR_INVALID_ADDRESS_OR_KEY, TX_NOT_IN_BLOCK);
}

fn assert_no_fee_or_prevout(tx: &Value) {
    assert!(tx.get("fee").is_none(), "{tx}");
    assert!(tx["vin"][0].get("prevout").is_none(), "{tx}");
}

fn assert_btc_amount(amount: &Value, expect: f64) {
    let text = serde_json::to_string(amount).unwrap();
    assert!(text.contains('.'), "amount must be BTC, not sats: {text}");
    assert!(amount.as_u64().is_none(), "{amount}");
    let got = amount.as_f64().expect("btc amount");
    assert!(
        (got - expect).abs() < 1e-8,
        "got={got} expect={expect} {amount}"
    );
}

fn assert_blockhash_misses(ctx: &RpcContext, txid: &str, block_x: &str, block_y: &str) -> String {
    assert_raw_tx_not_in_block(ctx, txid, json!(true), block_y);
    let parent2 = generated_coinbase_value(ctx, 2);
    let (hex2, spend2) = spend_generated_coinbase(ctx, 2, parent2 - 2_000, op_true_script());
    let mem_txid = hash_hex_display(&spend2.compute_txid().to_byte_array());
    send_raw_ok(ctx, &hex2);
    assert_raw_tx_not_in_block(ctx, &mem_txid, json!(true), block_x);
    assert_raw_tx_not_in_block(ctx, &mem_txid, json!(0), block_y);
    let unknown = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(true), json!("00".repeat(32))],
    )
    .unwrap_err();
    assert_raw_tx_error(&unknown, ERR_INVALID_ADDRESS_OR_KEY, "Block hash not found");
    assert_bad_blockhash_rejected(ctx, txid);
    mem_txid
}

fn assert_bad_blockhash_rejected(ctx: &RpcContext, txid: &str) {
    for bad in [json!(true), json!("foobar")] {
        let err = dispatch(
            ctx,
            "getrawtransaction",
            vec![json!(txid), json!(true), bad],
        )
        .unwrap_err();
        assert!(err["code"].as_i64().unwrap() < 0, "{err}");
        assert!(err.get("txid").is_none(), "{err}");
    }
}

fn assert_active_block_verbosity(
    ctx: &RpcContext,
    txid: &str,
    hex: &str,
    block_x: &str,
    parent: &Value,
) {
    let raw0 = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(0), json!(block_x)],
    )
    .unwrap();
    assert_eq!(raw0.as_str().unwrap(), hex);
    let raw_false = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(false), json!(block_x)],
    )
    .unwrap();
    assert_eq!(raw_false.as_str().unwrap(), hex);
    let verbose = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(true), json!(block_x)],
    )
    .unwrap();
    assert_eq!(verbose["txid"], json!(txid), "{verbose}");
    assert_eq!(verbose["hex"], json!(hex), "{verbose}");
    assert_eq!(verbose["in_active_chain"], json!(true), "{verbose}");
    assert_eq!(verbose["blockhash"], json!(block_x), "{verbose}");
    assert!(verbose["confirmations"].as_i64().unwrap() > 0, "{verbose}");
    assert!(verbose.get("time").is_some(), "{verbose}");
    assert!(verbose.get("blocktime").is_some(), "{verbose}");
    assert_no_fee_or_prevout(&verbose);
    let v1 = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(1), json!(block_x)],
    )
    .unwrap();
    assert_eq!(v1["in_active_chain"], json!(true), "{v1}");
    assert_no_fee_or_prevout(&v1);
    assert_verbosity_2_prevout(ctx, txid, block_x, parent);
}

fn assert_confirmed_spend_v2(obj: &Value, parent: &Value) {
    assert_btc_amount(&obj["fee"], 1_000.0 / 1e8);
    let prevout = &obj["vin"][0]["prevout"];
    let parent_cb = &parent["tx"][0];
    assert_eq!(prevout["generated"], json!(true), "{prevout}");
    assert_eq!(prevout["height"], parent["height"], "{prevout}");
    assert_btc_amount(
        &prevout["value"],
        parent_cb["vout"][0]["value"].as_f64().unwrap(),
    );
    for key in ["asm", "hex", "type"] {
        assert_eq!(
            prevout["scriptPubKey"][key], parent_cb["vout"][0]["scriptPubKey"][key],
            "{key} {prevout}"
        );
        assert!(!prevout["scriptPubKey"][key].as_str().unwrap().is_empty());
    }
}

fn assert_verbosity_2_prevout(ctx: &RpcContext, txid: &str, block_x: &str, parent: &Value) {
    let mut named = serde_json::Map::new();
    named.insert("txid".into(), json!(txid));
    named.insert("verbosity".into(), json!(2));
    named.insert("blockhash".into(), json!(block_x));
    let v2 = dispatch(ctx, "getrawtransaction", RpcParams::named(named)).unwrap();
    assert_eq!(v2["in_active_chain"], json!(true), "{v2}");
    assert_confirmed_spend_v2(&v2, parent);
}

fn assert_unscoped_and_mempool(
    ctx: &RpcContext,
    txid: &str,
    mem_txid: &str,
    block_x: &str,
    parent: &Value,
) {
    let no_hash = rpc_ok(ctx, "getrawtransaction", vec![json!(txid), json!(true)]);
    assert!(no_hash.get("in_active_chain").is_none(), "{no_hash}");
    assert_eq!(no_hash["txid"], json!(txid), "{no_hash}");
    let no_hash_v2 = rpc_ok(ctx, "getrawtransaction", vec![json!(txid), json!(2)]);
    assert!(no_hash_v2.get("in_active_chain").is_none(), "{no_hash_v2}");
    assert_confirmed_spend_v2(&no_hash_v2, parent);
    let mem_v2 = rpc_ok(ctx, "getrawtransaction", vec![json!(mem_txid), json!(2)]);
    assert!(mem_v2.get("in_active_chain").is_none(), "{mem_v2}");
    assert_eq!(mem_v2["in_mempool"], json!(true), "{mem_v2}");
    assert_no_fee_or_prevout(&mem_v2);
    let cb_txid = rpc_ok(ctx, "getblock", vec![json!(block_x), json!(1)])["tx"][0]
        .as_str()
        .unwrap()
        .to_string();
    let cb = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(cb_txid), json!(2), json!(block_x)],
    )
    .unwrap();
    assert_no_fee_or_prevout(&cb);
    assert!(cb["vin"][0].get("txid").is_none(), "{cb}");
    assert!(cb["vin"][0].get("coinbase").is_some(), "{cb}");
}

fn assert_missing_txid_and_rest(ctx: &RpcContext, txid: &str) -> String {
    for missing in ["00".repeat(32), "11".repeat(32)] {
        let err = rpc_err(ctx, "getrawtransaction", vec![json!(missing.clone())]);
        assert_raw_tx_error(&err, ERR_INVALID_ADDRESS_OR_KEY, TX_NOT_FOUND);
        let (status, body) = rest_text(ctx, &format!("/rest/tx/{missing}.json"), "");
        assert_rest_not_found(status, &body);
        assert!(body.contains("not found"), "{body}");
        for ext in ["bin", "hex"] {
            let (status, body) = rest_text(ctx, &format!("/rest/tx/{missing}.{ext}"), "");
            assert_rest_not_found(status, &body);
            assert!(body.contains(&format!("{missing} not found")), "{body}");
        }
    }
    let (status, body) = rest_text(ctx, &format!("/rest/tx/{txid}.json"), "");
    assert_rest_ok(status, &body);
    let genesis_hash = rpc_ok(ctx, "getblockhash", vec![json!(0)]);
    let genesis_tx = rpc_ok(ctx, "getblock", vec![genesis_hash, json!(1)])["tx"][0]
        .as_str()
        .unwrap()
        .to_string();
    let genesis_err = rpc_err(ctx, "getrawtransaction", vec![json!(genesis_tx.clone())]);
    assert_raw_tx_error(
        &genesis_err,
        ERR_INVALID_ADDRESS_OR_KEY,
        "The genesis block coinbase is not considered an ordinary transaction and cannot be retrieved",
    );
    genesis_tx
}

fn assert_inactive_block_and_pruned(
    ctx: &RpcContext,
    txid: &str,
    hex: &str,
    block_x: &str,
    block_y: String,
    genesis_tx: &str,
) {
    let h1_early = rpc_ok(ctx, "getblockhash", vec![json!(1)]);
    ctx.query.set_pruneheight(Some(Height(1))).unwrap();
    let pruned_block = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(true), h1_early],
    )
    .unwrap_err();
    assert_raw_tx_error(&pruned_block, ERR_MISC, "Block not available");
    let above_prune = dispatch(ctx, "getrawtransaction", vec![json!(txid), json!(true)])
        .unwrap_or_else(|e| panic!("unscoped lookup of an unpruned tx must succeed: {e}"));
    assert!(
        above_prune.get("in_active_chain").is_none(),
        "{above_prune}"
    );
    ctx.query.set_pruneheight(None).unwrap();
    rpc_ok(ctx, "invalidateblock", vec![json!(block_x)]);
    let inactive = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(txid), json!(true), json!(block_x)],
    )
    .unwrap_or_else(|e| panic!("inactive block must still return the tx: {e}"));
    assert_eq!(inactive["txid"], json!(txid), "{inactive}");
    assert_eq!(inactive["hex"], json!(hex), "{inactive}");
    assert_eq!(inactive["in_active_chain"], json!(false), "{inactive}");
    assert_eq!(inactive["blockhash"], json!(block_x), "{inactive}");
    assert_eq!(inactive["confirmations"], json!(0), "{inactive}");
    assert!(inactive.get("time").is_none(), "{inactive}");
    assert!(inactive.get("blocktime").is_none(), "{inactive}");
    assert_raw_tx_not_in_block(ctx, txid, json!(1), &block_y);
    let unscoped = dispatch(ctx, "getrawtransaction", vec![json!(txid), json!(true)])
        .unwrap_or_else(|e| panic!("lookup without blockhash must still succeed: {e}"));
    assert!(unscoped.get("in_active_chain").is_none(), "{unscoped}");
    let h1 = rpc_ok(ctx, "getblockhash", vec![json!(1)]);
    let h1_cb = rpc_ok(ctx, "getblock", vec![h1.clone(), json!(1)])["tx"][0]
        .as_str()
        .unwrap()
        .to_string();
    ctx.query.set_pruneheight(Some(Height(1))).unwrap();
    let pruned = rpc_err(ctx, "getrawtransaction", vec![json!(h1_cb.clone())]);
    assert_raw_tx_error(&pruned, ERR_INVALID_ADDRESS_OR_KEY, TX_PRUNED);
    let scoped = dispatch(
        ctx,
        "getrawtransaction",
        vec![json!(h1_cb.clone()), json!(true), h1],
    )
    .unwrap_err();
    assert_raw_tx_error(&scoped, ERR_MISC, "Block not available");
    let (status, body) = rest_text(ctx, &format!("/rest/tx/{h1_cb}.json"), "");
    assert_rest_not_found(status, &body);
    assert_eq!(body.trim_end(), format!("{h1_cb} not found"));
    for ext in ["hex", "bin"] {
        let (status, body) = rest_text(ctx, &format!("/rest/tx/{h1_cb}.{ext}"), "");
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND, "{ext}: {body}");
        assert_eq!(body.trim_end(), TX_PRUNED, "{ext}: {body}");
    }
    let genesis_still = rpc_err(ctx, "getrawtransaction", vec![json!(genesis_tx)]);
    assert_raw_tx_error(
        &genesis_still,
        ERR_INVALID_ADDRESS_OR_KEY,
        "The genesis block coinbase is not considered an ordinary transaction and cannot be retrieved",
    );
}

/// `getrawtransaction` reads `blockhash` and integer verbosity. A txid in a
/// different block, only in the mempool, or under an unknown hash is an error.
/// Verbosity 2 on a confirmed spend carries a BTC fee and `vin[].prevout`.
#[test]
fn getrawtransaction_blockhash_and_verbosity_2() {
    let (ctx, _dir, _hub) = mature_ctx();
    let parent_sat = generated_coinbase_value(&ctx, 1);
    let (hex, spend) = mature_coinbase_spend(&ctx, parent_sat - 1_000, op_true_script());
    let txid = hash_hex_display(&spend.compute_txid().to_byte_array());
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex.clone())]);
    let mined = gen_one(&ctx);
    let block_x = mined[0].as_str().unwrap().to_string();
    let next = gen_one(&ctx);
    let block_y = next[0].as_str().unwrap().to_string();
    let parent_hash = rpc_ok(&ctx, "getblockhash", vec![json!(1)]);
    let parent = rpc_ok(&ctx, "getblock", vec![parent_hash, json!(2)]);

    let mem_txid = assert_blockhash_misses(&ctx, &txid, &block_x, &block_y);
    assert_active_block_verbosity(&ctx, &txid, &hex, &block_x, &parent);
    assert_unscoped_and_mempool(&ctx, &txid, &mem_txid, &block_x, &parent);
    let genesis_tx = assert_missing_txid_and_rest(&ctx, &txid);
    assert_inactive_block_and_pruned(&ctx, &txid, &hex, &block_x, block_y, &genesis_tx);
}

/// `gettxout` rules: unspendable outputs (`OP_RETURN`, >10,000B script) are
/// null while 10,000B stays a coin (and REST `getutxos` agrees), mempool
/// spend/confirm transitions use the connected path, and `scriptPubKey`
/// matches `getrawtransaction` both unconfirmed and confirmed.
#[test]
fn gettxout_unspendable_leftover_and_script_pubkey() {
    use bitcoin::TxOut;

    // 1. Unspendable confirmed outputs are null; 10,000-byte script is a coin; REST agrees.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let (_, mut spend) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 101_000);
        spend
            .output
            .push(tx_out(1_000, ScriptBuf::from_bytes(vec![0x6a, 0x01, 0x07])));
        let mut big = vec![0x51];
        big.resize(10_001, 0x61);
        spend.output.push(TxOut {
            value: Amount::ZERO,
            script_pubkey: ScriptBuf::from_bytes(big),
        });
        spend.output.push(TxOut {
            value: Amount::ZERO,
            script_pubkey: ScriptBuf::from_bytes(vec![0x51; 10_000]),
        });
        let hex = serialize_hex(&spend);
        let (addr, _) = p2wpkh_regtest();
        rpc_ok(&ctx, "generateblock", vec![json!(addr), json!([hex])]);
        let txid = hash_hex_display(&spend.compute_txid().to_byte_array());
        assert!(
            !rpc_ok(&ctx, "gettxout", vec![json!(txid), json!(0)]).is_null(),
            "a spendable output is a coin"
        );
        let boundary = rpc_ok(&ctx, "gettxout", vec![json!(txid), json!(3)]);
        assert_eq!(
            boundary["scriptPubKey"]["hex"].as_str().map(str::len),
            Some(20_000),
            "a 10,000-byte script is still a coin: {boundary}"
        );
        for n in [1, 2] {
            let out = rpc_ok(&ctx, "gettxout", vec![json!(txid), json!(n)]);
            assert!(out.is_null(), "unspendable vout {n} is not a coin: {out}");
        }
        let (status, body) = rest_text(
            &ctx,
            &format!("/rest/getutxos/{txid}-0/{txid}-1/{txid}-2/{txid}-3.json"),
            "",
        );
        assert_rest_ok(status, &body);
        assert!(body.contains("\"bitmap\":\"1001\""), "{body}");
    }

    // 2. Mempool-spent hiding, post-generate confirmation, and scriptPubKey parity.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let p2wpkh = ScriptBuf::from_bytes([&[0x00, 0x14][..], &[0x07; 20]].concat());
        let (hex, spend) = mature_coinbase_spend(&ctx, 50_0000_0000 - 1_000, p2wpkh);
        send_raw_ok(&ctx, &hex);
        let cb_txid = hash_hex_display(&spend.input[0].previous_output.txid.to_byte_array());
        let hidden = rpc_ok(&ctx, "gettxout", vec![json!(cb_txid.clone()), json!(0)]);
        assert!(
            hidden.is_null(),
            "default include_mempool must hide mempool-spent confirmed out: {hidden}"
        );
        let shown = dispatch(
            &ctx,
            "gettxout",
            vec![json!(cb_txid), json!(0), json!(false)],
        )
        .unwrap();
        assert_eq!(shown["coinbase"], true, "{shown}");
        assert!(shown["confirmations"].as_u64().unwrap() >= 1, "{shown}");

        let tid = spend.compute_txid();
        let txid = hash_hex_display(&tid.to_byte_array());
        let described = || {
            rpc_ok(&ctx, "getrawtransaction", vec![json!(txid), json!(true)])["vout"][0]
                ["scriptPubKey"]
                .clone()
        };
        let unconfirmed = rpc_ok(&ctx, "gettxout", vec![json!(txid), json!(0)]);
        assert_eq!(unconfirmed["confirmations"], 0, "{unconfirmed}");
        assert_eq!(unconfirmed["scriptPubKey"], described());
        assert_eq!(unconfirmed["scriptPubKey"]["type"], "witness_v0_keyhash");
        assert!(
            unconfirmed["scriptPubKey"]["address"]
                .as_str()
                .unwrap()
                .starts_with("bcrt1q"),
            "{unconfirmed}"
        );

        gen_one(&ctx);
        assert!(
            !ctx.mempool.contains(&tid),
            "generate must drop a tx it just confirmed"
        );
        let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
        assert!(
            !gbt["transactions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["txid"].as_str() == Some(txid.as_str())),
            "template must not contain a tx the new tip already confirmed: {gbt}"
        );
        let confirmed = rpc_ok(&ctx, "gettxout", vec![json!(txid), json!(0)]);
        assert_eq!(confirmed["confirmations"], 1, "{confirmed}");
        assert_eq!(confirmed["scriptPubKey"], described());
    }
}

/// Core `BroadcastTransaction` returns `-27` when any of the submitted
/// transaction's own outputs is still a coin. A confirmed transaction whose
/// outputs are all spent is `txn-already-known`, as `testmempoolaccept` says.
#[test]
fn sendrawtransaction_confirmed_output_is_already_in_utxo_set() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, 50_0000_0000 - 1_000);
    let txid = hash_hex_display(&spend.compute_txid().to_byte_array());
    assert_eq!(
        rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex.clone())]),
        json!(txid)
    );
    // Live mempool duplicate is success, not the utxo-set error.
    assert_eq!(
        rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex.clone())]),
        json!(txid)
    );
    gen_one(&ctx);
    let utxo = rpc_ok(&ctx, "gettxout", vec![json!(txid.clone()), json!(0)]);
    assert!(utxo["confirmations"].as_u64().unwrap() >= 1, "{utxo}");
    let again = rpc_err(&ctx, "sendrawtransaction", vec![json!(hex.clone())]);
    assert_eq!(again["code"], ERR_VERIFY_ALREADY_IN_UTXO_SET, "{again}");
    assert_eq!(
        again["message"], "Transaction outputs already in utxo set",
        "{again}"
    );
    // The historical fee is over this cap. Core still answers -27: the coin
    // check is before maxfeerate.
    let capped = dispatch(
        &ctx,
        "sendrawtransaction",
        vec![json!(hex.clone()), json!("0.00000001")],
    )
    .unwrap_err();
    assert_eq!(capped["code"], ERR_VERIFY_ALREADY_IN_UTXO_SET, "{capped}");
    assert_eq!(
        capped["message"], "Transaction outputs already in utxo set",
        "{capped}"
    );

    // nVersion outside 1/2 is an RPC reject for a new tx. A confirmed output
    // still in the set is -27 first. generateblock mines the tx without that
    // RPC gate.
    let (addr, _) = p2wpkh_regtest();
    let odd_sat = generated_coinbase_value(&ctx, 2);
    let (_, mut odd) = spend_generated_coinbase(&ctx, 2, odd_sat - 1_000, op_true_script());
    odd.version = bitcoin::transaction::Version::non_standard(0xffff_ffffu32 as i32);
    let odd_hex = rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&odd));
    dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr), json!([odd_hex.clone()])],
    )
    .unwrap();
    let odd_again = rpc_err(&ctx, "sendrawtransaction", vec![json!(odd_hex)]);
    assert_eq!(
        odd_again["code"], ERR_VERIFY_ALREADY_IN_UTXO_SET,
        "{odd_again}"
    );
    assert_eq!(
        odd_again["message"], "Transaction outputs already in utxo set",
        "{odd_again}"
    );

    // Genesis is confirmed and has no spender. It is not a coin.
    let genesis = regtest_genesis();
    let genesis_hex =
        rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&genesis.txdata[0]));
    let genesis_err = rpc_err(&ctx, "sendrawtransaction", vec![json!(genesis_hex)]);
    assert_eq!(genesis_err["code"], ERR_VERIFY_REJECTED, "{genesis_err}");
    assert_eq!(genesis_err["message"], "coinbase", "{genesis_err}");

    let child = child_of(&spend, 1_000);
    dispatch(
        &ctx,
        "sendrawtransaction",
        vec![json!(rbitcoin_primitives::hex_encode(
            bitcoin::consensus::encode::serialize(&child)
        ))],
    )
    .unwrap();
    gen_one(&ctx);
    let spent = rpc_err(&ctx, "sendrawtransaction", vec![json!(hex.clone())]);
    assert_eq!(spent["code"], ERR_VERIFY_REJECTED, "{spent}");
    assert_eq!(spent["message"], "txn-already-known", "{spent}");
    // The parent output is spent, but the tx index still has its value.
    // The fee is checked only after the inputs resolve, so this stays
    // txn-already-known rather than the max-fee error.
    let spent_capped = dispatch(
        &ctx,
        "sendrawtransaction",
        vec![json!(hex), json!("0.00000001")],
    )
    .unwrap_err();
    assert_eq!(spent_capped["code"], ERR_VERIFY_REJECTED, "{spent_capped}");
    assert_eq!(
        spent_capped["message"], "txn-already-known",
        "{spent_capped}"
    );

    // Not a coin, so the implied fee must not become the max-fee error.
    let genesis = regtest_genesis();
    let genesis_spend = one_sat_spend(bitcoin::OutPoint {
        txid: genesis.txdata[0].compute_txid(),
        vout: 0,
    });
    let genesis_fee = rpc_err(&ctx, "sendrawtransaction", vec![json!(genesis_spend)]);
    assert_eq!(genesis_fee["code"], ERR_VERIFY_ERROR, "{genesis_fee}");
    assert_eq!(
        genesis_fee["message"], "bad-txns-inputs-missingorspent",
        "{genesis_fee}"
    );

    let (addr, _) = p2wpkh_regtest();
    let op_sat = generated_coinbase_value(&ctx, 3) - 1_000;
    let (op_hex, op_tx) =
        spend_generated_coinbase(&ctx, 3, op_sat, ScriptBuf::from_bytes(vec![0x6a]));
    dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr.clone()), json!([op_hex])],
    )
    .unwrap();
    let op_spend = one_sat_spend(bitcoin::OutPoint {
        txid: op_tx.compute_txid(),
        vout: 0,
    });
    let op_fee = rpc_err(&ctx, "sendrawtransaction", vec![json!(op_spend)]);
    assert_eq!(op_fee["code"], ERR_VERIFY_ERROR, "{op_fee}");
    assert_eq!(
        op_fee["message"], "bad-txns-inputs-missingorspent",
        "{op_fee}"
    );

    // A disconnected coinbase does not return to the mempool. Its output is
    // archive-only, so the implied fee must not become the max-fee error.
    let mined = rpc_ok(&ctx, "generateblock", vec![json!(addr), json!([])]);
    let blk = rpc_ok(&ctx, "getblock", vec![mined["hash"].clone(), json!(2)]);
    let cb_txid = blk["tx"][0]["txid"].as_str().unwrap();
    rpc_ok(&ctx, "invalidateblock", vec![mined["hash"].clone()]);
    let archived = one_sat_spend(bitcoin::OutPoint {
        txid: Txid::from_byte_array(parse_hash32_display(cb_txid).unwrap()),
        vout: 0,
    });
    let archived_fee = rpc_err(&ctx, "sendrawtransaction", vec![json!(archived)]);
    assert_eq!(archived_fee["code"], ERR_VERIFY_ERROR, "{archived_fee}");
    assert_eq!(
        archived_fee["message"], "bad-txns-inputs-missingorspent",
        "{archived_fee}"
    );

    // OP_RETURN was never a coin, so it does not make the resubmit -27. Once
    // the spendable output is spent, the resubmit is txn-already-known.
    let parent_sat = generated_coinbase_value(&ctx, 5) - 1_000;
    let (_, mut parent) = spend_generated_coinbase(&ctx, 5, parent_sat, op_true_script());
    parent.output.push(bitcoin::TxOut {
        value: Amount::ZERO,
        script_pubkey: ScriptBuf::from_bytes(vec![0x6a]),
    });
    let parent_hex =
        rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&parent));
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(parent_hex.clone())]);
    let child = child_of(&parent, 1_000);
    dispatch(
        &ctx,
        "sendrawtransaction",
        vec![json!(rbitcoin_primitives::hex_encode(
            bitcoin::consensus::encode::serialize(&child)
        ))],
    )
    .unwrap();
    gen_one(&ctx);
    let parent_again = rpc_err(&ctx, "sendrawtransaction", vec![json!(parent_hex)]);
    assert_eq!(parent_again["code"], ERR_VERIFY_REJECTED, "{parent_again}");
    assert_eq!(
        parent_again["message"], "txn-already-known",
        "{parent_again}"
    );
}

/// Core reject precedence: loose coinbase (`coinbase` / `bad-cb-length`),
/// invalid tx before fee cap (`bad-txns-in-belowout` / `bad-txns-inputs-duplicate`),
/// and spending a mempool `OP_RETURN` is a script reject rather than max-fee.
#[test]
fn sendraw_and_testmempoolaccept_reject_precedence() {
    let (ctx, _dir, _hub) = mature_ctx();

    // 1. Loose coinbase reject reasons in testmempoolaccept.
    let genesis = regtest_genesis();
    let test_one =
        |tx: &Transaction| rpc_ok(&ctx, "testmempoolaccept", vec![json!([serialize_hex(tx)])]);
    let rows = test_one(&genesis.txdata[0]);
    assert_eq!(rows[0]["reject-reason"], "coinbase", "{rows}");
    let mut short = genesis.txdata[0].clone();
    short.input[0].script_sig = op_true_script();
    let rows = test_one(&short);
    assert_eq!(rows[0]["reject-reason"], "bad-cb-length", "{rows}");

    // 2. Overspend and duplicate input report their -26 reason before maxfeerate.
    let spk = op_true_script();
    let over = generated_coinbase_value(&ctx, 1) + 1;
    let (overspend, _) = spend_generated_coinbase(&ctx, 1, over, spk.clone());
    let (_, mut repeated) = spend_generated_coinbase(&ctx, 2, 1_000, spk);
    repeated.input.push(repeated.input[0].clone());
    for (hex, reason) in [
        (overspend, "bad-txns-in-belowout"),
        (serialize_hex(&repeated), "bad-txns-inputs-duplicate"),
    ] {
        let err = rpc_err(&ctx, "sendrawtransaction", vec![json!(hex)]);
        assert_eq!(err["code"], ERR_VERIFY_REJECTED, "{err}");
        assert!(
            err["message"].as_str().unwrap_or("").starts_with(reason),
            "{err}"
        );
    }

    // 3. Spending a mempool OP_RETURN is a script reject, not a max-fee cap error.
    let value = generated_coinbase_value(&ctx, 1) - 1_000;
    let (hex, parent) = mature_coinbase_spend(&ctx, value, ScriptBuf::from_bytes(vec![0x6a]));
    dispatch(
        &ctx,
        "sendrawtransaction",
        vec![json!(hex), json!(0), json!("50")],
    )
    .unwrap();
    let spend = one_sat_spend(bitcoin::OutPoint {
        txid: parent.compute_txid(),
        vout: 0,
    });
    let err = rpc_err(&ctx, "sendrawtransaction", vec![json!(spend)]);
    assert_eq!(err["code"], ERR_VERIFY_REJECTED, "{err}");
    let msg = err["message"].as_str().unwrap_or("");
    assert!(
        msg.starts_with("mempool-script-verify-flag-failed") && msg.contains("0x6a"),
        "{err}"
    );
}

fn mature_coinbase_spend(
    ctx: &RpcContext,
    keep_sat: u64,
    script: ScriptBuf,
) -> (String, Transaction) {
    spend_generated_coinbase(ctx, 1, keep_sat, script)
}

fn spend_generated_coinbase(
    ctx: &RpcContext,
    height: u32,
    keep_sat: u64,
    script: ScriptBuf,
) -> (String, Transaction) {
    let hash = rpc_ok(ctx, "getblockhash", vec![json!(height)]);
    let blk = rpc_ok(ctx, "getblock", vec![hash, json!(2)]);
    let cb_txid = blk["tx"][0]["txid"].as_str().unwrap();
    let spend = tx_v2(
        vec![tx_in_max(
            Txid::from_byte_array(parse_hash32_display(cb_txid).unwrap()),
            0,
        )],
        vec![tx_out(keep_sat, script)],
    );
    (rbitcoin_primitives::hex_encode(serialize(&spend)), spend)
}

fn mature_coinbase_spend_hex(ctx: &RpcContext, keep_sat: u64) -> (String, Transaction) {
    mature_coinbase_spend(ctx, keep_sat, op_true_script())
}

fn generated_coinbase_txid(ctx: &RpcContext, height: u32) -> [u8; 32] {
    let hash = rpc_ok(ctx, "getblockhash", vec![json!(height)]);
    let blk = rpc_ok(ctx, "getblock", vec![hash, json!(1)]);
    parse_hash32_display(blk["tx"][0].as_str().unwrap()).unwrap()
}

fn generated_coinbase_value(ctx: &RpcContext, height: u32) -> u64 {
    let hash = rpc_ok(ctx, "getblockhash", vec![json!(height)]);
    let blk = rpc_ok(ctx, "getblock", vec![hash, json!(2)]);
    (blk["tx"][0]["vout"][0]["value"].as_f64().unwrap() * 100_000_000.0).round() as u64
}

/// A JSON number as a client writes it (`0.00001001`). `json!` on an `f64`
/// prints exponent form for small values.
fn json_num(text: &str) -> Value {
    serde_json::from_str(text).expect("JSON number")
}

/// sat/kvB as the BTC/kvB string a Core client sends.
fn btc_kvb(sat_kvb: u64) -> Value {
    json!(format!(
        "{}.{:08}",
        sat_kvb / 100_000_000,
        sat_kvb % 100_000_000
    ))
}

fn default_max_raw_fee_sat(weight: u64) -> u64 {
    let vsize = bitcoin::Weight::from_wu(weight).to_vbytes_ceil();
    10_000u64.saturating_mul(vsize)
}

fn pin_sendraw_maxfeerate_at_default_and_one_sat_over(ctx: &RpcContext, at: u32, over: u32) {
    let cb = generated_coinbase_value(ctx, at);
    let probe = spend_generated_coinbase(ctx, at, cb - 1, op_true_script()).1;
    let max_fee = default_max_raw_fee_sat(probe.weight().to_wu());
    assert!(max_fee > 0 && max_fee + 1 < cb, "max_fee={max_fee} cb={cb}");
    let (at_hex, _) = spend_generated_coinbase(ctx, at, cb - max_fee, op_true_script());
    let ok = send_raw_ok(ctx, &at_hex);
    assert!(
        ok.as_str().is_some(),
        "exact default 0.10 BTC/kvB must accept: {ok}"
    );
    let (over_hex, _) = spend_generated_coinbase(ctx, over, cb - max_fee - 1, op_true_script());
    // Pre-0.19 `allowhighfees`, which btcd rpcclient sends for a `/rbitcoin:`
    // subversion: `false` keeps the default cap, `true` lifts it. LND on a
    // modern subversion sends the default as `0.1` BTC/kvB.
    for params in [
        vec![json!(over_hex)],
        vec![json!(over_hex), json!(false)],
        vec![json!(over_hex), json_num("0.1")],
    ] {
        let e = dispatch(ctx, "sendrawtransaction", params).unwrap_err();
        assert_eq!(e["code"], ERR_VERIFY_ERROR, "{e}");
        assert_eq!(
            e["message"], "Fee exceeds maximum configured by user (e.g. -maxtxfee, maxfeerate)",
            "{e}"
        );
    }
    let ok = dispatch(
        ctx,
        "sendrawtransaction",
        vec![json!(over_hex), json!(true)],
    )
    .unwrap();
    assert!(
        ok.as_str().is_some(),
        "allowhighfees true must lift the cap: {ok}"
    );
}

fn pin_maxfeerate_json_shapes(ctx: &RpcContext) {
    // Core `AmountFromValue` is `-3`; only `ParseFeeRate`'s cap is `-8`.
    let too_high = "Fee rates larger than or equal to 1BTC/kvB are not accepted";
    let (invalid, range) = ("Invalid amount", "Amount out of range");
    for (v, code, msg) in [
        (json!(-1), ERR_TYPE_ERROR, range),
        (json!("-2"), ERR_TYPE_ERROR, range),
        (json_num("-0.01"), ERR_TYPE_ERROR, range),
        (json!(21_000_001), ERR_TYPE_ERROR, range),
        (json!(1), ERR_INVALID_PARAMETER, too_high),
        (json_num("1.5"), ERR_INVALID_PARAMETER, too_high),
        (json!("1.00000000"), ERR_INVALID_PARAMETER, too_high),
        (json_num("1e0"), ERR_INVALID_PARAMETER, too_high),
        (json!("nope"), ERR_TYPE_ERROR, invalid),
        (json!("0.000000001"), ERR_TYPE_ERROR, invalid),
        (json!("1e-9"), ERR_TYPE_ERROR, invalid),
        (json!(" 0.1"), ERR_TYPE_ERROR, invalid),
        (
            json!({}),
            ERR_TYPE_ERROR,
            "Amount is not a number or string",
        ),
        (
            json!([]),
            ERR_TYPE_ERROR,
            "Amount is not a number or string",
        ),
    ] {
        let e = rpc_err(ctx, "sendrawtransaction", vec![json!("00"), v.clone()]);
        assert_eq!(e["code"], code, "{v}: {e}");
        assert_eq!(e["message"], msg, "{v}: {e}");
    }
}

#[test]
fn sendrawtransaction_maxburnamount_rules_and_json_shapes() {
    let (ctx, _dir, _hub) = mature_ctx();
    let send = |hex: &str, cap: Value| {
        dispatch(
            &ctx,
            "sendrawtransaction",
            named(json!({ "hexstring": hex, "maxfeerate": 0, "maxburnamount": cap })),
        )
    };
    let (hex, spend) = mature_coinbase_spend(&ctx, 1_000, ScriptBuf::from_bytes(vec![0x6a]));
    let e = rpc_err(&ctx, "sendrawtransaction", vec![json!(hex.clone())]);
    assert!(rpc_message(&e).contains("maxburnamount"), "{e}");
    let short = send(&hex, json!("0.00000999")).unwrap_err();
    assert!(
        rpc_message(&short).contains("maxburnamount"),
        "amount-1 sat must reject: {short}"
    );
    for cap in [json!(0), json!(0.0)] {
        let e = send(&hex, cap.clone()).unwrap_err();
        assert!(
            rpc_message(&e).contains("maxburnamount"),
            "{cap} must still cap burn: {e}"
        );
    }
    for (cap, msg) in [
        (json!(-1), "Amount out of range"),
        (json!(true), "Amount is not a number or string"),
        (json!(""), "Invalid amount"),
        (json!("0.000000001"), "Invalid amount"),
        (json!("x.0"), "Invalid amount"),
    ] {
        let e = send(&hex, cap.clone()).unwrap_err();
        assert_eq!(e["code"], ERR_TYPE_ERROR, "{cap}: {e}");
        assert_eq!(e["message"], msg, "{cap}: {e}");
    }
    let pkg = rpc_err(&ctx, "submitpackage", vec![json!([hex.clone()])]);
    assert_eq!(pkg["code"], ERR_VERIFY_ERROR, "{pkg}");
    assert!(rpc_message(&pkg).contains("maxburnamount"), "{pkg}");
    ctx.mempool
        .admit(&spend)
        .expect("P2P/admit path is not capped by RPC maxburnamount");
    assert!(send(&hex, json!("0.00001000")).unwrap().as_str().is_some());

    // Core compares each burn output individually and counts invalid-op scripts as burns.
    let (ctx, _dir2, _hub2) = mature_ctx();
    let send = |hex: &str, cap: &str| {
        dispatch(
            &ctx,
            "sendrawtransaction",
            named(json!({ "hexstring": hex, "maxfeerate": 0, "maxburnamount": cap })),
        )
    };
    let (_, mut two_burns) = mature_coinbase_spend(&ctx, 1_000, ScriptBuf::from_bytes(vec![0x6a]));
    two_burns.output.push(two_burns.output[0].clone());
    assert!(send(&serialize_hex(&two_burns), "0.00001000")
        .expect("each burn output is at the cap, so the 2,000 sat total passes")
        .as_str()
        .is_some());
    for script in [vec![0x4c], vec![0xba]] {
        let (hex, _) =
            spend_generated_coinbase(&ctx, 2, 1_000, ScriptBuf::from_bytes(script.clone()));
        let e = send(&hex, "0.00000999").unwrap_err();
        assert_eq!(e["code"], ERR_VERIFY_ERROR, "{script:02x?}: {e}");
        assert_eq!(e["message"], MAX_BURN_MSG, "{script:02x?}: {e}");
    }
}

/// Spends each `(txid, vout)` into one OP_TRUE output of `value` sat.
fn spend_outpoints(prevs: &[(Txid, u32)], value: u64) -> Transaction {
    tx_v2(
        prevs
            .iter()
            .map(|&(txid, vout)| tx_in_rbf(txid, vout))
            .collect(),
        vec![op_true_out(value)],
    )
}

/// `RpcContext::package_dialect` turns on Core's `IsChildWithParentsTree`
/// gate for `submitpackage`: every member is a parent of the last one, and
/// no parent spends another. Off, the same packages get past that gate.
#[test]
fn submitpackage_topology_gate_follows_the_context() {
    let txid = |n: u8| bitcoin::Txid::from_byte_array([n; 32]);
    let hexes = |txs: &[&Transaction]| {
        json!(txs
            .iter()
            .map(|t| rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(*t)))
            .collect::<Vec<_>>())
    };
    let u1 = spend_outpoints(&[(txid(1), 0)], 1_000);
    let u2 = spend_outpoints(&[(txid(2), 0)], 1_000);
    let mut gp = spend_outpoints(&[(txid(3), 0)], 5_000);
    gp.output.push(gp.output[0].clone());
    let p = spend_outpoints(&[(gp.compute_txid(), 0)], 4_000);
    let c = spend_outpoints(&[(gp.compute_txid(), 1), (p.compute_txid(), 0)], 8_000);
    let mut burn = u2.clone();
    burn.output[0].script_pubkey = ScriptBuf::new_op_return([0xaa; 4]);
    let dir = TempDir::labeled("rpc-pkg-dialect").unwrap();
    let mut ctx = open_ctx(&dir);

    ctx.package_dialect = true;
    for pkg in [hexes(&[&u1, &u2]), hexes(&[&gp, &p, &c])] {
        let err = rpc_err(&ctx, "submitpackage", vec![pkg]);
        assert_eq!(err["code"], ERR_VERIFY_ERROR, "{err}");
        assert_eq!(
            err["message"],
            "package topology disallowed. not child-with-parents or parents depend on each other.",
            "{err}"
        );
    }
    // A single-tx package is never rejected by the topology gate.
    let one = dispatch(&ctx, "submitpackage", vec![hexes(&[&u1])]);
    assert!(
        !format!("{one:?}").contains("package topology disallowed"),
        "{one:?}"
    );
    // Core checks maxburnamount while it decodes, before the topology.
    let err = rpc_err(&ctx, "submitpackage", vec![hexes(&[&u1, &burn])]);
    assert!(rpc_message(&err).contains("maxburnamount"), "{err}");

    ctx.package_dialect = false;
    for pkg in [hexes(&[&u1, &u2]), hexes(&[&gp, &p, &c])] {
        let res = dispatch(&ctx, "submitpackage", vec![pkg]);
        assert!(
            !format!("{res:?}").contains("package topology disallowed"),
            "{res:?}"
        );
    }
}

/// Core `AcceptPackage` tries each member alone, in package order. A parent
/// over `maxfeerate` fails alone and stops package evaluation, but the other
/// parent still enters the pool, and the child is missing the first parent.
#[test]
fn submitpackage_over_max_parent_leaves_the_other_parent() {
    let (ctx, _dir, _hub) = mature_ctx();
    gen_one(&ctx);
    let spk = op_true_script();
    let (rich_hex, rich) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000_000, spk.clone());
    let (plain_hex, plain) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, spk);
    let child = spend_outpoints(
        &[(rich.compute_txid(), 0), (plain.compute_txid(), 0)],
        rich.output[0].value.to_sat() + plain.output[0].value.to_sat() - 10_000,
    );
    let child_hex = rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&child));
    let pkg = dispatch(
        &ctx,
        "submitpackage",
        vec![json!([rich_hex, plain_hex, child_hex])],
    )
    .unwrap();
    let rows = &pkg["tx-results"];
    let w = |t: &Transaction| hash_hex_display(&t.compute_wtxid().to_byte_array());
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    assert_eq!(rows[w(&rich)]["error"], "max feerate exceeded", "{pkg}");
    assert!(rows[w(&plain)].get("error").is_none(), "{pkg}");
    assert_eq!(
        rows[w(&plain)]["fees"]["base"],
        sat_btc_json(1_000),
        "{pkg}"
    );
    assert_eq!(
        rows[w(&child)]["error"],
        "bad-txns-inputs-missingorspent",
        "{pkg}"
    );
    let mp = &ctx.mempool;
    assert!(mp.contains(&plain.compute_txid()), "{pkg}");
    assert!(!mp.contains(&rich.compute_txid()), "{pkg}");
}

/// Esplora `POST /txs/package` arms the store budget. The `maxfeerate`
/// plan reads the confirmed inputs, so it waits for a permit, also when
/// every member is refused there and none is admitted.
#[test]
fn submitpackage_plan_waits_on_the_armed_store_budget() {
    use rbitcoin_query::ApiSurface;
    let (ctx, dir, _hub) = mature_ctx();
    gen_one(&ctx);
    let spk = op_true_script();
    let (_, rich) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000_000, spk);
    let rich_w = hash_hex_display(&rich.compute_wtxid().to_byte_array());
    ctx.query.set_api_read_budget(1);
    let budget = ctx.query.api_read_budget();
    let probe = Arc::clone(&budget);
    let mp = Arc::clone(&ctx.mempool);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let out = rt.block_on(async move {
        let hold = budget.acquire(ApiSurface::Rpc).await;
        let admit = tokio::spawn(rbitcoin_net::with_store_budget(
            Arc::clone(&budget),
            ApiSurface::Esplora,
            async move {
                submitpackage_admit_async(
                    &mp,
                    vec![rich],
                    rbitcoin_consensus::policy::DEFAULT_MAX_RAW_TX_FEE_SAT_KVB,
                )
                .await
            },
        ));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while probe.waiting(ApiSurface::Esplora) == 0 {
            assert!(
                !admit.is_finished(),
                "the package plan read the store while the only permit was held"
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "the package plan never queued on the armed store budget"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(probe.waiting(ApiSurface::Esplora), 1);
        assert!(!admit.is_finished());
        drop(hold);
        tokio::time::timeout(Duration::from_secs(5), admit)
            .await
            .expect("the plan finishes after the permit")
            .expect("join")
    });
    assert_eq!(out["package_msg"], "transaction failed", "{out}");
    assert_eq!(
        out["tx-results"][&rich_w]["error"], "max feerate exceeded",
        "{out}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn submitpackage_child_fail_keeps_parent() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (parent_hex, parent) = mature_coinbase_spend(&ctx, 50_0000_0000 - 1_000, op_true_script());
    let bad = Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: OutPoint {
                txid: parent.compute_txid(),
                vout: 0,
            },
            script_sig: ScriptBuf::new(),
            sequence: Sequence::ENABLE_RBF_NO_LOCKTIME,
            witness: Witness::from_slice(&[vec![0x01], vec![0x50, 0x01]]),
        }],
        output: vec![TxOut {
            value: parent.output[0].value + Amount::from_sat(1),
            script_pubkey: op_true_script(),
        }],
    };
    let bad_hex = rbitcoin_primitives::hex_encode(serialize(&bad));
    let pkg = dispatch(
        &ctx,
        "submitpackage",
        vec![json!([parent_hex, bad_hex]), json!(0)],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    assert!(
        ctx.mempool.contains(&parent.compute_txid()),
        "Core submitpackage keeps a successful parent when a later member fails"
    );
    assert!(
        pkg["tx-results"][hash_hex_display(&bad.compute_wtxid().to_byte_array())]
            .get("error")
            .is_some(),
        "child must be the failed member, got {pkg}"
    );
}

/// Core `rpc_packages.py`: a live witness variant reports only `other-wtxid`,
/// and if the package's `LimitMempoolSize` trim evicts it, it reports `mempool full`.
#[test]
fn submitpackage_witness_variant_other_wtxid_and_trimmed_full() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (parent_hex, parent) =
        mature_coinbase_spend(&ctx, 50_0000_0000 - 1_000, p2wsh_script(1).to_p2wsh());
    send_raw_ok(&ctx, &parent_hex);
    let prev = bitcoin::OutPoint::new(parent.compute_txid(), 0);
    let value = parent.output[0].value.to_sat();
    let one = p2wsh_with_lens(prev, value, 1_000, 1, &[1]);
    let two = p2wsh_with_lens(prev, value, 1_000, 1, &[2]);
    assert_eq!(one.compute_txid(), two.compute_txid());
    assert_ne!(one.compute_wtxid(), two.compute_wtxid());
    let two_hex = serialize_hex(&two);
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(serialize_hex(&one))]);

    // 1. Live witness variant reports only other-wtxid.
    let pkg = rpc_ok(&ctx, "submitpackage", vec![json!([two_hex.clone()])]);
    assert_eq!(
        pkg,
        json!({
            "package_msg": "success",
            "tx-results": {
                hash_hex_display(&two.compute_wtxid().to_byte_array()): {
                    "txid": hash_hex_display(&two.compute_txid().to_byte_array()),
                    "other-wtxid": hash_hex_display(&one.compute_wtxid().to_byte_array()),
                },
            },
            "replaced-transactions": [],
        })
    );

    // 2. When a higher-feerate member triggers trim that evicts `one`, `two` is `mempool full`.
    let (rich_hex, rich) =
        spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 200_000, op_true_script());
    let mp = &ctx.mempool;
    mp.set_max_weight(rich.weight().to_wu());
    let pkg = rpc_ok(&ctx, "submitpackage", vec![json!([two_hex, rich_hex])]);
    assert!(!mp.contains(&one.compute_txid()), "trim kept `one`: {pkg}");
    assert!(mp.contains(&rich.compute_txid()), "{pkg}");
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    assert_eq!(
        pkg["tx-results"][hash_hex_display(&two.compute_wtxid().to_byte_array())],
        json!({
            "txid": hash_hex_display(&two.compute_txid().to_byte_array()),
            "error": "mempool full",
        }),
        "{pkg}"
    );
    let rich_row = &pkg["tx-results"][hash_hex_display(&rich.compute_wtxid().to_byte_array())];
    assert!(rich_row.get("error").is_none(), "{pkg}");
}

#[test]
fn submitpackage_maxfeerate_skips_package_eval_and_reports_replacements() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (low_hex, low) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, op_true_script());
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(low_hex), json!(0)]);
    let parent = tx_v2(
        vec![tx_in_rbf(low.input[0].previous_output.txid, 0)],
        vec![op_true_out(50_0000_0000 - 2_000)],
    );
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(
            50_0000_0000 - 12_000,
            ScriptBuf::from_bytes(vec![0x52]),
        )],
    );
    let parent_vb = bitcoin::Weight::from_wu(parent.weight().to_wu()).to_vbytes_ceil();
    let child_vb = bitcoin::Weight::from_wu(child.weight().to_wu()).to_vbytes_ceil();
    let parent_fee = 2_000u64;
    let child_fee = 10_000u64;
    let max_feerate = (parent_fee * 1000).div_ceil(parent_vb.max(1));
    assert!(
        parent_fee * 1000 <= max_feerate * parent_vb,
        "parent fee must stay within maxfeerate {max_feerate} sat/kvB"
    );
    assert!(
        child_fee * 1000 > max_feerate * child_vb,
        "child fee must exceed maxfeerate {max_feerate} sat/kvB vsize {child_vb}"
    );
    let pkg = dispatch(
        &ctx,
        "submitpackage",
        vec![
            json!([
                rbitcoin_primitives::hex_encode(serialize(&parent)),
                rbitcoin_primitives::hex_encode(serialize(&child))
            ]),
            btc_kvb(max_feerate),
        ],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    let child_w = hash_hex_display(&child.compute_wtxid().to_byte_array());
    assert_eq!(
        pkg["tx-results"][&child_w]["error"],
        json!("max feerate exceeded"),
        "{pkg}"
    );
    let low_txid = hash_hex_display(&low.compute_txid().to_byte_array());
    assert_eq!(
        pkg["replaced-transactions"],
        json!([low_txid]),
        "the replacement parent must name the tx it evicted, got {pkg}"
    );
    let mp = &ctx.mempool;
    assert!(mp.contains(&parent.compute_txid()));
    assert!(!mp.contains(&child.compute_txid()));
    assert!(!mp.contains(&low.compute_txid()));
}

#[test]
fn submitpackage_child_spending_replaced_parent_reports_missing_inputs() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (tx1_hex, tx1) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, op_true_script());
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(tx1_hex), json!(0)]);
    let tx2 = tx_v2(
        vec![tx_in_rbf(tx1.input[0].previous_output.txid, 0)],
        vec![op_true_out(50_0000_0000 - 5_000)],
    );
    let child = tx_v2(
        vec![
            tx_in_rbf(tx1.compute_txid(), 0),
            tx_in_rbf(tx2.compute_txid(), 0),
        ],
        vec![op_true_out(
            tx1.output[0].value.to_sat() + tx2.output[0].value.to_sat() - 5_000,
        )],
    );
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let pkg = dispatch(&ctx, "submitpackage", vec![json!([hex(&tx2), hex(&child)])]).unwrap();
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    let tx1_id = hash_hex_display(&tx1.compute_txid().to_byte_array());
    let tx2_id = hash_hex_display(&tx2.compute_txid().to_byte_array());
    let tx2_w = hash_hex_display(&tx2.compute_wtxid().to_byte_array());
    let child_w = hash_hex_display(&child.compute_wtxid().to_byte_array());
    assert_eq!(pkg["replaced-transactions"], json!([tx1_id]), "{pkg}");
    assert_eq!(pkg["tx-results"][&tx2_w]["txid"], json!(tx2_id), "{pkg}");
    assert_eq!(
        pkg["tx-results"][&child_w]["error"],
        json!("bad-txns-inputs-missingorspent"),
        "{pkg}"
    );
    assert!(ctx.mempool.contains(&tx2.compute_txid()));
    assert!(!ctx.mempool.contains(&tx1.compute_txid()));
    assert!(!ctx.mempool.contains(&child.compute_txid()));
}

/// A 0-fee parent's anchor stays in only while a child spends it, so
/// `prioritisetransaction` refuses it, as Core does.
#[test]
fn prioritise_refuses_a_tx_with_dust() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (_, mut parent) = spend_generated_coinbase(&ctx, 1, 50_0000_0000, op_true_script());
    parent.version = TxVersion::non_standard(3);
    parent.output.push(TxOut {
        value: Amount::ZERO,
        script_pubkey: op_true_script(),
    });
    let (_, mut child) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 50_000, op_true_script());
    child.version = TxVersion::non_standard(3);
    child.input.push(tx_in_max(parent.compute_txid(), 1));
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let pkg = dispatch(
        &ctx,
        "submitpackage",
        vec![json!([hex(&parent), hex(&child)])],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "success", "{pkg}");
    let refused = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![
            json!(parent.compute_txid().to_string()),
            json!(0),
            json!(1_000),
        ],
    )
    .unwrap_err();
    assert_eq!(refused["code"], ERR_INVALID_PARAMETER, "{refused}");
    assert_eq!(
        rpc_message(&refused),
        "Priority is not supported for transactions with dust outputs.",
    );
    let child_ok = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![
            json!(child.compute_txid().to_string()),
            json!(0),
            json!(1_000),
        ],
    )
    .unwrap();
    assert_eq!(child_ok, json!(true));
}

/// Multi-tx `testmempoolaccept` dry-run isolation: admits nothing (both
/// maintained and before-maintenance/relay-off), leaves no dead slots or
/// parent copies, and preserves operator fee deltas and parked orphans.
#[test]
fn testmempoolaccept_package_dry_run_isolation_and_state_preservation() {
    // 1. Low-fee 1p1c pair is not admitted and leaves no parent behind.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let (_, parent) = spend_generated_coinbase(&ctx, 1, 50_0000_0000, op_true_script());
        let child = op_true_spend(parent.compute_txid(), Sequence::MAX, 50_0000_0000 - 50_000);
        let rows = dispatch(
            &ctx,
            "testmempoolaccept",
            vec![json!([serialize_hex(&parent), serialize_hex(&child)])],
        )
        .unwrap();
        assert_eq!(rows[0]["reject-reason"], "min relay fee not met", "{rows}");
        assert_eq!(rows[1]["allowed"], false, "{rows}");
        let mp = &ctx.mempool;
        assert!(!mp.contains(&parent.compute_txid()), "{rows}");
        assert!(!mp.contains(&child.compute_txid()), "{rows}");
        let err = dispatch(
            &ctx,
            "sendrawtransaction",
            vec![json!(serialize_hex(&child))],
        )
        .unwrap_err();
        assert_eq!(err["message"], "bad-txns-inputs-missingorspent", "{err}");
        assert!(!mp.contains(&parent.compute_txid()));
    }

    // 2. Before pool maintenance (relay off), dry run admits nothing and leaves no dead slot.
    {
        let (ctx, _dir, _hub) = ctx_from_mature_pad_relay(300_000_000, false);
        let (parent, child) = package_dry_run_pair(&ctx);
        let mp = &ctx.mempool;
        let before = mp.lock_read().mempool_sequence();
        let rows = dispatch(
            &ctx,
            "testmempoolaccept",
            vec![json!([serialize_hex(&parent), serialize_hex(&child)])],
        )
        .unwrap();
        assert_eq!(rows[0]["allowed"], true, "{rows}");
        assert_eq!(rows[1]["allowed"], true, "{rows}");
        assert!(!mp.contains(&parent.compute_txid()), "{rows}");
        assert!(!mp.contains(&child.compute_txid()), "{rows}");
        assert_eq!(mp.lock_read().mempool_sequence(), before, "nothing in");
        assert_eq!(mp.lock_read().removed_rows().rows, vec![]);
        let (_free, live, dead) = mp.lock_read().store.slot_stats();
        assert_eq!(
            (live, dead),
            (0, 0),
            "a dry run on an empty pool leaves no dead slot behind"
        );
    }

    // 3. Preserves operator fee deltas and parked orphans (even when the orphan is tested).
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let (parent, child) = package_dry_run_pair(&ctx);
        let orphan = Transaction {
            input: vec![tx_in_max(parent.compute_txid(), 1)],
            output: vec![op_true_out(25_0000_0000 - 40_000)],
            ..child.clone()
        };
        let mp = &ctx.mempool;
        assert!(
            matches!(
                mp.admit_from(&orphan, rbitcoin_net::TxOrigin::Relay(Some(3))),
                Err(rbitcoin_net::AcceptError::Orphaned { .. })
            ),
            "the orphan parks"
        );
        let parent_id = parent.compute_txid().to_string();
        dispatch(
            &ctx,
            "prioritisetransaction",
            vec![json!(parent_id), json!(0), json!(1_000)],
        )
        .unwrap();
        let rows = dispatch(
            &ctx,
            "testmempoolaccept",
            vec![json!([serialize_hex(&parent), serialize_hex(&child)])],
        )
        .unwrap();
        assert_eq!(rows[0]["allowed"], true, "{rows}");
        assert_eq!(rows[1]["allowed"], true, "{rows}");
        let deltas = rpc_ok0(&ctx, "getprioritisedtransactions");
        assert_eq!(deltas[&parent_id]["fee_delta"], 1_000, "{deltas}");
        assert!(!mp.contains(&parent.compute_txid()), "{rows}");
        let still_parked = || {
            !mp.contains(&orphan.compute_txid())
                && mp
                    .lock_read()
                    .orphanage
                    .announcers_of(&orphan.compute_wtxid())
                    == vec![3]
        };
        assert!(still_parked(), "the orphan stays parked under its peer");
        let rows = dispatch(
            &ctx,
            "testmempoolaccept",
            vec![json!([serialize_hex(&parent), serialize_hex(&orphan)])],
        )
        .unwrap();
        assert_eq!(rows[0]["allowed"], true, "{rows}");
        assert_eq!(rows[1]["allowed"], true, "{rows}");
        assert!(still_parked(), "the orphan stays parked under its peer");
    }
}

/// A multi-tx `testmempoolaccept` that admits nothing leaves the mempool
/// files alone, as on master: no compaction of a slot a failed package left
/// dead below a live one.
#[test]
fn testmempoolaccept_admitting_nothing_leaves_the_store_alone() {
    let (ctx, _dir, _hub) = mature_ctx();
    let spk = || op_true_script();
    let (parent_hex, parent) = zero_fee_parent(&ctx);
    let (bad_hex, bad) = script_failing_child(&parent, 50_000);
    let (unrelated_hex, unrelated) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, spk());
    let v4 = |height: u32| {
        let (_, mut tx) = spend_generated_coinbase(&ctx, height, 50_0000_0000 - 1_000, spk());
        tx.version = bitcoin::transaction::Version::non_standard(4);
        serialize_hex(&tx)
    };
    let dry_run = vec![json!([v4(3), v4(4)])];
    let ctx = Arc::new(ctx);
    let sent = sendraw_while_staging(
        &ctx,
        "submitpackage",
        vec![json!([parent_hex, bad_hex])],
        bad.compute_txid(),
        parent.compute_txid(),
        unrelated_hex,
    );
    assert_eq!(
        sent.expect("unrelated"),
        json!(unrelated.compute_txid().to_string())
    );
    let mp = &ctx.mempool;
    let stats = || {
        let (_free, live, dead) = mp.lock_read().store.slot_stats();
        (live, dead)
    };
    let left = stats();
    assert_eq!(
        left,
        (1, 0),
        "the failed package never touched the slot table"
    );
    let rows = dispatch(&ctx, "testmempoolaccept", dry_run).unwrap();
    assert_eq!(rows[0]["reject-reason"], "version", "{rows}");
    assert_eq!(rows[1]["reject-reason"], "version", "{rows}");
    assert_eq!(
        stats(),
        left,
        "a dry run that admits nothing compacts nothing"
    );
}

/// A parent with two outputs and a child of output 0, both paying a fee.
fn package_dry_run_pair(ctx: &RpcContext) -> (Transaction, Transaction) {
    let op_true = || op_true_script();
    let half = 25_0000_0000u64;
    let (_, mut parent) = spend_generated_coinbase(ctx, 1, half, op_true());
    parent.output.push(tx_out(half - 20_000, op_true()));
    let child = tx_v2(
        vec![tx_in_max(parent.compute_txid(), 0)],
        vec![tx_out(half - 20_000, op_true())],
    );
    (parent, child)
}

/// Core allows no replacement in a multi-tx `testmempoolaccept`, so a second
/// child of a TRUC parent there is `TRUC-violation`, and the real child stays.
#[test]
fn testmempoolaccept_package_keeps_the_truc_sibling() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let op_true = || op_true_script();
    let half = 25_0000_0000u64;
    let (_, mut parent) = spend_generated_coinbase(&ctx, 1, half - 500, op_true());
    parent.version = TxVersion::non_standard(3);
    parent.output.push(tx_out(half - 500, op_true()));
    let child = |vout: u32, keep: u64| Transaction {
        version: TxVersion::non_standard(3),
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![tx_in_max(parent.compute_txid(), vout)],
        output: vec![tx_out(keep, op_true())],
    };
    let first = child(0, half - 1_500);
    let sibling = child(1, half - 50_000);
    let (_, mut unrelated) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, op_true());
    unrelated.version = TxVersion::non_standard(3);
    for tx in [&parent, &first] {
        rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(tx))]);
    }
    let rows = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([hex(&sibling), hex(&unrelated)])],
    )
    .unwrap();
    assert_eq!(rows[0]["reject-reason"], "TRUC-violation", "{rows}");
    let mp = &ctx.mempool;
    assert!(mp.contains(&first.compute_txid()), "{rows}");
    assert!(!mp.contains(&sibling.compute_txid()));
    let cheap = child(1, half - 1_500);
    let err = rpc_err(&ctx, "sendrawtransaction", vec![json!(hex(&cheap))]);
    assert_eq!(
        err["message"], "insufficient fee (including sibling eviction)",
        "{err}"
    );
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&sibling))]);
    assert!(!mp.contains(&first.compute_txid()));
}

/// A TRUC parent tested in the same call as its children holds the TRUC
/// rules there too: one version-3 child is allowed, and a second child, a
/// grandchild, a version-2 child, or a child over 1,000 vB is
/// `TRUC-violation`. Once the parent is pooled, two of its children tested
/// together are still one too many, a tested child of it has no room for a
/// child of its own, and a member with a pooled and a tested parent has two
/// unconfirmed parents. Core stops there and reports every row's
/// `package-error` (`PackageTRUCChecks`); here the offending row says it.
#[test]
fn testmempoolaccept_package_applies_truc_to_an_untested_parent() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let op_true = || op_true_script();
    let half = 25_0000_0000u64;
    let (_, mut parent) = spend_generated_coinbase(&ctx, 1, half - 500, op_true());
    parent.version = TxVersion::non_standard(3);
    parent.output.push(tx_out(half - 500, op_true()));
    let spend = |version: i32, prev: &Transaction, vout: u32, keep: u64| Transaction {
        version: TxVersion::non_standard(version),
        lock_time: bitcoin::absolute::LockTime::ZERO,
        input: vec![tx_in_max(prev.compute_txid(), vout)],
        output: vec![tx_out(keep, op_true())],
    };
    let first = spend(3, &parent, 0, half - 1_500);
    let test = |txs: &[&Transaction]| {
        let hexes: Vec<String> = txs.iter().map(|tx| hex(tx)).collect();
        rpc_ok(&ctx, "testmempoolaccept", vec![json!(hexes)])
    };
    let rows = test(&[&parent, &first]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["allowed"], true, "{rows}");
    let sibling = spend(3, &parent, 1, half - 1_500);
    let grandchild = spend(3, &first, 0, half - 2_500);
    let v2_child = spend(2, &parent, 1, half - 1_500);
    for third in [&sibling, &grandchild] {
        let rows = test(&[&parent, &first, third]);
        assert_eq!(rows[1]["allowed"], true, "{rows}");
        assert_eq!(rows[2]["reject-reason"], "TRUC-violation", "{rows}");
    }
    let rows = test(&[&parent, &v2_child]);
    assert_eq!(rows[1]["reject-reason"], "TRUC-violation", "{rows}");
    let mut big_child = spend(3, &parent, 1, 0);
    let outs = 110u64;
    big_child.output = (0..outs)
        .map(|_| tx_out((half - 20_000) / outs, op_true()))
        .collect();
    assert!(big_child.vsize() as u64 > rbitcoin_consensus::policy::TRUC_CHILD_MAX_VSIZE);
    let rows = test(&[&parent, &big_child]);
    assert_eq!(rows[1]["reject-reason"], "TRUC-violation", "{rows}");
    let mp = &ctx.mempool;
    assert!(!mp.contains(&parent.compute_txid()));
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&parent))]);
    let rows = test(&[&first, &sibling]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["reject-reason"], "TRUC-violation", "{rows}");
    assert!(!mp.contains(&first.compute_txid()));
    // A tested member whose own parent is pooled is a TRUC child, so a
    // grandchild of the pooled parent is one generation too many.
    let rows = test(&[&first, &grandchild]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["reject-reason"], "TRUC-violation", "{rows}");
    // One pooled parent and one tested parent are two unconfirmed parents.
    let (_, mut other) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, op_true());
    other.version = TxVersion::non_standard(3);
    let mut two_parents = spend(3, &parent, 1, half - 1_500);
    two_parents.input.push(tx_in_max(other.compute_txid(), 0));
    two_parents.output[0].value = Amount::from_sat(half + 50_0000_0000 - 3_500);
    let rows = test(&[&other, &two_parents]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["reject-reason"], "TRUC-violation", "{rows}");
}

/// The cluster cap holds for each cluster a package makes, and only that
/// cluster's members are `too-large-cluster`. At a cap of two, a child of a
/// pooled tx and a tx that spends a confirmed coin make clusters of two and
/// one, and both are allowed. Two children of the pooled tx make one cluster
/// of three, and so does a chain of three that spends only a confirmed coin.
/// Beside the two children, the unrelated tx is still allowed. As in Core,
/// which checks the cluster after every member's checks before scripts, a
/// member that fails such a check reports that and is not counted, and a member
/// refused only for its cluster is still a parent: a grandchild paying more
/// than it spends is `bad-txns-in-belowout`, not `missing-inputs`. A member
/// already in the pool is not counted either, but the pool cluster it is in
/// is, for a later member that spends it.
#[test]
fn testmempoolaccept_package_counts_each_cluster_alone() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let op_true = || op_true_script();
    let half = 25_0000_0000u64;
    let (_, mut pooled) = spend_generated_coinbase(&ctx, 1, half - 500, op_true());
    pooled.output.push(tx_out(half - 500, op_true()));
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&pooled))]);
    let (_, unrelated) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, op_true());
    let spend = |vout: u32| {
        tx_v2(
            vec![tx_in_max(pooled.compute_txid(), vout)],
            vec![tx_out(half - 1_500, op_true())],
        )
    };
    let mp = &ctx.mempool;
    mp.set_cluster_limits(Some(2), None);
    let test = |txs: &[&Transaction]| {
        let hexes: Vec<String> = txs.iter().map(|tx| hex(tx)).collect();
        rpc_ok(&ctx, "testmempoolaccept", vec![json!(hexes)])
    };
    let rows = test(&[&spend(0), &unrelated]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["allowed"], true, "{rows}");
    let over_cap = |row: &serde_json::Value| {
        row["allowed"] == false
            && row["reject-reason"] == "too-large-cluster"
            && row.get("package-error").is_none()
    };
    let rows = test(&[&spend(0), &spend(1)]);
    assert!(rows.as_array().unwrap().iter().all(over_cap), "{rows}");
    let child = child_of(&unrelated, 1_000);
    let rows = test(&[&unrelated, &child, &child_of(&child, 1_000)]);
    assert!(rows.as_array().unwrap().iter().all(over_cap), "{rows}");
    let rows = test(&[&spend(0), &spend(1), &unrelated]);
    assert!(over_cap(&rows[0]) && over_cap(&rows[1]), "{rows}");
    assert_eq!(rows[2]["allowed"], true, "{rows}");
    let mut odd = spend(1);
    odd.version = TxVersion(4);
    let rows = test(&[&spend(0), &odd]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["reject-reason"], "version", "{rows}");
    let mut overpaid = child_of(&child, 1_000);
    overpaid.output[0].value = child.output[0].value + Amount::from_sat(1);
    let rows = test(&[&unrelated, &child, &overpaid]);
    assert_eq!(rows[0]["allowed"], true, "{rows}");
    assert_eq!(rows[1]["allowed"], true, "{rows}");
    assert_eq!(rows[2]["reject-reason"], "bad-txns-in-belowout", "{rows}");
    let grand = child_of(&child, 1_000);
    let rows = test(&[&unrelated, &child, &grand, &child_of(&grand, 1_000)]);
    assert!(rows.as_array().unwrap().iter().all(over_cap), "{rows}");
    // A member whose pool parent's cluster is already at the cap is still a
    // parent for a later member. Over `maxfeerate` too: Core's RPC asks
    // that only after validation, which checks the cluster first.
    let pooled_child = spend(0);
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&pooled_child))]);
    let member = child_of(&pooled_child, 1_000);
    let member_child = child_of(&member, 1_000);
    let rows = test(&[&member, &member_child]);
    assert!(rows.as_array().unwrap().iter().all(over_cap), "{rows}");
    let hexes = json!([hex(&member), hex(&member_child)]);
    let rows = rpc_ok(&ctx, "testmempoolaccept", vec![hexes, json!(0.00001)]);
    assert!(rows.as_array().unwrap().iter().all(over_cap), "{rows}");
    // `pooled` and `pooled_child` fill the cluster, so `spend(1)` is over
    // it alone and beside `pooled`, which is already in the pool.
    assert!(over_cap(&test(&[&spend(1)])[0]));
    let rows = test(&[&pooled, &spend(1)]);
    assert_eq!(rows[0]["reject-reason"], "txn-already-in-mempool", "{rows}");
    assert!(over_cap(&rows[1]), "{rows}");
}

/// Core checks a package's cluster after every member's pre-script checks
/// and before scripts, and `testmempoolaccept` asks `maxfeerate` only after
/// validation. So a member that fails its scripts, or is over `maxfeerate`,
/// still fills its cluster, and every member of an over-cap cluster is
/// `too-large-cluster`. A member that fails a pre-script check is not
/// counted and keeps its reason. Under the cap, a member that fails its
/// scripts says so and is no parent: its child is `missing-inputs`.
#[test]
fn testmempoolaccept_package_asks_the_cluster_before_scripts_and_maxfeerate() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let (_, parent) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, op_true_script());
    let child = child_of(&parent, 1_000);
    let grand = child_of(&child, 1_000);
    // A spend of an `OP_0` output ends with a false top stack item, so it
    // fails in script verification, after every earlier check.
    let mut falsy_child = child.clone();
    falsy_child.output[0].script_pubkey = ScriptBuf::from_bytes(vec![0x00]);
    let bad = child_of(&falsy_child, 1_000);
    let test = |txs: &[&Transaction], params: &[Value]| {
        let hexes: Vec<String> = txs.iter().map(|tx| hex(tx)).collect();
        let mut all = vec![json!(hexes)];
        all.extend_from_slice(params);
        dispatch(&ctx, "testmempoolaccept", all).unwrap()
    };
    let reasons = |rows: &Value| -> Vec<String> {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|r| r["reject-reason"].as_str().unwrap_or("allowed").to_string())
            .collect()
    };
    let rows = test(&[&parent, &falsy_child, &bad, &child_of(&bad, 1_000)], &[]);
    let got = reasons(&rows);
    assert_eq!(got[..2], ["allowed", "allowed"], "{rows}");
    assert!(
        got[2].starts_with("mempool-script-verify-flag-failed"),
        "{rows}"
    );
    assert_eq!(got[3], "missing-inputs", "{rows}");
    ctx.mempool.set_cluster_limits(Some(2), None);
    let over = vec!["too-large-cluster".to_string(); 3];
    assert_eq!(reasons(&test(&[&parent, &falsy_child, &bad], &[])), over);
    let low_cap = [json!(0.00001)];
    assert_eq!(reasons(&test(&[&parent, &child, &grand], &low_cap)), over);
    let mut overpaid = child_of(&grand, 1_000);
    overpaid.output[0].value = grand.output[0].value + Amount::from_sat(1);
    let got = reasons(&test(&[&parent, &child, &grand, &overpaid], &[]));
    assert_eq!(got[..3], over[..], "{got:?}");
    assert_eq!(got[3], "bad-txns-in-belowout", "{got:?}");
}

/// A tx with the txid of a pool entry but another witness is
/// `txn-same-nonwitness-data-in-mempool`, alone and as a package member. The
/// pooled witness itself is `txn-already-in-mempool`. Core gives each the
/// same `reject-details`. `sendrawtransaction` of
/// the other witness returns the txid and keeps the pooled one (Core
/// `mempool_accept_wtxid.py`).
#[test]
fn testmempoolaccept_tells_a_witness_swap_from_a_duplicate() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let value = 50_0000_0000 - 10_000;
    let proto = p2wsh_with_lens(OutPoint::null(), value, 1_000, 1, &[1]);
    let (_, funding) = spend_generated_coinbase(&ctx, 1, value, p2wsh_spk(&proto));
    let prev = OutPoint::new(funding.compute_txid(), 0);
    let pooled = p2wsh_with_lens(prev, value, 1_000, 1, &[1]);
    let swapped = p2wsh_with_lens(prev, value, 1_000, 1, &[2]);
    assert_eq!(pooled.compute_txid(), swapped.compute_txid());
    assert_ne!(pooled.compute_wtxid(), swapped.compute_wtxid());
    let child = tx_v2(
        vec![tx_in_max(pooled.compute_txid(), 0)],
        vec![op_true_out(value - 2_000)],
    );
    for tx in [&funding, &pooled] {
        rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(tx))]);
    }
    let test = |txs: &[&Transaction]| {
        let hexes: Vec<String> = txs.iter().map(|tx| hex(tx)).collect();
        rpc_ok(&ctx, "testmempoolaccept", vec![json!(hexes)])
    };
    let same_nonwitness = "txn-same-nonwitness-data-in-mempool";
    let alone = test(&[&swapped]);
    assert_eq!(alone[0]["reject-reason"], same_nonwitness, "{alone}");
    assert_eq!(alone[0]["reject-details"], same_nonwitness, "{alone}");
    let member = test(&[&swapped, &child]);
    assert_eq!(member[0]["reject-reason"], same_nonwitness, "{member}");
    assert_eq!(member[0]["reject-details"], same_nonwitness, "{member}");
    let duplicate = test(&[&pooled, &child]);
    for key in ["reject-reason", "reject-details"] {
        assert_eq!(duplicate[0][key], "txn-already-in-mempool", "{duplicate}");
    }
    let sent = rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&swapped))]);
    assert_eq!(sent, json!(pooled.compute_txid().to_string()));
    let mp = &ctx.mempool;
    assert_eq!(
        mp.wtxid_of(&pooled.compute_txid()),
        Some(pooled.compute_wtxid())
    );
}

/// Core adds a member's inputs as a batch, so an input repeated inside one
/// tx is that row's `bad-txns-inputs-duplicate`, not `conflict-in-package`
/// (Core `IsConsistentPackage`). `submitpackage` reports it before the
/// doubled input sum can trip `maxfeerate`. A member with no inputs, Core's
/// 10-byte null tx, makes the package inconsistent: `IsConsistentPackage`
/// cannot check it, so every row is `conflict-in-package`.
#[test]
fn testmempoolaccept_package_reports_a_repeated_input_on_its_row() {
    let (ctx, _dir, _hub) = mature_ctx();
    let spk = op_true_script();
    let (_, mut dup) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, spk.clone());
    dup.input.push(dup.input[0].clone());
    let child = child_of(&dup, 1_000);
    let hexes: Vec<String> = [&dup, &child]
        .iter()
        .map(|tx| rbitcoin_primitives::hex_encode(serialize(*tx)))
        .collect();
    let rows = rpc_ok(&ctx, "testmempoolaccept", vec![json!(hexes)]);
    assert!(rows[0].get("package-error").is_none(), "{rows}");
    assert_eq!(
        rows[0]["reject-reason"], "bad-txns-inputs-duplicate",
        "{rows}"
    );
    let sub = rpc_ok(&ctx, "submitpackage", vec![json!(hexes)]);
    let dup_wtxid = dup.compute_wtxid().to_string();
    assert_eq!(
        sub["tx-results"][&dup_wtxid]["error"], "bad-txns-inputs-duplicate",
        "{sub}"
    );
    // Its child is missing inputs (`bad-txns-inputs-missingorspent`, Core's
    // state text in `submitpackage`), as Core tries each member alone. It is
    // not priced from the invalid member's outputs against `maxfeerate`.
    let sub = rpc_ok(&ctx, "submitpackage", vec![json!(hexes), json!(0.00001)]);
    let child_wtxid = child.compute_wtxid().to_string();
    assert_eq!(
        sub["tx-results"][&dup_wtxid]["error"], "bad-txns-inputs-duplicate",
        "{sub}"
    );
    assert_eq!(
        sub["tx-results"][&child_wtxid]["error"], "bad-txns-inputs-missingorspent",
        "{sub}"
    );
    let null_tx = "02000000000000000000";
    let (_, other) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, spk);
    let other_hex = rbitcoin_primitives::hex_encode(serialize(&other));
    let pair = json!([other_hex, null_tx]);
    let rows = rpc_ok(&ctx, "testmempoolaccept", vec![pair.clone()]);
    for row in rows.as_array().unwrap() {
        assert_eq!(row["package-error"], "conflict-in-package", "{rows}");
    }
    let sub = rpc_ok(&ctx, "submitpackage", vec![pair]);
    assert_eq!(sub["package_msg"], "conflict-in-package", "{sub}");
}

/// A package dry run may not replace a pool tx, and says so with Core's
/// `reject-details`. The refusal comes after the checks that need only the tx
/// and the tip, so a repeated input, a non-standard shape, or a locktime not
/// yet final wins. It comes before any input resolves, so an input already
/// spent on chain does not.
#[test]
fn testmempoolaccept_package_conflict_follows_check_transaction() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let spk = op_true_script();
    let keep = 50_0000_0000 - 1_000;
    let (_, mined) = spend_generated_coinbase(&ctx, 1, keep, spk.clone());
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&mined))]);
    gen_one(&ctx);
    let (_, pooled) = spend_generated_coinbase(&ctx, 2, keep, spk.clone());
    rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(&pooled))]);
    let (_, other) = spend_generated_coinbase(&ctx, 3, keep, spk);
    let mut clash = pooled.clone();
    clash.output[0].value -= Amount::from_sat(1_000);
    let mut repeated = clash.clone();
    repeated.input.push(clash.input[0].clone());
    let mut late = clash.clone();
    late.input.insert(0, mined.input[0].clone());
    let mut dusty = clash.clone();
    let zero = bitcoin::TxOut {
        value: Amount::ZERO,
        script_pubkey: op_true_script(),
    };
    dusty.output.extend([zero.clone(), zero]);
    let mut locked = clash.clone();
    locked.input[0].sequence = bitcoin::Sequence::ENABLE_RBF_NO_LOCKTIME;
    locked.lock_time = bitcoin::absolute::LockTime::from_height(10_000).unwrap();
    let disallowed = "bip125-replacement-disallowed";
    for (member, reason) in [
        (&clash, disallowed),
        (&repeated, "bad-txns-inputs-duplicate"),
        (&dusty, "dust"),
        (&locked, "non-final"),
        (&late, disallowed),
    ] {
        let hexes = json!([hex(member), hex(&other)]);
        let rows = rpc_ok(&ctx, "testmempoolaccept", vec![hexes]);
        assert_eq!(rows[0]["reject-reason"], reason, "{rows}");
    }
    let hexes = json!([hex(&clash), hex(&other)]);
    let rows = rpc_ok(&ctx, "testmempoolaccept", vec![hexes]);
    assert_eq!(rows[0]["reject-details"], disallowed, "{rows}");
}

#[test]
fn rpc_submit_nonstandard_version_is_version() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (parent_hex, parent) = mature_coinbase_spend(&ctx, 50_0000_0000 - 1_000, op_true_script());
    let child = Transaction {
        version: TxVersion::non_standard(0xffff_ffffu32 as i32),
        lock_time: LockTime::ZERO,
        input: vec![tx_in_rbf(parent.compute_txid(), 0)],
        output: vec![op_true_out(1_000)],
    };
    let child_hex = rbitcoin_primitives::hex_encode(serialize(&child));
    let send = rpc_err(&ctx, "sendrawtransaction", vec![json!(child_hex.clone())]);
    assert_eq!(send["code"], ERR_VERIFY_REJECTED, "{send}");
    assert_eq!(send["message"], json!("version"), "{send}");
    let tma = rpc_ok(&ctx, "testmempoolaccept", vec![json!([child_hex.clone()])]);
    assert_eq!(tma[0]["reject-reason"], json!("version"), "{tma}");
    let pkg = dispatch(
        &ctx,
        "submitpackage",
        vec![json!([parent_hex, child_hex]), json!(0)],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    let child_w = hash_hex_display(&child.compute_wtxid().to_byte_array());
    assert_eq!(
        pkg["tx-results"][&child_w]["error"],
        json!("version"),
        "{pkg}"
    );
    assert!(
        ctx.mempool.contains(&parent.compute_txid()),
        "parent must admit: {pkg}"
    );
    let (_, mut v3) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, op_true_script());
    v3.version = TxVersion::non_standard(3);
    let v3_hex = rbitcoin_primitives::hex_encode(serialize(&v3));
    let sent = send_raw_ok(&ctx, &v3_hex);
    assert_eq!(sent, json!(v3.compute_txid().to_string()));
    assert!(
        ctx.mempool.contains(&v3.compute_txid()),
        "version 3 must enter the mempool"
    );
    let mut onto_v2 = child.clone();
    onto_v2.version = TxVersion::non_standard(3);
    let truc = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([rbitcoin_primitives::hex_encode(serialize(
            &onto_v2
        ))])],
    )
    .unwrap();
    assert_eq!(truc[0]["reject-reason"], json!("TRUC-violation"), "{truc}");
}
fn one_sat_spend(prev: bitcoin::OutPoint) -> String {
    let tx = tx_v2(vec![tx_in_out_max(prev)], vec![op_true_out(1)]);
    rbitcoin_primitives::hex_encode(serialize(&tx))
}

fn child_of(parent: &Transaction, fee_sat: u64) -> Transaction {
    Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![tx_in_rbf(parent.compute_txid(), 0)],
        output: vec![TxOut {
            value: parent.output[0].value - Amount::from_sat(fee_sat),
            script_pubkey: op_true_script(),
        }],
    }
}

/// A block leaves the chain and its txs meet what the pool built on them.
/// Core trims each joined cluster once: the best chunks stay, by the
/// prioritised fee. Here `x` joins three chains of 63, and the first half of
/// a chain of 80 joins the other half.
#[test]
fn a_reorg_trims_the_clusters_returning_txs_join() {
    let (ctx, _dir, _hub) = mature_ctx();
    let send = |tx: &Transaction| {
        let hex = rbitcoin_primitives::hex_encode(serialize(tx));
        rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex)]);
    };
    let chain = |first: Transaction, n: usize, fee: u64| {
        let mut txs = vec![first];
        while txs.len() < n {
            txs.push(child_of(txs.last().unwrap(), fee));
        }
        txs
    };
    let ids = |txs: &[Transaction]| -> std::collections::BTreeSet<String> {
        txs.iter().map(|t| t.compute_txid().to_string()).collect()
    };
    let third = 16_6666_0000u64;
    let (_, mut x) = spend_generated_coinbase(&ctx, 1, third, op_true_script());
    x.output = vec![tx_out(third, op_true_script()); 3];
    let (_, first) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000, op_true_script());
    let long = chain(first, 80, 1_000);
    send(&x);
    long[..40].iter().for_each(&send);
    let block = gen_one(&ctx)[0].clone();
    let chains: Vec<_> = (0..3u32)
        .map(|vout| {
            let fee = 3_000 - 500 * u64::from(vout);
            let first = tx_v2(
                vec![tx_in_max(x.compute_txid(), vout)],
                vec![tx_out(third - fee, op_true_script())],
            );
            chain(first, 63, fee)
        })
        .collect();
    chains.iter().flatten().for_each(&send);
    long[40..].iter().for_each(&send);
    // The middle chain pays less than the first until its last tx is lifted.
    let lifted = chains[1].last().unwrap().compute_txid().to_string();
    let lift = vec![json!(lifted), json!(0), json!(1_000_000)];
    rpc_ok(&ctx, "prioritisetransaction", lift);

    let writes = || ctx.mempool.meter_unbroadcast_drops.load(Ordering::Relaxed);
    let before = writes();
    rpc_ok(&ctx, "invalidateblock", vec![block]);
    // Each write syncs the whole set, so 142 dropped txs share one.
    assert_eq!(writes() - before, 1);
    let pool: std::collections::BTreeSet<String> =
        serde_json::from_value(rpc_ok0(&ctx, "getrawmempool")).unwrap();
    let mut want = ids(&chains[1]);
    want.insert(x.compute_txid().to_string());
    want.extend(ids(&long[..64]));
    assert_eq!(pool.len(), 128, "two clusters at the limit of 64");
    assert_eq!(pool, want);
    let cluster = rpc_ok(&ctx, "getmempoolcluster", vec![json!(lifted)]);
    assert_eq!(cluster["txcount"], 64, "{cluster}");
    // The trimmed pool still mines, best chunks first, and a new tx fits.
    let template = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert_eq!(template["transactions"].as_array().unwrap().len(), 128);
    gen_one(&ctx);
    assert_eq!(rpc_ok0(&ctx, "getrawmempool"), json!([]));
    send(&long[64]);
}

#[test]
fn mempool_under_pressure() {
    let (ctx, _dir, _hub) = mature_ctx();
    pressure_same_rate_evicts_the_tail_chunk(&ctx);
    let spk = op_true_script();
    let (parent_hex, parent) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, spk.clone());
    let child = child_of(&parent, 1_000);
    let child_hex = rbitcoin_primitives::hex_encode(serialize(&child));

    let unsorted = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([child_hex.clone(), parent_hex.clone()])],
    )
    .unwrap();
    assert_eq!(unsorted.as_array().map(|a| a.len()), Some(2), "{unsorted}");
    assert_eq!(
        unsorted[0]["package-error"],
        json!("package-not-sorted"),
        "{unsorted}"
    );
    assert_eq!(
        unsorted[1]["package-error"],
        json!("package-not-sorted"),
        "{unsorted}"
    );

    let garbage = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([0u8; 32]), 5)],
        vec![tx_out(1, spk.clone())],
    );
    let missing = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([
            parent_hex.clone(),
            rbitcoin_primitives::hex_encode(serialize(&garbage))
        ])],
    )
    .unwrap();
    assert_eq!(missing.as_array().map(|a| a.len()), Some(2), "{missing}");
    assert_eq!(
        missing[0]["txid"],
        json!(hash_hex_display(&parent.compute_txid().to_byte_array())),
        "{missing}"
    );
    assert_eq!(missing[0]["allowed"], json!(true), "{missing}");
    assert_eq!(missing[1]["allowed"], json!(false), "{missing}");
    assert_eq!(
        missing[1]["reject-reason"],
        json!("missing-inputs"),
        "{missing}"
    );
    assert_eq!(ctx.mempool.live_count(), 0);

    let conflict_b = tx_v2(
        vec![tx_in_out_rbf(parent.input[0].previous_output)],
        vec![tx_out(50_0000_0000 - 2_000, spk.clone())],
    );
    let conflict_hex = rbitcoin_primitives::hex_encode(serialize(&conflict_b));
    let tma = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([parent_hex.clone(), conflict_hex.clone()])],
    )
    .unwrap();
    assert_eq!(
        tma[0]["package-error"],
        json!("conflict-in-package"),
        "{tma}"
    );
    assert_eq!(
        tma[1]["package-error"],
        json!("conflict-in-package"),
        "{tma}"
    );
    let sub = dispatch(
        &ctx,
        "submitpackage",
        vec![json!([parent_hex, conflict_hex])],
    )
    .unwrap();
    assert_eq!(sub["package_msg"], json!("conflict-in-package"), "{sub}");
    for v in sub["tx-results"].as_object().unwrap().values() {
        assert_eq!(v["error"], json!("package-not-validated"), "{sub}");
    }

    // Height 3's coinbase is one block short of maturity on the 101-block pad.
    gen_one(&ctx);
    pressure_admit_then_cluster(&ctx, &spk);

    // Parent is under the relay floor alone. The pool is already heavier than
    // the package, and the cap fits the package only. Trimming between the
    // two members used to evict the parent and answer `mempool full`.
    let (low_hex, low_parent) = spend_generated_coinbase(&ctx, 3, 50_0000_0000 - 1, spk.clone());
    let low_child = child_of(&low_parent, 80_000);
    let low_child_hex = rbitcoin_primitives::hex_encode(serialize(&low_child));
    let mp = &ctx.mempool;
    mp.set_max_weight(low_parent.weight().to_wu() + low_child.weight().to_wu());
    let kept = rpc_ok(&ctx, "submitpackage", vec![json!([low_hex, low_child_hex])]);
    assert_eq!(kept["package_msg"], "success", "{kept}");
    assert!(mp.contains(&low_parent.compute_txid()));
    assert!(mp.contains(&low_child.compute_txid()));
}

/// Fee 501 at vsize 5000 and 5001 both floor to 100 sat/kvB and both clear
/// min relay. The lighter child has the higher exact feerate, so it is
/// linearized first and the heavier child is the cluster's last chunk. A
/// weight cap that fits the parent and the lighter child drops the heavier
/// one, as Core does: its worst chunk is the last one, whatever the txids
/// (#1923). The lighter txid is picked to sort first, so a txid tie-break
/// cannot be what keeps it.
fn pressure_same_rate_evicts_the_tail_chunk(ctx: &RpcContext) {
    chain_ops_mine_pool_empty(ctx);
    let tip = rpc_ok0(ctx, "getblockcount").as_u64().unwrap();
    if tip < 105 {
        rpc_ok(ctx, "generate", vec![json!(105 - tip)]);
    }
    let mp = &ctx.mempool;
    mp.set_max_weight(300_000_000);
    let cb = generated_coinbase_value(ctx, 4);
    let each = (cb - 10_000) / 2;
    let light_lens = p2wsh_item_lens(5_000);
    let heavy_lens = p2wsh_item_lens(5_001);
    let light_proto = p2wsh_with_lens(bitcoin::OutPoint::null(), each, 501, 1, &light_lens);
    let heavy_proto = p2wsh_with_lens(bitcoin::OutPoint::null(), each, 501, 1, &heavy_lens);
    let parent = parent_paying(
        ctx,
        4,
        each,
        p2wsh_spk(&light_proto),
        p2wsh_spk(&heavy_proto),
    );
    let pid = parent.compute_txid();
    rpc_ok(ctx, "sendrawtransaction", vec![json!(tx_hex(&parent))]);
    let (light, heavy) = (1..400u32)
        .find_map(|n| {
            let light = p2wsh_with_lens(
                bitcoin::OutPoint { txid: pid, vout: 0 },
                each,
                501,
                n,
                &light_lens,
            );
            let heavy = p2wsh_with_lens(
                bitcoin::OutPoint { txid: pid, vout: 1 },
                each,
                501,
                n + 400,
                &heavy_lens,
            );
            (light.compute_txid() < heavy.compute_txid()).then_some((light, heavy))
        })
        .expect("a lighter txid before the heavier sibling");
    assert_eq!(
        rbitcoin_consensus::policy::fee_rate_sat_per_kvb(501, light.weight().to_wu()),
        rbitcoin_consensus::policy::fee_rate_sat_per_kvb(501, heavy.weight().to_wu()),
    );
    rpc_ok(ctx, "sendrawtransaction", vec![json!(tx_hex(&light))]);
    rpc_ok(ctx, "sendrawtransaction", vec![json!(tx_hex(&heavy))]);
    let probe_cb = generated_coinbase_value(ctx, 5);
    let (probe_hex, probe) = spend_generated_coinbase(ctx, 5, probe_cb - 20_000, true_spk());
    mp.set_max_weight(parent.weight().to_wu() + light.weight().to_wu() + probe.weight().to_wu());
    send_raw_ok(ctx, &probe_hex);
    let raw = rpc_ok0(ctx, "getrawmempool");
    let listed = |tx: &Transaction| {
        let want = tx.compute_txid().to_string();
        raw.as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str() == Some(want.as_str()))
    };
    assert!(listed(&parent), "parent stays");
    assert!(listed(&light), "lighter sibling stays");
    assert!(
        !listed(&heavy),
        "the last chunk, at the lower exact feerate, is the one evicted"
    );
    assert!(listed(&probe), "the arriving tx stays");
    chain_ops_mine_pool_empty(ctx);
    mp.set_max_weight(300_000_000);
}

fn p2wsh_script(n_drops: usize) -> ScriptBuf {
    let mut bytes = vec![0x75u8; n_drops];
    bytes.push(0x51);
    ScriptBuf::from_bytes(bytes)
}

fn witness_script(tx: &Transaction) -> ScriptBuf {
    let last = tx.input[0].witness.iter().last().expect("witness script");
    ScriptBuf::from_bytes(last.to_vec())
}

fn p2wsh_spk(tx: &Transaction) -> ScriptBuf {
    ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(witness_script(tx).as_bytes()))
}

/// Witness-item lengths for a P2WSH `OP_DROP`…`OP_TRUE` spend of `target_vsize`.
/// Stack items stay at or under 520 bytes. The shape does not depend on the prevout.
fn p2wsh_item_lens(target_vsize: u64) -> Vec<usize> {
    let mut lens = Vec::new();
    loop {
        let tx = p2wsh_with_lens(bitcoin::OutPoint::null(), 1_000_000, 1, 1, &lens);
        let vsize = bitcoin::Weight::from_wu(tx.weight().to_wu()).to_vbytes_ceil();
        if vsize == target_vsize {
            return lens;
        }
        assert!(
            vsize < target_vsize,
            "vsize {vsize} overshot {target_vsize}"
        );
        if lens.last().copied().unwrap_or(520) >= 520 {
            lens.push(1);
        } else {
            *lens.last_mut().unwrap() += 1;
        }
        assert!(
            lens.len() < 180,
            "witness pad did not reach vsize {target_vsize}"
        );
    }
}

/// P2WSH `OP_DROP`…`OP_TRUE` spend. `lens` is from [`p2wsh_item_lens`].
fn p2wsh_with_lens(
    prev: bitcoin::OutPoint,
    value_in: u64,
    fee: u64,
    nonce: u32,
    lens: &[usize],
) -> Transaction {
    use bitcoin::{Sequence, TxIn, Witness};
    let script = p2wsh_script(lens.len());
    let mut stack: Vec<Vec<u8>> = lens.iter().copied().map(|n| vec![0u8; n]).collect();
    stack.push(script.to_bytes());
    let refs: Vec<&[u8]> = stack.iter().map(Vec::as_slice).collect();
    Transaction {
        version: TxVersion::TWO,
        lock_time: LockTime::ZERO,
        input: vec![TxIn {
            previous_output: prev,
            script_sig: ScriptBuf::new(),
            sequence: Sequence::from_consensus(0x8000_0000 | nonce),
            witness: Witness::from_slice(&refs),
        }],
        output: vec![op_true_out(value_in - fee)],
    }
}

fn parent_paying(
    ctx: &RpcContext,
    height: u32,
    each: u64,
    script0: ScriptBuf,
    script1: ScriptBuf,
) -> Transaction {
    let (_, proto) = spend_generated_coinbase(ctx, height, 1, op_true_script());
    Transaction {
        version: proto.version,
        lock_time: proto.lock_time,
        input: proto.input,
        output: vec![tx_out(each, script0), tx_out(each, script1)],
    }
}

#[test]
fn pressure_tiny_weight() {
    let spk = op_true_script();
    let (fee_ctx, _fee_dir, _fee_hub) = ctx_from_mature_pad(1_000);
    let info = dispatch(&fee_ctx, "getmempoolinfo", vec![]).unwrap();
    let minrelay = info["minrelaytxfee"].as_f64().unwrap();
    let minfee = info["mempoolminfee"].as_f64().unwrap();
    assert!(
        minfee > minrelay,
        "tiny weight cap must raise mempoolminfee: {info}"
    );
    let cb = generated_coinbase_value(&fee_ctx, 1);
    let probe = spend_generated_coinbase(&fee_ctx, 1, cb - 1, spk.clone()).1;
    let vsize = bitcoin::Weight::from_wu(probe.weight().to_wu()).to_vbytes_ceil();
    let minrelay_fee = vsize.div_ceil(10);
    let (low_hex, low) = spend_generated_coinbase(&fee_ctx, 1, cb - minrelay_fee, spk.clone());
    // Child fee stays under the default 0.10 BTC/kvB `maxfeerate`. A 1 sat
    // output would burn almost the whole coinbase and skip package eval.
    let child_fee = 1_000u64;
    let low_child = tx_v2(
        vec![tx_in_rbf(low.compute_txid(), 0)],
        vec![tx_out(cb - minrelay_fee - child_fee, spk)],
    );
    let child_vb = bitcoin::Weight::from_wu(low_child.weight().to_wu()).to_vbytes_ceil();
    assert!(
        child_fee <= 10_000u64.saturating_mul(child_vb),
        "child fee {child_fee} must stay within default maxfeerate, vsize {child_vb}"
    );
    let pkg = dispatch(
        &fee_ctx,
        "submitpackage",
        vec![json!([
            low_hex,
            rbitcoin_primitives::hex_encode(serialize(&low_child))
        ])],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "success", "{pkg}");
    let parent_w = hash_hex_display(&low.compute_wtxid().to_byte_array());
    let child_w = hash_hex_display(&low_child.compute_wtxid().to_byte_array());
    assert_eq!(
        pkg["tx-results"][&parent_w]["fees"]["effective-includes"].clone(),
        json!([parent_w, child_w]),
        "paying child must clear the dynamic floor with the parent, got {pkg}"
    );
    assert!(fee_ctx.mempool.contains(&low.compute_txid()));
    assert!(fee_ctx.mempool.contains(&low_child.compute_txid()));
}

fn pressure_admit_then_cluster(ctx: &RpcContext, spk: &ScriptBuf) {
    // Parent and child are under the relay floor. The grandchild pays for
    // the chain. A package walk that stops at the direct parent does not
    // admit them.
    let (chain_hex, chain_parent) = spend_generated_coinbase(ctx, 2, 50_0000_0000 - 1, spk.clone());
    let chain_child = child_of(&chain_parent, 1);
    let chain_grand = child_of(&chain_child, 80_000);
    let chain_child_hex = rbitcoin_primitives::hex_encode(serialize(&chain_child));
    let chain = dispatch(
        ctx,
        "submitpackage",
        vec![json!([
            chain_hex.clone(),
            chain_child_hex.clone(),
            rbitcoin_primitives::hex_encode(serialize(&chain_grand))
        ])],
    )
    .unwrap();
    assert_eq!(chain["package_msg"], "success", "{chain}");
    let admitted = &ctx.mempool;
    assert!(admitted.contains(&chain_parent.compute_txid()), "{chain}");
    assert!(admitted.contains(&chain_child.compute_txid()), "{chain}");
    assert!(admitted.contains(&chain_grand.compute_txid()), "{chain}");
    let pair = dispatch(
        ctx,
        "submitpackage",
        vec![json!([chain_hex, chain_child_hex])],
    )
    .unwrap();
    assert_eq!(pair["package_msg"], "success", "{pair}");

    let mp = &ctx.mempool;
    mp.set_cluster_limits(Some(2), None);
    let (_, cluster_parent) = spend_generated_coinbase(ctx, 1, 50_0000_0000 - 1_000, spk.clone());
    mp.admit(&cluster_parent).expect("parent");
    let cluster_child = child_of(&cluster_parent, 1_000);
    let cluster_grand = child_of(&cluster_child, 1_000);
    let res = dispatch(
        ctx,
        "testmempoolaccept",
        vec![json!([
            rbitcoin_primitives::hex_encode(serialize(&cluster_child)),
            rbitcoin_primitives::hex_encode(serialize(&cluster_grand))
        ])],
    )
    .unwrap();
    let arr = res.as_array().expect("package result");
    assert_eq!(arr.len(), 2);
    for row in arr {
        assert_eq!(row["reject-reason"], "too-large-cluster", "got {row}");
    }

    // Each fails alone only on fee or missing inputs, so the pair goes to
    // package evaluation, which hits the cluster cap (Core `package_msg`).
    let low = child_of(&cluster_parent, 1);
    let payer = child_of(&low, 80_000);
    let pkg = dispatch(
        ctx,
        "submitpackage",
        vec![json!([
            rbitcoin_primitives::hex_encode(serialize(&low)),
            rbitcoin_primitives::hex_encode(serialize(&payer))
        ])],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "too-large-cluster", "{pkg}");
    assert!(!mp.contains(&low.compute_txid()), "{pkg}");
}

#[test]
fn submitpackage_oversized_spk_is_scriptpubkey() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (parent_hex, parent) = mature_coinbase_spend(&ctx, 50_0000_0000 - 1_000, op_true_script());
    let child = tx_v2(
        vec![tx_in_rbf(parent.compute_txid(), 0)],
        vec![tx_out(1_000, ScriptBuf::from_bytes(vec![b'a'; 10_001]))],
    );
    let child_hex = rbitcoin_primitives::hex_encode(serialize(&child));
    let pkg = dispatch(
        &ctx,
        "submitpackage",
        vec![json!([parent_hex, child_hex]), json!(0), json!(1_000)],
    )
    .unwrap();
    assert_eq!(pkg["package_msg"], "transaction failed", "{pkg}");
    let parent_w = hash_hex_display(&parent.compute_wtxid().to_byte_array());
    let child_w = hash_hex_display(&child.compute_wtxid().to_byte_array());
    assert!(
        pkg["tx-results"][&parent_w].get("error").is_none(),
        "parent must admit: {pkg}"
    );
    assert_eq!(
        pkg["tx-results"][&child_w]["error"],
        json!("scriptpubkey"),
        "{pkg}"
    );
    assert!(ctx.mempool.contains(&parent.compute_txid()));
}

#[test]
fn getblockstats_coinbase_only_and_op_return_match_helper() {
    let (ctx, _dir, hub) = ctx_regtest_hub();
    gen_one(&ctx);
    let got = rpc_ok(&ctx, "getblockstats", vec![json!(1)]);
    let block = hub.query.reconstruct_block_at_height(Height(1)).unwrap();
    let want = rbitcoin_rpc::blockstats::compute_block_stats(
        1,
        &block,
        rbitcoin_query::median_time_past(hub.query.as_ref(), Height(1))
            .unwrap_or(block.header.time),
        rbitcoin_consensus::block_subsidy(1, &hub.params),
        |op| {
            for tx in &block.txdata {
                if tx.compute_txid() == op.txid {
                    return tx.output.get(op.vout as usize).cloned();
                }
            }
            None
        },
    )
    .unwrap();
    assert_eq!(got, want.to_json());
    assert_eq!(got["txs"], 1);
    assert_eq!(got["ins"], 0);
    assert_eq!(got["subsidy"], 50_0000_0000u64);
    assert_eq!(got["totalfee"], 0);

    let genesis = rpc_ok(&ctx, "getblockstats", vec![json!(0)]);
    assert_eq!(
        genesis["blockhash"],
        "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206"
    );
    assert_eq!(genesis["utxo_increase"], 1);
    assert_eq!(genesis["utxo_increase_actual"], 0);
    assert_eq!(
        genesis["utxo_size_inc"], 116,
        "one 67-byte P2PK output: 8 + 1 + 67 + 40"
    );
    assert_eq!(genesis["utxo_size_inc_actual"], 0);

    rpc_ok(&ctx, "generate", vec![json!(100)]);
    let h1 = rpc_ok(&ctx, "getblockhash", vec![json!(1)]);
    let blk = rpc_ok(&ctx, "getblock", vec![h1, json!(2)]);
    let cb_txid = blk["tx"][0]["txid"].as_str().unwrap();
    let cb_val =
        (blk["tx"][0]["vout"][0]["value"].as_f64().unwrap() * 100_000_000.0).round() as u64;
    let spend = tx_v2(
        vec![tx_in_max(
            Txid::from_byte_array(parse_hash32_display(cb_txid).unwrap()),
            0,
        )],
        vec![
            op_true_out(cb_val - 2_000),
            tx_out(0, ScriptBuf::from_bytes(vec![0x6a, 0x01, 0x21])),
        ],
    );
    dispatch(
        &ctx,
        "sendrawtransaction",
        vec![json!(rbitcoin_primitives::hex_encode(serialize(&spend)))],
    )
    .unwrap();
    gen_one(&ctx);
    let tip_hash = rpc_ok0(&ctx, "getbestblockhash");

    let v1 = rpc_ok(&ctx, "getblock", vec![tip_hash.clone(), json!(1)]);

    let v1txs = v1["tx"].as_array().unwrap();
    assert_eq!(v1txs.len(), 2);
    assert!(v1txs
        .iter()
        .all(|t| t.as_str().is_some_and(|s| s.len() == 64)));
    let v2 = rpc_ok(&ctx, "getblock", vec![tip_hash, json!(2)]);
    assert!(v2["tx"][1]["vin"][0].get("txid").is_some());
    let tip_h = rpc_ok0(&ctx, "getblockcount");
    let got = rpc_ok(&ctx, "getblockstats", vec![tip_h.clone()]);
    let h = tip_h.as_u64().unwrap() as u32;
    let block = hub.query.reconstruct_block_at_height(Height(h)).unwrap();
    let want = rbitcoin_rpc::blockstats::compute_block_stats(
        h,
        &block,
        rbitcoin_query::median_time_past(hub.query.as_ref(), Height(h))
            .unwrap_or(block.header.time),
        rbitcoin_consensus::block_subsidy(h, &hub.params),
        |op| {
            for tx in &block.txdata {
                if tx.compute_txid() == op.txid {
                    return tx.output.get(op.vout as usize).cloned();
                }
            }
            let (fk, _rec) = hub.query.get_tx_by_txid(&op.txid.to_byte_array()).ok()??;
            let out = hub.query.tx_output_at_fk(fk, op.vout).ok()?;
            Some(tx_out(out.value, ScriptBuf::from_bytes(out.script)))
        },
    )
    .unwrap();
    assert_eq!(got, want.to_json());
    assert_eq!(got["txs"], 2);
    assert_eq!(got["ins"], 1);
    assert_eq!(got["utxo_increase"], got["outs"].as_i64().unwrap() - 1);
    assert_eq!(
        got["utxo_increase_actual"].as_i64(),
        Some(got["utxo_increase"].as_i64().unwrap() - 1)
    );
    assert_eq!(got["totalfee"], 2_000);
    getblockstats_utxo_size_beat(&ctx, h, &got);

    let mut named = serde_json::Map::new();
    named.insert("hash_or_height".into(), got["blockhash"].clone());
    let by_hash = dispatch(&ctx, "getblockstats", RpcParams::named(named)).unwrap();
    assert_eq!(by_hash, got);
    let mut named = serde_json::Map::new();
    named.insert("hash_or_height".into(), json!(h));
    named.insert("stats".into(), json!(["minfee"]));
    let one = dispatch(&ctx, "getblockstats", RpcParams::named(named)).unwrap();
    assert_eq!(
        one.as_object().unwrap().keys().collect::<Vec<_>>(),
        vec!["minfee"]
    );
    assert_eq!(one["minfee"], got["minfee"]);
}

/// Core `getblockstats` size stats from `getblock` verbosity 3: each output's
/// serialized `CTxOut` plus Core v32.1 `PER_UTXO_OVERHEAD` (40), minus the same per
/// prevout. `actual` leaves out OP_RETURN outputs. Not for height 0, where no
/// output enters the UTXO set.
fn utxo_size_stats_from_getblock(ctx: &RpcContext, hash: &Value) -> (i64, i64) {
    let coin = |spk: &Value| {
        let n = spk["hex"].as_str().expect("scriptPubKey hex").len() as i64 / 2;
        assert!(n < 0xfd, "one-byte CompactSize");
        8 + 1 + n + 40
    };
    let block = rpc_ok(ctx, "getblock", vec![hash.clone(), json!(3)]);
    let (mut inc, mut actual) = (0, 0);
    for tx in block["tx"].as_array().expect("tx") {
        for out in tx["vout"].as_array().expect("vout") {
            let spk = &out["scriptPubKey"];
            inc += coin(spk);
            if !spk["hex"].as_str().unwrap().starts_with("6a") {
                actual += coin(spk);
            }
        }
        let vins = tx["vin"].as_array().expect("vin");
        for prevout in vins.iter().filter_map(|vin| vin.get("prevout")) {
            inc -= coin(&prevout["scriptPubKey"]);
            actual -= coin(&prevout["scriptPubKey"]);
        }
    }
    (inc, actual)
}

/// Size stats match the `getblock` tally on the stamped path and on the
/// reconstruct path, and a selected size stat comes back with the others asked.
fn getblockstats_utxo_size_beat(ctx: &RpcContext, height: u32, got: &Value) {
    use rbitcoin_store::TxStatRow;
    let (inc, actual) = utxo_size_stats_from_getblock(ctx, &got["blockhash"]);
    assert_eq!(got["utxo_size_inc"], inc, "{got}");
    assert_eq!(got["utxo_size_inc_actual"], actual, "{got}");
    assert!(actual < inc, "the OP_RETURN output stays out of actual");

    assert!(ctx
        .query
        .stamped_txstat_block(Height(height))
        .unwrap()
        .is_some());
    let stamped = rpc_ok(ctx, "getblockstats", vec![json!(height)]);
    assert_eq!(&stamped, got);
    let spend_fk = ctx.query.block_tx_fks(Height(height)).unwrap()[1];
    ctx.query
        .store()
        .write_txstat_row(
            spend_fk,
            &TxStatRow {
                fee_sat: 0,
                base: 0,
                wit_extra: 0,
            },
        )
        .unwrap();
    assert!(ctx
        .query
        .stamped_txstat_block(Height(height))
        .unwrap()
        .is_none());
    let reconstructed = rpc_ok(ctx, "getblockstats", vec![json!(height)]);
    assert_eq!(&reconstructed, got);

    let picked = dispatch(
        ctx,
        "getblockstats",
        vec![json!(height), json!(["utxo_size_inc_actual", "minfee"])],
    )
    .unwrap();
    assert_eq!(
        picked,
        json!({ "minfee": got["minfee"], "utxo_size_inc_actual": actual })
    );
}

fn prune_life_blockstats(ctx: &RpcContext) {
    use rbitcoin_store::TxStatRow;
    let genesis = rpc_ok(ctx, "getblockstats", vec![json!(0)]);
    assert_eq!(genesis["ins"], 0);
    assert_eq!(genesis["outs"], 1);
    assert_eq!(genesis["txs"], 1);
    assert_eq!(genesis["total_size"], 0);
    assert_eq!(genesis["utxo_increase"], 1);
    assert_eq!(genesis["utxo_increase_actual"], 0);
    rpc_ok(ctx, "generate", vec![json!(2)]);
    let got = rpc_ok(ctx, "getblockstats", vec![json!(1)]);
    assert_eq!(got["txs"], 1);
    assert_eq!(got["ins"], 0);
    assert_eq!(got["outs"], 1);
    assert_eq!(got["utxo_increase"], 1);
    assert_eq!(got["utxo_increase_actual"], 1, "{got}");
    assert_eq!(got["total_size"], 0);
    assert_eq!(got["swtxs"], 0);
    let h1 = rpc_ok(ctx, "getblockhash", vec![json!(1)]);
    let (inc, actual) = utxo_size_stats_from_getblock(ctx, &h1);
    assert_eq!(got["utxo_size_inc"], inc, "{got}");
    assert_eq!(got["utxo_size_inc_actual"], actual, "{got}");
    let one = dispatch(
        ctx,
        "getblockstats",
        vec![json!(1), json!(["utxo_size_inc"])],
    )
    .unwrap();
    assert_eq!(one, json!({ "utxo_size_inc": inc }));
    let fk = ctx.query.block_tx_fks(Height(0)).unwrap()[0];
    ctx.query
        .store()
        .write_txstat_row(
            fk,
            &TxStatRow {
                fee_sat: 0,
                base: 0,
                wit_extra: 0,
            },
        )
        .unwrap();
    assert!(ctx.query.stamped_txstat_block(Height(0)).unwrap().is_none());
    let restamped = rpc_ok(ctx, "getblockstats", vec![json!(0)]);
    assert_eq!(restamped["txs"], 1);
    assert!(ctx.query.stamped_txstat_block(Height(0)).unwrap().is_some());
}

fn prune_life_getblock(ctx: &RpcContext) {
    let genesis_hash = rpc_ok(ctx, "getblockhash", vec![json!(0)]);
    let _ = ctx.query.sample_reset_reconstruct_archived();
    ctx.query.set_pruneheight(Some(Height(0))).unwrap();
    let info = rpc_ok0(ctx, "getblockchaininfo");
    assert_eq!(info["pruned"], true);
    assert_eq!(info["pruneheight"], 0);
    assert_eq!(
        info["seqsigwit_keep_heights"],
        Query::SEQSIGWIT_KEEP_HEIGHTS
    );
    assert_eq!(info["seqsigwit_pins"], 0);
    assert_eq!(rpc_ok0(ctx, "listseqsigwitpins"), json!([]));
    let missing = rpc_err(ctx, "unpinseqsigwit", vec![json!("0")]);
    assert_eq!(missing["message"], "Seqsigwit pin not found", "{missing}");
    ctx.query.set_seqsigwit_keep_heights(576).unwrap();
    let wider = rpc_ok0(ctx, "getblockchaininfo");
    assert_eq!(wider["seqsigwit_keep_heights"], 576);
    let err = rpc_err(ctx, "getblock", vec![genesis_hash.clone(), json!(0)]);
    assert_eq!(err["code"], ERR_MISC, "{err}");
    assert_eq!(err["message"], "Block not available (pruned data)", "{err}");
    let v1 = rpc_ok(ctx, "getblock", vec![genesis_hash.clone(), json!(1)]);
    assert_eq!(v1["tx"].as_array().unwrap().len(), 1);
    let err2 = rpc_err(ctx, "getblock", vec![genesis_hash, json!(2)]);
    assert_eq!(err2["code"], ERR_MISC, "{err2}");
    assert_eq!(
        err2["message"], "Block not available (pruned data)",
        "{err2}"
    );
    let rerr = rpc_err(ctx, "getrawtransaction", vec![v1["tx"][0].clone()]);
    assert_eq!(
        rerr["code"], ERR_INVALID_ADDRESS_OR_KEY,
        "genesis first: {rerr}"
    );
    let net = rpc_ok0(ctx, "getnetworkinfo");
    let names: Vec<&str> = net["localservicesnames"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(names.contains(&"NETWORK_LIMITED"), "{names:?}");
    assert!(!names.contains(&"NETWORK"), "{names:?}");
    let stats = rpc_ok(ctx, "getblockstats", vec![json!(0)]);
    assert_eq!(stats["txs"], 1);
    assert_eq!(stats["outs"], 1);
    assert_eq!(ctx.query.sample_reset_reconstruct_archived(), 0);
    ctx.query.set_pruneheight(Some(Height(1))).unwrap();
    let stat_fk = ctx.query.block_tx_fks(Height(1)).unwrap()[0];
    ctx.query
        .store()
        .write_txstat_row(
            stat_fk,
            &rbitcoin_store::TxStatRow {
                fee_sat: 0,
                base: 0,
                wit_extra: 0,
            },
        )
        .unwrap();
    let pruned_stats = rpc_err(ctx, "getblockstats", vec![json!(1)]);
    assert_eq!(pruned_stats["code"], ERR_MISC, "{pruned_stats}");
    assert_eq!(
        pruned_stats["message"], "Block not available (pruned data)",
        "{pruned_stats}"
    );
    let h1 = rpc_ok(ctx, "getblockhash", vec![json!(1)]);
    let b1 = rpc_ok(ctx, "getblock", vec![h1, json!(1)]);
    let rerr = rpc_err(ctx, "getrawtransaction", vec![b1["tx"][0].clone()]);
    assert_raw_tx_error(&rerr, ERR_INVALID_ADDRESS_OR_KEY, TX_PRUNED);
}

#[test]
fn pruned_seqsigwit_life() {
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    prune_life_blockstats(&ctx);
    prune_life_getblock(&ctx);
}

#[test]
fn getnetworkinfo_localaddresses_externalip_onion_and_i2p() {
    use rbitcoin_net::{NetAddr, PeerHub};

    let (mut ctx, _dir) = ctx_empty();

    // 1. External IPs and onion endpoints with discover on vs off.
    let hub = PeerHub::new();
    hub.set_listen_port(18445);
    let onion = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion";
    let bare = "vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd.onion";
    hub.set_external_endpoints(
        [
            "42.42.42.42",
            "8.8.8.8",
            "[::ffff:42.42.42.42]:28333",
            "[2606:4700::1]:28334",
            "2606:4700::1",
            onion,
            &format!("{onion}:28335"),
            "42.42.42.42:28336",
            bare,
        ]
        .map(|address| address.parse().unwrap())
        .to_vec(),
    );
    ctx.peers = hub;
    let info = rpc_ok0(&ctx, "getnetworkinfo");
    let addrs = info["localaddresses"].as_array().expect("array");
    let expected = [
        (bare, 18445),
        ("42.42.42.42", 28333),
        ("8.8.8.8", 18445),
        ("2606:4700::1", 28334),
        (onion, 28335),
        ("42.42.42.42", 28336),
    ];
    assert_eq!(addrs.len(), expected.len(), "{info}");
    for (row, (host, port)) in addrs.iter().zip(expected) {
        assert_eq!(row["address"], host);
        assert_eq!(row["port"], port);
        assert_eq!(row["score"], 4);
    }
    ctx.peers.set_discover(false);
    let info = rpc_ok0(&ctx, "getnetworkinfo");
    let addrs = info["localaddresses"].as_array().expect("array");
    assert_eq!(addrs.len(), 2, "no-discover localaddresses: {info}");
    assert_eq!(addrs[0]["address"], bare);
    assert_eq!(addrs[0]["port"], 18445);
    assert_eq!(addrs[1]["address"], onion);
    assert_eq!(addrs[1]["port"], 28335);

    // 2. Tor wallet onions, P2P onion, and P2P I2P localaddresses.
    let wallet = PeerHub::new();
    wallet.set_discover(false);
    let electrum = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcd.onion";
    wallet.set_tor_wallet_onion(electrum.into(), 50001);
    wallet.set_tor_wallet_onion(
        "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabce.onion".into(),
        3000,
    );
    ctx.peers = wallet;
    let info = rpc_ok0(&ctx, "getnetworkinfo");
    let addrs = info["localaddresses"].as_array().expect("array");
    assert_eq!(addrs.len(), 2, "{info}");
    assert_eq!(addrs[0]["address"], electrum);
    assert_eq!(addrs[0]["port"], 50001);
    assert_eq!(addrs[1]["port"], 3000);

    let p2p = PeerHub::new();
    p2p.set_discover(false);
    p2p.set_p2p_onion(onion.into(), 18444);
    ctx.peers = p2p;
    let info = rpc_ok0(&ctx, "getnetworkinfo");
    let addrs = info["localaddresses"].as_array().expect("array");
    assert_eq!(addrs.len(), 1, "{info}");
    assert_eq!(addrs[0]["address"], onion);
    assert_eq!(addrs[0]["port"], 18444);

    let i2p_hub = PeerHub::new();
    i2p_hub.set_discover(false);
    let i2p = NetAddr::I2p {
        dest: [0x11; 32],
        port: 0,
    };
    i2p_hub.set_p2p_i2p(i2p);
    ctx.peers = i2p_hub;
    let info = rpc_ok0(&ctx, "getnetworkinfo");
    let addrs = info["localaddresses"].as_array().expect("array");
    assert_eq!(addrs.len(), 1, "{info}");
    assert_eq!(addrs[0]["address"], i2p.host_str());
    assert_eq!(addrs[0]["port"], 0);
}

#[test]
fn getpeerinfo_lists_registered_session() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;

    let (mut ctx, _dir) = ctx_empty();
    assert_eq!(rpc_ok0(&ctx, "getpeerinfo"), json!([]));
    let hub = PeerHub::new();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS | ServiceFlags::P2P_V2,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&bind, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:0.1.0(testnode0)/".into(),
        start_height: 0,
        relay: true,
    };
    let live = hub.register(addr, bind, &ver, false, PeerConnType::Manual);
    live.note_recv("pong", 8);
    ctx.peers = hub.clone();
    let r = rpc_ok0(&ctx, "getpeerinfo");
    let arr = r.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["subver"], "/rbitcoin:0.1.0(testnode0)/");
    assert_eq!(arr[0]["inbound"], false);
    assert_eq!(arr[0]["relaytxes"], true);
    assert_eq!(arr[0]["permissions"], json!([]));
    assert!(arr[0].get("mapped_as").is_none());
    let mut t = rbitcoin_net::NetPermTable::default();
    let g = rbitcoin_net::parse_whitelist("relay,out@127.0.0.1").unwrap();
    t.whitelist.push(g);
    hub.set_net_perms(t);
    let r = rpc_ok0(&ctx, "getpeerinfo");
    assert_eq!(r.as_array().unwrap()[0]["permissions"], json!(["relay"]));
    assert_eq!(arr[0]["addr"], "127.0.0.1:18444");
    assert_eq!(arr[0]["last_block"], 0);
    assert_eq!(arr[0]["last_transaction"], 0);
    assert_eq!(
        serde_json::to_string(&arr[0]["minfeefilter"]).unwrap(),
        "0.00000000",
        "Core ValueFromAmount: {}",
        arr[0]
    );
    assert!(arr[0]["bytesrecv_per_msg"]["pong"].as_u64().unwrap() >= 29);
    let totals = rpc_ok0(&ctx, "getnettotals");
    assert_eq!(totals["totalbytesrecv"], json!(0), "the row has no socket");
    assert_eq!(totals["totalbytessent"], json!(0));

    // p2p_invalid_messages.py:96 — a 12-byte header fragment must bump
    // totalbytesrecv before the frame is complete.
    let (mut read, _write) = live
        .open_socket()
        .wrap(tokio::io::repeat(0), tokio::io::sink());
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            use tokio::io::AsyncReadExt;
            read.read_exact(&mut [0u8; 12]).await.unwrap();
        });
    let totals = rpc_ok0(&ctx, "getnettotals");
    assert_eq!(totals["totalbytesrecv"], json!(12));
    let pi = rpc_ok0(&ctx, "getpeerinfo");
    assert_eq!(pi[0]["bytesrecv"], json!(12));
    assert_eq!(pi[0]["bytessent"], json!(0));
    assert_eq!(pi[0]["last_inv_sequence"].as_u64().unwrap(), 1);
    assert_eq!(pi[0]["inv_to_send"].as_u64().unwrap(), 0);

    // rpc_net.py:100 — dual inbound+outbound is two connections, not
    // outbound-follow-only.
    let inbound = hub.register(bind, addr, &ver, true, PeerConnType::Inbound);
    assert_eq!(rpc_ok0(&ctx, "getconnectioncount"), json!(2));
    let net = rpc_ok0(&ctx, "getnetworkinfo");
    assert_eq!(net["connections_in"], 1);
    assert_eq!(net["connections_out"], 1);
    assert_eq!(net["connections"], 2);
    drop(inbound);
}

#[tokio::test]
async fn getpeerinfo_last_block_announcement_tracks_new_heavier_headers() {
    use bitcoin::block::{Header, Version};
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;

    let (mut ctx, _dir, hub) = ctx_regtest_hub();
    let peers = PeerHub::new();
    ctx.peers = peers.clone();
    rpc_ok(&ctx, "setmocktime", vec![json!(1_700_000_000)]);
    let shared = Arc::new(ctx_shared(&ctx));
    dispatch_tip_connect(&shared, "generate", vec![json!(1)].into())
        .await
        .unwrap();

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
        timestamp: 0,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&bind, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:test/".into(),
        start_height: 1,
        relay: true,
    };
    let peer = peers.register(addr, bind, &ver, true, PeerConnType::Inbound);
    let (out_tx, _out_rx) = rbitcoin_net::send_queue::peer_out_channel();
    let mut follow = rbitcoin_net::peer::PeerFollowState::new();
    let genesis = hub
        .query
        .wire_header_at_height(Height::GENESIS)
        .unwrap()
        .block_hash();
    let tip = hub.tip_header().unwrap();

    let mut heavier = Header {
        version: Version::from_consensus(4),
        prev_blockhash: tip.block_hash(),
        merkle_root: bitcoin::TxMerkleNode::all_zeros(),
        time: tip.time.saturating_add(1),
        bits: tip.bits,
        nonce: 0,
    };
    let target = bitcoin::Target::from_compact(heavier.bits);
    while heavier.validate_pow(target).is_err() {
        heavier.nonce = heavier.nonce.wrapping_add(1);
    }

    assert_eq!(
        rpc_ok0(&ctx, "getpeerinfo")[0]["last_block_announcement"],
        0
    );
    rbitcoin_net::peer::on_headers(&hub, &out_tx, &mut follow, Some(&peer), &[heavier])
        .await
        .unwrap();
    let stamped = rpc_ok0(&ctx, "getpeerinfo")[0]["last_block_announcement"]
        .as_u64()
        .unwrap();
    assert_eq!(stamped, 1_700_000_000);

    rpc_ok(&ctx, "setmocktime", vec![json!(1_700_000_100)]);
    rbitcoin_net::peer::on_headers(&hub, &out_tx, &mut follow, Some(&peer), &[heavier])
        .await
        .unwrap();
    assert_eq!(
        rpc_ok0(&ctx, "getpeerinfo")[0]["last_block_announcement"],
        stamped,
        "re-announcing an indexed header does not stamp"
    );

    let mut sibling = Header {
        prev_blockhash: genesis,
        time: tip.time.saturating_add(2),
        nonce: 0,
        ..heavier
    };
    while sibling.validate_pow(target).is_err() {
        sibling.nonce = sibling.nonce.wrapping_add(1);
    }
    rbitcoin_net::peer::on_headers(&hub, &out_tx, &mut follow, Some(&peer), &[sibling])
        .await
        .unwrap();
    assert_eq!(
        rpc_ok0(&ctx, "getpeerinfo")[0]["last_block_announcement"],
        stamped,
        "equal-work sibling of the active tip does not stamp"
    );
}

#[test]
fn getpeerinfo_sync_state_and_transport() {
    use rbitcoin_consensus::mine_regtest_paying;

    let (mut ctx, _dir, chain) = ctx_regtest_hub();
    let genesis = chain.tip_hash().expect("genesis");
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);

    // Transport protocol type: v2 default vs v1 marked.
    let hub = PeerHub::new();
    let ver = test_version(0, 0);
    let _out = hub.register(addr, bind, &ver, false, PeerConnType::OutboundFullRelay);
    let wallet = hub.register(bind, addr, &ver, true, PeerConnType::Inbound);
    wallet.mark_v1_transport();
    ctx.peers = hub;
    let rows = rpc_ok0(&ctx, "getpeerinfo");
    let kinds: Vec<_> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r["inbound"].clone(), r["transport_protocol_type"].clone()))
        .collect();
    assert!(
        kinds.contains(&(json!(false), json!("v2"))) && kinds.contains(&(json!(true), json!("v1"))),
        "{rows}"
    );

    // Connecting peer has unknown sync heights, zero timeoffset/version/last*.
    let hub = PeerHub::new();
    let live = hub.register_connecting(addr, bind, false, PeerConnType::OutboundFullRelay);
    live.note_best_known(bitcoin::BlockHash::from_byte_array([0xab; 32]));
    ctx.peers = hub;
    let r = rpc_ok0(&ctx, "getpeerinfo");
    let row = &r.as_array().unwrap()[0];
    assert_eq!(row["synced_headers"], json!(-1));
    assert_eq!(row["synced_blocks"], json!(-1));
    assert_eq!(row["timeoffset"], json!(0));
    assert_eq!(row["startingheight"], json!(-1));
    assert_eq!(row["version"], json!(0));
    assert_eq!(row["lastsend"], json!(0));
    assert_eq!(row["lastrecv"], json!(0));
    assert_eq!(rpc_ok0(&ctx, "getnetworkinfo")["timeoffset"], json!(0));

    // Connected genesis vs unknown best_known vs header-only child.
    let hub = PeerHub::new();
    let live = hub.register(addr, bind, &ver, false, PeerConnType::OutboundFullRelay);
    live.note_best_known(genesis);
    ctx.peers = hub;
    let row = &rpc_ok0(&ctx, "getpeerinfo")[0];
    assert_eq!(row["synced_headers"], json!(0));
    assert_eq!(row["synced_blocks"], json!(0));

    live.note_best_known(bitcoin::BlockHash::from_byte_array([0xab; 32]));
    let row = &rpc_ok0(&ctx, "getpeerinfo")[0];
    assert_eq!(row["synced_headers"], json!(-1));
    assert_eq!(row["synced_blocks"], json!(-1));

    let (_, script) = p2wpkh_regtest();
    let time = chain.tip_header().unwrap().time + 1;
    let child = mine_regtest_paying(genesis, time, 1, script, vec![]);
    dispatch(
        &ctx,
        "submitheader",
        vec![json!(rbitcoin_primitives::hex_encode(serialize(&child)))],
    )
    .unwrap();
    live.note_best_known(child.block_hash());
    let row = &rpc_ok0(&ctx, "getpeerinfo")[0];
    assert_eq!(row["synced_headers"], json!(1));
    assert_eq!(row["synced_blocks"], json!(-1));
}

fn test_version(
    timestamp: i64,
    start_height: i32,
) -> bitcoin::p2p::message_network::VersionMessage {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK | ServiceFlags::WITNESS | ServiceFlags::P2P_V2,
        timestamp,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&bind, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:0.1.0(testnode0)/".into(),
        start_height,
        relay: true,
    }
}

#[test]
fn getpeerinfo_and_getnetworkinfo_timeoffset_cases() {
    const NOW: i64 = 1_700_000_000;
    let (mut ctx, _dir) = ctx_empty();
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);

    type OffsetCase<'a> = (&'a str, &'a [(bool, i64)], i64);
    let cases: &[OffsetCase<'_>] = &[
        (
            "outbound+inbound ignores inbound",
            &[(false, 60), (true, 99)],
            60,
        ),
        (
            "odd outbound median",
            &[(false, 10), (false, 20), (false, 40)],
            20,
        ),
        ("peer clock behind", &[(false, -60)], -60),
        (
            "even outbound uses upper middle",
            &[(false, 10), (false, 20)],
            20,
        ),
        ("inbound-only median is 0", &[(true, 99)], 0),
    ];
    for (label, peers, expected_net) in cases {
        let hub = PeerHub::new();
        hub.set_mock_now(NOW as u64);
        let mut live = Vec::new();
        for (i, &(inbound, offset)) in peers.iter().enumerate() {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19000 + i as u16);
            let conn = if inbound {
                PeerConnType::Inbound
            } else {
                PeerConnType::OutboundFullRelay
            };
            live.push(hub.register(addr, bind, &test_version(NOW + offset, 0), inbound, conn));
        }
        ctx.peers = hub;
        let rows = rpc_ok0(&ctx, "getpeerinfo");
        let arr = rows.as_array().unwrap();
        for &(inbound, offset) in *peers {
            assert!(
                arr.iter()
                    .any(|p| p["inbound"] == inbound && p["timeoffset"] == offset),
                "{label}: missing ({inbound}, {offset}) in {rows}"
            );
        }
        let net = rpc_ok0(&ctx, "getnetworkinfo");
        assert_eq!(net["timeoffset"], json!(expected_net), "{label}: {net}");
        drop(live);
    }
}

#[test]
fn getpeerinfo_sent_pingwait_and_limited_services() {
    use bitcoin::p2p::address::Address;
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::ServiceFlags;

    let (mut ctx, _dir) = ctx_empty();
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let ver = VersionMessage {
        version: 70016,
        services: ServiceFlags::NETWORK_LIMITED | ServiceFlags::WITNESS | ServiceFlags::P2P_V2,
        timestamp: 1_700_000_000,
        receiver: Address::new(&addr, ServiceFlags::NONE),
        sender: Address::new(&bind, ServiceFlags::NONE),
        nonce: 1,
        user_agent: "/rbitcoin:0.1.0(testnode0)/".into(),
        start_height: 0,
        relay: true,
    };
    let live = hub.register(addr, bind, &ver, false, PeerConnType::Manual);
    live.note_sent("version", 100);
    let nonce = live
        .take_ping_send(hub.now_secs())
        .expect("expected ping send");
    ctx.peers = hub.clone();
    let info = rpc_ok0(&ctx, "getpeerinfo");
    let row = &info.as_array().unwrap()[0];
    assert!(row["bytessent_per_msg"]["version"].as_u64().unwrap() >= 124);
    assert!(row.get("pingwait").is_some(), "{row}");
    assert_eq!(row["version"], json!(70016));
    assert_eq!(row["conntime"], json!(1_700_000_000));
    assert_eq!(row["lastsend"], json!(0), "no byte written yet");
    assert_eq!(row["lastrecv"], json!(0), "no byte read yet");
    let names = row["servicesnames"].as_array().unwrap();
    assert!(names.iter().any(|n| n == "NETWORK_LIMITED"), "{names:?}");

    assert!(live.on_pong(&nonce.to_le_bytes(), 1_700_000_029).is_none());
    hub.set_mock_now(1_700_000_029);
    let (mut read, mut write) = live
        .open_socket()
        .wrap(tokio::io::repeat(0), tokio::io::sink());
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            read.read_exact(&mut [0u8; 4]).await.unwrap();
            write.write_all(b"ping").await.unwrap();
        });
    let info = rpc_ok0(&ctx, "getpeerinfo");
    let row = &info.as_array().unwrap()[0];
    assert_eq!(row["pingtime"], json!(29.0));
    assert_eq!(row["minping"], json!(29.0));
    assert_eq!(row["lastrecv"], json!(1_700_000_029));
    assert_eq!(row["lastsend"], json!(1_700_000_029));
    assert_eq!(row["conntime"], json!(1_700_000_000));
    hub.set_noban(true);
    let info = rpc_ok0(&ctx, "getpeerinfo");
    assert_eq!(
        info.as_array().unwrap()[0]["permissions"],
        json!([]),
        "hub --trusted does not grant getpeerinfo.permissions"
    );
    let mut t = rbitcoin_net::NetPermTable::default();
    t.whitelist
        .push(rbitcoin_net::parse_whitelist("noban,out@127.0.0.1").expect("whitelist"));
    hub.set_net_perms(t);
    let info = rpc_ok0(&ctx, "getpeerinfo");
    assert_eq!(
        info.as_array().unwrap()[0]["permissions"],
        json!(["noban", "download"])
    );
}

/// `addnode` dialer attachment at dispatch, blank-node rejection (`-8`,
/// leaving no redials), and empty-store `getpeerinfo`/`getblocktemplate`.
#[test]
fn addnode_hub_attach_and_blank_node_rejection() {
    let (mut ctx, _dir) = ctx_empty();
    let err = match ctx.peers.dial_ready() {
        Err(e) => e,
        Ok(_) => panic!("dial_ready succeeded with no dialer"),
    };
    assert!(err.contains("no dialer attached"), "{err}");
    let e = rpc_err(&ctx, "addnode", vec![json!("127.0.0.1:1"), json!("onetry")]);
    assert!(rpc_message(&e).contains("no dialer attached"), "{e}");
    assert_eq!(rpc_ok0(&ctx, "getpeerinfo"), json!([]));
    let gbt = rpc_err(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert!(rpc_message(&gbt).contains("no tip"), "{gbt}");
    let info = rpc_ok0(&ctx, "getblockchaininfo");
    assert!(info["initialblockdownload"].is_boolean(), "{info}");

    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    ctx.peers.set_dialer(tx);
    let ready = match ctx.peers.dial_ready() {
        Ok(ready) => ready,
        Err(e) => panic!("dial_ready after set_dialer: {e}"),
    };
    let bad = ready
        .addnode_host("bad host", "onetry", ctx.network.default_p2p_port())
        .unwrap_err();
    assert!(!bad.contains("dialer"), "{bad}");
    assert!(bad.contains("bad peer address"), "{bad}");

    // Core #35787: a blank `node` is -8 for every command, leaving nothing to redial.
    let hub = rbitcoin_net::PeerHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    hub.set_dialer(tx);
    ctx.peers = Arc::clone(&hub);
    for node in ["", " ", "\t\n"] {
        for cmd in ["add", "remove", "onetry"] {
            let e = rpc_err(&ctx, "addnode", vec![json!(node), json!(cmd)]);
            assert_eq!(e["code"], ERR_INVALID_PARAMETER, "{node:?} {cmd}: {e}");
            assert_eq!(
                e["message"],
                json!("Error: Node address cannot be empty"),
                "{node:?} {cmd}"
            );
        }
    }
    assert!(hub.remembered_redials().is_empty());
    assert!(rx.try_recv().is_err());
}

#[test]
fn setban_round_trip_core_errors_and_bantime_rules() {
    use rbitcoin_net::PeerHub;
    let (mut ctx, _dir) = ctx_empty();

    // 1. Round trip: broad reject, relative/absolute add, duplicate, past, remove, named, clear, help.
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    ctx.peers = Arc::clone(&hub);
    let e = rpc_err(&ctx, "setban", vec![json!("0.0.0.0/0"), json!("add")]);
    assert_eq!(e["code"], ERR_INVALID_PARAMETER, "too broad stays -8: {e}");
    dispatch(
        &ctx,
        "setban",
        vec![json!("10.3.0.0/16"), json!("add"), json!(600)],
    )
    .unwrap();
    let rows = rpc_ok0(&ctx, "listbanned");
    assert_eq!(rows.as_array().map(Vec::len), Some(1), "{rows}");
    assert_eq!(rows[0]["address"], json!("10.3.0.0/16"));
    assert_eq!(rows[0]["ban_created"], json!(1_700_000_000));
    assert_eq!(rows[0]["banned_until"], json!(1_700_000_600));
    assert_eq!(rows[0]["ban_duration"], json!(600));
    assert_eq!(rows[0]["time_remaining"], json!(600));
    assert_eq!(rows[0]["ban_reason"], json!("manually added"));
    let dup = rpc_err(&ctx, "setban", vec![json!("10.3.0.0/16"), json!("add")]);
    assert_eq!(dup["code"], ERR_ALREADY_BANNED, "{dup}");
    dispatch(
        &ctx,
        "setban",
        vec![
            json!("192.0.2.9"),
            json!("add"),
            json!(1_700_100_000),
            json!(true),
        ],
    )
    .unwrap();
    let rows = rpc_ok0(&ctx, "listbanned");
    assert_eq!(rows.as_array().map(Vec::len), Some(2), "{rows}");
    assert_eq!(rows[1]["address"], json!("192.0.2.9/32"));
    assert_eq!(rows[1]["banned_until"], json!(1_700_100_000));
    let past = dispatch(
        &ctx,
        "setban",
        vec![
            json!("203.0.113.7"),
            json!("add"),
            json!(1_600_000_000),
            json!(true),
        ],
    )
    .unwrap_err();
    assert_eq!(past["code"], ERR_INVALID_PARAMETER, "{past}");
    assert!(
        rpc_message(&past).contains("Absolute timestamp is in the past"),
        "{past}"
    );
    let rows = rpc_ok0(&ctx, "listbanned");
    assert_eq!(
        rows.as_array().map(Vec::len),
        Some(2),
        "a past absolute ban is not stored: {rows}"
    );
    let unknown = rpc_err(&ctx, "setban", vec![json!("203.0.113.1"), json!("remove")]);
    assert_eq!(unknown["code"], ERR_INVALID_IP_OR_SUBNET, "{unknown}");
    assert_eq!(
        unknown["message"],
        json!("Error: Unban failed. Requested address/subnet was not previously manually banned."),
        "{unknown}"
    );
    rpc_ok(&ctx, "setban", vec![json!("10.3.0.0/16"), json!("remove")]);
    dispatch(
        &ctx,
        "setban",
        named(json!({"subnet": "198.51.100.23", "command": "add", "bantime": 60})),
    )
    .unwrap();
    assert_eq!(
        rpc_ok0(&ctx, "listbanned").as_array().map(Vec::len),
        Some(2)
    );
    rpc_ok0(&ctx, "clearbanned");
    assert_eq!(rpc_ok0(&ctx, "listbanned"), json!([]));
    assert!(rpc_ok0(&ctx, "help").as_str().unwrap().contains("setban"));
    assert!(rpc_ok(&ctx, "help", vec![json!("setban")])
        .as_str()
        .unwrap()
        .contains("bantime"));

    check_setban_core_errors_and_bantime(&mut ctx);
}

fn check_setban_core_errors_and_bantime(ctx: &mut RpcContext) {
    use rbitcoin_net::PeerHub;
    let hub = PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    ctx.peers = Arc::clone(&hub);
    let e = rpc_err(ctx, "setban", vec![json!("junk"), json!("add")]);
    assert_eq!(e["code"], ERR_INVALID_IP_OR_SUBNET, "{e}");
    assert_eq!(e["message"], json!("Error: Invalid IP/Subnet"), "{e}");
    let e = rpc_err(ctx, "setban", vec![json!("10.0.0.1"), json!("bogus")]);
    assert_eq!(e["code"], ERR_MISC, "a bad command is -1: {e}");
    assert!(
        rpc_message(&e).contains("setban subnet command"),
        "a bad command answers with the method help: {e}"
    );
    dispatch(
        ctx,
        "setban",
        vec![json!("10.0.0.1"), json!("add"), json!(-5)],
    )
    .unwrap();
    let rows = rpc_ok0(ctx, "listbanned");
    assert_eq!(rows.as_array().map(Vec::len), Some(1), "{rows}");
    assert_eq!(rows[0]["ban_duration"], json!(86_400), "{rows}");
    rpc_ok0(ctx, "clearbanned");
    rpc_ok(ctx, "setban", vec![json!("10.0.0.0/8"), json!("add")]);
    let covered = rpc_err(ctx, "setban", vec![json!("10.1.2.3"), json!("add")]);
    assert_eq!(covered["code"], ERR_ALREADY_BANNED, "{covered}");
    rpc_ok(ctx, "setban", vec![json!("10.1.2.3/32"), json!("add")]);
    assert_eq!(rpc_ok0(ctx, "listbanned").as_array().map(Vec::len), Some(2));
    rpc_ok0(ctx, "clearbanned");
    let e = dispatch(
        ctx,
        "setban",
        named(json!({"subnet": "203.0.113.8", "command": "add", "absolute": true})),
    )
    .unwrap_err();
    assert_eq!(e["code"], ERR_INVALID_PARAMETER, "{e}");
    assert!(
        rpc_message(&e).contains("Absolute timestamp is in the past"),
        "{e}"
    );
    dispatch(
        ctx,
        "setban",
        vec![
            json!("203.0.113.9"),
            json!("add"),
            json!(1_700_000_000),
            json!(true),
        ],
    )
    .unwrap();
    let rows = rpc_ok0(ctx, "listbanned");
    assert_eq!(rows.as_array().map(Vec::len), Some(1), "{rows}");
    assert_eq!(rows[0]["address"], json!("203.0.113.9/32"), "{rows}");
    assert_eq!(rows[0]["time_remaining"], json!(0), "{rows}");
    dispatch(
        ctx,
        "setban",
        vec![json!("203.0.113.9"), json!("add"), json!(600)],
    )
    .unwrap();
    let rows = rpc_ok0(ctx, "listbanned");
    assert_eq!(rows.as_array().map(Vec::len), Some(1), "{rows}");
    assert_eq!(rows[0]["time_remaining"], json!(600), "{rows}");
}

#[test]
fn setban_ban_file_sync_retry_and_write_failure() {
    use rbitcoin_net::PeerHub;

    // 1. Directory sync failure retries on repeat add/remove instead of reporting duplicate/missing.
    {
        let (mut ctx, dir) = ctx_empty();
        let hub = PeerHub::new();
        hub.set_mock_now(1_700_000_000);
        hub.set_ban_file(dir.path().join("banlist.json"));
        ctx.peers = Arc::clone(&hub);
        rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
        let e = rpc_err(&ctx, "setban", vec![json!("10.4.0.9"), json!("add")]);
        assert_eq!(e["code"], ERR_MISC, "{e}");
        assert!(
            rpc_message(&e).contains("directory could not be synced"),
            "{e}"
        );
        assert_eq!(
            rpc_ok0(&ctx, "listbanned").as_array().map(Vec::len),
            Some(1)
        );
        rpc_ok(&ctx, "setban", vec![json!("10.4.0.9"), json!("add")]);
        let dup = rpc_err(&ctx, "setban", vec![json!("10.4.0.9"), json!("add")]);
        assert_eq!(dup["code"], ERR_ALREADY_BANNED, "{dup}");
        rbitcoin_store::io_handle::arm_fail_dir_sync_on_thread(1);
        let e = rpc_err(&ctx, "setban", vec![json!("10.4.0.9"), json!("remove")]);
        assert_eq!(e["code"], ERR_MISC, "{e}");
        rpc_ok(&ctx, "setban", vec![json!("10.4.0.9"), json!("remove")]);
        let gone = rpc_err(&ctx, "setban", vec![json!("10.4.0.9"), json!("remove")]);
        assert_eq!(gone["code"], ERR_INVALID_IP_OR_SUBNET, "{gone}");
        rbitcoin_store::io_handle::disarm_thread();
    }

    // 2. Ban file write failure rejects add/clear without mutating the active banlist.
    {
        let (mut ctx, dir) = ctx_empty();
        let hub = PeerHub::new();
        hub.set_mock_now(1_700_000_000);
        hub.set_ban_file(dir.path().join("banlist.json"));
        ctx.peers = Arc::clone(&hub);
        rpc_ok(&ctx, "setban", vec![json!("10.0.0.1"), json!("add")]);
        std::fs::create_dir(dir.path().join("banlist.json.new")).unwrap();
        let e = rpc_err(&ctx, "setban", vec![json!("10.0.0.2"), json!("add")]);
        assert_eq!(e["code"], ERR_MISC, "failed add reports the write: {e}");
        assert_eq!(
            rpc_ok0(&ctx, "listbanned").as_array().map(Vec::len),
            Some(1)
        );
        let e = rpc_err(&ctx, "clearbanned", vec![]);
        assert_eq!(e["code"], ERR_MISC, "failed clear reports the write: {e}");
        assert_eq!(
            rpc_ok0(&ctx, "listbanned").as_array().map(Vec::len),
            Some(1)
        );
        std::fs::remove_dir(dir.path().join("banlist.json.new")).unwrap();
        rpc_ok0(&ctx, "clearbanned");
        assert_eq!(rpc_ok0(&ctx, "listbanned"), json!([]));
    }
}

/// `disconnectnode` and `getpeerinfo` for a peer already leaving, an onion
/// peer, and a `--proxy` name session.
#[test]
fn disconnectnode_leaving_onion_and_proxied_name() {
    use rbitcoin_net::{NetAddr, PeerConnType, PeerHub};

    let (mut ctx, _dir) = ctx_empty();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);

    // 1. Handshaken peer already leaving is hidden from getpeerinfo and missed by disconnectnode.
    let hub = PeerHub::new();
    let p = hub.register(
        addr,
        bind,
        &test_version(0, 0),
        false,
        PeerConnType::OutboundFullRelay,
    );
    p.mark_handshake_complete();
    let id = p.id;
    ctx.peers = Arc::clone(&hub);
    rpc_ok(&ctx, "disconnectnode", vec![Value::Null, json!(id)]);
    assert!(hub.get(id).is_some(), "the row waits for its session");
    assert_eq!(rpc_ok0(&ctx, "getpeerinfo"), json!([]));
    let by_id = rpc_err(&ctx, "disconnectnode", vec![Value::Null, json!(id)]);
    assert_eq!(rpc_message(&by_id), "Node not found in connected nodes");
    let by_addr = rpc_err(&ctx, "disconnectnode", vec![json!("127.0.0.1:18444")]);
    assert_eq!(rpc_message(&by_addr), "Node not found in connected nodes");

    // 2. Onion peer addr and network class, plus disconnectnode by onion addr.
    let hub = PeerHub::new();
    let onion_str = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion:8333";
    let onion: NetAddr = onion_str.parse().unwrap();
    hub.register_net(
        addr,
        onion,
        bind,
        &test_version(0, 0),
        false,
        PeerConnType::OutboundFullRelay,
    );
    ctx.peers = hub;
    let r = rpc_ok0(&ctx, "getpeerinfo");
    assert_eq!(r[0]["addr"], json!(onion_str));
    assert_eq!(r[0]["network"], json!("onion"));
    rpc_ok(&ctx, "disconnectnode", vec![json!(onion_str)]);
    assert_eq!(rpc_ok0(&ctx, "getpeerinfo"), json!([]));

    // 3. Proxied hostname session lists its name as addr and disconnects by that name.
    let hub = PeerHub::new();
    let hint = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8333);
    hub.register_net(
        hint,
        NetAddr::name("peer.example", 8333).unwrap(),
        bind,
        &test_version(0, 0),
        false,
        PeerConnType::Manual,
    );
    ctx.peers = hub;
    let r = rpc_ok0(&ctx, "getpeerinfo");
    assert_eq!(r[0]["addr"], json!("peer.example:8333"));
    assert_eq!(r[0]["network"], "not_publicly_routable");
    rpc_ok(&ctx, "disconnectnode", vec![json!("peer.example:8333")]);
    assert_eq!(rpc_ok0(&ctx, "getpeerinfo"), json!([]));
}

#[test]
fn getpeerinfo_uses_the_network_class_of_the_socket_address() {
    use rbitcoin_net::{AddrMan, NetAddr, OnlyNet, PeerConnType, PeerHub};

    let (mut ctx, _dir) = ctx_empty();
    let hub = PeerHub::new();
    let bind = "127.0.0.1:18445".parse().unwrap();
    let not_public = "not_publicly_routable";
    let cjdns = "[fc00::1]:18444";
    let plain_cjdns = "[fc00::2]:18444";
    let cases = [
        ("127.0.0.1:18444", not_public),
        ("192.168.1.5:18444", not_public),
        ("[::1]:18444", not_public),
        ("[fd42::1]:18444", not_public),
        ("[fe80::1]:18444", not_public),
        ("[::ffff:192.168.1.6]:18444", not_public),
        ("255.255.255.255:18444", not_public),
        ("[2001:db8::1]:18444", not_public),
        ("[3fff::1]:18444", not_public),
        ("[2001:10::1]:18444", not_public),
        ("[2001:20::1]:18444", not_public),
        ("1.2.3.4:18444", "ipv4"),
        ("[2606:4700::1]:18444", "ipv6"),
        ("224.0.0.1:18444", "ipv4"),
        ("240.0.0.1:18444", "ipv4"),
        ("[2001:2::1]:18444", "ipv6"),
        ("[100::1]:18444", "ipv6"),
        ("[64:ff9b::102:304]:18444", "ipv4"),
        ("[64:ff9b::c0a8:106]:18444", "ipv4"),
        ("[::ffff:0:102:304]:18444", "ipv4"),
        ("[2002:102:304::1]:18444", "ipv4"),
        ("[2001:0:1:2:3:4:fefd:fcfb]:18444", "ipv4"),
        (cjdns, not_public),
    ];
    for (addr, _) in cases {
        hub.register_connecting(addr.parse().unwrap(), bind, true, PeerConnType::Inbound);
    }
    let plain_socket = plain_cjdns.parse().unwrap();
    hub.register_connecting_net(
        plain_socket,
        NetAddr::Ip(plain_socket),
        bind,
        false,
        PeerConnType::OutboundFullRelay,
    );
    ctx.peers = Arc::clone(&hub);

    let info = rpc_ok0(&ctx, "getpeerinfo");
    let rows = info.as_array().unwrap();
    assert_eq!(rows.len(), cases.len() + 1);
    for (row, (addr, class)) in rows
        .iter()
        .zip(cases.into_iter().chain([(plain_cjdns, not_public)]))
    {
        assert_eq!(row["network"], class, "{addr}: {row}");
    }

    let mut book = AddrMan::new();
    book.set_cjdns_reachable(true);
    ctx.addrman = Arc::new(std::sync::Mutex::new(book));
    hub.set_cjdns_reporting(true);
    for (only_net, reachable) in [
        (&[][..], true),
        (&[OnlyNet::Cjdns][..], true),
        (&[OnlyNet::Ipv4][..], false),
    ] {
        ctx.addrman.lock().unwrap().set_only_net(only_net.to_vec());
        let info = rpc_ok0(&ctx, "getpeerinfo");
        let rows = info.as_array().unwrap();
        for addr in [cjdns, plain_cjdns] {
            let row = rows.iter().find(|row| row["addr"] == addr).unwrap();
            assert_eq!(row["network"], "cjdns", "{addr}: {row}");
        }
        let info = rpc_ok0(&ctx, "getnetworkinfo");
        let network = info["networks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == "cjdns")
            .unwrap();
        assert_eq!(network["reachable"], reachable, "{network}");
        assert_eq!(network["limited"], !reachable, "{network}");
    }
}

/// A short `getnodeaddresses` reply is a sample of the whole book.
#[test]
fn getnodeaddresses_samples_the_whole_book() {
    let (ctx, _dir) = ctx_empty();
    for last in 1..=100 {
        rpc_ok(
            &ctx,
            "addpeeraddress",
            vec![json!(format!("128.{last}.2.3")), json!(8333)],
        );
    }
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..20 {
        let rows = rpc_ok(&ctx, "getnodeaddresses", vec![json!(10)]);
        let reply: std::collections::BTreeSet<String> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["address"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(reply.len(), 10, "no row twice: {rows}");
        seen.extend(reply);
    }
    assert!(seen.len() > 40, "20 samples of 10 rows gave {}", seen.len());

    // Every row can be drawn, and a count past the end takes them all.
    let mut rows = vec![1, 2, 3, 4];
    rbitcoin_rpc::methods::net::sample_front(&mut rows, 2, |left| left - 1);
    assert_eq!(rows, [4, 1]);
    let mut rows = vec![1, 2];
    rbitcoin_rpc::methods::net::sample_front(&mut rows, 9, |_| 0);
    assert_eq!(rows, [1, 2]);
}

#[test]
fn addpeeraddress_and_getnodeaddresses_filters_and_row_time() {
    use rbitcoin_net::{AddrMan, NetAddr};
    use std::net::SocketAddr;
    use std::sync::Mutex;

    let (mut ctx, _dir) = ctx_empty();

    // 1. Validation errors, addpeeraddress, and network filters.
    assert_eq!(rpc_ok0(&ctx, "getnodeaddresses"), json!([]));
    for (params, code) in [
        (vec![json!(1), json!("notanet")], ERR_INVALID_PARAMETER),
        (vec![json!(-1)], ERR_INVALID_PARAMETER),
        (vec![json!("x")], ERR_INVALID_PARAMS),
    ] {
        assert_eq!(
            dispatch(&ctx, "getnodeaddresses", params).unwrap_err()["code"],
            code
        );
    }
    assert_eq!(
        dispatch(
            &ctx,
            "addpeeraddress",
            vec![json!("128.1.2.3"), json!(8333)]
        )
        .unwrap(),
        json!({"success": true})
    );
    assert_eq!(
        dispatch(
            &ctx,
            "addpeeraddress",
            named(json!({"address": "::1", "port": 8333, "tried": false}))
        )
        .unwrap(),
        json!({"success": true})
    );
    assert_eq!(
        rpc_ok0(&ctx, "getnodeaddresses").as_array().unwrap().len(),
        1
    );
    let all = rpc_ok(&ctx, "getnodeaddresses", vec![json!(0)]);
    let rows = all.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .any(|r| r["address"] == "128.1.2.3" && r["port"] == 8333));
    let v4 = rpc_ok(&ctx, "getnodeaddresses", vec![json!(10), json!("ipv4")]);
    assert_eq!(v4.as_array().unwrap().len(), 1);
    assert_eq!(v4[0]["network"], "ipv4");
    let v6 = dispatch(
        &ctx,
        "getnodeaddresses",
        named(json!({"count": 0, "network": "ipv6"})),
    )
    .unwrap();
    assert_eq!(v6.as_array().unwrap().len(), 1);
    assert_eq!(v6[0]["network"], "ipv6");
    let onion = rpc_ok(&ctx, "getnodeaddresses", vec![json!(0), json!("onion")]);
    assert_eq!(onion.as_array().unwrap().len(), 0);

    // 2. Row timestamps: filtered-out rows stay unstamped; addpeeraddress stamps node clock.
    let am = Arc::new(Mutex::new(AddrMan::new()));
    ctx.addrman = Arc::clone(&am);
    let hub = rbitcoin_net::peers::PeerHub::new();
    hub.set_mock_now(1_700_000_000);
    ctx.peers = Arc::clone(&hub);
    let known: SocketAddr = "128.1.2.3:8333".parse().unwrap();
    assert!(am.lock().unwrap().add_learned_addr_at(
        NetAddr::from_socket(known),
        NetAddr::from_socket(known),
        1_699_000_000,
        0,
        1_700_000_000,
        rbitcoin_net::MAX_ADDR_MAN,
    ));
    let v6: SocketAddr = "[2606:4700:4700::1111]:8333".parse().unwrap();
    am.lock().unwrap().add(v6);
    let v4_only = rpc_ok(&ctx, "getnodeaddresses", vec![json!(1), json!("ipv4")]);
    assert_eq!(v4_only.as_array().unwrap().len(), 1);
    assert_eq!(v4_only[0]["time"], json!(1_699_000_000));
    assert_eq!(v4_only[0]["services"], 0, "not known, and not our own");
    assert_eq!(
        am.lock().unwrap().last_seen_of(&NetAddr::from_socket(v6)),
        0,
        "a row the request filtered out is not stamped"
    );
    let later = 1_700_000_000 + 10 * 24 * 60 * 60;
    hub.set_mock_now(later);
    let all = rpc_ok(&ctx, "getnodeaddresses", vec![json!(0)]);
    let v6_row = all
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["address"] == json!("2606:4700:4700::1111"))
        .expect("ipv6 row");
    assert_eq!(v6_row["time"], json!(later - 5 * 24 * 60 * 60));
    rpc_ok(&ctx, "addpeeraddress", vec![json!("9.9.9.9"), json!(8333)]);
    let all = rpc_ok(&ctx, "getnodeaddresses", vec![json!(0)]);
    let added = all
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["address"] == json!("9.9.9.9"))
        .expect("added row");
    assert_eq!(
        added["time"],
        json!(later),
        "addpeeraddress stamps the node clock"
    );
}

/// Empty-context `testmempoolaccept` (1..=25 count gate, missing-inputs with
/// and without orphan parking) and REST chaininfo/blockhash/filter/getutxos.
#[test]
fn empty_ctx_testmempoolaccept_and_rest_basics() {
    let (ctx, _dir) = ctx_empty();

    // 1. 1..=25 transaction count check runs before maxfeerate parsing.
    let dummy = "00".repeat(60);
    for rawtxs in [json!([]), json!(vec![dummy; 26])] {
        for maxfeerate in [None, Some(json!(5))] {
            let params: Vec<_> = std::iter::once(rawtxs.clone()).chain(maxfeerate).collect();
            let err = dispatch(&ctx, "testmempoolaccept", params).unwrap_err();
            assert_eq!(err["code"], json!(-8), "{err}");
            assert_eq!(
                err["message"],
                json!("Array must contain between 1 and 25 transactions."),
                "{err}"
            );
        }
    }

    // 2. Missing inputs returns `missing-inputs` both before and after orphan parking.
    let tx = tx_v2(
        vec![tx_in_rbf(Txid::from_byte_array([0x11; 32]), 0)],
        vec![op_true_out(1)],
    );
    let hex = rbitcoin_primitives::hex_encode(serialize(&tx));
    for expected_orphans in [0usize, 1] {
        if expected_orphans == 1 {
            ctx.mempool.admit(&tx).unwrap_err();
        }
        let row = rpc_ok(&ctx, "testmempoolaccept", vec![json!([hex])]);
        assert_eq!(row[0]["allowed"], json!(false), "{row}");
        assert_eq!(row[0]["reject-reason"], json!("missing-inputs"), "{row}");
        assert_eq!(ctx.mempool.orphan_count(), expected_orphans);
    }

    // 3. REST chaininfo, missing blockhashbyheight, disabled blockfilter, empty getutxos.
    let info = dispatch_rest(&ctx, "/rest/chaininfo.json", "", &[]);
    assert_eq!(info.status, axum::http::StatusCode::OK);
    assert!(String::from_utf8(info.body)
        .unwrap()
        .contains("\"chain\":\"regtest\""));
    assert_eq!(
        dispatch_rest(&ctx, "/rest/blockhashbyheight/0.json", "", &[]).status,
        axum::http::StatusCode::NOT_FOUND
    );
    let off = dispatch_rest(
        &ctx,
        "/rest/blockfilter/basic/0000000000000000000000000000000000000000000000000000000000000000.json",
        "",
        &[],
    );
    assert_eq!(off.status, axum::http::StatusCode::BAD_REQUEST);
    assert!(String::from_utf8(off.body)
        .unwrap()
        .contains("Index is not enabled"));
    assert_eq!(
        dispatch_rest(&ctx, "/rest/getutxos.json", "", &[]).status,
        axum::http::StatusCode::BAD_REQUEST
    );
}

#[allow(clippy::cognitive_complexity)] // table of RpcParams coercions
#[test]
fn rpc_params_type_coercion_and_unknown_named() {
    let p = RpcParams::positional(vec![json!("abc"), json!(7), json!(true)]);
    assert_eq!(p.req_str(0, "hexstring").unwrap(), "abc");
    assert_eq!(p.req_u64(1, "n").unwrap(), 7);
    assert_eq!(p.opt_bool(2, "flag").unwrap(), Some(true));
    assert_eq!(p.opt_str(3, "missing").unwrap(), None);
    assert_eq!(p.opt_u64(3, "missing").unwrap(), None);
    assert_eq!(p.opt_bool(3, "missing").unwrap(), None);

    let e = p.req_str(1, "hexstring").unwrap_err();
    assert_eq!(e["code"], ERR_INVALID_PARAMS);
    assert!(e["message"].as_str().unwrap().contains("must be a string"));
    let e = p.req_u64(0, "n").unwrap_err();
    assert!(e["message"]
        .as_str()
        .unwrap()
        .contains("must be an integer"));
    let e = p.req(9, "height").unwrap_err();
    assert!(e["message"].as_str().unwrap().contains("height required"));

    let nulls = RpcParams::positional(vec![Value::Null]);
    assert_eq!(nulls.opt_str(0, "x").unwrap(), None);
    assert_eq!(nulls.opt_u64(0, "x").unwrap(), None);
    assert_eq!(nulls.opt_bool(0, "x").unwrap(), None);
    let e = nulls.req_str(0, "hexstring").unwrap_err();
    assert!(e["message"].as_str().unwrap().contains("must be a string"));

    let bad_opt = RpcParams::positional(vec![json!("nope")]);
    assert!(bad_opt.opt_u64(0, "n").unwrap_err()["message"]
        .as_str()
        .unwrap()
        .contains("must be an integer"));
    assert!(bad_opt.opt_bool(0, "flag").unwrap_err()["message"]
        .as_str()
        .unwrap()
        .contains("must be a bool"));
    assert!(bad_opt.opt_str(0, "s").unwrap().is_some());

    let extra = RpcParams::named(
        json!({"blockhash": "aa", "foo": 1})
            .as_object()
            .cloned()
            .unwrap(),
    );
    let e = extra.reject_unknown(&["blockhash"]).unwrap_err();
    assert_eq!(e["code"], ERR_INVALID_PARAMETER);
    assert!(e["message"]
        .as_str()
        .unwrap()
        .contains("Unknown named parameter foo"));
    extra.reject_unknown(&["blockhash", "foo"]).unwrap();
    RpcParams::positional(vec![json!(1)])
        .reject_unknown(&[])
        .unwrap();

    let mixed = RpcParams::named(
        json!({"args": ["from-args"], "verbose": true})
            .as_object()
            .cloned()
            .unwrap(),
    );
    assert!(
        mixed.get(0, "hexstring").is_none(),
        "args peel is echo-only, not RpcParams::named"
    );
    assert_eq!(mixed.opt_bool(1, "verbose").unwrap(), Some(true));
    assert_eq!(
        mixed
            .get(0, "args")
            .and_then(|v| v.as_array())
            .map(|a| a[0].as_str()),
        Some(Some("from-args"))
    );

    let args_not_array = RpcParams::named(
        json!({"args": "not-array", "blockhash": "aa"})
            .as_object()
            .cloned()
            .unwrap(),
    );
    assert_eq!(args_not_array.req_str(0, "blockhash").unwrap(), "aa");

    assert_eq!(json_u64(&json!(0)), Some(0));
    assert_eq!(json_u64(&json!(-1)), None);
    assert_eq!(json_i64(&json!(-1)), Some(-1));
    assert_eq!(json_i64(&json!(u64::MAX)), None);

    assert_eq!(
        opt_verbosity(&RpcParams::positional(vec![json!(true)]), 0, "verbosity").unwrap(),
        1
    );
    assert_eq!(
        opt_verbosity(&RpcParams::positional(vec![json!(false)]), 0, "verbosity").unwrap(),
        0
    );
    assert_eq!(
        opt_verbosity(&RpcParams::positional(vec![json!(2)]), 0, "verbosity").unwrap(),
        2
    );
    assert_eq!(
        opt_verbosity(&RpcParams::empty(), 0, "verbosity").unwrap(),
        1
    );
    assert!(
        opt_verbosity(&RpcParams::positional(vec![json!("nope")]), 0, "verbosity").unwrap_err()
            ["message"]
            .as_str()
            .unwrap()
            .contains("not of expected type number")
    );
}

/// Core never sets `BLOCK_FAILED_VALID` on a system error: a store read
/// fault (txout or parent/tip header) during `submitblock` returns
/// `RPC_VERIFY_ERROR` instead of a BIP22 reject string and leaves the block
/// submittable again.
#[test]
fn submitblock_store_and_header_read_faults_are_not_cached_invalid() {
    let setup = || {
        let (ctx, dir, hub) = ctx_regtest_hub();
        let op_true = op_true_script();
        let mine_on = |prev: BlockHash, height: u32, time: u32| {
            rbitcoin_consensus::mine_regtest_paying(prev, time, height, op_true.clone(), vec![])
        };
        let t0 = hub.tip_header().unwrap().time;
        let b1 = mine_on(hub.tip_hash().unwrap(), 1, t0 + 1);
        let b2 = mine_on(b1.block_hash(), 2, t0 + 2);
        for b in [&b1, &b2] {
            let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(b))]);
            assert!(r.is_null(), "{r}");
        }
        let s2 = mine_on(b1.block_hash(), 2, t0 + 3);
        (ctx, dir, hub, t0, b1, b2, s2)
    };
    let truncate = |dir: &TempDir, name: &str| {
        let body = walk_for(&dir.join("store"), name).expect(name);
        std::fs::OpenOptions::new()
            .write(true)
            .open(body)
            .unwrap()
            .set_len(0)
            .unwrap();
    };
    let op_true = op_true_script();

    // 1. Truncated txout.body faults both reorg disconnect and tip-extend spent-output reads.
    {
        let (ctx, dir, hub, t0, b1, b2, s2) = setup();
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&s2))]);
        assert_eq!(r, "inconclusive", "equal-work sibling is held");
        truncate(&dir, "txout.body");
        let s3 = rbitcoin_consensus::mine_regtest_paying(
            s2.block_hash(),
            t0 + 4,
            3,
            op_true.clone(),
            vec![],
        );
        for attempt in 0..2 {
            let e = dispatch(&ctx, "submitblock", vec![json!(block_hex(&s3))])
                .expect_err("a local store fault is an RPC error, not a BIP22 result");
            assert_eq!(e["code"], ERR_VERIFY_ERROR, "attempt {attempt}: {e}");
            assert!(
                rpc_message(&e).starts_with("store: "),
                "attempt {attempt}: the reorg disconnect read must fault: {e}"
            );
            assert!(
                !hub.is_block_invalid(&s3.block_hash()),
                "attempt {attempt}: a store fault is not a block verdict"
            );
            assert_eq!(hub.tip_hash(), Some(b2.block_hash()));
        }
        let spend = op_true_spend(b1.txdata[0].compute_txid(), bitcoin::Sequence::MAX, 1);
        let b3 = rbitcoin_consensus::mine_regtest_paying(
            b2.block_hash(),
            t0 + 5,
            3,
            op_true.clone(),
            vec![spend],
        );
        let e = dispatch(&ctx, "submitblock", vec![json!(block_hex(&b3))])
            .expect_err("a spent-output read fault is not bad-txns-inputs-missingorspent");
        assert_eq!(e["code"], ERR_VERIFY_ERROR, "{e}");
        assert!(rpc_message(&e).starts_with("store: "), "{e}");
        assert!(!hub.is_block_invalid(&b3.block_hash()));
    }

    // 2. Truncated header.body faults both parent-header and tip-header reads without caching invalid.
    {
        let (ctx, dir, hub, t0, _b1, b2, s2) = setup();
        let b3 =
            rbitcoin_consensus::mine_regtest_paying(b2.block_hash(), t0 + 4, 3, op_true, vec![]);
        truncate(&dir, "header.body");
        let e = dispatch(&ctx, "submitblock", vec![json!(block_hex(&s2))])
            .expect_err("a parent header read fault is an RPC error");
        assert_eq!(e["code"], ERR_VERIFY_ERROR, "{e}");
        assert!(rpc_message(&e).starts_with("store: "), "{e}");
        assert!(!hub.is_block_invalid(&s2.block_hash()));
        for attempt in 0..2 {
            let e = dispatch(&ctx, "submitblock", vec![json!(block_hex(&b3))])
                .expect_err("a tip header read fault is an RPC error");
            assert_eq!(e["code"], ERR_VERIFY_ERROR, "attempt {attempt}: {e}");
            assert!(
                !hub.is_block_invalid(&b3.block_hash()),
                "attempt {attempt}: a tip header read fault is not a block verdict"
            );
        }
    }
}

/// `getblocktemplate` `mintime` (one past tip median / genesis), 1-based input
/// `depends` ordering, and HTTP `generateblock` missing-input error mapping.
#[test]
fn getblocktemplate_mintime_depends_and_generateblock_missing_inputs() {
    // 1. mintime on mature chain, HTTP generateblock missing inputs, and depends ordering.
    {
        let (ctx, _dir, hub) = mature_ctx();
        let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
        let tip = Height(hub.tip_height().unwrap());
        let mtp = rbitcoin_query::median_time_past(hub.query.as_ref(), tip).unwrap();
        assert_eq!(gbt["mintime"], u64::from(mtp) + 1, "{gbt}");

        let (addr, _) = p2wpkh_regtest();
        let (_, mut spend) =
            mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
        spend.input[0].previous_output.txid = bitcoin::Txid::from_byte_array([0x11; 32]);
        let hex = serialize_hex(&spend);
        let shared = Arc::new(ctx_shared(&ctx));
        let params = RpcParams::positional(vec![json!(addr), json!([hex])]);
        let err = request_task_runtime()
            .block_on(rbitcoin_rpc::methods::mine::generateblock_async(
                &shared, &params,
            ))
            .unwrap_err();
        let msg = rpc_message(&err);
        assert!(msg.contains("bad-txns-inputs-missingorspent"), "{err}");
        assert!(!msg.contains("CheckTxInputs:"), "{err}");
        assert!(msg.contains(&spend.compute_txid().to_string()), "{err}");
        assert_eq!(err["code"], -25, "{err}");

        let each = (generated_coinbase_value(&ctx, 1) - 1_000) / 2;
        let root = parent_paying(&ctx, 1, each, true_spk(), true_spk());
        let root_id = root.compute_txid();
        let mut parent = spend_outpoints(&[(root_id, 0)], (each - 1_000) / 2);
        parent.output.push(parent.output[0].clone());
        let parent_id = parent.compute_txid();
        let child = spend_outpoints(
            &[(parent_id, 0), (root_id, 1), (parent_id, 1)],
            2 * each - 2_000,
        );
        for tx in [&root, &parent, &child] {
            send_tx(&ctx, tx);
        }
        let tmpl = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
        let txs = &tmpl["transactions"];
        assert_eq!(txs[0]["depends"], json!([]));
        assert_eq!(txs[1]["depends"], json!([1]));
        assert_eq!(txs[2]["depends"], json!([2, 1, 2]));
    }

    // 2. mintime at genesis.
    {
        let (ctx, _dir, hub) = ctx_regtest_hub();
        let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
        let genesis = hub.tip_header().unwrap().time;
        assert_eq!(gbt["mintime"], u64::from(genesis) + 1, "{gbt}");
    }
}

/// Core bitcoin/bitcoin#36192: six blocks at the two-hour future limit put the
/// median there, so the next block's floor is past the limit and
/// `getblocktemplate` fails as Core's `TestBlockValidity` does. The generate
/// RPCs share Core's `CreateNewBlock` and fail the same way without mining.
/// One second later the floor is at the limit and the template is stamped
/// with it.
#[test]
fn getblocktemplate_fails_while_the_next_block_floor_is_past_the_future_limit() {
    let (ctx, dir, hub) = ctx_regtest_hub();
    let ctx = Arc::new(ctx);
    let genesis = hub.tip_header().unwrap().time;
    let now = genesis + 100_000;
    let limit = now + 7_200;
    rpc_ok(&ctx, "setmocktime", vec![json!(now)]);
    // Five blocks keep the median low while the six at the limit connect.
    for h in 1..=11 {
        let time = if h <= 5 { genesis + h } else { limit };
        let prev = hub.tip_hash().unwrap();
        let b = rbitcoin_consensus::mine_regtest_paying(prev, time, h, true_spk(), vec![]);
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b))]);
        assert!(r.is_null(), "height {h}: {r}");
    }
    let mtp = rbitcoin_query::median_time_past(hub.query.as_ref(), Height(11)).unwrap();
    assert_eq!(mtp, limit);
    let template = || dispatch(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);

    let too_new = |e: Value| {
        assert_eq!(e["code"], ERR_MISC, "{e}");
        assert_eq!(
            e["message"],
            "TestBlockValidity failed: time-too-new, block timestamp too far in the future",
        );
    };
    too_new(template().expect_err("the next block cannot be valid yet"));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    for (method, params) in [
        ("generate", vec![json!(1)]),
        ("generatetodescriptor", vec![json!(1), json!("raw(51)")]),
        ("generateblock", vec![json!("raw(51)"), json!([])]),
        (
            "generateblock",
            vec![json!("raw(51)"), json!([]), json!(false)],
        ),
    ] {
        too_new(dispatch(&ctx, method, params.clone()).expect_err(method));
        let call = dispatch_tip_connect(&ctx, method, RpcParams::positional(params));
        too_new(rt.block_on(call).expect_err(method));
    }
    assert_eq!(hub.tip_height(), Some(11));

    rpc_ok(&ctx, "setmocktime", vec![json!(now + 1)]);
    let gbt = template().unwrap();
    assert_eq!(gbt["mintime"], limit + 1, "{gbt}");
    assert_eq!(gbt["curtime"], limit + 1, "{gbt}");
    let _ = std::fs::remove_dir_all(&dir);

    // The limit is judged on the whole clock, not its low 32 bits.
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    rpc_ok(&ctx, "setmocktime", vec![json!(1u64 << 32)]);
    rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
}

/// Core `GetMinimumTime` on every network: a period's last block is not
/// before its first block, and a period's first block is at most 600 seconds
/// before its parent. A node whose clock is behind still builds and mines
/// both blocks.
#[test]
fn template_and_generate_hold_the_period_time_floors() {
    let mut params = rbitcoin_consensus::ChainParams::regtest();
    params.btc.pow_target_timespan = 16 * params.btc.pow_target_spacing;
    assert_eq!(params.difficulty_adjustment_interval(), 16);
    let (ctx, dir, hub) = ctx_regtest_hub_on(params, 300_000_000);
    let genesis = hub.tip_header().unwrap().time;
    let ahead = genesis + 100_000;
    let submit = |h: u32, time: u32| {
        let prev = hub.tip_hash().unwrap();
        let b = rbitcoin_consensus::mine_regtest_paying(prev, time, h, true_spk(), vec![]);
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b))]);
        assert!(r.is_null(), "height {h}: {r}");
    };
    let template = || dispatch(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    let generated_time = || {
        let hashes = gen_one(&ctx);
        rpc_ok(&ctx, "getblockheader", vec![hashes[0].clone()])["time"]
            .as_u64()
            .unwrap()
    };
    for h in 1..=14 {
        submit(h, genesis + 600 * h);
    }
    submit(15, ahead);
    rpc_ok(&ctx, "setmocktime", vec![json!(ahead - 7_200)]);

    let first = template().unwrap();
    assert_eq!(first["height"], 16, "{first}");
    assert_eq!(first["mintime"], ahead - 600, "{first}");
    assert_eq!(first["curtime"], ahead - 600, "{first}");
    let first_time = generated_time();
    assert_eq!(first_time, u64::from(ahead - 600));

    for h in 17..=30 {
        submit(h, genesis + 600 * h);
    }
    let last = template().unwrap();
    assert_eq!(last["height"], 31, "{last}");
    assert_eq!(last["mintime"], first_time, "{last}");
    assert_eq!(last["curtime"], first_time, "{last}");
    assert_eq!(generated_time(), first_time);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Core `getmininginfo` (bitcoin/bitcoin#36081): `bestblockhash` names the
/// tip that `blocks` and `bits` describe, and `next` is the work the next
/// block must meet. Period 4 with one-second blocks: block 4 retargets harder.
#[test]
fn getmininginfo_names_the_tip_and_the_next_block_work() {
    let mut params = rbitcoin_consensus::ChainParams::regtest();
    params.btc.no_pow_retargeting = false;
    params.btc.allow_min_difficulty_blocks = false;
    params.btc.pow_target_timespan = 4 * params.btc.pow_target_spacing;
    assert_eq!(params.difficulty_adjustment_interval(), 4);
    let (ctx, dir, hub) = ctx_regtest_hub_on(params, 300_000_000);
    let genesis = hub.tip_header().unwrap().time;
    let block_at = |h: u32| {
        let prev = hub.tip_hash().unwrap();
        rbitcoin_consensus::mine_regtest_paying(prev, genesis + h, h, true_spk(), vec![])
    };
    for h in 1..=3 {
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&block_at(h)))]);
        assert!(r.is_null(), "height {h}: {r}");
    }
    let info = rpc_ok0(&ctx, "getmininginfo");
    let best = rpc_ok0(&ctx, "getbestblockhash");
    assert_eq!(info["blocks"], 3, "{info}");
    assert_eq!(info["bestblockhash"], best, "{info}");
    let tip = rpc_ok(&ctx, "getblockheader", vec![best]);
    assert_eq!(info["bits"], tip["bits"], "{info}");

    let next = &info["next"];
    assert_eq!(next["height"], 4, "{info}");
    assert_ne!(next["bits"], info["bits"], "block 4 retargets: {info}");
    let mut b = block_at(4);
    let bits = u32::from_str_radix(next["bits"].as_str().unwrap(), 16).unwrap();
    b.header.bits = bitcoin::CompactTarget::from_consensus(bits);
    rbitcoin_consensus::grind_regtest_pow(&mut b.header);
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b))]);
    assert!(r.is_null(), "the node accepts next.bits: {r}");
    let mined = dispatch(
        &ctx,
        "getblockheader",
        vec![json!(b.block_hash().to_string())],
    )
    .unwrap();
    assert_eq!(next["target"], mined["target"], "{info}");
    assert_eq!(next["difficulty"], mined["difficulty"], "{info}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Period 4 with two competing block 3s. `A3` and `B3` have different times,
/// so block 4's work differs between the branches. `A3` is the tip.
fn period4_fork() -> (
    RpcContext,
    TempDir,
    Arc<rbitcoin_net::ChainHub>,
    BlockHash,
    Block,
) {
    let mut params = rbitcoin_consensus::ChainParams::regtest();
    params.btc.no_pow_retargeting = false;
    params.btc.allow_min_difficulty_blocks = false;
    params.btc.pow_target_timespan = 4 * params.btc.pow_target_spacing;
    let (ctx, dir, hub) = ctx_regtest_hub_on(params, 300_000_000);
    let genesis = hub.tip_header().unwrap().time;
    for h in 1..=3 {
        let prev = hub.tip_hash().unwrap();
        let b = rbitcoin_consensus::mine_regtest_paying(prev, genesis + h, h, true_spk(), vec![]);
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b))]);
        assert!(r.is_null(), "height {h}: {r}");
    }
    let a3 = hub.tip_hash().unwrap();
    let prev = hub.tip_header().unwrap().prev_blockhash;
    let b3 = rbitcoin_consensus::mine_regtest_paying(prev, genesis + 86_400, 3, true_spk(), vec![]);
    (ctx, dir, hub, a3, b3)
}

/// A child of `info.bestblockhash` at `info.next.bits` is accepted.
fn assert_next_bits_extend_best(ctx: &RpcContext, info: &Value) {
    let best = BlockHash::from_str(info["bestblockhash"].as_str().unwrap()).unwrap();
    let header = rpc_ok(ctx, "getblockheader", vec![json!(best.to_string())]);
    let time = header["time"].as_u64().unwrap() as u32 + 1;
    let mut b4 = rbitcoin_consensus::mine_regtest_paying(best, time, 4, true_spk(), vec![]);
    let bits = u32::from_str_radix(info["next"]["bits"].as_str().unwrap(), 16).unwrap();
    b4.header.bits = bitcoin::CompactTarget::from_consensus(bits);
    rbitcoin_consensus::grind_regtest_pow(&mut b4.header);
    let r = rpc_ok(ctx, "submitblock", vec![json!(block_hex(&b4))]);
    assert!(
        r.is_null(),
        "a child of bestblockhash meets next.bits: {r} {info}"
    );
}

/// Reorgs during `getmininginfo` sampling (either onto a sibling branch or away
/// and back) restart the sample so `bestblockhash` and `next.bits` stay consistent.
#[test]
fn getmininginfo_reorg_mid_sample_and_away_and_back() {
    for away_and_back in [false, true] {
        let (ctx, _dir, _hub, a3, b3) = period4_fork();
        let b3_hash = b3.block_hash().to_string();
        let b3_hex = block_hex(&b3);
        let mut step = 0;
        during_next_chain_view(move |ctx: &RpcContext, point| match (step, point) {
            (0, ChainViewHookPoint::BeforeRead) => {
                step = 1;
                rpc_ok(ctx, "invalidateblock", vec![json!(a3.to_string())]);
                let r = rpc_ok(ctx, "submitblock", vec![json!(b3_hex.clone())]);
                assert!(r.is_null(), "{r}");
            }
            (1, ChainViewHookPoint::BeforeRecheck) if away_and_back => {
                step = 2;
                rpc_ok(ctx, "reconsiderblock", vec![json!(a3.to_string())]);
                rpc_ok(ctx, "invalidateblock", vec![json!(b3_hash.clone())]);
            }
            _ => {}
        });
        let info = rpc_ok0(&ctx, "getmininginfo");
        let expected = if away_and_back {
            a3.to_string()
        } else {
            b3.block_hash().to_string()
        };
        assert_eq!(info["bestblockhash"], expected, "{info}");
        assert_next_bits_extend_best(&ctx, &info);
    }
}

/// Connect above tip keeps the first sample; disconnect below restarts onto
/// the new tip; repeated disconnects give up after 8 samples.
#[test]
fn getmininginfo_tip_changes_during_sample() {
    let (ctx, _dir, _hub) = ctx_regtest_hub();
    let hashes = rpc_ok(&ctx, "generate", vec![json!(10)]);

    // Connect above the sampled tip keeps the first sample.
    let samples = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&samples);
    during_next_chain_view(move |ctx: &RpcContext, point| {
        if point == ChainViewHookPoint::BeforeRead {
            assert!(seen.fetch_add(1, Ordering::Relaxed) < 16, "sampled forever");
            gen_one(ctx);
        }
    });
    let info = rpc_ok0(&ctx, "getmininginfo");
    assert_eq!(samples.load(Ordering::Relaxed), 1, "{info}");
    assert_eq!(info["blocks"], 10, "{info}");
    assert_eq!(info["bestblockhash"], hashes[9], "{info}");

    // Disconnect below the sampled height restarts onto the new tip.
    let block10 = hashes[9].clone();
    let mut done = false;
    during_next_chain_view(move |ctx: &RpcContext, point| {
        if !done && point == ChainViewHookPoint::BeforeRead {
            done = true;
            rpc_ok(ctx, "invalidateblock", vec![block10.clone()]);
        }
    });
    let info = rpc_ok0(&ctx, "getmininginfo");
    assert_eq!(info["blocks"], 9, "{info}");
    assert_eq!(info["bestblockhash"], hashes_at(&ctx, 9), "{info}");

    // Repeated disconnects exhaust the 8-sample retry cap.
    let samples = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&samples);
    during_next_chain_view(move |ctx: &RpcContext, point| {
        if point == ChainViewHookPoint::BeforeRead {
            assert!(seen.fetch_add(1, Ordering::Relaxed) < 16, "sampled forever");
            let tip = rpc_ok0(ctx, "getbestblockhash");
            rpc_ok(ctx, "invalidateblock", vec![tip]);
        }
    });
    let err = rpc_err(&ctx, "getmininginfo", vec![]);
    assert_eq!(err["code"], ERR_MISC, "{err}");
    assert_eq!(samples.load(Ordering::Relaxed), 8, "{err}");
}

fn hashes_at(ctx: &RpcContext, height: u32) -> Value {
    rpc_ok(ctx, "getblockhash", vec![json!(height)])
}

/// Core `BlockAssembler::m_last_block_weight` / `m_last_block_num_txs`: the
/// reserved 8000 plus the selected transactions of the last block a template
/// or `generate` assembled.
#[test]
fn getmininginfo_reports_the_last_assembled_block() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
    send_raw_ok(&ctx, &hex);
    let weight = 8_000 + spend.weight().to_wu();

    rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    let mp = &ctx.mempool;
    let _ = mp.sample_reset_perf();
    let info = rpc_ok0(&ctx, "getmininginfo");
    assert_eq!(info["pooledtx"], 1);
    assert_eq!(mp.sample_reset_perf().list_live_meta, 0);
    assert_eq!(info["currentblockweight"], weight, "{info}");
    assert_eq!(info["currentblocktx"], 1, "{info}");

    rpc_ok(&ctx, "generate", vec![json!(2)]);
    let info = rpc_ok0(&ctx, "getmininginfo");
    assert_eq!(
        info["currentblockweight"], 8_000,
        "the second block is empty: {info}"
    );
    assert_eq!(info["currentblocktx"], 0, "{info}");

    let (hex, spend) = spend_outpoint(&spend, 0, 1_000);
    send_raw_ok(&ctx, &hex);
    gen_one(&ctx);
    let info = rpc_ok0(&ctx, "getmininginfo");
    assert_eq!(
        info["currentblockweight"],
        8_000 + spend.weight().to_wu(),
        "{info}"
    );
    assert_eq!(info["currentblocktx"], 1, "{info}");

    let (hex, _) = spend_outpoint(&spend, 0, 1_000);
    let (addr, _) = p2wpkh_regtest();
    rpc_ok(&ctx, "generateblock", vec![json!(addr), json!([hex])]);
    let info = rpc_ok0(&ctx, "getmininginfo");
    assert_eq!(
        info["currentblockweight"], 8_000,
        "Core assembles generateblock empty: {info}"
    );
    assert_eq!(info["currentblocktx"], 0, "{info}");
}

/// Each block of `generate` records its own assembly (a failed `generateblock`
/// leaves it intact), and `generate` on the request task stays listed in
/// `active` until it returns.
#[cfg(debug_assertions)]
#[test]
fn generate_per_block_assembly_and_active_command() {
    // 1. Per-block assembly survives later block failure and invalid generateblock args.
    {
        let (ctx, _dir, hub) = mature_ctx();
        let (hex, spend) =
            mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
        send_raw_ok(&ctx, &hex);
        let weight = 8_000 + spend.weight().to_wu();
        hub.generate_fail_before.store(1, Ordering::Relaxed);
        rpc_err(&ctx, "generate", vec![json!(2)]);
        hub.generate_fail_before.store(0, Ordering::Relaxed);
        let info = rpc_ok0(&ctx, "getmininginfo");
        assert_eq!(info["currentblockweight"], weight, "{info}");
        assert_eq!(info["currentblocktx"], 1, "{info}");

        let (addr, _) = p2wpkh_regtest();
        for bad_params in [
            vec![json!(addr.clone()), json!([]), json!("yes")],
            vec![json!(addr), json!("nope")],
        ] {
            dispatch(&ctx, "generateblock", bad_params).unwrap_err();
            let info = rpc_ok0(&ctx, "getmininginfo");
            assert_eq!(info["currentblockweight"], weight, "{info}");
            assert_eq!(info["currentblocktx"], 1, "{info}");
        }
    }

    // 2. Request-task `generate` is listed as an active command until it finishes.
    {
        let (ctx, _dir, hub) = mature_ctx();
        let (hex, _) = mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
        send_raw_ok(&ctx, &hex);
        hub.pause_before_generate_commit
            .store(true, Ordering::Release);
        let ctx = Arc::new(ctx);
        let ctx_job = Arc::clone(&ctx);
        request_task_runtime().block_on(async move {
            let job = tokio::spawn(async move {
                dispatch_tip_connect(&ctx_job, "generate", RpcParams::positional(vec![json!(1)]))
                    .await
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while !hub.generate_commit_parked.load(Ordering::Acquire) {
                assert!(Instant::now() < deadline, "generate never parked");
                tokio::task::yield_now().await;
            }
            let names: Vec<String> = ctx
                .active
                .lock()
                .unwrap()
                .snapshot()
                .into_iter()
                .map(|(name, _)| name)
                .collect();
            assert!(
                names.iter().any(|n| n == "generate"),
                "active commands: {names:?}"
            );
            hub.pause_before_generate_commit
                .store(false, Ordering::Release);
            job.await.expect("join").expect("generate");
        });
    }
}

/// Two HTTP `generate` calls must not both copy the same pool transaction.
/// The first parks after accept and before `commit_generated_txids`, still
/// holding `generate_lock`. The second waits there, then mines what remains.
#[cfg(debug_assertions)]
#[test]
fn overlapping_generate_mines_the_pool_tx_once() {
    let (ctx, _dir, hub) = mature_ctx();
    let (hex, spend) = mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
    let txid = spend.compute_txid();
    send_raw_ok(&ctx, &hex);
    hub.pause_before_generate_commit
        .store(true, Ordering::Release);
    let ctx = Arc::new(ctx);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (first, second) = rt.block_on(async {
        let ctx_a = Arc::clone(&ctx);
        let first = tokio::spawn(async move {
            rbitcoin_rpc::methods::dispatch_tip_connect(
                &ctx_a,
                "generate",
                rbitcoin_rpc::methods::RpcParams::positional(vec![json!(1)]),
            )
            .await
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !hub.generate_commit_parked.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "first generate never parked"
            );
            tokio::task::yield_now().await;
        }
        let ctx_b = Arc::clone(&ctx);
        let second = tokio::spawn(async move {
            rbitcoin_rpc::methods::dispatch_tip_connect(
                &ctx_b,
                "generate",
                rbitcoin_rpc::methods::RpcParams::positional(vec![json!(1)]),
            )
            .await
        });
        // Let the second call reach the lock. A select outside the lock
        // would copy the transaction during this wait; the parked call has
        // not removed it yet.
        let started = std::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_millis(200) {
            tokio::task::yield_now().await;
        }
        hub.pause_before_generate_commit
            .store(false, Ordering::Release);
        let first = first.await.expect("join first").expect("first generate");
        let second = second.await.expect("join second").expect("second generate");
        (first, second)
    });
    let hashes = [first[0].as_str().unwrap(), second[0].as_str().unwrap()];
    assert_ne!(hashes[0], hashes[1], "both calls returned {hashes:?}");
    let mut with_tx = 0;
    for hash in hashes {
        let block = rpc_ok(&ctx, "getblock", vec![json!(hash), json!(1)]);
        let ntx = block["nTx"].as_u64().unwrap();
        assert!(ntx == 1 || ntx == 2, "{block}");
        if block["tx"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id.as_str() == Some(txid.to_string().as_str()))
        {
            with_tx += 1;
        }
    }
    assert_eq!(with_tx, 1, "pool tx in {with_tx} blocks");
    assert!(!ctx.mempool.contains(&txid));
}

/// `sendrawtransaction` and `submitpackage` mark `unbroadcast` inside the
/// commit write lock, so announce subscribers see it immediately, an aborted
/// request before scripts still commits with the mark, and `GETDATA`
/// (`take_servable_tx_or_busy`) clears it.
#[cfg(debug_assertions)]
#[test]
fn unbroadcast_note_survives_request_drop_and_respects_getdata() {
    for is_package in [false, true] {
        let (ctx, _dir, _hub) = mature_ctx();
        let (hex, tx) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, op_true_script());
        let txid = tx.compute_txid();
        let ctx = Arc::new(ctx);
        let mp = Arc::clone(&ctx.mempool);
        let mut ann = mp.subscribe_announces();
        let (ran_tx, ran_rx) = std::sync::mpsc::channel();
        let (rel_tx, rel_rx) = std::sync::mpsc::channel();
        mp.set_before_scripts(txid, move || {
            let _ = ran_tx.send(());
            let _ = rel_rx.recv();
        });
        let params = if is_package {
            RpcParams::positional(vec![json!([hex])])
        } else {
            RpcParams::positional(vec![json!(hex)])
        };
        let label = if is_package {
            "submitpackage"
        } else {
            "sendraw"
        };
        request_task_runtime().block_on(async move {
            let ctx_job = Arc::clone(&ctx);
            let job = tokio::spawn(async move {
                if is_package {
                    submitpackage_async(&ctx_job, &params).await
                } else {
                    sendrawtransaction_async(&ctx_job, &params).await
                }
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while ran_rx.try_recv().is_err() {
                assert!(Instant::now() < deadline, "{label} never reached scripts");
                tokio::task::yield_now().await;
            }
            job.abort();
            let _ = job.await;
            let _ = rel_tx.send(());
            let deadline = Instant::now() + Duration::from_secs(5);
            while mp.unbroadcast_count() == 0 {
                assert!(
                    Instant::now() < deadline,
                    "dropped {label} skipped the unbroadcast mark"
                );
                tokio::task::yield_now().await;
            }
            let got = tokio::time::timeout(Duration::from_secs(5), ann.recv())
                .await
                .expect("announce timeout")
                .expect("announce");
            assert_eq!(got.txid, txid);
            assert!(
                mp.is_unbroadcast(&txid),
                "{label}: unbroadcast not visible at announce"
            );
            let _ = mp.take_servable_tx_or_busy(&tx.compute_wtxid());
            assert!(!mp.is_unbroadcast(&txid));
        });
    }
}

/// Runs `method` until `hook_txid` is about to run scripts (after `uncommitted`
/// is staged but not yet committed). Sends `send_hex` over `sendrawtransaction`
/// in that window, verifying the uncommitted parent is never exposed.
fn sendraw_while_staging(
    ctx: &Arc<RpcContext>,
    method: &'static str,
    params: Vec<Value>,
    hook_txid: Txid,
    uncommitted: Txid,
    send_hex: String,
) -> Result<Value, Value> {
    let mp = Arc::clone(&ctx.mempool);
    // As on a runner with one API script lane permit (macOS CI): the parked
    // call takes that one. One more lets the broadcast run in the staging
    // window instead of waiting on the lane, as these journeys need.
    let lane = mp.api_script_lane();
    let spare = lane.available_permits().saturating_sub(1) as u32;
    let _held = (spare > 0).then(|| lane.clone().try_acquire_many_owned(spare).unwrap());
    lane.add_permits(1);
    let (ran_tx, ran_rx) = std::sync::mpsc::channel();
    let (rel_tx, rel_rx) = std::sync::mpsc::channel();
    mp.set_before_scripts(hook_txid, move || {
        let _ = ran_tx.send(());
        tokio::task::block_in_place(|| {
            let _ = rel_rx.recv();
        });
    });
    let ctx = Arc::clone(ctx);
    request_task_runtime().block_on(async move {
        let ctx_op = Arc::clone(&ctx);
        let op = tokio::spawn(async move {
            dispatch_tip_connect(&ctx_op, method, RpcParams::positional(params)).await
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while ran_rx.try_recv().is_err() {
            assert!(
                Instant::now() < deadline,
                "{method} did not reach staging hook"
            );
            tokio::task::yield_now().await;
        }
        assert!(
            !mp.contains(&uncommitted),
            "{method} exposed uncommitted {uncommitted}"
        );
        let sent =
            sendrawtransaction_async(&ctx, &RpcParams::positional(vec![json!(send_hex)])).await;
        let _ = rel_tx.send(());
        let _ = op.await.expect("join the staged call");
        sent
    })
}

/// `OP_1 OP_EQUAL`: an output a spender of `2` fails only in its scripts.
fn one_equal_script() -> ScriptBuf {
    ScriptBuf::from_bytes(vec![0x51, 0x87])
}

/// A spend of `parent`'s P2WSH [`one_equal_script`] output that fails its
/// scripts, so only a parent already in the pool lets it get that far.
fn script_failing_child(parent: &Transaction, fee_sat: u64) -> (String, Transaction) {
    let mut bad = child_of(parent, fee_sat);
    bad.input[0].witness =
        bitcoin::Witness::from_slice(&[vec![0x02], one_equal_script().into_bytes()]);
    (
        rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&bad)),
        bad,
    )
}

/// A 0-fee spend of the height-1 coinbase to a P2WSH [`one_equal_script`].
fn zero_fee_parent(ctx: &RpcContext) -> (String, Transaction) {
    let spk = ScriptBuf::new_p2wsh(&bitcoin::WScriptHash::hash(one_equal_script().as_bytes()));
    mature_coinbase_spend(ctx, 50_0000_0000, spk)
}

/// `sendrawtransaction` racing with a package or 1p1c pair never sees an
/// uncommitted parent: (1) a failed package's 0-fee parent is rejected with
/// `min relay fee not met`, (2) a local spender sees missing inputs (-25), and
/// (3) a failed 1p1c pair's parent is rejected.
#[test]
fn sendraw_during_tentative_commit_waits_for_package_or_pair() {
    // 1. Member of a failed submitpackage sees the pool with no uncommitted parent.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let (parent_hex, parent) = zero_fee_parent(&ctx);
        let (bad_hex, bad) = script_failing_child(&parent, 50_000);
        let ctx = Arc::new(ctx);
        let sent = sendraw_while_staging(
            &ctx,
            "submitpackage",
            vec![json!([parent_hex.clone(), bad_hex])],
            bad.compute_txid(),
            parent.compute_txid(),
            parent_hex,
        );
        let err = sent.expect_err("the package never committed the parent");
        assert_eq!(err["message"], "min relay fee not met", "{err}");
        assert!(!ctx.mempool.contains(&parent.compute_txid()));
    }

    // 2. Spender of a staged parent sees missing inputs (-25).
    {
        let (ctx, _dir, _hub) = mature_ctx();
        let (parent_hex, parent) = zero_fee_parent(&ctx);
        let (bad_hex, bad) = script_failing_child(&parent, 50_000);
        let mut spender = child_of(&parent, 50_000);
        spender.input[0].witness =
            bitcoin::Witness::from_slice(&[vec![0x01], one_equal_script().into_bytes()]);
        let ctx = Arc::new(ctx);
        let sent = sendraw_while_staging(
            &ctx,
            "submitpackage",
            vec![json!([parent_hex, bad_hex])],
            bad.compute_txid(),
            parent.compute_txid(),
            serialize_hex(&spender),
        );
        let err = sent.expect_err("the failed package never committed the parent");
        assert_eq!(err["code"], json!(-25), "{err}");
        assert_eq!(err["message"], "bad-txns-inputs-missingorspent", "{err}");
        assert!(!ctx.mempool.contains(&spender.compute_txid()));
        assert!(!ctx.mempool.contains(&parent.compute_txid()));
    }

    // 3. Parent of a failed peer 1p1c pair is never visible while the child stages.
    {
        let (ctx, _dir, _hub) = mature_ctx();
        ctx.mempool.set_relay_enabled(true);
        let (parent_hex, parent) = zero_fee_parent(&ctx);
        let mut bad = child_of(&parent, 50_000);
        bad.input[0].witness =
            bitcoin::Witness::from_slice(&[vec![0x02], one_equal_script().into_bytes()]);
        let ctx = Arc::new(ctx);
        let ctx_send = Arc::clone(&ctx);
        let mp = Arc::clone(&ctx.mempool);
        let pid = parent.compute_txid();
        let bad_id = bad.compute_txid();
        let (ran_tx, ran_rx) = std::sync::mpsc::channel();
        let (rel_tx, rel_rx) = std::sync::mpsc::channel();
        mp.set_before_scripts(bad_id, move || {
            let _ = ran_tx.send(());
            tokio::task::block_in_place(|| {
                let _ = rel_rx.recv();
            });
        });
        let sent = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                let _ = mp
                    .accept_tx_from_async(bad, rbitcoin_net::TxOrigin::Relay(Some(7)))
                    .await
                    .expect_err("bad child orphans");
                let mp_op = Arc::clone(&mp);
                let parent_op = parent.clone();
                let op = tokio::spawn(async move {
                    mp_op
                        .accept_tx_from_async(parent_op, rbitcoin_net::TxOrigin::Relay(Some(7)))
                        .await
                });
                let deadline = Instant::now() + Duration::from_secs(10);
                while ran_rx.try_recv().is_err() {
                    assert!(
                        Instant::now() < deadline,
                        "peer 1p1c did not reach child scripts"
                    );
                    tokio::task::yield_now().await;
                }
                assert!(!mp.contains(&pid), "1p1c exposed uncommitted parent");
                let sent = sendrawtransaction_async(
                    &ctx_send,
                    &RpcParams::positional(vec![json!(parent_hex)]),
                )
                .await;
                let _ = rel_tx.send(());
                let _ = op.await.expect("join the 1p1c call");
                sent
            });
        let err = sent.expect_err("the pair never committed the parent");
        assert_eq!(err["message"], "min relay fee not met", "{err}");
        assert!(!ctx.mempool.contains(&pid));
    }
}

/// With atomic package commits, a block that connects while the child stages
/// moves the commit tip for both members: both stamp the height their single
/// commit write lock saw.
#[test]
fn entry_height_is_the_commit_tip_across_a_block() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (addr, _) = p2wpkh_regtest();
    let (parent_hex, parent) =
        mature_coinbase_spend_hex(&ctx, generated_coinbase_value(&ctx, 1) - 1_000);
    let child = child_of(&parent, 2_000);
    let child_hex = rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(&child));
    let pid = json!(hash_hex_display(&parent.compute_txid().to_byte_array()));
    let cid = json!(hash_hex_display(&child.compute_txid().to_byte_array()));
    let admitted_at = rpc_ok0(&ctx, "getblockcount");
    let ctx = Arc::new(ctx);
    let mp = Arc::clone(&ctx.mempool);
    let (ran_tx, ran_rx) = std::sync::mpsc::channel();
    let (rel_tx, rel_rx) = std::sync::mpsc::channel();
    mp.set_before_scripts(child.compute_txid(), move || {
        let _ = ran_tx.send(());
        let _ = rel_rx.recv();
    });
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            let ctx_op = Arc::clone(&ctx);
            let op = tokio::spawn(async move {
                let params = vec![json!([parent_hex, child_hex])];
                dispatch_tip_connect(&ctx_op, "submitpackage", RpcParams::positional(params)).await
            });
            let deadline = Instant::now() + Duration::from_secs(10);
            while ran_rx.try_recv().is_err() {
                assert!(
                    Instant::now() < deadline,
                    "submitpackage did not reach child scripts"
                );
                tokio::task::yield_now().await;
            }
            assert!(
                !mp.contains(&parent.compute_txid()),
                "uncommitted parent exposed"
            );
            let empty = RpcParams::positional(vec![json!(addr), json!([])]);
            dispatch_tip_connect(&ctx, "generateblock", empty)
                .await
                .unwrap();
            let now = rpc_ok0(&ctx, "getblockcount");
            assert_eq!(now, admitted_at.as_u64().unwrap() + 1);
            let _ = rel_tx.send(());
            op.await
                .expect("join submitpackage")
                .expect("the package is accepted");
            for id in [pid, cid] {
                let entry = rpc_ok(&ctx, "getmempoolentry", vec![id]);
                assert_eq!(entry["height"], now, "both members stamp the commit tip");
            }
        });
}

/// A multi-tx `testmempoolaccept` keeps a `prioritisetransaction` delta
/// set before the dry run.
#[test]
fn testmempoolaccept_package_keeps_a_fee_delta() {
    let (ctx, _dir, _hub) = mature_ctx();
    let spk = || op_true_script();
    let (parent_hex, parent) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, spk());
    let child = child_of(&parent, 1_000);
    let child_id = child.compute_txid().to_string();
    dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!(child_id), json!(0), json!(1_234)],
    )
    .unwrap();
    let rows = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([parent_hex, serialize_hex(&child)])],
    )
    .unwrap();
    assert_eq!(rows[1]["allowed"], true, "{rows}");
    let child_vsize = rbitcoin_consensus::policy::vbytes_ceil(child.weight().to_wu());
    let expected_rate = ((2_234u64 * 1000) / child_vsize) as i64;
    assert_eq!(rows[1]["fees"]["base"], sat_btc_json(1_000), "{rows}");
    assert_eq!(
        rows[1]["fees"]["effective-feerate"],
        sat_btc_json(expected_rate),
        "{rows}"
    );
    dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!(child_id), json!(0), json!(i64::MAX - 1_234)],
    )
    .unwrap();
    let max_rows = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([parent_hex, serialize_hex(&child)])],
    )
    .unwrap();
    assert_eq!(
        max_rows[1]["fees"]["effective-feerate"],
        sat_btc_json(i64::MAX),
        "{max_rows}"
    );
    dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!(child_id), json!(0), json!(-(i64::MAX - 1_234))],
    )
    .unwrap();
    let all = rpc_ok0(&ctx, "getprioritisedtransactions");
    assert_eq!(all[&child_id]["fee_delta"], json!(1_234), "{all}");
    assert_eq!(all[&child_id]["in_mempool"], json!(false), "{all}");
    assert!(!ctx.mempool.contains(&child.compute_txid()));
}

/// HTTP `generatetoaddress`, `generatetodescriptor`, `generateblock`, and a
/// two-tx `testmempoolaccept` are the request-task methods. The package rows
/// are removed after the reply.
#[test]
fn http_request_task_methods_mine_and_accept_a_package() {
    let (ctx, _dir, _hub) = mature_ctx();
    let (addr, _) = p2wpkh_regtest();
    let spk = op_true_script();
    let (parent_hex, parent) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, spk);
    let child_hex = rbitcoin_primitives::hex_encode(bitcoin::consensus::encode::serialize(
        &child_of(&parent, 1_000),
    ));
    let ctx = Arc::new(ctx);
    let state = || rbitcoin_rpc::server::AppState {
        ctx: Arc::clone(&ctx),
        auth: rbitcoin_rpc::RpcAuth::new("test-token"),
        cookie: None,
        work_queue: Arc::new(tokio::sync::Semaphore::new(4)),
        scan_gate: Arc::new(tokio::sync::Semaphore::new(1)),
        received_tip_waits: Arc::new(tokio::sync::Semaphore::new(
            rbitcoin_rpc::server::RPC_MAX_CONNECTIONS,
        )),
        rest_queue: Arc::new(tokio::sync::Semaphore::new(1)),
        rest_reply_bytes: rbitcoin_rpc::server::ReplyBytes::new(
            rbitcoin_rpc::server::REST_REPLY_BYTES,
        ),
        rest: false,
        require_auth: false,
        #[cfg(debug_assertions)]
        rest_dispatch_hook: None,
    };
    let call = |method: &'static str, params: serde_json::Value| {
        let state = state();
        async move {
            let body = json!({
                "jsonrpc": "1.0",
                "id": 1,
                "method": method,
                "params": params,
            });
            let response = rbitcoin_rpc::server::rpc_post(
                axum::extract::State(state),
                axum::extract::Request::new(axum::body::Body::from(body.to_string())),
            )
            .await;
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
                .await
                .expect("body");
            let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or(json!({
                "raw": String::from_utf8_lossy(&bytes),
            }));
            assert_eq!(status, axum::http::StatusCode::OK, "{method} {parsed}");
            assert!(parsed.get("error").is_none_or(|e| e.is_null()), "{parsed}");
            parsed["result"].clone()
        }
    };
    let starved_ctx = Arc::clone(&ctx);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            let rows = call("testmempoolaccept", json!([[parent_hex, child_hex]])).await;
            assert_eq!(rows.as_array().map(|a| a.len()), Some(2), "{rows}");
            assert_eq!(rows[0]["allowed"], json!(true), "{rows}");
            assert_eq!(rows[1]["allowed"], json!(true), "{rows}");
            let mined = call("generatetoaddress", json!([1, addr])).await;
            assert_eq!(mined.as_array().map(|a| a.len()), Some(1), "{mined}");
            let desc = call("generatetodescriptor", json!([1, "raw(51)"])).await;
            assert_eq!(desc.as_array().map(|a| a.len()), Some(1), "{desc}");
            let block = call("generateblock", json!([addr, [], false])).await;
            assert!(
                block["hex"].as_str().is_some_and(|h| h.len() > 20),
                "{block}"
            );
            // A template is not a request-task method. HTTP still runs it on
            // the async executor so the build can sample the tip before the
            // store permit.
            let tmpl = call("getblocktemplate", json!([{"rules": ["segwit"]}])).await;
            assert!(tmpl.get("height").is_some(), "{tmpl}");
            assert!(tmpl.get("bits").is_some(), "{tmpl}");
            let raw = |body: serde_json::Value| {
                let state = state();
                async move {
                    let response = rbitcoin_rpc::server::rpc_post(
                        axum::extract::State(state),
                        axum::extract::Request::new(axum::body::Body::from(body.to_string())),
                    )
                    .await;
                    let status = response.status();
                    let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
                        .await
                        .expect("body");
                    (status, bytes)
                }
            };
            let (status, bytes) = raw(json!({
                "jsonrpc": "2.0",
                "method": "generatetoaddress",
                "params": [0, addr],
            }))
            .await;
            assert_eq!(status, axum::http::StatusCode::NO_CONTENT, "{bytes:?}");
            let (status, bytes) = raw(json!({
                "jsonrpc": "1.0",
                "id": 1,
                "method": "generateblock",
                "params": "nope",
            }))
            .await;
            let text = String::from_utf8_lossy(&bytes);
            assert!(
                text.contains("Params must be an array or object"),
                "{status} {text}"
            );
            let (status, bytes) = raw(json!({
                "jsonrpc": 2,
                "id": 1,
                "method": "generate",
                "params": [1],
            }))
            .await;
            assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{bytes:?}");
            let (status, bytes) = raw(json!([
                {"jsonrpc":"1.0","id":1,"method":"generatetoaddress","params":[1, addr]},
                {"jsonrpc":2,"id":2,"method":"generate","params":[1]},
                {"jsonrpc":"1.0","id":3,"method":"getblockcount","params":[]},
            ]))
            .await;
            assert_eq!(status, axum::http::StatusCode::OK, "{bytes:?}");
            let batch: serde_json::Value = serde_json::from_slice(&bytes).expect("batch");
            assert!(batch[1]["error"].is_object(), "{batch}");
            assert!(batch[0]["result"].is_array(), "{batch}");
            assert!(batch[2]["result"].is_number(), "{batch}");
            let (status, bytes) = raw(json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "generatetoaddress",
                "params": [0, addr],
            }))
            .await;
            assert_eq!(status, axum::http::StatusCode::OK, "{bytes:?}");
            let v2: serde_json::Value = serde_json::from_slice(&bytes).expect("v2");
            assert_eq!(v2["result"], json!([]), "{v2}");
            let (status, bytes) = raw(json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "generatetoaddress",
                "params": [1, "not-an-address"],
            }))
            .await;
            assert_eq!(status, axum::http::StatusCode::OK, "{bytes:?}");
            let v2_err: serde_json::Value = serde_json::from_slice(&bytes).expect("v2 err");
            assert!(v2_err["error"].is_object(), "{v2_err}");
            let (status, bytes) = raw(json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "generate",
                "params": "nope",
            }))
            .await;
            let v2_params = String::from_utf8_lossy(&bytes);
            assert_eq!(status, axum::http::StatusCode::OK, "{v2_params}");
            assert!(
                v2_params.contains("Params must be an array or object"),
                "{v2_params}"
            );
            let (status, bytes) = raw(json!([
                {"jsonrpc":"2.0","method":"generatetoaddress","params":[0, addr]},
            ]))
            .await;
            assert_eq!(status, axum::http::StatusCode::NO_CONTENT, "{bytes:?}");
            let starved = rbitcoin_rpc::server::AppState {
                ctx: starved_ctx,
                auth: rbitcoin_rpc::RpcAuth::new("test-token"),
                cookie: None,
                work_queue: Arc::new(tokio::sync::Semaphore::new(0)),
                scan_gate: Arc::new(tokio::sync::Semaphore::new(1)),
                received_tip_waits: Arc::new(tokio::sync::Semaphore::new(
                    rbitcoin_rpc::server::RPC_MAX_CONNECTIONS,
                )),
                rest_queue: Arc::new(tokio::sync::Semaphore::new(1)),
                rest_reply_bytes: rbitcoin_rpc::server::ReplyBytes::new(
                    rbitcoin_rpc::server::REST_REPLY_BYTES,
                ),
                rest: false,
                require_auth: false,
                #[cfg(debug_assertions)]
                rest_dispatch_hook: None,
            };
            let response = rbitcoin_rpc::server::rpc_post(
                axum::extract::State(starved),
                axum::extract::Request::new(axum::body::Body::from(
                    json!({
                        "jsonrpc": "1.0",
                        "id": 1,
                        "method": "generate",
                        "params": [0],
                    })
                    .to_string(),
                )),
            )
            .await;
            assert_eq!(
                response.status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            );
        });
    assert!(
        !ctx.mempool.contains(&parent.compute_txid()),
        "testmempoolaccept must remove the package"
    );
    assert_eq!(
        ctx.mempool.lock_read().removed_rows().rows,
        vec![],
        "the dry run's undo writes no removal row"
    );
}

type HbOut = (
    rbitcoin_net::send_queue::PeerOutTx,
    rbitcoin_net::send_queue::PeerOutRx,
);

/// Two peers that sent `sendcmpct(1)`: the first has the tip, the second
/// has no header at all.
fn hb_submit_peers(ctx: &mut RpcContext, tip: BlockHash) -> (HbOut, HbOut) {
    use bitcoin::p2p::message_network::VersionMessage;
    use bitcoin::p2p::{Address, ServiceFlags};

    let peers = rbitcoin_net::PeerHub::new();
    let peer = |port: u16| {
        let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let ver = VersionMessage {
            version: 70016,
            services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
            timestamp: 0,
            receiver: Address::new(&addr, ServiceFlags::NONE),
            sender: Address::new(&addr, ServiceFlags::NONE),
            nonce: u64::from(port),
            user_agent: "/rbitcoin:test/".into(),
            start_height: 0,
            relay: true,
        };
        let p = peers.register(
            addr,
            addr,
            &ver,
            false,
            rbitcoin_net::peers::PeerConnType::OutboundFullRelay,
        );
        p.set_hb_from(true);
        p
    };
    let asked = peer(18461);
    asked.note_best_known(tip);
    let behind = peer(18462);
    let out = (asked.open_out(), behind.open_out());
    ctx.peers = peers;
    out
}

fn hb_cmpct_of(rx: &mut rbitcoin_net::send_queue::PeerOutRx) -> Vec<BlockHash> {
    use bitcoin::p2p::message::NetworkMessage;
    let mut out = Vec::new();
    while let Ok(item) = rx.try_recv() {
        if let NetworkMessage::CmpctBlock(cb) = item.expect_msg() {
            out.push(cb.compact_block.header.block_hash());
        }
    }
    out
}

/// Core `AcceptBlock` fires `NewPoWValidBlock` for a submitted block before
/// `ConnectBlock` reads its inputs, so a peer that sent `sendcmpct(1)` and
/// has the parent gets `cmpctblock` even when an input is then missing. A
/// peer without the parent gets nothing, and a resubmit is not announced.
/// No body stays staged once the submit is answered.
#[test]
fn submitblock_relays_compact_before_connect() {
    let (mut ctx, _dir, hub) = mature_ctx();
    let parent = hub.tip_hash().unwrap();
    let ((_asked_tx, mut asked_rx), (_behind_tx, mut behind_rx)) =
        hb_submit_peers(&mut ctx, parent);
    let op_true = op_true_script();
    let t0 = hub.tip_header().unwrap().time;
    let height = hub.tip_height().unwrap() + 1;

    let mature = hub.query.reconstruct_block_at_height(Height(1)).unwrap();
    let good = rbitcoin_consensus::mine_regtest_paying(
        parent,
        t0 + 1,
        height,
        op_true.clone(),
        vec![op_true_spend(
            mature.txdata[0].compute_txid(),
            bitcoin::Sequence::MAX,
            1,
        )],
    );
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&good))]);
    assert!(r.is_null(), "{r}");
    assert_eq!(hub.tip_hash(), Some(good.block_hash()));
    assert_eq!(hb_cmpct_of(&mut asked_rx), vec![good.block_hash()]);
    assert!(!hub.cache.has_servable(&good.block_hash()));
    let again = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&good))]);
    assert_eq!(again, "duplicate", "{again}");
    assert!(
        hb_cmpct_of(&mut asked_rx).is_empty(),
        "a resubmit is not announced"
    );

    // A missing input passes the block checks and fails the input reads.
    let bad = rbitcoin_consensus::mine_regtest_paying(
        good.block_hash(),
        t0 + 2,
        height + 1,
        op_true,
        vec![op_true_spend(
            Txid::from_byte_array([7; 32]),
            bitcoin::Sequence::MAX,
            1,
        )],
    );
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&bad))]);
    assert_eq!(r, "bad-txns-inputs-missingorspent", "{r}");
    assert_eq!(
        hub.tip_hash(),
        Some(good.block_hash()),
        "the bad block does not connect"
    );
    assert_eq!(
        hb_cmpct_of(&mut asked_rx),
        vec![bad.block_hash()],
        "announced before the input reads, as Core does"
    );
    assert!(!hub.cache.has_servable(&bad.block_hash()));
    assert!(
        hb_cmpct_of(&mut behind_rx).is_empty(),
        "no parent, no announce"
    );
}

/// Compact-block relay ordering and unchecked-body guard: `cmpctblock` is
/// queued before input reads start, while an unchecked orphan body whose
/// parent connects mid-submit is neither announced nor cached invalid.
#[cfg(debug_assertions)]
#[test]
fn submitblock_compact_relay_ordering_and_unchecked_body_guard() {
    // 1. cmpctblock is already queued when input reads begin.
    {
        let (mut ctx, _dir, hub) = mature_ctx();
        let tip = hub.tip_hash().unwrap();
        let ((_asked_tx, asked_rx), _behind) = hb_submit_peers(&mut ctx, tip);
        let asked = Arc::new(std::sync::Mutex::new(asked_rx));
        let child = rbitcoin_consensus::mine_regtest_paying(
            tip,
            hub.tip_header().unwrap().time + 1,
            hub.tip_height().unwrap() + 1,
            op_true_script(),
            vec![op_true_spend(
                Txid::from_byte_array([7; 32]),
                bitcoin::Sequence::MAX,
                1,
            )],
        );
        let at_reads = Arc::new(std::sync::Mutex::new(None));
        let (seen, rx) = (Arc::clone(&at_reads), Arc::clone(&asked));
        during_next_submit_inputs(move |point| {
            if point == SubmitInputsPoint::BeforeConnect {
                *seen.lock().unwrap() = Some(hb_cmpct_of(&mut rx.lock().unwrap()));
            }
        });
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&child))]);
        assert_eq!(r, "bad-txns-inputs-missingorspent", "{r}");
        assert_eq!(
            at_reads.lock().unwrap().take(),
            Some(vec![child.block_hash()]),
            "queued before the input reads"
        );
    }

    // 2. A body no rule checked (missing parent) is not announced even if its parent connects mid-submit.
    {
        let (mut ctx, _dir, hub) = mature_ctx();
        let op_true = op_true_script();
        let (t0, h0) = (hub.tip_header().unwrap().time, hub.tip_height().unwrap());
        let p1 = rbitcoin_consensus::mine_regtest_paying(
            hub.tip_hash().unwrap(),
            t0 + 1,
            h0 + 1,
            op_true.clone(),
            vec![],
        );
        let p2 = rbitcoin_consensus::mine_regtest_paying(
            p1.block_hash(),
            t0 + 2,
            h0 + 2,
            op_true.clone(),
            vec![],
        );
        let mature = hub.query.reconstruct_block_at_height(Height(1)).unwrap();
        let honest = rbitcoin_consensus::mine_regtest_paying(
            p2.block_hash(),
            t0 + 3,
            h0 + 3,
            op_true,
            vec![op_true_spend(
                mature.txdata[0].compute_txid(),
                bitcoin::Sequence::MAX,
                1,
            )],
        );
        let mut swapped = honest.clone();
        swapped.txdata[1] =
            op_true_spend(Txid::from_byte_array([7; 32]), bitcoin::Sequence::MAX, 1);
        let ((_asked_tx, mut asked_rx), _behind) = hb_submit_peers(&mut ctx, p2.block_hash());
        hub.hold_body(Arc::new(p2.clone()), false);
        let (chain, mut parents) = (Arc::clone(&hub), Some((p1, p2.clone())));
        during_next_submit_inputs(move |point| {
            if point == SubmitInputsPoint::AfterBlockChecks {
                let (p1, p2) = parents.take().unwrap();
                chain.accept_received_block(p1).unwrap();
                if chain.tip_hash() != Some(p2.block_hash()) {
                    chain.accept_received_block(p2).unwrap();
                }
            }
        });
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&swapped))]);
        assert_eq!(
            hub.tip_hash(),
            Some(p2.block_hash()),
            "the parent connected mid-submit"
        );
        assert_eq!(r, "bad-txnmrklroot", "{r}");
        assert!(
            hb_cmpct_of(&mut asked_rx).is_empty(),
            "an unchecked body is not announced"
        );
        assert!(!hub.cache.has_servable(&honest.block_hash()));
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&honest))]);
        assert!(r.is_null(), "{r}");
        assert_eq!(hub.tip_hash(), Some(honest.block_hash()));
    }
}

/// The server drops the request future when the client disconnects. The
/// submit still connects its block and leaves no staged body behind.
#[cfg(debug_assertions)]
#[test]
fn submitblock_connects_after_its_client_disconnects() {
    let (mut ctx, _dir, hub) = mature_ctx();
    let tip = hub.tip_hash().unwrap();
    let ((_asked_tx, mut asked_rx), _behind) = hb_submit_peers(&mut ctx, tip);
    let mature = hub.query.reconstruct_block_at_height(Height(1)).unwrap();
    let block = rbitcoin_consensus::mine_regtest_paying(
        tip,
        hub.tip_header().unwrap().time + 1,
        hub.tip_height().unwrap() + 1,
        op_true_script(),
        vec![op_true_spend(
            mature.txdata[0].compute_txid(),
            bitcoin::Sequence::MAX,
            1,
        )],
    );
    let hash = block.block_hash();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    during_next_submit_inputs(move |point| {
        if point == SubmitInputsPoint::BeforeConnect {
            let _ = entered_tx.send(());
            // Held until the test sends, or drops `go_tx` on a panic.
            let _ = go_rx.recv();
        }
    });
    let ctx = Arc::new(ctx_shared(&ctx));
    request_task_runtime().block_on(async {
        let mut call = Box::pin(dispatch_tip_connect(
            &ctx,
            "submitblock",
            vec![json!(block_hex(&block))].into(),
        ));
        let entered = tokio::task::spawn_blocking(move || {
            entered_rx.recv_timeout(std::time::Duration::from_secs(10))
        });
        tokio::select! {
            r = &mut call => panic!("answered before the input reads: {r:?}"),
            e = entered => e.unwrap().expect("input reads started"),
        }
        assert_eq!(hb_cmpct_of(&mut asked_rx), vec![hash]);
        assert!(hub.cache.has_servable(&hash), "staged for getblocktxn");
        drop(call);
        go_tx.send(()).unwrap();
        let until = |done: &dyn Fn() -> bool, what: &'static str| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !done() {
                assert!(std::time::Instant::now() < deadline, "{what}");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        until(
            &|| hub.tip_hash() == Some(hash),
            "the dropped submit connects",
        );
        until(
            &|| !hub.cache.has_servable(&hash),
            "the dropped submit leaves nothing staged",
        );
    });
}

/// Retryable `--trust-peer` immature coinbase reject releases its staged body
/// without caching invalid, and a competing sibling spend is `inconclusive`
/// rather than a permanent `duplicate-invalid`.
#[test]
fn submitblock_retryable_and_sibling_spend_not_cached_invalid() {
    // 1. --trust-peer immature coinbase spend: retryable, staged body released.
    {
        let (mut ctx, _dir, hub) = mature_ctx();
        ctx.query.set_trust_peer(true);
        let tip = hub.tip_hash().unwrap();
        let ((_asked_tx, mut asked_rx), _behind) = hb_submit_peers(&mut ctx, tip);
        let tip_block = hub
            .query
            .reconstruct_block_at_height(Height(hub.tip_height().unwrap()))
            .unwrap();
        let child = rbitcoin_consensus::mine_regtest_paying(
            tip,
            hub.tip_header().unwrap().time + 1,
            hub.tip_height().unwrap() + 1,
            op_true_script(),
            vec![op_true_spend(
                tip_block.txdata[0].compute_txid(),
                bitcoin::Sequence::MAX,
                1,
            )],
        );
        let hash = child.block_hash();
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&child))]);
        assert_eq!(r, "bad-txns-premature-spend-of-coinbase", "{r}");
        assert!(!hub.is_block_invalid(&hash), "retryable");
        assert_eq!(hb_cmpct_of(&mut asked_rx), vec![hash]);
        assert!(
            !hub.cache.has_servable(&hash),
            "no staged body outlives the answer"
        );
    }

    // 2. Sibling spending the same coin as current tip stays inconclusive, not duplicate-invalid.
    {
        let (ctx, _dir, hub) = mature_ctx();
        let op_true = op_true_script();
        let mature = hub.query.reconstruct_block_at_height(Height(1)).unwrap();
        let spend = op_true_spend(mature.txdata[0].compute_txid(), bitcoin::Sequence::MAX, 1);
        let parent = hub.tip_hash().unwrap();
        let t0 = hub.tip_header().unwrap().time;
        let height = hub.tip_height().unwrap() + 1;
        let b2 = rbitcoin_consensus::mine_regtest_paying(
            parent,
            t0 + 1,
            height,
            op_true.clone(),
            vec![spend.clone()],
        );
        assert!(rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b2))]).is_null());
        let sibling =
            rbitcoin_consensus::mine_regtest_paying(parent, t0 + 2, height, op_true, vec![spend]);
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&sibling))]);
        assert_eq!(r, "inconclusive", "{r}");
        assert!(
            !hub.is_block_invalid(&sibling.block_hash()),
            "a competing spend must stay submittable"
        );
        let again = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&sibling))]);
        assert_ne!(again, "duplicate-invalid", "{again}");

        // A double-spend built on top of tip `b2` is rejected and cached invalid.
        let spent_on_tip = rbitcoin_consensus::mine_regtest_paying(
            b2.block_hash(),
            t0 + 2,
            height + 1,
            ScriptBuf::from_bytes(vec![0x54]),
            vec![tx_v2(
                b2.txdata.last().unwrap().input.clone(),
                vec![tx_out(1, ScriptBuf::from_bytes(vec![0x54]))],
            )],
        );
        assert_eq!(
            rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&spent_on_tip))]),
            "bad-txns-inputs-missingorspent"
        );
        assert!(hub.is_block_invalid(&spent_on_tip.block_hash()));
        assert_eq!(
            rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&spent_on_tip))]),
            "duplicate-invalid"
        );
    }
}

/// A side-branch child may spend an output its held parent created. Core
/// checks those inputs when the branch connects, so the child reorgs.
#[test]
fn submitblock_child_spends_its_side_parent_output() {
    let (ctx, _dir, hub) = mature_ctx();
    let op_true = op_true_script();
    let spend = |txid: Txid, sats: u64| {
        tx_v2(
            vec![tx_in_max(txid, 0)],
            vec![tx_out(sats, op_true.clone())],
        )
    };
    let mature = hub.query.reconstruct_block_at_height(Height(1)).unwrap();
    let x = spend(mature.txdata[0].compute_txid(), 2);
    let y = spend(x.compute_txid(), 1);
    let height = hub.tip_height().unwrap();
    let (_, fork) = hub
        .query
        .header_at_height(Height(height - 1))
        .unwrap()
        .unwrap();
    let t0 = hub.tip_header().unwrap().time;
    let b1 = rbitcoin_consensus::mine_regtest_paying(
        bitcoin::BlockHash::from_byte_array(fork.hash),
        t0 + 1,
        height,
        op_true.clone(),
        vec![x],
    );
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b1))]);
    assert_eq!(r, "inconclusive", "{r}");
    let b2 = rbitcoin_consensus::mine_regtest_paying(
        b1.block_hash(),
        t0 + 2,
        height + 1,
        op_true.clone(),
        vec![y],
    );
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b2))]);
    assert!(r.is_null(), "{r}");
    assert_eq!(hub.tip_hash(), Some(b2.block_hash()));
    assert!(!hub.is_block_invalid(&b2.block_hash()));

    // A heavier side branch whose inputs fail at connect keeps Core's reason.
    let coinbase_at = |h: u32| {
        hub.query
            .reconstruct_block_at_height(Height(h))
            .unwrap()
            .txdata[0]
            .compute_txid()
    };
    let overspend = spend(coinbase_at(2), 50_0000_0001);
    let first = spend(coinbase_at(3), 1);
    let mut second = first.clone();
    second.output[0].value = Amount::from_sat(2);
    let immature = spend(coinbase_at(height - 1), 1);
    // `None` spends the side parent's own coinbase.
    for (i, (txs, reason)) in [
        (Some(vec![overspend]), "bad-txns-in-belowout"),
        (Some(vec![first, second]), "bad-txns-inputs-missingorspent"),
        (Some(vec![immature]), "bad-txns-premature-spend-of-coinbase"),
        (None, "bad-txns-premature-spend-of-coinbase"),
    ]
    .into_iter()
    .enumerate()
    {
        let c1 = rbitcoin_consensus::mine_regtest_paying(
            b1.block_hash(),
            t0 + 10 + i as u32,
            height + 1,
            op_true.clone(),
            vec![],
        );
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&c1))]);
        assert_eq!(r, "inconclusive", "{r}");
        let txs = txs.unwrap_or_else(|| vec![spend(c1.txdata[0].compute_txid(), 1)]);
        let c2 = rbitcoin_consensus::mine_regtest_paying(
            c1.block_hash(),
            t0 + 20 + i as u32,
            height + 2,
            op_true.clone(),
            txs,
        );
        let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&c2))]);
        assert_eq!(r, reason);
        assert_eq!(hub.tip_hash(), Some(b2.block_hash()));
        let again = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&c2))]);
        assert_eq!(again, "duplicate-invalid");
    }

    // A block on the tip is rejected by ConnectBlock and not applied.
    let on_tip = rbitcoin_consensus::mine_regtest_paying(
        b2.block_hash(),
        t0 + 30,
        height + 2,
        op_true.clone(),
        vec![spend(coinbase_at(2), 50_0000_0001)],
    );
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&on_tip))]);
    assert_eq!(r, "bad-txns-in-belowout");
    assert_eq!(hub.tip_hash(), Some(b2.block_hash()));
}

/// Core `CheckTxInputs`: a confirmed txid with no output at `vout` is a
/// missing input, not a store fault.
#[test]
fn submitblock_vout_past_n_out_is_missingorspent() {
    let (ctx, _dir, hub) = ctx_regtest_hub();
    let op_true = op_true_script();
    let t0 = hub.tip_header().unwrap().time;
    let b1 = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        t0 + 1,
        1,
        op_true.clone(),
        vec![],
    );
    let r = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b1))]);
    assert!(r.is_null(), "{r}");
    let past_end = u32::try_from(b1.txdata[0].output.len()).unwrap();
    for vout in [past_end, past_end + 1, u32::MAX - 1] {
        let spend = tx_v2(
            vec![tx_in_max(b1.txdata[0].compute_txid(), vout)],
            vec![tx_out(1, op_true.clone())],
        );
        let b2 = rbitcoin_consensus::mine_regtest_paying(
            b1.block_hash(),
            t0 + 2,
            2,
            op_true.clone(),
            vec![spend],
        );
        let r = dispatch(&ctx, "submitblock", vec![json!(block_hex(&b2))])
            .unwrap_or_else(|e| panic!("vout {vout} is a consensus reject, not an RPC error: {e}"));
        assert_eq!(r, "bad-txns-inputs-missingorspent", "vout {vout}");
        assert_eq!(hub.tip_hash(), Some(b1.block_hash()));
        assert!(
            hub.is_block_invalid(&b2.block_hash()),
            "vout {vout}: submitblock caches the consensus reject"
        );
        let again = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b2))]);
        assert_eq!(again, "duplicate-invalid", "vout {vout}");

        let err = hub
            .accept_received_block(b2.clone())
            .expect_err("tip connect rejects the same spend");
        let err_s = err.to_string();
        assert!(
            err_s.contains("bad-txns-inputs-missingorspent")
                || err_s.contains("block is invalidated"),
            "vout {vout}: {err_s}"
        );
        assert!(
            hub.is_block_invalid(&b2.block_hash()),
            "vout {vout}: the tip path caches the consensus reject"
        );
    }
}

/// Core `UpdateUncommittedBlockStructures`: a coinbase with a witness
/// commitment and no witness gets the 32 zero bytes once segwit is active.
/// Below segwit the commitment is plain data and the coinbase stays bare.
/// A reserved value the miner already set is kept, a block with no
/// commitment is left alone, and a parent known only as a header counts.
#[test]
fn submitblock_adds_the_witness_reserved_value_once_segwit_is_active() {
    let mut params = rbitcoin_consensus::ChainParams::regtest();
    params.apply_test_activation_height("segwit", 2).unwrap();
    let (ctx, dir, hub) = ctx_regtest_hub_on(params, 300_000_000);
    let mk = |prev: BlockHash, time: u32, height: u32, commit: Option<[u8; 32]>, own: bool| {
        let mut b =
            rbitcoin_consensus::mine_regtest_paying(prev, time, height, op_true_script(), vec![]);
        if let Some(reserved) = commit {
            if own {
                b.txdata[0].input[0].witness = bitcoin::Witness::from_slice(&[reserved]);
            }
            let commitment = rbitcoin_consensus::witness_commitment_script([], &reserved);
            b.txdata[0].output.push(bitcoin::TxOut {
                value: Amount::ZERO,
                script_pubkey: ScriptBuf::from_bytes(commitment),
            });
            seal_merkle(&mut b);
            regrind(&mut b);
        }
        b
    };
    let submit = |b: &Block| rpc_ok(&ctx, "submitblock", vec![json!(block_hex(b))]);
    let mut prev = (hub.tip_hash().unwrap(), hub.tip_header().unwrap().time);
    let zero = Some([0u8; 32]);
    for (height, commit, own) in [
        (1u32, zero, false),
        (2, zero, false),
        (3, Some([7u8; 32]), true),
        (4, None, false),
    ] {
        let b = mk(prev.0, prev.1 + 1, height, commit, own);
        let r = submit(&b);
        assert!(r.is_null(), "height {height}: {r}");
        assert_eq!(hub.tip_hash(), Some(b.block_hash()), "height {height}");
        prev = (b.block_hash(), b.header.time);
    }
    // Headers first: once its child's header arrives, h5 is a stored header
    // with no body and no longer a header tip.
    let b5 = mk(prev.0, prev.1 + 1, 5, None, false);
    let b6 = mk(b5.block_hash(), prev.1 + 2, 6, zero, false);
    for b in [&b5, &b6] {
        rpc_ok(&ctx, "submitheader", vec![json!(serialize_hex(&b.header))]);
    }
    assert_eq!(submit(&b6), "inconclusive", "held until h5's body");
    assert!(submit(&b5).is_null());
    assert_eq!(hub.tip_hash(), Some(b6.block_hash()));

    let coinbase_witness = |h: u32| {
        let b = hub.query.reconstruct_block_at_height(Height(h)).unwrap();
        b.txdata[0].input[0].witness.to_vec()
    };
    assert!(coinbase_witness(1).is_empty(), "no fill below segwit");
    assert_eq!(coinbase_witness(2), vec![vec![0u8; 32]]);
    assert_eq!(coinbase_witness(3), vec![vec![7u8; 32]]);
    assert!(
        coinbase_witness(4).is_empty(),
        "no fill without a commitment"
    );
    assert_eq!(coinbase_witness(6), vec![vec![0u8; 32]]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A shared handle on `src` with a different network tag.
fn ctx_on_network(src: &RpcContext, network: Network) -> RpcContext {
    let mut ctx = ctx_shared(src);
    ctx.network = network;
    ctx
}

/// A second handle on every part of `src`, for the `Arc` the request task
/// takes.
fn ctx_shared(src: &RpcContext) -> RpcContext {
    RpcContext {
        query: Arc::clone(&src.query),
        mempool: Arc::clone(&src.mempool),
        network: src.network,
        start: src.start,
        stop: Arc::clone(&src.stop),
        subversion: src.subversion.clone(),
        regtest: src.regtest.clone(),
        peers: Arc::clone(&src.peers),
        chain: Arc::clone(&src.chain),
        addrman: Arc::clone(&src.addrman),
        logpath: src.logpath.clone(),
        active: Arc::clone(&src.active),
        blocksonly: src.blocksonly,
        package_dialect: src.package_dialect,
        client_version: src.client_version,
    }
}

fn rpc_message(err: &Value) -> &str {
    err["message"].as_str().unwrap_or("")
}

fn loose_tx(version: i32, marker: u8, prev: bitcoin::OutPoint, value: u64) -> Transaction {
    Transaction {
        version: TxVersion::non_standard(version),
        lock_time: LockTime::ZERO,
        input: vec![tx_in_out_max(prev)],
        output: vec![tx_out(
            value,
            ScriptBuf::from_bytes(vec![0x01, marker, 0x51]),
        )],
    }
}

fn marker_outpoint(marker: u8) -> bitcoin::OutPoint {
    bitcoin::OutPoint {
        txid: Txid::from_byte_array([marker; 32]),
        vout: 0,
    }
}

/// Client-visible RPC and REST results for branches the other lib tests never
/// take: a held equal-work body, a header-only submit, package rows, and the
/// parameter errors those methods return.
#[allow(clippy::cognitive_complexity)]
#[test]
fn shipped_rpc_reads_cover_fallback_and_reject_arms() {
    use bitcoin::consensus::encode::deserialize;
    use bitcoin::{Block, CompactTarget, OutPoint};

    let (ctx, _dir, hub) = ctx_regtest_hub();
    gen_one(&ctx);
    let tip_time = dispatch(
        &ctx,
        "getblockheader",
        vec![rpc_ok0(&ctx, "getbestblockhash")],
    )
    .unwrap()["time"]
        .as_u64()
        .unwrap();
    rpc_ok(&ctx, "setmocktime", vec![json!(tip_time + 1_000)]);
    gen_one(&ctx);

    let tips = rpc_ok0(&ctx, "getchaintips");
    assert_eq!(tips[0]["status"], "active", "{tips}");
    assert_eq!(tips[0]["branchlen"], 0, "{tips}");
    assert_eq!(tips[0]["height"], json!(tip_count(&ctx)), "{tips}");
    let hps = rpc_ok(&ctx, "getnetworkhashps", vec![json!(120)]);
    assert!(
        hps.as_f64().unwrap_or(0.0) > 0.0,
        "two headers with different times produce a hashrate: {hps}"
    );
    let at_zero = rpc_ok(&ctx, "getnetworkhashps", vec![json!(120), json!(0)]);
    assert_eq!(at_zero, json!(0.0), "{at_zero}");
    let info = rpc_ok0(&ctx, "getblockchaininfo");
    assert_eq!(info["chainwork"].as_str().unwrap().len(), 64, "{info}");

    for (net, name) in [
        (Network::Mainnet, "main"),
        (Network::Testnet, "test"),
        (Network::Signet, "signet"),
        (Network::Testnet4, "testnet4"),
        (Network::Testnet5, "testnet5"),
    ] {
        let labeled = ctx_on_network(&ctx, net);
        let info = dispatch(&labeled, "getblockchaininfo", vec![]).unwrap();
        assert_eq!(info["chain"], name, "{info}");
    }
    for (net, label) in [
        (Network::Testnet4, "testnet4"),
        (Network::Testnet5, "testnet5"),
    ] {
        let net_ctx = ctx_on_network(&ctx, net);
        let tb = dispatch(
            &net_ctx,
            "validateaddress",
            vec![json!("tb1qw508d6qejxtdg4y5r3zarvary0c5xw7kxpjzsx")],
        )
        .unwrap();
        assert_eq!(tb["isvalid"], true, "{label} addresses are tb: {tb}");
    }

    let gbt = rpc_ok(&ctx, "getblocktemplate", vec![json!({"rules": ["segwit"]})]);
    assert_eq!(
        gbt["previousblockhash"].as_str().unwrap().len(),
        64,
        "{gbt}"
    );
    assert_eq!(gbt["rules"], json!(["csv", "!segwit", "taproot"]), "{gbt}");
    let from_hub =
        rbitcoin_rpc::gbt_template_from_hub(&hub, &ctx.mempool, ctx.network, false).unwrap();
    assert_eq!(from_hub["previousblockhash"], gbt["previousblockhash"]);
    let gbt_err = |ctx: &RpcContext, req: Value| {
        let e = rpc_err(ctx, "getblocktemplate", vec![req]);
        (e["code"].as_i64().unwrap(), rpc_message(&e).to_owned())
    };
    let segwit = (
        ERR_INVALID_PARAMETER,
        r#"getblocktemplate must be called with the segwit rule set (call with {"rules": ["segwit"]})"#
            .to_owned(),
    );
    assert_eq!(gbt_err(&ctx, json!({"rules": ["csv"]})), segwit);
    assert_eq!(gbt_err(&ctx, json!({"rules": "segwit"})), segwit);
    assert_eq!(
        gbt_err(&ctx, json!({"rules": ["segwit", 1]})),
        (
            ERR_TYPE_ERROR,
            "JSON value of type number is not of expected type string".to_owned()
        )
    );
    let invalid_mode = (ERR_INVALID_PARAMETER, "Invalid mode".to_owned());
    for mode in [json!("future"), json!(""), json!(5)] {
        assert_eq!(
            gbt_err(&ctx, json!({"rules": ["segwit"], "mode": mode})),
            invalid_mode
        );
    }
    let null_mode = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": null})],
    )
    .unwrap();
    assert_eq!(null_mode["previousblockhash"], gbt["previousblockhash"]);
    for data in [
        json!({"mode": "proposal"}),
        json!({"mode": "proposal", "data": 5}),
    ] {
        assert_eq!(
            gbt_err(&ctx, data),
            (
                ERR_TYPE_ERROR,
                "Missing data String key for proposal".to_owned()
            )
        );
    }
    assert_eq!(
        gbt_err(&ctx, json!({"mode": "proposal", "data": "zz"})),
        (ERR_DESERIALIZATION, "Block decode failed".to_owned()),
        "a proposal needs no rules"
    );
    assert_eq!(
        gbt_err(&ctx, json!({"rules": ["segwit"], "longpollid": "x"})),
        (
            ERR_INVALID_PARAMETER,
            "longpollid must be of length 64 (not 1, for 'x')".to_owned()
        )
    );
    let not_hex = "z".repeat(64);
    assert_eq!(
        gbt_err(
            &ctx,
            json!({"rules": ["segwit"], "longpollid": format!("{not_hex}7")})
        ),
        (
            ERR_INVALID_PARAMETER,
            format!("longpollid must be hexadecimal string (not '{not_hex}')")
        )
    );
    assert_eq!(
        gbt_err(&ctx, json!({"rules": [1], "longpollid": "x"})).0,
        ERR_TYPE_ERROR,
        "rules are read before the longpoll"
    );
    let other_tip = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "longpollid": format!("{}0", "AB".repeat(32))})],
    )
    .unwrap();
    assert_eq!(other_tip["previousblockhash"], gbt["previousblockhash"]);
    let mut stopping = ctx_shared(&ctx);
    stopping.stop = rbitcoin_rpc::methods::StopFlag::new(true);
    assert_eq!(
        gbt_err(&stopping, json!({"rules": ["segwit"], "longpollid": 5})),
        (ERR_CLIENT_NOT_CONNECTED, "Shutting down".to_owned()),
        "a non-string longpollid waits on the current tip"
    );
    let (mut signet, _signet_dir, _) =
        ctx_regtest_hub_on(rbitcoin_consensus::ChainParams::signet(), 300_000_000);
    signet.network = Network::Signet;
    assert_eq!(
        gbt_err(&signet, json!({"rules": ["segwit"]})),
        (
            ERR_INVALID_PARAMETER,
            r#"getblocktemplate must be called with the signet rule set (call with {"rules": ["segwit", "signet"]})"#
                .to_owned()
        )
    );
    let on_signet = dispatch(
        &signet,
        "getblocktemplate",
        vec![json!({"rules": ["segwit", "signet"]})],
    )
    .unwrap();
    assert_eq!(
        on_signet["rules"],
        json!(["csv", "!segwit", "taproot", "!signet"]),
        "{on_signet}"
    );
    assert_eq!(
        on_signet["signet_challenge"],
        rbitcoin_primitives::hex_encode(
            rbitcoin_consensus::signet::default_signet_challenge().as_bytes()
        ),
        "{on_signet}"
    );
    assert!(gbt.get("signet_challenge").is_none(), "{gbt}");
    let (mut testnet5, _t5_dir, _) =
        ctx_regtest_hub_on(rbitcoin_consensus::ChainParams::testnet5(), 300_000_000);
    testnet5.network = Network::Testnet5;
    assert_eq!(
        gbt_err(&testnet5, json!({"rules": ["segwit"]})),
        (
            ERR_INVALID_PARAMETER,
            "Support for 'consensuscleanup' rule requires explicit client support".to_owned()
        ),
        "BIP 54 changes what a valid coinbase is"
    );
    let on_testnet5 = dispatch(
        &testnet5,
        "getblocktemplate",
        vec![json!({"rules": ["segwit", "consensuscleanup"]})],
    )
    .unwrap();
    assert_eq!(
        on_testnet5["rules"],
        json!(["csv", "!segwit", "taproot", "!consensuscleanup"]),
        "{on_testnet5}"
    );
    let mut mainnet = ctx_on_network(&ctx, Network::Mainnet);
    assert_eq!(
        gbt_err(&mainnet, json!({"rules": ["segwit"]})),
        (
            ERR_CLIENT_NOT_CONNECTED,
            "Bitcoin Core is not connected!".to_owned()
        )
    );
    assert_eq!(
        gbt_err(&mainnet, json!({"mode": "proposal", "data": "zz"})),
        (ERR_DESERIALIZATION, "Block decode failed".to_owned()),
        "a proposal does not need a peer"
    );
    set_http_wait_satisfied(true);
    let after_wait = dispatch(
        &mainnet,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "longpollid": format!("{}0", "ab".repeat(32))})],
    );
    set_http_wait_satisfied(false);
    assert!(
        after_wait.is_ok(),
        "Core checks peers before the longpoll wait, not after: {after_wait:?}"
    );
    let peers = rbitcoin_net::PeerHub::new();
    let peer_addr: std::net::SocketAddr = "127.0.0.1:8333".parse().unwrap();
    let bind_addr: std::net::SocketAddr = "127.0.0.1:8334".parse().unwrap();
    let _live = peers.register(
        peer_addr,
        bind_addr,
        &bitcoin::p2p::message_network::VersionMessage {
            version: 70016,
            services: bitcoin::p2p::ServiceFlags::NETWORK,
            timestamp: 0,
            receiver: bitcoin::p2p::address::Address::new(
                &peer_addr,
                bitcoin::p2p::ServiceFlags::NONE,
            ),
            sender: bitcoin::p2p::address::Address::new(
                &bind_addr,
                bitcoin::p2p::ServiceFlags::NONE,
            ),
            nonce: 1,
            user_agent: "/test/".to_owned(),
            start_height: 0,
            relay: true,
        },
        false,
        rbitcoin_net::PeerConnType::OutboundFullRelay,
    );
    mainnet.peers = peers;
    let main_ibd_dir = TempDir::labeled("rpc-main-ibd").expect("temp dir");
    mainnet.chain = Arc::new(rbitcoin_net::ChainHub::new(
        Query::open_or_create_tiny(main_ibd_dir.join("store")).unwrap(),
        rbitcoin_consensus::ChainParams::mainnet(),
        rbitcoin_consensus::Milestone::NONE,
    ));
    assert_eq!(
        gbt_err(&mainnet, json!({"rules": ["segwit"]})),
        (
            ERR_CLIENT_IN_INITIAL_DOWNLOAD,
            "Bitcoin Core is in initial sync and waiting for blocks...".to_owned()
        )
    );
    drop(main_ibd_dir);
    let (empty, empty_dir) = ctx_empty();
    let no_tip = dispatch(
        &empty,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"]})],
    )
    .unwrap_err();
    assert!(rpc_message(&no_tip).contains("no tip"), "{no_tip}");
    let _ = std::fs::remove_dir_all(&empty_dir);

    let early = rpc_ok(&ctx, "estimaterawfee", vec![json!(2)]);
    assert_eq!(early["feerate"], json!(-1.0), "{early}");
    assert!(
        early["errors"].to_string().contains("Insufficient data"),
        "{early}"
    );
    let bad_th = rpc_err(&ctx, "estimaterawfee", vec![json!(2), json!("fast")]);
    assert!(
        rpc_message(&bad_th).contains("not of expected type number"),
        "{bad_th}"
    );
    let extra = rpc_err(&ctx, "estimaterawfee", vec![json!(2), json!(0), json!(1)]);
    assert_eq!(extra["code"], ERR_MISC, "{extra}");

    let (addr, _) = p2wpkh_regtest();
    let pk = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
    for (output, needle) in [
        ("wpkh(/*)", "Ranged descriptor not accepted"),
        (
            "wpkh(tpubD6NzVbkrYhZ4/0h/1)",
            "Cannot derive script without private keys",
        ),
        ("not-an-address", "Invalid address or descriptor"),
    ] {
        let err = dispatch(
            &ctx,
            "generateblock",
            vec![json!(output), json!([]), json!(false)],
        )
        .unwrap_err();
        assert!(rpc_message(&err).contains(needle), "{output}: {err}");
    }
    let not_array = rpc_err(&ctx, "generateblock", vec![json!(addr), json!("zz")]);
    assert!(
        rpc_message(&not_array).contains("transactions must be an array"),
        "{not_array}"
    );
    let missing_tx = rpc_err(&ctx, "generateblock", vec![json!(addr)]);
    assert!(
        rpc_message(&missing_tx).contains("transactions required"),
        "{missing_tx}"
    );
    let unknown_txid = "11".repeat(32);
    let absent = dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr), json!([unknown_txid])],
    )
    .unwrap_err();
    assert!(rpc_message(&absent).contains("not in mempool"), "{absent}");
    let junk_tx = rpc_err(&ctx, "generateblock", vec![json!(addr), json!(["zz"])]);
    assert!(
        rpc_message(&junk_tx).contains("Transaction decode failed"),
        "{junk_tx}"
    );
    for output in [
        format!("addr({addr})"),
        format!("combo({pk})"),
        format!("wsh(multi(1,{pk}))"),
    ] {
        let built = dispatch(
            &ctx,
            "generateblock",
            vec![json!(output), json!([]), json!(false)],
        )
        .unwrap();
        assert!(built["hex"].as_str().unwrap().len() > 160, "{built}");
    }
    let assembled = dispatch(
        &ctx,
        "generateblock",
        vec![json!(addr), json!([]), json!(false)],
    )
    .unwrap();
    let hex = assembled["hex"].as_str().unwrap().to_string();
    let proposed = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": "proposal", "data": hex})],
    )
    .unwrap();
    assert!(
        proposed.is_null(),
        "a template built on this tip is a valid proposal: {proposed}"
    );
    let mut fat_cb: Block = deserialize(&rbitcoin_primitives::hex_decode(&hex).unwrap()).unwrap();
    let cb = &mut fat_cb.txdata[0].output[0].value;
    *cb = bitcoin::Amount::from_sat(cb.to_sat() + 1);
    seal_merkle(&mut fat_cb);
    let over_subsidy = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": "proposal", "data": serialize_hex(&fat_cb)})],
    )
    .unwrap();
    assert_eq!(over_subsidy, "bad-cb-amount", "{over_subsidy}");
    let mut block: Block = deserialize(&rbitcoin_primitives::hex_decode(&hex).unwrap()).unwrap();
    let original_bits = block.header.bits;
    let original_time = block.header.time;
    block.header.bits = CompactTarget::from_consensus(0x1d00ffff);
    let bad_bits = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": "proposal", "data": serialize_hex(&block)})],
    )
    .unwrap();
    assert_eq!(bad_bits, "bad-diffbits", "{bad_bits}");
    block.header.bits = original_bits;
    block.header.time = 0;
    let too_old = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": "proposal", "data": serialize_hex(&block)})],
    )
    .unwrap();
    assert_eq!(too_old, "time-too-old", "{too_old}");
    block.header.time = original_time.saturating_add(3 * 60 * 60);
    let too_new = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": "proposal", "data": serialize_hex(&block)})],
    )
    .unwrap();
    assert_eq!(too_new, "time-too-new", "{too_new}");
    let mut wrong_prev: Block =
        deserialize(&rbitcoin_primitives::hex_decode(&hex).unwrap()).unwrap();
    wrong_prev.header.prev_blockhash = bitcoin::BlockHash::from_byte_array([0xab; 32]);
    let not_tip = dispatch(
        &ctx,
        "getblocktemplate",
        vec![json!({"rules": ["segwit"], "mode": "proposal", "data": serialize_hex(&wrong_prev)})],
    )
    .unwrap();
    assert_eq!(not_tip, "inconclusive-not-best-prevblk", "{not_tip}");

    let bad_desc = rpc_err(&ctx, "generatetodescriptor", vec![json!(1), json!("nope")]);
    assert!(
        rpc_message(&bad_desc).contains("output must be an address or hex script"),
        "{bad_desc}"
    );
    for desc in [
        format!("addr({addr})"),
        format!("combo({pk})"),
        format!("wsh(multi(1,{pk}))"),
    ] {
        let mined = rpc_ok(&ctx, "generatetodescriptor", vec![json!(1), json!(desc)]);
        assert_eq!(mined.as_array().unwrap().len(), 1, "{desc}: {mined}");
    }

    let mock_range = rpc_err(&ctx, "setmocktime", vec![json!(1.5)]);
    assert!(
        rpc_message(&mock_range).contains("timestamp must be an integer"),
        "{mock_range}"
    );

    rpc_ok(&ctx, "generate", vec![json!(100)]);
    let cb = generated_coinbase_value(&ctx, 1);
    let (parent_hex, parent) = spend_coinbase_two_outputs(&ctx, 1, cb);
    let parent_id = send_raw_ok(&ctx, &parent_hex);
    let child = loose_tx(
        2,
        0x21,
        OutPoint {
            txid: parent.compute_txid(),
            vout: 0,
        },
        400,
    );
    let child_hex = serialize_hex(&child);
    let child_id = send_raw_ok(&ctx, &child_hex);
    let ancestors = dispatch(
        &ctx,
        "getmempoolancestors",
        vec![child_id.clone(), json!(true)],
    )
    .unwrap();
    assert!(
        ancestors.get(parent_id.as_str().unwrap()).is_some(),
        "{ancestors}"
    );
    let descendants = dispatch(
        &ctx,
        "getmempooldescendants",
        vec![parent_id.clone(), json!(true)],
    )
    .unwrap();
    assert!(
        descendants.get(child_id.as_str().unwrap()).is_some(),
        "{descendants}"
    );
    let missing_mem = rpc_err(&ctx, "getmempoolancestors", vec![json!("22".repeat(32))]);
    assert_eq!(rpc_message(&missing_mem), "Transaction not in mempool");
    let child_out = rpc_ok(&ctx, "gettxout", vec![child_id.clone(), json!(0)]);
    assert_eq!(child_out["confirmations"], 0, "{child_out}");

    let v4a = loose_tx(4, 0x31, marker_outpoint(0x31), 1);
    let v4b = loose_tx(4, 0x32, marker_outpoint(0x32), 1);
    let versions = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([serialize_hex(&v4a), serialize_hex(&v4b)])],
    )
    .unwrap();
    assert_eq!(versions[0]["reject-reason"], "version", "{versions}");
    assert_eq!(versions[1]["reject-reason"], "version", "{versions}");
    let conflict = loose_tx(2, 0x41, parent.input[0].previous_output, 1);
    let orphan = loose_tx(2, 0x42, marker_outpoint(0x42), 1);
    let rows = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([serialize_hex(&conflict), serialize_hex(&orphan)])],
    )
    .unwrap();
    assert_eq!(
        rows[0]["reject-reason"], "bip125-replacement-disallowed",
        "{rows}"
    );
    assert_eq!(rows[1]["reject-reason"], "missing-inputs", "{rows}");
    let fat = loose_tx(
        2,
        0x43,
        OutPoint {
            txid: parent.compute_txid(),
            vout: 1,
        },
        1,
    );
    let priced = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![
            json!([serialize_hex(&fat), serialize_hex(&v4a)]),
            json!("0.00001"),
        ],
    )
    .unwrap();
    assert_eq!(priced[0]["reject-reason"], "max-fee-exceeded", "{priced}");
    assert_eq!(priced[1]["reject-reason"], "version", "{priced}");

    let both = rpc_err(&ctx, "getrawmempool", vec![json!(true), json!(true)]);
    assert!(
        rpc_message(&both).contains("Verbose results cannot contain mempool sequence"),
        "{both}"
    );
    let short_txid = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!("zz"), json!(0), json!(1)],
    )
    .unwrap_err();
    assert!(
        rpc_message(&short_txid).contains("txid must be of length 64"),
        "{short_txid}"
    );
    let bad_hex = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!("gg".repeat(32)), json!(0), json!(1)],
    )
    .unwrap_err();
    assert!(rpc_message(&bad_hex).contains("hexadecimal"), "{bad_hex}");
    let dummy_type = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!("11".repeat(32)), json!("nope"), json!(1)],
    )
    .unwrap_err();
    assert!(
        rpc_message(&dummy_type).contains("not of expected type number"),
        "{dummy_type}"
    );
    let dummy = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!("11".repeat(32)), json!(1), json!(1)],
    )
    .unwrap_err();
    assert!(
        rpc_message(&dummy).contains("dummy argument to prioritisetransaction must be 0"),
        "{dummy}"
    );
    let fee_type = dispatch(
        &ctx,
        "prioritisetransaction",
        vec![json!("11".repeat(32)), json!(0), json!("1")],
    )
    .unwrap_err();
    assert!(
        rpc_message(&fee_type).contains("not of expected type number"),
        "{fee_type}"
    );

    let tip = hub.tip_header().unwrap();
    let height = hub.tip_height().unwrap();
    let sibling = rbitcoin_consensus::mine_regtest_paying(
        tip.prev_blockhash,
        tip.time + 50,
        height,
        op_true_script(),
        vec![],
    );
    let held = rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&sibling))]);
    assert_eq!(held, "inconclusive", "{held}");
    let held_hash = sibling.block_hash().to_string();
    let held_hdr = rpc_ok(&ctx, "getblockheader", vec![json!(held_hash), json!(true)]);
    assert_eq!(held_hdr["confirmations"], -1, "{held_hdr}");
    assert_eq!(held_hdr["hash"], held_hash, "{held_hdr}");
    assert_eq!(held_hdr["nTx"], 1, "{held_hdr}");
    assert_eq!(
        held_hdr["previousblockhash"].as_str().unwrap(),
        tip.prev_blockhash.to_string(),
        "{held_hdr}"
    );
    assert!(held_hdr.get("nextblockhash").is_none(), "{held_hdr}");
    let mut held_keys = HEADER_KEYS_ACTIVE.to_vec();
    held_keys.push("previousblockhash");
    held_keys.sort_unstable();
    assert_eq!(object_keys(&held_hdr), held_keys, "{held_hdr}");
    let held_raw = rpc_ok(&ctx, "getblockheader", vec![json!(held_hash), json!(false)]);
    assert_eq!(held_raw.as_str().unwrap().len(), 160, "{held_raw}");
    let held_body = rpc_ok(&ctx, "getblock", vec![json!(held_hash), json!(1)]);
    assert_eq!(held_body["confirmations"], -1, "{held_body}");
    assert_eq!(held_body["tx"].as_array().unwrap().len(), 1, "{held_body}");
    let held_hex = rpc_ok(&ctx, "getblock", vec![json!(held_hash), json!(0)]);
    assert!(held_hex.as_str().unwrap().len() > 160, "{held_hex}");

    let header_only = rbitcoin_consensus::mine_regtest_paying(
        hub.tip_hash().unwrap(),
        tip.time + 60,
        height + 1,
        op_true_script(),
        vec![],
    );
    rpc_ok(&ctx, "submitheader", vec![json!(block_hex(&header_only))]);
    let off_hash = header_only.block_hash().to_string();
    let off = rpc_ok(&ctx, "getblockheader", vec![json!(off_hash), json!(true)]);
    assert_eq!(off["confirmations"], -1, "{off}");
    assert!(off["height"].as_u64().is_some(), "{off}");
    assert!(off.get("nextblockhash").is_none(), "{off}");
    let mut off_keys = HEADER_KEYS_ACTIVE.to_vec();
    off_keys.push("previousblockhash");
    off_keys.sort_unstable();
    assert_eq!(object_keys(&off), off_keys, "{off}");
    let off_raw = rpc_ok(&ctx, "getblockheader", vec![json!(off_hash), json!(false)]);
    assert_eq!(off_raw.as_str().unwrap().len(), 160, "{off_raw}");
    let undownloaded = rpc_err(&ctx, "getblock", vec![json!(off_hash)]);
    assert_eq!(
        rpc_message(&undownloaded),
        "Block not available (not fully downloaded)"
    );

    let stats_type = rpc_err(&ctx, "getblockstats", vec![json!(1), json!({})]);
    assert_eq!(stats_type["code"], ERR_TYPE_ERROR, "{stats_type}");
    assert_eq!(
        rpc_message(&stats_type),
        "Wrong type passed:\n{\n    \"Position 2 (stats)\": \"JSON value of type object is not of expected type array\"\n}"
    );
    let stats_hash = rpc_err(&ctx, "getblockstats", vec![json!(true)]);
    assert_eq!(stats_hash["code"], ERR_TYPE_ERROR, "{stats_hash}");
    assert_eq!(
        rpc_message(&stats_hash),
        "JSON value of type bool is not of expected type string"
    );
    ctx.query.set_block_filter_index(true).unwrap();
    let tip_filter = dispatch(
        &ctx,
        "getblockfilter",
        vec![json!(hub.tip_hash().unwrap().to_string())],
    )
    .unwrap_err();
    assert!(
        rpc_message(&tip_filter).contains("still in the process of being indexed"),
        "{tip_filter}"
    );
    // Nothing is sealed, yet a block that never connected says so first:
    // a submitted header, and a side-branch body held in RAM.
    for never_connected in [&off_hash, &held_hash] {
        let e = rpc_err(&ctx, "getblockfilter", vec![json!(never_connected)]);
        assert_eq!(e["code"], ERR_INVALID_ADDRESS_OR_KEY, "{e}");
        assert_eq!(
            rpc_message(&e),
            "Filter not found. Block was not connected to active chain.",
            "{e}"
        );
    }
    let unknown_filter = dispatch(
        &ctx,
        "getblockfilter",
        vec![json!(off_hash), json!("unknown")],
    )
    .unwrap_err();
    assert!(
        rpc_message(&unknown_filter).contains("Unknown filtertype"),
        "{unknown_filter}"
    );

    for args in [json!("nope"), json!(null), json!(true), json!({})] {
        let echo_type = dispatch(&ctx, "echo", named(json!({"args": args}))).unwrap_err();
        assert!(
            rpc_message(&echo_type).contains("not of expected type array"),
            "{echo_type}"
        );
    }
    let echoed = dispatch(&ctx, "echo", named(json!({"args": [1]}))).unwrap();
    assert_eq!(echoed, json!([1]));

    let by_id = rpc_err(&ctx, "disconnectnode", vec![Value::Null, json!(7)]);
    assert_eq!(rpc_message(&by_id), "Node not found in connected nodes");
    let by_addr = rpc_err(&ctx, "disconnectnode", vec![json!("127.0.0.1:18444")]);
    assert_eq!(
        rpc_message(&by_addr),
        "Node not found in connected nodes",
        "{by_addr}"
    );
    let inbound = dispatch(
        &ctx,
        "addconnection",
        vec![json!("127.0.0.1:18444"), json!("inbound")],
    )
    .unwrap_err();
    assert!(
        rpc_message(&inbound).contains("cannot create inbound"),
        "{inbound}"
    );
    let no_dialer = dispatch(
        &ctx,
        "addconnection",
        vec![json!("127.0.0.1:18444"), json!("outbound-full-relay")],
    )
    .unwrap_err();
    assert!(
        rpc_message(&no_dialer).contains("no dialer attached"),
        "{no_dialer}"
    );

    let tip_hash = hub.tip_hash().unwrap().to_string();
    let (status, body) = rest_text(&ctx, "/rest/mempool/contents.hex", "");
    assert_rest_not_found(status, &body);
    assert!(body.contains("output format not found"), "{body}");
    let (status, body) = rest_text(&ctx, &format!("/rest/headers/0/{tip_hash}.json"), "");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("Header count is invalid"), "{body}");
    let (status, body) = rest_text(&ctx, "/rest/getutxos/checkmempool.json", "");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("empty request"), "{body}");
    let spec = format!("{}-0", "33".repeat(32));
    let many = (0..16).map(|_| spec.as_str()).collect::<Vec<_>>().join("/");
    let (status, body) = rest_text(&ctx, &format!("/rest/getutxos/{many}.json"), "");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("max outpoints exceeded"), "{body}");
    let (status, body) = rest_text(&ctx, "/rest/mempool/contents.json", "verbose=maybe");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("must be either"), "{body}");
    let (status, body) = rest_text(&ctx, &format!("/rest/tx/{}.json", "44".repeat(32)), "");
    assert_rest_not_found(status, &body);
    assert!(body.contains("not found"), "{body}");
    #[cfg(debug_assertions)]
    let lookups = rbitcoin_query::header_lookup_count();
    let (status, body) = rest_text(&ctx, &format!("/rest/deploymentinfo/{tip_hash}.hex"), "");
    assert_rest_not_found(status, &body);
    assert!(body.contains("output format not found"), "{body}");
    #[cfg(debug_assertions)]
    assert_eq!(
        rbitcoin_query::header_lookup_count(),
        lookups,
        "a refused format reads no header"
    );
    let (status, body) = rest_text(&ctx, "/rest/blockfilter/basic.json", "");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("Invalid URI format"), "{body}");
    let (status, body) = rest_text(
        &ctx,
        &format!("/rest/blockfilter/basic/{tip_hash}.json"),
        "",
    );
    assert_rest_not_found(status, &body);
    assert!(
        body.contains("still in the process of being indexed"),
        "{body}"
    );
    let (status, body) = rest_text(&ctx, "/rest/blockhashbyheight/nope.json", "");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = rest_text(&ctx, "/rest/blockhashbyheight/999999.json", "");
    assert_rest_not_found(status, &body);
    assert!(body.contains("out of range"), "{body}");

    let genesis = rpc_ok(&ctx, "getblockhash", vec![json!(0)])
        .as_str()
        .unwrap()
        .to_string();
    let (status, body) = rest_text(&ctx, &format!("/rest/headers/2/{genesis}.json"), "");
    assert_rest_ok(status, &body);
    assert!(body.contains(&genesis), "{body}");
    let (status, body) = rest_text(&ctx, &format!("/rest/headers/2/{genesis}.hex"), "");
    assert_rest_ok(status, &body);
    assert_eq!(body.trim().len(), 320, "{body}");
    let headers_bin = dispatch_rest(&ctx, &format!("/rest/headers/2/{genesis}.bin"), "", &[]);
    assert_eq!(headers_bin.status, axum::http::StatusCode::OK);
    assert_eq!(headers_bin.body.len(), 160);
    let (status, body) = rest_text(
        &ctx,
        &format!("/rest/headers/1/{}.json", "ab".repeat(32)),
        "",
    );
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("Invalid hash"), "{body}");

    let (status, body) = rest_text(&ctx, &format!("/rest/block/{tip_hash}.json"), "");
    assert_rest_ok(status, &body);
    assert!(body.contains("\"tx\""), "{body}");
    let (status, body) = rest_text(
        &ctx,
        &format!("/rest/block/notxdetails/{tip_hash}.json"),
        "",
    );
    assert_rest_ok(status, &body);
    assert!(body.contains("\"tx\""), "{body}");
    let (status, body) = rest_text(&ctx, &format!("/rest/block/{tip_hash}.hex"), "");
    assert_rest_ok(status, &body);
    assert!(body.trim().len() > 160, "{body}");
    let block_bin = dispatch_rest(&ctx, &format!("/rest/block/{tip_hash}.bin"), "", &[]);
    assert_eq!(block_bin.status, axum::http::StatusCode::OK);
    assert!(block_bin.body.len() > 80, "{}", block_bin.body.len());
    let (status, body) = rest_text(&ctx, &format!("/rest/block/{}.bin", "ab".repeat(32)), "");
    assert_rest_not_found(status, &body);

    let child_txid = child_id.as_str().unwrap();
    let (status, body) = rest_text(&ctx, &format!("/rest/tx/{child_txid}.hex"), "");
    assert_rest_ok(status, &body);
    assert!(body.trim().len() > 20, "{body}");
    let tx_bin = dispatch_rest(&ctx, &format!("/rest/tx/{child_txid}.bin"), "", &[]);
    assert_eq!(tx_bin.status, axum::http::StatusCode::OK);
    assert_eq!(
        tx_bin.body,
        rbitcoin_primitives::hex_decode(body.trim()).unwrap(),
        "REST bin bytes are the hex body"
    );

    let height2 = rpc_ok(&ctx, "getblockhash", vec![json!(2)]);
    let coinbase = rpc_ok(&ctx, "getblock", vec![height2, json!(1)]);
    let coinbase_txid = coinbase["tx"][0].as_str().unwrap();
    let (status, body) = rest_text(&ctx, &format!("/rest/getutxos/{coinbase_txid}-0.json"), "");
    assert_rest_ok(status, &body);
    assert!(body.contains("\"bitmap\":\"1\""), "{body}");
    let (status, body) = rest_text(
        &ctx,
        &format!("/rest/getutxos/checkmempool/{child_txid}-0.json"),
        "",
    );
    assert_rest_ok(status, &body);
    assert!(body.contains("\"bitmap\":\"1\""), "{body}");
    assert!(body.contains("2147483647"), "{body}");
    let (status, body) = rest_text(&ctx, &format!("/rest/getutxos/{coinbase_txid}-1.json"), "");
    assert_rest_ok(status, &body);
    assert!(body.contains("\"bitmap\":\"0\""), "{body}");
    let (status, body) = rest_text(
        &ctx,
        &format!("/rest/getutxos/{}-0.json", "00".repeat(32)),
        "",
    );
    assert_rest_ok(status, &body);
    assert!(body.contains("\"bitmap\":\"0\""), "{body}");
    let (status, body) = rest_text(&ctx, "/rest/getutxos/checkmempool.bin", "");
    assert_rest_not_found(status, &body);

    let (status, body) = rest_text(&ctx, "/rest/mempool/info.json", "");
    assert_rest_ok(status, &body);
    assert!(body.contains("\"size\""), "{body}");
    let (status, body) = rest_text(
        &ctx,
        "/rest/mempool/contents.json",
        "verbose=false&mempool_sequence=true",
    );
    assert_rest_ok(status, &body);
    assert!(body.contains(child_txid), "{body}");
    let (status, body) = rest_text(&ctx, "/rest/mempool/nope.json", "");
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = rest_text(&ctx, "/rest/blockhashbyheight/1.hex", "");
    assert_rest_ok(status, &body);
    assert_eq!(body.trim().len(), 64, "{body}");
    let hash_bin = dispatch_rest(&ctx, "/rest/blockhashbyheight/1.bin", "", &[]);
    assert_eq!(hash_bin.status, axum::http::StatusCode::OK);
    assert_eq!(hash_bin.body.len(), 32);

    let (status, body) = rest_text(&ctx, "/rest/chaininfo", "");
    assert_rest_not_found(status, &body);
    assert!(body.contains("output format not found"), "{body}");
    let (status, body) = rest_text(&ctx, &format!("/rest/deploymentinfo/{tip_hash}.json"), "");
    assert_rest_ok(status, &body);
    let (status, body) = rest_text(&ctx, "/rest/nope.json", "");
    assert_rest_not_found(status, &body);
}

fn rest_text(ctx: &RpcContext, path: &str, query: &str) -> (axum::http::StatusCode, String) {
    let reply = dispatch_rest(ctx, path, query, &[]);
    (
        reply.status,
        String::from_utf8_lossy(&reply.body).into_owned(),
    )
}

fn spend_coinbase_two_outputs(ctx: &RpcContext, height: u32, value: u64) -> (String, Transaction) {
    let hash = rpc_ok(ctx, "getblockhash", vec![json!(height)]);
    let blk = rpc_ok(ctx, "getblock", vec![hash, json!(2)]);
    let cb_txid = blk["tx"][0]["txid"].as_str().unwrap();
    let script = op_true_script();
    let spend = tx_v2(
        vec![tx_in_max(
            Txid::from_byte_array(parse_hash32_display(cb_txid).unwrap()),
            0,
        )],
        vec![
            tx_out(1_000, script.clone()),
            tx_out(value - 1_000 - 500, script),
        ],
    );
    (rbitcoin_primitives::hex_encode(serialize(&spend)), spend)
}

include!("../regtest_chain_ops_journey.rs");
include!("../ban_journey.rs");

mod chain;
mod decode;
mod logging;
mod mempool;
mod reorg_pin;
mod txoutset;

/// Shared mature-pad package & request-task edge cases: `txn-already-known`
/// (in package and alone after full spend), parent over `maxfeerate`, child of
/// unknown-input parent over `maxfeerate`, and Core integer-range / decode text.
#[test]
fn testmempoolaccept_package_edge_cases_and_request_task_errors() {
    let (ctx, _dir, _hub) = mature_ctx();
    let hex = |tx: &Transaction| rbitcoin_primitives::hex_encode(serialize(tx));
    let spk = || op_true_script();

    // 1. Core block-count range and superfluous-witness decode text.
    for (method, params) in [
        ("generate", vec![json!(4_294_967_297_u64)]),
        (
            "generatetodescriptor",
            vec![json!(4_294_967_297_u64), json!("raw(51)")],
        ),
    ] {
        let err = dispatch(&ctx, method, params).unwrap_err();
        assert_eq!(
            (&err["code"], &err["message"]),
            (&json!(-1), &json!("JSON integer out of range"))
        );
    }
    assert_eq!(rpc_ok(&ctx, "generate", vec![json!(0)]), json!([]));
    let sup_wit = "02000000000100010000000000000000015100000000";
    assert_eq!(
        rpc_err(&ctx, "sendrawtransaction", vec![json!(sup_wit)])["message"],
        "TX decode failed. Make sure the tx has at least one input."
    );
    assert_eq!(
        rpc_err(&ctx, "testmempoolaccept", vec![json!([sup_wit])])["message"],
        format!("TX decode failed: {sup_wit} Make sure the tx has at least one input.")
    );

    // 2. Parent over maxfeerate is rejected so child gets missing-inputs.
    let (_, hi_parent) = spend_generated_coinbase(&ctx, 2, 50_0000_0000 - 1_000_000, spk());
    let hi_child = child_of(&hi_parent, 1_000);
    let rows = dispatch(
        &ctx,
        "testmempoolaccept",
        vec![json!([hex(&hi_parent), hex(&hi_child)])],
    )
    .unwrap();
    assert_eq!(
        (&rows[0]["reject-reason"], &rows[1]["reject-reason"]),
        (&json!("max-fee-exceeded"), &json!("missing-inputs"))
    );

    // 3. Parent with unknown input fails alone so child gets missing-inputs before maxfeerate.
    let (_, mut unk_parent) = spend_generated_coinbase(&ctx, 3, 50_0000_0000 - 1_000, spk());
    unk_parent.input[0].previous_output = bitcoin::OutPoint::new(Txid::from_byte_array([7; 32]), 0);
    let unk_child = child_of(&unk_parent, 1_000_000);
    let hexes = json!([hex(&unk_parent), hex(&unk_child)]);
    let rows = rpc_ok(&ctx, "testmempoolaccept", vec![hexes.clone()]);
    assert_eq!(
        (&rows[0]["reject-reason"], &rows[1]["reject-reason"]),
        (&json!("missing-inputs"), &json!("missing-inputs"))
    );
    let sub = rpc_ok(&ctx, "submitpackage", vec![hexes]);
    assert_eq!(
        sub["tx-results"][unk_child.compute_wtxid().to_string()]["error"],
        "bad-txns-inputs-missingorspent"
    );

    // 4. Confirmed tx (even once all outputs are spent) stays txn-already-known.
    let (_, mut tx) = spend_generated_coinbase(&ctx, 1, 50_0000_0000 - 1_000, spk());
    let half = tx.output[0].value / 2;
    tx.output[0].value -= half;
    tx.output.push(bitcoin::TxOut {
        value: half,
        script_pubkey: spk(),
    });
    for sent in [&tx, &child_of(&tx, 1_000)] {
        rpc_ok(&ctx, "sendrawtransaction", vec![json!(hex(sent))]);
    }
    gen_one(&ctx);
    let mut child = child_of(&tx, 1_000);
    child.input[0].previous_output.vout = 1;
    child.output[0].value = half - Amount::from_sat(1_000);
    let params = vec![json!([hex(&tx), hex(&child)])];
    assert_eq!(
        dispatch(&ctx, "testmempoolaccept", params.clone()).unwrap()[0]["reject-reason"],
        "txn-already-known"
    );
    let sub = dispatch(&ctx, "submitpackage", params).unwrap();
    assert_eq!(
        sub["tx-results"][tx.compute_wtxid().to_string()]["error"],
        "txn-already-known"
    );
    assert!(ctx.mempool.contains(&child.compute_txid()));
    gen_one(&ctx);
    assert_eq!(
        rpc_ok(&ctx, "testmempoolaccept", vec![json!([hex(&tx)])])[0]["reject-reason"],
        "txn-already-known"
    );
}

/// Neighborhood of service bit names, addpeeraddress port, REST hex, and
/// local-miner gate. getpeerinfo already lists named services.
#[test]
#[allow(clippy::cognitive_complexity)] // one RPC surface, many method arms
fn rpc_surface_neighborhood_units() {
    use rbitcoin_rpc::methods::mine::allow_local_miner;
    use rbitcoin_rpc::methods::net::services_names;
    use rbitcoin_rpc::methods::rest::{dispatch_rest, hex_body, rpc_to_rest, MAX_GETUTXOS};
    use rbitcoin_rpc::server::{parse_jsonrpc_ver, JsonRpcVer};

    assert_eq!(services_names(8), vec!["WITNESS"]);
    assert_eq!(services_names(64), vec!["COMPACT_FILTERS"]);
    assert_eq!(services_names(0x800), vec!["P2P_V2"]);
    assert!(services_names(1 | 8 | 64 | 0x800).contains(&"WITNESS"));

    let (ctx, _dir) = ctx_empty();
    let over = assert_err_code(
        &ctx,
        "addpeeraddress",
        vec![json!("1.2.3.4"), json!(65536)],
        ERR_INVALID_PARAMS,
    );
    assert!(
        over["message"].as_str().unwrap().contains("out of range"),
        "{over}"
    );
    let max = rpc_ok(&ctx, "addpeeraddress", vec![json!("1.2.3.4"), json!(65535)]);
    assert_eq!(max["success"], json!(true), "{max}");

    let with_nl = hex_body("ab\n");
    assert_eq!(with_nl.body, b"ab\n");
    let added = hex_body("ab");
    assert_eq!(added.body, b"ab\n");

    for code in [ERR_INVALID_PARAMETER, ERR_INVALID_PARAMS, ERR_TYPE_ERROR] {
        let reply = rpc_to_rest(rpc_error(code, "bad"));
        assert_eq!(reply.status, axum::http::StatusCode::BAD_REQUEST, "{code}");
    }
    let not_found = rpc_to_rest(rpc_error(ERR_INVALID_ADDRESS_OR_KEY, "missing"));
    assert_eq!(not_found.status, axum::http::StatusCode::NOT_FOUND);

    assert!(allow_local_miner(&ctx));
    let (mut signet, signet_dir) = ctx_empty();
    signet.network = Network::Signet;
    assert!(
        !allow_local_miner(&signet),
        "signet without an OP_TRUE hub is not a local miner"
    );
    let _ = std::fs::remove_dir_all(&signet_dir);

    let tprv = parse_generateblock_output(&ctx, "wpkh(tprvDEAD/0h/1)").unwrap_err();
    assert!(
        rpc_message(&tprv).contains("Cannot derive script without private keys"),
        "{tprv}"
    );
    let xprv = parse_generateblock_output(&ctx, "wpkh(xprvDEAD/0h/1)").unwrap_err();
    assert!(
        rpc_message(&xprv).contains("Cannot derive script without private keys"),
        "{xprv}"
    );
    let unhardened = parse_generateblock_output(&ctx, "wpkh(tprvDEAD/0/1)").unwrap_err();
    assert!(
        rpc_message(&unhardened).contains("Invalid address or descriptor"),
        "{unhardened}"
    );

    let genesis = regtest_genesis();
    assert!(submit_reason_is_mutated(&genesis, "bad-txnmrklroot"));
    assert!(submit_reason_is_mutated(&genesis, "bad-txns-duplicate"));
    assert!(!submit_reason_is_mutated(&genesis, "high-hash"));

    let zero = bitcoin::Work::from_be_bytes([0; 32]);
    assert_eq!(work_to_f64(zero), 0.0);
    let mut wbytes = [0u8; 32];
    wbytes[31] = 1;
    assert_eq!(work_to_f64(bitcoin::Work::from_be_bytes(wbytes)), 1.0);
    wbytes[30] = 1;
    assert_eq!(work_to_f64(bitcoin::Work::from_be_bytes(wbytes)), 257.0);

    let empty_pkg = rpc_err(&ctx, "submitpackage", vec![json!([])]);
    assert!(
        rpc_message(&empty_pkg).contains("between 1 and"),
        "{empty_pkg}"
    );
    let over_pkg = rpc_err(&ctx, "submitpackage", vec![json!(vec!["00"; 26])]);
    assert!(
        rpc_message(&over_pkg).contains("between 1 and"),
        "{over_pkg}"
    );
    let at_max_pkg = rpc_err(&ctx, "submitpackage", vec![json!(vec!["00"; 25])]);
    assert!(
        !rpc_message(&at_max_pkg).contains("between 1 and"),
        "{at_max_pkg}"
    );

    match parse_jsonrpc_ver(&json!({"jsonrpc": "2.0"})) {
        Ok(JsonRpcVer::V2) => {}
        Ok(JsonRpcVer::V1) => panic!("2.0 must be V2"),
        Err((code, msg)) => panic!("{code} {msg}"),
    }
    match parse_jsonrpc_ver(&json!({"jsonrpc": "1.0"})) {
        Ok(JsonRpcVer::V1) => {}
        Ok(JsonRpcVer::V2) => panic!("1.0 must be V1"),
        Err((code, msg)) => panic!("{code} {msg}"),
    }
    match parse_jsonrpc_ver(&json!({"jsonrpc": "2.1"})) {
        Err((code, _)) => assert_eq!(code, -32600),
        Ok(JsonRpcVer::V1 | JsonRpcVer::V2) => panic!("2.1 must be rejected"),
    }

    let dummy = "0000000000000000000000000000000000000000000000000000000000000000-0";
    let too_many: Vec<&str> = std::iter::repeat_n(dummy, MAX_GETUTXOS + 1).collect();
    let path = format!("/rest/getutxos/{}.json", too_many.join("/"));
    let reply = dispatch_rest(&ctx, &path, "", &[]);
    assert_eq!(reply.status, axum::http::StatusCode::BAD_REQUEST);
    let at_max: Vec<&str> = std::iter::repeat_n(dummy, MAX_GETUTXOS).collect();
    let path = format!("/rest/getutxos/{}.json", at_max.join("/"));
    let reply = dispatch_rest(&ctx, &path, "", &[]);
    assert!(
        !String::from_utf8_lossy(&reply.body).contains("max outpoints exceeded"),
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
}

/// Submit-reject needle mapping, `network_hash_ps` at the tip, custom
/// signet local-miner gate, and `submitblock` `RPC_IN_WARMUP` during catch-up.
#[test]
fn submit_reject_reason_hashps_signet_gate_and_catch_up_warmup() {
    use rbitcoin_net::NetError;

    // 1. submit_reject_reason needle table.
    for (err, want) in [
        (NetError::Protocol("unknown parent"), "prev-blk-not-found"),
        (NetError::Consensus("BadPrev".into()), "prev-blk-not-found"),
        (
            NetError::Consensus("unexpected previous".into()),
            "prev-blk-not-found",
        ),
        (NetError::Consensus("pow invalid".into()), "high-hash"),
        (NetError::Consensus("InvalidPow".into()), "high-hash"),
        (NetError::Consensus("high-hash".into()), "high-hash"),
    ] {
        assert_eq!(submit_reject_reason(&err), want, "{err:?}");
    }

    // 2. submitblock during catch-up is ERR_IN_WARMUP, then connects; network_hash_ps height -1 is the tip.
    {
        let (ctx, _dir, hub) = ctx_regtest_hub();
        let tip = hub.tip_header().unwrap();
        let b1 = rbitcoin_consensus::mine_regtest_paying(
            tip.block_hash(),
            tip.time + 1,
            1,
            op_true_script(),
            vec![],
        );
        let lease = hub.begin_catch_up_dial();
        hub.catch_up_takes_chain(&lease);
        let e = rpc_err(&ctx, "submitblock", vec![json!(block_hex(&b1))]);
        assert_eq!(e["code"], ERR_IN_WARMUP, "{e}");
        assert_eq!(hub.tip_height(), Some(0));
        drop(lease);
        assert!(rpc_ok(&ctx, "submitblock", vec![json!(block_hex(&b1))]).is_null());
        assert_eq!(hub.tip_height(), Some(1));

        rpc_ok(&ctx, "setmocktime", vec![json!(1_700_000_000)]);
        gen_one(&ctx);
        rpc_ok(&ctx, "setmocktime", vec![json!(1_700_000_100)]);
        gen_one(&ctx);
        let tip = i32::try_from(ctx.query.tip_height().unwrap().0).unwrap();
        let at_tip = network_hash_ps(&ctx, 120, tip).unwrap();
        assert_ne!(at_tip, 0.0);
        assert_eq!(network_hash_ps(&ctx, 120, -1).unwrap(), at_tip);
        assert_ne!(network_hash_ps(&ctx, 1, tip).unwrap(), 0.0);
        let empty = ctx_empty();
        assert_eq!(network_hash_ps(&empty.0, 120, -1).unwrap(), 0.0);

        // Blocks slower than the retarget timespan never retarget.
        let mut params = rbitcoin_consensus::ChainParams::regtest();
        params.btc.pow_target_spacing = params.btc.pow_target_timespan + 1;
        assert_eq!(params.difficulty_adjustment_interval(), 0);
        let (ctx, _dir, _hub) = ctx_regtest_hub_on(params, 300_000_000);
        for time in [1_700_000_000, 1_700_000_100] {
            rpc_ok(&ctx, "setmocktime", vec![json!(time)]);
            gen_one(&ctx);
        }
        let from_genesis = network_hash_ps(&ctx, 2, -1).unwrap();
        assert_ne!(from_genesis, 0.0);
        assert_eq!(network_hash_ps(&ctx, -1, -1).unwrap(), from_genesis);
    }

    // 3. Signet local-miner gate requires OP_TRUE challenge and Signet network.
    {
        let challenge = op_true_script();
        let params = rbitcoin_consensus::ChainParams::custom_signet(challenge, 60).unwrap();
        let (mut ctx, _dir, _hub) = ctx_regtest_hub_on(params, 300_000_000);
        ctx.network = Network::Testnet5;
        assert!(!allow_local_miner(&ctx));
        ctx.network = Network::Signet;
        assert!(allow_local_miner(&ctx));
    }
}

/// Handshaken session with a writer, as `getblockfrompeer` needs.
fn fetch_peer(
    hub: &Arc<rbitcoin_net::PeerHub>,
    services: bitcoin::p2p::ServiceFlags,
) -> (
    Arc<rbitcoin_net::LivePeer>,
    rbitcoin_net::send_queue::PeerOutRx,
) {
    use rbitcoin_net::PeerConnType;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18444);
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18445);
    let mut ver = test_version(0, 0);
    ver.services = services;
    let p = hub.register(addr, bind, &ver, false, PeerConnType::BlockRelay);
    p.mark_handshake_complete();
    p.mark_tip_follow();
    let (_tx, rx) = p.open_out();
    (p, rx)
}

/// A block one past the tip whose header is stored and whose body is not.
fn header_only_child(ctx: &RpcContext, chain: &rbitcoin_net::ChainHub) -> bitcoin::Block {
    let b = rbitcoin_consensus::mine_regtest_paying(
        chain.tip_hash().unwrap(),
        chain.tip_header().unwrap().time + 60,
        chain.tip_height().unwrap() + 1,
        ScriptBuf::from_bytes(vec![0x51]),
        vec![],
    );
    dispatch(ctx, "submitheader", vec![json!(block_hex(&b))]).unwrap();
    b
}

#[test]
fn getblockfrompeer_queues_one_ask_for_a_header_only_block() {
    use bitcoin::p2p::ServiceFlags;
    let (mut ctx, dir, chain) = ctx_regtest_hub();
    let peers = rbitcoin_net::PeerHub::new();
    let (p, mut rx) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    ctx.peers = Arc::clone(&peers);
    let b = header_only_child(&ctx, &chain);
    let hash = b.block_hash().to_string();

    let before = dispatch(&ctx, "getblock", vec![json!(hash)]).unwrap_err();
    assert_eq!(
        rpc_message(&before),
        "Block not available (not fully downloaded)"
    );
    let r = dispatch(&ctx, "getblockfrompeer", vec![json!(hash), json!(p.id)]).unwrap();
    assert_eq!(r, json!({}));
    // A tight loop does not stack asks.
    for _ in 0..50 {
        dispatch(&ctx, "getblockfrompeer", vec![json!(hash), json!(p.id)]).unwrap();
    }
    assert_eq!(p.take_block_fetches(), vec![b.block_hash()]);
    assert!(
        rx.try_recv().is_err(),
        "the RPC only queues; the session heartbeat writes getdata"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn getblockfrompeer_errors_match_core_and_queue_nothing() {
    use bitcoin::p2p::ServiceFlags;
    let (mut ctx, dir, chain) = ctx_regtest_hub();
    let peers = rbitcoin_net::PeerHub::new();
    let (p, _rx) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    ctx.peers = Arc::clone(&peers);

    let unknown = "11".repeat(32);
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(unknown), json!(p.id)]).unwrap_err();
    assert_eq!(e["code"], json!(ERR_MISC));
    assert_eq!(rpc_message(&e), "Block header missing");

    let genesis = chain.tip_hash().unwrap().to_string();
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(genesis), json!(p.id)]).unwrap_err();
    assert_eq!(e["code"], json!(ERR_MISC));
    assert_eq!(rpc_message(&e), "Block already downloaded");

    let b = header_only_child(&ctx, &chain);
    let hash = b.block_hash().to_string();
    for bad in [json!(p.id + 1), json!(-1)] {
        let e = dispatch(&ctx, "getblockfrompeer", vec![json!(hash), bad]).unwrap_err();
        assert_eq!(e["code"], json!(ERR_MISC));
        assert_eq!(rpc_message(&e), "Peer does not exist");
    }
    assert!(p.take_block_fetches().is_empty(), "no error path queues");

    peers.disconnect_id(p.id);
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(hash), json!(p.id)]).unwrap_err();
    assert_eq!(rpc_message(&e), "Peer does not exist", "a leaving peer");
    assert!(p.take_block_fetches().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn getblockfrompeer_refuses_pre_segwit_and_writerless_peers() {
    use bitcoin::p2p::ServiceFlags;
    let (mut ctx, dir, chain) = ctx_regtest_hub();
    let peers = rbitcoin_net::PeerHub::new();
    let (legacy, _rx) = fetch_peer(&peers, ServiceFlags::NETWORK);
    ctx.peers = Arc::clone(&peers);
    let hash = header_only_child(&ctx, &chain).block_hash().to_string();
    let e = dispatch(
        &ctx,
        "getblockfrompeer",
        vec![json!(hash), json!(legacy.id)],
    )
    .unwrap_err();
    assert_eq!(rpc_message(&e), "Pre-SegWit peer");

    let (quiet, _rx2) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    quiet.clear_out_tx();
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(hash), json!(quiet.id)]).unwrap_err();
    assert_eq!(rpc_message(&e), "Peer not fully connected");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A three-block regtest chain under `--prune-seqsigwit` with height 1
/// pruned and height 2 in the keep window, its keep file on disk.
fn pruned_pin_chain(ctx: &RpcContext) -> [String; 3] {
    rpc_ok(ctx, "generate", vec![json!(2)]);
    let hashes = [0, 1, 2].map(|h| {
        rpc_ok(ctx, "getblockhash", vec![json!(h)])
            .as_str()
            .unwrap()
            .to_string()
    });
    let fk = ctx.query.block_tx_fks(Height(2)).unwrap()[0];
    let tx = ctx.query.get_tx(fk).unwrap();
    let ins = vec![ctx.query.tx_input_at_fk(fk, &tx, 0).unwrap()];
    ctx.query.set_pruneheight(Some(Height(1))).unwrap();
    ctx.query
        .persist_seqsigwit_spill_height(Height(2), &[(fk, ins.as_slice())])
        .unwrap();
    hashes
}

/// In the keep window a call pins the height's keep file: `{}`, no
/// `getdata`, and the next call is `Block already downloaded`. After
/// `unpinseqsigwit` the height pins again.
#[test]
fn getblockfrompeer_pins_an_in_window_height_without_a_fetch() {
    use bitcoin::p2p::ServiceFlags;
    let (mut ctx, dir, chain) = ctx_regtest_hub();
    let peers = rbitcoin_net::PeerHub::new();
    let (p, _rx) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    ctx.peers = Arc::clone(&peers);
    let [_, _, h2] = pruned_pin_chain(&ctx);
    let call = |ctx: &RpcContext| dispatch(ctx, "getblockfrompeer", vec![json!(h2), json!(p.id)]);

    // The peer is still checked first.
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(h2), json!(p.id + 9)]).unwrap_err();
    assert_eq!(rpc_message(&e), "Peer does not exist");
    assert!(!ctx.query.seqsigwit_pin_contains(2));

    assert_eq!(call(&ctx).unwrap(), json!({}));
    assert!(ctx.query.seqsigwit_pin_contains(2));
    assert!(
        p.take_block_fetches().is_empty(),
        "an in-window pin fetches nothing"
    );
    let again = call(&ctx).unwrap_err();
    assert_eq!(again["code"], json!(ERR_MISC));
    assert_eq!(rpc_message(&again), "Block already downloaded");
    assert_eq!(rpc_ok0(&ctx, "listseqsigwitpins"), json!([h2]));

    let epoch = chain.seqsigwit_unpin_epoch(2);
    let e = dispatch(&ctx, "unpinseqsigwit", vec![json!("1")]).unwrap_err();
    assert_eq!(rpc_message(&e), "Seqsigwit pin not found");
    assert_eq!(
        chain.seqsigwit_unpin_epoch(1),
        0,
        "an unpin that removes nothing starts no epoch"
    );
    rpc_ok(&ctx, "unpinseqsigwit", vec![json!(h2)]);
    assert!(
        chain.seqsigwit_unpin_epoch(2) > epoch,
        "an unpin starts a new restore epoch for its height"
    );
    assert_eq!(chain.seqsigwit_unpin_epoch(1), 0, "and only its height");
    assert!(!ctx.query.seqsigwit_pin_contains(2));
    assert_eq!(call(&ctx).unwrap(), json!({}), "unpin then pin again");
    assert!(ctx.query.seqsigwit_pin_contains(2));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Below the keep window a call queues one fetch for the restore; 50
/// repeats while it is pending queue nothing more. Once that ask is gone the
/// peer is asked again, and naming another peer moves the restore to it.
/// Prune off, a stored body is `Block already downloaded`.
#[test]
fn getblockfrompeer_queues_one_restore_fetch_below_the_window() {
    use bitcoin::hashes::Hash;
    use bitcoin::p2p::ServiceFlags;
    let (mut ctx, dir, chain) = ctx_regtest_hub();
    let peers = rbitcoin_net::PeerHub::new();
    let (p, _rx) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    ctx.peers = Arc::clone(&peers);
    let [_, h1, _] = pruned_pin_chain(&ctx);
    let hash = bitcoin::BlockHash::from_byte_array(parse_hash32_display(&h1).unwrap());

    for _ in 0..50 {
        let r = dispatch(&ctx, "getblockfrompeer", vec![json!(h1), json!(p.id)]).unwrap();
        assert_eq!(r, json!({}));
    }
    assert_eq!(p.take_block_fetches(), vec![hash], "one fetch for 50 calls");
    assert_eq!(chain.seqsigwit_restore_reserved(&hash), Some((1, p.id)));
    assert!(
        !ctx.query.seqsigwit_pin_contains(1),
        "pinned only once the body checks out"
    );

    // With no ask left pending, the same peer is asked again.
    let call = |id: u64| dispatch(&ctx, "getblockfrompeer", vec![json!(h1), json!(id)]);
    assert_eq!(call(p.id).unwrap(), json!({}));
    assert!(p.block_fetch_pending(&hash));
    // Naming another peer while p's ask is pending moves the restore there.
    let (p2, _rx2) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    assert_eq!(call(p2.id).unwrap(), json!({}));
    assert_eq!(p2.take_block_fetches(), vec![hash]);
    assert_eq!(chain.seqsigwit_restore_reserved(&hash), Some((1, p2.id)));

    ctx.query.set_pruneheight(None).unwrap();
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(h1), json!(p.id)]).unwrap_err();
    assert_eq!(rpc_message(&e), "Block already downloaded", "prune off");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Under `--prune-seqsigwit`, a block with a Class A body that is no longer
/// on the active chain is `-8`, and nothing is queued.
#[test]
fn getblockfrompeer_refuses_a_block_off_the_active_chain() {
    use bitcoin::p2p::ServiceFlags;
    let (mut ctx, dir, _chain) = ctx_regtest_hub();
    let peers = rbitcoin_net::PeerHub::new();
    let (p, _rx) = fetch_peer(&peers, ServiceFlags::NETWORK | ServiceFlags::WITNESS);
    ctx.peers = Arc::clone(&peers);
    let [_, _, h2] = pruned_pin_chain(&ctx);
    rpc_ok(&ctx, "invalidateblock", vec![json!(h2)]);
    let e = dispatch(&ctx, "getblockfrompeer", vec![json!(h2), json!(p.id)]).unwrap_err();
    assert_eq!(e["code"], json!(ERR_INVALID_PARAMETER), "{e}");
    assert_eq!(rpc_message(&e), "Block is not on the active chain");
    assert!(p.take_block_fetches().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn getblockfrompeer_is_listed_and_has_help() {
    assert!(METHOD_LIST.contains(&"getblockfrompeer"));
    assert!(method_help("getblockfrompeer").starts_with("getblockfrompeer \"blockhash\" peer_id"));
}
