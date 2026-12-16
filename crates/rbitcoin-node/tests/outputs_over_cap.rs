//! A script paid by fewer transactions than `--max-sh-creates` but by more
//! outputs than it, read over every Esplora route the ordpool backend
//! proxies, with the cap and the scripthash features set through the node's
//! own startup path ([`apply_startup_index_mode`] on a config parsed from
//! the command line).
//!
//! Scaled fixture: cap 3, so the unpaged outputs bound
//! ([`sh_outputs_bound`]) is 6. `over` is paid by two transactions
//! with two outputs each (2 creates, 4 outputs, past the cap and within the
//! bound); `at` by two transactions with two and one outputs (2 creates, 3
//! outputs, exactly the cap); `edge` by three transactions with three, two
//! and one outputs (3 creates, at the cap, and 6 outputs, exactly the
//! bound); `past` by three transactions with three, three and one outputs
//! (3 creates and 7 outputs, one past the bound). One later transaction spends the first output of `over` and
//! `at`. The coinbase script `OP_TRUE` is paid by four coinbases (4
//! creates, above the cap) and shows which scripts `--sh-totals` keeps.

use rbitcoin_node::cli::{operator_config_from_args, OperatorArgs};
use rbitcoin_node::config::{NodeConfig, NodeEnv};
use rbitcoin_node::run::apply_startup_index_mode;
use rbitcoin_primitives::{hex_encode, Fk, Height};
use rbitcoin_query::scripthash::sh_outputs_bound;
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::{Query, TxApply};
use rbitcoin_store::{HeaderRecord, InputRecord, OutputRecord, TxRecord};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn config(extra: &[&str]) -> NodeConfig {
    let mut args = vec!["rbitcoin-node", "--network", "regtest"];
    args.extend_from_slice(extra);
    match operator_config_from_args(args, &NodeEnv::default()) {
        Ok(OperatorArgs::Ready { config, .. }) => config,
        other => panic!("expected assembled config, got {other:?}"),
    }
}

fn regtest_p2wpkh(fill: u8) -> (String, bitcoin::ScriptBuf) {
    use bitcoin::key::CompressedPublicKey;
    use bitcoin::secp256k1::{Secp256k1, SecretKey};
    use bitcoin::{Address, Network, PrivateKey};
    let secp = Secp256k1::new();
    let sk = SecretKey::from_slice(&[fill; 32]).expect("sk");
    let pk = PrivateKey::new(sk, Network::Regtest);
    let cpk = CompressedPublicKey::from_private_key(&secp, &pk).expect("cpk");
    let addr = Address::p2wpkh(&cpk, Network::Regtest);
    let spk = addr.script_pubkey();
    (addr.to_string(), spk)
}

fn header(h: u32, prev: Fk, parent: Option<[u8; 32]>, txids: &[[u8; 32]]) -> HeaderRecord {
    let (version, timestamp, bits, nonce) = (1, h + 1, 0x207fffff, h);
    let merkle = rbitcoin_store::merkle_root_from_txids(txids);
    let hash = match parent {
        None => merkle,
        Some(ph) => {
            rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
        }
    };
    HeaderRecord {
        prev_fk: prev,
        version,
        timestamp,
        bits,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    }
}

fn tx(tag: u8, inputs: Vec<InputRecord>, outputs: Vec<OutputRecord>) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0] = tag;
    txid[31] = 0xd7;
    TxApply {
        tx: TxRecord {
            txid,
            version: 2,
            locktime: 0,
            input_count: inputs.len() as u32,
            output_count: outputs.len() as u32,
        },
        inputs,
        outputs,
    }
}

fn coinbase_input(h: u32) -> InputRecord {
    InputRecord {
        prev_txid: [0u8; 32],
        parent: rbitcoin_store::InputParent::Coinbase,
        sequence: u32::MAX,
        script_sig: vec![h as u8, 0x01],
        witness: vec![],
    }
}

fn coinbase(h: u32) -> TxApply {
    let mut t = tx(
        0xc0 + h as u8,
        vec![coinbase_input(h)],
        vec![OutputRecord::unspent(50_0000_0000, vec![0x51])],
    );
    t.tx.txid[1..5].copy_from_slice(&h.to_le_bytes());
    t
}

/// `n` outputs of `value` each to `spk`.
fn pays(tag: u8, n: u32, spk: &[u8]) -> TxApply {
    tx(
        tag,
        vec![coinbase_input(1000 + u32::from(tag))],
        (0..n)
            .map(|v| OutputRecord::unspent(1_000 + u64::from(v), spk.to_vec()))
            .collect(),
    )
}

struct Chain {
    blocks: Vec<Vec<TxApply>>,
}

fn connect(q: &Query, chain: Chain) -> Vec<[u8; 32]> {
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut all = Vec::new();
    for (h, txs) in chain.blocks.into_iter().enumerate() {
        let h = h as u32;
        let ids: Vec<[u8; 32]> = txs.iter().map(|t| t.tx.txid).collect();
        let hd = header(h, prev, parent, &ids);
        prev = q.connect_block(Height(h), &hd, &txs).unwrap();
        parent = Some(hd.hash);
        all.extend(ids);
    }
    all
}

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

/// What the node's background workers do between reads: the spend-index
/// backfill round and the totals and unspent seed queues, drained.
fn run_workers(q: &Query) {
    let stop = std::sync::atomic::AtomicBool::new(false);
    let mut pacer = || -> Box<dyn rbitcoin_query::sh_spend_backfill::ShSpendPacer + '_> {
        Box::new(rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop))
    };
    q.sh_spend_backfill_round(Default::default(), &mut pacer);
    while q
        .sh_totals_seed_next(Default::default(), &mut NoPace)
        .unwrap()
        .is_some()
    {}
    while q
        .sh_unspent_seed_next(Default::default(), &mut NoPace)
        .unwrap()
        .is_some()
    {}
}

async fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text
        .split("\r\n\r\n")
        .nth(1)
        .unwrap_or("")
        .trim()
        .to_string();
    (status, body)
}

/// Production's scripthash flags (`--max-sh-creates` unset there, default
/// 10000) with the cap and heavy bound scaled: cap 3, heavy 1, so the heavy
/// bound stays below the cap as in production.
const PROD: &[&str] = &[
    "--sh-index",
    "--peer-mempool-sync",
    "--utxos-limit",
    "100000",
    "--esplora-reply-bytes",
    "134217728",
    "--max-sh-creates",
    "3",
    "--heavy-sh-creates",
    "1",
];

type Answers = Vec<(String, u16, String)>;

/// What one configuration answered, and what the node kept for the scripts.
struct Observed {
    /// Every route, first read round (before the workers ran again).
    first: Answers,
    /// Every route, second read round.
    second: Answers,
    /// `--sh-totals` kept chain stats for `over` after both rounds.
    over_totals_kept: bool,
    /// `--sh-totals` kept chain stats for the coinbase script.
    tracked_totals_kept: bool,
    /// `over` has an entry in the spend index (`scripthash_spend.keys`).
    over_in_spend_index: bool,
}

/// Build the fixture, start the node's index mode from `flags`, run the
/// workers, and read every route twice (a read may queue a seed; the
/// workers run after each round).
async fn observe(label: &str, flags: &[&str]) -> Observed {
    let (over_addr, over_spk) = regtest_p2wpkh(7);
    let (at_addr, at_spk) = regtest_p2wpkh(9);
    let (edge_addr, edge_spk) = regtest_p2wpkh(10);
    let (past_addr, past_spk) = regtest_p2wpkh(11);
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let a1 = pays(0x11, 2, over_spk.as_bytes());
    let a2 = pays(0x12, 2, over_spk.as_bytes());
    let b1 = pays(0x21, 2, at_spk.as_bytes());
    let b2 = pays(0x22, 1, at_spk.as_bytes());
    let c1 = pays(0x41, 3, past_spk.as_bytes());
    let c2 = pays(0x42, 3, past_spk.as_bytes());
    let c3 = pays(0x43, 1, past_spk.as_bytes());
    let e1 = pays(0x51, 3, edge_spk.as_bytes());
    let e2 = pays(0x52, 2, edge_spk.as_bytes());
    let e3 = pays(0x53, 1, edge_spk.as_bytes());
    let (a1_id, b1_id) = (a1.tx.txid, b1.tx.txid);
    connect(
        &q,
        Chain {
            blocks: vec![
                vec![coinbase(0)],
                vec![coinbase(1), a1, b1, c1, e1],
                vec![coinbase(2), a2, b2, c2, c3, e2, e3],
            ],
        },
    );
    let fk = |t: &[u8; 32]| q.tx_fk_by_txid(t).unwrap().unwrap();
    let spend_in = |t: [u8; 32]| InputRecord {
        prev_txid: t,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: fk(&t),
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    };
    let spend = tx(
        0x31,
        vec![spend_in(a1_id), spend_in(b1_id)],
        vec![OutputRecord::unspent(
            1_500,
            vec![
                0x00, 0x14, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee,
                0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee, 0xee,
            ],
        )],
    );
    let (tip_fk, tip_hd) = q.header_at_height(Height(2)).unwrap().unwrap();
    let ids = [coinbase(3).tx.txid, spend.tx.txid];
    let hd = header(3, tip_fk, Some(tip_hd.hash), &ids);
    q.connect_block(Height(3), &hd, &[coinbase(3), spend])
        .unwrap();

    let cfg = config(flags);
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert_eq!(q.max_sh_creates(), cfg.max_sh_creates);
    if cfg.sh_spend_index {
        let stop = std::sync::atomic::AtomicBool::new(false);
        q.sh_spend_activate(Default::default(), &stop).unwrap();
    }
    run_workers(&q);
    let over_sh = rbitcoin_store::script_hash(over_spk.as_bytes());
    let at_sh = rbitcoin_store::script_hash(at_spk.as_bytes());
    let past_sh = rbitcoin_store::script_hash(past_spk.as_bytes());
    let edge_sh = rbitcoin_store::script_hash(edge_spk.as_bytes());
    let tracked_sh = rbitcoin_store::script_hash(&[0x51]);
    assert_eq!(q.scripthash_create_count(&over_sh).unwrap(), 2);
    assert_eq!(q.scripthash_create_count(&at_sh).unwrap(), 2);
    assert_eq!(q.scripthash_create_count(&past_sh).unwrap(), 3);
    assert_eq!(q.scripthash_create_count(&edge_sh).unwrap(), 3);
    assert_eq!(q.scripthash_create_count(&tracked_sh).unwrap(), 4);

    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let mut ecfg = rbitcoin_esplora::EsploraConfig::with_network(
        "127.0.0.1:0".parse().unwrap(),
        bitcoin::Network::Regtest,
    );
    ecfg.reply_bytes = cfg.esplora_reply_bytes;
    let handle = rbitcoin_esplora::run_esplora(ecfg, Arc::clone(&q), Some(hub))
        .await
        .expect("listen");
    let newest = hex_encode({
        let mut d = ids[1];
        d.reverse();
        d
    });
    let routes = |addr: &str| {
        vec![
            format!("/address/{addr}"),
            format!("/address/{addr}/utxo"),
            format!("/address/{addr}/txs"),
            format!("/address/{addr}/txs?order=asc"),
            format!("/address/{addr}/txs/summary"),
            format!("/address/{addr}/txs/chain"),
            format!("/address/{addr}/txs/chain?order=desc&limit=25&offset=1"),
            format!("/address/{addr}/txs/chain/{newest}"),
            format!("/address/{addr}/txs/chain?order=asc"),
            format!("/address/{addr}/txs/mempool"),
        ]
    };
    let tracked_hex = hex_encode(tracked_sh);
    let mut rounds = Vec::new();
    for _ in 0..2 {
        let mut out = Vec::new();
        let mut all = routes(&over_addr);
        all.extend(routes(&at_addr));
        // The cursor is the spend of `over` and `at`, not in `edge`'s history.
        all.extend(
            routes(&edge_addr)
                .into_iter()
                .filter(|r| !r.contains(&newest)),
        );
        all.extend(PAST_UNPAGED.iter().map(|r| r.replace("PAST", &past_addr)));
        all.push(format!("/scripthash/{tracked_hex}"));
        for r in all {
            let (st, body) = http_get(handle.local_addr, &r).await;
            let name = r
                .replace(&over_addr, "OVER")
                .replace(&at_addr, "AT")
                .replace(&past_addr, "PAST")
                .replace(&edge_addr, "EDGE")
                .replace(&tracked_hex, "TRACKED");
            out.push((name, st, body));
        }
        rounds.push(out);
        run_workers(&q);
    }
    handle.shutdown().await;
    let kept = q.sh_totals.snapshot().records;
    let observed = Observed {
        second: rounds.pop().unwrap(),
        first: rounds.pop().unwrap(),
        over_totals_kept: kept.contains_key(&over_sh),
        tracked_totals_kept: kept.contains_key(&tracked_sh),
        over_in_spend_index: q.sh_spend_history(&over_sh).unwrap().is_some(),
    };
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);
    observed
}

fn print(label: &str, o: &Observed) {
    eprintln!(
        "=== {label} (totals kept: over={}, tracked={}; over in spend index: {})",
        o.over_totals_kept, o.tracked_totals_kept, o.over_in_spend_index
    );
    for ((r, st, body), (_, st1, body1)) in o.second.iter().zip(&o.first) {
        let short: String = body.chars().take(400).collect();
        let first = if (st1, body1) == (st, body) {
            String::new()
        } else {
            format!(
                "  [first round: {st1} {}]",
                body1.chars().take(160).collect::<String>()
            )
        };
        eprintln!("{st} {r}\n    {short}{first}");
    }
}

fn answer<'a>(a: &'a Answers, route: &str) -> (u16, &'a str) {
    let (_, st, body) = a.iter().find(|(r, ..)| r == route).expect(route);
    (*st, body.as_str())
}

/// The routes that read the unpaged join. `over` and `edge` answer them as
/// uncapped; `past` is refused on each in every capped configuration.
const PAST_UNPAGED: &[&str] = &[
    "/address/PAST",
    "/address/PAST/utxo",
    "/address/PAST/txs?order=asc",
    "/address/PAST/txs/chain?order=asc",
];

const REFUSAL: &str = "scripthash join exceeds --max-sh-creates (at least 7 outputs, cap 3)";

#[tokio::test]
async fn outputs_over_cap_below_creates_cap_across_production_configs() {
    let uncapped = [
        &PROD[..6],
        &["--max-sh-creates", "0", "--heavy-sh-creates", "1"],
        &["--sh-spend-index", "--sh-totals", "--sh-unspent"],
    ]
    .concat();
    let reference = observe("outputs-over-cap-ref", &uncapped).await;
    print(
        "prod flags, --max-sh-creates 0 (uncapped reference)",
        &reference,
    );
    for (r, st, body) in &reference.second {
        if r != "/scripthash/TRACKED" {
            assert_eq!(*st, 200, "uncapped {r}: {body}");
        }
    }
    let stats: serde_json::Value =
        serde_json::from_str(answer(&reference.second, "/address/OVER").1).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 4, "{stats}");
    assert_eq!(stats["chain_stats"]["tx_count"], 3, "{stats}");
    let stats: serde_json::Value =
        serde_json::from_str(answer(&reference.second, "/address/PAST").1).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 7, "{stats}");
    assert_eq!(stats["chain_stats"]["tx_count"], 3, "{stats}");
    let stats: serde_json::Value =
        serde_json::from_str(answer(&reference.second, "/address/EDGE").1).unwrap();
    assert_eq!(stats["chain_stats"]["funded_txo_count"], 6, "{stats}");
    assert_eq!(
        sh_outputs_bound(3),
        6,
        "edge is at the bound, past one past it"
    );

    let configs: Vec<(&str, Vec<&str>, bool)> = vec![
        (
            "prod: spend-index + totals + unspent",
            [PROD, &["--sh-spend-index", "--sh-totals", "--sh-unspent"]].concat(),
            true,
        ),
        (
            "spend-index + totals",
            [PROD, &["--sh-spend-index", "--sh-totals"]].concat(),
            true,
        ),
        (
            "spend-index + unspent",
            [PROD, &["--sh-spend-index", "--sh-unspent"]].concat(),
            false,
        ),
        (
            "spend-index only",
            [PROD, &["--sh-spend-index"]].concat(),
            false,
        ),
        (
            "no spend-index, no totals, no unspent",
            PROD.to_vec(),
            false,
        ),
    ];
    for (i, (label, flags, totals)) in configs.iter().enumerate() {
        let o = observe(&format!("outputs-over-cap-{i}"), flags).await;
        print(label, &o);
        let addresses = |a: &Answers| -> Answers {
            a.iter()
                .filter(|(r, ..)| r != "/scripthash/TRACKED")
                .cloned()
                .collect()
        };
        assert_eq!(
            addresses(&o.first),
            addresses(&o.second),
            "{label}: a second round after the workers changes nothing"
        );
        assert!(
            !o.over_totals_kept,
            "{label}: no totals for a script at or below the cap in creates"
        );
        assert!(
            !o.over_in_spend_index,
            "{label}: over is not a spend-index key"
        );
        assert_eq!(
            o.tracked_totals_kept, *totals,
            "{label}: totals kept for the 4-create script"
        );
        for (r, st, body) in &o.second {
            if r == "/scripthash/TRACKED" {
                continue;
            }
            let want = if PAST_UNPAGED.contains(&r.as_str()) {
                (503, REFUSAL)
            } else {
                (200, answer(&reference.second, r).1)
            };
            assert_eq!((*st, body.as_str()), want, "{label} {r}");
        }
    }
}

/// Production's scripthash flags with the cap scaled above the Esplora page
/// limit (25), so a script below the cap in creates can have more creates
/// than one newest page: cap 30, heavy 10 (below the cap, as in
/// production), outputs bound 69.
const PROD_WIDE: &[&str] = &[
    "--sh-index",
    "--peer-mempool-sync",
    "--utxos-limit",
    "100000",
    "--esplora-reply-bytes",
    "134217728",
    "--max-sh-creates",
    "30",
    "--heavy-sh-creates",
    "10",
];

/// The scripts of [`observe_wide`], by route placeholder.
///
/// - `MANY`: 26 creates (more than a newest page, below the cap), 40
///   outputs (past the cap, within the bound).
/// - `MANYEDGE`: 26 creates, 69 outputs (exactly the bound).
/// - `MANYPAST`: 26 creates, 70 outputs (one past the bound).
/// - `WIDE`: one transaction of 31 outputs (past the cap, within the
///   bound), one of them paying the script.
/// - `WIDEPAST`: one transaction of 70 outputs (one past the bound), one of
///   them paying the script.
const WIDE_SCRIPTS: &[(&str, u8)] = &[
    ("MANY", 21),
    ("MANYEDGE", 22),
    ("MANYPAST", 23),
    ("WIDE", 24),
    ("WIDEPAST", 25),
];

/// 26 transactions paying `spk` with `outputs` outputs in all: `threes`
/// of three outputs, `twos` of two, the rest of one. Tags from `tag0` on.
fn many_pays(tag0: u8, threes: u8, twos: u8, spk: &[u8]) -> Vec<TxApply> {
    (0..26u8)
        .map(|i| {
            let n = if i < threes {
                3
            } else if i < threes + twos {
                2
            } else {
                1
            };
            pays(tag0 + i, n, spk)
        })
        .collect()
}

/// One transaction of `n` outputs, the first paying `spk`, the rest a
/// filler script.
fn wide_pay(tag: u8, n: u32, spk: &[u8]) -> TxApply {
    let mut t = pays(
        tag,
        n,
        &[
            0x00, 0x14, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa,
            0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa,
        ],
    );
    t.outputs[0] = OutputRecord::unspent(1_000, spk.to_vec());
    t
}

/// Build the wide fixture, start the node's index mode from `flags`, and
/// read every route of every [`WIDE_SCRIPTS`] script twice, the workers
/// running after each round. Returns the second round; the first must
/// match it.
async fn observe_wide(label: &str, flags: &[&str]) -> Answers {
    let spks: Vec<(String, bitcoin::ScriptBuf)> = WIDE_SCRIPTS
        .iter()
        .map(|(_, fill)| regtest_p2wpkh(*fill))
        .collect();
    let spk = |i: usize| spks[i].1.as_bytes();
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let mut paying = Vec::new();
    paying.extend(many_pays(0x10, 7, 0, spk(0)));
    paying.extend(many_pays(0x30, 21, 1, spk(1)));
    paying.extend(many_pays(0x50, 22, 0, spk(2)));
    paying.push(wide_pay(0x70, 31, spk(3)));
    paying.push(wide_pay(0x71, 70, spk(4)));
    let mut blocks = vec![vec![coinbase(0)]];
    for (h, chunk) in paying.chunks(8).enumerate() {
        let mut block = vec![coinbase(h as u32 + 1)];
        block.extend(chunk.iter().cloned());
        blocks.push(block);
    }
    connect(&q, Chain { blocks });
    let want = [(26, 40), (26, 69), (26, 70), (1, 1), (1, 1)];
    for (i, (creates, _)) in want.iter().enumerate() {
        let sh = rbitcoin_store::script_hash(spk(i));
        assert_eq!(
            q.scripthash_create_count(&sh).unwrap(),
            *creates,
            "{}",
            WIDE_SCRIPTS[i].0
        );
    }

    let cfg = config(flags);
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert_eq!(q.max_sh_creates(), cfg.max_sh_creates);
    if cfg.sh_spend_index {
        let stop = std::sync::atomic::AtomicBool::new(false);
        q.sh_spend_activate(Default::default(), &stop).unwrap();
    }
    run_workers(&q);
    let q = Arc::new(q);
    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let mut ecfg = rbitcoin_esplora::EsploraConfig::with_network(
        "127.0.0.1:0".parse().unwrap(),
        bitcoin::Network::Regtest,
    );
    ecfg.reply_bytes = cfg.esplora_reply_bytes;
    let handle = rbitcoin_esplora::run_esplora(ecfg, Arc::clone(&q), Some(hub))
        .await
        .expect("listen");
    let mut rounds = Vec::new();
    for _ in 0..2 {
        let mut out = Vec::new();
        for (i, (name, _)) in WIDE_SCRIPTS.iter().enumerate() {
            let addr = &spks[i].0;
            for r in WIDE_ROUTES {
                let path = r.replace("ADDR", addr);
                let (st, body) = http_get(handle.local_addr, &path).await;
                out.push((r.replace("ADDR", name), st, body));
            }
        }
        rounds.push(out);
        run_workers(&q);
    }
    handle.shutdown().await;
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);
    let second = rounds.pop().unwrap();
    assert_eq!(
        rounds.pop().unwrap(),
        second,
        "{label}: a second round changes nothing"
    );
    second
}

/// Every route the ordpool backend proxies for an address, but the cursor
/// page (its cursor would be one of the script's own transactions).
const WIDE_ROUTES: &[&str] = &[
    "/address/ADDR",
    "/address/ADDR/utxo",
    "/address/ADDR/txs",
    "/address/ADDR/txs?order=asc",
    "/address/ADDR/txs/summary",
    "/address/ADDR/txs/chain",
    "/address/ADDR/txs/chain?order=desc&limit=25&offset=1",
    "/address/ADDR/txs/chain?order=asc",
    "/address/ADDR/txs/mempool",
];

/// A script below the cap in creates but with more creates than a newest
/// page, and a script paid by one transaction with more outputs than the
/// cap, across the production configurations. Within the outputs bound
/// both answer every route as the uncapped node does, the newest pages
/// included (a newest page of a script with more creates than the page
/// reads every create and counts its outputs as an unpaged read does).
/// One output past the bound, the routes that read every create or decode
/// the wide transaction are 503 with the bound's text; `/txs/mempool`, and
/// for `MANYPAST` the pages that hold all its creates (the offset page, the
/// newest `/txs` and `/txs/summary`), answer as uncapped.
#[tokio::test]
async fn outputs_bound_on_newest_pages_and_wide_transactions_across_production_configs() {
    assert_eq!(sh_outputs_bound(30), 69);
    let uncapped = [
        &PROD_WIDE[..6],
        &["--max-sh-creates", "0", "--heavy-sh-creates", "10"],
        &["--sh-spend-index", "--sh-totals", "--sh-unspent"],
    ]
    .concat();
    let reference = observe_wide("outputs-wide-ref", &uncapped).await;
    for (r, st, body) in &reference {
        eprintln!(
            "ref {st} {r} {}",
            body.chars().take(160).collect::<String>()
        );
        assert_eq!(*st, 200, "uncapped {r}: {body}");
    }
    for (name, funded, txs) in [
        ("MANY", 40, 26),
        ("MANYEDGE", 69, 26),
        ("MANYPAST", 70, 26),
        ("WIDE", 1, 1),
        ("WIDEPAST", 1, 1),
    ] {
        let stats: serde_json::Value =
            serde_json::from_str(answer(&reference, &format!("/address/{name}")).1).unwrap();
        assert_eq!(
            stats["chain_stats"]["funded_txo_count"], funded,
            "{name} {stats}"
        );
        assert_eq!(stats["chain_stats"]["tx_count"], txs, "{name} {stats}");
    }

    let configs: Vec<(&str, Vec<&str>)> = vec![
        (
            "prod: spend-index + totals + unspent",
            [
                PROD_WIDE,
                &["--sh-spend-index", "--sh-totals", "--sh-unspent"],
            ]
            .concat(),
        ),
        (
            "spend-index + totals",
            [PROD_WIDE, &["--sh-spend-index", "--sh-totals"]].concat(),
        ),
        (
            "spend-index + unspent",
            [PROD_WIDE, &["--sh-spend-index", "--sh-unspent"]].concat(),
        ),
        (
            "spend-index only",
            [PROD_WIDE, &["--sh-spend-index"]].concat(),
        ),
        ("no spend-index, no totals, no unspent", PROD_WIDE.to_vec()),
    ];
    for (i, (label, flags)) in configs.iter().enumerate() {
        let o = observe_wide(&format!("outputs-wide-{i}"), flags).await;
        for (r, st, body) in &o {
            eprintln!(
                "{label}: {st} {r} {}",
                body.chars().take(160).collect::<String>()
            );
        }
        for (r, st, body) in &o {
            let want = match wide_refusal(r) {
                Some(text) => (503, text),
                None => (200, answer(&reference, r).1),
            };
            assert_eq!((*st, body.as_str()), want, "{label} {r}");
        }
    }
}

/// The 503 body a capped node answers on `route`, or `None` where it
/// answers as uncapped.
fn wide_refusal(route: &str) -> Option<&'static str> {
    if route.ends_with("/txs/mempool") {
        return None;
    }
    // The offset page reads limit + offset = 26 creates, every one of this
    // script's, so it is a page no longer than its limit and counts only the
    // outputs beyond the first of each transaction: 70 - 26 = 44, within
    // the bound. The newest `/txs` page (50 rows) and `/txs/summary` page
    // (5000 rows) hold all 26 creates the same way.
    let whole_page = route.contains("offset=1")
        || route.ends_with("MANYPAST/txs")
        || route.ends_with("MANYPAST/txs/summary");
    if route.starts_with("/address/MANYPAST") && !whole_page {
        return Some("scripthash join exceeds --max-sh-creates (at least 70 outputs, cap 30)");
    }
    if route.starts_with("/address/WIDEPAST") {
        return Some(
            "scripthash join exceeds --max-sh-creates (a transaction paying the script has 70 outputs, cap 30)",
        );
    }
    None
}
