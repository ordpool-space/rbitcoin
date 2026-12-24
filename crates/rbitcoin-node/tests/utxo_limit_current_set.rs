//! Esplora `/address/:addr/utxo` judges `--utxos-limit` by the unspent set
//! at the view, not by the most the script held at any point of its
//! history, read over HTTP with the flags set through the node's own
//! startup path ([`apply_startup_index_mode`] on a config parsed from the
//! command line).
//!
//! Scaled fixture: `--utxos-limit 3` and a `--max-sh-creates` below the
//! script's transactions, so the script is above the cap and, with
//! `--sh-unspent`, answered from its kept sets. There four more outputs are
//! paid and spent first: the cap, and with it a read's page budget, is then
//! large enough for the few pages each answer reads.
//! The script is paid one output in each of blocks 1 to 4 (four unspent,
//! one more than the limit) and block 5 spends three of them (one left).
//! The reads come with the peak above the kept sets' anchors (the read
//! folds over it), with the peak below them (the seed folds over it), at
//! a set of four (over the limit), and at a set of three (at the limit).

use rbitcoin_node::cli::{operator_config_from_args, OperatorArgs};
use rbitcoin_node::config::{NodeConfig, NodeEnv};
use rbitcoin_node::run::apply_startup_index_mode;
use rbitcoin_primitives::{hex_encode, Fk, Height};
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
    txid[31] = 0xd8;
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
        script_sig: vec![h as u8, (h >> 8) as u8, 0x01],
        witness: vec![],
    }
}

/// A script no read asks for: the coinbases and the spends pay it.
const ELSEWHERE: &[u8] = &[0x51];

fn coinbase(h: u32) -> TxApply {
    let mut t = tx(
        0xc0,
        vec![coinbase_input(h)],
        vec![OutputRecord::unspent(50_0000_0000, ELSEWHERE.to_vec())],
    );
    t.tx.txid[1..5].copy_from_slice(&h.to_le_bytes());
    t
}

/// `n` outputs to `spk`, valued `value`, `value + 1`, ...
fn pays(tag: u8, n: u32, value: u64, spk: &[u8]) -> TxApply {
    tx(
        tag,
        vec![coinbase_input(1000 + u32::from(tag))],
        (0..n)
            .map(|v| OutputRecord::unspent(value + u64::from(v), spk.to_vec()))
            .collect(),
    )
}

/// The best chain, built one block at a time.
struct Chain {
    q: Arc<Query>,
    prev: Fk,
    parent: Option<[u8; 32]>,
    height: u32,
}

impl Chain {
    fn block(&mut self, mut txs: Vec<TxApply>) {
        txs.insert(0, coinbase(self.height));
        let ids: Vec<[u8; 32]> = txs.iter().map(|t| t.tx.txid).collect();
        let hd = header(self.height, self.prev, self.parent, &ids);
        self.prev = self
            .q
            .connect_block(Height(self.height), &hd, &txs)
            .unwrap();
        self.parent = Some(hd.hash);
        self.height += 1;
        // The tip-follow worker's part: the block's scripthash rows.
        self.q.apply_sh_pending().unwrap();
    }

    fn quiet(&mut self, n: u32) {
        for _ in 0..n {
            self.block(Vec::new());
        }
    }

    /// A transaction spending `outs` that pays [`ELSEWHERE`].
    fn spend(&self, tag: u8, outs: &[([u8; 32], u32)]) -> TxApply {
        let inputs = outs
            .iter()
            .map(|&(t, vout)| InputRecord {
                prev_txid: t,
                parent: rbitcoin_store::InputParent::Prevout {
                    create_fk: self.q.tx_fk_by_txid(&t).unwrap().unwrap(),
                    vout,
                },
                sequence: u32::MAX,
                script_sig: vec![],
                witness: vec![],
            })
            .collect();
        tx(
            tag,
            inputs,
            vec![OutputRecord::unspent(1_000, ELSEWHERE.to_vec())],
        )
    }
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
/// scan and backfill, and the totals and unspent seed queues, drained.
fn run_workers(q: &Query, spend_index: bool) {
    if spend_index {
        let stop = std::sync::atomic::AtomicBool::new(false);
        q.sh_spend_activate(Default::default(), &stop).unwrap();
        let mut pacer = rbitcoin_query::sh_spend_backfill::ProcPacer::new(&stop);
        q.sh_spend_backfill_round(Default::default(), &mut pacer);
    }
    while q.sh_totals_wait(std::time::Duration::ZERO) {
        q.sh_totals_seed_next(Default::default(), &mut NoPace)
            .unwrap();
    }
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

/// Display hex of a txid (reversed bytes), as Esplora writes it.
fn txid_hex(t: &[u8; 32]) -> String {
    let mut d = *t;
    d.reverse();
    hex_encode(d)
}

/// `(txid, vout, value)` of each coin, sorted.
type Coins = Vec<(String, u64, u64)>;

/// A `/utxo` answer as its coins; the status and body when it is not a
/// list.
fn coins(st: u16, body: &str) -> Result<Coins, (u16, String)> {
    if st != 200 {
        return Err((st, body.to_string()));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|_| (st, body.to_string()))?;
    let mut out: Vec<_> = v
        .as_array()
        .ok_or((st, body.to_string()))?
        .iter()
        .map(|u| {
            (
                u["txid"].as_str().unwrap().to_string(),
                u["vout"].as_u64().unwrap(),
                u["value"].as_u64().unwrap(),
            )
        })
        .collect();
    out.sort();
    Ok(out)
}

const TOO_MANY: &str =
    "Too many unspent transaction outputs (>3). Contact support to raise limits.";

/// The script's scaled flags: limit 3, heavy bound 1 (below the cap each
/// test adds).
const SCALED: &[&str] = &[
    "--sh-index",
    "--peer-mempool-sync",
    "--utxos-limit",
    "3",
    "--heavy-sh-creates",
    "1",
];

/// Each read's answer, by the step it was made at.
struct Reads {
    /// After block 5: the peak of four lies above the anchor.
    peak_above_anchor: Result<Coins, (u16, String)>,
    /// Eight blocks later: the peak lies below the anchor.
    peak_below_anchor: Result<Coins, (u16, String)>,
    /// Three more outputs paid: four unspent.
    over_limit: Result<Coins, (u16, String)>,
    /// One of them spent: three unspent, the limit.
    at_limit: Result<Coins, (u16, String)>,
    /// Eight blocks later: the set of four lies below the anchor.
    at_limit_seeded: Result<Coins, (u16, String)>,
    /// The coins the script holds after block 5, with the three more
    /// outputs paid, and after the last spend.
    want_one: Coins,
    want_four: Coins,
    want_three: Coins,
}

/// The reads with `flags`, after `spent` outputs paid in one block and
/// spent in the next. "Block 1" to "block 5" follow these.
async fn observe(label: &str, flags: &[&str], spent: u8) -> Reads {
    let (addr, spk) = regtest_p2wpkh(7);
    let spk = spk.as_bytes().to_vec();
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    let q = Arc::new(q);
    let mut c = Chain {
        q: Arc::clone(&q),
        prev: Fk::NULL,
        parent: None,
        height: 0,
    };
    c.block(Vec::new());
    if spent > 0 {
        let early: Vec<_> = (0..spent).map(|i| pays(0x50 + i, 1, 500, &spk)).collect();
        let outs: Vec<_> = early.iter().map(|p| (p.tx.txid, 0)).collect();
        c.block(early);
        let spend = c.spend(0x32, &outs);
        c.block(vec![spend]);
        // The first set is kept 6 blocks below the tip: where they are spent.
        c.quiet(1);
    }
    let mut paid = Vec::new();
    for i in 0..4u8 {
        let p = pays(0x10 + i, 1, 1_000 + u64::from(i), &spk);
        paid.push(p.tx.txid);
        c.block(vec![p]);
    }
    let spend = c.spend(0x30, &[(paid[0], 0), (paid[1], 0), (paid[2], 0)]);
    c.block(vec![spend]);
    let want_one = vec![(txid_hex(&paid[3]), 0, 1_003)];

    let cfg = config(flags);
    apply_startup_index_mode(&q, &cfg, 0).unwrap();
    // The node's step after its post-IBD collect: blocks from here on are
    // indexed as they connect.
    q.enter_tip_index_mode();
    let spend_index = cfg.sh_spend_index;
    run_workers(&q, spend_index);

    let mp_dir = dir.join("mp");
    std::fs::create_dir_all(&mp_dir).unwrap();
    let hub = rbitcoin_net::MempoolHub::open(&mp_dir, Arc::clone(&q)).unwrap();
    let ecfg = rbitcoin_esplora::EsploraConfig::with_network(
        "127.0.0.1:0".parse().unwrap(),
        bitcoin::Network::Regtest,
    );
    let handle = rbitcoin_esplora::run_esplora(ecfg, Arc::clone(&q), Some(hub))
        .await
        .expect("listen");
    let route = format!("/address/{addr}/utxo");
    // A read may queue a seed: the workers run, and the read is made again.
    let read = || async {
        let _ = http_get(handle.local_addr, &route).await;
        run_workers(&q, spend_index);
        let (st, body) = http_get(handle.local_addr, &route).await;
        coins(st, &body)
    };

    let peak_above_anchor = read().await;
    c.quiet(8);
    run_workers(&q, spend_index);
    let peak_below_anchor = read().await;

    let more = pays(0x40, 3, 2_000, &spk);
    let more_id = more.tx.txid;
    c.block(vec![more]);
    run_workers(&q, spend_index);
    let over_limit = read().await;

    let spend = c.spend(0x31, &[(more_id, 0)]);
    c.block(vec![spend]);
    run_workers(&q, spend_index);
    let at_limit = read().await;
    let mut want_three = vec![
        (txid_hex(&paid[3]), 0, 1_003),
        (txid_hex(&more_id), 1, 2_001),
        (txid_hex(&more_id), 2, 2_002),
    ];
    want_three.sort();
    let mut want_four = want_three.clone();
    want_four.push((txid_hex(&more_id), 0, 2_000));
    want_four.sort();

    c.quiet(8);
    run_workers(&q, spend_index);
    let at_limit_seeded = read().await;

    eprintln!(
        "=== {label}\n{peak_above_anchor:?}\n{peak_below_anchor:?}\n{over_limit:?}\n{at_limit:?}\n{at_limit_seeded:?}"
    );
    handle.shutdown().await;
    drop(c);
    drop(q);
    let _ = std::fs::remove_dir_all(&dir);
    Reads {
        peak_above_anchor,
        peak_below_anchor,
        over_limit,
        at_limit,
        at_limit_seeded,
        want_one,
        want_four,
        want_three,
    }
}

/// The kept-set configurations: `--sh-unspent` with and without
/// `--sh-totals`. A script whose set once held more than the limit and now
/// holds at most the limit answers its coins; one that holds more answers
/// 400.
#[tokio::test]
async fn utxo_limit_judges_the_current_set_from_the_kept_sets() {
    for (i, (label, extra)) in [
        (
            "spend-index + unspent",
            &["--sh-spend-index", "--sh-unspent"][..],
        ),
        (
            "spend-index + totals + unspent",
            &["--sh-spend-index", "--sh-totals", "--sh-unspent"][..],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let flags = [SCALED, &["--max-sh-creates", "7"], extra].concat();
        let r = observe(&format!("utxo-current-kept-{i}"), &flags, 4).await;
        assert_eq!(
            r.peak_above_anchor,
            Ok(r.want_one.clone()),
            "{label}: peak above the anchor"
        );
        assert_eq!(
            r.peak_below_anchor,
            Ok(r.want_one.clone()),
            "{label}: peak below the anchor"
        );
        assert_eq!(
            r.over_limit,
            Err((400, TOO_MANY.into())),
            "{label}: four unspent"
        );
        assert_eq!(
            r.at_limit,
            Ok(r.want_three.clone()),
            "{label}: three unspent"
        );
        assert_eq!(
            r.at_limit_seeded,
            Ok(r.want_three.clone()),
            "{label}: three unspent, seeded"
        );
    }
}

/// Without `--sh-unspent` a script above `--max-sh-creates` is not read
/// from kept sets: the unpaged join refuses it, and with
/// `--sh-spend-index` the spend-index reader does, whatever its set
/// holds, except that `--sh-totals` answers 400 first from the kept totals
/// when the set at the view is over the limit. At the default cap (10000,
/// rbitcoin's default configuration) the same script is below the cap, the
/// join answers, and `--utxos-limit` does not apply.
#[tokio::test]
async fn utxo_limit_where_no_kept_set_answers() {
    let join = |creates: u32| {
        Err((
            503,
            format!("scripthash join exceeds --max-sh-creates ({creates} creates, cap 2)"),
        ))
    };
    let reader = || {
        Err((
            503,
            "scripthash spend index: page read budget exceeded".to_string(),
        ))
    };
    let too_many = || Err((400, TOO_MANY.to_string()));
    for (i, (label, extra, before, after, over)) in [
        ("no spend-index", &[][..], join(4), join(5), join(5)),
        (
            "spend-index only",
            &["--sh-spend-index"][..],
            reader(),
            reader(),
            reader(),
        ),
        (
            "spend-index + totals",
            &["--sh-spend-index", "--sh-totals"][..],
            reader(),
            reader(),
            too_many(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let flags = [SCALED, &["--max-sh-creates", "2"], extra].concat();
        let r = observe(&format!("utxo-current-join-{i}"), &flags, 0).await;
        assert_eq!(r.peak_above_anchor, before, "{label}: peak above");
        assert_eq!(r.peak_below_anchor, before, "{label}: peak below");
        assert_eq!(r.over_limit, over, "{label}: four unspent");
        assert_eq!(r.at_limit, after, "{label}: at the limit");
        assert_eq!(r.at_limit_seeded, after, "{label}: at the limit, later");
    }
    let defaults = &["--sh-index", "--peer-mempool-sync", "--utxos-limit", "3"];
    let r = observe("utxo-current-default", defaults, 0).await;
    assert_eq!(r.peak_above_anchor, Ok(r.want_one.clone()));
    assert_eq!(r.peak_below_anchor, Ok(r.want_one.clone()));
    assert_eq!(r.at_limit, Ok(r.want_three.clone()));
    assert_eq!(r.at_limit_seeded, Ok(r.want_three.clone()));
    assert_eq!(
        r.over_limit,
        Ok(r.want_four),
        "below the cap the limit does not apply"
    );
}
