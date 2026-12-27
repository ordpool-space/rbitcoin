use rbitcoin_consensus::default_milestone_height;
use rbitcoin_node::cli::*;
use rbitcoin_node::config::{ConfApply, NodeConfig, NodeEnv};
use rbitcoin_primitives::Network;
use rbitcoin_store::testutil::TempDir;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::OnceLock;

/// [`NodeEnv::from_lookup`] over literal pairs, matched exactly. The last pair
/// for a name wins.
fn env_of(vars: &[(&str, &str)]) -> Result<NodeEnv, rbitcoin_node::NodeError> {
    NodeEnv::from_lookup(|k| {
        vars.iter()
            .rev()
            .find(|(name, _)| *name == k)
            .map(|(_, v)| OsString::from(v))
    })
}

/// `ExitCode` is not `PartialEq`; compare via `Debug` (stable, sufficient for tests).
fn assert_exit(got: ExitCode, want: ExitCode) {
    assert_eq!(
        format!("{got:?}"),
        format!("{want:?}"),
        "exit code mismatch"
    );
}

fn ready_config<I, T>(args: I) -> NodeConfig
where
    I: IntoIterator<Item = T>,
    T: Into<OsString>,
{
    match operator_config_from_args(args, &NodeEnv::default()) {
        Ok(OperatorArgs::Ready { config, .. }) => config,
        other => panic!("expected assembled config, got {other:?}"),
    }
}

fn ready(extra: &[&str]) -> NodeConfig {
    let mut args = vec!["rbitcoin-node"];
    args.extend_from_slice(extra);
    ready_config(args)
}

fn ready_conf(dir: &Path, name: &str, body: &str, extra: &[&str]) -> NodeConfig {
    let conf = dir.join(name);
    std::fs::write(&conf, body).unwrap();
    let mut args = vec!["rbitcoin-node", "--conf", conf.to_str().unwrap()];
    args.extend_from_slice(extra);
    ready_config(args)
}

fn assert_cli_exit2(extra: &[&str]) {
    let mut args = vec!["rbitcoin-node"];
    args.extend_from_slice(extra);
    match operator_config_from_args(args, &NodeEnv::default()) {
        Err(code) => assert_exit(code, ExitCode::from(2)),
        Ok(other) => panic!("{extra:?} assembled: {other:?}"),
    }
}

fn assert_kv_err(c: &mut NodeConfig, cases: &[(&str, &str, &str)]) {
    for &(k, v, needle) in cases {
        let err = c.apply_kv(k, v).unwrap_err().to_string();
        assert!(err.contains(needle), "{k}={v}: {err}");
    }
}

fn connect_coinbase_range(
    q: &rbitcoin_query::Query,
    heights: std::ops::RangeInclusive<u32>,
    witness_byte: u8,
) {
    use rbitcoin_primitives::{Fk, Height};
    use rbitcoin_query::testutil::{fixture_coinbase_tx, fixture_header, FixtureChain};

    let start = *heights.start();
    let (mut prev_fk, mut parent_hash) = if start == 0 {
        (Fk::NULL, None)
    } else {
        let (fk, rec) = q.header_at_height(Height(start - 1)).unwrap().unwrap();
        (fk, Some(rec.hash))
    };
    for h in heights {
        let mut txid = [0u8; 32];
        txid[0..4].copy_from_slice(&h.to_le_bytes());
        txid[31] = 0xcb;
        let mut ta =
            fixture_coinbase_tx(txid, 1, h.to_le_bytes().to_vec(), 50_0000_0000, vec![0x51]);
        ta.inputs[0].witness = vec![vec![witness_byte]];
        let header = fixture_header(h, h, prev_fk, parent_hash, std::slice::from_ref(&ta));
        parent_hash = Some(header.hash);
        prev_fk = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
}

fn copy_unpruned_288(label: &str) -> (TempDir, rbitcoin_query::Query) {
    use rbitcoin_primitives::Height;

    static TEMPLATE: OnceLock<TempDir> = OnceLock::new();
    let tip = rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS;
    let tpl = TEMPLATE.get_or_init(|| {
        let dir = TempDir::labeled("node-prune-tpl-288").unwrap();
        let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
        q.enter_direct_index_mode_sh(false).unwrap();
        connect_coinbase_range(&q, 0..=tip, 0x11);
        q.join_tip_flush().unwrap();
        assert_eq!(q.tip_height(), Some(Height(tip)));
        q.store().sync_spend_durable(tip).unwrap();
        drop(q);
        dir
    });
    let dir = TempDir::labeled(label).unwrap();
    rbitcoin_store::testutil::copy_store_tree(tpl.path(), dir.path());
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(tip)));
    (dir, q)
}

#[test]
fn blocking_pool_and_cli_listener_external_ip_overrides() {
    assert!((4..=512).contains(&blocking_pool_size()));

    let dir = TempDir::new().unwrap();
    let cfg = ready_conf(
        dir.path(),
        "rbitcoin.conf",
        "listen=127.0.0.1:18333\nlisten=127.0.0.1:18334=onion\n",
        &["--listen=[::1]:28334=onion"],
    );
    assert_eq!(
        cfg.listen.start_p2p_bind(cfg.network),
        Some("[::1]:28334".parse().unwrap())
    );
    assert!(cfg.listen.p2p_bind_addr(cfg.network).is_none() && cfg.listen.p2p_extra.is_empty());

    let cfg = ready_conf(
        dir.path(),
        "ext.conf",
        "external_ip=8.8.8.8:18333\n\
         external_ip=42.42.42.42\n\
         external_ip=8.8.8.8:18334\n\
         external_ip=[::ffff:42.42.42.42]:18335\n",
        &[
            "--external-ip=9.9.9.9:28333",
            "--external-ip=[::ffff:42.42.42.42]:28334",
            "--external-ip=42.42.42.42:28335",
        ],
    );
    assert_eq!(
        cfg.listen.external_endpoints,
        [
            "8.8.8.8:18333",
            "42.42.42.42:28334",
            "42.42.42.42:28335",
            "8.8.8.8:18334",
            "9.9.9.9:28333",
        ]
        .map(|endpoint| endpoint.parse().unwrap())
    );

    use rbitcoin_node::config::P2pListen;
    let p2p: std::net::SocketAddr = "127.0.0.1:18444".parse().unwrap();
    let extra: std::net::SocketAddr = "127.0.0.1:18445".parse().unwrap();
    let v1_extra: std::net::SocketAddr = "127.0.0.1:18446".parse().unwrap();

    for (argv, want_p2p, want_extra) in [
        (
            &[
                "--network=regtest",
                "--net-permission-bind",
                "noban@127.0.0.1:18445",
                "--listen",
                "127.0.0.1:18444",
            ][..],
            P2pListen::Socket(p2p),
            &[extra][..],
        ),
        (
            &[
                "--network=regtest",
                "--net-permission-bind",
                "v1,noban@127.0.0.1:18445",
                "--listen",
                "127.0.0.1:18444",
            ][..],
            P2pListen::Socket(p2p),
            &[extra][..],
        ),
        (
            &[
                "--network=regtest",
                "--net-permission-bind",
                "noban@127.0.0.1:18444",
                "--listen",
                "127.0.0.1:18444",
            ][..],
            P2pListen::Socket(p2p),
            &[][..],
        ),
        (
            &[
                "--network=regtest",
                "--net-permission-bind",
                "noban@127.0.0.1:18445",
                "--no-listen=0",
            ][..],
            P2pListen::Socket(extra),
            &[][..],
        ),
    ] {
        let cfg = ready(argv);
        assert_eq!(cfg.listen.p2p, want_p2p, "{argv:?}");
        assert_eq!(cfg.listen.p2p_extra.as_slice(), want_extra, "{argv:?}");
        assert_eq!(cfg.net_perms.whitebind.len(), 1, "{argv:?}");
        assert!(cfg.validate().is_ok(), "{argv:?}: {:?}", cfg.validate());
    }

    let cfg = ready(&[
        "--network=regtest",
        "--net-permission-bind",
        "noban@127.0.0.1:18444",
        "--listen",
        "127.0.0.1:18444=onion",
    ]);
    assert_eq!(cfg.listen.onion_bind, Some(p2p));
    assert!(cfg.listen.p2p_bind_addr(cfg.network).is_none() && cfg.listen.p2p_extra.is_empty());
    assert!(cfg.validate().is_ok(), "{:?}", cfg.validate());

    let cfg = ready_conf(
        dir.path(),
        "wb.conf",
        "network=regtest\nlisten=127.0.0.1:18333\nnet_permission_bind=noban@127.0.0.1:18445\nnet_permission_bind=v1,noban@127.0.0.1:18446\n",
        &["--listen", "127.0.0.1:18444"],
    );
    assert_eq!(cfg.listen.p2p, P2pListen::Socket(p2p));
    assert_eq!(cfg.listen.p2p_extra, [extra, v1_extra]);
    assert!(cfg.validate().is_ok(), "{:?}", cfg.validate());

    for off in ["--no-listen", "--listen=0"] {
        let cfg = ready(&[
            "--network=regtest",
            "--net-permission-bind",
            "noban@127.0.0.1:18445",
            off,
        ]);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("has no listener"), "{off}: {err}");
    }

    let onion_wb_conf = dir.path().join("onion_wb.conf");
    std::fs::write(
        &onion_wb_conf,
        "network=regtest\nlisten=127.0.0.1:18445=onion\nnet_permission_bind=addr@127.0.0.1:18445\n",
    )
    .unwrap();
    let cfg = ready_config([
        "rbitcoin-node",
        "--conf",
        onion_wb_conf.to_str().unwrap(),
        "--listen=127.0.0.1:18444",
    ]);
    assert_eq!(cfg.listen.onion_bind, Some(extra));
    assert_eq!(cfg.listen.p2p, P2pListen::Socket(p2p));
    assert!(cfg.listen.p2p_extra.is_empty());
    assert!(cfg.validate().is_ok(), "{:?}", cfg.validate());

    for (arg, want_exit) in [
        ("--listen=127.0.0.1:18446=onion", ExitCode::from(2)),
        ("--listen=127.0.0.1:18445", ExitCode::from(1)),
    ] {
        match operator_config_from_args(
            [
                "rbitcoin-node",
                "--conf",
                onion_wb_conf.to_str().unwrap(),
                arg,
            ],
            &NodeEnv::default(),
        ) {
            Err(code) => assert_exit(code, want_exit),
            Ok(other) => panic!("{arg} assembled: {other:?}"),
        }
    }
}

/// What argv and the conf file assemble before `run_node`. The smoke
/// journey (`node_cli_and_surface_smoke`) sees only the exit code and
/// the datadir; these values and the help text are not reported by any
/// running surface, so this is the one place they are read.
#[allow(clippy::cognitive_complexity)] // one operator's conf and argv
#[test]
fn operator_conf_and_argv() {
    use rbitcoin_consensus::Milestone;
    use rbitcoin_node::config::P2pListen;
    let h = operator_usage();
    for flag in [
        "--prefill-compact",
        "--peer-mempool-sync",
        "--peer-mempool-max-mb",
        "--core-zmq-sequence",
        "--limit-cluster-count",
        "--limit-cluster-size",
        "--min-relay-tx-fee",
        "--mempool-expiry",
        "--external-ip",
        "--seed-node",
        "--mock-time",
        "--block-version",
        "--block-min-tx-fee",
        "--bytes-per-sigop",
        "--block-reserved-sigops",
        "--alert-notify",
        "--startup-notify",
        "--test-activation-height",
        "--version-bits-params",
        "--regtest-pow-bits",
        "--regtest-block-time",
        "--regtest-retarget-interval",
        "--rpc-work-queue",
        "--rpc-client-version",
        "--peer-timeout",
        "--blocks-only",
        "--ua-comment",
        "--min-chain-work",
        "--max-tip-age",
        "--check-blocks",
        "--net-permission",
        "--net-permission-bind",
        "--net-permission-relay",
        "--net-permission-force-relay",
        "--signet-block-time",
        "--sh-index",
        "--block-filter-index",
        "--prune-seqsigwit",
        "--prune-seqsigwit-keep-heights",
        "--datadir-hdd",
        "--prune-seqsigwit-ram-threshold-bytes",
        "--sp-tweaks",
        "--sp-tweaks-dust",
        "--esplora-block-template",
        "--electrum-onion",
        "--esplora-onion",
        "--electrum-i2p",
        "--esplora-i2p",
        "--sv2-tp-listen",
        "--sv2-tp-authority-sec",
        "--sv2-tp-authority-sec-file",
        "--sv2-tp-cert-validity",
        "--sv2-tp-stale-grace",
        "--sv2-tp-idle-timeout",
        "--sv2-tp-fee-delta",
        "--sv2-tp-template-interval",
        "--sv2-tp-netgroup-sessions",
        "--rpc",
        "--rpc-listen",
        "--rest",
        "--rpc-socket",
        "--rpc-token-file",
        "--rpc-cookie-file",
        "--rpc-cookie-perms",
        "--proxy",
        "--onion",
        "--proxy-randomize",
        "--no-listen",
        "--no-discover",
        "--discover-from-peers",
        "--listen-onion",
        "--cjdns-reachable",
        "--tor-control",
        "--tor-control-cookie",
        "--tor-control-password",
        "--i2p-sam",
        "--i2p-accept-incoming",
    ] {
        assert!(h.contains(flag), "help must list {flag}");
    }
    for concat in [
        "--shindex",
        "--sptweaks",
        "-shindex",
        "-sptweaks",
        "--pruneseqsigwit",
        "--prefillcompact",
        "--limitclustercount",
        "--limitclustersize",
        "--minrelaytxfee",
        "--mempoolexpiry",
        "--externalip",
        "--seednode",
        "--mocktime",
        "--blockversion",
        "--blockmintxfee",
        "--alertnotify",
        "--startupnotify",
        "--testactivationheight",
        "--regtestpowbits",
        "--regtestblocktime",
        "--regtestretargetinterval",
        "--rpcworkqueue",
        "--checkblocks",
        "--blocksdir",
        "--blocks-dir",
        "--whitelist-relay",
        "--whitelist-forcerelay",
        "--nolisten",
        "--nodiscover",
        "--listenonion",
        "--cjdnsreachable",
        "--torcontrol",
        "--i2psam",
    ] {
        assert!(!h.contains(concat), "help must not advertise {concat}");
    }
    assert!(h.contains("Networks: mainnet|testnet|testnet4|testnet5|signet|regtest."));
    assert!(h.contains("[--signet-block-time SECS]"));
    assert!(matches!(
        operator_config_from_args(["rbitcoin-node", "-V"], &NodeEnv::default()),
        Ok(OperatorArgs::Version)
    ));
    assert!(matches!(
        operator_config_from_args(["rbitcoin-node", "--log-level=off"], &NodeEnv::default()),
        Ok(OperatorArgs::Ready {
            log_level_cli: Some(None),
            ..
        })
    ));

    let omitted = ready(&[]);
    assert_eq!(omitted.network, Network::Mainnet);
    assert_eq!(
        omitted.milestone_height,
        default_milestone_height(Network::Mainnet)
    );
    assert!(omitted.milestone().anchor.is_some());
    assert!(!omitted.milestone().skips_scripts_at(1));
    assert!(!omitted.meets_minimum_chain_work([0; 32]));
    assert!(omitted.prefill_compact);
    assert_eq!(omitted.check_blocks, None);
    assert_eq!(
        omitted.check_blocks_window(),
        rbitcoin_store::VERIFY_TIP_BLOCKS
    );
    assert!(omitted.listen.discover);
    assert_eq!(omitted.listen.p2p, P2pListen::Auto);
    assert_eq!(
        omitted.listen.p2p_bind_addr(Network::Regtest),
        Some("127.0.0.1:18444".parse().unwrap())
    );

    let dir = TempDir::labeled("node-cli").unwrap();
    let cfg = ready_conf(
        dir.path(),
        "rbitcoin.conf",
        "# custom signet\n\
         network=signet\n\
         signet_challenge=51\n\
         signet_block_time=60\n\
         max_inbound=40\n\
         max_outbound=8\n\
         mempool_size_mb=50\n\
         milestone=100\n\
         log_level=debug\n\
         api_log=/tmp/rbitcoin-api.jsonl\n\
         asmap=/tmp/ip_asn.dat\n\
         connect=127.0.0.1:38333\n\
         datadir-cold=/mnt/hdd/rbtc-cold\n",
        &[],
    );
    assert_eq!(cfg.network, Network::Signet);
    let params = cfg.chain_params().unwrap();
    assert_eq!(params.btc.pow_target_spacing, 60);
    assert_eq!(params.signet_challenge.unwrap().as_bytes(), &[0x51]);
    assert_eq!(cfg.listen.max_inbound, 40);
    assert!(cfg.listen.max_inbound_explicit);
    assert_eq!(cfg.listen.max_outbound, 8);
    assert_eq!(cfg.mempool.max_weight, 50_000_000);
    assert_eq!(cfg.milestone_height, 100);
    assert_eq!(cfg.conf_log_level.as_deref(), Some("debug"));
    assert_eq!(
        cfg.api_log.as_deref(),
        Some(Path::new("/tmp/rbitcoin-api.jsonl"))
    );
    assert_eq!(cfg.asmap.as_deref(), Some(Path::new("/tmp/ip_asn.dat")));
    assert_eq!(cfg.listen.connect.len(), 1);
    assert!(cfg.listen.connect_dns.is_empty());
    assert_eq!(
        cfg.datadir.cold.as_deref(),
        Some(Path::new("/mnt/hdd/rbtc-cold"))
    );

    // Bare network lines, and explicit milestone 0 from conf and argv.
    for (bare, net) in [
        ("regtest", Network::Regtest),
        ("signet", Network::Signet),
        ("testnet", Network::Testnet),
        ("testnet4", Network::Testnet4),
        ("testnet5", Network::Testnet5),
    ] {
        let conf = dir.path().join(format!("{bare}.conf"));
        std::fs::write(&conf, format!("{bare}\n; also a comment\n\nno_seeds=1\n")).unwrap();
        let eq = format!("--conf={}", conf.to_str().unwrap());
        let cfg = ready(&[eq.as_str()]);
        assert_eq!(cfg.network, net);
        assert!(!cfg.listen.use_seeds);
        let mut keyed = NodeConfig::default();
        assert_eq!(keyed.apply_kv(bare, "1").unwrap(), ConfApply::Applied);
        assert_eq!(keyed.network, net);
    }
    for cfg in [
        ready_conf(dir.path(), "milestone.conf", "milestone=0\n", &[]),
        ready(&["--milestone", "0"]),
    ] {
        assert_eq!(cfg.network, Network::Mainnet);
        assert_eq!(cfg.milestone(), Milestone::NONE);
    }

    // Conf `sp_tweaks` and `sp_tweaks_dust`, including dust 0 and malformed input.
    let sp_cfg = ready_conf(dir.path(), "sp.conf", "sp_tweaks=1\n", &[]);
    assert!(sp_cfg.sptweaks);
    assert_eq!(
        sp_cfg.sptweaks_dust,
        rbitcoin_electrum::DEFAULT_TWEAKS_MIN_DUST
    );
    sp_cfg.validate().expect("conf sp_tweaks=1");
    for (name, val, want) in [("dust.conf", "546", 546), ("dust0.conf", "0", 0)] {
        let body = format!("sp_tweaks_dust={val}\n");
        assert_eq!(ready_conf(dir.path(), name, &body, &[]).sptweaks_dust, want);
    }
    let bad_dust = dir.path().join("dust-bad.conf");
    std::fs::write(&bad_dust, "sp_tweaks_dust=nope\n").unwrap();
    let err = NodeConfig::default()
        .merge_conf_file(&bad_dust)
        .unwrap_err()
        .to_string();
    assert!(err.contains("sp_tweaks_dust"), "{err}");
    assert_cli_exit2(&["--conf", bad_dust.to_str().unwrap()]);

    // Per-network milestone and minimum-chain-work defaults.
    let explicit = ready(&["--milestone", "840000"]);
    assert!(explicit.milestone().anchor.is_none());
    assert!(explicit.milestone().skips_scripts_at(1));
    for (flag, net, height, anchored, has_min_work) in [
        ("--network=signet", Network::Signet, 0, false, false),
        ("--network=testnet", Network::Testnet, 5_128_859, true, true),
        ("--network=testnet4", Network::Testnet4, 0, false, true),
        ("--network=testnet5", Network::Testnet5, 0, false, false),
    ] {
        let c = ready(&[flag]);
        assert_eq!(c.network, net, "{flag}");
        assert_eq!(c.milestone_height, height, "{flag}");
        assert_eq!(c.milestone().anchor.is_some(), anchored, "{flag}");
        assert!(!c.milestone().skips_scripts_at(1), "{flag}");
        assert_eq!(c.minimum_chain_work.is_some(), has_min_work, "{flag}");
        if net == Network::Testnet4 {
            assert_eq!(
                c.minimum_chain_work,
                rbitcoin_consensus::default_min_chain_work_be(Network::Testnet4)
            );
        }
        if net == Network::Testnet5 {
            assert_eq!(
                c.chain_params().unwrap().genesis_hash,
                rbitcoin_consensus::ChainParams::testnet5().genesis_hash
            );
        }
    }
    assert!(ready(&["--network=signet", "--milestone", "2000000"])
        .milestone()
        .skips_scripts_at(1));
    assert_eq!(
        ready(&["--min-chain-work=0x65"])
            .minimum_chain_work
            .unwrap()[31],
        0x65
    );
    let long_hex = "01234567890123456789012345678901234567890123456789012345678901234";
    assert_kv_err(
        &mut NodeConfig::default(),
        &[("min_chain_work", long_hex, "64 hex digits")],
    );

    // Kebab flags set the knob the conf key of the same name sets.
    let cfg = ready(&[
        "--network",
        "regtest",
        "--sh-index",
        "--sp-tweaks",
        "--sp-tweaks-dust=546",
        "--max-inbound",
        "0",
        "--no-discover",
        "--seed-node",
        "127.0.0.1:8333",
        "--min-relay-tx-fee",
        "0.00001000",
        "--rpc-listen",
        "--electrum-listen",
        "--esplora-listen",
        "--health-listen",
        "--metrics",
    ]);
    assert!(cfg.shindex && cfg.sptweaks && !cfg.listen.discover && cfg.rpc.socket && cfg.metrics);
    assert_eq!(cfg.sptweaks_dust, 546);
    assert_eq!(cfg.listen.max_inbound, 0);
    assert!(cfg.listen.max_inbound_explicit);
    assert_eq!(cfg.listen.seednodes, vec!["127.0.0.1:8333".to_string()]);
    assert_eq!(cfg.mempool.min_relay_fee_btc.as_deref(), Some("0.00001000"));
    assert_cli_exit2(&["--min-relay-tx-fee", "0.00001000abc"]);
    assert_cli_exit2(&["--min-relay-tx-fee", "0.000000009"]);
    assert_cli_exit2(&["--block-min-tx-fee", "0.00001000abc"]);
    assert_cli_exit2(&["--block-min-tx-fee", "0.000000009"]);
    assert_eq!(cfg.rpc.listen, Some("127.0.0.1:18443".parse().unwrap()));
    assert_eq!(cfg.listen.electrum.unwrap().port(), 50001);
    assert_eq!(cfg.listen.health, Some("127.0.0.1:9332".parse().unwrap()));
    match cfg.listen.esplora.unwrap() {
        rbitcoin_esplora::EsploraListen::Tcp(a) => assert_eq!(a.port(), 3000),
        #[cfg(unix)]
        rbitcoin_esplora::EsploraListen::Unix(_) => panic!("default esplora-listen is TCP"),
    }
    #[cfg(unix)]
    match ready(&["--esplora-listen", "/tmp/esplora.sock"])
        .listen
        .esplora
        .unwrap()
    {
        rbitcoin_esplora::EsploraListen::Unix(p) => {
            assert_eq!(p, PathBuf::from("/tmp/esplora.sock"))
        }
        rbitcoin_esplora::EsploraListen::Tcp(_) => panic!("path must be unix"),
    }
    let sock = ready(&["--rpc"]);
    assert!(sock.rpc.socket && sock.rpc.listen.is_none());

    let pruned = ready(&[
        "--prune-seqsigwit",
        "--prune-seqsigwit-ram-threshold-bytes=4096",
    ]);
    assert!(pruned.prune_seqsigwit);
    assert_eq!(pruned.prune_seqsigwit_ram_threshold_bytes, 4096);
    assert_eq!(
        pruned.prune_seqsigwit_keep_heights,
        rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS
    );
    assert_eq!(
        ready(&["--prune-seqsigwit-keep-heights=576"]).prune_seqsigwit_keep_heights,
        576
    );
    assert_cli_exit2(&["--prune-seqsigwit-keep-heights=287"]);
    assert_eq!(
        ready(&["--prune-seqsigwit-keep-heights=20161"]).prune_seqsigwit_keep_heights,
        20161
    );
    assert!(!omitted.datadir_hdd && ready(&["--datadir-hdd"]).datadir_hdd);
    let mut hdd_conf = NodeConfig::default();
    hdd_conf.apply_kv("datadir_hdd", "1").unwrap();
    assert!(hdd_conf.datadir_hdd);

    for (argv, want) in [
        (&["--prefill-compact=0"][..], false),
        (&["--prefill-compact"], true),
        (&["--prefill-compact=1"], true),
    ] {
        assert_eq!(ready(argv).prefill_compact, want, "{argv:?}");
    }
    for (argv, want) in [
        (&[][..], false),
        (&["--peer-mempool-sync"], true),
        (&["--peer-mempool-sync=1"], true),
        (&["--peer-mempool-sync=0"], false),
    ] {
        assert_eq!(ready(argv).peer_mempool_sync, want, "{argv:?}");
    }
    assert_eq!(ready(&[]).core_zmq_sequence, None);
    assert_eq!(
        ready(&["--core-zmq-sequence", "127.0.0.1:28332"]).core_zmq_sequence,
        Some("127.0.0.1:28332".parse().unwrap())
    );
    let mut sync_conf = NodeConfig::default();
    sync_conf.apply_kv("peer_mempool_sync", "1").unwrap();
    assert!(sync_conf.peer_mempool_sync && sync_conf.peer_mempool_max_mb == 300);
    sync_conf.apply_kv("peer_mempool_max_mb", "1000").unwrap();
    assert_eq!(sync_conf.peer_mempool_max_mb, 1000);
    assert!(sync_conf.apply_kv("peer_mempool_max_mb", "0").is_err());
    assert_eq!(
        ready(&["--peer-mempool-max-mb", "500"]).peer_mempool_max_mb,
        500
    );

    for (arg, stored, window) in [
        ("--check-blocks=6", 6, 6),
        ("--check-blocks=0", 0, 0),
        ("--check-blocks=-1", -1, 0),
    ] {
        let cfg = ready(&[arg]);
        assert_eq!(cfg.check_blocks, Some(stored));
        assert_eq!(cfg.check_blocks_window(), window, "{arg}");
    }
    for off in ["--no-listen", "--listen=0"] {
        let cfg = ready(&[off]);
        assert_eq!(cfg.listen.p2p, P2pListen::Off, "{off}");
        assert!(cfg.listen.p2p_bind_addr(Network::Regtest).is_none());
    }
    assert_eq!(
        ready(&["--listen", "127.0.0.1:18445"])
            .listen
            .p2p_bind_addr(Network::Regtest),
        Some("127.0.0.1:18445".parse().unwrap())
    );

    assert_eq!(omitted.mempool.bytes_per_sigop, None);
    for (argv, want) in [
        (&["--bytes-per-sigop", "0"][..], Some(0)),
        (&["--bytes-per-sigop=40"], Some(40)),
    ] {
        assert_eq!(ready(argv).mempool.bytes_per_sigop, want);
    }
    assert_exit(
        cli_main(["rbitcoin-node", "--bytes-per-sigop=x"], NodeEnv::default()),
        ExitCode::from(2),
    );
    for (argv, want) in [
        (&["--block-reserved-sigops", "0"][..], Some(0)),
        (&["--block-reserved-sigops=400"], Some(400)),
    ] {
        assert_eq!(ready(argv).mempool.block_reserved_sigops, want);
    }
    let mut over = ready(&["--block-reserved-sigops", "80001"]);
    assert!(over.validate().is_err());
    over.mempool.block_reserved_sigops = Some(80_000);
    over.validate().expect("consensus maximum is accepted");

    ready(&["--sp-tweaks", "--prune-seqsigwit"])
        .validate()
        .expect("prune and tweaks validate together");
    let mut conf = NodeConfig::default();
    conf.apply_kv("prune_seqsigwit", "1").unwrap();
    conf.apply_kv("sp_tweaks", "1").unwrap();
    conf.validate()
        .expect("conf prune_seqsigwit with sp_tweaks validates");

    // Electrum, Esplora, and `--sh-index` validate independently or together.
    for argv in [
        &["--network", "regtest", "--electrum-listen"][..],
        &["--network", "regtest", "--esplora-listen"],
        &["--network", "regtest", "--sh-index"],
        &["--network", "regtest", "--sh-index", "--electrum-listen"],
        &["--network", "regtest", "--sh-index", "--esplora-listen"],
    ] {
        ready(argv)
            .validate()
            .unwrap_or_else(|e| panic!("{argv:?} must validate: {e}"));
    }

    // Zero is the finite default queue, not an unbounded one.
    let def_wq = Some(rbitcoin_rpc::DEFAULT_RPC_WORK_QUEUE);
    assert_eq!(omitted.rpc.work_queue, def_wq);
    assert_eq!(ready(&["--rpc-work-queue=0"]).rpc.work_queue, def_wq);
    assert_eq!(ready(&["--rpc-work-queue=4"]).rpc.work_queue, Some(4));
    let max = tokio::sync::Semaphore::MAX_PERMITS;
    let most = format!("--rpc-work-queue={max}");
    assert_eq!(ready(&[&most]).rpc.work_queue, Some(max));
    assert_kv_err(
        &mut NodeConfig::default(),
        &[("rpc_work_queue", &(max + 1).to_string(), "at most")],
    );

    // Only the reported integer; 190000 unless an operator raises it.
    assert_eq!(omitted.rpc.client_version, 190_000);
    assert_eq!(
        ready(&["--rpc-client-version=310000"]).rpc.client_version,
        310_000
    );
    let mut refused = NodeConfig::default();
    assert_kv_err(
        &mut refused,
        &[("rpc_client_version", "0", "between 1 and 1000000")],
    );
    assert_eq!(refused.rpc.client_version, 190_000);
    for bad in [
        "--rpc-client-version=0",
        "--rpc-client-version=1000001",
        "--help=1",
        "--smoke=1",
        "--version=1",
    ] {
        assert_cli_exit2(&[bad]);
    }

    // Conf connect/seed/listen survive unrelated CLI flags and are replaced when overridden.
    let replace_dir = TempDir::labeled("node-cli-replace").unwrap();
    let replace_body = "connect=127.0.0.1:18445\n\
                        seed_node=127.0.0.1:8333\n\
                        listen=127.0.0.1:18444\n";
    let kept = ready_conf(
        replace_dir.path(),
        "replace.conf",
        replace_body,
        &["--sh-index"],
    );
    assert_eq!(kept.listen.connect.len(), 1);
    assert_eq!(kept.listen.seednodes, vec!["127.0.0.1:8333".to_string()]);
    assert!(matches!(kept.listen.p2p, P2pListen::Socket(_)));
    let replaced = ready_conf(
        replace_dir.path(),
        "replace.conf",
        replace_body,
        &[
            "--connect=127.0.0.1:18446",
            "--connect=127.0.0.1:18447",
            "--seed-node=127.0.0.1:8334",
            "--seed-node=127.0.0.1:8335",
            "--listen=127.0.0.1:18448",
            "--listen=127.0.0.1:18449",
        ],
    );
    assert_eq!(replaced.listen.connect.len(), 2);
    assert!(!replaced
        .listen
        .connect
        .iter()
        .any(|a| a.to_string() == "127.0.0.1:18445"));
    assert_eq!(
        replaced.listen.seednodes,
        vec!["127.0.0.1:8334".to_string(), "127.0.0.1:8335".to_string()]
    );
    assert_eq!(
        replaced.listen.p2p,
        P2pListen::Socket("127.0.0.1:18448".parse().unwrap())
    );
    assert_eq!(
        replaced.listen.p2p_extra,
        ["127.0.0.1:18449".parse().unwrap()]
    );

    // `rpc=0` turns off every RPC listener of its file, above it or below. A
    // flag still overrides the file.
    let rpc = |body: &str, extra: &[&str]| {
        let rpc = ready_conf(replace_dir.path(), "rpc.conf", body, extra).rpc;
        (rpc.socket, rpc.listen.map(|addr| addr.port()))
    };
    for body in [
        "rpc=0\nrpc_listen=127.0.0.1:18331\n",
        "rpc_listen=127.0.0.1:18331\nrpc=0\n",
        "rpc_listen=\nrpc=0\n",
        "rpc=0\nrpc_socket=/run/rbitcoin/rpc.sock\n",
    ] {
        assert_eq!(rpc(body, &[]), (false, None), "{body}");
        assert_eq!(rpc(body, &["--rpc"]), (true, None), "{body}");
        assert_eq!(
            rpc(body, &["--rpc-listen=127.0.0.1:18332"]),
            (true, Some(18332)),
            "{body}"
        );
    }
    let listening = "rpc=0\nrpc=1\nrpc_listen=127.0.0.1:18331\n";
    assert_eq!(rpc(listening, &[]), (true, Some(18331)));
    assert_eq!(rpc(listening, &["--rpc=0"]), (false, None));
}

/// Numeric, overlay, meta-flag, and `store_read_budget` CLI/conf bounds and
/// defaults (preserving prior settings on refused values).
#[test]
fn cli_and_conf_numeric_and_overlay_flag_bounds() {
    check_numeric_defaults_and_esplora();
    check_sv2_electrum_and_per_source_bounds();
    check_sh_caps_overlay_and_read_budget();
}

fn check_numeric_defaults_and_esplora() {
    use std::time::Duration;

    for flag in [
        "--smoke=1",
        "--help=1",
        "--version=1",
        "--conf=1",
        "--log_level=1",
    ] {
        let args = [OsString::from("rbitcoin-node"), OsString::from(flag)];
        let mut i = 1;
        assert!(parse_cli_flag(&args, &mut i, flag).is_err(), "{flag}");
    }

    let def = ready(&[]);
    assert_eq!(
        (
            def.esplora_max_inflight,
            def.esplora_min_drain_rate,
            def.sv2_tp_idle_timeout,
            def.sv2_tp_netgroup_sessions,
            def.electrum_max_sp_subs,
            def.electrum_idle_timeout,
            def.electrum_max_subs,
        ),
        (
            rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS,
            rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
            Duration::ZERO,
            4,
            rbitcoin_electrum::DEFAULT_MAX_SP_SUBS,
            Duration::from_secs(600),
            rbitcoin_electrum::DEFAULT_MAX_SCRIPTHASH_SUBS,
        )
    );
    assert_eq!(
        (
            def.electrum_max_conn_per_source,
            def.esplora_max_conn_per_source,
            def.wallet_trusted_proxies.is_empty(),
            def.max_sh_creates,
            def.heavy_sh_creates,
            def.esplora_block_template,
            def.store_read_budget,
        ),
        (
            rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
            rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS_PER_SOURCE,
            true,
            rbitcoin_query::DEFAULT_MAX_SH_CREATES,
            rbitcoin_query::DEFAULT_HEAVY_SH_CREATES,
            false,
            None,
        )
    );
    assert!(!def.electrum_onion && !def.esplora_onion && !def.electrum_i2p && !def.esplora_i2p);

    // Esplora inflight and min drain rate.
    assert_eq!(
        ready(&["--esplora-max-inflight", "1024"]).esplora_max_inflight,
        1024
    );
    assert_eq!(ready(&["--esplora-max-inflight=8"]).esplora_max_inflight, 8);
    assert_eq!(
        ready(&["--esplora-min-drain-rate", "4096"]).esplora_min_drain_rate,
        4096
    );
    assert_eq!(
        ready(&["--esplora-min-drain-rate=65536"]).esplora_min_drain_rate,
        65536
    );
    let mut c = NodeConfig::default();
    let over = (tokio::sync::Semaphore::MAX_PERMITS + 1).to_string();
    assert_kv_err(
        &mut c,
        &[
            ("esplora_max_inflight", "0", ">= 1"),
            ("esplora_max_inflight", "nope", "esplora_max_inflight"),
            ("esplora_max_inflight", over.as_str(), "<="),
            (
                "esplora_max_inflight",
                "9999999999999999999",
                "esplora_max_inflight",
            ),
            ("esplora_min_drain_rate", "0", ">= 1"),
            ("esplora_min_drain_rate", "nope", "esplora_min_drain_rate"),
        ],
    );
    assert_eq!(
        (c.esplora_max_inflight, c.esplora_min_drain_rate),
        (
            rbitcoin_electrum::DEFAULT_MAX_CONNECTIONS,
            rbitcoin_esplora::DEFAULT_MIN_DRAIN_RATE,
        ),
        "refused values leave defaults"
    );
}

fn check_sv2_electrum_and_per_source_bounds() {
    use std::time::Duration;
    let mut c = NodeConfig::default();

    // SV2 TP idle timeout and netgroup sessions.
    assert_eq!(
        ready(&["--sv2-tp-idle-timeout", "90"]).sv2_tp_idle_timeout,
        Duration::from_secs(90)
    );
    assert_eq!(
        ready(&["--sv2-tp-idle-timeout=0"]).sv2_tp_idle_timeout,
        Duration::ZERO
    );
    assert_eq!(
        ready(&["--sv2-tp-netgroup-sessions", "8"]).sv2_tp_netgroup_sessions,
        8
    );
    for (flag, bad) in [
        ("--sv2-tp-idle-timeout", "86401"),
        ("--sv2-tp-idle-timeout", "-1"),
        ("--sv2-tp-idle-timeout", "x"),
        ("--sv2-tp-netgroup-sessions", "0"),
        ("--sv2-tp-netgroup-sessions", "9"),
        ("--sv2-tp-netgroup-sessions", "x"),
    ] {
        assert_cli_exit2(&[flag, bad]);
    }

    // Electrum subscriptions and idle timeout.
    assert_eq!(
        ready(&["--electrum-max-sp-subs", "100"]).electrum_max_sp_subs,
        100
    );
    assert_eq!(ready(&["--electrum-max-sp-subs=2"]).electrum_max_sp_subs, 2);
    assert_eq!(
        ready(&["--electrum-idle-timeout", "3600"]).electrum_idle_timeout,
        Duration::from_secs(3600)
    );
    assert_eq!(
        ready(&["--electrum-max-subs", "25000"]).electrum_max_subs,
        25_000
    );
    assert_eq!(ready(&["--electrum-max-subs=5"]).electrum_max_subs, 5);
    c.apply_kv("electrum_max_sp_subs", "40").unwrap();
    c.apply_kv("electrum_idle_timeout", "86400").unwrap();
    assert_kv_err(
        &mut c,
        &[
            ("electrum_max_sp_subs", "0", ">= 1"),
            ("electrum_max_sp_subs", "nope", "electrum_max_sp_subs"),
            ("electrum_idle_timeout", "0", "1 to 86400"),
            ("electrum_idle_timeout", "86401", "1 to 86400"),
            ("electrum_idle_timeout", "nope", "1 to 86400"),
            ("electrum_max_subs", "0", ">= 1"),
            ("electrum_max_subs", "nope", "electrum_max_subs"),
        ],
    );
    assert_eq!(
        (
            c.electrum_max_sp_subs,
            c.electrum_idle_timeout,
            c.electrum_max_subs
        ),
        (
            40,
            Duration::from_secs(86_400),
            rbitcoin_electrum::DEFAULT_MAX_SCRIPTHASH_SUBS
        ),
        "refused values leave prior settings intact"
    );

    // Per-source connection caps and wallet trusted proxies.
    assert_eq!(
        ready(&["--electrum-max-conn-per-source", "4"]).electrum_max_conn_per_source,
        4
    );
    assert_eq!(
        ready(&["--esplora-max-conn-per-source=8"]).esplora_max_conn_per_source,
        8
    );
    assert_eq!(
        ready(&["--electrum-max-conn-per-source=0"]).electrum_max_conn_per_source,
        0
    );
    assert_eq!(
        ready(&[
            "--wallet-trusted-proxy",
            "203.0.113.7",
            "--wallet-trusted-proxy=2001:db8::1",
        ])
        .wallet_trusted_proxies,
        vec![
            "203.0.113.7".parse::<std::net::IpAddr>().unwrap(),
            "2001:db8::1".parse::<std::net::IpAddr>().unwrap(),
        ]
    );
    assert_kv_err(
        &mut c,
        &[
            (
                "electrum_max_conn_per_source",
                "nope",
                "electrum_max_conn_per_source",
            ),
            (
                "esplora_max_conn_per_source",
                "nope",
                "esplora_max_conn_per_source",
            ),
            (
                "electrum_max_conn_per_source",
                "-1",
                "electrum_max_conn_per_source",
            ),
            ("wallet_trusted_proxy", "nope", "wallet_trusted_proxy"),
            (
                "wallet_trusted_proxy",
                "proxy.example",
                "wallet_trusted_proxy",
            ),
        ],
    );
    assert!(c.wallet_trusted_proxies.is_empty());
    for (k, v) in [
        ("electrum_max_conn_per_source", "0"),
        ("esplora_max_conn_per_source", "0"),
        ("wallet_trusted_proxy", "198.51.100.2"),
        ("wallet_trusted_proxy", "2001:db8::2"),
    ] {
        c.apply_kv(k, v).unwrap();
    }
    assert_eq!(
        (
            c.electrum_max_conn_per_source,
            c.esplora_max_conn_per_source,
            c.wallet_trusted_proxies.len()
        ),
        (0, 0, 2)
    );
}

fn check_sh_caps_overlay_and_read_budget() {
    let mut c = NodeConfig::default();
    // SH create caps, block-template switch, and wallet overlay switches.
    assert_eq!(ready(&["--max-sh-creates", "42"]).max_sh_creates, 42);
    assert_eq!(ready(&["--max-sh-creates=9"]).max_sh_creates, 9);
    assert_eq!(ready(&["--heavy-sh-creates", "500"]).heavy_sh_creates, 500);
    assert!(!c.sh_spend_index && !c.sh_totals);
    let spend = ["--sh-index", "--sh-spend-index"];
    assert!(ready(&spend).sh_spend_index);
    assert!(!ready(&["--sh-index", "--sh-spend-index=0"]).sh_spend_index);
    let totals = ["--sh-index", "--sh-spend-index", "--sh-totals"];
    assert!(ready(&totals).sh_totals);
    assert!(!ready(&["--sh-totals=0"]).sh_totals);
    assert!(ready(&["--esplora-block-template"]).esplora_block_template);
    assert!(ready(&["--esplora-block-template=1"]).esplora_block_template);
    assert!(!ready(&["--esplora-block-template=0"]).esplora_block_template);
    for (base, extra, want) in [
        (
            "--tor-control",
            &["--electrum-onion"][..],
            (true, false, false, false),
        ),
        (
            "--tor-control",
            &["--esplora-onion=1"],
            (false, true, false, false),
        ),
        (
            "--i2p-sam",
            &["--electrum-i2p"],
            (false, false, true, false),
        ),
        (
            "--i2p-sam",
            &["--esplora-i2p", "--electrum-i2p=0"],
            (false, false, false, true),
        ),
    ] {
        let mut args = vec![base, "--electrum-listen", "--esplora-listen"];
        args.extend_from_slice(extra);
        let on = ready(&args);
        assert_eq!(
            (
                on.electrum_onion,
                on.esplora_onion,
                on.electrum_i2p,
                on.esplora_i2p
            ),
            want,
            "{args:?}"
        );
    }

    // Store read budget formula and flag.
    for (hdd, cpus, configured, want) in [
        (true, 4, None, 1),
        (true, 4, Some(0), 1),
        (false, 4, None, 3),
        (false, 4, Some(0), 3),
        (false, 1, None, 1),
        (true, 64, Some(8), 8),
        (false, 64, Some(8), 8),
    ] {
        assert_eq!(store_read_budget(hdd, cpus, configured), want);
    }
    assert_eq!(
        ready(&["--store-read-budget", "0"]).store_read_budget,
        Some(0)
    );
    assert_eq!(
        ready(&["--store-read-budget=12"]).store_read_budget,
        Some(12)
    );
    c.apply_kv("store_read_budget", "0").unwrap();
    assert_eq!(c.store_read_budget, Some(0));
    c.apply_kv("store_read_budget", "7").unwrap();
    assert_eq!(c.store_read_budget, Some(7));
    assert_kv_err(
        &mut c,
        &[
            ("store_read_budget", "nope", "store_read_budget"),
            ("store_read_budget", "-3", "store_read_budget"),
        ],
    );
    assert_cli_exit2(&["--store-read-budget=-1"]);
    let h = operator_usage();
    assert!(
        h.contains("--store-read-budget") && h.contains("minimum 1"),
        "{h}"
    );
}

/// Each wallet overlay switch needs its overlay, its listener, and a TCP
/// bind that `127.0.0.1:<port>` reaches, since Tor and SAM forward there.
#[test]
fn wallet_overlay_switches_refuse_what_they_cannot_publish() {
    for (flag, key, listen, listen_key, overlay, overlay_key) in [
        (
            "electrum-onion",
            "electrum_onion",
            "--electrum-listen",
            "electrum_listen",
            "--tor-control",
            "tor_control",
        ),
        (
            "esplora-onion",
            "esplora_onion",
            "--esplora-listen",
            "esplora_listen",
            "--tor-control",
            "tor_control",
        ),
        (
            "electrum-i2p",
            "electrum_i2p",
            "--electrum-listen",
            "electrum_listen",
            "--i2p-sam",
            "i2p_sam",
        ),
        (
            "esplora-i2p",
            "esplora_i2p",
            "--esplora-listen",
            "esplora_listen",
            "--i2p-sam",
            "i2p_sam",
        ),
    ] {
        let mut c = NodeConfig::default();
        c.validate().unwrap();
        c.apply_kv(key, "1").unwrap();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains(&format!("{flag} requires {overlay}")), "{err}");
        c.apply_kv(overlay_key, "").unwrap();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains(&format!("{flag} requires {listen}")), "{err}");
        for unreached in [
            "10.0.0.5:50001",
            "127.0.0.2:50001",
            "[::1]:50001",
            "[::]:50001",
        ] {
            c.apply_kv(listen_key, unreached).unwrap();
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains("not reachable"), "{flag} {unreached}: {err}");
        }
        c.apply_kv(listen_key, "0.0.0.0:50001").unwrap();
        c.validate().unwrap();
        c.apply_kv(listen_key, "").unwrap();
        c.validate().unwrap();
        // Off again, any bind is fine: the switch is the only thing refused.
        c.apply_kv(listen_key, "10.0.0.5:50001").unwrap();
        c.apply_kv(key, "0").unwrap();
        c.validate().unwrap();
    }
    #[cfg(unix)]
    for key in ["esplora_onion", "esplora_i2p"] {
        let mut c = NodeConfig::default();
        c.apply_kv("tor_control", "").unwrap();
        c.apply_kv("i2p_sam", "").unwrap();
        c.apply_kv("esplora_listen", "/run/rbitcoin/esplora.sock")
            .unwrap();
        c.validate().unwrap();
        c.apply_kv(key, "1").unwrap();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("unix socket"), "{key}: {err}");
    }
}

include!("overlay_config_journey.rs");

/// Testnet3 default milestone: Core v32.1 `defaultAssumeValid` at 5_128_859
/// and Core `CTestNetParams` `nMinimumChainWork`, like mainnet's 966_143.
#[test]
fn testnet3_default_milestone_is_anchored() {
    use bitcoin::hashes::Hash;
    let cfg = ready(&["--network", "testnet"]);
    assert_eq!(cfg.network, Network::Testnet);
    let m = cfg.milestone();
    assert_eq!(m.height, 5_128_859);
    let anchor = m.anchor.expect("testnet3 default milestone is anchored");
    assert_eq!(
        anchor.hash.to_string(),
        "00000000b318a3703d14a844c55ef507f4c2fc8f8766e24271fd43c180c51637"
    );
    let mut min_work = [0u8; 32];
    min_work[22..].copy_from_slice(&[0x17, 0xf4, 0x9f, 0x70, 0x21, 0x47, 0xf1, 0x0c, 0x0e, 0xb6]);
    assert_eq!(anchor.min_work_be, min_work);
    assert!(cfg.meets_minimum_chain_work(min_work));
    let mut below = min_work;
    below[31] -= 1;
    assert!(!cfg.meets_minimum_chain_work(below));

    // A chain without the anchor at 5_128_859 runs scripts at any height.
    let block = [0x22u8; 32];
    let other_chain = |h: u32| (h == 100).then_some(block).or(Some([0x33; 32]));
    assert!(!m.skips_scripts_at(100));
    assert!(!m.skips_scripts(100, &block, other_chain));
    let anchored = |h: u32| match h {
        100 => Some(block),
        5_128_859 => Some(anchor.hash.to_byte_array()),
        _ => None,
    };
    assert!(
        m.skips_scripts(100, &block, anchored),
        "the anchor hash is enough; chain work below the floor still skips"
    );

    // Explicit `--milestone HEIGHT` stays height-only.
    let explicit = ready(&["--network", "testnet", "--milestone", "10"]);
    assert_eq!(
        explicit.milestone(),
        rbitcoin_consensus::Milestone::height(10)
    );
}

/// The tip flush can land before the tweak rows. Those spills are still on
/// disk while the prune height lags; startup seals the gap before advancing
/// that height so witnesses are not deleted before indexing.
#[test]
fn restart_seals_a_pruned_tweak_gap_before_the_prune_height_advances() {
    use rbitcoin_primitives::Height;

    let (dir, q) = copy_unpruned_288("node-tweak-gap");
    let genesis_fk = q.header_at_height(Height(0)).unwrap().unwrap().0;
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    q.put_sp_tweaks_block(Height(0), genesis_fk, &[None])
        .unwrap();
    q.set_sptweaks_enabled(false, Height(0)).unwrap();
    q.set_prune_seqsigwit(true).unwrap();
    q.enter_direct_index_mode_sh(false).unwrap();
    connect_coinbase_range(&q, 289..=289, 0x11);
    q.join_tip_flush().unwrap();
    assert_eq!(q.tip_height(), Some(Height(289)));
    assert!(
        q.pruneheight().is_none_or(|ph| ph.0 < 1),
        "prune height must still lag the tip, got {:?}",
        q.pruneheight()
    );
    assert!(
        dir.path().join("seqsigwit.keep/1.ssw").is_file(),
        "the height startup would drop is still on disk"
    );
    q.store().sync_spend_durable(289).unwrap();
    drop(q);

    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.tip_height(), Some(Height(289)));
    let cfg = ready(&["--network", "regtest", "--sp-tweaks", "--prune-seqsigwit"]);
    rbitcoin_node::run::apply_startup_index_mode(&q, &cfg, 0).unwrap();
    let next = q.sptweaks_next_height().unwrap().0;
    let ph = q.pruneheight().expect("tip 289 drops height 1").0;
    assert!(next > ph, "next {next} prune {ph}");
    assert!(
        next > 289,
        "the gap through the tip was sealed, next {next}"
    );
}

/// Startup applies the keep depth before it prunes: tip 288 with default depth
/// drops genesis, while depth 576 still holds it.
#[test]
fn startup_keep_depth_is_applied_before_the_prune_advance() {
    use rbitcoin_primitives::Height;

    let (dir, q) = copy_unpruned_288("node-keep-before-prune");
    let cfg = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--prune-seqsigwit-keep-heights",
        "576",
    ]);
    rbitcoin_node::run::apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert_eq!(q.seqsigwit_keep_heights(), 576);
    assert_eq!(q.pruneheight(), None);
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    let tx = q.get_tx(genesis).unwrap();
    assert_eq!(
        q.tx_input_at_fk(genesis, &tx, 0).unwrap().witness,
        vec![vec![0x11]]
    );
    assert!(
        dir.path().join("seqsigwit.keep/0.ssw").is_file(),
        "genesis is inside the wider window"
    );

    let lower = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--prune-seqsigwit-keep-heights",
        "288",
    ]);
    rbitcoin_node::run::apply_startup_index_mode(&q, &lower, 0).unwrap();
    assert_eq!(q.seqsigwit_keep_heights(), 288);
    assert_eq!(q.pruneheight(), Some(Height(0)));
    assert!(
        !dir.path().join("seqsigwit.keep/0.ssw").exists(),
        "lowering the depth at startup drops genesis"
    );
    let err = q.reconstruct_block_at_height(Height(0)).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Pruned { height: 0 }),
        "{err:?}"
    );
}

/// Startup without `--prune-seqsigwit` refuses before cutting an unfinished
/// wider window, leaving genesis intact for the next wider start.
#[test]
fn startup_without_prune_does_not_cut_an_unfinished_wider_window() {
    use rbitcoin_primitives::Height;

    let tip = rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS + 12;
    let (dir, q) = copy_unpruned_288("node-keep-refuse");
    q.enter_direct_index_mode_sh(false).unwrap();
    connect_coinbase_range(&q, 289..=tip, 0x11);
    q.join_tip_flush().unwrap();
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let before = std::fs::metadata(dir.path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert!(before > rbitcoin_store::file::FILE_HEADER_LEN as u64);
    let err =
        rbitcoin_node::run::apply_startup_index_mode(&q, &ready(&["--network", "regtest"]), 0)
            .unwrap_err();
    assert!(
        err.to_string().contains("restart with --prune-seqsigwit"),
        "{err}"
    );
    let after = std::fs::metadata(dir.path().join("seqsigwit.body"))
        .unwrap()
        .len();
    assert_eq!(after, before, "a refused start cut the witness stem");
    drop(q);

    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let cfg = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--prune-seqsigwit-keep-heights",
        "576",
    ]);
    rbitcoin_node::run::apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert_eq!(q.pruneheight(), None);
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    let tx = q.get_tx(genesis).unwrap();
    assert_eq!(
        q.tx_input_at_fk(genesis, &tx, 0).unwrap().witness,
        vec![vec![0x11]]
    );
    let next = tip + 1;
    connect_coinbase_range(&q, next..=next, 0x22);
    assert_eq!(q.tip_height(), Some(Height(next)));
}

/// The disk warning is for a start that will prune. A keep flag with prune
/// off is stored and reported, and it does not warn about disk.
#[test]
fn startup_warns_about_keep_disk_only_when_prune_is_on() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-keep-warn");
    let high = (rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS_WARN + 1).to_string();
    let off = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit-keep-heights",
        high.as_str(),
    ]);
    rbitcoin_log::capture_logs(true);
    rbitcoin_node::run::apply_startup_index_mode(&q, &off, 0).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        !logs
            .iter()
            .any(|(_, line)| line.contains("disk is the limit")),
        "prune is off, so the keep is not using disk: {logs:?}"
    );
    let on = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--prune-seqsigwit-keep-heights",
        high.as_str(),
    ]);
    rbitcoin_log::capture_logs(true);
    rbitcoin_node::run::apply_startup_index_mode(&q, &on, 0).unwrap();
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter()
            .any(|(_, line)| line.contains("disk is the limit")),
        "{logs:?}"
    );
}

/// A shorter keep refuses before cutting an uncut witness stem (with or
/// without `--sp-tweaks`), leaving genesis witnesses readable for a wider start.
#[test]
fn startup_refuses_a_lower_keep_before_cutting_an_uncut_stem() {
    use rbitcoin_primitives::Height;

    let tip = rbitcoin_query::Query::SEQSIGWIT_KEEP_HEIGHTS;
    let (dir, q) = copy_unpruned_288("node-keep-uncut");
    q.set_sptweaks_enabled(true, Height(0)).unwrap();
    assert_eq!(q.tweak_index_next(), Some(0));
    assert!(q.store().txs.seqsigwit_loc.count() > 0);
    q.persist_pruneheight(u32::MAX).unwrap();
    q.store().sync_spend_durable(tip).unwrap();
    drop(q);

    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    assert_eq!(q.pruneheight(), None);
    assert!(q.prune_seqsigwit());
    assert!(q.store().txs.seqsigwit_loc.count() > 0);
    let before = std::fs::metadata(dir.path().join("seqsigwit.body"))
        .unwrap()
        .len();
    let cfg = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--sp-tweaks",
        "--prune-seqsigwit-keep-heights",
        "288",
    ]);
    let err = rbitcoin_node::run::apply_startup_index_mode(&q, &cfg, 0).unwrap_err();
    assert!(
        err.to_string().contains("does not cover") && err.to_string().contains("wider"),
        "{err}"
    );
    assert_eq!(
        std::fs::metadata(dir.path().join("seqsigwit.body"))
            .unwrap()
            .len(),
        before,
        "the refused start cut the witness stem"
    );
    assert_eq!(q.pruneheight(), None);
    drop(q);

    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let omitted = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--prune-seqsigwit-keep-heights",
        "288",
    ]);
    let err = rbitcoin_node::run::apply_startup_index_mode(&q, &omitted, 0).unwrap_err();
    assert!(err.to_string().contains("does not cover"), "{err}");
    assert_eq!(
        std::fs::metadata(dir.path().join("seqsigwit.body"))
            .unwrap()
            .len(),
        before,
        "omitting --sp-tweaks cut the witness stem past the index"
    );
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    assert_eq!(
        q.store().txs.seqsigwit_inputs_from_stem(genesis).unwrap()[0].witness,
        vec![vec![0x11]]
    );
    drop(q);

    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    let wider = ready(&[
        "--network",
        "regtest",
        "--prune-seqsigwit",
        "--sp-tweaks",
        "--prune-seqsigwit-keep-heights",
        "576",
    ]);
    rbitcoin_node::run::apply_startup_index_mode(&q, &wider, 0).unwrap();
    assert_eq!(q.seqsigwit_keep_heights(), 576);
    assert_eq!(q.pruneheight(), None);
    let genesis = q.block_tx_fks(Height(0)).unwrap()[0];
    let tx = q.get_tx(genesis).unwrap();
    assert_eq!(
        q.tx_input_at_fk(genesis, &tx, 0).unwrap().witness,
        vec![vec![0x11]]
    );
}

/// RPC binds only after catch-up, so a bad `--rpc-cookie-file` must fail
/// the launch rather than surface as a warning after IBD.
#[test]
fn cli_rejects_bad_rpc_cookie_at_launch() {
    let dir = TempDir::labeled("node-cli-cookie").unwrap();
    let cookie = dir.path().join("rpc.cookie");
    let run = |extra: &[&str]| {
        let mut args = vec![
            "rbitcoin-node",
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir.path().to_str().unwrap(),
            "--log-level",
            "error",
            "--no-seeds",
            "--milestone",
            "0",
            "--rpc-cookie-file",
            cookie.to_str().unwrap(),
        ];
        args.extend_from_slice(extra);
        cli_main(args, NodeEnv::default())
    };
    assert_exit(run(&["--rpc-listen"]), ExitCode::FAILURE);
    std::fs::write(&cookie, "__cookie__:secret\n").unwrap();
    assert_exit(run(&["--rpc-listen"]), ExitCode::FAILURE);
    std::fs::write(&cookie, "__cookie__:secret").unwrap();
    // Socket-only RPC would silently ignore the cookie (message pinned in config.rs).
    assert_exit(run(&["--rpc"]), ExitCode::FAILURE);
    assert_exit(
        run(&["--rpc-listen", "--rpc-cookie-perms", "0640"]),
        ExitCode::from(2),
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_exit(run(&["--rpc-listen"]), ExitCode::FAILURE);
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert_exit(
            run(&["--rpc-listen", "--rpc-cookie-perms", "group"]),
            ExitCode::SUCCESS,
        );
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert_exit(run(&["--rpc-listen"]), ExitCode::SUCCESS);
}

/// `RBITCOIN_P2P_MAX_INBOUND` sits below CLI/conf, and
/// `RBITCOIN_BLOCK_QUEUE_BYTES` wins over `RBITCOIN_BLOCK_QUEUE_GB` (`0` =
/// unlimited, empty = unset).
#[test]
fn inbound_and_block_queue_env_precedence() {
    use rbitcoin_node::config::DEFAULT_MAX_INBOUND;
    use rbitcoin_query::BQ_ASSIGN_STOP_BYTES;
    const BYTES: &str = "RBITCOIN_BLOCK_QUEUE_BYTES";
    const GB: &str = "RBITCOIN_BLOCK_QUEUE_GB";

    let inbound = |args: &[&str], val: &str| {
        let env = env_of(&[("RBITCOIN_P2P_MAX_INBOUND", val)]).unwrap();
        let args = std::iter::once("rbitcoin-node").chain(args.iter().copied());
        match operator_config_from_args(args, &env) {
            Ok(OperatorArgs::Ready { config, .. }) => config.listen.max_inbound,
            other => panic!("expected assembled config, got {other:?}"),
        }
    };
    assert_eq!(inbound(&[], "91"), 91);
    assert_eq!(inbound(&["--max-inbound", "12"], "91"), 12);
    assert_eq!(inbound(&[], "0"), 0);
    assert_eq!(inbound(&[], ""), DEFAULT_MAX_INBOUND);

    let conf_dir = TempDir::labeled("node-cli-env-conf").unwrap();
    let conf = conf_dir.path().join("rbitcoin.conf");
    std::fs::write(&conf, "max_inbound=7\n").unwrap();
    assert_eq!(inbound(&["--conf", conf.to_str().unwrap()], "91"), 7);

    let stop = |vars: &[(&str, &str)]| {
        let env = env_of(vars).unwrap();
        match operator_config_from_args(["rbitcoin-node"], &env) {
            Ok(OperatorArgs::Ready { config, .. }) => config.bq_assign_stop_bytes,
            other => panic!("expected assembled config, got {other:?}"),
        }
    };
    for (vars, want) in [
        (&[][..], BQ_ASSIGN_STOP_BYTES),
        (&[(GB, "2")], 2 << 30),
        (&[(GB, "2"), (BYTES, "4096")], 4096),
        (&[(BYTES, "4096"), (GB, "2")], 4096),
        (&[(GB, "0")], u64::MAX),
        (&[(BYTES, "0"), (GB, "2")], u64::MAX),
        (&[(BYTES, ""), (GB, "2")], 2 << 30),
        (&[(GB, "")], BQ_ASSIGN_STOP_BYTES),
    ] {
        assert_eq!(stop(vars), want, "{vars:?}");
    }
}

/// Boolean `RBITCOIN_*` flags take `1`/`true` or `0`/`false`/empty;
/// `RBITCOIN_RPC_WAIT_TIP_IDLE=received` additionally enables the received-blocks
/// lane wait.
#[test]
fn env_bool_flags_and_rpc_tip_wait_received_mode() {
    const KEYS: [&str; 4] = [
        "RBITCOIN_TEST_DROP_STORE",
        "RBITCOIN_SH_FORCE_REBUILD",
        "RBITCOIN_RPC_PACKAGE_DIALECT",
        "RBITCOIN_RPC_WAIT_TIP_IDLE",
    ];
    let flags = |key: &str, val: &str| {
        let env = env_of(&[(key, val)]).unwrap();
        [
            env.test_drop_store,
            env.sh_force_rebuild,
            env.rpc_package_dialect,
            env.rpc_wait_tip_idle,
        ]
    };
    for on in ["1", "true", "TRUE", "True"] {
        for (i, key) in KEYS.iter().enumerate() {
            let mut want = [false; 4];
            want[i] = true;
            assert_eq!(flags(key, on), want, "{key}={on:?}");
        }
    }
    for off in ["", "0", "false", "FALSE"] {
        for key in KEYS {
            assert_eq!(flags(key, off), [false; 4], "{key}={off:?}");
        }
    }
    assert_eq!(env_of(&[]).unwrap(), NodeEnv::default());

    let env = env_of(&[
        ("RBITCOIN_SH_FORCE_REBUILD", "1"),
        ("RBITCOIN_RPC_PACKAGE_DIALECT", "1"),
        ("RBITCOIN_RPC_WAIT_TIP_IDLE", "1"),
    ])
    .unwrap();
    match operator_config_from_args(["rbitcoin-node"], &env) {
        Ok(OperatorArgs::Ready { config, .. }) => {
            assert!(
                config.sh_force_rebuild && config.rpc.package_dialect && config.rpc.wait_tip_idle
            );
        }
        other => panic!("expected assembled config, got {other:?}"),
    }

    let recv = env_of(&[("RBITCOIN_RPC_WAIT_TIP_IDLE", "received")]).unwrap();
    let Ok(OperatorArgs::Ready { config, .. }) =
        operator_config_from_args(["rbitcoin-node"], &recv)
    else {
        panic!("expected assembled config");
    };
    assert!(config.rpc.wait_tip_idle && config.rpc.wait_received_blocks);
    for value in ["1", "true", "0", "false", ""] {
        assert!(
            !env_of(&[("RBITCOIN_RPC_WAIT_TIP_IDLE", value)])
                .unwrap()
                .rpc_wait_received_blocks
        );
    }
}

/// `RBITCOIN_SH_AUTO_REBUILD` defaults on, rejects non-boolean text, and
/// `NodeEnv::from_lookup` delegates name-case matching to the lookup callback.
#[test]
fn sh_auto_rebuild_env_and_lookup_name_matching() {
    let key = "RBITCOIN_SH_AUTO_REBUILD";
    assert_eq!(env_of(&[(key, "")]).unwrap().sh_auto_rebuild, None);
    assert!(env_of(&[(key, " ")]).is_err(), "blank is not empty");
    assert_eq!(env_of(&[]).unwrap().sh_auto_rebuild, None);
    for on in ["1", "true", "TRUE"] {
        assert_eq!(env_of(&[(key, on)]).unwrap().sh_auto_rebuild, Some(true));
    }
    for off in ["0", "false", "False"] {
        assert_eq!(env_of(&[(key, off)]).unwrap().sh_auto_rebuild, Some(false));
    }
    for bad in ["off", "no", "yes", "2"] {
        assert!(env_of(&[(key, bad)]).unwrap_err().to_string().contains(key));
    }
    let assembled = |pairs: &[(&str, &str)]| match operator_config_from_args(
        ["rbitcoin-node"],
        &env_of(pairs).unwrap(),
    ) {
        Ok(OperatorArgs::Ready { config, .. }) => config.sh_auto_rebuild,
        other => panic!("expected assembled config, got {other:?}"),
    };
    assert!(assembled(&[]) && assembled(&[(key, "1")]) && !assembled(&[(key, "0")]));

    let ignore_case = |k: &str| {
        k.eq_ignore_ascii_case("rbitcoin_sh_force_rebuild")
            .then(|| OsString::from("1"))
    };
    assert!(NodeEnv::from_lookup(ignore_case).unwrap().sh_force_rebuild);
    assert!(
        !env_of(&[("rbitcoin_sh_force_rebuild", "1")])
            .unwrap()
            .sh_force_rebuild
    );
}

/// A set `RBITCOIN_*` value that does not parse is an error naming the var,
/// not a silent default. Other env is not read.
#[test]
fn malformed_env_names_the_var() {
    for (key, val) in [
        ("RBITCOIN_P2P_MAX_INBOUND", "many"),
        ("RBITCOIN_P2P_MAX_INBOUND", "-1"),
        ("RBITCOIN_BLOCK_QUEUE_BYTES", "4k"),
        ("RBITCOIN_BLOCK_QUEUE_GB", "1.5"),
        ("RBITCOIN_TEST_DROP_STORE", "yes"),
        ("RBITCOIN_SH_FORCE_REBUILD", "on"),
        ("RBITCOIN_RPC_PACKAGE_DIALECT", " 1"),
        ("RBITCOIN_RPC_WAIT_TIP_IDLE", "ture"),
    ] {
        let err = env_of(&[(key, val)]).unwrap_err().to_string();
        assert!(
            err.contains(key) && err.contains(val),
            "{key}={val:?}: {err}"
        );
    }
    let err = env_of(&[
        ("RBITCOIN_BLOCK_QUEUE_BYTES", "4096"),
        ("RBITCOIN_BLOCK_QUEUE_GB", "lots"),
    ])
    .unwrap_err();
    assert!(err.to_string().contains("RBITCOIN_BLOCK_QUEUE_GB"), "{err}");
    assert!(env_of(&[("PATH", "not a number"), ("RBITCOIN_NOT_A_KNOB", "x")]).is_ok());

    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let bad = OsStr::from_bytes(&[0xff, 0x31]);
        let err =
            NodeEnv::from_lookup(|k| (k == "RBITCOIN_SH_FORCE_REBUILD").then(|| bad.to_owned()))
                .unwrap_err();
        assert!(
            err.to_string().contains("RBITCOIN_SH_FORCE_REBUILD"),
            "{err}"
        );
    }
}

/// `--trust-peer` accepts a single IP or hostname (matching `--connect`),
/// disables competing listeners/seeds, and rejects clashing flags before
/// creating the datadir or after sealing.
#[test]
fn trust_peer_config_and_clashes() {
    let root = TempDir::labeled("node-cli-trust").unwrap();
    let absent = root.path().join("absent");
    let addr = "192.0.2.1:8333";
    check_trust_peer_parsing(root.path(), &absent, addr);
    check_trust_peer_clashes(&absent, addr);
}

fn check_trust_peer_parsing(root: &Path, absent: &Path, addr: &str) {
    use rbitcoin_node::config::P2pListen;

    let h = operator_usage();
    assert!(
        h.contains("--trust-peer ADDR"),
        "help must name --trust-peer with an address"
    );
    assert!(
        operator_config_from_args(["rbitcoin-node", "--trust-peer"], &NodeEnv::default()).is_err(),
        "bare --trust-peer must not start"
    );

    let cfg = ready(&["--datadir", absent.to_str().unwrap(), "--trust-peer", addr]);
    assert_eq!(cfg.trust_peer.map(|a| a.to_string()).as_deref(), Some(addr));
    assert!(cfg.trust_peer_host.is_none());
    assert_eq!(cfg.listen.connect.len(), 1);
    assert_eq!(cfg.listen.connect[0].to_string(), addr);
    assert!(cfg.listen.connect_dns.is_empty());
    assert!(!cfg.listen.use_seeds && !cfg.listen.listen_onion && cfg.listen.p2p_extra.is_empty());
    assert!(matches!(cfg.listen.p2p, P2pListen::Off));
    assert!(cfg.listen.seednodes.is_empty() && cfg.listen.max_inbound == 0);
    assert!(!absent.exists(), "parser must not create the datadir");
    check_trust_peer_variants(root, absent, addr);
}

fn check_trust_peer_variants(root: &Path, absent: &Path, addr: &str) {
    use rbitcoin_node::config::{P2pListen, DEFAULT_MAX_INBOUND};
    let plain = ready(&["--datadir", absent.to_str().unwrap()]);
    assert!(plain.trust_peer.is_none() && plain.trust_peer_host.is_none());
    assert!(plain.listen.connect.is_empty() && plain.listen.use_seeds);
    assert!(matches!(plain.listen.p2p, P2pListen::Auto));
    assert_eq!(plain.listen.max_inbound, DEFAULT_MAX_INBOUND);

    let same = ready(&[
        "--datadir",
        absent.to_str().unwrap(),
        "--connect",
        addr,
        "--trust-peer",
        addr,
        "--no-listen",
        "--max-inbound",
        "0",
    ]);
    assert_eq!(same.listen.connect.len(), 1);
    assert_eq!(same.listen.connect[0].to_string(), addr);
    assert_eq!(same.listen.max_inbound, 0);

    let dns = ready(&[
        "--datadir",
        absent.to_str().unwrap(),
        "--trust-peer",
        "seed.example:8333",
    ]);
    assert!(dns.trust_peer.is_none() && dns.listen.connect.is_empty());
    assert_eq!(dns.trust_peer_host.as_deref(), Some("seed.example:8333"));
    assert_eq!(
        dns.listen.connect_dns,
        vec!["seed.example:8333".to_string()]
    );
    assert!(!dns.listen.use_seeds && matches!(dns.listen.p2p, P2pListen::Off));

    let from_conf = ready_conf(
        root,
        "trust.conf",
        "trustpeer=192.0.2.1:8333\n",
        &["--datadir", absent.to_str().unwrap()],
    );
    assert_eq!(
        from_conf.trust_peer.map(|a| a.to_string()).as_deref(),
        Some(addr)
    );
    assert!(matches!(from_conf.listen.p2p, P2pListen::Off));
}

fn check_trust_peer_clashes(absent: &Path, addr: &str) {
    use rbitcoin_node::config::P2pListen;
    type ConfigMutCase = (fn(&mut NodeConfig), &'static str);

    let clashes: &[&[&str]] = &[
        &["--trust-peer", addr, "--trust-peer", "192.0.2.2:8333"],
        &["--trust-peer", addr, "--connect", "192.0.2.2:8333"],
        &["--trust-peer", addr, "--seed-node", "192.0.2.9:8333"],
        &["--trust-peer", addr, "--listen", "127.0.0.1:8333"],
        &["--trust-peer", addr, "--listen-onion"],
        &["--trust-peer", addr, "--max-inbound", "1"],
        &["--connect", "seed.example:8333", "--trust-peer", addr],
        &[
            "--trust-peer",
            addr,
            "--net-permission-bind",
            "noban@127.0.0.1:8334",
        ],
        &[
            "--net-permission-bind",
            "v1@127.0.0.1:8334",
            "--trust-peer",
            addr,
        ],
    ];
    for extra in clashes {
        let mut args = vec!["rbitcoin-node", "--datadir", absent.to_str().unwrap()];
        args.extend_from_slice(extra);
        assert!(
            operator_config_from_args(args, &NodeEnv::default()).is_err(),
            "expected start error for {extra:?}"
        );
        assert!(!absent.exists(), "clash must not create the datadir");
    }

    let mut cfg = NodeConfig::default();
    cfg.apply_kv("trust_peer", addr).unwrap();
    cfg.apply_kv("listen", "127.0.0.1:8333").unwrap();
    let err = cfg.seal_trust_peer().unwrap_err().to_string();
    assert!(
        err.contains("trust-peer") && err.contains("--listen"),
        "{err}"
    );

    for bind in ["noban@127.0.0.1:8334", "v1@127.0.0.1:8334"] {
        let mut cfg = NodeConfig::default();
        cfg.apply_kv("trust_peer", addr).unwrap();
        cfg.apply_kv("net_permission_bind", bind).unwrap();
        let err = cfg.seal_trust_peer().unwrap_err().to_string();
        assert!(err.contains("--net-permission-bind"), "{bind}: {err}");
    }

    let mut cfg = NodeConfig::default();
    cfg.apply_kv("trustpeer", addr).unwrap();
    cfg.apply_kv("max_inbound", "8").unwrap();
    assert!(cfg
        .seal_trust_peer()
        .unwrap_err()
        .to_string()
        .contains("--max-inbound"));

    let mut cfg = NodeConfig::default();
    cfg.apply_kv("trust_peer", addr).unwrap();
    assert_kv_err(&mut cfg, &[("trustpeer", "192.0.2.2:8333", "exactly one")]);

    let mut bare = NodeConfig::default();
    bare.apply_kv("trust_peer", addr).unwrap();
    assert!(bare
        .validate()
        .unwrap_err()
        .to_string()
        .contains("--listen"));

    // Post-seal mutations must still be rejected by `validate()`.
    let mut sealed = NodeConfig::default();
    sealed.apply_kv("trust_peer", addr).unwrap();
    sealed.seal_trust_peer().unwrap();
    sealed.validate().unwrap();
    let cases: &[ConfigMutCase] = &[
        (
            |c| {
                c.apply_kv("net_permission_bind", "noban@127.0.0.1:8334")
                    .unwrap();
            },
            "--net-permission-bind",
        ),
        (|c| c.listen.p2p = P2pListen::Auto, "--listen"),
        (
            |c| c.listen.p2p_extra.push("127.0.0.1:8334".parse().unwrap()),
            "--listen",
        ),
        (|c| c.listen.listen_onion = true, "--listen"),
        (|c| c.listen.max_inbound = 1, "--max-inbound"),
        (|c| c.listen.use_seeds = true, "--seed-node"),
        (
            |c| c.listen.seednodes.push("seed.example".into()),
            "--seed-node",
        ),
    ];
    for &(mutate, want) in cases {
        let mut c = sealed.clone();
        mutate(&mut c);
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains(want), "expected {want}: {err}");
        assert!(
            !err.contains("listen-onion requires"),
            "onion after a seal is the trust-peer listen clash: {err}"
        );
    }
}

/// Regtest-only overrides: `--regtest-pow-bits`, `--regtest-block-time`,
/// `--regtest-retarget-interval`, `--test=bip94`, and `--block-version`.
#[test]
fn regtest_pow_retarget_bip94_and_block_version_overrides() {
    let dir = TempDir::labeled("node-cli-regtest").unwrap();
    check_regtest_pow_bip94_and_version(dir.path());
    check_regtest_retarget_bounds(dir.path());
}

fn check_regtest_pow_bip94_and_version(dir: &Path) {
    // pow bits.
    let bits = |cfg: &NodeConfig| cfg.chain_params().map(|p| p.regtest_pow_bits_overlay);
    assert_eq!(bits(&ready(&["--network=regtest"])).unwrap(), None);
    for (arg, want) in [
        ("--regtest-pow-bits=0x200fffff", 0x200f_ffff),
        ("--regtest-pow-bits=200fffff", 0x200f_ffff),
    ] {
        let cfg = ready(&["--network=regtest", arg]);
        assert_eq!(cfg.regtest_pow_bits, Some(want));
        assert_eq!(bits(&cfg).unwrap().map(|b| b.to_consensus()), Some(want));
    }
    let cfg = ready_conf(
        dir,
        "pow.conf",
        "regtest\nregtest_pow_bits=0x1f7fffff\n",
        &[],
    );
    assert_eq!(cfg.regtest_pow_bits, Some(0x1f7f_ffff));
    assert!(cfg.chain_params().is_ok());
    assert!(
        ready(&["--network=signet", "--regtest-pow-bits=0x200fffff"])
            .chain_params()
            .unwrap_err()
            .to_string()
            .contains("regtest only")
    );
    assert!(
        ready(&["--network=regtest", "--regtest-pow-bits=0x2100ffff"])
            .chain_params()
            .is_err()
    );
    assert_cli_exit2(&["--regtest-pow-bits=nothex"]);

    // bip94 and block-version.
    let bip94 = |cfg: &NodeConfig| cfg.chain_params().map(|p| p.enforce_bip94);
    assert!(!bip94(&ready(&["--network=regtest"])).unwrap());
    assert!(bip94(&ready(&["--network=testnet4"])).unwrap());
    for argv in [
        &["--network=regtest", "--test=bip94"][..],
        &["--network=regtest", "--test", "bip94"],
    ] {
        assert!(bip94(&ready(argv)).unwrap(), "{argv:?}");
    }
    assert!(bip94(&ready_conf(dir, "bip94.conf", "regtest\ntest=bip94\n", &[])).unwrap());
    for network in [
        "--network=signet",
        "--network=mainnet",
        "--network=testnet4",
    ] {
        let err = ready(&[network, "--test=bip94"])
            .chain_params()
            .unwrap_err()
            .to_string();
        assert!(err.contains("regtest only"), "{network}: {err}");
    }
    assert_cli_exit2(&["--network=regtest", "--test=addrman"]);
    assert_kv_err(&mut NodeConfig::default(), &[("test", "addrman", "bip94")]);
    assert!(operator_usage().contains("--test bip94"));
    let regtest = ready(&["--network=regtest", "--block-version=1337"]);
    regtest.validate().unwrap();
    assert_eq!(regtest.block_version, Some(1337));
    // A fixed clock stops peer timers and drops a ban that has not expired
    // on wall time, and `setmocktime` cannot move it off regtest.
    let regtest = ready(&["--network=regtest", "--mock-time=1700000000"]);
    regtest.validate().unwrap();
    assert_eq!(regtest.mock_time, Some(1_700_000_000));
    for network in [
        "--network=mainnet",
        "--network=testnet",
        "--network=testnet4",
        "--network=testnet5",
        "--network=signet",
    ] {
        for (flag, err) in [
            ("--block-version=1337", "block-version is regtest only"),
            ("--mock-time=1700000000", "mock-time is regtest only"),
        ] {
            let got = ready(&[network, flag]).validate().unwrap_err().to_string();
            assert!(got.contains(err), "{network} {flag}: {got}");
        }
        ready(&[network]).validate().unwrap();
    }
}

fn check_regtest_retarget_bounds(dir: &Path) {
    // Retarget intervals and bounds.
    let retarget = |cfg: &NodeConfig| cfg.chain_params().map(|p| p.regtest_retarget);
    let rt_def = ready(&["--network=regtest"]);
    assert_eq!(retarget(&rt_def).unwrap(), None);
    assert!(rt_def.chain_params().unwrap().no_pow_retargeting());
    for (args, spacing, interval) in [
        (&["--regtest-block-time=10"][..], 10, 2016),
        (&["--regtest-retarget-interval=60"], 600, 60),
        (
            &["--regtest-block-time=10", "--regtest-retarget-interval=60"],
            10,
            60,
        ),
    ] {
        let mut argv = vec!["--network=regtest"];
        argv.extend_from_slice(args);
        let params = ready(&argv).chain_params().unwrap();
        assert!(params.regtest_retarget.is_some());
        assert!(!params.no_pow_retargeting());
        assert!(!params.allow_min_difficulty_blocks());
        assert_eq!(params.btc.pow_target_spacing, spacing);
        assert_eq!(params.difficulty_adjustment_interval(), interval);
    }
    let cfg = ready_conf(
        dir,
        "retarget.conf",
        "regtest\nregtest_pow_bits=0x1e07a120\nregtest_block_time=10\nregtest_retarget_interval=60\n",
        &[],
    );
    assert_eq!(
        (cfg.regtest_block_time, cfg.regtest_retarget_interval),
        (Some(10), Some(60))
    );
    assert_eq!(
        retarget(&cfg).unwrap().unwrap().start_bits.to_consensus(),
        0x1e07_a120
    );
    for (args, want) in [
        (
            &["--network=signet", "--regtest-block-time=10"][..],
            "regtest only",
        ),
        (
            &["--network=regtest", "--regtest-block-time=0"],
            "greater than zero",
        ),
        (
            &["--network=regtest", "--regtest-retarget-interval=1"],
            "at least 2",
        ),
        (
            &[
                "--network=regtest",
                "--regtest-block-time=1",
                "--regtest-retarget-interval=3",
            ],
            "at least 4 seconds",
        ),
        (
            &[
                "--network=regtest",
                "--regtest-block-time=4294967295",
                "--regtest-retarget-interval=2",
            ],
            "too long",
        ),
        (
            &[
                "--network=regtest",
                "--regtest-pow-bits=0x01010000",
                "--regtest-block-time=1",
                "--regtest-retarget-interval=4",
            ],
            "harder than",
        ),
        (
            &[
                "--network=regtest",
                "--regtest-pow-bits=0x2000ffff",
                "--regtest-block-time=10",
            ],
            "ceiling",
        ),
    ] {
        let err = ready(args).chain_params().unwrap_err().to_string();
        assert!(err.contains(want), "{args:?}: {err}");
    }
    assert_cli_exit2(&["--regtest-block-time=soon"]);
}

/// Help and version print to stdout with exit 0, name the IBD download
/// defaults, and exit 0 without panicking when stdout is already closed.
#[test]
fn help_and_version_stdout_defaults_and_closed_pipe() {
    let h = operator_usage();
    let want_ibd = format!(
        "up to {} concurrent getdata, max {} in transit per peer",
        rbitcoin_ibd::DEFAULT_IBD_WINDOW,
        rbitcoin_ibd::DEFAULT_BLOCKS_IN_TRANSIT_PER_PEER,
    );
    assert!(h.contains(&want_ibd), "help must say {want_ibd:?}");

    for (flag, want) in [
        ("--help", "usage:"),
        ("-h", "usage:"),
        ("--version", env!("CARGO_PKG_VERSION")),
        ("-V", env!("CARGO_PKG_VERSION")),
    ] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
            .arg(flag)
            .output()
            .unwrap();
        assert!(out.status.success(), "{flag} must exit 0");
        let stdout = String::from_utf8(out.stdout).unwrap();
        assert!(stdout.contains(want), "{flag} stdout: {stdout:?}");
        assert!(out.stderr.is_empty(), "{flag} wrote to stderr");

        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let closed = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
            .arg(flag)
            .stdout(writer)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&closed.stderr);
        assert!(
            closed.status.success() && !stderr.contains("panicked"),
            "{flag}: {:?} {stderr}",
            closed.status
        );
    }
}

/// Neighborhood of `print_run_err`. A network marker that is too long is an
/// init failure, and a held datadir lock is a lock failure. Each names itself
/// as one plain stderr line.
#[test]
fn print_run_err_names_startup_failures_on_stderr() {
    let dir = TempDir::labeled("node-cli-err-marker").unwrap();
    let marker = dir.path().join(rbitcoin_node::run::NETWORK_MARKER);
    std::fs::write(&marker, vec![b'x'; 65]).unwrap();
    let init = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir.path().to_str().unwrap(),
            "--log-level",
            "error",
        ])
        .output()
        .unwrap();
    let init_err = String::from_utf8(init.stderr).unwrap();
    let init_line = format!(
        "Error: Wrong datadir for network? {} is longer than 64 bytes and is not a network marker",
        marker.display()
    );
    assert!(init_err.lines().any(|line| line == init_line), "{init_err}");
    assert!(!init.status.success(), "{init_err}");

    let locked_dir = TempDir::labeled("node-cli-err-lock").unwrap();
    let _hold = rbitcoin_node::lock::lock_dir(locked_dir.path()).unwrap();
    let locked = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            locked_dir.path().to_str().unwrap(),
            "--log-level",
            "error",
        ])
        .output()
        .unwrap();
    let locked_err = String::from_utf8(locked.stderr).unwrap();
    let locked_line = format!(
        "Error: {}",
        rbitcoin_node::lock::lock_busy_msg(locked_dir.path())
    );
    assert!(
        locked_err.lines().any(|line| line == locked_line),
        "{locked_err}"
    );
    assert!(!locked.status.success(), "{locked_err}");
}

#[test]
fn tor_control_password_warning_respects_log_level_and_future_tip_uses_logger() {
    let dir_err = TempDir::labeled("node-tor-pw-err").unwrap();
    let out_err = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir_err.path().to_str().unwrap(),
            "--no-seeds",
            "--log-level",
            "error",
            "--tor-control-password",
            "secret",
        ])
        .output()
        .unwrap();
    let stderr_err = String::from_utf8_lossy(&out_err.stderr);
    assert!(
        !stderr_err.contains("tor-control-password"),
        "warning leaked at --log-level error: {stderr_err}"
    );

    let dir_warn = TempDir::labeled("node-tor-pw-warn").unwrap();
    let out_warn = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir_warn.path().to_str().unwrap(),
            "--no-seeds",
            "--log-level",
            "warn",
            "--tor-control-password",
            "secret",
        ])
        .output()
        .unwrap();
    let stderr_warn = String::from_utf8_lossy(&out_warn.stderr);
    assert!(
        stderr_warn.contains("tor-control-password"),
        "warning missing at --log-level warn: {stderr_warn}"
    );

    rbitcoin_log::capture_logs(true);
    let _ = rbitcoin_log::take_logs();
    rbitcoin_node::cli::print_run_err(&rbitcoin_node::error::NodeError::FutureTip);
    let logs = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        logs.iter().any(|(level, msg)| {
            *level == rbitcoin_log::Level::Error && msg == rbitcoin_node::error::FUTURE_BLOCK_DB_MSG
        }),
        "expected FutureTip via rbitcoin_log::error!, got: {logs:?}"
    );
}

#[test]
fn log_categories_flag_conf_override_and_validation() {
    let dir = TempDir::labeled("node-log-cats").unwrap();
    let conf = dir.path().join("rbitcoin.conf");
    std::fs::write(&conf, "log_categories=store,mempool\n").unwrap();

    let from_conf = ready(&["--conf", conf.to_str().unwrap()]);
    assert_eq!(
        from_conf.conf_log_categories.as_deref(),
        Some("store,mempool")
    );

    let overridden = match operator_config_from_args(
        [
            "rbitcoin-node",
            "--conf",
            conf.to_str().unwrap(),
            "--log-categories",
            "ibd,p2p",
        ],
        &NodeEnv::default(),
    ) {
        Ok(OperatorArgs::Ready {
            log_categories_cli, ..
        }) => log_categories_cli,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(
        overridden,
        Some(vec![
            rbitcoin_log::Category::Ibd,
            rbitcoin_log::Category::P2p
        ])
    );

    let none_cli = operator_config_from_args(
        ["rbitcoin-node", "--log-categories=none"],
        &NodeEnv::default(),
    );
    assert!(matches!(
        none_cli,
        Ok(OperatorArgs::Ready {
            log_categories_cli: Some(ref v),
            ..
        }) if v.is_empty()
    ));

    let bad = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args(["--log-categories", "bogus"])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&bad.stderr).contains("bogus"),
        "{}",
        String::from_utf8_lossy(&bad.stderr)
    );

    let smoke_cli = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir.path().to_str().unwrap(),
            "--no-seeds",
            "--log-level",
            "info",
            "--log-categories",
            "node",
        ])
        .output()
        .unwrap();
    let smoke_cli_err = String::from_utf8_lossy(&smoke_cli.stderr);
    assert!(
        smoke_cli_err.contains("DEBUG node: RLIMIT_NOFILE"),
        "expected --log-categories node to enable DEBUG node: {smoke_cli_err}"
    );

    let conf_node = dir.path().join("node.conf");
    std::fs::write(&conf_node, "log_categories=node\n").unwrap();
    let smoke_conf = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir.path().to_str().unwrap(),
            "--no-seeds",
            "--conf",
            conf_node.to_str().unwrap(),
            "--log-level",
            "info",
        ])
        .output()
        .unwrap();
    let smoke_conf_err = String::from_utf8_lossy(&smoke_conf.stderr);
    assert!(
        smoke_conf_err.contains("DEBUG node: RLIMIT_NOFILE"),
        "expected conf log_categories=node to enable DEBUG node: {smoke_conf_err}"
    );

    let smoke_override = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir.path().to_str().unwrap(),
            "--no-seeds",
            "--conf",
            conf_node.to_str().unwrap(),
            "--log-level",
            "info",
            "--log-categories",
            "none",
        ])
        .output()
        .unwrap();
    let smoke_override_err = String::from_utf8_lossy(&smoke_override.stderr);
    assert!(
        !smoke_override_err.contains("DEBUG node: RLIMIT_NOFILE"),
        "expected --log-categories none to override conf: {smoke_override_err}"
    );

    let conf_bogus = dir.path().join("bogus.conf");
    std::fs::write(&conf_bogus, "log_categories=bogus\n").unwrap();
    let bad_conf = std::process::Command::new(env!("CARGO_BIN_EXE_rbitcoin-node"))
        .args([
            "--smoke",
            "--network",
            "regtest",
            "--datadir",
            dir.path().to_str().unwrap(),
            "--no-seeds",
            "--conf",
            conf_bogus.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(bad_conf.status.code(), Some(2));
    let bad_conf_err = String::from_utf8_lossy(&bad_conf.stderr);
    assert!(bad_conf_err.contains("bogus"), "{bad_conf_err}");
    assert!(bad_conf_err.contains("log_categories"), "{bad_conf_err}");
    assert!(!bad_conf_err.contains("--log-categories"), "{bad_conf_err}");
}

/// `--sh-unspent` is a switch and `--sh-unspent-max-bytes` takes a
/// value; both default as the config does.
#[test]
fn sh_unspent_cli_flags() {
    let omitted = ready_config(["rbitcoin-node"]);
    assert!(!omitted.sh_unspent);
    assert_eq!(
        omitted.sh_unspent_max_bytes,
        rbitcoin_query::sh_unspent::DEFAULT_SH_UNSPENT_MAX_BYTES
    );
    let kept = ready_config([
        "rbitcoin-node",
        "--sh-index",
        "--sh-spend-index",
        "--sh-unspent",
        "--sh-unspent-max-bytes",
        "65536",
    ]);
    assert!(kept.sh_unspent);
    assert_eq!(kept.sh_unspent_max_bytes, 65536);
}

/// `--utxos-limit` defaults to Blockstream electrs' 500 and takes a value.
#[test]
fn utxos_limit_cli() {
    let omitted = ready_config(["rbitcoin-node"]);
    assert_eq!(omitted.utxos_limit, rbitcoin_query::DEFAULT_UTXOS_LIMIT);
    assert_eq!(omitted.utxos_limit, 500);
    assert_eq!(
        ready_config(["rbitcoin-node", "--utxos-limit", "7"]).utxos_limit,
        7
    );
    assert_eq!(
        ready_config(["rbitcoin-node", "--utxos-limit=8"]).utxos_limit,
        8
    );
}

/// Startup hands `--heavy-sh-creates` and `--utxos-limit` to the query,
/// each as given and each to its own setting.
#[test]
fn startup_hands_heavy_sh_creates_and_utxos_limit_to_the_query() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("node-sh-limits");
    q.set_heavy_sh_creates(1);
    q.set_utxos_limit(2);
    let cfg = ready_config([
        "rbitcoin-node",
        "--network",
        "regtest",
        "--heavy-sh-creates",
        "4321",
        "--utxos-limit",
        "765",
    ]);
    rbitcoin_node::run::apply_startup_index_mode(&q, &cfg, 0).unwrap();
    assert_eq!(q.heavy_sh_creates(), 4321);
    assert_eq!(q.utxos_limit(), 765);
}
