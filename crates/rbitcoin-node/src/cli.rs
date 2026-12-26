use crate::config::{ConfApply, NodeConfig, NodeEnv};
use crate::inhibit::SuspendInhibit;
use crate::run::{run_node, run_p2p};
use rbitcoin_consensus::{
    default_milestone_height, default_min_chain_work_be, MAINNET_MILESTONE_HASH,
    TESTNET_MILESTONE_HASH,
};
use rbitcoin_log::{self, error, info, warn, Category, Level};
use rbitcoin_net::netaddr::ExternalEndpoint;
use rbitcoin_primitives::Network;
use rbitcoin_store::HeadScale;
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

#[allow(clippy::large_enum_variant)] // uring vs pool vs iocp backends
/// CLI parse result before log init / datadir open / run.
#[derive(Debug)]
pub enum OperatorArgs {
    Help,
    Version,
    Ready {
        config: NodeConfig,
        log_level_cli: Option<Option<Level>>,
        log_categories_cli: Option<Vec<Category>>,
        warn_tor_control_password_cli: bool,
    },
}

/// Assemble [`NodeConfig`] from argv (conf then CLI `apply_kv`), then `env`. Does not open the store.
pub fn operator_config_from_args<I, T>(args: I, env: &NodeEnv) -> Result<OperatorArgs, ExitCode>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString>,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    match parse_operator_flags(&args)? {
        OperatorFlagEnd::Help => Ok(OperatorArgs::Help),
        OperatorFlagEnd::Version => Ok(OperatorArgs::Version),
        OperatorFlagEnd::Flags(parsed) => {
            let mut config = NodeConfig::default();
            if let Some(ref cp) = parsed.conf_path {
                if let Err(e) = config.merge_conf_file(cp) {
                    eprintln!("error: {e}");
                    return Err(ExitCode::from(2));
                }
                config.conf_path = Some(cp.clone());
            }
            let warn_tor_control_password_cli =
                parsed.kvs.iter().any(|(k, _)| k == "tor_control_password");
            apply_operator_kvs(&mut config, parsed.kvs)?;
            match finish_operator_config(config, parsed.smoke, parsed.log_level_cli, env)? {
                OperatorArgs::Ready {
                    config,
                    log_level_cli,
                    ..
                } => Ok(OperatorArgs::Ready {
                    config,
                    log_level_cli,
                    log_categories_cli: parsed.log_categories_cli,
                    warn_tor_control_password_cli,
                }),
                other => Ok(other),
            }
        }
    }
}

#[doc(hidden)]
pub enum OperatorFlagEnd {
    Help,
    Version,
    Flags(ParsedOperatorFlags),
}

#[doc(hidden)]
pub struct ParsedOperatorFlags {
    pub smoke: bool,
    pub conf_path: Option<PathBuf>,
    pub log_level_cli: Option<Option<Level>>,
    pub log_categories_cli: Option<Vec<Category>>,
    pub kvs: Vec<(String, String)>,
}

/// Requested output on stdout. A reader that closed the pipe (`| head -1`)
/// is not an error; any other write error is exit 1.
fn print_stdout(text: &str) -> Result<(), ExitCode> {
    match writeln!(std::io::stdout().lock(), "{text}") {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        Err(e) => {
            eprintln!("error: stdout: {e}");
            Err(ExitCode::from(1))
        }
    }
}

#[doc(hidden)]
pub fn parse_operator_flags(args: &[OsString]) -> Result<OperatorFlagEnd, ExitCode> {
    let mut i = 1usize;
    let mut smoke = false;
    let mut conf_path: Option<PathBuf> = None;
    let mut log_level_cli: Option<Option<Level>> = None;
    let mut log_categories_cli: Option<Vec<Category>> = None;
    let mut kvs: Vec<(String, String)> = Vec::new();

    while i < args.len() {
        let a = args[i].to_string_lossy();
        match a.as_ref() {
            "--help" | "-h" => {
                print_stdout(&operator_usage())?;
                return Ok(OperatorFlagEnd::Help);
            }
            "--version" | "-V" => {
                print_stdout(concat!("rbitcoin-node ", env!("CARGO_PKG_VERSION")))?;
                return Ok(OperatorFlagEnd::Version);
            }
            "--smoke" => {
                smoke = true;
                i += 1;
            }
            "--conf" => {
                conf_path = Some(PathBuf::from(take_arg(args, &mut i, "--conf")?));
            }
            other if other.starts_with("--conf=") => {
                let v = &other["--conf=".len()..];
                if v.is_empty() {
                    eprintln!("error: --conf requires a path");
                    return Err(ExitCode::from(2));
                }
                conf_path = Some(PathBuf::from(v));
                i += 1;
            }
            "--log-level" => {
                let raw = take_arg(args, &mut i, "--log-level")?;
                log_level_cli = Some(parse_log_level(&raw)?);
            }
            other if other.starts_with("--log-level=") => {
                log_level_cli = Some(parse_log_level(&other["--log-level=".len()..])?);
                i += 1;
            }
            "--log-categories" => {
                let raw = take_arg(args, &mut i, "--log-categories")?;
                log_categories_cli = Some(parse_log_categories(&raw, "--log-categories")?);
            }
            other if other.starts_with("--log-categories=") => {
                log_categories_cli = Some(parse_log_categories(
                    &other["--log-categories=".len()..],
                    "--log-categories",
                )?);
                i += 1;
            }
            other => match parse_cli_flag(args, &mut i, other) {
                Ok(Some(kv)) => kvs.push(kv),
                Ok(None) => {}
                Err(c) => return Err(c),
            },
        }
    }
    Ok(OperatorFlagEnd::Flags(ParsedOperatorFlags {
        smoke,
        conf_path,
        log_level_cli,
        log_categories_cli,
        kvs,
    }))
}

#[doc(hidden)]
pub fn apply_operator_kvs(
    config: &mut NodeConfig,
    kvs: Vec<(String, String)>,
) -> Result<(), ExitCode> {
    let mut saw_listen = false;
    let mut restore_whitebinds_up_to: Option<usize> = None;
    let mut saved_onion_bind: Option<std::net::SocketAddr> = None;
    let mut saw_connect = false;
    let mut saw_seednode = false;
    let file_external_count = config.listen.external_endpoints.len();
    for (key, val) in kvs {
        let is_listen_off_flag = (key == "listen" && crate::config::is_listen_off(&val))
            || (key == "no_listen" && crate::config::parse_conf_bool(&val).unwrap_or(false));
        let resets_listen = key == "listen"
            || (key == "no_listen" && crate::config::parse_conf_bool(&val).unwrap_or(false));
        if resets_listen && !saw_listen {
            saved_onion_bind = config.listen.onion_bind;
            config
                .listen
                .reset_p2p_listeners(crate::config::P2pListen::Auto);
            saw_listen = true;
            restore_whitebinds_up_to = Some(config.net_perms.whitebind.len());
        }
        if is_listen_off_flag {
            restore_whitebinds_up_to = None;
            saved_onion_bind = None;
        }
        if key == "connect" && !saw_connect {
            config.listen.connect.clear();
            config.listen.connect_dns.clear();
            saw_connect = true;
        }
        if key == "seed_node" && !saw_seednode {
            config.listen.seednodes.clear();
            saw_seednode = true;
        }
        match config.apply_kv(&key, &val) {
            Ok(ConfApply::Applied) => {}
            Ok(ConfApply::Unknown(k)) => {
                eprintln!("error: unknown argument `--{k}`");
                return Err(ExitCode::from(2));
            }
            Err(e) => return Err(cli_apply_err(e)),
        }
    }
    if let Some(n) = restore_whitebinds_up_to {
        let to_restore: Vec<(std::net::SocketAddr, bool)> = config.net_perms.whitebind[..n]
            .iter()
            .map(|g| (g.addr, g.flags.has(rbitcoin_net::NetPermissionFlags::V1)))
            .collect();
        for (addr, is_v1) in to_restore {
            if saved_onion_bind == Some(addr) {
                if config.listen.onion_bind != Some(addr) {
                    if let Err(e) = config.set_onion_bind(addr) {
                        return Err(cli_apply_err(e));
                    }
                }
            } else if let Err(e) = config.ensure_whitebind_listener(addr, is_v1) {
                return Err(cli_apply_err(e));
            }
        }
    }
    merge_external_endpoints(&mut config.listen.external_endpoints, file_external_count);
    Ok(())
}

fn merge_external_endpoints(endpoints: &mut Vec<ExternalEndpoint>, file_count: usize) {
    if file_count == 0 {
        return;
    }
    if file_count == endpoints.len() {
        return;
    }
    let cli = endpoints.split_off(file_count);
    let file = std::mem::take(endpoints);
    for (i, entry) in file.iter().enumerate() {
        let mut replacements = cli.iter().filter(|arg| arg.same_host(entry)).peekable();
        if replacements.peek().is_none() {
            endpoints.push(entry.clone());
        } else if !file[..i].iter().any(|previous| previous.same_host(entry)) {
            endpoints.extend(replacements.cloned());
        }
    }
    endpoints.extend(
        cli.into_iter()
            .filter(|arg| !file.iter().any(|entry| entry.same_host(arg))),
    );
}

#[doc(hidden)]
pub fn finish_operator_config(
    mut config: NodeConfig,
    smoke: bool,
    log_level_cli: Option<Option<Level>>,
    env: &NodeEnv,
) -> Result<OperatorArgs, ExitCode> {
    if let Err(e) = config.subversion() {
        eprintln!("{e}");
        return Err(ExitCode::from(1));
    }

    if !config.milestone_explicit {
        config.milestone_height = default_milestone_height(config.network);
    }
    if config.minimum_chain_work.is_none() {
        config.minimum_chain_work = default_min_chain_work_be(config.network);
    }
    config.smoke = smoke;
    config.absorb_inbound_env(env);
    if let Some(stop) = env.bq_assign_stop_bytes {
        config.bq_assign_stop_bytes = stop;
    }
    config.sh_force_rebuild |= env.sh_force_rebuild;
    if let Some(on) = env.sh_auto_rebuild {
        config.sh_auto_rebuild = on;
    }
    config.rpc.package_dialect |= env.rpc_package_dialect;
    config.rpc.wait_tip_idle |= env.rpc_wait_tip_idle;
    config.rpc.wait_received_blocks |= env.rpc_wait_received_blocks;
    config.resolve_listen_defaults();
    if let Err(e) = config.seal_trust_peer() {
        eprintln!("error: {e}");
        return Err(ExitCode::from(2));
    }
    Ok(OperatorArgs::Ready {
        config,
        log_level_cli,
        log_categories_cli: None,
        warn_tor_control_password_cli: false,
    })
}

/// The process shell: argv and env from the OS, then [`cli_main`]. A malformed
/// `RBITCOIN_*` value exits 2 before anything starts.
pub fn process_main() -> ExitCode {
    match NodeEnv::from_env() {
        Ok(env) => cli_main(std::env::args_os(), env),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(2)
        }
    }
}

/// Process entry used by [`process_main`] and high-level scenarios.
pub fn cli_main<I, T>(args: I, env: NodeEnv) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<OsString>,
{
    let (mut config, log_level_cli, log_categories_cli, warn_tor_control_password_cli) =
        match operator_config_from_args(args, &env) {
            Ok(OperatorArgs::Help | OperatorArgs::Version) => return ExitCode::SUCCESS,
            Ok(OperatorArgs::Ready {
                config,
                log_level_cli,
                log_categories_cli,
                warn_tor_control_password_cli,
            }) => (
                config,
                log_level_cli,
                log_categories_cli,
                warn_tor_control_password_cli,
            ),
            Err(c) => return c,
        };

    match log_level_cli {
        Some(Some(level)) => rbitcoin_log::init(level),
        Some(None) => rbitcoin_log::init_off(),
        None => {
            if let Some(ref raw) = config.conf_log_level {
                match parse_log_level(raw) {
                    Ok(Some(l)) => rbitcoin_log::init(l),
                    Ok(None) => rbitcoin_log::init_off(),
                    Err(c) => return c,
                }
            } else if !rbitcoin_log::init_from_env() {
                rbitcoin_log::init(Level::Info);
            }
        }
    }

    let categories_override = match log_categories_cli {
        Some(cats) => Some(cats),
        None => match config.conf_log_categories.as_deref() {
            Some(raw) => match parse_log_categories(raw, "log_categories") {
                Ok(cats) => Some(cats),
                Err(c) => return c,
            },
            None => None,
        },
    };
    if let Some(include) = categories_override {
        let exclude: Vec<Category> = Category::ALL
            .into_iter()
            .filter(|c| !include.contains(c))
            .collect();
        rbitcoin_log::update_categories(&include, &exclude);
    }

    if warn_tor_control_password_cli {
        warn!("node: --tor-control-password puts the password on the command line");
    }

    // Before anything else opens a file: `ensure_datadir` makes the datadir
    // owner-only just when it creates it, and the API log may be inside.
    if let Err(e) = config.ensure_datadir() {
        error!("{e}");
        return ExitCode::FAILURE;
    }

    if let Some(ref p) = config.api_log {
        if let Err(e) = rbitcoin_log::init_api_log(p) {
            eprintln!("error: --api-log {}: {e}", p.display());
            return ExitCode::from(2);
        }
        rbitcoin_log::info!("api-log: {}", p.display());
    }

    let (soft, hard) = rbitcoin_store::ensure_nofile_budget();
    if soft > 0 {
        rbitcoin_log::debug!(Node, "RLIMIT_NOFILE soft={soft} hard={hard}");
    }

    let _suspend_inhibit = if config.inhibit_suspend {
        match SuspendInhibit::try_start("rbitcoin-node running (IBD / tip follow)") {
            Some(g) => Some(g),
            None => {
                warn!(
                    "node: --inhibit-suspend requested but systemd-inhibit unavailable; continuing without inhibit"
                );
                None
            }
        }
    } else {
        None
    };

    if config.smoke {
        config.head_scale = HeadScale::Tiny;
        match run_node(config) {
            Ok(handle) => {
                info!(
                    "rbitcoin-node {} on {} datadir={}",
                    env!("CARGO_PKG_VERSION"),
                    handle.network_name(),
                    handle.config.datadir.path().display()
                );
                if env.test_drop_store {
                    let _ = std::fs::remove_dir_all(handle.config.store_path());
                }
                match handle.shutdown() {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(e) => {
                        error!("shutdown error: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            Err(e) => {
                print_run_err(&e);
                ExitCode::FAILURE
            }
        }
    } else {
        let rt = match node_tokio_runtime() {
            Ok(rt) => rt,
            Err(e) => {
                error!("runtime: {e}");
                return ExitCode::FAILURE;
            }
        };
        let code = match rt.block_on(run_p2p(config)) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                print_run_err(&e);
                ExitCode::FAILURE
            }
        };
        rt.shutdown_timeout(std::time::Duration::from_secs(2));
        code
    }
}

#[doc(hidden)]
pub fn operator_usage() -> String {
    format!(
        "rbitcoin-node {} — usage:\n\
  rbitcoin-node [--conf FILE] [--datadir PATH] [--datadir-cold PATH] [--network NET] \\\n\
    [--signet-challenge HEX] [--signet-block-time SECS] \\\n\
    [--listen ADDR] [--no-listen] [--connect ADDR]... [--trust-peer ADDR] [--seed-node HOST]... [--proxy HOST:PORT] [--onion HOST:PORT] [--proxy-randomize[=0|1]] [--only-net NET]... \\\n\
    [--tor-control [HOST:PORT]] [--tor-control-cookie PATH] [--tor-control-password PASS] \\\n\
    [--i2p-sam [HOST:PORT]] [--i2p-accept-incoming] \\\n\
    [--electrum-listen ADDR] [--esplora-listen ADDR] [--electrum-onion[=0|1]] [--esplora-onion[=0|1]] [--electrum-i2p[=0|1]] [--esplora-i2p[=0|1]] [--health-listen [ADDR]] [--metrics] \\\n\
    [--sv2-tp-listen ADDR] [--sv2-tp-authority-sec KEY] [--sv2-tp-authority-sec-file PATH] [--sv2-tp-cert-validity SECS] [--sv2-tp-stale-grace SECS] [--sv2-tp-idle-timeout SECS] [--sv2-tp-fee-delta SATS] [--sv2-tp-template-interval SECS] [--sv2-tp-netgroup-sessions N] \\\n\
    [--sh-index] [--block-filter-index] [--prune-seqsigwit] [--prune-seqsigwit-keep-heights N] [--prune-seqsigwit-ram-threshold-bytes N] [--datadir-hdd] [--store-read-budget N] [--sp-tweaks] [--sp-tweaks-dust SATS] [--max-sh-creates N] [--heavy-sh-creates N] [--utxos-limit N] [--sh-totals] [--sh-spend-index] [--sh-unspent] [--sh-unspent-max-bytes N] [--sh-spend-backfill-read-kib-s N] [--sh-spend-backfill-pause-ms N] [--electrum-max-subs N] [--electrum-max-sp-subs N] [--electrum-idle-timeout SECS] [--electrum-max-conn-per-source N] [--esplora-max-inflight N] [--esplora-max-conn-per-source N] [--wallet-trusted-proxy ADDR] [--esplora-min-drain-rate BYTES] [--esplora-block-template] \\\n\
    [--rpc] [--rpc-listen [ADDR]] [--rest] [--rpc-socket PATH] [--rpc-token-file PATH] [--rpc-cookie-file PATH] [--rpc-cookie-perms owner|group|all] [--rpc-work-queue N] [--rpc-client-version N] \\\n\
    [--milestone HEIGHT] \\\n\
    [--max-outbound N] [--max-inbound N] \\\n\
    [--mempool-size-mb N] [--mempool-expiry HOURS] \\\n\
    [--test-activation-height name@HEIGHT] [--version-bits-params deployment:start:end[:min_activation_height]] [--test bip94] [--regtest-pow-bits BITS] [--regtest-block-time SECS] [--regtest-retarget-interval N] [--persist-mempool[=0|1]] [--trusted] [--always-relay] [--relay] \\\n\
    [--net-permission SPEC] [--net-permission-bind SPEC] [--net-permission-relay[=0|1]] [--net-permission-force-relay[=0|1]] \\\n\
    [--blocks-only] [--prefill-compact[=0|1]] [--peer-mempool-sync[=0|1]] [--peer-mempool-max-mb N] [--core-zmq-sequence ADDR] [--min-relay-tx-fee BTC] \\\n\
    [--limit-cluster-count N] [--limit-cluster-size KVB] [--peer-timeout SECS] \\\n\
    [--external-ip ENDPOINT] [--ua-comment STR] \\\n\
    [--min-chain-work HEX] [--max-tip-age SECS] [--check-blocks N] [--mock-time UNIX] \\\n\
    [--block-version N] [--block-min-tx-fee BTC] [--bytes-per-sigop N] [--block-reserved-sigops N] [--alert-notify CMD] [--startup-notify CMD] \\\n\
    [--max-run-secs N] [--log-level LEVEL] [--log-categories LIST] [--api-log PATH] [--asmap PATH] \\\n\
    [--no-seeds] [--no-listen] [--no-discover] [--discover-from-peers] [--listen-onion] [--cjdns-reachable] [--smoke] [--inhibit-suspend]\n\n\
Networks: mainnet|testnet|testnet4|testnet5|signet|regtest.\n\
Custom Signet: --signet-challenge HEX [--signet-block-time SECS].\n\
Log level: error|warn|info|debug|trace|off (CLI > conf log_level > RBITCOIN_LOG / RUST_LOG).\n\
Log categories: comma-separated debug categories, `all`, or `none` (CLI > conf log_categories).\n\
API log: --api-log PATH writes one JSON line per Electrum/Esplora/RPC call (also TRACE `api:`).\n\
Asmap: --asmap PATH loads a Core ip_asn.dat (relative to datadir). Unset tries {{datadir}}/ip_asn.dat.\n\
Milestone: skip script/sig checks at/below HEIGHT.\n\
  Defaults: mainnet {main_height} anchored to block {MAINNET_MILESTONE_HASH},\n\
  testnet {testnet_height} anchored to block {TESTNET_MILESTONE_HASH}\n\
  (skip only on that header path; chain work is not the script gate),\n\
  signet 0, testnet4 0 (testnet4 still ships Core's min chain work), testnet5 0, regtest 0.\n\
  Explicit HEIGHT is height-only. Use 0 for full scripts.\n\
Check-blocks: --check-blocks N revalidates the last N confirmed heights on open (default 6; 0 = all).\n\
Mempool: --mempool-size-mb (default 300 → 300e6 WU; N × 1_000_000 weight, not MiB).\n\
Peer mempool sync: --peer-mempool-sync (default off) sends BIP35 `mempool` to each --connect or\n\
  --trust-peer peer that relays transactions, after tx relay turns on and after a relay pause, and repeats it five times at doubling distances from 1 minute on, each once the reply before is worked off.\n\
  Addrman, addnode-only, block-relay-only, feeler and inbound peers are never asked. The peer must grant whitelist=mempool@<this node> (rbitcoin: --net-permission mempool@<this node>), or it disconnects. With only noban it stays connected and does not answer.\n\
  The node trusts that peer to say a tx is gone: while it is the only tx source, a pooled tx it answers\n\
  `notfound` for twice, 120 s apart, is removed. A `notfound` from any other peer, or once a second\n\
  tx source is connected, removes nothing. Name only a peer you control.\n\
  For that the request also goes out every 10 minutes; with a working --core-zmq-sequence only after a gap in its\n\
  reports and once a day.\n\
  --peer-mempool-max-mb N is the peer's -maxmempool (default 300); it bounds the reply entries kept per session.\n\
Core removals: --core-zmq-sequence ADDR (default off) subscribes to a Core node's -zmqpubsequence=tcp://ADDR\n\
  and drops the transactions it reports removed, with their descendants. For a pool that follows that node.\n\
Peers: --max-outbound (default 16 live download), --max-inbound (default 200; half for tx-relaying peers).\n\
Trust-peer: --trust-peer ADDR (conf trustpeer=) dials only that address, the same grammar as --connect.\n\
  It turns listening off and sets max-inbound to 0. A second address, a different --connect,\n\
  --seed-node, --listen, --listen-onion, or --max-inbound greater than 0 is a start error.\n\
  Consensus checks still run. A warn-and-apply fault from that peer is logged\n\
  trust-peer: and kept; other blocks and transactions stay strict (COMPAT.md).\n\
  Policy stays a hard error.\n\
  --proxy HOST:PORT SOCKS5 for all P2P outbound; --onion HOST:PORT SOCKS for onion (02).\n\
  --proxy-randomize (default on) uses a fresh SOCKS username per peer (Tor circuit isolation).\n\
  --tor-control [HOST:PORT] talks to system tor (default 127.0.0.1:9051). Cookie or password AUTH;\n\
  failed AUTH is a start error. Unset: no control connection.\n\
  --tor-control-cookie PATH (default /run/tor/control.authcookie). --tor-control-password PASS.\n\
  --i2p-sam [HOST:PORT] SAM v3 to system i2pd (default 127.0.0.1:7656). --only-net=i2p requires it.\n\
  --i2p-accept-incoming persist {{datadir}}/i2p/p2p.priv and accept native I2P peers. Works with --listen=0; needs --max-inbound greater than 0. P2P only.\n\
  --listen ADDR:PORT=onion marks one Tor forwarding listener. Source-IP grants skip this listener.\n\
  --listen-onion ADD_ONION to the marked listener. Without an explicit =onion bind, opens a dedicated loopback listener.\n\
  With automatic P2P listening, its port is the network P2P default plus one. Otherwise the OS picks a free port.\n\
  Needs --tor-control and --max-inbound > 0.\n\
  --cjdns-reachable treat fc00::/8 as CJDNS (dial and advertise). --only-net=cjdns requires it.\n\
  --external-ip ENDPOINT takes an IP or Tor v3 onion with an optional port (IPv6 uses [HOST]:PORT).\n\
  Without an explicit port, it uses the P2P listen port (network default for Tor-only listening).\n\
  With an external onion and no explicit =onion bind, ordinary inbound loopback skips source-IP grants and self-announcements.\n\
  --discover-from-peers (default off) announce the IP outbound clearnet peers report reaching us at; needs a non-loopback --listen.\n\
  A clearnet --external-ip wins. Never sent over Tor, I2P or CJDNS. --no-discover turns it off.\n\
  --trusted / --always-relay / --relay are inbound permission knobs.\n\
  --net-permission / --net-permission-bind are CIDR or bind grants (noban, relay, …; IPv4 and IPv6).\n\
  --net-permission-bind v1,noban@127.0.0.1:PORT also takes plain v1 P2P there for a wallet indexer: own port, private address.\n\
  --net-permission-relay (default on) / --net-permission-force-relay (default off) are implicit bits on a bare CIDR grant.\n\
Scripthash: --sh-index (default off) builds Class B for Electrum/Esplora address history.\n\
Block filters: --block-filter-index (default off) builds BIP158 basic filters. Independent of --sh-index.\n\
  Electrum/Esplora start without it; scripthash/address methods fail closed.\n\
  --prune-seqsigwit keep witness for a recent window, in store/seqsigwit.keep/{{height}}.ssw plus a RAM cache; pinned heights stay until unpinseqsigwit.\n\
    seqsigwit.body stays a header. Enabling the flag on an archive copies that window out and cuts the stem. Advertise NETWORK_LIMITED.\n\
    Unpruned nodes read seqsigwit.body. txout, input, txstat, and filters are not pruned.\n\
  --prune-seqsigwit-keep-heights N how many recent heights stay (default 288, floor 288, no maximum;\n\
    omitting the flag is 288; above 20160 warns when --prune-seqsigwit is also set, and is still accepted).\n\
    Growing N does not bring back a height already dropped. Lowering N drops the extra heights at the next\n\
    pruned start when that cut is allowed.\n\
    The decoded RAM cache stays at most 288 heights.\n\
  --prune-seqsigwit-ram-threshold-bytes N RAM cap for that cache (default 268435456; 0 keeps nothing in RAM).\n\
  --max-sh-creates N refuses an unpaged Electrum/Esplora join with more than N creates, or more than N*3*10/13 outputs paying the script, or one transaction paying the script with more than N*3*10/13 outputs in total (default 10000; 0 = unlimited). A page, in either order, of a script with no more creates than the page limit (at most 25) is still served. Any other page, including the first page of a script above the cap, and a from_height window, take the cap: above it, Esplora answers 503, or a page from the spend index with --sh-spend-index.\n\
  --heavy-sh-creates N runs Electrum/Esplora SH joins, paged history reads, and streaming history walks whose creates or accumulated decoded outputs pass N one at a time across the node (default 10000; 0 = no limit). Lighter reads stay parallel.\n\
  --utxos-limit N answers an Esplora /utxo served from the spend index (a script above --max-sh-creates) with 400 \"Too many unspent transaction outputs (>N). Contact support to raise limits.\" when it holds more than N unspent outputs, before or after the mempool is laid over it, or, with --sh-totals, when its kept totals show more before the lists are read (default 500, as Blockstream electrs).\n\
  --sh-totals keeps the chain stats of scripts above --max-sh-creates, so Esplora /address and /scripthash answer their stats instead of 503 (needs --sh-index and --sh-spend-index). One background thread seeds every script the spend index tracks above the cap at the --sh-spend-backfill-read-kib-s budget, one after another, in passes that begin at most every 10 min (progress on /progress sh_spend_index.totals); a read of a script above the spend index's bound before its seed answers 503 \"scripthash totals not yet kept, seeding\", and its script is seeded next. Then the totals move with the chain (file scripthash.totals, at most 65536 scripts).\n\
  --sh-spend-index keeps, for each script above --max-sh-creates, the transactions that spend its outputs (needs --sh-index; files store/scripthash_spend.*). Scripts already above are found by a background scan after catch-up, at the --sh-spend-backfill-read-kib-s budget; a script that crosses later is tracked from that block. A background backfill then fills each tracked script's history (its spends up to the block it is tracked from) at the same budget: one resumable sequential pass over every output of the chain, or per script when the pending scripts' creates read less than that pass. Health /progress sh_spend_index shows its state.\n\
  --sh-unspent keeps the unspent outputs of each script above --max-sh-creates as of a block at least 6 below the tip (needs --sh-spend-index; files store/scripthash.unspent/*), so Esplora /address/:addr/utxo and /scripthash/:hash/utxo answer them, at a cost bounded by the unspent outputs and the blocks since, instead of refusing. Every tracked script is seeded in the background at the --sh-spend-backfill-read-kib-s budget; before its first seed, and after a reorg took that block out, the read answers 503 \"scripthash totals not yet kept, seeding\". A read past a reader page's budget or from a set above --heavy-sh-creates outputs holds the heavy turn. More than --utxos-limit outputs unspent at the view answers 400, however many the script held before. Electrum keeps the cap.\n\
  --sh-unspent-max-bytes N bounds the kept unspent sets on disk (default 2147483648); a new set removes the least recently read ones. Below the largest set --utxos-limit allows (137 + 56 bytes per output of the limit) the node does not start.\n\
  --sh-spend-backfill-read-kib-s N caps the spend backfill at N KiB/s (default 1024). It is charged the disk reads of the node, at most the bytes it asked for itself. The scan of the spend index holds the same budget, averaged from its start, with the disk reads of its own thread, plus the process's disk reads while it names and tracks a script; without the counters of /proc/self/io and /proc/thread-self/io, both with the bytes they ask of the files.\n\
  --sh-spend-backfill-pause-ms N sleeps N ms after each wave of the spend backfill (default 0).\n\
  --electrum-max-subs N caps blockchain.scripthash.subscribe per Electrum connection (default 10000; >= 1). Wallets subscribe every address up to their gap limit.\n\
  --electrum-max-sp-subs N caps blockchain.silentpayments.subscribe addresses per Electrum connection (default 16; >= 1). Each address scans every new block.\n\
  --electrum-idle-timeout SECS closes an Electrum connection that sends no request for SECS (default 600; 1 to 86400). Pushes to it do not count.\n\
  --electrum-max-conn-per-source N caps Electrum connections per source address (IPv4 /32, IPv6 /64; default 16; 0 = off). Loopback peers are exempt.\n\
  --esplora-max-inflight N caps Esplora requests in flight across the whole listener (default 256; >= 1). Accepted TCP is 8× that, and a further socket is closed. A socket that sends no headers is closed at the idle timeout. A request that finds the in-flight cap full waits; the wait counts against the request timeout (408).\n\
  --esplora-max-conn-per-source N caps Esplora connections per source address (IPv4 /32, IPv6 /64; default 16; 0 = off). Unix listeners are not capped.\n\
  --wallet-trusted-proxy ADDR (repeatable) exempts a reverse proxy's IP address from both wallet listeners' per-source cap. Loopback is already exempt.\n\
  --esplora-min-drain-rate BYTES is the minimum average rate an Esplora response write must sustain, in bytes per second (default 16384; >= 1). A write may stall for the request timeout; after that, its total stalled time may not exceed the timeout plus bytes-written/rate, so a client that accepts a little before each no-progress deadline is still closed. Lower it for slow clients on large histories, raise it on a busy public listener.\n\
  --store-read-budget N caps concurrent API store reads across RPC, REST, Electrum, Esplora, and BlindBit (N >= 1). Omitted or 0 uses the default: 1 when --datadir-hdd is set, otherwise one less than the core count, minimum 1. An explicit N overrides --datadir-hdd. The surfaces you enable split it evenly, and a busy one borrows idle permits up to one short of N beside another surface (never below 1: at N=1 the surfaces take turns at the one permit). When N is smaller than the number of surfaces on, a surface is not sure of a permit; a freed one goes first to a surface holding none. Waiters do not hold a blocking-pool thread.\n\
  --esplora-block-template enables GET /block-template (GBT template JSON; default off).\n\
  --electrum-onion (default off) ADD_ONION for --electrum-listen. Needs --tor-control and a TCP listen on 127.0.0.1 or 0.0.0.0.\n\
  --esplora-onion (default off) ADD_ONION for --esplora-listen. Needs --tor-control and a TCP listen on 127.0.0.1 or 0.0.0.0.\n\
  --electrum-i2p / --esplora-i2p (default off) I2P destination and STREAM FORWARD for that listener. Need --i2p-sam and the same TCP listen.\n\
Silent payments: --sp-tweaks (default off) writes/serves the thin BIP-352 tweak index.\n\
  With --prune-seqsigwit, turn it on before taproot, or later once every\n\
  height from that origin through the dropped range is sealed or still inside\n\
  the keep window (--prune-seqsigwit-keep-heights, default 288).\n\
  Turning prune on after the index is built is allowed\n\
  when the index covers every height the cut will drop. Sealed rows stay served.\n\
  Omitting --sp-tweaks while those files exist and prune is on logs how many\n\
  blocks remain before the index cannot be enabled again.\n\
  --sp-tweaks-dust SATS omits served P2TR outs with value <= SATS (default 1000; 0 = all; 545 = Cake electrs floor of 546).\n\
Health: --health-listen [ADDR] serves GET /healthz, GET /readyz, and GET /progress (JSON:\n\
  the running index build, rebuild, or backfill stage, at any log level) from the first\n\
  second of startup (default 127.0.0.1:9332). At most 64 connections; one that sends\n\
  nothing is closed after 5s. Unauthenticated; keep it on loopback or a\n\
  probe-only network. --metrics adds Prometheus GET /metrics there (needs --health-listen).\n\
SV2: --sv2-tp-listen ADDR serves the Stratum v2 Template Distribution Protocol (Noise over TCP; default off).\n\
  Requires --sv2-tp-authority-sec KEY (secp256k1 secret, 64 hex or key-utils base58check; argv exposes it) or --sv2-tp-authority-sec-file PATH\n\
  (the same hex in a file). The x-only pubkey is logged.\n\
  --sv2-tp-cert-validity SECS per-connection certificate lifetime, at most 4294967295 (default 3600).\n\
  --sv2-tp-stale-grace SECS keeps a replaced tip's templates answering for SECS, at most 86400 (default 10).\n\
  --sv2-tp-idle-timeout SECS drops a client that sends no frame for SECS after its first CoinbaseOutputConstraints,\n\
    at most 86400 (default 0: never; SRI pools and JDCs stay silent between shares).\n\
  --sv2-tp-fee-delta SATS pushes a same-tip template once its fees gain SATS over the last one sent (default 1000).\n\
  --sv2-tp-template-interval SECS checks for that gain every SECS, 1 to 86400 (default 5).\n\
  --sv2-tp-netgroup-sessions N is how many of the 8 sessions one netgroup (IPv4 /16, IPv6 /32) may hold, 1 to 8 (default 4;\n\
    8 turns the share off for miners behind one NAT, LAN or loopback tunnel).\n\
RPC: --rpc unix socket {{datadir}}/rpc.sock; --rpc-listen [ADDR] adds TCP (default 127.0.0.1 and Core-matching port). Token {{datadir}}/rpc.token (Bearer), created mode 0600; an existing token must be owner-only on Unix. Delete a wider file and start again so the node mints a new token (Windows has no mode bits). --rpc-cookie-file opts TCP into Core cookie HTTP Basic. --rpc-cookie-perms owner|group|all (default owner) is the widest Unix mode that file may have (owner 0600, group 0640, all 0644); the node never creates or chmods it. Windows has no mode bits. No --rpcuser. --rest turns on unauthenticated /rest/ on those listeners (off unless set). --rpc-client-version N is the integer getnetworkinfo.version reports (default 190000, the Core 0.19 shape floor); Bark captaind requires 310000.\n\
Cold files: --datadir-cold PATH puts append-only IBD files under PATH/store\n\
  (seqsigwit, txstat, input, and blockfilter / sp_tweaks once enabled).\n\
  Default (flag omitted): those files live under --datadir. --prune-seqsigwit\n\
  is separate: witness lives only in the hot height files, and seqsigwit.body stays a header.\n\
  --datadir-hdd says the main datadir is rotating media. The node does not probe the device. When --store-read-budget is omitted or 0, API store reads are limited to 1.\n\
  Default off keeps the SSD confirm schedule.\n\
Conf: --conf FILE (snake_case key=value; CLI kebab overrides conf). See OPERATOR.md and docs/rpc.md.\n\
Advanced debug/IO knobs remain RBITCOIN_* env (not required for normal sync; preserved if CLI omits).\n\
IBD densify: up to {ibd_window} concurrent getdata, max {per_peer} in transit per peer.\n\
  Relay / RPC initialblockdownload after catch-up: --min-chain-work + --max-tip-age (24h).",
        env!("CARGO_PKG_VERSION"),
        main_height = default_milestone_height(Network::Mainnet),
        testnet_height = default_milestone_height(Network::Testnet),
        ibd_window = rbitcoin_ibd::DEFAULT_IBD_WINDOW,
        per_peer = rbitcoin_ibd::DEFAULT_BLOCKS_IN_TRANSIT_PER_PEER,
    )
}

#[doc(hidden)]
pub fn take_arg(args: &[OsString], i: &mut usize, flag: &str) -> Result<String, ExitCode> {
    *i += 1;
    if *i >= args.len() {
        eprintln!("error: {flag} requires a value");
        return Err(ExitCode::from(2));
    }
    let v = args[*i].to_string_lossy().into_owned();
    *i += 1;
    Ok(v)
}

#[doc(hidden)]
pub fn parse_log_level(raw: &str) -> Result<Option<Level>, ExitCode> {
    if raw.eq_ignore_ascii_case("off") || raw.eq_ignore_ascii_case("none") {
        Ok(None)
    } else if let Some(l) = Level::parse(raw) {
        Ok(Some(l))
    } else {
        eprintln!("error: bad --log-level `{raw}` (use error|warn|info|debug|trace|off)");
        Err(ExitCode::from(2))
    }
}

#[doc(hidden)]
pub fn parse_log_categories(raw: &str, source: &str) -> Result<Vec<Category>, ExitCode> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        eprintln!("error: {source} requires a value");
        return Err(ExitCode::from(2));
    }
    let mut out = Vec::new();
    for part in trimmed.split(',') {
        let name = part.trim();
        if name.is_empty() {
            eprintln!("error: empty category in {source} `{raw}`");
            return Err(ExitCode::from(2));
        }
        match name {
            "all" => out.extend(Category::ALL),
            "none" => out.clear(),
            _ => match Category::parse(name) {
                Some(c) => {
                    if !out.contains(&c) {
                        out.push(c);
                    }
                }
                None => {
                    eprintln!("error: unknown logging category `{name}` in {source}");
                    return Err(ExitCode::from(2));
                }
            },
        }
    }
    Ok(out)
}

#[doc(hidden)]
pub fn is_bool_key(key: &str) -> bool {
    matches!(
        key,
        "sh_index"
            | "block_filter_index"
            | "prune_seqsigwit"
            | "datadir_hdd"
            | "sp_tweaks"
            | "sh_totals"
            | "sh_spend_index"
            | "sh_unspent"
            | "esplora_block_template"
            | "electrum_onion"
            | "esplora_onion"
            | "electrum_i2p"
            | "esplora_i2p"
            | "blocks_only"
            | "prefill_compact"
            | "peer_mempool_sync"
            | "persist_mempool"
            | "net_permission_relay"
            | "net_permission_force_relay"
            | "no_seeds"
            | "no_listen"
            | "no_discover"
            | "discover_from_peers"
            | "listen_onion"
            | "cjdns_reachable"
            | "proxy_randomize"
            | "i2p_accept_incoming"
            | "inhibit_suspend"
            | "metrics"
            | "rest"
            | "trusted"
            | "always_relay"
            | "relay"
            | "rpc"
    )
}

#[doc(hidden)]
pub fn is_optional_addr_key(key: &str) -> bool {
    matches!(
        key,
        "rpc_listen"
            | "electrum_listen"
            | "esplora_listen"
            | "health_listen"
            | "tor_control"
            | "i2p_sam"
    )
}

#[doc(hidden)]
pub fn looks_like_flag(s: &str) -> bool {
    s.starts_with("--") || matches!(s, "-h" | "-V")
}

#[doc(hidden)]
pub fn parse_cli_flag(
    args: &[OsString],
    i: &mut usize,
    flag: &str,
) -> Result<Option<(String, String)>, ExitCode> {
    let rest = if let Some(r) = flag.strip_prefix("--") {
        r
    } else {
        eprintln!("error: unknown argument `{flag}`");
        return Err(ExitCode::from(2));
    };
    if rest.is_empty() {
        eprintln!("error: unknown argument `{flag}`");
        return Err(ExitCode::from(2));
    }
    let (name, eq_val) = match rest.split_once('=') {
        Some((n, v)) => (n, Some(v)),
        None => (rest, None),
    };
    let key = name.replace('-', "_");
    if matches!(
        key.as_str(),
        "smoke" | "help" | "version" | "conf" | "log_level" | "log_categories"
    ) {
        eprintln!("error: unknown argument `{flag}`");
        return Err(ExitCode::from(2));
    }
    let val = if let Some(v) = eq_val {
        *i += 1;
        v.to_string()
    } else if is_bool_key(&key) {
        *i += 1;
        "1".to_string()
    } else if is_optional_addr_key(&key) {
        *i += 1;
        if *i >= args.len() {
            String::new()
        } else {
            let next = args[*i].to_string_lossy().into_owned();
            if looks_like_flag(&next) {
                String::new()
            } else {
                *i += 1;
                next
            }
        }
    } else {
        *i += 1;
        if *i >= args.len() {
            eprintln!("error: --{name} requires a value");
            return Err(ExitCode::from(2));
        }
        let next = args[*i].to_string_lossy().into_owned();
        if looks_like_flag(&next) {
            eprintln!("error: --{name} requires a value");
            return Err(ExitCode::from(2));
        }
        *i += 1;
        next
    };
    Ok(Some((key, val)))
}

#[doc(hidden)]
pub fn print_run_err(e: &crate::error::NodeError) {
    match e {
        crate::error::NodeError::Init(_) => eprintln!("{e}"),
        crate::error::NodeError::Locked(_) => eprintln!("Error: {e}"),
        _ => error!("{e}"),
    }
}

#[doc(hidden)]
pub fn cli_apply_err(e: crate::error::NodeError) -> ExitCode {
    match e {
        crate::error::NodeError::Init(_) => {
            eprintln!("{e}");
            ExitCode::from(1)
        }
        other => {
            eprintln!("error: {other}");
            ExitCode::from(2)
        }
    }
}

#[doc(hidden)]
pub fn blocking_pool_size() -> usize {
    rbitcoin_net::blocking_pool_size()
}

/// API store-read slots. `flag` of `N >= 1` wins over `hdd`. Omitted or `0`
/// with `hdd` is 1. Otherwise one less than `parallelism`, and at least 1.
#[doc(hidden)]
pub fn store_read_budget(hdd: bool, parallelism: usize, flag: Option<usize>) -> usize {
    match flag {
        Some(n) if n >= 1 => n,
        _ if hdd => 1,
        _ => parallelism.saturating_sub(1).max(1),
    }
}

#[doc(hidden)]
pub fn node_tokio_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(blocking_pool_size())
        .thread_name("tokio-rt-worker")
        .build()
}
