use rbitcoin_consensus::Milestone;
use rbitcoin_node::config::*;
use rbitcoin_node::error::NodeError;
use rbitcoin_primitives::Network;
use rbitcoin_store::HeadScale;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn tmp() -> PathBuf {
    rbitcoin_store::testutil::fresh_path("node-cfg")
}

#[test]
fn conf_error_names_the_file_and_line() {
    let dir = std::env::temp_dir().join(format!("rbitcoin-conf-line-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("bad.conf");
    std::fs::write(&path, "secret-token-xyz\n").unwrap();
    let err = NodeConfig::default()
        .merge_conf_file(&path)
        .unwrap_err()
        .to_string();
    assert!(err.contains("bad.conf:1"), "{err}");
    assert!(err.contains("expected key=value"), "{err}");
    assert!(!err.contains("secret-token-xyz"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn check_blocks_apply_kv_zero_is_all() {
    let mut c = NodeConfig::default();
    assert_eq!(c.check_blocks, None);
    assert_eq!(c.check_blocks_window(), rbitcoin_store::VERIFY_TIP_BLOCKS);
    assert_eq!(c.apply_kv("check_blocks", "6").unwrap(), ConfApply::Applied);
    assert_eq!(c.check_blocks, Some(6));
    assert_eq!(c.check_blocks_window(), 6);
    assert_eq!(c.apply_kv("check-blocks", "0").unwrap(), ConfApply::Applied);
    assert_eq!(c.check_blocks, Some(0));
    assert_eq!(c.check_blocks_window(), 0);
    assert_eq!(
        c.apply_kv("check_blocks", "-1").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.check_blocks, Some(-1));
    assert_eq!(c.check_blocks_window(), 0);
    let bad = c.apply_kv("check_blocks", "nope").unwrap_err();
    assert!(bad.to_string().contains("check-blocks"), "{bad}");
    assert_eq!(
        c.apply_kv("checkblocks", "6").unwrap(),
        ConfApply::Unknown("checkblocks".into())
    );
}

#[test]
fn max_tip_age_rejects_a_negative_and_keeps_zero() {
    let mut c = NodeConfig::default();
    let err = c.apply_kv("max_tip_age", "-1").unwrap_err();
    assert!(err.to_string().contains("max_tip_age"), "{err}");
    assert_eq!(c.max_tip_age_secs, None);
    assert_eq!(c.apply_kv("max_tip_age", "0").unwrap(), ConfApply::Applied);
    assert_eq!(c.max_tip_age_secs, Some(0));
}

#[cfg(unix)]
#[test]
fn existing_datadir_cold_keeps_its_mode() {
    use std::os::unix::fs::PermissionsExt;
    let root = tmp();
    let cold = root.join("cold");
    std::fs::create_dir_all(&cold).unwrap();
    std::fs::set_permissions(&cold, std::fs::Permissions::from_mode(0o755)).unwrap();
    let data = root.join("data");
    let mut c = NodeConfig::default().with_datadir(&data);
    c.apply_kv("datadir_cold", cold.to_str().unwrap()).unwrap();
    c.ensure_datadir().unwrap();
    let mode = std::fs::metadata(&cold).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o755);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn prefillcompact_cli_conf_default_on() {
    let mut c = NodeConfig::default();
    assert!(c.prefill_compact);
    match c.apply_kv("prefillcompact", "0").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "prefillcompact"),
        other => panic!("{other:?}"),
    }
    assert!(c.prefill_compact);
    assert_eq!(
        c.apply_kv("prefill_compact", "0").unwrap(),
        ConfApply::Applied
    );
    assert!(!c.prefill_compact);
    assert_eq!(
        c.apply_kv("prefill_compact", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(c.prefill_compact);
}

#[test]
fn tor_control_password_rejects_a_line_break() {
    let mut c = NodeConfig::default();
    let err = c
        .apply_kv("tor_control_password", "a\nb")
        .unwrap_err()
        .to_string();
    assert!(err.contains("CR"), "{err}");
    c.apply_kv("tor_control_password", "pw").unwrap();
    assert_eq!(c.tor.password.as_deref(), Some("pw"));
}

#[test]
fn i2p_inbound_is_independent_of_tcp_listeners_and_needs_capacity() {
    let mut cfg = NodeConfig::default();
    cfg.apply_kv("listen", "0").unwrap();
    cfg.apply_kv("i2p_sam", "127.0.0.1:7656").unwrap();
    cfg.apply_kv("i2p_accept_incoming", "1").unwrap();
    cfg.validate().unwrap();
    assert_eq!(cfg.listen.start_p2p_bind(cfg.network), None);
    cfg.apply_kv("listen", "[::1]:8334=onion").unwrap();
    cfg.validate().unwrap();
    cfg.apply_kv("max_inbound", "0").unwrap();
    let err = cfg.validate().unwrap_err().to_string();
    assert!(
        err.contains("i2p-accept-incoming") && err.contains("max-inbound"),
        "{err}"
    );
    cfg.apply_kv("max_inbound", "8").unwrap();
    cfg.validate().unwrap();
}

#[test]
fn external_ip_accepts_a_v3_onion_and_rejects_garbage() {
    use rbitcoin_net::netaddr::ExternalEndpoint;

    let mut c = NodeConfig::default();
    let onion = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion";
    assert_eq!(
        c.apply_kv("external_ip", onion).unwrap(),
        ConfApply::Applied
    );
    assert!(matches!(
        c.listen.external_endpoints.as_slice(),
        [ExternalEndpoint::BareOnion(_)]
    ));
    let err = c
        .apply_kv("external_ip", "not-an-address")
        .unwrap_err()
        .to_string();
    assert!(err.contains("external_ip"), "{err}");
    c.apply_kv("external_ip", "42.42.42.42").unwrap();
    assert_eq!(c.listen.external_endpoints.len(), 2);
    for endpoint in [
        "42.42.42.42:28333",
        "[2606:4700::1]:28334",
        &format!("{onion}:28335"),
    ] {
        assert_eq!(
            c.apply_kv("external_ip", endpoint).unwrap(),
            ConfApply::Applied
        );
    }
    for endpoint in [
        "42.42.42.42:0",
        "example.org:28333",
        &format!("{}.onion", "a".repeat(56)),
        &format!("{}.onion:28335", "a".repeat(56)),
    ] {
        assert!(c.apply_kv("external_ip", endpoint).is_err(), "{endpoint}");
    }
}

#[test]
fn apply_kv_is_the_conf_setter_and_unknown_is_not_error() {
    let mut c = NodeConfig::default();
    assert_eq!(
        c.apply_kv("network", "regtest").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.network, Network::Regtest);
    assert_eq!(
        c.apply_kv("datadir", "/tmp/rb-apply-kv").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.datadir.path(), Path::new("/tmp/rb-apply-kv"));
    match c.apply_kv("not-a-real-key", "1").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "not-a-real-key"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn rpc_socket_moves_the_socket_out_of_the_datadir() {
    let mut c = NodeConfig::default().with_datadir(Path::new("/var/lib/rbitcoin"));
    assert_eq!(c.rpc_socket_path(), Path::new("/var/lib/rbitcoin/rpc.sock"));
    assert_eq!(
        c.apply_kv("rpc_socket", "/run/rbitcoin/rpc.sock").unwrap(),
        ConfApply::Applied
    );
    assert!(c.rpc.socket, "rpc_socket implies rpc");
    assert_eq!(c.rpc_socket_path(), Path::new("/run/rbitcoin/rpc.sock"));
    let err = NodeConfig::default()
        .apply_kv("rpc_socket", "")
        .unwrap_err()
        .to_string();
    assert!(err.contains("rpc_socket requires a path"), "{err}");
}

#[test]
fn blocks_dir_is_not_an_operator_key() {
    let mut c = NodeConfig::default();
    assert_eq!(
        c.apply_kv("blocks_dir", "/tmp/x").unwrap(),
        ConfApply::Unknown("blocks_dir".into())
    );
    assert_eq!(
        c.apply_kv("blocks-dir", "/tmp/x").unwrap(),
        ConfApply::Unknown("blocks-dir".into())
    );
    assert_eq!(
        c.apply_kv("blocksdir", "/tmp/x").unwrap(),
        ConfApply::Unknown("blocksdir".into())
    );
}

#[test]
fn duplicate_listen_is_init_error() {
    let mut c = NodeConfig::default();
    assert_eq!(
        c.apply_kv("listen", "127.0.0.1:18444").unwrap(),
        ConfApply::Applied
    );
    let err = c.apply_kv("listen", "127.0.0.1:18444").unwrap_err();
    assert!(
        err.to_string().contains("Duplicate binding configuration"),
        "{err}"
    );
}

#[test]
fn sv2_tp_apply_kv_and_listen_requires_authority() {
    let mut c = NodeConfig::default().with_datadir(tmp());
    assert_eq!(c.sv2_tp_listen, None);
    assert_eq!(c.sv2_tp_cert_validity_secs, 3600);
    assert_eq!(c.sv2_tp_stale_grace, Duration::from_secs(10));
    assert_eq!(c.sv2_tp_idle_timeout, Duration::ZERO);
    assert_eq!(c.sv2_tp_fee_delta, 1000);
    assert_eq!(c.sv2_tp_template_interval, Duration::from_secs(5));
    assert_eq!(c.sv2_tp_netgroup_sessions, 4);
    for (k, v) in [
        ("sv2_tp_listen", "127.0.0.1:8442"),
        ("sv2_tp_cert_validity", "600"),
        ("sv2_tp_stale_grace", "0"),
        ("sv2_tp_idle_timeout", "86400"),
        ("sv2_tp_fee_delta", "0"),
        ("sv2_tp_template_interval", "86400"),
        ("sv2_tp_netgroup_sessions", "8"),
    ] {
        assert_eq!(c.apply_kv(k, v).unwrap(), ConfApply::Applied);
    }
    assert_eq!(c.sv2_tp_listen, Some("127.0.0.1:8442".parse().unwrap()));
    assert_eq!(c.sv2_tp_cert_validity_secs, 600);
    assert_eq!(c.sv2_tp_stale_grace, Duration::ZERO);
    assert_eq!(c.sv2_tp_idle_timeout, Duration::from_secs(86400));
    assert_eq!(c.sv2_tp_fee_delta, 0);
    assert_eq!(c.sv2_tp_template_interval, Duration::from_secs(86400));
    assert_eq!(c.sv2_tp_netgroup_sessions, 8);
    let no_auth = c.validate().unwrap_err();
    assert!(
        format!("{no_auth}").contains("sv2-tp-authority-sec"),
        "{no_auth}"
    );
    assert_eq!(
        c.apply_kv("sv2_tp_authority_sec", &"07".repeat(32))
            .unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.sv2_tp_authority_sec, Some(Sv2AuthoritySecret([7; 32])));
    assert!(c.validate().is_ok());

    let zero = "00".repeat(32);
    let not_hex = "zz".repeat(32);
    for (k, v) in [
        ("sv2_tp_listen", "nope"),
        ("sv2_tp_authority_sec", "07"),
        ("sv2_tp_authority_sec", zero.as_str()),
        ("sv2_tp_authority_sec", not_hex.as_str()),
        ("sv2_tp_cert_validity", "0"),
        ("sv2_tp_stale_grace", "-1"),
        ("sv2_tp_stale_grace", "86401"),
        ("sv2_tp_idle_timeout", "-1"),
        ("sv2_tp_idle_timeout", "86401"),
        ("sv2_tp_cert_validity", "4294967296"),
        ("sv2_tp_fee_delta", "-1"),
        ("sv2_tp_template_interval", "0"),
        ("sv2_tp_template_interval", "86401"),
        ("sv2_tp_netgroup_sessions", "0"),
        ("sv2_tp_netgroup_sessions", "9"),
    ] {
        let e = format!("{}", c.apply_kv(k, v).unwrap_err());
        assert!(e.contains(k), "garbage must name the knob: {e}");
    }
}

#[test]
fn sv2_tp_authority_sec_file_reads_the_key_off_argv() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let mut c = NodeConfig::default().with_datadir(dir.clone());
    let key = dir.join("sv2-authority.key");
    std::fs::write(&key, format!("{}\n", "07".repeat(32))).unwrap();
    let path = key.to_str().unwrap();
    assert_eq!(
        c.apply_kv("sv2_tp_authority_sec_file", path).unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.sv2_tp_authority_sec, Some(Sv2AuthoritySecret([7; 32])));

    let bad = dir.join("sv2-bad.key");
    std::fs::write(&bad, "00".repeat(32)).unwrap();
    let missing = dir.join("sv2-missing.key");
    for p in [&bad, &missing] {
        let e = format!(
            "{}",
            c.apply_kv("sv2_tp_authority_sec_file", p.to_str().unwrap())
                .unwrap_err()
        );
        assert!(e.contains("sv2_tp_authority_sec_file"), "{e}");
        assert!(!e.contains(&"00".repeat(32)), "never echo the key: {e}");
    }
}

/// An operator who passes the key itself to the file knob, or logs the
/// config, must not see the key printed.
#[test]
fn sv2_tp_authority_secret_never_prints() {
    let hex = "07".repeat(32);
    let mut c = NodeConfig::default();
    c.apply_kv("sv2_tp_authority_sec", &hex).unwrap();
    let dbg = format!("{c:?}");
    assert!(dbg.contains("sv2_tp_authority_sec"), "{dbg}");
    assert!(!dbg.contains("[7, 7"), "never print the key: {dbg}");
    assert!(!dbg.contains(&hex), "never print the key: {dbg}");

    let e = format!(
        "{}",
        c.apply_kv("sv2_tp_authority_sec_file", &hex).unwrap_err()
    );
    assert!(e.contains("sv2_tp_authority_sec_file"), "{e}");
    assert!(!e.contains(&hex), "never echo the key: {e}");
}

/// key-utils 1.2.0 vector: SRI configs carry the authority secret as
/// `Secp256k1SecretKey` base58check; its pubkey is the one the TP prints.
#[test]
fn sv2_tp_authority_sec_takes_key_utils_base58check() {
    let secret = "zmBEmPhqo3A92FkiLVvyCz6htc3e53ph3ZbD4ASqGaLjwnFLi";
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("sv2-authority.key");
    std::fs::write(&file, format!("{secret}\n")).unwrap();
    for (k, v) in [
        ("sv2_tp_authority_sec", secret),
        ("sv2_tp_authority_sec_file", file.to_str().unwrap()),
    ] {
        let mut c = NodeConfig::default().with_datadir(dir.clone());
        assert_eq!(c.apply_kv(k, v).unwrap(), ConfApply::Applied);
        let kp = bitcoin::secp256k1::Keypair::from_seckey_slice(
            &bitcoin::secp256k1::Secp256k1::new(),
            &c.sv2_tp_authority_sec.unwrap().0,
        )
        .unwrap();
        let mut pk = vec![1, 0];
        pk.extend(kp.x_only_public_key().0.serialize());
        assert_eq!(
            bitcoin::base58::encode_check(&pk),
            "9bDuixKmZqAJnrmP746n8zU1wyAQRrus7th9dxnkPg6RzQvCnan"
        );
    }
    let mut c = NodeConfig::default();
    let bad_check = format!("{}1", &secret[..secret.len() - 1]);
    let e = format!(
        "{}",
        c.apply_kv("sv2_tp_authority_sec", &bad_check).unwrap_err()
    );
    assert!(e.contains("sv2_tp_authority_sec"), "{e}");
    assert!(!e.contains(&bad_check), "never echo the key: {e}");
}

#[test]
fn sh_totals_apply_kv() {
    let mut c = NodeConfig::default();
    assert!(!c.sh_totals, "sh_totals defaults off");
    assert_eq!(c.apply_kv("sh_totals", "1").unwrap(), ConfApply::Applied);
    assert!(c.sh_totals);
    assert_eq!(c.apply_kv("sh_totals", "0").unwrap(), ConfApply::Applied);
    assert!(!c.sh_totals);
}

#[test]
fn max_sh_creates_and_esplora_block_template_apply_kv() {
    let mut c = NodeConfig::default();
    assert_eq!(c.max_sh_creates, rbitcoin_query::DEFAULT_MAX_SH_CREATES);
    assert!(!c.esplora_block_template);
    assert_eq!(
        c.apply_kv("max_sh_creates", "100").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.max_sh_creates, 100);
    match c.apply_kv("maxshcreates", "7").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "maxshcreates"),
        other => panic!("{other:?}"),
    }
    assert_eq!(c.apply_kv("sh_index", "1").unwrap(), ConfApply::Applied);
    assert!(c.shindex);
    assert_eq!(c.apply_kv("sp_tweaks", "1").unwrap(), ConfApply::Applied);
    assert!(c.sptweaks);
    assert_eq!(
        c.apply_kv("sp_tweaks_dust", "546").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.sptweaks_dust, 546);
    assert_eq!(c.max_sh_creates, 100);
    assert_eq!(
        c.apply_kv("heavy_sh_creates", "250").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.heavy_sh_creates, 250);
    let bad = c.apply_kv("heavy_sh_creates", "nope").unwrap_err();
    assert!(format!("{bad}").contains("heavy_sh_creates"), "{bad}");
    let bad = c.apply_kv("max_sh_creates", "nope").unwrap_err();
    assert!(
        format!("{bad}").contains("max_sh_creates"),
        "garbage must name the knob: {bad}"
    );
    assert_eq!(
        c.apply_kv("esplora_block_template", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(c.esplora_block_template);
    match c.apply_kv("esplorablocktemplate", "0").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "esplorablocktemplate"),
        other => panic!("{other:?}"),
    }
    assert!(c.esplora_block_template);
}

#[test]
fn concatenated_index_conf_keys_are_unknown() {
    let mut c = NodeConfig::default();
    match c.apply_kv("shindex", "1").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "shindex"),
        other => panic!("{other:?}"),
    }
    match c.apply_kv("sptweaks", "1").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "sptweaks"),
        other => panic!("{other:?}"),
    }
    match c.apply_kv("sptweaks_dust", "1").unwrap() {
        ConfApply::Unknown(k) => assert_eq!(k, "sptweaks_dust"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn whitelist_parse_errors_match_core() {
    let mut c = NodeConfig::default();
    let err = c
        .apply_kv("net-permission", "in,out@127.0.0.1")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Only direction was set, no permissions"),
        "{err}"
    );
    let err = c
        .apply_kv("net-permission", "oopsie@127.0.0.1")
        .unwrap_err();
    assert!(err.to_string().contains("Invalid P2P permission"), "{err}");
    let err = c
        .apply_kv("net-permission", "noban@127.0.0.1:230")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Invalid netmask specified in --net-permission"),
        "{err}"
    );
    let err = c
        .apply_kv("net-permission-bind", "noban@127.0.0.1/10")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Cannot resolve --net-permission-bind address"),
        "{err}"
    );
    assert_eq!(
        c.apply_kv("net-permission", "127.0.0.1").unwrap(),
        ConfApply::Applied
    );
    let t = c.finalized_net_perms();
    let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    let bind = "127.0.0.1:18444".parse().unwrap();
    assert_eq!(
        t.strings_for(ip, true, bind),
        ["noban", "relay", "mempool", "download"]
    );
    c.net_permission_relay = false;
    let t = c.finalized_net_perms();
    assert_eq!(
        t.strings_for(ip, true, bind),
        ["noban", "mempool", "download"]
    );
    let mut c2 = NodeConfig::default();
    c2.apply_kv("net-permission-bind", "noban@127.0.0.1:18445")
        .unwrap();
    assert_eq!(
        c2.listen.p2p,
        P2pListen::Socket("127.0.0.1:18445".parse().unwrap()),
        "net_permission_bind listens"
    );
    assert_eq!(c2.net_perms.whitebind.len(), 1);
}

#[test]
fn default_datadir_is_native_cwd_relative() {
    let p = NodeConfig::default_datadir();
    assert_eq!(p, PathBuf::from(".").join("datadir"));
    assert_eq!(NodeConfig::default().datadir.path(), p.as_path());
    let store = p.join("store");
    #[cfg(windows)]
    {
        let s = store.to_string_lossy();
        assert!(
            !s.contains('/'),
            "default datadir must use Windows separators, got {s}"
        );
        assert_eq!(p.to_str(), Some(r".\datadir"));
    }
    #[cfg(not(windows))]
    {
        assert_eq!(p.to_str(), Some("./datadir"));
        assert_eq!(store.to_str(), Some("./datadir/store"));
    }
}

#[test]
fn store_layout_default_is_mainnet_tiny_builder_is_tiny() {
    let mainnet = NodeConfig::default();
    assert_eq!(mainnet.head_scale, HeadScale::Mainnet);
    assert_eq!(mainnet.store_layout().head_scale, HeadScale::Mainnet);
    assert_eq!(mainnet.store_layout().header_slots(), 1 << 22);
    assert_eq!(mainnet.store_layout().sh_shard_count(), 64);
    // Do not create those files in the default suite.

    let tiny = NodeConfig::default().with_tiny_heads();
    assert_eq!(tiny.head_scale, HeadScale::Tiny);
    assert_eq!(tiny.store_layout().head_scale, HeadScale::Tiny);
    assert_eq!(tiny.store_layout().header_slots(), 64);
    assert_eq!(tiny.store_layout().sh_shard_count(), 1);

    let dir = tmp();
    let mut split = NodeConfig::default().with_datadir(&dir).with_tiny_heads();
    split.datadir.cold = Some(dir.join("cold"));
    assert_eq!(split.store_layout().head_scale, HeadScale::Tiny);
    assert_eq!(
        split.store_layout().cold_dir.as_deref(),
        Some(dir.join("cold").join("store").as_path())
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn builders_paths_milestone_and_ensure() {
    let dir = tmp();
    let cfg = NodeConfig::default()
        .with_datadir(&dir)
        .with_network(Network::Regtest)
        .with_p2p_listen("127.0.0.1:0".parse().unwrap());
    assert_eq!(cfg.network, Network::Regtest);
    assert_eq!(cfg.store_path(), dir.join("store"));
    assert_eq!(cfg.store_cold_path(), None);
    assert_eq!(cfg.mempool_path(), dir.join("mempool"));
    assert_eq!(cfg.listen.max_inbound, DEFAULT_MAX_INBOUND);
    assert!(!cfg.listen.max_inbound_explicit);
    cfg.ensure_datadir().unwrap();
    assert!(dir.join("store").is_dir());
    assert!(dir.join("mempool").is_dir());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        extern "C" {
            fn umask(mask: u32) -> u32;
        }
        let fresh = dir.join("umask-fresh");
        let _ = std::fs::remove_dir_all(&fresh);
        // SAFETY: `umask` is process-global. This test restores `prev` before the asserts.
        let prev = unsafe { umask(0o022) };
        let created = NodeConfig::default().with_datadir(&fresh).with_tiny_heads();
        created.ensure_datadir().unwrap();
        let mode = std::fs::metadata(&fresh).unwrap().permissions().mode() & 0o777;
        std::fs::set_permissions(&fresh, std::fs::Permissions::from_mode(0o755)).unwrap();
        created.ensure_datadir().unwrap();
        let kept = std::fs::metadata(&fresh).unwrap().permissions().mode() & 0o777;
        // SAFETY: restores the umask saved above.
        unsafe { umask(prev) };
        assert_eq!(mode, 0o700, "new datadir under umask 0022 is {mode:o}");
        assert_eq!(
            kept, 0o755,
            "an existing datadir is not chmodded, got {kept:o}"
        );
        let _ = std::fs::remove_dir_all(&fresh);
    }
    cfg.ensure_datadir().unwrap();
    let cold = dir.join("cold");
    let mut split = NodeConfig::default().with_datadir(&dir);
    split.datadir.cold = Some(cold.clone());
    assert_eq!(
        split.store_cold_path().as_deref(),
        Some(cold.join("store").as_path())
    );
    split.ensure_datadir().unwrap();
    assert!(cold.join("store").is_dir());
    let mut same = NodeConfig::default().with_datadir(&dir);
    same.datadir.cold = Some(dir.clone());
    assert!(same.validate().unwrap_err().to_string().contains("differ"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn operator_knob_defaults_and_fields() {
    let mut cfg = NodeConfig::default();
    cfg.listen.max_inbound = 42;
    cfg.listen.max_inbound_explicit = true;
    assert_eq!(cfg.listen.max_inbound, 42);
    assert_eq!(
        NodeConfig::default().listen.max_inbound,
        DEFAULT_MAX_INBOUND
    );
}

#[test]
fn max_inbound_conf_is_explicit_not_core_total_slots() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("mi.conf");
    std::fs::write(&conf, "max_inbound=40\n").unwrap();
    let mut cfg = NodeConfig::default().with_datadir(dir.join("d"));
    cfg.merge_conf_file(&conf).unwrap();
    assert_eq!(cfg.listen.max_inbound, 40);
    assert!(cfg.listen.max_inbound_explicit);

    let conf2 = dir.join("mc.conf");
    std::fs::write(&conf2, "maxconnections=32\n").unwrap();
    let mut cfg2 = NodeConfig::default().with_datadir(dir.join("d2"));
    let err = cfg2.merge_conf_file(&conf2).unwrap_err().to_string();
    assert!(err.contains("unknown key"), "{err}");
    assert!(err.contains("maxconnections"), "{err}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn native_permission_and_ibd_knobs_apply() {
    let mut cfg = NodeConfig::default();
    assert_eq!(cfg.apply_kv("trusted", "1").unwrap(), ConfApply::Applied);
    assert!(cfg.trusted);
    assert_eq!(
        cfg.apply_kv("always-relay", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(cfg.always_relay);
    assert_eq!(cfg.apply_kv("relay", "1").unwrap(), ConfApply::Applied);
    assert!(cfg.relay);
    assert_eq!(
        cfg.apply_kv("min-chain-work", "0x65").unwrap(),
        ConfApply::Applied
    );
    assert!(cfg.minimum_chain_work.is_some());
    assert_eq!(
        cfg.apply_kv("max-tip-age", "3600").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(cfg.max_tip_age_secs, Some(3600));
    assert_eq!(
        cfg.apply_kv("blocks-only", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(cfg.mempool.blocksonly);
    assert_eq!(cfg.apply_kv("ua-comment", "x").unwrap(), ConfApply::Applied);
    assert_eq!(cfg.uacomments.as_slice(), ["x"]);
    assert_eq!(
        cfg.apply_kv("chain", "regtest").unwrap(),
        ConfApply::Unknown("chain".into())
    );
    assert_eq!(
        cfg.apply_kv("whitelist", "noban@127.0.0.1").unwrap(),
        ConfApply::Unknown("whitelist".into())
    );
    assert_eq!(
        cfg.apply_kv("maxconnections", "32").unwrap(),
        ConfApply::Unknown("maxconnections".into())
    );
    assert_eq!(
        cfg.apply_kv("assumevalid_height", "0").unwrap(),
        ConfApply::Unknown("assumevalid_height".into())
    );
}

#[test]
fn ensure_datadir_rejects_file_path_after_parent_exists() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let file_as_dir = dir.join("notadir");
    std::fs::write(&file_as_dir, b"x").unwrap();
    let cfg = NodeConfig::default().with_datadir(&file_as_dir);
    assert!(cfg.ensure_datadir().is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ensure_datadir_rejects_file_as_subdir() {
    let dir = tmp();
    let cfg = NodeConfig::default().with_datadir(&dir);
    cfg.ensure_datadir().unwrap();
    // Make store a file so recreate fails.
    let _ = std::fs::remove_dir_all(dir.join("store"));
    std::fs::write(dir.join("store"), b"x").unwrap();
    let err = cfg.ensure_datadir().unwrap_err();
    let msg = format!("{err}");
    assert!(
        msg.contains("store") || msg.contains("datadir") || msg.contains("File exists"),
        "{msg}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn validate_checks_rpc_cookie_at_startup() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let cookie = dir.join("rpc.cookie");
    let mut cfg = NodeConfig::default().with_datadir(dir.clone());
    cfg.rpc.cookie_file = Some(cookie.clone());
    cfg.rpc.listen_default = true;
    let err = cfg.validate().unwrap_err().to_string();
    assert!(err.contains("read RPC cookie"), "missing file: {err}");
    std::fs::write(&cookie, "__cookie__:secret\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let err = cfg.validate().unwrap_err().to_string();
    assert!(err.contains("line ending"), "{err}");
    std::fs::write(&cookie, "__cookie__:secret").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("--rpc-cookie-perms owner"), "{err}");
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o640)).unwrap();
        cfg.rpc.cookie_perms = rbitcoin_rpc::RpcCookiePerms::Group;
        cfg.validate()
            .expect("0640 is within --rpc-cookie-perms group");
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("--rpc-cookie-perms group"), "{err}");
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o660)).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("--rpc-cookie-perms group"), "{err}");
        cfg.rpc.cookie_perms = rbitcoin_rpc::RpcCookiePerms::All;
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o666)).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("--rpc-cookie-perms all"), "{err}");
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o644)).unwrap();
        cfg.validate()
            .expect("0644 is within --rpc-cookie-perms all");
        std::fs::set_permissions(&cookie, std::fs::Permissions::from_mode(0o600)).unwrap();
        cfg.rpc.cookie_perms = rbitcoin_rpc::RpcCookiePerms::Owner;
    }
    cfg.validate()
        .expect("Core-format cookie with --rpc-listen");
    cfg.rpc.listen_default = false;
    let err = cfg.validate().unwrap_err().to_string();
    assert!(err.contains("TCP only"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn validate_rejects_zero_peer_caps_and_empty_datadir() {
    let mut cfg = NodeConfig::default();
    cfg.datadir.path = PathBuf::new();
    assert!(cfg.validate().is_err());
    let mut cfg = NodeConfig::default().with_datadir(tmp());
    cfg.listen.max_outbound = 0;
    assert!(cfg.validate().is_err());
    cfg.listen.max_outbound = 1;
    cfg.listen.max_inbound = 0;
    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.milestone(), Milestone::NONE);
    cfg.milestone_height = 10;
    assert_eq!(cfg.milestone().height, 10);
}

#[test]
fn conf_keys_parse_and_error_paths() {
    let dir = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("full.conf");
    std::fs::write(
        &conf,
        "listen=127.0.0.1:18444\n\
         connect=127.0.0.1:18445\n\
         sh_index=1\n\
         electrum_listen=127.0.0.1:50001\n\
         esplora_listen=127.0.0.1:3000\n\
         rpc_listen=127.0.0.1:8332\n\
         milestone=100\n\
         max_outbound=8\n\
         max_inbound=32\n\
         mempool_size_mb=50\n\
         log_level=info\n\
         no_seeds=0\n\
         network=regtest\n",
    )
    .unwrap();
    let mut cfg = NodeConfig::default().with_datadir(dir.join("d"));
    cfg.merge_conf_file(&conf).unwrap();
    assert_eq!(cfg.network, Network::Regtest);
    assert!(matches!(cfg.listen.p2p, P2pListen::Socket(_)));
    assert_eq!(cfg.listen.connect.len(), 1);
    assert!(cfg.shindex);
    assert!(!cfg.sptweaks);
    assert!(cfg.listen.electrum.is_some());
    assert!(cfg.listen.esplora.is_some());
    assert!(cfg.rpc.listen.is_some());
    assert_eq!(cfg.milestone_height, 100);
    assert_eq!(cfg.listen.max_outbound, 8);
    assert_eq!(cfg.listen.max_inbound, 32);
    assert!(cfg.listen.max_inbound_explicit);
    assert_eq!(cfg.mempool.max_weight, 50_000_000);
    assert_eq!(cfg.conf_log_level.as_deref(), Some("info"));
    assert!(cfg.listen.use_seeds); // no_seeds=0 → seeds on

    for (body, needle) in [
        ("listen=not-an-addr\n", "listen"),
        ("electrum_listen=bad\n", "electrum"),
        ("esplora_listen=bad\n", "esplora"),
        ("health_listen=bad\n", "health"),
        ("mempool_size_mb=0\n", "mempool"),
        ("log_level=\n", "log_level"),
        ("network=notanet\n", "network"),
        ("milestone=x\n", "milestone"),
        ("no_seeds=2\n", "no_seeds"),
        ("no_discover=y\n", "no_discover"),
    ] {
        let p = dir.join(format!("bad-{needle}.conf"));
        std::fs::write(&p, body).unwrap();
        let mut c = NodeConfig::default().with_datadir(dir.join("dx"));
        let err = c.merge_conf_file(&p).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.to_ascii_lowercase().contains(needle)
                || msg.contains("conf")
                || msg.contains("parse"),
            "body={body:?} msg={msg}"
        );
    }

    let file_dd = dir.join("not-a-dir");
    std::fs::write(&file_dd, b"x").unwrap();
    let cfg_f = NodeConfig::default().with_datadir(&file_dd);
    assert!(cfg_f.ensure_datadir().is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The SHRINCSnet settings of `docs/operator/operations.md`, as a node reads
/// them: PortlandHODL's post-quantum signet. Its challenge and 150-second
/// blocks give its message start, `p2mr@1850` turns on P2MR and
/// OP_CHECKSHRINCS* at the height where SHRINCSnet turns on HashCover, and
/// its seed is a `connect=` host, which catch-up dials. A `seed_node=` alone
/// would leave a fresh node with no catch-up target.
#[test]
fn shrincsnet_settings_from_the_operator_docs() {
    let doc = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operator/operations.md"),
    )
    .unwrap();
    let section = &doc[doc.find("### SHRINCSnet").expect("SHRINCSnet section")..];
    let block = section
        .split("```")
        .nth(1)
        .expect("SHRINCSnet settings block");
    let dir = std::env::temp_dir().join(format!("rbitcoin-shrincsnet-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("bitcoin.conf");
    std::fs::write(&conf, block).unwrap();
    let mut cfg = NodeConfig::default().with_datadir(dir.join("data"));
    cfg.merge_conf_file(&conf).unwrap();
    cfg.validate().unwrap();
    let p = cfg.chain_params().unwrap();
    assert_eq!(p.btc.pow_target_spacing, 150);
    let challenge = p.signet_challenge.as_ref().unwrap();
    assert_eq!(
        rbitcoin_consensus::signet_magic(challenge.as_script()),
        [0x2d, 0xae, 0x4e, 0x98]
    );
    assert!(!p.p2mr_active_at(1849));
    assert!(p.p2mr_active_at(1850));
    assert_eq!(cfg.listen.connect_dns, ["shrincsnet.com:38333"]);
    assert!(cfg.listen.has_pinned_connect());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn testactivationheight_csv_overlay_on_chain_params() {
    let mut cfg = NodeConfig::default();
    cfg.network = Network::Regtest;
    cfg.test_activation_heights.push(("csv".into(), 102));
    let p = cfg.chain_params().unwrap();
    assert_eq!(p.csv_height(), 102);
    assert!(!p.csv_active_at(101));
    assert!(p.csv_active_at(102));
    let plain = NodeConfig::default();
    assert!(plain.mempool.persist);
    assert!(!plain.mempool.blocksonly);
    assert!(plain.prefill_compact);
    assert!(plain.test_activation_heights.is_empty());
    assert_eq!(
        {
            let mut cfg = NodeConfig::default();
            cfg.network = Network::Regtest;
            cfg
        }
        .chain_params()
        .unwrap()
        .csv_height(),
        1
    );
}

#[test]
fn connect_hostname_is_dns_not_netaddr() {
    let mut cfg = NodeConfig::default();
    cfg.apply_kv("head_scale", "tiny").unwrap();
    assert_eq!(cfg.head_scale, HeadScale::Tiny);
    cfg.apply_kv("connect", "tank-0001:18444").unwrap();
    cfg.apply_kv("connect", "bad").unwrap();
    cfg.apply_kv("connect", "tank-0").unwrap();
    cfg.apply_kv("connect", "127.0.0.1:18444").unwrap();
    assert!(cfg
        .listen
        .connect_dns
        .iter()
        .any(|h| h == "tank-0001:18444"));
    assert!(cfg.listen.connect_dns.iter().any(|h| h == "bad"));
    assert!(cfg.listen.connect_dns.iter().any(|h| h == "tank-0"));
    assert_eq!(cfg.listen.connect.len(), 1);
    assert!(cfg.apply_kv("connect", "").is_err());
    assert!(cfg
        .apply_kv("connect", "short.onion:8333")
        .unwrap_err()
        .to_string()
        .contains("bad"));
    assert!(cfg.listen.has_pinned_connect());
}

#[test]
fn conf_unknown_key_is_an_error() {
    let dir = std::env::temp_dir().join(format!("rbitcoin-conf-unknown-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("bad.conf");
    std::fs::write(&path, "not_a_real_key=1\n").unwrap();

    let err = NodeConfig::default()
        .merge_conf_file(&path)
        .unwrap_err()
        .to_string();

    assert!(err.contains("bad.conf:1"), "{err}");
    assert!(err.contains("unknown key"), "{err}");
    assert!(err.contains("not_a_real_key"), "{err}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn network_names_are_recognized_and_reject_invalid() {
    for (name, expected) in [
        ("regtest", Network::Regtest),
        ("signet", Network::Signet),
        ("testnet", Network::Testnet),
        ("testnet4", Network::Testnet4),
        ("testnet5", Network::Testnet5),
    ] {
        let mut c = NodeConfig::default();
        assert_eq!(c.apply_kv(name, "1").unwrap(), ConfApply::Applied);
        assert_eq!(c.network, expected);

        let mut c = NodeConfig::default();
        assert_eq!(c.apply_kv(name, "0").unwrap(), ConfApply::Applied);
        assert_eq!(c.network, Network::Mainnet);

        // `testnet4=` selects the network, as in 0.9.x and Core (#2141).
        let mut c = NodeConfig::default();
        assert_eq!(c.apply_kv(name, "").unwrap(), ConfApply::Applied);
        assert_eq!(c.network, expected, "{name}= with an empty value");

        for bad in ["ture", "yess", "2", "-1", "maybe", "on1"] {
            let mut c = NodeConfig::default();
            let err = c.apply_kv(name, bad).unwrap_err().to_string();
            assert!(err.contains(name), "name={name} bad={bad:?} err={err}");
        }
    }
}

#[test]
fn v1_bind_is_its_own_listener_on_its_own_port() {
    let v1: std::net::SocketAddr = "127.0.0.1:18445".parse().unwrap();
    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("net-permission-bind", "v1,noban@127.0.0.1:18445")
        .unwrap();
    assert_eq!(
        c.listen.p2p,
        P2pListen::Auto,
        "a v1 bind never takes --listen"
    );
    assert_eq!(c.listen.p2p_extra, [v1]);
    assert!(c.validate().is_ok(), "{:?}", c.validate());
    c.apply_kv("tor_control", "127.0.0.1:9051").unwrap();
    c.apply_kv("listen_onion", "1").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(
        err.contains("v1 needs its own port, not the --listen-onion port 18445"),
        "{err}"
    );
    c.apply_kv("listen", "127.0.0.1:18444").unwrap();
    assert_eq!(
        c.listen.p2p,
        P2pListen::Socket("127.0.0.1:18444".parse().unwrap())
    );
    assert_eq!(c.listen.p2p_extra, [v1]);
    assert!(c.validate().is_ok(), "{:?}", c.validate());
    let err = c.apply_kv("listen", "127.0.0.1:18445").unwrap_err();
    assert!(err.to_string().contains("Duplicate binding"), "{err}");
    c.apply_kv("net-permission-bind", "v1,noban@127.0.0.1:18445")
        .unwrap();
    assert_eq!(
        c.listen.p2p_extra,
        [v1],
        "a second v1 grant on a listener already in p2p_extra does not push again"
    );

    // The --listen port also carries Tor and I2P inbound from loopback.
    for (listen, bind) in [
        (None, "v1@127.0.0.1:18444"),
        (Some("127.0.0.1:18444"), "v1@127.0.0.2:18444"),
        (Some("0.0.0.0:8335"), "v1@127.0.0.1:8335"),
        (Some("127.0.0.1:8335"), "v1@127.0.0.1:8335"),
    ] {
        let mut c = NodeConfig::default().with_network(Network::Regtest);
        if let Some(l) = listen {
            c.apply_kv("listen", l).unwrap();
        }
        c.apply_kv("net-permission-bind", bind).unwrap();
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("needs its own port"),
            "{listen:?} {bind}: {err}"
        );
    }

    // Tor and I2P also forward the Electrum and Esplora onions to loopback.
    for (key, listen) in [
        ("electrum-listen", "[::1]:50001"),
        ("esplora-listen", "[::1]:50001"),
    ] {
        let mut c = NodeConfig::default().with_network(Network::Regtest);
        c.apply_kv(key, listen).unwrap();
        c.apply_kv("net-permission-bind", "v1@127.0.0.1:50001")
            .unwrap();
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains(&format!("the --{key} port 50001")),
            "{key}: {err}"
        );
    }

    let mut c = NodeConfig::default();
    let err = c
        .apply_kv("net-permission-bind", "v1@8.8.8.8:8335")
        .unwrap_err();
    assert!(
        err.to_string().contains("loopback or private address"),
        "{err}"
    );
    let err = c.apply_kv("net-permission", "v1@127.0.0.1").unwrap_err();
    assert!(err.to_string().contains("--net-permission-bind"), "{err}");
}

#[test]
fn net_permission_bind_keeps_an_already_listening_address() {
    let p2p: std::net::SocketAddr = "127.0.0.1:18444".parse().unwrap();
    let extra: std::net::SocketAddr = "127.0.0.1:18445".parse().unwrap();
    let onion: std::net::SocketAddr = "127.0.0.1:18446".parse().unwrap();

    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("listen", "127.0.0.1:18444").unwrap();
    c.apply_kv("net-permission-bind", "noban@127.0.0.1:18444")
        .unwrap();
    assert_eq!(c.listen.p2p, P2pListen::Socket(p2p));
    assert!(c.listen.p2p_extra.is_empty());
    assert_eq!(c.net_perms.whitebind.len(), 1);

    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("net-permission-bind", "v1,noban@127.0.0.1:18445")
        .unwrap();
    assert_eq!(c.listen.p2p, P2pListen::Auto);
    assert_eq!(c.listen.p2p_extra, [extra]);
    c.apply_kv("net-permission-bind", "noban@127.0.0.1:18445")
        .unwrap();
    assert_eq!(c.listen.p2p, P2pListen::Auto);
    assert_eq!(c.listen.p2p_extra, [extra]);
    assert_eq!(c.net_perms.whitebind.len(), 2);

    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("listen", "127.0.0.1:18446=onion").unwrap();
    assert_eq!(c.listen.onion_bind, Some(onion));
    assert_eq!(c.listen.p2p, P2pListen::Auto);
    c.apply_kv("net-permission-bind", "noban@127.0.0.1:18446")
        .unwrap();
    assert_eq!(c.listen.p2p, P2pListen::Auto);
    assert!(c.listen.p2p_extra.is_empty());
    assert_eq!(c.listen.onion_bind, Some(onion));
    assert_eq!(c.net_perms.whitebind.len(), 1);
}

#[test]
fn v1_bind_needs_its_listener_and_inbound_slots() {
    let v1: std::net::SocketAddr = "127.0.0.1:18445".parse().unwrap();
    // `--listen=0` first: the v1 bind is the only listener.
    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("listen", "0").unwrap();
    c.apply_kv("net-permission-bind", "v1,noban@127.0.0.1:18445")
        .unwrap();
    assert_eq!(c.listen.p2p, P2pListen::Off);
    assert_eq!(c.listen.p2p_extra, [v1]);
    assert!(c.validate().is_ok(), "{:?}", c.validate());

    // `--listen=0` after it drops that listener and keeps the grant.
    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("net-permission-bind", "v1,noban@127.0.0.1:18445")
        .unwrap();
    c.apply_kv("listen", "0").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("has no listener"), "{err}");

    let mut c = NodeConfig::default().with_network(Network::Regtest);
    c.apply_kv("net-permission-bind", "v1,noban@127.0.0.1:18445")
        .unwrap();
    c.apply_kv("max-inbound", "0").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("--max-inbound greater than 0"), "{err}");
}

/// Neighborhood of `apply_kv` match arms, bounds, and onion bind a live
/// node already parses; the catalog journey never sets these knobs.
#[allow(clippy::cognitive_complexity)] // one apply_kv neighborhood
#[test]
fn apply_kv_neighborhood_of_operator_knobs() {
    let mut c = NodeConfig::default();
    assert_eq!(
        c.apply_kv("tor_control_cookie", "/run/tor/control.authcookie")
            .unwrap(),
        ConfApply::Applied
    );
    assert_eq!(
        c.tor.cookie.as_deref(),
        Some(std::path::Path::new("/run/tor/control.authcookie"))
    );
    assert!(c
        .apply_kv("rpcuser", "alice")
        .unwrap_err()
        .to_string()
        .contains("rpcuser/rpcpassword removed"));
    assert!(c
        .apply_kv("rpcpassword", "secret")
        .unwrap_err()
        .to_string()
        .contains("rpcuser/rpcpassword removed"));
    assert_eq!(
        c.apply_kv("rpc_token_file", "/run/rbitcoin/rpc.token")
            .unwrap(),
        ConfApply::Applied
    );
    assert_eq!(
        c.rpc.token_file.as_deref(),
        Some(std::path::Path::new("/run/rbitcoin/rpc.token"))
    );
    assert_eq!(
        c.apply_kv("net_permission_relay", "0").unwrap(),
        ConfApply::Applied
    );
    assert!(!c.net_permission_relay);
    assert_eq!(
        c.apply_kv("net_permission_force_relay", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(c.net_permission_force_relay);
    assert_eq!(
        c.apply_kv("startup_notify", "/bin/true").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.startup_notify.as_deref(), Some("/bin/true"));
    assert_eq!(
        c.apply_kv("startup_notify", "").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.startup_notify.as_deref(), Some("/bin/true"));
    assert_eq!(
        c.apply_kv("alert_notify", "/bin/false").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.alert_notify.as_deref(), Some("/bin/false"));
    assert_eq!(c.apply_kv("alert_notify", "").unwrap(), ConfApply::Applied);
    assert_eq!(c.alert_notify.as_deref(), Some("/bin/false"));
    assert_eq!(
        c.apply_kv("limit_cluster_size", "101").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.mempool.limit_cluster_size_kvb, Some(101));
    assert_eq!(c.apply_kv("mock_time", "0").unwrap(), ConfApply::Applied);
    assert_eq!(c.mock_time, Some(0));
    assert!(c
        .apply_kv("mock_time", "-1")
        .unwrap_err()
        .to_string()
        .contains("mock_time must be >= 0"));
    assert_eq!(c.mock_time, Some(0));
    assert_eq!(
        c.apply_kv("block_version", "4").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.block_version, Some(4));
    assert_eq!(
        c.apply_kv("block_min_tx_fee", "0.00001000").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.block_min_tx_fee_btc.as_deref(), Some("0.00001000"));
    assert_eq!(
        c.apply_kv("discover_from_peers", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(c.listen.discover_from_peers);
    assert_eq!(
        c.apply_kv("block_filter_index", "1").unwrap(),
        ConfApply::Applied
    );
    assert!(c.block_filter_index);
    assert_eq!(
        c.apply_kv("persist_mempool", "0").unwrap(),
        ConfApply::Applied
    );
    assert!(!c.mempool.persist);
    assert_eq!(c.apply_kv("rest", "1").unwrap(), ConfApply::Applied);
    assert!(c.rpc.rest);
    assert_eq!(c.apply_kv("seed_node", "").unwrap(), ConfApply::Applied);
    assert!(c.listen.seednodes.is_empty());
    assert_eq!(
        c.apply_kv("seed_node", "127.0.0.1:8333").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.listen.seednodes, vec!["127.0.0.1:8333".to_string()]);

    let cr = c
        .apply_kv("tor_control_password", "a\rb")
        .unwrap_err()
        .to_string();
    assert!(cr.contains("CR"), "{cr}");
    let nul = c
        .apply_kv("tor_control_password", "a\0b")
        .unwrap_err()
        .to_string();
    assert!(nul.contains("NUL") || nul.contains("CR"), "{nul}");

    c.rpc.cookie_file = Some(std::path::PathBuf::from("/tmp/rpc.cookie"));
    assert_eq!(
        c.rpc_cookie_path().as_deref(),
        Some(std::path::Path::new("/tmp/rpc.cookie"))
    );

    let ua = NodeConfig::default().subversion().unwrap();
    assert!(ua.starts_with("/rbitcoin:"), "{ua}");
    assert_ne!(ua, "");
    assert_ne!(ua, "xyzzy");

    let mut signet = NodeConfig::default();
    signet.network = Network::Signet;
    signet.apply_kv("signet_challenge", "51").unwrap();
    assert_eq!(
        signet.chain_params().unwrap().btc.pow_target_spacing,
        600,
        "custom signet without signet_block_time is 10 minutes"
    );

    let mut rest = NodeConfig::default().with_datadir(tmp());
    rest.apply_kv("rest", "1").unwrap();
    let err = rest.validate().unwrap_err().to_string();
    assert!(err.contains("--rest needs --rpc or --rpc-listen"), "{err}");
    rest.apply_kv("rpc", "1").unwrap();
    rest.validate().expect("rest with unix rpc");

    let sixty_four = "0123456789abcdef".repeat(4);
    assert_eq!(sixty_four.len(), 64);
    let work = parse_minimum_chain_work(&sixty_four).unwrap();
    assert_eq!(work[0], 0x01);
    assert_eq!(work[31], 0xef);

    assert!(parse_connect_target("connect", "host name:8333").is_err());
    assert!(parse_connect_target("connect", "host/name:8333").is_err());
    match parse_connect_target("connect", "example.org:8333") {
        Ok(ParsedConnect::Dns(h)) => assert_eq!(h, "example.org:8333"),
        Ok(ParsedConnect::Addr(_)) => panic!("expected a dns connect target"),
        Err(err) => panic!("{err}"),
    }

    let mut onion = NodeConfig::default();
    let unspec = onion
        .apply_kv("listen", "0.0.0.0:18445=onion")
        .unwrap_err()
        .to_string();
    assert!(unspec.contains("specific IP"), "{unspec}");
    let port0 = onion
        .apply_kv("listen", "127.0.0.1:0=onion")
        .unwrap_err()
        .to_string();
    assert!(port0.contains("nonzero port"), "{port0}");
    onion.apply_kv("listen", "127.0.0.1:18444").unwrap();
    let dup = onion
        .apply_kv("listen", "127.0.0.1:18444=onion")
        .unwrap_err()
        .to_string();
    assert!(dup.contains("Duplicate binding"), "{dup}");

    let max = tokio::sync::Semaphore::MAX_PERMITS;
    let mut budget = NodeConfig::default();
    assert_eq!(
        budget
            .apply_kv("store_read_budget", &max.to_string())
            .unwrap(),
        ConfApply::Applied
    );
    assert_eq!(budget.store_read_budget, Some(max));
    assert!(budget
        .apply_kv("store_read_budget", &(max + 1).to_string())
        .unwrap_err()
        .to_string()
        .contains("store_read_budget"));
    assert!(budget
        .apply_kv("store_read_budget", "-1")
        .unwrap_err()
        .to_string()
        .contains("store_read_budget"));
    let mut inflight = NodeConfig::default();
    assert_eq!(
        inflight
            .apply_kv("esplora_max_inflight", &max.to_string())
            .unwrap(),
        ConfApply::Applied
    );
    assert_eq!(inflight.esplora_max_inflight, max);

    let mut trust = NodeConfig::default().with_datadir(tmp());
    trust.listen.p2p = P2pListen::Off;
    trust.listen.max_inbound = 0;
    trust.listen.use_seeds = false;
    trust.trust_peer_host = Some("peer.example".into());
    trust.listen.connect_dns.push("peer.example".into());
    trust.validate().expect("one matching DNS connect");
    trust.listen.connect_dns.push("other.example".into());
    let clash = trust.validate().unwrap_err().to_string();
    assert!(clash.contains("trust-peer"), "{clash}");
    trust.listen.connect_dns = vec!["other.example".into()];
    let clash = trust.validate().unwrap_err().to_string();
    assert!(clash.contains("trust-peer"), "{clash}");
    trust.listen.connect_dns.clear();
    trust.listen.connect.push("192.0.2.1:8333".parse().unwrap());
    let clash = trust.validate().unwrap_err().to_string();
    assert!(clash.contains("trust-peer"), "{clash}");
}

/// `--peer-mempool-sync` asks only `--connect` and `--trust-peer` peers, so
/// the node warns at startup when the flag is on and neither is set.
#[test]
fn peer_mempool_sync_without_a_connect_peer_asks_nobody() {
    let mut cfg = NodeConfig::default().with_datadir(tmp());
    assert!(!cfg.peer_mempool_sync_asks_nobody(), "flag off");
    cfg.peer_mempool_sync = true;
    assert!(cfg.peer_mempool_sync_asks_nobody(), "no connect peer");
    cfg.listen.connect.push("192.0.2.1:8333".parse().unwrap());
    assert!(!cfg.peer_mempool_sync_asks_nobody(), "connect address");
    cfg.listen.connect.clear();
    cfg.listen.connect_dns.push("peer.example:8333".into());
    assert!(!cfg.peer_mempool_sync_asks_nobody(), "connect hostname");
    let mut trust = NodeConfig::default().with_datadir(tmp());
    trust.peer_mempool_sync = true;
    trust.trust_peer_host = Some("peer.example:8333".into());
    trust.seal_trust_peer().unwrap();
    assert!(!trust.peer_mempool_sync_asks_nobody(), "trust-peer");
}

/// `--trust-peer` becomes the one `--connect` target, by address or by name.
/// The peer table knows a `--connect` session from that list, which is how a
/// trusted peer gets the `--peer-mempool-sync` request.
#[test]
fn seal_trust_peer_makes_the_trusted_peer_the_connect_target() {
    let addr: rbitcoin_net::NetAddr = "192.0.2.1:8333".parse().unwrap();
    let mut by_addr = NodeConfig::default().with_datadir(tmp());
    by_addr.trust_peer = Some(addr);
    by_addr.seal_trust_peer().unwrap();
    assert_eq!(by_addr.listen.connect, vec![addr]);
    assert!(by_addr.listen.connect_dns.is_empty());

    let mut by_name = NodeConfig::default().with_datadir(tmp());
    by_name.trust_peer_host = Some("peer.example:8333".into());
    by_name.seal_trust_peer().unwrap();
    assert!(by_name.listen.connect.is_empty());
    assert_eq!(
        by_name.listen.connect_dns,
        vec!["peer.example:8333".to_string()]
    );
}

/// Core `-vbparams=deployment:start:end[:min_activation_height]`: the last
/// value per deployment wins, every network but mainnet, Core's errors.
#[test]
fn version_bits_params_set_a_deployment() {
    use rbitcoin_consensus::versionbits::{DeploymentId, DeploymentStart};
    let mut cfg = NodeConfig::default();
    cfg.network = Network::Regtest;
    assert_eq!(
        cfg.apply_kv("version-bits-params", "testdummy:-1:0")
            .unwrap(),
        ConfApply::Applied
    );
    let p = cfg.chain_params().unwrap();
    let d = p.deployments.get(DeploymentId::TestDummy);
    assert_eq!(
        (d.start, d.timeout, d.min_activation_height),
        (DeploymentStart::AlwaysActive, 0, 0)
    );
    cfg.apply_kv("version_bits_params", "testdummy:100:200:288")
        .unwrap();
    let p = cfg.chain_params().unwrap();
    let d = p.deployments.get(DeploymentId::TestDummy);
    assert_eq!(
        (d.start, d.timeout, d.min_activation_height),
        (DeploymentStart::Time(100), 200, 288)
    );
    cfg.network = Network::Testnet4;
    cfg.apply_kv("version_bits_params", "testdummy:-2:0")
        .unwrap();
    let p = cfg.chain_params().unwrap();
    assert_eq!(
        p.deployments.get(DeploymentId::TestDummy).start,
        DeploymentStart::NeverActive
    );

    const MALFORMED: &str =
        "Version bits parameters malformed, expecting deployment:start:end[:min_activation_height]";
    for (spec, want) in [
        ("testdummy:1", MALFORMED),
        ("testdummy:1:2:3:4", MALFORMED),
        ("testdummy:x:2", "Invalid nStartTime (x)"),
        ("testdummy:1:y", "Invalid nTimeout (y)"),
        ("testdummy:1:2:z", "Invalid min_activation_height (z)"),
        ("nope:1:2", "Invalid deployment (nope)"),
    ] {
        let err = NodeConfig::default()
            .apply_kv("version_bits_params", spec)
            .unwrap_err()
            .to_string();
        assert!(err.contains(want), "{spec}: {err}");
    }

    let mut main = NodeConfig::default();
    main.apply_kv("version_bits_params", "testdummy:0:1")
        .unwrap();
    let err = main.chain_params().unwrap_err().to_string();
    assert!(
        err.contains("--version-bits-params may not be used on mainnet"),
        "{err}"
    );
}

#[test]
fn sh_spend_backfill_flags_apply_and_validate() {
    use rbitcoin_query::sh_spend_backfill::{ShSpendProbe, DEFAULT_SH_SPEND_BACKFILL_READ_KIB_S};
    let mut c = NodeConfig::default().with_datadir(tmp());
    assert!(c.sh_spend_backfill_probes.is_empty());
    assert_eq!(
        c.sh_spend_backfill_throttle.read_kib_s,
        DEFAULT_SH_SPEND_BACKFILL_READ_KIB_S
    );
    assert_eq!(c.sh_spend_backfill_throttle.pause, Duration::ZERO);
    c.apply_kv("sh_spend_backfill_probe", "1:500").unwrap();
    c.apply_kv("sh_spend_backfill_probe", "40:2000").unwrap();
    assert_eq!(
        c.sh_spend_backfill_probes,
        vec![ShSpendProbe::first(1, 500), ShSpendProbe::first(40, 2000)]
    );
    assert!(c.apply_kv("sh_spend_backfill_probe", "0:5").is_err());
    assert!(c.apply_kv("sh_spend_backfill_probe", "3:4/5").is_err());
    c.apply_kv("sh_spend_backfill_probe", "8688:200000/10:random")
        .unwrap();
    assert_eq!(
        c.sh_spend_backfill_probes.pop(),
        Some(ShSpendProbe {
            rank: 8688,
            creates: 200_000,
            skip: 0,
            windows: 10,
            random: true
        })
    );
    c.apply_kv("sh_spend_backfill_read_kib_s", "4096").unwrap();
    assert_eq!(c.sh_spend_backfill_throttle.read_kib_s, 4096);
    assert!(c.apply_kv("sh_spend_backfill_read_kib_s", "0").is_err());
    c.apply_kv("sh_spend_backfill_pause_ms", "25").unwrap();
    assert_eq!(
        c.sh_spend_backfill_throttle.pause,
        Duration::from_millis(25)
    );
    let err = c.validate().unwrap_err().to_string();
    assert!(
        err.contains("--sh-spend-backfill-probe needs --sh-index"),
        "{err}"
    );
    c.apply_kv("sh_index", "1").unwrap();
    c.validate().expect("probe with --sh-index");
    c.apply_kv("max_sh_creates", "0").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(
        err.contains("--sh-spend-backfill-probe needs --max-sh-creates above 0"),
        "{err}"
    );
}

/// `sh_outputs_probe` applies from the conf file and needs the scripthash
/// index and a cap, as the backfill probe does.
#[test]
fn sh_outputs_probe_applies_and_validates() {
    let mut c = NodeConfig::default().with_datadir(tmp());
    assert!(!c.sh_outputs_probe, "sh_outputs_probe defaults off");
    c.validate().expect("no probe, nothing to check");
    c.apply_kv("sh_outputs_probe", "1").unwrap();
    assert!(c.sh_outputs_probe);
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("--sh-outputs-probe needs --sh-index"), "{err}");
    c.apply_kv("sh_index", "1").unwrap();
    c.validate().expect("probe with --sh-index");
    c.apply_kv("max_sh_creates", "0").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(
        err.contains("--sh-outputs-probe needs --max-sh-creates above 0"),
        "{err}"
    );
    c.apply_kv("sh_outputs_probe", "0").unwrap();
    c.validate().expect("probe off, no cap needed");
}

/// `sh_unspent` and `sh_unspent_max_bytes` apply from the conf file; the
/// kept sets need the spend index.
#[test]
fn sh_unspent_applies_and_needs_the_spend_index() {
    let mut c = NodeConfig::default().with_datadir(tmp());
    assert!(!c.sh_unspent, "sh_unspent defaults off");
    assert_eq!(
        c.sh_unspent_max_bytes,
        rbitcoin_query::sh_unspent::DEFAULT_SH_UNSPENT_MAX_BYTES
    );
    assert_eq!(c.apply_kv("sh_unspent", "1").unwrap(), ConfApply::Applied);
    assert!(c.sh_unspent);
    assert_eq!(
        c.apply_kv("sh_unspent_max_bytes", "4096").unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.sh_unspent_max_bytes, 4096);
    assert!(c.apply_kv("sh_unspent_max_bytes", "-1").is_err());
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("--sh-unspent needs --sh-spend-index"), "{err}");
    c.apply_kv("sh_index", "1").unwrap();
    c.apply_kv("sh_spend_index", "1").unwrap();
    c.validate().expect("kept sets with the spend index");
}

#[test]
fn sh_spend_index_needs_the_scripthash_index_and_a_cap() {
    let mut c = NodeConfig::default().with_datadir(tmp());
    assert!(!c.sh_spend_index);
    c.apply_kv("sh_spend_index", "1").unwrap();
    assert!(c.sh_spend_index);
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("--sh-spend-index needs --sh-index"), "{err}");
    c.apply_kv("sh_index", "1").unwrap();
    c.validate().expect("spend index with --sh-index");
    c.apply_kv("max_sh_creates", "0").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(
        err.contains("--sh-spend-index needs --max-sh-creates above 0"),
        "{err}"
    );
    c.apply_kv("sh_spend_index", "0").unwrap();
    c.validate().expect("off");
}

/// `utxos_limit=` in the conf file sets `--utxos-limit`.
#[test]
fn utxos_limit_apply_kv() {
    let mut c = NodeConfig::default();
    assert_eq!(c.apply_kv("utxos_limit", "9").unwrap(), ConfApply::Applied);
    assert_eq!(c.utxos_limit, 9);
    let bad = c.apply_kv("utxos_limit", "-1").unwrap_err();
    assert!(format!("{bad}").contains("utxos_limit"), "{bad}");
}

/// `--esplora-reply-bytes` sets the reply budget. With Esplora on, a node
/// whose budget cannot hold one `/utxo` read at `--utxos-limit` + 1 rows
/// does not start, and the error names the bytes that read needs; without
/// Esplora the budget is not checked.
#[test]
fn esplora_reply_bytes_holds_one_utxo_answer_or_the_node_refuses() {
    let mut c = NodeConfig::default().with_datadir(tmp());
    assert_eq!(c.esplora_reply_bytes, rbitcoin_esplora::ESPLORA_REPLY_BYTES);
    let need = rbitcoin_esplora::tx_json::utxo_hold_bound(c.utxos_limit as usize + 1);
    assert_eq!(
        c.apply_kv("esplora_reply_bytes", &(need - 1).to_string())
            .unwrap(),
        ConfApply::Applied
    );
    assert_eq!(c.esplora_reply_bytes, need - 1);
    c.validate().expect("no Esplora, no check");
    c.apply_kv("esplora_listen", "127.0.0.1:3000").unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(
        err.contains("cannot hold one /utxo answer") && err.contains(&need.to_string()),
        "{err}"
    );
    c.apply_kv("esplora_reply_bytes", &need.to_string())
        .unwrap();
    c.validate().expect("one answer at the limit fits");
    c.apply_kv("utxos_limit", &u32::MAX.to_string()).unwrap();
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("--utxos-limit"), "{err}");
    for bad in ["0", &(u64::from(u32::MAX) + 1).to_string()] {
        c.apply_kv("utxos_limit", "500").unwrap();
        c.apply_kv("esplora_reply_bytes", bad).unwrap();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("must be >= 1"), "{bad}: {err}");
    }
    assert!(c.apply_kv("esplora_reply_bytes", "-1").is_err());
}

#[test]
fn validate_refuses_an_empty_cold_datadir() {
    let mut cfg = NodeConfig::default().with_datadir(tmp());
    cfg.datadir.cold = Some(PathBuf::new());
    assert_eq!(
        cfg.validate().unwrap_err().to_string(),
        NodeError::Config("datadir-cold must not be empty".into()).to_string()
    );
    cfg.datadir.cold = Some(tmp());
    cfg.validate().unwrap();
}

#[test]
fn validate_refuses_custom_signet_keys_out_of_place() {
    let refusal = |cfg: &NodeConfig| cfg.validate().unwrap_err().to_string();
    let config = |msg: &str| NodeError::Config(msg.into()).to_string();
    let mut cfg = NodeConfig::default().with_datadir(tmp());
    cfg.signet_challenge = Some(bitcoin::ScriptBuf::from_bytes(vec![0x51]));
    assert_eq!(
        refusal(&cfg),
        config("signet-challenge and signet-block-time require network=signet")
    );
    cfg.network = Network::Signet;
    cfg.validate().unwrap();
    cfg.signet_block_time = Some(0);
    assert_eq!(
        refusal(&cfg),
        config("signet-block-time must be greater than zero")
    );
    cfg.signet_block_time = Some(60);
    cfg.validate().unwrap();
    cfg.signet_challenge = None;
    assert_eq!(
        refusal(&cfg),
        config("signet-block-time requires signet-challenge")
    );
    cfg.network = Network::Regtest;
    assert_eq!(
        refusal(&cfg),
        config("signet-challenge and signet-block-time require network=signet")
    );
}
