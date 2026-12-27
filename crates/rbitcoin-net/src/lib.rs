//! Bitcoin P2P: BIP324 v2 transport, headers/blocks, tip follow, tip-mode **tx relay**.

#[doc(hidden)]
pub mod asmap;
#[doc(hidden)]
pub mod ban;
#[doc(hidden)]
pub mod broadcast_reject;
#[doc(hidden)]
pub mod cache;
#[doc(hidden)]
pub mod chain;
#[doc(hidden)]
pub mod codec;
#[doc(hidden)]
pub mod compact;
#[doc(hidden)]
pub mod core_removals;
#[doc(hidden)]
pub mod ephemeral;
#[doc(hidden)]
pub mod error;
#[doc(hidden)]
pub mod eviction;
#[doc(hidden)]
pub mod fee_history;
#[doc(hidden)]
pub mod fee_history_file;
#[doc(hidden)]
pub mod fee_look;
#[doc(hidden)]
pub mod held_bodies;
#[doc(hidden)]
pub mod i2p_sam;
#[doc(hidden)]
pub mod inv_bucket;
mod joined_read;
#[doc(hidden)]
pub mod json_cpu;
#[doc(hidden)]
pub mod listen;
pub mod lock_order;
#[doc(hidden)]
pub mod mempool_reply;
#[doc(hidden)]
pub mod mempool_sync;
#[doc(hidden)]
pub mod most_work;
#[doc(hidden)]
pub mod msg_decode;
#[doc(hidden)]
pub mod net_permissions;
#[doc(hidden)]
pub mod net_totals;
#[doc(hidden)]
pub mod netaddr;
#[doc(hidden)]
pub mod netgroup;
#[doc(hidden)]
pub mod peer;
#[doc(hidden)]
pub mod peer_dos;
#[doc(hidden)]
pub mod peers;
#[doc(hidden)]
pub mod perf_meter;
#[doc(hidden)]
pub mod reactor;
#[doc(hidden)]
pub mod seeds;
#[doc(hidden)]
pub mod send_queue;
#[doc(hidden)]
pub mod serve_perf;
#[doc(hidden)]
pub mod service;
#[doc(hidden)]
pub mod sha3_256;
#[doc(hidden)]
pub mod socks;
#[doc(hidden)]
pub mod source;
#[doc(hidden)]
pub mod test_accept;
#[cfg(feature = "testutil")]
#[doc(hidden)]
pub mod testutil;
#[doc(hidden)]
pub mod tip_accept;
#[doc(hidden)]
pub mod tx_relay;
#[doc(hidden)]
pub mod v1;
#[doc(hidden)]
pub mod v2;
#[doc(hidden)]
pub mod versionbits_warn;
#[doc(hidden)]
pub mod write_deadline;

#[doc(hidden)]
pub mod zmq_sequence;

pub use asmap::{
    AsMap, ASMAP_EIGHT_TRAILING_ZEROS, ASMAP_JUMP_OFF_END, ASMAP_JUMP_PAST_FILE,
    ASMAP_JUMP_SHORT_TAIL, ASMAP_MATCH_PAST_END, ASMAP_SECOND_DEFAULT, ASMAP_TRAILING_ONE,
    ASMAP_TWO_SHORT_MATCHES, LONE_RETURN_ASMAP, LOOPBACK_ASMAP, TWO_PREFIX_ASMAP,
};
pub use ban::{
    parse_ban_target, AlreadyBanned, BanEntry, BanList, BanParseError, BanTarget, BanUpdateError,
};
pub use broadcast_reject::BroadcastReject;
pub use cache::BlockCache;
pub use chain::{AcceptOutcome, ChainHub, ChainTipInfo, TipEvent};
pub use compact::{
    classify_v2_cmpct_peer, cmpct_init_data_ok, shortid_map_from_txs, try_reconstruct,
    v2_header_hashes, CmpctPeerFrame,
};
pub use ephemeral::spawn_isolated_broadcast_loop;
pub use error::NetError;
pub use eviction::{select_inbound_eviction, InboundEvictCandidate};
pub use fee_look::{
    fold_tx_fee_sat, package_tx_fee_exceeds_max, tx_fee_exceeds_max, tx_output_sum_sat, TxFeeLook,
};
pub use i2p_sam::{
    i2p_addr_from_sam_b64, I2pBackoff, I2pKeeper, I2pSam, SAM_RETRY, SAM_RETRY_TEST,
};
pub use joined_read::{
    joined_read, joined_read_at, joined_read_once, HoldWait, JoinedRead, ReadRefused,
};
pub use json_cpu::{assert_light_on_reactor, heavy_off_reactor, json_is_cpu_heavy, JSON_CPU_MIN};
pub use most_work::{saturating_add_work, sum_work, WorkOverflow};
pub use msg_decode::{
    block_decode_permits, block_decode_permits_for, blocking_pool_size, blocking_pool_size_for,
    ctrl_decode_permits, ctrl_decode_permits_for, MIN_BLOCKING_POOL,
};
pub use net_permissions::{
    apply_implicit, parse_whitebind, parse_whitelist, NetPermTable, NetPermissionFlags,
    WhitebindGrant, WhitelistGrant, DEFAULT_WHITELISTFORCERELAY, DEFAULT_WHITELISTRELAY,
};
pub use net_totals::CountersHandle;
pub use netaddr::{is_cjdns_ip, NetAddr, OnlyNet};
pub use netgroup::{netgroup, netgroup_net};
pub use peer::{
    drain_pending_now, flush_tx_invs, force_announce_txid, local_service_flags, run_feeler_timed,
    PendingBlocks, V2PlainSession, MAX_SERVE_BLOCKS,
};
pub use peer_dos::DEFAULT_MAX_INBOUND;
pub use peers::{
    connection_counts, ensure_host_port, outbound_time_offset, parse_peer_addr,
    parse_peer_addr_with_port, parse_peer_net, pick_stale_follow_evict, DialReady, DialRequest,
    DialTarget, FetchBlockError, LivePeer, OutboundPass, OutboundPassCounts, PeerConnType, PeerHub,
    PeerInfo, PeerOut, MAX_BLOCK_FETCHES,
};
pub use perf_meter::RequestMeter;
pub use rbitcoin_mempool::MempoolGraphStats;
pub use rbitcoin_mempool::{
    check_transaction, AcceptError, AcceptResult, CoreDatTx, CoreMempoolDat, Removal,
    RemovalReason, RemovedRow, RemovedRows, SelectBudget, Selected, UtxoProvider,
};
pub use reactor::{
    acquire_armed_store_budget, armed_blocking, blocking_heavy_turn, finish_join,
    hold_store_permit, is_join_error, off_pool, off_pool_budgeted, release_store_permit,
    spawn_with_store_budget, with_heavy_turn, with_store_budget, BlockingRegion, StorePermitGuard,
};
#[cfg(all(debug_assertions, feature = "testutil"))]
pub use reactor::{with_store_budget_waiters, StoreBudgetWait};
pub use seeds::{
    default_port, default_rpc_port, dns_seeds, resolve_dns_seeds, socks_dns_seed_dests, AddrMan,
    PeerEntry, PeerFlags, MAX_ADDR_MAN,
};
pub use serve_perf::{
    format_serve_perf, sample_reset_serve_perf, serve_perf_totals, ServePerfSample,
};
pub use service::{P2PNode, REDIAL_INTERVAL, REDIAL_INTERVAL_TEST};
pub use socks::{Dialer, NetProxies};
pub use source::SourceShare;
pub use test_accept::{
    package_has_conflicts, submit_tx_version_nonstandard, TestAcceptRow, TestAcceptVerdict,
};
pub use tx_relay::{
    arm_template_prev_sample, sample_template_prev, sample_template_prev_for_build, CoreDatImport,
    ElectrumMempoolItem, FeeHistoryBackfillStats, LocalBroadcast, MempoolAnnounce, MempoolHub,
    MempoolOutpoint, MempoolPerfSample, MempoolTxSnapEntry, MempoolTxSnapshot, MempoolVerboseRow,
    PoolOutpoint, QueryUtxoProvider, SettleWaitMeter, TemplateBuildSample, TxOrigin,
    COIN_SETTLE_WAIT_MAX, SETTLE_WAITS, SETTLE_WAIT_MAX,
};
pub use v2::{encode_v2_contents, parse_v2_regtest, parse_v2_regtest_named};
pub use versionbits_warn::{trust_warning_line, versionbit_warning_strings};

/// Default number of **live download peers** during IBD
/// (`rbitcoin_ibd::IbdConfig::target_peers` and node `--max-outbound` default).
///
/// This is **not** the seed candidate pool size. The node dials a larger sample
/// of seed addresses (typically `2 × target`, clamped) so failed connects still
/// leave enough live peers.
pub const DEFAULT_IBD_TARGET_PEERS: u32 = 16;
