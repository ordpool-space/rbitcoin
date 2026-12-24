//! Electrum protocol 1.4+ server for **wallet clients** (confirmed + optional
//! mempool / libre-relay-class).
//!
//! Clients already know their scripthashes / txids.
//!
//! `server.version[0]` is `rbitcoin-electrs <workspace.package.version> electrumx`.
//! We are not electrs. Cake Wallet `getNodeIsElectrs()` requires the
//! substring `electrs` before it will probe `blockchain.tweaks.subscribe`.
//! Sparrow batches when it sees `electrumx`; BlueWallet batches unless the
//! string starts with `electrs`.
//! Other tweaks clients (kiss-bdk) use the same stream without that probe.

#![forbid(unsafe_code)]

#[doc(hidden)]
pub mod json_cpu;
#[doc(hidden)]
pub mod server;
#[doc(hidden)]
pub mod silent_scan;
#[doc(hidden)]
pub mod tweaks;
#[doc(hidden)]
pub mod unspent;

pub use json_cpu::encode_json_body;
pub use rbitcoin_net::{json_is_cpu_heavy, JSON_CPU_MIN};
pub use server::{
    batch_window, electrum_scripthash_hex, parse_electrum_request_line, perf_totals, run_electrum,
    sample_reset_perf, ElectrumConfig, ElectrumHandle, RequestLine, ServeLimits, TipNotify,
    DEFAULT_ELECTRUM_IDLE_TIMEOUT_SECS, DEFAULT_MAX_CONNECTIONS,
    DEFAULT_MAX_CONNECTIONS_PER_SOURCE, DEFAULT_MAX_SCRIPTHASH_SUBS, DEFAULT_MAX_SP_SUBS,
    LISTEN_DOWN, LISTEN_OFF, LISTEN_UP, MAX_ELECTRUM_IDLE_TIMEOUT_SECS, MIN_BLOCKING_POOL,
};
pub use tweaks::DEFAULT_TWEAKS_MIN_DUST;
pub use unspent::{
    scripthash_mempool_stats_slot, scripthash_utxos_limited_slot_in,
    scripthash_utxos_with_mempool_slot_in, MempoolShStats,
};
