rbitcoin_store::skip_flushes_before_main!();

mod cli;
mod config;
mod error;
mod health;
mod inhibit;
mod lock;
mod outputs_over_cap;
mod regtest_rpc;
mod run;
mod tor_control;
mod utxo_limit_current_set;
