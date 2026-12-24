rbitcoin_store::skip_flushes_before_main!();

#[global_allocator]
static ALLOC: alloc_count::Counting = alloc_count::Counting;

mod alloc_count;
mod api_read_budget;

mod archive;
mod batch_parents;
mod bip68_store_tests;
mod block_filter;
mod block_pipeline;
mod bq_lock_pin;
mod catchup;
mod combined_stage;
mod confirm_error;
mod confirm_parent_cache;
mod confirm_run;
mod confirm_stats;
mod connect_facade;
mod convert;
mod header_store_tests;
mod in_flight;
mod index_writebehind;
mod overlay_csv_tests;
mod reconstruct;
mod resolved_wire;
mod root;
mod run_builder_core;
mod scripthash;
mod sh_builder;
mod sh_degraded;
mod sh_spend_backfill;
mod sh_spend_index;
mod soft_densify;
mod sp_read;
mod sp_store_tests;
mod sp_tweaks;
mod sp_tweaks_cap;
mod spend_sync;
mod stamp;
mod structure_rule_tests;
mod take_disconnect;
mod tip_flush;
mod trust_peer;
mod wire_agree_tests;
mod write_create_loc;
mod writebehind_bounds;
