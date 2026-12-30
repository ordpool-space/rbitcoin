//! Map-free relational store (Class A/B/C; fd pread/pwrite + uring).
//!
//! Class A bodies are append-oriented. Class B multimaps use mutable hash heads.
//! Class C (confirmed / strong_tx) is tip-mutable for reorgs.

#[doc(hidden)]
pub mod address_head;
#[doc(hidden)]
pub mod array_table;
#[doc(hidden)]
pub mod bdz;
#[doc(hidden)]
pub mod binary_fuse8;
#[doc(hidden)]
pub mod block_filter;
#[doc(hidden)]
pub mod block_queue;
#[doc(hidden)]
pub mod block_wire;
#[doc(hidden)]
pub mod bulk_io;
#[doc(hidden)]
pub mod chain;
mod cold_owner;
#[doc(hidden)]
pub mod compact;
#[doc(hidden)]
pub mod coord_io;
pub mod create_loc;
#[doc(hidden)]
pub mod delta_loc;
#[doc(hidden)]
pub mod durability;
#[doc(hidden)]
pub mod error;
#[doc(hidden)]
pub mod file;
#[doc(hidden)]
pub mod fuse8_filter;
#[doc(hidden)]
pub mod hashhead;
#[doc(hidden)]
pub mod head_resolve_denserels;
#[doc(hidden)]
pub mod head_resolve_pick;
pub mod head_resolve_stats;
#[doc(hidden)]
pub mod header_table;
#[doc(hidden)]
pub mod height_fence;
#[doc(hidden)]
pub mod idx_body_pipeline;
#[doc(hidden)]
pub mod index_build_uring;
#[doc(hidden)]
pub mod input;
#[doc(hidden)]
pub mod int_map;
#[doc(hidden)]
pub mod integrity;
#[doc(hidden)]
pub mod io_backend;
#[doc(hidden)]
pub mod io_handle;
#[cfg(windows)]
#[doc(hidden)]
pub mod io_session_iocp;
#[doc(hidden)]
pub mod io_session_pool;
#[doc(hidden)]
pub mod loc_table;
#[doc(hidden)]
pub mod open_address;
#[doc(hidden)]
pub mod page_guard;
#[doc(hidden)]
pub mod point_table;
#[doc(hidden)]
pub mod readonly_map;

pub mod replace;
#[doc(hidden)]
pub mod scripthash;
mod scripthash_dirty;
#[doc(hidden)]
pub mod scripthash_head;
#[doc(hidden)]
pub mod scripthash_layout;
#[doc(hidden)]
pub mod scripthash_materialize;
#[doc(hidden)]
pub mod scripthash_mphf;
#[doc(hidden)]
pub mod scripthash_overflow;
#[doc(hidden)]
pub mod scripthash_pages;
#[doc(hidden)]
pub mod scripthash_slabs;
#[doc(hidden)]
pub mod scripthash_sorted_head;
#[doc(hidden)]
pub mod scripthash_v3_upgrade;
#[doc(hidden)]
pub mod seg_pair;
#[doc(hidden)]
pub mod segmented_head;
#[doc(hidden)]
pub mod sorted_run;
#[doc(hidden)]
pub mod sp_tweaks;
#[doc(hidden)]
pub mod sp_tweaks_uring;
pub mod spend_annotate;
#[doc(hidden)]
pub mod spend_delta;
#[doc(hidden)]
pub mod spend_durable;
#[doc(hidden)]
pub mod spend_pages_v29;
#[doc(hidden)]
pub mod spender_table;
mod step_proof;
#[doc(hidden)]
pub mod store;
#[doc(hidden)]
pub mod store_secret;
#[doc(hidden)]
pub mod sync;
#[cfg(feature = "testutil")]
#[doc(hidden)]
pub mod testutil;
#[doc(hidden)]
pub mod tx_head_mphf;
#[doc(hidden)]
pub mod tx_table;
#[doc(hidden)]
pub mod txid_body;
#[doc(hidden)]
pub mod txoutset_scan;
#[doc(hidden)]
pub mod txstat;
#[doc(hidden)]
pub mod uring_session;
#[doc(hidden)]
pub mod var_table;
#[cfg(feature = "write-probe")]
#[doc(hidden)]
pub mod write_probe;

pub use crate::array_table::ClassCWrite;
#[cfg(debug_assertions)]
#[doc(hidden)]
pub use crate::array_table::{bind_tip_flush_hold, TipFlushHold};
pub use crate::chain::HeaderTxsTable;
pub use crate::compact::output_flags;
#[cfg(debug_assertions)]
#[doc(hidden)]
pub use crate::header_table::bind_header_flush_hold;
pub use address_head::{is_probe_exhausted_error, is_store_corrupt_display};
pub use block_filter::{BlockFilterRecord, BlockFilterSlot, BlockFilterTable, StoredBlockFilter};
pub use block_queue::{BlockQueue, QueuedBlockMeta, TakenRaw};
pub use block_wire::block_wire_input_count;
pub use coord_io::{coord_shared_lock_held, CoordSharedLock};
pub use create_loc::CreateLocPair;
pub use error::StoreError;
pub use file::ensure_nofile_budget;
pub use hashhead::{HeadOpenOpts, HeadScale};
pub use head_resolve_stats::leftover_probe_diag_ready;
pub use header_table::{block_header_hash, HeaderRecord};
pub use height_fence::HeightFence;
pub use idx_body_pipeline::run_idx_body_pipeline;
pub use idx_body_pipeline::{BodyMode as IdxBodyMode, IdxBodyJob, SpendSlotRun};
pub use index_build_uring::{read_index_window, IndexBlock, IndexHeight, IndexWindow};
pub use input::InputEdge;
pub use int_map::{
    FkMap, FkSet, SlotMap, SlotSet, StrideHasher, U32Map, U64IdentityHasher, U64Map, U64Set,
};
pub use integrity::VERIFY_TIP_BLOCKS;
pub use io_backend::ReadIoBackend;
pub use point_table::PointRecord;
pub use rbitcoin_primitives::{
    merkle_branch, merkle_root_from_branch, merkle_root_from_txids, merkle_root_mutated,
};
pub use scripthash::{
    clear_sh_v3_upgrade, mark_sh_v3_upgrade, script_hash, sh_script_skipped, sh_v3_upgrade_needed,
    ColdProgress, HistoryInstallItem, ScriptHashRecord, INCLUDE_HWM_NAME, SH_V3_UPGRADE_MAGIC,
    SH_V3_UPGRADE_NAME,
};
pub use scripthash_layout::ShHeadValue;
pub use scripthash_materialize::{
    clear_unsorted_shard_dir, collect_unsorted_shard_files, materialize_sh_unsorted_from_class_a,
    materialize_sh_unsorted_from_class_a_with_v3, unsorted_collect_workers, unsorted_done_last_fk,
    unsorted_marks_last_fk, unsorted_pack_workers, unsorted_shard_dir,
};
pub use scripthash_v3_upgrade::{
    sh_history_script_pays, upgrade_sh_megakeys_to_v3, ShBulkV3Config, ShV3UpgradeReport,
};
pub use sorted_run::free_gib_label;
pub use sp_tweaks::{SpTweaksTable, TrimLast};
pub use sp_tweaks_uring::{load_tweak_wave, LoadedTweakTx};
pub use spend_durable::{
    elapsed_after_checkpoint, spend_sync_due, SPEND_DURABLE_INTERVAL_MS, SPEND_DURABLE_NAME,
};
pub use store::{keep_unspent_vout_subsequence, SpindleHold, Store, StoreLayout};
pub use store_secret::StoreSecret;
pub use tx_table::HeadResizeSizeSnapshot;
pub use tx_table::{
    decode_packed_tx_outs_with_spender_rels, decode_packed_tx_outs_with_spender_rels_secret,
    decode_packed_tx_with_spender_rels_secret, decode_seqsigwit_secret,
    encode_packed_tx_with_secret, encode_seqsigwit_with_secret, encode_txout_meta_and_outs,
    encode_unspent_output_into_secret, encode_wire_seqsigwit_input, seqsigwit_input_len_upper,
    spend_meta_backend, spent_abs, txout_len_upper, InputParent, InputRecord, OutputRecord,
    PackedCreate, TxRecord,
};
pub use txstat::TxStatRow;
pub use uring_session::abort_uring_unusable;
pub use uring_session::IoCtx;
