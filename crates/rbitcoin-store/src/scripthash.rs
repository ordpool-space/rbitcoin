//! Class B scripthash multimap (Electrum: SHA256(scriptPubKey)).
//!
//! Hybrid layout: head key = 16 B hash prefix; value = pack8 (inline / slab /
//! extent). Body slabs pack ULEB128 fk deltas; vouts expanded from Class A at
//! query.

use crate::error::StoreError;
use crate::file::{
    fsync_parent_dir, BatchSynced, GrowPolicy, Landed, Synced, TableFile, WriteBatch,
    FILE_HEADER_LEN,
};
use crate::fuse8_filter::SealedFuse8;
use crate::hashhead::{sh_main_shard_count, HeadScale};
use crate::io_backend::ReadIoBackend;
use crate::page_guard;
use crate::scripthash_dirty::{ShDirty, ShMarked, ShScope};
use crate::scripthash_head::{prefix_shard_of, ScriptHashHead};
use crate::scripthash_layout::{
    head_key_from_full, pack8, pack8_bytes, payload_start, slab_bytes, unpack8, ShHeadValue,
    SH_ALLOC_HEADER_LEN, SH_ALLOC_MAGIC, SH_ALLOC_VERSION, SH_HEAD_KEY_LEN, SH_INLINE_CAP,
    SH_MAX_CLASS, SH_MAX_SLAB_CLASS, SH_PAGE_SLAB_CLASS, SH_PREFIX_PAGE,
};
use crate::scripthash_mphf::MphfHead;
use crate::scripthash_overflow::wipe_legacy_fullsize_overflow;
use crate::scripthash_pages::{
    sh_history_apply, sh_page_apply_delta, sh_page_as_array, sh_page_as_array_mut,
    sh_page_carry_checkpoint, sh_page_checkpoint_is_none, sh_page_chunk_ranges,
    sh_page_chunk_ranges_history, sh_page_decode_slice_into, sh_page_entries_into, sh_page_extent,
    sh_page_extent_creates, sh_page_first_off, sh_page_history_stats, sh_page_is_last,
    sh_page_last_fk, sh_page_next, sh_page_pack_extent_last_fks, sh_page_pack_fks,
    sh_page_pack_history_last_fks, sh_page_put_checkpoint, sh_page_set_extent_creates,
    sh_page_set_next, sh_page_try_append, ShHistoryStats, ShStatDelta, SH_FLAG_BIT,
    SH_HISTORY_APPEND_NEEDS_DELTA, SH_HISTORY_REPACK_NEEDS_DELTA, SH_PAGE_HISTORY_HEADER_LEN,
    SH_PAGE_HISTORY_VER, SH_PAGE_OFF_UTXO_CKPT_FK, SH_PAGE_OFF_UTXO_CKPT_HEIGHT,
    SH_PAGE_OFF_UTXO_CKPT_LEN, SH_PAGE_OFF_UTXO_CKPT_PAGE, SH_PAGE_OFF_UTXO_CKPT_ROWS,
    SH_PAGE_OFF_UTXO_PACK8, SH_PAGE_OFF_VER, SH_PAGE_SIZE, SH_PAGE_STREAM_MAX,
};
use crate::scripthash_slabs::{
    decode_fk_delta_stream_into, decode_slab_payload_into, encode_fk_delta_stream_into,
    encode_slab_payload_into, slab_class_for_n_fks_with_slack, slab_class_for_packed_len,
    utxo_side_class, SH_MEGAKEY_MIN_FKS,
};
use crate::scripthash_sorted_head::SortedHead;
use crate::step_proof::HeadsSynced;
use bitcoin_hashes::{sha256, Hash};
use rbitcoin_primitives::{le_u64, uleb128_len, Fk, TableKind};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

#[path = "scripthash_unlink.rs"]
#[doc(hidden)]
pub mod unlink;

/// Durable cold-materialize resume marker (next to `scripthash.head`).
pub const COLD_PROGRESS_NAME: &str = "scripthash.cold_progress";
#[doc(hidden)]
pub const COLD_PROGRESS_MAGIC: &[u8; 8] = b"SHCOLDP1";
/// Max create_fk fully present in durable SH (inclusion HWM; crash catch-up).
pub const INCLUDE_HWM_NAME: &str = "scripthash.include_hwm";

/// Progress after each fully installed prefix shard (SIGINT resume).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdProgress {
    /// Next shard index to fill (`0..n_shards`). `n_shards` means all done.
    pub next_shard: u32,
    /// Body bump / logical HWM after last complete shard (orphan incomplete slabs discarded).
    pub body_bump: u64,
    pub live_count: u64,
    pub keys_written: u64,
}

impl ColdProgress {
    pub fn path(store_dir: &Path) -> PathBuf {
        store_dir.join(COLD_PROGRESS_NAME)
    }

    pub fn store(&self, store_dir: &Path) -> Result<(), StoreError> {
        let p = Self::path(store_dir);
        static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        // Pack workers seal shards concurrently, so each write stages under
        // its own name; a shared `.tmp` would truncate the other writer.
        let tmp = store_dir.join(format!(
            "{COLD_PROGRESS_NAME}.{}.tmp",
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let mut buf = Vec::with_capacity(36);
        buf.extend_from_slice(COLD_PROGRESS_MAGIC);
        buf.extend_from_slice(&self.next_shard.to_le_bytes());
        buf.extend_from_slice(&self.body_bump.to_le_bytes());
        buf.extend_from_slice(&self.live_count.to_le_bytes());
        buf.extend_from_slice(&self.keys_written.to_le_bytes());
        crate::file::write_synced_tmp_rename_at(&tmp, &p, &buf)
    }

    pub fn clear(store_dir: &Path) {
        let _ = std::fs::remove_file(Self::path(store_dir));
    }
}

/// One byte in the hot store: the next start wipes and rebuilds the index.
pub const SH_REBUILD_NAME: &str = "scripthash.rebuild";

/// The write-behind apply read a torn slab; rebuild on the next start.
pub fn mark_sh_rebuild(store_dir: &Path) -> Result<(), StoreError> {
    crate::file::write_synced_tmp_rename(&store_dir.join(SH_REBUILD_NAME), &[1])
}

pub fn sh_rebuild_marked(store_dir: &Path) -> bool {
    store_dir.join(SH_REBUILD_NAME).is_file()
}

/// A requested rebuild drops the index files before open decodes them, so a
/// torn file cannot stop the open that would rebuild it. Open then creates
/// an empty index.
pub(crate) fn discard_index_for_rebuild(store_dir: &Path) -> Result<(), StoreError> {
    if !sh_rebuild_marked(store_dir) {
        return Ok(());
    }
    page_guard::clear_sh_marks(store_dir)?;
    for name in [
        "scripthash.body",
        "scripthash.ovf",
        "scripthash.head",
        SH_UTXO_FILE,
    ] {
        remove_store_path(&store_dir.join(name))?;
    }
    clear_sh_v3_upgrade(store_dir)?;
    crate::file::fsync_parent_dir(store_dir).map_err(|e| StoreError::io(store_dir, e))
}

/// A finished rebuild drops the mark. A crash before this rebuilds again.
pub fn clear_sh_rebuild(store_dir: &Path) -> Result<(), StoreError> {
    let path = store_dir.join(SH_REBUILD_NAME);
    match std::fs::remove_file(&path) {
        Ok(()) => {
            crate::file::fsync_parent_dir(store_dir).map_err(|e| StoreError::io(store_dir, e))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(StoreError::io(&path, e)),
    }
}

/// Marker written when a schema <= 31 store with a durable scripthash index
/// upgrades to schema 32. Signals the node to run the postings-only partial
/// `ver=2 -> ver=3` megakey upgrade while keeping `scripthash.head/NN` intact.
pub const SH_V3_UPGRADE_NAME: &str = "scripthash.v3_upgrade";
/// File payload for [`SH_V3_UPGRADE_NAME`].
pub const SH_V3_UPGRADE_MAGIC: &[u8; 8] = b"SHV3UPG1";

pub fn mark_sh_v3_upgrade(store_dir: &Path) -> Result<(), StoreError> {
    crate::file::write_synced_tmp_rename(&store_dir.join(SH_V3_UPGRADE_NAME), SH_V3_UPGRADE_MAGIC)
}

pub fn sh_v3_upgrade_needed(store_dir: &Path) -> Result<bool, StoreError> {
    let path = store_dir.join(SH_V3_UPGRADE_NAME);
    match std::fs::read(&path) {
        Ok(b) if b.as_slice() == SH_V3_UPGRADE_MAGIC => Ok(true),
        Ok(_) => Err(StoreError::Corrupt("scripthash.v3_upgrade bad magic")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(StoreError::io(&path, e)),
    }
}

pub fn clear_sh_v3_upgrade(store_dir: &Path) -> Result<(), StoreError> {
    let path = store_dir.join(SH_V3_UPGRADE_NAME);
    match std::fs::remove_file(&path) {
        Ok(()) => {
            crate::file::fsync_parent_dir(store_dir).map_err(|e| StoreError::io(store_dir, e))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(StoreError::io(&path, e)),
    }
}

fn is_durable_ovf_name(name: &std::ffi::OsStr) -> bool {
    let s = name.to_string_lossy();
    s != "body" && !s.ends_with(".ahead") && !s.ends_with(".tmp")
}

fn has_durable_ovf_entry(store_dir: &Path) -> Result<bool, StoreError> {
    let ovf = store_dir.join("scripthash.ovf");
    let entries = match std::fs::read_dir(&ovf) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(StoreError::io(&ovf, e)),
    };
    for entry in entries {
        let entry = entry.map_err(|e| StoreError::io(&ovf, e))?;
        if is_durable_ovf_name(&entry.file_name()) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn has_durable_head_entry(store_dir: &Path) -> Result<bool, StoreError> {
    let head = store_dir.join("scripthash.head");
    let meta = match std::fs::symlink_metadata(&head) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(StoreError::io(&head, e)),
    };
    if meta.is_file() {
        return Ok(true);
    }
    let Some(entry) = std::fs::read_dir(&head)
        .map_err(|e| StoreError::io(&head, e))?
        .next()
    else {
        return Ok(false);
    };
    let _ = entry.map_err(|e| StoreError::io(&head, e))?;
    Ok(true)
}

/// True when `store_dir` holds a durable scripthash head on disk (a packed
/// `scripthash.head/` shard, legacy `scripthash.head` file, or any durable
/// `scripthash.ovf/` entry such as `ingest`, sealed `NNNNNN`, or `*.mphf`,
/// excluding `body` and transient `*.ahead`/`*.tmp`). Used during schema
/// `<= 31 -> 32` open before `ScriptHashTable` is opened.
pub(crate) fn has_durable_index_on_disk(store_dir: &Path) -> Result<bool, StoreError> {
    Ok(has_durable_ovf_entry(store_dir)? || has_durable_head_entry(store_dir)?)
}

/// Legacy `OP_RETURN`, `OP_RESERVED*`, `OP_VER*`, disabled splice/arith/shift
/// opcodes, and `>= OP_CHECKSIGADD` (`0xba..=0xff`) — exact byte-level match
/// for `bitcoin::opcodes::Opcode::classify(ClassifyContext::Legacy)` returning
/// `Class::ReturnOp | Class::IllegalOp` (electrs skips these scripts).
///
/// `rbitcoin-query`'s `electrs_skips_script` delegates here and tests parity
/// across all opcode bytes `0..=255`.
#[inline]
pub fn sh_script_skipped(script: &[u8]) -> bool {
    script.first().is_some_and(|&b| {
        matches!(
            b,
            0x50 | 0x62
                | 0x65
                | 0x66
                | 0x6a
                | 0x7e..=0x81
                | 0x83..=0x86
                | 0x89..=0x8a
                | 0x8d..=0x8e
                | 0x95..=0x99
                | 0xba..=0xff
        )
    })
}

/// Present while a scripthash commit, seal, or unlink may have bytes that
/// are not yet the durable index. Some of those writes land in place over
/// bytes a durable head still points at (a same-class slab rewritten in
/// place, a freed slab's free-list link, the alloc header), so after an
/// unclean stop the index can read as valid and be wrong. A finished append
/// or seal removes the file once that commit is synced, unless an earlier
/// unlink still owes a flush. An unlink leaves it until
/// [`ScriptHashTable::flush`]. The node refuses to start while it is
/// present (#2074).
pub const SH_DIRTY_NAME: &str = "scripthash.dirty";

pub fn sh_dirty_marked(store_dir: &Path) -> bool {
    store_dir.join(SH_DIRTY_NAME).is_file()
}

/// A `guard/sh-*` mark is left by an older build whose scripthash commit
/// did not finish. That commit ran under [`SH_DIRTY_NAME`], so the index may
/// read as valid and be wrong. Make sure the dirty mark is on disk, then
/// drop the guard marks without copying their images back: a start with the
/// index on refuses, and the operator chooses the rebuild. An index that no
/// longer decodes is rebuilt by the store open instead.
pub(crate) fn retire_leftover_sh_marks(store_dir: &Path) -> Result<(), StoreError> {
    if !page_guard::sh_marks_present(store_dir)? {
        return Ok(());
    }
    rbitcoin_log::warn!(
        "store: leftover scripthash guard mark; marking the scripthash index dirty"
    );
    crate::file::write_synced_tmp_rename(&store_dir.join(SH_DIRTY_NAME), &[1])?;
    page_guard::clear_sh_marks(store_dir)
}

/// Test gate: the append thread pauses after a stage moves the allocator
/// and before that commit starts. A flush on another thread must still be
/// waiting here.
#[cfg(debug_assertions)]
struct StagedCommitPause {
    state: std::sync::Mutex<StagedCommitPauseState>,
    cv: std::sync::Condvar,
}

#[cfg(debug_assertions)]
struct StagedCommitPauseState {
    reached: bool,
    release: bool,
}

#[cfg(debug_assertions)]
thread_local! {
    static PAUSE_BEFORE_STAGED_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AFTER_STAGED_PART: std::cell::Cell<Option<AfterStagedPart>> =
        const { std::cell::Cell::new(None) };
    static FAIL_NEXT_UTXO_RECLAIM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_UTXO_PUBLISH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_HISTORY_INSTALL_CLEAR: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static FAIL_NEXT_UTXO_STAMP_CLEAR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_HISTORY_STATS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(debug_assertions)]
type AfterStagedPart = Box<dyn FnOnce(&ScriptHashTable)>;

/// Run `then` once on this thread, after the next append commits a part of its
/// batch and lets go of the dirty scope.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_after_staged_part(then: impl FnOnce(&ScriptHashTable) + 'static) {
    AFTER_STAGED_PART.set(Some(Box::new(then)));
}

/// The next utxo reclaim fails once, after the freelist link is staged.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn fail_next_utxo_reclaim() {
    FAIL_NEXT_UTXO_RECLAIM.with(|c| c.set(true));
}

#[cfg(debug_assertions)]
fn take_fail_utxo_reclaim() -> bool {
    FAIL_NEXT_UTXO_RECLAIM.with(|c| c.replace(false))
}

fn utxo_reclaim_fault() -> bool {
    #[cfg(debug_assertions)]
    {
        take_fail_utxo_reclaim()
    }
    #[cfg(not(debug_assertions))]
    {
        false
    }
}

/// The next checkpoint stamp fails once, before the header write.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn fail_next_utxo_publish() {
    FAIL_NEXT_UTXO_PUBLISH.with(|c| c.set(true));
}

#[cfg(debug_assertions)]
fn take_fail_utxo_publish() -> bool {
    FAIL_NEXT_UTXO_PUBLISH.with(|c| c.replace(false))
}

/// The next history install fails once, after the new head is visible and
/// before its dirty generation is cleared.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn fail_next_history_install_clear() {
    FAIL_NEXT_HISTORY_INSTALL_CLEAR.with(|c| c.set(true));
}

#[cfg(debug_assertions)]
fn take_fail_history_install_clear() -> bool {
    FAIL_NEXT_HISTORY_INSTALL_CLEAR.with(|c| c.replace(false))
}

/// The next `history_stats` read fails once, as a torn last page would.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn fail_next_history_stats() {
    FAIL_NEXT_HISTORY_STATS.with(|c| c.set(true));
}

#[cfg(debug_assertions)]
fn take_fail_history_stats() -> bool {
    FAIL_NEXT_HISTORY_STATS.with(|c| c.replace(false))
}

fn history_stats_fault() -> bool {
    #[cfg(debug_assertions)]
    {
        take_fail_history_stats()
    }
    #[cfg(not(debug_assertions))]
    {
        false
    }
}

fn history_install_clear_fault() -> bool {
    #[cfg(debug_assertions)]
    {
        take_fail_history_install_clear()
    }
    #[cfg(not(debug_assertions))]
    {
        false
    }
}

/// The next checkpoint stamp fails once, after the header names the pack and
/// before its dirty generation is cleared.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn fail_next_utxo_stamp_clear() {
    FAIL_NEXT_UTXO_STAMP_CLEAR.with(|c| c.set(true));
}

#[cfg(debug_assertions)]
fn take_fail_utxo_stamp_clear() -> bool {
    FAIL_NEXT_UTXO_STAMP_CLEAR.with(|c| c.replace(false))
}

fn utxo_stamp_clear_fault() -> bool {
    #[cfg(debug_assertions)]
    {
        take_fail_utxo_stamp_clear()
    }
    #[cfg(not(debug_assertions))]
    {
        false
    }
}

#[cfg(debug_assertions)]
fn staged_commit_pause() -> &'static std::sync::Mutex<Option<std::sync::Arc<StagedCommitPause>>> {
    static GATE: std::sync::Mutex<Option<std::sync::Arc<StagedCommitPause>>> =
        std::sync::Mutex::new(None);
    &GATE
}

/// Arm one pause on this thread, after the next staged batch and before its
/// commit. The append thread calls [`pause_before_staged_commit`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn arm_pause_before_staged_commit() {
    let gate = std::sync::Arc::new(StagedCommitPause {
        state: std::sync::Mutex::new(StagedCommitPauseState {
            reached: false,
            release: false,
        }),
        cv: std::sync::Condvar::new(),
    });
    *staged_commit_pause()
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(gate);
    PAUSE_BEFORE_STAGED_COMMIT.with(|slot| slot.set(true));
}

#[cfg(debug_assertions)]
fn pause_before_staged_commit() {
    if !PAUSE_BEFORE_STAGED_COMMIT.with(|slot| slot.replace(false)) {
        return;
    }
    let Some(gate) = staged_commit_pause()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    else {
        return;
    };
    let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
    state.reached = true;
    gate.cv.notify_all();
    while !state.release {
        state = gate.cv.wait(state).unwrap_or_else(|e| e.into_inner());
    }
}

/// Wait until the armed append reaches the pause. `false` on timeout.
/// The gate is installed on the append thread, so this polls until that
/// thread publishes it.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn wait_staged_commit(timeout: std::time::Duration) -> bool {
    let start = std::time::Instant::now();
    let gate = loop {
        if let Some(gate) = staged_commit_pause()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            break gate;
        }
        if start.elapsed() >= timeout {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    };
    let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
    let start = std::time::Instant::now();
    while !state.reached {
        let left = timeout.saturating_sub(start.elapsed());
        if left.is_zero() {
            return false;
        }
        let (next, wait) = gate
            .cv
            .wait_timeout(state, left)
            .unwrap_or_else(|e| e.into_inner());
        state = next;
        if wait.timed_out() && !state.reached {
            return false;
        }
    }
    true
}

/// Let the paused append commit.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn release_staged_commit() {
    let Some(gate) = staged_commit_pause()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    else {
        return;
    };
    let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
    state.release = true;
    gate.cv.notify_all();
}

fn try_load_include_hwm(store_dir: &Path) -> Result<u64, StoreError> {
    let p = store_dir.join(INCLUDE_HWM_NAME);
    let buf = match std::fs::read(&p) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(StoreError::io(&p, e)),
    };
    if buf.len() < 8 {
        return Ok(0);
    }
    let mut word = [0u8; 8];
    word.copy_from_slice(&buf[..8]);
    Ok(u64::from_le_bytes(word))
}

/// Load durable inclusion HWM (`0` if missing/corrupt).
pub fn load_include_hwm(store_dir: &Path) -> u64 {
    try_load_include_hwm(store_dir).unwrap_or(0)
}

/// Store durable inclusion HWM (monotonic: never decreases).
pub fn store_include_hwm(store_dir: &Path, max_create_fk: u64) -> Result<(), StoreError> {
    if max_create_fk == 0 {
        return Ok(());
    }
    let cur = load_include_hwm(store_dir);
    if max_create_fk <= cur {
        return Ok(());
    }
    let p = store_dir.join(INCLUDE_HWM_NAME);
    crate::file::write_synced_tmp_rename(&p, &max_create_fk.to_le_bytes())
}

fn clamp_include_hwm(store_dir: &Path, max_create_fk: u64) -> Result<(), StoreError> {
    let cur = try_load_include_hwm(store_dir)?;
    if cur <= max_create_fk {
        return Ok(());
    }
    let p = store_dir.join(INCLUDE_HWM_NAME);
    crate::file::write_synced_tmp_rename(&p, &max_create_fk.to_le_bytes())
}

/// P2TR scriptPubKey: `OP_1` then a 32-byte x-only key.
#[doc(hidden)]
pub fn is_p2tr(spk: &[u8]) -> bool {
    spk.len() == 34 && spk.starts_with(&rbitcoin_primitives::P2TR_PREFIX)
}

/// Electrum scripthash = SHA256(scriptPubKey) (binary; API often reverses for hex).
pub fn script_hash(script: &[u8]) -> [u8; 32] {
    sha256::Hash::hash(script).to_byte_array()
}

/// Store / index create pointer for a scripthash.
///
/// On-disk SH tables store **only** `create_tx_fk` per key (schema v6). Electrum
/// expansion (vout / value / height / full txid) is a query-layer join, not part
/// of this store type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptHashRecord {
    pub scripthash: [u8; 32],
    pub create_tx_fk: Fk,
}

impl ScriptHashRecord {
    pub fn from_fk(scripthash: [u8; 32], create_tx_fk: Fk) -> Self {
        Self {
            scripthash,
            create_tx_fk,
        }
    }

    pub fn is_tombstone(&self) -> bool {
        self.create_tx_fk.is_null()
    }
}

/// Timing breakdown for one [`ScriptHashTable::put_create_batch_append`] (nanoseconds).
#[derive(Clone, Copy, Debug, Default)]
pub struct AppendTiming {
    pub sort_ns: u64,
    pub seed_ns: u64,
    pub body_ns: u64,
    pub head_ns: u64,
}

/// Slab and page writes, and slab frees, an ingest batch holds back from one body.
///
/// An ingest batch packs every key first. The payloads land only after the
/// allocator header that stops naming a popped offset is durable, and a
/// replaced slab joins the free list only after the head that named it is
/// durable. The trade is RAM for that order: the batch keeps every new slab
/// and page image until its body barrier, one contiguous buffer per body.
#[derive(Default)]
#[doc(hidden)]
pub struct StagedSlabs {
    bytes: Vec<u8>,
    writes: Vec<(u64, usize)>,
    frees: Vec<(u8, u64)>,
    /// Alignment-gap chunks the allocator carved. Their free-list links
    /// share a block with the slab below the old bump, so they are imaged
    /// and pushed with the frees, inside the armed commit.
    pub(crate) gaps: Vec<(u8, u64)>,
}

impl StagedSlabs {
    #[doc(hidden)]
    pub fn write(&mut self, off: u64, bytes: &[u8]) {
        self.writes.push((off, bytes.len()));
        self.bytes.extend_from_slice(bytes);
    }

    /// Last staged image at `off`, when one was staged at this length.
    #[doc(hidden)]
    pub fn staged_page(&self, off: u64) -> Option<[u8; SH_PAGE_SIZE]> {
        let mut at = 0usize;
        let mut found = None;
        for &(write_off, len) in &self.writes {
            if write_off == off && len == SH_PAGE_SIZE {
                let mut page = [0u8; SH_PAGE_SIZE];
                page.copy_from_slice(&self.bytes[at..at + len]);
                found = Some(page);
            }
            at += len;
        }
        found
    }

    #[doc(hidden)]
    pub fn free(&mut self, class: u8, off: u64) {
        self.frees.push((class, off));
    }

    /// Write the staged slabs. Some go past the durable bump. Others rewrite a
    /// slab in place, or a chain's last page, that a durable head names.
    fn write_slabs(
        &self,
        mark: &ShMarked<'_>,
        batch: &mut WriteBatch<'_>,
    ) -> Result<(), StoreError> {
        let mut at = 0usize;
        for &(off, len) in &self.writes {
            batch.overwrite(mark, off, &self.bytes[at..at + len])?;
            at += len;
        }
        Ok(())
    }

    /// Write slabs over offsets popped from the free list. The synced header
    /// no longer names them, so a crash cannot follow a link that is now a
    /// payload.
    fn write_popped(
        &self,
        mark: &ShMarked<'_>,
        batch: &mut WriteBatch<'_>,
        header: &BatchSynced<'_>,
    ) -> Result<(), StoreError> {
        if !std::ptr::eq(batch.file(), header.file()) {
            return Err(StoreError::Corrupt(
                "invariant: scripthash header of another body",
            ));
        }
        self.write_slabs(mark, batch)
    }
}

/// One body's share of an ingest batch.
struct BodyStage<'a> {
    body: &'a TableFile,
    alloc: &'a Mutex<AllocState>,
    slabs: StagedSlabs,
    /// Packing took an offset off this body's free list.
    popped: bool,
}

/// One ingest batch between packing and its barriers.
#[derive(Default)]
struct IngestBatch<'a> {
    head_final: Vec<([u8; 32], ShHeadValue, KeyHome)>,
    stages: BTreeMap<usize, BodyStage<'a>>,
    written: usize,
    /// Keys that transitioned from non-`Extent` to `Extent` in this batch.
    spilled_extents: Vec<[u8; 32]>,
    /// A body allocator in this batch changed and has not published.
    alloc_moved: bool,
    /// Those bodies, as they were before this batch's first change.
    snaps: Vec<AllocSnap<'a>>,
}

enum KeyCreateWork {
    Append(Vec<Fk>),
    Rewrite {
        merged: Vec<Fk>,
        added: usize,
        old_frees: Vec<(u8, u64)>,
    },
}

/// Body slab allocator state (persisted in alloc header).
#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct AllocState {
    pub live_count: u64,
    pub bump: u64,
    pub free_head: [u64; SH_MAX_CLASS as usize + 1],
}

/// Allocator words from before this batch's first mutation of one body.
struct AllocSnap<'a> {
    alloc: &'a Mutex<AllocState>,
    state: AllocState,
}

fn check_forward_rows(fks: &[Fk]) -> Result<(), StoreError> {
    for fk in fks {
        if fk.is_null() {
            return Err(StoreError::InvalidFk);
        }
        if fk.0 & SH_FLAG_BIT != 0 {
            return Err(StoreError::Corrupt("scripthash history row has bit 63 set"));
        }
    }
    for w in fks.windows(2) {
        if w[1].0 <= w[0].0 {
            return Err(StoreError::Corrupt(
                "scripthash history list is not strictly increasing",
            ));
        }
    }
    Ok(())
}

/// One item for [`ScriptHashTable::install_history_batch`].
pub struct HistoryInstallItem<'a> {
    pub key: &'a [u8; 32],
    pub fks: &'a [Fk],
    pub creates: u32,
    pub stats: &'a ShHistoryStats,
    pub ckpt: Option<&'a UtxoInstallCkpt>,
}

struct StagedHistoryItem {
    old_slabs: Vec<(u8, u64)>,
    body_id: usize,
    old_pack: Option<RetiredUtxoSlab>,
}

fn check_history_rows(fks: &[Fk], stats: &ShHistoryStats, creates: u32) -> Result<(), StoreError> {
    if fks.is_empty() {
        return Err(StoreError::Corrupt("scripthash empty page chain"));
    }
    check_forward_rows(fks)?;
    if stats.tx_count as usize != fks.len() {
        return Err(StoreError::Corrupt(
            "scripthash history tx_count does not match the row list",
        ));
    }
    if creates as usize > fks.len() {
        return Err(StoreError::Corrupt(
            "scripthash history create count exceeds the row list",
        ));
    }
    Ok(())
}

/// Tail page opened for an append, before any new page is allocated.
/// A history `delta` is already proven. `creates` on that tail includes the
/// new create rows. A create-only tail leaves `delta` empty and `creates` as
/// the counter the loop still has to bump.
struct AppendCursor {
    page: [u8; SH_PAGE_SIZE],
    base: u64,
    n: u32,
    history: bool,
    creates: u32,
    delta: Option<ShStatDelta>,
}

/// Prove a history append fits, and return the create counter after it.
/// `tx_count` itself moves inside the append, one row at a time.
fn prove_history_append(
    stats: &ShHistoryStats,
    creates: u32,
    tail: &[Fk],
    new_creates: u32,
    delta: &ShStatDelta,
) -> Result<u32, StoreError> {
    if u64::from(new_creates) > tail.len() as u64 {
        return Err(StoreError::Corrupt(
            "scripthash history create count exceeds the row list",
        ));
    }
    let rows = u32::try_from(tail.len())
        .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
    if stats.tx_count.checked_add(rows).is_none() {
        return Err(StoreError::Corrupt("scripthash history stat overflow"));
    }
    sh_history_apply(stats, delta)?;
    creates
        .checked_add(new_creates)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))
}

fn stamp_appended_tail(cur: &mut AppendCursor) -> Result<(), StoreError> {
    if let Some(delta) = cur.delta {
        sh_page_apply_delta(&mut cur.page, &delta)?;
    }
    if cur.creates > 0 || cur.history {
        sh_page_set_extent_creates(&mut cur.page, cur.creates);
    }
    Ok(())
}

fn adjust_live(live: &mut u64, old_n: u64, new_n: u64) {
    if new_n >= old_n {
        *live = live.saturating_add(new_n - old_n);
    } else {
        *live = live.saturating_sub(old_n - new_n);
    }
}

fn remember_alloc<'a>(
    snaps: &mut Vec<AllocSnap<'a>>,
    alloc: &'a Mutex<AllocState>,
    state: &AllocState,
) {
    let id = std::ptr::from_ref(alloc) as usize;
    if snaps
        .iter()
        .any(|snap| std::ptr::from_ref(snap.alloc) as usize == id)
    {
        return;
    }
    snaps.push(AllocSnap {
        alloc,
        state: *state,
    });
}

#[doc(hidden)]
pub fn largest_reloc_class_le(bytes: u64) -> Option<u8> {
    (0..=SH_MAX_SLAB_CLASS)
        .rev()
        .find(|&c| slab_bytes(c) <= bytes)
}

/// Link the slab at `off` into the free list. The allocator header that
/// names it takes the sync of `links` ([`write_alloc_header`]).
#[doc(hidden)]
pub fn push_free_head(
    links: &mut WriteBatch<'_>,
    free_head: &mut [u64; SH_MAX_CLASS as usize + 1],
    class: u8,
    off: u64,
) -> Result<(), StoreError> {
    let idx = class as usize;
    if idx >= free_head.len() {
        return Err(StoreError::Corrupt("scripthash free class overflow"));
    }
    let next = free_head[idx].to_le_bytes();
    links.write_sector(off, &next)?;
    free_head[idx] = off;
    Ok(())
}

fn alloc_slab_in(
    body: &TableFile,
    alloc: &mut AllocState,
    class: u8,
    gaps: &mut Vec<(u8, u64)>,
) -> Result<u64, StoreError> {
    if class > SH_MAX_CLASS {
        return Err(StoreError::Corrupt("scripthash page class overflow"));
    }
    if let Some(off) = pop_free_head(body, &mut alloc.free_head, class, alloc.bump)? {
        return Ok(off);
    }
    let need = slab_bytes(class);
    let mut off = alloc.bump;
    if class >= SH_PAGE_SLAB_CLASS {
        let aligned = (off + 4095) & !4095;
        if aligned != off {
            gaps.extend(gap_chunks(off, aligned));
            alloc.bump = aligned;
            off = aligned;
        }
    }
    alloc.bump = alloc.bump.saturating_add(need);
    body.ensure_capacity(alloc.bump)?;
    Ok(off)
}

/// Sync the allocator header for a slot whose payload is still empty.
/// Gap links land in the body before the header that names them.
fn sync_reserved_header(
    body: &TableFile,
    alloc: &mut AllocState,
    gaps: Vec<(u8, u64)>,
) -> Result<(), StoreError> {
    let mut batch = body.batch();
    for (class, off) in gaps {
        push_free_head(&mut batch, &mut alloc.free_head, class, off)?;
    }
    batch.reserve(alloc.bump)?;
    batch.sync()?.publish_len()?;
    write_alloc_header_no_links(body, alloc)?;
    body.flush()
}

fn push_retired_slab(
    body: &TableFile,
    alloc_mu: &Mutex<AllocState>,
    class: u8,
    off: u64,
) -> Result<(), StoreError> {
    let mut alloc = alloc_mu.lock().unwrap();
    let saved_head = alloc.free_head;
    let mut batch = body.batch();
    if let Err(e) = push_free_head(&mut batch, &mut alloc.free_head, class, off) {
        alloc.free_head = saved_head;
        return Err(e);
    }
    // The link is in RAM before the sync. A failure puts the old head back so
    // the next pack of this class does not receive a slab that is still live.
    let published = if utxo_reclaim_fault() {
        Err(StoreError::Corrupt("scripthash utxo reclaim failed"))
    } else {
        batch.sync().and_then(|synced| {
            synced.publish_len()?;
            write_alloc_header_no_links(body, &alloc)?;
            body.flush()?;
            Ok(())
        })
    };
    if let Err(e) = published {
        alloc.free_head = saved_head;
        return Err(e);
    }
    Ok(())
}

#[doc(hidden)]
pub fn pop_free_head(
    body: &TableFile,
    free_head: &mut [u64; SH_MAX_CLASS as usize + 1],
    class: u8,
    bump: u64,
) -> Result<Option<u64>, StoreError> {
    let idx = class as usize;
    if idx >= free_head.len() || free_head[idx] == 0 {
        return Ok(None);
    }
    let off = free_head[idx];
    let size = slab_bytes(class);
    if off < SH_PREFIX_PAGE as u64 || off.saturating_add(size) > bump {
        return Err(StoreError::Corrupt("scripthash free head out of range"));
    }
    let mut next = [0u8; 8];
    body.read_at(off, &mut next)?;
    let next = u64::from_le_bytes(next);
    if next != 0 && (next < SH_PREFIX_PAGE as u64 || next.saturating_add(size) > bump) {
        return Err(StoreError::Corrupt("scripthash free link out of range"));
    }
    free_head[idx] = next;
    Ok(Some(off))
}

#[doc(hidden)]
pub fn carve_gap_into_freelist(
    links: &mut WriteBatch<'_>,
    free_head: &mut [u64; SH_MAX_CLASS as usize + 1],
    from: u64,
    to: u64,
) -> Result<(), StoreError> {
    for (c, off) in gap_chunks(from, to) {
        push_free_head(links, free_head, c, off)?;
    }
    Ok(())
}

/// Free slabs that cover `[from, to)`, largest class first.
#[doc(hidden)]
pub fn gap_chunks(from: u64, to: u64) -> Vec<(u8, u64)> {
    let mut out = Vec::new();
    let mut off = from;
    while off < to {
        let Some(c) = largest_reloc_class_le(to - off) else {
            break;
        };
        out.push((c, off));
        off = off.saturating_add(slab_bytes(c));
    }
    out
}

/// Publish the allocator bump as the body length. An armed commit calls
/// this before its writes, so page 0 is imaged first.
pub(crate) fn publish_bump(body: &TableFile, alloc: &AllocState) -> Result<(), StoreError> {
    if alloc.bump > body.logical_len() {
        body.publish_len_unsynced(alloc.bump)?;
    }
    Ok(())
}

/// One extent tail in a packed scripthash home. The home does not store the key.
#[derive(Clone, Copy, Debug)]
pub struct PackedExtent {
    /// `std::ptr::from_ref` of the body file this tail lives in.
    pub body: usize,
    pub last_page: u64,
    pub last_fk: Fk,
    /// Byte 20 create count. Zero when the page never stamped it.
    pub creates: u32,
    /// The tail is `ver=3`.
    pub history: bool,
}

/// Candidate `ver=2` megakey (`Slab` with `used >= SH_MEGAKEY_MIN_FKS` or
/// non-history `Extent`) discovered during postings-only upgrade.
pub struct UpgradeCandidate {
    /// `std::ptr::from_ref` of the body file storing this slab or extent tail.
    pub body: usize,
    pub val: ShHeadValue,
    pub last_fk: Fk,
    /// FK count for a slab, or byte-20 create count for an extent (`0` = recount).
    pub creates: u32,
}

fn note_v2_megakey_candidate(
    body: &TableFile,
    val: ShHeadValue,
    f: &mut impl FnMut(UpgradeCandidate) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    match val {
        ShHeadValue::Extent { last_page } => {
            let mut buf = [0u8; SH_PAGE_SIZE];
            body.read_at(last_page, &mut buf)?;
            let page = sh_page_as_array(&buf)?;
            if sh_page_history_stats(page).is_some() {
                return Ok(());
            }
            let creates = sh_page_extent_creates(page);
            if creates > 0 && creates < SH_MEGAKEY_MIN_FKS {
                return Ok(());
            }
            let Some(last_fk) = sh_page_last_fk(page)? else {
                return Ok(());
            };
            f(UpgradeCandidate {
                body: std::ptr::from_ref(body) as usize,
                val,
                last_fk,
                creates,
            })
        }
        ShHeadValue::Slab { class, used, off } if u32::from(used) >= SH_MEGAKEY_MIN_FKS => {
            let need = slab_bytes(class) as usize;
            let mut buf = vec![0u8; need];
            body.read_at(off, &mut buf)?;
            let mut fks = Vec::with_capacity(usize::from(used));
            decode_slab_payload_into(&buf, &mut fks)?;
            let Some(&last_fk) = fks.last() else {
                return Ok(());
            };
            f(UpgradeCandidate {
                body: std::ptr::from_ref(body) as usize,
                val,
                last_fk,
                creates: u32::from(used),
            })
        }
        _ => Ok(()),
    }
}

fn note_packed_extent(
    body: &TableFile,
    val: ShHeadValue,
    f: &mut impl FnMut(PackedExtent) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let ShHeadValue::Extent { last_page } = val else {
        return Ok(());
    };
    let mut buf = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut buf)?;
    let page = sh_page_as_array(&buf)?;
    let history = sh_page_history_stats(page).is_some();
    let creates = sh_page_extent_creates(page);
    // Zero means the page never stamped the count. The caller recounts.
    if !history && creates > 0 && creates < SH_MEGAKEY_MIN_FKS {
        return Ok(());
    }
    let Some(last_fk) = sh_page_last_fk(page)? else {
        return Ok(());
    };
    f(PackedExtent {
        body: std::ptr::from_ref(body) as usize,
        last_page,
        last_fk,
        creates,
        history,
    })
}

pub struct ScriptHashTable {
    pub store_dir: PathBuf,
    pub layout: ShBodyLayout,
    pub bodies: Vec<TableFile>,
    pub ovf_body: Option<TableFile>,
    pub n_shards: usize,
    pub scale: HeadScale,
    /// Sealed MPHF main shards (set when a cold bulk shard is installed).
    /// Per-shard slot so Electrum `get` does not take a process-wide mutex.
    pub sorted_main: Box<[RwLock<Option<MphfHead>>]>,
    /// Global ingest OA (`scripthash.ovf/ingest`). Absent until the first insert
    /// and after a seal drains it. Missing means known empty: no scan, no walk.
    pub ingest: Mutex<Option<ScriptHashHead>>,
    /// L0 sealed global ovf (`SHSR`+fuse), newest last.
    pub sealed_ovf: Mutex<Vec<SortedHead>>,
    /// L1 promoted ovf (at most one MPHF+fuse per rematerialize lifetime).
    pub ovf_l1: Mutex<Option<OvfL1>>,
    pub l1_frozen_warned: AtomicBool,
    /// At least one sealed sorted main shard is installed.
    pub sorted_main_on: std::sync::atomic::AtomicBool,
    /// Pack commit per shard. True only after `scripthash.head/NN.packed` is durable.
    pub pack_marked: Box<[AtomicBool]>,
    /// Moves when a shard publish ends, before it lets go of the write side of
    /// `dirty`. A batch that read any head before that reads them again.
    covered_drops: AtomicU64,
    /// One alloc per `bodies` entry (Shared: len 1).
    pub allocs: Vec<Mutex<AllocState>>,
    /// Dir-variant ovf alloc. Shared: `None` (ovf uses `allocs[0]`).
    ovf_alloc: Option<Mutex<AllocState>>,
    /// Full-list unlinks whose empty head waits for the tip shrink.
    pending_empty: Mutex<Vec<unlink::PendingEmpty>>,
    /// Slabs a publish stopped naming. Reclaimed when their reader epoch is empty.
    retired_utxo: Mutex<Vec<RetiredUtxoSlab>>,
    /// [`SH_DIRTY_NAME`] for this table.
    dirty: ShDirty,
    /// `scripthash.utxo`, opened on the first side-file pack or history install.
    utxo_side: Mutex<Option<UtxoSideFile>>,
}

#[doc(hidden)]
pub struct OvfL1 {
    pub head: MphfHead,
    pub fuse: SealedFuse8,
}

#[doc(hidden)]
pub const SH_L1_FROZEN_WARN: &str =
    "scripthash ovf L1 MPHF is frozen; wipe store/scripthash* and rematerialize (--sh-index)";

/// Side file for a UTXO pack that does not fit in a body slab.
pub const SH_UTXO_FILE: &str = "scripthash.utxo";
/// `used` in a class `8..=24` pack word. The count is `utxo_ckpt_len`.
pub const SH_UTXO_SIDE_USED: u16 = 2;
/// A side-file pack moves back to a body slab at this many fks or fewer.
pub const SH_UTXO_SLAB_RETURN: usize = 128;
/// Default `--utxo-track-max`. `0` omits the absolute enter and drop lines.
pub const SH_UTXO_TRACK_MAX_DEFAULT: u32 = 1024;

/// Whether this key should hold a utxo pack.
///
/// Enter (`tracked` false): `U * 4 < N`, and `U <= track_max` when
/// `track_max > 0`. Drop: `U * 3 >= N`, or `U > 2 * track_max` when
/// `track_max > 0`. `U` and `N` are multiplied in `u64`.
pub fn utxo_track_keeps_pack(tracked: bool, live: u32, tx_count: u32, track_max: u32) -> bool {
    let live = u64::from(live);
    let tx_count = u64::from(tx_count);
    if !tracked {
        if live * 4 >= tx_count {
            return false;
        }
        return track_max == 0 || live <= u64::from(track_max);
    }
    if live * 3 >= tx_count {
        return false;
    }
    track_max == 0 || live <= u64::from(track_max) * 2
}

struct UtxoSideFile {
    file: TableFile,
    alloc: AllocState,
}

/// A pack slab the header no longer names. `epoch` is set when the publish
/// that dropped it becomes visible. Empty and inline packs have no slab.
struct RetiredUtxoSlab {
    class: u8,
    off: u64,
    side_file: bool,
    /// `TableFile` identity of the body that owns a class `0..=7` slab.
    body: usize,
    epoch: Option<u64>,
}

/// A pack slot whose allocator header is synced and whose payload is not.
#[derive(Clone, Copy, Debug)]
#[doc(hidden)]
pub struct ReservedUtxo {
    pub class: u8,
    pub off: u64,
    pub side_file: bool,
    pub pack8: u64,
    pub ckpt_len: u32,
    /// `scripthash.dirty` generation this reserve marked. Publish clears it
    /// only when no later mark owns the file.
    pub dirty_gen: u64,
}

/// One class `8..=24` slab in [`SH_UTXO_FILE`].
#[doc(hidden)]
pub struct UtxoSidePack {
    pub class: u8,
    pub off: u64,
    pub ckpt_len: u32,
    pub pack8: u64,
}

/// Checkpoint words a promotion already reserved. `install_history` stamps
/// them onto the new last page. `ckpt_page` is filled from that page chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtxoInstallCkpt {
    pub pack8: u64,
    pub ckpt_fk: u64,
    pub ckpt_height: u32,
    pub ckpt_rows: u32,
    pub ckpt_len: u32,
}

/// Pack word for a checkpoint promotion will stamp. `slot` is required above
/// one fk. Empty and one-fk packs have no slab.
#[doc(hidden)]
pub fn utxo_install_ckpt(
    slot: Option<&ReservedUtxo>,
    fks: &[u64],
    ckpt_fk: u64,
    ckpt_height: u32,
    ckpt_rows: u32,
) -> Result<UtxoInstallCkpt, StoreError> {
    let ckpt_len = u32::try_from(fks.len())
        .map_err(|_| StoreError::Corrupt("scripthash utxo pack exceeds class 24"))?;
    let pack_word = if let Some(slot) = slot {
        if slot.ckpt_len != ckpt_len {
            return Err(StoreError::Corrupt("scripthash utxo reserve length"));
        }
        slot.pack8
    } else if fks.is_empty() {
        0
    } else if fks.len() == 1 {
        if fks[0] == 0 || fks[0] & SH_FLAG_BIT != 0 {
            return Err(StoreError::Corrupt("scripthash fk stream null first fk"));
        }
        pack8(&ShHeadValue::inline_one(Fk(fks[0])))?
    } else {
        return Err(StoreError::Corrupt("scripthash utxo publish has no slot"));
    };
    Ok(UtxoInstallCkpt {
        pack8: pack_word,
        ckpt_fk,
        ckpt_height,
        ckpt_rows,
        ckpt_len,
    })
}

fn validate_utxo_install_ckpt(ckpt: &UtxoInstallCkpt) -> Result<(), StoreError> {
    if (ckpt.ckpt_len == 0) != (ckpt.pack8 == 0) {
        return Err(StoreError::Corrupt(
            "scripthash history checkpoint pack8 mismatch",
        ));
    }
    Ok(())
}

fn stamp_staged_checkpoint(
    slabs: &mut StagedSlabs,
    fks: &[Fk],
    last: u64,
    ckpt: &UtxoInstallCkpt,
) -> Result<(), StoreError> {
    validate_utxo_install_ckpt(ckpt)?;
    let Some(mut page) = slabs.staged_page(last) else {
        return Err(StoreError::Corrupt(
            "scripthash history checkpoint has no last page",
        ));
    };
    let page_off = ckpt_page_on_new_chain(fks, ckpt.ckpt_fk, last)?;
    sh_page_put_checkpoint(
        &mut page,
        ckpt.pack8,
        ckpt.ckpt_fk,
        ckpt.ckpt_height,
        ckpt.ckpt_rows,
        ckpt.ckpt_len,
        page_off,
    );
    slabs.write(last, &page);
    Ok(())
}

fn ckpt_page_on_new_chain(fks: &[Fk], ckpt_fk: u64, last: u64) -> Result<u64, StoreError> {
    if ckpt_fk == 0 || fks.is_empty() {
        return Ok(0);
    }
    let chunks = sh_page_chunk_ranges_history(fks)?;
    if chunks.is_empty() {
        return Ok(0);
    }
    let n = chunks.len() as u64;
    let base = last.saturating_sub((n - 1).saturating_mul(SH_PAGE_SIZE as u64));
    for (pi, &(start, end)) in chunks.iter().enumerate() {
        let Some(first) = fks.get(start) else {
            continue;
        };
        let Some(end_fk) = fks.get(end.saturating_sub(1)) else {
            continue;
        };
        if first.0 <= ckpt_fk && ckpt_fk <= end_fk.0 {
            let off = base.saturating_add((pi as u64).saturating_mul(SH_PAGE_SIZE as u64));
            return Ok(if off == last { 0 } else { off });
        }
    }
    Ok(0)
}

/// Last-page checkpoint words. `height == u32::MAX` is `NONE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtxoCkptStamp {
    pub pack8: u64,
    pub height: u32,
    pub fk: u64,
    pub page: u64,
    pub rows: u32,
    pub len: u32,
}

/// History fks strictly above `ckpt_fk`. `stale_page` means the stored page
/// word did not hold that fk, so the walk started at the first page.
#[derive(Clone, Debug)]
pub struct UtxoTailRead {
    pub fks: Vec<Fk>,
    pub stale_page: bool,
}

/// Wraps the one head-word write inside `install_history`.
type AroundHead<'a> =
    dyn FnMut(&mut dyn FnMut() -> Result<(), StoreError>) -> Result<(), StoreError> + 'a;

/// Rows with `fk > ckpt_fk` from `start` through `last_page`.
///
/// `None` when `require_contains` and the first page's fk range does not
/// hold `ckpt_fk`, or when `start` is not a history page. A later page
/// error is `Corrupt` once the walk has started.
fn collect_tail_from(
    body: &TableFile,
    start: u64,
    last_page: u64,
    ckpt_fk: u64,
    require_contains: bool,
) -> Result<Option<Vec<Fk>>, StoreError> {
    let mut out = Vec::new();
    let mut off = start;
    let mut saw = false;
    for _ in 0..SH_PAGE_CHAIN_MAX {
        if off == 0 {
            break;
        }
        let mut buf = [0u8; SH_PAGE_SIZE];
        if let Err(e) = read_sh_page_bytes(body, off, &mut buf) {
            if saw {
                return Err(e);
            }
            return Ok(None);
        }
        let Ok(page) = sh_page_as_array(&buf) else {
            if saw {
                return Err(StoreError::Corrupt("scripthash utxo tail page"));
            }
            return Ok(None);
        };
        let mut fks = Vec::new();
        if let Err(e) = sh_page_entries_into(page, &mut fks) {
            if saw {
                return Err(e);
            }
            return Ok(None);
        }
        if !saw {
            let contains = match (fks.first(), fks.last()) {
                (Some(first), Some(last)) => first.0 <= ckpt_fk && ckpt_fk <= last.0,
                _ => false,
            };
            if require_contains && !contains {
                return Ok(None);
            }
            saw = true;
        }
        out.extend(fks.into_iter().filter(|fk| fk.0 > ckpt_fk));
        if off == last_page {
            break;
        }
        let next = sh_page_next(page)?;
        if next == 0 || next == off {
            break;
        }
        off = next;
    }
    if !saw {
        return Ok(None);
    }
    Ok(Some(out))
}

pub struct StoredUtxoPack {
    pub pack8: u64,
    pub off: u64,
    pub ckpt_len: u32,
    pub class: Option<u8>,
    pub side_file: bool,
    pub fks: Vec<Fk>,
}

/// Side file when the set is already there and still above [`SH_UTXO_SLAB_RETURN`],
/// or when a body pack grows to [`SH_MEGAKEY_MIN_FKS`].
fn utxo_pack_goes_side(prev: &ShHeadValue, n: usize) -> bool {
    let prev_side = matches!(
        prev,
        ShHeadValue::Slab { class, .. } if *class >= SH_PAGE_SLAB_CLASS
    );
    if prev_side {
        n > SH_UTXO_SLAB_RETURN
    } else {
        n >= SH_MEGAKEY_MIN_FKS as usize
    }
}

/// How `scripthash.body` is oriented on disk (schema 17 variant).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShBodyLayout {
    /// `scripthash.body/NN` + `scripthash.ovf/body`.
    Sharded,
}

#[doc(hidden)]
pub fn sh_body_path(dir: &Path) -> PathBuf {
    dir.join("scripthash.body")
}

#[doc(hidden)]
pub fn sh_ovf_body_path(dir: &Path) -> PathBuf {
    dir.join("scripthash.ovf").join("body")
}

#[doc(hidden)]
pub fn sh_shard_body_path(dir: &Path, shard: usize) -> PathBuf {
    sh_body_path(dir).join(format!("{shard:02x}"))
}

#[doc(hidden)]
pub fn sh_set_body_grow(body: &TableFile) {
    body.set_grow_policy(GrowPolicy::Align64k);
}

#[doc(hidden)]
pub fn sh_body_layout_wipe_msg() -> String {
    "scripthash body layout mixed or incomplete; wipe store/scripthash* (head, body, ovf, \
     runs, include_hwm, cold_progress) and rematerialize"
        .into()
}

/// Leftover single-file `scripthash.body` (schema 17 Shared).
pub const INDEX_REFUSE_SHARED_SH_BODY: &str = "index refuses Shared (file) scripthash.body; wipe store/scripthash* then restart (Class A kept; SH rematerializes with --sh-index)";

/// Detect directory SH body. File (Shared) leftovers refuse.
pub fn detect_sh_body_layout(dir: &Path) -> Result<ShBodyLayout, StoreError> {
    let body = sh_body_path(dir);
    let ovf = sh_ovf_body_path(dir);
    match (body.is_file(), body.is_dir()) {
        (true, false) => Err(StoreError::Corrupt(INDEX_REFUSE_SHARED_SH_BODY)),
        (false, true) if ovf.is_file() => Ok(ShBodyLayout::Sharded),
        (false, true) => Err(StoreError::Layout(sh_body_layout_wipe_msg())),
        (false, false) => Err(StoreError::Layout(sh_body_layout_wipe_msg())),
        (true, true) => Err(StoreError::Layout(sh_body_layout_wipe_msg())),
    }
}

#[doc(hidden)]
pub fn init_empty_body(body: &TableFile) -> Result<AllocState, StoreError> {
    let payload0 = payload_start(FILE_HEADER_LEN);
    let state = AllocState {
        live_count: 0,
        bump: payload0,
        free_head: [0; SH_MAX_CLASS as usize + 1],
    };
    // The alloc page is synced before the length names it, then the length
    // is synced. A crash between the two leaves a bare header, not a length
    // over a page with no SHAL; open reads a bare header as this empty body.
    let mut batch = body.batch();
    batch.append(FILE_HEADER_LEN as u64, &alloc_header_bytes(&state))?;
    batch.reserve(payload0)?;
    batch.sync()?.publish_len()?;
    body.flush()?;
    Ok(state)
}

/// [`read_alloc_header`] at open. A bare header is a body that
/// [`init_empty_body`] did not finish: no flush published a record in it,
/// so it is set up empty again. Under `scripthash.dirty` it may be an index
/// write a crash cut instead, so it stays `Corrupt` and the store open
/// rebuilds the index.
fn open_alloc_header(dir: &Path, body: &TableFile) -> Result<(AllocState, u16), StoreError> {
    if body.logical_len() != FILE_HEADER_LEN as u64 {
        return read_alloc_header(body);
    }
    if sh_dirty_marked(dir) {
        return read_alloc_header(body);
    }
    rbitcoin_log::warn!(
        "store: {} has a bare header (a cut during create); setting it up empty",
        body.path().display()
    );
    Ok((init_empty_body(body)?, SH_ALLOC_VERSION))
}

#[doc(hidden)]
pub fn ingest_path(dir: &Path) -> PathBuf {
    dir.join("scripthash.ovf").join("ingest")
}

#[doc(hidden)]
pub fn ingest_oa_slots(scale: HeadScale) -> u64 {
    scale.ingest_oa_slots()
}

#[doc(hidden)]
pub fn sealed_ovf_path(dir: &Path, id: u32) -> PathBuf {
    dir.join("scripthash.ovf").join(format!("{id:06}"))
}

/// `Ok(true)` is `SHSR`. A short file is not. Any other read error fails the caller.
fn read_shsr_magic(path: &Path) -> Result<bool, StoreError> {
    let mut f = std::fs::File::open(path).map_err(|e| StoreError::io(path, e))?;
    let mut magic = [0u8; 4];
    use std::io::Read;
    match f.read_exact(&mut magic) {
        Ok(()) => Ok(magic == *crate::scripthash_sorted_head::DATA_MAGIC),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(StoreError::io(path, e)),
    }
}

fn six_digit_name(name: &str) -> Option<u32> {
    if name.len() == 6 && name.chars().all(|c| c.is_ascii_digit()) {
        name.parse().ok()
    } else {
        None
    }
}

/// One past the highest id that names an L0 file or an L1 `.mphf`. An L0
/// seal at the L1's id would overwrite its `.fuse8`.
fn next_sealed_ovf_id(dir: &Path) -> Result<u32, StoreError> {
    let ovf = dir.join("scripthash.ovf");
    let rd = match std::fs::read_dir(&ovf) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(StoreError::io(&ovf, e)),
    };
    let mut max_id: Option<u32> = None;
    for ent in rd {
        let ent = ent.map_err(|e| StoreError::io(&ovf, e))?;
        let name = ent.file_name();
        let name = name.to_string_lossy();
        let Some(id) = six_digit_name(name.strip_suffix(".mphf").unwrap_or(&name)) else {
            continue;
        };
        max_id = Some(max_id.map_or(id, |cur| cur.max(id)));
    }
    Ok(max_id.map_or(0, |id| id.saturating_add(1)))
}

pub fn sorted_main_shard_path(dir: &Path, shard: usize, n_shards: usize) -> PathBuf {
    let p = dir.join("scripthash.head");
    if n_shards <= 1 && p.is_file() {
        p
    } else {
        p.join(format!("{shard:02x}"))
    }
}

/// Pack commit sidecar. Pass-1 BDZ writes `.mphf`+`.val` and is not this file.
pub fn shard_pack_mark_path(base: &Path) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(".packed");
    PathBuf::from(s)
}

/// Open trusts the shard's chains from here on.
/// [`ScriptHashTable::note_shard_packed`] asks for the body sync. The legacy
/// migration has none to show: those shards were complete before this process.
fn write_shard_pack_mark(base: &Path) -> Result<(), StoreError> {
    crate::file::write_synced_tmp_rename(&shard_pack_mark_path(base), &[1u8])
}

#[doc(hidden)]
pub fn unlink_shard_pack_mark(base: &Path) {
    let p = shard_pack_mark_path(base);
    let _ = std::fs::remove_file(&p);
    let mut tmp_s = p.as_os_str().to_os_string();
    tmp_s.push(".tmp");
    let _ = std::fs::remove_file(PathBuf::from(tmp_s));
}

/// `scripthash.unsorted` still has a pass-1 or pass-2 phase. Matches
/// `UNSORTED_SHARD_DIR` in the materialize module (that module depends on this one).
#[doc(hidden)]
pub fn sh_unsorted_extract_in_progress(dir: &Path) -> bool {
    let u = dir.join("scripthash.unsorted");
    if !u.is_dir() {
        return false;
    }
    if u.join("DONE.keys").is_file() || u.join("DONE.post").is_file() {
        return true;
    }
    u.join("keys").exists() || u.join("post").exists()
}

/// Complete pre-marker heads (unsorted gone, every shard has MPHF+val) get
/// `.packed`. An extract still on disk does not, even when `include_hwm` is at the tip.
#[doc(hidden)]
pub fn migrate_legacy_pack_marks(
    dir: &Path,
    n_shards: usize,
    create_count: u64,
) -> Result<(), StoreError> {
    if sh_unsorted_extract_in_progress(dir) {
        return Ok(());
    }
    let n = n_shards.max(1);
    let bases: Vec<PathBuf> = (0..n).map(|i| sorted_main_shard_path(dir, i, n)).collect();
    if !bases.iter().all(|b| MphfHead::exists(b)) {
        return Ok(());
    }
    let mut wrote = false;
    for b in &bases {
        if shard_pack_mark_path(b).is_file() {
            continue;
        }
        write_shard_pack_mark(b)?;
        wrote = true;
    }
    if wrote && load_include_hwm(dir) == 0 && create_count > 0 {
        store_include_hwm(dir, create_count)?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn open_sorted_main_shards(
    dir: &Path,
    n_shards: usize,
) -> Result<Vec<Option<MphfHead>>, StoreError> {
    let n = n_shards.max(1);
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let p = sorted_main_shard_path(dir, i, n);
        // Pass-1 BDZ exists without `.packed`. Leave the slot unsealed so pass 2
        // can `MphfHead::open` by path.
        if MphfHead::exists(&p) && shard_pack_mark_path(&p).is_file() {
            out.push(Some(MphfHead::open(&p)?));
        } else {
            out.push(None);
        }
    }
    Ok(out)
}

#[doc(hidden)]
pub fn wrap_sorted_slots(v: Vec<Option<MphfHead>>) -> Box<[RwLock<Option<MphfHead>>]> {
    v.into_iter().map(RwLock::new).collect()
}

#[doc(hidden)]
pub fn open_ovf_l1(dir: &Path) -> Result<Option<OvfL1>, StoreError> {
    let ovf = dir.join("scripthash.ovf");
    if !ovf.is_dir() {
        return Ok(None);
    }
    let mut ids: Vec<u32> = std::fs::read_dir(&ovf)
        .map_err(|e| StoreError::io(&ovf, e))?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            name.strip_suffix(".mphf")?
                .parse::<u32>()
                .ok()
                .filter(|_| name.len() == 6 + ".mphf".len())
        })
        .collect();
    ids.sort_unstable();
    let Some(&id) = ids.last() else {
        return Ok(None);
    };
    let base = sealed_ovf_path(dir, id);
    if !MphfHead::exists(&base) {
        return Ok(None);
    }
    let head = MphfHead::open(&base)?;
    let fuse = SealedFuse8::read_from(&{
        let mut p = base.as_os_str().to_os_string();
        p.push(".fuse8");
        PathBuf::from(p)
    })?;
    Ok(Some(OvfL1 { head, fuse }))
}

#[doc(hidden)]
pub fn open_sealed_sorted_ovf(dir: &Path) -> Result<Vec<SortedHead>, StoreError> {
    let ovf = dir.join("scripthash.ovf");
    if !ovf.is_dir() {
        return Ok(Vec::new());
    }
    let mut ids: Vec<u32> = std::fs::read_dir(&ovf)
        .map_err(|e| StoreError::io(&ovf, e))?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().map(|t| t.is_file()).unwrap_or(false))
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.len() == 6 && name.chars().all(|c| c.is_ascii_digit()) {
                name.parse::<u32>().ok()
            } else {
                None
            }
        })
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let mut out = Vec::new();
    for id in ids {
        let p = sealed_ovf_path(dir, id);
        if read_shsr_magic(&p)? {
            out.push(SortedHead::open(p)?);
        }
    }
    Ok(out)
}

#[doc(hidden)]
/// Open an ingest left by an earlier insert. A missing file, and a large file
/// whose sidecar is 0 and whose slots are empty, are both `None`.
pub fn open_ingest(dir: &Path) -> Result<Option<ScriptHashHead>, StoreError> {
    let p = ingest_path(dir);
    if let Some(parent) = p.parent() {
        std::fs::create_dir_all(parent).map_err(|e| StoreError::io(parent, e))?;
    }
    ScriptHashHead::open(p)
}

#[doc(hidden)]
pub fn sorted_main_present(dir: &Path, n_shards: usize) -> bool {
    let n = n_shards.max(1);
    (0..n).any(|i| MphfHead::exists(&sorted_main_shard_path(dir, i, n)))
}

#[doc(hidden)]
pub fn discard_incomplete_scripthash_head(dir: &Path, n_shards: usize) -> Result<(), StoreError> {
    if sorted_main_present(dir, n_shards) {
        return Ok(());
    }
    page_guard::clear_sh_marks(dir)?;
    remove_store_path(&dir.join("scripthash.head"))
}

#[doc(hidden)]
pub fn discard_leftover_oa_overflow(dir: &Path) -> Result<(), StoreError> {
    let ovf = dir.join("scripthash.ovf");
    let Ok(rd) = std::fs::read_dir(&ovf) else {
        return Ok(());
    };
    for ent in rd {
        let ent = ent.map_err(|e| StoreError::io(&ovf, e))?;
        let name = ent.file_name();
        let name = name.to_string_lossy();
        let path = ent.path();
        if six_digit_name(&name).is_some() && path.is_file() && !read_shsr_magic(&path)? {
            std::fs::remove_file(&path).map_err(|e| StoreError::io(&path, e))?;
        }
    }
    Ok(())
}

fn remove_store_path(path: &Path) -> Result<(), StoreError> {
    if path.is_dir() {
        std::fs::remove_dir_all(path).map_err(|e| StoreError::io(path, e))?;
    } else if path.exists() {
        std::fs::remove_file(path).map_err(|e| StoreError::io(path, e))?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn unlink_leftover_oa_stub(dir: &Path) {
    let stub = dir.join("scripthash.head.oa_stub");
    if stub.is_dir() {
        let _ = std::fs::remove_dir_all(&stub);
    } else if stub.is_file() {
        let _ = std::fs::remove_file(&stub);
    }
}

#[doc(hidden)]
pub fn sharded_body_n_shards(dir: &Path) -> Result<usize, StoreError> {
    let body = sh_body_path(dir);
    let mut names: Vec<String> = std::fs::read_dir(&body)
        .map_err(|e| StoreError::io(&body, e))?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().map(|t| t.is_file()).unwrap_or(false))
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.len() == 2 && n.chars().all(|c| c.is_ascii_hexdigit()))
        .collect();
    names.sort();
    if names.is_empty() {
        return Err(StoreError::Layout(sh_body_layout_wipe_msg()));
    }
    for (i, n) in names.iter().enumerate() {
        if *n != format!("{i:02x}") {
            return Err(StoreError::Layout(sh_body_layout_wipe_msg()));
        }
    }
    Ok(names.len())
}

#[doc(hidden)]
pub fn paged_first_from_last(body: &TableFile, last_page: u64) -> Result<u64, StoreError> {
    if last_page == 0 {
        return Ok(0);
    }
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(last_page, &mut page)?;
    let page = sh_page_as_array(&page)?;
    if sh_page_extent(page)?.is_none() {
        return Err(StoreError::Corrupt("scripthash extent last page not ver=2"));
    }
    sh_page_first_off(page)
}

/// A scripthash extent. Page 0 is the oldest page. `n_pages` is the
/// contiguous run at `base`. A linked tail after that run is `tail_pages`.
#[derive(Clone, Debug)]
pub struct ShExtentSpan {
    pub base: u64,
    pub n_pages: u32,
    pub(crate) tail_pages: Vec<u64>,
    pub(crate) last_fks: Vec<Fk>,
    pub(crate) rows: Option<u32>,
}

impl ShExtentSpan {
    /// Rows of the whole list, from the last page's `ver=3` header. `None` on
    /// a create-only list.
    pub fn rows(&self) -> Option<u32> {
        self.rows
    }

    /// Newest fk on the last page. [`ScriptHashTable::open_extent_span`]
    /// already read that page.
    pub fn newest_fk(&self) -> Option<Fk> {
        self.last_fks.last().copied()
    }

    /// Contiguous pages plus the linked tail.
    pub fn page_count(&self) -> u32 {
        self.n_pages
            .saturating_add(u32::try_from(self.tail_pages.len()).unwrap_or(u32::MAX))
    }

    /// Number of linked tail pages past the contiguous extent run.
    pub fn tail_page_count(&self) -> u32 {
        u32::try_from(self.tail_pages.len()).unwrap_or(u32::MAX)
    }

    /// File offset of page `index`. `None` when `index` is past the span.
    pub fn page_off(&self, index: u32) -> Option<u64> {
        if index < self.n_pages {
            return Some(
                self.base
                    .saturating_add(u64::from(index).saturating_mul(SH_PAGE_SIZE as u64)),
            );
        }
        let tail = index.checked_sub(self.n_pages)?;
        self.tail_pages.get(usize::try_from(tail).ok()?).copied()
    }
}

/// Cap on a contiguous megakey span pread (64 MiB ≈ 16k pages).
#[doc(hidden)]
pub const SH_PAGE_SPAN_MAX: u64 = 64 * 1024 * 1024;

thread_local! {
    static SH_BODY_PAGE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Zero the scripthash body page-read counter on this thread.
#[doc(hidden)]
pub fn reset_sh_body_page_reads() {
    SH_BODY_PAGE_READS.with(|n| n.set(0));
}

/// Body pages [`read_sh_page_bytes`] has read on this thread since the reset.
#[doc(hidden)]
pub fn sh_body_page_reads() -> usize {
    SH_BODY_PAGE_READS.with(|n| n.get())
}

fn note_sh_body_page_read(nbytes: usize) {
    let pages = nbytes.div_ceil(SH_PAGE_SIZE);
    if pages == 0 {
        return;
    }
    SH_BODY_PAGE_READS.with(|n| n.set(n.get().saturating_add(pages)));
}

#[doc(hidden)]
pub fn read_sh_page_bytes(body: &TableFile, off: u64, buf: &mut [u8]) -> Result<(), StoreError> {
    if buf.is_empty() {
        return Ok(());
    }
    note_sh_body_page_read(buf.len());
    match crate::io_backend::read_io_backend() {
        ReadIoBackend::Pread => body.pread_at(off, buf),
        ReadIoBackend::Uring => {
            let end = off.saturating_add(buf.len() as u64);
            if end > body.logical_len() {
                return Err(StoreError::Corrupt("pread past logical end"));
            }
            use crate::bulk_io::{self, ReadOp};
            let fd = body.read_fd();
            let mut ops = [ReadOp {
                fd,
                offset: off,
                buf,
                result: i32::MIN,
            }];
            bulk_io::pread_batch(&mut ops);
            let got = crate::uring_session::cqe_len(ops[0].result, body.path())?;
            if got != ops[0].buf.len() {
                return Err(StoreError::Corrupt("scripthash page read short"));
            }
            Ok(())
        }
    }
}

#[doc(hidden)]
pub fn extend_page_entries(
    out: &[Fk],
    prev_last: &mut Option<u64>,
    start: usize,
) -> Result<(), StoreError> {
    if start < out.len() {
        if let Some(pl) = *prev_last {
            if out[start].0 <= pl {
                return Err(StoreError::Corrupt(
                    "invariant: scripthash page chain create_fks not strictly increasing",
                ));
            }
        }
        *prev_last = Some(out[out.len() - 1].0);
    }
    Ok(())
}

#[doc(hidden)]
pub fn collect_page_chain_span(
    body: &TableFile,
    first_page: u64,
    n_pages: usize,
) -> Result<Option<(Vec<Fk>, u64)>, StoreError> {
    let mut buf = vec![0u8; n_pages.saturating_mul(SH_PAGE_SIZE)];
    read_sh_page_bytes(body, first_page, &mut buf)?;
    let mut out = Vec::new();
    let mut prev_last = None;
    let mut last_next = 0u64;
    for i in 0..n_pages {
        let start = i.saturating_mul(SH_PAGE_SIZE);
        let page = &buf[start..start.saturating_add(SH_PAGE_SIZE)];
        let at = out.len();
        let next = sh_page_decode_slice_into(page, &mut out)?;
        if i + 1 == n_pages {
            last_next = next;
        } else {
            let expect = first_page.saturating_add(((i + 1) * SH_PAGE_SIZE) as u64);
            if next != expect {
                return Ok(None);
            }
        }
        extend_page_entries(&out, &mut prev_last, at)?;
    }
    Ok(Some((out, last_next)))
}

/// Same stop as `hashhead` multi-list walks. A two-page cycle never returns otherwise.
#[doc(hidden)]
pub const SH_PAGE_CHAIN_MAX: u32 = 1_000_000;

/// Follow `next` and visit each page. `page_cap` stops a cycle.
#[doc(hidden)]
pub fn follow_page_chain(
    body: &TableFile,
    off: u64,
    page_cap: u32,
    mut visit: impl FnMut(&TableFile, u64) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    walk_page_chain(body, off, page_cap, |off, _| visit(body, off))
}

/// [`follow_page_chain`] handing each visit the page it read.
fn walk_page_chain(
    body: &TableFile,
    mut off: u64,
    page_cap: u32,
    mut visit: impl FnMut(u64, &[u8; SH_PAGE_SIZE]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut seen = HashSet::new();
    let mut guard = 0u32;
    while off != 0 {
        if !seen.insert(off) {
            return Err(StoreError::Corrupt("scripthash page chain cycle"));
        }
        guard = guard.saturating_add(1);
        if guard > page_cap {
            return Err(StoreError::Corrupt("scripthash page chain cycle"));
        }
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(off, &mut page)?;
        let next = sh_page_next(&page)?;
        visit(off, &page)?;
        off = next;
    }
    Ok(())
}

#[doc(hidden)]
pub fn collect_linked_pages(
    body: &TableFile,
    first_page: u64,
    out: &mut Vec<Fk>,
    prev_last: &mut Option<u64>,
    page_cap: u32,
) -> Result<(), StoreError> {
    if first_page == 0 {
        return Ok(());
    }
    let mut cur = [0u8; SH_PAGE_SIZE];
    let mut nxt = [0u8; SH_PAGE_SIZE];
    read_sh_page_bytes(body, first_page, &mut cur)?;
    let mut guard = 0u32;
    loop {
        guard = guard.saturating_add(1);
        if guard > page_cap {
            return Err(StoreError::Corrupt("scripthash page chain cycle"));
        }
        let at = out.len();
        let next = sh_page_decode_slice_into(&cur, out)?;
        extend_page_entries(out, prev_last, at)?;
        if next == 0 {
            break;
        }
        read_sh_page_bytes(body, next, &mut nxt)?;
        cur = nxt;
    }
    Ok(())
}

#[doc(hidden)]
pub fn collect_page_chain_linked(body: &TableFile, first_page: u64) -> Result<Vec<Fk>, StoreError> {
    let mut out = Vec::new();
    let mut prev_last = None;
    collect_linked_pages(
        body,
        first_page,
        &mut out,
        &mut prev_last,
        SH_PAGE_CHAIN_MAX,
    )?;
    Ok(out)
}

/// Collect a list by its `next` links from `first`, reading each page once.
/// The links must end at `last_page`; otherwise the list is Corrupt, whatever
/// its pages decode to, and no entries are returned.
fn collect_links_ending_at(
    body: &TableFile,
    first: u64,
    last_page: u64,
) -> Result<Vec<Fk>, StoreError> {
    let mut out = Vec::new();
    let mut prev_last = None;
    let mut entries_err = None;
    let mut end = 0u64;
    walk_page_chain(body, first, SH_PAGE_CHAIN_MAX, |off, page| {
        end = off;
        if entries_err.is_none() {
            let at = out.len();
            entries_err = sh_page_entries_into(page, &mut out)
                .and_then(|()| extend_page_entries(&out, &mut prev_last, at))
                .err();
        }
        Ok(())
    })?;
    if end != last_page {
        return Err(StoreError::Corrupt(
            "scripthash extent prefix next links broken",
        ));
    }
    entries_err.map_or(Ok(out), Err)
}

#[doc(hidden)]
pub fn collect_extent_then_tail(body: &TableFile, last_page: u64) -> Result<Vec<Fk>, StoreError> {
    if last_page == 0 {
        return Err(StoreError::Corrupt("scripthash extent: null last_page"));
    }
    let mut last_buf = [0u8; SH_PAGE_SIZE];
    read_sh_page_bytes(body, last_page, &mut last_buf)?;
    let last_arr = sh_page_as_array(&last_buf)?;
    let Some((base, n)) = sh_page_extent(last_arr)? else {
        return Err(StoreError::Corrupt("scripthash extent last page not ver=2"));
    };
    let n = n as usize;
    let bytes = (n as u64).saturating_mul(SH_PAGE_SIZE as u64);
    if n == 0 || bytes > SH_PAGE_SPAN_MAX || base.saturating_add(bytes) > body.logical_len() {
        // `extent_n` is a bulk-pread hint. IBD megakeys can exceed 64 MiB;
        // DisconnectTip unlink still walks `next` from first_off.
        let first = sh_page_first_off(last_arr)?;
        if first == 0 {
            return Err(StoreError::Corrupt("scripthash extent span overflow"));
        }
        return collect_page_chain_linked(body, first);
    }
    let last_in_ext = base.saturating_add(((n - 1) as u64).saturating_mul(SH_PAGE_SIZE as u64));
    let Some((mut out, tail_off)) = collect_page_chain_span(body, base, n)? else {
        // The extent's pages do not link in a row: a list whose extent_n was
        // grown by a page linked after a tail. Its `next` links from the
        // first page are whole and in order, and they end at `last_page`.
        return collect_links_ending_at(body, base, last_page);
    };
    if last_page == last_in_ext {
        return Ok(out);
    }
    if tail_off == 0 {
        return Err(StoreError::Corrupt(
            "scripthash extent last_page beyond extent with no tail",
        ));
    }
    let mut prev_last = out.last().map(|fk| fk.0);
    collect_linked_pages(body, tail_off, &mut out, &mut prev_last, SH_PAGE_CHAIN_MAX)?;
    Ok(out)
}

/// The end of an extent key's list, from a page that starts at or below `min`
/// (or from the first page). `None` when the pages do not link in a row, which
/// only [`collect_extent_then_tail`] can read.
fn collect_extent_from(
    body: &TableFile,
    last_page: u64,
    min: u64,
) -> Result<Option<Vec<Fk>>, StoreError> {
    let page_fks = |off: u64| -> Result<([u8; SH_PAGE_SIZE], Vec<Fk>), StoreError> {
        let mut page = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(body, off, &mut page)?;
        let mut fks = Vec::new();
        sh_page_entries_into(&page, &mut fks)?;
        Ok((page, fks))
    };
    let starts_by_min = |fks: &[Fk]| fks.first().is_some_and(|fk| fk.0 <= min);
    let (last, fks) = page_fks(last_page)?;
    if starts_by_min(&fks) {
        return Ok(Some(fks));
    }
    let Some((base, n)) = sh_page_extent(&last)? else {
        return Ok(None);
    };
    let page_at = |i: u32| base.saturating_add(u64::from(i).saturating_mul(SH_PAGE_SIZE as u64));
    if page_at(n) > body.logical_len() {
        return Ok(None);
    }
    // Step back twice as far each time: a replay is near the end. Without a
    // linked tail the last page was just read.
    let mut back = if last_page == page_at(n - 1) { 2 } else { 1 };
    let start = loop {
        let i = n.saturating_sub(back);
        if i == 0 || starts_by_min(&page_fks(page_at(i))?.1) {
            break i;
        }
        back = back.saturating_mul(2);
    };
    let pages = (n - start) as usize;
    if pages.saturating_mul(SH_PAGE_SIZE) as u64 > SH_PAGE_SPAN_MAX {
        return Ok(None);
    }
    // The span read checks that each page links to the next one.
    let Some((mut out, tail)) = collect_page_chain_span(body, page_at(start), pages)? else {
        return Ok(None);
    };
    if last_page != page_at(n - 1) {
        if tail == 0 {
            return Ok(None);
        }
        let mut prev_last = out.last().map(|fk| fk.0);
        collect_linked_pages(body, tail, &mut out, &mut prev_last, SH_PAGE_CHAIN_MAX)?;
    }
    Ok(Some(out))
}

/// Where a scripthash key lives for head upsert routing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum KeyHome {
    /// Present on sealed sorted main.
    Main,
    /// Present on a sealed sorted global ovf file.
    SealedOvf,
    /// Present on the global ingest OA.
    Ingest,
    /// Not yet in either head.
    Absent,
}

/// A key [`ScriptHashTable::locate_head`] actually found. Absent is not a home
/// on that path: a miss is `Ok(None)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum LocatedHome {
    Main,
    SealedOvf,
    Ingest,
}

impl From<LocatedHome> for KeyHome {
    fn from(home: LocatedHome) -> Self {
        match home {
            LocatedHome::Main => Self::Main,
            LocatedHome::SealedOvf => Self::SealedOvf,
            LocatedHome::Ingest => Self::Ingest,
        }
    }
}

/// `seal_ingest` moved every ingest row into a sealed file. Keys still
/// tagged `Ingest` in the batch snapshot would also land in the new table.
fn retarget_ingest_after_seal(heads: &mut HashMap<[u8; 32], (ShHeadValue, KeyHome)>) {
    for (_, home) in heads.values_mut() {
        if *home == KeyHome::Ingest {
            *home = KeyHome::SealedOvf;
        }
    }
}

impl ScriptHashTable {
    pub fn create(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::create_with_scale(dir, HeadScale::Mainnet)
    }

    pub fn create_tiny(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::create_with_scale(dir, HeadScale::Tiny)
    }

    pub fn create_with_scale(dir: &std::path::Path, scale: HeadScale) -> Result<Self, StoreError> {
        let n_shards = sh_main_shard_count(scale).max(1);
        let body_dir = sh_body_path(dir);
        std::fs::create_dir_all(&body_dir).map_err(|e| StoreError::io(&body_dir, e))?;
        let mut bodies = Vec::with_capacity(n_shards);
        let mut allocs = Vec::with_capacity(n_shards);
        for i in 0..n_shards {
            let f = TableFile::create(sh_shard_body_path(dir, i), TableKind::ScriptHash)?;
            sh_set_body_grow(&f);
            let st = init_empty_body(&f)?;
            bodies.push(f);
            allocs.push(Mutex::new(st));
        }
        let ovf_dir = dir.join("scripthash.ovf");
        std::fs::create_dir_all(&ovf_dir).map_err(|e| StoreError::io(&ovf_dir, e))?;
        let ovf = TableFile::create(sh_ovf_body_path(dir), TableKind::ScriptHash)?;
        sh_set_body_grow(&ovf);
        let ovf_st = init_empty_body(&ovf)?;
        Ok(Self {
            store_dir: dir.to_path_buf(),
            layout: ShBodyLayout::Sharded,
            bodies,
            ovf_body: Some(ovf),
            n_shards,
            scale,
            sorted_main: wrap_sorted_slots((0..n_shards).map(|_| None).collect()),
            ingest: Mutex::new(open_ingest(dir)?),
            sealed_ovf: Mutex::new(Vec::new()),
            ovf_l1: Mutex::new(None),
            l1_frozen_warned: AtomicBool::new(false),
            sorted_main_on: std::sync::atomic::AtomicBool::new(false),
            covered_drops: AtomicU64::new(0),
            pack_marked: std::iter::repeat_with(|| AtomicBool::new(false))
                .take(n_shards)
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            allocs,
            ovf_alloc: Some(Mutex::new(ovf_st)),
            pending_empty: Mutex::new(Vec::new()),
            retired_utxo: Mutex::new(Vec::new()),
            dirty: ShDirty::open(dir),
            utxo_side: Mutex::new(None),
        })
    }

    pub fn open(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::open_with_scale(dir, HeadScale::Mainnet)
    }

    pub fn open_tiny(dir: &std::path::Path) -> Result<Self, StoreError> {
        Self::open_with_scale(dir, HeadScale::Tiny)
    }

    pub fn open_with_scale(dir: &std::path::Path, scale: HeadScale) -> Result<Self, StoreError> {
        let expected = sh_main_shard_count(scale);
        discard_incomplete_scripthash_head(dir, expected)?;
        discard_leftover_oa_overflow(dir)?;
        let layout = detect_sh_body_layout(dir)?;
        unlink_leftover_oa_stub(dir);
        let n_shards = sharded_body_n_shards(dir)?;
        Self::from_layout_and_n_shards(dir, layout, n_shards, scale)
    }

    #[doc(hidden)]
    pub fn from_layout_and_n_shards(
        dir: &Path,
        layout: ShBodyLayout,
        n_shards: usize,
        scale: HeadScale,
    ) -> Result<Self, StoreError> {
        let n_shards = n_shards.max(1);
        let mut bodies = Vec::with_capacity(n_shards);
        let mut allocs = Vec::with_capacity(n_shards);
        let mut alloc_ver = SH_ALLOC_VERSION;
        for i in 0..n_shards {
            let f = TableFile::open(sh_shard_body_path(dir, i), TableKind::ScriptHash)?;
            sh_set_body_grow(&f);
            let (state, v) = open_alloc_header(dir, &f)?;
            if i == 0 {
                alloc_ver = v;
            }
            bodies.push(f);
            allocs.push(Mutex::new(state));
        }
        let ovf = TableFile::open(sh_ovf_body_path(dir), TableKind::ScriptHash)?;
        sh_set_body_grow(&ovf);
        let (ost, _) = open_alloc_header(dir, &ovf)?;
        let ovf_body = Some(ovf);
        let ovf_alloc = Some(Mutex::new(ost));
        wipe_legacy_fullsize_overflow(dir)?;
        let mut create_count = 0u64;
        for a in &allocs {
            create_count = create_count.saturating_add(a.lock().unwrap().live_count);
        }
        create_count =
            create_count.saturating_add(ovf_alloc.as_ref().unwrap().lock().unwrap().live_count);
        migrate_legacy_pack_marks(dir, n_shards, create_count)?;
        let sorted_main = open_sorted_main_shards(dir, n_shards)?;
        let sealed_ovf = open_sealed_sorted_ovf(dir)?;
        let ovf_l1 = open_ovf_l1(dir)?;
        let sorted_on = sorted_main.iter().any(|s| s.is_some());
        let pack_marked: Box<[AtomicBool]> = sorted_main
            .iter()
            .map(|s| AtomicBool::new(s.is_some()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let table = Self {
            store_dir: dir.to_path_buf(),
            layout,
            bodies,
            ovf_body,
            n_shards,
            scale,
            sorted_main: wrap_sorted_slots(sorted_main),
            ingest: Mutex::new(open_ingest(dir)?),
            sealed_ovf: Mutex::new(sealed_ovf),
            ovf_l1: Mutex::new(ovf_l1),
            l1_frozen_warned: AtomicBool::new(false),
            sorted_main_on: std::sync::atomic::AtomicBool::new(sorted_on),
            pack_marked,
            covered_drops: AtomicU64::new(0),
            allocs,
            ovf_alloc,
            pending_empty: Mutex::new(Vec::new()),
            retired_utxo: Mutex::new(Vec::new()),
            dirty: ShDirty::open(dir),
            utxo_side: Mutex::new(None),
        };
        // v1 = schema-13 slabs; v2 = schema-14 pages; v3 = schema-15 slabs.
        // Field layout is the same; only an empty older header upgrades silently.
        if alloc_ver != SH_ALLOC_VERSION {
            if table.has_index_occupancy() {
                return Err(StoreError::Corrupt(
                    "scripthash alloc is a pre-schema-15 body; wipe store/scripthash* (head, body, ovf, runs, include_hwm, cold_progress) and rematerialize",
                ));
            }
            table.reset_all_bodies()?;
        }
        table.recover_unlink_undos()?;
        Ok(table)
    }

    #[doc(hidden)]
    pub fn body(&self) -> &TableFile {
        &self.bodies[0]
    }

    #[doc(hidden)]
    pub fn ovf_file(&self) -> &TableFile {
        self.ovf_body.as_ref().unwrap_or(&self.bodies[0])
    }

    #[inline]
    #[doc(hidden)]
    pub fn shard_index(&self, full: &[u8; 32]) -> usize {
        prefix_shard_of(full, self.n_shards)
    }

    #[doc(hidden)]
    pub fn shard_body(&self, si: usize) -> &TableFile {
        &self.bodies[si]
    }

    #[doc(hidden)]
    pub fn shard_alloc(&self, si: usize) -> &Mutex<AllocState> {
        &self.allocs[si]
    }

    #[doc(hidden)]
    pub fn ovf_alloc_mutex(&self) -> &Mutex<AllocState> {
        self.ovf_alloc.as_ref().unwrap_or(&self.allocs[0])
    }

    #[doc(hidden)]
    pub fn body_for(&self, key: &[u8; 32], home: KeyHome) -> &TableFile {
        match home {
            KeyHome::Main => self.shard_body(self.shard_index(key)),
            KeyHome::Ingest | KeyHome::SealedOvf | KeyHome::Absent => self.ovf_file(),
        }
    }

    #[doc(hidden)]
    pub fn alloc_for(&self, key: &[u8; 32], home: KeyHome) -> &Mutex<AllocState> {
        match home {
            KeyHome::Main => self.shard_alloc(self.shard_index(key)),
            KeyHome::Ingest | KeyHome::SealedOvf | KeyHome::Absent => self.ovf_alloc_mutex(),
        }
    }

    #[doc(hidden)]
    pub fn reset_all_bodies(&self) -> Result<(), StoreError> {
        self.retired_utxo.lock().unwrap().clear();
        let payload0 = payload_start(FILE_HEADER_LEN);
        let empty = AllocState {
            live_count: 0,
            bump: payload0,
            free_head: [0; SH_MAX_CLASS as usize + 1],
        };
        page_guard::clear_sh_marks(&self.store_dir)?;
        self.drop_utxo_side()?;
        // The unlink undo record shares the prefix block with the header. An
        // armed one names pages of the old body, so it goes with them.
        for (i, body) in self.bodies.iter().enumerate() {
            *self.allocs[i].lock().unwrap() = empty;
            unlink::persist_undo(body, &empty, None)?;
            // Nothing durable names the body here. A wipe holds the dirty mark
            // until [`Self::clear_dirty_after_wipe`], and a cold build has
            // dropped the heads and the `.packed` marks.
            body.publish_len_unsynced(payload0)?;
        }
        if let (Some(ovf), Some(oa)) = (&self.ovf_body, &self.ovf_alloc) {
            *oa.lock().unwrap() = empty;
            unlink::persist_undo(ovf, &empty, None)?;
            ovf.publish_len_unsynced(payload0)?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn persist_all_allocs(&self) -> Result<(), StoreError> {
        for (i, body) in self.bodies.iter().enumerate() {
            let g = self.allocs[i].lock().unwrap();
            write_alloc_header_no_links(body, &g)?;
        }
        if let (Some(ovf), Some(oa)) = (&self.ovf_body, &self.ovf_alloc) {
            let g = oa.lock().unwrap();
            write_alloc_header_no_links(ovf, &g)?;
        }
        let side = self.utxo_side.lock().unwrap();
        if let Some(side) = side.as_ref() {
            write_alloc_header_no_links(&side.file, &side.alloc)?;
        }
        Ok(())
    }

    /// Sync the batch of each body `keys` live in, in key order. `batches` is
    /// keyed by body address, as in [`IngestBatch`], and holds exactly those
    /// bodies: a batch left over would drop its slabs unsynced.
    fn sync_bodies_for<'f>(
        &self,
        keys: &[([u8; 32], ShHeadValue, KeyHome)],
        mut batches: BTreeMap<usize, WriteBatch<'f>>,
    ) -> Result<Vec<BatchSynced<'f>>, StoreError> {
        let mut seen = BTreeSet::new();
        let mut ordered = Vec::with_capacity(batches.len());
        for (key, _, kh) in keys {
            let at = std::ptr::from_ref(self.body_for(key, *kh)) as usize;
            if seen.insert(at) {
                ordered.push(batches.remove(&at).ok_or(StoreError::Corrupt(
                    "invariant: scripthash body has no batch",
                ))?);
            }
        }
        if !batches.is_empty() {
            return Err(StoreError::Corrupt(
                "invariant: scripthash batch has no key",
            ));
        }
        ordered.into_iter().map(WriteBatch::sync).collect()
    }

    /// Write and sync the allocator header of each body `keys` live in.
    /// `slabs` is [`Self::sync_bodies_for`] over the same `keys`.
    fn sync_alloc_headers_for<'f>(
        &self,
        slabs: &[BatchSynced<'f>],
        keys: &[([u8; 32], ShHeadValue, KeyHome)],
    ) -> Result<Vec<BatchSynced<'f>>, StoreError> {
        let mut seen = BTreeSet::new();
        let mut headers = Vec::new();
        for (key, _, kh) in keys {
            let body = self.body_for(key, *kh);
            if seen.insert(body.path().to_path_buf()) {
                let slabs = body_proof(slabs, body)?;
                let alloc_mu = self.alloc_for(key, *kh);
                let alloc = alloc_mu.lock().unwrap();
                headers.push(stage_alloc_header(slabs, &alloc)?);
            }
        }
        headers.into_iter().map(WriteBatch::sync).collect()
    }

    #[doc(hidden)]
    pub fn flush_all_bodies(&self) -> Result<(), StoreError> {
        for b in &self.bodies {
            b.flush()?;
        }
        if let Some(ovf) = &self.ovf_body {
            ovf.flush()?;
        }
        if let Some(side) = self.utxo_side.lock().unwrap().as_ref() {
            side.file.flush()?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn flush_all_bodies_async(&self) -> Result<(), StoreError> {
        for b in &self.bodies {
            b.flush_async()?;
        }
        if let Some(ovf) = &self.ovf_body {
            ovf.flush_async()?;
        }
        if let Some(side) = self.utxo_side.lock().unwrap().as_ref() {
            side.file.flush_async()?;
        }
        Ok(())
    }
}

/// Drop leftover `scripthash.runs` names except `SEAL` / `SEAL.tmp`.
///
/// Production no longer writes runs. A missing directory is fine. A sealed
/// SH head is not inspected.
pub fn unlink_scripthash_run_leftovers(store_dir: &Path) -> Result<(), StoreError> {
    let runs = store_dir.join("scripthash.runs");
    if !runs.exists() {
        return Ok(());
    }
    let rd = std::fs::read_dir(&runs).map_err(|e| StoreError::io(&runs, e))?;
    for e in rd {
        let e = e.map_err(|err| StoreError::io(&runs, err))?;
        let name = e.file_name();
        let name = name.to_string_lossy();
        if name == "SEAL" || name == "SEAL.tmp" {
            continue;
        }
        let p = e.path();
        if p.is_dir() {
            std::fs::remove_dir_all(&p).map_err(|err| StoreError::io(&p, err))?;
        } else {
            std::fs::remove_file(&p).map_err(|err| StoreError::io(&p, err))?;
        }
    }
    Ok(())
}

impl ScriptHashTable {
    pub fn entry_count(&self) -> u64 {
        let mut n = 0u64;
        for a in &self.allocs {
            n = n.saturating_add(a.lock().unwrap().live_count);
        }
        if let Some(oa) = &self.ovf_alloc {
            n = n.saturating_add(oa.lock().unwrap().live_count);
        }
        n
    }

    pub fn body_layout(&self) -> ShBodyLayout {
        self.layout
    }

    /// True when sorted main, ingest, and sealed ovf report no occupied keys.
    pub fn head_is_empty(&self) -> bool {
        if self.sorted_main.iter().any(|s| {
            s.read()
                .unwrap()
                .as_ref()
                .map(|h| !h.is_empty())
                .unwrap_or(false)
        }) {
            return false;
        }
        if !self.sealed_ovf.lock().unwrap().is_empty() {
            return false;
        }
        if self.ovf_l1.lock().unwrap().is_some() {
            return false;
        }
        self.ingest
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|h| h.is_known_empty())
    }

    /// Wipe body alloc + all head slots for a full cold rematerialize.
    ///
    /// Used when runs/`*.run.mat` still hold the complete create set after a
    /// partial/crashed bulk load. Resets body alloc in place and unlinks
    /// `.packed` so the emptied head is not pack-complete. MPHF files stay
    /// until the next seal overwrites them. Exclusive: no concurrent SH readers/writers.
    ///
    /// Must run whenever claims are about to cold-load, not only when
    /// `entry_count > 0`: crash mid-finish can leave head shards occupied while
    /// the alloc header still says `live_count == 0`.
    pub fn reinit_empty_for_cold_materialize(&self) -> Result<(), StoreError> {
        self.reset_all_bodies()?;
        self.pending_empty.lock().unwrap().clear();
        self.retired_utxo.lock().unwrap().clear();
        self.wipe_overflow_heads()?;
        for slot in self.sorted_main.iter() {
            *slot.write().unwrap() = None;
        }
        self.sorted_main_on
            .store(false, std::sync::atomic::Ordering::Release);
        for b in self.pack_marked.iter() {
            b.store(false, Ordering::Release);
        }
        let n = self.n_shards;
        for i in 0..n {
            unlink_shard_pack_mark(&sorted_main_shard_path(&self.store_dir, i, n));
        }
        clear_sh_v3_upgrade(&self.store_dir)?;
        Ok(())
    }

    /// Drop the ingest OA, every sealed overflow head and the L1 head. Keys
    /// first seen after a pack live there, and they are looked up before main,
    /// so a rebuild that left them would shadow the packed chains. Exclusive:
    /// no concurrent SH readers/writers.
    fn wipe_overflow_heads(&self) -> Result<(), StoreError> {
        self.sealed_ovf.lock().unwrap().clear();
        *self.ovf_l1.lock().unwrap() = None;
        // Everything in `scripthash.ovf/` except the overflow body, which
        // `reset_all_bodies` already emptied: sealed heads, L1, ingest.
        let ovf_dir = self.store_dir.join("scripthash.ovf");
        if let Ok(rd) = std::fs::read_dir(&ovf_dir) {
            for ent in rd.flatten() {
                if ent.file_name() == "body" {
                    continue;
                }
                let p = ent.path();
                let r = if p.is_dir() {
                    std::fs::remove_dir_all(&p)
                } else {
                    std::fs::remove_file(&p)
                };
                r.map_err(|e| StoreError::io(&p, e))?;
            }
        }
        let mut ing = self.ingest.lock().unwrap();
        *ing = None;
        Ok(())
    }

    /// Main shards with no sealed `scripthash.head/NN` yet.
    pub fn unsealed_main_shards(&self) -> Vec<usize> {
        self.sorted_main
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.read().unwrap().is_none().then_some(i))
            .collect()
    }

    pub fn store_sharded_cold_progress(
        &self,
        keys_written: u64,
        live_count: u64,
    ) -> Result<(), StoreError> {
        let n = self.n_shards;
        let next = self
            .sorted_main
            .iter()
            .position(|s| s.read().unwrap().is_none())
            .unwrap_or(n) as u32;
        ColdProgress {
            next_shard: next,
            body_bump: 0,
            live_count,
            keys_written,
        }
        .store(&self.store_dir)
    }

    /// Store directory containing `scripthash.body` / head (parent of body path).
    pub fn store_dir(&self) -> &Path {
        &self.store_dir
    }

    /// Max create_fk known present in durable SH (see [`load_include_hwm`]).
    pub fn include_hwm(&self) -> u64 {
        load_include_hwm(self.store_dir())
    }

    /// Fallible [`Self::include_hwm`] (`Ok(0)` when missing or short; I/O errors propagate).
    pub fn try_include_hwm(&self) -> Result<u64, StoreError> {
        try_load_include_hwm(self.store_dir())
    }

    /// Advance inclusion HWM after successful cold/warm materialize.
    pub fn note_include_hwm(&self, max_create_fk: u64) -> Result<(), StoreError> {
        store_include_hwm(self.store_dir(), max_create_fk)
    }

    /// Lower inclusion HWM to `max_create_fk` after disconnecting above it.
    pub fn clamp_include_hwm(&self, max_create_fk: u64) -> Result<(), StoreError> {
        clamp_include_hwm(self.store_dir(), max_create_fk)
    }

    /// True when every main shard's pack mark is durable.
    ///
    /// Pass-1 BDZ, ingest creates, and overflow are not a pack-complete head.
    /// Schema refuse uses [`Self::has_index_occupancy`].
    pub fn has_durable_index(&self) -> bool {
        !self.pack_marked.is_empty() && self.pack_marked.iter().all(|b| b.load(Ordering::Acquire))
    }

    /// Live creates, a loaded head, ingest, or sealed overflow. Not pack-complete.
    pub fn has_index_occupancy(&self) -> bool {
        if self.entry_count() > 0 || !self.head_is_empty() {
            return true;
        }
        if self.sorted_main.iter().any(|s| {
            s.read()
                .unwrap()
                .as_ref()
                .map(|h| !h.is_empty())
                .unwrap_or(false)
        }) {
            return true;
        }
        if self
            .ingest
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|h| h.occupied() > 0)
        {
            return true;
        }
        if !self.sealed_ovf.lock().unwrap().is_empty() {
            return true;
        }
        if self.ovf_l1.lock().unwrap().is_some() {
            return true;
        }
        false
    }

    pub fn mphf_g_resident_bytes(&self) -> u64 {
        let mut n = 0u64;
        for slot in self.sorted_main.iter() {
            if let Some(h) = slot.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
                n = n.saturating_add(h.g_bytes_resident() as u64);
            }
        }
        if let Some(l1) = self
            .ovf_l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            n = n.saturating_add(l1.head.g_bytes_resident() as u64);
        }
        n
    }

    pub fn mphf_occ_resident_bytes(&self) -> u64 {
        let mut n = 0u64;
        for slot in self.sorted_main.iter() {
            if let Some(h) = slot.read().unwrap_or_else(|e| e.into_inner()).as_ref() {
                n = n.saturating_add(h.occ_bytes_resident() as u64);
            }
        }
        if let Some(l1) = self
            .ovf_l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            n = n.saturating_add(l1.head.occ_bytes_resident() as u64);
        }
        n
    }

    /// Durable head value for a key.
    pub fn head_value(&self, scripthash: &[u8; 32]) -> Result<Option<ShHeadValue>, StoreError> {
        Ok(self.locate_head(scripthash)?.map(|(v, _)| v))
    }

    /// Which head segment holds `scripthash` (if any).
    #[doc(hidden)]
    pub fn key_home(&self, scripthash: &[u8; 32]) -> Result<KeyHome, StoreError> {
        Ok(self
            .locate_head(scripthash)?
            .map(|(_, h)| KeyHome::from(h))
            .unwrap_or(KeyHome::Absent))
    }

    /// Tip-mode probe: overflow first (ingest OA, then sealed ovf fuse), then main.
    ///
    /// Post-seal new keys live only on ingest / sealed ovf. Checking those
    /// (fuse-gated ovf, small OA) avoids a 4 KiB main-page pread on every miss.
    /// Historical keys pay a few RAM fuse checks then one main idx+page.
    /// One walk returns both value and home so seed + route share the pread.
    #[doc(hidden)]
    pub fn locate_head(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<(ShHeadValue, LocatedHome)>, StoreError> {
        if let Some(h) = self.ingest.lock().unwrap().as_ref() {
            if let Some(v) = h.get(scripthash)? {
                return Ok(Some((v, LocatedHome::Ingest)));
            }
        }
        let hk = head_key_from_full(scripthash);
        // An empty sealed row hides nothing below it: its key's chain moved to
        // main. With no other home it is still where the key's next word goes.
        let mut emptied = None;
        for h in self.sealed_ovf.lock().unwrap().iter().rev() {
            match h.get(&hk)? {
                Some(v) if v.is_empty() => emptied = Some((v, LocatedHome::SealedOvf)),
                Some(v) => return Ok(Some((v, LocatedHome::SealedOvf))),
                None => {}
            }
        }
        if let Some(l1) = self.ovf_l1.lock().unwrap().as_ref() {
            if l1.fuse.contains(l1.head.mix_key(&hk)) {
                if let Some(v) = l1.head.get(&hk)? {
                    return Ok(Some((v, LocatedHome::SealedOvf)));
                }
            }
        }
        if self.has_sorted_main() {
            let si = self.shard_index(scripthash);
            if let Some(slot) = self.sorted_main.get(si) {
                let g = slot.read().unwrap();
                if let Some(h) = g.as_ref() {
                    if let Some(v) = h.get(&hk)? {
                        return Ok(Some((v, LocatedHome::Main)));
                    }
                }
            }
        }
        Ok(emptied)
    }

    #[doc(hidden)]
    pub fn has_sorted_main(&self) -> bool {
        self.sorted_main_on
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn install_sorted_main(&self, shard: usize, sealed: MphfHead) {
        if let Some(slot) = self.sorted_main.get(shard) {
            *slot.write().unwrap() = Some(sealed);
            self.sorted_main_on
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// Test-only: set alloc `live_count = 0` without clearing head slots.
    ///
    /// Models crash mid-finish after deferred heads landed but before the
    /// alloc header was updated (entry_count==0, head non-empty). Process-local
    /// fault inject — no production caller; kept for reinit recovery regression.
    #[cfg(debug_assertions)]
    pub fn test_zero_live_count_keep_head(&self) -> Result<(), StoreError> {
        for (i, body) in self.bodies.iter().enumerate() {
            let mut alloc = self.allocs[i].lock().unwrap();
            alloc.live_count = 0;
            write_alloc_header_no_links(body, &alloc)?;
        }
        if let (Some(ovf), Some(oa)) = (&self.ovf_body, &self.ovf_alloc) {
            let mut alloc = oa.lock().unwrap();
            alloc.live_count = 0;
            write_alloc_header_no_links(ovf, &alloc)?;
        }
        Ok(())
    }

    /// True when `scripthash.utxo` is present on disk (written before the
    /// first `ver=3` history page).
    pub fn utxo_side_exists(&self) -> bool {
        self.store_dir.join(SH_UTXO_FILE).exists()
    }

    /// Delete the side file and clear its open handle.
    fn drop_utxo_side(&self) -> Result<(), StoreError> {
        *self.utxo_side.lock().unwrap() = None;
        remove_store_path(&self.store_dir.join(format!("{SH_UTXO_FILE}.tmp")))?;
        remove_store_path(&self.store_dir.join(SH_UTXO_FILE))?;
        fsync_parent_dir(&self.store_dir).map_err(|e| StoreError::io(&self.store_dir, e))
    }

    /// Create and durably sync `scripthash.utxo` before any `ver=3` page is
    /// written.
    pub(crate) fn ensure_utxo_side(&self) -> Result<(), StoreError> {
        let mut slot = self.utxo_side.lock().unwrap();
        if slot.is_some() {
            return Ok(());
        }
        let side = self.load_utxo_side(true)?;
        side.file.flush()?;
        fsync_parent_dir(&self.store_dir).map_err(|e| StoreError::io(&self.store_dir, e))?;
        crate::scripthash_dirty::fsync_sh_dirs(&self.store_dir)?;
        *slot = Some(side);
        Ok(())
    }

    /// Visit every occupied head that stores its key. The key is the 16-byte
    /// prefix in the first half of a 32-byte buffer, valid only for the call.
    /// Packed MPHF homes have no keys; use [`Self::for_each_packed_extent`].
    /// The callback must not re-enter the head.
    pub fn for_each_head(
        &self,
        mut f: impl FnMut(&[u8; 32], &ShHeadValue) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        {
            let g = self.sealed_ovf.lock().unwrap();
            for h in g.iter() {
                h.for_each_occupied(|key, val| {
                    let mut padded = [0u8; 32];
                    padded[..SH_HEAD_KEY_LEN].copy_from_slice(&key);
                    f(&padded, &val)
                })?;
            }
        }
        if let Some(h) = self.ingest.lock().unwrap().as_ref() {
            h.for_each_occupied(|key, val| f(&key, &val))?;
        }
        Ok(())
    }

    /// The packed tail page recorded earlier is still `ver=3`.
    ///
    /// A wipe lowers the logical length and drops the head. A later
    /// create-only page at the same offset is not this tail. A real read
    /// error is returned.
    pub fn packed_page_is_history(&self, ext: &PackedExtent) -> Result<bool, StoreError> {
        let Some(body) = self.body_by_ptr(ext.body) else {
            return Ok(false);
        };
        let end = ext.last_page.saturating_add(SH_PAGE_SIZE as u64);
        if end > body.logical_len() || !self.packed_head_names(ext)? {
            return Ok(false);
        }
        let mut buf = [0u8; SH_PAGE_SIZE];
        body.read_at(ext.last_page, &mut buf)?;
        Ok(sh_page_history_stats(sh_page_as_array(&buf)?).is_some())
    }

    /// A packed head on this body still names `ext.last_page`.
    fn packed_head_names(&self, ext: &PackedExtent) -> Result<bool, StoreError> {
        for (si, slot) in self.sorted_main.iter().enumerate() {
            if std::ptr::from_ref(&self.bodies[si]) as usize != ext.body {
                continue;
            }
            let g = slot.read().unwrap();
            let Some(h) = g.as_ref() else {
                continue;
            };
            let mut named = false;
            h.for_each_occupied(|_key, val| {
                if matches!(val, ShHeadValue::Extent { last_page } if last_page == ext.last_page) {
                    named = true;
                }
                Ok(())
            })?;
            if named {
                return Ok(true);
            }
        }
        if std::ptr::from_ref(self.ovf_file()) as usize != ext.body {
            return Ok(false);
        }
        let g = self.ovf_l1.lock().unwrap();
        let Some(l1) = g.as_ref() else {
            return Ok(false);
        };
        let mut named = false;
        l1.head.for_each_occupied(|_key, val| {
            if matches!(val, ShHeadValue::Extent { last_page } if last_page == ext.last_page) {
                named = true;
            }
            Ok(())
        })?;
        Ok(named)
    }

    fn body_by_ptr(&self, ptr: usize) -> Option<&TableFile> {
        for body in &self.bodies {
            if std::ptr::from_ref(body) as usize == ptr {
                return Some(body);
            }
        }
        let ovf = self.ovf_file();
        if std::ptr::from_ref(ovf) as usize == ptr {
            return Some(ovf);
        }
        None
    }

    /// Extent tails in packed homes (sorted main and overflow L1). Those
    /// files do not store keys. `body` is the file pointer of that tail.
    pub fn for_each_packed_extent(
        &self,
        mut f: impl FnMut(PackedExtent) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        for (si, slot) in self.sorted_main.iter().enumerate() {
            let g = slot.read().unwrap();
            let Some(h) = g.as_ref() else {
                continue;
            };
            let body = &self.bodies[si];
            h.for_each_occupied(|_key, val| note_packed_extent(body, val, &mut f))?;
        }
        {
            let g = self.ovf_l1.lock().unwrap();
            if let Some(l1) = g.as_ref() {
                let body = self.ovf_file();
                l1.head
                    .for_each_occupied(|_key, val| note_packed_extent(body, val, &mut f))?;
            }
        }
        Ok(())
    }

    /// All `ver=2` megakey candidates (`Extent` with `!history` and `Slab`
    /// with `used >= SH_MEGAKEY_MIN_FKS`) across main shards, L1, L0, and ingest.
    pub fn for_each_v2_megakey_candidates(
        &self,
        mut f: impl FnMut(UpgradeCandidate) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        for (si, slot) in self.sorted_main.iter().enumerate() {
            let g = slot.read().unwrap();
            let Some(h) = g.as_ref() else {
                continue;
            };
            let body = &self.bodies[si];
            h.for_each_occupied(|_key, val| note_v2_megakey_candidate(body, val, &mut f))?;
        }
        let ovf_body = self.ovf_file();
        {
            let g = self.ovf_l1.lock().unwrap();
            if let Some(l1) = g.as_ref() {
                l1.head.for_each_occupied(|_key, val| {
                    note_v2_megakey_candidate(ovf_body, val, &mut f)
                })?;
            }
        }
        {
            let g = self.ingest.lock().unwrap();
            if let Some(h) = g.as_ref() {
                h.for_each_occupied(|_key, val| note_v2_megakey_candidate(ovf_body, val, &mut f))?;
            }
        }
        {
            let g = self.sealed_ovf.lock().unwrap();
            for h in g.iter() {
                h.for_each_occupied(|_key, val| note_v2_megakey_candidate(ovf_body, val, &mut f))?;
            }
        }
        Ok(())
    }

    /// True when `key`'s winning head entry matches `cand` (filters out
    /// shadowed older overflow/main entries).
    pub fn same_upgrade_candidate(
        &self,
        key: &[u8; 32],
        cand: &UpgradeCandidate,
    ) -> Result<bool, StoreError> {
        let Some((val, home)) = self.locate_head(key)? else {
            return Ok(false);
        };
        if val != cand.val {
            return Ok(false);
        }
        let body = self.body_for(key, KeyHome::from(home));
        Ok(std::ptr::from_ref(body) as usize == cand.body)
    }

    /// True when `key` names this packed extent's tail on the same body file.
    pub fn same_packed_extent(
        &self,
        key: &[u8; 32],
        ext: &PackedExtent,
    ) -> Result<bool, StoreError> {
        let Some((ShHeadValue::Extent { last_page }, home)) = self.locate_head(key)? else {
            return Ok(false);
        };
        if last_page != ext.last_page {
            return Ok(false);
        }
        let body = self.body_for(key, KeyHome::from(home));
        Ok(std::ptr::from_ref(body) as usize == ext.body)
    }

    /// Visit every live create_tx_fk across all keys (main + overflow occupancy walk).
    pub fn for_each_live_create(&self, mut f: impl FnMut(Fk)) -> Result<(), StoreError> {
        {
            for (si, slot) in self.sorted_main.iter().enumerate() {
                let g = slot.read().unwrap();
                let Some(h) = g.as_ref() else {
                    continue;
                };
                let body = &self.bodies[si];
                h.for_each_occupied(|_k, val| {
                    let entries = self.collect_entries_from(body, &val)?;
                    for fk in entries {
                        f(fk);
                    }
                    Ok(())
                })?;
            }
        }
        {
            let g = self.sealed_ovf.lock().unwrap();
            let body = self.ovf_file();
            for h in g.iter() {
                h.for_each_occupied(|_k, val| {
                    let entries = self.collect_entries_from(body, &val)?;
                    for fk in entries {
                        f(fk);
                    }
                    Ok(())
                })?;
            }
        }
        {
            let g = self.ovf_l1.lock().unwrap();
            if let Some(l1) = g.as_ref() {
                let body = self.ovf_file();
                l1.head.for_each_occupied(|_k, val| {
                    let entries = self.collect_entries_from(body, &val)?;
                    for fk in entries {
                        f(fk);
                    }
                    Ok(())
                })?;
            }
        }
        if let Some(h) = self.ingest.lock().unwrap().as_ref() {
            h.for_each_occupied(|_key, val| {
                let entries = self.collect_entries_from(self.ovf_file(), &val)?;
                for fk in entries {
                    f(fk);
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    /// Create count without expanding Class A. Inline/slab use pack8 `used`.
    /// Extent reads last-page reserved (`0` = walk pages; no write — appender
    /// stamps reserved on pack).
    pub fn create_count(&self, scripthash: &[u8; 32]) -> Result<u32, StoreError> {
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(0);
        };
        let home = KeyHome::from(home);
        let used = val.used();
        if used != u32::MAX {
            return Ok(used);
        }
        let body = self.body_for(scripthash, home);
        let ShHeadValue::Extent { last_page } = val else {
            return Ok(0);
        };
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut page)?;
        let n = crate::scripthash_pages::sh_page_extent_creates(&page);
        if n > 0 {
            return Ok(n);
        }
        let fks = self.collect_entries_from(body, &val)?;
        Ok(u32::try_from(fks.len()).unwrap_or(u32::MAX))
    }

    /// The newest durable create of a scripthash: the last entry of its
    /// list, read from the last page only.
    pub fn last_create_fk(&self, scripthash: &[u8; 32]) -> Result<Option<Fk>, StoreError> {
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(None);
        };
        self.last_create_fk_on(self.body_for(scripthash, KeyHome::from(home)), &val)
    }

    /// One extent. Page `i` of the contiguous run is `base + i * 4096`. A
    /// linked tail after that run is indexed after it, so a caller can read
    /// one page without the pages before it. A tail that does not end on the
    /// head's last page is `None`.
    pub fn open_extent_span(&self, key: &[u8; 32]) -> Result<Option<ShExtentSpan>, StoreError> {
        let Some((ShHeadValue::Extent { last_page }, home)) = self.locate_head(key)? else {
            return Ok(None);
        };
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(body, last_page, &mut buf)?;
        let page = sh_page_as_array(&buf)?;
        let Some((base, n)) = sh_page_extent(page)? else {
            return Ok(None);
        };
        let last_in =
            base.saturating_add(u64::from(n.saturating_sub(1)).saturating_mul(SH_PAGE_SIZE as u64));
        if last_in.saturating_add(SH_PAGE_SIZE as u64) > body.logical_len() {
            return Ok(None);
        }
        let tail_pages = if last_page == last_in {
            Vec::new()
        } else {
            let mut link = [0u8; SH_PAGE_SIZE];
            read_sh_page_bytes(body, last_in, &mut link)?;
            let mut next = sh_page_next(&link)?;
            let mut tail = Vec::new();
            loop {
                if next == 0 || !next.is_multiple_of(SH_PAGE_SIZE as u64) {
                    return Ok(None);
                }
                if next.saturating_add(SH_PAGE_SIZE as u64) > body.logical_len() {
                    return Ok(None);
                }
                if next == last_in || tail.contains(&next) {
                    return Ok(None);
                }
                tail.push(next);
                if next == last_page {
                    break;
                }
                if tail.len() > SH_PAGE_CHAIN_MAX as usize {
                    return Ok(None);
                }
                read_sh_page_bytes(body, next, &mut link)?;
                next = sh_page_next(&link)?;
            }
            tail
        };
        let mut last_fks = Vec::new();
        sh_page_entries_into(page, &mut last_fks)?;
        Ok(Some(ShExtentSpan {
            base,
            n_pages: n,
            tail_pages,
            last_fks,
            rows: sh_page_history_stats(page).map(|stats| stats.tx_count),
        }))
    }

    /// The head still names this span's last page.
    fn extent_span_holds(&self, key: &[u8; 32], span: &ShExtentSpan) -> Result<bool, StoreError> {
        let Some((ShHeadValue::Extent { last_page }, _)) = self.locate_head(key)? else {
            return Ok(false);
        };
        let Some(expect) = span.page_off(span.page_count().saturating_sub(1)) else {
            return Ok(false);
        };
        Ok(last_page == expect)
    }

    /// Fks on extent page `index` (0 = oldest). The last page is the one
    /// [`Self::open_extent_span`] already read.
    pub fn extent_span_page(
        &self,
        key: &[u8; 32],
        span: &ShExtentSpan,
        index: u32,
    ) -> Result<Vec<Fk>, StoreError> {
        if index >= span.page_count() {
            return Err(StoreError::Corrupt("scripthash extent page past the span"));
        }
        // Install and unlink free the pages this span named. That is a moved
        // extent, not a torn page: the caller rereads. A corrupt page at the
        // same head still fails below.
        if !self.extent_span_holds(key, span)? {
            return Err(StoreError::Stale("scripthash extent moved"));
        }
        if index + 1 == span.page_count() {
            return Ok(span.last_fks.clone());
        }
        let Some((_, home)) = self.locate_head(key)? else {
            return Err(StoreError::Stale("scripthash extent moved"));
        };
        let body = self.body_for(key, KeyHome::from(home));
        let Some(off) = span.page_off(index) else {
            return Err(StoreError::Corrupt("scripthash extent page past the span"));
        };
        let mut buf = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(body, off, &mut buf)?;
        let mut fks = Vec::new();
        sh_page_entries_into(sh_page_as_array(&buf)?, &mut fks)?;
        Ok(fks)
    }

    /// Live create_tx_fks for a scripthash (oldest → newest).
    pub fn create_fks(&self, scripthash: &[u8; 32]) -> Result<Vec<Fk>, StoreError> {
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(Vec::new());
        };
        self.collect_entries_from(self.body_for(scripthash, KeyHome::from(home)), &val)
    }

    /// Live creates for a scripthash (oldest → newest).
    ///
    /// Second element is a thin index row (no Class A joins). Expand at query.
    pub fn entries(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Vec<(Fk, ScriptHashRecord)>, StoreError> {
        Ok(self
            .create_fks(scripthash)?
            .into_iter()
            .map(|fk| (fk, ScriptHashRecord::from_fk(*scripthash, fk)))
            .collect())
    }

    /// Max durable create_tx_fk for a head value (**last page only** when paged).
    ///
    /// Sorted-chain invariant: max is the last entry of the last page (or max
    /// inline FK). Never walks earlier pages.
    #[doc(hidden)]
    pub fn last_create_fk_on(
        &self,
        body: &TableFile,
        val: &ShHeadValue,
    ) -> Result<Option<Fk>, StoreError> {
        match val {
            ShHeadValue::Empty => Ok(None),
            ShHeadValue::Inline { .. } => {
                let ents = val.inline_entries();
                Ok(ents.iter().copied().max_by_key(|f| f.0))
            }
            ShHeadValue::Slab { class, off, used } => {
                let ents = self.read_slab(body, *class, *off)?;
                if ents.len() != *used as usize {
                    return Err(StoreError::Corrupt(
                        "invariant: scripthash slab used != decoded fk count",
                    ));
                }
                Ok(ents.last().copied())
            }
            ShHeadValue::Extent { last_page } => {
                let mut page = [0u8; SH_PAGE_SIZE];
                body.read_at(*last_page, &mut page)?;
                if sh_page_extent(&page)?.is_none() {
                    return Err(StoreError::Corrupt("scripthash extent last page not ver=2"));
                }
                sh_page_last_fk(&page)
            }
        }
    }

    /// Forward-append creates. Each call locates heads from disk.
    ///
    /// Per scripthash key: sort create_tx_fks ascending. Normal forward batches
    /// (`min_fk >= durable max`) check only the last page and append `fk > max`.
    /// When a reconnected lower FK sits below the stored tail (e.g. archived
    /// block replayed under a materialized orphan), reads the key, skips fks
    /// already present, and copy-on-write rewrites the sorted list if any
    /// lower FK is missing.
    ///
    /// Head upserts: existing sorted-main / sealed-ovf keys update in place;
    /// new keys go to ingest OA (seal → `SHSR` ovf at ~0.80).
    pub fn put_create_batch_append(
        &self,
        recs: &[ScriptHashRecord],
    ) -> Result<(usize, AppendTiming), StoreError> {
        self.put_create_batch_append_with_spills(recs)
            .map(|(n, timing, _)| (n, timing))
    }

    /// Like [`Self::put_create_batch_append`], also returning keys that
    /// spilled from `Empty`/`Inline`/`Slab` to `Extent` in this batch.
    /// If a later staged part fails, `scripthash.dirty` is held for rebuild
    /// and spills from earlier committed parts are not returned.
    pub fn put_create_batch_append_with_spills(
        &self,
        recs: &[ScriptHashRecord],
    ) -> Result<(usize, AppendTiming, Vec<[u8; 32]>), StoreError> {
        if recs.is_empty() {
            return Ok((0, AppendTiming::default(), Vec::new()));
        }
        // Sort and seed only read. A failed read leaves the previous index.
        // A move that does not publish holds the mark until a wipe. When
        // the commit never started and that mark cannot be written, the
        // allocator returns to the words from before the move. Once the
        // commit has started, a later failure leaves the new words in place.
        // A published batch drops the mark once it is synced, unless an
        // earlier unlink still owes a flush.
        self.append_staged_creates(recs)
    }

    fn append_staged_creates(
        &self,
        recs: &[ScriptHashRecord],
    ) -> Result<(usize, AppendTiming, Vec<[u8; 32]>), StoreError> {
        let mut timing = AppendTiming::default();
        let mut spilled_extents = Vec::new();

        let t_sort = std::time::Instant::now();
        let mut order: Vec<usize> = (0..recs.len()).collect();
        order.sort_by(|&a, &b| recs[a].scripthash.cmp(&recs[b].scripthash));
        timing.sort_ns = t_sort.elapsed().as_nanos() as u64;

        let t_seed = std::time::Instant::now();
        let mut drops_seen = self.covered_drops.load(Ordering::Acquire);
        let mut heads = self.seed_batch_heads(recs, &order)?;
        timing.seed_ns = t_seed.elapsed().as_nanos() as u64;

        let mut written = 0usize;
        let mut i = 0usize;
        while i < order.len() {
            if self.ingest_room() == 0 {
                let before = self.ovf_seal_stamp();
                self.seal_ingest()?;
                if self.ovf_seal_stamp() != before {
                    retarget_ingest_after_seal(&mut heads);
                }
                continue;
            }
            let room = self.ingest_room();
            let t_body = std::time::Instant::now();
            let mut batch = IngestBatch::default();
            let mut staged = 0u64;
            // The read side covers the move and the commit. A flush stores
            // allocators under the write side, so it waits. Clear takes that
            // write side too, and runs after this guard drops.
            let published = {
                let scope = self.dirty.lock_read();
                let drops = self.covered_drops.load(Ordering::Acquire);
                if drops != drops_seen {
                    heads = self.seed_batch_heads(recs, &order[i..])?;
                    drops_seen = drops;
                }
                while i < order.len() && staged < room {
                    let key = recs[order[i]].scripthash;
                    let mut fk_vals: Vec<u64> = Vec::new();
                    while i < order.len() && recs[order[i]].scripthash == key {
                        let fk = recs[order[i]].create_tx_fk;
                        if !fk.is_null() {
                            fk_vals.push(fk.0);
                        }
                        i += 1;
                    }
                    if fk_vals.is_empty() {
                        continue;
                    }
                    let (cur, kh) = heads
                        .get(&key)
                        .cloned()
                        .unwrap_or((ShHeadValue::Empty, KeyHome::Absent));
                    if let Err(e) = self.stage_key_creates(&mut batch, key, fk_vals, &cur, kh) {
                        self.hold_moved_or_restore(&scope, batch.alloc_moved, &batch.snaps);
                        return Err(e);
                    }
                    staged = staged.saturating_add(1);
                }
                timing.body_ns = timing
                    .body_ns
                    .saturating_add(t_body.elapsed().as_nanos() as u64);
                if batch.head_final.is_empty() {
                    None
                } else {
                    #[cfg(debug_assertions)]
                    pause_before_staged_commit();
                    let t_head = std::time::Instant::now();
                    let flush_each = recs.len() as u64 >= Self::LARGE_BATCH_ROWS;
                    let before = self.ovf_seal_stamp();
                    let gen = self.commit_staged_batch(&scope, &batch, flush_each)?;
                    Some((gen, before, batch.written, batch.spilled_extents, t_head))
                }
            };
            let Some((gen, before, n, spilled, t_head)) = published else {
                continue;
            };
            if let Err(e) = self.dirty.clear_if_unchanged(&self.store_dir, gen, false) {
                let _ = self.hold_dirty();
                return Err(e);
            }
            spilled_extents.extend(spilled);
            timing.head_ns = timing
                .head_ns
                .saturating_add(t_head.elapsed().as_nanos() as u64);
            if self.ovf_seal_stamp() != before {
                retarget_ingest_after_seal(&mut heads);
            }
            written = written.saturating_add(n);
            #[cfg(debug_assertions)]
            if let Some(then) = AFTER_STAGED_PART.take() {
                then(self);
            }
        }
        Ok((written, timing, spilled_extents))
    }

    /// Locate the durable head and home of every key the batch names. A key
    /// not in the map is absent; a cold body (no prior creates) skips the gets.
    fn seed_batch_heads(
        &self,
        recs: &[ScriptHashRecord],
        order: &[usize],
    ) -> Result<HashMap<[u8; 32], (ShHeadValue, KeyHome)>, StoreError> {
        let mut heads = HashMap::new();
        if self.entry_count() == 0 && self.head_is_empty() {
            return Ok(heads);
        }
        let mut keys: Vec<[u8; 32]> = order
            .iter()
            .map(|&i| &recs[i])
            .filter(|rec| !rec.create_tx_fk.is_null())
            .map(|rec| rec.scripthash)
            .collect();
        keys.sort_unstable();
        keys.dedup();
        for key in keys {
            if let Some((v, kh)) = self.locate_head(&key)? {
                heads.insert(key, (v, KeyHome::from(kh)));
            }
        }
        Ok(heads)
    }

    /// Pack one key's creates into its body's stage. Nothing is written to the
    /// body here.
    fn stage_key_creates<'a>(
        &'a self,
        batch: &mut IngestBatch<'a>,
        key: [u8; 32],
        mut fk_vals: Vec<u64>,
        cur: &ShHeadValue,
        kh: KeyHome,
    ) -> Result<(), StoreError> {
        fk_vals.sort_unstable();
        fk_vals.dedup();
        let body = self.body_for(&key, kh);
        let Some(work) = self.plan_key_creates(body, cur, fk_vals)? else {
            return Ok(());
        };
        let added_count = match &work {
            KeyCreateWork::Append(add) => add.len(),
            KeyCreateWork::Rewrite { added, .. } => *added,
        };
        batch.written += added_count;
        let alloc_mu = self.alloc_for(&key, kh);
        let stage = batch
            .stages
            .entry(std::ptr::from_ref(body) as usize)
            .or_insert_with(|| BodyStage {
                body,
                alloc: alloc_mu,
                slabs: StagedSlabs::default(),
                popped: false,
            });
        let mut alloc = alloc_mu.lock().unwrap();
        remember_alloc(&mut batch.snaps, alloc_mu, &alloc);
        let free_before = alloc.free_head;
        let bump_before = alloc.bump;
        let live_before = alloc.live_count;
        let saved = *alloc;
        let staged = match work {
            KeyCreateWork::Append(add) => {
                self.append_sorted_creates(body, &mut alloc, cur, &add, &mut stage.slabs)
            }
            KeyCreateWork::Rewrite {
                merged,
                added,
                old_frees,
            } => {
                alloc.live_count = alloc.live_count.saturating_add(added as u64);
                let res = self.pack_entries(body, &mut alloc, &merged, true, &mut stage.slabs);
                if res.is_ok() {
                    for (class, off) in old_frees {
                        stage.slabs.free(class, off);
                    }
                }
                res
            }
        };
        if staged.is_err() {
            *alloc = saved;
        }
        if alloc.bump != bump_before
            || alloc.live_count != live_before
            || alloc.free_head != free_before
        {
            batch.alloc_moved = true;
        }
        let new_val = staged?;
        stage.popped |= alloc.free_head != free_before;
        drop(alloc);
        if !matches!(cur, ShHeadValue::Extent { .. })
            && matches!(new_val, ShHeadValue::Extent { .. })
        {
            batch.spilled_extents.push(key);
        }
        batch.head_final.push((key, new_val, kh));
        Ok(())
    }

    /// A history tail's sums are not recoverable from the fk list. Repacking
    /// it as ver=2 would drop them.
    fn refuse_history_repack(&self, body: &TableFile, last_page: u64) -> Result<(), StoreError> {
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut page)?;
        if sh_page_history_stats(sh_page_as_array(&page)?).is_some() {
            return Err(StoreError::Corrupt(SH_HISTORY_REPACK_NEEDS_DELTA));
        }
        Ok(())
    }

    fn plan_key_creates(
        &self,
        body: &TableFile,
        cur: &ShHeadValue,
        fk_vals: Vec<u64>,
    ) -> Result<Option<KeyCreateWork>, StoreError> {
        let max = self.last_create_fk_on(body, cur)?;
        let max_u = max.map(|f| f.0).unwrap_or(0);
        if let Some(max_fk) = max {
            if fk_vals[0] < max_fk.0 {
                let existing = self.entries_reaching(body, cur, fk_vals[0])?;
                let mut missing_below = Vec::new();
                let mut above = Vec::new();
                for fk in fk_vals {
                    if fk > max_fk.0 {
                        above.push(Fk(fk));
                    } else if fk < max_fk.0 && existing.binary_search_by_key(&fk, |e| e.0).is_err()
                    {
                        missing_below.push(Fk(fk));
                    }
                }
                if missing_below.is_empty() {
                    return Ok((!above.is_empty()).then_some(KeyCreateWork::Append(above)));
                }
                let existing = self.collect_entries_from(body, cur)?;
                let added = missing_below.len() + above.len();
                let mut merged = Vec::with_capacity(existing.len() + added);
                merged.extend_from_slice(&existing);
                merged.extend_from_slice(&missing_below);
                merged.extend_from_slice(&above);
                merged.sort_unstable_by_key(|fk| fk.0);
                let old_frees = Self::collect_old_slabs(body, cur)?;
                if let ShHeadValue::Extent { last_page } = cur {
                    self.refuse_history_repack(body, *last_page)?;
                }
                return Ok(Some(KeyCreateWork::Rewrite {
                    merged,
                    added,
                    old_frees,
                }));
            }
        }
        let add: Vec<Fk> = fk_vals
            .into_iter()
            .filter(|&fk| fk > max_u)
            .map(Fk)
            .collect();
        Ok((!add.is_empty()).then_some(KeyCreateWork::Append(add)))
    }

    fn collect_old_slabs(
        body: &TableFile,
        old: &ShHeadValue,
    ) -> Result<Vec<(u8, u64)>, StoreError> {
        let mut out = Vec::new();
        match old {
            ShHeadValue::Slab { class, off, .. } => out.push((*class, *off)),
            ShHeadValue::Extent { last_page } => {
                let first = paged_first_from_last(body, *last_page)?;
                follow_page_chain(body, first, SH_PAGE_CHAIN_MAX, |_, off| {
                    out.push((SH_PAGE_SLAB_CLASS, off));
                    Ok(())
                })?;
            }
            ShHeadValue::Empty | ShHeadValue::Inline { .. } => {}
        }
        Ok(out)
    }

    /// Land a packed batch: payloads, alloc headers, heads, then the frees.
    ///
    /// A payload on a popped offset waits for a durable header that no longer
    /// names it. A body that popped nothing writes its payloads before the
    /// first barrier. The caller holds `dirty.scope` and drops it before
    /// clearing `gen`.
    fn commit_staged_batch(
        &self,
        scope: &ShScope<'_>,
        batch: &IngestBatch<'_>,
        flush_each: bool,
    ) -> Result<u64, StoreError> {
        self.commit_staged_batch_around(scope, batch, flush_each, &mut |publish| publish())
    }

    /// Like [`Self::commit_staged_batch`]. `around_head` wraps only the head
    /// upsert, after the new page bytes are durable and before the old slabs
    /// are freed. The caller uses that to bracket `publish_seq`.
    fn commit_staged_batch_around(
        &self,
        scope: &ShScope<'_>,
        batch: &IngestBatch<'_>,
        flush_each: bool,
        around_head: &mut AroundHead<'_>,
    ) -> Result<u64, StoreError> {
        // `started` is set only after the mark is up. A failure before that
        // wrote nothing, so the old allocator can return. After it, heads
        // and the new header may already be durable: copying the snapshot
        // back would let a later flush reuse a slab a head still names.
        let mut started = false;
        let (result, gen) = self.dirty.mark_and_run(scope, &self.store_dir, |mark| {
            started = true;
            self.land_staged_batch(mark, batch, flush_each, around_head)?;
            self.maybe_seal_ingest()
        });
        match result {
            Ok(()) => Ok(gen),
            Err(err) => {
                if !started {
                    self.hold_moved_or_restore(scope, batch.alloc_moved, &batch.snaps);
                }
                Err(err)
            }
        }
    }

    fn land_staged_batch(
        &self,
        mark: &ShMarked<'_>,
        batch: &IngestBatch<'_>,
        flush_each: bool,
        around_head: &mut AroundHead<'_>,
    ) -> Result<(), StoreError> {
        for stage in batch.stages.values() {
            publish_bump(stage.body, &stage.alloc.lock().unwrap())?;
        }
        // A popped stage writes nothing yet, but this sync covers its bump.
        let mut fresh = BTreeMap::new();
        for (at, stage) in &batch.stages {
            let mut writes = stage.body.batch();
            if !stage.popped {
                stage.slabs.write_slabs(mark, &mut writes)?;
            }
            fresh.insert(*at, writes);
        }
        let slabs = self.sync_bodies_for(&batch.head_final, fresh)?;
        let headers = self.sync_alloc_headers_for(&slabs, &batch.head_final)?;
        let popped = batch
            .stages
            .values()
            .filter(|s| s.popped)
            .map(|stage| {
                let header = body_proof(&headers, stage.body)?;
                let mut writes = stage.body.batch();
                stage.slabs.write_popped(mark, &mut writes, header)?;
                writes.sync()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut landed_heads = None;
        around_head(&mut || {
            let ingest =
                self.apply_head_upserts(mark, &headers, &popped, &batch.head_final, flush_each)?;
            landed_heads = Some(self.sync_upserted_heads(&ingest, &batch.head_final)?);
            Ok(())
        })?;
        let Some(heads) = landed_heads else {
            return Err(StoreError::Corrupt("scripthash head publish skipped"));
        };
        self.free_replaced_slabs(&heads, &batch.stages)
    }

    /// Sync main and sealed heads this commit updated in place. Ingest heads
    /// are already synced by `insert_many`, as `ingest` shows. A same-class word is one sector,
    /// and it has to be durable before the mark drops: until then the payload
    /// `used` is new and the head `used` is old, which reads as `Corrupt`.
    /// The free below runs only after this, so a live slab is not linked
    /// while a durable head still names it. A sealed key syncs the one L0
    /// file that holds it, or L1 when no L0 does.
    fn sync_upserted_heads(
        &self,
        ingest: &[Landed],
        upserts: &[([u8; 32], ShHeadValue, KeyHome)],
    ) -> Result<HeadsSynced, StoreError> {
        let mut shards = Vec::new();
        let mut sealed = false;
        for (key, _, home) in upserts {
            match home {
                KeyHome::Main => {
                    let si = self.shard_index(key);
                    if !shards.contains(&si) {
                        shards.push(si);
                    }
                }
                KeyHome::SealedOvf => sealed = true,
                KeyHome::Ingest | KeyHome::Absent => {}
            }
        }
        let mains = self.flush_main_heads(&shards)?;
        let sealed = if sealed {
            self.sync_sealed_upserts(upserts)?
        } else {
            Vec::new()
        };
        Ok(HeadsSynced::new(&mains, ingest, &sealed))
    }

    /// Flush these shards' main heads. A shard with no main has no file.
    fn flush_main_heads(&self, shards: &[usize]) -> Result<Vec<Landed>, StoreError> {
        shards
            .iter()
            .filter_map(|si| self.sorted_main.get(*si))
            .filter_map(|slot| slot.read().unwrap().as_ref().map(MphfHead::flush))
            .collect()
    }

    /// Flush every sealed overflow head, L0 and L1.
    fn flush_sealed_heads(&self) -> Result<Vec<Landed>, StoreError> {
        let l0 = self
            .sealed_ovf
            .lock()
            .unwrap()
            .iter()
            .map(|h| h.flush())
            .collect::<Result<Vec<_>, _>>()?;
        let l1 = self.flush_l1_head()?;
        Ok(l0.into_iter().chain(l1).collect())
    }

    fn flush_l1_head(&self) -> Result<Option<Landed>, StoreError> {
        let l1 = self.ovf_l1.lock().unwrap();
        l1.as_ref().map(|l1| l1.head.flush()).transpose()
    }

    /// Fsync the sealed files this commit wrote. The lock stays across the
    /// locate and those fsyncs so a compact cannot move the indexes.
    fn sync_sealed_upserts(
        &self,
        upserts: &[([u8; 32], ShHeadValue, KeyHome)],
    ) -> Result<Vec<Landed>, StoreError> {
        let mut need_l1 = false;
        let l0 = {
            let sealed = self.sealed_ovf.lock().unwrap();
            let mut idxs = Vec::new();
            for (key, _, home) in upserts {
                if *home != KeyHome::SealedOvf {
                    continue;
                }
                match Self::sealed_l0_index(&sealed, key)? {
                    Some(i) => {
                        if !idxs.contains(&i) {
                            idxs.push(i);
                        }
                    }
                    None => need_l1 = true,
                }
            }
            idxs.into_iter()
                .map(|i| sealed[i].flush())
                .collect::<Result<Vec<_>, _>>()?
        };
        let l1 = if need_l1 { self.flush_l1_head()? } else { None };
        Ok(l0.into_iter().chain(l1).collect())
    }

    /// Keep the mark when a moved allocator did not publish. The caller holds
    /// the read scope. A mark that cannot be written puts those bodies back,
    /// so a later flush does not persist a header the commit never started.
    fn hold_moved_or_restore(&self, scope: &ShScope<'_>, moved: bool, snaps: &[AllocSnap<'_>]) {
        if !moved {
            return;
        }
        if self.dirty.mark(scope, &self.store_dir).is_err() {
            for snap in snaps {
                *snap.alloc.lock().unwrap() = snap.state;
            }
        } else {
            self.dirty.hold();
        }
    }

    /// Link the slabs a class change replaced once the heads that named them
    /// are durable: the links, a body barrier, then the header that names
    /// them, then one more barrier so that header is durable before the mark
    /// drops. The header is one sector. A crash while it is written leaves
    /// the previous header (the slab leaks) or the new one.
    fn free_replaced_slabs(
        &self,
        _heads: &HeadsSynced,
        stages: &BTreeMap<usize, BodyStage<'_>>,
    ) -> Result<(), StoreError> {
        for stage in stages
            .values()
            .filter(|s| !s.slabs.frees.is_empty() || !s.slabs.gaps.is_empty())
        {
            let mut alloc = stage.alloc.lock().unwrap();
            let mut links = stage.body.batch();
            for &(class, off) in stage.slabs.frees.iter().chain(&stage.slabs.gaps) {
                self.free_slab(&mut links, &mut alloc, class, off)?;
            }
            write_alloc_header(&links.sync()?, &alloc)?;
            stage.body.sync_data_only()?;
        }
        Ok(())
    }

    /// Route head upserts without get-then-insert:
    /// - **Overflow(seg)** → that overflow segment only (update-on-home)
    /// - **Main home** → try main (update; sealed uses update-only so no new slots)
    /// - **Absent** + sealed + fuse says not on main → open overflow
    /// - **Absent** + sealed + no fuse / fuse maybe → try main **update-only**;
    ///   not-present → remainder → open overflow (never allocate free slots on sealed main)
    /// - **Absent** + unsealed + main accepts → try main with new slots; remainder after full
    ///
    /// Overflow is mono segment stack: no_rehash only; NeedSlot → seal+roll.
    fn apply_head_upserts(
        &self,
        mark: &ShMarked<'_>,
        _slabs: &[BatchSynced<'_>],
        _popped: &[BatchSynced<'_>],
        upserts: &[([u8; 32], ShHeadValue, KeyHome)],
        _flush_each: bool,
    ) -> Result<Vec<Landed>, StoreError> {
        let mut ingest_ups: Vec<([u8; 32], ShHeadValue)> = Vec::new();
        let mut sealed_ovf_ups: Vec<([u8; 32], ShHeadValue)> = Vec::new();

        for (key, val, home) in upserts {
            match home {
                KeyHome::Ingest | KeyHome::Absent => {
                    ingest_ups.push((*key, val.clone()));
                }
                KeyHome::SealedOvf => {
                    sealed_ovf_ups.push((*key, val.clone()));
                }
                KeyHome::Main => self.upsert_main_or_ingest(*key, val, &mut ingest_ups)?,
            }
        }
        self.flush_sealed_ovf_upserts(sealed_ovf_ups, &mut ingest_ups)?;
        self.ingest_insert_many(mark, &ingest_ups)
    }

    #[doc(hidden)]
    pub fn upsert_main_or_ingest(
        &self,
        key: [u8; 32],
        val: &ShHeadValue,
        ingest_ups: &mut Vec<([u8; 32], ShHeadValue)>,
    ) -> Result<(), StoreError> {
        let hk = head_key_from_full(&key);
        let si = self.shard_index(&key);
        let updated = if let Some(slot) = self.sorted_main.get(si) {
            let g = slot.read().unwrap();
            match g.as_ref() {
                Some(h) => h.update_value(&hk, val)?,
                None => false,
            }
        } else {
            false
        };
        if !updated {
            ingest_ups.push((key, val.clone()));
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn flush_sealed_ovf_upserts(
        &self,
        sealed_ovf_ups: Vec<([u8; 32], ShHeadValue)>,
        ingest_ups: &mut Vec<([u8; 32], ShHeadValue)>,
    ) -> Result<(), StoreError> {
        if sealed_ovf_ups.is_empty() {
            return Ok(());
        }
        let missed = self.sealed_ovf_l0_misses(&sealed_ovf_ups)?;
        self.sealed_miss_try_l1(missed, ingest_ups)
    }

    #[doc(hidden)]
    pub fn sealed_ovf_l0_misses(
        &self,
        sealed_ovf_ups: &[([u8; 32], ShHeadValue)],
    ) -> Result<Vec<([u8; 32], ShHeadValue)>, StoreError> {
        let mut missed: Vec<([u8; 32], ShHeadValue)> = Vec::new();
        let g = self.sealed_ovf.lock().unwrap();
        for (key, val) in sealed_ovf_ups {
            if !self.sealed_ovf_update_rev(&g, key, val)? {
                missed.push((*key, val.clone()));
            }
        }
        Ok(missed)
    }

    fn sealed_l0_index(sealed: &[SortedHead], key: &[u8; 32]) -> Result<Option<usize>, StoreError> {
        let hk = head_key_from_full(key);
        for (i, head) in sealed.iter().enumerate().rev() {
            if head.locate_rec(&hk)?.is_some() {
                return Ok(Some(i));
            }
        }
        Ok(None)
    }

    fn sealed_ovf_update_rev(
        &self,
        sealed: &[SortedHead],
        key: &[u8; 32],
        val: &ShHeadValue,
    ) -> Result<bool, StoreError> {
        let hk = head_key_from_full(key);
        for h in sealed.iter().rev() {
            if h.update_value(&hk, val)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[doc(hidden)]
    pub fn sealed_miss_try_l1(
        &self,
        missed: Vec<([u8; 32], ShHeadValue)>,
        ingest_ups: &mut Vec<([u8; 32], ShHeadValue)>,
    ) -> Result<(), StoreError> {
        for (key, val) in missed {
            if !self.ovf_l1_update(&key, &val)? {
                ingest_ups.push((key, val));
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn ovf_l1_update(&self, key: &[u8; 32], val: &ShHeadValue) -> Result<bool, StoreError> {
        let hk = head_key_from_full(key);
        if let Some(l1) = self.ovf_l1.lock().unwrap().as_ref() {
            return l1.head.update_value(&hk, val);
        }
        Ok(false)
    }

    fn ovf_seal_stamp(&self) -> (usize, bool) {
        (
            self.sealed_ovf.lock().unwrap().len(),
            self.ovf_l1.lock().unwrap().is_some(),
        )
    }

    fn ingest_room(&self) -> u64 {
        let g = self.ingest.lock().unwrap();
        match g.as_ref() {
            Some(h) => h.room_before_seal(),
            None => ScriptHashHead::seal_room(ingest_oa_slots(self.scale), 0),
        }
    }

    /// The first insert creates the slot table. Store open does not.
    fn ensure_ingest(&self) -> Result<(), StoreError> {
        let mut g = self.ingest.lock().unwrap();
        if g.is_some() {
            return Ok(());
        }
        *g = Some(ScriptHashHead::create_with_slots(
            ingest_path(&self.store_dir),
            ingest_oa_slots(self.scale),
        )?);
        Ok(())
    }

    #[doc(hidden)]
    pub fn ingest_insert_many(
        &self,
        mark: &ShMarked<'_>,
        ups: &[([u8; 32], ShHeadValue)],
    ) -> Result<Vec<Landed>, StoreError> {
        let mut landed = Vec::new();
        let mut i = 0usize;
        while i < ups.len() {
            let room = self.ingest_room();
            if room == 0 {
                // The commit that called us already holds the mark. A nested
                // `seal_ingest` would take the same read guard and deadlock.
                self.seal_ingest_inner()?;
                continue;
            }
            self.ensure_ingest()?;
            let n = (room as usize).min(ups.len() - i);
            {
                let g = self.ingest.lock().unwrap();
                let Some(h) = g.as_ref() else {
                    return Err(StoreError::Corrupt("scripthash: ingest missing"));
                };
                landed.extend(h.insert_many(mark, &ups[i..i + n])?);
            }
            i += n;
            self.maybe_seal_ingest()?;
        }
        Ok(landed)
    }

    #[doc(hidden)]
    pub fn maybe_seal_ingest(&self) -> Result<(), StoreError> {
        let load = {
            let g = self.ingest.lock().unwrap();
            g.as_ref().and_then(|h| h.load_ratio()).unwrap_or(0.0)
        };
        if load < ScriptHashHead::SH_SEAL_LOAD {
            return Ok(());
        }
        // Same as the room check in `ingest_insert_many`: already under the
        // commit's mark. `seal_ingest` is the seal that runs outside one.
        self.seal_ingest_inner()
    }

    #[doc(hidden)]
    pub fn seal_ingest(&self) -> Result<(), StoreError> {
        if self.ingest.lock().unwrap().is_none() {
            return Ok(());
        }
        self.dirty_publish(|_| self.seal_ingest_inner())
    }

    fn seal_ingest_inner(&self) -> Result<(), StoreError> {
        let mut recs = {
            let g = self.ingest.lock().unwrap();
            let Some(g) = g.as_ref() else {
                return Ok(());
            };
            let mut recs = Vec::new();
            g.for_each_occupied(|full, val| {
                recs.push((head_key_from_full(&full), pack8_bytes(&val)?));
                Ok(())
            })?;
            recs
        };
        if recs.is_empty() {
            // Nothing to move. An empty table can still report no room when
            // its occupancy is unknown, so retire it instead of returning
            // with that table in place. The next insert creates a new one.
            let p = ingest_path(&self.store_dir);
            *self.ingest.lock().unwrap() = None;
            crate::scripthash_head::remove_ingest_files(&p)?;
            return Ok(());
        }
        recs.sort_unstable_by_key(|a| a.0);
        let id = next_sealed_ovf_id(&self.store_dir)?;
        let path = sealed_ovf_path(&self.store_dir, id);
        if path.exists() {
            return Err(StoreError::Corrupt(
                "scripthash.ovf: seal path already exists",
            ));
        }
        let sealed = SortedHead::write(&path, &recs)?;
        self.sealed_ovf.lock().unwrap().push(sealed);
        let p = ingest_path(&self.store_dir);
        // Drop the fd before unlink so the name can go away on Windows.
        *self.ingest.lock().unwrap() = None;
        crate::scripthash_head::remove_ingest_files(&p)?;
        self.maybe_compact_sealed_ovf()?;
        Ok(())
    }

    #[doc(hidden)]
    pub const SEALED_OVF_COMPACT_FILES: usize = 8;

    #[doc(hidden)]
    pub fn maybe_compact_sealed_ovf(&self) -> Result<(), StoreError> {
        if self.ovf_l1.lock().unwrap().is_some() {
            let n = self.sealed_ovf.lock().unwrap().len();
            if n >= Self::SEALED_OVF_COMPACT_FILES {
                self.warn_l1_frozen();
            }
            return Ok(());
        }
        // The merged file keeps no keys, so a shard packed later could not
        // clear its rows there. The sealed files wait for the cold pack.
        let cold = self
            .store_dir
            .join(crate::scripthash_materialize::UNSORTED_SHARD_DIR);
        let packing = cold.try_exists().map_err(|e| StoreError::io(&cold, e))?;
        if packing && !self.unsealed_main_shards().is_empty() {
            return Ok(());
        }
        let n = self.sealed_ovf.lock().unwrap().len();
        if n >= Self::SEALED_OVF_COMPACT_FILES {
            self.compact_sealed_ovf()?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn warn_l1_frozen(&self) {
        if self
            .l1_frozen_warned
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            rbitcoin_log::warn!("store: {SH_L1_FROZEN_WARN}");
        }
    }

    /// K-way merge of sealed global ovf heads. Body offs unchanged. Install L1
    /// before dropping L0 so locate_head never sees both empty.
    pub fn compact_sealed_ovf(&self) -> Result<(), StoreError> {
        if self.ovf_l1.lock().unwrap().is_some() {
            self.warn_l1_frozen();
            return Ok(());
        }
        let mut recs: Vec<(crate::scripthash_layout::ShHeadKey, u64)> = Vec::new();
        let old_paths: Vec<PathBuf> = {
            let g = self.sealed_ovf.lock().unwrap();
            if g.len() < 2 {
                return Ok(());
            }
            for h in g.iter() {
                h.for_each_occupied(|k, v| {
                    recs.push((k, pack8(&v)?));
                    Ok(())
                })?;
            }
            g.iter().map(|h| h.path().to_path_buf()).collect()
        };
        recs.sort_unstable_by_key(|a| a.0);
        for w in recs.windows(2) {
            if w[1].0 == w[0].0 {
                return Err(StoreError::Corrupt(
                    "invariant: sealed ovf compact saw a dual-home key",
                ));
            }
        }
        let path = sealed_ovf_path(&self.store_dir, next_sealed_ovf_id(&self.store_dir)?);
        let head = MphfHead::write_pack8(&path, &recs)?;
        // BDZ peeled on these keyed u64s, so they are pairwise distinct.
        let fuse_keys: Vec<u64> = recs.iter().map(|(k, _)| head.mix_key(k)).collect();
        let fuse = SealedFuse8::build(&fuse_keys)?;
        {
            let mut fp = path.as_os_str().to_os_string();
            fp.push(".fuse8");
            let fuse = fuse.write_then_map(&PathBuf::from(fp))?;
            *self.ovf_l1.lock().unwrap() = Some(OvfL1 { head, fuse });
        }
        let old = {
            let mut g = self.sealed_ovf.lock().unwrap();
            std::mem::take(&mut *g)
        };
        drop(old);
        for p in old_paths {
            let _ = std::fs::remove_file(&p);
            let mut idx = p.as_os_str().to_os_string();
            idx.push(".idx");
            let _ = std::fs::remove_file(idx);
            let mut fuse = p.as_os_str().to_os_string();
            fuse.push(".fuse8");
            let _ = std::fs::remove_file(fuse);
        }
        Ok(())
    }

    /// ≈1M create rows: materialize flushes each head shard after its bucket.
    pub const LARGE_BATCH_ROWS: u64 = 1_000_000;

    #[doc(hidden)]
    pub fn collect_entries_from(
        &self,
        body: &TableFile,
        val: &ShHeadValue,
    ) -> Result<Vec<Fk>, StoreError> {
        match val {
            ShHeadValue::Empty => Ok(Vec::new()),
            ShHeadValue::Inline { .. } => Ok(val.inline_fks()),
            ShHeadValue::Slab { class, off, used } => {
                let got = self.read_slab(body, *class, *off)?;
                if got.len() != *used as usize {
                    return Err(StoreError::Corrupt(
                        "invariant: scripthash slab used != decoded fk count",
                    ));
                }
                Ok(got)
            }
            ShHeadValue::Extent { last_page } => collect_extent_then_tail(body, *last_page),
        }
    }

    /// Every entry of `val` at or above `min`, and maybe some below it. An
    /// extent reads only the pages that takes, so replaying a block costs the
    /// same for a key with a million creates. Pages that do not read that way
    /// go to [`Self::collect_entries_from`], whose error is the one to report.
    fn entries_reaching(
        &self,
        body: &TableFile,
        val: &ShHeadValue,
        min: u64,
    ) -> Result<Vec<Fk>, StoreError> {
        if let ShHeadValue::Extent { last_page } = val {
            match collect_extent_from(body, *last_page, min) {
                Ok(Some(fks)) => return Ok(fks),
                Ok(None) | Err(StoreError::Corrupt(_)) => {}
                Err(e) => return Err(e),
            }
        }
        self.collect_entries_from(body, val)
    }

    /// Pack `live` into a new inline, slab, or extent. Does not free `old`
    /// and does not publish the head. The caller writes the head, then frees.
    #[doc(hidden)]
    pub fn rewrite_entries_for_key(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        live: &[Fk],
    ) -> Result<(ShHeadValue, StagedSlabs, bool), StoreError> {
        if live.is_empty() {
            return Ok((ShHeadValue::Empty, StagedSlabs::default(), false));
        }
        for w in live.windows(2) {
            if w[1].0 <= w[0].0 {
                return Err(StoreError::Corrupt(
                    "invariant: scripthash rewrite create_fks not strictly increasing",
                ));
            }
        }
        let mut staged = StagedSlabs::default();
        let free_before = alloc.free_head;
        let val = self.pack_entries(body, alloc, live, false, &mut staged)?;
        let popped = alloc.free_head != free_before;
        Ok((val, staged, popped))
    }

    /// Append strictly increasing `new_ents` (all already `> durable max`) without
    /// walking the full page chain. Body I/O: fill last page + optional new pages.
    #[doc(hidden)]
    pub fn append_sorted_creates(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        old: &ShHeadValue,
        new_ents: &[Fk],
        staged: &mut StagedSlabs,
    ) -> Result<ShHeadValue, StoreError> {
        if new_ents.is_empty() {
            return Ok(old.clone());
        }
        for w in new_ents.windows(2) {
            if w[1].0 <= w[0].0 {
                return Err(StoreError::Corrupt(
                    "invariant: scripthash append batch create_fks not strictly increasing",
                ));
            }
        }
        alloc.live_count = alloc.live_count.saturating_add(new_ents.len() as u64);

        match old {
            ShHeadValue::Empty => self.pack_entries(body, alloc, new_ents, true, staged),
            ShHeadValue::Inline { .. } => {
                let mut live = old.inline_entries().to_vec();
                live.extend_from_slice(new_ents);
                self.pack_entries(body, alloc, &live, true, staged)
            }
            ShHeadValue::Slab { class, off, .. } => {
                let mut live = self.read_slab(body, *class, *off)?;
                if let (Some(last), Some(first_new)) = (live.last(), new_ents.first()) {
                    if first_new.0 <= last.0 {
                        return Err(StoreError::Corrupt(
                            "invariant: scripthash slab append create_fk not strictly increasing",
                        ));
                    }
                }
                live.extend_from_slice(new_ents);
                let new_val = self.pack_entries_reuse(
                    body,
                    alloc,
                    &live,
                    true,
                    Some((*class, *off)),
                    staged,
                )?;
                if !matches!(
                    &new_val,
                    ShHeadValue::Slab {
                        class: nc,
                        off: no,
                        ..
                    } if *nc == *class && *no == *off
                ) {
                    staged.free(*class, *off);
                }
                Ok(new_val)
            }
            ShHeadValue::Extent { last_page } => {
                let last =
                    self.append_fks_to_pages(body, alloc, *last_page, new_ents, staged, None)?;
                Ok(ShHeadValue::extent(last))
            }
        }
    }

    /// Pack `live` into inline / slab / megakey pages. `slack` picks a class
    /// with a spare slot on tip grow; cold pack uses exact class.
    #[doc(hidden)]
    pub fn pack_entries(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        live: &[Fk],
        slack: bool,
        staged: &mut StagedSlabs,
    ) -> Result<ShHeadValue, StoreError> {
        self.pack_entries_reuse(body, alloc, live, slack, None, staged)
    }

    #[doc(hidden)]
    pub fn pack_entries_reuse(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        live: &[Fk],
        slack: bool,
        reuse: Option<(u8, u64)>,
        staged: &mut StagedSlabs,
    ) -> Result<ShHeadValue, StoreError> {
        let n = live.len() as u32;
        if n == 0 {
            return Ok(ShHeadValue::Empty);
        }
        if n <= SH_INLINE_CAP as u32 {
            return Ok(ShHeadValue::inline_one(live[0]));
        }
        if n >= SH_MEGAKEY_MIN_FKS {
            let last = self.write_new_page_chain(body, alloc, live, staged, None)?;
            return Ok(ShHeadValue::extent(last));
        }
        let mut raw = [0u64; SH_MEGAKEY_MIN_FKS as usize - 1];
        for (i, fk) in live.iter().enumerate() {
            raw[i] = fk.0;
        }
        let mut payload = [0u8; 2048];
        let packed_len = encode_slab_payload_into(&mut payload, &raw[..n as usize])?;
        let class = match Self::slab_class_fitting(n, packed_len, slack) {
            Some(c) => c,
            None => {
                let last = self.write_new_page_chain(body, alloc, live, staged, None)?;
                return Ok(ShHeadValue::extent(last));
            }
        };
        let cap = slab_bytes(class) as usize;
        if packed_len > cap {
            return Err(StoreError::Corrupt(
                "invariant: scripthash slab payload exceeds class bytes",
            ));
        }
        let off = if let Some((rc, ro)) = reuse {
            if rc == class {
                ro
            } else {
                self.alloc_slab(body, alloc, class, &mut staged.gaps)?
            }
        } else {
            self.alloc_slab(body, alloc, class, &mut staged.gaps)?
        };
        let mut buf = [0u8; 2048];
        buf[..packed_len].copy_from_slice(&payload[..packed_len]);
        staged.write(off, &buf[..cap]);
        Ok(ShHeadValue::slab(class, n as u16, off))
    }

    #[doc(hidden)]
    pub fn slab_class_fitting(n: u32, packed_len: usize, slack: bool) -> Option<u8> {
        if slack {
            let start = slab_class_for_n_fks_with_slack(n)?;
            return (start..=SH_MAX_SLAB_CLASS).find(|&c| slab_bytes(c) as usize >= packed_len);
        }
        slab_class_for_packed_len(packed_len)
    }

    #[doc(hidden)]
    pub fn read_slab(&self, body: &TableFile, class: u8, off: u64) -> Result<Vec<Fk>, StoreError> {
        if class > SH_MAX_SLAB_CLASS {
            return Err(StoreError::Corrupt("scripthash slab class overflow"));
        }
        let need = slab_bytes(class) as usize;
        let mut stack = [0u8; 2048];
        if need > stack.len() {
            return Err(StoreError::Corrupt("scripthash slab class overflow"));
        }
        let buf = &mut stack[..need];
        body.read_at(off, buf)?;
        let mut out = Vec::new();
        decode_slab_payload_into(buf, &mut out)?;
        Ok(out)
    }

    #[doc(hidden)]
    pub fn write_new_page_chain(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        live: &[Fk],
        staged: &mut StagedSlabs,
        history: Option<(&ShHistoryStats, u32)>,
    ) -> Result<u64, StoreError> {
        if live.is_empty() {
            return Err(StoreError::Corrupt("scripthash empty page chain"));
        }
        let creates = if let Some((stats, creates)) = history {
            check_history_rows(live, stats, creates)?;
            creates
        } else {
            live.len() as u32
        };
        let chunks = match history {
            Some(_) => sh_page_chunk_ranges_history(live)?,
            None => sh_page_chunk_ranges(live)?,
        };
        let n_pages = chunks.len();
        let base = self.alloc_extent(body, alloc, n_pages, &mut staged.gaps)?;
        let mut page = [0u8; SH_PAGE_SIZE];
        for (pi, &(start, end)) in chunks.iter().enumerate() {
            let off = base.saturating_add((pi as u64).saturating_mul(SH_PAGE_SIZE as u64));
            let raw: Vec<u64> = live[start..end].iter().map(|fk| fk.0).collect();
            if pi + 1 == n_pages {
                if let Some((stats, _)) = history {
                    sh_page_pack_history_last_fks(&mut page, &raw, base, n_pages as u32, 0, stats)?;
                } else {
                    sh_page_pack_extent_last_fks(&mut page, &raw, base, n_pages as u32, 0)?;
                }
                sh_page_set_extent_creates(&mut page, creates);
            } else {
                let next = off.saturating_add(SH_PAGE_SIZE as u64);
                sh_page_pack_fks(&mut page, &raw, next)?;
            }
            staged.write(off, &page);
        }
        Ok(base.saturating_add(((n_pages - 1) as u64).saturating_mul(SH_PAGE_SIZE as u64)))
    }

    /// Append `tail` FKs onto an existing chain ending at `last_page`.
    ///
    /// The last page is ver=2 or ver=3 with no successor. A zero creates
    /// counter is recounted from the pages. A ver=1 tail is not produced
    /// here: the extent check already rejected it. A ver=3 page that overflows
    /// stays ver=3: the new last page carries the same sums and one more row.
    /// `added` is `(new create rows, output-total delta)` for a ver=3 tail.
    /// Create-only appends pass `None`. A history tail without `added` stops.
    #[doc(hidden)]
    pub fn append_fks_to_pages(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        last_page: u64,
        tail: &[Fk],
        staged: &mut StagedSlabs,
        added: Option<(u32, ShStatDelta)>,
    ) -> Result<u64, StoreError> {
        if tail.is_empty() {
            return Ok(last_page);
        }
        let mut cur = self.read_append_tail(body, last_page, tail, added)?;
        let mut last = last_page;
        for fk in tail {
            if !sh_page_try_append(&mut cur.page, *fk)? {
                last = self.spill_one_fk(body, alloc, staged, &mut cur, last, *fk)?;
            } else if !cur.history && cur.creates > 0 {
                cur.creates = cur.creates.saturating_add(1);
            }
        }
        stamp_appended_tail(&mut cur)?;
        staged.write(last, &cur.page);
        Ok(last)
    }

    /// Read the tail and prove a history delta before any page is allocated.
    fn read_append_tail(
        &self,
        body: &TableFile,
        last_page: u64,
        tail: &[Fk],
        added: Option<(u32, ShStatDelta)>,
    ) -> Result<AppendCursor, StoreError> {
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut page)?;
        let Some((base, n)) = sh_page_extent(&page)? else {
            return Err(StoreError::Corrupt("scripthash extent last page not ver=2"));
        };
        // A low freelist tail and an inflated extent_n both sit below the
        // stamped geometric end. The tail is the page marked last.
        if !sh_page_is_last(&page)? {
            return Err(StoreError::Corrupt(
                "scripthash extent last page is not the extent tail",
            ));
        }
        let (history, creates, delta) = match (sh_page_history_stats(&page), added) {
            (Some(_), None) => return Err(StoreError::Corrupt(SH_HISTORY_APPEND_NEEDS_DELTA)),
            (None, Some(_)) => {
                return Err(StoreError::Corrupt(
                    "scripthash history delta on a create-only extent",
                ))
            }
            (Some(stats), Some((new_creates, delta))) => {
                let creates = prove_history_append(
                    &stats,
                    sh_page_extent_creates(&page),
                    tail,
                    new_creates,
                    &delta,
                )?;
                (true, creates, Some(delta))
            }
            (None, None) => {
                let mut creates = sh_page_extent_creates(&page);
                if creates == 0 {
                    let existing =
                        self.collect_entries_from(body, &ShHeadValue::extent(last_page))?;
                    creates = u32::try_from(existing.len()).unwrap_or(u32::MAX);
                }
                (false, creates, None)
            }
        };
        Ok(AppendCursor {
            page,
            base,
            n,
            history,
            creates,
            delta,
        })
    }

    /// The tail page is full. Link it and pack `fk` onto a new last page.
    fn spill_one_fk(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        staged: &mut StagedSlabs,
        cur: &mut AppendCursor,
        last: u64,
        fk: Fk,
    ) -> Result<u64, StoreError> {
        // A full page is unchanged when try_append returns false, so these
        // are the stats the new last page must carry.
        let carried = sh_page_history_stats(&cur.page);
        let previous = cur.page;
        let new_off = self.alloc_page(body, alloc, &mut staged.gaps)?;
        sh_page_set_next(&mut cur.page, new_off)?;
        staged.write(last, &cur.page);
        // The new page joins the extent only when it follows the extent's
        // own last page. A page after a linked tail stays a tail page even
        // when it lands at `base + n*4096` (a freed page there, or the bump):
        // growing extent_n then would count it as extent page n while page
        // n-1 still links to the tail.
        let extent_last = cur
            .base
            .saturating_add(u64::from(cur.n.saturating_sub(1)) * SH_PAGE_SIZE as u64);
        let glued = last == extent_last
            && new_off
                == cur
                    .base
                    .saturating_add(u64::from(cur.n) * SH_PAGE_SIZE as u64);
        cur.n = if glued {
            cur.n.saturating_add(1)
        } else {
            cur.n
        };
        if let Some(mut stats) = carried {
            stats.tx_count = stats
                .tx_count
                .checked_add(1)
                .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
            sh_page_pack_history_last_fks(&mut cur.page, &[fk.0], cur.base, cur.n, 0, &stats)?;
            sh_page_carry_checkpoint(&mut cur.page, &previous, last);
        } else {
            sh_page_pack_extent_last_fks(&mut cur.page, &[fk.0], cur.base, cur.n, 0)?;
        }
        if !cur.history && cur.creates > 0 {
            cur.creates = cur.creates.saturating_add(1);
            sh_page_set_extent_creates(&mut cur.page, cur.creates);
        }
        Ok(new_off)
    }

    /// Replace `key` with a `ver=3` history list and optional UTXO checkpoint.
    ///
    /// New pages land, the head swings, then the old body is freed.
    /// `stats.tx_count` is `fks.len()`. `creates` is the create-row count at
    /// byte 20, which can be smaller than the list.
    pub fn install_history(
        &self,
        key: &[u8; 32],
        fks: &[Fk],
        creates: u32,
        stats: &ShHistoryStats,
        ckpt: Option<&UtxoInstallCkpt>,
    ) -> Result<(), StoreError> {
        self.install_history_around(key, fks, creates, stats, ckpt, &mut |publish| publish())
    }

    /// [`Self::install_history`]. `around_head` runs only while the new head
    /// word becomes visible.
    #[doc(hidden)]
    pub fn install_history_around(
        &self,
        key: &[u8; 32],
        fks: &[Fk],
        creates: u32,
        stats: &ShHistoryStats,
        ckpt: Option<&UtxoInstallCkpt>,
        around_head: &mut AroundHead<'_>,
    ) -> Result<(), StoreError> {
        let item = HistoryInstallItem {
            key,
            fks,
            creates,
            stats,
            ckpt,
        };
        self.install_history_batch_around(&[item], around_head)
    }

    /// Install a batch of `ver=3` history lists and optional UTXO checkpoints
    /// under a single `dirty` sync barrier.
    ///
    /// Conservatively requires `items.len()` to fit in one ingest table
    /// (including keys already in `main` or sealed overflow) so the batch
    /// never triggers a mid-batch seal. Callers should chunk large upgrades.
    pub fn install_history_batch(
        &self,
        items: &[HistoryInstallItem<'_>],
    ) -> Result<(), StoreError> {
        self.install_history_batch_around(items, &mut |publish| publish())
    }

    fn install_history_batch_around(
        &self,
        items: &[HistoryInstallItem<'_>],
        around_head: &mut AroundHead<'_>,
    ) -> Result<(), StoreError> {
        if items.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::with_capacity(items.len());
        for item in items {
            if !seen.insert(item.key) {
                return Err(StoreError::Corrupt(
                    "duplicate key in history install batch",
                ));
            }
            check_history_rows(item.fks, item.stats, item.creates)?;
            if let Some(c) = item.ckpt {
                validate_utxo_install_ckpt(c)?;
            }
            let already = self.history_stats(item.key)?.is_some();
            if !already && (item.fks.len() as u32) < SH_MEGAKEY_MIN_FKS {
                return Err(StoreError::Corrupt(
                    "scripthash history list is below the extent floor",
                ));
            }
        }
        self.ensure_utxo_side()?;
        // Seal before naming any home so the old value is not left in the
        // sealed file while its pages are freed.
        if self.ingest_room() < items.len() as u64 {
            self.seal_ingest()?;
        }
        if self.ingest_room() < items.len() as u64 {
            return Err(StoreError::Corrupt(
                "scripthash history batch exceeds ingest capacity",
            ));
        }
        let scope = self.dirty.lock_read();
        let mut batch = IngestBatch::default();
        let mut retired_body: Vec<(usize, Vec<(u8, u64)>)> = Vec::with_capacity(items.len());
        let mut retired_packs: Vec<(Option<RetiredUtxoSlab>, Option<&UtxoInstallCkpt>)> =
            Vec::with_capacity(items.len());
        for item in items {
            let staged = match self.stage_history_item(&mut batch, item) {
                Ok(s) => s,
                Err(e) => {
                    self.hold_moved_or_restore(&scope, batch.alloc_moved, &batch.snaps);
                    return Err(e);
                }
            };
            retired_body.push((staged.body_id, staged.old_slabs));
            retired_packs.push((staged.old_pack, item.ckpt));
        }
        let gen = self.commit_staged_batch_around(&scope, &batch, false, around_head)?;
        drop(scope);
        if history_install_clear_fault() {
            let _ = self.hold_dirty();
            return Err(StoreError::Corrupt("injected history install clear"));
        }
        self.clear_published(gen)?;
        for (body_id, old_slabs) in &retired_body {
            self.enqueue_retired(*body_id, false, old_slabs);
        }
        for (old_pack, ckpt) in retired_packs {
            self.retire_replaced_pack(old_pack, ckpt);
        }
        Ok(())
    }

    fn stage_history_item<'a>(
        &'a self,
        batch: &mut IngestBatch<'a>,
        item: &HistoryInstallItem<'_>,
    ) -> Result<StagedHistoryItem, StoreError> {
        let (cur, kh) = match self.locate_head(item.key)? {
            Some((val, home)) => (val, KeyHome::from(home)),
            None => (ShHeadValue::Empty, KeyHome::Absent),
        };
        let body = self.body_for(item.key, kh);
        let alloc_mu = self.alloc_for(item.key, kh);
        let body_id = std::ptr::from_ref(body) as usize;
        let stage = batch.stages.entry(body_id).or_insert_with(|| BodyStage {
            body,
            alloc: alloc_mu,
            slabs: StagedSlabs::default(),
            popped: false,
        });
        let mut alloc = alloc_mu.lock().unwrap();
        remember_alloc(&mut batch.snaps, alloc_mu, &alloc);
        let free_before = alloc.free_head;
        let bump_before = alloc.bump;
        let live_before = alloc.live_count;
        let saved = *alloc;
        let old_n = self.stored_row_count(body, &cur)?;
        adjust_live(&mut alloc.live_count, old_n, item.fks.len() as u64);
        let last = self
            .write_new_page_chain(
                body,
                &mut alloc,
                item.fks,
                &mut stage.slabs,
                Some((item.stats, item.creates)),
            )
            .map_err(|err| Self::undo_alloc(&mut alloc, saved, err))?;
        if let Some(ckpt) = item.ckpt {
            stamp_staged_checkpoint(&mut stage.slabs, item.fks, last, ckpt)
                .map_err(|err| Self::undo_alloc(&mut alloc, saved, err))?;
        }
        let old_slabs = Self::collect_old_slabs(body, &cur)
            .map_err(|err| Self::undo_alloc(&mut alloc, saved, err))?;
        let old_pack = self
            .checkpoint_slab_at(body, &cur)
            .map_err(|err| Self::undo_alloc(&mut alloc, saved, err))?;
        if alloc.bump != bump_before
            || alloc.live_count != live_before
            || alloc.free_head != free_before
        {
            batch.alloc_moved = true;
        }
        stage.popped |= alloc.free_head != free_before;
        drop(alloc);
        batch
            .head_final
            .push((*item.key, ShHeadValue::extent(last), kh));
        Ok(StagedHistoryItem {
            old_slabs,
            body_id,
            old_pack,
        })
    }

    /// Put the allocator back when a staged install step fails. The head has
    /// not moved, so the bump and the freelist must match the entry snapshot.
    fn undo_alloc<E>(alloc: &mut AllocState, saved: AllocState, err: E) -> E {
        *alloc = saved;
        err
    }

    /// A pack the new head stopped naming can be reclaimed. A pack the new
    /// checkpoint still names stays until a later publish drops it.
    fn retire_replaced_pack(&self, old: Option<RetiredUtxoSlab>, ckpt: Option<&UtxoInstallCkpt>) {
        let Some(pack) = old else {
            return;
        };
        if ckpt.is_some_and(|stamp| Self::stamp_names_slab(stamp.pack8, &pack)) {
            return;
        }
        self.retired_utxo.lock().unwrap().push(pack);
    }

    /// A ver=3 checkpoint slab the next publish will stop naming.
    fn checkpoint_slab_at(
        &self,
        body: &TableFile,
        cur: &ShHeadValue,
    ) -> Result<Option<RetiredUtxoSlab>, StoreError> {
        let ShHeadValue::Extent { last_page } = cur else {
            return Ok(None);
        };
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(*last_page, &mut page)?;
        if page[SH_PAGE_OFF_VER] != SH_PAGE_HISTORY_VER || sh_page_checkpoint_is_none(&page) {
            return Ok(None);
        }
        let word = u64::from_le_bytes(
            page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_OFF_UTXO_PACK8 + 8]
                .try_into()
                .unwrap(),
        );
        let ShHeadValue::Slab { class, off, .. } = unpack8(word)? else {
            return Ok(None);
        };
        Ok(Some(RetiredUtxoSlab {
            class,
            off,
            side_file: class >= SH_PAGE_SLAB_CLASS,
            body: std::ptr::from_ref(body) as usize,
            epoch: None,
        }))
    }

    fn stamp_names_slab(pack8: u64, pack: &RetiredUtxoSlab) -> bool {
        match unpack8(pack8) {
            Ok(ShHeadValue::Slab { class, off, .. }) => class == pack.class && off == pack.off,
            _ => false,
        }
    }

    fn enqueue_retired(&self, body: usize, side_file: bool, slabs: &[(u8, u64)]) {
        let mut queued = self.retired_utxo.lock().unwrap();
        for &(class, off) in slabs {
            queued.push(RetiredUtxoSlab {
                class,
                off,
                side_file,
                body,
                epoch: None,
            });
        }
    }

    /// Append forward rows onto a history key and add `delta` to its totals.
    /// `new_creates` of those rows are creates. The rest are spend-only.
    pub fn append_history(
        &self,
        key: &[u8; 32],
        fks: &[Fk],
        new_creates: u32,
        delta: &ShStatDelta,
    ) -> Result<(), StoreError> {
        if fks.is_empty() {
            return Ok(());
        }
        check_forward_rows(fks)?;
        if u64::from(new_creates) > fks.len() as u64 {
            return Err(StoreError::Corrupt(
                "scripthash history create count exceeds the row list",
            ));
        }
        // Same as install: name the home only after a full ingest has sealed.
        if self.ingest_room() == 0 {
            self.seal_ingest()?;
        }
        let scope = self.dirty.lock_read();
        let mut batch = IngestBatch::default();
        let Some((cur, home)) = self.locate_head(key)? else {
            return Err(StoreError::Corrupt(
                "scripthash history append on a missing key",
            ));
        };
        let kh = KeyHome::from(home);
        let ShHeadValue::Extent { last_page } = cur else {
            return Err(StoreError::Corrupt(
                "scripthash history append on a key with no extent",
            ));
        };
        let body = self.body_for(key, kh);
        let max = self
            .last_create_fk_on(body, &cur)?
            .map(|fk| fk.0)
            .unwrap_or(0);
        if fks[0].0 <= max {
            return Err(StoreError::Corrupt(
                "scripthash history append is not forward",
            ));
        }
        let alloc_mu = self.alloc_for(key, kh);
        let stage = batch
            .stages
            .entry(std::ptr::from_ref(body) as usize)
            .or_insert_with(|| BodyStage {
                body,
                alloc: alloc_mu,
                slabs: StagedSlabs::default(),
                popped: false,
            });
        let mut alloc = alloc_mu.lock().unwrap();
        remember_alloc(&mut batch.snaps, alloc_mu, &alloc);
        let free_before = alloc.free_head;
        let bump_before = alloc.bump;
        let live_before = alloc.live_count;
        let saved = *alloc;
        alloc.live_count = alloc.live_count.saturating_add(fks.len() as u64);
        let last = match self.append_fks_to_pages(
            body,
            &mut alloc,
            last_page,
            fks,
            &mut stage.slabs,
            Some((new_creates, *delta)),
        ) {
            Ok(last) => last,
            Err(e) => {
                *alloc = saved;
                return Err(e);
            }
        };
        if alloc.bump != bump_before
            || alloc.live_count != live_before
            || alloc.free_head != free_before
        {
            batch.alloc_moved = true;
        }
        stage.popped |= alloc.free_head != free_before;
        drop(alloc);
        batch.head_final.push((*key, ShHeadValue::extent(last), kh));
        let gen = self.commit_staged_batch(&scope, &batch, false)?;
        drop(scope);
        self.clear_published(gen)
    }

    /// Number of linked tail pages past `key`'s contiguous extent run.
    pub fn extent_tail_page_count(&self, key: &[u8; 32]) -> Result<u32, StoreError> {
        Ok(self
            .open_extent_span(key)?
            .map_or(0, |span| span.tail_page_count()))
    }

    /// Last-page stats when `key` is a history extent.
    pub fn history_stats(&self, key: &[u8; 32]) -> Result<Option<ShHistoryStats>, StoreError> {
        if history_stats_fault() {
            return Err(StoreError::Corrupt("scripthash history page unreadable"));
        }
        let Some((ShHeadValue::Extent { last_page }, home)) = self.locate_head(key)? else {
            return Ok(None);
        };
        let body = self.body_for(key, KeyHome::from(home));
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut page)?;
        Ok(sh_page_history_stats(sh_page_as_array(&page)?))
    }

    fn clear_published(&self, gen: u64) -> Result<(), StoreError> {
        if let Err(e) = self.dirty.clear_if_unchanged(&self.store_dir, gen, false) {
            let _ = self.hold_dirty();
            return Err(e);
        }
        Ok(())
    }

    fn stored_row_count(&self, body: &TableFile, cur: &ShHeadValue) -> Result<u64, StoreError> {
        match cur {
            ShHeadValue::Empty => Ok(0),
            ShHeadValue::Inline { .. } => Ok(cur.inline_fks().len() as u64),
            ShHeadValue::Slab { used, .. } => Ok(u64::from(*used)),
            ShHeadValue::Extent { last_page } => {
                let mut page = [0u8; SH_PAGE_SIZE];
                body.read_at(*last_page, &mut page)?;
                let page = sh_page_as_array(&page)?;
                if let Some(stats) = sh_page_history_stats(page) {
                    return Ok(u64::from(stats.tx_count));
                }
                let creates = sh_page_extent_creates(page);
                if creates > 0 {
                    return Ok(u64::from(creates));
                }
                Ok(self.collect_entries_from(body, cur)?.len() as u64)
            }
        }
    }

    #[doc(hidden)]
    pub fn alloc_page(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        gaps: &mut Vec<(u8, u64)>,
    ) -> Result<u64, StoreError> {
        self.alloc_slab(body, alloc, SH_PAGE_SLAB_CLASS, gaps)
    }

    #[doc(hidden)]
    ///
    /// An alignment gap goes to `gaps`, not the file. The caller pushes those
    /// links and publishes the bump inside its armed commit.
    pub fn alloc_extent(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        n_pages: usize,
        gaps: &mut Vec<(u8, u64)>,
    ) -> Result<u64, StoreError> {
        if n_pages == 0 {
            return Err(StoreError::Corrupt("scripthash empty extent"));
        }
        let mut off = alloc.bump;
        let aligned = (off + 4095) & !4095;
        if aligned != off {
            gaps.extend(gap_chunks(off, aligned));
            alloc.bump = aligned;
            off = aligned;
        }
        let need = (n_pages as u64).saturating_mul(SH_PAGE_SIZE as u64);
        alloc.bump = alloc.bump.saturating_add(need);
        body.ensure_capacity(alloc.bump)?;
        Ok(off)
    }

    #[doc(hidden)]
    ///
    /// An alignment gap goes to `gaps`, not the file, as in
    /// [`Self::alloc_extent`].
    pub fn alloc_slab(
        &self,
        body: &TableFile,
        alloc: &mut AllocState,
        class: u8,
        gaps: &mut Vec<(u8, u64)>,
    ) -> Result<u64, StoreError> {
        alloc_slab_in(body, alloc, class, gaps)
    }

    /// Write `fks` into a fresh class `8..=24` slab in [`SH_UTXO_FILE`].
    ///
    /// The payload is [`encode_fk_delta_stream_into`] with no `u16` prefix.
    /// The pack word stores [`SH_UTXO_SIDE_USED`]; `ckpt_len` is the count.
    #[doc(hidden)]
    pub fn write_utxo_side_pack(&self, fks: &[u64]) -> Result<UtxoSidePack, StoreError> {
        if fks.is_empty() {
            return Err(StoreError::Corrupt("scripthash utxo side pack empty"));
        }
        let ckpt_len = u32::try_from(fks.len())
            .map_err(|_| StoreError::Corrupt("scripthash utxo pack exceeds class 24"))?;
        let mut scratch = vec![0u8; fks.len().saturating_mul(10).max(1)];
        let packed_len = encode_fk_delta_stream_into(&mut scratch, fks)?;
        let class = utxo_side_class(packed_len)
            .ok_or(StoreError::Corrupt("scripthash utxo pack exceeds class 24"))?;
        self.with_utxo_side(true, |file, alloc| {
            let mut gaps = Vec::new();
            let off = self.alloc_slab(file, alloc, class, &mut gaps)?;
            let need = slab_bytes(class) as usize;
            let mut buf = vec![0u8; need];
            buf[..packed_len].copy_from_slice(&scratch[..packed_len]);
            let mut batch = file.batch();
            batch.write_unnamed(off, &buf)?;
            for (gap_class, gap_off) in gaps {
                self.free_slab(&mut batch, alloc, gap_class, gap_off)?;
            }
            batch.reserve(alloc.bump)?;
            batch.sync()?.publish_len()?;
            alloc.live_count = alloc.live_count.saturating_add(1);
            write_alloc_header_no_links(file, alloc)?;
            file.flush()?;
            let pack8 = pack8(&ShHeadValue::slab(class, SH_UTXO_SIDE_USED, off))?;
            Ok(UtxoSidePack {
                class,
                off,
                ckpt_len,
                pack8,
            })
        })
    }

    /// Read a class `8..=24` slab. A decoded count other than `ckpt_len` is
    /// `Corrupt` for this read.
    #[doc(hidden)]
    pub fn read_utxo_side_pack(
        &self,
        class: u8,
        off: u64,
        ckpt_len: u32,
    ) -> Result<Vec<Fk>, StoreError> {
        if !(SH_PAGE_SLAB_CLASS..=SH_MAX_CLASS).contains(&class) || ckpt_len == 0 {
            return Err(StoreError::Corrupt("scripthash utxo side class"));
        }
        let cap = slab_bytes(class);
        if u64::from(ckpt_len) > cap || off < SH_PREFIX_PAGE as u64 {
            return Err(StoreError::Corrupt("scripthash utxo ckpt_len exceeds slab"));
        }
        self.with_utxo_side(false, |file, _alloc| {
            let mut buf = vec![0u8; cap as usize];
            file.read_at(off, &mut buf)?;
            let mut out = Vec::new();
            decode_fk_delta_stream_into(&buf, ckpt_len as usize, &mut out)?;
            if out.len() != ckpt_len as usize {
                return Err(StoreError::Corrupt("scripthash utxo decoded count"));
            }
            Ok(out)
        })
    }

    fn with_utxo_side<R>(
        &self,
        create: bool,
        f: impl FnOnce(&TableFile, &mut AllocState) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let mut slot = self.utxo_side.lock().unwrap();
        if slot.is_none() {
            *slot = Some(self.load_utxo_side(create)?);
        }
        let Some(side) = slot.as_mut() else {
            return Err(StoreError::Corrupt("scripthash utxo side file missing"));
        };
        f(&side.file, &mut side.alloc)
    }

    fn load_utxo_side(&self, create: bool) -> Result<UtxoSideFile, StoreError> {
        let path = self.store_dir.join(SH_UTXO_FILE);
        let len = match std::fs::metadata(&path) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(StoreError::io(&path, e)),
        };
        if len == 0 {
            if !create {
                return Err(StoreError::Corrupt("scripthash utxo side file missing"));
            }
            let tmp = self.store_dir.join(format!("{SH_UTXO_FILE}.tmp"));
            if tmp.exists() {
                std::fs::remove_file(&tmp).map_err(|e| StoreError::io(&tmp, e))?;
            }
            let tmp_file = TableFile::create(&tmp, TableKind::ScriptHash)?;
            sh_set_body_grow(&tmp_file);
            init_empty_body(&tmp_file)?;
            tmp_file
                .into_staged()?
                .rename(&path)
                .map_err(|e| StoreError::io(&path, e))?
                .sync_dir()
                .map_err(|e| StoreError::io(&self.store_dir, e))?;
            let file = TableFile::open(&path, TableKind::ScriptHash)?;
            sh_set_body_grow(&file);
            let (alloc, _) = read_alloc_header(&file)?;
            return Ok(UtxoSideFile { file, alloc });
        }
        let file = TableFile::open(&path, TableKind::ScriptHash)?;
        sh_set_body_grow(&file);
        let (alloc, _) = open_alloc_header(&self.store_dir, &file)?;
        Ok(UtxoSideFile { file, alloc })
    }

    /// Drop a pack that has left the track band. A `NONE` key stays `NONE`;
    /// re-seed is a later walk. Returns whether this call stamped `NONE`.
    #[doc(hidden)]
    pub fn sync_utxo_track(&self, key: &[u8; 32], track_max: u32) -> Result<bool, StoreError> {
        let Some(stats) = self.history_stats(key)? else {
            return Ok(false);
        };
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut buf)?;
        let page = sh_page_as_array(&buf)?;
        let height = u32::from_le_bytes(
            page[SH_PAGE_OFF_UTXO_CKPT_HEIGHT..SH_PAGE_OFF_UTXO_CKPT_HEIGHT + 4]
                .try_into()
                .unwrap(),
        );
        if height == u32::MAX {
            return Ok(false);
        }
        let live = stats.funded_txo_count.saturating_sub(stats.spent_txo_count);
        if utxo_track_keeps_pack(true, live, stats.tx_count, track_max) {
            return Ok(false);
        }
        self.replace_utxo_checkpoint(key, &[], 0, u32::MAX, 0)?;
        Ok(true)
    }

    /// `u32::MAX` when the key has no checkpoint.
    #[doc(hidden)]
    pub fn utxo_ckpt_height(&self, key: &[u8; 32]) -> Result<u32, StoreError> {
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut buf)?;
        let page = sh_page_as_array(&buf)?;
        Ok(u32::from_le_bytes(
            page[SH_PAGE_OFF_UTXO_CKPT_HEIGHT..SH_PAGE_OFF_UTXO_CKPT_HEIGHT + 4]
                .try_into()
                .unwrap(),
        ))
    }

    /// Checkpoint words on the last history page.
    #[doc(hidden)]
    pub fn utxo_ckpt_stamp(&self, key: &[u8; 32]) -> Result<UtxoCkptStamp, StoreError> {
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut buf)?;
        let page = sh_page_as_array(&buf)?;
        let word = |off: usize| u64::from_le_bytes(page[off..off + 8].try_into().unwrap());
        let word32 = |off: usize| u32::from_le_bytes(page[off..off + 4].try_into().unwrap());
        Ok(UtxoCkptStamp {
            pack8: word(SH_PAGE_OFF_UTXO_PACK8),
            height: word32(SH_PAGE_OFF_UTXO_CKPT_HEIGHT),
            fk: word(SH_PAGE_OFF_UTXO_CKPT_FK),
            page: word(SH_PAGE_OFF_UTXO_CKPT_PAGE),
            rows: word32(SH_PAGE_OFF_UTXO_CKPT_ROWS),
            len: word32(SH_PAGE_OFF_UTXO_CKPT_LEN),
        })
    }

    /// History fks strictly above `ckpt_fk`.
    ///
    /// `page_off == 0` means the last page. A non-`NONE` checkpoint whose
    /// `ckpt_fk` is 0, or whose stored page does not contain `ckpt_fk`, walks
    /// from the first page and sets `stale_page`. `None` when that walk cannot
    /// read a page, including a zero `ckpt_fk` whose first page does not decode.
    #[doc(hidden)]
    pub fn utxo_tail_fks(
        &self,
        key: &[u8; 32],
        ckpt_fk: u64,
        page_off: u64,
    ) -> Result<Option<UtxoTailRead>, StoreError> {
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(body, last_page, &mut buf)?;
        let last = sh_page_as_array(&buf)?;
        let first = sh_page_first_off(last).unwrap_or(0);
        let chain_start = if first == 0 { last_page } else { first };
        if ckpt_fk == 0 {
            let Some(fks) = collect_tail_from(body, chain_start, last_page, 0, false)? else {
                return Ok(None);
            };
            let expected = if chain_start == last_page {
                0
            } else {
                chain_start
            };
            return Ok(Some(UtxoTailRead {
                fks,
                stale_page: page_off != expected,
            }));
        }
        let named = if page_off == 0 { last_page } else { page_off };
        if let Some(fks) = collect_tail_from(body, named, last_page, ckpt_fk, true)? {
            return Ok(Some(UtxoTailRead {
                fks,
                stale_page: false,
            }));
        }
        if let Some(off) = self.extent_off_holding_fk(key, ckpt_fk)? {
            if let Some(fks) = collect_tail_from(body, off, last_page, ckpt_fk, true)? {
                return Ok(Some(UtxoTailRead {
                    fks,
                    stale_page: true,
                }));
            }
        }
        if let Some(fks) = collect_tail_from(body, chain_start, last_page, ckpt_fk, false)? {
            return Ok(Some(UtxoTailRead {
                fks,
                stale_page: true,
            }));
        }
        Ok(None)
    }

    /// File offset of the contiguous-extent page whose fk range holds `ckpt_fk`.
    fn extent_off_holding_fk(
        &self,
        key: &[u8; 32],
        ckpt_fk: u64,
    ) -> Result<Option<u64>, StoreError> {
        let Some(span) = self.open_extent_span(key)? else {
            return Ok(None);
        };
        if span.page_count() == 0 {
            return Ok(None);
        }
        let Some((_, home)) = self.locate_head(key)? else {
            return Ok(None);
        };
        let body = self.body_for(key, KeyHome::from(home));
        let mut lo = 0u32;
        let mut hi = span.page_count();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let Some(off) = span.page_off(mid) else {
                return Ok(None);
            };
            let mut buf = [0u8; SH_PAGE_SIZE];
            read_sh_page_bytes(body, off, &mut buf)?;
            let page = sh_page_as_array(&buf)?;
            let mut fks = Vec::new();
            sh_page_entries_into(page, &mut fks)?;
            let Some(first) = fks.first().map(|fk| fk.0) else {
                return Ok(None);
            };
            let last = fks.last().map(|fk| fk.0).unwrap_or(first);
            if ckpt_fk < first {
                hi = mid;
            } else if ckpt_fk > last {
                lo = mid.saturating_add(1);
            } else {
                return Ok(Some(off));
            }
        }
        Ok(None)
    }

    /// `NONE` and inside the enter band. The caller queues a re-seed.
    /// This does not walk Class A.
    #[doc(hidden)]
    pub fn utxo_reseed_ready(&self, key: &[u8; 32], track_max: u32) -> Result<bool, StoreError> {
        let Some(stats) = self.history_stats(key)? else {
            return Ok(false);
        };
        if self.utxo_ckpt_height(key)? != u32::MAX {
            return Ok(false);
        }
        let live = stats.funded_txo_count.saturating_sub(stats.spent_txo_count);
        Ok(utxo_track_keeps_pack(
            false,
            live,
            stats.tx_count,
            track_max,
        ))
    }

    /// Allocate a pack slot, sync its allocator header, and set
    /// [`SH_DIRTY_NAME`]. The payload bytes stay untouched. `None` is an empty
    /// or one-fk pack: nothing to reserve. The caller writes the payload
    /// after it drops the scripthash appender.
    #[doc(hidden)]
    pub fn reserve_utxo_pack(
        &self,
        key: &[u8; 32],
        fks: &[u64],
    ) -> Result<Option<ReservedUtxo>, StoreError> {
        let (_, home, prev) = self.utxo_checkpoint_home(key)?;
        if !utxo_pack_goes_side(&prev, fks.len()) && fks.len() <= 1 {
            return Ok(None);
        }
        if fks.is_empty() {
            return Ok(None);
        }
        let kh = KeyHome::from(home);
        let ckpt_len = u32::try_from(fks.len())
            .map_err(|_| StoreError::Corrupt("scripthash utxo pack exceeds class 24"))?;
        let gen = self.mark_dirty_gen()?;
        let reserved = if utxo_pack_goes_side(&prev, fks.len()) {
            self.reserve_side_slot(fks, ckpt_len, gen)
        } else {
            self.reserve_body_slot(key, kh, fks, ckpt_len, gen)
        };
        if reserved.is_err() {
            self.dirty.hold();
        }
        reserved
    }

    /// Reserve a pack before the key's page is ver=3. `None` is an empty or
    /// one-fk pack. The payload write stays outside the appender.
    #[doc(hidden)]
    pub fn reserve_promoted_pack(
        &self,
        key: &[u8; 32],
        fks: &[u64],
    ) -> Result<Option<ReservedUtxo>, StoreError> {
        if fks.len() <= 1 {
            return Ok(None);
        }
        let Some((_, home)) = self.locate_head(key)? else {
            return Err(StoreError::Corrupt(
                "scripthash utxo checkpoint on a missing key",
            ));
        };
        let kh = KeyHome::from(home);
        let ckpt_len = u32::try_from(fks.len())
            .map_err(|_| StoreError::Corrupt("scripthash utxo pack exceeds class 24"))?;
        let gen = self.mark_dirty_gen()?;
        let reserved = if utxo_pack_goes_side(&ShHeadValue::Empty, fks.len()) {
            self.reserve_side_slot(fks, ckpt_len, gen)
        } else {
            self.reserve_body_slot(key, kh, fks, ckpt_len, gen)
        };
        if reserved.is_err() {
            self.dirty.hold();
        }
        reserved
    }

    /// Write the payload into a slot [`Self::reserve_utxo_pack`] already
    /// synced. Does not take the scripthash appender and does not hold the
    /// dirty scope.
    #[doc(hidden)]
    pub fn write_reserved_utxo(
        &self,
        key: &[u8; 32],
        slot: &ReservedUtxo,
        fks: &[u64],
    ) -> Result<(), StoreError> {
        if u32::try_from(fks.len()).ok() != Some(slot.ckpt_len) {
            return Err(StoreError::Corrupt("scripthash utxo reserve length"));
        }
        if slot.side_file {
            let mut scratch = vec![0u8; fks.len().saturating_mul(10).max(1)];
            let packed_len = encode_fk_delta_stream_into(&mut scratch, fks)?;
            let need = slab_bytes(slot.class) as usize;
            let mut buf = vec![0u8; need];
            buf[..packed_len].copy_from_slice(&scratch[..packed_len]);
            return self.with_utxo_side(false, |file, _alloc| {
                // The reserve already published a length that covers this slot.
                // Publishing the batch's sampled end would shrink a body that
                // grew during the sync.
                file.write_unnamed(slot.off, &buf)?;
                file.sync_data_only()?;
                file.flush()?;
                Ok(())
            });
        }
        let mut payload = [0u8; 2048];
        let packed_len = encode_slab_payload_into(&mut payload, fks)?;
        let Some((_, home)) = self.locate_head(key)? else {
            return Err(StoreError::Corrupt(
                "scripthash utxo checkpoint on a missing key",
            ));
        };
        let body = self.body_for(key, KeyHome::from(home));
        let need = slab_bytes(slot.class) as usize;
        let mut buf = vec![0u8; need];
        buf[..packed_len].copy_from_slice(&payload[..packed_len]);
        body.write_unnamed(slot.off, &buf)?;
        body.sync_data_only()?;
        body.flush()?;
        Ok(())
    }

    /// Put an unpublished slot on the retirement list and clear this reserve's
    /// dirty generation when it still owns the mark.
    #[doc(hidden)]
    pub fn abandon_reserved_utxo(
        &self,
        key: &[u8; 32],
        slot: &ReservedUtxo,
    ) -> Result<(), StoreError> {
        let located = self.locate_head(key)?;
        if located.is_some() || slot.side_file {
            let body = if let Some((_, home)) = located {
                std::ptr::from_ref(self.body_for(key, KeyHome::from(home))) as usize
            } else {
                0
            };
            self.retired_utxo.lock().unwrap().push(RetiredUtxoSlab {
                class: slot.class,
                off: slot.off,
                side_file: slot.side_file,
                body,
                epoch: None,
            });
        }
        self.clear_published(slot.dirty_gen)
    }

    /// Immediately reclaim a freshly allocated `scripthash.utxo` slab that no
    /// durable head ever named (e.g. a failed chunked upgrade batch).
    pub(crate) fn free_unreferenced_utxo_slab(&self, class: u8, off: u64) {
        let _ = self.free_retired_utxo(&RetiredUtxoSlab {
            class,
            off,
            side_file: true,
            body: 0,
            epoch: None,
        });
    }

    fn mark_dirty_gen(&self) -> Result<u64, StoreError> {
        let scope = self.dirty.lock_read();
        let (res, gen) = self
            .dirty
            .mark_and_run(&scope, &self.store_dir, |_mark| Ok(()));
        res?;
        Ok(gen)
    }

    fn reserve_body_slot(
        &self,
        key: &[u8; 32],
        kh: KeyHome,
        fks: &[u64],
        ckpt_len: u32,
        dirty_gen: u64,
    ) -> Result<Option<ReservedUtxo>, StoreError> {
        let mut payload = [0u8; 2048];
        let packed_len = encode_slab_payload_into(&mut payload, fks)?;
        let class = slab_class_for_packed_len(packed_len).ok_or(StoreError::Corrupt(
            "scripthash utxo body pack exceeds class 7",
        ))?;
        let off = {
            let body = self.body_for(key, kh);
            let mut alloc = self.alloc_for(key, kh).lock().unwrap();
            let mut gaps = Vec::new();
            let off = alloc_slab_in(body, &mut alloc, class, &mut gaps)?;
            sync_reserved_header(body, &mut alloc, gaps)?;
            off
        };
        let used = u16::try_from(fks.len())
            .map_err(|_| StoreError::Corrupt("scripthash utxo body pack exceeds class 7"))?;
        Ok(Some(ReservedUtxo {
            class,
            off,
            side_file: false,
            pack8: pack8(&ShHeadValue::slab(class, used, off))?,
            ckpt_len,
            dirty_gen,
        }))
    }

    fn reserve_side_slot(
        &self,
        fks: &[u64],
        ckpt_len: u32,
        dirty_gen: u64,
    ) -> Result<Option<ReservedUtxo>, StoreError> {
        let mut scratch = vec![0u8; fks.len().saturating_mul(10).max(1)];
        let packed_len = encode_fk_delta_stream_into(&mut scratch, fks)?;
        let class = utxo_side_class(packed_len)
            .ok_or(StoreError::Corrupt("scripthash utxo pack exceeds class 24"))?;
        let off = self.with_utxo_side(true, |file, alloc| {
            let mut gaps = Vec::new();
            let off = alloc_slab_in(file, alloc, class, &mut gaps)?;
            alloc.live_count = alloc.live_count.saturating_add(1);
            sync_reserved_header(file, alloc, gaps)?;
            Ok(off)
        })?;
        Ok(Some(ReservedUtxo {
            class,
            off,
            side_file: true,
            pack8: pack8(&ShHeadValue::slab(class, SH_UTXO_SIDE_USED, off))?,
            ckpt_len,
            dirty_gen,
        }))
    }

    /// Stamp a reserved pack, or an empty or one-fk word, onto the last page.
    ///
    /// `page_off` is the history page that holds `ckpt_fk`. The caller computes
    /// it, and [`utxo_install_ckpt`], before the scripthash sequence goes odd.
    #[doc(hidden)]
    pub fn publish_reserved_utxo(
        &self,
        key: &[u8; 32],
        ckpt: &UtxoInstallCkpt,
        page_off: u64,
    ) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        if take_fail_utxo_publish() {
            return Err(StoreError::Corrupt("scripthash utxo publish failed"));
        }
        let (last_page, home, prev) = self.utxo_checkpoint_home(key)?;
        let kh = KeyHome::from(home);
        let body_id = std::ptr::from_ref(self.body_for(key, kh)) as usize;
        let retired = match prev {
            ShHeadValue::Slab { class, off, .. } => Some(RetiredUtxoSlab {
                class,
                off,
                side_file: class >= SH_PAGE_SLAB_CLASS,
                body: body_id,
                epoch: None,
            }),
            _ => None,
        };
        let body = self.body_for(key, kh);
        let page_off = if ckpt.ckpt_height == u32::MAX {
            0
        } else {
            page_off
        };
        self.stamp_utxo_checkpoint(body, last_page, ckpt, page_off)?;
        if let Some(slab) = retired {
            self.retired_utxo.lock().unwrap().push(slab);
        }
        Ok(())
    }

    /// Pack `fks` into the body or the side file and stamp the last history page.
    ///
    /// 256 fks stay a body slab. 257 spills. A side-file pack stays there until
    /// the set is [`SH_UTXO_SLAB_RETURN`] or smaller. The previous slab is
    /// queued, not freed: [`Self::reclaim_retired_utxo`] pushes it once every
    /// reader epoch through the publish's tag is empty.
    #[doc(hidden)]
    pub fn replace_utxo_checkpoint(
        &self,
        key: &[u8; 32],
        fks: &[u64],
        ckpt_fk: u64,
        ckpt_height: u32,
        ckpt_rows: u32,
    ) -> Result<(), StoreError> {
        let slot = self.reserve_utxo_pack(key, fks)?;
        if let Some(slot) = &slot {
            if let Err(err) = self.write_reserved_utxo(key, slot, fks) {
                self.abandon_reserved_utxo(key, slot)?;
                return Err(err);
            }
        }
        let (ckpt, page_off) = match (|| -> Result<(UtxoInstallCkpt, u64), StoreError> {
            let page_off = if ckpt_height == u32::MAX {
                0
            } else {
                self.utxo_page_word_for_fk(key, ckpt_fk)?.unwrap_or(0)
            };
            let ckpt = utxo_install_ckpt(slot.as_ref(), fks, ckpt_fk, ckpt_height, ckpt_rows)?;
            Ok((ckpt, page_off))
        })() {
            Ok(pair) => pair,
            Err(err) => {
                if let Some(slot) = &slot {
                    self.abandon_reserved_utxo(key, slot)?;
                }
                return Err(err);
            }
        };
        self.publish_reserved_utxo(key, &ckpt, page_off)
    }

    /// Bind untagged retired slabs to the epoch that was current when the
    /// publish became visible. Returns how many this call tagged.
    #[doc(hidden)]
    pub fn tag_retired_utxo(&self, epoch: u64) -> usize {
        let mut n = 0usize;
        for slab in self.retired_utxo.lock().unwrap().iter_mut() {
            if slab.epoch.is_none() {
                slab.epoch = Some(epoch);
                n += 1;
            }
        }
        n
    }

    /// Free retired slabs whose `ready` epoch is empty. Does not wait.
    /// A missing side file returns `Corrupt`, re-queues the slab, and holds
    /// the dirty mark; a slab whose body `TableFile` is no longer in this
    /// table is skipped. A crash before reclaim leaves retired slabs unfreed
    /// until the next scripthash rebuild.
    #[doc(hidden)]
    pub fn reclaim_retired_utxo(&self, ready: impl Fn(u64) -> bool) -> Result<(), StoreError> {
        let due = {
            let mut queued = self.retired_utxo.lock().unwrap();
            let mut left = Vec::new();
            let mut due = Vec::new();
            for slab in queued.drain(..) {
                match slab.epoch {
                    Some(tag) if ready(tag) => due.push(slab),
                    _ => left.push(slab),
                }
            }
            *queued = left;
            due
        };
        let mut due = due.into_iter();
        while let Some(slab) = due.next() {
            if let Err(e) = self.free_retired_utxo(&slab) {
                let mut queued = self.retired_utxo.lock().unwrap();
                queued.push(slab);
                queued.extend(due);
                return Err(e);
            }
        }
        Ok(())
    }

    fn free_retired_utxo(&self, slab: &RetiredUtxoSlab) -> Result<(), StoreError> {
        let (res, gen) = {
            let scope = self.dirty.lock_read();
            self.dirty.mark_and_run(&scope, &self.store_dir, |_mark| {
                self.free_retired_utxo_bytes(slab)
            })
        };
        res?;
        self.clear_published(gen)
    }

    fn free_retired_utxo_bytes(&self, slab: &RetiredUtxoSlab) -> Result<(), StoreError> {
        if slab.side_file {
            return self.with_utxo_side(false, |file, alloc| {
                let saved_head = alloc.free_head;
                let saved_live = alloc.live_count;
                let mut batch = file.batch();
                if let Err(e) =
                    push_free_head(&mut batch, &mut alloc.free_head, slab.class, slab.off)
                {
                    alloc.free_head = saved_head;
                    return Err(e);
                }
                let published = if utxo_reclaim_fault() {
                    Err(StoreError::Corrupt("scripthash utxo reclaim failed"))
                } else {
                    batch.sync().and_then(|synced| {
                        synced.publish_len()?;
                        alloc.live_count = alloc.live_count.saturating_sub(1);
                        write_alloc_header_no_links(file, alloc)?;
                        file.flush()?;
                        Ok(())
                    })
                };
                if let Err(e) = published {
                    alloc.free_head = saved_head;
                    alloc.live_count = saved_live;
                    return Err(e);
                }
                Ok(())
            });
        }
        if let Some(i) = self
            .bodies
            .iter()
            .position(|body| std::ptr::from_ref(body) as usize == slab.body)
        {
            return push_retired_slab(&self.bodies[i], &self.allocs[i], slab.class, slab.off);
        }
        if let Some(ovf) = &self.ovf_body {
            if std::ptr::from_ref(ovf) as usize == slab.body {
                let alloc = self.ovf_alloc.as_ref().unwrap_or(&self.allocs[0]);
                return push_retired_slab(ovf, alloc, slab.class, slab.off);
            }
        }
        Ok(())
    }

    /// Load the checkpoint `replace_utxo_checkpoint` stamped.
    ///
    /// Class `0..=7` is read from the key's body. Class `8..=24` is read from
    /// [`SH_UTXO_FILE`]. A decoded count other than `utxo_ckpt_len` is `Corrupt`.
    #[doc(hidden)]
    pub fn read_utxo_checkpoint(&self, key: &[u8; 32]) -> Result<StoredUtxoPack, StoreError> {
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut buf)?;
        let page = sh_page_as_array(&buf)?;
        let pack_word = u64::from_le_bytes(
            page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_OFF_UTXO_PACK8 + 8]
                .try_into()
                .unwrap(),
        );
        let ckpt_len = u32::from_le_bytes(
            page[SH_PAGE_OFF_UTXO_CKPT_LEN..SH_PAGE_OFF_UTXO_CKPT_LEN + 4]
                .try_into()
                .unwrap(),
        );
        let fks = self.read_utxo_pack_word(key, pack_word, ckpt_len)?;
        let head = unpack8(pack_word)?;
        let (off, class, side_file) = match head {
            ShHeadValue::Empty | ShHeadValue::Inline { .. } => (0, None, false),
            ShHeadValue::Slab { class, off, .. } => (off, Some(class), class >= SH_PAGE_SLAB_CLASS),
            ShHeadValue::Extent { .. } => {
                return Err(StoreError::Corrupt("scripthash utxo pack is an extent"));
            }
        };
        Ok(StoredUtxoPack {
            pack8: pack_word,
            off,
            ckpt_len,
            class,
            side_file,
            fks,
        })
    }

    /// Decode the pack named by `pack_word` and `ckpt_len`. Does not read the
    /// history header. The caller copied those words under `publish_seq`.
    #[doc(hidden)]
    pub fn read_utxo_pack_word(
        &self,
        key: &[u8; 32],
        pack_word: u64,
        ckpt_len: u32,
    ) -> Result<Vec<Fk>, StoreError> {
        let head = unpack8(pack_word)?;
        match head {
            ShHeadValue::Empty => {
                if ckpt_len != 0 {
                    return Err(StoreError::Corrupt("scripthash utxo decoded count"));
                }
                Ok(Vec::new())
            }
            ShHeadValue::Inline { entries, used } => {
                if ckpt_len != u32::from(used) {
                    return Err(StoreError::Corrupt("scripthash utxo decoded count"));
                }
                Ok(entries[..used as usize].to_vec())
            }
            ShHeadValue::Slab { class, used, off } if class >= SH_PAGE_SLAB_CLASS => {
                if used != SH_UTXO_SIDE_USED {
                    return Err(StoreError::Corrupt("scripthash utxo side used"));
                }
                self.read_utxo_side_pack(class, off, ckpt_len)
            }
            ShHeadValue::Slab { class, off, .. } => {
                let Some((_, home)) = self.locate_head(key)? else {
                    return Err(StoreError::Corrupt(
                        "scripthash utxo checkpoint on a missing key",
                    ));
                };
                let body = self.body_for(key, KeyHome::from(home));
                let fks = self.read_slab(body, class, off)?;
                if fks.len() != ckpt_len as usize {
                    return Err(StoreError::Corrupt("scripthash utxo decoded count"));
                }
                Ok(fks)
            }
            ShHeadValue::Extent { .. } => {
                Err(StoreError::Corrupt("scripthash utxo pack is an extent"))
            }
        }
    }

    fn utxo_checkpoint_home(
        &self,
        key: &[u8; 32],
    ) -> Result<(u64, LocatedHome, ShHeadValue), StoreError> {
        let Some((cur, home)) = self.locate_head(key)? else {
            return Err(StoreError::Corrupt(
                "scripthash utxo checkpoint on a missing key",
            ));
        };
        let ShHeadValue::Extent { last_page } = cur else {
            return Err(StoreError::Corrupt(
                "scripthash utxo checkpoint on a key with no extent",
            ));
        };
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut buf)?;
        let page = sh_page_as_array(&buf)?;
        if page[SH_PAGE_OFF_VER] != SH_PAGE_HISTORY_VER {
            return Err(StoreError::Corrupt(
                "scripthash utxo checkpoint on a non-history page",
            ));
        }
        let pack_word = u64::from_le_bytes(
            page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_OFF_UTXO_PACK8 + 8]
                .try_into()
                .unwrap(),
        );
        Ok((last_page, home, unpack8(pack_word)?))
    }

    fn stamp_utxo_checkpoint(
        &self,
        body: &TableFile,
        last_page: u64,
        ckpt: &UtxoInstallCkpt,
        ckpt_page: u64,
    ) -> Result<(), StoreError> {
        let mut page = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut page)?;
        let page = sh_page_as_array_mut(&mut page)?;
        sh_page_put_checkpoint(
            page,
            ckpt.pack8,
            ckpt.ckpt_fk,
            ckpt.ckpt_height,
            ckpt.ckpt_rows,
            ckpt.ckpt_len,
            ckpt_page,
        );
        let bytes = page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_HISTORY_HEADER_LEN].to_vec();
        let (res, gen) = {
            let scope = self.dirty.lock_read();
            self.dirty.mark_and_run(&scope, &self.store_dir, |_mark| {
                body.write_sector(last_page + SH_PAGE_OFF_UTXO_PACK8 as u64, &bytes)?;
                body.flush()
            })
        };
        res?;
        if utxo_stamp_clear_fault() {
            let _ = self.hold_dirty();
            return Err(StoreError::Corrupt("injected utxo stamp clear"));
        }
        self.clear_published(gen)
    }

    /// Rewrite only `utxo_ckpt_page`. The pack bytes stay.
    #[doc(hidden)]
    pub fn set_utxo_ckpt_page(&self, key: &[u8; 32], page_off: u64) -> Result<(), StoreError> {
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let bytes = page_off.to_le_bytes();
        let (res, gen) = {
            let scope = self.dirty.lock_read();
            self.dirty.mark_and_run(&scope, &self.store_dir, |_mark| {
                body.write_sector(last_page + SH_PAGE_OFF_UTXO_CKPT_PAGE as u64, &bytes)?;
                body.flush()
            })
        };
        res?;
        self.clear_published(gen)
    }

    /// Page word for `ckpt_fk`: `0` when that fk is on the last page, otherwise
    /// the file offset of the page whose fk range contains it.
    #[doc(hidden)]
    pub fn utxo_page_word_for_fk(
        &self,
        key: &[u8; 32],
        ckpt_fk: u64,
    ) -> Result<Option<u64>, StoreError> {
        let (last_page, home, _) = self.utxo_checkpoint_home(key)?;
        let body = self.body_for(key, KeyHome::from(home));
        let mut buf = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(body, last_page, &mut buf)?;
        let last = sh_page_as_array(&buf)?;
        let first = sh_page_first_off(last).unwrap_or(0);
        let mut off = if first == 0 { last_page } else { first };
        if ckpt_fk == 0 {
            return Ok(Some(if off == last_page { 0 } else { off }));
        }
        for _ in 0..SH_PAGE_CHAIN_MAX {
            if off == 0 {
                break;
            }
            read_sh_page_bytes(body, off, &mut buf)?;
            let page = sh_page_as_array(&buf)?;
            let mut fks = Vec::new();
            sh_page_entries_into(page, &mut fks)?;
            if let (Some(start), Some(end)) = (fks.first(), fks.last()) {
                if start.0 <= ckpt_fk && ckpt_fk <= end.0 {
                    return Ok(Some(if off == last_page { 0 } else { off }));
                }
            }
            if off == last_page {
                break;
            }
            let next = sh_page_next(page)?;
            if next == 0 || next == off {
                break;
            }
            off = next;
        }
        Ok(None)
    }

    #[doc(hidden)]
    pub fn free_if_paged(
        &self,
        links: &mut WriteBatch<'_>,
        alloc: &mut AllocState,
        old: &ShHeadValue,
    ) -> Result<(), StoreError> {
        match old {
            ShHeadValue::Extent { last_page } => {
                let body = links.file();
                let first = paged_first_from_last(body, *last_page)?;
                follow_page_chain(body, first, SH_PAGE_CHAIN_MAX, |_, off| {
                    self.free_slab(links, alloc, SH_PAGE_SLAB_CLASS, off)
                })?;
            }
            ShHeadValue::Slab { class, off, .. } => {
                self.free_slab(links, alloc, *class, *off)?;
            }
            _ => {}
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn free_slab(
        &self,
        links: &mut WriteBatch<'_>,
        alloc: &mut AllocState,
        class: u8,
        off: u64,
    ) -> Result<(), StoreError> {
        push_free_head(links, &mut alloc.free_head, class, off)
    }

    #[doc(hidden)]
    pub fn unlink_write_home(
        &self,
        scripthash: &[u8; 32],
        home: LocatedHome,
        new_val: &ShHeadValue,
    ) -> Result<(), StoreError> {
        match home {
            LocatedHome::Main => self.unlink_write_main(scripthash, new_val),
            LocatedHome::Ingest => self.unlink_write_ingest(scripthash, new_val),
            LocatedHome::SealedOvf => self.unlink_write_sealed_ovf(scripthash, new_val),
        }
    }

    #[doc(hidden)]
    pub fn unlink_write_ingest(
        &self,
        scripthash: &[u8; 32],
        new_val: &ShHeadValue,
    ) -> Result<(), StoreError> {
        let g = self.ingest.lock().unwrap();
        let Some(g) = g.as_ref() else {
            return Err(StoreError::Corrupt("scripthash: ingest missing"));
        };
        g.stage_rewrites(&[(*scripthash, new_val.clone())])?;
        g.sync_and_drop_ahead().map(drop)
    }

    #[doc(hidden)]
    pub fn unlink_write_main(
        &self,
        scripthash: &[u8; 32],
        new_val: &ShHeadValue,
    ) -> Result<(), StoreError> {
        if !self.sorted_main_updated(scripthash, new_val)? {
            self.unlink_write_ingest(scripthash, new_val)?;
        }
        Ok(())
    }

    fn sorted_main_updated(
        &self,
        scripthash: &[u8; 32],
        new_val: &ShHeadValue,
    ) -> Result<bool, StoreError> {
        let hk = head_key_from_full(scripthash);
        let si = self.shard_index(scripthash);
        let Some(slot) = self.sorted_main.get(si) else {
            return Ok(false);
        };
        let g = slot.read().unwrap();
        match g.as_ref() {
            Some(h) => h.update_value(&hk, new_val),
            None => Ok(false),
        }
    }

    #[doc(hidden)]
    pub fn unlink_write_sealed_ovf(
        &self,
        scripthash: &[u8; 32],
        new_val: &ShHeadValue,
    ) -> Result<(), StoreError> {
        let hk = head_key_from_full(scripthash);
        let g = self.sealed_ovf.lock().unwrap();
        let mut hit = false;
        for h in g.iter().rev() {
            if h.update_value(&hk, new_val)? {
                hit = true;
                break;
            }
        }
        drop(g);
        if !hit {
            if let Some(l1) = self.ovf_l1.lock().unwrap().as_ref() {
                if l1.head.update_value(&hk, new_val)? {
                    hit = true;
                }
            }
        }
        if !hit {
            return Err(StoreError::Corrupt(
                "scripthash: sealed ovf unlink missed home",
            ));
        }
        Ok(())
    }

    /// Write and sync every body and head. A sync with no write started
    /// since it began clears [`SH_DIRTY_NAME`].
    pub fn flush(&self) -> Result<(), StoreError> {
        let gen = self.dirty.quiet_gen();
        self.flush_synced()?;
        self.dirty.clear_if_unchanged(&self.store_dir, gen, true)
    }

    /// Process exit. A dirty index gets the full synced [`Self::flush`], which
    /// clears [`SH_DIRTY_NAME`] so the next start trusts it. A clean one has
    /// nothing unsynced to lose and keeps the fast unsynced writeback.
    pub fn flush_for_close(&self) -> Result<(), StoreError> {
        if self.dirty.is_marked() {
            self.flush()
        } else {
            self.flush_async()
        }
    }

    /// After a wipe for rebuild, sync the reset bodies and heads, then drop
    /// [`SH_DIRTY_NAME`] once the wipe is durable.
    pub fn clear_dirty_after_wipe(&self) -> Result<(), StoreError> {
        self.flush_synced()?;
        self.dirty.clear_after_wipe(&self.store_dir)
    }

    /// Mark [`SH_DIRTY_NAME`] and keep it until a wipe. For a write that
    /// returned but whose meaning depends on a later step that failed: a
    /// disconnect's unlinks when the tip shrink did not reach the disk.
    pub fn hold_dirty(&self) -> Result<(), StoreError> {
        // Hold the write scope until `held` is set: a flush that samples
        // the generation in between would otherwise clear the new mark.
        let scope = self.dirty.lock_read();
        self.dirty.mark(&scope, &self.store_dir)?;
        self.dirty.hold();
        Ok(())
    }

    /// Mark, run `write`, and drop the mark when `write` returns `Ok`.
    ///
    /// The mark stays through the write, including a seal this commit
    /// started. The clear syncs `scripthash.body`, `scripthash.head`, and
    /// `scripthash.ovf` before it unlinks the file. It does not unlink a
    /// mark an earlier unlink still owes, and it does not clear a held
    /// mark. An error holds the mark until a wipe.
    fn dirty_publish<T>(
        &self,
        write: impl FnOnce(&ShMarked<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        // `hold` runs inside `mark_and_run`, before this guard drops. `flush`
        // waits on that guard, then unlinks the mark unless `held` is set.
        let (out, gen) = {
            let scope = self.dirty.lock_read();
            self.dirty.mark_and_run(&scope, &self.store_dir, write)
        };
        match out {
            Ok(value) => {
                self.dirty.clear_if_unchanged(&self.store_dir, gen, false)?;
                Ok(value)
            }
            Err(err) => Err(err),
        }
    }

    /// Fail a publish after the mark is up. The model pairs this with `flush`.
    #[cfg(loom)]
    #[doc(hidden)]
    pub fn publish_that_fails(&self) -> Result<(), StoreError> {
        self.dirty_publish(|_| Err(StoreError::Corrupt("scripthash model publish failed")))
    }

    /// Run a write that can land in place with [`SH_DIRTY_NAME`] set for its
    /// whole span. An error keeps the mark until a wipe. A success owes a
    /// flush: the alloc header is not synced, and the next append must not
    /// drop the mark.
    pub(crate) fn dirty_write<T>(
        &self,
        write: impl FnOnce(&ShMarked<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let scope = self.dirty.lock_read();
        let mark = self.dirty.mark(&scope, &self.store_dir)?;
        let out = write(&mark);
        if out.is_err() {
            self.dirty.hold();
        } else {
            self.dirty.owe_flush();
        }
        out
    }

    /// Mark [`SH_DIRTY_NAME`] before a write that can land in place. Hold the
    /// guard until the write returns.
    #[doc(hidden)]
    pub fn begin_dirty_write(&self) -> Result<ShScope<'_>, StoreError> {
        let scope = self.dirty.lock_read();
        self.dirty.mark(&scope, &self.store_dir)?;
        Ok(scope)
    }

    fn flush_synced(&self) -> Result<(), StoreError> {
        {
            // Wait out a stage that has moved an allocator and has not
            // published it or put the words back.
            let _quiet = self.dirty.lock_write();
            self.persist_all_allocs()?;
        }
        self.flush_all_bodies()?;
        if let Some(h) = self.ingest.lock().unwrap().as_ref() {
            h.flush()?;
        }
        for slot in self.sorted_main.iter() {
            if let Some(h) = slot.read().unwrap().as_ref() {
                h.flush()?;
            }
        }
        for h in self.sealed_ovf.lock().unwrap().iter() {
            h.flush()?;
        }
        if let Some(l1) = self.ovf_l1.lock().unwrap().as_ref() {
            l1.head.flush()?;
        }
        Ok(())
    }

    pub fn flush_async(&self) -> Result<(), StoreError> {
        {
            // Same wait as `flush_synced`: an unmarked close still stores
            // allocators, and a stage may not have marked yet.
            let _quiet = self.dirty.lock_write();
            self.persist_all_allocs()?;
        }
        self.flush_all_bodies_async()?;
        if let Some(h) = self.ingest.lock().unwrap().as_ref() {
            h.flush_async()?;
        }
        for h in self.sealed_ovf.lock().unwrap().iter() {
            h.flush()?;
        }
        if let Some(l1) = self.ovf_l1.lock().unwrap().as_ref() {
            l1.head.flush()?;
        }
        Ok(())
    }

    /// Pack one prefix shard onto that shard's live body (no temp file).
    pub fn pack_shard_session(
        &self,
        shard: usize,
    ) -> Result<ScriptHashBulkSession<'_>, StoreError> {
        let payload0 = payload_start(FILE_HEADER_LEN);
        let (bump, prior_live, free_head) = {
            let a = self.shard_alloc(shard).lock().unwrap();
            (a.bump.max(payload0), a.live_count, a.free_head)
        };
        let body = self.shard_body(shard);
        body.ensure_capacity(bump)?;
        if bump > body.logical_len() {
            body.publish_len_unsynced(bump)?;
        }
        Ok(ScriptHashBulkSession {
            table: self,
            bump,
            live_count: 0,
            committed_live_count: prior_live,
            active_shard: Some(shard),
            recs: Vec::new(),
            slot_words: Vec::new(),
            body_buf: Vec::with_capacity(BULK_BODY_FLUSH),
            body_write_off: bump,
            keys_written: 0,
            shards_flushed: 0,
            body_flush_ns: 0,
            pack_ns: 0,
            head_fill_ns: 0,
            peak_table_bytes: 0,
            open_key: None,
            fk_scratch: Vec::with_capacity(512),
            max_fk: 0,
            free_head,
        })
    }

    /// Number of SH head shards (1 on Tiny, 64 on mainnet).
    pub fn head_shard_count(&self) -> usize {
        self.n_shards
    }

    /// Current body bump (complete-shard HWM). Shared file: the one bump.
    /// Dir variant: shard 0's bump (each shard file has its own SHAL).
    pub fn alloc_bump(&self) -> u64 {
        self.allocs[0].lock().unwrap().bump
    }

    /// Pass-1 BDZ singles already inline in `head/NN` (not yet packed body).
    pub fn set_extract_inline_creates(&self, shard: usize, n: u64) -> Result<(), StoreError> {
        let body = self.shard_body(shard);
        let mut g = self.shard_alloc(shard).lock().unwrap();
        g.live_count = n;
        write_alloc_header_no_links(body, &g)
    }

    /// Seal the already-written shard body and install `scripthash.head/NN`.
    pub fn publish_packed_shard(&self, shard: usize, pack: ShShardPack) -> Result<u64, StoreError> {
        let state = pack.alloc;
        let bump = state.bump;
        let n_shards = self.n_shards;
        let path = sorted_main_shard_path(&self.store_dir, shard, n_shards);
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let sealed = if MphfHead::exists(&path) {
            let h = MphfHead::open(&path)?;
            if !pack.slot_words.is_empty() {
                h.rewrite_val_slots(&pack.slot_words)?;
            }
            h
        } else {
            MphfHead::write_pack8(&path, &pack.recs)?
        };
        // `.packed` makes open trust these chains. Body bytes, length, and
        // alloc header reach the device before it. The bytes go first, outside
        // the scope that appends wait on.
        let body = self.shard_body(shard);
        if bump > body.logical_len() {
            body.publish_len_unsynced(bump)?;
        }
        let body = body.flush_synced()?;
        {
            // An append sees the shard as it was, or served with no row left
            // to hide it.
            let _quiet = self.dirty.lock_write();
            let served = self.serve_packed_shard(shard, sealed, state);
            self.covered_drops.fetch_add(1, Ordering::AcqRel);
            served?;
        }
        self.note_shard_packed(&body, shard)?;
        Ok(bump)
    }

    /// The caller holds the write side of `dirty`. The allocator moves last, on
    /// disk and in memory. An error leaves the shard unserved and its allocator
    /// where it was, so the pack can run again, also after a restart.
    fn serve_packed_shard(
        &self,
        shard: usize,
        sealed: MphfHead,
        state: AllocState,
    ) -> Result<(), StoreError> {
        self.install_sorted_main(shard, sealed);
        let served = self
            .drop_overflow_covered_by_packed_main(shard)
            .and_then(|()| self.move_shard_alloc(shard, state));
        if served.is_err() {
            if let Some(slot) = self.sorted_main.get(shard) {
                *slot.write().unwrap() = None;
            }
        }
        served
    }

    fn move_shard_alloc(&self, shard: usize, state: AllocState) -> Result<(), StoreError> {
        let body = self.shard_body(shard);
        let mut alloc = self.shard_alloc(shard).lock().unwrap();
        if let Err(e) = write_alloc_header_no_links(body, &state).and_then(|()| body.flush()) {
            let _ = write_alloc_header_no_links(body, &alloc);
            return Err(e);
        }
        *alloc = state;
        Ok(())
    }

    /// A tip append while this shard is unsealed lands on ingest (main MPHF is
    /// not loaded), and a full ingest seals into an overflow file. Lookup reads
    /// both before main, so those rows would hide the packed chain. Clear the
    /// keys this shard's main now owns. Their body bytes stay; only the head
    /// slot is soft-cleared.
    ///
    /// The caller holds the write side of `dirty`, which waits out a publish and
    /// keeps the next one away, so no row moves from ingest to an overflow file
    /// during the scan.
    #[doc(hidden)]
    pub fn drop_overflow_covered_by_packed_main(&self, shard: usize) -> Result<(), StoreError> {
        let Some(slot) = self.sorted_main.get(shard) else {
            return Ok(());
        };
        let main = slot.read().unwrap();
        let Some(main) = main.as_ref() else {
            return Ok(());
        };
        self.drop_ingest_covered(shard, main)?;
        for sealed in self.sealed_ovf.lock().unwrap().iter() {
            let mut covered = Vec::new();
            sealed.for_each_occupied(|key, _val| {
                let mut full = [0u8; 32];
                full[..key.len()].copy_from_slice(&key);
                if self.shard_index(&full) == shard && main.get(&key)?.is_some() {
                    covered.push(key);
                }
                Ok(())
            })?;
            for key in &covered {
                sealed.update_value(key, &ShHeadValue::Empty)?;
            }
            if !covered.is_empty() {
                sealed.flush()?;
            }
        }
        Ok(())
    }

    fn drop_ingest_covered(&self, shard: usize, main: &MphfHead) -> Result<(), StoreError> {
        let ingest = self.ingest.lock().unwrap();
        // Mainnet ingest is 2^25 slots. Known-empty has no row that can hide
        // the packed chain. Walking it once per shard holds tip entry past
        // the RPC cookie window.
        let Some(ingest) = ingest.as_ref().filter(|h| !h.is_known_empty()) else {
            return Ok(());
        };
        let mut rows: Vec<([u8; 32], ShHeadValue)> = Vec::new();
        ingest.for_each_occupied(|key, _val| {
            if self.shard_index(&key) == shard && main.get(&head_key_from_full(&key))?.is_some() {
                rows.push((key, ShHeadValue::Empty));
            }
            Ok(())
        })?;
        if rows.is_empty() {
            return Ok(());
        }
        ingest.stage_rewrites(&rows)?;
        ingest.sync_and_drop_ahead().map(drop)
    }

    fn note_shard_packed(&self, _body: &Synced<'_>, shard: usize) -> Result<(), StoreError> {
        let path = sorted_main_shard_path(&self.store_dir, shard, self.n_shards);
        write_shard_pack_mark(&path)?;
        if let Some(b) = self.pack_marked.get(shard) {
            b.store(true, Ordering::Release);
        }
        Ok(())
    }
}

/// Pack writer for one scripthash head shard.
///
/// Sequential slabs land in a 16 MiB `body_buf` and reach disk in one
/// `write_at` per flush. [`ScriptHashTable::publish_packed_shard`] installs
/// the MPHF.
pub struct ScriptHashBulkSession<'a> {
    pub table: &'a ScriptHashTable,
    pub bump: u64,
    pub live_count: u64,
    pub committed_live_count: u64,
    pub active_shard: Option<usize>,
    /// Packed recs sealed by [`ScriptHashTable::publish_packed_shard`].
    pub recs: Vec<(crate::scripthash_layout::ShHeadKey, u64)>,
    /// MPHF slot + pack8 for pass-2 body writes (grouped by slot).
    pub slot_words: Vec<(u32, u64)>,
    /// Sequential slab bytes; flushed at [`BULK_BODY_FLUSH`] or before a
    /// direct `write_at` (freelist reuse, page, gap carve).
    pub body_buf: Vec<u8>,
    pub body_write_off: u64,
    pub keys_written: u64,
    pub shards_flushed: u32,
    /// Wall time spent in body `write_at` flushes.
    pub body_flush_ns: u64,
    /// Wall time spent in [`Self::finish_key`] (one sample per unique key).
    pub pack_ns: u64,
    /// Wall time spent installing head shards (write of live image).
    pub head_fill_ns: u64,
    /// Peak packed-rec buffer (bytes) — test/bench meter.
    pub peak_table_bytes: usize,
    /// In-flight key: at most one page of FKs (streaming megakey).
    pub open_key: Option<BulkOpenKey>,
    /// Reused FK page buffer (one alloc per session, not per key).
    pub fk_scratch: Vec<u64>,
    pub max_fk: u64,
    pub free_head: [u64; SH_MAX_CLASS as usize + 1],
}

/// One shard packed onto its live body, ready for ordered head publish.
pub struct ShShardPack {
    pub recs: Vec<(crate::scripthash_layout::ShHeadKey, u64)>,
    pub slot_words: Vec<(u32, u64)>,
    pub creates: u64,
    /// The shard body's allocator once this pack is published.
    pub alloc: AllocState,
    pub max_fk: u64,
    pub keys: u64,
    pub body_flush_ns: u64,
    pub pack_ns: u64,
    /// Fuse-hit postings with one unique create_fk (left inline; no body).
    pub fp_singles: u64,
}

/// One unfinished key in [`ScriptHashBulkSession`] (≤ one delta page of FKs).
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum BulkGroup {
    Script([u8; 32]),
    Slot(u32),
}

#[doc(hidden)]
pub struct BulkOpenKey {
    pub group: BulkGroup,
    pub buf: Vec<u64>,
    pub stream_used: usize,
    pub n_total: u32,
    pub first_page: Option<u64>,
    pub last_fk: Option<u64>,
}

#[doc(hidden)]
pub const BULK_BODY_FLUSH: usize = 16 * 1024 * 1024;

impl<'a> ScriptHashBulkSession<'a> {
    /// Unique keys packed so far.
    pub fn keys_written(&self) -> u64 {
        self.keys_written
    }

    pub fn reserve_pack_recs(&mut self, n: usize) {
        self.recs.reserve(n);
    }

    #[doc(hidden)]
    pub fn take_fk_scratch(&mut self) -> Vec<u64> {
        let mut buf = std::mem::take(&mut self.fk_scratch);
        if buf.capacity() < 512 {
            buf.reserve(512);
        }
        buf
    }

    #[doc(hidden)]
    pub fn return_fk_scratch(&mut self, mut buf: Vec<u64>) {
        buf.clear();
        self.fk_scratch = buf;
    }

    /// Head shards fully installed so far.
    pub fn shards_flushed(&self) -> u32 {
        self.shards_flushed
    }

    /// FKs buffered for the open key (never more than one page).
    pub fn buffered_fks(&self) -> usize {
        self.open_key.as_ref().map(|k| k.buf.len()).unwrap_or(0)
    }

    #[doc(hidden)]
    pub fn body(&self) -> &TableFile {
        match self.active_shard {
            Some(si) => self.table.shard_body(si),
            None => self.table.body(),
        }
    }

    #[doc(hidden)]
    pub fn body_and_free(&mut self) -> (&TableFile, &mut [u64; SH_MAX_CLASS as usize + 1]) {
        let body = match self.active_shard {
            Some(si) => self.table.shard_body(si),
            None => self.table.body(),
        };
        (body, &mut self.free_head)
    }

    /// Seal the session into a remappable blob (no live head write). The
    /// allocator moves in [`ScriptHashTable::publish_packed_shard`], after the
    /// head: a crash before that packs the shard again from the same bump.
    pub fn finish_pack(mut self) -> Result<ShShardPack, StoreError> {
        self.finish_key()?;
        self.flush_body()?;
        let pack = ShShardPack {
            recs: std::mem::take(&mut self.recs),
            slot_words: std::mem::take(&mut self.slot_words),
            creates: self.live_count,
            alloc: AllocState {
                live_count: self.committed_live_count.saturating_add(self.live_count),
                bump: self.bump,
                free_head: self.free_head,
            },
            max_fk: self.max_fk,
            keys: self.keys_written,
            body_flush_ns: self.body_flush_ns,
            pack_ns: self.pack_ns,
            fp_singles: 0,
        };
        Ok(pack)
    }

    /// Stream one **strictly increasing** create_fk for `key`.
    ///
    /// Callers must present keys in non-decreasing scripthash order. A full
    /// page is written only when the next FK proves it is not last (so `next`
    /// is known). Adjacent duplicate FKs are skipped.
    pub fn push_sorted_fk(&mut self, key: [u8; 32], fk: Fk) -> Result<(), StoreError> {
        if fk.is_null() {
            return Ok(());
        }
        if self
            .open_key
            .as_ref()
            .is_some_and(|o| !matches!(o.group, BulkGroup::Script(k) if k == key))
        {
            self.finish_key()?;
        }
        if self.open_key.is_none() {
            if !self.prepare_stream_key(key)? {
                return Ok(());
            }
            let buf = self.take_fk_scratch();
            self.open_key = Some(BulkOpenKey {
                group: BulkGroup::Script(key),
                buf,
                stream_used: 0,
                n_total: 0,
                first_page: None,
                last_fk: None,
            });
        }
        self.push_open_fk(fk)
    }

    #[doc(hidden)]
    pub fn push_open_fk(&mut self, fk: Fk) -> Result<(), StoreError> {
        let add = {
            let open = self
                .open_key
                .as_ref()
                .expect("open_key after prepare_stream_key");
            if let Some(prev) = open.last_fk {
                if fk.0 == prev {
                    return Ok(());
                }
                if fk.0 < prev {
                    return Err(StoreError::Corrupt(
                        "scripthash bulk stream: create_fk not strictly increasing",
                    ));
                }
                if open.buf.is_empty() {
                    uleb128_len(fk.0)
                } else {
                    let add = uleb128_len(fk.0 - prev);
                    if open.stream_used.saturating_add(add) > SH_PAGE_STREAM_MAX {
                        self.write_open_full_page_with_next()?;
                        uleb128_len(fk.0)
                    } else {
                        add
                    }
                }
            } else {
                uleb128_len(fk.0)
            }
        };
        let open = self
            .open_key
            .as_mut()
            .expect("open_key after prepare_stream_key");
        open.stream_used = open.stream_used.saturating_add(add);
        open.buf.push(fk.0);
        open.last_fk = Some(fk.0);
        open.n_total = open.n_total.saturating_add(1);
        if fk.0 > self.max_fk {
            self.max_fk = fk.0;
        }
        Ok(())
    }

    /// Stream one create_fk for MPHF `slot` (pass-2 pack; grouped by slot).
    pub fn push_sorted_slot_fk(&mut self, slot: u32, fk: Fk) -> Result<(), StoreError> {
        if fk.is_null() {
            return Ok(());
        }
        if self
            .open_key
            .as_ref()
            .is_some_and(|o| !matches!(o.group, BulkGroup::Slot(s) if s == slot))
        {
            self.finish_key()?;
        }
        if self.open_key.is_none() {
            let buf = self.take_fk_scratch();
            self.open_key = Some(BulkOpenKey {
                group: BulkGroup::Slot(slot),
                buf,
                stream_used: 0,
                n_total: 0,
                first_page: None,
                last_fk: None,
            });
        }
        self.push_open_fk(fk)
    }

    /// Write one complete `ver=3` history extent (and optional UTXO checkpoint
    /// stamp) directly into the shard's body file during bulk pack.
    pub fn push_history_slot(
        &mut self,
        slot: u32,
        fks: &[Fk],
        creates: u32,
        stats: &ShHistoryStats,
        ckpt: Option<&UtxoInstallCkpt>,
    ) -> Result<(), StoreError> {
        self.finish_key()?;
        check_history_rows(fks, stats, creates)?;
        if fks.len() < SH_MEGAKEY_MIN_FKS as usize {
            return Err(StoreError::Corrupt(
                "scripthash bulk history list is below the extent floor",
            ));
        }
        if let Some(c) = ckpt {
            validate_utxo_install_ckpt(c)?;
        }
        let t0 = std::time::Instant::now();
        let flush_before = self.body_flush_ns;
        let chunks = sh_page_chunk_ranges_history(fks)?;
        let n_pages = chunks.len();
        self.flush_body()?;
        let base = self.align_bump_for_page()?;
        let end = base.saturating_add((n_pages as u64).saturating_mul(SH_PAGE_SIZE as u64));
        self.ensure_body_capacity(end)?;
        let last = base.saturating_add(((n_pages - 1) as u64).saturating_mul(SH_PAGE_SIZE as u64));
        let ckpt_page = match ckpt {
            Some(c) => ckpt_page_on_new_chain(fks, c.ckpt_fk, last)?,
            None => 0,
        };
        let mut page = [0u8; SH_PAGE_SIZE];
        for (pi, &(start, end_i)) in chunks.iter().enumerate() {
            let off = base.saturating_add((pi as u64).saturating_mul(SH_PAGE_SIZE as u64));
            let raw: Vec<u64> = fks[start..end_i].iter().map(|fk| fk.0).collect();
            if pi + 1 == n_pages {
                sh_page_pack_history_last_fks(&mut page, &raw, base, n_pages as u32, 0, stats)?;
                sh_page_set_extent_creates(&mut page, creates);
                if let Some(c) = ckpt {
                    sh_page_put_checkpoint(
                        &mut page,
                        c.pack8,
                        c.ckpt_fk,
                        c.ckpt_height,
                        c.ckpt_rows,
                        c.ckpt_len,
                        ckpt_page,
                    );
                }
            } else {
                let next = off.saturating_add(SH_PAGE_SIZE as u64);
                sh_page_pack_fks(&mut page, &raw, next)?;
            }
            self.body().write_unnamed(off, &page)?;
        }
        self.bump = end;
        self.body_write_off = end;
        let last_fk = fks.last().map(|fk| fk.0).unwrap_or(0);
        if last_fk > self.max_fk {
            self.max_fk = last_fk;
        }
        self.live_count = self.live_count.saturating_add(fks.len() as u64);
        self.keys_written = self.keys_written.saturating_add(1);
        let word = pack8(&ShHeadValue::extent(last))?;
        self.slot_words.push((slot, word));
        let elapsed = t0.elapsed().as_nanos() as u64;
        let flush_delta = self.body_flush_ns.saturating_sub(flush_before);
        self.pack_ns = self
            .pack_ns
            .saturating_add(elapsed.saturating_sub(flush_delta));
        Ok(())
    }

    /// Seal the open key (inline / slab / last page).
    pub fn finish_key(&mut self) -> Result<(), StoreError> {
        if self.open_key.is_none() {
            return Ok(());
        }
        let t0 = std::time::Instant::now();
        let flush_before = self.body_flush_ns;
        let r = self.finish_open_key();
        let elapsed = t0.elapsed().as_nanos() as u64;
        let flush_delta = self.body_flush_ns.saturating_sub(flush_before);
        self.pack_ns = self
            .pack_ns
            .saturating_add(elapsed.saturating_sub(flush_delta));
        r
    }

    #[doc(hidden)]
    pub fn finish_open_key(&mut self) -> Result<(), StoreError> {
        let Some(open) = self.open_key.take() else {
            return Ok(());
        };
        if open.n_total == 0 {
            self.return_fk_scratch(open.buf);
            return Ok(());
        }
        let n = open.n_total;
        let val = if open.first_page.is_none() {
            if n <= SH_INLINE_CAP as u32 {
                ShHeadValue::inline_one(Fk(open.buf[0]))
            } else {
                self.bulk_write_slab(&open.buf)?
            }
        } else {
            let last = if open.buf.is_empty() {
                return Err(StoreError::Corrupt(
                    "scripthash bulk stream: paged key missing last page",
                ));
            } else {
                let fks: Vec<Fk> = open.buf.iter().copied().map(Fk).collect();
                let chunks = sh_page_chunk_ranges(&fks)?;
                let mut last = 0u64;
                for (i, &(start, end)) in chunks.iter().enumerate() {
                    let part: Vec<u64> = fks[start..end].iter().map(|fk| fk.0).collect();
                    let is_last = i + 1 == chunks.len();
                    last = self.write_page(
                        &part,
                        !is_last,
                        if is_last { open.first_page } else { None },
                        if is_last { n } else { 0 },
                    )?;
                }
                last
            };
            ShHeadValue::extent(last)
        };
        self.live_count = self.live_count.saturating_add(u64::from(n));
        self.keys_written = self.keys_written.saturating_add(1);
        let word = pack8(&val)?;
        match open.group {
            BulkGroup::Script(key) => {
                self.recs.push((head_key_from_full(&key), word));
                self.peak_table_bytes = self
                    .peak_table_bytes
                    .max(self.recs.len().saturating_mul(24));
            }
            BulkGroup::Slot(slot) => {
                self.slot_words.push((slot, word));
            }
        }
        self.return_fk_scratch(open.buf);
        Ok(())
    }

    #[doc(hidden)]
    pub fn prepare_stream_key(&mut self, key: [u8; 32]) -> Result<bool, StoreError> {
        let si = self.table.shard_index(&key);
        if self.active_shard != Some(si) {
            return Err(StoreError::Corrupt(
                "scripthash pack session saw a key for a different shard",
            ));
        }
        Ok(true)
    }

    #[doc(hidden)]
    pub fn write_open_full_page_with_next(&mut self) -> Result<(), StoreError> {
        let mut buf = self
            .open_key
            .as_mut()
            .map(|o| std::mem::take(&mut o.buf))
            .unwrap_or_default();
        let off = self.write_page(&buf, true, None, 0)?;
        buf.clear();
        if let Some(open) = self.open_key.as_mut() {
            if open.first_page.is_none() {
                open.first_page = Some(off);
            }
            open.stream_used = 0;
            open.buf = buf;
        } else {
            self.return_fk_scratch(buf);
        }
        Ok(())
    }

    /// Write one page at the aligned bump. `has_next` sets `next` to the following page.
    ///
    /// The last page (`!has_next`) carries the extent header and `creates`,
    /// the key's whole create count, so `create_count` and the first append
    /// read it from this page instead of decoding the chain. Ignored when
    /// `has_next`.
    #[doc(hidden)]
    pub fn write_page(
        &mut self,
        fks: &[u64],
        has_next: bool,
        chain_first: Option<u64>,
        creates: u32,
    ) -> Result<u64, StoreError> {
        self.flush_body()?;
        debug_assert!(self.body_buf.is_empty());
        let base = self.align_bump_for_page()?;
        let next = if has_next {
            base.saturating_add(SH_PAGE_SIZE as u64)
        } else {
            0
        };
        let end = base.saturating_add(SH_PAGE_SIZE as u64);
        self.ensure_body_capacity(end)?;
        let mut page = [0u8; SH_PAGE_SIZE];
        if has_next {
            sh_page_pack_fks(&mut page, fks, next)?;
        } else {
            let first = chain_first.unwrap_or(base);
            let n = ((base.saturating_sub(first) / SH_PAGE_SIZE as u64).saturating_add(1)) as u32;
            sh_page_pack_extent_last_fks(&mut page, fks, first, n, 0)?;
            crate::scripthash_pages::sh_page_set_extent_creates(&mut page, creates);
        }
        debug_assert!(self.body_buf.is_empty());
        self.body().write_unnamed(base, &page)?;
        self.bump = end;
        self.body_write_off = end;
        Ok(base)
    }

    #[doc(hidden)]
    pub fn align_bump_for_page(&mut self) -> Result<u64, StoreError> {
        self.flush_body()?;
        debug_assert!(self.body_buf.is_empty());
        let aligned = (self.bump + 4095) & !4095;
        if aligned != self.bump {
            let bump = self.bump;
            let (body, free) = self.body_and_free();
            // The pack syncs the whole shard before the mark that lets open
            // trust it, so these links need no sync of their own.
            carve_gap_into_freelist(&mut body.batch(), free, bump, aligned)?;
            self.bump = aligned;
            self.body_write_off = aligned;
        }
        Ok(aligned)
    }

    #[doc(hidden)]
    pub fn alloc_reloc_class(&mut self, class: u8) -> Result<u64, StoreError> {
        {
            let bump = self.bump;
            let (body, free) = self.body_and_free();
            if let Some(off) = pop_free_head(body, free, class, bump)? {
                return Ok(off);
            }
        }
        let need = slab_bytes(class);
        let off = self.bump;
        self.bump = self.bump.saturating_add(need);
        self.ensure_body_capacity(self.bump)?;
        Ok(off)
    }

    /// Write one exact-class slab (byte-fit ULEB payload). Pages if stream > class 6.
    #[doc(hidden)]
    pub fn bulk_write_slab(&mut self, fks: &[u64]) -> Result<ShHeadValue, StoreError> {
        let n = fks.len() as u32;
        let mut payload = [0u8; 2048];
        let packed_len = match encode_slab_payload_into(&mut payload, fks) {
            Ok(len) => len,
            #[allow(clippy::match_same_arms)]
            Err(StoreError::Corrupt("uleb128 dest short")) => {
                let last = self.bulk_write_page_chain(fks)?;
                return Ok(ShHeadValue::extent(last));
            }
            Err(StoreError::Corrupt("scripthash slab dest short")) => {
                let last = self.bulk_write_page_chain(fks)?;
                return Ok(ShHeadValue::extent(last));
            }
            Err(e) => return Err(e),
        };
        let Some(class) = slab_class_for_packed_len(packed_len) else {
            let last = self.bulk_write_page_chain(fks)?;
            return Ok(ShHeadValue::extent(last));
        };
        let off = self.alloc_reloc_class(class)?;
        let need = slab_bytes(class) as usize;
        let mut buf = [0u8; 2048];
        buf[..packed_len].copy_from_slice(&payload[..packed_len]);
        self.write_body_bytes(off, &buf[..need])?;
        Ok(ShHeadValue::slab(class, n as u16, off))
    }

    /// Write a full page chain at the aligned bump. Returns (first, last).
    #[doc(hidden)]
    pub fn bulk_write_page_chain(&mut self, fks: &[u64]) -> Result<u64, StoreError> {
        if fks.is_empty() {
            return Err(StoreError::Corrupt("scripthash bulk page chain empty"));
        }
        self.flush_body()?;
        debug_assert!(self.body_buf.is_empty());
        let base = self.align_bump_for_page()?;
        let wrapped: Vec<Fk> = fks.iter().copied().map(Fk).collect();
        let chunks = sh_page_chunk_ranges(&wrapped)?;
        let n_pages = chunks.len();
        let end = base.saturating_add((n_pages as u64).saturating_mul(SH_PAGE_SIZE as u64));
        self.ensure_body_capacity(end)?;
        let mut page = [0u8; SH_PAGE_SIZE];
        for (pi, &(start, end_i)) in chunks.iter().enumerate() {
            let off = base + (pi as u64) * (SH_PAGE_SIZE as u64);
            if pi + 1 < n_pages {
                let next = off + SH_PAGE_SIZE as u64;
                sh_page_pack_fks(&mut page, &fks[start..end_i], next)?;
            } else {
                sh_page_pack_extent_last_fks(
                    &mut page,
                    &fks[start..end_i],
                    base,
                    n_pages as u32,
                    0,
                )?;
                crate::scripthash_pages::sh_page_set_extent_creates(&mut page, fks.len() as u32);
            }
            debug_assert!(self.body_buf.is_empty());
            self.body().write_unnamed(off, &page)?;
        }
        self.bump = end;
        self.body_write_off = end;
        Ok(base + ((n_pages - 1) as u64) * (SH_PAGE_SIZE as u64))
    }

    #[doc(hidden)]
    pub fn ensure_body_capacity(&self, need: u64) -> Result<(), StoreError> {
        self.body().ensure_capacity(need)
    }

    #[doc(hidden)]
    pub fn write_body_bytes(&mut self, off: u64, bytes: &[u8]) -> Result<(), StoreError> {
        let sequential = off
            == self
                .body_write_off
                .saturating_add(self.body_buf.len() as u64);
        if sequential {
            self.body_buf.extend_from_slice(bytes);
            if self.body_buf.len() >= BULK_BODY_FLUSH {
                self.flush_body()?;
            }
            return Ok(());
        }
        self.flush_body()?;
        debug_assert!(self.body_buf.is_empty());
        self.body().write_unnamed(off, bytes)
    }

    /// One `write_at` of pending slab bytes; advances `body_write_off`.
    /// Alloc HWM persist stays at shard seal.
    #[doc(hidden)]
    pub fn flush_body(&mut self) -> Result<(), StoreError> {
        if self.body_buf.is_empty() {
            return Ok(());
        }
        let t0 = std::time::Instant::now();
        let end = self.body_write_off + self.body_buf.len() as u64;
        self.ensure_body_capacity(end)?;
        self.body()
            .write_unnamed(self.body_write_off, &self.body_buf)?;
        self.body_write_off = end;
        self.body_buf.clear();
        self.body_flush_ns = self
            .body_flush_ns
            .saturating_add(t0.elapsed().as_nanos() as u64);
        Ok(())
    }
}

/// The proof `synced` holds for `body`.
fn body_proof<'a, 'f>(
    synced: &'a [BatchSynced<'f>],
    body: &TableFile,
) -> Result<&'a BatchSynced<'f>, StoreError> {
    synced
        .iter()
        .find(|s| std::ptr::eq(s.file(), body))
        .ok_or(StoreError::Corrupt(
            "invariant: scripthash body was not synced",
        ))
}

/// Write the allocator header. Its free list names slabs whose link words
/// `links` made durable: a header that lands first sends the next open down
/// a list the body does not hold.
#[doc(hidden)]
pub fn write_alloc_header(links: &BatchSynced<'_>, state: &AllocState) -> Result<(), StoreError> {
    write_alloc_header_no_links(links.file(), state)
}

/// [`write_alloc_header`] in a batch of its own.
fn stage_alloc_header<'f>(
    links: &BatchSynced<'f>,
    state: &AllocState,
) -> Result<WriteBatch<'f>, StoreError> {
    let mut header = links.file().batch();
    header.write_sector(FILE_HEADER_LEN as u64, &alloc_header_bytes(state))?;
    Ok(header)
}

/// [`write_alloc_header`] when `state` links no slab since the last body
/// sync: slabs left the free list, only counts moved, or the marked commit
/// around this one syncs the header and the body together.
#[doc(hidden)]
pub fn write_alloc_header_no_links(body: &TableFile, state: &AllocState) -> Result<(), StoreError> {
    body.write_sector(FILE_HEADER_LEN as u64, &alloc_header_bytes(state))
}

fn alloc_header_bytes(state: &AllocState) -> Vec<u8> {
    // Stop at the freelist. Bytes after that hold an in-progress unlink undo.
    let mut buf = vec![0u8; 24 + 8 * (SH_MAX_CLASS as usize + 1)];
    buf[0..4].copy_from_slice(&SH_ALLOC_MAGIC);
    buf[4..6].copy_from_slice(&SH_ALLOC_VERSION.to_le_bytes());
    buf[8..16].copy_from_slice(&state.live_count.to_le_bytes());
    buf[16..24].copy_from_slice(&state.bump.to_le_bytes());
    let mut off = 24usize;
    for h in &state.free_head {
        if off + 8 > buf.len() {
            break;
        }
        buf[off..off + 8].copy_from_slice(&h.to_le_bytes());
        off += 8;
    }
    buf
}

/// Read SHAL alloc page. Returns `(state, on_disk_version)`.
///
/// **v1** (schema-13 slabs) and **v2** (schema-14 page chains) share the same
/// header field layout. An empty older header is reset; a durable pre-v3 body refuses.
#[doc(hidden)]
pub fn read_alloc_header(body: &TableFile) -> Result<(AllocState, u16), StoreError> {
    let mut buf = [0u8; SH_ALLOC_HEADER_LEN];
    let avail = body
        .logical_len()
        .saturating_sub(FILE_HEADER_LEN as u64)
        .min(SH_ALLOC_HEADER_LEN as u64) as usize;
    if avail < 24 {
        return Err(StoreError::Corrupt(
            "scripthash body missing alloc header (expected SHAL)",
        ));
    }
    body.read_at(FILE_HEADER_LEN as u64, &mut buf[..avail])?;
    if buf[0..4] != SH_ALLOC_MAGIC {
        return Err(StoreError::Corrupt(
            "scripthash body not hybrid (no SHAL magic)",
        ));
    }
    let ver = u16::from_le_bytes([buf[4], buf[5]]);
    // v1 = schema-13 slabs; v2 = schema-14 pages; v3 = schema-15. Same fields.
    if ver != 1 && ver != 2 && ver != SH_ALLOC_VERSION {
        return Err(StoreError::Corrupt("unsupported scripthash alloc version"));
    }
    let live_count = le_u64!(buf, 8);
    let bump = le_u64!(buf, 16);
    let logical = body.logical_len();
    if bump < SH_PREFIX_PAGE as u64 || bump > logical {
        return Err(StoreError::Corrupt("scripthash alloc bump out of range"));
    }
    let mut free_head = [0u64; SH_MAX_CLASS as usize + 1];
    let mut off = 24usize;
    for (class, h) in free_head.iter_mut().enumerate() {
        if off + 8 > avail {
            break;
        }
        let mut word = [0u8; 8];
        word.copy_from_slice(&buf[off..off + 8]);
        *h = u64::from_le_bytes(word);
        if *h != 0
            && (*h < SH_PREFIX_PAGE as u64 || h.saturating_add(slab_bytes(class as u8)) > bump)
        {
            return Err(StoreError::Corrupt("scripthash free head out of range"));
        }
        off += 8;
    }
    Ok((
        AllocState {
            live_count,
            bump,
            free_head,
        },
        ver,
    ))
}

/// On-disk SHAL version field (after RBT1 file header).
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn read_alloc_version_on_disk(body: &TableFile) -> Result<u16, StoreError> {
    let mut buf = [0u8; 6];
    body.read_at(FILE_HEADER_LEN as u64, &mut buf)?;
    if buf[0..4] != SH_ALLOC_MAGIC {
        return Err(StoreError::Corrupt(
            "scripthash body not hybrid (no SHAL magic)",
        ));
    }
    Ok(u16::from_le_bytes([buf[4], buf[5]]))
}
