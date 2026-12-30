//! Two-scan SH tip extract: unique key16 per shard, then fuse-hit postings.
//!
//! Pass 1 (`collect_keys_from_txs`): each worker owns a contiguous create-fk
//! span and `n_shards` unsized per-process keyed SipHash-2-4 maps
//! (`key16 → pack8 word`; bit 63 = multi with saturating count capped at 257). Cap is
//! [`SH_EXTRACT_WORKER_RAM_BYTES`] (1.5 GiB estimate, 64 B/key). After each
//! 64 k-fk loc/body batch, spill the largest shard map while over budget
//! (`SHKSP02` under `keys/NN/`, one writer, 1-slot queue). Status is
//! `scanned=` finished fks. Merge folds those spill files into one map,
//! one walk to `scripthash.head/NN`, `multi/NN.fuse8`, and `mega/NN.keys`, then unlinks
//! `keys/NN/`. A `keys/NN` file with no valid `DONE.keys` is wiped with the
//! previous layout. A spill whose magic is not `SHKSP02` refuses.
//! Pass 2 keeps fuse8 only (no BDZ): same static spans, and each worker holds
//! one fixed buffer of `(key16, fk)` per shard ([`PostBufs`],
//! [`SH_POST_BUF_BYTES`] in all). A full one is sorted and spilled as
//! `SHPST01` under `post/NN/`. Pack folds those spills, then `slot_for_key16` + 2+ bodies;
//! 1-fk after fold is `fp_singles`. A `post/NN` file refuses.

use crate::error::StoreError;
use crate::fuse8_filter::SealedFuse8;
use crate::scripthash::{sorted_main_shard_path, ColdProgress, ScriptHashTable, ShShardPack};
use crate::scripthash_head::prefix_shard_of;
use crate::scripthash_layout::{head_key_from_full, ShHeadKey, SH_HEAD_KEY_LEN};
use crate::scripthash_mphf::{mphf_path, val_path, MixKey, MphfHead};
use crate::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
use crate::scripthash_v3_upgrade::{
    build_v3_history_payload, clear_mega_dirs, clear_mega_posts_and_stats, load_mega_keys,
    load_mega_post_shard, load_mega_stats, mega_spill_writer, merge_and_write_mega_stats,
    note_megakey_output, send_mega_spill, sh_history_script_pays, sync_mega_post_dirs,
    unlink_mega_shard, write_mega_keys, BuildV3Outcome, MegaKeyStats, MegaOutputRow, MegaPostBufs,
    MegaStatsLoaded, ShBulkV3Config, MEGA_POST_SUBDIR,
};
use crate::store::Store;
use crate::tx_table::{ClassASynced, TxTable};
use crate::txid_body::chunk_ranges;
use rbitcoin_primitives::{le_u32, le_u64, read_uleb128, write_uleb128, Fk};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::hash::Hasher;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[doc(hidden)]
pub const MATERIALIZE_STATUS_INTERVAL: Duration = Duration::from_secs(10);

pub const UNSORTED_SHARD_DIR: &str = "scripthash.unsorted";
#[doc(hidden)]
pub const KEYS_SUBDIR: &str = "keys";
#[doc(hidden)]
pub const POST_SUBDIR: &str = "post";
#[doc(hidden)]
pub const MULTI_SUBDIR: &str = "multi";
#[cfg(debug_assertions)]
#[doc(hidden)]
pub const MPHF_SUBDIR: &str = "mphf";
#[doc(hidden)]
pub const KEYS_DONE_NAME: &str = "DONE.keys";
#[doc(hidden)]
pub const POST_DONE_NAME: &str = "DONE.post";
#[doc(hidden)]
pub const KEYS_DONE_MAGIC: &[u8; 8] = b"SHKEYS02";
#[doc(hidden)]
pub const POST_DONE_MAGIC: &[u8; 8] = b"SHPOST02";
#[doc(hidden)]
pub const LEGACY_DONE_NAME: &str = "DONE";

#[doc(hidden)]
pub const KEY16_LEN: usize = SH_HEAD_KEY_LEN;
/// One keys-body codec. Anything else is leftover (refuse, do not open).
#[doc(hidden)]
pub const KEYS_SPILL_MAGIC: &[u8; 8] = b"SHKSP02\0";
/// Bit 63 in `Key16PackMap` marks a multi key whose low bits hold a saturating
/// count of non-skipped creates capped at `SH_MEGAKEY_MIN_FKS` (257).
#[doc(hidden)]
pub const MULTI_COUNT_BIT: u64 = 1u64 << 63;
#[doc(hidden)]
pub const KEYS_SPILL_HDR: usize = 16;
/// Collect-map estimate: `64 × n_keys` (HashMap overhead, not a prefault).
#[doc(hidden)]
pub const KEYS_COLLECT_BYTES_PER_KEY: u64 = 64;
#[doc(hidden)]
pub const INDEX_REFUSE_KEYS_LEFTOVER: &str = "scripthash unsorted keys leftover from an older extract; wipe store/scripthash.unsorted and rematerialize";
#[doc(hidden)]
pub const INDEX_REFUSE_POST_LEFTOVER: &str = "scripthash unsorted post leftover from an older extract; wipe store/scripthash.unsorted and rematerialize";
/// Inner loc/body batch inside a static worker fk span.
pub const CLASS_A_CHUNK_FKS: u64 = 1 << 16;
/// One posts-body codec. Anything else is leftover (refuse, do not open).
#[doc(hidden)]
pub const POSTS_SPILL_MAGIC: &[u8; 8] = b"SHPST01\0";
#[doc(hidden)]
pub const POSTS_SPILL_HDR: usize = 12;
/// What one pass 2 worker's [`PostBufs`] hold. The rest of the 1.5 GiB it is
/// counted for ([`SH_EXTRACT_WORKER_RAM_BYTES`]) is for its reads, the spills
/// the writer holds, and the running node.
#[doc(hidden)]
pub const SH_POST_BUF_BYTES: u64 = 1 << 30;
/// Most one shard's buffer holds, so a head of few shards neither reserves
/// nor spills [`SH_POST_BUF_BYTES`] in a few huge pieces.
const SH_POST_SHARD_BUF_MAX: u64 = 16 << 20;

/// One extract worker: BDZ `g` + fuse + maps (~1.5 GiB).
pub const SH_EXTRACT_WORKER_RAM_BYTES: u64 = 3 << 29;

#[doc(hidden)]
pub struct MaterializeProgress {
    pub keys_packed: AtomicU64,
    pub shards_published: AtomicU32,
    pub creates_published: AtomicU64,
    pub merge_ns: AtomicU64,
    pub pack_ns: AtomicU64,
    pub mphf_ns: AtomicU64,
    pub body_flush_ns: AtomicU64,
}

impl MaterializeProgress {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self {
            keys_packed: AtomicU64::new(0),
            shards_published: AtomicU32::new(0),
            creates_published: AtomicU64::new(0),
            merge_ns: AtomicU64::new(0),
            pack_ns: AtomicU64::new(0),
            mphf_ns: AtomicU64::new(0),
            body_flush_ns: AtomicU64::new(0),
        }
    }

    #[doc(hidden)]
    pub fn stages(&self) -> MaterializeStageNs {
        MaterializeStageNs {
            merge_ns: self.merge_ns.load(Ordering::Relaxed),
            pack_ns: self.pack_ns.load(Ordering::Relaxed),
            mphf_ns: self.mphf_ns.load(Ordering::Relaxed),
            body_flush_ns: self.body_flush_ns.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct MaterializeStageNs {
    pub merge_ns: u64,
    pub pack_ns: u64,
    pub mphf_ns: u64,
    pub body_flush_ns: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct ShShardMaterialize {
    pub creates: u64,
    pub keys: u64,
    pub max_fk: u64,
    pub merge_ns: u64,
    pub pack_ns: u64,
    pub mphf_ns: u64,
    pub body_flush_ns: u64,
    pub head_fill_ns: u64,
}

impl ShShardMaterialize {
    #[doc(hidden)]
    pub fn with_stages(mut self, stages: MaterializeStageNs) -> Self {
        self.merge_ns = stages.merge_ns;
        self.pack_ns = stages.pack_ns;
        self.mphf_ns = stages.mphf_ns;
        self.body_flush_ns = stages.body_flush_ns;
        self.head_fill_ns = 0;
        self
    }
}

#[doc(hidden)]
pub fn check_cancel(cancel: Option<&AtomicBool>, what: &'static str) -> Result<(), StoreError> {
    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
        Err(StoreError::Cancelled(what))
    } else {
        Ok(())
    }
}

pub fn unsorted_shard_dir(store_dir: &Path) -> PathBuf {
    store_dir.join(UNSORTED_SHARD_DIR)
}

pub fn unsorted_shard_path(dir: &Path, shard: usize) -> PathBuf {
    dir.join(format!("{shard:02x}"))
}

pub fn unsorted_keys_path(dir: &Path, shard: usize) -> PathBuf {
    SpillKind::Keys.shard_dir(dir, shard)
}

pub fn unsorted_keys_spill_path(dir: &Path, shard: usize, seq: u32) -> PathBuf {
    SpillKind::Keys.spill_path(dir, shard, seq)
}

pub fn unsorted_post_path(dir: &Path, shard: usize) -> PathBuf {
    SpillKind::Posts.shard_dir(dir, shard)
}

pub fn unsorted_post_spill_path(dir: &Path, shard: usize, seq: u32) -> PathBuf {
    SpillKind::Posts.spill_path(dir, shard, seq)
}

pub fn unsorted_multi_fuse_path(dir: &Path, shard: usize) -> PathBuf {
    dir.join(MULTI_SUBDIR).join(format!("{shard:02x}.fuse8"))
}

#[cfg(debug_assertions)]
pub fn unsorted_mphf_base(dir: &Path, shard: usize) -> PathBuf {
    dir.join(MPHF_SUBDIR).join(format!("{shard:02x}"))
}

pub fn unsorted_collect_workers() -> usize {
    sh_extract_workers()
}

/// `min(nCPU, max(1, free_RAM / 1.5 GiB))`. `RBITCOIN_SH_MERGE_WORKERS` overrides.
pub fn sh_extract_workers() -> usize {
    let raw = std::env::var("RBITCOIN_SH_MERGE_WORKERS").ok();
    sh_extract_worker_count(
        raw.as_deref(),
        crate::sorted_run::logical_cpus(),
        crate::sorted_run::mem_available_bytes().unwrap_or(0),
    )
}

/// Worker count for one override string and one RAM sample. A missing or
/// non-numeric value uses `cpus` and `free_bytes`. Zero is one worker. A
/// value above 256 is 256.
#[doc(hidden)]
pub fn sh_extract_worker_count(raw: Option<&str>, cpus: usize, free_bytes: u64) -> usize {
    if let Some(s) = raw {
        if let Ok(n) = s.parse::<usize>() {
            return n.clamp(1, 256);
        }
    }
    crate::sorted_run::workers_for_free_ram(cpus, free_bytes, SH_EXTRACT_WORKER_RAM_BYTES)
}

pub fn unsorted_pack_workers() -> usize {
    sh_extract_workers()
}

pub fn clear_unsorted_shard_dir(dir: &Path) {
    let _ = fs::remove_dir_all(dir);
}

#[derive(Debug, Clone)]
pub struct UnsortedCollect {
    pub recs: u64,
    pub last_fk: u64,
    pub per_shard: Vec<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum UnsortedCollectAction {
    Full,
    Append { first: u64, last: u64 },
    Skip,
}

#[doc(hidden)]
pub fn plan_unsorted_collect(
    done_last: Option<u64>,
    class_a_last: u64,
    any_sealed_shards: bool,
    keys_present: bool,
) -> UnsortedCollectAction {
    match done_last {
        None => UnsortedCollectAction::Full,
        Some(d) if d >= class_a_last => UnsortedCollectAction::Skip,
        Some(_) if any_sealed_shards => UnsortedCollectAction::Skip,
        Some(_) if !keys_present => UnsortedCollectAction::Full,
        Some(d) => UnsortedCollectAction::Append {
            first: d.saturating_add(1).max(1),
            last: class_a_last,
        },
    }
}

#[doc(hidden)]
pub fn any_unsorted_keys(dir: &Path, n_shards: usize) -> bool {
    (0..n_shards).any(|si| {
        let p = unsorted_keys_path(dir, si);
        p.is_file() || p.is_dir()
    })
}

#[doc(hidden)]
pub struct PhaseDone {
    pub last_fk: u64,
    pub counts: Vec<u64>,
}

#[doc(hidden)]
pub fn write_phase_done(
    dir: &Path,
    name: &str,
    magic: &[u8; 8],
    last_fk: u64,
    per_shard: &[u64],
) -> Result<(), StoreError> {
    let n = per_shard.len() as u32;
    let mut buf = Vec::with_capacity(20 + per_shard.len() * 8);
    buf.extend_from_slice(magic);
    buf.extend_from_slice(&n.to_le_bytes());
    buf.extend_from_slice(&last_fk.to_le_bytes());
    for c in per_shard {
        buf.extend_from_slice(&c.to_le_bytes());
    }
    let dst = dir.join(name);
    crate::file::write_synced_tmp_rename(&dst, &buf)
}

#[doc(hidden)]
pub fn read_phase_done(
    dir: &Path,
    name: &str,
    magic: &[u8; 8],
    n_shards: usize,
) -> Option<PhaseDone> {
    let buf = fs::read(dir.join(name)).ok()?;
    if buf.len() < 20 || &buf[0..8] != magic {
        return None;
    }
    let mut n_bytes = [0u8; 4];
    n_bytes.copy_from_slice(&buf[8..12]);
    let n = le_u32!(n_bytes, 0) as usize;
    if n != n_shards {
        return None;
    }
    let mut last = [0u8; 8];
    last.copy_from_slice(&buf[12..20]);
    let last_fk = le_u64!(last, 0);
    if buf.len() != 20 + n * 8 {
        return None;
    }
    let mut counts = Vec::with_capacity(n);
    for row in buf[20..].as_chunks::<8>().0 {
        counts.push(le_u64!(row, 0));
    }
    Some(PhaseDone { last_fk, counts })
}

pub fn unsorted_done_last_fk(dir: &Path, n_shards: usize) -> Option<u64> {
    read_phase_done(dir, KEYS_DONE_NAME, KEYS_DONE_MAGIC, n_shards).map(|d| d.last_fk)
}

/// Highest create a `DONE.keys` or `DONE.post` mark names, `0` for none.
pub fn unsorted_marks_last_fk(dir: &Path, n_shards: usize) -> u64 {
    [
        (KEYS_DONE_NAME, KEYS_DONE_MAGIC),
        (POST_DONE_NAME, POST_DONE_MAGIC),
    ]
    .into_iter()
    .filter_map(|(name, magic)| read_phase_done(dir, name, magic, n_shards))
    .map(|d| d.last_fk)
    .max()
    .unwrap_or(0)
}

#[doc(hidden)]
pub fn leftover_legacy_unsorted(dir: &Path) -> bool {
    if !dir.is_dir() {
        return false;
    }
    if dir.join(LEGACY_DONE_NAME).is_file() {
        return true;
    }
    for i in 0..256 {
        if unsorted_shard_path(dir, i).is_file() {
            return true;
        }
        if unsorted_keys_path(dir, i).is_file() {
            return true;
        }
        if unsorted_post_path(dir, i).is_file() {
            return true;
        }
    }
    false
}

/// Contiguous, covering, disjoint create-fk spans. Remainder on the last span.
/// `n_workers` clamps to `[1, span]`.
#[doc(hidden)]
pub fn worker_fk_spans(first: u64, last: u64, n_workers: usize) -> Vec<(u64, u64)> {
    if last < first {
        return Vec::new();
    }
    let span = last.saturating_sub(first).saturating_add(1);
    let n = (n_workers.max(1) as u64).min(span);
    let base = span / n;
    let rem = span % n;
    let mut out = Vec::with_capacity(n as usize);
    let mut cur = first;
    for i in 0..n {
        let len = if i + 1 == n {
            base.saturating_add(rem)
        } else {
            base
        };
        let hi = cur.saturating_add(len.saturating_sub(1));
        out.push((cur, hi));
        cur = hi.saturating_add(1);
    }
    out
}

/// Finished create-fks, not the max fk. A late span must not look like the scan is done.
#[doc(hidden)]
pub fn note_scanned_fks(scanned: &AtomicU64, lo: u64, hi: u64) -> u64 {
    let n = hi.saturating_sub(lo).saturating_add(1);
    scanned.fetch_add(n, Ordering::Relaxed).saturating_add(n)
}

fn key16_sip_keys() -> (u64, u64) {
    static KEYS: std::sync::OnceLock<(u64, u64)> = std::sync::OnceLock::new();
    *KEYS.get_or_init(|| {
        let mut raw = [0u8; 16];
        getrandom::fill(&mut raw).expect("CSPRNG for key16 map hasher");
        (le_u64!(raw, 0), le_u64!(raw, 8))
    })
}

/// Process-keyed SipHash-2-4 hasher for `Key16PackMap` and `Key16FkMap`.
#[derive(Clone)]
#[doc(hidden)]
pub struct Key16SipHasher(bitcoin_hashes::siphash24::HashEngine);

impl Hasher for Key16SipHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        use bitcoin_hashes::HashEngine as _;
        self.0.input(bytes);
    }

    #[inline]
    fn finish(&self) -> u64 {
        use bitcoin_hashes::Hash as _;
        bitcoin_hashes::siphash24::Hash::from_engine(self.0.clone()).as_u64()
    }
}

/// BuildHasher using the per-process CSPRNG SipHash-2-4 key for key16 maps.
#[derive(Default, Clone, Copy)]
#[doc(hidden)]
pub struct Key16SipBuildHasher;

impl std::hash::BuildHasher for Key16SipBuildHasher {
    type Hasher = Key16SipHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        let (k0, k1) = key16_sip_keys();
        Key16SipHasher(bitcoin_hashes::siphash24::HashEngine::with_keys(k0, k1))
    }
}

#[doc(hidden)]
pub type Key16PackMap = HashMap<ShHeadKey, u64, Key16SipBuildHasher>;
#[doc(hidden)]
pub type KeysSpillJob = (usize, Key16PackMap);
#[doc(hidden)]
pub type KeysSpillTx = SyncSender<KeysSpillJob>;
#[doc(hidden)]
pub type KeysSpillRx = Receiver<KeysSpillJob>;

#[doc(hidden)]
pub fn keys_map_estimated_bytes(map: &Key16PackMap) -> u64 {
    (map.len() as u64).saturating_mul(KEYS_COLLECT_BYTES_PER_KEY)
}

#[doc(hidden)]
pub fn largest_keys_shard(maps: &[Key16PackMap]) -> Option<usize> {
    maps.iter()
        .enumerate()
        .filter(|(_, m)| !m.is_empty())
        .max_by_key(|(_, m)| m.len())
        .map(|(i, _)| i)
}

#[doc(hidden)]
pub fn refuse_keys_leftover() -> StoreError {
    StoreError::Corrupt(INDEX_REFUSE_KEYS_LEFTOVER)
}

/// True when a `Key16PackMap` word represents a multi-occurrence key.
#[inline]
#[doc(hidden)]
pub fn is_multi_word(word: u64) -> bool {
    word == 0 || (word & MULTI_COUNT_BIT) != 0
}

/// Saturating non-skipped create count encoded in a multi `Key16PackMap` word.
#[inline]
#[doc(hidden)]
pub fn multi_word_count(word: u64) -> u32 {
    if word == 0 {
        2
    } else if word & MULTI_COUNT_BIT != 0 {
        (word & !MULTI_COUNT_BIT).min(u64::from(SH_MEGAKEY_MIN_FKS)) as u32
    } else {
        1
    }
}

fn encode_multi_word(count: u32) -> u64 {
    MULTI_COUNT_BIT | u64::from(count.min(SH_MEGAKEY_MIN_FKS))
}

/// Vacant stores `word`; occupied merges singles into `MULTI_COUNT_BIT | count`
/// (saturating at `SH_MEGAKEY_MIN_FKS`). Passing `word == 0` encodes multi with
/// count 2 for callers without a per-key count.
#[doc(hidden)]
pub fn insert_key_word(map: &mut Key16PackMap, key: ShHeadKey, word: u64) {
    let incoming = if word == 0 {
        encode_multi_word(2)
    } else {
        word
    };
    insert_key_encoded(map, key, incoming, true);
}

fn insert_key_encoded(map: &mut Key16PackMap, key: ShHeadKey, word: u64, counts_for_mega: bool) {
    match map.entry(key) {
        Entry::Vacant(v) => {
            v.insert(word);
        }
        Entry::Occupied(mut o) => {
            let cur = *o.get();
            let merged = merge_key_words(cur, word, counts_for_mega);
            if merged != cur {
                o.insert(merged);
            }
        }
    }
}

fn merge_key_words(cur: u64, incoming: u64, counts_for_mega: bool) -> u64 {
    let cur_multi = is_multi_word(cur);
    let inc_multi = is_multi_word(incoming);
    match (cur_multi, inc_multi) {
        (false, false) => {
            if cur == incoming {
                cur
            } else if counts_for_mega {
                encode_multi_word(2)
            } else {
                encode_multi_word(0)
            }
        }
        (false, true) => {
            let base = multi_word_count(incoming);
            encode_multi_word(base.saturating_add(u32::from(counts_for_mega)))
        }
        (true, false) => {
            let base = multi_word_count(cur);
            encode_multi_word(base.saturating_add(u32::from(counts_for_mega)))
        }
        (true, true) => {
            encode_multi_word(multi_word_count(cur).saturating_add(multi_word_count(incoming)))
        }
    }
}

/// Insert one create into `Key16PackMap`, tracking saturating count for
/// megakey detection only when `counts_for_mega` is true.
#[doc(hidden)]
pub fn insert_key_pack_v3(map: &mut Key16PackMap, key: ShHeadKey, fk: Fk, counts_for_mega: bool) {
    if fk.is_null() {
        return;
    }
    insert_key_encoded(map, key, fk.0, counts_for_mega);
}

#[doc(hidden)]
pub struct CollectTally {
    pub recs: u64,
    pub hits: u64,
    pub per: Vec<u64>,
}

impl CollectTally {
    #[doc(hidden)]
    pub fn new(n_shards: usize) -> Self {
        Self {
            recs: 0,
            hits: 0,
            per: vec![0; n_shards],
        }
    }
}

/// Add a worker's batch counts once. A zero tally does not touch the atomics.
#[doc(hidden)]
pub fn flush_collect_tally(
    tally: &mut CollectTally,
    recs: &AtomicU64,
    hits: Option<&AtomicU64>,
    per: Option<&[AtomicU64]>,
) {
    if tally.recs != 0 {
        recs.fetch_add(tally.recs, Ordering::Relaxed);
        tally.recs = 0;
    }
    if tally.hits != 0 {
        if let Some(hits) = hits {
            hits.fetch_add(tally.hits, Ordering::Relaxed);
        }
        tally.hits = 0;
    }
    if let Some(per) = per {
        for (slot, n) in per.iter().zip(tally.per.iter_mut()) {
            if *n != 0 {
                slot.fetch_add(*n, Ordering::Relaxed);
                *n = 0;
            }
        }
    }
}

#[doc(hidden)]
pub fn insert_key_pack(map: &mut Key16PackMap, key: ShHeadKey, fk: Fk) {
    if fk.is_null() {
        return;
    }
    insert_key_word(map, key, fk.0);
}

#[doc(hidden)]
pub fn encode_keys_spill(map: &Key16PackMap) -> Vec<u8> {
    let mut multis = Vec::new();
    let mut singles = Vec::new();
    for (k, w) in map {
        if is_multi_word(*w) {
            multis.push((*k, multi_word_count(*w) as u16));
        } else {
            singles.push((*w, *k));
        }
    }
    singles.sort_unstable_by_key(|a| a.0);
    let mut bytes = Vec::with_capacity(
        KEYS_SPILL_HDR
            + multis.len().saturating_mul(KEY16_LEN + 2)
            + singles.len().saturating_mul(KEY16_LEN + 8),
    );
    bytes.extend_from_slice(KEYS_SPILL_MAGIC);
    bytes.extend_from_slice(&(multis.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&(singles.len() as u32).to_le_bytes());
    for (k, count) in &multis {
        bytes.extend_from_slice(k);
        bytes.extend_from_slice(&count.to_le_bytes());
    }
    let mut prev = 0u64;
    for &(fk, k) in &singles {
        write_uleb128(&mut bytes, fk.saturating_sub(prev));
        bytes.extend_from_slice(&k);
        prev = fk;
    }
    bytes
}

#[doc(hidden)]
pub fn fold_keys_spill_bytes(map: &mut Key16PackMap, bytes: &[u8]) -> Result<(), StoreError> {
    let Some(head) = bytes.first_chunk::<KEYS_SPILL_HDR>() else {
        return Err(refuse_keys_leftover());
    };
    if head[0..8] != KEYS_SPILL_MAGIC[..] {
        return Err(refuse_keys_leftover());
    }
    let n_multi = le_u32!(head, 8) as usize;
    let n_single = le_u32!(head, 12) as usize;
    let mut i = KEYS_SPILL_HDR;
    for _ in 0..n_multi {
        if bytes.len().saturating_sub(i) < KEY16_LEN + 2 {
            return Err(StoreError::Corrupt("scripthash keys spill truncated"));
        }
        let mut k = [0u8; KEY16_LEN];
        k.copy_from_slice(&bytes[i..i + KEY16_LEN]);
        i += KEY16_LEN;
        let count = u16::from_le_bytes([bytes[i], bytes[i + 1]]);
        i += 2;
        insert_key_encoded(map, k, encode_multi_word(u32::from(count)), true);
    }
    let mut prev = 0u64;
    for _ in 0..n_single {
        let (delta, n) = read_uleb128(&bytes[i..])
            .map_err(|_| StoreError::Corrupt("scripthash keys spill uleb"))?;
        i = i.saturating_add(n);
        if bytes.len().saturating_sub(i) < KEY16_LEN {
            return Err(StoreError::Corrupt("scripthash keys spill truncated"));
        }
        let mut k = [0u8; KEY16_LEN];
        k.copy_from_slice(&bytes[i..i + KEY16_LEN]);
        i += KEY16_LEN;
        let fk = prev.saturating_add(delta);
        insert_key_word(map, k, fk);
        prev = fk;
    }
    if i != bytes.len() {
        return Err(StoreError::Corrupt("scripthash keys spill trailing bytes"));
    }
    Ok(())
}

#[doc(hidden)]
pub fn parse_spill_seq(name: &str) -> Option<u32> {
    if name.len() == 6 && name.bytes().all(|b| b.is_ascii_digit()) {
        name.parse().ok()
    } else {
        None
    }
}

/// Which sequence-numbered spill directory: `keys/NN/` or `post/NN/`.
#[derive(Clone, Copy)]
pub(crate) enum SpillKind {
    Keys,
    Posts,
}

impl SpillKind {
    const fn subdir(self) -> &'static str {
        match self {
            Self::Keys => KEYS_SUBDIR,
            Self::Posts => POST_SUBDIR,
        }
    }

    fn shard_dir(self, dir: &Path, shard: usize) -> PathBuf {
        dir.join(self.subdir()).join(format!("{shard:02x}"))
    }

    fn spill_path(self, dir: &Path, shard: usize, seq: u32) -> PathBuf {
        self.shard_dir(dir, shard).join(format!("{seq:06}"))
    }

    fn refuse(self) -> StoreError {
        match self {
            Self::Keys => refuse_keys_leftover(),
            Self::Posts => refuse_posts_leftover(),
        }
    }

    const fn stopped(self) -> &'static str {
        match self {
            Self::Keys => "scripthash keys spill writer stopped",
            Self::Posts => "scripthash post spill writer stopped",
        }
    }
}

/// What the spill writer takes: a keys map, or postings a worker has already
/// encoded. They share this directory protocol, not their codec.
pub(crate) trait SpillBody {
    fn is_empty(&self) -> bool;
    fn encode(self) -> Vec<u8>;
}

impl SpillBody for Key16PackMap {
    fn is_empty(&self) -> bool {
        HashMap::is_empty(self)
    }

    fn encode(self) -> Vec<u8> {
        encode_keys_spill(&self)
    }
}

impl SpillBody for Vec<u8> {
    fn is_empty(&self) -> bool {
        Vec::is_empty(self)
    }

    fn encode(self) -> Vec<u8> {
        self
    }
}

fn list_spill_paths(kind: SpillKind, dir: &Path, shard: usize) -> Result<Vec<PathBuf>, StoreError> {
    let p = kind.shard_dir(dir, shard);
    if p.is_file() {
        return Err(kind.refuse());
    }
    if !p.is_dir() {
        return Ok(Vec::new());
    }
    let rd = fs::read_dir(&p).map_err(|e| StoreError::io(&p, e))?;
    let mut seqs = Vec::new();
    for ent in rd {
        let ent = ent.map_err(|e| StoreError::io(&p, e))?;
        let name = ent.file_name();
        let s = name.to_string_lossy();
        if s.ends_with(".tmp") {
            continue;
        }
        let Some(seq) = parse_spill_seq(&s) else {
            return Err(kind.refuse());
        };
        seqs.push((seq, ent.path()));
    }
    seqs.sort_unstable_by_key(|a| a.0);
    Ok(seqs.into_iter().map(|(_, path)| path).collect())
}

fn next_spill_seq(kind: SpillKind, dir: &Path, shard: usize) -> Result<u32, StoreError> {
    let mut max_seq = None;
    for path in list_spill_paths(kind, dir, shard)? {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if let Some(seq) = parse_spill_seq(name) {
            max_seq = Some(max_seq.map_or(seq, |m: u32| m.max(seq)));
        }
    }
    Ok(max_seq.map(|s| s.saturating_add(1)).unwrap_or(0))
}

fn write_spill(
    kind: SpillKind,
    dir: &Path,
    shard: usize,
    seq: u32,
    bytes: &[u8],
) -> Result<(), StoreError> {
    crate::file::write_tmp_rename(&kind.spill_path(dir, shard, seq), bytes)
}

fn unlink_spill_shard(kind: SpillKind, dir: &Path, shard: usize) {
    let p = kind.shard_dir(dir, shard);
    if p.is_dir() {
        let _ = fs::remove_dir_all(&p);
    } else if p.is_file() {
        let _ = fs::remove_file(&p);
    }
}

fn spill_map_from_seq<M: SpillBody>(
    kind: SpillKind,
    dir: &Path,
    shard: usize,
    seqs: &[AtomicU32],
    map: M,
) -> Result<(), StoreError> {
    if map.is_empty() {
        return Ok(());
    }
    let seq = seqs[shard].fetch_add(1, Ordering::Relaxed);
    write_spill(kind, dir, shard, seq, &map.encode())
}

type SpillChannel<M> = (SyncSender<(usize, M)>, Receiver<(usize, M)>);

fn spill_channel<M>() -> SpillChannel<M> {
    mpsc::sync_channel(1)
}

fn send_spill<M: SpillBody>(
    kind: SpillKind,
    tx: &SyncSender<(usize, M)>,
    shard: usize,
    map: M,
) -> Result<(), StoreError> {
    if map.is_empty() {
        return Ok(());
    }
    tx.send((shard, map))
        .map_err(|_| StoreError::Corrupt(kind.stopped()))
}

fn spill_writer<M: SpillBody + Send>(
    kind: SpillKind,
    rx: Receiver<(usize, M)>,
    dir: &Path,
    seqs: &[AtomicU32],
    err: &Mutex<Option<StoreError>>,
) {
    while let Ok((si, map)) = rx.recv() {
        if err.lock().unwrap().is_some() {
            continue;
        }
        if let Err(e) = spill_map_from_seq(kind, dir, si, seqs, map) {
            let mut g = err.lock().unwrap();
            if g.is_none() {
                *g = Some(e);
            }
        }
    }
}

#[doc(hidden)]
pub fn list_keys_spill_paths(dir: &Path, shard: usize) -> Result<Vec<PathBuf>, StoreError> {
    list_spill_paths(SpillKind::Keys, dir, shard)
}

#[doc(hidden)]
pub fn load_keys_shard_map(dir: &Path, shard: usize) -> Result<Key16PackMap, StoreError> {
    let mut map = Key16PackMap::default();
    for path in list_keys_spill_paths(dir, shard)? {
        let bytes = fs::read(&path).map_err(|e| StoreError::io(&path, e))?;
        fold_keys_spill_bytes(&mut map, &bytes)?;
    }
    Ok(map)
}

#[doc(hidden)]
pub fn write_keys_spill(
    dir: &Path,
    shard: usize,
    seq: u32,
    map: &Key16PackMap,
) -> Result<(), StoreError> {
    write_spill(SpillKind::Keys, dir, shard, seq, &encode_keys_spill(map))
}

#[doc(hidden)]
pub fn next_keys_spill_seq(dir: &Path, shard: usize) -> Result<u32, StoreError> {
    next_spill_seq(SpillKind::Keys, dir, shard)
}

#[cfg(debug_assertions)]
pub fn write_keys_spill_entries(
    dir: &Path,
    shard: usize,
    seq: u32,
    items: &[(ShHeadKey, Option<Fk>)],
) -> Result<(), StoreError> {
    let mut map = Key16PackMap::default();
    for &(k, first) in items {
        match first {
            Some(fk) => insert_key_pack(&mut map, k, fk),
            None => insert_key_word(&mut map, k, 0),
        }
    }
    write_keys_spill(dir, shard, seq, &map)
}

#[doc(hidden)]
pub fn unlink_keys_shard(dir: &Path, shard: usize) {
    unlink_spill_shard(SpillKind::Keys, dir, shard)
}

#[doc(hidden)]
pub type Key16FkMap = HashMap<ShHeadKey, Vec<u64>, Key16SipBuildHasher>;

#[derive(Default, Debug)]
#[doc(hidden)]
pub struct PostPackMap {
    pub map: Key16FkMap,
    pub n_fks: usize,
}

#[doc(hidden)]
pub fn refuse_posts_leftover() -> StoreError {
    StoreError::Corrupt(INDEX_REFUSE_POST_LEFTOVER)
}

#[doc(hidden)]
pub fn fks_strictly_increasing(fks: &[u64]) -> bool {
    fks.windows(2).all(|w| w[0] < w[1])
}

/// One pass 2 worker's records: a buffer per shard, allocated once and never
/// grown. A full one is sorted, encoded, and handed to `spill` as its bytes,
/// and then takes records again, so no buffer waits for the writer.
#[doc(hidden)]
pub struct PostBufs {
    pub shards: Vec<Vec<PostRec>>,
}

#[doc(hidden)]
pub type PostRec = (ShHeadKey, u64);

impl PostBufs {
    /// The buffers and one spill of any of them fit in `ram` bytes.
    #[doc(hidden)]
    pub fn new(n_shards: usize, ram: u64) -> Self {
        let bytes = (ram / (n_shards as u64 + 1)).min(SH_POST_SHARD_BUF_MAX);
        let cap = bytes as usize / std::mem::size_of::<PostRec>();
        Self {
            shards: (0..n_shards)
                .map(|_| Vec::with_capacity(cap.max(1)))
                .collect(),
        }
    }

    #[doc(hidden)]
    pub fn push(
        &mut self,
        shard: usize,
        rec: PostRec,
        spill: impl FnOnce(Vec<u8>) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let buf = &mut self.shards[shard];
        buf.push(rec);
        if buf.len() < buf.capacity() {
            return Ok(());
        }
        let bytes = encode_posts_spill(buf);
        buf.clear();
        spill(bytes)
    }

    /// Spill what is left, each shard's buffer freed before the next.
    #[doc(hidden)]
    pub fn finish(
        self,
        mut spill: impl FnMut(usize, Vec<u8>) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        for (si, mut buf) in self.shards.into_iter().enumerate() {
            if !buf.is_empty() {
                spill(si, encode_posts_spill(&mut buf))?;
            }
        }
        Ok(())
    }
}

/// Linear merge of two strictly increasing fk runs. Equals collapse.
#[doc(hidden)]
pub fn merge_sorted_unique_fks(dst: &mut Vec<u64>, src: Vec<u64>) {
    if src.is_empty() {
        return;
    }
    if dst.is_empty() {
        *dst = src;
        dst.dedup();
        return;
    }
    debug_assert!(fks_strictly_increasing(dst));
    debug_assert!(fks_strictly_increasing(&src));
    let mut out = Vec::with_capacity(dst.len().saturating_add(src.len()));
    let mut i = 0usize;
    let mut j = 0usize;
    while i < dst.len() || j < src.len() {
        let take = match (dst.get(i), src.get(j)) {
            (Some(&a), Some(&b)) if a < b => {
                i += 1;
                a
            }
            (Some(&a), Some(&b)) if a > b => {
                j += 1;
                b
            }
            (Some(&a), Some(_)) => {
                i += 1;
                j += 1;
                a
            }
            (Some(&a), None) => {
                i += 1;
                a
            }
            (None, Some(&b)) => {
                j += 1;
                b
            }
            (None, None) => break,
        };
        if out.last().copied() != Some(take) {
            out.push(take);
        }
    }
    *dst = out;
}

#[doc(hidden)]
pub fn fold_post_map(dst: &mut PostPackMap, src: PostPackMap) {
    for (k, fks) in src.map {
        match dst.map.entry(k) {
            Entry::Vacant(v) => {
                let mut f = fks;
                f.dedup();
                debug_assert!(fks_strictly_increasing(&f));
                dst.n_fks = dst.n_fks.saturating_add(f.len());
                v.insert(f);
            }
            Entry::Occupied(mut o) => {
                let before = o.get().len();
                merge_sorted_unique_fks(o.get_mut(), fks);
                dst.n_fks = dst
                    .n_fks
                    .saturating_sub(before)
                    .saturating_add(o.get().len());
            }
        }
    }
}

/// Sort `recs` in place and encode them. A create that pays a script twice
/// is one fk.
#[doc(hidden)]
pub fn encode_posts_spill(recs: &mut Vec<PostRec>) -> Vec<u8> {
    recs.sort_unstable();
    recs.dedup();
    let mut bytes = Vec::with_capacity(POSTS_SPILL_HDR + std::mem::size_of_val(&recs[..]));
    bytes.extend_from_slice(POSTS_SPILL_MAGIC);
    bytes.extend_from_slice(&[0u8; POSTS_SPILL_HDR - 8]);
    let mut n_keys = 0u32;
    for list in recs.chunk_by(|a, b| a.0 == b.0) {
        n_keys += 1;
        bytes.extend_from_slice(&list[0].0);
        write_uleb128(&mut bytes, list.len() as u64);
        let mut prev = 0u64;
        for &(_, fk) in list {
            write_uleb128(&mut bytes, fk - prev);
            prev = fk;
        }
    }
    bytes[8..POSTS_SPILL_HDR].copy_from_slice(&n_keys.to_le_bytes());
    bytes
}

#[doc(hidden)]
pub fn fold_posts_spill_bytes(map: &mut PostPackMap, bytes: &[u8]) -> Result<(), StoreError> {
    if bytes.len() < POSTS_SPILL_HDR {
        return Err(refuse_posts_leftover());
    }
    let mut hdr = [0u8; POSTS_SPILL_HDR];
    hdr.copy_from_slice(&bytes[..POSTS_SPILL_HDR]);
    if hdr[0..8] != POSTS_SPILL_MAGIC[..] {
        return Err(refuse_posts_leftover());
    }
    let n_keys = le_u32!(hdr, 8) as usize;
    let mut i = POSTS_SPILL_HDR;
    let mut src = PostPackMap::default();
    for _ in 0..n_keys {
        if bytes.len().saturating_sub(i) < KEY16_LEN {
            return Err(StoreError::Corrupt("scripthash posts spill truncated"));
        }
        let mut k = [0u8; KEY16_LEN];
        k.copy_from_slice(&bytes[i..i + KEY16_LEN]);
        i += KEY16_LEN;
        let (n, nread) = read_uleb128(&bytes[i..])
            .map_err(|_| StoreError::Corrupt("scripthash posts spill uleb"))?;
        i = i.saturating_add(nread);
        // Each delta is a byte or more, so the bytes left bound the count.
        if n > bytes.len().saturating_sub(i) as u64 {
            return Err(StoreError::Corrupt("scripthash posts spill truncated"));
        }
        let mut fks = Vec::with_capacity(n as usize);
        let mut prev = 0u64;
        for _ in 0..n {
            let (delta, nread) = read_uleb128(&bytes[i..])
                .map_err(|_| StoreError::Corrupt("scripthash posts spill uleb"))?;
            i = i.saturating_add(nread);
            // Fks ascend from 1, so no delta is zero.
            let fk = prev
                .checked_add(delta)
                .filter(|&fk| fk > prev)
                .ok_or(StoreError::Corrupt("scripthash posts spill order"))?;
            fks.push(fk);
            prev = fk;
        }
        src.map.insert(k, fks);
        src.n_fks = src.n_fks.saturating_add(n as usize);
    }
    if i != bytes.len() {
        return Err(StoreError::Corrupt("scripthash posts spill trailing bytes"));
    }
    fold_post_map(map, src);
    Ok(())
}

#[doc(hidden)]
pub fn list_posts_spill_paths(dir: &Path, shard: usize) -> Result<Vec<PathBuf>, StoreError> {
    list_spill_paths(SpillKind::Posts, dir, shard)
}

#[doc(hidden)]
pub fn load_post_shard_map(dir: &Path, shard: usize) -> Result<PostPackMap, StoreError> {
    let mut map = PostPackMap::default();
    for path in list_posts_spill_paths(dir, shard)? {
        let bytes = fs::read(&path).map_err(|e| StoreError::io(&path, e))?;
        fold_posts_spill_bytes(&mut map, &bytes)?;
    }
    Ok(map)
}

#[doc(hidden)]
pub fn next_post_spill_seq(dir: &Path, shard: usize) -> Result<u32, StoreError> {
    next_spill_seq(SpillKind::Posts, dir, shard)
}

#[doc(hidden)]
pub fn unlink_post_shard(dir: &Path, shard: usize) {
    unlink_spill_shard(SpillKind::Posts, dir, shard)
}

#[cfg(debug_assertions)]
pub fn write_post_spill_entries(
    dir: &Path,
    shard: usize,
    seq: u32,
    items: &[(ShHeadKey, &[u64])],
) -> Result<(), StoreError> {
    let mut recs: Vec<PostRec> = items
        .iter()
        .flat_map(|&(k, fks)| fks.iter().map(move |&fk| (k, fk)))
        .collect();
    write_spill(
        SpillKind::Posts,
        dir,
        shard,
        seq,
        &encode_posts_spill(&mut recs),
    )
}

#[cfg(debug_assertions)]
pub fn load_post_shard_entries(
    dir: &Path,
    shard: usize,
) -> Result<Vec<(ShHeadKey, Vec<u64>)>, StoreError> {
    let map = load_post_shard_map(dir, shard)?;
    Ok(map.map.into_iter().collect())
}

#[doc(hidden)]
pub fn finish_key_shard(
    table: &ScriptHashTable,
    dir: &Path,
    shard: usize,
    n_shards: usize,
) -> Result<(u64, u64, u64), StoreError> {
    let map = load_keys_shard_map(dir, shard)?;
    let times = seal_pack_map_to_head_and_fuse(table, dir, shard, n_shards, map)?;
    unlink_keys_shard(dir, shard);
    Ok(times)
}

#[doc(hidden)]
pub fn spill_shard_map(
    dir: &Path,
    shard: usize,
    seqs: &[AtomicU32],
    map: Key16PackMap,
) -> Result<(), StoreError> {
    spill_map_from_seq(SpillKind::Keys, dir, shard, seqs, map)
}

#[doc(hidden)]
pub fn spill_largest_keys_while_over(
    maps: &mut [Key16PackMap],
    budget: u64,
    mut spill: impl FnMut(usize, Key16PackMap) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    while maps.iter().map(keys_map_estimated_bytes).sum::<u64>() >= budget {
        let Some(si) = largest_keys_shard(maps) else {
            break;
        };
        spill(si, std::mem::take(&mut maps[si]))?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn spill_all_keys_maps(
    maps: &mut [Key16PackMap],
    mut spill: impl FnMut(usize, Key16PackMap) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    for (si, local) in maps.iter_mut().enumerate() {
        spill(si, std::mem::take(local))?;
    }
    Ok(())
}

/// One in-flight map. The next spill blocks until the writer takes this one.
#[doc(hidden)]
pub fn keys_spill_channel() -> (KeysSpillTx, KeysSpillRx) {
    spill_channel()
}

#[doc(hidden)]
pub fn send_keys_spill(
    tx: &KeysSpillTx,
    shard: usize,
    map: Key16PackMap,
) -> Result<(), StoreError> {
    send_spill(SpillKind::Keys, tx, shard, map)
}

#[doc(hidden)]
pub fn keys_spill_writer(
    rx: KeysSpillRx,
    dir: &Path,
    seqs: &[AtomicU32],
    err: &Mutex<Option<StoreError>>,
) {
    spill_writer(SpillKind::Keys, rx, dir, seqs, err)
}

#[doc(hidden)]
pub fn collect_keys_from_txs(
    txs: &TxTable,
    table: &ScriptHashTable,
    dir: &Path,
    first: u64,
    named: &ClassASynced,
    workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    let last = named.through();
    let n_shards = table.head_shard_count().max(1);
    if last < first {
        return Ok(UnsortedCollect {
            recs: 0,
            last_fk: last,
            per_shard: vec![0; n_shards],
        });
    }
    fs::create_dir_all(dir.join(KEYS_SUBDIR)).map_err(|e| StoreError::io(dir, e))?;
    let budget = SH_EXTRACT_WORKER_RAM_BYTES;
    let seqs: Vec<AtomicU32> = {
        let mut v = Vec::with_capacity(n_shards);
        for si in 0..n_shards {
            v.push(AtomicU32::new(next_keys_spill_seq(dir, si)?));
        }
        v
    };
    let recs = AtomicU64::new(0);
    let scanned = AtomicU64::new(0);
    let span_fks = last.saturating_sub(first).saturating_add(1);
    let err = Mutex::new(None::<StoreError>);
    let t0 = Instant::now();
    let last_status = Mutex::new(t0);
    let spans = worker_fk_spans(first, last, workers);
    let live = rbitcoin_log::progress::begin("scripthash keys collect", span_fks);
    std::thread::scope(|scope| {
        let n_workers = spans.len().max(1);
        rbitcoin_log::info!(
            "store: scripthash keys collect start workers={n_workers} budget_MiB={} fk={first}..{last}",
            budget / (1 << 20)
        );
        let (tx, rx) = keys_spill_channel();
        scope.spawn(|| keys_spill_writer(rx, dir, &seqs, &err));
        for &(span_lo, span_hi) in &spans {
            let tx = tx.clone();
            let recs = &recs;
            let scanned = &scanned;
            let live = &live;
            let err = &err;
            let last_status = &last_status;
            scope.spawn(move || {
                let mut locals: Vec<Key16PackMap> =
                    (0..n_shards).map(|_| Key16PackMap::default()).collect();
                let mut tally = CollectTally::new(0);
                for (lo, hi) in chunk_ranges(span_lo, span_hi, CLASS_A_CHUNK_FKS) {
                    if check_cancel(cancel, "scripthash keys collect").is_err() {
                        let mut g = err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(StoreError::Cancelled("scripthash keys collect"));
                        }
                        break;
                    }
                    if err.lock().unwrap().is_some() {
                        break;
                    }
                    let r = txs.for_each_outputs_in_fk_span(lo, hi, |fk, _vout, _val, script| {
                        let sh = crate::scripthash::script_hash(script);
                        let si = prefix_shard_of(&sh, n_shards);
                        tally.recs = tally.recs.saturating_add(1);
                        insert_key_pack_v3(
                            &mut locals[si],
                            head_key_from_full(&sh),
                            fk,
                            sh_history_script_pays(script),
                        );
                        Ok(())
                    });
                    flush_collect_tally(&mut tally, recs, None, None);
                    if let Err(e) = r {
                        *err.lock().unwrap() = Some(e);
                        break;
                    }
                    if let Err(e) = spill_largest_keys_while_over(&mut locals, budget, |si, map| {
                        send_keys_spill(&tx, si, map)
                    }) {
                        let mut g = err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(e);
                        }
                        break;
                    }
                    let done = note_scanned_fks(scanned, lo, hi);
                    live.set_done(done);
                    let now = Instant::now();
                    let mut st = last_status.lock().unwrap();
                    if now.duration_since(*st) >= MATERIALIZE_STATUS_INTERVAL {
                        *st = now;
                        rbitcoin_log::info!(
                            "store: scripthash keys collect scanned={done}/{span_fks} recs={} elapsed={:?}",
                            recs.load(Ordering::Relaxed),
                            t0.elapsed()
                        );
                    }
                }
                if err.lock().unwrap().is_none() {
                    rbitcoin_log::info!(
                        "store: scripthash keys collect flush span={span_lo}..{span_hi}"
                    );
                    if let Err(e) = spill_all_keys_maps(&mut locals, |si, map| {
                        send_keys_spill(&tx, si, map)
                    }) {
                        let mut g = err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(e);
                        }
                    }
                }
            });
        }
        drop(tx);
    });
    if let Some(e) = err.lock().unwrap().take() {
        return Err(e);
    }
    drop(live);
    let merge_workers = workers.max(1).min(n_shards.max(1));
    fs::create_dir_all(dir.join(MULTI_SUBDIR)).map_err(|e| StoreError::io(dir, e))?;
    let live_merge = rbitcoin_log::progress::begin("scripthash keys merge", n_shards as u64);
    rbitcoin_log::info!(
        "store: scripthash keys merge start n_shards={n_shards} workers={merge_workers}"
    );
    let t_merge = Instant::now();
    let per_shard: Vec<AtomicU64> = (0..n_shards).map(|_| AtomicU64::new(0)).collect();
    if merge_workers <= 1 {
        for (si, slot) in per_shard.iter().enumerate() {
            check_cancel(cancel, "scripthash keys merge")?;
            let (n, fold_ns, bdz_ns) = finish_key_shard(table, dir, si, n_shards)?;
            slot.store(n, Ordering::Relaxed);
            live_merge.add_done(1);
            rbitcoin_log::info!(
                "store: scripthash keys merge shard={si:02x} keys={n} fold={:?} bdz={:?}",
                Duration::from_nanos(fold_ns),
                Duration::from_nanos(bdz_ns)
            );
        }
    } else {
        let merge_err = Mutex::new(None::<StoreError>);
        let merge_jobs = Mutex::new(VecDeque::from_iter(0..n_shards));
        std::thread::scope(|scope| {
            for _ in 0..merge_workers {
                let merge_jobs = &merge_jobs;
                let merge_err = &merge_err;
                let per_shard = &per_shard;
                let live_merge = &live_merge;
                scope.spawn(move || loop {
                    if check_cancel(cancel, "scripthash keys merge").is_err() {
                        let mut g = merge_err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(StoreError::Cancelled("scripthash keys merge"));
                        }
                        break;
                    }
                    if merge_err.lock().unwrap().is_some() {
                        break;
                    }
                    let si = merge_jobs.lock().unwrap().pop_front();
                    let Some(si) = si else {
                        break;
                    };
                    match finish_key_shard(table, dir, si, n_shards) {
                        Ok((n, fold_ns, bdz_ns)) => {
                            per_shard[si].store(n, Ordering::Relaxed);
                            live_merge.add_done(1);
                            rbitcoin_log::info!(
                                "store: scripthash keys merge shard={si:02x} keys={n} fold={:?} bdz={:?}",
                                Duration::from_nanos(fold_ns),
                                Duration::from_nanos(bdz_ns)
                            );
                        }
                        Err(e) => {
                            *merge_err.lock().unwrap() = Some(e);
                            break;
                        }
                    }
                });
            }
        });
        if let Some(e) = merge_err.lock().unwrap().take() {
            return Err(e);
        };
    }
    let per_shard: Vec<u64> = per_shard
        .iter()
        .map(|c| c.load(Ordering::Relaxed))
        .collect();
    rbitcoin_log::info!(
        "store: scripthash keys merge done elapsed={:?}",
        t_merge.elapsed()
    );
    write_phase_done(dir, KEYS_DONE_NAME, KEYS_DONE_MAGIC, last, &per_shard)?;
    Ok(UnsortedCollect {
        recs: recs.load(Ordering::Relaxed),
        last_fk: last,
        per_shard,
    })
}

pub fn collect_unsorted_shard_files(
    store: &Store,
    dir: &Path,
    n_shards: usize,
    workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    collect_unsorted_covering_class_a(store, dir, n_shards, workers, false, cancel)
}

pub fn collect_unsorted_covering_class_a(
    store: &Store,
    dir: &Path,
    n_shards: usize,
    workers: usize,
    any_sealed_shards: bool,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    collect_unsorted_covering_txs(
        &store.txs,
        &store.scripthash,
        dir,
        n_shards,
        workers,
        any_sealed_shards,
        cancel,
    )
}

/// Drop a part-built index whose second scan ran past its first, which an
/// older version could leave. Its rows can sit in another script's slot, so
/// neither its postings nor a shard packed from them can be kept.
/// With no shard packed there is nothing to drop: pass 1 merges its key files
/// before it writes `DONE.keys`, so the plan is a full scan from the start.
fn discard_overrun_build(
    table: &ScriptHashTable,
    dir: &Path,
    n_shards: usize,
) -> Result<bool, StoreError> {
    let keys = unsorted_done_last_fk(dir, n_shards);
    let posts = read_phase_done(dir, POST_DONE_NAME, POST_DONE_MAGIC, n_shards);
    let overrun = matches!((keys, posts), (Some(k), Some(p)) if p.last_fk > k);
    if overrun {
        rbitcoin_log::warn!(
            "store: a part-built scripthash index has postings past its keys; starting it over"
        );
        // The marks in `dir` go last, so a crash in between repeats this.
        table.reinit_empty_for_cold_materialize()?;
        ColdProgress::clear(table.store_dir());
        clear_unsorted_shard_dir(dir);
    }
    Ok(overrun)
}

pub fn collect_unsorted_covering_txs(
    txs: &TxTable,
    table: &ScriptHashTable,
    dir: &Path,
    n_shards: usize,
    workers: usize,
    any_sealed_shards: bool,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    collect_unsorted_covering_txs_capped(
        txs,
        table,
        dir,
        n_shards,
        workers,
        any_sealed_shards,
        None,
        cancel,
    )
}

#[allow(clippy::too_many_arguments)]
fn collect_unsorted_covering_txs_capped(
    txs: &TxTable,
    table: &ScriptHashTable,
    dir: &Path,
    n_shards: usize,
    workers: usize,
    any_sealed_shards: bool,
    max_fk: Option<u64>,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    let any_sealed_shards = any_sealed_shards && !discard_overrun_build(table, dir, n_shards)?;
    let settled = txs.settled_count();
    let last = match max_fk {
        Some(cap) => settled.min(cap),
        None => settled,
    };
    // `DONE.keys` names creates through `last`; they reach the device first.
    let named = txs.sync_class_a_named(last)?;
    if leftover_legacy_unsorted(dir)
        && read_phase_done(dir, KEYS_DONE_NAME, KEYS_DONE_MAGIC, n_shards).is_none()
    {
        clear_unsorted_shard_dir(dir);
    }
    let done = read_phase_done(dir, KEYS_DONE_NAME, KEYS_DONE_MAGIC, n_shards);
    let keys_present = any_unsorted_keys(dir, n_shards);
    let mut action = plan_unsorted_collect(
        done.as_ref().map(|d| d.last_fk),
        last,
        any_sealed_shards,
        keys_present,
    );
    // Keep Pass 1 and Pass 2 aligned when capping Pass 1 for inline `ver=3`:
    // wider stale `DONE.keys` would mark keys multi that Pass 2 sees once.
    if max_fk.is_some() && !any_sealed_shards && done.as_ref().is_some_and(|d| d.last_fk > last) {
        action = UnsortedCollectAction::Full;
    }
    check_cancel(cancel, "scripthash keys collect")?;
    match action {
        UnsortedCollectAction::Skip => {
            let d = done.expect("skip requires DONE.keys");
            Ok(UnsortedCollect {
                recs: d.counts.iter().sum(),
                last_fk: d.last_fk,
                per_shard: d.counts,
            })
        }
        UnsortedCollectAction::Full => {
            clear_unsorted_shard_dir(dir);
            collect_keys_from_txs(txs, table, dir, 1, &named, workers, cancel)
        }
        UnsortedCollectAction::Append { first, .. } => {
            collect_keys_from_txs(txs, table, dir, first, &named, workers, cancel)
        }
    }
}

#[doc(hidden)]
pub fn write_multi_fuse_keys(
    dir: &Path,
    si: usize,
    dupes: &[ShHeadKey],
) -> Result<u64, StoreError> {
    let path = unsorted_multi_fuse_path(dir, si);
    if dupes.is_empty() {
        let _ = fs::remove_file(&path);
        return Ok(0);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| StoreError::io(parent, e))?;
    }
    let (fuse, mix) = SealedFuse8::build_keyed(dupes, dupes.len())?;
    fuse.write_keyed_to(&path, mix)?;
    Ok(dupes.len() as u64)
}

#[doc(hidden)]
pub fn seal_pack_map_to_head_and_fuse(
    table: &ScriptHashTable,
    dir: &Path,
    si: usize,
    n_shards: usize,
    map: Key16PackMap,
) -> Result<(u64, u64, u64), StoreError> {
    let nkeys = map.len() as u64;
    let t_fold = Instant::now();
    let n = map.len();
    let mut recs = Vec::with_capacity(n);
    let mut dupes = Vec::new();
    let mut megas = Vec::new();
    let mut n_singles = 0u64;
    // Consuming the map drops its buckets before fuse8 and BDZ.
    for (k, w) in map {
        if is_multi_word(w) {
            dupes.push(k);
            if multi_word_count(w) >= SH_MEGAKEY_MIN_FKS {
                megas.push(k);
            }
            recs.push((k, 0));
        } else {
            n_singles += 1;
            recs.push((k, w));
        }
    }
    dupes.sort_unstable();
    dupes.dedup();
    let _n_fuse = write_multi_fuse_keys(dir, si, &dupes)?;
    drop(dupes);
    write_mega_keys(dir, si, &megas)?;
    drop(megas);
    let fold_ns = t_fold.elapsed().as_nanos() as u64;
    let t_bdz = Instant::now();
    let head = sorted_main_shard_path(table.store_dir(), si, n_shards);
    let _ = fs::remove_file(mphf_path(&head));
    let _ = fs::remove_file(val_path(&head));
    MphfHead::write_pack8(&head, &recs)?;
    if si < table.head_shard_count() {
        table.set_extract_inline_creates(si, n_singles)?;
    }
    let bdz_ns = t_bdz.elapsed().as_nanos() as u64;
    Ok((nkeys, fold_ns, bdz_ns))
}

pub fn seal_mphf_from_keys(
    table: &ScriptHashTable,
    dir: &Path,
    n_shards: usize,
    cancel: Option<&AtomicBool>,
) -> Result<(), StoreError> {
    fs::create_dir_all(dir.join(MULTI_SUBDIR)).map_err(|e| StoreError::io(dir, e))?;
    let unsealed: HashSet<usize> = table.unsealed_main_shards().into_iter().collect();
    let jobs: Vec<usize> = (0..n_shards)
        .filter(|&si| {
            if !unsealed.contains(&si) {
                unlink_keys_shard(dir, si);
                return false;
            }
            let p = unsorted_keys_path(dir, si);
            p.is_dir() || p.is_file()
        })
        .collect();
    let remaining = jobs.len();
    let t_all = Instant::now();
    let workers = sh_extract_workers().max(1).min(remaining.max(1));
    let live = (remaining > 0).then(|| {
        rbitcoin_log::progress::begin_at(
            "scripthash keys merge",
            n_shards as u64,
            (n_shards - remaining) as u64,
        )
    });
    if remaining > 0 {
        rbitcoin_log::info!(
            "store: scripthash keys merge start remaining={remaining} n_shards={n_shards} workers={workers}"
        );
    }
    let err = Mutex::new(None::<StoreError>);
    let jobq = Mutex::new(VecDeque::from(jobs));
    std::thread::scope(|scope| {
        for _ in 0..workers.min(remaining.max(1)) {
            if remaining == 0 {
                break;
            }
            let jobq = &jobq;
            let err = &err;
            let live = live.as_ref();
            scope.spawn(move || loop {
                if check_cancel(cancel, "scripthash mphf from keys").is_err() {
                    let mut g = err.lock().unwrap();
                    if g.is_none() {
                        *g = Some(StoreError::Cancelled("scripthash mphf from keys"));
                    }
                    break;
                }
                if err.lock().unwrap().is_some() {
                    break;
                }
                let Some(si) = jobq.lock().unwrap().pop_front() else {
                    break;
                };
                match seal_one_mphf_shard(table, dir, si, n_shards) {
                    Ok((nkeys, fold_ns, bdz_ns)) => {
                        if let Some(live) = live {
                            live.add_done(1);
                        }
                        rbitcoin_log::info!(
                            "store: scripthash keys merge shard={si:02x} keys={nkeys} fold={:?} bdz={:?}",
                            Duration::from_nanos(fold_ns),
                            Duration::from_nanos(bdz_ns)
                        );
                    }
                    Err(e) => {
                        *err.lock().unwrap() = Some(e);
                        break;
                    }
                }
            });
        }
    });
    if let Some(e) = err.lock().unwrap().take() {
        return Err(e);
    }
    if remaining > 0 {
        rbitcoin_log::info!(
            "store: scripthash keys merge done remaining={remaining} elapsed={:?}",
            t_all.elapsed()
        );
    }
    Ok(())
}

#[doc(hidden)]
pub fn seal_one_mphf_shard(
    table: &ScriptHashTable,
    dir: &Path,
    si: usize,
    n_shards: usize,
) -> Result<(usize, u64, u64), StoreError> {
    let map = load_keys_shard_map(dir, si)?;
    let (nkeys, fold_ns, bdz_ns) = seal_pack_map_to_head_and_fuse(table, dir, si, n_shards, map)?;
    unlink_keys_shard(dir, si);
    Ok((nkeys as usize, fold_ns, bdz_ns))
}

#[doc(hidden)]
pub fn open_multi_fuses(
    dir: &Path,
    n_shards: usize,
) -> Result<Vec<Option<(SealedFuse8, MixKey)>>, StoreError> {
    let mut out = Vec::with_capacity(n_shards);
    for si in 0..n_shards {
        let p = unsorted_multi_fuse_path(dir, si);
        if p.is_file() {
            out.push(Some(SealedFuse8::read_keyed_from(&p)?));
        } else {
            out.push(None);
        }
    }
    Ok(out)
}

#[doc(hidden)]
pub fn leftover_post_file(dir: &Path) -> bool {
    (0..256).any(|i| unsorted_post_path(dir, i).is_file())
}

#[allow(clippy::too_many_arguments)]
fn collect_posts_from_txs_with_v3(
    txs: &TxTable,
    table: &ScriptHashTable,
    dir: &Path,
    first: u64,
    named: &ClassASynced,
    workers: usize,
    v3: Option<(&Store, ShBulkV3Config)>,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    let last = named.through();
    let n_shards = table.head_shard_count().max(1);
    if last < first {
        return Ok(UnsortedCollect {
            recs: 0,
            last_fk: last,
            per_shard: vec![0; n_shards],
        });
    }
    if leftover_post_file(dir) {
        return Err(refuse_posts_leftover());
    }
    fs::create_dir_all(dir.join(POST_SUBDIR)).map_err(|e| StoreError::io(dir, e))?;
    let fuses = Arc::new(open_multi_fuses(dir, n_shards)?);
    let mega_sets: Arc<Vec<HashSet<ShHeadKey>>> = Arc::new(if v3.is_some() {
        let mut v = Vec::with_capacity(n_shards);
        for si in 0..n_shards {
            v.push(load_mega_keys(dir, si)?);
        }
        v
    } else {
        Vec::new()
    });
    let v3_active = v3.filter(|_| mega_sets.iter().any(|s| !s.is_empty()));
    let mega_dir_ready = if v3_active.is_some() {
        let p = dir.join(MEGA_POST_SUBDIR);
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).map_err(|e| StoreError::io(&p, e))?;
        true
    } else {
        false
    };
    let budget = SH_POST_BUF_BYTES;
    let seqs: Vec<AtomicU32> = (0..n_shards)
        .map(|si| next_post_spill_seq(dir, si).map(AtomicU32::new))
        .collect::<Result<_, _>>()?;
    let mega_seqs: Vec<AtomicU32> = (0..n_shards).map(|_| AtomicU32::new(0)).collect();
    let recs = AtomicU64::new(0);
    let hits = AtomicU64::new(0);
    let scanned = AtomicU64::new(0);
    let span_fks = last.saturating_sub(first).saturating_add(1);
    let per = (0..n_shards).map(|_| AtomicU64::new(0)).collect::<Vec<_>>();
    let err = Mutex::new(None::<StoreError>);
    let t0 = Instant::now();
    let last_status = Mutex::new(t0);
    let spans = worker_fk_spans(first, last, workers);
    let live = rbitcoin_log::progress::begin("scripthash postings collect", span_fks);
    let worker_stats = std::thread::scope(|scope| {
        let n_workers = spans.len().max(1);
        rbitcoin_log::info!(
            "store: scripthash postings collect start workers={n_workers} budget_MiB={} fk={first}..{last} v3={mega_dir_ready}",
            budget / (1 << 20)
        );
        let (tx, rx) = spill_channel::<Vec<u8>>();
        scope.spawn(|| spill_writer(SpillKind::Posts, rx, dir, &seqs, &err));
        let mega_tx = v3_active.map(|_| {
            let (mtx, mrx) = mpsc::sync_channel::<(usize, Vec<u8>)>(1);
            scope.spawn(|| mega_spill_writer(mrx, dir, &mega_seqs, &err));
            mtx
        });
        let mut handles = Vec::with_capacity(spans.len());
        for &(span_lo, span_hi) in &spans {
            let tx = tx.clone();
            let mtx = mega_tx.clone();
            let fuses = Arc::clone(&fuses);
            let mega_sets = Arc::clone(&mega_sets);
            let recs = &recs;
            let hits = &hits;
            let scanned = &scanned;
            let live = &live;
            let per = &per;
            let err = &err;
            let last_status = &last_status;
            handles.push(scope.spawn(move || {
                let post_budget = if mtx.is_some() { budget / 2 } else { budget };
                let mut bufs = PostBufs::new(n_shards, post_budget);
                let mut mega_bufs = mtx.as_ref().map(|_| MegaPostBufs::new(n_shards, post_budget));
                let mut stats_maps: Vec<HashMap<ShHeadKey, MegaKeyStats>> = if mtx.is_some() {
                    (0..n_shards).map(|_| HashMap::new()).collect()
                } else {
                    Vec::new()
                };
                let mut tally = CollectTally::new(n_shards);
                for (lo, hi) in chunk_ranges(span_lo, span_hi, CLASS_A_CHUNK_FKS) {
                    if check_cancel(cancel, "scripthash postings collect").is_err() {
                        let mut g = err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(StoreError::Cancelled("scripthash postings collect"));
                        }
                        break;
                    }
                    if err.lock().unwrap().is_some() {
                        break;
                    }
                    let r = scan_posts_chunk(
                        txs,
                        lo,
                        hi,
                        &fuses,
                        &mega_sets,
                        v3_active,
                        &mut bufs,
                        mega_bufs.as_mut(),
                        &mut stats_maps,
                        &tx,
                        mtx.as_ref(),
                        &mut tally,
                    );
                    flush_collect_tally(&mut tally, recs, Some(hits), Some(per));
                    if let Err(e) = r {
                        *err.lock().unwrap() = Some(e);
                        break;
                    }
                    let done = note_scanned_fks(scanned, lo, hi);
                    live.set_done(done);
                    let now = Instant::now();
                    let mut st = last_status.lock().unwrap();
                    if now.duration_since(*st) >= MATERIALIZE_STATUS_INTERVAL {
                        *st = now;
                        rbitcoin_log::info!(
                            "store: scripthash postings collect scanned={done}/{span_fks} recs={} hits={} elapsed={:?}",
                            recs.load(Ordering::Relaxed),
                            hits.load(Ordering::Relaxed),
                            t0.elapsed()
                        );
                    }
                }
                if err.lock().unwrap().is_none() {
                    rbitcoin_log::info!(
                        "store: scripthash postings collect flush span={span_lo}..{span_hi}"
                    );
                    if let Err(e) = bufs.finish(|si, bytes| {
                        send_spill(SpillKind::Posts, &tx, si, bytes)
                    }) {
                        let mut g = err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(e);
                        }
                    }
                    if let (Some(mb), Some(mtx)) = (mega_bufs, mtx.as_ref()) {
                        if let Err(e) = mb.finish(|si, bytes| send_mega_spill(mtx, si, bytes)) {
                            let mut g = err.lock().unwrap();
                            if g.is_none() {
                                *g = Some(e);
                            }
                        }
                    }
                }
                stats_maps
            }));
        }
        drop(tx);
        drop(mega_tx);
        let mut all_stats = Vec::with_capacity(handles.len());
        for h in handles {
            match h.join() {
                Ok(s) => all_stats.push(s),
                Err(_) => {
                    let mut g = err.lock().unwrap();
                    if g.is_none() {
                        *g = Some(StoreError::Corrupt("scripthash postings worker panicked"));
                    }
                }
            }
        }
        all_stats
    });
    if let Some(e) = err.lock().unwrap().take() {
        return Err(e);
    }
    if let Some((_, cfg)) = v3_active {
        sync_mega_post_dirs(dir, n_shards)?;
        merge_and_write_mega_stats(dir, n_shards, &cfg, worker_stats)?;
    }
    let per_shard: Vec<u64> = per.iter().map(|a| a.load(Ordering::Relaxed)).collect();
    write_phase_done(dir, POST_DONE_NAME, POST_DONE_MAGIC, last, &per_shard)?;
    Ok(UnsortedCollect {
        recs: recs.load(Ordering::Relaxed),
        last_fk: last,
        per_shard,
    })
}

#[allow(clippy::too_many_arguments)]
fn scan_posts_chunk(
    txs: &TxTable,
    lo: u64,
    hi: u64,
    fuses: &[Option<(SealedFuse8, MixKey)>],
    mega_sets: &[HashSet<ShHeadKey>],
    v3_active: Option<(&Store, ShBulkV3Config)>,
    bufs: &mut PostBufs,
    mut mega_bufs: Option<&mut MegaPostBufs>,
    stats_maps: &mut [HashMap<ShHeadKey, MegaKeyStats>],
    tx: &SyncSender<(usize, Vec<u8>)>,
    mtx: Option<&SyncSender<(usize, Vec<u8>)>>,
    tally: &mut CollectTally,
) -> Result<(), StoreError> {
    let n_shards = fuses.len();
    let spenders = match v3_active {
        Some((store, cfg)) => {
            Some(store.read_active_spenders_in_fk_span(lo, hi, cfg.through_height, cfg.last_fk)?)
        }
        None => None,
    };
    txs.for_each_outputs_in_fk_span(lo, hi, |fk, vout, val, script| {
        tally.recs = tally.recs.saturating_add(1);
        let sh = crate::scripthash::script_hash(script);
        let si = prefix_shard_of(&sh, n_shards);
        let Some((fuse, mix)) = fuses[si].as_ref() else {
            return Ok(());
        };
        let key = head_key_from_full(&sh);
        if !fuse.contains(mix.mix(&key)) {
            return Ok(());
        }
        bufs.push(si, (key, fk.0), |bytes| {
            send_spill(SpillKind::Posts, tx, si, bytes)
        })?;
        tally.hits = tally.hits.saturating_add(1);
        tally.per[si] = tally.per[si].saturating_add(1);
        let (Some((store, cfg)), Some(mb), Some(mtx), Some(sp_rows)) =
            (v3_active, mega_bufs.as_deref_mut(), mtx, spenders.as_ref())
        else {
            return Ok(());
        };
        if !mega_sets[si].contains(&key)
            || fk.0 > cfg.last_fk
            || Some(fk) == cfg.genesis_fk
            || !sh_history_script_pays(script)
        {
            return Ok(());
        }
        let Some(c_h) = store
            .fence()
            .height_of(fk)
            .filter(|&h| h <= cfg.through_height)
        else {
            return Ok(());
        };
        let sp = sp_rows
            .get(fk.0.saturating_sub(lo) as usize)
            .and_then(|v| v.get(vout as usize))
            .copied()
            .flatten();
        note_megakey_output(
            mb,
            stats_maps,
            MegaOutputRow {
                si,
                key,
                fk,
                c_h,
                val,
                spender: sp,
            },
            &cfg,
            mtx,
        )
    })
}

/// Pass 2. Covers what `DONE.keys` names and no more: a later create may pay
/// a script the pass 1 head has no slot for, or one it holds as seen once.
/// Those creates are left to the tail, which starts above `last_fk`.
pub fn collect_posts_covering(
    txs: &TxTable,
    table: &ScriptHashTable,
    dir: &Path,
    workers: usize,
    any_sealed_shards: bool,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    collect_posts_covering_with_v3(txs, table, dir, workers, any_sealed_shards, None, cancel)
}

fn collect_posts_covering_with_v3(
    txs: &TxTable,
    table: &ScriptHashTable,
    dir: &Path,
    workers: usize,
    any_sealed_shards: bool,
    v3: Option<(&Store, ShBulkV3Config)>,
    cancel: Option<&AtomicBool>,
) -> Result<UnsortedCollect, StoreError> {
    if leftover_post_file(dir) {
        return Err(refuse_posts_leftover());
    }
    let n_shards = table.head_shard_count().max(1);
    let settled = txs.settled_count();
    let mut last = unsorted_done_last_fk(dir, n_shards).map_or(settled, |keys| keys.min(settled));
    let v3_clamped = v3.map(|(store, mut cfg)| {
        cfg.last_fk = cfg.last_fk.min(last);
        last = cfg.last_fk;
        (store, cfg)
    });
    // `DONE.post` names creates through `last`; they reach the device first.
    let named = txs.sync_class_a_named(last)?;
    let done = read_phase_done(dir, POST_DONE_NAME, POST_DONE_MAGIC, n_shards);
    let mut action = plan_unsorted_collect(
        done.as_ref().map(|d| d.last_fk),
        last,
        any_sealed_shards,
        true,
    );
    if v3_clamped.is_some() && matches!(action, UnsortedCollectAction::Append { .. }) {
        action = UnsortedCollectAction::Full;
    }
    check_cancel(cancel, "scripthash postings collect")?;
    match action {
        UnsortedCollectAction::Skip => {
            let d = done.expect("skip requires DONE.post");
            Ok(UnsortedCollect {
                recs: d.counts.iter().sum(),
                last_fk: d.last_fk,
                per_shard: d.counts,
            })
        }
        UnsortedCollectAction::Full => {
            let post_dir = dir.join(POST_SUBDIR);
            let _ = fs::remove_dir_all(&post_dir);
            if v3_clamped.is_some() {
                let _ = fs::remove_file(dir.join(POST_DONE_NAME));
                clear_mega_posts_and_stats(dir);
            }
            collect_posts_from_txs_with_v3(txs, table, dir, 1, &named, workers, v3_clamped, cancel)
        }
        UnsortedCollectAction::Append { first, .. } => {
            collect_posts_from_txs_with_v3(txs, table, dir, first, &named, workers, None, cancel)
        }
    }
}

#[doc(hidden)]
pub fn pack_post_shard(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    shard: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardPack, StoreError> {
    pack_post_shard_with_v3(table, unsorted_dir, shard, None, cancel)
}

fn pack_post_shard_with_v3(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    shard: usize,
    v3_store: Option<(&Store, u32)>,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardPack, StoreError> {
    check_cancel(cancel, "scripthash unsorted shard pack")?;
    let mut session = table.pack_shard_session(shard)?;
    let map = load_post_shard_map(unsorted_dir, shard)?;
    if map.map.is_empty() {
        return session.finish_pack();
    }
    let mega_stats = if v3_store.is_some() {
        load_mega_stats(unsorted_dir, shard)?
    } else {
        None
    };
    let done_post_last = read_phase_done(
        unsorted_dir,
        POST_DONE_NAME,
        POST_DONE_MAGIC,
        table.head_shard_count().max(1),
    )
    .map(|d| d.last_fk);
    let mega_stats = match (mega_stats, done_post_last) {
        (Some((hdr, map)), Some(post_last)) if hdr.last_fk == post_last => Some((hdr, map)),
        (Some((hdr, _)), post_last) => {
            rbitcoin_log::warn!(
                "store: scripthash mega stats last_fk={} does not match DONE.post={post_last:?}; packing shard {shard:02x} as ver=2",
                hdr.last_fk
            );
            None
        }
        (None, _) => None,
    };
    let mega_posts = if mega_stats.is_some() {
        table.ensure_utxo_side()?;
        load_mega_post_shard(unsorted_dir, shard)?
    } else {
        HashMap::new()
    };
    let n_shards = table.head_shard_count().max(1);
    let mphf = MphfHead::open(sorted_main_shard_path(table.store_dir(), shard, n_shards))?;
    session.reserve_pack_recs(map.n_fks);
    let mut fp_singles = 0u64;
    for (k, fks) in map.map {
        check_cancel(cancel, "scripthash unsorted shard pack")?;
        debug_assert!(fks_strictly_increasing(&fks));
        if fks.len() <= 1 {
            if fks.len() == 1 {
                fp_singles = fp_singles.saturating_add(1);
            }
            continue;
        }
        let slot = mphf.slot_for_key16(&k)?;
        if try_push_mega_v3_slot(
            &mut session,
            slot,
            &k,
            v3_store,
            mega_stats.as_ref(),
            &mega_posts,
        )? {
            continue;
        }
        for fk in fks {
            session.push_sorted_slot_fk(slot, Fk(fk))?;
        }
    }
    let mut pack = session.finish_pack()?;
    pack.fp_singles = fp_singles;
    Ok(pack)
}

fn try_push_mega_v3_slot(
    session: &mut crate::scripthash::ScriptHashBulkSession<'_>,
    slot: u32,
    key: &ShHeadKey,
    v3_store: Option<(&Store, u32)>,
    mega_stats: Option<&MegaStatsLoaded>,
    mega_posts: &HashMap<ShHeadKey, Vec<(u64, u8)>>,
) -> Result<bool, StoreError> {
    let (Some((store, utxo_track_max)), Some((header, stats_map))) = (v3_store, mega_stats) else {
        return Ok(false);
    };
    let (Some(rows), Some(key_stats)) = (mega_posts.get(key), stats_map.get(key)) else {
        return Ok(false);
    };
    let BuildV3Outcome::Ready(payload) =
        build_v3_history_payload(store, *header, utxo_track_max, rows, key_stats)?
    else {
        return Ok(false);
    };
    if let Err(e) = session.push_history_slot(
        slot,
        &payload.fks,
        payload.creates,
        &payload.stats,
        payload.ckpt.as_ref(),
    ) {
        if let Some((class, off)) = payload.side_pack {
            store.scripthash.free_unreferenced_utxo_slab(class, off);
        }
        return Err(e);
    }
    Ok(true)
}

#[doc(hidden)]
pub fn seal_shard(
    table: &ScriptHashTable,
    shard: usize,
    pack: ShShardPack,
    max_fk: &AtomicU64,
    progress: &MaterializeProgress,
) -> Result<(), StoreError> {
    max_fk.fetch_max(pack.max_fk, Ordering::Relaxed);
    let creates = pack.creates;
    let t_mphf = Instant::now();
    table.publish_packed_shard(shard, pack)?;
    progress
        .mphf_ns
        .fetch_add(t_mphf.elapsed().as_nanos() as u64, Ordering::Relaxed);
    progress.shards_published.fetch_add(1, Ordering::Relaxed);
    progress
        .creates_published
        .fetch_add(creates, Ordering::Relaxed);
    table.store_sharded_cold_progress(
        progress.keys_packed.load(Ordering::Relaxed),
        progress.creates_published.load(Ordering::Relaxed),
    )?;
    Ok(())
}

#[doc(hidden)]
pub struct ShardPool {
    pub jobs: Mutex<VecDeque<usize>>,
    pub err: Mutex<Option<StoreError>>,
}

#[doc(hidden)]
pub struct PackShardDone {
    pub shard: usize,
    pub keys: u64,
    pub creates: u64,
    pub fp_singles: u64,
    pub elapsed: Duration,
}

#[doc(hidden)]
pub fn log_unsorted_pack_shard(n_shards: usize, published: u32, d: &PackShardDone) {
    rbitcoin_log::info!(
        "store: scripthash unsorted pack shard={:02x} keys={} creates={} fp_singles={} \
         shards={published}/{n_shards} elapsed={:?}",
        d.shard,
        d.keys,
        d.creates,
        d.fp_singles,
        d.elapsed
    );
}

#[doc(hidden)]
pub fn pack_and_seal_unsorted_shard(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    shard: usize,
    cancel: Option<&AtomicBool>,
    progress: &MaterializeProgress,
    max_fk: &AtomicU64,
) -> Result<PackShardDone, StoreError> {
    pack_and_seal_unsorted_shard_with_v3(table, unsorted_dir, shard, None, cancel, progress, max_fk)
}

#[allow(clippy::too_many_arguments)]
fn pack_and_seal_unsorted_shard_with_v3(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    shard: usize,
    v3_store: Option<(&Store, u32)>,
    cancel: Option<&AtomicBool>,
    progress: &MaterializeProgress,
    max_fk: &AtomicU64,
) -> Result<PackShardDone, StoreError> {
    check_cancel(cancel, "scripthash unsorted shard pack")?;
    let t0 = Instant::now();
    let t_merge = Instant::now();
    let pack = pack_post_shard_with_v3(table, unsorted_dir, shard, v3_store, cancel)?;
    progress
        .merge_ns
        .fetch_add(t_merge.elapsed().as_nanos() as u64, Ordering::Relaxed);
    progress.pack_ns.fetch_add(pack.pack_ns, Ordering::Relaxed);
    progress
        .body_flush_ns
        .fetch_add(pack.body_flush_ns, Ordering::Relaxed);
    progress.keys_packed.fetch_add(pack.keys, Ordering::Relaxed);
    let done = PackShardDone {
        shard,
        keys: pack.keys,
        creates: pack.creates,
        fp_singles: pack.fp_singles,
        elapsed: t0.elapsed(),
    };
    seal_shard(table, shard, pack, max_fk, progress)?;
    unlink_post_shard(unsorted_dir, shard);
    unlink_mega_shard(unsorted_dir, shard);
    Ok(done)
}

#[cfg(debug_assertions)]
pub fn pack_one_extract_shard(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    shard: usize,
) -> Result<(), StoreError> {
    let n = table.head_shard_count().max(1);
    let progress = MaterializeProgress::new();
    let max_fk = AtomicU64::new(0);
    let done = pack_and_seal_unsorted_shard(table, unsorted_dir, shard, None, &progress, &max_fk)?;
    log_unsorted_pack_shard(n, progress.shards_published.load(Ordering::Relaxed), &done);
    Ok(())
}

pub fn materialize_sh_from_unsorted(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    pack_workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardMaterialize, StoreError> {
    materialize_sh_from_unsorted_with_v3(table, unsorted_dir, None, pack_workers, cancel)
}

fn materialize_sh_from_unsorted_with_v3(
    table: &ScriptHashTable,
    unsorted_dir: &Path,
    v3_store: Option<(&Store, u32)>,
    pack_workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardMaterialize, StoreError> {
    let n_shards = table.head_shard_count().max(1);
    seal_mphf_from_keys(table, unsorted_dir, n_shards, cancel)?;
    let jobs: Vec<usize> = table
        .unsealed_main_shards()
        .into_iter()
        .filter(|s| *s < n_shards)
        .collect();
    if jobs.is_empty() {
        return Ok(ShShardMaterialize {
            creates: table.entry_count(),
            keys: 0,
            max_fk: 0,
            merge_ns: 0,
            pack_ns: 0,
            mphf_ns: 0,
            body_flush_ns: 0,
            head_fill_ns: 0,
        });
    }
    let workers = pack_workers.max(1).min(jobs.len());
    let t0 = Instant::now();
    let progress = MaterializeProgress::new();
    let already = (n_shards - jobs.len()) as u32;
    progress.shards_published.store(already, Ordering::Relaxed);
    progress
        .creates_published
        .store(table.entry_count(), Ordering::Relaxed);
    let max_fk = AtomicU64::new(0);
    let live =
        rbitcoin_log::progress::begin_at("scripthash pack", n_shards as u64, u64::from(already));
    rbitcoin_log::info!(
        "store: scripthash unsorted pack start unsealed={} n_shards={n_shards} workers={workers}",
        jobs.len()
    );

    let out = std::thread::scope(|scope| {
        let progress = &progress;
        let max_fk = &max_fk;
        let live = &live;
        if workers <= 1 {
            for shard in jobs {
                let d = pack_and_seal_unsorted_shard_with_v3(
                    table,
                    unsorted_dir,
                    shard,
                    v3_store,
                    cancel,
                    progress,
                    max_fk,
                )?;
                let published = progress.shards_published.load(Ordering::Relaxed);
                live.set_done(u64::from(published));
                log_unsorted_pack_shard(n_shards, published, &d);
            }
        } else {
            let shared = Arc::new(ShardPool {
                jobs: Mutex::new(VecDeque::from(jobs)),
                err: Mutex::new(None),
            });
            let mut joins = Vec::with_capacity(workers);
            for _ in 0..workers {
                let shared = Arc::clone(&shared);
                joins.push(scope.spawn(move || loop {
                    if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                        let mut g = shared.err.lock().unwrap();
                        if g.is_none() {
                            *g = Some(StoreError::Cancelled("scripthash unsorted shard pack"));
                        }
                        break;
                    }
                    if shared.err.lock().unwrap().is_some() {
                        break;
                    }
                    let shard = shared.jobs.lock().unwrap().pop_front();
                    let Some(shard) = shard else {
                        break;
                    };
                    match pack_and_seal_unsorted_shard_with_v3(
                        table,
                        unsorted_dir,
                        shard,
                        v3_store,
                        cancel,
                        progress,
                        max_fk,
                    ) {
                        Ok(d) => {
                            let published = progress.shards_published.load(Ordering::Relaxed);
                            live.set_done(u64::from(published));
                            log_unsorted_pack_shard(n_shards, published, &d);
                        }
                        Err(e) => {
                            *shared.err.lock().unwrap() = Some(e);
                            break;
                        }
                    }
                }));
            }
            for j in joins {
                if j.join().is_err() {
                    return Err(StoreError::Corrupt(
                        "scripthash unsorted pack worker panicked",
                    ));
                }
            }
            let err = shared.err.lock().unwrap().take();
            if let Some(e) = err {
                return Err(e);
            }
        }
        Ok(ShShardMaterialize {
            creates: progress.creates_published.load(Ordering::Relaxed),
            keys: progress.keys_packed.load(Ordering::Relaxed),
            max_fk: max_fk.load(Ordering::Relaxed),
            merge_ns: 0,
            pack_ns: 0,
            mphf_ns: 0,
            body_flush_ns: 0,
            head_fill_ns: 0,
        }
        .with_stages(progress.stages()))
    })?;
    rbitcoin_log::info!(
        "store: scripthash unsorted pack done creates≈{} keys≈{} elapsed={:?}",
        out.creates,
        out.keys,
        t0.elapsed()
    );
    Ok(out)
}

pub fn materialize_sh_unsorted_from_class_a(
    store: &Store,
    collect_workers: usize,
    pack_workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardMaterialize, StoreError> {
    materialize_sh_unsorted_from_class_a_with_v3(store, None, collect_workers, pack_workers, cancel)
}

/// Like [`materialize_sh_unsorted_from_class_a`], building `ver=3` history
/// extents and optional UTXO checkpoints directly during Pass 2 + Pack when
/// `v3_cfg` is `Some`.
pub fn materialize_sh_unsorted_from_class_a_with_v3(
    store: &Store,
    v3_cfg: Option<ShBulkV3Config>,
    collect_workers: usize,
    pack_workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardMaterialize, StoreError> {
    let table = &store.scripthash;
    let n_shards = table.head_shard_count().max(1);
    let dir = unsorted_shard_dir(store.path());
    let collect_workers = if collect_workers == 0 {
        unsorted_collect_workers()
    } else {
        collect_workers
    };
    let pack_workers = if pack_workers == 0 {
        unsorted_pack_workers()
    } else {
        pack_workers
    };

    let unsealed = table.unsealed_main_shards();
    let skip_rebuild = unsealed.is_empty() && (!table.head_is_empty() || table.entry_count() > 0);
    if skip_rebuild {
        clear_unsorted_shard_dir(&dir);
        ColdProgress::clear(store.path());
        return Ok(ShShardMaterialize {
            creates: table.entry_count(),
            keys: 0,
            max_fk: 0,
            merge_ns: 0,
            pack_ns: 0,
            mphf_ns: 0,
            body_flush_ns: 0,
            head_fill_ns: 0,
        });
    }

    // Pass-1 sets `live_count` and leaves MPHF on disk without loading it, so
    // `head_is_empty` is true. Reinit would drop write-behind body rows.
    if table.head_is_empty() && table.entry_count() == 0 {
        table.reinit_empty_for_cold_materialize()?;
    }

    let any_sealed = unsealed.len() < n_shards;
    collect_unsorted_covering_txs_capped(
        &store.txs,
        table,
        &dir,
        n_shards,
        collect_workers,
        any_sealed,
        v3_cfg.map(|c| c.last_fk),
        cancel,
    )?;
    let mat = materialize_sh_from_unsorted_from_store(
        store,
        &dir,
        v3_cfg,
        collect_workers,
        pack_workers,
        cancel,
    )?;
    if table.unsealed_main_shards().is_empty() {
        clear_mega_dirs(&dir);
        clear_unsorted_shard_dir(&dir);
        ColdProgress::clear(store.path());
    }
    Ok(mat)
}

fn materialize_sh_from_unsorted_from_store(
    store: &Store,
    unsorted_dir: &Path,
    v3_cfg: Option<ShBulkV3Config>,
    collect_workers: usize,
    pack_workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardMaterialize, StoreError> {
    let table = &store.scripthash;
    let n_shards = table.head_shard_count().max(1);
    seal_mphf_from_keys(table, unsorted_dir, n_shards, cancel)?;
    let any_sealed = table.unsealed_main_shards().len() < n_shards;
    let settled = store.txs.settled_count();
    let keys_last =
        unsorted_done_last_fk(unsorted_dir, n_shards).map_or(settled, |k| k.min(settled));
    let effective_v3 = v3_cfg.filter(|cfg| {
        if any_sealed && keys_last > cfg.last_fk {
            rbitcoin_log::warn!(
                "store: scripthash resume has DONE.keys={keys_last} past v3 last_fk={}; \
                 packing remaining shards as ver=2",
                cfg.last_fk
            );
            return false;
        }
        true
    });
    let v3_pair = effective_v3.map(|cfg| (store, cfg));
    let posts = collect_posts_covering_with_v3(
        &store.txs,
        table,
        unsorted_dir,
        collect_workers,
        any_sealed,
        v3_pair,
        cancel,
    )?;
    let v3_pack = effective_v3.map(|cfg| (store, cfg.utxo_track_max));
    let mut mat =
        materialize_sh_from_unsorted_with_v3(table, unsorted_dir, v3_pack, pack_workers, cancel)?;
    mat.max_fk = posts.last_fk;
    Ok(mat)
}

/// Seal extract MPHF, scan Class A into postings, pack unsealed shards.
/// `max_fk` is the last create the index covers.
pub fn materialize_sh_from_unsorted_from_txs(
    table: &ScriptHashTable,
    txs: &TxTable,
    unsorted_dir: &Path,
    collect_workers: usize,
    pack_workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShShardMaterialize, StoreError> {
    let n_shards = table.head_shard_count().max(1);
    seal_mphf_from_keys(table, unsorted_dir, n_shards, cancel)?;
    let any_sealed = table.unsealed_main_shards().len() < n_shards;
    let posts = collect_posts_covering(
        txs,
        table,
        unsorted_dir,
        collect_workers,
        any_sealed,
        cancel,
    )?;
    let mut mat = materialize_sh_from_unsorted(table, unsorted_dir, pack_workers, cancel)?;
    mat.max_fk = posts.last_fk;
    Ok(mat)
}
