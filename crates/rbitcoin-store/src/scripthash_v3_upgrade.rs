//! Integrated bulk `ver=3` history build helpers and postings-only schema
//! `<= 31 -> 32` megakey upgrade.
//!
//! Both paths scan Class A outputs and active confirmed spenders sequentially
//! (`for_each_outputs_in_fk_span` + `read_active_spenders_in_fk_span`) into
//! fixed-RAM per-shard spill buffers ([`MegaPostBufs`], `SHMGA01\0`) and
//! merged scalar stats (`SHMST01\0`). The partial upgrade keeps
//! `scripthash.head/NN` (BDZ MPHF) and every `< 257`-create key untouched,
//! installs upgraded extents in chunked `install_history_batch` calls, and
//! leaves `scripthash.v3_upgrade` in place on cancel or crash so the next
//! start discovers only remaining `ver=2` megakeys.

use crate::durability::Durable as _;
use crate::error::StoreError;
use crate::scripthash::{
    clear_sh_v3_upgrade, script_hash, sh_script_skipped, utxo_track_keeps_pack, HistoryInstallItem,
    UpgradeCandidate, UtxoInstallCkpt,
};
use crate::scripthash_head::prefix_shard_of;
use crate::scripthash_layout::{head_key_from_full, ShHeadKey};
use crate::scripthash_materialize::{
    check_cancel, note_scanned_fks, parse_spill_seq, worker_fk_spans, CLASS_A_CHUNK_FKS, KEY16_LEN,
    MATERIALIZE_STATUS_INTERVAL, SH_POST_BUF_BYTES,
};
use crate::scripthash_pages::ShHistoryStats;
use crate::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
use crate::store::Store;
use crate::txid_body::chunk_ranges;
use rbitcoin_primitives::{le_u32, le_u64, read_uleb128, write_uleb128, Fk};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub const MEGA_SUBDIR: &str = "mega";
pub const MEGA_POST_SUBDIR: &str = "mega_post";
pub const MEGA_KEYS_MAGIC: &[u8; 8] = b"SHMGK01\0";
pub const MEGA_POST_MAGIC: &[u8; 8] = b"SHMGA01\0";
pub const MEGA_STATS_MAGIC: &[u8; 8] = b"SHMST01\0";
pub const SH_V3_UPGRADE_WORK_DIR: &str = "scripthash.v3_upgrade.work";
pub const SH_V3_UPGRADE_BATCH_MAX: usize = 256;

/// Low bit flags stored beside `fk << 2` in `MegaPostBufs` / `SHMGA01\0`.
pub const MEGA_CREATE_BIT: u64 = 1;
pub const MEGA_PIN_LIVE_BIT: u64 = 2;

const MEGA_KEYS_HDR: usize = 12;
const MEGA_POST_HDR: usize = 12;
const MEGA_STATS_HDR: usize = 28;
const MEGA_STATS_ROW: usize = KEY16_LEN + 24;
const MEGA_SHARD_BUF_MAX: u64 = 16 << 20;
const MAX_LEGACY_SCRIPT_LEN: usize = 10_000;

/// Configuration for building `ver=3` history lists and optional UTXO
/// checkpoints from Class A + active confirmed spenders.
#[derive(Clone, Copy, Debug)]
pub struct ShBulkV3Config {
    pub through_height: u32,
    pub last_fk: u64,
    pub genesis_fk: Option<Fk>,
    pub utxo_track_max: u32,
    pub reorg_lag: u32,
}

/// Summary returned by [`upgrade_sh_megakeys_to_v3`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShV3UpgradeReport {
    pub candidates: u64,
    pub upgraded: u64,
    pub disordered_skipped: u64,
}

/// Exact header fields saved in `mega/NN.stats` so resume after crash uses
/// the same `(through_height, last_fk, reorg_lag)` that Pass 2 scanned.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MegaStatsHeader {
    pub through_height: u32,
    pub last_fk: u64,
    pub reorg_lag: u32,
}

/// Scalar funding/spending totals accumulated per megakey during Pass 2.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MegaKeyStats {
    pub funded_txo_count: u32,
    pub funded_txo_sum: i64,
    pub spent_txo_count: u32,
    pub spent_txo_sum: i64,
}

impl MegaKeyStats {
    pub fn merge_from(&mut self, other: &Self) {
        self.funded_txo_count = self.funded_txo_count.saturating_add(other.funded_txo_count);
        self.funded_txo_sum = self.funded_txo_sum.saturating_add(other.funded_txo_sum);
        self.spent_txo_count = self.spent_txo_count.saturating_add(other.spent_txo_count);
        self.spent_txo_sum = self.spent_txo_sum.saturating_add(other.spent_txo_sum);
    }
}

/// Matches `rbitcoin_query::scripthash::history_script_pays_script` without
/// pulling `rbitcoin-consensus` into `rbitcoin-store`.
#[inline]
pub fn sh_history_script_pays(script: &[u8]) -> bool {
    !sh_script_skipped(script) && script.len() <= MAX_LEGACY_SCRIPT_LEN
}

/// One packed `ver=3` key payload ready for `push_history_slot` or
/// `install_history_batch`.
pub struct BuiltV3Payload {
    pub fks: Vec<Fk>,
    pub creates: u32,
    pub stats: ShHistoryStats,
    pub ckpt: Option<UtxoInstallCkpt>,
    pub(crate) side_pack: Option<(u8, u64)>,
}

/// Outcome of [`build_v3_history_payload`].
pub enum BuildV3Outcome {
    Ready(BuiltV3Payload),
    /// Confirmed heights were not monotonically non-decreasing.
    Disordered,
    /// Fewer than `SH_MEGAKEY_MIN_FKS` rows remain after filtering.
    Short,
    /// A row lacked a fence height.
    MissingHeight,
}

/// Fixed-RAM per-shard buffer of `(key16, (fk << 2) | flags)` records for
/// megakeys during Pass 2.
pub struct MegaPostBufs {
    shards: Vec<Vec<(ShHeadKey, u64)>>,
}

impl MegaPostBufs {
    pub fn new(n_shards: usize, ram: u64) -> Self {
        let bytes = (ram / (n_shards as u64 + 1)).min(MEGA_SHARD_BUF_MAX);
        let cap = bytes as usize / std::mem::size_of::<(ShHeadKey, u64)>();
        Self {
            shards: (0..n_shards)
                .map(|_| Vec::with_capacity(cap.max(1)))
                .collect(),
        }
    }

    pub fn push(
        &mut self,
        shard: usize,
        key: ShHeadKey,
        word: u64,
        spill: impl FnOnce(Vec<u8>) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let buf = &mut self.shards[shard];
        buf.push((key, word));
        if buf.len() < buf.capacity() {
            return Ok(());
        }
        let bytes = encode_mega_post_spill(buf);
        buf.clear();
        spill(bytes)
    }

    pub fn finish(
        self,
        mut spill: impl FnMut(usize, Vec<u8>) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        for (si, mut buf) in self.shards.into_iter().enumerate() {
            if !buf.is_empty() {
                spill(si, encode_mega_post_spill(&mut buf))?;
            }
        }
        Ok(())
    }
}

fn mega_keys_path(dir: &Path, shard: usize) -> PathBuf {
    dir.join(MEGA_SUBDIR).join(format!("{shard:02x}.keys"))
}

pub fn mega_stats_path(dir: &Path, shard: usize) -> PathBuf {
    dir.join(MEGA_SUBDIR).join(format!("{shard:02x}.stats"))
}

fn mega_post_shard_dir(dir: &Path, shard: usize) -> PathBuf {
    dir.join(MEGA_POST_SUBDIR).join(format!("{shard:02x}"))
}

fn mega_post_spill_path(dir: &Path, shard: usize, seq: u32) -> PathBuf {
    mega_post_shard_dir(dir, shard).join(format!("{seq:06}"))
}

pub fn write_mega_keys(dir: &Path, shard: usize, keys: &[ShHeadKey]) -> Result<(), StoreError> {
    let path = mega_keys_path(dir, shard);
    if keys.is_empty() {
        let _ = fs::remove_file(&path);
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| StoreError::io(parent, e))?;
    }
    let mut sorted = keys.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut buf = Vec::with_capacity(MEGA_KEYS_HDR + sorted.len() * KEY16_LEN);
    buf.extend_from_slice(MEGA_KEYS_MAGIC);
    buf.extend_from_slice(&(sorted.len() as u32).to_le_bytes());
    for k in &sorted {
        buf.extend_from_slice(k);
    }
    crate::file::write_synced_tmp_rename(&path, &buf)
}

pub fn load_mega_keys(dir: &Path, shard: usize) -> Result<HashSet<ShHeadKey>, StoreError> {
    let path = mega_keys_path(dir, shard);
    if !path.is_file() {
        return Ok(HashSet::new());
    }
    let bytes = fs::read(&path).map_err(|e| StoreError::io(&path, e))?;
    let Some(hdr) = bytes.first_chunk::<MEGA_KEYS_HDR>() else {
        return Err(StoreError::Corrupt("scripthash mega keys truncated"));
    };
    if hdr[..8] != MEGA_KEYS_MAGIC[..] {
        return Err(StoreError::Corrupt("scripthash mega keys magic"));
    }
    let n = le_u32!(hdr, 8) as usize;
    if bytes.len() != MEGA_KEYS_HDR + n * KEY16_LEN {
        return Err(StoreError::Corrupt("scripthash mega keys length"));
    }
    let mut out = HashSet::with_capacity(n);
    for chunk in bytes[MEGA_KEYS_HDR..].as_chunks::<KEY16_LEN>().0 {
        out.insert(*chunk);
    }
    Ok(out)
}

pub fn write_mega_stats(
    dir: &Path,
    shard: usize,
    header: MegaStatsHeader,
    stats: &HashMap<ShHeadKey, MegaKeyStats>,
) -> Result<(), StoreError> {
    let path = mega_stats_path(dir, shard);
    if stats.is_empty() {
        let _ = fs::remove_file(&path);
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| StoreError::io(parent, e))?;
    }
    let mut buf = Vec::with_capacity(MEGA_STATS_HDR + stats.len() * MEGA_STATS_ROW);
    buf.extend_from_slice(MEGA_STATS_MAGIC);
    buf.extend_from_slice(&header.through_height.to_le_bytes());
    buf.extend_from_slice(&header.last_fk.to_le_bytes());
    buf.extend_from_slice(&header.reorg_lag.to_le_bytes());
    buf.extend_from_slice(&(stats.len() as u32).to_le_bytes());
    for (k, s) in stats {
        buf.extend_from_slice(k);
        buf.extend_from_slice(&s.funded_txo_count.to_le_bytes());
        buf.extend_from_slice(&s.funded_txo_sum.to_le_bytes());
        buf.extend_from_slice(&s.spent_txo_count.to_le_bytes());
        buf.extend_from_slice(&s.spent_txo_sum.to_le_bytes());
    }
    crate::file::write_synced_tmp_rename(&path, &buf)
}

pub type MegaStatsLoaded = (MegaStatsHeader, HashMap<ShHeadKey, MegaKeyStats>);

pub fn load_mega_stats(dir: &Path, shard: usize) -> Result<Option<MegaStatsLoaded>, StoreError> {
    let path = mega_stats_path(dir, shard);
    if !path.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(&path).map_err(|e| StoreError::io(&path, e))?;
    let Some(hdr) = bytes.first_chunk::<MEGA_STATS_HDR>() else {
        return Err(StoreError::Corrupt("scripthash mega stats truncated"));
    };
    if hdr[..8] != MEGA_STATS_MAGIC[..] {
        return Err(StoreError::Corrupt("scripthash mega stats magic"));
    }
    let header = MegaStatsHeader {
        through_height: le_u32!(hdr, 8),
        last_fk: le_u64!(hdr, 12),
        reorg_lag: le_u32!(hdr, 20),
    };
    let n = le_u32!(hdr, 24) as usize;
    if bytes.len() != MEGA_STATS_HDR + n * MEGA_STATS_ROW {
        return Err(StoreError::Corrupt("scripthash mega stats length"));
    }
    let mut map = HashMap::with_capacity(n);
    for row in bytes[MEGA_STATS_HDR..].as_chunks::<MEGA_STATS_ROW>().0 {
        let mut k = [0u8; KEY16_LEN];
        k.copy_from_slice(&row[..KEY16_LEN]);
        let stats = MegaKeyStats {
            funded_txo_count: le_u32!(row, 16),
            funded_txo_sum: le_u64!(row, 20) as i64,
            spent_txo_count: le_u32!(row, 28),
            spent_txo_sum: le_u64!(row, 32) as i64,
        };
        map.insert(k, stats);
    }
    Ok(Some((header, map)))
}

fn encode_mega_post_spill(recs: &mut Vec<(ShHeadKey, u64)>) -> Vec<u8> {
    recs.sort_unstable();
    let mut out = Vec::with_capacity(MEGA_POST_HDR + recs.len() * 12);
    out.extend_from_slice(MEGA_POST_MAGIC);
    out.extend_from_slice(&[0u8; MEGA_POST_HDR - 8]);
    let mut n_keys = 0u32;
    let mut merged: Vec<(u64, u8)> = Vec::new();
    for list in recs.chunk_by(|a, b| a.0 == b.0) {
        merged.clear();
        for &(_, word) in list {
            let fk = word >> 2;
            let flags = (word & 3) as u8;
            if let Some(last) = merged.last_mut().filter(|(lf, _)| *lf == fk) {
                last.1 |= flags;
            } else {
                merged.push((fk, flags));
            }
        }
        n_keys = n_keys.saturating_add(1);
        out.extend_from_slice(&list[0].0);
        write_uleb128(&mut out, merged.len() as u64);
        let mut prev = 0u64;
        for &(fk, flags) in &merged {
            write_uleb128(&mut out, (fk - prev) << 2 | u64::from(flags));
            prev = fk;
        }
    }
    out[8..MEGA_POST_HDR].copy_from_slice(&n_keys.to_le_bytes());
    out
}

fn fold_mega_post_bytes(
    dst: &mut HashMap<ShHeadKey, Vec<(u64, u8)>>,
    bytes: &[u8],
) -> Result<(), StoreError> {
    let Some(hdr) = bytes.first_chunk::<MEGA_POST_HDR>() else {
        return Err(StoreError::Corrupt("scripthash mega post truncated"));
    };
    if hdr[..8] != MEGA_POST_MAGIC[..] {
        return Err(StoreError::Corrupt("scripthash mega post magic"));
    }
    let n_keys = le_u32!(hdr, 8) as usize;
    let mut i = MEGA_POST_HDR;
    for _ in 0..n_keys {
        if bytes.len().saturating_sub(i) < KEY16_LEN {
            return Err(StoreError::Corrupt("scripthash mega post key truncated"));
        }
        let mut key = [0u8; KEY16_LEN];
        key.copy_from_slice(&bytes[i..i + KEY16_LEN]);
        i += KEY16_LEN;
        let (n, used) = read_uleb128(&bytes[i..])
            .map_err(|_| StoreError::Corrupt("scripthash mega post count"))?;
        i = i.saturating_add(used);
        let mut src = Vec::with_capacity(n.min(bytes.len().saturating_sub(i) as u64) as usize);
        let mut prev = 0u64;
        for _ in 0..n {
            let (word, used) = read_uleb128(&bytes[i..])
                .map_err(|_| StoreError::Corrupt("scripthash mega post row"))?;
            i = i.saturating_add(used);
            let delta = word >> 2;
            let flags = (word & 3) as u8;
            let fk = prev
                .checked_add(delta)
                .filter(|&fk| fk > prev)
                .ok_or(StoreError::Corrupt("scripthash mega post order"))?;
            src.push((fk, flags));
            prev = fk;
        }
        match dst.entry(key) {
            Entry::Vacant(v) => {
                v.insert(src);
            }
            Entry::Occupied(mut o) => {
                merge_flagged_fks(o.get_mut(), src);
            }
        }
    }
    if i != bytes.len() {
        return Err(StoreError::Corrupt("scripthash mega post trailing bytes"));
    }
    Ok(())
}

fn merge_flagged_fks(dst: &mut Vec<(u64, u8)>, src: Vec<(u64, u8)>) {
    if src.is_empty() {
        return;
    }
    let mut out = Vec::with_capacity(dst.len().saturating_add(src.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < dst.len() && j < src.len() {
        let (af, afl) = dst[i];
        let (bf, bfl) = src[j];
        if af < bf {
            out.push((af, afl));
            i += 1;
        } else if bf < af {
            out.push((bf, bfl));
            j += 1;
        } else {
            out.push((af, afl | bfl));
            i += 1;
            j += 1;
        }
    }
    out.extend_from_slice(&dst[i..]);
    out.extend_from_slice(&src[j..]);
    *dst = out;
}

pub fn load_mega_post_shard(
    dir: &Path,
    shard: usize,
) -> Result<HashMap<ShHeadKey, Vec<(u64, u8)>>, StoreError> {
    let p = mega_post_shard_dir(dir, shard);
    if !p.is_dir() {
        return Ok(HashMap::new());
    }
    let mut paths = Vec::new();
    for ent in fs::read_dir(&p).map_err(|e| StoreError::io(&p, e))? {
        let ent = ent.map_err(|e| StoreError::io(&p, e))?;
        let name = ent.file_name();
        let s = name.to_string_lossy();
        if s.ends_with(".tmp") {
            continue;
        }
        let Some(seq) = parse_spill_seq(&s) else {
            return Err(StoreError::Corrupt("scripthash mega post unexpected file"));
        };
        paths.push((seq, ent.path()));
    }
    paths.sort_unstable_by_key(|a| a.0);
    let mut map = HashMap::new();
    for (_, path) in paths {
        let bytes = fs::read(&path).map_err(|e| StoreError::io(&path, e))?;
        fold_mega_post_bytes(&mut map, &bytes)?;
    }
    Ok(map)
}

pub fn unlink_mega_shard(dir: &Path, shard: usize) {
    let post_dir = mega_post_shard_dir(dir, shard);
    if post_dir.is_dir() {
        let _ = fs::remove_dir_all(&post_dir);
    }
    let _ = fs::remove_file(mega_stats_path(dir, shard));
    let _ = fs::remove_file(mega_keys_path(dir, shard));
}

pub fn clear_mega_dirs(dir: &Path) {
    let _ = fs::remove_dir_all(dir.join(MEGA_POST_SUBDIR));
    let _ = fs::remove_dir_all(dir.join(MEGA_SUBDIR));
}

/// Remove Pass-2 megakey outputs (`mega_post/` and `mega/*.stats`) while
/// preserving Pass-1 `mega/*.keys` needed to re-collect postings.
pub fn clear_mega_posts_and_stats(dir: &Path) {
    let _ = fs::remove_dir_all(dir.join(MEGA_POST_SUBDIR));
    let Ok(rd) = fs::read_dir(dir.join(MEGA_SUBDIR)) else {
        return;
    };
    for ent in rd.flatten() {
        let path = ent.path();
        if path.extension().and_then(|s| s.to_str()) == Some("stats") {
            let _ = fs::remove_file(path);
        }
    }
}

pub(crate) struct MegaOutputRow {
    pub si: usize,
    pub key: ShHeadKey,
    pub fk: Fk,
    pub c_h: u32,
    pub val: u64,
    pub spender: Option<(Fk, u32)>,
}

/// Process one output row for megakey collection. Shared by bulk Pass 2 and
/// the postings-only partial upgrade scan.
pub(crate) fn note_megakey_output(
    bufs: &mut MegaPostBufs,
    stats_maps: &mut [HashMap<ShHeadKey, MegaKeyStats>],
    row: MegaOutputRow,
    cfg: &ShBulkV3Config,
    tx: &SyncSender<(usize, Vec<u8>)>,
) -> Result<(), StoreError> {
    let val_i64 =
        i64::try_from(row.val).map_err(|_| StoreError::Corrupt("output value exceeds i64"))?;
    let pin_h = cfg.through_height.saturating_sub(cfg.reorg_lag);
    let entry = stats_maps[row.si].entry(row.key).or_default();
    entry.funded_txo_count = entry.funded_txo_count.saturating_add(1);
    entry.funded_txo_sum = entry.funded_txo_sum.saturating_add(val_i64);
    let live_at_pin = match row.spender {
        Some((s_fk, s_h)) => {
            entry.spent_txo_count = entry.spent_txo_count.saturating_add(1);
            entry.spent_txo_sum = entry.spent_txo_sum.saturating_add(val_i64);
            let s_word = pack_mega_word(s_fk, 0)?;
            bufs.push(row.si, row.key, s_word, |bytes| {
                send_mega_spill(tx, row.si, bytes)
            })?;
            row.c_h <= pin_h && s_h > pin_h
        }
        None => row.c_h <= pin_h,
    };
    let flags = MEGA_CREATE_BIT | if live_at_pin { MEGA_PIN_LIVE_BIT } else { 0 };
    let c_word = pack_mega_word(row.fk, flags)?;
    bufs.push(row.si, row.key, c_word, |bytes| {
        send_mega_spill(tx, row.si, bytes)
    })
}

fn pack_mega_word(fk: Fk, flags: u64) -> Result<u64, StoreError> {
    if fk.0 >= (1u64 << 62) {
        return Err(StoreError::Corrupt("scripthash mega fk exceeds 62 bits"));
    }
    Ok((fk.0 << 2) | (flags & 3))
}

pub(crate) fn send_mega_spill(
    tx: &SyncSender<(usize, Vec<u8>)>,
    shard: usize,
    bytes: Vec<u8>,
) -> Result<(), StoreError> {
    if bytes.is_empty() {
        return Ok(());
    }
    tx.send((shard, bytes))
        .map_err(|_| StoreError::Corrupt("scripthash mega spill writer stopped"))
}

pub(crate) fn mega_spill_writer(
    rx: Receiver<(usize, Vec<u8>)>,
    dir: &Path,
    seqs: &[AtomicU32],
    err: &Mutex<Option<StoreError>>,
) {
    while let Ok((si, bytes)) = rx.recv() {
        if err.lock().unwrap().is_some() {
            continue;
        }
        let seq = seqs[si].fetch_add(1, Ordering::Relaxed);
        let dst = mega_post_spill_path(dir, si, seq);
        if let Some(parent) = dst.parent() {
            if let Err(e) = fs::create_dir_all(parent).map_err(|e| StoreError::io(parent, e)) {
                set_first_err(err, e);
                continue;
            }
        }
        if let Err(e) = crate::file::write_tmp_rename(&dst, &bytes) {
            set_first_err(err, e);
        }
    }
}

pub(crate) fn merge_and_write_mega_stats(
    dir: &Path,
    n_shards: usize,
    cfg: &ShBulkV3Config,
    worker_stats: Vec<Vec<HashMap<ShHeadKey, MegaKeyStats>>>,
) -> Result<(), StoreError> {
    let header = MegaStatsHeader {
        through_height: cfg.through_height,
        last_fk: cfg.last_fk,
        reorg_lag: cfg.reorg_lag,
    };
    let mut merged: Vec<HashMap<ShHeadKey, MegaKeyStats>> =
        (0..n_shards).map(|_| HashMap::new()).collect();
    for per_shard in worker_stats {
        for (si, shard_map) in per_shard.into_iter().enumerate() {
            for (k, s) in shard_map {
                merged[si].entry(k).or_default().merge_from(&s);
            }
        }
    }
    for (si, shard_map) in merged.iter().enumerate() {
        write_mega_stats(dir, si, header, shard_map)?;
    }
    Ok(())
}

pub(crate) fn sync_mega_post_dirs(dir: &Path, n_shards: usize) -> Result<(), StoreError> {
    let root = dir.join(MEGA_POST_SUBDIR);
    if !root.is_dir() {
        return Ok(());
    }
    for si in 0..n_shards {
        let p = mega_post_shard_dir(dir, si);
        if !p.is_dir() {
            continue;
        }
        for ent in fs::read_dir(&p).map_err(|e| StoreError::io(&p, e))? {
            let ent = ent.map_err(|e| StoreError::io(&p, e))?;
            let path = ent.path();
            if path.is_file() && !path.to_string_lossy().ends_with(".tmp") {
                let f = fs::File::open(&path).map_err(|e| StoreError::io(&path, e))?;
                f.durable_sync_data()
                    .map_err(|e| StoreError::io(&path, e))?;
            }
        }
        crate::file::fsync_parent_dir(&p).map_err(|e| StoreError::io(&p, e))?;
    }
    crate::file::fsync_parent_dir(&root).map_err(|e| StoreError::io(&root, e))?;
    Ok(())
}

/// Build a `ver=3` history payload and optional UTXO checkpoint pack from
/// merged megakey postings and scalar stats.
pub fn build_v3_history_payload(
    store: &Store,
    header: MegaStatsHeader,
    utxo_track_max: u32,
    rows: &[(u64, u8)],
    key_stats: &MegaKeyStats,
) -> Result<BuildV3Outcome, StoreError> {
    if rows.len() < SH_MEGAKEY_MIN_FKS as usize {
        return Ok(BuildV3Outcome::Short);
    }
    let pin_h = header.through_height.saturating_sub(header.reorg_lag);
    let mut fks = Vec::with_capacity(rows.len());
    let mut creates = 0u32;
    let mut prev_h: Option<u32> = None;
    let mut ckpt_rows = 0u32;
    let mut ckpt_fk = 0u64;
    let mut pin_live = Vec::new();
    for &(raw_fk, flags) in rows {
        let fk = Fk(raw_fk);
        let Some(h) = store.fence().height_of(fk) else {
            return Ok(BuildV3Outcome::MissingHeight);
        };
        if prev_h.is_some_and(|p| p > h) {
            return Ok(BuildV3Outcome::Disordered);
        }
        prev_h = Some(h);
        fks.push(fk);
        if flags & (MEGA_CREATE_BIT as u8) != 0 {
            creates = creates.saturating_add(1);
        }
        if h <= pin_h {
            ckpt_rows = ckpt_rows.saturating_add(1);
            ckpt_fk = raw_fk;
        }
        if flags & (MEGA_PIN_LIVE_BIT as u8) != 0 {
            pin_live.push(raw_fk);
        }
    }
    let tx_count = u32::try_from(fks.len())
        .map_err(|_| StoreError::Corrupt("scripthash mega tx count overflow"))?;
    let stats = ShHistoryStats {
        tx_count,
        funded_txo_count: key_stats.funded_txo_count,
        funded_txo_sum: key_stats.funded_txo_sum,
        spent_txo_count: key_stats.spent_txo_count,
        spent_txo_sum: key_stats.spent_txo_sum,
    };
    let BuiltCheckpoint { ckpt, side_pack } =
        build_optional_checkpoint(store, pin_h, ckpt_fk, ckpt_rows, &pin_live, utxo_track_max)?;
    Ok(BuildV3Outcome::Ready(BuiltV3Payload {
        fks,
        creates,
        stats,
        ckpt,
        side_pack,
    }))
}

struct BuiltCheckpoint {
    ckpt: Option<UtxoInstallCkpt>,
    side_pack: Option<(u8, u64)>,
}

fn build_optional_checkpoint(
    store: &Store,
    pin_h: u32,
    ckpt_fk: u64,
    ckpt_rows: u32,
    pin_live: &[u64],
    utxo_track_max: u32,
) -> Result<BuiltCheckpoint, StoreError> {
    if ckpt_rows == 0 || ckpt_fk == 0 {
        return Ok(BuiltCheckpoint {
            ckpt: None,
            side_pack: None,
        });
    }
    let pin_len = u32::try_from(pin_live.len()).unwrap_or(u32::MAX);
    if !utxo_track_keeps_pack(false, pin_len, ckpt_rows, utxo_track_max) {
        return Ok(BuiltCheckpoint {
            ckpt: None,
            side_pack: None,
        });
    }
    let (pack8, ckpt_len, side_pack) = match pin_live {
        [] => (0, 0, None),
        [only] => (*only, 1, None),
        many => {
            let side = store.scripthash.write_utxo_side_pack(many)?;
            (side.pack8, side.ckpt_len, Some((side.class, side.off)))
        }
    };
    Ok(BuiltCheckpoint {
        ckpt: Some(UtxoInstallCkpt {
            pack8,
            ckpt_fk,
            ckpt_height: pin_h,
            ckpt_rows,
            ckpt_len,
        }),
        side_pack,
    })
}

/// Postings-only partial upgrade for schema `<= 31 -> 32`: keeps
/// `scripthash.head/NN` (BDZ MPHF) and every `< 257`-create key untouched,
/// scans only remaining `ver=2` megakeys sequentially from Class A +
/// `spent.body`/`spent.delta`, and installs via chunked `install_history_batch`.
pub fn upgrade_sh_megakeys_to_v3(
    store: &Store,
    cfg: &ShBulkV3Config,
    workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<ShV3UpgradeReport, StoreError> {
    let n_shards = store.scripthash.head_shard_count().max(1);
    let work_dir = store.path().join(SH_V3_UPGRADE_WORK_DIR);
    let _ = fs::remove_dir_all(&work_dir);

    let DiscoveredCandidates {
        shards: candidates,
        clashed,
    } = discover_v2_megakeys(store, n_shards, cancel)?;
    if clashed > 0 {
        rbitcoin_log::warn!(
            "store: scripthash v3 partial upgrade kept {clashed} key16-clashed key(s) on ver=2"
        );
    }
    let total: u64 = candidates.iter().map(|m| m.len() as u64).sum();
    if total == 0 {
        clear_sh_v3_upgrade(store.path())?;
        return Ok(ShV3UpgradeReport::default());
    }
    if cfg.last_fk < 1 {
        return Err(StoreError::Corrupt(
            "scripthash v3 upgrade found candidates with last_fk == 0",
        ));
    }
    let mega_sets: Vec<HashSet<ShHeadKey>> = candidates
        .iter()
        .map(|m| m.keys().copied().collect())
        .collect();
    rbitcoin_log::info!(
        "store: scripthash v3 partial upgrade start candidates={total} through_h={} last_fk={}",
        cfg.through_height,
        cfg.last_fk
    );
    scan_megakeys_into_dir(store, cfg, &mega_sets, &work_dir, workers, cancel)?;
    let (upgraded, disordered_skipped, below_threshold, missing_height) =
        install_upgraded_shards(store, cfg, &candidates, &work_dir, total, cancel)?;
    let _ = fs::remove_dir_all(&work_dir);
    if missing_height == 0 {
        clear_sh_v3_upgrade(store.path())?;
    } else {
        rbitcoin_log::warn!(
            "store: scripthash v3 partial upgrade left marker; {missing_height} candidate(s) \
             had missing fence heights"
        );
    }
    if below_threshold > 0 {
        rbitcoin_log::info!(
            "store: scripthash v3 partial upgrade kept {below_threshold} candidate(s) below \
             threshold on ver=2"
        );
    }
    if disordered_skipped > 0 {
        rbitcoin_log::warn!(
            "store: scripthash v3 partial upgrade skipped {disordered_skipped} key(s) \
             with out-of-order Class A FKs (kept on ver=2)"
        );
    }
    rbitcoin_log::info!(
        "store: scripthash v3 partial upgrade done upgraded={upgraded} \
         disordered_skipped={disordered_skipped} below_threshold={below_threshold} \
         missing_height={missing_height} clashed={clashed}"
    );
    Ok(ShV3UpgradeReport {
        candidates: total,
        upgraded,
        disordered_skipped,
    })
}

struct DiscoveredCandidates {
    shards: Vec<HashMap<ShHeadKey, [u8; 32]>>,
    clashed: u64,
}

fn discover_v2_megakeys(
    store: &Store,
    n_shards: usize,
    cancel: Option<&AtomicBool>,
) -> Result<DiscoveredCandidates, StoreError> {
    let mut cands = Vec::new();
    store.scripthash.for_each_v2_megakey_candidates(|cand| {
        check_cancel(cancel, "scripthash v3 upgrade discover")?;
        cands.push(cand);
        Ok(())
    })?;

    let mut out: Vec<HashMap<ShHeadKey, [u8; 32]>> =
        (0..n_shards).map(|_| HashMap::new()).collect();
    let mut clashed: Vec<HashSet<ShHeadKey>> = (0..n_shards).map(|_| HashSet::new()).collect();
    let mut clash_count = 0u64;
    for cand in cands {
        check_cancel(cancel, "scripthash v3 upgrade discover")?;
        let Some(key) = resolve_candidate_full_key(store, &cand)? else {
            continue;
        };
        if cand.creates == 0 && store.scripthash.create_count(&key)? < SH_MEGAKEY_MIN_FKS {
            continue;
        }
        let si = prefix_shard_of(&key, n_shards);
        let k16 = head_key_from_full(&key);
        if clashed[si].contains(&k16) {
            continue;
        }
        match out[si].entry(k16) {
            Entry::Vacant(v) => {
                v.insert(key);
            }
            Entry::Occupied(o) if *o.get() != key => {
                o.remove();
                clashed[si].insert(k16);
                clash_count = clash_count.saturating_add(1);
            }
            Entry::Occupied(_) => {}
        }
    }
    Ok(DiscoveredCandidates {
        shards: out,
        clashed: clash_count,
    })
}

fn resolve_candidate_full_key(
    store: &Store,
    cand: &UpgradeCandidate,
) -> Result<Option<[u8; 32]>, StoreError> {
    let (_tx, outs) = store.get_tx_meta_and_outputs(cand.last_fk)?;
    for out in &outs {
        if !sh_history_script_pays(&out.script) {
            continue;
        }
        let hash = script_hash(&out.script);
        if store.scripthash.same_upgrade_candidate(&hash, cand)? {
            return Ok(Some(hash));
        }
    }
    Ok(None)
}

fn scan_megakeys_into_dir(
    store: &Store,
    cfg: &ShBulkV3Config,
    mega_sets: &[HashSet<ShHeadKey>],
    work_dir: &Path,
    workers: usize,
    cancel: Option<&AtomicBool>,
) -> Result<(), StoreError> {
    let n_shards = mega_sets.len();
    if cfg.last_fk < 1 {
        return Ok(());
    }
    fs::create_dir_all(work_dir.join(MEGA_POST_SUBDIR)).map_err(|e| StoreError::io(work_dir, e))?;
    let seqs: Vec<AtomicU32> = (0..n_shards).map(|_| AtomicU32::new(0)).collect();
    let spans = worker_fk_spans(1, cfg.last_fk, workers.max(1));
    let scanned = AtomicU64::new(0);
    let err = Mutex::new(None::<StoreError>);
    let live = rbitcoin_log::progress::begin("scripthash v3 upgrade scan", cfg.last_fk);
    let t0 = Instant::now();
    let last_status = Mutex::new(t0);
    let mega_sets = Arc::new(mega_sets.to_vec());
    let worker_stats = std::thread::scope(|scope| {
        let (tx, rx) = mpsc::sync_channel::<(usize, Vec<u8>)>(1);
        scope.spawn(|| mega_spill_writer(rx, work_dir, &seqs, &err));
        let mut handles = Vec::with_capacity(spans.len());
        for &(span_lo, span_hi) in &spans {
            let tx = tx.clone();
            let mega_sets = Arc::clone(&mega_sets);
            let scanned = &scanned;
            let live = &live;
            let err = &err;
            let last_status = &last_status;
            handles.push(scope.spawn(move || {
                scan_megakey_worker_span(
                    store,
                    cfg,
                    &mega_sets,
                    (span_lo, span_hi),
                    tx,
                    scanned,
                    live,
                    err,
                    last_status,
                    t0,
                    cancel,
                )
            }));
        }
        drop(tx);
        let mut all_stats = Vec::with_capacity(handles.len());
        for h in handles {
            match h.join() {
                Ok(stats) => all_stats.push(stats),
                Err(_) => set_first_err(&err, StoreError::Corrupt("v3 upgrade scan panicked")),
            }
        }
        all_stats
    });
    if let Some(e) = err.lock().unwrap().take() {
        return Err(e);
    }
    merge_and_write_mega_stats(work_dir, n_shards, cfg, worker_stats)
}

#[allow(clippy::too_many_arguments)]
fn scan_megakey_worker_span(
    store: &Store,
    cfg: &ShBulkV3Config,
    mega_sets: &[HashSet<ShHeadKey>],
    span: (u64, u64),
    tx: SyncSender<(usize, Vec<u8>)>,
    scanned: &AtomicU64,
    live: &rbitcoin_log::progress::Stage,
    err: &Mutex<Option<StoreError>>,
    last_status: &Mutex<Instant>,
    t0: Instant,
    cancel: Option<&AtomicBool>,
) -> Vec<HashMap<ShHeadKey, MegaKeyStats>> {
    let n_shards = mega_sets.len();
    let mut bufs = MegaPostBufs::new(n_shards, SH_POST_BUF_BYTES);
    let mut stats_maps: Vec<HashMap<ShHeadKey, MegaKeyStats>> =
        (0..n_shards).map(|_| HashMap::new()).collect();
    for (lo, hi) in chunk_ranges(span.0, span.1, CLASS_A_CHUNK_FKS) {
        if check_cancel(cancel, "scripthash v3 upgrade scan").is_err() {
            set_first_err(err, StoreError::Cancelled("scripthash v3 upgrade scan"));
            break;
        }
        if err.lock().unwrap().is_some() {
            break;
        }
        if let Err(e) = scan_megakey_chunk(
            store,
            cfg,
            mega_sets,
            lo,
            hi,
            &mut bufs,
            &mut stats_maps,
            &tx,
        ) {
            set_first_err(err, e);
            break;
        }
        let done = note_scanned_fks(scanned, lo, hi);
        live.set_done(done);
        let now = Instant::now();
        let mut st = last_status.lock().unwrap();
        if now.duration_since(*st) >= MATERIALIZE_STATUS_INTERVAL {
            *st = now;
            rbitcoin_log::info!(
                "store: scripthash v3 upgrade scan={done}/{} elapsed={:?}",
                cfg.last_fk,
                t0.elapsed()
            );
        }
    }
    if err.lock().unwrap().is_none() {
        if let Err(e) = bufs.finish(|si, bytes| send_mega_spill(&tx, si, bytes)) {
            set_first_err(err, e);
        }
    }
    stats_maps
}

#[allow(clippy::too_many_arguments)]
fn scan_megakey_chunk(
    store: &Store,
    cfg: &ShBulkV3Config,
    mega_sets: &[HashSet<ShHeadKey>],
    lo: u64,
    hi: u64,
    bufs: &mut MegaPostBufs,
    stats_maps: &mut [HashMap<ShHeadKey, MegaKeyStats>],
    tx: &SyncSender<(usize, Vec<u8>)>,
) -> Result<(), StoreError> {
    let n_shards = mega_sets.len();
    let spenders =
        store.read_active_spenders_in_fk_span(lo, hi, cfg.through_height, cfg.last_fk)?;
    store
        .txs
        .for_each_outputs_in_fk_span(lo, hi, |fk, vout, val, script| {
            if fk.0 > cfg.last_fk || Some(fk) == cfg.genesis_fk || !sh_history_script_pays(script) {
                return Ok(());
            }
            let sh = script_hash(script);
            let si = prefix_shard_of(&sh, n_shards);
            let key = head_key_from_full(&sh);
            if !mega_sets[si].contains(&key) {
                return Ok(());
            }
            let Some(c_h) = store
                .fence()
                .height_of(fk)
                .filter(|&h| h <= cfg.through_height)
            else {
                return Ok(());
            };
            let row_idx = fk.0.saturating_sub(lo) as usize;
            let sp = spenders
                .get(row_idx)
                .and_then(|v| v.get(vout as usize))
                .copied()
                .flatten();
            note_megakey_output(
                bufs,
                stats_maps,
                MegaOutputRow {
                    si,
                    key,
                    fk,
                    c_h,
                    val,
                    spender: sp,
                },
                cfg,
                tx,
            )
        })
}

fn install_upgraded_shards(
    store: &Store,
    cfg: &ShBulkV3Config,
    candidates: &[HashMap<ShHeadKey, [u8; 32]>],
    work_dir: &Path,
    total: u64,
    cancel: Option<&AtomicBool>,
) -> Result<(u64, u64, u64, u64), StoreError> {
    let live = rbitcoin_log::progress::begin("scripthash v3 upgrade install", total);
    let mut upgraded = 0u64;
    let mut disordered = 0u64;
    let mut below_threshold = 0u64;
    let mut missing_height = 0u64;
    for (si, cand_map) in candidates.iter().enumerate() {
        if cand_map.is_empty() {
            continue;
        }
        check_cancel(cancel, "scripthash v3 upgrade install")?;
        let Some((header, stats_map)) = load_mega_stats(work_dir, si)? else {
            return Err(StoreError::Corrupt(
                "scripthash v3 upgrade missing shard stats",
            ));
        };
        let post_map = load_mega_post_shard(work_dir, si)?;
        let entries: Vec<(ShHeadKey, [u8; 32])> =
            cand_map.iter().map(|(&k16, &full)| (k16, full)).collect();
        for raw_chunk in entries.chunks(SH_V3_UPGRADE_BATCH_MAX) {
            check_cancel(cancel, "scripthash v3 upgrade install")?;
            let built = build_upgrade_chunk(
                store,
                header,
                cfg.utxo_track_max,
                raw_chunk,
                &post_map,
                &stats_map,
            )?;
            disordered = disordered.saturating_add(built.disordered);
            below_threshold = below_threshold.saturating_add(built.below_threshold);
            missing_height = missing_height.saturating_add(built.missing_height);
            let ready = built.ready;
            if ready.is_empty() {
                continue;
            }
            let items: Vec<HistoryInstallItem<'_>> = ready
                .iter()
                .map(|(key, p)| HistoryInstallItem {
                    key,
                    fks: &p.fks,
                    creates: p.creates,
                    stats: &p.stats,
                    ckpt: p.ckpt.as_ref(),
                })
                .collect();
            // Do not free `side_pack` on `install_history_batch` error: a
            // post-publish fault (sync/clear) may leave live heads naming those
            // slabs (and `scripthash.dirty` forces a rebuild on next open);
            // pre-staging errors may leak up to one batch safely.
            store.scripthash.install_history_batch(&items)?;
            upgraded = upgraded.saturating_add(ready.len() as u64);
            live.add_done(ready.len() as u64);
        }
        unlink_mega_shard(work_dir, si);
    }
    Ok((upgraded, disordered, below_threshold, missing_height))
}

fn free_ready_side_packs(store: &Store, ready: &[([u8; 32], BuiltV3Payload)]) {
    for (_, p) in ready {
        if let Some((class, off)) = p.side_pack {
            store.scripthash.free_unreferenced_utxo_slab(class, off);
        }
    }
}

struct UpgradeChunkBuilt {
    ready: Vec<([u8; 32], BuiltV3Payload)>,
    disordered: u64,
    below_threshold: u64,
    missing_height: u64,
}

fn build_upgrade_chunk(
    store: &Store,
    header: MegaStatsHeader,
    utxo_track_max: u32,
    raw_chunk: &[(ShHeadKey, [u8; 32])],
    post_map: &HashMap<ShHeadKey, Vec<(u64, u8)>>,
    stats_map: &HashMap<ShHeadKey, MegaKeyStats>,
) -> Result<UpgradeChunkBuilt, StoreError> {
    let mut ready = Vec::with_capacity(raw_chunk.len());
    let mut disordered = 0u64;
    let mut below_threshold = 0u64;
    let mut missing_height = 0u64;
    for &(key16, full_key) in raw_chunk {
        let (Some(rows), Some(key_stats)) = (post_map.get(&key16), stats_map.get(&key16)) else {
            below_threshold = below_threshold.saturating_add(1);
            continue;
        };
        match build_v3_history_payload(store, header, utxo_track_max, rows, key_stats) {
            Ok(BuildV3Outcome::Ready(payload)) => ready.push((full_key, payload)),
            Ok(BuildV3Outcome::Disordered) => disordered = disordered.saturating_add(1),
            Ok(BuildV3Outcome::Short) => below_threshold = below_threshold.saturating_add(1),
            Ok(BuildV3Outcome::MissingHeight) => {
                missing_height = missing_height.saturating_add(1);
            }
            Err(e) => {
                free_ready_side_packs(store, &ready);
                return Err(e);
            }
        }
    }
    Ok(UpgradeChunkBuilt {
        ready,
        disordered,
        below_threshold,
        missing_height,
    })
}

fn set_first_err(slot: &Mutex<Option<StoreError>>, err: StoreError) {
    let mut g = slot.lock().unwrap();
    if g.is_none() {
        *g = Some(err);
    }
}
