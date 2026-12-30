//! Post-IBD scripthash collect: two Class A `txout` scans (unique key16,
//! then fuse-hit postings), then pack + seal.
//!
//! Direct confirm does **not** enqueue SH. A durable head never enters this
//! path (write-behind / `recover_sh_writebehind` instead). Leftover
//! `scripthash.runs` are discarded, never k-way merged.

use super::run_builder_core::{clear_runs_dir, on_disk_run_count, runs_dir_io, RunControl};
use rbitcoin_log::info;
use rbitcoin_store::{
    materialize_sh_unsorted_from_class_a_with_v3, ColdProgress, ShBulkV3Config, Store, StoreError,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Inclusion floor for a durable SH head.
///
/// Prefer `include_hwm` when present. When the HWM file is missing (legacy
/// datadir / cold finished before the feature), fall back to SEAL — never treat
/// missing HWM as `0` for clamp purposes.
pub fn durable_sh_inclusion_floor(include_hwm: u64, seal: u64) -> u64 {
    if include_hwm > 0 {
        include_hwm
    } else {
        seal
    }
}

#[doc(hidden)]
pub fn seal_path(runs_dir: &Path) -> PathBuf {
    runs_dir.join("SEAL")
}

fn try_load_seal(runs_dir: &Path) -> Result<u64, StoreError> {
    let path = seal_path(runs_dir);
    let buf = match std::fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(StoreError::io(&path, e)),
    };
    if buf.len() < 8 {
        return Ok(0);
    }
    let mut word = [0u8; 8];
    word.copy_from_slice(&buf[..8]);
    Ok(u64::from_le_bytes(word))
}

/// Load sealed max create_fk (0 if missing/corrupt).
pub fn load_seal(runs_dir: &Path) -> u64 {
    try_load_seal(runs_dir).unwrap_or(0)
}

/// Write SEAL (max create_fk) — catch-up clamp / force rebuild / tests.
pub fn store_seal(runs_dir: &Path, max_fk: u64) -> Result<(), StoreError> {
    let path = seal_path(runs_dir);
    let tmp = runs_dir.join("SEAL.tmp");
    std::fs::create_dir_all(runs_dir).map_err(|e| StoreError::io(runs_dir, e))?;
    rbitcoin_store::file::write_synced_tmp_rename_at(&tmp, &path, &max_fk.to_le_bytes())
}

#[doc(hidden)]
pub struct Inner {
    pub ctrl: RunControl,
}

/// Post-IBD SH SEAL + leftover-run discard; unsorted collect/pack is the materialize.
pub struct ShRunBuilder {
    pub inner: Arc<Mutex<Inner>>,
    pub sealed_fk: Arc<AtomicU64>,
    pub runs_dir: PathBuf,
}

impl ShRunBuilder {
    pub fn new(store_dir: &Path) -> Self {
        let ctrl = RunControl::open(store_dir, "scripthash.runs");
        let runs_dir = ctrl.runs_dir.clone();
        let sealed = load_seal(&runs_dir);
        Self {
            inner: Arc::new(Mutex::new(Inner { ctrl })),
            sealed_fk: Arc::new(AtomicU64::new(sealed)),
            runs_dir,
        }
    }

    /// Historical IBD SH run worker; always off (Direct does not spill catalog runs).
    pub fn is_enabled(&self) -> bool {
        false
    }

    /// Max create_fk watermark (SEAL).
    pub fn sealed_max_create_fk(&self) -> u64 {
        self.sealed_fk.load(Ordering::Acquire)
    }

    pub fn on_disk_run_count(&self) -> usize {
        let g = self.inner.lock().unwrap();
        let (dir, io) = runs_dir_io(&g.ctrl);
        drop(g);
        on_disk_run_count(&dir, &io)
    }

    /// Reload SEAL from disk into process cache.
    pub fn refresh_seal(&self) {
        let s = load_seal(&self.runs_dir);
        self.sealed_fk.store(s, Ordering::Release);
    }

    /// Drop leftover catalog / `.mat` / merge files. **Keeps `SEAL`**.
    pub fn discard_residual_runs(&self) {
        clear_runs_dir(&self.runs_dir);
        let _ = std::fs::create_dir_all(&self.runs_dir);
    }

    /// Wipe leftover catalog runs + SEAL=0 (does not touch durable SH head).
    #[doc(hidden)]
    pub fn wipe_catalog_and_seal(&self) -> Result<(), StoreError> {
        clear_runs_dir(&self.runs_dir);
        let _ = std::fs::create_dir_all(&self.runs_dir);
        store_seal(&self.runs_dir, 0)?;
        self.sealed_fk.store(0, Ordering::Release);
        Ok(())
    }

    #[doc(hidden)]
    pub fn clear_cold_progress_and_hwm(store: &Store) {
        ColdProgress::clear(store.path());
        let hwm_path = store.path().join(rbitcoin_store::INCLUDE_HWM_NAME);
        let _ = std::fs::remove_file(&hwm_path);
    }

    /// Wipe SH runs/SEAL/cold progress/include_hwm and empty durable SH tables.
    ///
    /// Used by [`crate::Query::set_sh_force_rebuild`] so tip collects **all** Class A.
    pub fn prepare_force_full_rebuild(&self, store: &Store) -> Result<(), StoreError> {
        info!("node: scripthash FORCE_REBUILD — clearing runs/SEAL/progress/HWM and reinit head");
        self.wipe_catalog_and_seal()?;
        Self::clear_cold_progress_and_hwm(store);
        store.scripthash.reinit_empty_for_cold_materialize()?;
        Ok(())
    }

    /// Publish SEAL watermark (inclusion floor companion to `include_hwm`).
    pub fn publish_seal_watermark(&self, seal: u64) -> Result<(), StoreError> {
        if seal == 0 {
            return Ok(());
        }
        let cur = self.sealed_max_create_fk();
        if seal <= cur {
            return Ok(());
        }
        store_seal(&self.runs_dir, seal)?;
        self.sealed_fk.store(seal, Ordering::Release);
        Ok(())
    }

    /// Reload SEAL from disk into process cache, propagating I/O errors.
    pub(crate) fn try_seal_watermark(&self) -> Result<u64, StoreError> {
        let cur = try_load_seal(&self.runs_dir)?;
        self.sealed_fk.store(cur, Ordering::Release);
        Ok(cur)
    }

    /// Lower SEAL watermark to `max_fk` after disconnecting above it.
    pub(crate) fn clamp_seal_watermark(&self, max_fk: u64) -> Result<(), StoreError> {
        let cur = self.try_seal_watermark()?;
        if cur <= max_fk {
            return Ok(());
        }
        store_seal(&self.runs_dir, max_fk)?;
        self.sealed_fk.store(max_fk, Ordering::Release);
        Ok(())
    }

    /// One Class A pass into unsorted shard files, then in-place unique-sort +
    /// seal, building `ver=3` history extents and optional UTXO checkpoints
    /// inline when `v3_cfg` is `Some`.
    pub fn finalize_and_unsorted_materialize_with_v3_cancellable(
        &self,
        store: &Store,
        v3_cfg: Option<ShBulkV3Config>,
        cancel: Option<&AtomicBool>,
    ) -> Result<u64, StoreError> {
        let n_existing = store.scripthash.entry_count();
        let head_empty = store.scripthash.head_is_empty();
        let n_shards = store.scripthash.head_shard_count();
        let unsealed = store.scripthash.unsealed_main_shards();
        if unsealed.is_empty() {
            let skip = if !head_empty { true } else { n_existing > 0 };
            if skip {
                info!(
                    "node: scripthash unsorted-shards skip (all {n_shards} shards sealed, entry_count={n_existing})"
                );
                self.discard_residual_runs();
                rbitcoin_store::clear_unsorted_shard_dir(&rbitcoin_store::unsorted_shard_dir(
                    store.path(),
                ));
                return Ok(0);
            }
        }

        if head_empty && n_existing == 0 {
            self.wipe_catalog_and_seal()?;
        }

        let collect_workers = rbitcoin_store::unsorted_collect_workers();
        let pack_workers = rbitcoin_store::unsorted_pack_workers();
        let free_gib = rbitcoin_store::free_gib_label();
        let tip_max = store.txs.count();
        info!(
            "node: scripthash unsorted-shards start collect_workers={collect_workers} \
             pack_workers={pack_workers} free_GiB={free_gib} n_shards={n_shards} \
             unsealed={} tip_max_fk={tip_max} head_empty={head_empty}",
            unsealed.len(),
        );
        let t0 = Instant::now();
        let mat = match materialize_sh_unsorted_from_class_a_with_v3(
            store,
            v3_cfg,
            collect_workers,
            pack_workers,
            cancel,
        ) {
            Ok(m) => m,
            Err(StoreError::Cancelled(msg)) => {
                info!(
                    "node: scripthash unsorted-shards cancelled ({msg}); \
                     complete shards kept — restart resumes from DONE"
                );
                return Err(StoreError::Cancelled(msg));
            }
            Err(e) => return Err(e),
        };
        store.scripthash.flush()?;
        self.discard_residual_runs();
        if mat.max_fk > 0 {
            self.publish_seal_watermark(mat.max_fk)?;
            let _ = store.scripthash.note_include_hwm(mat.max_fk);
        }
        info!(
            "node: scripthash unsorted-shards done creates≈{} keys≈{} shards={n_shards} \
             elapsed={:?}",
            mat.creates,
            mat.keys,
            t0.elapsed(),
        );
        Ok(mat.creates)
    }
}
