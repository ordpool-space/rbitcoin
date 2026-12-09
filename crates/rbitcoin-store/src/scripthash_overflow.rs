//! Leftover schema-14 SH overflow helpers.
//!
//! Production incremental creates use ingest OA (`scripthash.ovf/ingest`) and
//! seal to `SHSR` files. This module keeps wipe of legacy `<base>.ovf.head`.
//! Open of leftover OA segs is refused by `ScriptHashTable`.

use crate::error::StoreError;
use crate::scripthash::ShFiles;
use std::path::{Path, PathBuf};

fn with_suffix(path: PathBuf, suffix: &str) -> PathBuf {
    let mut s = path.into_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

/// Remove an interim full-size `<base>.ovf.head` (+ `.fuse8`) so the
/// segmented overflow can start clean.
pub fn wipe_legacy_fullsize_overflow(store_dir: &Path, files: ShFiles) -> Result<(), StoreError> {
    let legacy = with_suffix(files.ovf_dir(store_dir), ".head");
    let legacy_fuse = with_suffix(legacy.clone(), ".fuse8");
    if legacy.exists() {
        rbitcoin_log::info!("store: removing legacy full-size {}", legacy.display());
        if legacy.is_dir() {
            std::fs::remove_dir_all(&legacy).map_err(|e| StoreError::io(&legacy, e))?;
        } else {
            std::fs::remove_file(&legacy).map_err(|e| StoreError::io(&legacy, e))?;
        }
    }
    if legacy_fuse.exists() {
        let _ = std::fs::remove_file(&legacy_fuse);
    }
    Ok(())
}
