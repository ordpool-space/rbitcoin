//! Sealed SH shard: compact BDZ MPHF + dense 8 B pack8 locators.
//!
//! `base.mphf` is BDZ3 (2-bit `g` + occupancy), `n` 8 B tag words
//! (not loaded into RAM), then a 24 B `SHMX` footer carrying this file's
//! SipHash-2-4 key `(k0, k1)`. Files written without that footer still open
//! with the legacy unkeyed `lo ^ hi` mix. `base.val` is `n × 8` pack8. A key
//! not in the set fails the tag check.

use bitcoin_hashes::siphash24;
use rbitcoin_primitives::{le_u32, le_u64};

use crate::bdz::BdzMphf;
use crate::durability::Durable as _;
use crate::error::StoreError;
use crate::replace::Staged;
use crate::scripthash_layout::{pack8, unpack8, ShHeadKey, ShHeadValue, SH_HEAD_KEY_LEN};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

const MIX_FOOTER_MAGIC: &[u8; 4] = b"SHMX";
const MIX_FOOTER_VERSION: u32 = 1;
const MAX_MIX_SALTS: usize = 32;
const SEEDS_PER_SALT: u32 = 8;

/// Trailing `SHMX` footer length in bytes: magic, version, and SipHash `(k0, k1)`.
#[doc(hidden)]
pub const MIX_FOOTER_LEN: usize = 24;

/// How one MPHF file tags its keys.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MixKey {
    Legacy,
    Keyed { k0: u64, k1: u64 },
}

impl MixKey {
    pub(crate) fn generate() -> Self {
        let mut raw = [0u8; 16];
        getrandom::fill(&mut raw).expect("CSPRNG for sh mphf mix key");
        Self::Keyed {
            k0: le_u64!(raw, 0),
            k1: le_u64!(raw, 8),
        }
    }

    pub(crate) fn from_footer(footer: &[u8; MIX_FOOTER_LEN]) -> Result<Self, StoreError> {
        if &footer[0..4] != MIX_FOOTER_MAGIC {
            return Err(StoreError::Corrupt("sh mphf: bad mix footer magic"));
        }
        if le_u32!(footer, 4) != MIX_FOOTER_VERSION {
            return Err(StoreError::Corrupt("sh mphf: bad mix footer version"));
        }
        Ok(Self::Keyed {
            k0: le_u64!(footer, 8),
            k1: le_u64!(footer, 16),
        })
    }

    pub(crate) fn write_footer(self, dst: &mut [u8]) {
        let Self::Keyed { k0, k1 } = self else {
            unreachable!("new mphf heads always write a keyed SHMX footer");
        };
        dst[0..4].copy_from_slice(MIX_FOOTER_MAGIC);
        dst[4..8].copy_from_slice(&MIX_FOOTER_VERSION.to_le_bytes());
        dst[8..16].copy_from_slice(&k0.to_le_bytes());
        dst[16..24].copy_from_slice(&k1.to_le_bytes());
    }

    #[doc(hidden)]
    #[inline]
    pub fn mix(self, key: &ShHeadKey) -> u64 {
        match self {
            Self::Legacy => mix_key16(key),
            Self::Keyed { k0, k1 } => siphash24::Hash::hash_to_u64_with_keys(k0, k1, key),
        }
    }

    /// Open-addressing slot for `ScriptHashHead` (`Legacy` preserves FNV-1a).
    #[inline]
    pub(crate) fn slot(self, key: &ShHeadKey, slots: u64) -> u64 {
        debug_assert!(slots.is_power_of_two() && slots >= 2);
        match self {
            Self::Legacy => crate::open_address::primary_slot(key, slots),
            Self::Keyed { k0, k1 } => {
                siphash24::Hash::hash_to_u64_with_keys(k0, k1, key) & (slots - 1)
            }
        }
    }
}

pub struct MphfHead {
    pub base: PathBuf,
    pub mphf_file: File,
    pub val_file: File,
    pub mphf: BdzMphf,
    pub tags_off: u64,
    mix: MixKey,
}

pub fn mphf_path(base: &Path) -> PathBuf {
    sidecar(base, ".mphf")
}

pub fn val_path(base: &Path) -> PathBuf {
    sidecar(base, ".val")
}

#[doc(hidden)]
pub fn sidecar(base: &Path, ext: &str) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(ext);
    PathBuf::from(s)
}

pub fn mix_key16(key: &ShHeadKey) -> u64 {
    let lo = le_u64!(key, 0);
    let hi = le_u64!(key, 8);
    lo ^ hi
}

impl MphfHead {
    pub fn exists(base: &Path) -> bool {
        mphf_path(base).is_file() && val_path(base).is_file()
    }

    pub fn is_empty(&self) -> bool {
        self.mphf.n() == 0
    }

    pub fn g_bytes_resident(&self) -> usize {
        self.mphf.g_bytes_resident()
    }

    pub fn occ_bytes_resident(&self) -> usize {
        self.mphf.occ_bytes_resident()
    }

    pub fn flush(&self) -> Result<crate::file::Landed, StoreError> {
        crate::file::sync_file_data(&self.val_file, || val_path(&self.base))
    }

    pub(crate) fn mixer(&self) -> MixKey {
        self.mix
    }

    #[doc(hidden)]
    pub fn mix_key(&self, key: &ShHeadKey) -> u64 {
        self.mix.mix(key)
    }

    pub fn write_pack8(
        base: impl AsRef<Path>,
        recs: &[(ShHeadKey, u64)],
    ) -> Result<Self, StoreError> {
        let base = base.as_ref();
        if let Some(parent) = base.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let n = recs.len();
        let mut keys = vec![0u64; n];
        let mut last_err = StoreError::Corrupt("bdz mphf: graph did not peel");
        let mut built = None;
        for _ in 0..MAX_MIX_SALTS {
            let mix = MixKey::generate();
            for (dst, (k, _)) in keys.iter_mut().zip(recs.iter()) {
                *dst = mix.mix(k);
            }
            match BdzMphf::build_compact_with_max_seeds(&keys, SEEDS_PER_SALT) {
                Ok(mphf) => {
                    built = Some((mix, mphf));
                    break;
                }
                Err(e) => last_err = e,
            }
        }
        let Some((mix, mphf)) = built else {
            return Err(last_err);
        };
        let mut val = vec![0u8; n.saturating_mul(8)];
        let mut tags = vec![0u8; n.saturating_mul(8).saturating_add(MIX_FOOTER_LEN)];
        for (i, (_k, w)) in recs.iter().enumerate() {
            let ku = keys[i];
            let slot = mphf.index(ku)? as usize;
            tags[slot * 8..slot * 8 + 8].copy_from_slice(&ku.to_le_bytes());
            val[slot * 8..slot * 8 + 8].copy_from_slice(&w.to_le_bytes());
        }
        mix.write_footer(&mut tags[n * 8..]);
        let mp = mphf_path(base);
        let staging = crate::file::tmp_sidecar_path(&mp);
        mphf.write_compact_to(&staging)?;
        let staged = OpenOptions::new()
            .append(true)
            .open(&staging)
            .and_then(|f| {
                let mut staged = Staged::from_file(f, &staging);
                staged.write_all(&tags)?;
                staged.sync()
            })
            .map_err(|e| StoreError::io(&staging, e))?;
        // Both files are whole before either has its name, so a reader without
        // a lock meets the `.mphf` alone only between the two renames.
        // Replacing the values syncs this directory for both.
        crate::file::write_synced_tmp_rename_then(&val_path(base), &val, || {
            let renamed = staged.rename(&mp).map_err(|e| StoreError::io(&mp, e))?;
            renamed.dir_unsynced();
            Ok(())
        })?;
        Self::open(base)
    }

    /// MPHF slot for a key known to be in the set (no tag pread).
    pub fn slot_for_key16(&self, key: &ShHeadKey) -> Result<u32, StoreError> {
        if self.mphf.n() == 0 {
            return Err(StoreError::Corrupt("sh mphf: empty shard has key"));
        }
        self.mphf.index(self.mix_key(key))
    }

    /// Overwrite pack8 words by MPHF slot (pass-2 pack; does not rebuild BDZ).
    ///
    /// Every slot is checked before any write. `.val` up to 512 MiB is patched
    /// as one image; larger files use 1 MiB windows.
    pub fn rewrite_val_slots(&self, words: &[(u32, u64)]) -> Result<(), StoreError> {
        let n = self.mphf.n();
        for &(slot, _) in words {
            if slot >= n {
                return Err(StoreError::Corrupt("sh mphf: slot OOB"));
            }
        }
        let len = u64::from(n).saturating_mul(8);
        let path = val_path(&self.base);
        if words.is_empty() {
            self.val_file
                .durable_sync_data()
                .map_err(|e| StoreError::io(&path, e))?;
            return Ok(());
        }
        if len == 0 {
            self.val_file
                .durable_sync_data()
                .map_err(|e| StoreError::io(&path, e))?;
            return Ok(());
        }
        if len <= VAL_REWRITE_FULL_MAX {
            let mut buf = vec![0u8; len as usize];
            pread_file_exact(&self.val_file, 0, &mut buf).map_err(|e| StoreError::io(&path, e))?;
            patch_val_image(&mut buf, 0, words);
            pwrite_file(&self.val_file, 0, &buf).map_err(|e| StoreError::io(&path, e))?;
        } else {
            rewrite_val_windows(&self.val_file, words, VAL_REWRITE_WINDOW)
                .map_err(|e| StoreError::io(&path, e))?;
        }
        self.val_file
            .durable_sync_data()
            .map_err(|e| StoreError::io(&path, e))?;
        Ok(())
    }

    pub fn open(base: impl AsRef<Path>) -> Result<Self, StoreError> {
        let base = base.as_ref().to_path_buf();
        let mp = mphf_path(&base);
        let vp = val_path(&base);
        let mphf = BdzMphf::read_compact_from(&mp)?;
        let tags_off = mphf.trailer_off();
        let mphf_file = File::open(&mp).map_err(|e| StoreError::io(&mp, e))?;
        let val_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&vp)
            .map_err(|e| StoreError::io(&vp, e))?;
        let n = mphf.n() as u64;
        let meta = val_file.metadata().map_err(|e| StoreError::io(&vp, e))?;
        if meta.len() != n.saturating_mul(8) {
            return Err(StoreError::Corrupt("sh mphf: val length"));
        }
        let mphf_len = mphf_file
            .metadata()
            .map_err(|e| StoreError::io(&mp, e))?
            .len();
        let Some(tag_bytes) = n.checked_mul(8) else {
            return Err(StoreError::Corrupt("sh mphf: tag length"));
        };
        let Some(legacy_len) = tags_off.checked_add(tag_bytes) else {
            return Err(StoreError::Corrupt("sh mphf: tag length"));
        };
        let mix = if mphf_len == legacy_len {
            rbitcoin_log::warn!(
                "store: {} is an address index file from 0.10.x or earlier. It still works, but has no random key. An index rebuild (RBITCOIN_SH_FORCE_REBUILD=1) replaces every such file. See \"Address index files from 0.10.x\" in docs/operator/storage.md",
                mp.display()
            );
            MixKey::Legacy
        } else if legacy_len.checked_add(MIX_FOOTER_LEN as u64) == Some(mphf_len) {
            let mut footer = [0u8; MIX_FOOTER_LEN];
            pread_file_exact(&mphf_file, legacy_len, &mut footer)
                .map_err(|e| StoreError::io(&mp, e))?;
            MixKey::from_footer(&footer)?
        } else {
            return Err(StoreError::Corrupt("sh mphf: tag length"));
        };
        Ok(Self {
            base,
            mphf_file,
            val_file,
            mphf,
            tags_off,
            mix,
        })
    }

    pub fn get(&self, key: &ShHeadKey) -> Result<Option<ShHeadValue>, StoreError> {
        let Some(slot) = self.slot_if_present(key)? else {
            return Ok(None);
        };
        Ok(Some(self.read_val(slot)?))
    }

    pub fn update_value(&self, key: &ShHeadKey, value: &ShHeadValue) -> Result<bool, StoreError> {
        let Some(slot) = self.slot_if_present(key)? else {
            return Ok(false);
        };
        let w = pack8(value)?;
        let off = slot.saturating_mul(8);
        pwrite_file(&self.val_file, off, &w.to_le_bytes())
            .map_err(|e| StoreError::io(val_path(&self.base), e))?;
        Ok(true)
    }

    /// Byte offset of the pack8 word in `.val`, when the key is present.
    pub fn value_word_offset(&self, key: &ShHeadKey) -> Result<Option<u64>, StoreError> {
        Ok(self
            .slot_if_present(key)?
            .map(|slot| slot.saturating_mul(8)))
    }

    pub fn read_value_word(&self, off: u64) -> Result<[u8; 8], StoreError> {
        let mut buf = [0u8; 8];
        pread_file_exact(&self.val_file, off, &mut buf)
            .map_err(|e| StoreError::io(val_path(&self.base), e))?;
        Ok(buf)
    }

    pub fn write_value_word(&self, off: u64, bytes: &[u8; 8]) -> Result<(), StoreError> {
        pwrite_file(&self.val_file, off, bytes).map_err(|e| StoreError::io(val_path(&self.base), e))
    }

    /// Visit every non-empty `.val` word. Reads [`VAL_WALK_WORDS`] words per
    /// `pread`. Keys are not stored, so `f` gets a zero key.
    ///
    /// A slab or extent word names body space a writer frees right after it
    /// publishes a replacement, and writers run beside this walk under the
    /// shard's read lock. Such a word is re-read from `.val` just before `f`
    /// sees it, so `f` gets the same word a one-slot read would have given,
    /// not one sampled up to a chunk earlier. Inline and empty words name no
    /// body space and come from the chunk.
    pub fn for_each_occupied(
        &self,
        mut f: impl FnMut(ShHeadKey, ShHeadValue) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let n = self.mphf.n() as u64;
        let dummy = [0u8; SH_HEAD_KEY_LEN];
        let cap = usize::try_from(n).unwrap_or(usize::MAX).min(VAL_WALK_WORDS);
        let mut buf = vec![0u8; cap * 8];
        let mut slot = 0u64;
        while slot < n {
            let m = usize::try_from(n - slot)
                .unwrap_or(usize::MAX)
                .min(VAL_WALK_WORDS);
            let chunk = &mut buf[..m * 8];
            pread_file_exact(&self.val_file, slot * 8, chunk)
                .map_err(|e| StoreError::io(val_path(&self.base), e))?;
            for (i, w) in chunk.as_chunks::<8>().0.iter().enumerate() {
                let mut v = unpack8(u64::from_le_bytes(*w))?;
                if matches!(v, ShHeadValue::Slab { .. } | ShHeadValue::Extent { .. }) {
                    v = self.read_val(slot + i as u64)?;
                }
                if !v.is_empty() {
                    f(dummy, v)?;
                }
            }
            slot += m as u64;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn slot_if_present(&self, key: &ShHeadKey) -> Result<Option<u64>, StoreError> {
        if self.mphf.n() == 0 {
            return Ok(None);
        }
        let ku = self.mix_key(key);
        let slot = u64::from(self.mphf.index(ku)?);
        let mut tag = [0u8; 8];
        pread_file_exact(&self.mphf_file, self.tags_off + slot * 8, &mut tag)
            .map_err(|e| StoreError::io(mphf_path(&self.base), e))?;
        if u64::from_le_bytes(tag) != ku {
            return Ok(None);
        }
        Ok(Some(slot))
    }

    #[doc(hidden)]
    pub fn read_val(&self, slot: u64) -> Result<ShHeadValue, StoreError> {
        let mut buf = [0u8; 8];
        pread_file_exact(&self.val_file, slot * 8, &mut buf)
            .map_err(|e| StoreError::io(val_path(&self.base), e))?;
        unpack8(u64::from_le_bytes(buf))
    }
}

/// `.val` words read per `pread` in [`MphfHead::for_each_occupied`] (1 MiB).
#[doc(hidden)]
pub const VAL_WALK_WORDS: usize = (1 << 20) / 8;

/// Patch a whole `.val` in RAM up to this size. Above it, windowed RMW.
#[doc(hidden)]
pub const VAL_REWRITE_FULL_MAX: u64 = 512 << 20;
/// Byte cap of one read-modify-write span on a large `.val`.
#[doc(hidden)]
pub const VAL_REWRITE_WINDOW: u64 = 1 << 20;

#[doc(hidden)]
pub fn patch_val_image(buf: &mut [u8], base_slot: u32, words: &[(u32, u64)]) {
    for &(slot, w) in words {
        let rel = (slot - base_slot) as usize * 8;
        buf[rel..rel + 8].copy_from_slice(&w.to_le_bytes());
    }
}

/// Inclusive slot spans whose byte width is at most `window_bytes`.
/// `words` must be sorted by slot. Later duplicates of a slot stay in the
/// same span so the caller applies them in order.
#[doc(hidden)]
pub fn val_window_spans(words: &[(u32, u64)], window_bytes: u64) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < words.len() {
        let start = words[i].0;
        let mut end = start;
        let mut j = i + 1;
        while j < words.len() {
            let slot = words[j].0;
            let span = (u64::from(slot) - u64::from(start) + 1).saturating_mul(8);
            if span > window_bytes.max(8) {
                break;
            }
            end = slot;
            j += 1;
        }
        out.push((start, end));
        i = j;
    }
    out
}

#[doc(hidden)]
pub fn rewrite_val_windows(
    file: &File,
    words: &[(u32, u64)],
    window_bytes: u64,
) -> std::io::Result<()> {
    let mut order: Vec<usize> = (0..words.len()).collect();
    order.sort_by_key(|&i| (words[i].0, i));
    let sorted: Vec<(u32, u64)> = order.iter().map(|&i| words[i]).collect();
    let mut at = 0usize;
    for (start, end) in val_window_spans(&sorted, window_bytes) {
        let mut next = at;
        while next < sorted.len() && sorted[next].0 <= end {
            next += 1;
        }
        let span = ((end - start) as usize + 1) * 8;
        let off = u64::from(start) * 8;
        let mut buf = vec![0u8; span];
        pread_file_exact(file, off, &mut buf)?;
        patch_val_image(&mut buf, start, &sorted[at..next]);
        pwrite_file(file, off, &buf)?;
        at = next;
    }
    Ok(())
}

#[doc(hidden)]
pub fn pread_file_exact(file: &File, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
    crate::file::handle_pread_all(file, std::path::Path::new("scripthash"), offset, buf)
        .map_err(StoreError::into_io)
}

#[doc(hidden)]
pub fn pwrite_file(file: &File, offset: u64, buf: &[u8]) -> std::io::Result<()> {
    crate::file::handle_pwrite_all(file, std::path::Path::new("scripthash"), offset, buf)
        .map_err(StoreError::into_io)
}
