//! Binary fuse8 membership for sealed `tx.head` / SH overflow segments.
//!
//! ~9 bits/key, no false negatives, FP ≈ 2⁻⁸. Built once at seal from mixed
//! probe keys (as u64). Open segments have no filter.
//!
//! On-disk: `BF8R` | u32 version LE | u64 body_len LE | body
//!
//! | Version | Body |
//! |--------:|------|
//! | **1** | Historical: bincode of xorf `BinaryFuse8` (pre in-tree port) — **not** decoded |
//! | **2** | Explicit LE: seed u64 · seg_len u32 · seg_mask u32 · seg_count_len u32 · fp_len u64 · fps |
//! | **3** | Same as v2, plus trailing 24 B `SHMX` SipHash-2-4 footer inside `body_len` (`SortedHead` L0 and `multi/NN.fuse8`) |
//!
//! Opening a v1 file **refuses** the store. Wipe `store/tx.head` (and
//! `store/scripthash*` if SH overflow fuses are v1); Class A is kept.
//!
//! `build` owns fingerprints on the heap. After `write_then_map` /
//! `read_from`, fingerprints are a read-only file map (`fuse8=` heap 0).

use rbitcoin_primitives::{le_u32, le_u64};

use crate::binary_fuse8::{BinaryFuse8, Fingerprints};
use crate::durability::Durable as _;
use crate::error::StoreError;
use crate::readonly_map::ReadonlyMap;
use crate::scripthash_layout::ShHeadKey;
use crate::scripthash_mphf::{MixKey, MIX_FOOTER_LEN};
use std::fs::File;
use std::io::Write;
use std::path::Path;

#[doc(hidden)]
pub const MAGIC: &[u8; 4] = b"BF8R";
/// Historical: bincode of xorf BinaryFuse8. Do not decode with the v2 algorithm.
pub const VERSION_V1: u32 = 1;
/// Explicit LE body (in-tree BinaryFuse8).
pub const VERSION_V2: u32 = 2;
/// Explicit LE body plus a trailing 24 B `SHMX` SipHash-2-4 footer inside `body_len`.
/// Used by `SortedHead` and `multi/NN.fuse8` so older v0.10.x binaries fail closed.
pub const VERSION_V3: u32 = 3;

const MAX_KEYED_FUSE_SALTS: usize = 8;

/// One-line operator refuse for leftover fuse8 v1.
pub const INDEX_REFUSE_FUSE8_V1: &str = "index refuses fuse8 v1; wipe store/tx.head and store/scripthash* then restart (Class A kept; tx.head rebuilds, SH rematerializes with --sh-index)";

/// On-disk / in-memory sealed fuse for one head segment.
#[derive(Debug)]
pub struct SealedFuse8 {
    /// Empty segments store dummy key 0 so the filter is always present.
    pub filter: BinaryFuse8,
}

impl SealedFuse8 {
    /// Build from distinct mixed-key u64s (caller must dedupe).
    pub fn build(keys: &[u64]) -> Result<Self, StoreError> {
        if keys.is_empty() {
            return Ok(Self {
                filter: BinaryFuse8::try_from_keys(&[0u64])
                    .map_err(|_| StoreError::Corrupt("binary fuse8 empty build"))?,
            });
        }
        let filter = BinaryFuse8::try_from_keys(keys)
            .map_err(|_| StoreError::Corrupt("binary fuse8 build failed (dup keys?)"))?;
        Ok(Self { filter })
    }

    /// Build from raw 16-byte keys hashed with a fresh CSPRNG SipHash-2-4 key,
    /// retrying with fresh salts on rare build failure.
    #[doc(hidden)]
    pub fn build_keyed<'a>(
        keys: impl IntoIterator<Item = &'a ShHeadKey> + Clone,
        len_hint: usize,
    ) -> Result<(Self, MixKey), StoreError> {
        let mut hashed = Vec::with_capacity(len_hint);
        let mut last_err = StoreError::Corrupt("binary fuse8 build failed (dup keys?)");
        for _ in 0..MAX_KEYED_FUSE_SALTS {
            let mix = MixKey::generate();
            hashed.clear();
            hashed.extend(keys.clone().into_iter().map(|k| mix.mix(k)));
            if hashed.is_empty() {
                return Ok((Self::build(&[])?, mix));
            }
            hashed.sort_unstable();
            hashed.dedup();
            match Self::build(&hashed) {
                Ok(fuse) => return Ok((fuse, mix)),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    /// Membership test (no FN for keys passed to [`Self::build`]).
    #[inline]
    pub fn contains(&self, key: u64) -> bool {
        self.filter.contains(key)
    }

    /// Fingerprint array length (bytes).
    pub fn fingerprint_bytes(&self) -> usize {
        self.filter.len()
    }

    /// Heap-owned fingerprint bytes (0 when mapped from the sealed file).
    pub fn fingerprint_heap_bytes(&self) -> usize {
        self.filter.fingerprint_heap_bytes()
    }

    fn write_with_footer(
        &self,
        path: &Path,
        version: u32,
        footer: Option<&[u8; MIX_FOOTER_LEN]>,
    ) -> Result<(), StoreError> {
        // A mapped filter may be backed by `path`; File::create would truncate
        // the fingerprints out from under the write.
        let Fingerprints::Heap(fp) = &self.filter.fingerprints else {
            return Err(StoreError::Rejected("fuse8 write needs heap fingerprints"));
        };
        let extra = footer.map_or(0, |f| f.len());
        let body_len = (28usize + fp.len() + extra) as u64;
        let mut hdr = [0u8; 44];
        hdr[0..4].copy_from_slice(MAGIC);
        hdr[4..8].copy_from_slice(&version.to_le_bytes());
        hdr[8..16].copy_from_slice(&body_len.to_le_bytes());
        hdr[16..44].copy_from_slice(&encode_v2_header(&self.filter));
        let mut f = File::create(path).map_err(|e| StoreError::io(path, e))?;
        let tail = footer.as_ref().map_or(&[][..], |b| &b[..]);
        for slice in [&hdr[..], fp, tail] {
            if !slice.is_empty() {
                f.write_all(slice).map_err(|e| StoreError::io(path, e))?;
            }
        }
        f.durable_sync_all().map_err(|e| StoreError::io(path, e))?;
        Ok(())
    }

    /// Write current (v2) layout.
    pub fn write_to(&self, path: &Path) -> Result<(), StoreError> {
        self.write_with_footer(path, VERSION_V2, None)
    }

    /// Write keyed (v3) layout with trailing `SHMX` SipHash-2-4 footer inside `body_len`.
    #[doc(hidden)]
    pub fn write_keyed_to(&self, path: &Path, mix: MixKey) -> Result<(), StoreError> {
        if matches!(mix, MixKey::Legacy) {
            return Err(StoreError::Rejected(
                "keyed fuse8 v3 requires a keyed SHMX key",
            ));
        }
        let mut footer = [0u8; MIX_FOOTER_LEN];
        mix.write_footer(&mut footer);
        self.write_with_footer(path, VERSION_V3, Some(&footer))
    }

    /// Write v2 then reopen as a file map (drop the build heap).
    pub fn write_then_map(self, path: &Path) -> Result<Self, StoreError> {
        self.write_to(path)?;
        Self::read_from(path)
    }

    pub fn read_from(path: &Path) -> Result<Self, StoreError> {
        open_file(path)
    }

    /// Open a `BF8R` v3 (keyed `SHMX`) filter, soft-opening legacy v2 filters
    /// with a `warn!` and [`MixKey::Legacy`].
    #[doc(hidden)]
    pub fn read_keyed_from(path: &Path) -> Result<(Self, MixKey), StoreError> {
        open_keyed_file(path)
    }
}

fn read_envelope(bytes: &[u8]) -> Result<(u32, &[u8]), StoreError> {
    let Some(head) = bytes.first_chunk::<16>() else {
        return Err(StoreError::Corrupt("tx.head fuse magic"));
    };
    if &head[0..4] != MAGIC {
        return Err(StoreError::Corrupt("tx.head fuse magic"));
    }
    let ver = le_u32!(head, 4);
    let len = le_u64!(head, 8);
    let Some(end) = 16u64.checked_add(len) else {
        return Err(StoreError::Corrupt("fuse8 v2 body unreadable"));
    };
    let Ok(end) = usize::try_from(end) else {
        return Err(StoreError::Corrupt("fuse8 v2 body unreadable"));
    };
    if bytes.len() < end {
        return Err(StoreError::Corrupt("fuse8 v2 body unreadable"));
    }
    Ok((ver, &bytes[16..end]))
}

fn finish_mapped(mut map: ReadonlyMap, geo: V2Geometry) -> Result<SealedFuse8, StoreError> {
    map.set_fingerprint_range(16 + geo.fp_off, geo.fp_len)?;
    Ok(SealedFuse8 {
        filter: BinaryFuse8 {
            seed: geo.seed,
            segment_length: geo.segment_length,
            segment_length_mask: geo.segment_length_mask,
            segment_count_length: geo.segment_count_length,
            fingerprints: Fingerprints::Map(map),
        },
    })
}

/// Open a BF8R v2 fuse file. v1, v3, and unreadable v2 refuse (no always-probe).
pub fn open_file(path: &Path) -> Result<SealedFuse8, StoreError> {
    let map = ReadonlyMap::map_path(path)?;
    let geo = {
        let (ver, payload) = read_envelope(map.as_file_bytes())?;
        match ver {
            VERSION_V1 => return Err(StoreError::Corrupt(INDEX_REFUSE_FUSE8_V1)),
            VERSION_V2 => parse_v2_geometry(payload)
                .map_err(|_| StoreError::Corrupt("fuse8 v2 body unreadable"))?,
            _ => return Err(StoreError::Corrupt("tx.head fuse version")),
        }
    };
    finish_mapped(map, geo)
}

fn open_keyed_file(path: &Path) -> Result<(SealedFuse8, MixKey), StoreError> {
    let map = ReadonlyMap::map_path(path)?;
    let (geo, mix) = {
        let (ver, payload) = read_envelope(map.as_file_bytes())?;
        match ver {
            VERSION_V1 => return Err(StoreError::Corrupt(INDEX_REFUSE_FUSE8_V1)),
            VERSION_V2 => {
                let geo = parse_v2_geometry(payload)
                    .map_err(|_| StoreError::Corrupt("fuse8 v2 body unreadable"))?;
                rbitcoin_log::warn!(
                    "store: {} is legacy BF8R v2; opening with unkeyed mix (rebuild with RBITCOIN_SH_FORCE_REBUILD=1 for keyed BF8R v3)",
                    path.display()
                );
                (geo, MixKey::Legacy)
            }
            VERSION_V3 => {
                let Some((body, tail)) = payload.split_last_chunk::<MIX_FOOTER_LEN>() else {
                    return Err(StoreError::Corrupt("fuse8 v3 body unreadable"));
                };
                let mix = MixKey::from_footer(tail)?;
                let geo = parse_v2_geometry(body)
                    .map_err(|_| StoreError::Corrupt("fuse8 v3 body unreadable"))?;
                if geo.fp_off.saturating_add(geo.fp_len) != body.len() {
                    return Err(StoreError::Corrupt("fuse8 v3 body unreadable"));
                }
                (geo, mix)
            }
            _ => return Err(StoreError::Corrupt("tx.head fuse version")),
        }
    };
    Ok((finish_mapped(map, geo)?, mix))
}

#[doc(hidden)]
pub struct V2Geometry {
    pub seed: u64,
    pub segment_length: u32,
    pub segment_length_mask: u32,
    pub segment_count_length: u32,
    pub fp_off: usize,
    pub fp_len: usize,
}

#[doc(hidden)]
pub fn parse_v2_geometry(payload: &[u8]) -> Result<V2Geometry, StoreError> {
    let Some(head) = payload.first_chunk::<28>() else {
        return Err(StoreError::Corrupt("fuse8 body short"));
    };
    let seed = le_u64!(head, 0);
    let segment_length = le_u32!(head, 8);
    let segment_length_mask = le_u32!(head, 12);
    let segment_count_length = le_u32!(head, 16);
    let fp_len = le_u64!(head, 20) as usize;
    let o = 28usize;
    if fp_len > 512 * 1024 * 1024 {
        return Err(StoreError::Corrupt("fuse8 fingerprints too large"));
    }
    if payload.len() < o + fp_len {
        return Err(StoreError::Corrupt("fuse8 fingerprints truncated"));
    }
    if segment_length == 0 || segment_length_mask != segment_length.saturating_sub(1) {
        return Err(StoreError::Corrupt("fuse8 segment_length invalid"));
    }
    // Binary Fuse8 indexes with a bit mask. A non-power-of-two length aliases slots.
    if !segment_length.is_power_of_two() {
        return Err(StoreError::Corrupt(
            "fuse8 segment length must be a power of two",
        ));
    }
    if segment_count_length < segment_length || !segment_count_length.is_multiple_of(segment_length)
    {
        return Err(StoreError::Corrupt(
            "fuse8 segment count length must be a multiple of the segment length",
        ));
    }
    let min_fp = (segment_count_length as u64).saturating_add(2 * u64::from(segment_length));
    if (fp_len as u64) < min_fp {
        return Err(StoreError::Corrupt(
            "fuse8 fingerprints shorter than hash geometry",
        ));
    }
    Ok(V2Geometry {
        seed,
        segment_length,
        segment_length_mask,
        segment_count_length,
        fp_off: o,
        fp_len,
    })
}

fn encode_v2_header(filter: &BinaryFuse8) -> [u8; 28] {
    let mut hdr = [0u8; 28];
    hdr[0..8].copy_from_slice(&filter.seed.to_le_bytes());
    hdr[8..12].copy_from_slice(&filter.segment_length.to_le_bytes());
    hdr[12..16].copy_from_slice(&filter.segment_length_mask.to_le_bytes());
    hdr[16..20].copy_from_slice(&filter.segment_count_length.to_le_bytes());
    hdr[20..28].copy_from_slice(&(filter.fingerprints.len() as u64).to_le_bytes());
    hdr
}

#[doc(hidden)]
pub fn encode_body(filter: &BinaryFuse8) -> Vec<u8> {
    let fp = filter.fingerprints.as_slice();
    let mut body = Vec::with_capacity(28 + fp.len());
    body.extend_from_slice(&encode_v2_header(filter));
    body.extend_from_slice(fp);
    body
}

/// Fold a 32-byte mixed head key into a u64 fuse key (stable, keyed via mix).
#[inline]
pub fn fuse_key_from_mixed(mixed: &[u8; 32]) -> u64 {
    le_u64!(mixed, 0) ^ le_u64!(mixed, 8) ^ le_u64!(mixed, 16) ^ le_u64!(mixed, 24)
}
