//! Scripthash **page-chain** layout (wired to `put_create` / `entries`).
//!
//! Durable head values are pack8 (8 B; slot **24 B** = key16 + pack8). See
//! [`crate::scripthash_layout`]. Create FKs and body offsets keep bit 63 clear
//! ([`SH_FLAG_BIT`]).
//!
//! # Body page (exactly [`SH_PAGE_SIZE`] = 4096, disk-aligned)
//!
//! ```text
//! offset  len   field
//! 0       1     ver
//! 1       2     n_fks (u16 LE)
//! 3       5     LAST | page index (u40 LE). LAST=1 → first page; LAST=0 → next.
//! 8       …     ver=1 ULEB stream (max 4088)
//! ```
//!
//! `ver=2` is the extent last page. Bytes 8..24 are `extent_base`, `extent_n`,
//! and the create count (`0` = unknown). Its stream starts at 24 (max 4072).
//! `ver=3` is that same prefix plus chain stats at 24..52 (`tx_count`, funded
//! and spent output counts and sums) and an empty UTXO checkpoint at 52..88.
//! Its stream starts at 88 (max 4008) and is one fk per transaction, create
//! or spend, with no per-entry tag. Bit 63 stays clear on every fk. A `ver=2`
//! page is create-only.
//!
//! [`SH_PAGE_FK_CAP`] = 511 is the raw-u64 historical fill. Delta pages hold
//! more when gaps are small (page full when the next uleb does not fit).
//!
//! Chain is **singly linked** first → … → last. Pack8 extent stores the
//! last-page off; the last page header holds extent_base.

use crate::error::StoreError;
use crate::scripthash_layout::SH_ENTRY_LEN;
use crate::scripthash_slabs::{decode_fk_delta_stream_into, encode_fk_delta_stream_into};
use rbitcoin_primitives::{
    le_u16, le_u32, le_u64, read_uleb128, uleb128_len, write_uleb128_into, DisjointBits, Fk,
};

/// Disk page size for SH FK chains (aligned allocations).
pub const SH_PAGE_SIZE: usize = 4096;
/// Bytes before the FK stream in a page (`ver | n_fks | LAST|idx`).
pub const SH_PAGE_HEADER_LEN: usize = 8;
/// Max create_tx_fks that fit in one page after the header (raw-u64 historical).
pub const SH_PAGE_FK_CAP: usize = (SH_PAGE_SIZE - SH_PAGE_HEADER_LEN) / SH_ENTRY_LEN;

/// Bit 63: must be clear on create FKs and body/page offsets.
pub const SH_FLAG_BIT: u64 = 1u64 << 63;

/// Offset of `ver` within a page.
pub const SH_PAGE_OFF_VER: usize = 0;
/// Offset of `n_fks` (u16 LE) within a page.
pub const SH_PAGE_OFF_N_FKS: usize = 1;
/// Offset of packed `LAST | page_index` (u40 LE) within a page.
pub const SH_PAGE_OFF_PACKED: usize = 3;
/// Bit 0 of packed u40: this page is last (`off` is first page index).
pub const SH_PAGE_LAST_BIT: u64 = 1;
/// Schema-17 megakey pages: uleb fk0 + uleb deltas (not raw u64 slots).
pub const SH_PAGE_DELTA_VER: u8 = 1;
/// Schema-19 last-in-extent / chain-last page: header also holds extent_base + extent_n.
pub const SH_PAGE_EXTENT_VER: u8 = 2;
/// Max FKs if every stream byte is a 1-byte uleb (`ver=1` header).
pub const SH_PAGE_STREAM_MAX: usize = SH_PAGE_SIZE - SH_PAGE_HEADER_LEN;
/// Offset of first FK / delta stream within a `ver=1` page.
pub const SH_PAGE_OFF_FKS: usize = SH_PAGE_HEADER_LEN;
/// `ver=2` header: 8 B packed + 8 B extent_base + 4 B extent_n + 4 B reserved.
pub const SH_PAGE_EXTENT_HEADER_LEN: usize = 24;
pub const SH_PAGE_OFF_EXTENT_BASE: usize = 8;
pub const SH_PAGE_OFF_EXTENT_N: usize = 16;
/// `ver=2` reserved u32: total create count for this megakey (`0` = unknown).
pub const SH_PAGE_OFF_EXTENT_CREATES: usize = 20;
/// Max stream bytes on a `ver=2` page.
pub const SH_PAGE_EXTENT_STREAM_MAX: usize = SH_PAGE_SIZE - SH_PAGE_EXTENT_HEADER_LEN;
/// History last page: the list is tx history, not creates alone.
pub const SH_PAGE_HISTORY_VER: u8 = 3;
/// A ver=3 tail cannot be repacked as create-only. The caller has no output
/// sums to write back, so connect and unlink both stop.
pub const SH_HISTORY_REPACK_NEEDS_DELTA: &str =
    "scripthash history extent repack needs a stat delta";
/// A forward append onto a ver=3 tail has no sums to add.
pub const SH_HISTORY_APPEND_NEEDS_DELTA: &str = "scripthash history append needs a stat delta";
/// The removed rows are not a suffix, so a tail rewrite would drop a middle row.
pub const SH_HISTORY_UNLINK_NOT_SUFFIX: &str = "scripthash history unlink is not a suffix";
/// The caller's output delta names rows the suffix plan did not remove.
pub const SH_HISTORY_UNLINK_DELTA_MISMATCH: &str =
    "scripthash history unlink delta does not match the removed rows";
/// `dropped_creates` is larger than the suffix the plan removed.
pub const SH_HISTORY_UNLINK_CREATES: &str =
    "scripthash history unlink create count exceeds the removed rows";
/// `tx_count` (u32 LE). One per history row, not per output.
pub const SH_PAGE_OFF_TX_COUNT: usize = 24;
/// Funded output count (u32 LE).
pub const SH_PAGE_OFF_FUNDED_TXO_COUNT: usize = 28;
/// Funded output sum in sats (i64 LE).
pub const SH_PAGE_OFF_FUNDED_TXO_SUM: usize = 32;
/// Spent output count (u32 LE).
pub const SH_PAGE_OFF_SPENT_TXO_COUNT: usize = 40;
/// Spent output sum in sats (i64 LE).
pub const SH_PAGE_OFF_SPENT_TXO_SUM: usize = 44;
/// UTXO pack word (u64 LE). `0` is no pack.
pub const SH_PAGE_OFF_UTXO_PACK8: usize = 52;
/// Highest create fk covered by the pack (u64 LE).
pub const SH_PAGE_OFF_UTXO_CKPT_FK: usize = 60;
/// Checkpoint height. `u32::MAX` means no checkpoint.
pub const SH_PAGE_OFF_UTXO_CKPT_HEIGHT: usize = 68;
/// Rows in the pack (u32 LE).
pub const SH_PAGE_OFF_UTXO_CKPT_ROWS: usize = 72;
/// Decoded fk count of the pack (u32 LE).
pub const SH_PAGE_OFF_UTXO_CKPT_LEN: usize = 76;
/// Page offset that holds `ckpt_fk`. `0` on an empty checkpoint means none.
pub const SH_PAGE_OFF_UTXO_CKPT_PAGE: usize = 80;
/// `ver=3` header: the 24 B extent prefix, 28 B of chain stats, 36 B checkpoint.
pub const SH_PAGE_HISTORY_HEADER_LEN: usize = 88;
/// Max stream bytes on a `ver=3` page.
pub const SH_PAGE_HISTORY_STREAM_MAX: usize = SH_PAGE_SIZE - SH_PAGE_HISTORY_HEADER_LEN;

/// Chain stats stored in a `ver=3` last-page header.
///
/// `tx_count` is the number of history rows. The funded and spent fields are
/// output totals. [`sh_page_add_stats`] updates those four and leaves
/// `tx_count` alone: a successful [`sh_page_try_append`] already counted the row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShHistoryStats {
    pub tx_count: u32,
    pub funded_txo_count: u32,
    pub funded_txo_sum: i64,
    pub spent_txo_count: u32,
    pub spent_txo_sum: i64,
}

/// Signed change to the four output totals. Row count moves with the fk list.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShStatDelta {
    pub funded_txo_count: i64,
    pub funded_txo_sum: i64,
    pub spent_txo_count: i64,
    pub spent_txo_sum: i64,
}

fn add_count(cur: u32, delta: i64) -> Result<u32, StoreError> {
    let next = i64::from(cur)
        .checked_add(delta)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
    u32::try_from(next).map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))
}

/// Apply `delta` to the four output totals. `tx_count` stays put.
pub fn sh_history_apply(
    stats: &ShHistoryStats,
    delta: &ShStatDelta,
) -> Result<ShHistoryStats, StoreError> {
    Ok(ShHistoryStats {
        tx_count: stats.tx_count,
        funded_txo_count: add_count(stats.funded_txo_count, delta.funded_txo_count)?,
        funded_txo_sum: stats
            .funded_txo_sum
            .checked_add(delta.funded_txo_sum)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?,
        spent_txo_count: add_count(stats.spent_txo_count, delta.spent_txo_count)?,
        spent_txo_sum: stats
            .spent_txo_sum
            .checked_add(delta.spent_txo_sum)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?,
    })
}

#[doc(hidden)]
const _: () = assert!(SH_PAGE_SIZE == 4096);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_HEADER_LEN == 8);
#[doc(hidden)]
const _: () = assert!(SH_ENTRY_LEN == 8);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_FK_CAP == 511);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_OFF_FKS + SH_PAGE_FK_CAP * SH_ENTRY_LEN == SH_PAGE_SIZE);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_EXTENT_HEADER_LEN == 24);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_EXTENT_STREAM_MAX == 4072);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_HISTORY_HEADER_LEN == 88);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_OFF_UTXO_CKPT_PAGE + 8 == SH_PAGE_HISTORY_HEADER_LEN);
#[doc(hidden)]
const _: () = assert!(SH_PAGE_HISTORY_STREAM_MAX == 4008);

/// Require a full 4 KiB page buffer (rejects unaligned / short slices).
#[inline]
pub fn sh_page_as_array(buf: &[u8]) -> Result<&[u8; SH_PAGE_SIZE], StoreError> {
    buf.try_into()
        .map_err(|_| StoreError::Corrupt("scripthash page: buffer must be exactly 4096 bytes"))
}

/// Mutable full-page view (rejects wrong length).
#[inline]
pub fn sh_page_as_array_mut(buf: &mut [u8]) -> Result<&mut [u8; SH_PAGE_SIZE], StoreError> {
    buf.try_into()
        .map_err(|_| StoreError::Corrupt("scripthash page: buffer must be exactly 4096 bytes"))
}

#[doc(hidden)]
pub fn sh_page_write_packed(
    page: &mut [u8; SH_PAGE_SIZE],
    last: bool,
    byte_off: u64,
) -> Result<(), StoreError> {
    if !byte_off.is_multiple_of(SH_PAGE_SIZE as u64) {
        return Err(StoreError::Corrupt("scripthash page off not 4 KiB aligned"));
    }
    let idx = byte_off / SH_PAGE_SIZE as u64;
    if idx >= (1u64 << 39) {
        return Err(StoreError::Corrupt("scripthash page index overflow"));
    }
    let v = DisjointBits::place_above(u64::from(last), idx, 1);
    let b = v.to_le_bytes();
    page[SH_PAGE_OFF_PACKED..SH_PAGE_OFF_PACKED + 5].copy_from_slice(&b[..5]);
    Ok(())
}

#[doc(hidden)]
pub fn sh_page_read_packed(page: &[u8; SH_PAGE_SIZE]) -> Result<(bool, u64), StoreError> {
    let mut b = [0u8; 8];
    b[..5].copy_from_slice(&page[SH_PAGE_OFF_PACKED..SH_PAGE_OFF_PACKED + 5]);
    let v = u64::from_le_bytes(b);
    let last = v & SH_PAGE_LAST_BIT != 0;
    let idx = v >> 1;
    Ok((last, idx * SH_PAGE_SIZE as u64))
}

/// Zero a page buffer and write header (LAST, first=0, n_fks=0).
#[inline]
pub fn sh_page_init_empty(page: &mut [u8; SH_PAGE_SIZE]) {
    let _ = sh_page_as_array_mut(page);
    page.fill(0);
    page[SH_PAGE_OFF_VER] = SH_PAGE_DELTA_VER;
    let _ = sh_page_write_packed(page, true, 0);
}

/// True when this page is the chain tail (`off` is first, not next).
#[inline]
pub fn sh_page_is_last(page: &[u8; SH_PAGE_SIZE]) -> Result<bool, StoreError> {
    Ok(sh_page_read_packed(page)?.0)
}

/// First page byte off when LAST; error if this page is not last.
#[inline]
pub fn sh_page_first_off(page: &[u8; SH_PAGE_SIZE]) -> Result<u64, StoreError> {
    let (last, off) = sh_page_read_packed(page)?;
    if !last {
        return Err(StoreError::Corrupt(
            "scripthash page: first_off on a non-last page",
        ));
    }
    Ok(off)
}

/// Mark LAST with `first_off` (do not follow as next).
#[inline]
pub fn sh_page_set_last(page: &mut [u8; SH_PAGE_SIZE], first_off: u64) -> Result<(), StoreError> {
    sh_page_write_packed(page, true, first_off)
}

/// Next page byte off (0 if this page is LAST).
#[inline]
pub fn sh_page_next(page: &[u8; SH_PAGE_SIZE]) -> Result<u64, StoreError> {
    let (last, off) = sh_page_read_packed(page)?;
    if last {
        Ok(0)
    } else {
        Ok(off)
    }
}

/// Set next page (clears LAST).
#[inline]
pub fn sh_page_set_next(page: &mut [u8; SH_PAGE_SIZE], next_off: u64) -> Result<(), StoreError> {
    sh_page_write_packed(page, false, next_off)
}

#[inline]
#[doc(hidden)]
pub fn sh_page_stream_off(page: &[u8; SH_PAGE_SIZE]) -> usize {
    match page[SH_PAGE_OFF_VER] {
        SH_PAGE_HISTORY_VER => SH_PAGE_HISTORY_HEADER_LEN,
        SH_PAGE_EXTENT_VER => SH_PAGE_EXTENT_HEADER_LEN,
        _ => SH_PAGE_HEADER_LEN,
    }
}

#[inline]
fn sh_page_is_extent_ver(ver: u8) -> bool {
    ver == SH_PAGE_EXTENT_VER || ver == SH_PAGE_HISTORY_VER
}

#[inline]
#[doc(hidden)]
pub fn sh_page_stream_cap(page: &[u8; SH_PAGE_SIZE]) -> usize {
    SH_PAGE_SIZE - sh_page_stream_off(page)
}

/// `(extent_base, extent_n)` when `ver` is 2 or 3; `None` on `ver=1`.
pub fn sh_page_extent(page: &[u8; SH_PAGE_SIZE]) -> Result<Option<(u64, u32)>, StoreError> {
    if !sh_page_is_extent_ver(page[SH_PAGE_OFF_VER]) {
        return Ok(None);
    }
    let base = le_u64!(page, 8);
    let n = le_u32!(page, 16);
    if n == 0 {
        return Err(StoreError::Corrupt("scripthash page: extent_n is 0"));
    }
    if !base.is_multiple_of(SH_PAGE_SIZE as u64) || base == 0 {
        return Err(StoreError::Corrupt(
            "scripthash page: extent_base not 4 KiB aligned",
        ));
    }
    Ok(Some((base, n)))
}

/// Stamp extent fields. A `ver=3` page keeps that version; any other page
/// becomes `ver=2`. Packed next/LAST and a history stats header are unchanged.
pub fn sh_page_set_extent(
    page: &mut [u8; SH_PAGE_SIZE],
    extent_base: u64,
    extent_n: u32,
) -> Result<(), StoreError> {
    if extent_n == 0 {
        return Err(StoreError::Corrupt("scripthash page: extent_n is 0"));
    }
    if !extent_base.is_multiple_of(SH_PAGE_SIZE as u64) || extent_base == 0 {
        return Err(StoreError::Corrupt(
            "scripthash page: extent_base not 4 KiB aligned",
        ));
    }
    if page[SH_PAGE_OFF_VER] != SH_PAGE_HISTORY_VER {
        page[SH_PAGE_OFF_VER] = SH_PAGE_EXTENT_VER;
    }
    page[SH_PAGE_OFF_EXTENT_BASE..SH_PAGE_OFF_EXTENT_BASE + 8]
        .copy_from_slice(&extent_base.to_le_bytes());
    page[SH_PAGE_OFF_EXTENT_N..SH_PAGE_OFF_EXTENT_N + 4].copy_from_slice(&extent_n.to_le_bytes());
    Ok(())
}

pub fn sh_page_extent_creates(page: &[u8; SH_PAGE_SIZE]) -> u32 {
    if !sh_page_is_extent_ver(page[SH_PAGE_OFF_VER]) {
        return 0;
    }
    le_u32!(page, 20)
}

pub fn sh_page_set_extent_creates(page: &mut [u8; SH_PAGE_SIZE], n: u32) {
    if !sh_page_is_extent_ver(page[SH_PAGE_OFF_VER]) {
        return;
    }
    page[SH_PAGE_OFF_EXTENT_CREATES..SH_PAGE_OFF_EXTENT_CREATES + 4]
        .copy_from_slice(&n.to_le_bytes());
}

#[doc(hidden)]
pub fn sh_page_write_stream(page: &mut [u8; SH_PAGE_SIZE], fks: &[u64]) -> Result<(), StoreError> {
    if fks.len() > u16::MAX as usize {
        return Err(StoreError::Corrupt(
            "scripthash page pack: entries exceed page capacity",
        ));
    }
    let off = sh_page_stream_off(page);
    match encode_fk_delta_stream_into(&mut page[off..], fks) {
        Ok(_) => {
            sh_page_set_n_fks(page, fks.len() as u16);
            Ok(())
        }
        Err(StoreError::Corrupt("uleb128 dest short")) => Err(StoreError::Corrupt(
            "scripthash page pack: entries exceed page capacity",
        )),
        Err(e) => Err(e),
    }
}

/// Pack a last-in-extent page from raw create fks.
pub fn sh_page_pack_extent_last_fks(
    page: &mut [u8; SH_PAGE_SIZE],
    fks: &[u64],
    extent_base: u64,
    extent_n: u32,
    next_off: u64,
) -> Result<(), StoreError> {
    sh_page_init_empty(page);
    if next_off == 0 {
        sh_page_set_last(page, extent_base)?;
    } else {
        sh_page_set_next(page, next_off)?;
    }
    sh_page_set_extent(page, extent_base, extent_n)?;
    sh_page_write_stream(page, fks)
}

fn sh_page_read_i64(page: &[u8; SH_PAGE_SIZE], off: usize) -> i64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&page[off..off + 8]);
    i64::from_le_bytes(buf)
}

fn sh_page_write_history_stats(page: &mut [u8; SH_PAGE_SIZE], stats: &ShHistoryStats) {
    page[SH_PAGE_OFF_TX_COUNT..SH_PAGE_OFF_TX_COUNT + 4]
        .copy_from_slice(&stats.tx_count.to_le_bytes());
    page[SH_PAGE_OFF_FUNDED_TXO_COUNT..SH_PAGE_OFF_FUNDED_TXO_COUNT + 4]
        .copy_from_slice(&stats.funded_txo_count.to_le_bytes());
    page[SH_PAGE_OFF_FUNDED_TXO_SUM..SH_PAGE_OFF_FUNDED_TXO_SUM + 8]
        .copy_from_slice(&stats.funded_txo_sum.to_le_bytes());
    page[SH_PAGE_OFF_SPENT_TXO_COUNT..SH_PAGE_OFF_SPENT_TXO_COUNT + 4]
        .copy_from_slice(&stats.spent_txo_count.to_le_bytes());
    page[SH_PAGE_OFF_SPENT_TXO_SUM..SH_PAGE_OFF_SPENT_TXO_SUM + 8]
        .copy_from_slice(&stats.spent_txo_sum.to_le_bytes());
}

fn sh_page_bump_tx_count(page: &mut [u8; SH_PAGE_SIZE]) -> Result<(), StoreError> {
    let Some(mut stats) = sh_page_history_stats(page) else {
        return Ok(());
    };
    stats.tx_count = stats
        .tx_count
        .checked_add(1)
        .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
    sh_page_write_history_stats(page, &stats);
    Ok(())
}

/// Chain stats when `ver=3`. `None` on a create-only page.
pub fn sh_page_history_stats(page: &[u8; SH_PAGE_SIZE]) -> Option<ShHistoryStats> {
    if page[SH_PAGE_OFF_VER] != SH_PAGE_HISTORY_VER {
        return None;
    }
    Some(ShHistoryStats {
        tx_count: le_u32!(page, 24),
        funded_txo_count: le_u32!(page, 28),
        funded_txo_sum: sh_page_read_i64(page, SH_PAGE_OFF_FUNDED_TXO_SUM),
        spent_txo_count: le_u32!(page, 40),
        spent_txo_sum: sh_page_read_i64(page, SH_PAGE_OFF_SPENT_TXO_SUM),
    })
}

/// Stamp `ver=3` and `stats`. A `ver=2` stream is moved from byte 24 to byte 88.
///
/// A stream that does not fit in the shorter history cap leaves the page
/// unchanged. A page that is already `ver=3` keeps its stream and replaces
/// the stats. `tx_count` is whatever `stats` says; this does not add a row.
pub fn sh_page_set_history(
    page: &mut [u8; SH_PAGE_SIZE],
    stats: &ShHistoryStats,
) -> Result<(), StoreError> {
    if page[SH_PAGE_OFF_VER] == SH_PAGE_HISTORY_VER {
        sh_page_write_history_stats(page, stats);
        return Ok(());
    }
    if page[SH_PAGE_OFF_VER] != SH_PAGE_EXTENT_VER {
        return Err(StoreError::Corrupt(
            "scripthash history page requires a ver=2 extent header",
        ));
    }
    let (used, _) = sh_page_stream_tail(page)?;
    if used > SH_PAGE_HISTORY_STREAM_MAX {
        return Err(StoreError::Corrupt(
            "scripthash page pack: entries exceed page capacity",
        ));
    }
    if used > 0 {
        let src = SH_PAGE_EXTENT_HEADER_LEN;
        page.copy_within(src..src + used, SH_PAGE_HISTORY_HEADER_LEN);
    }
    page[SH_PAGE_EXTENT_HEADER_LEN..SH_PAGE_HISTORY_HEADER_LEN].fill(0);
    page[SH_PAGE_OFF_VER] = SH_PAGE_HISTORY_VER;
    sh_page_write_history_stats(page, stats);
    sh_page_write_checkpoint_none(page);
    Ok(())
}

/// Empty checkpoint: no pack, height `u32::MAX`, page word 0.
pub fn sh_page_write_checkpoint_none(page: &mut [u8; SH_PAGE_SIZE]) {
    page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_HISTORY_HEADER_LEN].fill(0);
    page[SH_PAGE_OFF_UTXO_CKPT_HEIGHT..SH_PAGE_OFF_UTXO_CKPT_HEIGHT + 4]
        .copy_from_slice(&u32::MAX.to_le_bytes());
}

/// True when the checkpoint fields are the empty sentinel.
pub fn sh_page_checkpoint_is_none(page: &[u8; SH_PAGE_SIZE]) -> bool {
    le_u64!(page, 52) == 0
        && le_u64!(page, 60) == 0
        && le_u32!(page, 68) == u32::MAX
        && le_u32!(page, 72) == 0
        && le_u32!(page, 76) == 0
        && le_u64!(page, 80) == 0
}

/// Copy a checkpoint onto a new last page.
///
/// A checkpoint that is not empty and still has page word 0 lived on
/// `old_last`. The new page must not keep 0.
pub fn sh_page_carry_checkpoint(
    page: &mut [u8; SH_PAGE_SIZE],
    from: &[u8; SH_PAGE_SIZE],
    old_last: u64,
) {
    if sh_page_checkpoint_is_none(from) {
        sh_page_write_checkpoint_none(page);
        return;
    }
    page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_HISTORY_HEADER_LEN]
        .copy_from_slice(&from[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_HISTORY_HEADER_LEN]);
    if le_u64!(page, 80) == 0 {
        page[SH_PAGE_OFF_UTXO_CKPT_PAGE..SH_PAGE_OFF_UTXO_CKPT_PAGE + 8]
            .copy_from_slice(&old_last.to_le_bytes());
    }
}

/// Stamp a checkpoint onto the last page. `ckpt_page` is 0 when `ckpt_fk`
/// is on this page, and the file offset of the earlier page otherwise.
pub fn sh_page_put_checkpoint(
    page: &mut [u8; SH_PAGE_SIZE],
    pack_word: u64,
    ckpt_fk: u64,
    ckpt_height: u32,
    ckpt_rows: u32,
    ckpt_len: u32,
    ckpt_page: u64,
) {
    page[SH_PAGE_OFF_UTXO_PACK8..SH_PAGE_OFF_UTXO_PACK8 + 8]
        .copy_from_slice(&pack_word.to_le_bytes());
    page[SH_PAGE_OFF_UTXO_CKPT_FK..SH_PAGE_OFF_UTXO_CKPT_FK + 8]
        .copy_from_slice(&ckpt_fk.to_le_bytes());
    page[SH_PAGE_OFF_UTXO_CKPT_HEIGHT..SH_PAGE_OFF_UTXO_CKPT_HEIGHT + 4]
        .copy_from_slice(&ckpt_height.to_le_bytes());
    page[SH_PAGE_OFF_UTXO_CKPT_ROWS..SH_PAGE_OFF_UTXO_CKPT_ROWS + 4]
        .copy_from_slice(&ckpt_rows.to_le_bytes());
    page[SH_PAGE_OFF_UTXO_CKPT_LEN..SH_PAGE_OFF_UTXO_CKPT_LEN + 4]
        .copy_from_slice(&ckpt_len.to_le_bytes());
    page[SH_PAGE_OFF_UTXO_CKPT_PAGE..SH_PAGE_OFF_UTXO_CKPT_PAGE + 8]
        .copy_from_slice(&ckpt_page.to_le_bytes());
}

/// Add funded and spent counts and sums. `delta.tx_count` is ignored.
pub fn sh_page_add_stats(
    page: &mut [u8; SH_PAGE_SIZE],
    delta: &ShHistoryStats,
) -> Result<(), StoreError> {
    let Some(stats) = sh_page_history_stats(page) else {
        return Err(StoreError::Corrupt(
            "scripthash history stats on a non-history page",
        ));
    };
    let next = ShHistoryStats {
        tx_count: stats.tx_count,
        funded_txo_count: stats
            .funded_txo_count
            .checked_add(delta.funded_txo_count)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?,
        funded_txo_sum: stats
            .funded_txo_sum
            .checked_add(delta.funded_txo_sum)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?,
        spent_txo_count: stats
            .spent_txo_count
            .checked_add(delta.spent_txo_count)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?,
        spent_txo_sum: stats
            .spent_txo_sum
            .checked_add(delta.spent_txo_sum)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?,
    };
    sh_page_write_history_stats(page, &next);
    Ok(())
}

/// Apply a signed output-total delta. On overflow the page is unchanged.
pub fn sh_page_apply_delta(
    page: &mut [u8; SH_PAGE_SIZE],
    delta: &ShStatDelta,
) -> Result<(), StoreError> {
    let Some(stats) = sh_page_history_stats(page) else {
        return Err(StoreError::Corrupt(
            "scripthash history stats on a non-history page",
        ));
    };
    let next = sh_history_apply(&stats, delta)?;
    sh_page_write_history_stats(page, &next);
    Ok(())
}

/// Pack a history last page. On error `page` is left unchanged.
pub fn sh_page_pack_history_last_fks(
    page: &mut [u8; SH_PAGE_SIZE],
    fks: &[u64],
    extent_base: u64,
    extent_n: u32,
    next_off: u64,
    stats: &ShHistoryStats,
) -> Result<(), StoreError> {
    let mut scratch = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut scratch, fks, extent_base, extent_n, next_off)?;
    sh_page_set_history(&mut scratch, stats)?;
    *page = scratch;
    Ok(())
}

/// Number of FKs stored in this page.
#[inline]
pub fn sh_page_n_fks(page: &[u8; SH_PAGE_SIZE]) -> Result<u16, StoreError> {
    let n = le_u16!(page, 1);
    if n as usize > sh_page_stream_cap(page) {
        return Err(StoreError::Corrupt("scripthash page n_fks > capacity"));
    }
    Ok(n)
}

#[doc(hidden)]
pub fn sh_page_require_delta(page: &[u8; SH_PAGE_SIZE]) -> Result<(), StoreError> {
    let ver = page[SH_PAGE_OFF_VER];
    let n = sh_page_n_fks(page)?;
    if ver == SH_PAGE_DELTA_VER || sh_page_is_extent_ver(ver) {
        return Ok(());
    }
    if ver == 0 && n == 0 {
        return Ok(());
    }
    Err(StoreError::Corrupt(
        "scripthash page leftover raw-u64; rematerialize",
    ))
}

#[doc(hidden)]
pub fn sh_page_stream(page: &[u8; SH_PAGE_SIZE]) -> &[u8] {
    &page[sh_page_stream_off(page)..]
}

#[doc(hidden)]
pub fn sh_page_stream_tail(page: &[u8; SH_PAGE_SIZE]) -> Result<(usize, Option<Fk>), StoreError> {
    sh_page_require_delta(page)?;
    let n = sh_page_n_fks(page)? as usize;
    if n == 0 {
        return Ok((0, None));
    }
    let buf = sh_page_stream(page);
    let cap = sh_page_stream_cap(page);
    let mut off = 0usize;
    let (first, used) = read_uleb128(buf.get(off..).unwrap_or(&[]))?;
    if first == 0 {
        return Err(StoreError::Corrupt("scripthash fk stream null first fk"));
    }
    if first & SH_FLAG_BIT != 0 {
        return Err(StoreError::Corrupt("scripthash fk stream flag bit set"));
    }
    off += used;
    if off > cap {
        return Err(StoreError::Corrupt("scripthash page stream overrun"));
    }
    let mut last = first;
    for _ in 1..n {
        let (d, used) = read_uleb128(buf.get(off..).unwrap_or(&[]))?;
        off += used;
        if off > cap {
            return Err(StoreError::Corrupt("scripthash page stream overrun"));
        }
        if d == 0 {
            return Err(StoreError::Corrupt(
                "invariant: scripthash fk stream zero delta",
            ));
        }
        last = last
            .checked_add(d)
            .ok_or(StoreError::Corrupt("scripthash fk stream delta overflow"))?;
        if last & SH_FLAG_BIT != 0 {
            return Err(StoreError::Corrupt("scripthash fk stream flag bit set"));
        }
    }
    Ok((off, Some(Fk(last))))
}

#[inline]
#[doc(hidden)]
pub fn sh_page_set_n_fks(page: &mut [u8; SH_PAGE_SIZE], n: u16) {
    page[SH_PAGE_OFF_N_FKS..SH_PAGE_OFF_N_FKS + 2].copy_from_slice(&n.to_le_bytes());
}

/// Append page FKs onto `out` (**strictly increasing** create_tx_fk).
pub fn sh_page_entries_into(
    page: &[u8; SH_PAGE_SIZE],
    out: &mut Vec<Fk>,
) -> Result<(), StoreError> {
    sh_page_require_delta(page)?;
    let n = sh_page_n_fks(page)? as usize;
    decode_fk_delta_stream_into(sh_page_stream(page), n, out)
}

/// Entries currently stored in the page (**strictly increasing** create_tx_fk).
#[cfg(debug_assertions)]
pub fn sh_page_entries(page: &[u8; SH_PAGE_SIZE]) -> Result<Vec<Fk>, StoreError> {
    let mut out = Vec::new();
    sh_page_entries_into(page, &mut out)?;
    Ok(out)
}

/// Last create_tx_fk on this page (`None` if empty).
#[inline]
pub fn sh_page_last_fk(page: &[u8; SH_PAGE_SIZE]) -> Result<Option<Fk>, StoreError> {
    Ok(sh_page_stream_tail(page)?.1)
}

/// Split strictly increasing FKs into page-sized delta-stream chunks.
///
/// Intermediate pages use [`SH_PAGE_STREAM_MAX`] (`ver=1`). The last chunk is
/// sized for [`SH_PAGE_EXTENT_STREAM_MAX`] so `ver=2` extent packing cannot
/// overflow the 16 B extra header.
pub fn sh_page_chunk_ranges(fks: &[Fk]) -> Result<Vec<(usize, usize)>, StoreError> {
    chunk_ranges_last_cap(fks, SH_PAGE_EXTENT_STREAM_MAX)
}

/// Like [`sh_page_chunk_ranges`], but the last chunk fits a `ver=3` header.
pub fn sh_page_chunk_ranges_history(fks: &[Fk]) -> Result<Vec<(usize, usize)>, StoreError> {
    chunk_ranges_last_cap(fks, SH_PAGE_HISTORY_STREAM_MAX)
}

fn chunk_ranges_last_cap(fks: &[Fk], last_cap: usize) -> Result<Vec<(usize, usize)>, StoreError> {
    if fks.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut used = 0usize;
    for (i, fk) in fks.iter().enumerate() {
        let add = if i == start {
            uleb128_len(fk.0)
        } else {
            let d = fk.0.saturating_sub(fks[i - 1].0);
            uleb128_len(d)
        };
        if i > start && used + add > SH_PAGE_STREAM_MAX {
            out.push((start, i));
            start = i;
            used = uleb128_len(fk.0);
        } else {
            used += add;
        }
    }
    out.push((start, fks.len()));
    split_last_chunk(fks, &mut out, last_cap);
    Ok(out)
}

#[doc(hidden)]
pub fn split_last_chunk_for_extent(fks: &[Fk], chunks: &mut Vec<(usize, usize)>) {
    split_last_chunk(fks, chunks, SH_PAGE_EXTENT_STREAM_MAX);
}

fn split_last_chunk(fks: &[Fk], chunks: &mut Vec<(usize, usize)>, cap: usize) {
    loop {
        let Some(&(start, end)) = chunks.last() else {
            return;
        };
        if start >= end {
            return;
        }
        let mut used = 0usize;
        let mut split = end;
        for i in start..end {
            let add = if i == start {
                uleb128_len(fks[i].0)
            } else {
                uleb128_len(fks[i].0.saturating_sub(fks[i - 1].0))
            };
            if i > start && used + add > cap {
                split = i;
                break;
            }
            used += add;
        }
        if split == end {
            return;
        }
        chunks.pop();
        chunks.push((start, split));
        chunks.push((split, end));
    }
}

/// Pack a `ver=1` page from raw create fks.
pub fn sh_page_pack_fks(
    page: &mut [u8; SH_PAGE_SIZE],
    fks: &[u64],
    next_off: u64,
) -> Result<(), StoreError> {
    sh_page_init_empty(page);
    if next_off == 0 {
        sh_page_set_last(page, 0)?;
    } else {
        sh_page_set_next(page, next_off)?;
    }
    sh_page_write_stream(page, fks)
}

/// Append one create FK to the page. Returns `Ok(true)` if appended, `Ok(false)` if full.
///
/// Requires `fk` **strictly greater** than the page's last FK when non-empty
/// (sorted page chain invariant). Equal/lower is a pack/encode bug — durable
/// re-queue of lower FKs is filtered **before** append by table writers.
pub fn sh_page_try_append(page: &mut [u8; SH_PAGE_SIZE], fk: Fk) -> Result<bool, StoreError> {
    if fk.is_null() {
        return Err(StoreError::InvalidFk);
    }
    if fk.0 & SH_FLAG_BIT != 0 {
        return Err(StoreError::Corrupt(
            "scripthash: create_fk must have bit63 clear",
        ));
    }
    let (used, last) = sh_page_stream_tail(page)?;
    let n = sh_page_n_fks(page)? as usize;
    let delta = match last {
        None => fk.0,
        Some(prev) => {
            if fk.0 <= prev.0 {
                return Err(StoreError::Corrupt(
                    "invariant: scripthash page append create_fk not strictly increasing",
                ));
            }
            fk.0 - prev.0
        }
    };
    let add = uleb128_len(delta);
    if used + add > sh_page_stream_cap(page) {
        return Ok(false);
    }
    if page[SH_PAGE_OFF_VER] == SH_PAGE_HISTORY_VER {
        let tx_count = sh_page_history_stats(page).map(|stats| stats.tx_count);
        if tx_count.is_none_or(|count| count.checked_add(1).is_none()) {
            return Err(StoreError::Corrupt("scripthash history stat overflow"));
        }
    }
    let mut tmp = [0u8; 10];
    let wrote = write_uleb128_into(&mut tmp, delta)?;
    debug_assert_eq!(wrote, add);
    let off = sh_page_stream_off(page) + used;
    page[off..off + wrote].copy_from_slice(&tmp[..wrote]);
    if page[SH_PAGE_OFF_VER] == SH_PAGE_HISTORY_VER {
        sh_page_bump_tx_count(page)?;
    } else if page[SH_PAGE_OFF_VER] != SH_PAGE_EXTENT_VER {
        page[SH_PAGE_OFF_VER] = SH_PAGE_DELTA_VER;
    }
    sh_page_set_n_fks(page, (n + 1) as u16);
    Ok(true)
}

/// Decode next-off and append page FKs onto `out` (rejects len ≠ 4096).
pub fn sh_page_decode_slice_into(buf: &[u8], out: &mut Vec<Fk>) -> Result<u64, StoreError> {
    let page = sh_page_as_array(buf)?;
    let next = sh_page_next(page)?;
    sh_page_entries_into(page, out)?;
    Ok(next)
}

/// Decode page fields from an arbitrary slice (rejects len ≠ 4096).
#[cfg(debug_assertions)]
pub fn sh_page_decode_slice(buf: &[u8]) -> Result<(u64, Vec<Fk>), StoreError> {
    let page = sh_page_as_array(buf)?;
    Ok((sh_page_next(page)?, sh_page_entries(page)?))
}
