//! Header navigation, locators, height lookup, confirmed-read pin.

use super::*;
#[cfg(debug_assertions)]
use std::cell::{Cell, RefCell};

#[cfg(debug_assertions)]
type HeightHitHook = Box<dyn FnOnce(&Query)>;

#[cfg(debug_assertions)]
thread_local! {
    static HEIGHT_INDEX_LOCK_HELD: Cell<bool> = const { Cell::new(false) };
    static INDEX_IO_UNDER_LOCK: Cell<u64> = const { Cell::new(0) };
    static FORGET_HEIGHT_ON: Cell<u32> = const { Cell::new(0) };
    static HEIGHT_CALLS: Cell<u32> = const { Cell::new(0) };
    static AFTER_HEIGHT_OF_HASH_HIT: RefCell<Option<HeightHitHook>> = const { RefCell::new(None) };
    static BEFORE_STILL_LIVE: RefCell<Option<HeightHitHook>> = const { RefCell::new(None) };
    static AFTER_OFFSET_SPAN_OPEN: RefCell<Option<HeightHitHook>> = const { RefCell::new(None) };
}

/// Run `f` once right before the next [`ChainView::still_live`] on this
/// thread reads the chain.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn before_next_still_live(f: impl FnOnce(&Query) + 'static) {
    BEFORE_STILL_LIVE.with(|slot| *slot.borrow_mut() = Some(Box::new(f)));
}

/// Run `f` once right after the next page by offset on this thread opened its
/// list, before it reads a page.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn after_next_offset_span_open(f: impl FnOnce(&Query) + 'static) {
    AFTER_OFFSET_SPAN_OPEN.with(|slot| *slot.borrow_mut() = Some(Box::new(f)));
}

#[cfg(debug_assertions)]
pub(crate) fn fire_after_offset_span_open(query: &Query) {
    if let Some(f) = AFTER_OFFSET_SPAN_OPEN.with(|slot| slot.borrow_mut().take()) {
        f(query);
    }
}

/// Run `f` once right before the next `height_of_hash` hit on this thread
/// returns `Some(height)`.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn after_next_height_of_hash_hit(f: impl FnOnce(&Query) + 'static) {
    AFTER_HEIGHT_OF_HASH_HIT.with(|slot| *slot.borrow_mut() = Some(Box::new(f)));
}

#[cfg(debug_assertions)]
fn fire_after_height_of_hash_hit(query: &Query) {
    if let Some(f) = AFTER_HEIGHT_OF_HASH_HIT.with(|slot| slot.borrow_mut().take()) {
        f(query);
    }
}

/// The `n`th `height_of_hash` on this thread returns `Ok(None)`. `n` is 1-based.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn forget_height_of_hash_on_call(n: u32) {
    HEIGHT_CALLS.with(|slot| slot.set(0));
    FORGET_HEIGHT_ON.with(|slot| slot.set(n));
}

#[cfg(debug_assertions)]
fn forget_this_height_call() -> bool {
    let armed = FORGET_HEIGHT_ON.with(|slot| slot.get());
    if armed == 0 {
        return false;
    }
    let seen = HEIGHT_CALLS.with(|slot| {
        let n = slot.get().saturating_add(1);
        slot.set(n);
        n
    });
    if seen == armed {
        FORGET_HEIGHT_ON.with(|slot| slot.set(0));
        true
    } else {
        false
    }
}

#[cfg(debug_assertions)]
pub fn reset_index_io_under_lock() {
    INDEX_IO_UNDER_LOCK.with(|slot| slot.set(0));
}

#[cfg(debug_assertions)]
pub fn index_io_under_lock() -> u64 {
    INDEX_IO_UNDER_LOCK.with(|slot| slot.get())
}

#[cfg(debug_assertions)]
#[doc(hidden)]
pub struct IndexLockFlag;

#[cfg(debug_assertions)]
impl IndexLockFlag {
    #[doc(hidden)]
    pub fn enter() -> Self {
        HEIGHT_INDEX_LOCK_HELD.with(|held| held.set(true));
        Self
    }
}

#[cfg(debug_assertions)]
impl Drop for IndexLockFlag {
    fn drop(&mut self) {
        HEIGHT_INDEX_LOCK_HELD.with(|held| held.set(false));
    }
}

#[doc(hidden)]
pub enum HeightIndexPlan {
    Current,
    Shrink { prev: u32 },
    Extend { prev: Option<u32> },
}

#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn note_header_io_under_index_lock() {
    if HEIGHT_INDEX_LOCK_HELD.with(|held| held.get()) {
        INDEX_IO_UNDER_LOCK.with(|slot| slot.set(slot.get().saturating_add(1)));
    }
}

#[cfg(debug_assertions)]
thread_local! {
    static HEADER_LOOKUP_N: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Header-store lookups on this thread.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn header_lookup_count() -> u64 {
    HEADER_LOOKUP_N.with(|c| c.get())
}

#[cfg(debug_assertions)]
pub(crate) fn note_header_lookup() {
    HEADER_LOOKUP_N.with(|c| c.set(c.get().saturating_add(1)));
}

#[cfg(not(debug_assertions))]
#[inline]
pub(crate) fn note_header_lookup() {}

/// Published best-chain prefix a confirmed-tx read was built against.
///
/// `still_live` is true while `confirmed[height]` is still this `header_fk`.
/// Tip **extension** leaves a shorter pin live (prefix-stable). Disconnect or
/// same-height replace of that height does not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainView {
    pub height: Height,
    pub hash: [u8; 32],
    pub header_fk: Fk,
}

impl ChainView {
    pub fn still_live(&self, query: &Query) -> Result<bool, QueryError> {
        #[cfg(debug_assertions)]
        if let Some(f) = BEFORE_STILL_LIVE.with(|slot| slot.borrow_mut().take()) {
            f(query);
        }
        match query.store.confirmed.get(self.height)? {
            Some(fk) if fk == self.header_fk => Ok(true),
            _ => Ok(false),
        }
    }
}

/// Published tip paired with disconnect and UTXO-publish generations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtxoView {
    pub chain: ChainView,
    reorg_gen: u64,
    utxo_stamp: u64,
}

/// Result of sampling a consistent confirmed UTXO view at the current tip.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UtxoViewSample {
    Empty,
    Ready(UtxoView),
    Busy,
    AnnotationsPending,
}

impl UtxoView {
    /// True while the tip, confirmed header, disconnect generation, and UTXO
    /// publish stamp are all unchanged.
    pub fn still_current(&self, query: &Query) -> Result<bool, QueryError> {
        Ok(self.chain.still_live(query)?
            && query.tip_height() == Some(self.chain.height)
            && query.store.spend_reorg_generation() == self.reorg_gen
            && query.store.utxo_view_stamp() == Some(self.utxo_stamp))
    }
}

/// Which published prefix a confirmed-tx read pins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChainViewKind {
    Tip,
    ScriptHash,
}

impl Query {
    /// Capture the current tip and its UTXO consistency stamps without locking.
    pub fn sample_utxo_view(&self) -> Result<UtxoViewSample, QueryError> {
        let reorg_gen = self.store.spend_reorg_generation();
        let Some(utxo_stamp) = self.store.utxo_view_stamp() else {
            return Ok(UtxoViewSample::Busy);
        };
        let Some(height) = self.tip_height() else {
            return Ok(UtxoViewSample::Empty);
        };
        let Some((header_fk, rec)) = self.header_at_height(height)? else {
            return Ok(UtxoViewSample::Busy);
        };
        if self
            .store
            .spend_annotate_pending()
            .is_some_and(|pending| pending <= height.0)
        {
            return Ok(UtxoViewSample::AnnotationsPending);
        }
        if self.tx_index_enabled() && !self.head_covers_fence() {
            return Ok(UtxoViewSample::Busy);
        }
        Ok(UtxoViewSample::Ready(UtxoView {
            chain: ChainView {
                height,
                hash: rec.hash,
                header_fk,
            },
            reorg_gen,
            utxo_stamp,
        }))
    }

    /// Capture the published tip as a [`ChainView`], or `None` if the chain is empty.
    pub fn pin_chain_view(&self) -> Result<Option<ChainView>, QueryError> {
        let Some(height) = self.tip_height() else {
            return Ok(None);
        };
        let Some((_, rec)) = self.header_at_height(height)? else {
            return Ok(None);
        };
        self.pin_chain_view_at(&rec.hash)
    }

    /// Pin the last height SH can serve: durable watermark plus pending
    /// write-behind records (RAM). Pending fills the gap to live tip so
    /// mempool can drop confirmed txs without them vanishing from SH reads.
    /// `None` until the first enqueue or apply.
    pub fn pin_sh_chain_view(&self) -> Result<Option<ChainView>, QueryError> {
        let Some(h) = self.sh_visible_through_height() else {
            return Ok(None);
        };
        let Some((_, rec)) = self.header_at_height(Height(h))? else {
            return Ok(None);
        };
        self.pin_chain_view_at(&rec.hash)
    }

    /// As-of pin for SH reads: best-chain `hash` at or behind the visible SH
    /// height (durable + pending). Ahead of that is `None`.
    pub fn pin_sh_chain_view_at(&self, hash: &[u8; 32]) -> Result<Option<ChainView>, QueryError> {
        let Some(view) = self.pin_chain_view_at(hash)? else {
            return Ok(None);
        };
        let Some(max_h) = self.sh_visible_through_height() else {
            return Ok(None);
        };
        if view.height.0 > max_h {
            return Ok(None);
        }
        Ok(Some(view))
    }

    /// Pin live tip, visible SH, or a still-live ancestor (`asof`).
    pub fn pin_view(
        &self,
        kind: ChainViewKind,
        asof: Option<&[u8; 32]>,
    ) -> Result<Option<ChainView>, QueryError> {
        match (kind, asof) {
            (ChainViewKind::Tip, None) => self.pin_chain_view(),
            (ChainViewKind::Tip, Some(h)) => self.pin_chain_view_at(h),
            (ChainViewKind::ScriptHash, None) => self.pin_sh_chain_view(),
            (ChainViewKind::ScriptHash, Some(h)) => self.pin_sh_chain_view_at(h),
        }
    }

    /// Confirmed heights strictly above the SH watermark (`0` when caught up).
    pub fn sh_lag_heights(&self) -> u32 {
        match (self.tip_height(), self.sh_indexed_through_height()) {
            (None, _) => 0,
            (Some(tip), None) => tip.0.saturating_add(1),
            (Some(tip), Some(through)) => tip.0.saturating_sub(through),
        }
    }

    /// Pin a **best-chain** header hash (tip or buried) and return its
    /// [`ChainView`] and [`HeaderRecord`]. `None` if it is not
    /// `confirmed[height]` (unknown, archive-only orphan, or disconnected).
    pub fn pin_active_header(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<(ChainView, HeaderRecord)>, QueryError> {
        let Some(height) = self.height_of_hash(hash)? else {
            return Ok(None);
        };
        let Some(header_fk) = self.store.confirmed.get(height)? else {
            return Ok(None);
        };
        let rec = self.store.get_header(header_fk)?;
        if rec.hash != *hash {
            return Ok(None);
        }
        Ok(Some((
            ChainView {
                height,
                hash: rec.hash,
                header_fk,
            },
            rec,
        )))
    }

    /// Pin a **best-chain** header hash (tip or buried). `None` if it is not
    /// `confirmed[height]` (unknown, archive-only orphan, or disconnected).
    pub fn pin_chain_view_at(&self, hash: &[u8; 32]) -> Result<Option<ChainView>, QueryError> {
        Ok(self.pin_active_header(hash)?.map(|(view, _)| view))
    }
}

/// Confirmed header hash at the BIP34 height, remembered for this process.
#[derive(Clone, Copy)]
pub struct Bip34AncestorNote {
    pub height: u32,
    pub hash: Option<bitcoin::BlockHash>,
}

impl Query {
    /// Header at `height` on the confirmed chain. The first call reads the
    /// store. Later calls reuse that hash until the block at `height` is
    /// disconnected. A read error is not remembered.
    pub fn confirmed_bip34_ancestor(&self, height: u32) -> Option<bitcoin::BlockHash> {
        if let Some(note) = *self.bip34_ancestor.lock().expect("bip34 ancestor") {
            return note.hash;
        }
        let found = match self.header_at_height(Height(height)) {
            Ok(row) => row.map(|(_, rec)| bitcoin::BlockHash::from_byte_array(rec.hash)),
            Err(_) => return None,
        };
        self.remember_bip34_ancestor(height, found);
        found
    }

    pub fn remember_bip34_ancestor(&self, height: u32, hash: Option<bitcoin::BlockHash>) {
        *self.bip34_ancestor.lock().expect("bip34 ancestor") =
            Some(Bip34AncestorNote { height, hash });
    }

    /// Drop the remembered header when `disconnected` is that block or below it.
    /// A reorg above it leaves the ancestor in place.
    pub fn forget_bip34_ancestor_if_reorged(&self, disconnected: u32) {
        let mut slot = self.bip34_ancestor.lock().expect("bip34 ancestor");
        if slot.is_some_and(|note| disconnected <= note.height) {
            *slot = None;
        }
    }

    #[cfg(debug_assertions)]
    pub fn clear_bip34_ancestor(&self) {
        *self.bip34_ancestor.lock().expect("bip34 ancestor") = None;
    }
}

/// `confirmed` around one height. See [`Query::slots_around`].
pub struct SlotsAround {
    /// `confirmed[height]`.
    pub at: Option<Fk>,
    /// The header at `height + 1`.
    pub next: Option<HeaderRecord>,
    pub tip: Option<Height>,
}

impl Query {
    /// What an answer about the block at `height` reads last.
    /// `confirmed[height]`, the header at `height + 1`, and the tip come from
    /// one sample of `confirmed`, so a reorg cannot pair this slot or the
    /// next block with another tip.
    pub fn slots_around(&self, height: Height) -> Result<SlotsAround, QueryError> {
        #[cfg(all(debug_assertions, feature = "testutil"))]
        if self
            .header_read_cancel
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(StoreError::Cancelled("header read"));
        }
        note_header_lookup();
        #[cfg(debug_assertions)]
        note_header_io_under_index_lock();
        let ([at, next], tip) = self
            .store
            .confirmed
            .get_pair_with_tip([height, Height(height.0 + 1)])?;
        let next = next.map(|fk| self.store.get_header(fk)).transpose()?;
        Ok(SlotsAround { at, next, tip })
    }

    /// The best chain's headers at two heights, from one sample of
    /// `confirmed`, so both are from one chain.
    pub(crate) fn headers_at_heights(
        &self,
        heights: [Height; 2],
    ) -> Result<[Option<HeaderRecord>; 2], QueryError> {
        note_header_lookup();
        let ([a, b], _) = self.store.confirmed.get_pair_with_tip(heights)?;
        Ok([
            a.map(|fk| self.store.get_header(fk)).transpose()?,
            b.map(|fk| self.store.get_header(fk)).transpose()?,
        ])
    }

    pub fn header_at_height(
        &self,
        height: Height,
    ) -> Result<Option<(Fk, HeaderRecord)>, QueryError> {
        #[cfg(all(debug_assertions, feature = "testutil"))]
        if crate::header_read_failed_height(height.0) {
            return Err(StoreError::io(
                self.store.path().join("header.body"),
                std::io::Error::other("header read"),
            ));
        }
        // One-shot armed by tests. The IBD stop flag must not fail later reads.
        #[cfg(all(debug_assertions, feature = "testutil"))]
        if self
            .header_read_cancel
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(StoreError::Cancelled("header read"));
        }
        note_header_lookup();
        #[cfg(debug_assertions)]
        note_header_io_under_index_lock();
        match self.store.confirmed.get(height)? {
            None => Ok(None),
            Some(fk) => Ok(Some((fk, self.store.get_header(fk)?))),
        }
    }

    /// Best-chain height of a header hash, if it is **confirmed** on the tip chain.
    ///
    /// Archive may contain orphan header rows (partial connect failures). Those are
    /// not reported here — only hashes reachable as `confirmed[height]`.
    ///
    /// Uses an in-process `hash → height` map (~74 MiB at a ~962k tip). Any
    /// tip extend/shrink is incremental; a full `0..=tip` walk runs only on
    /// open or after [`Self::invalidate_height_by_hash_index`].
    ///
    /// A lagging index does not read headers and does not extend itself.
    /// Hashes at or below the indexed tip still count. Anything the index
    /// has not recorded is a miss.
    pub fn published_height_of_hash(&self, hash: &[u8; 32]) -> Option<Height> {
        let live = self.tip_height()?.0;
        self.read_height_index(|index| {
            let height = index.map.get(hash).copied()?;
            // A disconnect lowers the store tip before it shrinks the index.
            // Heights at or below both tips are still connected.
            (height <= index.tip?.min(live)).then_some(Height(height))
        })
    }

    /// Stored body on the active chain or disconnected by this process.
    ///
    /// An archived span alone does not prove a successful connection. A
    /// restart forgets disconnected membership, so reopened stale bodies
    /// are not admitted by this read contract.
    pub fn connected_block_header(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<(Fk, HeaderRecord)>, QueryError> {
        let Some((fk, rec)) = self.get_header_by_hash(hash)? else {
            return Ok(None);
        };
        if self.store.header_txs.get_range(fk)?.is_none() {
            return Ok(None);
        }
        if self.confirmed_height_of_hash(hash)?.is_none() && !self.was_disconnected(hash) {
            return Ok(None);
        }
        Ok(Some((fk, rec)))
    }

    pub fn height_of_hash(&self, hash: &[u8; 32]) -> Result<Option<Height>, QueryError> {
        #[cfg(debug_assertions)]
        if forget_this_height_call() {
            return Ok(None);
        }
        let Some(tip) = self.tip_height() else {
            return Ok(None);
        };
        let hit = if let Some(indexed) = self.indexed_height(hash, tip.0) {
            indexed
        } else if self.get_header_by_hash(hash)?.is_none() {
            None
        } else {
            self.ensure_height_by_hash_index(tip)?;
            self.read_height_index(|index| index.map.get(hash).copied().map(Height))
        };
        #[cfg(debug_assertions)]
        if hit.is_some() {
            fire_after_height_of_hash_hit(self);
        }
        Ok(hit)
    }

    /// Active-chain height of a hash already loaded from the header archive.
    ///
    /// Skips the extra header read in [`Self::height_of_hash`]. An ancestry
    /// walk then costs one `prev_fk` read per step plus this index.
    pub fn confirmed_height_of_hash(&self, hash: &[u8; 32]) -> Result<Option<Height>, QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(None);
        };
        self.ensure_height_by_hash_index(tip)?;
        Ok(self.read_height_index(|index| index.map.get(hash).copied().map(Height)))
    }

    /// Ensure height index matches `tip`.
    ///
    /// Incremental for any `new_tip ≠ prev_tip`. Full walk only when the map
    /// is empty (`g.tip == None`). A walk that misses a height **above** the
    /// live published tip (stale snapshot / concurrent disconnect) retries
    /// the live tip. A miss **at or below** the live tip is Corrupt.
    pub fn ensure_height_by_hash_index(&self, tip: Height) -> Result<(), QueryError> {
        match self.ensure_height_by_hash_index_once(tip)? {
            None => Ok(()),
            Some(live) => self.ensure_height_by_hash_index_once(live).map(|_| ()),
        }
    }

    #[doc(hidden)]
    pub fn ensure_height_by_hash_index_once(
        &self,
        tip: Height,
    ) -> Result<Option<Height>, QueryError> {
        let plan = self.read_height_index(|index| {
            if index.tip == Some(tip.0) {
                HeightIndexPlan::Current
            } else if let Some(prev) = index.tip {
                if tip.0 < prev {
                    HeightIndexPlan::Shrink { prev }
                } else {
                    HeightIndexPlan::Extend { prev: Some(prev) }
                }
            } else {
                HeightIndexPlan::Extend { prev: None }
            }
        });
        match plan {
            HeightIndexPlan::Current => Ok(None),
            HeightIndexPlan::Shrink { prev } => {
                if self.shrink_height_index(tip.0, prev) {
                    Ok(None)
                } else {
                    Ok(self.tip_height())
                }
            }
            HeightIndexPlan::Extend { prev } => self.extend_index_from_headers(tip, prev),
        }
    }

    /// Same cadence as spend-annotation replay and tip revalidate.
    #[doc(hidden)]
    pub const HEIGHT_INDEX_STATUS_MS: u128 = 10_000;

    #[doc(hidden)]
    pub fn extend_index_from_headers(
        &self,
        tip: Height,
        prev: Option<u32>,
    ) -> Result<Option<Height>, QueryError> {
        let gen = self
            .disconnect_gen
            .load(std::sync::atomic::Ordering::Acquire);
        let start = prev.map(|height| height.saturating_add(1)).unwrap_or(0);
        let full = prev.is_none();
        let total = u64::from(tip.0.saturating_sub(start)) + 1;
        let started = std::time::Instant::now();
        if full {
            rbitcoin_log::info!("query: height index {start}..={} ({total} headers)", tip.0);
        }
        let mut rows = Vec::with_capacity((tip.0 - start) as usize + 1);
        let mut logged_at = started;
        for height in start..=tip.0 {
            let Some((_, rec)) = self.header_at_height(Height(height))? else {
                return self.stale_or_missing(height);
            };
            rows.push((rec.hash, height));
            if full && logged_at.elapsed().as_millis() >= Self::HEIGHT_INDEX_STATUS_MS {
                rbitcoin_log::info!("query: height index {}/{total} height={height}", rows.len());
                logged_at = std::time::Instant::now();
            }
        }
        if self.extend_height_index(&rows, tip.0, prev, full, gen) {
            if full {
                rbitcoin_log::info!(
                    "query: height index done headers={} ms={}",
                    rows.len(),
                    started.elapsed().as_millis()
                );
            }
            if prev.is_none() {
                crate::note_confirm(&self.confirm_stats().height_index_full_n, 1);
                crate::note_confirm(
                    &self.confirm_stats().height_index_full_headers,
                    rows.len() as u64,
                );
            } else {
                crate::note_confirm(
                    &self.confirm_stats().height_index_delta_n,
                    rows.len() as u64,
                );
            }
            Ok(None)
        } else {
            Ok(self.tip_height())
        }
    }

    #[doc(hidden)]
    pub fn indexed_height(&self, hash: &[u8; 32], tip: u32) -> Option<Option<Height>> {
        self.read_height_index(|index| {
            if index.tip == Some(tip) {
                Some(index.map.get(hash).copied().map(Height))
            } else {
                None
            }
        })
    }

    pub fn with_height_index<R>(&self, f: impl FnOnce(&mut HeightByHashIndex) -> R) -> R {
        #[cfg(debug_assertions)]
        let _held = IndexLockFlag::enter();
        let mut index = self
            .height_by_hash
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        f(&mut index)
    }

    /// Shared read of the height index. `has_block` and assign read it per
    /// hash, so lookups must not serialize on each other.
    pub fn read_height_index<R>(&self, f: impl FnOnce(&HeightByHashIndex) -> R) -> R {
        #[cfg(debug_assertions)]
        let _held = IndexLockFlag::enter();
        let index = self
            .height_by_hash
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        f(&index)
    }

    /// Index `rows` through `new_tip`. `gen` is `disconnect_gen` from before
    /// the rows were read.
    pub fn extend_height_index(
        &self,
        rows: &[([u8; 32], u32)],
        new_tip: u32,
        expected: Option<u32>,
        clear: bool,
        gen: u64,
    ) -> bool {
        self.with_height_index(|index| {
            // A disconnect can finish while this extend was reading headers.
            // The index tip does not move on that disconnect, so the expected
            // check alone would commit a height the store has already left.
            // The tip can also be back at that height with another block, and
            // only `gen` shows that.
            let live_tip = self.tip_height().map(|h| h.0);
            if live_tip.is_none_or(|tip| tip < new_tip) {
                return false;
            }
            if self
                .disconnect_gen
                .load(std::sync::atomic::Ordering::Acquire)
                != gen
            {
                return false;
            }
            if index.tip == Some(new_tip) {
                return true;
            }
            if index.tip != expected {
                return false;
            }
            if clear {
                index.map.clear();
            }
            index.map.reserve(rows.len());
            for (hash, height) in rows {
                index.map.insert(*hash, *height);
            }
            index.tip = Some(new_tip);
            true
        })
    }

    #[doc(hidden)]
    pub fn shrink_height_index(&self, new_tip: u32, expected: u32) -> bool {
        self.with_height_index(|index| {
            if index.tip == Some(new_tip) {
                return true;
            }
            if index.tip != Some(expected) {
                return false;
            }
            let before = index.map.len() as u64;
            index.map.retain(|_, height| *height <= new_tip);
            crate::note_confirm(
                &self.confirm_stats().height_index_delta_n,
                before.saturating_sub(index.map.len() as u64),
            );
            index.tip = Some(new_tip);
            true
        })
    }

    #[doc(hidden)]
    pub fn stale_or_missing(&self, missing: u32) -> Result<Option<Height>, QueryError> {
        match self.tip_height() {
            Some(live) if live.0 < missing => Ok(Some(live)),
            None if missing > 0 => {
                self.invalidate_height_by_hash_index();
                Ok(None)
            }
            _ => Err(StoreError::Corrupt(
                "invariant: height_by_hash confirmed header missing",
            )),
        }
    }

    /// Drop height index (tests / multi-height reorg / offline confirmed rewrite).
    pub fn invalidate_height_by_hash_index(&self) {
        self.with_height_index(|index| {
            index.tip = None;
            index.map.clear();
        });
    }

    /// Wire header for a confirmed height (resolves prev hash from archive).
    pub fn wire_header_at_height(&self, height: Height) -> Result<BlockHeader, QueryError> {
        let (_fk, rec) = self.header_at_height(height)?.ok_or(StoreError::NotFound)?;
        self.wire_header_from_record(&rec)
    }

    pub fn wire_header_from_record(&self, rec: &HeaderRecord) -> Result<BlockHeader, QueryError> {
        self.wire_header_from_record_prev(rec, None)
    }

    /// Wire header with optional prev hash (cache package — avoids store get).
    pub fn wire_header_from_record_prev(
        &self,
        rec: &HeaderRecord,
        prev_hash: Option<[u8; 32]>,
    ) -> Result<BlockHeader, QueryError> {
        let prev_blockhash = if rec.prev_fk.is_null() {
            BlockHash::from_byte_array([0u8; 32])
        } else if let Some(h) = prev_hash {
            BlockHash::from_byte_array(h)
        } else {
            let prev = self.store.get_header(rec.prev_fk)?;
            BlockHash::from_byte_array(prev.hash)
        };
        Ok(wire_header(rec, prev_blockhash))
    }

    /// Block locator from the tip back: Core's 10-then-doubling steps, ending
    /// at genesis.
    pub fn locator_hashes(&self) -> Result<Vec<BlockHash>, QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(vec![BlockHash::from_byte_array([0u8; 32])]);
        };
        let mut out = Vec::new();
        let mut h = tip.0 as i64;
        let mut step = 1i64;
        while h >= 0 {
            let (_fk, rec) = self
                .header_at_height(Height(h as u32))?
                .ok_or(StoreError::NotFound)?;
            out.push(BlockHash::from_byte_array(rec.hash));
            if out.len() >= 10 {
                step *= 2;
            }
            h -= step;
        }
        if let Some((_fk, rec)) = self.header_at_height(Height::GENESIS)? {
            let g = BlockHash::from_byte_array(rec.hash);
            if out.last() != Some(&g) {
                out.push(g);
            }
        }
        Ok(out)
    }

    /// Headers on the best chain after the first matching locator entry, up to `limit` (max 2000).
    ///
    /// A reorg can run during the walk. The reply then ends at a missing
    /// height, or before a header that does not extend the one before it.
    pub fn headers_after_locator(
        &self,
        locator: &[BlockHash],
        stop: BlockHash,
        limit: usize,
    ) -> Result<Vec<BlockHeader>, QueryError> {
        let Some(tip) = self.tip_height() else {
            return Ok(Vec::new());
        };
        let limit = limit.min(2000);
        // Empty locator: Core treats hashstop as a single-block request
        // (`p2p_sendheaders` null-locator). Unknown / zero stop → no headers.
        if locator.is_empty() {
            if stop.to_byte_array() == [0u8; 32] {
                return Ok(Vec::new());
            }
            let Some(h) = self.height_of_hash(&stop.to_byte_array())? else {
                return Ok(Vec::new());
            };
            let at = self.header_at_height(h)?.map(|(_fk, rec)| rec);
            return match at.filter(|rec| rec.hash == stop.to_byte_array()) {
                Some(rec) => Ok(vec![self.wire_header_from_record(&rec)?]),
                None => Ok(Vec::new()),
            };
        }
        // Core's `FindForkInGlobalIndex` skips hashes it does not know — the
        // zero hash included — and falls back to genesis when none match.
        // Either way the reply starts after the fork point, so genesis is
        // never served for a non-empty locator. Core also maps a known hash
        // on a stale branch that contains our tip to that tip; this layer
        // only resolves active-chain heights, so it skips that hash and
        // keeps walking. A normal locator still has an active-chain
        // ancestor; only a locator with no active-chain entry falls back
        // to genesis.
        let mut h = 1u32;
        // Every header at height 1 extends genesis.
        let mut prev = None;
        for loc in locator {
            if let Some(at) = self.height_of_hash(&loc.to_byte_array())? {
                h = at.0.saturating_add(1);
                prev = Some(*loc);
                break;
            }
        }
        let mut out = Vec::new();
        while h <= tip.0 && out.len() < limit {
            let Some((_fk, rec)) = self.header_at_height(Height(h))? else {
                break;
            };
            let hdr = self.wire_header_from_record(&rec)?;
            if prev.is_some_and(|prev| prev != hdr.prev_blockhash) {
                break;
            }
            let hash = hdr.block_hash();
            prev = Some(hash);
            out.push(hdr);
            if hash == stop && stop.to_byte_array() != [0u8; 32] {
                break;
            }
            h += 1;
        }
        Ok(out)
    }
}
