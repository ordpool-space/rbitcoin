//! Range reads of a scripthash list: the fks below or from a bound, read a
//! page at a time from the page that holds the bound.
//!
//! A list is strictly increasing along its chain. An extent's pages are
//! contiguous from `extent_base`, so the page that holds a bound is found by
//! a binary search over the first fk of each page; the linked pages after
//! the extent hold the newest fks and are walked from the first. Inline and
//! slab lists are one read and are filtered whole. A chain whose pages do
//! not link as the extent says is read whole, as [`ScriptHashTable::create_fks`]
//! reads it.

use crate::error::StoreError;
use crate::file::TableFile;
use crate::scripthash::{read_sh_page_bytes, KeyHome, ScriptHashTable, SH_PAGE_CHAIN_MAX};
use crate::scripthash_layout::ShHeadValue;
use crate::scripthash_pages::{
    sh_page_as_array, sh_page_decode_slice_into, sh_page_extent, sh_page_is_last, SH_PAGE_SIZE,
};
use rbitcoin_primitives::Fk;
use std::collections::HashMap;

/// One decoded page: its `next` (0 on the chain's last page) and its fks.
struct Page {
    next: u64,
    fks: Vec<Fk>,
}

/// An extent chain: `n` contiguous pages from `base`, then the linked pages
/// from `tail` (0 without any). Pages read once are kept.
struct Chain<'a> {
    body: &'a TableFile,
    base: u64,
    n: u64,
    last_page: u64,
    tail: u64,
    pages: HashMap<u64, Page>,
    /// Set on a chain whose hints apply ([`ScriptHashTable::hint_chain`]).
    stamp: Option<ChainStamp<'a>>,
}

/// A chain's body and that body's count of frees when it was read.
#[derive(Clone, Copy)]
struct ChainStamp<'a> {
    body: u16,
    free_seq: u64,
    alloc: &'a std::sync::Mutex<crate::scripthash::AllocState>,
}

impl ChainStamp<'_> {
    fn free_seq_now(&self) -> u64 {
        self.alloc
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .free_seq
    }
}

/// Why a range read falls back to the whole list.
enum Walk<T> {
    Done(T),
    Whole,
}

impl<'a> Chain<'a> {
    fn page(&mut self, off: u64) -> Result<&Page, StoreError> {
        if !self.pages.contains_key(&off) {
            let page = self.read_page(off)?;
            self.pages.insert(off, page);
        }
        self.pages
            .get(&off)
            .ok_or(StoreError::Corrupt("scripthash range page cache"))
    }

    /// The page at `off`, decoded, without keeping it.
    fn read_page(&self, off: u64) -> Result<Page, StoreError> {
        let mut buf = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(self.body, off, &mut buf)?;
        let mut fks = Vec::new();
        let next = sh_page_decode_slice_into(&buf, &mut fks)?;
        for w in fks.windows(2) {
            if w[1].0 <= w[0].0 {
                return Err(StoreError::Corrupt(
                    "invariant: scripthash page create_fks not strictly increasing",
                ));
            }
        }
        Ok(Page { next, fks })
    }

    fn off(&self, i: u64) -> u64 {
        self.base + i * SH_PAGE_SIZE as u64
    }

    /// Page `i` of the extent, when it links as an extent page: to the next
    /// page before the last one, and the last one to the tail or the end.
    /// Read without keeping it, so a walk over a long extent holds one page
    /// at a time.
    fn extent_page(&self, i: u64) -> Result<Option<Vec<Fk>>, StoreError> {
        Ok(self.extent_page_read(i)?.map(|page| page.fks))
    }

    /// [`Self::extent_page`] with the page's link.
    fn extent_page_read(&self, i: u64) -> Result<Option<Page>, StoreError> {
        let off = self.off(i);
        let page = match self.pages.get(&off) {
            Some(page) => Page {
                next: page.next,
                fks: page.fks.clone(),
            },
            None => self.read_page(off)?,
        };
        let links = if i + 1 < self.n {
            page.next == off + SH_PAGE_SIZE as u64
        } else if off == self.last_page {
            page.next == 0
        } else {
            page.next == self.tail && self.tail != 0
        };
        if !links || page.fks.is_empty() {
            return Ok(None);
        }
        Ok(Some(page))
    }

    /// The highest extent page whose first fk satisfies `below`, by binary
    /// search over first fks; `None` when page 0's does not. Only the page
    /// found is kept, for the walk that starts there; the other probes are
    /// dropped as they are read.
    fn search(&mut self, below: impl Fn(u64) -> bool) -> Result<Walk<Option<u64>>, StoreError> {
        let Some(first) = self.extent_page_read(0)? else {
            return Ok(Walk::Whole);
        };
        if !below(first.fks[0].0) {
            return Ok(Walk::Done(None));
        }
        let (mut lo, mut hi) = (0u64, self.n - 1);
        let mut found = first;
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            let Some(page) = self.extent_page_read(mid)? else {
                return Ok(Walk::Whole);
            };
            if below(page.fks[0].0) {
                lo = mid;
                found = page;
            } else {
                hi = mid - 1;
            }
        }
        let off = self.off(lo);
        self.pages.insert(off, found);
        Ok(Walk::Done(Some(lo)))
    }

    /// The linked pages after the extent, in chain order, each passed to
    /// `keep` until it returns false. A page not already kept is read
    /// without keeping it, so the walk holds one page at a time.
    fn tail_pages(&mut self, mut keep: impl FnMut(&[Fk]) -> bool) -> Result<Walk<()>, StoreError> {
        let mut off = self.tail;
        let mut guard = 0u32;
        while off != 0 {
            guard = guard.saturating_add(1);
            if guard > SH_PAGE_CHAIN_MAX {
                return Err(StoreError::Corrupt("scripthash page chain cycle"));
            }
            let Page { next, fks } = match self.pages.get(&off) {
                Some(page) => Page {
                    next: page.next,
                    fks: page.fks.clone(),
                },
                None => self.read_page(off)?,
            };
            if (next == 0) != (off == self.last_page) {
                return Ok(Walk::Whole);
            }
            if !keep(&fks) {
                break;
            }
            off = next;
        }
        Ok(Walk::Done(()))
    }
}

impl ScriptHashTable {
    /// At least `n` of the newest fks of `scripthash` below `hi`, oldest
    /// first, or every one below `hi` when there are fewer: fewer than `n`
    /// means none is left below the first. Reads from the page that holds
    /// `hi` down, whole pages, so it can return more than `n`.
    pub fn create_fks_before(
        &self,
        scripthash: &[u8; 32],
        hi: u64,
        n: usize,
    ) -> Result<Vec<Fk>, StoreError> {
        let below = |fks: Vec<Fk>| fks.into_iter().filter(|f| f.0 < hi).collect::<Vec<_>>();
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(Vec::new());
        };
        let body = self.body_for(scripthash, KeyHome::from(home));
        let Some(mut chain) = extent_chain(body, &val)? else {
            return Ok(below(self.collect_entries_from(body, &val)?));
        };
        match before_on(&mut chain, hi, n)? {
            Walk::Done(out) => Ok(out),
            Walk::Whole => Ok(below(self.collect_entries_from(body, &val)?)),
        }
    }

    /// At least `n` of the oldest fks of `scripthash` at or above `lo`,
    /// oldest first, or every one from `lo` when there are fewer: fewer than
    /// `n` means none is left above the last. Reads from the page that holds
    /// `lo` up, whole pages, so it can return more than `n`.
    pub fn create_fks_from(
        &self,
        scripthash: &[u8; 32],
        lo: u64,
        n: usize,
    ) -> Result<Vec<Fk>, StoreError> {
        let from = |fks: Vec<Fk>| fks.into_iter().filter(|f| f.0 >= lo).collect::<Vec<_>>();
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(Vec::new());
        };
        let body = self.body_for(scripthash, KeyHome::from(home));
        let Some(mut chain) = extent_chain(body, &val)? else {
            return Ok(from(self.collect_entries_from(body, &val)?));
        };
        match from_on(&mut chain, lo, n)? {
            Walk::Done(out) => Ok(out),
            Walk::Whole => Ok(from(self.collect_entries_from(body, &val)?)),
        }
    }
}

/// The extent chain of `val`; `None` for an inline or slab list, and for an
/// extent whose pages do not fit the file, which is read whole.
fn extent_chain<'a>(
    body: &'a TableFile,
    val: &ShHeadValue,
) -> Result<Option<Chain<'a>>, StoreError> {
    let ShHeadValue::Extent { last_page } = *val else {
        return Ok(None);
    };
    if last_page == 0 {
        return Err(StoreError::Corrupt("scripthash extent: null last_page"));
    }
    let mut buf = [0u8; SH_PAGE_SIZE];
    read_sh_page_bytes(body, last_page, &mut buf)?;
    let page = sh_page_as_array(&buf)?;
    let Some((base, n)) = sh_page_extent(page)? else {
        return Err(StoreError::Corrupt("scripthash extent last page not ver=2"));
    };
    if !sh_page_is_last(page)? {
        return Err(StoreError::Corrupt(
            "scripthash extent last page is not the extent tail",
        ));
    }
    let n = u64::from(n);
    let end = base.saturating_add(n.saturating_mul(SH_PAGE_SIZE as u64));
    if end > body.logical_len() {
        return Ok(None);
    }
    let last_in_ext = base + (n - 1) * SH_PAGE_SIZE as u64;
    if last_page >= base && last_page < last_in_ext {
        return Ok(None);
    }
    let mut fks = Vec::new();
    sh_page_decode_slice_into(&buf, &mut fks)?;
    let mut chain = Chain {
        body,
        base,
        n,
        last_page,
        tail: 0,
        pages: HashMap::new(),
        stamp: None,
    };
    chain.pages.insert(last_page, Page { next: 0, fks });
    if last_page != last_in_ext {
        let next = chain.page(last_in_ext)?.next;
        if next == 0 {
            return Ok(None);
        }
        chain.tail = next;
    }
    Ok(Some(chain))
}

fn before_on(chain: &mut Chain<'_>, hi: u64, n: usize) -> Result<Walk<Vec<Fk>>, StoreError> {
    let mut out: Vec<Fk> = Vec::new();
    if chain.tail != 0 {
        let first = chain.page(chain.tail)?.fks.first().map(|f| f.0);
        if first.is_some_and(|f| f < hi) {
            let walk = chain.tail_pages(|fks| {
                out.extend(fks.iter().copied().filter(|f| f.0 < hi));
                fks.last().is_some_and(|f| f.0 < hi)
            })?;
            if matches!(walk, Walk::Whole) {
                return Ok(Walk::Whole);
            }
            if out.len() >= n {
                return Ok(Walk::Done(out));
            }
        }
    }
    let top = match chain.search(|f| f < hi)? {
        Walk::Whole => return Ok(Walk::Whole),
        Walk::Done(None) => return Ok(Walk::Done(out)),
        Walk::Done(Some(i)) => i,
    };
    let mut older: Vec<Vec<Fk>> = Vec::new();
    let mut have = out.len();
    let mut i = top;
    loop {
        let Some(fks) = chain.extent_page(i)? else {
            return Ok(Walk::Whole);
        };
        let kept: Vec<Fk> = fks.into_iter().filter(|f| f.0 < hi).collect();
        have += kept.len();
        older.push(kept);
        if have >= n || i == 0 {
            break;
        }
        i -= 1;
    }
    let mut all: Vec<Fk> = older.into_iter().rev().flatten().collect();
    if all.last().zip(out.first()).is_some_and(|(a, b)| a.0 >= b.0) {
        return Ok(Walk::Whole);
    }
    all.extend(out);
    Ok(Walk::Done(all))
}

fn from_on(chain: &mut Chain<'_>, lo: u64, n: usize) -> Result<Walk<Vec<Fk>>, StoreError> {
    let start = match chain.search(|f| f <= lo)? {
        Walk::Whole => return Ok(Walk::Whole),
        Walk::Done(i) => i.unwrap_or(0),
    };
    let mut out: Vec<Fk> = Vec::new();
    for i in start..chain.n {
        let Some(fks) = chain.extent_page(i)? else {
            return Ok(Walk::Whole);
        };
        out.extend(fks.into_iter().filter(|f| f.0 >= lo));
        if out.len() >= n {
            return Ok(Walk::Done(out));
        }
    }
    if chain.tail == 0 {
        return Ok(Walk::Done(out));
    }
    let before = out.last().map(|f| f.0);
    let at = out.len();
    let walk = chain.tail_pages(|fks| {
        out.extend(fks.iter().copied().filter(|f| f.0 >= lo));
        out.len() < n
    })?;
    if matches!(walk, Walk::Whole) {
        return Ok(Walk::Whole);
    }
    if before.zip(out.get(at)).is_some_and(|(a, b)| b.0 <= a) {
        return Ok(Walk::Whole);
    }
    Ok(Walk::Done(out))
}

/// One interior page of an extent list, so a range read can start at that
/// page instead of at the list's first linked page. An interior page (one
/// with a next page) changes only when its list is rewritten: an append
/// writes the last page, and an unlink rewrites the page that keeps its
/// last fks and frees the pages after it. A hint applies while its list
/// is in the same body (`body`) and that body has freed no page since the
/// hint was taken (`free_seq`, the body's
/// [`crate::scripthash::AllocState::free_seq`]), and the page at `page`
/// still has this extent base, a next page, and exactly these first fk,
/// last fk and fk count. A freed page can be taken by another list with
/// the same first and last fk and count, so the count of frees, not the
/// page, tells a freed page apart.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShPageHint {
    pub extent_base: u64,
    pub page: u64,
    pub first_fk: u64,
    pub last_fk: u64,
    pub n_fks: u16,
    /// The list's body: its main shard, or [`SH_HINT_OVF_BODY`].
    pub body: u16,
    pub free_seq: u64,
}

/// [`ShPageHint::body`] of a list in the overflow body.
pub const SH_HINT_OVF_BODY: u16 = u16::MAX;

thread_local! {
    static HINTED_READS: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// Range reads on this thread that started at a hint's page: oldest-first
/// reads ([`ScriptHashTable::create_fks_from_hint`]) and newest-first reads
/// ([`ScriptHashTable::create_fks_between_hint`]).
#[doc(hidden)]
pub fn hinted_reads() -> (u64, u64) {
    HINTED_READS.with(std::cell::Cell::get)
}

fn note_hinted(from: bool) {
    HINTED_READS.with(|c| {
        let (f, b) = c.get();
        c.set(if from {
            (f.saturating_add(1), b)
        } else {
            (f, b.saturating_add(1))
        });
    });
}

impl ShPageHint {
    /// Bytes of [`Self::encode`].
    pub const LEN: usize = 8 * 4 + 2 + 2 + 8;

    pub fn encode(&self, out: &mut Vec<u8>) {
        for v in [self.extent_base, self.page, self.first_fk, self.last_fk] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.extend_from_slice(&self.n_fks.to_le_bytes());
        out.extend_from_slice(&self.body.to_le_bytes());
        out.extend_from_slice(&self.free_seq.to_le_bytes());
    }

    /// `None` unless `b` is exactly [`Self::LEN`] bytes.
    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() != Self::LEN {
            return None;
        }
        let u = |i: usize| {
            b.get(i..i + 8)
                .and_then(|s| s.try_into().ok())
                .map(u64::from_le_bytes)
        };
        Some(Self {
            extent_base: u(0)?,
            page: u(8)?,
            first_fk: u(16)?,
            last_fk: u(24)?,
            n_fks: u16::from_le_bytes(b.get(32..34)?.try_into().ok()?),
            body: u16::from_le_bytes(b.get(34..36)?.try_into().ok()?),
            free_seq: u(36)?,
        })
    }

    fn of(stamp: ChainStamp<'_>, base: u64, page: u64, p: &Page) -> Option<Self> {
        let (first, last) = (p.fks.first()?, p.fks.last()?);
        if p.next == 0 {
            return None;
        }
        Some(Self {
            extent_base: base,
            page,
            first_fk: first.0,
            last_fk: last.0,
            n_fks: u16::try_from(p.fks.len()).ok()?,
            body: stamp.body,
            free_seq: stamp.free_seq,
        })
    }
}

impl Chain<'_> {
    /// The page `hint` names, when it applies to this chain. A hint from
    /// another body or another count of its body's frees is not read.
    fn hinted(&self, hint: &ShPageHint) -> Result<Option<Page>, StoreError> {
        let Some(stamp) = self.stamp else {
            return Ok(None);
        };
        if hint.body != stamp.body || hint.free_seq != stamp.free_seq {
            return Ok(None);
        }
        if hint.page == 0
            || hint.extent_base != self.base
            || hint.page.saturating_add(SH_PAGE_SIZE as u64) > self.body.logical_len()
        {
            return Ok(None);
        }
        let page = self.read_page(hint.page);
        // A free that ran while the page was read moved the count first, so
        // a page it freed, torn or not, is not taken.
        if stamp.free_seq_now() != stamp.free_seq {
            return Ok(None);
        }
        let page = page?;
        Ok((ShPageHint::of(stamp, self.base, hint.page, &page) == Some(*hint)).then_some(page))
    }

    /// `start` and the pages after it in chain order, each passed to `keep`
    /// until it returns false, one page held at a time.
    fn pages_from(
        &self,
        start: Page,
        mut keep: impl FnMut(&[Fk]) -> bool,
    ) -> Result<(), StoreError> {
        let mut page = start;
        let mut guard = 0u32;
        while keep(&page.fks) && page.next != 0 {
            guard = guard.saturating_add(1);
            if guard > SH_PAGE_CHAIN_MAX {
                return Err(StoreError::Corrupt("scripthash page chain cycle"));
            }
            page = self.read_page(page.next)?;
        }
        Ok(())
    }
}

impl ScriptHashTable {
    /// The chain of `scripthash` stamped with its body and that body's
    /// count of frees, read before any page.
    fn hint_chain(&self, scripthash: &[u8; 32]) -> Result<Option<Chain<'_>>, StoreError> {
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(None);
        };
        let home = KeyHome::from(home);
        let alloc = self.alloc_for(scripthash, home);
        let stamp = ChainStamp {
            body: match home {
                KeyHome::Main => u16::try_from(self.shard_index(scripthash))
                    .map_err(|_| StoreError::Corrupt("scripthash shard index above u16"))?,
                _ => SH_HINT_OVF_BODY,
            },
            free_seq: alloc.lock().unwrap_or_else(|e| e.into_inner()).free_seq,
            alloc,
        };
        let chain = extent_chain(self.body_for(scripthash, home), &val)?;
        Ok(chain.map(|chain| Chain {
            stamp: Some(stamp),
            ..chain
        }))
    }

    /// The last interior page of `scripthash`'s list whose fks are all below
    /// `at`. The walk starts at `from`'s page when that hint applies and
    /// lies below `at`; else at the first linked page when that does; else
    /// at the extent page the binary search finds. `None` for a list that
    /// is not an extent chain, or with no such page.
    pub fn page_hint(
        &self,
        scripthash: &[u8; 32],
        at: u64,
        from: Option<ShPageHint>,
    ) -> Result<Option<ShPageHint>, StoreError> {
        let Some(mut chain) = self.hint_chain(scripthash)? else {
            return Ok(None);
        };
        let (base, Some(stamp)) = (chain.base, chain.stamp) else {
            return Ok(None);
        };
        let below =
            |off: u64, p: &Page| ShPageHint::of(stamp, base, off, p).filter(|h| h.last_fk < at);
        let mut start = None;
        if let Some(h) = from.filter(|h| h.last_fk < at) {
            start = chain.hinted(&h)?.map(|p| (h, p));
        }
        if start.is_none() && chain.tail != 0 {
            let tail = chain.read_page(chain.tail)?;
            start = below(chain.tail, &tail).map(|h| (h, tail));
        }
        if start.is_none() {
            if let Walk::Done(Some(i)) = chain.search(|f| f < at)? {
                for j in [Some(i), i.checked_sub(1)].into_iter().flatten() {
                    let off = chain.off(j);
                    let p = chain.read_page(off)?;
                    if let Some(h) = below(off, &p) {
                        start = Some((h, p));
                        break;
                    }
                }
            }
        }
        let Some((mut hint, mut page)) = start else {
            return Ok(None);
        };
        let mut guard = 0u32;
        loop {
            let next = chain.read_page(page.next)?;
            let Some(h) = below(page.next, &next) else {
                break;
            };
            guard = guard.saturating_add(1);
            if guard > SH_PAGE_CHAIN_MAX {
                return Err(StoreError::Corrupt("scripthash page chain cycle"));
            }
            hint = h;
            page = next;
        }
        Ok(Some(hint))
    }

    /// [`Self::create_fks_from`] read from `hint`'s page on. `None` when
    /// the hint does not apply or its first fk is above `lo`.
    pub fn create_fks_from_hint(
        &self,
        scripthash: &[u8; 32],
        lo: u64,
        n: usize,
        hint: &ShPageHint,
    ) -> Result<Option<Vec<Fk>>, StoreError> {
        if hint.first_fk > lo {
            return Ok(None);
        }
        let Some(chain) = self.hint_chain(scripthash)? else {
            return Ok(None);
        };
        let Some(page) = chain.hinted(hint)? else {
            return Ok(None);
        };
        note_hinted(true);
        let mut out: Vec<Fk> = Vec::new();
        chain.pages_from(page, |fks| {
            out.extend(fks.iter().copied().filter(|f| f.0 >= lo));
            out.len() < n
        })?;
        Ok(Some(out))
    }

    /// The fks of `scripthash` from `hint`'s first fk up to below `hi`, the
    /// newest `n` of them (or all), oldest first, read from `hint`'s page
    /// on. `None` when the hint does not apply or its first fk is not below
    /// `hi`.
    pub fn create_fks_between_hint(
        &self,
        scripthash: &[u8; 32],
        hi: u64,
        n: usize,
        hint: &ShPageHint,
    ) -> Result<Option<Vec<Fk>>, StoreError> {
        if hint.first_fk >= hi {
            return Ok(None);
        }
        let Some(chain) = self.hint_chain(scripthash)? else {
            return Ok(None);
        };
        let Some(page) = chain.hinted(hint)? else {
            return Ok(None);
        };
        note_hinted(false);
        let mut out: Vec<Fk> = Vec::new();
        chain.pages_from(page, |fks| {
            out.extend(fks.iter().copied().filter(|f| f.0 < hi));
            fks.last().is_some_and(|f| f.0 < hi)
        })?;
        let skip = out.len().saturating_sub(n);
        Ok(Some(out.split_off(skip)))
    }

    /// [`Self::create_fks_from`], read from the last page of `hints`
    /// wholly below `lo` when it applies. `hints` ascend.
    pub fn create_fks_from_hints(
        &self,
        scripthash: &[u8; 32],
        lo: u64,
        n: usize,
        hints: &[ShPageHint],
    ) -> Result<Vec<Fk>, StoreError> {
        let i = hints.partition_point(|h| h.last_fk < lo);
        if let Some(h) = i.checked_sub(1).and_then(|i| hints.get(i)) {
            if let Some(v) = self.create_fks_from_hint(scripthash, lo, n, h)? {
                return Ok(v);
            }
        }
        self.create_fks_from(scripthash, lo, n)
    }

    /// [`Self::create_fks_before`], read from each page of `hints` below
    /// `hi` down, newest first, until `n` are read, the rest from the
    /// list's start. `hints` ascend.
    pub fn create_fks_before_hints(
        &self,
        scripthash: &[u8; 32],
        hi: u64,
        n: usize,
        hints: &[ShPageHint],
    ) -> Result<Vec<Fk>, StoreError> {
        let mut out: Vec<Fk> = Vec::new();
        let mut hi = hi;
        let mut i = hints.partition_point(|h| h.first_fk < hi);
        while let Some(h) = i.checked_sub(1).and_then(|j| hints.get(j)) {
            let need = n.saturating_sub(out.len());
            let Some(mut got) = self.create_fks_between_hint(scripthash, hi, need, h)? else {
                break;
            };
            got.append(&mut out);
            out = got;
            if out.len() >= n {
                return Ok(out);
            }
            hi = h.first_fk;
            i -= 1;
        }
        let mut got = self.create_fks_before(scripthash, hi, n.saturating_sub(out.len()))?;
        got.append(&mut out);
        Ok(got)
    }

    /// The layout of `scripthash`'s list: its kind, whether it lives in the
    /// overflow file (a key first written after the last seal), and for an
    /// extent list its extent pages (from the last page's header, not read)
    /// and the linked pages after the extent with their fks. Reads the last
    /// page and at most `max_tail_pages + 1` linked pages, one at a time;
    /// `tail_complete` is false when the walk stopped after
    /// `max_tail_pages`.
    pub fn list_pages(
        &self,
        scripthash: &[u8; 32],
        max_tail_pages: u64,
    ) -> Result<ShListPages, StoreError> {
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(ShListPages::default());
        };
        let home = KeyHome::from(home);
        let mut out = ShListPages {
            kind: match val {
                ShHeadValue::Empty => ShListKind::Absent,
                ShHeadValue::Inline { .. } => ShListKind::Inline,
                ShHeadValue::Slab { .. } => ShListKind::Slab,
                ShHeadValue::Extent { .. } => ShListKind::Extent,
            },
            ovf: home != KeyHome::Main,
            tail_complete: true,
            ..ShListPages::default()
        };
        let Some(mut chain) = extent_chain(self.body_for(scripthash, home), &val)? else {
            return Ok(out);
        };
        out.extent_pages = chain.n;
        if chain.tail == 0 {
            return Ok(out);
        }
        let walk = chain.tail_pages(|page| {
            if out.tail_pages == max_tail_pages {
                out.tail_complete = false;
                return false;
            }
            out.tail_pages += 1;
            out.tail_fks += page.len() as u64;
            true
        })?;
        match walk {
            Walk::Done(()) => Ok(out),
            Walk::Whole => Err(StoreError::Corrupt(
                "scripthash page chain does not end at its last page",
            )),
        }
    }
}

/// What a scripthash list is stored as ([`ScriptHashTable::list_pages`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ShListKind {
    /// No list.
    #[default]
    Absent,
    /// A few fks in the head word.
    Inline,
    /// One slab in the body file.
    Slab,
    /// Contiguous extent pages, and linked pages after them once appends
    /// no longer land right after the extent.
    Extent,
}

/// A scripthash list's layout ([`ScriptHashTable::list_pages`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShListPages {
    pub kind: ShListKind,
    /// The list lives in `scripthash.ovf`, not in a shard body.
    pub ovf: bool,
    /// Contiguous pages of an extent list.
    pub extent_pages: u64,
    /// Linked pages after the extent: a range read walks them from the
    /// first unless a page hint names a page among them.
    pub tail_pages: u64,
    /// Fks in the linked pages walked.
    pub tail_fks: u64,
    /// The walk reached the last page.
    pub tail_complete: bool,
}
