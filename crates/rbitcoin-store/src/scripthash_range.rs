//! Range reads of a scripthash list: the fks below or from a bound, read a
//! page at a time from the page that holds the bound.
//!
//! A list is strictly increasing along its chain. An extent's pages are
//! contiguous from `extent_base`, so the page that holds a bound is found by
//! a binary search over the first fk of each page. The linked pages after
//! the extent hold the newest fks and link only forward: the last one is
//! read first, and only a read it does not answer walks them from the
//! first. Inline and
//! slab lists are one read and are filtered whole. A chain whose pages do
//! not link as the extent says is read whole along its `next` links. Both
//! walks along links are as long as the list, so they ask the caller's
//! `check` before each page.

use crate::error::StoreError;
use crate::file::TableFile;
use crate::scripthash::{
    collect_links_ending_at, read_sh_page_bytes, KeyHome, ScriptHashTable, SH_PAGE_CHAIN_MAX,
};
use crate::scripthash_layout::ShHeadValue;
use crate::scripthash_pages::{
    sh_page_as_array, sh_page_decode_slice_into, sh_page_extent, sh_page_first_off,
    sh_page_is_last, SH_PAGE_SIZE,
};
use rbitcoin_primitives::Fk;
use std::collections::{HashMap, VecDeque};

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
}

/// Asked before each page of a walk along `next` links; its error ends the
/// read.
pub type WalkCheck<'a> = &'a dyn Fn() -> Result<(), StoreError>;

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
    fn tail_pages(
        &mut self,
        check: WalkCheck<'_>,
        mut keep: impl FnMut(&[Fk]) -> bool,
    ) -> Result<Walk<()>, StoreError> {
        let mut off = self.tail;
        let mut guard = 0u32;
        while off != 0 {
            check()?;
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
        check: WalkCheck<'_>,
    ) -> Result<Vec<Fk>, StoreError> {
        let below = |fks: Vec<Fk>| fks.into_iter().filter(|f| f.0 < hi).collect::<Vec<_>>();
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(Vec::new());
        };
        let body = self.body_for(scripthash, KeyHome::from(home));
        let Some(mut chain) = extent_chain(body, &val)? else {
            return Ok(below(self.whole_list(body, &val, check)?));
        };
        match before_on(&mut chain, hi, n, check)? {
            Walk::Done(out) => Ok(out),
            Walk::Whole => Ok(below(self.whole_list(body, &val, check)?)),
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
        check: WalkCheck<'_>,
    ) -> Result<Vec<Fk>, StoreError> {
        let from = |fks: Vec<Fk>| fks.into_iter().filter(|f| f.0 >= lo).collect::<Vec<_>>();
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(Vec::new());
        };
        let body = self.body_for(scripthash, KeyHome::from(home));
        let Some(mut chain) = extent_chain(body, &val)? else {
            return Ok(from(self.whole_list(body, &val, check)?));
        };
        match from_on(&mut chain, lo, n, check)? {
            Walk::Done(out) => Ok(out),
            Walk::Whole => Ok(from(self.whole_list(body, &val, check)?)),
        }
    }

    /// Every fk of `val`; an extent's along its `next` links from the first
    /// page to the last.
    fn whole_list(
        &self,
        body: &TableFile,
        val: &ShHeadValue,
        check: WalkCheck<'_>,
    ) -> Result<Vec<Fk>, StoreError> {
        let ShHeadValue::Extent { last_page } = *val else {
            return self.collect_entries_from(body, val);
        };
        let mut last = [0u8; SH_PAGE_SIZE];
        read_sh_page_bytes(body, last_page, &mut last)?;
        let first = sh_page_first_off(sh_page_as_array(&last)?)?;
        collect_links_ending_at(body, first, last_page, check)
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

fn before_on(
    chain: &mut Chain<'_>,
    hi: u64,
    n: usize,
    check: WalkCheck<'_>,
) -> Result<Walk<Vec<Fk>>, StoreError> {
    let mut out: Vec<Fk> = Vec::new();
    if chain.tail != 0 {
        let newest = &chain.page(chain.last_page)?.fks;
        let below = newest.partition_point(|f| f.0 < hi);
        if below > 0 && below >= n {
            return Ok(Walk::Done(newest[..below].to_vec()));
        }
        let first = chain.page(chain.tail)?.fks.first().map(|f| f.0);
        if first.is_some_and(|f| f < hi) {
            // The newest pages of the walk that hold `n` fks below `hi`.
            let mut kept: VecDeque<Vec<Fk>> = VecDeque::new();
            let mut have = 0usize;
            let walk = chain.tail_pages(check, |fks| {
                let page: Vec<Fk> = fks.iter().copied().filter(|f| f.0 < hi).collect();
                have += page.len();
                kept.push_back(page);
                while kept.front().is_some_and(|p| have - p.len() >= n) {
                    have -= kept.pop_front().map_or(0, |p| p.len());
                }
                fks.last().is_some_and(|f| f.0 < hi)
            })?;
            if matches!(walk, Walk::Whole) {
                return Ok(Walk::Whole);
            }
            out.extend(kept.into_iter().flatten());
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
        check()?;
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

fn from_on(
    chain: &mut Chain<'_>,
    lo: u64,
    n: usize,
    check: WalkCheck<'_>,
) -> Result<Walk<Vec<Fk>>, StoreError> {
    let newest = &chain.page(chain.last_page)?.fks;
    if newest.first().is_some_and(|f| f.0 <= lo) {
        let at = newest.partition_point(|f| f.0 < lo);
        return Ok(Walk::Done(newest[at..].to_vec()));
    }
    let start = match chain.search(|f| f <= lo)? {
        Walk::Whole => return Ok(Walk::Whole),
        Walk::Done(i) => i.unwrap_or(0),
    };
    let mut out: Vec<Fk> = Vec::new();
    for i in start..chain.n {
        check()?;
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
    let walk = chain.tail_pages(check, |fks| {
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
