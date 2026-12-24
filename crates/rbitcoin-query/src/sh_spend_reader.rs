//! Answers for scripts above `--max-sh-creates` from the spend index.
//!
//! A tracked script whose history is complete has every best-chain
//! transaction that spends one of its outputs in two lists of the spend
//! table: its history (at or below `live_from`) and its live list (above
//! it). With its create list that is the script's whole history, so a
//! newest-first page needs only the newest creates and the newest spenders
//! instead of the spend slot of every output the join reads.
//!
//! The lists hold the spends of every block the spend index applied. The
//! scripthash view can be ahead of that by the write-behind's lag: the
//! blocks between are read with [`Query::sh_block_rows`], at most
//! [`SH_SPEND_READER_MAX_GAP`] of them; farther, the reader is not used.
//!
//! Only a thread holding [`ShSpendReaderAllowed`] uses the reader: the
//! Esplora address and scripthash routes take it, Electrum does not and
//! keeps the cap.

use super::*;
use crate::sh_spend_index::{
    sh_spend_history_key, sh_spend_live_key, ShSpendCoverage, SH_SPEND_INLINE_GAP,
};
use std::cell::{Cell, RefCell};

thread_local! {
    static SH_SPEND_READER_ALLOWED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Blocks above the spend index's applied height the reader reads from
/// the blocks themselves.
pub const SH_SPEND_READER_MAX_GAP: u32 = SH_SPEND_INLINE_GAP;

/// While held, a read on this thread above `--max-sh-creates` answers
/// from the spend index when the script's history is complete. Not
/// `Send`: it stays on the blocking thread that runs the request.
#[must_use]
pub struct ShSpendReaderAllowed {
    was: bool,
    _thread: std::marker::PhantomData<*const ()>,
}

pub fn allow_sh_spend_reader() -> ShSpendReaderAllowed {
    ShSpendReaderAllowed {
        was: SH_SPEND_READER_ALLOWED.with(|c| c.replace(true)),
        _thread: std::marker::PhantomData,
    }
}

impl Drop for ShSpendReaderAllowed {
    fn drop(&mut self) {
        SH_SPEND_READER_ALLOWED.with(|c| c.set(self.was));
    }
}

/// This thread holds [`ShSpendReaderAllowed`].
pub(crate) fn sh_spend_reader_allowed() -> bool {
    SH_SPEND_READER_ALLOWED.with(std::cell::Cell::get)
}

/// Store pages a reader answer reads per ten create and spender entries in
/// the worst case, rounded up: every entry at one height, so the window
/// walk reads each entry's height and its block. Counted with
/// [`rbitcoin_store::read_count`]: 5034 pages for 4000 entries, 20087 for
/// 16000, 80287 for 64000 (1.26 pages per entry at most). Spread over
/// blocks of 100 entries, a page read 525 pages for 16000 entries and 536
/// for 64000.
pub const SH_SPEND_READER_PAGES_PER_10_ENTRIES: u64 = 13;

/// Create and spender entries above which an unpaged answer (`/utxo`,
/// the stats) is refused with the page budget's cause, before the lists
/// are read. Unpaged answers read every create and every spender, so their
/// cost grows with the script's entries and a bound on entries is the
/// measure; pages are bounded by [`sh_spend_reader_page_budget`] instead,
/// whose cost depends on how the entries sit in the chain. At
/// [`SH_SPEND_READER_PAGES_PER_10_ENTRIES`] more entries can read more
/// pages than a join of `cap` creates at
/// [`crate::sh_spend_index::SH_SPEND_RANDOM_PAGES_PER_CREATE`] pages each.
/// `cap` 0 has no bound.
pub fn sh_spend_reader_max_entries(cap: u32) -> u64 {
    if cap == 0 {
        return u64::MAX;
    }
    u64::from(cap)
        .saturating_mul(crate::sh_spend_index::SH_SPEND_RANDOM_PAGES_PER_CREATE)
        .saturating_mul(10)
        / SH_SPEND_READER_PAGES_PER_10_ENTRIES
}

/// Store pages one reader page may read: what a join of `cap` creates
/// reads at [`crate::sh_spend_index::SH_SPEND_RANDOM_PAGES_PER_CREATE`]
/// pages each. A page reads the newest or oldest creates and spenders, so
/// its cost depends on how the entries sit in the chain, not on how many
/// there are, and the bound is on the pages it reads; unpaged answers keep
/// [`sh_spend_reader_max_entries`]. Counted with [`rbitcoin_store::read_count`] from before the
/// spend lists are read; above it the answer stops at its next check with
/// [`ShSpendRefusal::PageBudget`]. `cap` 0 has no budget.
///
/// [`ShSpendRefusal::PageBudget`]: rbitcoin_store::error::ShSpendRefusal::PageBudget
pub fn sh_spend_reader_page_budget(cap: u32) -> u64 {
    if cap == 0 {
        return u64::MAX;
    }
    u64::from(cap).saturating_mul(crate::sh_spend_index::SH_SPEND_RANDOM_PAGES_PER_CREATE)
}

/// Fewest fks a scripthash list page holds: its stream after the longest
/// header (an extent's last page, 24 bytes) in ulebs of at most 5 bytes,
/// which holds while fks, one per transaction, stay below 2^35.
pub const SH_PAGE_MIN_FKS: u64 = ((rbitcoin_store::scripthash_pages::SH_PAGE_SIZE
    - rbitcoin_store::scripthash_pages::SH_PAGE_EXTENT_HEADER_LEN)
    / 5) as u64;

/// Largest history `offset` a page takes: the rows whose skip reads no more
/// list pages than [`sh_spend_reader_page_budget`] holds at
/// [`SH_PAGE_MIN_FKS`] per page. A skip below it can still pass the budget
/// (several lists, the search for each read's page); it then stops as any
/// page does. `cap` 0 has no bound.
pub fn sh_history_offset_max(cap: u32) -> u64 {
    if cap == 0 {
        return u64::MAX;
    }
    sh_spend_reader_page_budget(cap).saturating_mul(SH_PAGE_MIN_FKS)
}

#[cfg(debug_assertions)]
thread_local! {
    /// The entry bound and the page budget set on this thread.
    static LIMITS_SET: std::cell::Cell<[Option<u64>; 2]> =
        const { std::cell::Cell::new([None; 2]) };
}

/// While held, the reader on this thread takes the limit it was made with.
/// For tests whose scripts are far above a small cap.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[must_use]
pub struct ShSpendReaderLimitSet {
    was: [Option<u64>; 2],
    _thread: std::marker::PhantomData<*const ()>,
}

#[cfg(debug_assertions)]
fn set_limit(at: usize, n: u64) -> ShSpendReaderLimitSet {
    let was = LIMITS_SET.get();
    let mut set = was;
    set[at] = Some(n);
    LIMITS_SET.set(set);
    ShSpendReaderLimitSet {
        was,
        _thread: std::marker::PhantomData,
    }
}

/// `n` in place of [`sh_spend_reader_max_entries`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_sh_spend_reader_max_entries(n: u64) -> ShSpendReaderLimitSet {
    set_limit(0, n)
}

/// `n` in place of [`sh_spend_reader_page_budget`].
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_sh_spend_reader_page_budget(n: u64) -> ShSpendReaderLimitSet {
    set_limit(1, n)
}

#[cfg(debug_assertions)]
impl Drop for ShSpendReaderLimitSet {
    fn drop(&mut self) {
        LIMITS_SET.set(self.was);
    }
}

/// The entry bound of an unpaged answer at `cap`.
pub(crate) fn sh_spend_reader_entry_limit(cap: u32) -> u64 {
    #[cfg(debug_assertions)]
    if let Some(n) = LIMITS_SET.get()[0] {
        return n;
    }
    sh_spend_reader_max_entries(cap)
}

/// The page budget at `cap`.
pub(crate) fn sh_spend_reader_page_limit(cap: u32) -> u64 {
    #[cfg(debug_assertions)]
    if let Some(n) = LIMITS_SET.get()[1] {
        return n;
    }
    sh_spend_reader_page_budget(cap)
}

/// The pages a reader answer has read since `start`, against `limit`.
#[derive(Clone, Copy, Debug)]
pub struct ShSpendReadBudget {
    pub start: rbitcoin_store::read_count::ReadCount,
    pub limit: u64,
}

impl ShSpendReadBudget {
    /// Pages this thread read since the answer began.
    pub fn pages(&self) -> u64 {
        rbitcoin_store::read_count::now().since(self.start).pages
    }

    /// [`StoreError::ShSpendUnavailable`] with
    /// [`rbitcoin_store::error::ShSpendRefusal::PageBudget`] once more pages
    /// than `limit` were read.
    pub fn check(&self) -> Result<(), QueryError> {
        let pages = self.pages();
        if pages > self.limit {
            rbitcoin_log::debug!(
                Query,
                "sh-spend-index: reader stopped pages={pages} budget={}",
                self.limit
            );
            return Err(StoreError::ShSpendUnavailable(
                rbitcoin_store::error::ShSpendRefusal::PageBudget,
            ));
        }
        Ok(())
    }
}

/// The spending transactions of one script with a complete history.
pub struct ShSpendReader {
    /// For [`ShSpendBound::Entries`]: history, live list and the spenders of
    /// the blocks above the applied height up to the view, in fk order, each
    /// once. Empty for [`ShSpendBound::Pages`]: a page reads the lists by fk
    /// range ([`Query::sh_spend_spenders_before`],
    /// [`Query::sh_spend_spenders_from`]). Not yet checked against the view:
    /// a reader keeps those confirmed-strong at or below the view's height.
    pub spenders: Vec<Fk>,
    /// The spenders of the blocks above the applied height up to the view,
    /// in fk order, each once.
    pub gap: Vec<Fk>,
    /// History and live entries, counted before any list is read, and the
    /// spenders of `gap`.
    pub listed: u64,
    history_key: [u8; 32],
    live_key: [u8; 32],
    /// Creates plus `listed`.
    pub entries: u64,
    /// Another script's creates are on the script's create list
    /// (`sh_shares_create_list`): a page keeps the creates that pay the
    /// script.
    pub(crate) shared: bool,
    /// The page's rows carry their value for the script; without, a page
    /// reads no input of its spenders.
    pub(crate) values: bool,
    /// The answer's page budget, counted from the first read of the answer;
    /// its limit includes the pages the gap took.
    pub budget: ShSpendReadBudget,
    /// The heavy turn when `entries` or `decoded` is above
    /// `--heavy-sh-creates`, held for the whole page.
    admit: RefCell<crate::scripthash::JoinAdmit>,
    /// Outputs a page decoded of a shared create list to tell the script's
    /// creates from the others. The decode of the page's rows goes on from
    /// it.
    decoded: Cell<u64>,
}

impl ShSpendReader {
    /// The reader holds the heavy turn, so a scan under it takes none.
    pub(crate) fn heavy_held(&self) -> bool {
        self.admit.borrow().heavy
    }

    /// Outputs [`Self::count_decoded`] counted for this page.
    pub(crate) fn decoded(&self) -> u64 {
        self.decoded.get()
    }

    /// Count `n_out` outputs the page is about to decode, and take the heavy
    /// turn when they pass `--heavy-sh-creates` and the reader holds none.
    pub(crate) fn count_decoded(&self, q: &Query, n_out: u64) -> Result<(), QueryError> {
        self.decoded.set(self.decoded.get().saturating_add(n_out));
        let heavy = q.heavy_sh_creates();
        if heavy > 0 && self.decoded.get() > u64::from(heavy) && !self.heavy_held() {
            self.admit.replace(q.take_heavy_turn()?);
        }
        Ok(())
    }
}

/// Which bound a reader answer runs under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendBound {
    /// A page: [`sh_spend_reader_page_budget`], checked while it reads.
    Pages,
    /// An unpaged answer: [`sh_spend_reader_max_entries`], checked before
    /// the lists are read and, with the spenders of the gap, while the
    /// creates are decoded.
    Entries,
}

/// Why [`Query::sh_spend_reader_or_miss`] has no reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendMiss {
    /// This thread does not hold [`ShSpendReaderAllowed`], the index is
    /// off, or the script is at or below the threshold it was built with:
    /// the cap answers.
    Unused,
    /// The index cannot answer now ([`StoreError::ShSpendUnavailable`]).
    Refused(rbitcoin_store::error::ShSpendRefusal),
}

impl Query {
    /// This thread does not hold [`ShSpendReaderAllowed`], or the index is
    /// off: no reader serves a read here ([`ShSpendMiss::Unused`]).
    pub(crate) fn sh_spend_reader_unused(&self) -> bool {
        !sh_spend_reader_allowed() || !self.sh_spend_index_enabled()
    }

    /// The reader for a read the cap would refuse, or the error that read
    /// answers: [`StoreError::ShSpendUnavailable`] with the reason when the
    /// index is on and allowed on this thread, else
    /// [`StoreError::ShCreatesCap`].
    pub fn sh_spend_reader_or_refusal(
        &self,
        scripthash: &[u8; 32],
        creates: u32,
        view: &ChainView,
    ) -> Result<ShSpendReader, QueryError> {
        match self.sh_spend_reader_or_miss(scripthash, creates, view, ShSpendBound::Pages)? {
            Ok(reader) => Ok(reader),
            Err(ShSpendMiss::Refused(r)) => Err(StoreError::ShSpendUnavailable(r)),
            Err(ShSpendMiss::Unused) => Err(StoreError::ShCreatesCap {
                creates,
                cap: self.max_sh_creates(),
            }),
        }
    }

    /// The reader of `scripthash` at `view`, when this thread holds
    /// [`ShSpendReaderAllowed`], the index is on, the script is tracked
    /// with a complete history, the applied height is known, the view is
    /// at most [`SH_SPEND_READER_MAX_GAP`] blocks above it, and `bound`
    /// holds: for [`ShSpendBound::Pages`] the page reads the lists by range
    /// under [`sh_spend_reader_page_budget`]; for [`ShSpendBound::Entries`]
    /// `creates` plus list entries are at most [`sh_spend_reader_max_entries`]
    /// ([`ShSpendRefusal::PageBudget`] otherwise). Reading the gap has a page
    /// budget of its own; past it the answer is [`ShSpendRefusal::ViewAhead`],
    /// since the read is served once the lists caught up. Above
    /// `--heavy-sh-creates` creates plus list entries it takes the heavy
    /// turn before it reads the lists, and after the gap when its spenders
    /// add up to more. Otherwise the reason
    /// ([`ShSpendMiss`]). A view a disconnect took out while the lists were
    /// read is [`StoreError::Stale`].
    ///
    /// [`ShSpendRefusal::PageBudget`]: rbitcoin_store::error::ShSpendRefusal::PageBudget
    /// [`ShSpendRefusal::ViewAhead`]: rbitcoin_store::error::ShSpendRefusal::ViewAhead
    pub fn sh_spend_reader_or_miss(
        &self,
        scripthash: &[u8; 32],
        creates: u32,
        view: &ChainView,
        bound: ShSpendBound,
    ) -> Result<Result<ShSpendReader, ShSpendMiss>, QueryError> {
        use rbitcoin_store::error::ShSpendRefusal;
        let refused = |r| Ok(Err(ShSpendMiss::Refused(r)));
        if self.sh_spend_reader_unused() {
            return Ok(Err(ShSpendMiss::Unused));
        }
        // The applied height is read before the lists. A block applied in
        // between adds spenders above it, which the view check drops. An
        // undone block's spenders leave the lists after the tip shrink
        // (`sh_spend_undone`), when no view of the block is live, which ends
        // the read.
        match self.sh_spend.coverage(scripthash, creates) {
            None | Some(ShSpendCoverage::BelowThreshold) => return Ok(Err(ShSpendMiss::Unused)),
            Some(ShSpendCoverage::Building) => return refused(ShSpendRefusal::Building),
            Some(ShSpendCoverage::Complete { .. }) => {}
        }
        let Some(applied) = self.sh_spend.applied_height() else {
            return refused(ShSpendRefusal::Building);
        };
        if view.height.0 > applied.saturating_add(SH_SPEND_READER_MAX_GAP) {
            return refused(ShSpendRefusal::ViewAhead);
        }
        let start = rbitcoin_store::read_count::now();
        let history_key = sh_spend_history_key(scripthash);
        let live_key = sh_spend_live_key(scripthash);
        let Some(entries) = self.sh_spend_entries(scripthash, creates)? else {
            return Ok(Err(ShSpendMiss::Unused));
        };
        let limit = match bound {
            ShSpendBound::Pages => sh_spend_reader_page_limit(self.max_sh_creates()),
            ShSpendBound::Entries => {
                let max = sh_spend_reader_entry_limit(self.max_sh_creates());
                if entries > max {
                    rbitcoin_log::debug!(
                        Query,
                        "sh-spend-index: reader not used entries={entries} bound={max}"
                    );
                    return refused(ShSpendRefusal::PageBudget);
                }
                u64::MAX
            }
        };
        let mut budget = ShSpendReadBudget { start, limit };
        let mut admit = self.heavy_turn(u32::try_from(entries).unwrap_or(u32::MAX))?;
        // A page reads its lists by range from the cursor's bound; an
        // unpaged answer needs every spender.
        let mut spenders = Vec::new();
        if bound == ShSpendBound::Entries {
            #[cfg(debug_assertions)]
            self.sh_spend_list_loads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let lists = self.sh_spend_read(|table| {
                Ok((
                    table.create_fks(&history_key)?,
                    table.create_fks(&live_key)?,
                ))
            })?;
            let Some((history, live)) = lists else {
                return Ok(Err(ShSpendMiss::Unused));
            };
            spenders = history;
            spenders.extend(live);
        }
        let mut gap = Vec::new();
        let mut shared = false;
        let gap_budget = ShSpendReadBudget {
            start: rbitcoin_store::read_count::now(),
            limit: sh_spend_reader_page_limit(self.max_sh_creates()),
        };
        for h in applied.saturating_add(1)..=view.height.0 {
            let Some((header_fk, _)) = self.header_at_height(Height(h))? else {
                return refused(ShSpendRefusal::ViewAhead);
            };
            let Some(fks) = self.header_tx_fks(header_fk, None)? else {
                return refused(ShSpendRefusal::ViewAhead);
            };
            let (spends, sibling) =
                match self.sh_block_spenders(scripthash, &fks, &|| gap_budget.check()) {
                    Err(StoreError::ShSpendUnavailable(ShSpendRefusal::PageBudget)) => {
                        return refused(ShSpendRefusal::ViewAhead);
                    }
                    read => read?,
                };
            if gap_budget.check().is_err() {
                return refused(ShSpendRefusal::ViewAhead);
            }
            gap.extend(spends);
            shared |= sibling;
        }
        // A view a reorg took out matches neither the lists nor the blocks
        // read for the gap.
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        gap.sort_unstable_by_key(|f| f.0);
        gap.dedup();
        budget.limit = budget.limit.saturating_add(gap_budget.pages());
        let mut entries = entries;
        if bound == ShSpendBound::Entries {
            spenders.extend(gap.iter().copied());
            spenders.sort_unstable_by_key(|f| f.0);
            spenders.dedup();
            // The gap's spenders count too: for the bound, which the decode of
            // the creates holds from `listed` on, and for the heavy turn.
            entries = entries.max(u64::from(creates) + spenders.len() as u64);
        } else {
            entries += gap.len() as u64;
        }
        if !admit.heavy {
            admit = self.heavy_turn(u32::try_from(entries).unwrap_or(u32::MAX))?;
        }
        Ok(Ok(ShSpendReader {
            spenders,
            gap,
            listed: entries - u64::from(creates),
            history_key,
            live_key,
            entries,
            shared: shared || self.sh_shares_create_list(scripthash)?,
            values: true,
            budget,
            admit: RefCell::new(admit),
            decoded: Cell::new(0),
        }))
    }

    /// `creates` plus the entries of the script's history and live lists;
    /// `None` with the index off.
    fn sh_spend_entries(&self, sh: &[u8; 32], creates: u32) -> Result<Option<u64>, QueryError> {
        self.sh_spend_read(|table| {
            Ok(u64::from(creates)
                + u64::from(table.create_count(&sh_spend_history_key(sh))?)
                + u64::from(table.create_count(&sh_spend_live_key(sh))?))
        })
    }

    /// The transactions of a block (`tx_fks`) that spend from `sh`, and
    /// whether the block pays another script on `sh`'s create list: one the
    /// spend index has not applied yet is not tracked, so
    /// [`Self::sh_shares_create_list`] does not see it. `check` runs as in
    /// [`Self::sh_block_rows`].
    pub(crate) fn sh_block_spenders(
        &self,
        sh: &[u8; 32],
        tx_fks: &[Fk],
        check: rbitcoin_store::scripthash_range::WalkCheck<'_>,
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        let (epoch, tagger) = self.sh_slot_tagger()?;
        let tags = tagger.tags(sh);
        let rows = self.sh_block_rows(tx_fks, |k| k == sh || tagger.matches(&tags, k), check)?;
        let (mut spenders, mut shared) = (Vec::new(), false);
        for (k, rows) in &rows {
            if k == sh {
                spenders.extend(rows.spends.iter().map(|s| s.spender_fk));
            } else {
                shared |= self.sh_same_head_word(sh, k)?;
            }
        }
        self.sh_epoch_holds(epoch)?;
        Ok((spenders, shared))
    }

    /// This caller's unpaged read of `sh`, whose history is complete, is
    /// within the bound of [`ShSpendBound::Entries`].
    pub(crate) fn sh_spend_reader_serves(
        &self,
        sh: &[u8; 32],
        creates: u32,
    ) -> Result<bool, QueryError> {
        Ok(!self.sh_spend_reader_unused()
            && self
                .sh_spend_entries(sh, creates)?
                .is_some_and(|n| n <= sh_spend_reader_entry_limit(self.max_sh_creates())))
    }

    /// Whether another tracked script reads its creates from `sh`'s list
    /// ([`Self::sh_same_head_word`]). For a script whose history is
    /// complete that is every script on the list: the history backfill
    /// tracks those it meets, and a later one crosses the threshold with
    /// its first create, as the list's length counts for it.
    pub(crate) fn sh_shares_create_list(&self, sh: &[u8; 32]) -> Result<bool, QueryError> {
        let (epoch, tagger) = self.sh_slot_tagger()?;
        let tags = tagger.tags(sh);
        let same_tag: Vec<[u8; 32]> = self
            .sh_spend
            .keys_read()
            .iter()
            .flat_map(|k| k.keys.keys())
            .filter(|k| *k != sh && tagger.matches(&tags, k))
            .copied()
            .collect();
        let mut shared = false;
        for other in same_tag {
            shared = self.sh_same_head_word(sh, &other)?;
            if shared {
                break;
            }
        }
        self.sh_epoch_holds(epoch)?;
        Ok(shared)
    }

    /// At least `n` of the newest spenders of `reader` below fk `hi`, in fk
    /// order, or every one below `hi` when there are fewer (see
    /// [`ScriptHashTable::create_fks_before`]): history, live list and gap,
    /// each read from the page that holds `hi`. Checks the reader's budget
    /// within and after the lists.
    ///
    /// [`ScriptHashTable::create_fks_before`]: rbitcoin_store::scripthash::ScriptHashTable::create_fks_before
    pub fn sh_spend_spenders_before(
        &self,
        reader: &ShSpendReader,
        hi: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        let check = || reader.budget.check();
        let lists = self.sh_spend_read(|table| {
            Ok((
                table.create_fks_before(&reader.history_key, hi, n, &check)?,
                table.create_fks_before(&reader.live_key, hi, n, &check)?,
            ))
        })?;
        let (history, live) = lists.ok_or(StoreError::ShSpendUnavailable(
            rbitcoin_store::error::ShSpendRefusal::Building,
        ))?;
        reader.budget.check()?;
        let gap: Vec<Fk> = reader.gap.iter().copied().filter(|f| f.0 < hi).collect();
        Ok(crate::scripthash::merge_before(
            n,
            vec![(history, false), (live, false), (gap, true)],
        ))
    }

    /// At least `n` of the oldest spenders of `reader` at or above fk `lo`,
    /// in fk order, or every one from `lo` when there are fewer, as
    /// [`Self::sh_spend_spenders_before`] reads them.
    pub fn sh_spend_spenders_from(
        &self,
        reader: &ShSpendReader,
        lo: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        let check = || reader.budget.check();
        let lists = self.sh_spend_read(|table| {
            Ok((
                table.create_fks_from(&reader.history_key, lo, n, &check)?,
                table.create_fks_from(&reader.live_key, lo, n, &check)?,
            ))
        })?;
        let (history, live) = lists.ok_or(StoreError::ShSpendUnavailable(
            rbitcoin_store::error::ShSpendRefusal::Building,
        ))?;
        reader.budget.check()?;
        let gap: Vec<Fk> = reader.gap.iter().copied().filter(|f| f.0 >= lo).collect();
        Ok(crate::scripthash::merge_from(
            n,
            vec![(history, false), (live, false), (gap, true)],
        ))
    }
}
