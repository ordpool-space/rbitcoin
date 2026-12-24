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
use rbitcoin_store::scripthash_layout::head_key_from_full;
use rbitcoin_store::scripthash_mphf::mix_key16;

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

thread_local! {
    static SH_SPEND_READER_PAGE_BUDGET: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

/// Store pages a reader answer reads per ten create and spender entries in
/// the worst case, rounded up: every entry at one height, so the window
/// walk reads each entry's height and its block. Counted with
/// [`rbitcoin_store::read_count`]: 5034 pages for 4000 entries, 20087 for
/// 16000, 80287 for 64000 (1.26 pages per entry at most). Spread over
/// blocks of 100 entries, a page read 525 pages for 16000 entries and 536
/// for 64000.
pub const SH_SPEND_READER_PAGES_PER_10_ENTRIES: u64 = 13;

thread_local! {
    static SH_SPEND_READER_MAX_ENTRIES: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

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

/// While held, the reader on this thread takes `n` as its entry bound in
/// place of [`sh_spend_reader_max_entries`]. For tests whose scripts are
/// far above a small cap.
#[doc(hidden)]
#[must_use]
pub struct ShSpendReaderMaxEntries {
    was: Option<u64>,
    _thread: std::marker::PhantomData<*const ()>,
}

#[doc(hidden)]
pub fn set_sh_spend_reader_max_entries(n: u64) -> ShSpendReaderMaxEntries {
    ShSpendReaderMaxEntries {
        was: SH_SPEND_READER_MAX_ENTRIES.with(|c| c.replace(Some(n))),
        _thread: std::marker::PhantomData,
    }
}

impl Drop for ShSpendReaderMaxEntries {
    fn drop(&mut self) {
        SH_SPEND_READER_MAX_ENTRIES.with(|c| c.set(self.was));
    }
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

/// While held, the reader on this thread takes `n` as its page budget in
/// place of [`sh_spend_reader_page_budget`]. For tests whose scripts are
/// far above a small cap.
#[doc(hidden)]
#[must_use]
pub struct ShSpendReaderPageBudget {
    was: Option<u64>,
    _thread: std::marker::PhantomData<*const ()>,
}

#[doc(hidden)]
pub fn set_sh_spend_reader_page_budget(n: u64) -> ShSpendReaderPageBudget {
    ShSpendReaderPageBudget {
        was: SH_SPEND_READER_PAGE_BUDGET.with(|c| c.replace(Some(n))),
        _thread: std::marker::PhantomData,
    }
}

impl Drop for ShSpendReaderPageBudget {
    fn drop(&mut self) {
        SH_SPEND_READER_PAGE_BUDGET.with(|c| c.set(self.was));
    }
}

/// The entry bound on this thread: [`set_sh_spend_reader_max_entries`]'s
/// while held, else [`sh_spend_reader_max_entries`] of `cap`.
pub(crate) fn sh_spend_reader_entry_limit(cap: u32) -> u64 {
    SH_SPEND_READER_MAX_ENTRIES
        .with(std::cell::Cell::get)
        .unwrap_or_else(|| sh_spend_reader_max_entries(cap))
}

/// The page budget on this thread: [`set_sh_spend_reader_page_budget`]'s
/// while held, else [`sh_spend_reader_page_budget`] of `cap`.
pub(crate) fn sh_spend_reader_page_limit(cap: u32) -> u64 {
    SH_SPEND_READER_PAGE_BUDGET
        .with(std::cell::Cell::get)
        .unwrap_or_else(|| sh_spend_reader_page_budget(cap))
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
    pub live_from: u32,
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
    /// History and live entries, counted before any list is read.
    pub listed: u64,
    history_key: [u8; 32],
    live_key: [u8; 32],
    /// The spend index's applied height when the lists were read.
    pub applied: u32,
    /// Creates plus history and live entries, counted before the lists are
    /// read.
    pub entries: u64,
    /// Another script's creates are on the script's create list
    /// (`sh_shares_create_list`): a page keeps the creates that pay the
    /// script.
    pub(crate) shared: bool,
    /// The answer's page budget, counted from before the lists were read;
    /// its limit includes the pages the gap took.
    pub budget: ShSpendReadBudget,
    /// The heavy turn when `entries` is above `--heavy-sh-creates`, held
    /// for the whole page.
    _admit: crate::scripthash::JoinAdmit,
}

/// Which bound a reader answer runs under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendBound {
    /// A page: [`sh_spend_reader_page_budget`], checked while it reads.
    Pages,
    /// An unpaged answer: [`sh_spend_reader_max_entries`], checked before
    /// the lists are read.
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
    /// [`Self::sh_spend_reader_or_miss`] without the reason.
    pub fn sh_spend_reader(
        &self,
        scripthash: &[u8; 32],
        creates: u32,
        view: &ChainView,
    ) -> Result<Option<ShSpendReader>, QueryError> {
        Ok(self
            .sh_spend_reader_or_miss(scripthash, creates, view, ShSpendBound::Pages)?
            .ok())
    }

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
    /// turn before it reads the lists.
    ///
    /// [`ShSpendRefusal::PageBudget`]: rbitcoin_store::error::ShSpendRefusal::PageBudget
    /// [`ShSpendRefusal::ViewAhead`]: rbitcoin_store::error::ShSpendRefusal::ViewAhead
    /// Otherwise the reason ([`ShSpendMiss`]). A view a disconnect took out
    /// while the lists were read is [`StoreError::Stale`].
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
        let live_from = match self.sh_spend.coverage(scripthash, creates) {
            None | Some(ShSpendCoverage::BelowThreshold) => return Ok(Err(ShSpendMiss::Unused)),
            Some(ShSpendCoverage::Building) => return refused(ShSpendRefusal::Building),
            Some(ShSpendCoverage::Complete { live_from }) => live_from,
        };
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
        let admit = self.heavy_turn(u32::try_from(entries).unwrap_or(u32::MAX))?;
        // A page reads its lists by range from the cursor's bound; an
        // unpaged answer needs every spender.
        let mut spenders = Vec::new();
        if bound == ShSpendBound::Entries {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Ok(Err(ShSpendMiss::Unused));
            };
            #[cfg(debug_assertions)]
            self.sh_spend_list_loads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            spenders = table.create_fks(&history_key)?;
            spenders.extend(table.create_fks(&live_key)?);
        }
        let mut gap = Vec::new();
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
            if let Some(rows) = self
                .sh_block_rows(&fks, |k| k == scripthash)?
                .get(scripthash)
            {
                gap.extend(rows.spends.iter().map(|s| s.spender_fk));
            }
            if gap_budget.check().is_err() {
                return refused(ShSpendRefusal::ViewAhead);
            }
        }
        // A view a reorg took out matches neither the lists nor the blocks
        // read for the gap.
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        gap.sort_unstable_by_key(|f| f.0);
        gap.dedup();
        budget.limit = budget.limit.saturating_add(gap_budget.pages());
        if bound == ShSpendBound::Entries {
            spenders.extend(gap.iter().copied());
            spenders.sort_unstable_by_key(|f| f.0);
            spenders.dedup();
        }
        Ok(Ok(ShSpendReader {
            live_from,
            spenders,
            gap,
            listed: entries - u64::from(creates),
            history_key,
            live_key,
            applied,
            entries,
            shared: self.sh_shares_create_list(scripthash)?,
            budget,
            _admit: admit,
        }))
    }

    /// `creates` plus the entries of the script's history and live lists;
    /// `None` with the index off.
    fn sh_spend_entries(&self, sh: &[u8; 32], creates: u32) -> Result<Option<u64>, QueryError> {
        let guard = self.sh_spend.table_read();
        let Some(table) = guard.as_ref() else {
            return Ok(None);
        };
        Ok(Some(
            u64::from(creates)
                + u64::from(table.create_count(&sh_spend_history_key(sh))?)
                + u64::from(table.create_count(&sh_spend_live_key(sh))?),
        ))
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
        let tag = mix_key16(&head_key_from_full(sh));
        let same_tag: Vec<[u8; 32]> = self
            .sh_spend
            .keys_read()
            .iter()
            .flat_map(|k| k.keys.keys())
            .filter(|k| *k != sh && mix_key16(&head_key_from_full(k)) == tag)
            .copied()
            .collect();
        for other in same_tag {
            if self.sh_same_head_word(sh, &other)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// At least `n` of the newest spenders of `reader` below fk `hi`, in fk
    /// order, or every one below `hi` when there are fewer (see
    /// [`ScriptHashTable::create_fks_before`]): history, live list and gap,
    /// each read from the page that holds `hi`. Checks the reader's budget
    /// after the lists.
    ///
    /// [`ScriptHashTable::create_fks_before`]: rbitcoin_store::scripthash::ScriptHashTable::create_fks_before
    pub fn sh_spend_spenders_before(
        &self,
        reader: &ShSpendReader,
        hi: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        let (history, live) = {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Err(StoreError::ShSpendUnavailable(
                    rbitcoin_store::error::ShSpendRefusal::Building,
                ));
            };
            (
                table.create_fks_before(&reader.history_key, hi, n)?,
                table.create_fks_before(&reader.live_key, hi, n)?,
            )
        };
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
        let (history, live) = {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Err(StoreError::ShSpendUnavailable(
                    rbitcoin_store::error::ShSpendRefusal::Building,
                ));
            };
            (
                table.create_fks_from(&reader.history_key, lo, n)?,
                table.create_fks_from(&reader.live_key, lo, n)?,
            )
        };
        reader.budget.check()?;
        let gap: Vec<Fk> = reader.gap.iter().copied().filter(|f| f.0 >= lo).collect();
        Ok(crate::scripthash::merge_from(
            n,
            vec![(history, false), (live, false), (gap, true)],
        ))
    }
}
