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
use crate::sh_spend_index::{sh_spend_history_key, sh_spend_live_key};

thread_local! {
    static SH_SPEND_READER_ALLOWED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Blocks above the spend index's applied height the reader reads from
/// the blocks themselves.
pub const SH_SPEND_READER_MAX_GAP: u32 = 8;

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

/// Store pages a reader page reads per ten create and spender entries in
/// the worst case, rounded up: every entry at one height, so the window
/// walk reads each entry's height and its block. Measured with
/// [`rbitcoin_store::read_count`]: 5034 pages for 4000 entries, 20087 for
/// 16000, 80287 for 64000 (1.26 pages per entry at most). Spread over
/// blocks of 100 entries, a page read 525 pages for 16000 entries and 536
/// for 64000.
pub const SH_SPEND_READER_PAGES_PER_10_ENTRIES: u64 = 13;

thread_local! {
    static SH_SPEND_READER_MAX_ENTRIES: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

/// Create and spender entries above which the reader is not used and the
/// cap answers: at [`SH_SPEND_READER_PAGES_PER_10_ENTRIES`] a reader page
/// of more entries can read more pages than a join of `cap` creates at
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

/// The spending transactions of one script with a complete history.
pub struct ShSpendReader {
    pub live_from: u32,
    /// History, live list and the spenders of the blocks above the applied
    /// height up to the view, in fk order, each once. Not yet checked
    /// against the view: a reader keeps those confirmed-strong at or below
    /// the view's height.
    pub spenders: Vec<Fk>,
    /// The spend index's applied height when the lists were read.
    pub applied: u32,
    /// Creates plus history and live entries, counted before the lists are
    /// read.
    pub entries: u64,
    /// The heavy turn when `entries` is above `--heavy-sh-creates`, held
    /// for the whole page.
    _admit: crate::scripthash::JoinAdmit,
}

impl Query {
    /// The reader of `scripthash` at `view`, when this thread holds
    /// [`ShSpendReaderAllowed`], the index is on, the script is tracked
    /// with a complete history, the applied height is known, the view is
    /// at most [`SH_SPEND_READER_MAX_GAP`] blocks above it, and its
    /// `creates` plus list entries are at most
    /// [`sh_spend_reader_max_entries`]. Above `--heavy-sh-creates` entries
    /// it takes the heavy turn before it reads the lists.
    pub fn sh_spend_reader(
        &self,
        scripthash: &[u8; 32],
        creates: u32,
        view: &ChainView,
    ) -> Result<Option<ShSpendReader>, QueryError> {
        if !SH_SPEND_READER_ALLOWED.with(std::cell::Cell::get) || !self.sh_spend_index_enabled() {
            return Ok(None);
        }
        // The applied height is read before the lists. A block applied in
        // between adds spenders above it, which the view check drops. A
        // block undone in between takes out spenders of a block the view
        // holds only if the view is no longer live, which ends the read.
        let Some((live_from, done)) = self.sh_spend.snapshot().and_then(|k| {
            k.keys
                .get(scripthash)
                .map(|l| (*l, k.history_done.contains(scripthash)))
        }) else {
            return Ok(None);
        };
        if !done {
            return Ok(None);
        }
        let Some(applied) = self.sh_spend.applied_height() else {
            return Ok(None);
        };
        if view.height.0 > applied.saturating_add(SH_SPEND_READER_MAX_GAP) {
            return Ok(None);
        }
        let history_key = sh_spend_history_key(scripthash);
        let live_key = sh_spend_live_key(scripthash);
        let entries = {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Ok(None);
            };
            u64::from(creates)
                + u64::from(table.create_count(&history_key)?)
                + u64::from(table.create_count(&live_key)?)
        };
        let bound = SH_SPEND_READER_MAX_ENTRIES
            .with(std::cell::Cell::get)
            .unwrap_or_else(|| sh_spend_reader_max_entries(self.max_sh_creates()));
        if entries > bound {
            rbitcoin_log::debug!(
                Query,
                "sh-spend-index: reader not used entries={entries} bound={bound}"
            );
            return Ok(None);
        }
        let admit = self.heavy_turn(u32::try_from(entries).unwrap_or(u32::MAX))?;
        let (history, live) = {
            let guard = self.sh_spend.table_read();
            let Some(table) = guard.as_ref() else {
                return Ok(None);
            };
            (
                table.create_fks(&history_key)?,
                table.create_fks(&live_key)?,
            )
        };
        let mut spenders = history;
        spenders.extend(live);
        for h in applied.saturating_add(1)..=view.height.0 {
            let Some((header_fk, _)) = self.header_at_height(Height(h))? else {
                return Ok(None);
            };
            let Some(fks) = self.header_tx_fks(header_fk, None)? else {
                return Ok(None);
            };
            if let Some(rows) = self
                .sh_block_rows(&fks, |k| k == scripthash)?
                .get(scripthash)
            {
                spenders.extend(rows.spends.iter().map(|s| s.spender_fk));
            }
        }
        // A view a reorg took out matches neither the lists nor the blocks
        // read for the gap.
        if !view.still_live(self)? {
            return Ok(None);
        }
        spenders.sort_unstable_by_key(|f| f.0);
        spenders.dedup();
        Ok(Some(ShSpendReader {
            live_from,
            spenders,
            applied,
            entries,
            _admit: admit,
        }))
    }
}
