//! Electrum scripthash history / balance / UTXO.
//!
//! Index rows are create_tx_fk only ([`ScriptHashRecord`]). Expand to
//! [`ScriptHashOutpoint`] by loading Class A outputs and matching SHA256(spk).
//! Spentness/heights from spends + Class C.

use super::*;
use rbitcoin_store::{output_flags, script_hash, spent_abs, IdxBodyMode, SpendSlotRun};
use std::sync::Arc;

/// Whether mempool/electrs, run without `--index-unspendables`, leaves an
/// output paying `script` out of every scripthash view: its first opcode is
/// of class `ReturnOp` or `IllegalOp` in the legacy context (mempool/electrs
/// `e55bd2a4`: `is_spendable`, `src/util/transaction.rs:72`, through
/// `is_provably_unspendable_`, `src/util/script.rs:20`; applied in
/// `add_transaction`, `src/new_index/schema.rs:1547`, and to the mempool
/// in `src/new_index/mempool.rs:563`). That is `OP_RETURN`, `OP_RESERVED`,
/// `OP_VER`, `OP_VERIF`, `OP_VERNOTIF`, `OP_RESERVED1`, `OP_RESERVED2`,
/// the opcodes disabled in legacy script, and `0xba` to `0xff`. An empty
/// script is indexed.
///
/// A spend of such an output is left out as well. electrs writes a spend
/// row for every prevout, but its bitcoind never admits such a spend: the
/// script fails. Here a trusted-session script fault is warn-and-applied
/// ([`rbitcoin_consensus::reason_is_warn_and_apply`]), so the spend side
/// applies the same rule and the scripthash keeps no history.
pub fn electrs_skips_script(script: &[u8]) -> bool {
    use bitcoin::opcodes::{Class, ClassifyContext, Opcode};
    script.first().is_some_and(|b| {
        matches!(
            Opcode::from(*b).classify(ClassifyContext::Legacy),
            Class::ReturnOp | Class::IllegalOp
        )
    })
}

thread_local! {
    static MAX_SH_CREATES_LIFTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// [`set_offset_walk_chunk`] on this thread.
    static OFFSET_WALK_CHUNK_SET: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// List entries the current offset walk took, for its log line.
    static OFFSET_WALKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The [`heavy_turn_job`] on this thread holds the heavy turn.
    static HEAVY_TURN_GRANTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A heavy join in the [`heavy_turn_job`] on this thread found the turn
    /// taken and refused.
    static HEAVY_TURN_REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Run `f`, one blocking job of an API read, and report whether a heavy join
/// inside it refused. `grant` is a permit of [`Query::heavy_sh_join`] the
/// caller awaited on its task. With it, every heavy join in `f` runs under
/// that turn. Without it, a heavy join that finds the turn taken returns
/// [`StoreError::Rejected`] at once instead of waiting on this thread. The
/// caller then awaits the turn with no blocking thread and no store permit
/// and runs `f` again with the grant, handing it the refused value so state
/// moved through `f` comes back (`rbitcoin_net::blocking_heavy_turn`). A
/// waiter therefore holds neither.
pub fn heavy_turn_job<T>(
    grant: Option<tokio::sync::OwnedSemaphorePermit>,
    f: impl FnOnce() -> T,
) -> (T, bool) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            HEAVY_TURN_GRANTED.with(|c| c.set(false));
            HEAVY_TURN_REFUSED.with(|c| c.set(false));
        }
    }
    let _reset = Reset;
    HEAVY_TURN_GRANTED.with(|c| c.set(grant.is_some()));
    HEAVY_TURN_REFUSED.with(|c| c.set(false));
    let value = f();
    drop(grant);
    (value, HEAVY_TURN_REFUSED.with(std::cell::Cell::get))
}

#[cfg(debug_assertions)]
type ShPostingGapHook = fn(&Query) -> Result<(), QueryError>;

#[cfg(debug_assertions)]
thread_local! {
    static SH_POSTING_GAP: std::cell::Cell<Option<ShPostingGapHook>> =
        const { std::cell::Cell::new(None) };
}

/// One-shot hook after the durable posting list is read and before the
/// pending RAM list. Tests commit write-behind in that gap.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_sh_posting_gap_for_test(hook: Option<ShPostingGapHook>) {
    SH_POSTING_GAP.with(|slot| slot.set(hook));
}

#[cfg(debug_assertions)]
fn note_sh_posting_gap(query: &Query) -> Result<(), QueryError> {
    if let Some(hook) = SH_POSTING_GAP.with(|slot| slot.take()) {
        hook(query)?;
    }
    Ok(())
}

#[cfg(not(debug_assertions))]
fn note_sh_posting_gap(_query: &Query) -> Result<(), QueryError> {
    Ok(())
}

#[cfg(debug_assertions)]
type ShPageScanHook = fn(&Query);

#[cfg(debug_assertions)]
thread_local! {
    static SH_PAGE_SCAN: std::cell::Cell<Option<ShPageScanHook>> =
        const { std::cell::Cell::new(None) };
}

/// One-shot hook at the start of the spend read of a newest page. Tests use
/// it to check that the heavy turn is still held after the admit block.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_sh_page_scan_hook_for_test(hook: Option<ShPageScanHook>) {
    SH_PAGE_SCAN.with(|slot| slot.set(hook));
}

#[cfg(debug_assertions)]
fn note_sh_page_scan(query: &Query) {
    if let Some(hook) = SH_PAGE_SCAN.with(|slot| slot.take()) {
        hook(query);
    }
}

#[cfg(not(debug_assertions))]
fn note_sh_page_scan(_query: &Query) {}

#[cfg(debug_assertions)]
thread_local! {
    static SH_PAGE_BODY: std::cell::Cell<Option<ShPageScanHook>> =
        const { std::cell::Cell::new(None) };
}

/// One-shot hook before a newest page decodes its rows' bodies, after its
/// spend read. Tests use it to check which turn that decode runs under.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_sh_page_body_hook_for_test(hook: Option<ShPageScanHook>) {
    SH_PAGE_BODY.with(|slot| slot.set(hook));
}

#[cfg(debug_assertions)]
fn note_sh_page_body(query: &Query) {
    if let Some(hook) = SH_PAGE_BODY.with(|slot| slot.take()) {
        hook(query);
    }
}

#[cfg(not(debug_assertions))]
fn note_sh_page_body(_query: &Query) {}

#[cfg(debug_assertions)]
thread_local! {
    static BLOCK_TOUCH_READ: std::cell::Cell<Option<ShPageScanHook>> =
        const { std::cell::Cell::new(None) };
}

/// One-shot hook in [`Query::block_touch`] after the header read, before
/// the set is built. Tests use it to reorg inside that window.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_block_touch_hook_for_test(hook: Option<ShPageScanHook>) {
    BLOCK_TOUCH_READ.with(|slot| slot.set(hook));
}

#[cfg(debug_assertions)]
fn note_block_touch_read(query: &Query) {
    if let Some(hook) = BLOCK_TOUCH_READ.with(|slot| slot.take()) {
        hook(query);
    }
}

#[cfg(not(debug_assertions))]
fn note_block_touch_read(_query: &Query) {}

/// While held, an unpaged join on this thread skips `--max-sh-creates`.
/// `--heavy-sh-creates` still applies. The Esplora unix socket's
/// `/internal/{address,scripthash}` totals hold one for the request: the
/// operator chose who can open that socket. Electrum, Esplora TCP, and the
/// public routes on the socket never take one, so they keep the cap. Not
/// `Send`: it stays on the blocking thread that runs the request.
#[must_use]
pub struct MaxShCreatesLifted {
    was: bool,
    _thread: std::marker::PhantomData<*const ()>,
}

pub fn lift_max_sh_creates() -> MaxShCreatesLifted {
    MaxShCreatesLifted {
        was: MAX_SH_CREATES_LIFTED.with(|c| c.replace(true)),
        _thread: std::marker::PhantomData,
    }
}

impl Drop for MaxShCreatesLifted {
    fn drop(&mut self) {
        MAX_SH_CREATES_LIFTED.with(|c| c.set(self.was));
    }
}

/// [`StoreError::ShTxOutputsCap`] for a transaction of `n_out` outputs
/// above [`sh_outputs_bound`] of `cap` (0: no cap). Checked from its
/// `create.loc` row before its body is decoded: a create's whole output
/// body decodes at once, so a transaction past the bound would hold that
/// many decoded outputs however few of them pay the script.
fn refuse_tx_outputs_past(n_out: u64, cap: u32) -> Result<(), QueryError> {
    if cap > 0 && n_out > sh_outputs_bound(cap) {
        return Err(StoreError::ShTxOutputsCap {
            outputs: u32::try_from(n_out).unwrap_or(u32::MAX),
            cap,
        });
    }
    Ok(())
}

/// [`StoreError::ShOutputsCap`] once `extra`, the outputs paying the script
/// beyond the first of each transaction, passes [`sh_outputs_bound`] of
/// `cap` (0: no cap). Every row of a newest page pays the script or spends
/// from it at least once, so the extra outputs, not the rows, are what such
/// a page can hold without bound.
fn refuse_extra_outputs_past(extra: u64, cap: u32) -> Result<(), QueryError> {
    if cap > 0 && extra > sh_outputs_bound(cap) {
        return Err(StoreError::ShOutputsCap {
            outputs: u32::try_from(extra).unwrap_or(u32::MAX),
            cap,
        });
    }
    Ok(())
}

/// The outputs of `wave` beyond the first of each transaction they belong
/// to. Summing this per wave counts each transaction's first output once,
/// because a create's outputs never span two waves:
/// [`Query::for_each_create_wave`] splits only between creates, and puts a
/// create whose `n_out` alone exceeds the wave budget into a wave of its
/// own.
fn extra_outputs_of(wave: &[ScriptHashOutpoint]) -> u64 {
    let mut fks: Vec<u64> = wave.iter().map(|o| o.create_tx_fk.0).collect();
    fks.sort_unstable();
    fks.dedup();
    (wave.len() - fks.len()) as u64
}

/// Outputs a scripthash read under `--max-sh-creates` = `cap` may hold
/// before it is refused; `cap` 0 has no bound. It bounds the outputs paying
/// the script that an unpaged read expands ([`StoreError::ShOutputsCap`]),
/// the outputs beyond the first of each transaction on a newest page no
/// longer than its limit (the same error), and the outputs of one
/// transaction paying the script, checked before its decode
/// ([`StoreError::ShTxOutputsCap`]).
///
/// The cap counts creates, the transactions paying the script, and a read
/// is admitted on that count. A transaction can pay the script more than
/// once and can carry more outputs than the cap, so an outputs bound equal
/// to the cap would refuse scripts the create cap admits. The bound is the
/// spend-index reader's entry bound
/// ([`crate::sh_spend_reader::sh_spend_reader_max_entries`]), which bounds
/// the same unpaged answers, counting outputs in place of creates, when the
/// reader serves them: one answer is held to the same number of outputs
/// whichever path serves it. A refused unpaged read holds at most this many
/// outputs plus one decode wave, and one decode holds at most the wave
/// budget ([`SH_JOIN_WAVE_OUTPUTS`], at most the cap) or, for a single
/// transaction larger than that, this bound.
pub fn sh_outputs_bound(cap: u32) -> u64 {
    crate::sh_spend_reader::sh_spend_reader_max_entries(cap)
}

/// Class A expand / spend-join wave. Bounds decoded `txout` pages in RAM.
#[doc(hidden)]
pub const SH_JOIN_WAVE: usize = 4096;

/// Creates whose `create.loc` rows a height-ascending page reads in one
/// batch ([`Query::join_page_waves`]). Bounds the rows held and the rows
/// read past the page's stop.
#[doc(hidden)]
pub const SH_PAGE_LOC_CHUNK: usize = 1024;

/// Decoded outputs one unpaged expand wave holds at most, counting every
/// output of each create (`create.loc` `n_out`), so a wave's decode is
/// bounded by outputs and not only by creates. A create with more outputs
/// than this is a wave of its own.
#[doc(hidden)]
pub const SH_JOIN_WAVE_OUTPUTS: u64 = 16_384;

/// The outputs paying one script that an unpaged read has expanded so far.
///
/// The read is admitted on its create count, which is a lower bound: every
/// create pays the script at least once, and one create can pay it many
/// times. Each expanded wave adds its outputs here, and the read refuses
/// past its [`OutputsBound`] and takes the heavy turn past
/// `--heavy-sh-creates`, so what one read holds is bounded by outputs, not
/// by transactions.
struct UnpagedOutputs<'q> {
    outputs: u64,
    bound: OutputsBound,
    heavy_held: bool,
    // Debug drops the probe before the turn, as the unpaged join does.
    #[cfg(debug_assertions)]
    _probe: Option<ShJoinProbeGuard<'q>>,
    _turn: Option<JoinAdmit>,
    _query: std::marker::PhantomData<&'q Query>,
}

/// What an unpaged read's output count is refused past.
#[derive(Clone, Copy)]
enum OutputsBound {
    /// [`sh_outputs_bound`] of `--max-sh-creates`
    /// ([`StoreError::ShOutputsCap`]), none while this thread holds
    /// [`MaxShCreatesLifted`].
    Cap,
    /// The spend-index reader's entry bound
    /// ([`crate::sh_spend_reader::sh_spend_reader_max_entries`]): the
    /// count starts at the reader's list entries, so outputs take the place
    /// of the creates its admit counted, and past it the answer is
    /// [`ShSpendRefusal::PageBudget`], the reader's own refusal.
    ///
    /// [`ShSpendRefusal::PageBudget`]: rbitcoin_store::error::ShSpendRefusal::PageBudget
    Reader { max_entries: u64 },
}

impl UnpagedOutputs<'_> {
    /// A count for a read already admitted heavy (`heavy_held`) or light.
    fn new(heavy_held: bool) -> Self {
        Self::counting(0, OutputsBound::Cap, heavy_held)
    }

    /// A count for an unpaged answer the spend-index reader serves: it
    /// starts at the reader's list entries, is bounded by its entry bound
    /// at `cap`, and the reader holds the heavy turn when its entries were
    /// above `heavy` ([`Query::heavy_turn`]).
    fn for_reader(reader: &crate::sh_spend_reader::ShSpendReader, cap: u32, heavy: u32) -> Self {
        Self::counting(
            reader.listed,
            OutputsBound::Reader {
                max_entries: crate::sh_spend_reader::sh_spend_reader_entry_limit(cap),
            },
            heavy > 0 && reader.entries > u64::from(heavy),
        )
    }

    fn counting(outputs: u64, bound: OutputsBound, heavy_held: bool) -> Self {
        Self {
            outputs,
            bound,
            heavy_held,
            #[cfg(debug_assertions)]
            _probe: None,
            _turn: None,
            _query: std::marker::PhantomData,
        }
    }
}
/// Electrum Cash catch-up. About eight weeks at 144 blocks a day.
#[doc(hidden)]
pub const MAX_HISTORY_WINDOW: u32 = 8_064;
/// Strong creates read from the posting tail while the page bound is open.
#[doc(hidden)]
pub const NEWEST_TAIL_CHUNK: usize = 256;

#[doc(hidden)]
pub struct NewestPageScan {
    pub high: u32,
    pub strict: bool,
    /// The cursor's fk when `strict`: its place inside `high`.
    pub after_fk: Option<Fk>,
    /// Lowest height an oldest-first page without a cursor starts at.
    pub low: u32,
}

#[doc(hidden)]
pub struct SpendHit {
    pub spender: Fk,
    pub height: u32,
    pub parent: Fk,
    pub vout: u32,
}

/// Strong creates that can still land on a newest-first page.
///
/// `bound` is the height of the limit-th counted create. `None` means the
/// posting list is shorter than the limit, so `creates` is the whole set
/// and the caller reads those spend slots instead of scanning blocks.
#[doc(hidden)]
pub struct NewestWindow {
    pub bound: Option<u32>,
    pub creates: Vec<(u32, Fk)>,
}

/// One answer of a range read: at least `n` fks next to the bound, or every
/// one on that side (`complete`, or fewer than `n`).
#[doc(hidden)]
pub type RangePart = (Vec<Fk>, bool);

/// Joins the answers of several lists read below one bound with `n`
/// ([`rbitcoin_store::scripthash::ScriptHashTable::create_fks_before`]): fk
/// order, each once, and nothing below the highest first fk of a list
/// that returned only its newest `n`, because entries of the other lists
/// below that fk may still be unread. The join keeps that list's `n`, so
/// fewer than `n` means every list is complete.
#[doc(hidden)]
pub fn merge_before(n: usize, parts: Vec<RangePart>) -> Vec<Fk> {
    let cut = parts
        .iter()
        .filter(|(fks, complete)| !complete && fks.len() >= n)
        .filter_map(|(fks, _)| fks.first().map(|f| f.0))
        .max();
    let mut out: Vec<Fk> = parts
        .into_iter()
        .flat_map(|(fks, _)| fks)
        .filter(|f| cut.is_none_or(|c| f.0 >= c))
        .collect();
    out.sort_unstable_by_key(|f| f.0);
    out.dedup();
    out
}

/// [`merge_before`] from a lower bound: nothing above the lowest last fk of
/// a list that returned only its oldest `n`.
#[doc(hidden)]
pub fn merge_from(n: usize, parts: Vec<RangePart>) -> Vec<Fk> {
    let cut = parts
        .iter()
        .filter(|(fks, complete)| !complete && fks.len() >= n)
        .filter_map(|(fks, _)| fks.last().map(|f| f.0))
        .min();
    let mut out: Vec<Fk> = parts
        .into_iter()
        .flat_map(|(fks, _)| fks)
        .filter(|f| cut.is_none_or(|c| f.0 <= c))
        .collect();
    out.sort_unstable_by_key(|f| f.0);
    out.dedup();
    out
}

/// Reads at least `n` fks below the first argument (or from it), as
/// [`merge_before`] and [`merge_from`] join them.
type RangeRead<'r> = dyn FnMut(u64, usize) -> Result<Vec<Fk>, QueryError> + 'r;

/// Fks a list read by range gives per call of an offset walk: large, so
/// the search for the page that holds the bound is paid rarely.
const OFFSET_WALK_CHUNK: usize = 1 << 16;

/// While held, an offset walk on this thread reads `n` fks per call in
/// place of [`OFFSET_WALK_CHUNK`]. For tests whose lists are shorter than
/// one chunk.
#[doc(hidden)]
#[must_use]
pub struct OffsetWalkChunk {
    was: Option<usize>,
    _thread: std::marker::PhantomData<*const ()>,
}

#[doc(hidden)]
pub fn set_offset_walk_chunk(n: usize) -> OffsetWalkChunk {
    OffsetWalkChunk {
        was: OFFSET_WALK_CHUNK_SET.with(|c| c.replace(Some(n.max(1)))),
        _thread: std::marker::PhantomData,
    }
}

impl Drop for OffsetWalkChunk {
    fn drop(&mut self) {
        OFFSET_WALK_CHUNK_SET.with(|c| c.set(self.was));
    }
}

/// One list walked by fk from its newest end, or with `asc` its oldest.
pub(crate) struct FkWalk {
    asc: bool,
    /// Fks read and not yet taken, in walking order.
    buf: std::collections::VecDeque<Fk>,
    /// The next read's bound: below it from the newest end, from it from
    /// the oldest.
    bound: u64,
    done: bool,
}

impl FkWalk {
    fn new(asc: bool) -> Self {
        Self {
            asc,
            buf: std::collections::VecDeque::new(),
            bound: if asc { 0 } else { u64::MAX },
            done: false,
        }
    }

    /// A walk whose first read starts at fk `bound` (`asc`) or below it.
    pub(crate) fn from(asc: bool, bound: u64) -> Self {
        Self {
            bound,
            ..Self::new(asc)
        }
    }

    /// No fk is left and the list may hold more.
    pub(crate) fn needs_fill(&self) -> bool {
        self.buf.is_empty() && !self.done
    }

    /// Read the next fks when none are left: fewer than asked means the
    /// list ends there.
    fn fill(&mut self, read: &mut RangeRead<'_>) -> Result<(), QueryError> {
        let n = OFFSET_WALK_CHUNK_SET
            .with(std::cell::Cell::get)
            .unwrap_or(OFFSET_WALK_CHUNK);
        self.fill_with(n, read)
    }

    /// [`Self::fill`] reading `n` fks at a time.
    pub(crate) fn fill_with(
        &mut self,
        n: usize,
        read: &mut RangeRead<'_>,
    ) -> Result<(), QueryError> {
        if !self.needs_fill() {
            return Ok(());
        }
        let chunk = read(self.bound, n)?;
        self.done = chunk.len() < n;
        if self.asc {
            if let Some(last) = chunk.last() {
                self.bound = last.0.saturating_add(1);
            }
            self.buf.extend(chunk);
        } else {
            if let Some(first) = chunk.first() {
                self.bound = first.0;
            }
            self.buf.extend(chunk.into_iter().rev());
        }
        Ok(())
    }

    /// The next fk of either walk in walking order, once when both hold it.
    pub(crate) fn next_of(a: &mut Self, b: &mut Self) -> Option<Fk> {
        let first = match (a.buf.front(), b.buf.front()) {
            (None, None) => return None,
            (Some(x), None) => *x,
            (None, Some(y)) => *y,
            (Some(x), Some(y)) => {
                if (x.0 > y.0) != a.asc {
                    *x
                } else {
                    *y
                }
            }
        };
        if a.buf.front() == Some(&first) {
            a.buf.pop_front();
        }
        if b.buf.front() == Some(&first) {
            b.buf.pop_front();
        }
        Some(first)
    }
}

/// Expanded Electrum create outpoint (Class A + height joins).
///
/// Store index only holds [`ScriptHashRecord`] (scripthash + create_tx_fk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptHashOutpoint {
    pub scripthash: [u8; 32],
    pub create_tx_fk: rbitcoin_primitives::Fk,
    pub vout: u32,
    pub txid: [u8; 32],
    pub value: i64,
    pub create_height: u32,
    /// Core `CScript::IsUnspendable`. Never a coin: history keeps the tx;
    /// balance, listunspent, and funded stats skip the output.
    pub unspendable: bool,
}

impl ScriptHashOutpoint {
    /// Sats this output funds as a coin: `0` when unspendable.
    pub fn coin_value(&self) -> i64 {
        if self.unspendable {
            0
        } else {
            self.value
        }
    }
}

/// Electrum `blockchain.scripthash.get_history` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptHashHistoryItem {
    pub height: i64,
    pub txid: [u8; 32],
    /// Class A create fk when known (confirmed SH join). `NULL` for mempool-only rows.
    pub tx_fk: rbitcoin_primitives::Fk,
    /// Electrum 1.4 `fee` on unconfirmed rows (`height` 0 or `-1`). Confirmed: `None`.
    pub fee: Option<i64>,
}

/// Light history row (mempool.space `/txs/summary` shape without `time`
/// or `tx_position`; those are filled when the row is serialized).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptHashTxSummary {
    pub txid: [u8; 32],
    pub value: i64,
    pub height: i64,
    /// Confirmed Class A fk. `NULL` when the row has no stored body.
    pub tx_fk: rbitcoin_primitives::Fk,
}

/// Sort order for [`apply_history_filter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum HistoryOrder {
    /// Electrum: ascending height.
    #[default]
    HeightAsc,
    /// Esplora chain pages: newest first, height desc, then block position
    /// desc (the tx fk, which follows the block's tx order), as electrs
    /// orders `TxHistoryKey { confirmed_height, tx_position }` in reverse.
    NewestFirst,
    /// Esplora `order=asc`: the exact reverse of [`Self::NewestFirst`],
    /// height asc, then block position asc.
    OldestFirst,
}

impl HistoryOrder {
    /// Oldest rows first ([`Self::HeightAsc`], [`Self::OldestFirst`]).
    pub fn ascending(self) -> bool {
        !matches!(self, Self::NewestFirst)
    }
}

/// Immutable filter for history lists (Electrum windows + Esplora paging).
///
/// Height window: confirmed rows with `height ∈ [from_height, to_height)` when
/// `to_height` is `Some`. `to_height: None` means no upper bound. Callers that
/// need BCH `to_height=-1` (include mempool) handle mempool separately and pass
/// `to_height: None` for the confirmed slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryFilter {
    /// Inclusive lower bound on `item.height` (default 0).
    pub from_height: u32,
    /// Exclusive upper bound on `item.height`, or open.
    pub to_height: Option<i64>,
    /// Max items after window / cursor (Esplora uses 25).
    pub limit: Option<usize>,
    /// Esplora `last_seen_txid`: after sort, drop through this txid (inclusive), keep following.
    pub after_txid: Option<[u8; 32]>,
    pub order: HistoryOrder,
    /// A missing `after_txid` keeps rows strictly older than that tx in
    /// newest-first order instead of clearing the page. `cursor_missing`
    /// stays set so the caller can see this scripthash did not contain it.
    /// Single-address pages leave this false.
    pub after_absent_keeps_older: bool,
    /// Confirmed height and fk of `after_txid`. The newest-page walk fills
    /// this when `after_absent_keeps_older` is set. `None` keeps every row
    /// the walk already bounded.
    pub after_height: Option<(i64, Fk)>,
    /// Rows skipped after the window, the order and the cursor, before
    /// `limit`: a classic page number is `offset = page * limit`.
    pub offset: usize,
}

impl Default for HistoryFilter {
    fn default() -> Self {
        Self {
            from_height: 0,
            to_height: None,
            limit: None,
            after_txid: None,
            order: HistoryOrder::HeightAsc,
            after_absent_keeps_older: false,
            after_height: None,
            offset: 0,
        }
    }
}

impl HistoryFilter {
    pub fn open() -> Self {
        Self::default()
    }

    /// Electrum Cash-style window (`to_height` exclusive; `None` = open).
    pub fn height_window(from_height: u32, to_height: Option<i64>) -> Self {
        Self {
            from_height,
            to_height,
            limit: None,
            after_txid: None,
            order: HistoryOrder::HeightAsc,
            after_absent_keeps_older: false,
            after_height: None,
            offset: 0,
        }
    }

    /// Esplora confirmed chain page (newest first, 25, optional cursor).
    pub fn esplora_chain_page(after_txid: Option<[u8; 32]>) -> Self {
        Self {
            from_height: 0,
            to_height: None,
            limit: Some(25),
            after_txid,
            order: HistoryOrder::NewestFirst,
            after_absent_keeps_older: false,
            after_height: None,
            offset: 0,
        }
    }
}

/// Rows after [`apply_history_filter`].
///
/// `cursor_missing` is set when `after_txid` was given and that tx is not in
/// the history. `rows` is then empty, so a caller that serves them does not
/// restart the first page, unless `after_absent_keeps_older` kept the older
/// window. A cursor that is the last row is not missing: `rows` is empty and
/// `cursor_missing` is false (the next page).
#[derive(Debug)]
pub struct FilteredHistory<T> {
    pub rows: Vec<T>,
    pub cursor_missing: bool,
}

/// Apply [`HistoryFilter`] to an already-built history list (no store I/O).
///
/// Does not re-sort input beyond the filter's [`HistoryOrder`]. Window is applied
/// first, then order, then `after_txid`, then `offset`, then `limit`.
pub fn apply_history_filter(
    items: &[ScriptHashHistoryItem],
    filter: &HistoryFilter,
) -> FilteredHistory<ScriptHashHistoryItem> {
    let from = i64::from(filter.from_height);
    let mut out: Vec<ScriptHashHistoryItem> = items
        .iter()
        .filter(|i| {
            if i.height < from {
                return false;
            }
            if let Some(to) = filter.to_height {
                if i.height >= to {
                    return false;
                }
            }
            true
        })
        .cloned()
        .collect();

    match filter.order {
        HistoryOrder::HeightAsc => {
            out.sort_by(|a, b| a.height.cmp(&b.height).then_with(|| a.txid.cmp(&b.txid)));
        }
        HistoryOrder::OldestFirst => {
            out.sort_by(|a, b| {
                a.height
                    .cmp(&b.height)
                    .then_with(|| a.tx_fk.0.cmp(&b.tx_fk.0))
                    .then_with(|| a.txid.cmp(&b.txid))
            });
        }
        HistoryOrder::NewestFirst => {
            out.sort_by(|a, b| {
                b.height
                    .cmp(&a.height)
                    .then_with(|| b.tx_fk.0.cmp(&a.tx_fk.0))
                    .then_with(|| b.txid.cmp(&a.txid))
            });
        }
    }

    let mut cursor_missing = false;
    if let Some(after) = filter.after_txid {
        if let Some(pos) = out.iter().position(|i| i.txid == after) {
            out = out.split_off(pos.saturating_add(1));
        } else if filter.after_absent_keeps_older {
            // Not this scripthash. Keep rows strictly older than the cursor
            // so a merged page can still use them. `cursor_missing` tells
            // the caller the cursor itself was absent.
            cursor_missing = true;
            if let Some((high, at)) = filter.after_height {
                let by_fk = filter.order != HistoryOrder::HeightAsc;
                out.retain(|i| {
                    i.height < high
                        || (i.height == high
                            && if by_fk {
                                i.tx_fk.0 < at.0
                            } else {
                                i.txid < after
                            })
                });
            }
        } else {
            // Not this history. Empty, not the first page: a wallet that
            // retries the same cursor must not loop.
            cursor_missing = true;
            out.clear();
        }
    }

    out.drain(..filter.offset.min(out.len()));
    if let Some(lim) = filter.limit {
        if out.len() > lim {
            out.truncate(lim);
        }
    }
    FilteredHistory {
        rows: out,
        cursor_missing,
    }
}

/// Per page row, its value for the script and its height.
type PageNet = (HashMap<Fk, i64>, HashMap<Fk, u32>);

/// `filter` as a newest-first page applies it: a cursor absent from the
/// script keeps the rows older than it at the scan's height.
fn page_filter(filter: &HistoryFilter, scan: &NewestPageScan) -> HistoryFilter {
    let mut applied = filter.clone();
    if applied.after_absent_keeps_older {
        if scan.strict {
            applied.after_height = scan.after_fk.map(|fk| (i64::from(scan.high), fk));
        }
    }
    applied
}

#[doc(hidden)]
pub fn history_items_from_joined(
    joined: &[ShJoinedOut],
    filter: &HistoryFilter,
) -> FilteredHistory<ScriptHashHistoryItem> {
    let mut by_txid: BTreeMap<[u8; 32], (i64, Fk)> = BTreeMap::new();
    let to_excl = filter.to_height;
    for rec in joined {
        if let Some(to) = to_excl {
            if i64::from(rec.out.create_height) >= to {
                continue;
            }
        }
        let ch = i64::from(rec.out.create_height);
        by_txid
            .entry(rec.out.txid)
            .and_modify(|(h, fk)| {
                if ch < *h {
                    *h = ch;
                    *fk = rec.out.create_tx_fk;
                }
            })
            .or_insert((ch, rec.out.create_tx_fk));
        for sp in &rec.spenders {
            if let Some(to) = to_excl {
                if i64::from(sp.height) >= to {
                    continue;
                }
            }
            let sh = i64::from(sp.height);
            by_txid
                .entry(sp.txid)
                .and_modify(|(h, fk)| {
                    if sh < *h {
                        *h = sh;
                        *fk = sp.fk;
                    }
                })
                .or_insert((sh, sp.fk));
        }
    }
    let items: Vec<ScriptHashHistoryItem> = by_txid
        .into_iter()
        .map(|(txid, (height, tx_fk))| ScriptHashHistoryItem {
            height,
            txid,
            tx_fk,
            fee: None,
        })
        .collect();
    apply_history_filter(&items, filter)
}

thread_local! {
    static PAGE_FILL_ROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Joined outputs the page-full checks of a paged join read on this
/// thread ([`PageFill::add`]).
#[doc(hidden)]
pub fn page_fill_rows() -> u64 {
    PAGE_FILL_ROWS.with(std::cell::Cell::get)
}

/// [`Query::history_page_full`] of a join that grows by flushed waves,
/// kept as it grows: each wave is read once, so the checks of a page cost
/// its join, not the join so far once per wave. The rows are those of
/// [`history_items_from_joined`]: one per txid at its lowest height, a
/// create at or above `to_height` left out with its spenders, and a spend
/// at or above it left out.
#[doc(hidden)]
pub struct PageFill<'a> {
    filter: &'a HistoryFilter,
    by_txid: HashMap<[u8; 32], (i64, Fk)>,
    /// The rows inside the height window in the page's order read
    /// ascending: height, then [`Self::tie`], then txid.
    rows: std::collections::BTreeSet<(i64, u64, [u8; 32])>,
}

impl<'a> PageFill<'a> {
    pub fn new(filter: &'a HistoryFilter) -> Self {
        Self {
            filter,
            by_txid: HashMap::new(),
            rows: Default::default(),
        }
    }

    /// A height [`Self::note`] keeps is below `to_height`, so the window
    /// is this check.
    fn in_window(&self, height: i64) -> bool {
        height >= i64::from(self.filter.from_height)
    }

    /// Same-height order: block position (the fk) on Esplora pages, txid
    /// on Electrum's [`HistoryOrder::HeightAsc`] ([`apply_history_filter`]).
    fn tie(&self, fk: Fk) -> u64 {
        match self.filter.order {
            HistoryOrder::NewestFirst | HistoryOrder::OldestFirst => fk.0,
            HistoryOrder::HeightAsc => 0,
        }
    }

    fn note(&mut self, txid: [u8; 32], height: i64, fk: Fk) {
        if self.filter.to_height.is_some_and(|to| height >= to) {
            return;
        }
        let old = match self.by_txid.get(&txid).copied() {
            Some((old, _)) if old <= height => return,
            old => old,
        };
        if let Some((old, old_fk)) = old {
            self.rows.remove(&(old, self.tie(old_fk), txid));
        }
        self.by_txid.insert(txid, (height, fk));
        if self.in_window(height) {
            self.rows.insert((height, self.tie(fk), txid));
        }
    }

    /// Adds one flushed wave of the join.
    pub fn add(&mut self, joined: &[ShJoinedOut]) {
        PAGE_FILL_ROWS.with(|c| c.set(c.get().saturating_add(joined.len() as u64)));
        for rec in joined {
            let created = i64::from(rec.out.create_height);
            if self.filter.to_height.is_some_and(|to| created >= to) {
                continue;
            }
            self.note(rec.out.txid, created, rec.out.create_tx_fk);
            for sp in &rec.spenders {
                self.note(sp.txid, i64::from(sp.height), sp.fk);
            }
        }
    }

    /// [`Query::history_page_full`] of every wave added so far.
    pub fn full(&self) -> bool {
        let Some(limit) = self.filter.limit else {
            return false;
        };
        let need = self.filter.offset.saturating_add(limit);
        let Some(after) = self.filter.after_txid else {
            return self.rows.len() >= need;
        };
        let Some(&(height, fk)) = self.by_txid.get(&after) else {
            return false;
        };
        if !self.in_window(height) {
            return false;
        }
        let at = (height, self.tie(fk), after);
        let past = match self.filter.order {
            HistoryOrder::HeightAsc | HistoryOrder::OldestFirst => self
                .rows
                .range((std::ops::Bound::Excluded(at), std::ops::Bound::Unbounded))
                .take(need)
                .count(),
            HistoryOrder::NewestFirst => self.rows.range(..at).rev().take(need).count(),
        };
        past >= need
    }
}

#[doc(hidden)]
pub fn summaries_from_joined(
    joined: &[ShJoinedOut],
    filter: &HistoryFilter,
) -> FilteredHistory<ScriptHashTxSummary> {
    let FilteredHistory {
        rows: items,
        cursor_missing,
    } = history_items_from_joined(joined, filter);
    let mut net: HashMap<Fk, i64> = HashMap::new();
    for rec in joined {
        let funded = rec.out.coin_value();
        net.entry(rec.out.create_tx_fk)
            .and_modify(|v| *v = v.saturating_add(funded))
            .or_insert(funded);
        for sp in &rec.spender_fks {
            net.entry(*sp)
                .and_modify(|v| *v = v.saturating_sub(rec.out.value))
                .or_insert(0i64.saturating_sub(rec.out.value));
        }
    }
    FilteredHistory {
        rows: items
            .into_iter()
            .map(|it| ScriptHashTxSummary {
                txid: it.txid,
                value: net.get(&it.tx_fk).copied().unwrap_or(0),
                height: it.height,
                tx_fk: it.tx_fk,
            })
            .collect(),
        cursor_missing,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ScriptHashBalance {
    pub confirmed: i64,
    pub unconfirmed: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptHashUtxo {
    pub tx_hash: [u8; 32],
    pub tx_pos: u32,
    /// Confirmed: block height. Mempool: `0` (confirmed parents) or `-1` (unconfirmed parent).
    pub height: i64,
    pub value: i64,
    pub create_tx_fk: rbitcoin_primitives::Fk,
}

/// Listunspent order: height, then output index, each height's outputs
/// kept in the order they came (create fk, then vout).
pub(crate) fn sort_listunspent(out: &mut [ScriptHashUtxo]) {
    out.sort_by(|a, b| a.height.cmp(&b.height).then(a.tx_pos.cmp(&b.tx_pos)));
}

/// Script hashes of the outputs one block creates and spends
/// ([`Query::block_touch`]).
#[derive(Clone, Debug, Default)]
pub struct BlockTouch {
    scripthashes: std::collections::HashSet<[u8; 32]>,
}

impl BlockTouch {
    /// Whether the block touches `scripthash`: a set lookup, no store read.
    pub fn touches(&self, scripthash: &[u8; 32]) -> bool {
        self.scripthashes.contains(scripthash)
    }
}

/// Blocks whose [`BlockTouch`] [`Query::block_touch`] keeps: the tip and a
/// few heights before it. A catch-up over a longer gap reads the older
/// blocks again.
pub const BLOCK_TOUCH_KEEP: usize = 8;

/// A kept [`BlockTouch`]: block height, block hash, set.
pub type CachedTouch = (u32, [u8; 32], Arc<BlockTouch>);

/// Esplora-style confirmed chain stats for a scripthash.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ScriptHashChainStats {
    pub tx_count: u32,
    pub funded_txo_count: u32,
    pub funded_txo_sum: i64,
    pub spent_txo_count: u32,
    pub spent_txo_sum: i64,
}

#[derive(Clone)]
pub struct ShSpender {
    pub fk: Fk,
    pub txid: [u8; 32],
    pub height: u32,
}

#[derive(Clone)]
pub struct ShJoinedOut {
    pub out: ScriptHashOutpoint,
    pub spent: bool,
    pub spender_fks: Vec<Fk>,
    pub spenders: Vec<ShSpender>,
}

/// Last scripthash expand+spend join for one Electrum connection.
///
/// Holds BALANCE-level outs + spentness. Identity is filled in place on
/// history / listunspent. Invalid once the published tip **hash** moves
/// (including a same-height replace).
#[derive(Clone)]
pub struct ShJoinSlot {
    pub scripthash: [u8; 32],
    pub tip_hash: [u8; 32],
    pub joined: Vec<ShJoinedOut>,
}

impl ShJoinSlot {
    /// Approximate packed join size for the HTTP last-bulk byte cap.
    pub fn packed_bytes(&self) -> usize {
        const BASE: usize = 64;
        const OUT: usize = 80;
        self.joined.iter().fold(BASE, |acc, o| {
            acc.saturating_add(OUT)
                .saturating_add(o.spender_fks.len().saturating_mul(8))
                .saturating_add(o.spenders.len().saturating_mul(48))
        })
    }

    /// Fixture: one out whose packed size is `64 + 80 + n×8`.
    pub fn with_spender_fk_count(n: usize) -> Arc<Self> {
        Arc::new(Self {
            scripthash: [0xab; 32],
            tip_hash: [0xcd; 32],
            joined: vec![ShJoinedOut {
                out: ScriptHashOutpoint {
                    scripthash: [0xab; 32],
                    create_tx_fk: Fk::NULL,
                    vout: 0,
                    txid: [0; 32],
                    value: 0,
                    create_height: 0,
                    unspendable: false,
                },
                spent: false,
                spender_fks: vec![Fk::NULL; n],
                spenders: Vec::new(),
            }],
        })
    }
}

/// Which identity sidefiles this SH join must fill.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShJoinNeed {
    pub create_identity: bool,
    pub spender_identity: bool,
}

impl ShJoinNeed {
    pub const HISTORY: Self = Self {
        create_identity: true,
        spender_identity: true,
    };
    pub const BALANCE: Self = Self {
        create_identity: false,
        spender_identity: false,
    };
    pub const LISTUNSPENT: Self = Self::BALANCE;
    pub const CHAIN_STATS: Self = Self::BALANCE;
}

impl std::fmt::Display for ShJoinNeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.create_identity, self.spender_identity) {
            (true, true) => f.write_str("cs"),
            (true, false) => f.write_str("c"),
            (false, true) => f.write_str("s"),
            (false, false) => f.write_str("-"),
        }
    }
}

impl Query {
    /// Load and decode the output bodies of `fks` in one
    /// [`super::load_creates_once`] call. Every scripthash create decode goes
    /// through here, so the debug meter `sh_decode_wave_peak` sees the most
    /// outputs any one decode held.
    fn load_sh_create_wave(&self, fks: &[Fk]) -> Result<Vec<super::CombinedCreate>, QueryError> {
        let loaded = super::load_creates_once(&self.store, fks, IdxBodyMode::Outs)?;
        self.note_sh_decode(&loaded);
        Ok(loaded)
    }

    /// [`Self::load_sh_create_wave`] for creates whose `create.loc` rows
    /// [`Self::for_each_create_wave`] already read: the rows are passed on
    /// ([`super::combined_stage::load_creates_at_locs`]), so no row is read
    /// twice.
    fn load_sh_create_wave_at_locs(
        &self,
        fks: &[Fk],
        locs: &[Option<rbitcoin_store::CreateLocPair>],
    ) -> Result<Vec<super::CombinedCreate>, QueryError> {
        let loaded =
            super::combined_stage::load_creates_at_locs(&self.store, fks, locs, IdxBodyMode::Outs)?;
        self.note_sh_decode(&loaded);
        Ok(loaded)
    }

    /// Record in the debug meter `sh_decode_wave_peak` the outputs one
    /// decode held.
    #[cfg_attr(not(debug_assertions), allow(clippy::unused_self, unused_variables))]
    fn note_sh_decode(&self, loaded: &[super::CombinedCreate]) {
        #[cfg(debug_assertions)]
        {
            let decoded: usize = loaded
                .iter()
                .filter_map(|c| c.decoded_outs.as_ref().map(|(_, outs, _)| outs.len()))
                .sum();
            self.sh_decode_wave_peak.fetch_max(
                u64::try_from(decoded).unwrap_or(u64::MAX),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
    }

    /// Expand confirmed-strong create fks in one idx→body wave (`load_creates_once`).
    #[doc(hidden)]
    pub fn expand_create_fks_wave(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        self.expand_create_fks_wave_inner(scripthash, fks, None, need, None)
    }

    /// [`Self::expand_create_fks_wave`] for creates whose `create.loc` rows
    /// the caller already read: `locs[i]` is the row of `fks[i]`, passed to
    /// the body load ([`super::combined_stage::load_creates_at_locs`]).
    #[doc(hidden)]
    pub fn expand_create_fks_wave_at_locs(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        locs: &[Option<rbitcoin_store::CreateLocPair>],
        need: ShJoinNeed,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        self.expand_create_fks_wave_inner(scripthash, fks, Some(locs), need, None)
    }

    /// [`Self::expand_create_fks_wave`], adding to `siblings` every other
    /// output script of the creates whose head word is `scripthash`'s
    /// ([`Self::sh_same_head_word`]), once.
    #[doc(hidden)]
    pub fn expand_create_fks_wave_siblings(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        siblings: &mut Vec<[u8; 32]>,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        self.expand_create_fks_wave_inner(scripthash, fks, None, need, Some(siblings))
    }

    fn expand_create_fks_wave_inner(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        locs: Option<&[Option<rbitcoin_store::CreateLocPair>]>,
        need: ShJoinNeed,
        mut siblings: Option<&mut Vec<[u8; 32]>>,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        use rbitcoin_store::scripthash_layout::head_key_from_full;
        use rbitcoin_store::scripthash_mphf::mix_key16;
        let tag = mix_key16(&head_key_from_full(scripthash));
        if fks.is_empty() {
            return Ok(Vec::new());
        }
        let loaded = match locs {
            Some(locs) => self.load_sh_create_wave_at_locs(fks, locs)?,
            None => self.load_sh_create_wave(fks)?,
        };
        if loaded.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create body missing after load",
            ));
        }
        let txids = if need.create_identity {
            self.store.txids_get_many(fks)?
        } else {
            Vec::new()
        };
        let heights = self.store.tx_height_get_batch(fks)?;
        if need.create_identity && txids.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create identity batch length",
            ));
        }
        if heights.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create height batch length",
            ));
        }
        let mut out = Vec::new();
        for (i, create) in loaded.iter().enumerate() {
            if create.fk != fks[i] {
                return Err(StoreError::Corrupt(
                    "invariant: SH create load order mismatch",
                ));
            }
            let Some((_tx, outs, _rels)) = &create.decoded_outs else {
                return Err(StoreError::Corrupt(
                    "invariant: SH create missing decoded outs",
                ));
            };
            let txid = if need.create_identity {
                let Some(txid) = txids[i] else {
                    return Err(StoreError::Corrupt(
                        "invariant: SH create missing txid.body",
                    ));
                };
                txid
            } else {
                [0u8; 32]
            };
            let height = heights[i].unwrap_or(0);
            for (vout, o) in outs.iter().enumerate() {
                let sh = script_hash(&o.script);
                if sh != *scripthash {
                    if let Some(found) = siblings.as_deref_mut() {
                        if mix_key16(&head_key_from_full(&sh)) == tag
                            && !found.contains(&sh)
                            && self.sh_same_head_word(scripthash, &sh)?
                        {
                            found.push(sh);
                        }
                    }
                    continue;
                }
                out.push(ScriptHashOutpoint {
                    scripthash: *scripthash,
                    create_tx_fk: create.fk,
                    vout: vout as u32,
                    txid,
                    value: o.value as i64,
                    create_height: height,
                    unspendable: rbitcoin_consensus::policy::is_unspendable(&o.script),
                });
            }
        }
        Ok(out)
    }

    #[doc(hidden)]
    pub fn join_out_spent(&self, rec: &ShJoinedOut) -> Result<bool, QueryError> {
        if self.spend_index_enabled() {
            Ok(rec.spent)
        } else {
            self.is_outpoint_spent(&rec.out.txid, rec.out.vout)
        }
    }

    #[doc(hidden)]
    pub fn confirmed_strong_in(&self, fk: Fk, view: &ChainView) -> Result<bool, QueryError> {
        self.store.is_confirmed_strong_at(fk, Some(view.height.0))
    }

    #[doc(hidden)]
    pub fn order_fks_for_page(
        &self,
        fks: &mut Vec<Fk>,
        filter: &HistoryFilter,
    ) -> Result<(), QueryError> {
        let heights = self.store.tx_height_get_batch(fks)?;
        if heights.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create height batch length",
            ));
        }
        let mut keyed: Vec<(u32, Fk)> = fks
            .iter()
            .zip(heights)
            .map(|(fk, h)| (h.unwrap_or(0), *fk))
            .collect();
        match filter.order {
            HistoryOrder::HeightAsc | HistoryOrder::OldestFirst => {
                keyed.sort_by_key(|(h, fk)| (*h, fk.0))
            }
            HistoryOrder::NewestFirst => {
                keyed.sort_by(|a, b| b.0.cmp(&a.0).then(b.1 .0.cmp(&a.1 .0)))
            }
        }
        *fks = keyed.into_iter().map(|(_, fk)| fk).collect();
        Ok(())
    }

    /// The limited page already has its rows, and `after_txid` is in the join
    /// when the caller asked for one.
    #[doc(hidden)]
    pub fn history_page_full(joined: &[ShJoinedOut], filter: &HistoryFilter) -> bool {
        let Some(limit) = filter.limit else {
            return false;
        };
        if let Some(after) = filter.after_txid {
            let open = HistoryFilter {
                limit: None,
                after_txid: None,
                offset: 0,
                ..filter.clone()
            };
            let seen = history_items_from_joined(joined, &open);
            if !seen.rows.iter().any(|i| i.txid == after) {
                return false;
            }
        }
        history_items_from_joined(joined, filter).rows.len() >= limit
    }

    /// How many leading `rest` creates can still change a height-ascending page.
    ///
    /// The join loop calls this once, so a full page does not re-read the tail
    /// per wave.
    #[doc(hidden)]
    pub fn history_tail_keep(
        &self,
        joined: &[ShJoinedOut],
        filter: &HistoryFilter,
        rest: &[Fk],
    ) -> Result<usize, QueryError> {
        // A newest-first tail is the whole remainder. An empty tail is not a
        // height read.
        if rest.is_empty() {
            return Ok(0);
        }
        if !filter.order.ascending() {
            return Ok(rest.len());
        }
        let page = history_items_from_joined(joined, filter).rows;
        let edge = page.last().map(|i| i.height).unwrap_or(0);
        let heights = self.store.tx_height_get_batch(rest)?;
        if heights.len() != rest.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create height batch length",
            ));
        }
        Ok(heights
            .iter()
            .take_while(|h| i64::from(h.unwrap_or(0)) <= edge)
            .count())
    }

    /// Confirmed-strong create outpoints plus confirmed spenders (create_fk join).
    ///
    /// When `to_height` is set, creates with Class C height `>= to_height` are not
    /// expanded (their spends cannot fall in the window). Visibility is
    /// [`Store::is_confirmed_strong_at`] against `view.height`.
    pub fn sh_join(
        &self,
        scripthash: &[u8; 32],
        need: ShJoinNeed,
        to_height: Option<i64>,
        view: &ChainView,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        self.sh_join_limited(scripthash, need, to_height, view, None)
    }

    pub fn sh_join_limited(
        &self,
        scripthash: &[u8; 32],
        need: ShJoinNeed,
        to_height: Option<i64>,
        view: &ChainView,
        page: Option<&HistoryFilter>,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        let paging = page.is_some_and(|f| f.limit.is_some());
        let reader = if paging {
            None
        } else {
            self.unpaged_join_reader(scripthash, view)?
        };
        let admit = if paging || reader.is_some() {
            None
        } else {
            Some(self.unpaged_join_admit(scripthash)?)
        };
        // An unpaged read counts the outputs paying the script as it expands
        // them, against the cap or, served by the reader, against the
        // reader's entry bound. The heavy flag is read from the admit here,
        // before it moves into `_admit` in release builds below.
        let mut counted = match &reader {
            Some(reader) => {
                UnpagedOutputs::for_reader(reader, self.max_sh_creates(), self.heavy_sh_creates())
            }
            None => UnpagedOutputs::new(admit.as_ref().is_some_and(|a| a.heavy)),
        };
        #[cfg(debug_assertions)]
        let _probe = admit.as_ref().map(|a| self.sh_join_probe.enter(a.heavy));
        // Release builds have no probe. Moving the guard into `_admit` keeps
        // it until this function returns. Debug drops `_probe` first.
        #[cfg(not(debug_assertions))]
        let _admit = admit;
        let t_pages = std::time::Instant::now();
        let mut fks = self.strong_sh_creates(scripthash, view)?;
        let pages_us = t_pages.elapsed().as_micros();
        if let Some(to) = to_height {
            let heights = self.store.tx_height_get_batch(&fks)?;
            if heights.len() != fks.len() {
                return Err(StoreError::Corrupt(
                    "invariant: SH create height batch length",
                ));
            }
            fks = fks
                .into_iter()
                .zip(heights)
                .filter_map(|(fk, h)| {
                    if i64::from(h.unwrap_or(0)) >= to {
                        None
                    } else {
                        Some(fk)
                    }
                })
                .collect();
        }
        if paging {
            self.order_fks_for_page(&mut fks, page.expect("paging"))?;
        }
        let (out, class_a_us, spends_us) = if paging {
            self.join_page_waves(scripthash, &fks, need, view, page.expect("paging"))?
        } else {
            let t_a = std::time::Instant::now();
            // The read counts the outputs paying the script wave by wave,
            // refuses a transaction past [`sh_outputs_bound`] before its
            // decode, refuses past its bound and takes the heavy turn past
            // `--heavy-sh-creates` outputs ([`Self::expand_creates_counted`]).
            // The reader serves a script above the create cap, so its count
            // starts at the reader's list entries under the reader's entry
            // bound.
            let creates = self.expand_creates_counted(scripthash, &fks, need, &mut counted)?;
            let class_a_us = t_a.elapsed().as_micros();
            let t_s = std::time::Instant::now();
            // The whole unpaged join is this one spend-slot batch. A
            // height-ascending page flushes one peek group at a time in
            // `join_page_waves`.
            let joined = match &reader {
                Some(reader) => self.join_from_reader(&creates, need, view, reader)?,
                None => self.join_spends_wave(&creates, need, view)?,
            };
            let spends_us = t_s.elapsed().as_micros();
            (joined, class_a_us, spends_us)
        };
        let total_us = pages_us
            .saturating_add(class_a_us)
            .saturating_add(spends_us);
        if total_us >= 10_000 {
            rbitcoin_log::trace!(
                Query,
                "sh_join creates={} outs={} need={} pages_us={} class_a_us={} spends_us={}",
                fks.len(),
                out.len(),
                need,
                pages_us,
                class_a_us,
                spends_us
            );
        }
        // Debug drops `_probe` before `admit`. Releasing the heavy lock first
        // lets the next heavy join enter the probe while this one is still counted.
        Ok(out)
    }

    /// The spend-index reader for an unpaged join the cap would refuse:
    /// this thread holds [`crate::sh_spend_reader::ShSpendReaderAllowed`],
    /// the spend slots are kept, and the reader takes the script
    /// ([`Self::sh_spend_reader`], which holds the heavy turn). `None`
    /// leaves the join to [`Self::unpaged_join_admit`].
    fn unpaged_join_reader(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<crate::sh_spend_reader::ShSpendReader>, QueryError> {
        if !self.spend_index_enabled() {
            return Ok(None);
        }
        let creates = self.scripthash_create_count(scripthash)?;
        if !self.sh_creates_over_cap(creates) {
            return Ok(None);
        }
        // An unpaged answer reads every create and spender: its bound is on
        // entries, a page's on the pages it reads.
        match self.sh_spend_reader_or_miss(
            scripthash,
            creates,
            view,
            crate::sh_spend_reader::ShSpendBound::Entries,
        )? {
            Ok(reader) => Ok(Some(reader)),
            Err(crate::sh_spend_reader::ShSpendMiss::Unused) => Ok(None),
            Err(crate::sh_spend_reader::ShSpendMiss::Refused(r)) => {
                Err(StoreError::ShSpendUnavailable(r))
            }
        }
    }

    /// The outputs of `creates` with their best-chain spenders at `view`,
    /// taken from the reader's spending transactions instead of each
    /// output's spend slot: a spender confirmed-strong at the view spends
    /// every output its inputs name. The same result as
    /// [`Self::join_spends_wave`]. Logs the reads at INFO.
    fn join_from_reader(
        &self,
        creates: &[ScriptHashOutpoint],
        need: ShJoinNeed,
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        let t0 = std::time::Instant::now();
        let r0 = rbitcoin_store::read_count::now();
        let mut at: HashMap<(Fk, u32), usize> = HashMap::with_capacity(creates.len());
        for (i, c) in creates.iter().enumerate() {
            at.insert((c.create_tx_fk, c.vout), i);
        }
        let mut per_out: Vec<Vec<Fk>> = vec![Vec::new(); creates.len()];
        for &spender in &reader.spenders {
            if !self.confirmed_strong_in(spender, view)? {
                continue;
            }
            for (parent, vout) in self.tx_prevouts_for_fk(spender)? {
                if let Some(&i) = at.get(&(parent, vout)) {
                    per_out[i].push(spender);
                }
            }
        }
        let joined = self.joined_from_spenders(creates, per_out, need)?;
        let reads = rbitcoin_store::read_count::now().since(r0);
        rbitcoin_log::info!(
            "sh-spend-index: reader join outs={} spenders={} reads={} read_bytes={} pages={} \
             elapsed_ms={}",
            creates.len(),
            reader.spenders.len(),
            reads.reads,
            reads.bytes,
            reads.pages,
            t0.elapsed().as_millis()
        );
        Ok(joined)
    }

    /// Refuse an unpaged join above `--max-sh-creates` unless this thread
    /// holds [`MaxShCreatesLifted`], then take the heavy turn when the create
    /// count is above `--heavy-sh-creates` ([`Self::heavy_turn`]).
    fn unpaged_join_admit(&self, scripthash: &[u8; 32]) -> Result<JoinAdmit, QueryError> {
        let light = JoinAdmit {
            heavy: false,
            _turn: None,
        };
        let cap = if MAX_SH_CREATES_LIFTED.with(std::cell::Cell::get) {
            0
        } else {
            self.max_sh_creates()
        };
        let heavy = self.heavy_sh_creates();
        if cap == 0 && heavy == 0 {
            return Ok(light);
        }
        self.creates_admit(self.scripthash_create_count(scripthash)?)
    }

    /// `creates` is above `--max-sh-creates` and this thread does not hold
    /// [`MaxShCreatesLifted`]: the count the unpaged-join admit refuses.
    pub fn sh_creates_over_cap(&self, creates: u32) -> bool {
        let lifted = MAX_SH_CREATES_LIFTED.with(std::cell::Cell::get);
        let cap = self.max_sh_creates();
        !lifted && cap > 0 && creates > cap
    }

    /// [`Self::unpaged_join_admit`] for a create count the caller read.
    fn creates_admit(&self, creates: u32) -> Result<JoinAdmit, QueryError> {
        let cap = if MAX_SH_CREATES_LIFTED.with(std::cell::Cell::get) {
            0
        } else {
            self.max_sh_creates()
        };
        if cap > 0 && creates > cap {
            return Err(StoreError::ShCreatesCap { creates, cap });
        }
        self.heavy_turn(creates)
    }

    /// Outputs one unpaged decode wave may hold: [`SH_JOIN_WAVE_OUTPUTS`],
    /// further bounded by `--max-sh-creates` when a cap applies. A lifted
    /// ([`MaxShCreatesLifted`]) or unset cap leaves only the wave ceiling, so
    /// even an uncapped read decodes in output-bounded waves.
    fn sh_join_wave_budget(&self) -> u64 {
        let cap = if MAX_SH_CREATES_LIFTED.with(std::cell::Cell::get) {
            0
        } else {
            self.max_sh_creates()
        };
        if cap > 0 {
            SH_JOIN_WAVE_OUTPUTS.min(u64::from(cap))
        } else {
            SH_JOIN_WAVE_OUTPUTS
        }
    }

    /// Split `fks` into decode waves of at most [`SH_JOIN_WAVE`] creates and
    /// [`Self::sh_join_wave_budget`] outputs, and run `wave` on each, so no
    /// single decode holds more than the wave budget of outputs. A create's
    /// `n_out` is read from `create.loc` metadata without decoding the body;
    /// a create whose `n_out` alone exceeds the budget is a wave of its own
    /// (its whole output body decodes at once, and a create cannot be split
    /// below itself). `inspect` runs per create before its wave is decoded.
    fn for_each_create_wave(
        &self,
        fks: &[Fk],
        mut inspect: impl FnMut(u64) -> Result<(), QueryError>,
        mut wave: impl FnMut(&[Fk], &[Option<rbitcoin_store::CreateLocPair>]) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let wave_budget = self.sh_join_wave_budget();
        for chunk in fks.chunks(SH_JOIN_WAVE) {
            let locs = self.store.tx_create_loc_range_batch(chunk)?;
            if locs.len() != chunk.len() {
                return Err(StoreError::Corrupt("invariant: SH create loc batch length"));
            }
            let mut start = 0usize;
            let mut decoded = 0u64;
            for (i, loc) in locs.iter().enumerate() {
                let n_out = loc.map_or(1, |l| u64::from(l.n_out));
                inspect(n_out)?;
                if i > start && decoded.saturating_add(n_out) > wave_budget {
                    wave(&chunk[start..i], &locs[start..i])?;
                    start = i;
                    decoded = 0;
                }
                decoded = decoded.saturating_add(n_out);
            }
            wave(&chunk[start..], &locs[start..])?;
        }
        Ok(())
    }

    /// Expand `fks` for an unpaged read in the waves of
    /// [`Self::for_each_create_wave`], one [`Self::expand_create_fks_wave`]
    /// call per wave. `inspect` runs per create before its wave is decoded;
    /// `on_wave` runs after each decoded wave. Both are no-ops for a read
    /// that only needs the bound, so every caller decodes in output-bounded
    /// waves whether or not it counts outputs or refuses.
    fn expand_create_fks_waved(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        inspect: impl FnMut(u64) -> Result<(), QueryError>,
        mut on_wave: impl FnMut(&[ScriptHashOutpoint]) -> Result<(), QueryError>,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        let mut creates = Vec::new();
        self.for_each_expanded_wave(scripthash, fks, need, inspect, |wave| {
            on_wave(&wave)?;
            creates.extend(wave);
            Ok(())
        })?;
        Ok(creates)
    }

    /// Expand `fks` in the waves of [`Self::for_each_create_wave`] and hand
    /// each wave's outputs to `on_wave`, keeping none: a fold that consumes
    /// the outputs as they come holds one wave of them, not every output of
    /// `fks`. `inspect` runs per create before its wave is decoded.
    pub(crate) fn for_each_expanded_wave(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        inspect: impl FnMut(u64) -> Result<(), QueryError>,
        mut on_wave: impl FnMut(Vec<ScriptHashOutpoint>) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        self.for_each_create_wave(fks, inspect, |chunk, _| {
            on_wave(self.expand_create_fks_wave(scripthash, chunk, need)?)
        })
    }

    /// Decode `fks` in output-bounded waves ([`Self::expand_create_fks_waved`])
    /// with no counting and no refusal, for a caller that is served regardless
    /// of outputs: the /internal history walk. The decode is bounded the same
    /// way the counted read's is; only the refusal and the heavy escalation
    /// are left out.
    pub(crate) fn expand_create_fks_waved_uncounted(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        self.expand_create_fks_waved(scripthash, fks, need, |_| Ok(()), |_| Ok(()))
    }

    /// Add `n` expanded outputs to `counted`: refuse past its
    /// [`OutputsBound`], and take the heavy turn past `--heavy-sh-creates`
    /// outputs when the read was admitted light ([`Self::take_heavy_turn`]).
    fn count_unpaged_outputs<'q>(
        &'q self,
        counted: &mut UnpagedOutputs<'q>,
        n: usize,
    ) -> Result<(), QueryError> {
        counted.outputs = counted
            .outputs
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        self.refuse_outputs_past(counted.outputs, counted.bound)?;
        let heavy = self.heavy_sh_creates();
        if heavy > 0 && counted.outputs > u64::from(heavy) && !counted.heavy_held {
            let turn = self.take_heavy_turn()?;
            #[cfg(debug_assertions)]
            {
                counted._probe = self.sh_join_probe.enter(true);
            }
            counted._turn = Some(turn);
            counted.heavy_held = true;
        }
        Ok(())
    }

    /// Refuse `outputs` past `bound`.
    fn refuse_outputs_past(&self, outputs: u64, bound: OutputsBound) -> Result<(), QueryError> {
        match bound {
            OutputsBound::Cap => {
                let cap = self.sh_decode_cap();
                if cap > 0 && outputs > sh_outputs_bound(cap) {
                    return Err(StoreError::ShOutputsCap {
                        outputs: u32::try_from(outputs).unwrap_or(u32::MAX),
                        cap,
                    });
                }
            }
            OutputsBound::Reader { max_entries } => {
                if outputs > max_entries {
                    rbitcoin_log::debug!(
                        Query,
                        "sh-spend-index: reader stopped outputs={outputs} bound={max_entries}"
                    );
                    return Err(StoreError::ShSpendUnavailable(
                        rbitcoin_store::error::ShSpendRefusal::PageBudget,
                    ));
                }
            }
        }
        Ok(())
    }

    /// `--max-sh-creates`, or 0 (no cap) while this thread holds
    /// [`MaxShCreatesLifted`]: the outputs a decode of an unpaged read may
    /// hold for one transaction, and what a capped read's output bound
    /// ([`sh_outputs_bound`]) is derived from.
    fn sh_decode_cap(&self) -> u32 {
        if MAX_SH_CREATES_LIFTED.with(std::cell::Cell::get) {
            0
        } else {
            self.max_sh_creates()
        }
    }

    /// Expand `fks` for a counted unpaged read: decode in output-bounded
    /// waves ([`Self::expand_create_fks_waved`]), refuse before decoding a
    /// create whose `n_out` alone exceeds [`sh_outputs_bound`], and after
    /// each wave count
    /// the outputs paying the script ([`Self::count_unpaged_outputs`], which
    /// refuses past the count's [`OutputsBound`] and takes the heavy turn
    /// past `--heavy-sh-creates`). The refusal comes before the next wave is
    /// decoded, so a refused read holds at most one wave past its bound.
    fn expand_creates_counted<'q>(
        &'q self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        counted: &mut UnpagedOutputs<'q>,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        // A create's whole output body decodes in one `expand_create_fks_wave`
        // call, so a transaction whose total `n_out` exceeds the outputs bound
        // would hold that many decoded outputs at once, however few of them
        // pay the script. Refuse it before the decode (its `n_out` is read
        // from create.loc metadata first, [`StoreError::ShTxOutputsCap`]), so
        // no decode of a counted read holds more than [`sh_outputs_bound`]
        // outputs.
        let decode_cap = self.sh_decode_cap();
        self.expand_create_fks_waved(
            scripthash,
            fks,
            need,
            |n_out| refuse_tx_outputs_past(n_out, decode_cap),
            |wave| self.count_unpaged_outputs(counted, wave.len()),
        )
    }

    /// The node's single heavy turn when `creates` is above
    /// `--heavy-sh-creates`, else a light admit that waits on nothing. The
    /// turn is never waited for on this thread: the [`heavy_turn_job`] that
    /// holds it admits, a free turn is taken, and a taken one refuses so the
    /// job's caller can wait on its task.
    pub(crate) fn heavy_turn(&self, creates: u32) -> Result<JoinAdmit, QueryError> {
        let heavy = self.heavy_sh_creates();
        if heavy == 0 || creates <= heavy {
            return Ok(JoinAdmit {
                heavy: false,
                _turn: None,
            });
        }
        self.take_heavy_turn()
    }

    /// The node's single heavy turn for any heavy API read, as a heavy
    /// unpaged scripthash join takes it: admitted under the
    /// [`heavy_turn_job`] that holds it, taken when free, and refused at once
    /// when taken so the job's caller waits on its task and runs the read
    /// again. Hold the admit for the whole read.
    pub fn take_heavy_turn(&self) -> Result<JoinAdmit, QueryError> {
        if HEAVY_TURN_GRANTED.with(std::cell::Cell::get) {
            return Ok(JoinAdmit {
                heavy: true,
                _turn: None,
            });
        }
        match Arc::clone(&self.heavy_sh_join).try_acquire_owned() {
            Ok(turn) => Ok(JoinAdmit {
                heavy: true,
                _turn: Some(turn),
            }),
            Err(_) => {
                HEAVY_TURN_REFUSED.with(|c| c.set(true));
                #[cfg(debug_assertions)]
                self.heavy_turn_refusals
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(StoreError::Rejected("heavy turn busy"))
            }
        }
    }

    /// This thread's [`heavy_turn_job`] holds the heavy turn, or the turn is
    /// off (`--heavy-sh-creates 0`).
    pub(crate) fn heavy_turn_held(&self) -> bool {
        self.heavy_sh_creates() == 0 || HEAVY_TURN_GRANTED.with(std::cell::Cell::get)
    }

    /// Hold the heavy turn for the rest of this thread's job: `Ok` when
    /// [`Self::heavy_turn_held`]; otherwise `heavy turn busy`, marked so the
    /// job runs again holding the turn for all of the request, the answer
    /// built after the read included ([`heavy_turn_job`]).
    pub(crate) fn require_heavy_turn(&self) -> Result<(), QueryError> {
        if self.heavy_turn_held() {
            return Ok(());
        }
        HEAVY_TURN_REFUSED.with(|c| c.set(true));
        #[cfg(debug_assertions)]
        self.heavy_turn_refusals
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(StoreError::Rejected("heavy turn busy"))
    }

    /// A `from_height` above 0 scans that window and never fills the join.
    /// Any `to_height` also skips the stored join. A limited newest-first
    /// page never fills it. A height-ascending page skips it only when the
    /// unpaged join would hit `--max-sh-creates`. The limited paths still
    /// take that cap and the heavy turn when they read every create.
    #[doc(hidden)]
    pub fn page_without_full_slot(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        slot: &Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<bool, QueryError> {
        if slot
            .as_ref()
            .is_some_and(|s| Self::sh_join_slot_hit(s, scripthash, view))
        {
            return Ok(false);
        }
        // A catch-up from a later height scans that window. It must not
        // fill the join. `height_window_history` takes the same cap and
        // heavy turn as an unpaged join because it reads every create.
        if filter.from_height > 0 {
            return Ok(true);
        }
        if filter.to_height.is_some() {
            return Ok(true);
        }
        if filter.limit.is_none() {
            return Ok(false);
        }
        if filter.order == HistoryOrder::NewestFirst {
            return Ok(true);
        }
        let cap = self.max_sh_creates();
        let mut over = false;
        if cap > 0 {
            if self.scripthash_create_count(scripthash)? > cap {
                over = true;
            }
        }
        Ok(over)
    }

    #[doc(hidden)]
    pub fn sh_join_slot_hit(slot: &ShJoinSlot, scripthash: &[u8; 32], view: &ChainView) -> bool {
        slot.scripthash == *scripthash && slot.tip_hash == view.hash
    }

    #[doc(hidden)]
    pub fn ensure_sh_join_slot(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<(), QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            *slot = None;
            return Ok(());
        };
        self.ensure_sh_join_slot_in(scripthash, slot, &view)
    }

    #[doc(hidden)]
    pub fn ensure_sh_join_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<(), QueryError> {
        if slot
            .as_ref()
            .is_some_and(|s| Self::sh_join_slot_hit(s, scripthash, view))
        {
            return Ok(());
        }
        // A join read while spend slots are unwritten answers this call
        // only: under no block's hash, the next read joins again.
        let tip_hash = match self.spend_slots_written(view.height.0) {
            Ok(()) => view.hash,
            Err(_) => [0u8; 32],
        };
        let joined = self.sh_join(scripthash, ShJoinNeed::BALANCE, None, view)?;
        *slot = Some(Arc::new(ShJoinSlot {
            scripthash: *scripthash,
            tip_hash,
            joined,
        }));
        Ok(())
    }

    #[doc(hidden)]
    pub fn enrich_joined(
        &self,
        recs: &mut [ShJoinedOut],
        need: ShJoinNeed,
    ) -> Result<(), QueryError> {
        if need.create_identity {
            self.fill_create_txids(recs, false)?;
        }
        if need.spender_identity {
            self.fill_spender_identity(recs)?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn fill_spender_identity(&self, recs: &mut [ShJoinedOut]) -> Result<(), QueryError> {
        let mut fks = Vec::new();
        let mut seen = HashSet::new();
        for rec in recs.iter() {
            if rec.spender_fks.is_empty() {
                continue;
            }
            if !rec.spenders.is_empty() {
                continue;
            }
            for fk in &rec.spender_fks {
                if seen.insert(*fk) {
                    fks.push(*fk);
                }
            }
        }
        if fks.is_empty() {
            return Ok(());
        }
        let txids = self.store.txids_get_many(&fks)?;
        let heights = self.store.tx_height_get_batch(&fks)?;
        if txids.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH spender identity/height batch length",
            ));
        }
        if heights.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH spender identity/height batch length",
            ));
        }
        let mut id_by_fk = HashMap::new();
        for (i, fk) in fks.iter().enumerate() {
            let Some(txid) = txids[i] else {
                return Err(StoreError::Corrupt(
                    "invariant: SH spender missing txid.body",
                ));
            };
            id_by_fk.insert(*fk, (txid, heights[i].unwrap_or(0)));
        }
        for rec in recs.iter_mut() {
            if rec.spender_fks.is_empty() {
                continue;
            }
            if !rec.spenders.is_empty() {
                continue;
            }
            let mut spenders = Vec::with_capacity(rec.spender_fks.len());
            for fk in &rec.spender_fks {
                let Some((txid, height)) = id_by_fk.get(fk).copied() else {
                    return Err(StoreError::Corrupt("invariant: SH spender identity miss"));
                };
                spenders.push(ShSpender {
                    fk: *fk,
                    txid,
                    height,
                });
            }
            rec.spenders = spenders;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn balance_from_joined(
        &self,
        recs: &[ShJoinedOut],
    ) -> Result<ScriptHashBalance, QueryError> {
        let mut confirmed = 0i64;
        for rec in recs {
            if !rec.out.unspendable && !self.join_out_spent(rec)? {
                confirmed = confirmed.saturating_add(rec.out.value);
            }
        }
        Ok(ScriptHashBalance {
            confirmed,
            unconfirmed: 0,
        })
    }

    #[doc(hidden)]
    pub fn listunspent_from_joined(
        &self,
        recs: &[ShJoinedOut],
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        Ok(self
            .listunspent_from_joined_within(recs, usize::MAX)?
            .unwrap_or_default())
    }

    /// [`Self::listunspent_from_joined`] holding at most `ceiling` rows.
    /// Past it the rest are only counted, and the rows held are dropped:
    /// `Err` with the number of unspent outputs, so a caller can size a
    /// second read.
    #[doc(hidden)]
    pub fn listunspent_from_joined_within(
        &self,
        recs: &[ShJoinedOut],
        ceiling: usize,
    ) -> Result<Result<Vec<ScriptHashUtxo>, usize>, QueryError> {
        let mut out = Vec::new();
        let mut counted = 0usize;
        for rec in recs {
            if rec.out.unspendable || self.join_out_spent(rec)? {
                continue;
            }
            counted += 1;
            if counted > ceiling {
                continue;
            }
            out.push(ScriptHashUtxo {
                tx_hash: rec.out.txid,
                tx_pos: rec.out.vout,
                height: i64::from(rec.out.create_height),
                value: rec.out.value,
                create_tx_fk: rec.out.create_tx_fk,
            });
        }
        if counted > ceiling {
            return Ok(Err(counted));
        }
        sort_listunspent(&mut out);
        Ok(Ok(out))
    }

    #[doc(hidden)]
    pub fn chain_stats_from_joined(
        &self,
        recs: &[ShJoinedOut],
    ) -> Result<ScriptHashChainStats, QueryError> {
        let mut funded_n = 0u32;
        let mut funded_sum = 0i64;
        let mut spent_n = 0u32;
        let mut spent_sum = 0i64;
        let mut txs: HashSet<Fk> = HashSet::new();
        for rec in recs {
            txs.insert(rec.out.create_tx_fk);
            if rec.out.unspendable {
                continue;
            }
            funded_n = funded_n.saturating_add(1);
            funded_sum = funded_sum.saturating_add(rec.out.value);
            if self.join_out_spent(rec)? {
                spent_n = spent_n.saturating_add(1);
                spent_sum = spent_sum.saturating_add(rec.out.value);
                for fk in &rec.spender_fks {
                    txs.insert(*fk);
                }
            }
        }
        Ok(ScriptHashChainStats {
            tx_count: txs.len() as u32,
            funded_txo_count: funded_n,
            funded_txo_sum: funded_sum,
            spent_txo_count: spent_n,
            spent_txo_sum: spent_sum,
        })
    }

    /// Height-ascending page. Expand one create at a time. Spend slots flush
    /// when the next create has no spend slots, or those slots leave the open
    /// peek group, then the page-full stop runs on [`PageFill`], which reads
    /// each flushed wave once. The remainder flushes once.
    ///
    /// The `create.loc` rows of the next [`SH_PAGE_LOC_CHUNK`] creates are
    /// read in one batch; a create's body load and its spend slots both come
    /// from its row there, so no row is read per create. Rows past the stop
    /// are read ahead by at most one chunk.
    #[doc(hidden)]
    pub fn join_page_waves(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        view: &ChainView,
        filter: &HistoryFilter,
    ) -> Result<(Vec<ShJoinedOut>, u128, u128), QueryError> {
        let mut out = Vec::new();
        let mut fill = PageFill::new(filter);
        let mut pending = Vec::new();
        let mut pending_offs = Vec::new();
        let mut run = SpendSlotRun::new();
        let mut class_a_us = 0u128;
        let mut spends_us = 0u128;
        let mut i = 0usize;
        let mut stop_at: Option<usize> = None;
        let mut locs: Vec<Option<rbitcoin_store::CreateLocPair>> = Vec::new();
        let mut locs_at = 0usize;
        while i < fks.len() {
            if stop_at.is_some_and(|end| i >= end) {
                break;
            }
            let t_a = std::time::Instant::now();
            if i >= locs_at.saturating_add(locs.len()) {
                let end = i.saturating_add(SH_PAGE_LOC_CHUNK).min(fks.len());
                locs = self.store.tx_create_loc_range_batch(&fks[i..end])?;
                if locs.len() != end - i {
                    return Err(StoreError::Corrupt("invariant: SH create loc batch length"));
                }
                locs_at = i;
            }
            let loc = locs[i - locs_at];
            let created =
                self.expand_create_fks_wave_at_locs(scripthash, &fks[i..i + 1], &[loc], need)?;
            class_a_us = class_a_us.saturating_add(t_a.elapsed().as_micros());
            let offs: Vec<Option<u64>> = if self.spend_index_enabled() {
                created
                    .iter()
                    .map(|c| loc.map(|l| spent_abs(l.spent.0, c.vout)))
                    .collect()
            } else {
                vec![None; created.len()]
            };
            let slots: Vec<u64> = offs.iter().copied().flatten().collect();
            // An empty slot list does not extend a peek group (`accepts_all`
            // of nothing is true). Closing here is what lets the page stop
            // run when the spend index is off or the create has no range.
            let group_closed = if slots.is_empty() {
                true
            } else {
                !run.accepts_all(&slots)
            };
            if group_closed {
                if !pending.is_empty() {
                    let t_s = std::time::Instant::now();
                    let wave = self.join_known_offs(&pending, &pending_offs, need, view)?;
                    spends_us = spends_us.saturating_add(t_s.elapsed().as_micros());
                    if stop_at.is_none() {
                        fill.add(&wave);
                    }
                    out.extend(wave);
                    pending.clear();
                    pending_offs.clear();
                    run.clear();
                    if stop_at.is_none() && fill.full() {
                        let keep = self.history_tail_keep(&out, filter, &fks[i..])?;
                        stop_at = Some(i.saturating_add(keep));
                    }
                    if stop_at.is_some_and(|end| i >= end) {
                        break;
                    }
                }
            }
            run.push_all(&slots);
            pending.extend(created);
            pending_offs.extend(offs);
            i += 1;
        }
        if !pending.is_empty() {
            let t_s = std::time::Instant::now();
            out.extend(self.join_known_offs(&pending, &pending_offs, need, view)?);
            spends_us = spends_us.saturating_add(t_s.elapsed().as_micros());
        }
        Ok((out, class_a_us, spends_us))
    }

    #[doc(hidden)]
    pub fn spend_abs_offs(
        &self,
        creates: &[ScriptHashOutpoint],
    ) -> Result<Vec<Option<u64>>, QueryError> {
        if creates.is_empty() {
            return Ok(Vec::new());
        }
        if !self.spend_index_enabled() {
            return Ok(vec![None; creates.len()]);
        }
        let mut uniq = Vec::new();
        let mut seen = HashSet::new();
        for c in creates {
            if seen.insert(c.create_tx_fk) {
                uniq.push(c.create_tx_fk);
            }
        }
        let ranges = self.store.tx_spent_range_batch(&uniq)?;
        let mut range_by_fk = HashMap::new();
        for (fk, range) in uniq.iter().zip(ranges) {
            if let Some(range) = range {
                range_by_fk.insert(*fk, range);
            }
        }
        Ok(creates
            .iter()
            .map(|c| {
                range_by_fk
                    .get(&c.create_tx_fk)
                    .map(|(off, _)| spent_abs(*off, c.vout))
            })
            .collect())
    }

    /// One call reads every spend slot of `creates` as a single `spent.body`
    /// batch. The unpaged join passes the whole create list. A
    /// height-ascending page does not: it flushes one closed peek group
    /// through [`Self::join_known_offs`].
    #[doc(hidden)]
    pub fn join_spends_wave(
        &self,
        creates: &[ScriptHashOutpoint],
        need: ShJoinNeed,
        view: &ChainView,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        let offs = self.spend_abs_offs(creates)?;
        self.join_known_offs(creates, &offs, need, view)
    }

    #[doc(hidden)]
    pub fn join_known_offs(
        &self,
        creates: &[ScriptHashOutpoint],
        offs: &[Option<u64>],
        need: ShJoinNeed,
        view: &ChainView,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        if creates.is_empty() {
            return Ok(Vec::new());
        }
        if offs.len() != creates.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH spend offset batch length",
            ));
        }
        if !self.spend_index_enabled() {
            return Ok(creates
                .iter()
                .cloned()
                .map(|out| ShJoinedOut {
                    out,
                    spent: false,
                    spender_fks: Vec::new(),
                    spenders: Vec::new(),
                })
                .collect());
        }
        let mut abs_offs = Vec::with_capacity(creates.len());
        let mut abs_at = Vec::with_capacity(creates.len());
        for off in offs {
            if let Some(off) = off {
                abs_at.push(Some(abs_offs.len()));
                abs_offs.push(*off);
            } else {
                abs_at.push(None);
            }
        }
        let metas = self.store.get_spender_meta_at_abs_batch(&abs_offs)?;
        let per_out = self.join_spends_wave_fks(creates, &abs_at, &metas, view)?;
        self.joined_from_spenders(creates, per_out, need)
    }

    /// `creates` with `per_out[i]` as the best-chain spenders of output
    /// `i`, and their identity when `need` asks for it.
    fn joined_from_spenders(
        &self,
        creates: &[ScriptHashOutpoint],
        per_out: Vec<Vec<Fk>>,
        need: ShJoinNeed,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        let mut spender_fks = Vec::new();
        for fks in &per_out {
            spender_fks.extend_from_slice(fks);
        }
        let mut id_by_fk = HashMap::new();
        if need.spender_identity {
            if !spender_fks.is_empty() {
                let txids = self.store.txids_get_many(&spender_fks)?;
                let heights = self.store.tx_height_get_batch(&spender_fks)?;
                if txids.len() != spender_fks.len() {
                    return Err(StoreError::Corrupt(
                        "invariant: SH spender identity/height batch length",
                    ));
                }
                if heights.len() != spender_fks.len() {
                    return Err(StoreError::Corrupt(
                        "invariant: SH spender identity/height batch length",
                    ));
                }
                for (i, fk) in spender_fks.iter().enumerate() {
                    let Some(txid) = txids[i] else {
                        return Err(StoreError::Corrupt(
                            "invariant: SH spender missing txid.body",
                        ));
                    };
                    id_by_fk.insert(*fk, (txid, heights[i].unwrap_or(0)));
                }
            }
        }
        let mut out = Vec::with_capacity(creates.len());
        for (i, c) in creates.iter().enumerate() {
            let spent = !per_out[i].is_empty();
            let mut spenders = Vec::new();
            if need.spender_identity {
                for fk in &per_out[i] {
                    let Some((txid, height)) = id_by_fk.get(fk).copied() else {
                        return Err(StoreError::Corrupt("invariant: SH spender identity miss"));
                    };
                    spenders.push(ShSpender {
                        fk: *fk,
                        txid,
                        height,
                    });
                }
            }
            out.push(ShJoinedOut {
                out: c.clone(),
                spent,
                spender_fks: per_out[i].clone(),
                spenders,
            });
        }
        Ok(out)
    }

    #[doc(hidden)]
    pub fn join_spends_wave_fks(
        &self,
        creates: &[ScriptHashOutpoint],
        abs_at: &[Option<usize>],
        metas: &[Option<(Fk, u8, u32)>],
        view: &ChainView,
    ) -> Result<Vec<Vec<Fk>>, QueryError> {
        let mut per_out: Vec<Vec<Fk>> = vec![Vec::new(); creates.len()];
        for (i, c) in creates.iter().enumerate() {
            let Some(mi) = abs_at[i] else {
                continue;
            };
            let Some((field, flags, _vin)) = metas.get(mi).copied().flatten() else {
                continue;
            };
            if field.is_null() {
                continue;
            }
            if flags & output_flags::MULTI_SPENDER != 0 {
                for fk in self.store.spenders_create(c.create_tx_fk, c.vout)? {
                    if self.confirmed_strong_in(fk, view)? {
                        per_out[i].push(fk);
                    }
                }
            } else if self.confirmed_strong_in(field, view)? {
                per_out[i].push(field);
            }
        }
        Ok(per_out)
    }

    /// Confirmed Electrum-style history for a scripthash: (height, txid) pairs.
    ///
    /// Equivalent to [`Self::scripthash_history_filtered`] with [`HistoryFilter::open`].
    pub fn scripthash_history(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        Ok(self
            .scripthash_history_filtered(scripthash, &HistoryFilter::open())?
            .rows)
    }

    /// Confirmed history for `scripthash` as of `view` (open filter).
    pub fn scripthash_history_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        Ok(self
            .scripthash_history_filtered_in(scripthash, &HistoryFilter::open(), view)?
            .rows)
    }

    #[doc(hidden)]
    pub fn newest_limited_page(&self, filter: &HistoryFilter) -> bool {
        filter.limit.is_some() && filter.order == HistoryOrder::NewestFirst
    }

    /// An oldest-first page of a script above `--max-sh-creates` from the
    /// spend index when the script's history is complete, else the refusal a
    /// newest-first page answers ([`Self::sh_spend_reader_or_refusal`]),
    /// after a cursor that is not this script's history is reported missing.
    /// A page with a height window above the cap is refused with
    /// [`StoreError::ShCreatesCap`]; no Esplora route builds one. `None`
    /// leaves a page whose script is at or below the cap, or no longer than
    /// the page, to the paged join.
    fn oldest_limited_summaries(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<Option<FilteredHistory<ScriptHashTxSummary>>, QueryError> {
        let Some(k) = filter.limit else {
            return Ok(None);
        };
        if !filter.order.ascending() {
            return Ok(None);
        }
        let creates = self.scripthash_create_count(scripthash)?;
        if !self.sh_creates_over_cap(creates) || usize::try_from(creates).is_ok_and(|n| n <= k) {
            return Ok(None);
        }
        if filter.from_height > 0 || filter.to_height.is_some() || filter.after_absent_keeps_older {
            return Err(StoreError::ShCreatesCap {
                creates,
                cap: self.max_sh_creates(),
            });
        }
        let Some(scan) = self.newest_page_scan(filter, view)? else {
            return Ok(Some(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: true,
            }));
        };
        if !self.cursor_in_script(scripthash, filter, creates)? {
            return Ok(Some(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: true,
            }));
        }
        let reader = self.sh_spend_reader_or_refusal(scripthash, creates, view)?;
        self.reader_offset_page(scripthash, filter, view, scan, k, &reader)
            .map(Some)
    }

    /// The page's cursor pays the script or spends one of its outputs; true
    /// without a cursor. A page that keeps rows older than an absent cursor
    /// (`after_absent_keeps_older`) does not ask. Checked from the cursor's own outputs and inputs,
    /// so it answers before the script's lists are read. The page is of a
    /// script with `creates` above the cap, which only the reader serves, so
    /// the cursor and its parents decode under the cap
    /// ([`Self::sh_matched_outs_within`]); where no reader serves, a cursor
    /// that bound refuses answers the create cap, as the page would next.
    fn cursor_in_script(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        creates: u32,
    ) -> Result<bool, QueryError> {
        let Some(txid) = filter.after_txid else {
            return Ok(true);
        };
        let Some((fk, _)) = self.store.get_fk_by_txid_tip_height(&txid)? else {
            return Ok(false);
        };
        let cap = self.sh_decode_cap();
        let unused = self.sh_spend_reader_unused();
        let refusal = |e| match e {
            StoreError::ShTxOutputsCap { .. } | StoreError::ShOutputsCap { .. } if unused => {
                StoreError::ShCreatesCap {
                    creates,
                    cap: self.max_sh_creates(),
                }
            }
            e => e,
        };
        if self
            .sh_matched_outs_within(scripthash, &[fk], cap)
            .map_err(refusal)?
            .get(&fk)
            .is_some_and(|outs| !outs.is_empty())
        {
            return Ok(true);
        }
        let prevouts = self.tx_prevouts_for_fk(fk)?;
        let mut parents: Vec<Fk> = prevouts
            .iter()
            .map(|(p, _)| *p)
            .filter(|p| !p.is_null())
            .collect();
        parents.sort_unstable_by_key(|f| f.0);
        parents.dedup();
        let matched = self
            .sh_matched_outs_within(scripthash, &parents, cap)
            .map_err(refusal)?;
        Ok(prevouts.iter().any(|(p, vout)| {
            matched
                .get(p)
                .is_some_and(|outs| outs.iter().any(|(v, _)| v == vout))
        }))
    }

    #[doc(hidden)]
    pub fn newest_page_scan(
        &self,
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<Option<NewestPageScan>, QueryError> {
        let mut high = view.height.0;
        if let Some(to) = filter.to_height {
            if to <= 0 {
                return Ok(None);
            }
            let cap = u32::try_from(to.saturating_sub(1)).unwrap_or(u32::MAX);
            high = high.min(cap);
        }
        let Some(txid) = filter.after_txid else {
            return Ok(Some(NewestPageScan {
                high,
                strict: false,
                after_fk: None,
                low: 0,
            }));
        };
        let Some((fk, h)) = self.store.get_fk_by_txid_tip_height(&txid)? else {
            return Ok(None);
        };
        if h > view.height.0 {
            return Ok(None);
        }
        if !self.confirmed_strong_in(fk, view)? {
            return Ok(None);
        }
        if let Some(to) = filter.to_height {
            if i64::from(h) >= to {
                return Ok(None);
            }
        }
        Ok(Some(NewestPageScan {
            high: h,
            strict: true,
            after_fk: Some(fk),
            low: 0,
        }))
    }

    /// Runs `body` while `publish_seq` stays even.
    /// A commit between the durable list and the RAM list runs `body` again.
    /// An error is returned only when that sequence did not move.
    fn read_stable_sh_publish<T>(
        &self,
        body: impl Fn(&Self) -> Result<T, QueryError>,
    ) -> Result<T, QueryError> {
        loop {
            let seq1 = self
                .sh
                .publish_seq
                .load(std::sync::atomic::Ordering::Acquire);
            if seq1 & 1 == 1 {
                std::thread::yield_now();
                continue;
            }
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let value = match body(self) {
                Ok(value) => value,
                Err(err) => {
                    if self.sh_publish_unchanged(seq1) {
                        return Err(err);
                    }
                    continue;
                }
            };
            if self.sh_publish_unchanged(seq1) {
                return Ok(value);
            }
        }
    }

    /// Acquire fence, then the counter. Same closing check as `seq_holds`.
    fn sh_publish_unchanged(&self, seq1: u64) -> bool {
        std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
        self.sh
            .publish_seq
            .load(std::sync::atomic::Ordering::Relaxed)
            == seq1
    }

    /// Durable creates and pending RAM creates from one even `publish_seq`;
    /// none for a script electrs does not index ([`electrs_skips_script`]).
    /// That script is read from one create first (a pending one, or the
    /// newest durable one from the last page), so a skipped script never
    /// loads its durable list.
    fn stable_sh_postings(&self, scripthash: &[u8; 32]) -> Result<(Vec<Fk>, Vec<Fk>), QueryError> {
        self.read_stable_sh_publish(|query| {
            let pending = query.pending_sh_create_fks(scripthash);
            let any = match pending.first() {
                Some(&fk) => Some(fk),
                None => query.sh_last_create_fk(scripthash)?,
            };
            if let Some(fk) = any {
                if query.sh_script_skipped(scripthash, fk)? {
                    return Ok((Vec::new(), Vec::new()));
                }
            }
            #[cfg(debug_assertions)]
            query
                .sh_posting_loads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let durable = query.sh_create_fks(scripthash)?;
            note_sh_posting_gap(query)?;
            Ok((durable, pending))
        })
    }

    /// Whether the outputs paying `scripthash` have a script electrs does
    /// not index ([`electrs_skips_script`]), read from `fk`, one of its
    /// creates. Every output of a scripthash has the same script.
    fn sh_script_skipped(&self, scripthash: &[u8; 32], fk: Fk) -> Result<bool, QueryError> {
        let loaded = super::load_creates_once(&self.store, &[fk], IdxBodyMode::Outs)?;
        let Some((_tx, outs, _rels)) = loaded.first().and_then(|c| c.decoded_outs.as_ref()) else {
            return Err(StoreError::Corrupt(
                "invariant: SH create body missing after load",
            ));
        };
        Ok(outs
            .iter()
            .find(|o| script_hash(&o.script) == *scripthash)
            .is_some_and(|o| electrs_skips_script(&o.script)))
    }

    /// Best-chain creates of `scripthash` at `view`, oldest fk first,
    /// without the genesis coinbase ([`Query::set_genesis_coinbase_txid`]).
    #[doc(hidden)]
    pub fn strong_sh_creates(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<Fk>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut fks = Vec::new();
        for fk in self.stable_sh_create_fks(scripthash)? {
            if Some(fk) == genesis || !self.confirmed_strong_in(fk, view)? {
                continue;
            }
            fks.push(fk);
        }
        Ok(fks)
    }

    /// At least `n` of the newest durable and pending creates below fk `hi`,
    /// oldest first, or every one below `hi` when there are fewer, from one
    /// even `publish_seq`, before the chain check. The durable list is read
    /// from the page that holds `hi`.
    fn stable_sh_create_fks_before(
        &self,
        scripthash: &[u8; 32],
        hi: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        self.read_stable_sh_publish(|query| {
            let durable = query.sh_create_fks_before(scripthash, hi, n)?;
            let pending: Vec<Fk> = query
                .pending_sh_create_fks(scripthash)
                .into_iter()
                .filter(|f| f.0 < hi)
                .collect();
            Ok(merge_before(n, vec![(durable, false), (pending, true)]))
        })
    }

    /// [`Self::stable_sh_create_fks_before`] from fk `lo` up.
    ///
    /// Both list the creates of any script. Their callers leave out a
    /// script electrs does not index before the first window: the views
    /// through its create count of 0, the background seeds through
    /// [`Self::sh_seed_skips`]. A check here would read a create per window.
    pub(crate) fn stable_sh_create_fks_from(
        &self,
        scripthash: &[u8; 32],
        lo: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        self.read_stable_sh_publish(|query| {
            let durable = query.sh_create_fks_from(scripthash, lo, n)?;
            let pending: Vec<Fk> = query
                .pending_sh_create_fks(scripthash)
                .into_iter()
                .filter(|f| f.0 >= lo)
                .collect();
            Ok(merge_from(n, vec![(durable, false), (pending, true)]))
        })
    }

    /// The first create fk of the best-chain block at `height`, `None` above
    /// the tip.
    ///
    /// A bound on the fks of best-chain creates by height: every create at a
    /// height below `height` has a smaller fk, every one at or above it a
    /// fk at least this. Class A gives a block's creates their fks when it
    /// first archives the block, and only then: a block is archived when no
    /// body is stored for its header (`archive_filter_need_header_fks` in
    /// `archive.rs`), so a block a reorg takes out and later reconnects
    /// keeps its fks (`Appended::contains` in `confirm_run/write.rs`), and
    /// the same tx in another block takes new ones. A block is first
    /// archived when it connects, its parent already archived, and the
    /// ranges of a wave ascend (`debug_assert_header_ranges_ascend` in
    /// `archive.rs`), so on the best chain fks ascend with height, after any
    /// reorg too. Creates of blocks off the best chain sit between and are
    /// left to the strong-chain check. A view a reorg took out meanwhile
    /// fails the page's `still_live` check.
    pub(crate) fn height_first_fk(&self, height: u32) -> Result<Option<u64>, QueryError> {
        let Some(Some(header_fk)) = self
            .store
            .confirmed
            .get_many(&[Height(height)])?
            .first()
            .copied()
        else {
            return Ok(None);
        };
        let Some((first, _)) = self.store.header_txs.get_range(header_fk)? else {
            return Err(StoreError::Corrupt("confirmed header missing body list"));
        };
        Ok(Some(first.0))
    }

    /// Durable and pending creates, oldest fk first, before the chain check.
    fn stable_sh_create_fks(&self, scripthash: &[u8; 32]) -> Result<Vec<Fk>, QueryError> {
        let (durable, pending) = self.stable_sh_postings(scripthash)?;
        let mut fks = durable;
        for fk in pending {
            if let Err(at) = fks.binary_search_by_key(&fk.0, |f| f.0) {
                fks.insert(at, fk);
            }
        }
        Ok(fks)
    }

    /// The stored genesis coinbase, once [`Query::set_genesis_coinbase_txid`]
    /// named it and the genesis block is stored.
    pub(crate) fn genesis_coinbase_fk(&self) -> Result<Option<Fk>, QueryError> {
        if let Some(fk) = self.genesis_coinbase_fk.get() {
            return Ok(Some(*fk));
        }
        let Some(txid) = self.genesis_coinbase_txid.get() else {
            return Ok(None);
        };
        let Some((fk, 0)) = self.store.get_fk_by_txid_tip_height(txid)? else {
            return Ok(None);
        };
        Ok(Some(*self.genesis_coinbase_fk.get_or_init(|| fk)))
    }

    /// See [`NewestWindow`]. `fks` is the whole posting list before the
    /// strong-chain check; the walk checks only the tail it needs.
    #[doc(hidden)]
    pub fn newest_create_window(
        &self,
        fks: &[Fk],
        k: usize,
        high: u32,
        strict: bool,
        view: &ChainView,
    ) -> Result<NewestWindow, QueryError> {
        let mut before = |hi: u64, n: usize| {
            let end = fks.partition_point(|f| f.0 < hi);
            Ok(fks[end.saturating_sub(n)..end].to_vec())
        };
        self.newest_create_window_by(&mut before, u64::MAX, k, high, strict, view)
    }

    /// [`Self::newest_create_window`] over a list read by range: `before`
    /// gives at least [`NEWEST_TAIL_CHUNK`] fks below its bound, or every
    /// one when there are fewer, starting below `hi`.
    #[doc(hidden)]
    pub fn newest_create_window_by(
        &self,
        before: &mut RangeRead<'_>,
        hi: u64,
        k: usize,
        high: u32,
        strict: bool,
        view: &ChainView,
    ) -> Result<NewestWindow, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut rev = Vec::new();
        let mut hi = hi;
        let mut counted = 0usize;
        let mut bound: Option<u32> = None;
        loop {
            let chunk = before(hi, NEWEST_TAIL_CHUNK)?;
            let Some(first) = chunk.first() else {
                break;
            };
            hi = first.0;
            let heights = self.store.tx_height_get_batch(&chunk)?;
            if heights.len() != chunk.len() {
                return Err(StoreError::Corrupt(
                    "invariant: SH create height batch length",
                ));
            }
            for (fk, h) in chunk.iter().zip(heights).rev() {
                if Some(*fk) == genesis {
                    continue;
                }
                let h = h.unwrap_or(0);
                if h > high || !self.confirmed_strong_in(*fk, view)? {
                    continue;
                }
                rev.push((h, *fk));
                // A strict cursor does not count its own height. An open
                // window does. The two checks stay separate statements.
                if strict {
                    if h >= high {
                        continue;
                    }
                }
                counted = counted.saturating_add(1);
                if counted == k {
                    bound = Some(h);
                }
            }
            if chunk.len() < NEWEST_TAIL_CHUNK {
                break;
            }
            if let Some(t) = bound {
                if rev.last().is_some_and(|(h, _)| *h < t) {
                    break;
                }
            }
        }
        let Some(low) = bound else {
            return Ok(NewestWindow {
                bound: None,
                creates: rev,
            });
        };
        rev.retain(|(h, _)| *h >= low);
        Ok(NewestWindow {
            bound: Some(low),
            creates: rev,
        })
    }

    /// [`NewestWindow`] from the oldest end, over a list read by range:
    /// strong creates at or above `low` in fk order, `bound` the height of
    /// the `k`-th counted one. A strict cursor does not count its own
    /// height. `from` gives at least [`NEWEST_TAIL_CHUNK`] fks at or above
    /// its bound, or every one when there are fewer, starting at `lo`.
    #[doc(hidden)]
    pub fn oldest_create_window_by(
        &self,
        from: &mut RangeRead<'_>,
        lo: u64,
        k: usize,
        low: u32,
        strict: bool,
        view: &ChainView,
    ) -> Result<NewestWindow, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut out = Vec::new();
        let mut lo = lo;
        let mut counted = 0usize;
        let mut bound: Option<u32> = None;
        loop {
            let chunk = from(lo, NEWEST_TAIL_CHUNK)?;
            let Some(last) = chunk.last() else {
                break;
            };
            lo = last.0.saturating_add(1);
            let heights = self.store.tx_height_get_batch(&chunk)?;
            if heights.len() != chunk.len() {
                return Err(StoreError::Corrupt(
                    "invariant: SH create height batch length",
                ));
            }
            for (fk, h) in chunk.iter().zip(heights) {
                if Some(*fk) == genesis {
                    continue;
                }
                let h = h.unwrap_or(0);
                if h < low || !self.confirmed_strong_in(*fk, view)? {
                    continue;
                }
                out.push((h, *fk));
                if strict {
                    if h <= low {
                        continue;
                    }
                }
                counted = counted.saturating_add(1);
                if counted == k {
                    bound = Some(h);
                }
            }
            if chunk.len() < NEWEST_TAIL_CHUNK {
                break;
            }
            if let Some(t) = bound {
                if out.last().is_some_and(|(h, _)| *h > t) {
                    break;
                }
            }
        }
        let Some(high) = bound else {
            return Ok(NewestWindow {
                bound: None,
                creates: out,
            });
        };
        out.retain(|(h, _)| *h <= high);
        Ok(NewestWindow {
            bound: Some(high),
            creates: out,
        })
    }

    /// Spends of a posting list shorter than the page limit.
    ///
    /// Every create that can still land on the page is in `creates`, so the
    /// spend slots of those creates are the whole answer. One
    /// [`Self::join_spends_wave`] is that batch. A spender above `high`
    /// belongs on an earlier page. This is not [`Self::sh_join`]: a short
    /// list can still sit above `--max-sh-creates`, and the page must not
    /// fill the join slot.
    #[doc(hidden)]
    pub fn spends_of_retained_creates(
        &self,
        scripthash: &[u8; 32],
        creates: &[(u32, Fk)],
        high: u32,
        view: &ChainView,
    ) -> Result<Vec<SpendHit>, QueryError> {
        self.spends_of_creates_admitted(scripthash, creates, high, view, None)
    }

    /// [`Self::spends_of_retained_creates`] for a read that holds an unpaged
    /// admit (`counted` is `Some`): its expanded outputs count against
    /// `--max-sh-creates` and `--heavy-sh-creates` as the unpaged join's do.
    /// `counted` belongs to the enclosing read, so a heavy turn taken here
    /// stays held until that read returns. `None` is a page no longer than
    /// its limit: no create count admits it, so the read takes the bounds of
    /// the page's body decode ([`Self::expand_creates_short`]).
    fn spends_of_creates_admitted<'q>(
        &'q self,
        scripthash: &[u8; 32],
        creates: &[(u32, Fk)],
        high: u32,
        view: &ChainView,
        counted: Option<&mut UnpagedOutputs<'q>>,
    ) -> Result<Vec<SpendHit>, QueryError> {
        if creates.is_empty() || !self.spend_index_enabled() {
            return Ok(Vec::new());
        }
        let fks: Vec<Fk> = creates.iter().map(|(_, fk)| *fk).collect();
        let need = ShJoinNeed {
            create_identity: false,
            spender_identity: true,
        };
        let outs = if let Some(counted) = counted {
            self.expand_creates_counted(scripthash, &fks, need, counted)?
        } else {
            self.expand_creates_short(scripthash, &fks, need)?
        };
        let mut hits = Vec::new();
        for row in self.join_spends_wave(&outs, need, view)? {
            for spender in row.spenders {
                if spender.height > high {
                    continue;
                }
                hits.push(SpendHit {
                    spender: spender.fk,
                    height: spender.height,
                    parent: row.out.create_tx_fk,
                    vout: row.out.vout,
                });
            }
        }
        Ok(hits)
    }

    /// The spend read of a page no longer than its limit, under the bounds
    /// [`Self::sh_matched_outs_within`] puts on the page's body decode: a
    /// transaction past [`sh_outputs_bound`] outputs is refused from its
    /// `create.loc` row before its decode ([`StoreError::ShTxOutputsCap`]),
    /// and more than that bound of outputs paying the script beyond the
    /// first of each transaction after the wave that passed it
    /// ([`StoreError::ShOutputsCap`]), so the read holds no more than that
    /// many outputs plus one wave. With the cap lifted nothing is refused.
    fn expand_creates_short(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        let cap = self.sh_decode_cap();
        let mut extra = 0u64;
        self.expand_create_fks_waved(
            scripthash,
            fks,
            need,
            |n_out| refuse_tx_outputs_past(n_out, cap),
            |wave| {
                extra = extra.saturating_add(extra_outputs_of(wave));
                refuse_extra_outputs_past(extra, cap)
            },
        )
    }

    #[doc(hidden)]
    pub fn sh_matched_outs(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
    ) -> Result<HashMap<Fk, Vec<(u32, i64)>>, QueryError> {
        self.sh_matched_outs_within(scripthash, fks, 0)
    }

    /// [`Self::sh_matched_outs`] under `cap` (0: none): a transaction with
    /// more outputs than [`sh_outputs_bound`] of `cap` is refused from its
    /// `create.loc` row before its body is decoded
    /// ([`StoreError::ShTxOutputsCap`]), and more outputs paying the script
    /// beyond the first of each transaction than that bound are refused
    /// after the wave that passed it
    /// ([`refuse_extra_outputs_past`]). For every page body: a newest page's
    /// rows and its spenders' parents, a reader page's, and a reader
    /// cursor.
    fn sh_matched_outs_within(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        cap: u32,
    ) -> Result<HashMap<Fk, Vec<(u32, i64)>>, QueryError> {
        if fks.is_empty() {
            return Ok(HashMap::new());
        }
        // The bodies decode in the waves the spend read uses, so no decode
        // holds more than one wave of outputs. A heavy turn that read took is
        // held by the caller until the page returns. With `cap` 0 nothing is
        // counted or refused.
        let mut matched = HashMap::new();
        let mut extra = 0u64;
        self.for_each_create_wave(
            fks,
            |n_out| refuse_tx_outputs_past(n_out, cap),
            |chunk, locs| {
                for create in self.load_sh_create_wave_at_locs(chunk, locs)? {
                    let Some((_tx, outs, _rels)) = &create.decoded_outs else {
                        return Err(StoreError::Corrupt(
                            "invariant: SH create missing decoded outs",
                        ));
                    };
                    let mut rows = Vec::new();
                    for (vout, o) in outs.iter().enumerate() {
                        if script_hash(&o.script) != *scripthash {
                            continue;
                        }
                        // An unspendable output keeps its row (the tx stays
                        // on the page) but funds no coin.
                        let value = if rbitcoin_consensus::policy::is_unspendable(&o.script) {
                            0
                        } else {
                            o.value as i64
                        };
                        rows.push((vout as u32, value));
                    }
                    extra = extra.saturating_add(rows.len().saturating_sub(1) as u64);
                    matched.insert(create.fk, rows);
                }
                refuse_extra_outputs_past(extra, cap)
            },
        )?;
        for fk in fks {
            if !matched.contains_key(fk) {
                return Err(StoreError::Corrupt(
                    "invariant: SH create body missing after load",
                ));
            }
        }
        Ok(matched)
    }

    /// Spends that can land on a newest-first page.
    ///
    /// Reads the spend slots of the page's creates and of the creates below
    /// the page bound: work per create, not per block of the gap. With no
    /// page limit to compare, every call takes the unpaged cap and heavy
    /// turn. A spender counts only at a height inside `[low, high]`.
    #[doc(hidden)]
    pub fn spends_for_newest_page(
        &self,
        scripthash: &[u8; 32],
        members: &[Fk],
        window: &NewestWindow,
        high: u32,
        view: &ChainView,
    ) -> Result<Vec<SpendHit>, QueryError> {
        let admit = self.unpaged_join_admit(scripthash)?;
        let mut counted = UnpagedOutputs::new(admit.heavy);
        // Debug drops the probe before `admit`, so a released heavy turn is
        // not counted as still running. The turn covers the inner read.
        #[cfg(debug_assertions)]
        let _probe = self.sh_join_probe.enter(admit.heavy);
        #[cfg(not(debug_assertions))]
        let _admit = admit;
        self.spends_for_newest_page_inner(
            scripthash,
            members,
            window,
            high,
            view,
            Some(&mut counted),
        )
    }

    /// [`Self::spends_for_newest_page`] for a caller that already holds the
    /// admit a full page needs (`counted` is `Some`, the read's own output
    /// count), or none for a list no longer than the page.
    fn spends_for_newest_page_inner<'q>(
        &'q self,
        scripthash: &[u8; 32],
        members: &[Fk],
        window: &NewestWindow,
        high: u32,
        view: &ChainView,
        counted: Option<&mut UnpagedOutputs<'q>>,
    ) -> Result<Vec<SpendHit>, QueryError> {
        let Some(low) = window.bound else {
            return self.spends_of_creates_admitted(
                scripthash,
                &window.creates,
                high,
                view,
                counted,
            );
        };
        note_sh_page_scan(self);
        let mut creates = window.creates.clone();
        let mut kept: Vec<u64> = window.creates.iter().map(|(_, fk)| fk.0).collect();
        kept.sort_unstable();
        let mut older = Vec::new();
        for fk in members {
            if kept.binary_search(&fk.0).is_err() {
                older.push(*fk);
            }
        }
        if !older.is_empty() {
            let heights = self.store.tx_height_get_batch(&older)?;
            if heights.len() != older.len() {
                return Err(StoreError::Corrupt(
                    "invariant: SH create height batch length",
                ));
            }
            for (fk, h) in older.iter().zip(heights) {
                let h = h.unwrap_or(0);
                if h < low {
                    creates.push((h, *fk));
                }
            }
        }
        let mut hits =
            self.spends_of_creates_admitted(scripthash, &creates, high, view, counted)?;
        hits.retain(|hit| hit.height >= low);
        Ok(hits)
    }

    fn newest_limited_summaries(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let Some(k) = filter.limit else {
            return Err(StoreError::Corrupt("invariant: newest page limit"));
        };
        if let Some(to) = filter.to_height {
            if to <= 0 {
                return Ok(FilteredHistory {
                    rows: Vec::new(),
                    cursor_missing: filter.after_txid.is_some(),
                });
            }
        }
        let Some(scan) = self.newest_page_scan(filter, view)? else {
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: true,
            });
        };
        // A list no longer than the page reads at most a page of creates. A
        // longer one can walk every create above a deep cursor, so it takes
        // the unpaged cap and heavy turn from the create count, before the
        // posting list is loaded. The reader walks to an offset; the
        // create walk below widens its window by the rows the offset skips.
        let creates = self.scripthash_create_count(scripthash)?;
        if self.sh_creates_over_cap(creates) && usize::try_from(creates).map_or(true, |n| n > k) {
            if !filter.after_absent_keeps_older
                && !self.cursor_in_script(scripthash, filter, creates)?
            {
                return Ok(FilteredHistory {
                    rows: Vec::new(),
                    cursor_missing: true,
                });
            }
            let reader = self.sh_spend_reader_or_refusal(scripthash, creates, view)?;
            return self.reader_offset_page(scripthash, filter, view, scan, k, &reader);
        }
        let k = k.saturating_add(filter.offset);
        let over = |n: usize| n > k;
        let t0 = std::time::Instant::now();
        let r0 = rbitcoin_store::read_count::now();
        let mut admit = if usize::try_from(creates).map_or(true, over) {
            Some(self.creates_admit(creates)?)
        } else {
            None
        };
        let postings = self.stable_sh_create_fks(scripthash)?;
        // A publish between the count and the list can grow it past the page.
        if admit.is_none() && over(postings.len()) {
            let n = u32::try_from(postings.len()).unwrap_or(u32::MAX);
            admit = Some(self.creates_admit(n)?);
        }
        let window = self.newest_create_window(&postings, k, scan.high, scan.strict, view)?;
        let full = window.bound.is_some();
        // The read's own output count: a heavy turn its spend read takes
        // stays held through the body decode below, until the page returns.
        let mut counted = admit.as_ref().map(|a| UnpagedOutputs::new(a.heavy));
        // Debug drops the probe before `admit`, so a released heavy turn is
        // not counted as still running. The turn covers the body load below.
        #[cfg(debug_assertions)]
        let _probe = admit.as_ref().map(|a| self.sh_join_probe.enter(a.heavy));
        #[cfg(not(debug_assertions))]
        let _admit = admit;
        let members = if full {
            self.strong_sh_creates(scripthash, view)?
        } else {
            Vec::new()
        };
        let hits = self.spends_for_newest_page_inner(
            scripthash,
            &members,
            &window,
            scan.high,
            view,
            counted.as_mut(),
        )?;
        let page = self.newest_page_rows(scripthash, filter, &scan, window.creates, hits)?;
        // The join's reads for a list longer than the page, comparable with
        // the reader's INFO line.
        if usize::try_from(creates).map_or(true, over) {
            let reads = rbitcoin_store::read_count::now().since(r0);
            rbitcoin_log::debug!(
                Query,
                "sh-page: join page creates={} rows={} reads={} read_bytes={} pages={} elapsed_ms={}",
                creates,
                page.rows.len(),
                reads.reads,
                reads.bytes,
                reads.pages,
                t0.elapsed().as_millis()
            );
        }
        Ok(page)
    }

    /// [`Self::reader_page`] after `filter.offset` rows: the page starts at
    /// the height that holds the first row it keeps
    /// ([`Self::reader_offset_start`]) and drops the rows of that height
    /// before it. Past the last row the page is empty.
    fn reader_offset_page(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
        scan: NewestPageScan,
        k: usize,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        if filter.offset == 0 {
            return self.reader_page(scripthash, filter, view, &scan, k, reader);
        }
        let asc = filter.order.ascending();
        let Some((h, within)) =
            self.reader_offset_start(scripthash, view, reader, filter.offset, asc)?
        else {
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: false,
            });
        };
        let scan = if asc {
            NewestPageScan { low: h, ..scan }
        } else {
            NewestPageScan {
                high: h,
                strict: false,
                after_fk: None,
                low: 0,
            }
        };
        let skipped = HistoryFilter {
            offset: within,
            ..filter.clone()
        };
        self.reader_page(
            scripthash,
            &skipped,
            view,
            &scan,
            k.saturating_add(within),
            reader,
        )
    }

    /// The height that holds row `offset` of a script's history in the
    /// page's order, and how many rows of that height come before it;
    /// `None` when the history has no more rows. A row is a strong create or
    /// spender at or below the view, each tx once, without the genesis
    /// coinbase, as [`Self::reader_page`] keeps them. The create list and
    /// the spend lists are walked together in fk order, which is height
    /// order for strong txs, from the newest end or with `asc` from the
    /// oldest; heights and strong bits are resident, so the walk reads
    /// only the lists, under the reader's budget. With row checkpoints
    /// ([`crate::sh_rows`]) the walk starts at the last one at or before
    /// the row; newest first it first walks the rows above the last one,
    /// for the total. Logs the list entries walked at INFO.
    fn reader_offset_start(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        offset: usize,
        asc: bool,
    ) -> Result<Option<(u32, usize)>, QueryError> {
        OFFSET_WALKED.with(|c| c.set(0));
        let at = self.reader_offset_find(scripthash, view, reader, offset, asc);
        rbitcoin_log::info!(
            "sh-spend-index: reader offset offset={offset} order={} walked={} height={}",
            if asc { "asc" } else { "desc" },
            OFFSET_WALKED.with(std::cell::Cell::get),
            match &at {
                Ok(Some((h, _))) => h.to_string(),
                Ok(None) => "past the end".to_string(),
                Err(e) => e.to_string(),
            }
        );
        at
    }

    /// [`Self::reader_offset_start`] before its log line.
    fn reader_offset_find(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        offset: usize,
        asc: bool,
    ) -> Result<Option<(u32, usize)>, QueryError> {
        let off = offset as u64;
        if asc {
            let Some(cp) = self.sh_rows_start(scripthash, view, off)? else {
                return self.reader_offset_walk(scripthash, view, reader, offset, asc);
            };
            return self.reader_row_at(scripthash, view, reader, cp, off);
        }
        let Some(last) = self.sh_rows_start(scripthash, view, u64::MAX)? else {
            return self.reader_offset_walk(scripthash, view, reader, offset, asc);
        };
        // Oldest first: the rows above the last checkpoint, by height, give
        // the total and hold the newest rows.
        let mut tail: Vec<(u32, u64)> = Vec::new();
        self.reader_heights_from(scripthash, view, reader, last.height, &mut |h, n| {
            tail.push((h, n));
            true
        })?;
        let total = last.rows_below + tail.iter().map(|(_, n)| n).sum::<u64>();
        if off >= total {
            return Ok(None);
        }
        let row = total - 1 - off;
        let (h, n, within) = if row >= last.rows_below {
            let mut below = last.rows_below;
            let mut at = None;
            for (h, n) in tail {
                if below + n > row {
                    at = Some((h, n, row - below));
                    break;
                }
                below += n;
            }
            at.ok_or(StoreError::Corrupt("invariant: SH row past the total"))?
        } else {
            let cp = self
                .sh_rows_start(scripthash, view, row)?
                .unwrap_or_default();
            self.reader_row_in(scripthash, view, reader, cp, row)?
                .ok_or(StoreError::Corrupt("invariant: SH row past the total"))?
        };
        // Newest first, the rows of `h` before row `row` are those after it
        // oldest first.
        let before = n - 1 - within;
        Ok(Some((h, usize::try_from(before).unwrap_or(usize::MAX))))
    }

    /// The height that holds oldest-first row `row`, walking from
    /// checkpoint `cp`, and the rows of that height before it.
    fn reader_row_at(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        cp: crate::sh_rows::ShRowsCheckpoint,
        row: u64,
    ) -> Result<Option<(u32, usize)>, QueryError> {
        Ok(self
            .reader_row_in(scripthash, view, reader, cp, row)?
            .map(|(h, _, within)| (h, usize::try_from(within).unwrap_or(usize::MAX))))
    }

    /// [`Self::reader_row_at`] with the rows of that height: (height,
    /// rows at it, rows of it before `row`).
    fn reader_row_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        cp: crate::sh_rows::ShRowsCheckpoint,
        row: u64,
    ) -> Result<Option<(u32, u64, u64)>, QueryError> {
        let mut below = cp.rows_below;
        let mut at = None;
        self.reader_heights_from(scripthash, view, reader, cp.height, &mut |h, n| {
            if below + n > row {
                at = Some((h, n, row - below));
                return false;
            }
            below += n;
            true
        })?;
        Ok(at)
    }

    /// Walk a script's rows oldest first from height `from` (the oldest
    /// row at 0) up to `view`, as [`Self::reader_page`] keeps them: `visit`
    /// gets each height and its row count, in height order, and a `false`
    /// from it ends the walk. Under the reader's budget.
    fn reader_heights_from(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        from: u32,
        visit: &mut dyn FnMut(u32, u64) -> bool,
    ) -> Result<(), QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let lo = match from {
            0 => 0,
            h => self
                .height_first_fk(h)?
                .ok_or(StoreError::Stale("chain view moved"))?,
        };
        let mut creates = FkWalk::from(true, lo);
        let mut spenders = FkWalk::from(true, lo);
        let mut cur: Option<(u32, u64)> = None;
        loop {
            reader.budget.check()?;
            creates.fill(&mut |b, n| self.stable_sh_create_fks_from(scripthash, b, n))?;
            spenders.fill(&mut |b, n| self.sh_spend_spenders_from(reader, b, n))?;
            let Some(fk) = FkWalk::next_of(&mut creates, &mut spenders) else {
                break;
            };
            OFFSET_WALKED.with(|c| c.set(c.get() + 1));
            if Some(fk) == genesis || !self.confirmed_strong_in(fk, view)? {
                continue;
            }
            let h = self
                .store
                .tx_height_get_batch(&[fk])?
                .first()
                .copied()
                .flatten()
                .unwrap_or(0);
            cur = match cur {
                Some((ch, n)) if ch == h => Some((h, n + 1)),
                Some((ch, n)) => {
                    if !visit(ch, n) {
                        return Ok(());
                    }
                    Some((h, 1))
                }
                None => Some((h, 1)),
            };
        }
        if let Some((ch, n)) = cur {
            visit(ch, n);
        }
        Ok(())
    }

    /// [`Self::reader_offset_start`] without checkpoints: the lists walked
    /// from the end the page reads from.
    fn reader_offset_walk(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        offset: usize,
        asc: bool,
    ) -> Result<Option<(u32, usize)>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut creates = FkWalk::new(asc);
        let mut spenders = FkWalk::new(asc);
        let mut passed = 0usize;
        let mut cur: Option<(u32, usize)> = None;
        loop {
            reader.budget.check()?;
            creates.fill(&mut |b, n| {
                if asc {
                    self.stable_sh_create_fks_from(scripthash, b, n)
                } else {
                    self.stable_sh_create_fks_before(scripthash, b, n)
                }
            })?;
            spenders.fill(&mut |b, n| {
                if asc {
                    self.sh_spend_spenders_from(reader, b, n)
                } else {
                    self.sh_spend_spenders_before(reader, b, n)
                }
            })?;
            let Some(fk) = FkWalk::next_of(&mut creates, &mut spenders) else {
                break;
            };
            OFFSET_WALKED.with(|c| c.set(c.get() + 1));
            if Some(fk) == genesis || !self.confirmed_strong_in(fk, view)? {
                continue;
            }
            let h = self
                .store
                .tx_height_get_batch(&[fk])?
                .first()
                .copied()
                .flatten()
                .unwrap_or(0);
            cur = match cur {
                Some((ch, n)) if ch == h => Some((h, n + 1)),
                Some((ch, n)) => {
                    if passed + n > offset {
                        return Ok(Some((ch, offset - passed)));
                    }
                    passed += n;
                    Some((h, 1))
                }
                None => Some((h, 1)),
            };
        }
        Ok(cur.and_then(|(ch, n)| (passed + n > offset).then(|| (ch, offset - passed))))
    }

    /// A page of a script with a complete spend history, from the spend
    /// index ([`crate::sh_spend_reader`]). Newest first: the newest `k`
    /// creates and the newest `k` spenders by the same window walk, both
    /// kept from the higher of their two bounds down, so every row newer
    /// than the page's last is there. Oldest first ([`HistoryOrder::ascending`]):
    /// the oldest `k` of each from the cursor's height up, kept up to the
    /// lower of the two bounds. Only the rows on the page are valued
    /// ([`Self::reader_page_rows`]). Logs the reads at INFO.
    fn reader_page(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
        scan: &NewestPageScan,
        k: usize,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let t0 = std::time::Instant::now();
        let r0 = rbitcoin_store::read_count::now();
        let asc = filter.order.ascending();
        // The lists are read by range from the cursor's fk bound
        // ([`Self::height_first_fk`]), never from their far end.
        let (creates, spenders, keep): (NewestWindow, NewestWindow, Box<dyn Fn(u32) -> bool>) =
            if asc {
                let low = if scan.strict { scan.high } else { scan.low };
                let lo = match low {
                    0 => 0,
                    h => self
                        .height_first_fk(h)?
                        .ok_or(StoreError::Stale("chain view moved"))?,
                };
                let mut c_from =
                    |lo: u64, n: usize| self.stable_sh_create_fks_from(scripthash, lo, n);
                let c = self.oldest_create_window_by(&mut c_from, lo, k, low, scan.strict, view)?;
                let mut s_from = |lo: u64, n: usize| self.sh_spend_spenders_from(reader, lo, n);
                let s = self.oldest_create_window_by(&mut s_from, lo, k, low, scan.strict, view)?;
                let high = match (c.bound, s.bound) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                (c, s, Box::new(move |h: u32| high.is_none_or(|x| h <= x)))
            } else {
                let hi = match scan.high.checked_add(1) {
                    Some(h) if h <= view.height.0 => self.height_first_fk(h)?.unwrap_or(u64::MAX),
                    _ => u64::MAX,
                };
                let mut c_before =
                    |hi: u64, n: usize| self.stable_sh_create_fks_before(scripthash, hi, n);
                let c = self.newest_create_window_by(
                    &mut c_before,
                    hi,
                    k,
                    scan.high,
                    scan.strict,
                    view,
                )?;
                let mut s_before = |hi: u64, n: usize| self.sh_spend_spenders_before(reader, hi, n);
                let s = self.newest_create_window_by(
                    &mut s_before,
                    hi,
                    k,
                    scan.high,
                    scan.strict,
                    view,
                )?;
                let low = match (c.bound, s.bound) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (a, b) => a.or(b),
                };
                (c, s, Box::new(move |h: u32| low.is_none_or(|l| h >= l)))
            };
        let page_creates: Vec<(u32, Fk)> = creates
            .creates
            .into_iter()
            .filter(|(h, _)| keep(*h))
            .collect();
        let page_spenders: Vec<(u32, Fk)> = spenders
            .creates
            .into_iter()
            .filter(|(h, _)| keep(*h))
            .collect();
        let page = self.reader_page_rows(
            scripthash,
            filter,
            scan,
            page_creates,
            page_spenders,
            reader,
        )?;
        let reads = rbitcoin_store::read_count::now().since(r0);
        rbitcoin_log::info!(
            "sh-spend-index: reader page creates={} spenders={} rows={} reads={} read_bytes={} \
             pages={} elapsed_ms={} order={} budget_pages={} budget={}",
            reader.entries - reader.listed,
            reader.listed + reader.gap.len() as u64,
            page.rows.len(),
            reads.reads,
            reads.bytes,
            reads.pages,
            t0.elapsed().as_millis(),
            if asc { "asc" } else { "desc" },
            reader.budget.pages(),
            reader.budget.limit
        );
        // The last check covers the reads after the loop's: a page that read
        // more than its budget is refused even when complete.
        reader.budget.check()?;
        // The lists were read after the reader checked the view; a reorg
        // since then can have taken entries out of them.
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        Ok(page)
    }

    /// The rows of a newest-first page from its creates (height, fk) and
    /// the spend hits that can land on it: per row the net value for the
    /// script, funded minus spent, then [`apply_history_filter`] with the
    /// scan's cursor rule. A hit whose output does not pay the script is
    /// left out. The bodies decode under `--max-sh-creates`
    /// ([`Self::sh_matched_outs_within`]).
    #[doc(hidden)]
    pub fn newest_page_rows(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        scan: &NewestPageScan,
        creates: Vec<(u32, Fk)>,
        hits: Vec<SpendHit>,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let (net, height_of) = self.page_net(scripthash, creates, hits, self.sh_decode_cap())?;
        let items = self.page_items(net.keys().copied(), &height_of)?;
        let filtered = apply_history_filter(&items, &page_filter(filter, scan));
        let rows = filtered
            .rows
            .into_iter()
            .map(|item| ScriptHashTxSummary {
                txid: item.txid,
                value: net.get(&item.tx_fk).copied().unwrap_or(0),
                height: item.height,
                tx_fk: item.tx_fk,
            })
            .collect();
        Ok(FilteredHistory {
            rows,
            cursor_missing: filtered.cursor_missing,
        })
    }

    /// Per row of a page, funded minus spent for the script, and its
    /// height: a create counts the outputs paying the script, a spender
    /// the spent outputs of `hits` that pay it. A create paying nothing
    /// and a hit on an output that does not pay the script are left out.
    /// The bodies decode under `cap` ([`Self::sh_matched_outs_within`]).
    fn page_net(
        &self,
        scripthash: &[u8; 32],
        creates: Vec<(u32, Fk)>,
        hits: Vec<SpendHit>,
        cap: u32,
    ) -> Result<PageNet, QueryError> {
        let mut decode = creates.iter().map(|(_, fk)| *fk).collect::<Vec<_>>();
        for hit in &hits {
            decode.push(hit.parent);
        }
        decode.sort_unstable_by_key(|fk| fk.0);
        decode.dedup();
        note_sh_page_body(self);
        let matched = self.sh_matched_outs_within(scripthash, &decode, cap)?;
        let mut net: HashMap<Fk, i64> = HashMap::new();
        let mut height_of: HashMap<Fk, u32> = HashMap::new();
        for (h, fk) in creates {
            let Some(outs) = matched.get(&fk) else {
                continue;
            };
            if outs.is_empty() {
                continue;
            }
            let sum = outs
                .iter()
                .fold(0i64, |acc, (_, value)| acc.saturating_add(*value));
            net.insert(fk, sum);
            height_of.insert(fk, h);
        }
        for hit in hits {
            let Some(outs) = matched.get(&hit.parent) else {
                continue;
            };
            let Some(value) = outs
                .iter()
                .find(|(vout, _)| *vout == hit.vout)
                .map(|(_, v)| *v)
            else {
                continue;
            };
            height_of.entry(hit.spender).or_insert(hit.height);
            net.entry(hit.spender)
                .and_modify(|n| *n = n.saturating_sub(value))
                .or_insert(0i64.saturating_sub(value));
        }
        Ok((net, height_of))
    }

    /// History items of the rows `fks`, at their heights in `height_of`,
    /// with their txids, unsorted.
    fn page_items(
        &self,
        fks: impl Iterator<Item = Fk>,
        height_of: &HashMap<Fk, u32>,
    ) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        let row_fks: Vec<Fk> = fks.collect();
        let txids = self.store.txids_get_many(&row_fks)?;
        if txids.len() != row_fks.len() {
            return Err(StoreError::Corrupt("invariant: SH page txid batch length"));
        }
        let mut items = Vec::with_capacity(row_fks.len());
        for (fk, txid) in row_fks.iter().zip(txids) {
            let Some(txid) = txid else {
                return Err(StoreError::Corrupt("invariant: SH page missing txid"));
            };
            let Some(height) = height_of.get(fk).copied() else {
                return Err(StoreError::Corrupt("invariant: SH page missing height"));
            };
            items.push(ScriptHashHistoryItem {
                height: i64::from(height),
                txid,
                tx_fk: *fk,
                fee: None,
            });
        }
        Ok(items)
    }

    /// The rows of a reader page from the creates and spenders (height,
    /// fk) at its heights: the rows are ordered and filtered first, by
    /// height and txid, and only the rows the page keeps are valued, so a
    /// spender's inputs are read only when it is on the page. Every create
    /// pays the script and every spender spends from it, so each kept row
    /// has a value.
    fn reader_page_rows(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        scan: &NewestPageScan,
        creates: Vec<(u32, Fk)>,
        spenders: Vec<(u32, Fk)>,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let mut height_of: HashMap<Fk, u32> = HashMap::new();
        for (h, fk) in creates.iter().chain(spenders.iter()) {
            height_of.entry(*fk).or_insert(*h);
        }
        let items = self.page_items(height_of.keys().copied(), &height_of)?;
        let filtered = apply_history_filter(&items, &page_filter(filter, scan));
        let kept: HashSet<Fk> = filtered.rows.iter().map(|r| r.tx_fk).collect();
        let creates: Vec<(u32, Fk)> = creates
            .into_iter()
            .filter(|(_, fk)| kept.contains(fk))
            .collect();
        let mut hits = Vec::new();
        for (h, spender) in spenders {
            if !kept.contains(&spender) {
                continue;
            }
            reader.budget.check()?;
            for (parent, vout) in self.tx_prevouts_for_fk(spender)? {
                if parent.is_null() {
                    continue;
                }
                hits.push(SpendHit {
                    spender,
                    height: h,
                    parent,
                    vout,
                });
            }
        }
        // No counted read bounded these bodies: the page's rows and its
        // spenders' parents decode under the cap.
        let (net, _) = self.page_net(scripthash, creates, hits, self.sh_decode_cap())?;
        let mut rows = Vec::with_capacity(filtered.rows.len());
        for item in filtered.rows {
            let Some(value) = net.get(&item.tx_fk).copied() else {
                return Err(StoreError::Corrupt("invariant: SH reader row pays nothing"));
            };
            rows.push(ScriptHashTxSummary {
                txid: item.txid,
                value,
                height: item.height,
                tx_fk: item.tx_fk,
            });
        }
        Ok(FilteredHistory {
            rows,
            cursor_missing: filtered.cursor_missing,
        })
    }

    /// Confirmed history for a scripthash, filtered by height window / limit / cursor.
    ///
    /// A limited newest-first page walks the posting tail. When that walk
    /// counts `limit` creates, it reads the spend slots of the page's creates
    /// and of creates below that height, so a spend of an older coin is
    /// included, and keeps a spender only inside the page. When the list is
    /// shorter than the limit, it reads the spend slots of the creates it
    /// kept. Other filters
    /// assemble the confirmed history, then apply [`apply_history_filter`].
    /// Pins the SH watermark, not live tip.
    pub fn scripthash_history_filtered(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: filter.after_txid.is_some(),
            });
        };
        self.scripthash_history_filtered_in(scripthash, filter, &view)
    }

    /// Confirmed rows in `[from_height, to_height)`.
    ///
    /// Creates below `from_height` stay as foreign keys. Spends in the window
    /// come from the spend slots of this script's outputs in every create at
    /// or below the window's top, not from [`Self::sh_join`] and not from the
    /// window's blocks. That reads every create, so it takes the unpaged cap
    /// and heavy turn.
    #[doc(hidden)]
    pub fn height_window_history(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        let Some(high) = Self::window_high(filter, view) else {
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: filter.after_txid.is_some(),
            });
        };
        let from = filter.from_height;
        if from > high {
            return Ok(apply_history_filter(&[], filter));
        }
        let span = high.saturating_sub(from).saturating_add(1);
        if span > MAX_HISTORY_WINDOW {
            return Err(StoreError::Rejected("history window too wide"));
        }
        // The window needs every create to decide whether a spend in it
        // pays the script. Take the unpaged cap and heavy turn for that read.
        let admit = self.unpaged_join_admit(scripthash)?;
        let mut counted = UnpagedOutputs::new(admit.heavy);
        #[cfg(debug_assertions)]
        let _probe = self.sh_join_probe.enter(admit.heavy);
        #[cfg(not(debug_assertions))]
        let _admit = admit;
        let members = self.strong_sh_creates(scripthash, view)?;
        let heights = self.store.tx_height_get_batch(&members)?;
        if heights.len() != members.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create height batch length",
            ));
        }
        let mut height_of: HashMap<Fk, u32> = HashMap::new();
        for (fk, h) in members.iter().zip(&heights) {
            let h = h.unwrap_or(0);
            if h < from {
                continue;
            }
            if h > high {
                continue;
            }
            height_of.insert(*fk, h);
        }
        // Spends in the window come from the spend slots of this script's
        // outputs in every create at or below `high`: work per create, which
        // the admit above caps, not per block of the window.
        let below: Vec<(u32, Fk)> = members
            .iter()
            .zip(&heights)
            .map(|(fk, h)| (h.unwrap_or(0), *fk))
            .filter(|(h, _)| *h <= high)
            .collect();
        for hit in
            self.spends_of_creates_admitted(scripthash, &below, high, view, Some(&mut counted))?
        {
            if hit.height >= from {
                height_of.entry(hit.spender).or_insert(hit.height);
            }
        }
        let mut row_fks: Vec<Fk> = height_of.keys().copied().collect();
        row_fks.sort_unstable_by_key(|fk| fk.0);
        let txids = self.store.txids_get_many(&row_fks)?;
        if txids.len() != row_fks.len() {
            return Err(StoreError::Corrupt("invariant: SH page txid batch length"));
        }
        let mut items = Vec::with_capacity(row_fks.len());
        for (fk, txid) in row_fks.iter().zip(txids) {
            let Some(txid) = txid else {
                return Err(StoreError::Corrupt("invariant: SH page missing txid"));
            };
            let Some(height) = height_of.get(fk).copied() else {
                return Err(StoreError::Corrupt("invariant: SH page missing height"));
            };
            items.push(ScriptHashHistoryItem {
                height: i64::from(height),
                txid,
                tx_fk: *fk,
                fee: None,
            });
        }
        Ok(apply_history_filter(&items, filter))
    }

    /// Exclusive `to_height` clipped to the pinned view. `None` when the
    /// window is empty.
    #[doc(hidden)]
    pub fn window_high(filter: &HistoryFilter, view: &ChainView) -> Option<u32> {
        let mut high = view.height.0;
        if let Some(to) = filter.to_height {
            if to <= 0 {
                return None;
            }
            let cap = u32::try_from(to.saturating_sub(1)).unwrap_or(u32::MAX);
            high = high.min(cap);
        }
        Some(high)
    }

    pub fn scripthash_history_filtered_in(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        let page = if self.newest_limited_page(filter) {
            Some(self.newest_limited_summaries(scripthash, filter, view)?)
        } else {
            self.oldest_limited_summaries(scripthash, filter, view)?
        };
        if let Some(page) = page {
            return Ok(FilteredHistory {
                cursor_missing: page.cursor_missing,
                rows: page
                    .rows
                    .into_iter()
                    .map(|row| ScriptHashHistoryItem {
                        height: row.height,
                        txid: row.txid,
                        tx_fk: row.tx_fk,
                        fee: None,
                    })
                    .collect(),
            });
        }
        if filter.from_height > 0 {
            return self.height_window_history(scripthash, filter, view);
        }
        let joined = self.sh_join_limited(
            scripthash,
            ShJoinNeed::HISTORY,
            filter.to_height,
            view,
            Some(filter),
        )?;
        Ok(history_items_from_joined(&joined, filter))
    }

    /// Confirmed history using a connection-local join slot when `to_height` is open
    /// or the slot already holds this scripthash at the current tip.
    pub fn scripthash_history_slot(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        Ok(self
            .scripthash_history_filtered_slot(scripthash, &HistoryFilter::open(), slot)?
            .rows)
    }

    /// Slot-aware [`Self::scripthash_history_filtered`].
    pub fn scripthash_history_filtered_slot(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            *slot = None;
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: filter.after_txid.is_some(),
            });
        };
        self.scripthash_history_filtered_slot_in(scripthash, filter, slot, &view)
    }

    /// Slot-aware history at a caller-pinned view.
    pub fn scripthash_history_filtered_slot_in(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        self.scripthash_filtered_slot_in(
            scripthash,
            filter,
            slot,
            view,
            Self::scripthash_history_filtered_in,
            history_items_from_joined,
        )
    }

    #[doc(hidden)]
    pub fn scripthash_filtered_slot_in<T>(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
        limited: impl Fn(
            &Self,
            &[u8; 32],
            &HistoryFilter,
            &ChainView,
        ) -> Result<FilteredHistory<T>, QueryError>,
        project: impl Fn(&[ShJoinedOut], &HistoryFilter) -> FilteredHistory<T>,
    ) -> Result<FilteredHistory<T>, QueryError> {
        if self.page_without_full_slot(scripthash, filter, slot, view)? {
            return limited(self, scripthash, filter, view);
        }
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        let recs = &mut Arc::make_mut(
            slot.as_mut()
                .ok_or(StoreError::Corrupt("invariant: SH join slot missing"))?,
        )
        .joined;
        self.enrich_joined(recs, ShJoinNeed::HISTORY)?;
        Ok(project(recs, filter))
    }

    pub fn scripthash_history_summary_filtered_in(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        if self.newest_limited_page(filter) {
            return self.newest_limited_summaries(scripthash, filter, view);
        }
        if let Some(page) = self.oldest_limited_summaries(scripthash, filter, view)? {
            return Ok(page);
        }
        let joined = self.sh_join_limited(
            scripthash,
            ShJoinNeed::HISTORY,
            filter.to_height,
            view,
            Some(filter),
        )?;
        Ok(summaries_from_joined(&joined, filter))
    }

    pub fn scripthash_history_summary_filtered_slot_in(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        self.scripthash_filtered_slot_in(
            scripthash,
            filter,
            slot,
            view,
            Self::scripthash_history_summary_filtered_in,
            summaries_from_joined,
        )
    }

    /// One block's touch set, shared by every scripthash check and kept for
    /// the last [`BLOCK_TOUCH_KEEP`] blocks.
    ///
    /// Holds the script hash of every output the block creates and of every
    /// output it spends: the scripthashes whose history gains a row at this
    /// height. A check is then a set lookup, with no posting-list load per
    /// subscription. The set grows with the block, not with the output count
    /// of the txs it spends from.
    pub fn block_touch(&self, height: Height) -> Result<Arc<BlockTouch>, QueryError> {
        let Some((header_fk, rec)) = self.header_at_height(height)? else {
            return Err(StoreError::NotFound);
        };
        note_block_touch_read(self);
        let mut cache = self
            .block_touch_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((_, _, touch)) = cache
            .iter()
            .find(|(h, hash, _)| *h == height.0 && *hash == rec.hash)
        {
            return Ok(Arc::clone(touch));
        }
        // Built from the header read above, not the height again: a reorg
        // since then must not put another block's set under this hash.
        let touch = Arc::new(self.build_block_touch(header_fk)?);
        if cache.len() >= BLOCK_TOUCH_KEEP {
            cache.pop_front();
        }
        cache.push_back((height.0, rec.hash, Arc::clone(&touch)));
        Ok(touch)
    }

    fn build_block_touch(&self, header_fk: Fk) -> Result<BlockTouch, QueryError> {
        #[cfg(debug_assertions)]
        self.block_touch_builds
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let fks = self
            .header_tx_fks(header_fk, None)?
            .ok_or(StoreError::Corrupt("confirmed header missing body list"))?;
        let mut spent: std::collections::HashMap<Fk, Vec<u32>> = Default::default();
        for fk in &fks {
            for (create_fk, vout) in self.tx_prevouts_for_fk(*fk)? {
                if !create_fk.is_null() {
                    spent.entry(create_fk).or_default().push(vout);
                }
            }
        }
        let mut scripthashes = std::collections::HashSet::new();
        // Every output the block's txs create, a span per run of fks.
        let mut ids: Vec<u64> = fks.iter().filter_map(|f| f.get()).collect();
        ids.sort_unstable();
        let mut i = 0;
        while i < ids.len() {
            let mut j = i;
            while j + 1 < ids.len() && ids[j + 1] == ids[j] + 1 {
                j += 1;
            }
            self.store
                .for_each_create_script_hashes_in_fk_span(ids[i], ids[j], |_, sh| {
                    scripthashes.insert(sh);
                    Ok(())
                })?;
            i = j + 1;
        }
        // Each input: the output it spends, not that tx's other outputs.
        for (create_fk, mut vouts) in spent {
            vouts.sort_unstable();
            vouts.dedup();
            for (_, out) in self.tx_outputs_at_fk(create_fk, &vouts)? {
                scripthashes.insert(script_hash(&out.script));
            }
        }
        Ok(BlockTouch { scripthashes })
    }

    /// Confirmed balance for a scripthash.
    pub fn scripthash_balance(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<ScriptHashBalance, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(ScriptHashBalance::default());
        };
        self.scripthash_balance_in(scripthash, &view)
    }

    /// Confirmed balance as of `view`.
    pub fn scripthash_balance_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<ScriptHashBalance, QueryError> {
        let joined = self.sh_join(scripthash, ShJoinNeed::BALANCE, None, view)?;
        self.balance_from_joined(&joined)
    }

    /// Slot-aware [`Self::scripthash_balance`].
    pub fn scripthash_balance_slot(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<ScriptHashBalance, QueryError> {
        self.ensure_sh_join_slot(scripthash, slot)?;
        self.scripthash_balance_from_slot(slot)
    }

    /// Slot-aware [`Self::scripthash_balance`] at a caller-pinned view.
    pub fn scripthash_balance_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<ScriptHashBalance, QueryError> {
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        self.scripthash_balance_from_slot(slot)
    }

    #[doc(hidden)]
    pub fn scripthash_balance_from_slot(
        &self,
        slot: &Option<Arc<ShJoinSlot>>,
    ) -> Result<ScriptHashBalance, QueryError> {
        let Some(recs) = slot.as_ref() else {
            return Ok(ScriptHashBalance::default());
        };
        self.balance_from_joined(&recs.joined)
    }

    #[doc(hidden)]
    pub fn fill_create_txids(
        &self,
        recs: &mut [ShJoinedOut],
        unspent_only: bool,
    ) -> Result<(), QueryError> {
        let mut fks = Vec::new();
        let mut seen = HashSet::new();
        for rec in recs.iter() {
            if unspent_only && rec.spent {
                continue;
            }
            if rec.out.txid != [0u8; 32] {
                continue;
            }
            if seen.insert(rec.out.create_tx_fk) {
                fks.push(rec.out.create_tx_fk);
            }
        }
        if fks.is_empty() {
            return Ok(());
        }
        let txids = self.store.txids_get_many(&fks)?;
        if txids.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH unspent identity batch length",
            ));
        }
        let mut by_fk = HashMap::new();
        for (fk, txid) in fks.iter().zip(txids) {
            let Some(txid) = txid else {
                return Err(StoreError::Corrupt(
                    "invariant: SH create missing txid.body",
                ));
            };
            by_fk.insert(*fk, txid);
        }
        for rec in recs.iter_mut() {
            if unspent_only && rec.spent {
                continue;
            }
            if rec.out.txid != [0u8; 32] {
                continue;
            }
            let Some(txid) = by_fk.get(&rec.out.create_tx_fk).copied() else {
                return Err(StoreError::Corrupt("invariant: SH create identity miss"));
            };
            rec.out.txid = txid;
        }
        Ok(())
    }

    /// Confirmed UTXOs for a scripthash.
    pub fn scripthash_listunspent(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(Vec::new());
        };
        self.scripthash_listunspent_in(scripthash, &view)
    }

    /// Confirmed UTXOs as of `view`.
    pub fn scripthash_listunspent_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        let mut joined = self.sh_join(scripthash, ShJoinNeed::LISTUNSPENT, None, view)?;
        self.fill_create_txids(&mut joined, true)?;
        self.listunspent_from_joined(&joined)
    }

    /// Slot-aware [`Self::scripthash_listunspent`].
    pub fn scripthash_listunspent_slot(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        self.ensure_sh_join_slot(scripthash, slot)?;
        self.scripthash_listunspent_from_slot(slot)
    }

    /// Slot-aware [`Self::scripthash_listunspent`] at a caller-pinned view.
    pub fn scripthash_listunspent_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        self.scripthash_listunspent_from_slot(slot)
    }

    /// [`Self::scripthash_listunspent_slot_in`] holding at most `ceiling`
    /// rows ([`Self::listunspent_from_joined_within`]).
    pub fn scripthash_listunspent_slot_in_within(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
        ceiling: usize,
    ) -> Result<Result<Vec<ScriptHashUtxo>, usize>, QueryError> {
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        let Some(slot_arc) = slot.as_mut() else {
            return Ok(Ok(Vec::new()));
        };
        self.fill_create_txids(&mut Arc::make_mut(slot_arc).joined, true)?;
        self.listunspent_from_joined_within(&slot_arc.joined, ceiling)
    }

    #[doc(hidden)]
    pub fn scripthash_listunspent_from_slot(
        &self,
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        let Some(slot_arc) = slot.as_mut() else {
            return Ok(Vec::new());
        };
        self.fill_create_txids(&mut Arc::make_mut(slot_arc).joined, true)?;
        self.listunspent_from_joined(&slot_arc.joined)
    }

    /// A `/utxo` list of `n` outputs that `--utxos-limit` refuses: more
    /// than the limit, for a script above `--max-sh-creates`, so answered
    /// from the spend index. Blockstream electrs refuses with
    /// `TooManyUtxos` both on the confirmed list and after the mempool is
    /// laid over it (`src/new_index/schema.rs` `ChainQuery::utxo`,
    /// `src/new_index/query.rs` `Query::utxo`).
    pub fn sh_utxos_limit(&self, scripthash: &[u8; 32], n: usize) -> Result<(), QueryError> {
        let limit = self.utxos_limit();
        if n <= limit as usize {
            return Ok(());
        }
        if !self.sh_creates_over_cap(self.scripthash_create_count(scripthash)?) {
            return Ok(());
        }
        Err(StoreError::TooManyUtxos { utxos: n, limit })
    }

    /// [`Self::sh_utxos_limit`] before the list is read, from the kept
    /// totals ([`Self::sh_totals_stats`], which queues the seed of a script
    /// without them): a script
    /// above `--max-sh-creates` whose confirmed unspent outputs at `view`,
    /// funded less spent, are more than the limit. electrs refuses on the
    /// confirmed set before it lays the mempool over it
    /// (`src/new_index/schema.rs` `utxo_delta`), so no overlay changes this
    /// answer, and it comes before the read budget of a list that would
    /// never be served. Without kept totals, or while they are seeded, the
    /// list decides.
    pub fn sh_utxos_limit_from_totals(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<(), QueryError> {
        let limit = self.utxos_limit();
        if !self.sh_creates_over_cap(self.scripthash_create_count(scripthash)?) {
            return Ok(());
        }
        let stats = match self.sh_totals_stats(scripthash, view) {
            Ok(Some(stats)) => stats,
            Ok(None) | Err(StoreError::ShTotalsSeeding) => return Ok(()),
            Err(e) => return Err(e),
        };
        let n = stats.funded_txo_count.saturating_sub(stats.spent_txo_count) as usize;
        if n > limit as usize {
            return Err(StoreError::TooManyUtxos { utxos: n, limit });
        }
        Ok(())
    }

    /// Durable SH create count plus pending write-behind for this key; 0
    /// for a script electrs does not index ([`electrs_skips_script`]).
    pub fn scripthash_create_count(&self, scripthash: &[u8; 32]) -> Result<u32, QueryError> {
        let (count, any) = self.read_stable_sh_publish(|query| {
            let durable = query.sh_create_count(scripthash)?;
            let pending = query.pending_sh_create_fks(scripthash);
            let any = match pending.first() {
                Some(&fk) => Some(fk),
                None if durable > 0 => query.sh_last_create_fk(scripthash)?,
                None => None,
            };
            Ok((durable.saturating_add(pending.len() as u32), any))
        })?;
        if let Some(fk) = any {
            if self.sh_script_skipped(scripthash, fk)? {
                return Ok(0);
            }
        }
        Ok(count)
    }

    /// Whether `scripthash` is a script electrs does not index
    /// ([`electrs_skips_script`]), for the background seeds: the kept
    /// unspent sets and row checkpoints ([`crate::sh_unspent`]), the kept
    /// totals and their shared pass ([`crate::sh_totals`]). No route
    /// reads anything kept for such a script, as its create count is 0, so
    /// the seeds leave it out before they read its lists. Read from one
    /// create (a pending one, or the newest durable one) the first time
    /// and remembered in [`Query::sh_seed_skipped`]; `false` without a
    /// create.
    pub(crate) fn sh_seed_skips(&self, scripthash: &[u8; 32]) -> Result<bool, QueryError> {
        if let Some(&skips) = self.sh_seed_skipped_lock().get(scripthash) {
            return Ok(skips);
        }
        let any = self.read_stable_sh_publish(|query| {
            match query.pending_sh_create_fks(scripthash).first() {
                Some(&fk) => Ok(Some(fk)),
                None => query.sh_last_create_fk(scripthash),
            }
        })?;
        let Some(fk) = any else {
            return Ok(false);
        };
        let skips = self.sh_script_skipped(scripthash, fk)?;
        self.sh_seed_skipped_lock().insert(*scripthash, skips);
        Ok(skips)
    }

    /// A background seed found `scripthash` to be a script electrs does not
    /// index ([`Self::sh_seed_skips`]). No read.
    pub(crate) fn sh_seed_skip_known(&self, scripthash: &[u8; 32]) -> bool {
        self.sh_seed_skipped_lock().get(scripthash) == Some(&true)
    }

    fn sh_seed_skipped_lock(&self) -> std::sync::MutexGuard<'_, HashMap<[u8; 32], bool>> {
        self.sh_seed_skipped
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Confirmed chain_stats for Esplora address/scripthash routes.
    ///
    /// The kept totals when `--sh-totals` holds them for this script
    /// (`sh_totals_stats`, which refuses while they are seeded), else one
    /// expand+spend join (same walk as history / balance / listunspent).
    pub fn scripthash_chain_stats(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<ScriptHashChainStats, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(ScriptHashChainStats::default());
        };
        self.scripthash_chain_stats_in(scripthash, &view)
    }

    /// Confirmed chain_stats as of `view`.
    pub fn scripthash_chain_stats_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<ScriptHashChainStats, QueryError> {
        if let Some(stats) = self.sh_totals_stats(scripthash, view)? {
            return Ok(stats);
        }
        let joined = self.sh_join(scripthash, ShJoinNeed::CHAIN_STATS, None, view)?;
        self.chain_stats_from_joined(&joined)
    }

    /// Slot-aware [`Self::scripthash_chain_stats`].
    pub fn scripthash_chain_stats_slot(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<ScriptHashChainStats, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            *slot = None;
            return Ok(ScriptHashChainStats::default());
        };
        self.scripthash_chain_stats_slot_in(scripthash, slot, &view)
    }

    /// Slot-aware [`Self::scripthash_chain_stats`] at a caller-pinned view.
    /// Kept totals answer without filling the slot.
    pub fn scripthash_chain_stats_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<ScriptHashChainStats, QueryError> {
        if let Some(stats) = self.sh_totals_stats(scripthash, view)? {
            return Ok(stats);
        }
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        let Some(recs) = slot.as_ref() else {
            return Ok(ScriptHashChainStats::default());
        };
        self.chain_stats_from_joined(&recs.joined)
    }
}

/// The confirmed history of one script as of a pinned view, handed out in
/// `get_history` order (height, then txid bytes) one create wave at a time,
/// so a caller can write rows while later waves are still unread.
///
/// The first step reads the script's creates and sorts them by height
/// (a height and a key per create, kept for the whole walk). Each step then
/// joins one wave and hands out every row below the next unread create: a
/// spend is never below the create it spends. Only spends above that
/// frontier wait in `held`; the full join is never in RAM. No
/// `--max-sh-creates`: the one caller is the Esplora unix socket. Each step
/// holds the `--heavy-sh-creates` turn as an unpaged join would, and only
/// while it reads. Each step rechecks the view, so a reorg below the pin
/// fails the walk rather than ending it short.
#[doc(hidden)]
pub struct ShHistoryWalk {
    scripthash: [u8; 32],
    view: ChainView,
    wave: usize,
    creates: Option<Vec<(u32, Fk)>>,
    next: usize,
    held: BTreeMap<(u32, [u8; 32]), Fk>,
    done: bool,
}

impl ShHistoryWalk {
    /// A walk over `wave` creates per step. Reads nothing yet.
    pub fn new(scripthash: &[u8; 32], view: &ChainView, wave: usize) -> Self {
        Self {
            scripthash: *scripthash,
            view: *view,
            wave: wave.max(1),
            creates: None,
            next: 0,
            held: BTreeMap::new(),
            done: false,
        }
    }

    /// The next rows in order (possibly none yet), or `None` once every row
    /// was handed out.
    pub fn next_rows(
        &mut self,
        q: &Query,
    ) -> Result<Option<Vec<ScriptHashHistoryItem>>, QueryError> {
        if self.done {
            return Ok(None);
        }
        let admit = q.heavy_turn(q.scripthash_create_count(&self.scripthash)?)?;
        #[cfg(debug_assertions)]
        let _probe = q.sh_join_probe.enter(admit.heavy);
        #[cfg(not(debug_assertions))]
        let _admit = admit;
        let creates = match self.creates.take() {
            Some(creates) => creates,
            None => Self::creates_by_height(q, &self.scripthash, &self.view)?,
        };
        let end = self.next.saturating_add(self.wave).min(creates.len());
        let fks: Vec<Fk> = creates[self.next..end].iter().map(|(_, fk)| *fk).collect();
        self.next = end;
        let frontier = creates.get(end).map(|(h, _)| *h);
        self.creates = Some(creates);
        // One step's `wave` creates (`SH_JOIN_WAVE`) decode in output-bounded
        // waves: a wave holds at most the wave budget of decoded outputs,
        // except a create with more outputs than the budget, which the walk
        // does not refuse and decodes alone.
        let created =
            q.expand_create_fks_waved_uncounted(&self.scripthash, &fks, ShJoinNeed::HISTORY)?;
        for rec in q.join_spends_wave(&created, ShJoinNeed::HISTORY, &self.view)? {
            self.held
                .insert((rec.out.create_height, rec.out.txid), rec.out.create_tx_fk);
            for sp in rec.spenders {
                self.held.insert((sp.height, sp.txid), sp.fk);
            }
        }
        if !self.view.still_live(q)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        let rows = match frontier {
            Some(frontier) => {
                let later = self.held.split_off(&(frontier, [0u8; 32]));
                std::mem::replace(&mut self.held, later)
            }
            None => {
                self.done = true;
                std::mem::take(&mut self.held)
            }
        };
        Ok(Some(
            rows.into_iter()
                .map(|((height, txid), tx_fk)| ScriptHashHistoryItem {
                    height: i64::from(height),
                    txid,
                    tx_fk,
                    fee: None,
                })
                .collect(),
        ))
    }

    fn creates_by_height(
        q: &Query,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<(u32, Fk)>, QueryError> {
        let fks = q.strong_sh_creates(scripthash, view)?;
        let heights = q.store.tx_height_get_batch(&fks)?;
        if heights.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create height batch length",
            ));
        }
        let mut creates: Vec<(u32, Fk)> = heights
            .into_iter()
            .map(|h| h.unwrap_or(0))
            .zip(fks)
            .collect();
        creates.sort_unstable_by_key(|(h, fk)| (*h, fk.0));
        Ok(creates)
    }
}

/// An admitted unpaged join or heavy read. A heavy one holds the node's
/// single heavy turn until this drops, unless its [`heavy_turn_job`] already
/// holds it.
pub struct JoinAdmit {
    pub heavy: bool,
    _turn: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// Unpaged scripthash joins running now and their peak, light and heavy
/// apart. Off until [`ShJoinProbe::arm`]. Armed, a join waits inside (up to
/// [`SH_JOIN_PROBE_WAIT`]) for a second join of its kind, so two joins that
/// are allowed to overlap do.
#[cfg(debug_assertions)]
#[derive(Default)]
pub struct ShJoinProbe {
    armed: std::sync::atomic::AtomicBool,
    running: [AtomicU32; 2],
    peak: [AtomicU32; 2],
    entered: [AtomicU32; 2],
}

#[cfg(debug_assertions)]
pub const SH_JOIN_PROBE_WAIT: std::time::Duration = std::time::Duration::from_millis(300);

#[cfg(debug_assertions)]
pub struct ShJoinProbeGuard<'a> {
    probe: &'a ShJoinProbe,
    kind: usize,
}

#[cfg(debug_assertions)]
impl ShJoinProbe {
    pub fn arm(&self) {
        for k in 0..2 {
            self.peak[k].store(0, AtomicOrdering::SeqCst);
            self.entered[k].store(0, AtomicOrdering::SeqCst);
        }
        self.armed.store(true, AtomicOrdering::SeqCst);
    }

    /// Stop waiting for a second join of the same kind. A test that arms the
    /// probe and then keeps reading would otherwise pay [`SH_JOIN_PROBE_WAIT`]
    /// on every later lone join.
    pub fn disarm(&self) {
        self.armed.store(false, AtomicOrdering::SeqCst);
    }

    /// `(light, heavy)` joins started since [`Self::arm`].
    pub fn entered(&self) -> (u32, u32) {
        (
            self.entered[0].load(AtomicOrdering::SeqCst),
            self.entered[1].load(AtomicOrdering::SeqCst),
        )
    }

    /// `(light, heavy)` peak overlap since [`Self::arm`].
    pub fn peaks(&self) -> (u32, u32) {
        (
            self.peak[0].load(AtomicOrdering::SeqCst),
            self.peak[1].load(AtomicOrdering::SeqCst),
        )
    }

    pub fn enter(&self, heavy: bool) -> Option<ShJoinProbeGuard<'_>> {
        if !self.armed.load(AtomicOrdering::SeqCst) {
            return None;
        }
        let kind = usize::from(heavy);
        self.entered[kind].fetch_add(1, AtomicOrdering::SeqCst);
        let now = self.running[kind].fetch_add(1, AtomicOrdering::SeqCst) + 1;
        self.peak[kind].fetch_max(now, AtomicOrdering::SeqCst);
        let until = std::time::Instant::now() + SH_JOIN_PROBE_WAIT;
        while self.peak[kind].load(AtomicOrdering::SeqCst) < 2 && std::time::Instant::now() < until
        {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        Some(ShJoinProbeGuard { probe: self, kind })
    }
}

#[cfg(debug_assertions)]
impl Drop for ShJoinProbeGuard<'_> {
    fn drop(&mut self) {
        self.probe.running[self.kind].fetch_sub(1, AtomicOrdering::SeqCst);
    }
}
