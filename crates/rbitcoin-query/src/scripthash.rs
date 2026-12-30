//! Electrum scripthash history / balance / UTXO.
//!
//! Index rows are create_tx_fk only ([`ScriptHashRecord`]). Expand to
//! [`ScriptHashOutpoint`] by loading Class A outputs and matching SHA256(spk).
//! Spentness/heights from spends + Class C.

use super::*;
use rbitcoin_store::{output_flags, script_hash, spent_abs, IdxBodyMode, SpendSlotRun};
use std::sync::Arc;

pub(crate) fn history_script_pays_script(script: &[u8]) -> bool {
    !electrs_skips_script(script) && !rbitcoin_consensus::policy::is_unspendable(script)
}

fn history_script_pays(scripthash: &[u8; 32], script: &[u8]) -> bool {
    script_hash(script) == *scripthash && history_script_pays_script(script)
}

fn sats_i64(value: u64) -> Result<i64, QueryError> {
    i64::try_from(value).map_err(|_| StoreError::Corrupt("output value too large"))
}

fn balance_from_totals(stats: &ScriptHashChainStats) -> ScriptHashBalance {
    ScriptHashBalance {
        confirmed: stats.funded_txo_sum.saturating_sub(stats.spent_txo_sum),
        unconfirmed: 0,
    }
}

fn chain_stats_from_header(
    stats: &rbitcoin_store::scripthash_pages::ShHistoryStats,
) -> ScriptHashChainStats {
    ScriptHashChainStats {
        tx_count: stats.tx_count,
        funded_txo_count: stats.funded_txo_count,
        funded_txo_sum: stats.funded_txo_sum,
        spent_txo_count: stats.spent_txo_count,
        spent_txo_sum: stats.spent_txo_sum,
    }
}

/// Fks of one history page, already in [`HistoryFilter`] order.
struct HistoryFkPage {
    fks: Vec<Fk>,
    cursor_missing: bool,
}

/// Borrowed extent a limited-page seek walks. One value keeps the helpers
/// under the argument cap.
struct SeekWalk<'a> {
    scripthash: &'a [u8; 32],
    span: &'a rbitcoin_store::scripthash::ShExtentSpan,
    view: &'a ChainView,
    cache: &'a mut [Option<Vec<Fk>>],
}

/// The place in `rows` chain-ordered rows of the `limit` rows after the first
/// `offset` in `order`. Empty past the end.
fn offset_window(
    rows: usize,
    order: HistoryOrder,
    offset: usize,
    limit: usize,
) -> std::ops::Range<usize> {
    match order {
        HistoryOrder::HeightAsc => {
            let start = offset.min(rows);
            start..start.saturating_add(limit).min(rows)
        }
        HistoryOrder::NewestFirst => {
            let end = rows.saturating_sub(offset);
            end.saturating_sub(limit)..end
        }
    }
}

/// A limited page with no height window and no cursor reads only its edge.
fn history_filter_is_edge(filter: &HistoryFilter) -> bool {
    filter.limit.is_some()
        && filter.from_height == 0
        && filter.to_height.is_none()
        && filter.after_txid.is_none()
}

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
    rbitcoin_store::sh_script_skipped(script)
}

thread_local! {
    static MAX_SH_CREATES_LIFTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The [`heavy_turn_job`] on this thread holds the heavy turn.
    static HEAVY_TURN_GRANTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A heavy join in the [`heavy_turn_job`] on this thread found the turn
    /// taken and refused.
    static HEAVY_TURN_REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The last scripthash this thread classified, and whether electrs skips
    /// it. The hash fixes the script, so the answer never goes stale: a
    /// request that counts creates and then lists them reads one create.
    static LAST_SCRIPT_KIND: std::cell::Cell<Option<([u8; 32], bool)>> =
        const { std::cell::Cell::new(None) };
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

/// Outputs a read capped at `cap` (`--max-sh-creates`) may hold: those
/// paying the script in an unpaged answer ([`StoreError::ShOutputsCap`]),
/// those beyond the first of each transaction on a page, and all outputs of
/// one transaction paying the script ([`StoreError::ShTxOutputsCap`]).
///
/// The cap counts creates, the transactions paying the script, and a read is
/// admitted on that count. A transaction can pay the script more than once
/// and can carry more outputs than the cap, so a bound equal to the cap would
/// refuse scripts the cap admits. `cap` 0 has no bound.
pub fn sh_outputs_bound(cap: u32) -> u64 {
    if cap == 0 {
        return u64::MAX;
    }
    u64::from(cap) * 30 / 13
}

/// [`StoreError::ShTxOutputsCap`] for a transaction of `n_out` outputs
/// above [`sh_outputs_bound`] of `cap`. Checked from its `create.loc` row before its
/// body is decoded: a create's whole output body decodes at once, so a
/// transaction past the cap would hold that many decoded outputs however
/// few of them pay the script.
fn refuse_tx_outputs_past(n_out: u64, cap: u32) -> Result<(), QueryError> {
    if n_out > sh_outputs_bound(cap) {
        return Err(StoreError::ShTxOutputsCap {
            outputs: u32::try_from(n_out).unwrap_or(u32::MAX),
            cap,
        });
    }
    Ok(())
}

/// [`StoreError::ShOutputsCap`] once `extra`, the outputs paying the script
/// beyond the first of each transaction, passes [`sh_outputs_bound`] of `cap`. Every
/// row of a newest page pays the script or spends from it at least once,
/// so the extra outputs, not the rows, are what such a page can hold
/// without bound.
fn refuse_extra_outputs_past(extra: u64, cap: u32) -> Result<(), QueryError> {
    if extra > sh_outputs_bound(cap) {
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

/// Class A expand / spend-join wave. Bounds decoded `txout` pages in RAM.
#[doc(hidden)]
pub const SH_JOIN_WAVE: usize = 4096;
/// Decoded outputs one unpaged expand wave holds at most, counting every
/// output of each create (`create.loc` `n_out`), so a wave's decode is
/// bounded by outputs and not only by creates. A create with more outputs
/// than this is a wave of its own.
#[doc(hidden)]
pub const SH_JOIN_WAVE_OUTPUTS: u64 = 16_384;

/// Output-accounting mode for one [`ShWaveScan`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WaveBudget {
    /// Refuse past [`sh_outputs_bound`] outputs paying the script (and single-tx
    /// `n_out`), and escalate to the heavy turn once accumulated decoded `n_out`
    /// passes `--heavy-sh-creates`.
    Counted,
    /// A page that decodes no more creates than its rows need: refuse
    /// single-tx `n_out` and extra outputs paying the script beyond the
    /// first of each tx past [`sh_outputs_bound`], and escalate to the heavy
    /// turn once accumulated decoded `n_out` passes `--heavy-sh-creates`.
    ShortPage,
    /// Esplora history walk: decode in output-bounded waves with no output
    /// cap refusal; escalates to the heavy turn on create count up front or
    /// accumulated decoded `n_out` before advancing each step.
    UncappedHeavy,
}

/// Scoped wave-scan owner holding the create admit (and any mid-scan heavy
/// turn escalation) for the lifetime of the read.
#[doc(hidden)]
pub struct ShWaveScan<'q> {
    q: &'q Query,
    scripthash: [u8; 32],
    view: &'q ChainView,
    budget: WaveBudget,
    heavy_held: bool,
    decoded_outputs: u64,
    outputs: u64,
    extra: u64,
    _admit: Option<JoinAdmit>,
}

impl<'q> ShWaveScan<'q> {
    /// Admit a counted read up front under `--max-sh-creates` and
    /// `--heavy-sh-creates`.
    pub fn admit(
        q: &'q Query,
        scripthash: &[u8; 32],
        view: &'q ChainView,
    ) -> Result<Self, QueryError> {
        let admit = q.unpaged_join_admit(scripthash)?;
        let heavy_held = admit.heavy;
        Ok(Self {
            q,
            scripthash: *scripthash,
            view,
            budget: WaveBudget::Counted,
            heavy_held,
            decoded_outputs: 0,
            outputs: 0,
            extra: 0,
            _admit: Some(admit),
        })
    }

    /// Esplora unix-socket history walk: heavy turn admitted up front with
    /// no output-cap refusal.
    fn uncapped_heavy(
        q: &'q Query,
        scripthash: &[u8; 32],
        view: &'q ChainView,
    ) -> Result<Self, QueryError> {
        let admit = q.heavy_turn(q.scripthash_create_count(scripthash)?)?;
        let heavy_held = admit.heavy;
        Ok(Self {
            q,
            scripthash: *scripthash,
            view,
            budget: WaveBudget::UncappedHeavy,
            heavy_held,
            decoded_outputs: 0,
            outputs: 0,
            extra: 0,
            _admit: Some(admit),
        })
    }

    /// Admit only when `over` holds (from the pre-read create count);
    /// otherwise run with [`WaveBudget::ShortPage`] until [`Self::recheck_over`].
    fn admit_if_over(
        q: &'q Query,
        scripthash: &[u8; 32],
        view: &'q ChainView,
        creates: u32,
        over: bool,
    ) -> Result<Self, QueryError> {
        let (budget, heavy_held, _admit) = if over {
            let admit = q.creates_admit(creates)?;
            (WaveBudget::Counted, admit.heavy, Some(admit))
        } else {
            (WaveBudget::ShortPage, false, None)
        };
        Ok(Self {
            q,
            scripthash: *scripthash,
            view,
            budget,
            heavy_held,
            decoded_outputs: 0,
            outputs: 0,
            extra: 0,
            _admit,
        })
    }

    /// Re-check after loading the posting list: a publish between the count
    /// and the list can grow it past the page limit.
    fn recheck_over(
        &mut self,
        len: usize,
        over: impl FnOnce(usize) -> bool,
    ) -> Result<(), QueryError> {
        if self._admit.is_none() && over(len) {
            let n = u32::try_from(len).unwrap_or(u32::MAX);
            let admit = self.q.creates_admit(n)?;
            self.heavy_held = admit.heavy;
            self._admit = Some(admit);
            self.budget = WaveBudget::Counted;
        }
        Ok(())
    }

    pub fn heavy_held(&self) -> bool {
        self.heavy_held
    }

    pub fn has_admit(&self) -> bool {
        self._admit.is_some()
    }

    fn escalate_heavy(&mut self) -> Result<(), QueryError> {
        if !self.heavy_held {
            let turn = self.q.take_heavy_turn()?;
            self._admit = Some(turn);
            self.heavy_held = true;
        }
        Ok(())
    }

    /// Take the heavy turn BEFORE decoding `wave_n_out` when crossing
    /// `--heavy-sh-creates` is guaranteed not to be refused by `--max-sh-creates`.
    /// When a wave could exceed the output cap, defer escalation until
    /// [`Self::account_wave`] checks the cap first so doomed reads do not queue
    /// behind legitimate heavy reads.
    fn escalate_before_decode(
        &mut self,
        chunk_len: usize,
        wave_n_out: u64,
    ) -> Result<(), QueryError> {
        let heavy = self.q.heavy_sh_creates();
        if self.heavy_held
            || heavy == 0
            || self.decoded_outputs.saturating_add(wave_n_out) <= u64::from(heavy)
        {
            return Ok(());
        }
        let bound = sh_outputs_bound(self.q.sh_decode_cap());
        let may_refuse_cap = match self.budget {
            WaveBudget::Counted => self.outputs.saturating_add(wave_n_out) > bound,
            WaveBudget::ShortPage => {
                self.extra
                    .saturating_add(wave_n_out.saturating_sub(chunk_len as u64))
                    > bound
            }
            WaveBudget::UncappedHeavy => false,
        };
        if !may_refuse_cap {
            self.escalate_heavy()?;
        }
        Ok(())
    }

    /// Account one expanded wave BEFORE appending it to the caller's output
    /// buffer, keeping peak RAM bounded by one wave past the cap.
    /// `--max-sh-creates` continues counting outputs *paying the script*;
    /// accumulated decoded `n_out` escalates to the heavy turn only after the
    /// cap check passes so doomed requests do not queue behind heavy reads.
    fn account_wave(
        &mut self,
        wave: &[ScriptHashOutpoint],
        wave_n_out: u64,
    ) -> Result<(), QueryError> {
        match self.budget {
            WaveBudget::Counted => {
                self.outputs = self
                    .outputs
                    .saturating_add(u64::try_from(wave.len()).unwrap_or(u64::MAX));
                let cap = self.q.sh_decode_cap();
                if self.outputs > sh_outputs_bound(cap) {
                    return Err(StoreError::ShOutputsCap {
                        outputs: u32::try_from(self.outputs).unwrap_or(u32::MAX),
                        cap,
                    });
                }
            }
            WaveBudget::ShortPage => {
                let cap = self.q.sh_decode_cap();
                self.extra = self.extra.saturating_add(extra_outputs_of(wave));
                refuse_extra_outputs_past(self.extra, cap)?;
            }
            WaveBudget::UncappedHeavy => return Ok(()),
        }
        self.decoded_outputs = self.decoded_outputs.saturating_add(wave_n_out);
        let heavy = self.q.heavy_sh_creates();
        if heavy > 0 && self.decoded_outputs > u64::from(heavy) && !self.heavy_held {
            self.escalate_heavy()?;
        }
        Ok(())
    }

    /// Decode `fks` in output-bounded waves under this scan's budget.
    pub fn decode_outputs(
        &mut self,
        fks: &[Fk],
        need: ShJoinNeed,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        let decode_cap = match self.budget {
            WaveBudget::Counted | WaveBudget::ShortPage => self.q.sh_decode_cap(),
            WaveBudget::UncappedHeavy => 0,
        };
        let mut creates = Vec::new();
        let scripthash = self.scripthash;
        let q = self.q;
        q.for_each_create_wave(
            fks,
            |n_out| refuse_tx_outputs_past(n_out, decode_cap),
            |chunk, wave_n_out| {
                self.escalate_before_decode(chunk.len(), wave_n_out)?;
                let wave = q.expand_create_fks_wave(&scripthash, chunk, need)?;
                self.account_wave(&wave, wave_n_out)?;
                creates.extend(wave);
                Ok(())
            },
        )?;
        Ok(creates)
    }

    /// Decode `fks` and join their spend slots in one wave batch.
    pub fn join_creates(
        &mut self,
        fks: &[Fk],
        need: ShJoinNeed,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        let creates = self.decode_outputs(fks, need)?;
        self.q.join_spends_wave(&creates, need, self.view)
    }

    /// Spend hits of `creates` at or below `high`.
    fn spends_of(&mut self, creates: &[(u32, Fk)], high: u32) -> Result<Vec<SpendHit>, QueryError> {
        if creates.is_empty() || !self.q.spend_index_enabled() {
            return Ok(Vec::new());
        }
        let fks: Vec<Fk> = creates.iter().map(|(_, fk)| *fk).collect();
        let need = ShJoinNeed {
            create_identity: false,
            spender_identity: true,
        };
        let mut hits = Vec::new();
        for row in self.join_creates(&fks, need)? {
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
    /// The cursor's transaction, confirmed at `high`.
    pub after: Option<Fk>,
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

impl ScriptHashHistoryItem {
    /// Height, then position in the block: a block's rows are stored in
    /// block order.
    #[must_use]
    pub fn chain_key(&self) -> (i64, u64) {
        (self.height, self.tx_fk.0)
    }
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

impl ScriptHashTxSummary {
    /// See [`ScriptHashHistoryItem::chain_key`].
    #[must_use]
    pub fn chain_key(&self) -> (i64, u64) {
        (self.height, self.tx_fk.0)
    }
}

/// Sort order for [`apply_history_filter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum HistoryOrder {
    /// Electrum: ascending height, then position in the block.
    #[default]
    HeightAsc,
    /// Esplora chain pages: newest first, the exact reverse of `HeightAsc`.
    NewestFirst,
}

/// Rows of an Esplora history page without a `limit`.
pub const ESPLORA_PAGE_ROWS: usize = 25;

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
    pub after_at: Option<(i64, Fk)>,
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
            after_at: None,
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
            after_at: None,
        }
    }

    /// Esplora confirmed chain page (newest first, 25, optional cursor).
    pub fn esplora_chain_page(after_txid: Option<[u8; 32]>) -> Self {
        Self {
            from_height: 0,
            to_height: None,
            limit: Some(ESPLORA_PAGE_ROWS),
            after_txid,
            order: HistoryOrder::NewestFirst,
            after_absent_keeps_older: false,
            after_at: None,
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
/// first, then order, then `after_txid`, then `limit`.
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
            out.sort_by_key(ScriptHashHistoryItem::chain_key);
        }
        HistoryOrder::NewestFirst => {
            out.sort_by_key(|i| std::cmp::Reverse(i.chain_key()));
        }
    }

    let mut cursor_missing = false;
    if let Some(after) = filter.after_txid {
        // Oldest first, the last row of the cursor's txid: a page after the
        // first of two instances (BIP30) would return the second again.
        let pos = match filter.order {
            HistoryOrder::HeightAsc => out.iter().rposition(|i| i.txid == after),
            HistoryOrder::NewestFirst => out.iter().position(|i| i.txid == after),
        };
        if let Some(pos) = pos {
            out = out.split_off(pos.saturating_add(1));
        } else if filter.after_absent_keeps_older {
            // Not this scripthash. Keep rows strictly older than the cursor
            // so a merged page can still use them. `cursor_missing` tells
            // the caller the cursor itself was absent.
            cursor_missing = true;
            if let Some((height, fk)) = filter.after_at {
                out.retain(|i| i.chain_key() < (height, fk.0));
            }
        } else {
            // Not this history. Empty, not the first page: a wallet that
            // retries the same cursor must not loop.
            cursor_missing = true;
            out.clear();
        }
    }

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

/// The history rows of a join under `filter`. An oldest-first page has a row
/// per confirmed instance of a txid (BIP30); any other history keeps the
/// first.
#[doc(hidden)]
pub fn history_items_from_joined(
    joined: &[ShJoinedOut],
    filter: &HistoryFilter,
) -> FilteredHistory<ScriptHashHistoryItem> {
    let per_instance = filter.limit.is_some() && filter.order == HistoryOrder::HeightAsc;
    let key = |txid: [u8; 32], fk: Fk| (txid, per_instance.then_some(fk.0));
    let mut by_txid: BTreeMap<([u8; 32], Option<u64>), (i64, Fk)> = BTreeMap::new();
    let to_excl = filter.to_height;
    for rec in joined {
        if let Some(to) = to_excl {
            if i64::from(rec.out.create_height) >= to {
                continue;
            }
        }
        let ch = i64::from(rec.out.create_height);
        by_txid
            .entry(key(rec.out.txid, rec.out.create_tx_fk))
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
                .entry(key(sp.txid, sp.fk))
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
        .map(|((txid, _), (height, tx_fk))| ScriptHashHistoryItem {
            height,
            txid,
            tx_fk,
            fee: None,
        })
        .collect();
    apply_history_filter(&items, filter)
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
    /// through here, so the debug meter `sh_decode_wave_peak` sees
    /// the most outputs any one decode held.
    fn load_sh_create_wave(&self, fks: &[Fk]) -> Result<Vec<super::CombinedCreate>, QueryError> {
        let loaded = super::load_creates_once(&self.store, fks, IdxBodyMode::Outs)?;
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
        Ok(loaded)
    }

    /// Expand confirmed-strong create fks in one idx→body wave (`load_creates_once`).
    #[doc(hidden)]
    pub fn expand_create_fks_wave(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
    ) -> Result<Vec<ScriptHashOutpoint>, QueryError> {
        if fks.is_empty() {
            return Ok(Vec::new());
        }
        let loaded = self.load_sh_create_wave(fks)?;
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
                if script_hash(&o.script) != *scripthash || electrs_skips_script(&o.script) {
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
            // By fk: a balance or stats join leaves the txid unread.
            let tip = self.tip_height().map(|h| h.0);
            self.is_outpoint_spent_at_fk(rec.out.create_tx_fk, rec.out.vout, tip)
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
            HistoryOrder::HeightAsc => keyed.sort_by_key(|(h, fk)| (*h, fk.0)),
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
        if filter.order != HistoryOrder::HeightAsc {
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

    fn tx_heights_checked(&self, fks: &[Fk]) -> Result<Vec<Option<u32>>, QueryError> {
        let heights = self.store.tx_height_get_batch(fks)?;
        if heights.len() != fks.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH create height batch length",
            ));
        }
        Ok(heights)
    }

    fn txids_checked(&self, fks: &[Fk]) -> Result<Vec<[u8; 32]>, QueryError> {
        let txids = self.store.txids_get_many(fks)?;
        if txids.len() != fks.len() {
            return Err(StoreError::Corrupt("invariant: SH page txid batch length"));
        }
        let mut out = Vec::with_capacity(fks.len());
        for txid in txids {
            let Some(txid) = txid else {
                return Err(StoreError::Corrupt("invariant: SH page missing txid"));
            };
            out.push(txid);
        }
        Ok(out)
    }

    fn resolve_history_rows(
        &self,
        height_of: &HashMap<Fk, u32>,
        row_fks: &[Fk],
    ) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        let txids = self.txids_checked(row_fks)?;
        let mut items = Vec::with_capacity(row_fks.len());
        for (fk, txid) in row_fks.iter().zip(txids) {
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

    pub fn sh_join_limited(
        &self,
        scripthash: &[u8; 32],
        need: ShJoinNeed,
        to_height: Option<i64>,
        view: &ChainView,
        page: Option<&HistoryFilter>,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
        let paging = page.is_some_and(|f| f.limit.is_some());
        let mut scan = if paging {
            None
        } else {
            Some(ShWaveScan::admit(self, scripthash, view)?)
        };
        let t_pages = std::time::Instant::now();
        let mut fks = self.strong_sh_creates(scripthash, view)?;
        let pages_us = t_pages.elapsed().as_micros();
        if let Some(to) = to_height {
            let heights = self.tx_heights_checked(&fks)?;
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
            let scan = scan.as_mut().expect("unpaged scan");
            let t_a = std::time::Instant::now();
            let creates = scan.decode_outputs(&fks, need)?;
            let class_a_us = t_a.elapsed().as_micros();
            let t_s = std::time::Instant::now();
            // The whole unpaged join is this one spend-slot batch. A
            // height-ascending page flushes one peek group at a time in
            // `join_page_waves`.
            let joined = self.join_spends_wave(&creates, need, view)?;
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
        Ok(out)
    }

    /// Refuse an unpaged join above `--max-sh-creates` unless this thread
    /// holds [`MaxShCreatesLifted`], then take the heavy turn when the create
    /// count is above `--heavy-sh-creates` ([`Self::heavy_turn`]).
    fn unpaged_join_admit(&self, scripthash: &[u8; 32]) -> Result<JoinAdmit, QueryError> {
        let light = JoinAdmit {
            heavy: false,
            _turn: None,
        };
        let cap = self.sh_decode_cap();
        let heavy = self.heavy_sh_creates();
        if cap == 0 && heavy == 0 {
            return Ok(light);
        }
        self.creates_admit(self.scripthash_create_count(scripthash)?)
    }

    /// `creates` is above `--max-sh-creates` and this thread does not hold
    /// [`MaxShCreatesLifted`]: the count the unpaged-join admit refuses.
    pub fn sh_creates_over_cap(&self, creates: u32) -> bool {
        let cap = self.sh_decode_cap();
        cap > 0 && creates > cap
    }

    /// [`Self::unpaged_join_admit`] for a create count the caller read.
    fn creates_admit(&self, creates: u32) -> Result<JoinAdmit, QueryError> {
        if self.sh_creates_over_cap(creates) {
            return Err(StoreError::ShCreatesCap {
                creates,
                cap: self.max_sh_creates(),
            });
        }
        self.heavy_turn(creates)
    }

    /// Outputs one unpaged decode wave may hold: [`SH_JOIN_WAVE_OUTPUTS`],
    /// further bounded by `--max-sh-creates` when a cap applies. A lifted
    /// ([`MaxShCreatesLifted`]) or unset cap leaves only the wave ceiling, so
    /// an uncapped read still decodes in output-bounded waves.
    fn sh_join_wave_budget(&self) -> u64 {
        let cap = self.sh_decode_cap();
        if cap > 0 {
            SH_JOIN_WAVE_OUTPUTS.min(u64::from(cap))
        } else {
            SH_JOIN_WAVE_OUTPUTS
        }
    }

    /// Split `fks` into decode waves of at most [`SH_JOIN_WAVE`] creates and
    /// [`Self::sh_join_wave_budget`] outputs, and run `wave` on each. A
    /// create's `n_out` is read from `create.loc` metadata without decoding
    /// the body; a create whose `n_out` alone exceeds the budget is a wave of
    /// its own (its whole output body decodes at once). `inspect` runs per
    /// create before its wave is decoded.
    fn for_each_create_wave(
        &self,
        fks: &[Fk],
        mut inspect: impl FnMut(u64) -> Result<(), QueryError>,
        mut wave: impl FnMut(&[Fk], u64) -> Result<(), QueryError>,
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
                    wave(&chunk[start..i], decoded)?;
                    start = i;
                    decoded = 0;
                }
                decoded = decoded.saturating_add(n_out);
            }
            wave(&chunk[start..], decoded)?;
        }
        Ok(())
    }

    /// `--max-sh-creates`, or 0 (no cap) while this thread holds
    /// [`MaxShCreatesLifted`]: what the output bound of a capped read
    /// ([`sh_outputs_bound`]) is derived from.
    fn sh_decode_cap(&self) -> u32 {
        if MAX_SH_CREATES_LIFTED.with(std::cell::Cell::get) {
            0
        } else {
            self.max_sh_creates()
        }
    }

    /// The node's single heavy turn when `creates` is above
    /// `--heavy-sh-creates`, else a light admit that waits on nothing. The
    /// turn is never waited for on this thread: the [`heavy_turn_job`] that
    /// holds it admits, a free turn is taken, and a taken one refuses so the
    /// job's caller can wait on its task.
    fn heavy_turn(&self, creates: u32) -> Result<JoinAdmit, QueryError> {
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

    /// A `from_height` above 0 scans that window and never fills the join.
    /// Any `to_height` also skips the stored join. A limited newest-first
    /// page never fills it. A height-ascending page skips it when the
    /// unpaged join would hit `--max-sh-creates`, and when the list is no
    /// longer than the page, which has a page's output bound then. The limited paths still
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
        if filter.from_height > 0 || filter.to_height.is_some() {
            return Ok(true);
        }
        if filter.limit.is_none() {
            return Ok(false);
        }
        if filter.order == HistoryOrder::NewestFirst {
            return Ok(true);
        }
        let cap = self.max_sh_creates();
        let creates = self.scripthash_create_count(scripthash)?;
        Ok(cap > 0 && (creates > cap || Self::within_page(creates, filter)))
    }

    #[doc(hidden)]
    pub fn sh_join_slot_hit(slot: &ShJoinSlot, scripthash: &[u8; 32], view: &ChainView) -> bool {
        slot.scripthash == *scripthash && slot.tip_hash == view.hash
    }

    /// Run `read`, and name the block its result is kept under: no block's
    /// hash when the result answers this call only, so the next read joins
    /// again. That is a read before the spend slots of the block are written,
    /// since a confirm write publishes the block first, and a read during which
    /// the block was off the chain, since it can come back with the same hash.
    #[doc(hidden)]
    pub fn read_for_join_slot<T>(
        &self,
        view: &ChainView,
        read: impl FnOnce() -> Result<T, QueryError>,
    ) -> Result<([u8; 32], T), QueryError> {
        let reorgs = self.store.spend_reorg_generation();
        // A confirm write notes the height before it publishes the block, so
        // a block seen here that came back just now still shows as pending.
        let live = view.still_live(self)?;
        let pending = self.store.spend_annotate_pending();
        let whole = live && pending.is_none_or(|from| from > view.height.0);
        let out = read()?;
        // A disconnect moves the tip before the generation.
        let kept = whole && view.still_live(self)? && self.store.spend_reorg_generation() == reorgs;
        Ok((if kept { view.hash } else { [0u8; 32] }, out))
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
        let (tip_hash, joined) = self.read_for_join_slot(view, || {
            self.sh_join(scripthash, ShJoinNeed::BALANCE, None, view)
        })?;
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
            if rec.spender_fks.is_empty() || !rec.spenders.is_empty() {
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
            if rec.spender_fks.is_empty() || !rec.spenders.is_empty() {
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
        let mut out = Vec::new();
        for rec in recs {
            if rec.out.unspendable || self.join_out_spent(rec)? {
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
        sort_utxos_deterministic(&mut out);
        Ok(out)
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
    /// peek group, then the page-full stop runs. The remainder flushes once.
    /// The creates decode under [`WaveBudget::ShortPage`]; a list longer than
    /// the page takes the cap and the heavy turn of its count first.
    #[doc(hidden)]
    pub fn join_page_waves(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        view: &ChainView,
        filter: &HistoryFilter,
    ) -> Result<(Vec<ShJoinedOut>, u128, u128), QueryError> {
        let mut scan = ShWaveScan::admit_if_over(self, scripthash, view, 0, false)?;
        // A reorg between the caller's count and the list can grow it past
        // the page.
        scan.recheck_over(fks.len(), |n| {
            !Self::within_page(u32::try_from(n).unwrap_or(u32::MAX), filter)
        })?;
        // A page after a duplicated txid (BIP30) starts at its last
        // instance, and the rows after an earlier one can fill it before the
        // last is joined.
        let may_stop = match filter.after_txid {
            Some(txid) => self.store.txs.fks_by_txid(&txid)?.len() <= 1,
            None => true,
        };
        let mut out = Vec::new();
        let mut pending = Vec::new();
        let mut pending_offs = Vec::new();
        let mut run = SpendSlotRun::new();
        let mut class_a_us = 0u128;
        let mut spends_us = 0u128;
        let mut i = 0usize;
        let mut stop_at: Option<usize> = None;
        while i < fks.len() {
            if stop_at.is_some_and(|end| i >= end) {
                break;
            }
            let t_a = std::time::Instant::now();
            let created = scan.decode_outputs(&fks[i..i + 1], need)?;
            class_a_us = class_a_us.saturating_add(t_a.elapsed().as_micros());
            let offs = self.spend_abs_offs(&created)?;
            let slots: Vec<u64> = offs.iter().copied().flatten().collect();
            // An empty slot list does not extend a peek group (`accepts_all`
            // of nothing is true). Closing here is what lets the page stop
            // run when the spend index is off or the create has no range.
            let group_closed = if slots.is_empty() {
                true
            } else {
                !run.accepts_all(&slots)
            };
            if group_closed && !pending.is_empty() {
                let t_s = std::time::Instant::now();
                out.extend(self.join_known_offs(&pending, &pending_offs, need, view)?);
                spends_us = spends_us.saturating_add(t_s.elapsed().as_micros());
                pending.clear();
                pending_offs.clear();
                run.clear();
                if may_stop && stop_at.is_none() && Self::history_page_full(&out, filter) {
                    let keep = self.history_tail_keep(&out, filter, &fks[i..])?;
                    stop_at = Some(i.saturating_add(keep));
                }
                if stop_at.is_some_and(|end| i >= end) {
                    break;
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
        let mut per_out = self.join_spends_wave_fks(creates, &abs_at, &metas, view)?;
        let mut id_by_fk = HashMap::new();
        if need.spender_identity {
            let mut spender_fks = Vec::new();
            let mut seen = HashSet::new();
            for fks in &per_out {
                for fk in fks {
                    if seen.insert(*fk) {
                        spender_fks.push(*fk);
                    }
                }
            }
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
            let fks = std::mem::take(&mut per_out[i]);
            let spent = !fks.is_empty();
            let mut spenders =
                Vec::with_capacity(if need.spender_identity { fks.len() } else { 0 });
            if need.spender_identity {
                for fk in &fks {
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
                spender_fks: fks,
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

    /// Whether a list of `creates` is longer than a page of `k` rows, so
    /// that the page needs the create cap's admit. A page counts for no
    /// more than [`ESPLORA_PAGE_ROWS`] here: a request's `limit` does not
    /// lift the cap or skip the heavy turn.
    fn longer_than_page(creates: usize, k: usize) -> bool {
        creates > k.min(ESPLORA_PAGE_ROWS)
    }

    /// The list of `creates` is no longer than `filter`'s page.
    fn within_page(creates: u32, filter: &HistoryFilter) -> bool {
        filter
            .limit
            .is_some_and(|k| !Self::longer_than_page(creates as usize, k))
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
            return Ok(Some(NewestPageScan { high, after: None }));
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
            after: Some(fk),
        }))
    }

    /// Runs `body` while `publish_seq` stays even.
    /// A commit between the durable list and the RAM list runs `body` again.
    /// An error is returned only when that sequence did not move.
    #[doc(hidden)]
    pub fn read_stable_sh_publish<T>(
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
            Ok((durable, pending))
        })
    }

    /// Whether the outputs paying `scripthash` have a script electrs does
    /// not index ([`electrs_skips_script`]), read from `fk`, one of its
    /// creates. Every output of a scripthash has the same script.
    ///
    /// A create past [`sh_outputs_bound`] is not decoded to find out. The
    /// script then counts as indexed: the read that reaches the create refuses
    /// it, and [`Self::expand_create_fks_wave`] leaves out a skipped script.
    fn sh_script_skipped(&self, scripthash: &[u8; 32], fk: Fk) -> Result<bool, QueryError> {
        let n_out = match self.store.tx_create_loc_range_batch(&[fk])?.first() {
            Some(Some(loc)) => u64::from(loc.n_out),
            _ => 1,
        };
        if refuse_tx_outputs_past(n_out, self.sh_decode_cap()).is_err() {
            return Ok(false);
        }
        if let Some((_, skipped)) = LAST_SCRIPT_KIND.get().filter(|(sh, _)| sh == scripthash) {
            return Ok(skipped);
        }
        #[cfg(debug_assertions)]
        self.sh_script_probes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let loaded = super::load_creates_once(&self.store, &[fk], IdxBodyMode::Outs)?;
        let Some((_tx, outs, _rels)) = loaded.first().and_then(|c| c.decoded_outs.as_ref()) else {
            return Err(StoreError::Corrupt(
                "invariant: SH create body missing after load",
            ));
        };
        let skipped = outs
            .iter()
            .find(|o| script_hash(&o.script) == *scripthash)
            .is_some_and(|o| electrs_skips_script(&o.script));
        LAST_SCRIPT_KIND.set(Some((*scripthash, skipped)));
        Ok(skipped)
    }

    /// Best-chain creates of `scripthash` at `view`, oldest fk first,
    /// without the genesis coinbase ([`Query::set_genesis_coinbase_txid`]).
    #[doc(hidden)]
    pub fn strong_sh_creates(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<Fk>, QueryError> {
        let postings = self.stable_sh_create_fks(scripthash)?;
        self.strong_filter_postings(&postings, view)
    }

    /// Filter an already-loaded posting list to best-chain creates at `view`,
    /// excluding the genesis coinbase.
    fn strong_filter_postings(
        &self,
        postings: &[Fk],
        view: &ChainView,
    ) -> Result<Vec<Fk>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut fks = Vec::new();
        for &fk in postings {
            if Some(fk) == genesis || !self.confirmed_strong_in(fk, view)? {
                continue;
            }
            fks.push(fk);
        }
        Ok(fks)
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
        let genesis = self.genesis_coinbase_fk()?;
        let mut rev = Vec::new();
        let mut idx = fks.len();
        let mut counted = 0usize;
        let mut bound: Option<u32> = None;
        while idx > 0 {
            let start = idx.saturating_sub(NEWEST_TAIL_CHUNK);
            let chunk = &fks[start..idx];
            let heights = self.store.tx_height_get_batch(chunk)?;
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
                if strict && h >= high {
                    continue;
                }
                counted = counted.saturating_add(1);
                if counted == k {
                    bound = Some(h);
                }
            }
            idx = start;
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

    fn newest_page_spend_creates(
        &self,
        members: &[Fk],
        window: &NewestWindow,
        low: u32,
    ) -> Result<Vec<(u32, Fk)>, QueryError> {
        let mut creates = window.creates.clone();
        let mut kept: Vec<u64> = window.creates.iter().map(|(_, fk)| fk.0).collect();
        kept.sort_unstable();
        let older: Vec<Fk> = members
            .iter()
            .copied()
            .filter(|fk| kept.binary_search(&fk.0).is_err())
            .collect();
        if !older.is_empty() {
            let heights = self.tx_heights_checked(&older)?;
            for (fk, h) in older.iter().zip(heights) {
                let h = h.unwrap_or(0);
                if h < low {
                    creates.push((h, *fk));
                }
            }
        }
        Ok(creates)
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
        let Some(scan_plan) = self.newest_page_scan(filter, view)? else {
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: true,
            });
        };
        // A list no longer than the page reads at most a page of creates. A
        // longer one can walk every create above a deep cursor, so it takes
        // the unpaged cap and heavy turn from the create count, before the
        // posting list is loaded.
        let over = |n: usize| Self::longer_than_page(n, k);
        let creates = self.scripthash_create_count(scripthash)?;
        let mut scan = ShWaveScan::admit_if_over(
            self,
            scripthash,
            view,
            creates,
            usize::try_from(creates).map_or(true, over),
        )?;
        let postings = self.stable_sh_create_fks(scripthash)?;
        // A publish between the count and the list can grow it past the page.
        scan.recheck_over(postings.len(), over)?;
        let window = self.newest_create_window(
            &postings,
            k,
            scan_plan.high,
            scan_plan.after.is_some(),
            view,
        )?;
        let window_height: HashMap<Fk, u32> =
            window.creates.iter().map(|&(h, fk)| (fk, h)).collect();
        let mut net: HashMap<Fk, i64> = HashMap::new();
        let mut height_of: HashMap<Fk, u32> = HashMap::new();
        let need = ShJoinNeed {
            create_identity: false,
            spender_identity: true,
        };
        if self.spend_index_enabled() {
            let target_fks: Vec<Fk> = if let Some(low) = window.bound {
                let members = self.strong_filter_postings(&postings, view)?;
                self.newest_page_spend_creates(&members, &window, low)?
                    .into_iter()
                    .map(|(_, fk)| fk)
                    .collect()
            } else {
                window.creates.iter().map(|(_, fk)| *fk).collect()
            };
            // Single pass: decode each create body once, join spend slots, and
            // accumulate window creates (never `older` creates) and in-window
            // spenders directly from `ShJoinedOut`.
            for row in scan.join_creates(&target_fks, need)? {
                let fk = row.out.create_tx_fk;
                let value = row.out.coin_value();
                if let Some(&h) = window_height.get(&fk) {
                    height_of.entry(fk).or_insert(h);
                    net.entry(fk)
                        .and_modify(|n| *n = n.saturating_add(value))
                        .or_insert(value);
                }
                for sp in row.spenders {
                    if sp.height > scan_plan.high || window.bound.is_some_and(|low| sp.height < low)
                    {
                        continue;
                    }
                    height_of.entry(sp.fk).or_insert(sp.height);
                    net.entry(sp.fk)
                        .and_modify(|n| *n = n.saturating_sub(value))
                        .or_insert(0i64.saturating_sub(value));
                }
            }
        } else {
            let window_fks: Vec<Fk> = window.creates.iter().map(|(_, fk)| *fk).collect();
            for out in scan.decode_outputs(&window_fks, need)? {
                let fk = out.create_tx_fk;
                let value = out.coin_value();
                if let Some(&h) = window_height.get(&fk) {
                    height_of.entry(fk).or_insert(h);
                    net.entry(fk)
                        .and_modify(|n| *n = n.saturating_add(value))
                        .or_insert(value);
                }
            }
        }
        let row_fks: Vec<Fk> = net.keys().copied().collect();
        let items = self.resolve_history_rows(&height_of, &row_fks)?;
        let mut applied = filter.clone();
        if applied.after_absent_keeps_older {
            applied.after_at = scan_plan.after.map(|fk| (i64::from(scan_plan.high), fk));
        }
        let filtered = apply_history_filter(&items, &applied);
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
        let mut scan = ShWaveScan::admit(self, scripthash, view)?;
        let members = self.strong_sh_creates(scripthash, view)?;
        let heights = self.tx_heights_checked(&members)?;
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
        for hit in scan.spends_of(&below, high)? {
            if hit.height >= from {
                height_of.entry(hit.spender).or_insert(hit.height);
            }
        }
        let mut row_fks: Vec<Fk> = height_of.keys().copied().collect();
        row_fks.sort_unstable_by_key(|fk| fk.0);
        let items = self.resolve_history_rows(&height_of, &row_fks)?;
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

    /// `filter` when [`Self::join_page_waves`] reads its page: the list is no
    /// longer than the page. Every other page reads the unpaged join, so all
    /// pages of a walk have its bound. The caller's view is pinned before
    /// the count, so the list read at it is no longer than counted.
    fn paged_join<'f>(
        &self,
        scripthash: &[u8; 32],
        filter: &'f HistoryFilter,
    ) -> Result<Option<&'f HistoryFilter>, QueryError> {
        let creates = self.scripthash_create_count(scripthash)?;
        Ok(Self::within_page(creates, filter).then_some(filter))
    }

    pub fn scripthash_history_filtered_in(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        if let Some(page) = self.history_page(scripthash, filter, view)? {
            return Ok(page);
        }
        if self.newest_limited_page(filter) {
            let page = self.newest_limited_summaries(scripthash, filter, view)?;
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
        let page = self.paged_join(scripthash, filter)?;
        let joined = self.sh_join_limited(
            scripthash,
            ShJoinNeed::HISTORY,
            filter.to_height,
            view,
            page,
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
        if self.history_stats_of(scripthash)?.is_some() {
            return limited(self, scripthash, filter, view);
        }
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
        if self.history_stats_of(scripthash)?.is_some() {
            let _admit = self.history_read_admit(scripthash, filter)?;
            let page = self.finish_history_page(scripthash, filter, view)?;
            let mut rows = Vec::with_capacity(page.rows.len());
            for item in page.rows {
                rows.push(ScriptHashTxSummary {
                    txid: item.txid,
                    value: self.history_tx_net(scripthash, item.tx_fk)?,
                    height: item.height,
                    tx_fk: item.tx_fk,
                });
            }
            return Ok(FilteredHistory {
                rows,
                cursor_missing: page.cursor_missing,
            });
        }
        if self.newest_limited_page(filter) {
            return self.newest_limited_summaries(scripthash, filter, view);
        }
        let page = self.paged_join(scripthash, filter)?;
        let joined = self.sh_join_limited(
            scripthash,
            ShJoinNeed::HISTORY,
            filter.to_height,
            view,
            page,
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
        self.block_touch_in(&ChainView {
            height,
            hash: rec.hash,
            header_fk,
        })
    }

    /// [`Self::block_touch`] for a caller-pinned [`ChainView`]: builds from
    /// `view.header_fk` and caches under `(view.height, view.hash)`, so a
    /// same-height reorg never mixes two blocks under one key.
    ///
    /// Callers must pass a consistent `ChainView` (from
    /// [`Self::pin_sh_chain_view`] or [`Self::pin_chain_view`]).
    ///
    /// The cache lock is not held while a set is built from the store, so a
    /// lookup of a cached block never waits on another block's build. Two
    /// callers that miss the same block may both build it; the first to
    /// finish is kept and the other gets that set.
    pub fn block_touch_in(&self, view: &ChainView) -> Result<Arc<BlockTouch>, QueryError> {
        let cached = |cache: &VecDeque<CachedTouch>| {
            cache
                .iter()
                .find(|(h, hash, _)| *h == view.height.0 && *hash == view.hash)
                .map(|(_, _, touch)| Arc::clone(touch))
        };
        let lock = || {
            self.block_touch_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
        };
        if let Some(touch) = cached(&lock()) {
            return Ok(touch);
        }
        let built = Arc::new(self.build_block_touch(view.header_fk)?);
        let mut cache = lock();
        if let Some(touch) = cached(&cache) {
            return Ok(touch);
        }
        if cache.len() >= BLOCK_TOUCH_KEEP {
            cache.pop_front();
        }
        cache.push_back((view.height.0, view.hash, Arc::clone(&built)));
        Ok(built)
    }

    fn build_block_touch(&self, header_fk: Fk) -> Result<BlockTouch, QueryError> {
        #[cfg(debug_assertions)]
        self.block_touch_builds
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(all(debug_assertions, feature = "testutil"))]
        self.block_touch_build_hold.wait_while_set();
        let fks = self
            .header_tx_fks(header_fk, None)?
            .ok_or(StoreError::Corrupt("confirmed header missing body list"))?;
        let mut spent: std::collections::HashMap<Fk, Vec<u32>> = Default::default();
        let mut scripthashes = std::collections::HashSet::new();
        // A span per run of fks: every output the block's txs create, and the
        // parent edges of their inputs.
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
            // A span past the stamped input edges reads each create's own.
            let edges = match self.store.input_edges_span(ids[i], ids[j]) {
                Err(StoreError::NotFound) => vec![None; j - i + 1],
                edges => edges?,
            };
            if edges.len() != j - i + 1 {
                return Err(StoreError::Corrupt(
                    "invariant: block touch input edge span length",
                ));
            }
            for (&id, edges) in ids[i..=j].iter().zip(edges) {
                // An unstamped create reads its own prevouts.
                let prevouts = match edges {
                    Some(edges) => edges.into_iter().map(|e| (e.parent, e.vout)).collect(),
                    None => self.tx_prevouts_for_fk(Fk(id))?,
                };
                for (create_fk, vout) in prevouts {
                    if !create_fk.is_null() {
                        spent.entry(create_fk).or_default().push(vout);
                    }
                }
            }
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
        if self.history_stats_of(scripthash)?.is_some() {
            return Ok(balance_from_totals(
                &self.history_totals_in(scripthash, view)?,
            ));
        }
        let joined = self.sh_join(scripthash, ShJoinNeed::BALANCE, None, view)?;
        self.balance_from_joined(&joined)
    }

    /// Slot-aware [`Self::scripthash_balance`].
    pub fn scripthash_balance_slot(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
    ) -> Result<ScriptHashBalance, QueryError> {
        let Some(view) = self.pin_sh_chain_view()? else {
            *slot = None;
            return Ok(ScriptHashBalance::default());
        };
        self.scripthash_balance_slot_in(scripthash, slot, &view)
    }

    /// Slot-aware [`Self::scripthash_balance`] at a caller-pinned view.
    pub fn scripthash_balance_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<ScriptHashBalance, QueryError> {
        if self.history_stats_of(scripthash)?.is_some() {
            return Ok(balance_from_totals(
                &self.history_totals_in(scripthash, view)?,
            ));
        }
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

    /// Confirmed UTXOs as of `view`. `cap_live` applies `--max-sh-creates`
    /// against covered `U` (Electrum `listunspent`). Esplora passes `false`
    /// and enforces `--utxos-limit` separately.
    #[doc(hidden)]
    pub fn scripthash_confirmed_utxos(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
        cap_live: bool,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        if self.history_stats_of(scripthash)?.is_some() {
            return self.history_listunspent(scripthash, view, cap_live);
        }
        self.scripthash_listunspent_slot_in(scripthash, slot, view)
    }

    /// Confirmed UTXOs as of `view`.
    pub fn scripthash_listunspent_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        if self.history_stats_of(scripthash)?.is_some() {
            return self.history_listunspent(scripthash, view, true);
        }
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
        let Some(view) = self.pin_sh_chain_view()? else {
            *slot = None;
            return Ok(Vec::new());
        };
        self.scripthash_listunspent_slot_in(scripthash, slot, &view)
    }

    /// Slot-aware [`Self::scripthash_listunspent`] at a caller-pinned view.
    pub fn scripthash_listunspent_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        if self.history_stats_of(scripthash)?.is_some() {
            return self.history_listunspent(scripthash, view, true);
        }
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        self.scripthash_listunspent_from_slot(slot)
    }

    /// Live outputs from the `ver=3` header when `view` is at or above the watermark.
    #[doc(hidden)]
    pub fn covered_history_utxo_count(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<u32>, QueryError> {
        if self.history_stats_of(scripthash)?.is_none() || !self.history_indexed_covers(view) {
            return Ok(None);
        }
        let Some(stats) = self.history_shortcut(scripthash, view)? else {
            return Ok(None);
        };
        Ok(Some(
            stats.funded_txo_count.saturating_sub(stats.spent_txo_count),
        ))
    }

    /// Unpaged Esplora `/utxo` refusal from covered `U` minus an upper bound
    /// on mempool spends touching `scripthash`, before walking pack or pool.
    #[doc(hidden)]
    pub fn utxo_serve_refusal(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        max_pool_spends: u32,
    ) -> Result<Option<String>, QueryError> {
        let limit = self.utxos_limit();
        if limit == 0 {
            return Ok(None);
        }
        let Some(live) = self.covered_history_utxo_count(scripthash, view)? else {
            return Ok(None);
        };
        if live.saturating_sub(max_pool_spends) > limit {
            return Ok(Some(crate::utxos_limit_message(limit)));
        }
        Ok(None)
    }

    /// Full `ver=3` confirmed UTXO serving: O(1) `U == 0`, epoch-pinned
    /// checkpoint pack + tail, and dense/hysteresis fallback bypassing
    /// `--max-sh-creates` when `U` fits the serve limit.
    fn history_listunspent(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        cap_live: bool,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError> {
        self.note_utxo_reseed(scripthash)?;
        if let Some(live) = self.covered_history_utxo_count(scripthash, view)? {
            if live == 0 {
                return Ok(Vec::new());
            }
            if cap_live {
                let cap = self.max_sh_creates();
                if cap > 0 && live > cap {
                    return Err(StoreError::ShCreatesCap { creates: live, cap });
                }
            }
        }
        if let Some(coins) = self.history_utxos_from_checkpoint(scripthash, view)? {
            return Ok(coins);
        }
        // Dense / hysteresis-band / packless `ver=3` keys bypass `--max-sh-creates`
        // once `U` fits the caller's serve limit (still holding `heavy_turn`).
        let dense = self.dense_unspent_stats(scripthash, view, cap_live)?;
        let _admit = if dense.is_some() {
            self.heavy_turn(self.history_admit_count(scripthash)?)?
        } else {
            self.creates_admit(self.history_admit_count(scripthash)?)?
        };
        let skip_spent = dense.is_some_and(|stats| stats.spent_txo_count == 0);
        let items = self.history_confirmed_items(scripthash, view)?;
        let mut out = Vec::new();
        for item in &items {
            self.push_unspent_output(
                scripthash,
                item.tx_fk,
                item.height,
                view.height.0,
                skip_spent,
                &mut out,
            )?;
        }
        sort_utxos_deterministic(&mut out);
        Ok(out)
    }

    /// Covered header stats when a dense or packless `ver=3` key (`U * 4 >= N`,
    /// covering both the dense band and the `[N/4, N/3)` hysteresis band) may
    /// serve without `--max-sh-creates`.
    fn dense_unspent_stats(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        cap_live: bool,
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        if !self.history_indexed_covers(view) {
            return Ok(None);
        }
        let Some(stats) = self.history_shortcut(scripthash, view)? else {
            return Ok(None);
        };
        let live = stats.funded_txo_count.saturating_sub(stats.spent_txo_count);
        if u64::from(live) * 4 < u64::from(stats.tx_count) {
            return Ok(None);
        }
        if cap_live {
            let cap = self.max_sh_creates();
            if cap > 0 && live > cap {
                return Ok(None);
            }
        } else {
            let limit = self.utxos_limit();
            if limit > 0 && live > limit {
                return Ok(None);
            }
        }
        Ok(Some(stats))
    }

    /// Epoch-pinned checkpoint pack + tail + gap. `None` falls back to the
    /// full history walk. A stale `ckpt_page` still serves and queues one
    /// `RepairCkptPage`.
    fn history_utxos_from_checkpoint(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError> {
        for _ in 0..4 {
            let Some(guard) = self.sh_read_enter() else {
                return Ok(None);
            };
            if self.sh_current_epoch() != guard.epoch() {
                continue;
            }
            let snap = self.read_stable_sh_publish(|q| q.ckpt_publish_snap(scripthash))?;
            if snap.stamp.height == u32::MAX || view.height.0 < snap.stamp.height {
                return Ok(None);
            }
            if self.sh_current_epoch() != guard.epoch() {
                continue;
            }
            if snap.stale_page {
                self.utxo_ckpt
                    .try_push(scripthash, crate::utxo_ckpt::UtxoCkptOp::RepairCkptPage);
            }
            let Some(tail) = snap.tail else {
                self.utxo_ckpt
                    .try_push(scripthash, crate::utxo_ckpt::UtxoCkptOp::RepairCkptPage);
                return Ok(None);
            };
            let indexed = snap.watermark.unwrap_or(view.height.0);
            let (gap, _) = self.history_gap_after(scripthash, indexed, view.height.0)?;
            if gap.iter().any(|fk| fk.0 <= snap.last_fk) {
                return Ok(None);
            }
            let pack = self.store.scripthash.read_utxo_pack_word(
                scripthash,
                snap.stamp.pack8,
                snap.stamp.len,
            )?;
            return self.ckpt_utxos_from_parts(scripthash, view, snap.stamp.fk, &pack, &tail, &gap);
        }
        Ok(None)
    }

    fn ckpt_publish_snap(&self, scripthash: &[u8; 32]) -> Result<CkptPublish, QueryError> {
        let stamp = self.store.scripthash.utxo_ckpt_stamp(scripthash)?;
        let (tail, stale_page) = if stamp.height == u32::MAX {
            (None, false)
        } else {
            match self
                .store
                .scripthash
                .utxo_tail_fks(scripthash, stamp.fk, stamp.page)?
            {
                Some(read) => (Some(read.fks), read.stale_page),
                None => (None, true),
            }
        };
        let last_fk = self
            .store
            .scripthash
            .last_create_fk(scripthash)?
            .map(|fk| fk.0)
            .unwrap_or(0);
        Ok(CkptPublish {
            stamp,
            tail,
            stale_page,
            last_fk,
            watermark: self.sh_indexed_through_height(),
        })
    }

    fn ckpt_utxos_from_parts(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        ckpt_fk: u64,
        pack: &[Fk],
        tail: &[Fk],
        gap: &[Fk],
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let mut out = Vec::new();
        for fk in pack {
            if fk.0 > ckpt_fk || Some(*fk) == genesis || !self.store.strong_tx.is_strong(*fk)? {
                continue;
            }
            let Some(height) = self.store.tx_height_get(*fk)? else {
                continue;
            };
            if height > view.height.0 {
                continue;
            }
            self.push_unspent_output(
                scripthash,
                *fk,
                i64::from(height),
                view.height.0,
                false,
                &mut out,
            )?;
        }
        for fk in tail.iter().chain(gap.iter()) {
            if Some(*fk) == genesis || !self.store.strong_tx.is_strong(*fk)? {
                continue;
            }
            let Some(height) = self.store.tx_height_get(*fk)? else {
                continue;
            };
            if height > view.height.0 {
                continue;
            }
            self.push_unspent_output(
                scripthash,
                *fk,
                i64::from(height),
                view.height.0,
                false,
                &mut out,
            )?;
        }
        sort_utxos_deterministic(&mut out);
        Ok(Some(out))
    }

    fn push_unspent_output(
        &self,
        scripthash: &[u8; 32],
        fk: Fk,
        height: i64,
        view_height: u32,
        skip_spent: bool,
        out: &mut Vec<ScriptHashUtxo>,
    ) -> Result<(), QueryError> {
        let (tx, outputs) = self.store.get_tx_meta_and_outputs(fk)?;
        for (vout, output) in outputs.into_iter().enumerate() {
            if !history_script_pays(scripthash, &output.script) {
                continue;
            }
            let vout = u32::try_from(vout).unwrap_or(u32::MAX);
            if !skip_spent {
                let spent = self.store.has_confirmed_strong_spender_create_at(
                    fk,
                    vout,
                    None,
                    Some(view_height),
                )?;
                if spent {
                    continue;
                }
            }
            out.push(ScriptHashUtxo {
                tx_hash: tx.txid,
                tx_pos: vout,
                height,
                value: sats_i64(output.value)?,
                create_tx_fk: fk,
            });
        }
        Ok(())
    }

    /// Cursor-paginated confirmed UTXOs as of `view` (#3084).
    ///
    /// Bypasses `--max-sh-creates` and `--utxos-limit`. Skips outputs for
    /// which `is_pool_spent(&txid, vout)` returns `true` BEFORE counting
    /// toward `limit`. Emits coins in `(height, create_tx_fk, tx_pos)` order
    /// for [`HistoryOrder::HeightAsc`] and the exact reverse for
    /// [`HistoryOrder::NewestFirst`].
    pub fn scripthash_confirmed_utxos_paged<F>(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        after: Option<UtxoPageCursor>,
        limit: usize,
        order: HistoryOrder,
        mut is_pool_spent: F,
    ) -> Result<Vec<ScriptHashUtxo>, UtxoPageError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let cursor = match after {
            Some(c) => Some(self.resolve_utxo_cursor(scripthash, view, c, order)?),
            None => None,
        };
        let genesis = self.genesis_coinbase_fk().map_err(UtxoPageError::Query)?;
        let ctx = UtxoPageCtx {
            scripthash,
            view_height: view.height.0,
            cursor,
            limit,
            order,
            skip_spent: false,
            genesis,
        };
        if self
            .history_stats_of(scripthash)
            .map_err(UtxoPageError::Query)?
            .is_some()
        {
            let skip_spent = self.history_indexed_covers(view)
                && self
                    .history_shortcut(scripthash, view)
                    .map_err(UtxoPageError::Query)?
                    .is_some_and(|s| s.spent_txo_count == 0);
            let ver3_ctx = UtxoPageCtx { skip_spent, ..ctx };
            if let Some(page) = self
                .paged_utxos_from_checkpoint(&ver3_ctx, view, &mut is_pool_spent)
                .map_err(UtxoPageError::Query)?
            {
                return Ok(page);
            }
            // Span walks can scan most of a packless extent; take the heavy turn.
            let _admit = self
                .heavy_turn(
                    self.history_admit_count(scripthash)
                        .map_err(UtxoPageError::Query)?,
                )
                .map_err(UtxoPageError::Query)?;
            if let Some(page) = self
                .paged_utxos_from_span(&ver3_ctx, view, &mut is_pool_spent)
                .map_err(UtxoPageError::Query)?
            {
                return Ok(page);
            }
            return self
                .paged_utxos_from_creates(&ctx, view, &mut is_pool_spent)
                .map_err(UtxoPageError::Query);
        }
        // Non-`ver=3` fallback can walk large pre-upgrade `ver=2` or skipped keys.
        let _admit = self
            .heavy_turn(
                self.scripthash_create_count(scripthash)
                    .map_err(UtxoPageError::Query)?,
            )
            .map_err(UtxoPageError::Query)?;
        self.paged_utxos_from_creates(&ctx, view, &mut is_pool_spent)
            .map_err(UtxoPageError::Query)
    }

    fn resolve_utxo_cursor(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        cursor: UtxoPageCursor,
        order: HistoryOrder,
    ) -> Result<ResolvedUtxoCursor, UtxoPageError> {
        let hit = match order {
            HistoryOrder::HeightAsc => self
                .store
                .get_fk_by_txid_tip_height_at(&cursor.txid, Some(view.height.0)),
            HistoryOrder::NewestFirst => self
                .store
                .get_fk_by_txid_oldest_height_at(&cursor.txid, Some(view.height.0)),
        }
        .map_err(UtxoPageError::Query)?;
        let (fk, height) = hit.ok_or(UtxoPageError::UnknownCursor)?;
        let genesis = self.genesis_coinbase_fk().map_err(UtxoPageError::Query)?;
        if Some(fk) == genesis {
            return Err(UtxoPageError::UnknownCursor);
        }
        if !self
            .store
            .strong_tx
            .is_strong(fk)
            .map_err(UtxoPageError::Query)?
        {
            return Err(UtxoPageError::UnknownCursor);
        }
        let (_tx, outputs) = self
            .store
            .get_tx_meta_and_outputs(fk)
            .map_err(UtxoPageError::Query)?;
        let Some(out) = outputs.get(cursor.vout as usize) else {
            return Err(UtxoPageError::UnknownCursor);
        };
        if !history_script_pays(scripthash, &out.script) {
            return Err(UtxoPageError::UnknownCursor);
        }
        Ok(ResolvedUtxoCursor {
            height: i64::from(height),
            fk,
            vout: cursor.vout,
        })
    }

    fn paged_utxos_from_checkpoint<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        view: &ChainView,
        is_pool_spent: &mut F,
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        for _ in 0..4 {
            let Some(guard) = self.sh_read_enter() else {
                return Ok(None);
            };
            if self.sh_current_epoch() != guard.epoch() {
                continue;
            }
            let snap = self.read_stable_sh_publish(|q| q.ckpt_publish_snap(ctx.scripthash))?;
            if snap.stamp.height == u32::MAX || view.height.0 < snap.stamp.height {
                return Ok(None);
            }
            if self.sh_current_epoch() != guard.epoch() {
                continue;
            }
            let Some(tail) = self.ckpt_tail_or_repair(ctx.scripthash, &snap) else {
                return Ok(None);
            };
            let indexed = snap.watermark.unwrap_or(view.height.0);
            let (gap, _) = self.history_gap_after(ctx.scripthash, indexed, view.height.0)?;
            if gap.iter().any(|fk| fk.0 <= snap.last_fk) {
                return Ok(None);
            }
            let pack = self.store.scripthash.read_utxo_pack_word(
                ctx.scripthash,
                snap.stamp.pack8,
                snap.stamp.len,
            )?;
            let fks = merge_ckpt_fks(pack, snap.stamp.fk, tail, gap);
            let mut out = Vec::with_capacity(ctx.limit.min(fks.len()));
            match ctx.order {
                HistoryOrder::HeightAsc => {
                    self.emit_paged_fk_slice(ctx, &fks, false, is_pool_spent, &mut out)?;
                }
                HistoryOrder::NewestFirst => {
                    self.emit_paged_fk_slice_desc(ctx, &fks, is_pool_spent, &mut out)?;
                }
            }
            return Ok(Some(out));
        }
        Ok(None)
    }

    fn ckpt_tail_or_repair(&self, scripthash: &[u8; 32], snap: &CkptPublish) -> Option<Vec<Fk>> {
        if snap.stale_page || snap.tail.is_none() {
            self.utxo_ckpt
                .try_push(scripthash, crate::utxo_ckpt::UtxoCkptOp::RepairCkptPage);
        }
        snap.tail.clone()
    }

    fn paged_utxos_from_span<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        view: &ChainView,
        is_pool_spent: &mut F,
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        let Some((span, gap)) = self.open_span_with_gap(ctx.scripthash, view)? else {
            return Ok(None);
        };
        if ctx.order == HistoryOrder::NewestFirst {
            return self.paged_utxos_from_span_desc(ctx, &span, &gap, view, is_pool_spent);
        }
        let mut cache = vec![None; span.page_count() as usize];
        let mut walk = SeekWalk {
            scripthash: ctx.scripthash,
            span: &span,
            view,
            cache: &mut cache,
        };
        let start_page = match ctx.cursor {
            Some(c) => match self.seek_cursor_page(&mut walk, c.fk) {
                Ok((page, _)) => page,
                Err(StoreError::Stale(_)) => return Ok(None),
                Err(e) => return Err(e),
            },
            None => 0,
        };
        let mut out = Vec::with_capacity(ctx.limit.min(64));
        for p in start_page..span.page_count() {
            let fks = match self.span_page(&mut walk, p) {
                Ok(fks) => fks,
                Err(StoreError::Stale(_)) => return Ok(None),
                Err(e) => return Err(e),
            };
            if self.emit_paged_fk_slice(ctx, &fks, true, is_pool_spent, &mut out)? {
                return Ok(Some(out));
            }
        }
        self.emit_paged_fk_slice(ctx, &gap, true, is_pool_spent, &mut out)?;
        Ok(Some(out))
    }

    fn paged_utxos_from_span_desc<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        span: &rbitcoin_store::scripthash::ShExtentSpan,
        gap: &[Fk],
        view: &ChainView,
        is_pool_spent: &mut F,
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        let mut out = Vec::with_capacity(ctx.limit.min(64));
        if self.emit_paged_fk_slice_desc(ctx, gap, is_pool_spent, &mut out)?
            || span.page_count() == 0
        {
            return Ok(Some(out));
        }
        let mut cache = vec![None; span.page_count() as usize];
        let mut walk = SeekWalk {
            scripthash: ctx.scripthash,
            span,
            view,
            cache: &mut cache,
        };
        let last_page = span.page_count() - 1;
        let start_page = match ctx.cursor {
            Some(c) if span.newest_fk().is_some_and(|n| c.fk.0 > n.0) => last_page,
            Some(c) => match self.seek_cursor_page(&mut walk, c.fk) {
                Ok((page, _)) => page,
                Err(StoreError::Stale(_)) => return Ok(None),
                Err(e) => return Err(e),
            },
            None => last_page,
        };
        for p in (0..=start_page).rev() {
            let fks = match self.span_page(&mut walk, p) {
                Ok(fks) => fks,
                Err(StoreError::Stale(_)) => return Ok(None),
                Err(e) => return Err(e),
            };
            if self.emit_paged_fk_slice_desc(ctx, &fks, is_pool_spent, &mut out)? {
                return Ok(Some(out));
            }
        }
        Ok(Some(out))
    }

    fn open_span_with_gap(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<(rbitcoin_store::scripthash::ShExtentSpan, Vec<Fk>)>, QueryError> {
        let opened = self.read_stable_sh_publish(|q| {
            let Some(span) =
                q.sh_read_latching(|| q.store.scripthash.open_extent_span(scripthash))?
            else {
                return Ok(None);
            };
            let gap = match q.sh_indexed_through_height() {
                Some(indexed) => q.history_gap_after(scripthash, indexed, view.height.0)?.0,
                None => Vec::new(),
            };
            Ok(Some((span, gap)))
        })?;
        let Some((span, gap)) = opened else {
            return Ok(None);
        };
        let durable_max = span.newest_fk().map(|fk| fk.0).unwrap_or(0);
        if gap.iter().any(|fk| fk.0 <= durable_max) {
            return Ok(None);
        }
        Ok(Some((span, gap)))
    }

    /// Emit unspent coins from a sorted slice of `Fk`s. Returns `true` when
    /// `out.len() >= ctx.limit` or (when `stop_past_view`) a height past
    /// `ctx.view_height` is reached.
    fn emit_paged_fk_slice<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        fks: &[Fk],
        stop_past_view: bool,
        is_pool_spent: &mut F,
        out: &mut Vec<ScriptHashUtxo>,
    ) -> Result<bool, QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        let start = match ctx.cursor {
            Some(c) => fks.partition_point(|fk| fk.0 < c.fk.0),
            None => 0,
        };
        for &fk in &fks[start..] {
            if Some(fk) == ctx.genesis || !self.store.strong_tx.is_strong(fk)? {
                continue;
            }
            let Some(h) = self.store.tx_height_get(fk)? else {
                continue;
            };
            if h > ctx.view_height {
                if stop_past_view {
                    return Ok(true);
                }
                continue;
            }
            self.push_paged_unspent(ctx, fk, i64::from(h), is_pool_spent, out)?;
            if out.len() >= ctx.limit {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn emit_paged_fk_slice_desc<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        fks: &[Fk],
        is_pool_spent: &mut F,
        out: &mut Vec<ScriptHashUtxo>,
    ) -> Result<bool, QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        let end = match ctx.cursor {
            Some(c) => fks.partition_point(|fk| fk.0 <= c.fk.0),
            None => fks.len(),
        };
        for &fk in fks[..end].iter().rev() {
            if Some(fk) == ctx.genesis || !self.store.strong_tx.is_strong(fk)? {
                continue;
            }
            let Some(h) = self.store.tx_height_get(fk)? else {
                continue;
            };
            if h > ctx.view_height {
                continue;
            }
            self.push_paged_unspent(ctx, fk, i64::from(h), is_pool_spent, out)?;
            if out.len() >= ctx.limit {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn paged_utxos_from_creates<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        view: &ChainView,
        is_pool_spent: &mut F,
    ) -> Result<Vec<ScriptHashUtxo>, QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        let fks = self.strong_sh_creates(ctx.scripthash, view)?;
        let heights = self.store.tx_height_get_batch(&fks)?;
        let mut rows: Vec<(i64, Fk)> = Vec::new();
        for (fk, h) in fks.into_iter().zip(heights) {
            let Some(h) = h else {
                continue;
            };
            if h > ctx.view_height {
                continue;
            }
            rows.push((i64::from(h), fk));
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.1 .0.cmp(&b.1 .0)));
        if ctx.order == HistoryOrder::NewestFirst {
            let end = match ctx.cursor {
                Some(c) => rows.partition_point(|&(h, fk)| (h, fk.0) <= (c.height, c.fk.0)),
                None => rows.len(),
            };
            let mut out = Vec::with_capacity(ctx.limit.min(end));
            for &(h, fk) in rows[..end].iter().rev() {
                self.push_paged_unspent(ctx, fk, h, is_pool_spent, &mut out)?;
                if out.len() >= ctx.limit {
                    break;
                }
            }
            return Ok(out);
        }
        let start = match ctx.cursor {
            Some(c) => rows.partition_point(|&(h, fk)| (h, fk.0) < (c.height, c.fk.0)),
            None => 0,
        };
        let mut out = Vec::with_capacity(ctx.limit.min(rows.len().saturating_sub(start)));
        for &(h, fk) in &rows[start..] {
            self.push_paged_unspent(ctx, fk, h, is_pool_spent, &mut out)?;
            if out.len() >= ctx.limit {
                break;
            }
        }
        Ok(out)
    }

    fn push_paged_unspent<F>(
        &self,
        ctx: &UtxoPageCtx<'_>,
        fk: Fk,
        height: i64,
        is_pool_spent: &mut F,
        out: &mut Vec<ScriptHashUtxo>,
    ) -> Result<(), QueryError>
    where
        F: FnMut(&[u8; 32], u32) -> bool,
    {
        let (tx, outputs) = self.store.get_tx_meta_and_outputs(fk)?;
        let mut items: Vec<(usize, rbitcoin_store::OutputRecord)> =
            outputs.into_iter().enumerate().collect();
        if ctx.order == HistoryOrder::NewestFirst {
            items.reverse();
        }
        for (vout, output) in items {
            let vout = u32::try_from(vout).unwrap_or(u32::MAX);
            if utxo_cursor_skips_vout(ctx.order, ctx.cursor, fk, vout) {
                continue;
            }
            if !history_script_pays(ctx.scripthash, &output.script) {
                continue;
            }
            if !ctx.skip_spent
                && self.store.has_confirmed_strong_spender_create_at(
                    fk,
                    vout,
                    None,
                    Some(ctx.view_height),
                )?
            {
                continue;
            }
            if is_pool_spent(&tx.txid, vout) {
                continue;
            }
            out.push(ScriptHashUtxo {
                tx_hash: tx.txid,
                tx_pos: vout,
                height,
                value: sats_i64(output.value)?,
                create_tx_fk: fk,
            });
            if out.len() >= ctx.limit {
                break;
            }
        }
        Ok(())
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

    /// Confirmed chain_stats for Esplora address/scripthash routes.
    ///
    /// One expand+spend join (same walk as history / balance / listunspent).
    /// A history key returns the last-page header and does not join.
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
        if self.history_stats_of(scripthash)?.is_some() {
            return self.history_totals_in(scripthash, view);
        }
        let joined = self.sh_join(scripthash, ShJoinNeed::CHAIN_STATS, None, view)?;
        self.chain_stats_from_joined(&joined)
    }

    fn history_stats_of(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<rbitcoin_store::scripthash_pages::ShHistoryStats>, QueryError> {
        self.sh_read_latching(|| self.store.scripthash.history_stats(scripthash))
    }

    /// Create count on a history key: the last-page counter, plus pending
    /// creates. Does not load the newest row. That row may be a spend.
    fn history_create_count(&self, scripthash: &[u8; 32]) -> Result<u32, QueryError> {
        let durable = self.sh_create_count(scripthash)?;
        let pending =
            u32::try_from(self.pending_sh_create_fks(scripthash).len()).unwrap_or(u32::MAX);
        Ok(durable.saturating_add(pending))
    }

    /// Rows a history read may have to walk: the create count.
    ///
    /// A pack does not switch this to `tx_count`. A fallback walk of a packed
    /// key is still admitted on the creates.
    fn history_admit_count(&self, scripthash: &[u8; 32]) -> Result<u32, QueryError> {
        self.history_create_count(scripthash)
    }

    fn history_indexed_covers(&self, view: &ChainView) -> bool {
        self.sh_indexed_through_height()
            .is_some_and(|through| view.height.0 >= through)
    }

    fn history_totals_in(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<ScriptHashChainStats, QueryError> {
        if let Some(stats) = self.history_shortcut(scripthash, view)? {
            return Ok(stats);
        }
        let _admit = self.creates_admit(self.history_admit_count(scripthash)?)?;
        self.history_stats_from_rows(scripthash, view)
    }

    /// Header plus gap when the copied tail is not a replay. `None` leaves
    /// the caller to recompute. This does not admit.
    fn history_shortcut(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<ScriptHashChainStats>, QueryError> {
        let Some(head) =
            self.read_stable_sh_publish(|q| q.history_totals_head(scripthash, view))?
        else {
            return Ok(None);
        };
        let indexed = head.watermark.unwrap_or(view.height.0);
        let (rows, delta) = self.history_gap_after(scripthash, indexed, view.height.0)?;
        if rows.iter().any(|fk| fk.0 <= head.last_fk) {
            return Ok(None);
        }
        let mut stats = rbitcoin_store::scripthash_pages::sh_history_apply(&head.stored, &delta)?;
        let added = u32::try_from(rows.len())
            .map_err(|_| StoreError::Corrupt("scripthash history stat overflow"))?;
        stats.tx_count = head
            .stored
            .tx_count
            .checked_add(added)
            .ok_or(StoreError::Corrupt("scripthash history stat overflow"))?;
        Ok(Some(chain_stats_from_header(&stats)))
    }

    fn history_totals_head(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<HistoryTotalsHead>, QueryError> {
        if !self.history_indexed_covers(view) {
            return Ok(None);
        }
        let stored = self
            .history_stats_of(scripthash)?
            .ok_or(StoreError::Corrupt("invariant: SH history header missing"))?;
        let last_fk = self
            .store
            .scripthash
            .last_create_fk(scripthash)?
            .map(|fk| fk.0)
            .unwrap_or(0);
        Ok(Some(HistoryTotalsHead {
            stored,
            last_fk,
            watermark: self.sh_indexed_through_height(),
        }))
    }

    fn history_stats_from_rows(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<ScriptHashChainStats, QueryError> {
        let items = self.history_confirmed_items(scripthash, view)?;
        let mut stats = ScriptHashChainStats {
            tx_count: u32::try_from(items.len()).unwrap_or(u32::MAX),
            ..ScriptHashChainStats::default()
        };
        for item in &items {
            self.accumulate_history_row(scripthash, item.tx_fk, &mut stats)?;
        }
        Ok(stats)
    }

    fn accumulate_history_row(
        &self,
        scripthash: &[u8; 32],
        fk: Fk,
        stats: &mut ScriptHashChainStats,
    ) -> Result<(), QueryError> {
        let (_tx, outputs) = self.store.get_tx_meta_and_outputs(fk)?;
        for out in &outputs {
            if !history_script_pays(scripthash, &out.script) {
                continue;
            }
            stats.funded_txo_count = stats.funded_txo_count.saturating_add(1);
            stats.funded_txo_sum = stats.funded_txo_sum.saturating_add(sats_i64(out.value)?);
        }
        for (create_fk, vout) in self.tx_prevouts_for_fk(fk)? {
            if create_fk.is_null() {
                continue;
            }
            self.accumulate_history_spend(scripthash, create_fk, vout, stats)?;
        }
        Ok(())
    }

    fn accumulate_history_spend(
        &self,
        scripthash: &[u8; 32],
        create_fk: Fk,
        vout: u32,
        stats: &mut ScriptHashChainStats,
    ) -> Result<(), QueryError> {
        let prevs = self.store.get_tx_outputs_at(create_fk, &[vout])?;
        let Some((_, prev)) = prevs.into_iter().find(|(v, _)| *v == vout) else {
            return Ok(());
        };
        if !history_script_pays(scripthash, &prev.script) {
            return Ok(());
        }
        stats.spent_txo_count = stats.spent_txo_count.saturating_add(1);
        stats.spent_txo_sum = stats.spent_txo_sum.saturating_add(sats_i64(prev.value)?);
        Ok(())
    }

    /// Durable history rows plus rows in blocks the watermark has not applied,
    /// oldest first. The caller has already seen a ver=3 tail.
    fn history_fks_through(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<Fk>, QueryError> {
        self.read_stable_sh_publish(|q| {
            let mut fks = q.sh_create_fks(scripthash)?;
            let Some(indexed) = q.sh_indexed_through_height() else {
                return Ok(fks);
            };
            let (extra, _) = q.history_gap_after(scripthash, indexed, view.height.0)?;
            for fk in extra {
                if let Err(at) = fks.binary_search_by_key(&fk.0, |row| row.0) {
                    fks.insert(at, fk);
                }
            }
            Ok(fks)
        })
    }

    /// Confirmed rows of a history list, in list order. Rows that are not on
    /// the best chain are left out. The caller has already seen a ver=3 tail.
    fn history_confirmed_items(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        let fks = self.history_fks_through(scripthash, view)?;
        let strong = self.history_strong_prefix(&fks, view, None)?;
        self.history_items_of(&strong)
    }

    /// `Some` when `scripthash` is a history key: the page comes from the list.
    /// An unpaged read still takes the create cap. A limited page does not,
    /// and it loads txids only for the rows it returns.
    fn history_page(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<Option<FilteredHistory<ScriptHashHistoryItem>>, QueryError> {
        if self.history_stats_of(scripthash)?.is_none() {
            return Ok(None);
        }
        let _admit = self.history_read_admit(scripthash, filter)?;
        Ok(Some(self.finish_history_page(scripthash, filter, view)?))
    }

    /// Cap an unpaged history read. A limited page skips the cap and takes
    /// the heavy turn when the list is longer than one Esplora page.
    fn history_read_admit(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
    ) -> Result<JoinAdmit, QueryError> {
        let creates = self.history_admit_count(scripthash)?;
        let Some(limit) = filter.limit else {
            return self.creates_admit(creates);
        };
        let over = usize::try_from(creates).map_or(true, |n| Self::longer_than_page(n, limit));
        if over {
            return self.heavy_turn(creates);
        }
        Ok(JoinAdmit {
            heavy: false,
            _turn: None,
        })
    }

    /// The confirmed rows `offset..offset + limit` of a history key in
    /// `filter`'s order, `None` for any other key. The rows before the page
    /// are counted by list page from the nearer end of the list, without
    /// loading a tx. `filter` has a limit and neither cursor nor height window.
    pub fn scripthash_history_offset_in(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        offset: usize,
        view: &ChainView,
    ) -> Result<Option<Vec<ScriptHashHistoryItem>>, QueryError> {
        let Some(limit) = filter.limit else {
            return Ok(None);
        };
        if self.history_stats_of(scripthash)?.is_none() {
            return Ok(None);
        }
        let _admit = self.history_read_admit(scripthash, filter)?;
        let mut fks = match self.seek_offset_fks(scripthash, filter.order, offset, limit, view) {
            // The extent moved under the read: the whole list reads the head again.
            Ok(None) | Err(StoreError::Stale(_)) => {
                let fks = self.history_fks_through(scripthash, view)?;
                let strong = self.history_strong_prefix(&fks, view, None)?;
                strong[offset_window(strong.len(), filter.order, offset, limit)].to_vec()
            }
            Ok(Some(fks)) => fks,
            Err(e) => return Err(e),
        };
        if filter.order == HistoryOrder::NewestFirst {
            fks.reverse();
        }
        Ok(Some(self.history_items_of(&fks)?))
    }

    /// [`Self::scripthash_history_offset_in`] on the extent, in chain order.
    /// `None` when the list is not one extent.
    fn seek_offset_fks(
        &self,
        scripthash: &[u8; 32],
        order: HistoryOrder,
        offset: usize,
        limit: usize,
        view: &ChainView,
    ) -> Result<Option<Vec<Fk>>, QueryError> {
        let Some((span, pending)) = self.open_span_with_gap(scripthash, view)? else {
            return Ok(None);
        };
        let Some(rows) = span.rows() else {
            return Ok(None);
        };
        let rows = rows as usize;
        let durable = self.strong_span_rows(scripthash, &span, rows, view)?;
        let window = offset_window(durable + pending.len(), order, offset, limit);
        let mut fks = Vec::with_capacity(window.len());
        if window.start < durable.min(window.end) {
            let want = window.end.min(durable) - window.start;
            let (mut index, mut skip) =
                self.span_page_of_row(scripthash, &span, rows, window.start)?;
            while fks.len() < want {
                let page = self.read_span_page(scripthash, &span, index)?;
                let room = want - fks.len();
                fks.extend(page.into_iter().skip(skip).take(room));
                skip = 0;
                index += 1;
            }
        }
        let above = |row: usize| row.max(durable) - durable;
        fks.extend_from_slice(&pending[above(window.start)..above(window.end)]);
        Ok(Some(fks))
    }

    /// Rows of the extent on `view`. List order is chain order, so the rows
    /// above the view are its end.
    fn strong_span_rows(
        &self,
        scripthash: &[u8; 32],
        span: &rbitcoin_store::scripthash::ShExtentSpan,
        rows: usize,
        view: &ChainView,
    ) -> Result<usize, QueryError> {
        let mut above = 0usize;
        for index in (0..span.page_count()).rev() {
            let page = self.read_span_page(scripthash, span, index)?;
            let on_view = match page.first() {
                Some(first) if self.confirmed_strong_in(*first, view)? => {
                    self.rows_on_view(&page, view)?
                }
                _ => 0,
            };
            above += page.len() - on_view;
            if on_view > 0 {
                return rows
                    .checked_sub(above)
                    .ok_or(StoreError::Corrupt("scripthash history row count"));
            }
        }
        Ok(0)
    }

    /// How many leading rows of a page are on `view`.
    fn rows_on_view(&self, page: &[Fk], view: &ChainView) -> Result<usize, QueryError> {
        let (mut low, mut high) = (0, page.len());
        while low < high {
            let mid = low + (high - low) / 2;
            if self.confirmed_strong_in(page[mid], view)? {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        Ok(low)
    }

    /// The page that holds list row `row` (0 = oldest) and the row's place on
    /// it, counted from the nearer end.
    fn span_page_of_row(
        &self,
        scripthash: &[u8; 32],
        span: &rbitcoin_store::scripthash::ShExtentSpan,
        rows: usize,
        row: usize,
    ) -> Result<(u32, usize), QueryError> {
        let from_oldest = row < rows / 2;
        let last = span.page_count().saturating_sub(1);
        let mut edge = if from_oldest { 0 } else { rows };
        for i in 0..=last {
            let index = if from_oldest { i } else { last - i };
            let n = self.read_span_page(scripthash, span, index)?.len();
            let start = if from_oldest {
                edge
            } else {
                edge.saturating_sub(n)
            };
            if (start..start + n).contains(&row) {
                return Ok((index, row - start));
            }
            edge = if from_oldest { start + n } else { start };
        }
        Err(StoreError::Corrupt("scripthash history row count"))
    }

    /// A limited page with no height window. `None` when the list is not a
    /// contiguous extent, so the caller reads the whole chain.
    fn seek_limited_history(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<Option<FilteredHistory<ScriptHashHistoryItem>>, QueryError> {
        let Some(limit) = filter.limit else {
            return Ok(None);
        };
        if limit == 0 && filter.after_txid.is_none() {
            return Ok(Some(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: false,
            }));
        }
        if filter.from_height != 0 || filter.to_height.is_some() {
            return Ok(None);
        }
        let opened = self.read_stable_sh_publish(|q| {
            let Some(span) =
                q.sh_read_latching(|| q.store.scripthash.open_extent_span(scripthash))?
            else {
                return Ok(None);
            };
            let gap = match q.sh_indexed_through_height() {
                Some(indexed) => q.history_gap_after(scripthash, indexed, view.height.0)?.0,
                None => Vec::new(),
            };
            Ok(Some((span, gap)))
        })?;
        let Some((span, gap)) = opened else {
            return Ok(None);
        };
        if span.page_count() == 0 {
            return Ok(None);
        }
        let cursor = if filter.after_txid.is_some() {
            let Some(scan) = self.newest_page_scan(filter, view)? else {
                return Ok(Some(FilteredHistory {
                    rows: Vec::new(),
                    cursor_missing: true,
                }));
            };
            scan.after
        } else {
            None
        };
        let mut cache = vec![None; span.page_count() as usize];
        let mut walk = SeekWalk {
            scripthash,
            span: &span,
            view,
            cache: &mut cache,
        };
        let durable_max = span.newest_fk().map(|fk| fk.0).unwrap_or(0);
        // Pending rows at or below the tail are not a suffix. The full list
        // merges them. A pure higher suffix still seeks.
        if gap.iter().any(|fk| fk.0 <= durable_max) {
            return Ok(None);
        }
        let pending = gap;
        let walked = if pending.is_empty() {
            self.seek_span_fks(&mut walk, filter, cursor, limit)
        } else {
            self.seek_span_with_pending(&mut walk, filter, cursor, limit, &pending)
        };
        // The extent was replaced between the span open and a page read.
        // The full list reads the head again. This is not a bad index.
        let (mut fks, cursor_missing) = match walked {
            Err(StoreError::Stale(_)) => return Ok(None),
            other => other?,
        };
        if filter.order == HistoryOrder::NewestFirst {
            fks.reverse();
        }
        Ok(Some(FilteredHistory {
            rows: self.history_items_of(&fks)?,
            cursor_missing,
        }))
    }

    fn seek_span_fks(
        &self,
        walk: &mut SeekWalk<'_>,
        filter: &HistoryFilter,
        cursor: Option<Fk>,
        limit: usize,
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        let Some(cursor) = cursor else {
            let last = walk.span.page_count() - 1;
            let fks = match filter.order {
                HistoryOrder::NewestFirst => self.seek_backward(walk, last, None, limit)?,
                HistoryOrder::HeightAsc => self.seek_forward(walk, 0, None, None, limit)?,
            };
            return Ok((fks, false));
        };
        let (page, exact) = self.seek_cursor_page(walk, cursor)?;
        if !exact && !filter.after_absent_keeps_older {
            return Ok((Vec::new(), true));
        }
        let fks = match filter.order {
            HistoryOrder::NewestFirst => self.seek_backward(walk, page, Some(cursor.0), limit)?,
            HistoryOrder::HeightAsc if exact => {
                self.seek_forward(walk, page, Some(cursor.0), None, limit)?
            }
            HistoryOrder::HeightAsc => self.seek_forward(walk, 0, None, Some(cursor.0), limit)?,
        };
        Ok((fks, !exact))
    }

    /// The page that holds `cursor`, or the page just before a cursor that
    /// falls between pages. The bool is whether that fk is stored.
    fn seek_cursor_page(
        &self,
        walk: &mut SeekWalk<'_>,
        cursor: Fk,
    ) -> Result<(u32, bool), QueryError> {
        let mut lo = 0u32;
        let mut hi = walk.span.page_count() - 1;
        let mut found = 0u32;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let fks = self.span_page(walk, mid)?;
            let Some(first) = fks.first() else {
                return Err(StoreError::Corrupt("scripthash extent page empty"));
            };
            let last = fks[fks.len() - 1].0;
            if cursor.0 < first.0 {
                found = mid;
                if mid == 0 {
                    break;
                }
                hi = mid - 1;
            } else if cursor.0 > last {
                found = mid;
                if mid == hi {
                    break;
                }
                lo = mid + 1;
            } else {
                let exact = fks.binary_search_by_key(&cursor.0, |fk| fk.0).is_ok();
                return Ok((mid, exact));
            }
        }
        Ok((found, false))
    }

    fn span_page(&self, walk: &mut SeekWalk<'_>, index: u32) -> Result<Vec<Fk>, QueryError> {
        if let Some(Some(hit)) = walk.cache.get(index as usize) {
            return Ok(hit.clone());
        }
        let fks = self.read_span_page(walk.scripthash, walk.span, index)?;
        if let Some(slot) = walk.cache.get_mut(index as usize) {
            *slot = Some(fks.clone());
        }
        Ok(fks)
    }

    /// A torn page during an append retries once with the appender held. The
    /// success path reads the page once, so the page-read counter stays on the
    /// real reads.
    fn read_span_page(
        &self,
        scripthash: &[u8; 32],
        span: &rbitcoin_store::scripthash::ShExtentSpan,
        index: u32,
    ) -> Result<Vec<Fk>, QueryError> {
        self.sh_read_latching(|| {
            self.store
                .scripthash
                .extent_span_page(scripthash, span, index)
        })
    }

    /// Limited page when queued blocks add rows newer than the durable list.
    /// `pending` is chain order and strictly above the durable max.
    fn seek_span_with_pending(
        &self,
        walk: &mut SeekWalk<'_>,
        filter: &HistoryFilter,
        cursor: Option<Fk>,
        limit: usize,
        pending: &[Fk],
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        let Some(cursor) = cursor else {
            let fks = match filter.order {
                HistoryOrder::NewestFirst => self.newest_with_pending(walk, limit, pending)?,
                HistoryOrder::HeightAsc => self.oldest_with_pending(walk, limit, pending)?,
            };
            return Ok((fks, false));
        };
        let durable_max = walk.span.newest_fk().map(|fk| fk.0).unwrap_or(0);
        if cursor.0 > durable_max {
            return self.seek_pending_above(walk, filter, cursor, limit, pending);
        }
        self.seek_pending_in_list(walk, filter, cursor, limit, pending)
    }

    /// `cursor` is newer than every durable row. It is either on the pending
    /// suffix or absent from this scripthash.
    fn seek_pending_above(
        &self,
        walk: &mut SeekWalk<'_>,
        filter: &HistoryFilter,
        cursor: Fk,
        limit: usize,
        pending: &[Fk],
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        let on_pending = pending.binary_search_by_key(&cursor.0, |fk| fk.0).is_ok();
        if !on_pending && !filter.after_absent_keeps_older {
            return Ok((Vec::new(), true));
        }
        if on_pending && filter.order == HistoryOrder::HeightAsc {
            let fks = pending
                .iter()
                .copied()
                .filter(|fk| fk.0 > cursor.0)
                .take(limit)
                .collect();
            return Ok((fks, false));
        }
        let older: Vec<Fk> = pending
            .iter()
            .copied()
            .filter(|fk| fk.0 < cursor.0)
            .collect();
        let fks = match filter.order {
            HistoryOrder::NewestFirst => self.newest_with_pending(walk, limit, &older)?,
            HistoryOrder::HeightAsc => self.oldest_with_pending(walk, limit, &older)?,
        };
        Ok((fks, !on_pending))
    }

    /// `cursor` is at or below the durable tail. Pending rows are only a
    /// suffix of an ascending page that starts inside the list.
    fn seek_pending_in_list(
        &self,
        walk: &mut SeekWalk<'_>,
        filter: &HistoryFilter,
        cursor: Fk,
        limit: usize,
        pending: &[Fk],
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        let (page, exact) = self.seek_cursor_page(walk, cursor)?;
        if !exact && !filter.after_absent_keeps_older {
            return Ok((Vec::new(), true));
        }
        if exact && filter.order == HistoryOrder::HeightAsc {
            let mut fks = self.seek_forward(walk, page, Some(cursor.0), None, limit)?;
            if fks.len() < limit {
                let room = limit - fks.len();
                fks.extend(pending.iter().copied().take(room));
            }
            return Ok((fks, false));
        }
        let fks = match filter.order {
            HistoryOrder::NewestFirst => self.seek_backward(walk, page, Some(cursor.0), limit)?,
            HistoryOrder::HeightAsc => self.seek_forward(walk, 0, None, Some(cursor.0), limit)?,
        };
        Ok((fks, !exact))
    }

    /// Newest `limit` rows: the pending suffix first, then the durable tail.
    /// Result is chain order.
    fn newest_with_pending(
        &self,
        walk: &mut SeekWalk<'_>,
        limit: usize,
        pending: &[Fk],
    ) -> Result<Vec<Fk>, QueryError> {
        let tail = pending.len().min(limit);
        let from_pending = &pending[pending.len() - tail..];
        if from_pending.len() == limit {
            return Ok(from_pending.to_vec());
        }
        let last = walk.span.page_count() - 1;
        let mut durable = self.seek_backward(walk, last, None, limit - from_pending.len())?;
        durable.extend_from_slice(from_pending);
        Ok(durable)
    }

    /// Oldest `limit` rows. Pending rows sit after the durable list.
    fn oldest_with_pending(
        &self,
        walk: &mut SeekWalk<'_>,
        limit: usize,
        pending: &[Fk],
    ) -> Result<Vec<Fk>, QueryError> {
        let mut durable = self.seek_forward(walk, 0, None, None, limit)?;
        if durable.len() < limit {
            let room = limit - durable.len();
            durable.extend(pending.iter().copied().take(room));
        }
        Ok(durable)
    }

    /// Strong fks at or before `page`, newest collected then flipped to chain
    /// order. `below` drops that fk and anything newer.
    fn seek_backward(
        &self,
        walk: &mut SeekWalk<'_>,
        page: u32,
        below: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut acc = Vec::new();
        let mut index = page;
        loop {
            let fks = self.span_page(walk, index)?;
            for fk in fks.iter().rev() {
                if below.is_some_and(|cut| fk.0 >= cut) {
                    continue;
                }
                if !self.confirmed_strong_in(*fk, walk.view)? {
                    continue;
                }
                acc.push(*fk);
                if acc.len() == limit {
                    acc.reverse();
                    return Ok(acc);
                }
            }
            if index == 0 {
                break;
            }
            index -= 1;
        }
        acc.reverse();
        Ok(acc)
    }

    /// Strong fks from `page` forward. `after` drops that fk and anything
    /// older. `stop` drops that fk and anything newer.
    fn seek_forward(
        &self,
        walk: &mut SeekWalk<'_>,
        page: u32,
        after: Option<u64>,
        stop: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut acc = Vec::new();
        let mut index = page;
        while index < walk.span.page_count() {
            let fks = self.span_page(walk, index)?;
            for fk in &fks {
                if after.is_some_and(|cut| fk.0 <= cut) {
                    continue;
                }
                if stop.is_some_and(|cut| fk.0 >= cut) {
                    return Ok(acc);
                }
                if !self.confirmed_strong_in(*fk, walk.view)? {
                    continue;
                }
                acc.push(*fk);
                if acc.len() == limit {
                    return Ok(acc);
                }
            }
            index += 1;
        }
        Ok(acc)
    }

    fn finish_history_page(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<FilteredHistory<ScriptHashHistoryItem>, QueryError> {
        if let Some(page) = self.seek_limited_history(scripthash, filter, view)? {
            return Ok(page);
        }
        let mut owned = filter.clone();
        if owned.after_at.is_none() && owned.after_txid.is_some() {
            let Some(scan) = self.newest_page_scan(&owned, view)? else {
                return Ok(FilteredHistory {
                    rows: Vec::new(),
                    cursor_missing: true,
                });
            };
            owned.after_at = scan.after.map(|fk| (i64::from(scan.high), fk));
        }
        let fks = self.history_fks_through(scripthash, view)?;
        let page = self.pick_history_fks(&fks, &owned, view)?;
        Ok(FilteredHistory {
            rows: self.history_items_of(&page.fks)?,
            cursor_missing: page.cursor_missing,
        })
    }

    /// Confirmed fks from the start of `fks`, in list order. `stop` ends the
    /// scan once that many are kept.
    fn history_strong_prefix(
        &self,
        fks: &[Fk],
        view: &ChainView,
        stop: Option<usize>,
    ) -> Result<Vec<Fk>, QueryError> {
        let mut strong = Vec::new();
        for fk in fks {
            if !self.confirmed_strong_in(*fk, view)? {
                continue;
            }
            strong.push(*fk);
            if stop.is_some_and(|n| strong.len() == n) {
                break;
            }
        }
        Ok(strong)
    }

    /// Confirmed fks from the end of `fks`, newest first, at most `stop`.
    fn history_strong_suffix(
        &self,
        fks: &[Fk],
        view: &ChainView,
        stop: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        let mut strong = Vec::new();
        for fk in fks.iter().rev() {
            if !self.confirmed_strong_in(*fk, view)? {
                continue;
            }
            strong.push(*fk);
            if strong.len() == stop {
                break;
            }
        }
        Ok(strong)
    }

    /// The edge of a limited page: list order is chain order, so the page is
    /// a prefix or a suffix of the confirmed rows.
    fn history_edge_fks(
        &self,
        fks: &[Fk],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<Vec<Fk>, QueryError> {
        let Some(limit) = filter.limit else {
            return self.history_strong_prefix(fks, view, None);
        };
        match filter.order {
            HistoryOrder::HeightAsc => self.history_strong_prefix(fks, view, Some(limit)),
            HistoryOrder::NewestFirst => {
                let mut page = self.history_strong_suffix(fks, view, limit)?;
                page.reverse();
                Ok(page)
            }
        }
    }

    /// Confirmed fks inside the filter's height window. No window clones
    /// `fks`. List order stays list order.
    fn history_in_window(&self, fks: &[Fk], filter: &HistoryFilter) -> Result<Vec<Fk>, QueryError> {
        if filter.from_height == 0 && filter.to_height.is_none() {
            return Ok(fks.to_vec());
        }
        let heights = self.tx_heights_checked(fks)?;
        let from = i64::from(filter.from_height);
        let mut out = Vec::new();
        for (fk, height) in fks.iter().zip(heights) {
            let Some(height) = height else {
                return Err(StoreError::Corrupt(
                    "invariant: SH history row missing height",
                ));
            };
            let height = i64::from(height);
            if height < from {
                continue;
            }
            if filter.to_height.is_some_and(|to| height >= to) {
                continue;
            }
            out.push(*fk);
        }
        Ok(out)
    }

    fn pick_history_fks(
        &self,
        fks: &[Fk],
        filter: &HistoryFilter,
        view: &ChainView,
    ) -> Result<HistoryFkPage, QueryError> {
        let oldest = if history_filter_is_edge(filter) {
            self.history_edge_fks(fks, filter, view)?
        } else {
            let strong = self.history_strong_prefix(fks, view, None)?;
            self.history_in_window(&strong, filter)?
        };
        self.cut_history_page(oldest, filter)
    }

    /// `oldest` is chain order. The result is filter order, after the cursor,
    /// truncated to `limit`. The cursor is an fk, so the cut does not load txids.
    fn cut_history_page(
        &self,
        mut oldest: Vec<Fk>,
        filter: &HistoryFilter,
    ) -> Result<HistoryFkPage, QueryError> {
        let mut cursor_missing = false;
        if filter.after_txid.is_some() {
            let (kept, missing) = self.drop_history_cursor(&oldest, filter)?;
            oldest = kept;
            cursor_missing = missing;
        }
        if filter.order == HistoryOrder::NewestFirst {
            oldest.reverse();
        }
        if let Some(limit) = filter.limit {
            oldest.truncate(limit);
        }
        Ok(HistoryFkPage {
            fks: oldest,
            cursor_missing,
        })
    }

    /// `oldest` is increasing fk order. A cursor in the list drops that row
    /// and keeps the side the order still wants. A missing cursor keeps older
    /// rows only when the filter says so.
    fn drop_history_cursor(
        &self,
        oldest: &[Fk],
        filter: &HistoryFilter,
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        let Some((_, cursor)) = filter.after_at else {
            return self.history_cursor_absent(oldest, filter);
        };
        if oldest.binary_search_by_key(&cursor.0, |fk| fk.0).is_err() {
            return self.history_cursor_absent(oldest, filter);
        }
        let kept = match filter.order {
            HistoryOrder::HeightAsc => oldest
                .iter()
                .copied()
                .filter(|fk| fk.0 > cursor.0)
                .collect(),
            HistoryOrder::NewestFirst => oldest
                .iter()
                .copied()
                .filter(|fk| fk.0 < cursor.0)
                .collect(),
        };
        Ok((kept, false))
    }

    /// `after_txid` is not in this list. A merged page may keep older rows.
    /// Fk order is chain order, so an older row has the smaller fk.
    fn history_cursor_absent(
        &self,
        ordered: &[Fk],
        filter: &HistoryFilter,
    ) -> Result<(Vec<Fk>, bool), QueryError> {
        if !filter.after_absent_keeps_older {
            return Ok((Vec::new(), true));
        }
        let Some((_, fk)) = filter.after_at else {
            return Ok((ordered.to_vec(), true));
        };
        let kept = ordered.iter().copied().filter(|row| row.0 < fk.0).collect();
        Ok((kept, true))
    }

    fn history_items_of(&self, fks: &[Fk]) -> Result<Vec<ScriptHashHistoryItem>, QueryError> {
        if fks.is_empty() {
            return Ok(Vec::new());
        }
        let heights = self.tx_heights_checked(fks)?;
        let txids = self.txids_checked(fks)?;
        let mut items = Vec::with_capacity(fks.len());
        for (i, fk) in fks.iter().enumerate() {
            let Some(height) = heights[i] else {
                return Err(StoreError::Corrupt(
                    "invariant: SH history row missing height",
                ));
            };
            items.push(ScriptHashHistoryItem {
                height: i64::from(height),
                txid: txids[i],
                tx_fk: *fk,
                fee: None,
            });
        }
        Ok(items)
    }

    /// Net sats this transaction moved for `scripthash`: outputs it pays,
    /// minus prevouts it spends. Unspendable and electrs-skipped scripts
    /// are not coins.
    fn history_tx_net(&self, scripthash: &[u8; 32], fk: Fk) -> Result<i64, QueryError> {
        let (_tx, outputs) = self.store.get_tx_meta_and_outputs(fk)?;
        let mut net = 0i64;
        for out in &outputs {
            if !history_script_pays(scripthash, &out.script) {
                continue;
            }
            net = net.saturating_add(sats_i64(out.value)?);
        }
        for (create_fk, vout) in self.tx_prevouts_for_fk(fk)? {
            if create_fk.is_null() {
                continue;
            }
            let prevs = self.store.get_tx_outputs_at(create_fk, &[vout])?;
            let Some((_, prev)) = prevs.into_iter().find(|(v, _)| *v == vout) else {
                continue;
            };
            if !history_script_pays(scripthash, &prev.script) {
                continue;
            }
            net = net.saturating_sub(sats_i64(prev.value)?);
        }
        Ok(net)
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
    pub fn scripthash_chain_stats_slot_in(
        &self,
        scripthash: &[u8; 32],
        slot: &mut Option<Arc<ShJoinSlot>>,
        view: &ChainView,
    ) -> Result<ScriptHashChainStats, QueryError> {
        if self.history_stats_of(scripthash)?.is_some() {
            return self.history_totals_in(scripthash, view);
        }
        self.ensure_sh_join_slot_in(scripthash, slot, view)?;
        let Some(recs) = slot.as_ref() else {
            return Ok(ScriptHashChainStats::default());
        };
        self.chain_stats_from_joined(&recs.joined)
    }
}

/// Outpoint cursor for cursor-paginated `/utxo` (#3084).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtxoPageCursor {
    pub txid: [u8; 32],
    pub vout: u32,
}

/// Error from [`Query::scripthash_confirmed_utxos_paged`].
#[derive(Debug)]
pub enum UtxoPageError {
    /// Cursor txid/vout does not exist, is unconfirmed at `view`, or does not
    /// pay this scripthash (HTTP 422).
    UnknownCursor,
    /// Underlying store/query failure.
    Query(QueryError),
}

#[derive(Clone, Copy, Debug)]
struct ResolvedUtxoCursor {
    height: i64,
    fk: Fk,
    vout: u32,
}

struct CkptPublish {
    stamp: rbitcoin_store::scripthash::UtxoCkptStamp,
    tail: Option<Vec<Fk>>,
    stale_page: bool,
    last_fk: u64,
    watermark: Option<u32>,
}

fn sort_utxos_deterministic(out: &mut [ScriptHashUtxo]) {
    out.sort_by(|a, b| {
        a.height
            .cmp(&b.height)
            .then(a.create_tx_fk.0.cmp(&b.create_tx_fk.0))
            .then(a.tx_pos.cmp(&b.tx_pos))
    });
}

#[derive(Copy, Clone)]
struct UtxoPageCtx<'a> {
    scripthash: &'a [u8; 32],
    view_height: u32,
    cursor: Option<ResolvedUtxoCursor>,
    limit: usize,
    order: HistoryOrder,
    skip_spent: bool,
    genesis: Option<Fk>,
}

fn utxo_cursor_skips_vout(
    order: HistoryOrder,
    cursor: Option<ResolvedUtxoCursor>,
    fk: Fk,
    vout: u32,
) -> bool {
    let Some(c) = cursor else {
        return false;
    };
    if fk != c.fk {
        return false;
    }
    match order {
        HistoryOrder::HeightAsc => vout <= c.vout,
        HistoryOrder::NewestFirst => vout >= c.vout,
    }
}

fn merge_ckpt_fks(pack: Vec<Fk>, ckpt_fk: u64, tail: Vec<Fk>, gap: Vec<Fk>) -> Vec<Fk> {
    let mut fks: Vec<Fk> = pack
        .into_iter()
        .filter(|fk| fk.0 <= ckpt_fk)
        .chain(tail)
        .chain(gap)
        .collect();
    fks.sort_by_key(|fk| fk.0);
    fks.dedup_by_key(|fk| fk.0);
    fks
}

struct HistoryTotalsHead {
    stored: rbitcoin_store::scripthash_pages::ShHistoryStats,
    last_fk: u64,
    watermark: Option<u32>,
}

enum ShWalkState {
    Unclassified,
    CreateWaves,
    HistoryLoaded,
    Done,
}

/// The confirmed history of one script as of a pinned view, handed out in
/// `get_history` order (height, then position in the block) one create wave at a time,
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
    decoded_outputs: u64,
    held: BTreeMap<(u32, u64), [u8; 32]>,
    state: ShWalkState,
    history_fks: Vec<Fk>,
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
            decoded_outputs: 0,
            held: BTreeMap::new(),
            state: ShWalkState::Unclassified,
            history_fks: Vec::new(),
        }
    }

    /// The next rows in order (possibly none yet), or `None` once every row
    /// was handed out.
    pub fn next_rows(
        &mut self,
        q: &Query,
    ) -> Result<Option<Vec<ScriptHashHistoryItem>>, QueryError> {
        match self.state {
            ShWalkState::Done => return Ok(None),
            ShWalkState::HistoryLoaded => return self.next_history_rows(q),
            ShWalkState::Unclassified => {
                if q.history_stats_of(&self.scripthash)?.is_some() {
                    return self.next_history_rows(q);
                }
                self.state = ShWalkState::CreateWaves;
            }
            ShWalkState::CreateWaves => {}
        }
        let mut scan = ShWaveScan::uncapped_heavy(q, &self.scripthash, &self.view)?;
        if self.creates.is_none() {
            self.creates = Some(Self::creates_by_height(q, &self.scripthash, &self.view)?);
        }
        let (fks, end, frontier) = {
            let creates = self.creates.as_ref().expect("populated above");
            let end = self.next.saturating_add(self.wave).min(creates.len());
            let fks: Vec<Fk> = creates[self.next..end].iter().map(|(_, fk)| *fk).collect();
            let frontier = creates.get(end).map(|(h, _)| *h);
            (fks, end, frontier)
        };
        let heavy = q.heavy_sh_creates();
        let mut step_n_out = 0u64;
        if heavy > 0 && !scan.heavy_held() {
            for chunk in fks.chunks(SH_JOIN_WAVE) {
                let locs = q.store.tx_create_loc_range_batch(chunk)?;
                for loc in locs {
                    let n_out = loc.map_or(1, |l| u64::from(l.n_out));
                    step_n_out = step_n_out.saturating_add(n_out);
                }
            }
            if self.decoded_outputs.saturating_add(step_n_out) > u64::from(heavy) {
                scan.escalate_heavy()?;
            }
        }
        self.decoded_outputs = self.decoded_outputs.saturating_add(step_n_out);
        self.next = end;
        // One step's creates decode in output-bounded waves: a wave holds at
        // most the wave budget of decoded outputs, except a create with more
        // outputs than the budget, which the walk does not refuse and decodes
        // alone.
        for rec in scan.join_creates(&fks, ShJoinNeed::HISTORY)? {
            self.held.insert(
                (rec.out.create_height, rec.out.create_tx_fk.0),
                rec.out.txid,
            );
            for sp in rec.spenders {
                self.held.insert((sp.height, sp.fk.0), sp.txid);
            }
        }
        if !self.view.still_live(q)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        let rows = match frontier {
            Some(frontier) => {
                let later = self.held.split_off(&(frontier, 0));
                std::mem::replace(&mut self.held, later)
            }
            None => {
                self.state = ShWalkState::Done;
                std::mem::take(&mut self.held)
            }
        };
        Ok(Some(
            rows.into_iter()
                .map(|((height, fk), txid)| ScriptHashHistoryItem {
                    height: i64::from(height),
                    txid,
                    tx_fk: Fk(fk),
                    fee: None,
                })
                .collect(),
        ))
    }

    fn next_history_rows(
        &mut self,
        q: &Query,
    ) -> Result<Option<Vec<ScriptHashHistoryItem>>, QueryError> {
        let _admit = q.heavy_turn(q.history_admit_count(&self.scripthash)?)?;
        if matches!(self.state, ShWalkState::Unclassified) {
            let fks = q.history_fks_through(&self.scripthash, &self.view)?;
            self.history_fks = q.history_strong_prefix(&fks, &self.view, None)?;
            self.state = ShWalkState::HistoryLoaded;
        }
        if self.next >= self.history_fks.len() {
            if !self.view.still_live(q)? {
                return Err(StoreError::Stale("chain view moved"));
            }
            self.state = ShWalkState::Done;
            return Ok(None);
        }
        let end = self
            .next
            .saturating_add(self.wave)
            .min(self.history_fks.len());
        let rows = q.history_items_of(&self.history_fks[self.next..end])?;
        self.next = end;
        if self.next >= self.history_fks.len() {
            self.state = ShWalkState::Done;
        }
        if !self.view.still_live(q)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        Ok(Some(rows))
    }

    fn creates_by_height(
        q: &Query,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<Vec<(u32, Fk)>, QueryError> {
        let fks = q.strong_sh_creates(scripthash, view)?;
        let heights = q.tx_heights_checked(&fks)?;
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
