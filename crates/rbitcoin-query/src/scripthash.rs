//! Electrum scripthash history / balance / UTXO.
//!
//! Index rows are create_tx_fk only ([`ScriptHashRecord`]). Expand to
//! [`ScriptHashOutpoint`] by loading Class A outputs and matching SHA256(spk).
//! Spentness/heights from spends + Class C.

use super::*;
use rbitcoin_store::{output_flags, script_hash, spent_abs, IdxBodyMode, SpendSlotRun};
use std::collections::BTreeMap;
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
    #[cfg(debug_assertions)]
    static OFFSET_WALK_CHUNK_SET: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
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
/// refuse scripts the cap admits. This is the entry bound of the spend
/// index's unpaged answers
/// ([`crate::sh_spend_reader::sh_spend_reader_max_entries`]), so an answer
/// is held to the same number of outputs whichever path serves it.
/// `cap` 0 has no bound.
pub fn sh_outputs_bound(cap: u32) -> u64 {
    crate::sh_spend_reader::sh_spend_reader_max_entries(cap)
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
/// beyond the first of each transaction, passes [`sh_outputs_bound`] of
/// `cap`. Every row of a newest page pays the script or spends from it at least once,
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
    /// An unpaged read of a script above the cap whose spenders the spend
    /// index lists: refuse past `max_entries` outputs and list entries
    /// ([`crate::sh_spend_reader::sh_spend_reader_max_entries`]), and
    /// escalate to the heavy turn once the list entries plus accumulated
    /// decoded `n_out` pass `--heavy-sh-creates`.
    Reader { max_entries: u64 },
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

    /// An unpaged read `reader` serves. The reader holds the heavy turn it
    /// took for its entries, so the scan has no admit of its own. Both
    /// counts start at the list entries the reader found.
    fn for_reader(
        q: &'q Query,
        scripthash: &[u8; 32],
        view: &'q ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Self {
        Self {
            q,
            scripthash: *scripthash,
            view,
            budget: WaveBudget::Reader {
                max_entries: crate::sh_spend_reader::sh_spend_reader_entry_limit(
                    q.max_sh_creates(),
                ),
            },
            heavy_held: reader.heavy_held(),
            decoded_outputs: reader.listed,
            outputs: reader.listed,
            extra: 0,
            _admit: None,
        }
    }

    /// The body decode of a page whose rows are already chosen
    /// ([`WaveBudget::ShortPage`]). `heavy_held`: the caller holds the heavy
    /// turn for the whole page. `decoded`: the outputs the page decoded
    /// before.
    fn page_rows(
        q: &'q Query,
        scripthash: &[u8; 32],
        view: &'q ChainView,
        heavy_held: bool,
        decoded: u64,
    ) -> Self {
        Self {
            q,
            scripthash: *scripthash,
            view,
            budget: WaveBudget::ShortPage,
            heavy_held,
            decoded_outputs: decoded,
            outputs: 0,
            extra: 0,
            _admit: None,
        }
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
            WaveBudget::Reader { max_entries } => {
                self.outputs.saturating_add(wave_n_out) > max_entries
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
            WaveBudget::Counted | WaveBudget::Reader { .. } => {
                self.outputs = self
                    .outputs
                    .saturating_add(u64::try_from(wave.len()).unwrap_or(u64::MAX));
                if let WaveBudget::Reader { max_entries } = self.budget {
                    if self.outputs > max_entries {
                        rbitcoin_log::debug!(
                            Query,
                            "sh-spend-index: reader stopped outputs={} bound={max_entries}",
                            self.outputs
                        );
                        return Err(StoreError::ShSpendUnavailable(
                            rbitcoin_store::error::ShSpendRefusal::PageBudget,
                        ));
                    }
                } else {
                    let cap = self.q.sh_decode_cap();
                    if self.outputs > sh_outputs_bound(cap) {
                        return Err(StoreError::ShOutputsCap {
                            outputs: u32::try_from(self.outputs).unwrap_or(u32::MAX),
                            cap,
                        });
                    }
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
            WaveBudget::UncappedHeavy => 0,
            _ => self.q.sh_decode_cap(),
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
                Ok(true)
            },
        )?;
        Ok(creates)
    }

    /// Decode `fks` and add the vout and coin value of each output paying
    /// the script to `matched`, per transaction.
    fn page_outputs(
        &mut self,
        fks: &[Fk],
        matched: &mut HashMap<Fk, Vec<(u32, i64)>>,
    ) -> Result<(), QueryError> {
        let need = ShJoinNeed {
            create_identity: false,
            spender_identity: false,
        };
        for out in self.decode_outputs(fks, need)? {
            matched
                .entry(out.create_tx_fk)
                .or_default()
                .push((out.vout, out.coin_value()));
        }
        Ok(())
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
    /// Lowest height a height-ascending page without a cursor starts at.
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

/// `fks`, ascending, up to below `end`.
fn below_fk(mut fks: Vec<Fk>, end: u64) -> Vec<Fk> {
    fks.truncate(fks.partition_point(|f| f.0 < end));
    fks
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
#[cfg(debug_assertions)]
#[doc(hidden)]
#[must_use]
pub struct OffsetWalkChunk {
    was: Option<usize>,
    _thread: std::marker::PhantomData<*const ()>,
}

#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn set_offset_walk_chunk(n: usize) -> OffsetWalkChunk {
    OffsetWalkChunk {
        was: OFFSET_WALK_CHUNK_SET.with(|c| c.replace(Some(n.max(1)))),
        _thread: std::marker::PhantomData,
    }
}

#[cfg(debug_assertions)]
impl Drop for OffsetWalkChunk {
    fn drop(&mut self) {
        OFFSET_WALK_CHUNK_SET.with(|c| c.set(self.was));
    }
}

fn offset_walk_chunk() -> usize {
    #[cfg(debug_assertions)]
    if let Some(n) = OFFSET_WALK_CHUNK_SET.with(std::cell::Cell::get) {
        return n;
    }
    OFFSET_WALK_CHUNK
}

/// Rows an offset walk looks up between two checks of its budget.
const OFFSET_WALK_ROWS: usize = 256;

/// One list walked by fk from its newest end, or with `asc` its oldest.
struct FkWalk {
    asc: bool,
    /// Fks read and not yet taken, in walking order.
    buf: std::collections::VecDeque<Fk>,
    /// The next read's bound: below it from the newest end, from it from
    /// the oldest.
    bound: u64,
    done: bool,
}

impl FkWalk {
    /// A walk whose first read starts at fk `bound` (`asc`) or below it.
    fn from(asc: bool, bound: u64) -> Self {
        Self {
            asc,
            buf: std::collections::VecDeque::new(),
            bound,
            done: false,
        }
    }

    /// Whether the next fk is known: one is read, or the list has ended.
    fn ready(&self) -> bool {
        self.done || !self.buf.is_empty()
    }

    /// Read the next fks when none are left: fewer than asked means the
    /// list ends there.
    fn fill(&mut self, read: &mut RangeRead<'_>) -> Result<(), QueryError> {
        if self.ready() {
            return Ok(());
        }
        let n = offset_walk_chunk();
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
    fn next_of(a: &mut Self, b: &mut Self) -> Option<Fk> {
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

/// The rows of [`Query::reader_offset_start`]'s walk at one height, or at
/// mixed heights, which it meets in any order.
#[derive(Default)]
struct HeightRun {
    low: u32,
    high: u32,
    rows: BTreeMap<u32, usize>,
}

impl HeightRun {
    /// The height with row `offset`, `passed` rows being before this run,
    /// and how many rows of that height come before it. `None` when the run
    /// ends before that row: `passed` then counts its rows too.
    fn holding(&self, offset: usize, passed: &mut usize, asc: bool) -> Option<(u32, usize)> {
        let mut heights: Vec<(u32, usize)> = self.rows.iter().map(|(h, n)| (*h, *n)).collect();
        if !asc {
            heights.reverse();
        }
        for (h, n) in heights {
            if *passed + n > offset {
                return Some((h, offset - *passed));
            }
            *passed += n;
        }
        None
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
            after_at: None,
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
            after_at: None,
            offset: 0,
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
        self.expand_create_fks_wave_inner(scripthash, fks, need, &mut |_| Ok(()))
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
        let (epoch, tagger) = self.sh_slot_tagger()?;
        let tags = tagger.tags(scripthash);
        let mut near = |sh: &[u8; 32]| {
            if tagger.matches(&tags, sh)
                && !siblings.contains(sh)
                && self.sh_same_head_word(scripthash, sh)?
            {
                siblings.push(*sh);
            }
            Ok(())
        };
        let out = self.expand_create_fks_wave_inner(scripthash, fks, need, &mut near)?;
        self.sh_epoch_holds(epoch)?;
        Ok(out)
    }

    /// `other` sees every output script of the creates that is not
    /// `scripthash`'s.
    fn expand_create_fks_wave_inner(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        other: &mut dyn FnMut(&[u8; 32]) -> Result<(), QueryError>,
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
                let sh = script_hash(&o.script);
                if sh != *scripthash {
                    other(&sh)?;
                    continue;
                }
                if electrs_skips_script(&o.script) {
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
        let reader = if paging {
            None
        } else {
            self.unpaged_join_reader(scripthash, view)?
        };
        let mut scan = match &reader {
            _ if paging => None,
            Some(reader) => Some(ShWaveScan::for_reader(self, scripthash, view, reader)),
            None => Some(ShWaveScan::admit(self, scripthash, view)?),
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
        Ok(out)
    }

    /// The spend-index reader for an unpaged join the cap would refuse:
    /// this thread holds [`crate::sh_spend_reader::ShSpendReaderAllowed`],
    /// the spend slots are kept, and the reader takes the script
    /// ([`Self::sh_spend_reader_or_miss`], which holds the heavy turn). `None`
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
    /// [`Self::join_spends_wave`]. Logs the reads at DEBUG.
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
            for (parent, vout) in self.tx_prevouts_connected(spender, view.height.0)? {
                if let Some(&i) = at.get(&(parent, vout)) {
                    per_out[i].push(spender);
                }
            }
        }
        let joined = self.joined_from_spenders(creates, per_out, need)?;
        let reads = rbitcoin_store::read_count::now().since(r0);
        rbitcoin_log::debug!(
            Query,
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
    /// [`Self::sh_join_wave_budget`] outputs, and run `wave` on each with the
    /// wave's total `n_out`. A create's `n_out` is read from `create.loc`
    /// metadata without decoding the body; a create whose `n_out` alone exceeds the budget is a wave of
    /// its own (its whole output body decodes at once). `inspect` runs per
    /// create before its wave is decoded. `false` from `wave` ends the walk.
    pub(crate) fn for_each_create_wave(
        &self,
        fks: &[Fk],
        mut inspect: impl FnMut(u64) -> Result<(), QueryError>,
        mut wave: impl FnMut(&[Fk], u64) -> Result<bool, QueryError>,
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
                    if !wave(&chunk[start..i], decoded)? {
                        return Ok(());
                    }
                    start = i;
                    decoded = 0;
                }
                decoded = decoded.saturating_add(n_out);
            }
            if !wave(&chunk[start..], decoded)? {
                break;
            }
        }
        Ok(())
    }

    /// Expand `fks` in the waves of [`Self::for_each_create_wave`] and hand
    /// each wave's outputs to `on_wave`, keeping none: a fold that consumes
    /// the outputs as they come holds one wave of them, not every output of
    /// `fks`. `false` from `on_wave` decodes no further wave.
    pub(crate) fn for_each_expanded_wave(
        &self,
        scripthash: &[u8; 32],
        fks: &[Fk],
        need: ShJoinNeed,
        mut on_wave: impl FnMut(Vec<ScriptHashOutpoint>) -> Result<bool, QueryError>,
    ) -> Result<(), QueryError> {
        self.for_each_create_wave(
            fks,
            |_| Ok(()),
            |chunk, _n_out| on_wave(self.expand_create_fks_wave(scripthash, chunk, need)?),
        )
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
        sort_listunspent(&mut out);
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
        let mut scan = ShWaveScan::page_rows(self, scripthash, view, false, 0);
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
        let per_out = self.join_spends_wave_fks(creates, &abs_at, &metas, view)?;
        self.joined_from_spenders(creates, per_out, need)
    }

    /// `creates` with `per_out[i]` as the best-chain spenders of output
    /// `i`, and their identity when `need` asks for it.
    fn joined_from_spenders(
        &self,
        creates: &[ScriptHashOutpoint],
        mut per_out: Vec<Vec<Fk>>,
        need: ShJoinNeed,
    ) -> Result<Vec<ShJoinedOut>, QueryError> {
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
    /// more than [`ESPLORA_PAGE_ROWS`] here: a request's `limit` and
    /// `offset` do not lift the cap or skip the heavy turn.
    fn longer_than_page(creates: usize, k: usize) -> bool {
        creates > k.min(ESPLORA_PAGE_ROWS)
    }

    /// The list of `creates` is no longer than `filter`'s page.
    fn within_page(creates: u32, filter: &HistoryFilter) -> bool {
        filter
            .limit
            .is_some_and(|k| !Self::longer_than_page(creates as usize, k))
    }

    /// An oldest-first page of a script above `--max-sh-creates` from the
    /// spend index when the script's history is complete, else the refusal a
    /// newest-first page answers ([`Self::reader_limited_page`]).
    /// A page with a height window above the cap is refused with
    /// [`StoreError::ShCreatesCap`]; no Esplora route builds one. `None`
    /// leaves a page whose script is at or below the cap, or no longer than
    /// the page, to the paged join.
    fn oldest_limited_summaries(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
        values: bool,
    ) -> Result<Option<FilteredHistory<ScriptHashTxSummary>>, QueryError> {
        let Some(k) = filter.limit else {
            return Ok(None);
        };
        if filter.order != HistoryOrder::HeightAsc
            || !crate::sh_spend_reader::sh_spend_reader_allowed()
        {
            return Ok(None);
        }
        let creates = self.scripthash_create_count(scripthash)?;
        if !self.sh_creates_over_cap(creates) || !Self::longer_than_page(creates as usize, k) {
            return Ok(None);
        }
        if filter.from_height > 0 || filter.to_height.is_some() {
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
        self.reader_limited_page(scripthash, filter, view, scan, creates, values)
            .map(Some)
    }

    /// The page of `filter` for a script with `creates` above the cap, from
    /// the spend index ([`Self::sh_spend_reader_or_refusal`]), after a cursor
    /// that is not this script's history is reported missing. The
    /// multi-script pages, which keep rows older than an absent cursor, do
    /// not read the index. One page budget holds for the check and the page.
    /// Without `values` the rows' values are 0 and nothing is read for them.
    fn reader_limited_page(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
        scan: NewestPageScan,
        creates: u32,
        values: bool,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let start = rbitcoin_store::read_count::now();
        if self.cursor_foreign(scripthash, filter, creates, start)? {
            return Ok(FilteredHistory {
                rows: Vec::new(),
                cursor_missing: true,
            });
        }
        let mut reader = self.sh_spend_reader_or_refusal(scripthash, creates, view)?;
        reader.budget.start = start;
        reader.values = values;
        self.reader_offset_page(scripthash, filter, view, scan, &reader)
    }

    /// The page's cursor neither pays the script nor spends one of its
    /// outputs; false without a cursor. Checked from
    /// the cursor's own outputs and inputs, so it answers before the script's
    /// lists are read, also while the index builds. The page is of a script
    /// with `creates` above the cap, which only the reader serves: where no
    /// reader does, the create cap answers and nothing is read. The reads
    /// hold the heavy turn and count against the page's budget from `start`,
    /// and end at the first spent output that pays the script.
    fn cursor_foreign(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        creates: u32,
        start: rbitcoin_store::read_count::ReadCount,
    ) -> Result<bool, QueryError> {
        let Some(txid) = filter.after_txid else {
            return Ok(false);
        };
        if self.sh_spend_reader_unused() {
            return Err(StoreError::ShCreatesCap {
                creates,
                cap: self.max_sh_creates(),
            });
        }
        let Some((fk, _)) = self.store.get_fk_by_txid_tip_height(&txid)? else {
            return Ok(true);
        };
        let _turn = self.heavy_turn(creates)?;
        let budget = crate::sh_spend_reader::ShSpendReadBudget {
            start,
            limit: crate::sh_spend_reader::sh_spend_reader_page_limit(self.max_sh_creates()),
        };
        // One read of its output row, which a block's size bounds, hashed in
        // place: its output count needs no cap here.
        let mut pays = false;
        self.store
            .txs
            .for_each_script_hashes_in_fk_span(fk.0, fk.0, |_, sh| {
                pays |= sh == *scripthash;
                Ok(())
            })?;
        if pays {
            return Ok(false);
        }
        for spent in self.tx_prevouts_for_fk(fk)?.chunks(ESPLORA_PAGE_ROWS) {
            let spent = spent.iter().copied();
            if !self.spent_of_script(scripthash, spent, &budget)?.is_empty() {
                return Ok(false);
            }
        }
        budget.check()?;
        Ok(true)
    }

    /// The outputs of `spent` (parent, vout) that pay `scripthash`, with
    /// their values. Each parent is read at its spent outputs only, however
    /// many others it has; `budget` is checked before each.
    fn spent_of_script(
        &self,
        scripthash: &[u8; 32],
        spent: impl IntoIterator<Item = (Fk, u32)>,
        budget: &crate::sh_spend_reader::ShSpendReadBudget,
    ) -> Result<HashMap<(Fk, u32), i64>, QueryError> {
        let mut parents: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        for (parent, vout) in spent {
            if !parent.is_null() {
                parents.entry(parent.0).or_default().push(vout);
            }
        }
        let mut paying = HashMap::new();
        for (parent, mut vouts) in parents {
            budget.check()?;
            vouts.sort_unstable();
            vouts.dedup();
            for (vout, out) in self.tx_outputs_at_fk(Fk(parent), &vouts)? {
                if script_hash(&out.script) == *scripthash {
                    paying.insert((Fk(parent), vout), out.value as i64);
                }
            }
        }
        Ok(paying)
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
                after: None,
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
            after: Some(fk),
            low: 0,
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
                if query.sh_script_skipped(scripthash, fk)? == Some(true) {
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
    /// creates. Every output of a scripthash has the same script. `None` when
    /// no output of `fk` pays it: a create of another script on its list.
    ///
    /// A create past [`sh_outputs_bound`] is not decoded to find out and
    /// answers `None` too. A read then counts the script as indexed: the one
    /// that reaches the create refuses it, and [`Self::expand_create_fks_wave`] leaves out a skipped script.
    fn sh_script_skipped(&self, scripthash: &[u8; 32], fk: Fk) -> Result<Option<bool>, QueryError> {
        let n_out = match self.store.tx_create_loc_range_batch(&[fk])?.first() {
            Some(Some(loc)) => u64::from(loc.n_out),
            _ => 1,
        };
        if refuse_tx_outputs_past(n_out, self.sh_decode_cap()).is_err() {
            return Ok(None);
        }
        if let Some((_, skipped)) = LAST_SCRIPT_KIND.get().filter(|(sh, _)| sh == scripthash) {
            return Ok(Some(skipped));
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
            .map(|o| electrs_skips_script(&o.script));
        if let Some(skipped) = skipped {
            LAST_SCRIPT_KIND.set(Some((*scripthash, skipped)));
        }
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

    /// At least `n` of the newest durable and pending creates below fk `hi`,
    /// oldest first, or every one below `hi` when there are fewer, from one
    /// even `publish_seq`, before the chain check. The durable list is read
    /// from the page that holds `hi`.
    fn stable_sh_create_fks_before(
        &self,
        scripthash: &[u8; 32],
        hi: u64,
        n: usize,
        check: rbitcoin_store::scripthash_range::WalkCheck<'_>,
    ) -> Result<Vec<Fk>, QueryError> {
        self.read_stable_sh_publish(|query| {
            let durable = query.sh_create_fks_before(scripthash, hi, n, check)?;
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
        check: rbitcoin_store::scripthash_range::WalkCheck<'_>,
    ) -> Result<Vec<Fk>, QueryError> {
        self.read_stable_sh_publish(|query| {
            let durable = query.sh_create_fks_from(scripthash, lo, n, check)?;
            let pending: Vec<Fk> = query
                .pending_sh_create_fks(scripthash)
                .into_iter()
                .filter(|f| f.0 >= lo)
                .collect();
            Ok(merge_from(n, vec![(durable, false), (pending, true)]))
        })
    }

    /// [`Self::stable_sh_create_fks_from`] (`asc`) or
    /// [`Self::stable_sh_create_fks_before`] `bound` under the budget of
    /// `reader`, without the creates of another script on the same list: on a
    /// shared one ([`Self::sh_shares_create_list`]) each window is expanded,
    /// and the read goes on until `n` creates pay `scripthash`, the list ends
    /// or, going up, reaches fk `end`. The budget is checked within and after
    /// each list read and after each decode wave. The decode is bounded as
    /// the one of the page's rows is: a create past `--max-sh-creates`
    /// outputs is refused before it is decoded, whichever script it pays,
    /// and the outputs count toward the page's heavy turn.
    fn reader_create_fks(
        &self,
        scripthash: &[u8; 32],
        reader: &crate::sh_spend_reader::ShSpendReader,
        asc: bool,
        bound: u64,
        end: u64,
        n: usize,
    ) -> Result<Vec<Fk>, QueryError> {
        let check = || reader.budget.check();
        let mut own: Vec<Fk> = Vec::new();
        let mut at = bound;
        loop {
            let window = if asc {
                self.stable_sh_create_fks_from(scripthash, at, n, &check)?
            } else {
                self.stable_sh_create_fks_before(scripthash, at, n, &check)?
            };
            check()?;
            let listed = window.len();
            let window = below_fk(window, end);
            let more = listed >= n && window.len() == listed;
            if !reader.shared {
                return Ok(window);
            }
            let mut paying: Vec<Fk> = Vec::new();
            let decode_cap = self.sh_decode_cap();
            self.for_each_create_wave(
                &window,
                |n_out| refuse_tx_outputs_past(n_out, decode_cap),
                |chunk, wave_n_out| {
                    reader.count_decoded(self, wave_n_out)?;
                    let outs =
                        self.expand_create_fks_wave(scripthash, chunk, ShJoinNeed::BALANCE)?;
                    paying.extend(outs.iter().map(|o| o.create_tx_fk));
                    check()?;
                    Ok(true)
                },
            )?;
            paying.dedup();
            let next = if asc {
                own.extend(paying);
                window.last().map(|f| f.0.saturating_add(1))
            } else {
                paying.append(&mut own);
                own = paying;
                window.first().map(|f| f.0)
            };
            match next {
                Some(next) if more && own.len() < n => at = next,
                _ => return Ok(own),
            }
        }
    }

    /// The lowest create fk at or above `height` on the best chain, `None`
    /// above the tip.
    ///
    /// Fks ascend with height there, so it is the first fk of the block at
    /// `height`, and every create below `height` has a lower one. Class A
    /// gives a block's creates their fks when it archives the block, its
    /// parent already archived, and the ranges of a wave ascend
    /// (`debug_assert_header_ranges_ascend` in `archive.rs`). A block a reorg
    /// takes out and later reconnects keeps its fks (`Appended::contains` in
    /// `confirm_run/write.rs`), and the same tx in another block takes new
    /// ones.
    ///
    /// The exception is a block whose damaged body was dropped and stored
    /// again (`clear_archived_body`) under blocks that kept theirs: its fks
    /// are above theirs. Inside such heights
    /// ([`rbitcoin_store::height_fence::MixedHeights`]) this is the lowest fk
    /// of them all, and creates of the lower ones can be above it.
    ///
    /// Creates of blocks off the best chain sit between and are left to the
    /// strong-chain check. A view a reorg took out meanwhile fails the page's
    /// `still_live` check.
    pub(crate) fn height_first_fk(&self, height: u32) -> Result<Option<u64>, QueryError> {
        if let Some(mixed) = self.store.mixed_heights_at(height) {
            return Ok(Some(mixed.first_fk));
        }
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

    /// A fk range that holds the best-chain transactions at heights `low` to
    /// `high` ([`Self::height_first_fk`]): `u64::MAX` ends it at the tip. It
    /// holds other heights only when `low` or `high` is among mixed ones.
    /// Every walk over a script's lists for a view takes both ends from
    /// here, so it neither starts at entries above the view nor goes on to
    /// them.
    pub(crate) fn height_fk_range(
        &self,
        low: u32,
        high: u32,
    ) -> Result<std::ops::Range<u64>, QueryError> {
        let start = match low {
            0 => 0,
            h => self
                .height_first_fk(h)?
                .ok_or(StoreError::Stale("chain view moved"))?,
        };
        let high = self.store.mixed_heights_at(high).map_or(high, |m| m.high);
        let end = match high.checked_add(1) {
            Some(h) => self.height_first_fk(h)?.unwrap_or(u64::MAX),
            None => u64::MAX,
        };
        Ok(start..end)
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
        let mut counted: Vec<u32> = Vec::new();
        let mut stop: Option<u64> = None;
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
                if strict && h >= high {
                    continue;
                }
                counted.push(h);
            }
            if chunk.len() < NEWEST_TAIL_CHUNK {
                break;
            }
            if stop.is_none() && k > 0 {
                if let Some(low) = counted.iter().take(k).min().filter(|_| counted.len() >= k) {
                    stop = Some(self.height_fk_range(*low, *low)?.start);
                }
            }
            if stop.is_some_and(|stop| hi <= stop) {
                break;
            }
        }
        counted.sort_unstable_by(|a, b| b.cmp(a));
        let Some(low) = k.checked_sub(1).and_then(|i| counted.get(i).copied()) else {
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
        let mut counted: Vec<u32> = Vec::new();
        let mut stop: Option<u64> = None;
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
                if strict && h <= low {
                    continue;
                }
                counted.push(h);
            }
            if chunk.len() < NEWEST_TAIL_CHUNK {
                break;
            }
            if stop.is_none() && k > 0 {
                if let Some(high) = counted.iter().take(k).max().filter(|_| counted.len() >= k) {
                    stop = Some(self.height_fk_range(*high, *high)?.end);
                }
            }
            if stop.is_some_and(|stop| lo >= stop) {
                break;
            }
        }
        counted.sort_unstable();
        let Some(high) = k.checked_sub(1).and_then(|i| counted.get(i).copied()) else {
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
        values: bool,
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
        // posting list is loaded. Above the cap the page comes from the
        // spend index. The reader walks to an offset; the create walk below
        // widens its window by the rows the offset skips.
        let creates = self.scripthash_create_count(scripthash)?;
        let k_skip = k.saturating_add(filter.offset);
        let over = |n: usize| Self::longer_than_page(n, k_skip);
        if self.sh_creates_over_cap(creates) && over(creates as usize) {
            return self.reader_limited_page(scripthash, filter, view, scan_plan, creates, values);
        }
        let k = k_skip;
        let mut scan =
            ShWaveScan::admit_if_over(self, scripthash, view, creates, over(creates as usize))?;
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
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let k = filter.limit.unwrap_or(usize::MAX);
        if filter.offset == 0 {
            return self.reader_page(scripthash, filter, view, &scan, k, reader);
        }
        let asc = filter.order == HistoryOrder::HeightAsc;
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
                after: None,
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
    /// the spend lists are walked together in fk order from the newest end
    /// or with `asc` from the oldest. That is height order for strong txs,
    /// except among mixed heights ([`Self::height_first_fk`]), whose rows are
    /// counted together. Heights and strong bits are resident, so the walk
    /// reads only the lists, under the reader's budget.
    fn reader_offset_start(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
        offset: usize,
        asc: bool,
    ) -> Result<Option<(u32, usize)>, QueryError> {
        let genesis = self.genesis_coinbase_fk()?;
        let fks = self.height_fk_range(0, view.height.0)?;
        let bound = if asc { fks.start } else { fks.end };
        let mut creates = FkWalk::from(asc, bound);
        let mut spenders = FkWalk::from(asc, bound);
        let mut passed = 0usize;
        let mut run_heights = HeightRun::default();
        loop {
            reader.budget.check()?;
            creates
                .fill(&mut |b, n| self.reader_create_fks(scripthash, reader, asc, b, fks.end, n))?;
            spenders.fill(&mut |b, n| {
                if asc {
                    self.sh_spend_spenders_from(reader, b, n)
                        .map(|read| below_fk(read, fks.end))
                } else {
                    self.sh_spend_spenders_before(reader, b, n)
                }
            })?;
            let mut run = Vec::new();
            while run.len() < OFFSET_WALK_ROWS && creates.ready() && spenders.ready() {
                match FkWalk::next_of(&mut creates, &mut spenders) {
                    Some(fk) => run.push(fk),
                    None => break,
                }
            }
            if run.is_empty() {
                break;
            }
            let heights = self.store.tx_height_get_batch(&run)?;
            let strong = self.store.strong_confirmed(&run, Some(view.height.0))?;
            for ((fk, h), strong) in run.into_iter().zip(heights).zip(strong) {
                if Some(fk) == genesis || !strong {
                    continue;
                }
                let h = h.unwrap_or(0);
                if !(run_heights.low..=run_heights.high).contains(&h) {
                    if let Some(at) = run_heights.holding(offset, &mut passed, asc) {
                        return Ok(Some(at));
                    }
                    let (low, high) = match self.store.mixed_heights_at(h) {
                        Some(mixed) => (mixed.low, mixed.high),
                        None => (h, h),
                    };
                    run_heights = HeightRun {
                        low,
                        high,
                        rows: BTreeMap::new(),
                    };
                }
                *run_heights.rows.entry(h).or_default() += 1;
            }
        }
        Ok(run_heights.holding(offset, &mut passed, asc))
    }

    /// A page of a script with a complete spend history, from the spend
    /// index ([`crate::sh_spend_reader`]). Newest first: the newest `k`
    /// creates and the newest `k` spenders by the same window walk, both
    /// kept from the higher of their two bounds down, so every row newer
    /// than the page's last is there. Oldest first ([`HistoryOrder::HeightAsc`]):
    /// the oldest `k` of each from the cursor's height up, kept up to the
    /// lower of the two bounds. Only the rows on the page are valued
    /// ([`Self::reader_page_rows`]). Logs the reads of a page it answers at
    /// DEBUG.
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
        let asc = filter.order == HistoryOrder::HeightAsc;
        // The lists are read by range between the fk bounds of the cursor
        // and the view ([`Self::height_fk_range`]).
        let (creates, spenders, keep): (NewestWindow, NewestWindow, Box<dyn Fn(u32) -> bool>) =
            if asc {
                let low = if scan.after.is_some() {
                    scan.high
                } else {
                    scan.low
                };
                let fks = self.height_fk_range(low, view.height.0)?;
                let (lo, end) = (fks.start, fks.end);
                let mut c_from = |lo: u64, n: usize| {
                    self.reader_create_fks(scripthash, reader, true, lo, end, n)
                };
                let c = self.oldest_create_window_by(
                    &mut c_from,
                    lo,
                    k,
                    low,
                    scan.after.is_some(),
                    view,
                )?;
                let mut s_from = |lo: u64, n: usize| {
                    self.sh_spend_spenders_from(reader, lo, n)
                        .map(|fks| below_fk(fks, end))
                };
                let s = self.oldest_create_window_by(
                    &mut s_from,
                    lo,
                    k,
                    low,
                    scan.after.is_some(),
                    view,
                )?;
                let high = match (c.bound, s.bound) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                (c, s, Box::new(move |h: u32| high.is_none_or(|x| h <= x)))
            } else {
                let hi = self.height_fk_range(0, scan.high)?.end;
                let mut c_before = |hi: u64, n: usize| {
                    self.reader_create_fks(scripthash, reader, false, hi, u64::MAX, n)
                };
                let c = self.newest_create_window_by(
                    &mut c_before,
                    hi,
                    k,
                    scan.high,
                    scan.after.is_some(),
                    view,
                )?;
                let mut s_before = |hi: u64, n: usize| self.sh_spend_spenders_before(reader, hi, n);
                let s = self.newest_create_window_by(
                    &mut s_before,
                    hi,
                    k,
                    scan.high,
                    scan.after.is_some(),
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
            view,
            page_creates,
            page_spenders,
            reader,
        )?;
        // The last check covers the reads after the loop's: a page that read
        // more than its budget is refused even when complete.
        reader.budget.check()?;
        // The lists were read after the reader checked the view; a reorg
        // since then can have taken entries out of them.
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        let reads = rbitcoin_store::read_count::now().since(r0);
        rbitcoin_log::debug!(
            Query,
            "sh-spend-index: reader page creates={} spenders={} rows={} reads={} read_bytes={} \
             pages={} elapsed_ms={} order={} budget_pages={} budget={}",
            reader.entries - reader.listed,
            reader.listed,
            page.rows.len(),
            reads.reads,
            reads.bytes,
            reads.pages,
            t0.elapsed().as_millis(),
            if asc { "asc" } else { "desc" },
            reader.budget.pages(),
            reader.budget.limit
        );
        Ok(page)
    }

    /// Per row of a page, funded minus spent for the script: a create counts the outputs paying the script, a spender
    /// the spent outputs of `hits` that pay it. A create paying nothing
    /// and a hit on an output that does not pay the script are left out.
    /// The creates decode under the bounds of a page no longer than its
    /// limit ([`WaveBudget::ShortPage`]), a wave at a time, and the spent
    /// outputs are read alone ([`Self::spent_of_script`]); the page budget
    /// of `reader` is checked after each.
    fn page_net(
        &self,
        scripthash: &[u8; 32],
        creates: Vec<(u32, Fk)>,
        hits: Vec<SpendHit>,
        view: &ChainView,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<HashMap<Fk, i64>, QueryError> {
        let budget = &reader.budget;
        let mut decode = creates.iter().map(|(_, fk)| *fk).collect::<Vec<_>>();
        decode.sort_unstable_by_key(|fk| fk.0);
        let mut scan = ShWaveScan::page_rows(
            self,
            scripthash,
            view,
            reader.heavy_held(),
            reader.decoded(),
        );
        let mut matched = HashMap::new();
        for wave in decode.chunks(ESPLORA_PAGE_ROWS) {
            scan.page_outputs(wave, &mut matched)?;
            budget.check()?;
        }
        let spent = hits.iter().map(|hit| (hit.parent, hit.vout));
        let spent = self.spent_of_script(scripthash, spent, budget)?;
        let mut net: HashMap<Fk, i64> = HashMap::new();
        for (_, fk) in creates {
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
        }
        for hit in hits {
            let Some(&value) = spent.get(&(hit.parent, hit.vout)) else {
                continue;
            };
            net.entry(hit.spender)
                .and_modify(|n| *n = n.saturating_sub(value))
                .or_insert(0i64.saturating_sub(value));
        }
        Ok(net)
    }

    /// The rows of a reader page from the creates and spenders (height,
    /// fk) at its heights: the rows are ordered and filtered first, by
    /// height and txid, and only the rows the page keeps are valued, so a
    /// spender's inputs are read only when it is on the page, and only for a
    /// reader with `values`. Every create pays the script and every spender
    /// spends from it, so each kept row then has a value.
    fn reader_page_rows(
        &self,
        scripthash: &[u8; 32],
        filter: &HistoryFilter,
        view: &ChainView,
        creates: Vec<(u32, Fk)>,
        spenders: Vec<(u32, Fk)>,
        reader: &crate::sh_spend_reader::ShSpendReader,
    ) -> Result<FilteredHistory<ScriptHashTxSummary>, QueryError> {
        let mut height_of: HashMap<Fk, u32> = HashMap::new();
        for (h, fk) in creates.iter().chain(spenders.iter()) {
            height_of.entry(*fk).or_insert(*h);
        }
        let mut row_fks: Vec<Fk> = height_of.keys().copied().collect();
        row_fks.sort_unstable_by_key(|fk| fk.0);
        let mut items = Vec::with_capacity(row_fks.len());
        for wave in row_fks.chunks(NEWEST_TAIL_CHUNK) {
            reader.budget.check()?;
            items.extend(self.resolve_history_rows(&height_of, wave)?);
        }
        let filtered = apply_history_filter(&items, filter);
        let kept: HashSet<Fk> = filtered.rows.iter().map(|r| r.tx_fk).collect();
        let creates: Vec<(u32, Fk)> = creates
            .into_iter()
            .filter(|(_, fk)| kept.contains(fk))
            .collect();
        let mut hits = Vec::new();
        for (h, spender) in spenders {
            if !reader.values || !kept.contains(&spender) {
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
        let net = self.page_net(scripthash, creates, hits, view, reader)?;
        let mut rows = Vec::with_capacity(filtered.rows.len());
        for item in filtered.rows {
            let value = match net.get(&item.tx_fk) {
                Some(&value) => value,
                None if !reader.values => 0,
                None => return Err(StoreError::Corrupt("invariant: SH reader row pays nothing")),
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
        let page = if self.newest_limited_page(filter) {
            Some(self.newest_limited_summaries(scripthash, filter, view, false)?)
        } else {
            self.oldest_limited_summaries(scripthash, filter, view, false)?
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
            return self.newest_limited_summaries(scripthash, filter, view, true);
        }
        if let Some(page) = self.oldest_limited_summaries(scripthash, filter, view, true)? {
            return Ok(page);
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
    pub fn block_touch_in(&self, view: &ChainView) -> Result<Arc<BlockTouch>, QueryError> {
        let mut cache = self
            .block_touch_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((_, _, touch)) = cache
            .iter()
            .find(|(h, hash, _)| *h == view.height.0 && *hash == view.hash)
        {
            return Ok(Arc::clone(touch));
        }
        let touch = Arc::new(self.build_block_touch(view.header_fk)?);
        if cache.len() >= BLOCK_TOUCH_KEEP {
            cache.pop_front();
        }
        cache.push_back((view.height.0, view.hash, Arc::clone(&touch)));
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

    /// [`Self::sh_utxos_limit`] before the list is read, from totals kept at
    /// `view`'s block: a script above `--max-sh-creates` whose confirmed
    /// unspent outputs, funded less spent, are more than the limit. electrs
    /// refuses on the confirmed set before it lays the mempool over it
    /// (`src/new_index/schema.rs` `utxo_delta`), so no overlay changes this
    /// answer, and it comes before the read budget of a list that would
    /// never be served. Without such totals the list decides.
    pub fn sh_utxos_limit_from_totals(
        &self,
        scripthash: &[u8; 32],
        view: &ChainView,
    ) -> Result<(), QueryError> {
        match self
            .sh_totals
            .kept_at((view.height.0, view.hash), scripthash)
        {
            Some(s) => {
                let n = s.funded_txo_count.saturating_sub(s.spent_txo_count);
                self.sh_utxos_limit(scripthash, n as usize)
            }
            None => Ok(()),
        }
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
            if self.sh_script_skipped(scripthash, fk)? == Some(true) {
                return Ok(0);
            }
        }
        Ok(count)
    }

    /// Whether `scripthash` is a script electrs does not index
    /// ([`electrs_skips_script`]), for the background seeds: the kept
    /// unspent sets ([`crate::sh_unspent`]) and the kept totals
    /// ([`crate::sh_totals`]). No route
    /// reads anything kept for such a script, as its create count is 0, so
    /// the seeds leave it out before they read its lists. Read from one
    /// create (a pending one, or the newest durable one) the first time
    /// and remembered in [`Query::sh_seed_skipped`]; `false`, and not
    /// remembered, without a create that pays it.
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
        let Some(skips) = self.sh_script_skipped(scripthash, fk)? else {
            return Ok(false);
        };
        self.sh_seed_skipped_lock().insert(*scripthash, skips);
        Ok(skips)
    }

    /// A background seed found `scripthash` to be a script electrs does not
    /// index ([`Self::sh_seed_skips`]). No read.
    pub(crate) fn sh_seed_skip_known(&self, scripthash: &[u8; 32]) -> bool {
        self.sh_seed_skipped_lock().get(scripthash) == Some(&true)
    }

    pub(crate) fn sh_seed_skipped_lock(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<[u8; 32], bool>> {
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
        let joined = self
            .sh_join(scripthash, ShJoinNeed::CHAIN_STATS, None, view)
            .map_err(|e| self.sh_totals_or(scripthash, e))?;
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
        self.ensure_sh_join_slot_in(scripthash, slot, view)
            .map_err(|e| self.sh_totals_or(scripthash, e))?;
        let Some(recs) = slot.as_ref() else {
            return Ok(ScriptHashChainStats::default());
        };
        self.chain_stats_from_joined(&recs.joined)
    }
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
            decoded_outputs: 0,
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
                self.done = true;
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
