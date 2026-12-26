//! Answers the spend-index reader serves for a script above
//! `--max-sh-creates` are bounded by outputs, as a counted read is: a
//! transaction with more outputs than the outputs bound of the cap
//! ([`sh_outputs_bound`]) is refused from its `create.loc` row before its
//! body is decoded, and the outputs paying the script count against the
//! reader's bound and its heavy turn.

use super::*;
use rbitcoin_query::scripthash::{sh_outputs_bound, HistoryFilter, ScriptHashTxSummary};
use rbitcoin_query::sh_spend_reader::{
    allow_sh_spend_reader, set_sh_spend_reader_max_entries, set_sh_spend_reader_page_budget,
    ShSpendBound,
};
use rbitcoin_store::error::{ShSpendRefusal, StoreError as QueryError};

/// A paid 30 times (above `T`), one coin spent, the index on and A's
/// spend history complete, so the reader serves A.
fn tracked_a(q: &Query, g: &mut Gen) -> Vec<[u8; 32]> {
    g.first(q);
    let a = g.pay_each(q, A, 30);
    g.spend(q, &[a[0]], 1);
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(q).stopped);
    assert!(history(q, A).unwrap().2, "history done");
    a
}

/// One block with a transaction paying A `to_a` times and C `to_c` times.
/// Returns its txid.
fn pay_wide(q: &Query, g: &mut Gen, to_a: u32, to_c: u32) -> [u8; 32] {
    let cb = g.tx(&[], &[(10_000, C)]);
    let mut outs: Vec<(u64, &[u8])> = (0..to_a).map(|_| (100, A)).collect();
    outs.extend((0..to_c).map(|_| (100, C)));
    let pay = g.tx(&[(cb.tx.txid, 0)], &outs);
    let id = pay.tx.txid;
    g.block(q, &[cb, pay]);
    id
}

/// The unpaged answers Esplora `/utxo` and the stats build.
type Unpaged = (
    Result<Vec<rbitcoin_query::ScriptHashUtxo>, QueryError>,
    Result<rbitcoin_query::ScriptHashChainStats, QueryError>,
    Result<rbitcoin_query::ScriptHashBalance, QueryError>,
);

/// [`Unpaged`] with the reader allowed, its entry bound `max`.
fn unpaged_reader(q: &Query, max: u64) -> Unpaged {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let sh = script_hash(A);
    let _allow = allow_sh_spend_reader();
    let _bound = set_sh_spend_reader_max_entries(max);
    let mut slot = None;
    (
        q.scripthash_listunspent_in(&sh, &view),
        q.scripthash_chain_stats_in(&sh, &view),
        q.scripthash_balance_slot_in(&sh, &mut slot, &view),
    )
}

/// Every answer of `u` failed with an error `is` accepts.
fn all_err(u: &Unpaged, is: impl Fn(&QueryError) -> bool) -> bool {
    u.0.as_ref().err().is_some_and(&is)
        && u.1.as_ref().err().is_some_and(&is)
        && u.2.as_ref().err().is_some_and(&is)
}

fn all_ok(u: &Unpaged) -> bool {
    u.0.is_ok() && u.1.is_ok() && u.2.is_ok()
}

/// A newest-first page of A from the reader, `k` rows after `after`.
fn reader_page(
    q: &Query,
    after: Option<[u8; 32]>,
    k: usize,
) -> Result<Vec<ScriptHashTxSummary>, QueryError> {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    let _budget = set_sh_spend_reader_page_budget(u64::MAX);
    let f = HistoryFilter {
        limit: Some(k),
        ..HistoryFilter::esplora_chain_page(after)
    };
    q.scripthash_history_summary_filtered_in(&script_hash(A), &f, &view)
        .map(|p| p.rows)
}

/// A's reader entries counted on creates, and the outputs paying A, from
/// the join with the cap lifted.
fn entries_and_outputs(q: &Query) -> (u64, u64, u64) {
    let sh = script_hash(A);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let creates = q.scripthash_create_count(&sh).unwrap();
    let (entries, listed) = {
        let _allow = allow_sh_spend_reader();
        let _bound = set_sh_spend_reader_max_entries(u64::MAX);
        let r = q
            .sh_spend_reader_or_miss(&sh, creates, &view, ShSpendBound::Entries)
            .unwrap()
            .unwrap_or_else(|miss| panic!("no reader: {miss:?}"));
        (r.entries, r.listed)
    };
    let outputs = {
        let _lift = lift_max_sh_creates();
        q.sh_join(&sh, ShJoinNeed::BALANCE, None, &view)
            .unwrap()
            .len() as u64
    };
    (entries, listed, outputs)
}

/// A transaction paying A once and C `B - 1` times has `B` outputs, `B`
/// the outputs bound of `T`, more than `T`: every unpaged reader answer is
/// served. One paying C `B` times has `B + 1` outputs: every unpaged
/// reader answer refuses it with [`QueryError::ShTxOutputsCap`] from its
/// `create.loc` row, so no decode of the read holds its body.
#[test]
fn an_unpaged_reader_answer_refuses_a_transaction_past_the_cap_before_its_decode() {
    let b = u32::try_from(sh_outputs_bound(T)).unwrap();
    let (_dir, q) = new_query("shoc-unpaged-tx");
    let mut g = Gen::default();
    tracked_a(&q, &mut g);
    assert!(all_ok(&unpaged_reader(&q, u64::MAX)), "served below");
    pay_wide(&q, &mut g, 1, b - 1);
    assert!(all_ok(&unpaged_reader(&q, u64::MAX)), "served at the bound");
    pay_wide(&q, &mut g, 1, b);
    let _ = q.sample_reset_sh_decode_wave_peak();
    let u = unpaged_reader(&q, u64::MAX);
    assert!(
        all_err(&u, |e| matches!(
            e,
            QueryError::ShTxOutputsCap { outputs, cap } if *outputs == b + 1 && *cap == T
        )),
        "{u:?}"
    );
    assert!(
        q.sample_reset_sh_decode_wave_peak() <= u64::from(T),
        "the wide body is never decoded"
    );
}

/// The reader admits an unpaged answer on its create count, a lower bound
/// of the outputs paying the script. Two creates paying A `T` times each
/// put the outputs past an entry bound the creates fit: the answer is
/// refused with the bound's cause. At the outputs plus the list entries it
/// is served.
#[test]
fn an_unpaged_reader_answer_counts_outputs_against_its_entry_bound() {
    let (_dir, q) = new_query("shoc-unpaged-outputs");
    let mut g = Gen::default();
    tracked_a(&q, &mut g);
    pay_wide(&q, &mut g, T, 0);
    pay_wide(&q, &mut g, T, 0);
    let (entries, listed, outputs) = entries_and_outputs(&q);
    assert!(outputs + listed > entries, "outputs above the creates");
    let refused = unpaged_reader(&q, entries);
    assert!(
        all_err(&refused, |e| matches!(
            e,
            QueryError::ShSpendUnavailable(ShSpendRefusal::PageBudget)
        )),
        "{refused:?}"
    );
    let served = unpaged_reader(&q, outputs + listed);
    assert!(all_ok(&served), "{served:?}");
    assert_eq!(
        served.1.unwrap().funded_txo_count as u64,
        outputs,
        "every output paying A"
    );
}

/// An unpaged reader answer admitted light on its entries takes the heavy
/// turn once the outputs paying the script pass `--heavy-sh-creates`: with
/// the turn held elsewhere it is refused as busy. One whose outputs also
/// pass the entry bound is refused for that bound, without the turn.
#[test]
fn an_unpaged_reader_answer_takes_the_heavy_turn_on_outputs() {
    let (_dir, q) = new_query("shoc-unpaged-heavy");
    let mut g = Gen::default();
    tracked_a(&q, &mut g);
    pay_wide(&q, &mut g, T, 0);
    pay_wide(&q, &mut g, T, 0);
    let (entries, listed, outputs) = entries_and_outputs(&q);
    q.set_heavy_sh_creates(u32::try_from(entries).unwrap());
    assert!(outputs + listed > entries);
    assert!(all_ok(&unpaged_reader(&q, u64::MAX)), "turn free");
    let _held = q.take_heavy_turn().unwrap();
    let busy = unpaged_reader(&q, u64::MAX);
    assert!(
        all_err(
            &busy,
            |e| matches!(e, QueryError::Rejected(m) if *m == "heavy turn busy")
        ),
        "{busy:?}"
    );
    // The 30 small creates hold one output more each than they pay A, so
    // only the last create passes the setting, and the bound with it.
    let decoded = listed + outputs + 30;
    q.set_heavy_sh_creates(u32::try_from(decoded - 1).unwrap());
    let over = unpaged_reader(&q, outputs + listed - 1);
    assert!(
        all_err(&over, |e| matches!(
            e,
            QueryError::ShSpendUnavailable(ShSpendRefusal::PageBudget)
        )),
        "{over:?}"
    );
}

/// A reader page takes the heavy turn once. One whose entries and decoded
/// outputs both pass `--heavy-sh-creates` decodes under the turn its reader
/// holds, and gives it back with the page. One that is light on its entries
/// takes the turn for its outputs, so it is refused while the turn is held
/// elsewhere.
#[test]
fn a_reader_page_takes_the_heavy_turn_once() {
    let (_dir, q) = new_query("shoc-page-heavy");
    let mut g = Gen::default();
    tracked_a(&q, &mut g);
    for _ in 0..4 {
        pay_wide(&q, &mut g, 1, T - 1);
    }
    let entries = u32::try_from(entries_and_outputs(&q).0).unwrap();
    assert!(4 * T > entries, "the page decodes more than the entries");
    q.set_heavy_sh_creates(0);
    let want = reader_page(&q, None, 5).unwrap();
    assert_eq!(want.len(), 5);
    for heavy in [entries - 1, entries] {
        q.set_heavy_sh_creates(heavy);
        let page = reader_page(&q, None, 5);
        assert_eq!(page.expect("turn free"), want, "heavy above {heavy}");
        let held = q.take_heavy_turn().expect("given back");
        let busy = reader_page(&q, None, 5);
        assert!(
            matches!(busy, Err(QueryError::Rejected("heavy turn busy"))),
            "heavy above {heavy}: {busy:?}"
        );
        drop(held);
    }
}

/// A reader page values only its own rows, and refuses a body past the
/// outputs bound `B` of the cap before decoding it: a page row from a
/// transaction with `B + 1` outputs, with [`QueryError::ShTxOutputsCap`].
/// A page spender with an input from such a transaction reads the output it
/// spends alone, so the page is served. Such a transaction that has nothing
/// to do with the script is a cursor outside its history like any other.
#[test]
fn a_reader_page_refuses_a_transaction_past_the_cap_before_its_decode() {
    let b = u32::try_from(sh_outputs_bound(T)).unwrap();
    let tx_cap = |r: &Result<Vec<ScriptHashTxSummary>, QueryError>| {
        matches!(
            r,
            Err(QueryError::ShTxOutputsCap { outputs, cap }) if *outputs == b + 1 && *cap == T
        )
    };
    // A row of the page.
    let (_dir, q) = new_query("shoc-page-tx");
    let mut g = Gen::default();
    tracked_a(&q, &mut g);
    assert_eq!(reader_page(&q, None, 5).unwrap().len(), 5);
    pay_wide(&q, &mut g, 1, b);
    let _ = q.sample_reset_sh_decode_wave_peak();
    let r = reader_page(&q, None, 5);
    assert!(tx_cap(&r), "{r:?}");
    assert!(q.sample_reset_sh_decode_wave_peak() <= u64::from(T));

    // A spender on the page whose other input comes from a wide
    // transaction that pays A nothing; and that transaction as a cursor.
    let (_dir, q) = new_query("shoc-page-parent");
    let mut g = Gen::default();
    let a = tracked_a(&q, &mut g);
    let wide = pay_wide(&q, &mut g, 0, b + 1);
    let cb = g.tx(&[], &[(10_000, C)]);
    let spend = g.tx(&[(a[1], 0), (wide, 0)], &[(900, C)]);
    g.block(&q, &[cb, spend]);
    let _ = q.sample_reset_sh_decode_wave_peak();
    let rows = reader_page(&q, None, 5).unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0].value, -1_000, "A's coin alone counts");
    assert!(q.sample_reset_sh_decode_wave_peak() <= u64::from(T));
    assert_eq!(cursor_page(&q, wide, 5), (true, vec![]));
    assert!(q.sample_reset_sh_decode_wave_peak() <= u64::from(T));
}

/// The page of `k` rows after `after`: whether the cursor is missing, and
/// its txids.
fn cursor_page(q: &Query, after: [u8; 32], k: usize) -> (bool, Vec<[u8; 32]>) {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _allow = allow_sh_spend_reader();
    let _budget = set_sh_spend_reader_page_budget(u64::MAX);
    let f = HistoryFilter {
        limit: Some(k),
        ..HistoryFilter::esplora_chain_page(Some(after))
    };
    let page = q
        .scripthash_history_summary_filtered_in(&script_hash(A), &f, &view)
        .unwrap();
    let ids = page.rows.iter().map(|r| r.txid).collect();
    (page.cursor_missing, ids)
}

/// A page lists a spender of the script whatever its output count, so a
/// walk goes on from it. A transaction that pays the script and has more
/// outputs than the outputs bound of the cap is on no page, and the page that would hold it is
/// refused; as a cursor it is in the history, and the rows below it are
/// served.
#[test]
fn a_transaction_past_the_cap_is_a_cursor_like_any_other() {
    let b = u32::try_from(sh_outputs_bound(T)).unwrap();
    let (_dir, q) = new_query("shoc-wide-cursor");
    let mut g = Gen::default();
    let a = tracked_a(&q, &mut g);
    let below = reader_page(&q, None, 5).unwrap();
    let below: Vec<[u8; 32]> = below.iter().map(|r| r.txid).collect();
    let cb = g.tx(&[], &[(10_000, C)]);
    let outs = vec![(1, C); b as usize + 1];
    let spend = g.tx(&[(a[1], 0)], &outs);
    let spender = spend.tx.txid;
    g.block(&q, &[cb, spend]);
    let top = reader_page(&q, None, 1).unwrap();
    assert_eq!((top.len(), top[0].txid), (1, spender));
    assert_eq!(cursor_page(&q, spender, 5), (false, below));

    let paying = pay_wide(&q, &mut g, 1, b);
    let r = reader_page(&q, None, 1);
    assert!(matches!(r, Err(QueryError::ShTxOutputsCap { .. })), "{r:?}");
    assert_eq!(cursor_page(&q, paying, 1), (false, vec![spender]));
}

/// A reader page counts the outputs paying the script beyond the first of
/// each transaction it decodes: two rows paying A `B` times each, `B` the
/// outputs bound of the cap, put the page past it, refused with
/// [`QueryError::ShOutputsCap`]. A page of rows paying A once each, below
/// them, is served.
#[test]
fn a_reader_page_counts_the_outputs_its_rows_pay() {
    let b = u32::try_from(sh_outputs_bound(T)).unwrap();
    let (_dir, q) = new_query("shoc-page-outputs");
    let mut g = Gen::default();
    tracked_a(&q, &mut g);
    let first = pay_wide(&q, &mut g, b, 0);
    pay_wide(&q, &mut g, b, 0);
    let r = reader_page(&q, None, 5);
    assert!(
        matches!(r, Err(QueryError::ShOutputsCap { outputs, cap }) if outputs > b && cap == T),
        "{r:?}"
    );
    let below = reader_page(&q, Some(first), 25).unwrap();
    assert_eq!(
        below.len(),
        25,
        "the rows older than both, more than the cap"
    );
}
