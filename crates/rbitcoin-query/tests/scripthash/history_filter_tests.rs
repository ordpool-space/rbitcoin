use rbitcoin_primitives::Fk;
use rbitcoin_query::scripthash::*;
use rbitcoin_query::Query;

fn item(height: i64, txid0: u8) -> ScriptHashHistoryItem {
    let mut txid = [0u8; 32];
    txid[0] = txid0;
    ScriptHashHistoryItem {
        height,
        txid,
        tx_fk: Fk::NULL,
        fee: None,
    }
}

#[test]
fn open_filter_keeps_all_height_asc() {
    let items = vec![item(10, 1), item(5, 2), item(20, 3)];
    let got = apply_history_filter(&items, &HistoryFilter::open());
    assert!(!got.cursor_missing);
    assert_eq!(got.rows.len(), 3);
    assert_eq!(got.rows[0].height, 5);
    assert_eq!(got.rows[1].height, 10);
    assert_eq!(got.rows[2].height, 20);
}

#[test]
fn height_window_inclusive_from_exclusive_to() {
    let items = vec![item(1, 1), item(5, 2), item(10, 3), item(15, 4)];
    let f = HistoryFilter::height_window(5, Some(15));
    let got = apply_history_filter(&items, &f);
    assert_eq!(
        got.rows.iter().map(|i| i.height).collect::<Vec<_>>(),
        vec![5, 10]
    );
}

#[test]
fn height_window_open_upper() {
    let items = vec![item(1, 1), item(100, 2)];
    let f = HistoryFilter::height_window(50, None);
    let got = apply_history_filter(&items, &f);
    assert_eq!(got.rows.len(), 1);
    assert_eq!(got.rows[0].height, 100);
}

#[test]
fn newest_first_order() {
    let items = vec![item(1, 1), item(3, 2), item(2, 3)];
    let mut f = HistoryFilter::open();
    f.order = HistoryOrder::NewestFirst;
    let got = apply_history_filter(&items, &f);
    assert_eq!(
        got.rows.iter().map(|i| i.height).collect::<Vec<_>>(),
        vec![3, 2, 1]
    );
}

#[test]
fn after_txid_skips_through_cursor_then_limit() {
    let items = vec![item(10, 1), item(20, 2), item(30, 3)];
    let mut after = [0u8; 32];
    after[0] = 3; // tip (height 30)
    let f = HistoryFilter {
        from_height: 0,
        to_height: None,
        limit: Some(1),
        after_txid: Some(after),
        order: HistoryOrder::NewestFirst,
        after_absent_keeps_older: false,
        after_height: None,
        offset: 0,
    };
    let got = apply_history_filter(&items, &f);
    assert!(!got.cursor_missing);
    assert_eq!(got.rows.len(), 1);
    assert_eq!(got.rows[0].height, 20);
    assert_eq!(got.rows[0].txid[0], 2);
}

/// A cursor that is not in this history is not the first page. Serving
/// those rows made `?after_txid=` of some other confirmed tx restart
/// the wallet at the newest row.
#[test]
fn after_txid_missing_is_not_the_first_page() {
    let items = vec![item(10, 1), item(20, 2)];
    let f = HistoryFilter {
        from_height: 0,
        to_height: None,
        limit: Some(1),
        after_txid: Some([0xff; 32]),
        order: HistoryOrder::NewestFirst,
        after_absent_keeps_older: false,
        after_height: None,
        offset: 0,
    };
    let got = apply_history_filter(&items, &f);
    assert!(got.cursor_missing);
    assert!(got.rows.is_empty());
}

#[test]
fn esplora_chain_page_defaults() {
    let f = HistoryFilter::esplora_chain_page(None);
    assert_eq!(f.limit, Some(25));
    assert_eq!(f.order, HistoryOrder::NewestFirst);
    assert!(f.after_txid.is_none());
}

#[test]
fn limit_truncates_after_window() {
    let items: Vec<_> = (1..=10).map(|h| item(h, h as u8)).collect();
    let f = HistoryFilter {
        from_height: 0,
        to_height: None,
        limit: Some(3),
        after_txid: None,
        order: HistoryOrder::HeightAsc,
        after_absent_keeps_older: false,
        after_height: None,
        offset: 0,
    };
    let got = apply_history_filter(&items, &f);
    assert_eq!(got.rows.len(), 3);
    assert_eq!(got.rows[0].height, 1);
    assert_eq!(got.rows[2].height, 3);
}

/// A cursor that is not this scripthash keeps rows strictly older than
/// `after_height`. Same-height txids after the cursor stay out.
#[test]
fn after_absent_keeps_older_than_the_cursor_height() {
    let items = vec![item(10, 1), item(10, 3), item(11, 4), item(9, 5)];
    let mut after = [0u8; 32];
    after[0] = 2;
    let f = HistoryFilter {
        from_height: 0,
        to_height: None,
        limit: None,
        after_txid: Some(after),
        order: HistoryOrder::HeightAsc,
        after_absent_keeps_older: true,
        after_height: Some((10, Fk::NULL)),
        offset: 0,
    };
    let got = apply_history_filter(&items, &f);
    assert!(got.cursor_missing);
    assert_eq!(
        got.rows
            .iter()
            .map(|i| (i.height, i.txid[0]))
            .collect::<Vec<_>>(),
        vec![(9, 5), (10, 1)]
    );
}

/// `len == limit` is already a full page. `>=` would drop the last row.
#[test]
fn limit_equal_to_len_keeps_every_row() {
    let items = vec![item(1, 1), item(2, 2), item(3, 3)];
    let f = HistoryFilter {
        from_height: 0,
        to_height: None,
        limit: Some(3),
        after_txid: None,
        order: HistoryOrder::HeightAsc,
        after_absent_keeps_older: false,
        after_height: None,
        offset: 0,
    };
    let got = apply_history_filter(&items, &f);
    assert_eq!(got.rows.len(), 3);
}

fn joined_out(
    txid0: u8,
    create_h: u32,
    create_fk: u64,
    spenders: Vec<(u8, u32, u64)>,
) -> ShJoinedOut {
    let mut txid = [0u8; 32];
    txid[0] = txid0;
    ShJoinedOut {
        out: ScriptHashOutpoint {
            scripthash: [0xab; 32],
            create_tx_fk: Fk(create_fk),
            vout: 0,
            txid,
            value: 1,
            create_height: create_h,
            unspendable: false,
        },
        spent: !spenders.is_empty(),
        spender_fks: spenders.iter().map(|(_, _, fk)| Fk(*fk)).collect(),
        spenders: spenders
            .into_iter()
            .map(|(t, h, fk)| {
                let mut sp = [0u8; 32];
                sp[0] = t;
                ShSpender {
                    fk: Fk(fk),
                    txid: sp,
                    height: h,
                }
            })
            .collect(),
    }
}

/// Two creates of one txid keep the earlier height. A spend at `to_height`
/// is exclusive. Same-txid spenders keep the earlier spend height.
#[test]
fn history_items_from_joined_neighborhood() {
    let a = joined_out(1, 10, 1, vec![(2, 20, 2)]);
    let mut later = joined_out(1, 8, 3, vec![]);
    later.out.txid = a.out.txid;
    // Create 30 is at/above to_height, so that out and its spenders are skipped.
    // Create 10 is inside. Its spend at 20 is the exclusive bound; 15 is kept.
    let skipped = joined_out(7, 30, 7, vec![(8, 15, 8)]);
    let high = joined_out(3, 10, 4, vec![(4, 20, 5), (5, 15, 6)]);
    let f = HistoryFilter {
        from_height: 0,
        to_height: Some(20),
        limit: None,
        after_txid: None,
        order: HistoryOrder::HeightAsc,
        after_absent_keeps_older: false,
        after_height: None,
        offset: 0,
    };
    let got = history_items_from_joined(&[a, later, high, skipped], &f);
    assert_eq!(
        got.rows
            .iter()
            .map(|i| (i.height, i.txid[0], i.tx_fk.get()))
            .collect::<Vec<_>>(),
        vec![(8, 1, Some(3)), (10, 3, Some(4)), (15, 5, Some(6))]
    );
    let first = joined_out(9, 5, 10, vec![]);
    let mut second = joined_out(9, 5, 11, vec![]);
    second.out.txid = first.out.txid;
    let tied = history_items_from_joined(&[first, second], &HistoryFilter::open());
    assert_eq!(tied.rows.len(), 1);
    assert_eq!(
        tied.rows[0].tx_fk.get(),
        Some(10),
        "equal height keeps the first fk"
    );
}

/// `after_txid` is looked up on the unfiltered join. Clearing it is what
/// makes a cursor that is in the join count as a full page.
#[test]
fn history_page_full_sees_after_on_the_unfiltered_join() {
    let newest = joined_out(3, 30, 3, vec![]);
    let mid = joined_out(2, 20, 2, vec![]);
    let old = joined_out(1, 10, 1, vec![]);
    let f = HistoryFilter {
        from_height: 0,
        to_height: None,
        limit: Some(1),
        after_txid: Some(newest.out.txid),
        order: HistoryOrder::NewestFirst,
        after_absent_keeps_older: false,
        after_height: None,
        offset: 0,
    };
    assert!(Query::history_page_full(
        &[newest.clone(), mid.clone(), old.clone()],
        &f
    ));
    // Newest-first after the oldest row leaves nothing. Limit 1 is still
    // full if the cursor is dropped before the count.
    let oldest = HistoryFilter {
        after_txid: Some(old.out.txid),
        ..f
    };
    assert!(!Query::history_page_full(&[newest, mid, old], &oldest));
}

/// `PageFill` answers what `history_page_full` answers on the join so far,
/// wave after wave, empty waves and the empty join included: over joins
/// whose txids repeat across creates and spenders at other heights (a row
/// that moves to a lower height when a later wave holds its txid lower,
/// as the rows of a reorged block do), and filters with and without a
/// height window, offset 0 and above, with and without a limit, a cursor
/// in or out of the join, and all three orders. Every combination of order,
/// cursor, offset 0, window and answer is reached.
#[test]
fn page_fill_is_history_page_full_of_the_join_so_far() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    let mut seen = std::collections::HashSet::new();
    for _ in 0..5_000 {
        let n = next(14) as usize;
        let joined: Vec<ShJoinedOut> = (0..n)
            .map(|i| {
                let spenders = (0..next(3))
                    .map(|j| (next(9) as u8, next(12) as u32, 100 + j))
                    .collect();
                joined_out(next(9) as u8, next(12) as u32, i as u64 + 1, spenders)
            })
            .collect();
        let f = HistoryFilter {
            from_height: next(4) as u32,
            to_height: [None, Some(next(13) as i64)][next(2) as usize],
            limit: [None, Some(1 + next(4) as usize)][usize::from(next(5) != 0)],
            after_txid: (next(2) == 0).then(|| {
                let mut txid = [0u8; 32];
                txid[0] = next(10) as u8;
                txid
            }),
            order: [
                HistoryOrder::HeightAsc,
                HistoryOrder::NewestFirst,
                HistoryOrder::OldestFirst,
            ][next(3) as usize],
            after_absent_keeps_older: next(2) == 0,
            after_height: None,
            offset: next(4) as usize,
        };
        let mut fill = PageFill::new(&f);
        assert_eq!(fill.full(), Query::history_page_full(&[], &f), "{f:?}");
        let mut at = 0;
        while at < joined.len() {
            let end = (at + next(4) as usize).min(joined.len());
            fill.add(&joined[at..end]);
            at = end;
            let want = Query::history_page_full(&joined[..at], &f);
            let rows = history_items_from_joined(&joined[..at], &HistoryFilter::open()).rows;
            assert_eq!(fill.full(), want, "{f:?} {rows:?}");
            seen.insert((
                f.order as u8,
                f.after_txid.is_some(),
                f.offset == 0,
                f.from_height > 0 || f.to_height.is_some(),
                want,
            ));
        }
    }
    assert_eq!(seen.len(), 48, "{seen:?}");
}

/// Already-filled spenders are left alone. `||` to `&&` would look up a
/// fk the store does not hold.
#[test]
fn fill_spender_identity_skips_already_filled() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-spender-filled");
    let mut recs = [joined_out(1, 10, 1, vec![(2, 20, 2)])];
    q.fill_spender_identity(&mut recs).unwrap();
    assert_eq!(recs[0].spenders.len(), 1);
    assert_eq!(recs[0].spenders[0].height, 20);
}

/// Empty spender fks are skipped. A missing fk would fail the store lookup
/// if the empty check were deleted and spenders were also empty.
#[test]
fn fill_spender_identity_skips_empty_spender_fks() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-spender-empty");
    let mut recs = [joined_out(1, 10, 1, vec![])];
    recs[0].spent = true;
    q.fill_spender_identity(&mut recs).unwrap();
    assert!(recs[0].spenders.is_empty());
    assert!(recs[0].spender_fks.is_empty());
}
