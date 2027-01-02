//! A promoted scripthash reads chain stats from its last-page header and a
//! page from the history list. A create-only key still joins and still stops
//! at `--max-sh-creates`.

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::{HistoryFilter, HistoryOrder};
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::TxApply;
use rbitcoin_store::scripthash_pages::ShHistoryStats;
use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
use rbitcoin_store::{script_hash, HeaderRecord, InputRecord, OutputRecord, TxRecord};

fn coinbase(
    h: u32,
    prev: Fk,
    parent_hash: Option<[u8; 32]>,
    script: Vec<u8>,
) -> (HeaderRecord, TxApply) {
    let version = 1;
    let timestamp = h + 1;
    let bits = 0x207fffff;
    let nonce = h;
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[4] = 0xab;
    let hash = match parent_hash {
        None => merkle,
        Some(ph) => {
            rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
        }
    };
    let header = HeaderRecord {
        prev_fk: prev,
        version,
        timestamp,
        bits,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    };
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = 0xcb;
    let ta = TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: 1,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![h as u8],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(50_0000_0000, script)],
    };
    (header, ta)
}

fn script_at(h: u32, script_a: &[u8], script_b: &[u8]) -> Vec<u8> {
    if h == 0 || h == 3 {
        script_a.to_vec()
    } else {
        script_b.to_vec()
    }
}

/// Heights 0 and 3 pay A. Heights 1 and 2 pay B, so B stays over the cap.
struct Connected {
    sh_a: [u8; 32],
    sh_b: [u8; 32],
    txid_old: [u8; 32],
    txid_new: [u8; 32],
    txid_mid: [u8; 32],
}

fn connect_pair(q: &rbitcoin_query::Query) -> Connected {
    let script_a = vec![0x51];
    let script_b = vec![0x52];
    let sh_a = script_hash(&script_a);
    let sh_b = script_hash(&script_b);
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut txid_old = [0u8; 32];
    let mut txid_mid = [0u8; 32];
    let mut txid_new = [0u8; 32];
    for h in 0..4u32 {
        let (header, ta) = coinbase(h, prev, parent, script_at(h, &script_a, &script_b));
        if h == 0 {
            txid_old = ta.tx.txid;
        }
        if h == 1 {
            txid_mid = ta.tx.txid;
        }
        if h == 3 {
            txid_new = ta.tx.txid;
        }
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    q.apply_sh_pending().unwrap();
    Connected {
        sh_a,
        sh_b,
        txid_old,
        txid_new,
        txid_mid,
    }
}

fn install_pair(
    q: &rbitcoin_query::Query,
    sh_a: &[u8; 32],
    txid_old: [u8; 32],
    txid_new: [u8; 32],
) {
    let older = q
        .store
        .get_fk_by_txid_tip(&txid_old)
        .unwrap()
        .expect("older coinbase");
    let newer = q
        .store
        .get_fk_by_txid_tip(&txid_new)
        .unwrap()
        .expect("newer coinbase");
    assert!(older.0 < newer.0, "chain order is fk order");
    let mut rows = vec![older, newer];
    let mut next = newer.0.saturating_add(1_000_000);
    while rows.len() < SH_MEGAKEY_MIN_FKS as usize {
        rows.push(Fk(next));
        next += 1;
    }
    let coin = 50_0000_0000i64;
    let stats = ShHistoryStats {
        tx_count: rows.len() as u32,
        funded_txo_count: 2,
        funded_txo_sum: coin * 2,
        spent_txo_count: 0,
        spent_txo_sum: 0,
    };
    q.store
        .scripthash
        .install_history(sh_a, &rows, rows.len() as u32, &stats, None)
        .unwrap();
    let got = q.scripthash_chain_stats(sh_a).unwrap();
    assert_eq!(got.tx_count, stats.tx_count);
    assert_eq!(got.funded_txo_count, 2);
    assert_eq!(got.funded_txo_sum, coin * 2);
    assert_eq!(got.spent_txo_count, 0);
    assert_eq!(got.spent_txo_sum, 0);
    assert_eq!(q.scripthash_balance(sh_a).unwrap().confirmed, coin * 2);
}

fn one_row(q: &rbitcoin_query::Query, sh: &[u8; 32], filter: &HistoryFilter) -> [u8; 32] {
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let page = q.scripthash_history_filtered_in(sh, filter, &view).unwrap();
    assert_eq!(page.rows.len(), 1, "cursor missing {}", page.cursor_missing);
    assert!(!page.cursor_missing);
    page.rows[0].txid
}

fn assert_pages(
    q: &rbitcoin_query::Query,
    sh_a: &[u8; 32],
    txid_old: [u8; 32],
    txid_new: [u8; 32],
    txid_mid: [u8; 32],
) {
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let newest = HistoryFilter {
        limit: Some(1),
        order: HistoryOrder::NewestFirst,
        ..HistoryFilter::open()
    };
    let summed = q
        .scripthash_history_summary_filtered_in(sh_a, &newest, &view)
        .expect("history page skips the create cap")
        .rows;
    assert_eq!(summed.len(), 1);
    assert_eq!(summed[0].txid, txid_new);
    assert_eq!(summed[0].value, 50_0000_0000);
    assert_eq!(one_row(q, sh_a, &newest), txid_new);
    let oldest = HistoryFilter {
        limit: Some(1),
        order: HistoryOrder::HeightAsc,
        ..HistoryFilter::open()
    };
    assert_eq!(one_row(q, sh_a, &oldest), txid_old);
    let after_new = HistoryFilter {
        after_txid: Some(txid_new),
        ..newest.clone()
    };
    assert_eq!(one_row(q, sh_a, &after_new), txid_old);
    let done = q
        .scripthash_history_filtered_in(
            sh_a,
            &HistoryFilter {
                after_txid: Some(txid_old),
                ..newest.clone()
            },
            &view,
        )
        .unwrap();
    assert!(done.rows.is_empty(), "the oldest cursor ends the walk");
    assert!(!done.cursor_missing);
    let window = HistoryFilter {
        from_height: 3,
        limit: Some(10),
        order: HistoryOrder::HeightAsc,
        ..HistoryFilter::open()
    };
    assert_eq!(one_row(q, sh_a, &window), txid_new);
    let foreign = HistoryFilter {
        after_txid: Some(txid_mid),
        after_absent_keeps_older: true,
        ..newest.clone()
    };
    let foreign_page = q
        .scripthash_history_filtered_in(sh_a, &foreign, &view)
        .unwrap();
    assert!(
        foreign_page.cursor_missing,
        "the cursor is on the other script"
    );
    assert_eq!(foreign_page.rows.len(), 1);
    assert_eq!(foreign_page.rows[0].txid, txid_old);
    let missing = q
        .scripthash_history_filtered_in(
            sh_a,
            &HistoryFilter {
                after_txid: Some([0x11; 32]),
                ..newest
            },
            &view,
        )
        .unwrap();
    assert!(missing.rows.is_empty());
    assert!(missing.cursor_missing);
}

fn assert_still_capped(q: &rbitcoin_query::Query, sh_a: &[u8; 32], sh_b: &[u8; 32]) {
    let err = q.scripthash_listunspent(sh_a).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::ShCreatesCap { creates, cap: 1 } if creates > 1),
        "listunspent of a history key still stops at the cap: {err}"
    );
    let err = q.scripthash_history(sh_a).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::ShCreatesCap { creates, cap: 1 } if creates > 1),
        "an unpaged history dump still stops at the cap: {err}"
    );
    let err = q.scripthash_chain_stats(sh_b).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::ShCreatesCap { .. }),
        "a create-only key still joins and still stops at the cap: {err}"
    );
}

#[test]
fn history_list_serves_stats_and_a_page_without_the_create_cap() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-history-read");
    let _keep = dir;
    q.set_spend_index(true);
    let chain = connect_pair(&q);
    install_pair(&q, &chain.sh_a, chain.txid_old, chain.txid_new);
    let (_fk, ancestor) = q.header_at_height(Height(1)).unwrap().expect("height 1");
    let ancestor = q
        .pin_sh_chain_view_at(&ancestor.hash)
        .unwrap()
        .expect("ancestor view");
    let at_one = q.scripthash_chain_stats_in(&chain.sh_a, &ancestor).unwrap();
    assert_eq!(at_one.tx_count, 1);
    assert_eq!(at_one.funded_txo_count, 1);
    assert_eq!(at_one.funded_txo_sum, 50_0000_0000);
    assert_eq!(
        q.scripthash_balance_in(&chain.sh_a, &ancestor)
            .unwrap()
            .confirmed,
        50_0000_0000
    );
    q.set_max_sh_creates(1);
    let tip = q
        .scripthash_chain_stats(&chain.sh_a)
        .expect("tip stats of a history key skip the create cap");
    assert_eq!(tip.funded_txo_count, 2);
    assert_eq!(tip.funded_txo_sum, 100_0000_0000);
    assert_eq!(
        q.scripthash_balance(&chain.sh_a)
            .expect("balance of a history key skips the create cap")
            .confirmed,
        tip.funded_txo_sum - tip.spent_txo_sum
    );
    assert_pages(
        &q,
        &chain.sh_a,
        chain.txid_old,
        chain.txid_new,
        chain.txid_mid,
    );
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let err = q
        .scripthash_history_filtered_in(
            &chain.sh_b,
            &HistoryFilter {
                limit: Some(1),
                order: HistoryOrder::NewestFirst,
                ..HistoryFilter::open()
            },
            &view,
        )
        .unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::ShCreatesCap { .. }),
        "a limited page of a create-only key over the cap still stops: {err}"
    );
    assert_still_capped(&q, &chain.sh_a, &chain.sh_b);
}

fn pad_history(real: &[Fk]) -> Vec<Fk> {
    let mut rows = real.to_vec();
    let mut next = real
        .last()
        .map(|fk| fk.0)
        .unwrap_or(0)
        .saturating_add(1_000_000);
    while rows.len() < SH_MEGAKEY_MIN_FKS as usize {
        rows.push(Fk(next));
        next += 1;
    }
    rows
}

#[test]
fn history_list_nets_a_spend_and_streams_the_list() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-history-spend");
    let _keep = dir;
    q.set_spend_index(true);
    let script_a = vec![0x51];
    let sh_a = script_hash(&script_a);
    let (header, coin) = coinbase(0, Fk::NULL, None, script_a);
    let txid_coin = coin.tx.txid;
    let prev = q.connect_block(Height(0), &header, &[coin]).unwrap();
    let create_fk = q
        .store
        .get_fk_by_txid_tip(&txid_coin)
        .unwrap()
        .expect("coinbase fk");
    let (header, mut spend) = coinbase(1, prev, Some(header.hash), vec![0x53]);
    spend.tx.txid[31] = 0x5e;
    spend.inputs[0].prev_txid = txid_coin;
    spend.inputs[0].parent = rbitcoin_store::InputParent::Prevout { create_fk, vout: 0 };
    let txid_spend = spend.tx.txid;
    q.connect_block(Height(1), &header, &[spend]).unwrap();
    let spend_fk = q
        .store
        .get_fk_by_txid_tip(&txid_spend)
        .unwrap()
        .expect("spend fk");
    let rows = pad_history(&[create_fk, spend_fk]);
    let coin = 50_0000_0000i64;
    q.store
        .scripthash
        .install_history(
            &sh_a,
            &rows,
            rows.len() as u32,
            &ShHistoryStats {
                tx_count: rows.len() as u32,
                funded_txo_count: 1,
                funded_txo_sum: coin,
                spent_txo_count: 1,
                spent_txo_sum: coin,
            },
            None,
        )
        .unwrap();
    assert!(
        q.scripthash_listunspent(&sh_a).unwrap().is_empty(),
        "a spent output is not a utxo"
    );
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let newest = HistoryFilter {
        limit: Some(1),
        order: HistoryOrder::NewestFirst,
        ..HistoryFilter::open()
    };
    let summed = q
        .scripthash_history_summary_filtered_in(&sh_a, &newest, &view)
        .unwrap()
        .rows;
    assert_eq!(summed.len(), 1);
    assert_eq!(summed[0].txid, txid_spend);
    assert_eq!(summed[0].value, -coin);
    let mut walk = rbitcoin_query::scripthash::ShHistoryWalk::new(&sh_a, &view, 1);
    let first = walk.next_rows(&q).unwrap().expect("coinbase row");
    assert_eq!(first[0].txid, txid_coin);
    let second = walk.next_rows(&q).unwrap().expect("spend row");
    assert_eq!(second[0].txid, txid_spend);
    assert!(walk.next_rows(&q).unwrap().is_none());
}

/// One block of confirmed rows, enough to fill more than one history page.
fn connect_long(q: &rbitcoin_query::Query, n: u32) -> ([u8; 32], Vec<[u8; 32]>) {
    let script = vec![0x51];
    let sh = script_hash(&script);
    let mut txs = Vec::with_capacity(n as usize);
    for i in 0..n {
        let mut txid = [0u8; 32];
        txid[0..4].copy_from_slice(&i.to_le_bytes());
        txid[31] = 0xcb;
        let parent = if i == 0 {
            rbitcoin_store::InputParent::Coinbase
        } else {
            rbitcoin_store::InputParent::Prevout {
                create_fk: Fk(1),
                vout: 0,
            }
        };
        let prev_txid = if i == 0 {
            [0u8; 32]
        } else {
            let mut id = [0u8; 32];
            id[31] = 0xcb;
            id
        };
        txs.push(TxApply {
            tx: rbitcoin_store::TxRecord {
                txid,
                version: 1,
                locktime: 0,
                input_count: 1,
                output_count: 1,
            },
            inputs: vec![rbitcoin_store::InputRecord {
                prev_txid,
                parent,
                sequence: u32::MAX,
                script_sig: vec![i as u8],
                witness: vec![],
            }],
            outputs: vec![rbitcoin_store::OutputRecord::unspent(
                50_0000_0000,
                script.clone(),
            )],
        });
    }
    let (header, _) = coinbase(0, Fk::NULL, None, script);
    q.connect_block(Height(0), &header, &txs).unwrap();
    (sh, txs.into_iter().map(|t| t.tx.txid).collect())
}

fn install_long(q: &rbitcoin_query::Query, sh: &[u8; 32], txids: &[[u8; 32]]) -> Vec<Fk> {
    let mut rows = Vec::with_capacity(txids.len());
    for txid in txids {
        rows.push(
            q.store
                .get_fk_by_txid_tip(txid)
                .unwrap()
                .expect("connected fk"),
        );
    }
    for w in rows.windows(2) {
        assert!(w[0].0 < w[1].0, "block order is fk order");
    }
    let coin = 50_0000_0000i64;
    let n = rows.len() as u32;
    q.store
        .scripthash
        .install_history(
            sh,
            &rows,
            n,
            &ShHistoryStats {
                tx_count: n,
                funded_txo_count: n,
                funded_txo_sum: coin.saturating_mul(i64::from(n)),
                spent_txo_count: 0,
                spent_txo_sum: 0,
            },
            None,
        )
        .unwrap();
    rows
}

fn summary_page(
    q: &rbitcoin_query::Query,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    filter: &HistoryFilter,
) -> rbitcoin_query::scripthash::FilteredHistory<rbitcoin_query::ScriptHashTxSummary> {
    rbitcoin_store::scripthash::reset_sh_body_page_reads();
    q.scripthash_history_summary_filtered_in(sh, filter, view)
        .unwrap()
}

/// A limited page matches the same slice of a full ordered scan, and the
/// body pages it reads stay a handful no matter how long the list is.
#[test]
fn history_list_pages_seek_instead_of_reading_the_extent() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-history-seek");
    let _keep = dir;
    let n = 6_000u32;
    let (sh, txids) = connect_long(&q, n);
    let _rows = install_long(&q, &sh, &txids);
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let full = q
        .scripthash_history_filtered_in(
            &sh,
            &HistoryFilter {
                order: HistoryOrder::HeightAsc,
                ..HistoryFilter::open()
            },
            &view,
        )
        .unwrap();
    assert_eq!(
        full.rows.len(),
        n as usize,
        "the scan is every confirmed row"
    );
    rbitcoin_store::scripthash::reset_sh_body_page_reads();
    let _ = q.store.scripthash.create_fks(&sh).unwrap();
    let full_pages = rbitcoin_store::scripthash::sh_body_page_reads();
    assert!(
        full_pages > 2,
        "the list occupies more than one body page ({full_pages})"
    );
    let limit = 25usize;
    let check = |order: HistoryOrder, start: usize| {
        let filter = HistoryFilter {
            limit: Some(limit),
            order,
            ..HistoryFilter::open()
        };
        let page = summary_page(&q, &sh, &view, &filter);
        assert!(!page.cursor_missing);
        assert_eq!(page.rows.len(), limit);
        let end = full.rows.len() - start;
        let expect: Vec<[u8; 32]> = match order {
            HistoryOrder::HeightAsc => full.rows[start..start + limit]
                .iter()
                .map(|r| r.txid)
                .collect(),
            HistoryOrder::NewestFirst => full.rows[end - limit..end]
                .iter()
                .rev()
                .map(|r| r.txid)
                .collect(),
        };
        for (got, want) in page.rows.iter().zip(expect.iter()) {
            assert_eq!(got.txid, *want);
            assert_eq!(got.value, row_value(want));
        }
        let reads = rbitcoin_store::scripthash::sh_body_page_reads();
        assert!(
            reads <= 2,
            "a page of {limit} read {reads} body pages; the full list read {full_pages}"
        );
        page
    };
    let newest = check(HistoryOrder::NewestFirst, 0);
    let older = HistoryFilter {
        after_txid: Some(newest.rows.last().unwrap().txid),
        limit: Some(limit),
        order: HistoryOrder::NewestFirst,
        ..HistoryFilter::open()
    };
    let older_page = summary_page(&q, &sh, &view, &older);
    assert!(!older_page.cursor_missing);
    assert_eq!(older_page.rows.len(), limit);
    let end = full.rows.len() - limit;
    for (got, want) in older_page
        .rows
        .iter()
        .zip(full.rows[end - limit..end].iter().rev())
    {
        assert_eq!(got.txid, want.txid);
        assert_eq!(got.value, row_value(&want.txid));
    }
    assert!(rbitcoin_store::scripthash::sh_body_page_reads() <= 2);
    let oldest = check(HistoryOrder::HeightAsc, 0);
    let next = HistoryFilter {
        after_txid: Some(oldest.rows.last().unwrap().txid),
        limit: Some(limit),
        order: HistoryOrder::HeightAsc,
        ..HistoryFilter::open()
    };
    let next_page = summary_page(&q, &sh, &view, &next);
    assert!(!next_page.cursor_missing);
    assert_eq!(next_page.rows.len(), limit);
    for (got, want) in next_page
        .rows
        .iter()
        .zip(full.rows[limit..limit * 2].iter())
    {
        assert_eq!(got.txid, want.txid);
        assert_eq!(got.value, row_value(&want.txid));
    }
    assert!(rbitcoin_store::scripthash::sh_body_page_reads() <= 2);
    for order in [HistoryOrder::NewestFirst, HistoryOrder::HeightAsc] {
        let empty = summary_page(
            &q,
            &sh,
            &view,
            &HistoryFilter {
                limit: Some(0),
                order,
                ..HistoryFilter::open()
            },
        );
        assert!(empty.rows.is_empty(), "limit 0 is an empty page");
        assert!(!empty.cursor_missing);
        assert_eq!(
            rbitcoin_store::scripthash::sh_body_page_reads(),
            0,
            "limit 0 does not walk the extent"
        );
    }
    assert_offset_seeks(&q, &sh, &view, &txids, full_pages);
}

/// The pages at `offsets` of `all` (chain order) in both orders.
fn assert_offset_pages(
    q: &rbitcoin_query::Query,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    all: &[[u8; 32]],
    offsets: &[usize],
) {
    let mut newest = all.to_vec();
    newest.reverse();
    for (order, rows) in [
        (HistoryOrder::HeightAsc, all),
        (HistoryOrder::NewestFirst, &newest[..]),
    ] {
        for &offset in offsets {
            for limit in [1, 25] {
                let filter = HistoryFilter {
                    limit: Some(limit),
                    order,
                    ..HistoryFilter::open()
                };
                let got: Vec<_> = q
                    .scripthash_history_offset_in(sh, &filter, offset, view)
                    .unwrap()
                    .expect("a history key")
                    .iter()
                    .map(|row| row.txid)
                    .collect();
                let want: Vec<_> = rows.iter().skip(offset).take(limit).copied().collect();
                assert_eq!(got, want, "{order:?} offset {offset} limit {limit}");
            }
        }
    }
}

/// `offset` starts a page at a row number: a walk over every list page is the
/// full list, with the create cap below it, and a page near either end reads
/// fewer list pages than the list has.
fn assert_offset_seeks(
    q: &rbitcoin_query::Query,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    all: &[[u8; 32]],
    full_pages: usize,
) {
    q.set_max_sh_creates(100);
    let end = all.len();
    assert_offset_pages(q, sh, view, all, &[0, 1, end / 2, end - 1, end, end + 1]);
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        let page = |offset: usize, limit: usize| {
            let filter = HistoryFilter {
                limit: Some(limit),
                order,
                ..HistoryFilter::open()
            };
            rbitcoin_store::scripthash::reset_sh_body_page_reads();
            q.scripthash_history_offset_in(sh, &filter, offset, view)
                .unwrap()
                .expect("a history key")
        };
        let mut walked: Vec<[u8; 32]> = (0..end)
            .step_by(1000)
            .flat_map(|offset| page(offset, 1000))
            .map(|row| row.txid)
            .collect();
        if order == HistoryOrder::NewestFirst {
            walked.reverse();
        }
        assert_eq!(walked, all, "{order:?}");
        // The newest list page comes with the head read, the oldest is one more.
        let ends = match order {
            HistoryOrder::HeightAsc => [(0, 2), (end - 25, 1)],
            HistoryOrder::NewestFirst => [(0, 1), (end - 25, 2)],
        };
        for (offset, most) in ends {
            page(offset, 25);
            let reads = rbitcoin_store::scripthash::sh_body_page_reads();
            assert!(
                reads <= most && reads < full_pages,
                "{order:?} offset {offset} read {reads} of {full_pages} list pages"
            );
        }
    }
}

/// Blocks above the watermark are a pending suffix of a history list. A
/// limited page seeks that suffix instead of reading every body page.
#[test]
#[allow(clippy::cognitive_complexity)] // one pending-suffix seek matrix
fn history_page_seeks_across_a_pending_suffix() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-history-pending-seek");
    let _keep = dir;
    let script_a = vec![0x51];
    let script_b = vec![0x52];
    let script_c = vec![0x53];
    let sh = script_hash(&script_a);
    let mut prev = Fk::NULL;
    let mut parent = None;
    for h in 0..=260u32 {
        let script = if h == 5 {
            script_b.clone()
        } else if h == 260 {
            script_c.clone()
        } else {
            script_a.clone()
        };
        let (header, ta) = coinbase(h, prev, parent, script);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    let txid = |h: u32| {
        let mut id = [0u8; 32];
        id[0..4].copy_from_slice(&h.to_le_bytes());
        id[31] = 0xcb;
        id
    };
    let fk = |h: u32| {
        q.store
            .get_fk_by_txid_tip(&txid(h))
            .unwrap()
            .expect("connected fk")
    };
    let mut rows = Vec::new();
    for h in 0..=257u32 {
        if h == 5 {
            continue;
        }
        rows.push(fk(h));
    }
    assert_eq!(rows.len(), SH_MEGAKEY_MIN_FKS as usize);
    let n = rows.len() as u32;
    let coin = 50_0000_0000i64;
    q.store
        .scripthash
        .install_history(
            &sh,
            &rows,
            n,
            &ShHistoryStats {
                tx_count: n,
                funded_txo_count: n,
                funded_txo_sum: coin.saturating_mul(i64::from(n)),
                spent_txo_count: 0,
                spent_txo_sum: 0,
            },
            None,
        )
        .unwrap();
    q.set_sh_indexed_through_height(Some(257));
    let view = q.pin_chain_view().unwrap().expect("tip");
    assert_eq!(view.height.0, 260);
    let full = q
        .scripthash_history_filtered_in(
            &sh,
            &HistoryFilter {
                order: HistoryOrder::HeightAsc,
                ..HistoryFilter::open()
            },
            &view,
        )
        .unwrap();
    let ids: Vec<[u8; 32]> = full.rows.iter().map(|row| row.txid).collect();
    assert_eq!(ids.first().copied(), Some(txid(0)));
    assert_eq!(
        ids.last().copied(),
        Some(txid(259)),
        "pending rows join the list"
    );
    assert!(!ids.contains(&txid(5)), "the foreign mid fk is not a row");
    assert!(!ids.contains(&txid(260)), "a later foreign fk is not a row");
    let page = |order: HistoryOrder, limit: usize, after: Option<[u8; 32]>, keep_older: bool| {
        q.scripthash_history_summary_filtered_in(
            &sh,
            &HistoryFilter {
                limit: Some(limit),
                order,
                after_txid: after,
                after_absent_keeps_older: keep_older,
                ..HistoryFilter::open()
            },
            &view,
        )
        .unwrap()
    };
    let txids_of = |rows: &[rbitcoin_query::ScriptHashTxSummary]| -> Vec<[u8; 32]> {
        rows.iter().map(|row| row.txid).collect()
    };
    let newest = page(HistoryOrder::NewestFirst, 1, None, false);
    assert_eq!(txids_of(&newest.rows), vec![txid(259)]);
    assert!(!newest.cursor_missing);
    let oldest = page(HistoryOrder::HeightAsc, 1, None, false);
    assert_eq!(txids_of(&oldest.rows), vec![txid(0)]);
    let all_asc = page(HistoryOrder::HeightAsc, ids.len(), None, false);
    assert_eq!(txids_of(&all_asc.rows), ids);
    let mut reversed = ids.clone();
    reversed.reverse();
    let all_new = page(HistoryOrder::NewestFirst, ids.len(), None, false);
    assert_eq!(txids_of(&all_new.rows), reversed);
    let after_pending = page(HistoryOrder::HeightAsc, 10, Some(txid(258)), false);
    assert_eq!(txids_of(&after_pending.rows), vec![txid(259)]);
    assert!(!after_pending.cursor_missing);
    let before_pending = page(HistoryOrder::NewestFirst, ids.len(), Some(txid(259)), false);
    let mut without_tip = reversed.clone();
    without_tip.remove(0);
    assert_eq!(txids_of(&before_pending.rows), without_tip);
    let absent_high = page(HistoryOrder::NewestFirst, 10, Some(txid(260)), false);
    assert!(absent_high.rows.is_empty());
    assert!(absent_high.cursor_missing);
    let keep_high = page(HistoryOrder::HeightAsc, ids.len(), Some(txid(260)), true);
    assert_eq!(txids_of(&keep_high.rows), ids);
    assert!(keep_high.cursor_missing);
    let keep_high_new = page(HistoryOrder::NewestFirst, ids.len(), Some(txid(260)), true);
    assert_eq!(txids_of(&keep_high_new.rows), reversed);
    assert!(keep_high_new.cursor_missing);
    let hole = page(HistoryOrder::HeightAsc, 10, Some(txid(5)), false);
    assert!(hole.rows.is_empty());
    assert!(hole.cursor_missing);
    let hole_keep = page(HistoryOrder::HeightAsc, ids.len(), Some(txid(5)), true);
    assert_eq!(txids_of(&hole_keep.rows), ids[..5]);
    assert!(hole_keep.cursor_missing);
    let hole_new = page(HistoryOrder::NewestFirst, 3, Some(txid(5)), true);
    assert_eq!(txids_of(&hole_new.rows), vec![txid(4), txid(3), txid(2)]);
    let tail = page(HistoryOrder::HeightAsc, 10, Some(txid(257)), false);
    assert_eq!(txids_of(&tail.rows), vec![txid(258), txid(259)]);
    assert!(!tail.cursor_missing);
    let early = page(HistoryOrder::HeightAsc, 1, Some(txid(0)), false);
    assert_eq!(txids_of(&early.rows), vec![txid(1)]);
    let back = page(HistoryOrder::NewestFirst, 3, Some(txid(20)), false);
    assert_eq!(txids_of(&back.rows), vec![txid(19), txid(18), txid(17)]);
    let offsets: Vec<usize> = (0..=ids.len() + 1).collect();
    assert_offset_pages(&q, &sh, &view, &ids, &offsets);
    // A view below the tip ends the list at its height, inside the list or in
    // the pending suffix.
    for height in [100u32, 257, 258] {
        let at = rbitcoin_query::ChainView {
            height: Height(height),
            ..view
        };
        let cut = (0..=height).filter(|h| *h != 5).count();
        assert_offset_pages(&q, &sh, &at, &ids[..cut], &[0, 1, cut / 2, cut - 1, cut]);
    }
}

/// The coinbase pays the script. Every later row spends that coin and pays it
/// again, so the net is zero.
fn row_value(txid: &[u8; 32]) -> i64 {
    let i = u32::from_le_bytes([txid[0], txid[1], txid[2], txid[3]]);
    if i == 0 {
        50_0000_0000
    } else {
        0
    }
}

/// An empty confirmed list is the end of the walk while the pin is live, and
/// `Stale` when the pin's block has left the chain.
#[test]
fn history_walk_of_an_empty_list_reports_a_moved_view() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-history-empty-walk");
    let _keep = dir;
    let (header, coin) = coinbase(0, Fk::NULL, None, vec![0x51]);
    q.connect_block(Height(0), &header, &[coin]).unwrap();
    let sh = [0xab; 32];
    let rows = pad_history(&[]);
    q.store
        .scripthash
        .install_history(
            &sh,
            &rows,
            rows.len() as u32,
            &ShHistoryStats {
                tx_count: rows.len() as u32,
                funded_txo_count: 0,
                funded_txo_sum: 0,
                spent_txo_count: 0,
                spent_txo_sum: 0,
            },
            None,
        )
        .unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("view");
    let mut live = rbitcoin_query::scripthash::ShHistoryWalk::new(&sh, &view, 1);
    assert!(live.next_rows(&q).unwrap().is_none());
    rbitcoin_query::chain_view::before_next_still_live(|query| {
        query.disconnect_tip().unwrap();
    });
    let mut walk = rbitcoin_query::scripthash::ShHistoryWalk::new(&sh, &view, 1);
    let err = walk.next_rows(&q).unwrap_err();
    assert!(matches!(err, rbitcoin_store::StoreError::Stale(_)), "{err}");
}

fn apply_pending_sh_jobs(q: &rbitcoin_query::Query) {
    while let Some(job) = q.take_sh_job_for_apply() {
        q.apply_sh_job(&job).unwrap();
        q.finish_sh_job(&job);
    }
}

fn connect_block_with_sh_apply(
    q: &rbitcoin_query::Query,
    h: u32,
    header: &HeaderRecord,
    txs: &[TxApply],
) -> Fk {
    let hfk = q.connect_block(Height(h), header, txs).unwrap();
    apply_pending_sh_jobs(q);
    hfk
}

fn make_coinbase_tx(h: u32, txid: [u8; 32], outputs: Vec<OutputRecord>) -> TxApply {
    let output_count = outputs.len() as u32;
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![h as u8],
            witness: vec![],
        }],
        outputs,
    }
}

fn make_spend_tx(
    txid: [u8; 32],
    prev_txid: [u8; 32],
    prev_vout: u32,
    outputs: Vec<OutputRecord>,
) -> TxApply {
    let output_count = outputs.len() as u32;
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count,
        },
        inputs: vec![InputRecord {
            prev_txid,
            parent: rbitcoin_store::InputParent::Unlinked { vout: prev_vout },
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs,
    }
}

fn make_header(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> HeaderRecord {
    let version = 1;
    let timestamp = h + 1;
    let bits = 0x207fffff;
    let nonce = h;
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[4] = 0xcd;
    let hash = match parent_hash {
        None => merkle,
        Some(ph) => {
            rbitcoin_store::block_header_hash(version, &ph, &merkle, timestamp, bits, nonce)
        }
    };
    HeaderRecord {
        prev_fk: prev,
        version,
        timestamp,
        bits,
        nonce,
        merkle_root: merkle,
        hash,
        size: 0,
        weight: 0,
    }
}

fn make_txid(tag: u32, kind: u8) -> [u8; 32] {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&tag.to_le_bytes());
    txid[31] = kind;
    txid
}

#[test]
fn live_256_to_257_auto_promotes_with_spends_and_skips_op_return() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-live-257-promote");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    let script = vec![0x51];
    let sh = script_hash(&script);
    let op_return = vec![0x6a, 0x04, 1, 2, 3, 4];
    let op_sh = script_hash(&op_return);

    // Block 0: genesis coinbase (excluded from history stats).
    let genesis_id = make_txid(0, 0xcb);
    q.set_genesis_coinbase_txid(genesis_id);
    let h0 = make_header(0, Fk::NULL, None);
    let cb0 = make_coinbase_tx(
        0,
        genesis_id,
        vec![OutputRecord::unspent(50_0000_0000, vec![0x52])],
    );
    let mut prev_fk = connect_block_with_sh_apply(&q, 0, &h0, &[cb0]);
    let mut prev_hash = h0.hash;

    // Blocks 1..=256: 256 creates to `sh` (stays ver=2) and 256 OP_RETURN creates.
    let first_txid = make_txid(1, 0xcb);
    let second_txid = make_txid(2, 0xcb);
    let mut last_txid = genesis_id;
    for h in 1..=256u32 {
        let hdr = make_header(h, prev_fk, Some(prev_hash));
        let cb_id = make_txid(h, 0xcb);
        let cb = make_coinbase_tx(
            h,
            cb_id,
            vec![
                OutputRecord::unspent(1000, script.clone()),
                OutputRecord::unspent(0, op_return.clone()),
            ],
        );
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = hdr.hash;
        last_txid = cb_id;
    }
    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_none(),
        "256 creates must remain ver=2"
    );
    assert!(
        q.store.scripthash.history_stats(&op_sh).unwrap().is_none(),
        "256 OP_RETURN creates must remain ver=2"
    );

    // Block 257: create #257 (cb257), spend-only tx (spends block 256), AND a
    // self-spend tx (spends block 2 and pays `sh` back).
    // Block 258: spend of block 1 (must NOT be included when applying job 257).
    let h257 = make_header(257, prev_fk, Some(prev_hash));
    let cb257 = make_coinbase_tx(
        257,
        make_txid(257, 0xcb),
        vec![
            OutputRecord::unspent(1000, script.clone()),
            OutputRecord::unspent(0, op_return.clone()),
        ],
    );
    let spend257 = make_spend_tx(
        make_txid(257, 0x55),
        last_txid,
        0,
        vec![OutputRecord::unspent(900, vec![0x53])],
    );
    let self_spend257 = make_spend_tx(
        make_txid(257, 0x56),
        second_txid,
        0,
        vec![OutputRecord::unspent(950, script.clone())],
    );
    q.commit_class_a_only(&h257, &[cb257, spend257, self_spend257])
        .unwrap();
    let fk257 = q.confirm_block(Height(257), &h257.hash).unwrap();

    let h258 = make_header(258, fk257, Some(h257.hash));
    let cb258 = make_coinbase_tx(
        258,
        make_txid(258, 0xcb),
        vec![OutputRecord::unspent(500, vec![0x54])],
    );
    let spend258 = make_spend_tx(
        make_txid(258, 0x55),
        first_txid,
        0,
        vec![OutputRecord::unspent(900, vec![0x53])],
    );
    q.commit_class_a_only(&h258, &[cb258, spend258]).unwrap();
    q.confirm_block(Height(258), &h258.hash).unwrap();

    q.release_queued_sh_writebehind();

    // Apply ONLY block 257's SH job: must include self-spend once in tx_count
    // and must NOT include block 258's future spend.
    let job257 = q.take_sh_job_for_apply().expect("job 257");
    assert_eq!(job257.height.0, 257);
    q.apply_sh_job(&job257).unwrap();
    q.finish_sh_job(&job257);

    let stats257 = q
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("257th create must auto-promote to ver=3");
    assert_eq!(stats257.funded_txo_count, 258);
    assert_eq!(stats257.funded_txo_sum, 257_950);
    assert_eq!(stats257.spent_txo_count, 2);
    assert_eq!(stats257.spent_txo_sum, 2000);
    // 256 creates + cb257 + spend257 + self_spend257 = 259 (self_spend257 counted once).
    assert_eq!(stats257.tx_count, 259);
    assert_eq!(
        q.store.scripthash.utxo_ckpt_height(&sh).unwrap(),
        u32::MAX,
        "live promotion leaves checkpoint empty"
    );
    assert!(
        q.store.scripthash.history_stats(&op_sh).unwrap().is_none(),
        "OP_RETURN crossing must not promote to ver=3"
    );

    // Apply block 258's SH job: must append the spend cleanly without double-counting.
    let job258 = q.take_sh_job_for_apply().expect("job 258");
    assert_eq!(job258.height.0, 258);
    q.apply_sh_job(&job258).unwrap();
    q.finish_sh_job(&job258);

    let stats258 = q.store.scripthash.history_stats(&sh).unwrap().unwrap();
    assert_eq!(stats258.funded_txo_count, 258);
    assert_eq!(stats258.spent_txo_count, 3);
    assert_eq!(stats258.spent_txo_sum, 3000);
    assert_eq!(stats258.tx_count, 260);
    assert!(q.sh_history_available());
}

#[test]
fn ver3_disconnect_removes_creates_spends_and_self_spends() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-ver3-disconnect");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    let script = vec![0x51];
    let sh = script_hash(&script);
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    let mut txids = Vec::new();
    for h in 0..=257u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let id = make_txid(h, 0xcb);
        let cb = make_coinbase_tx(h, id, vec![OutputRecord::unspent(1000, script.clone())]);
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
        txids.push(id);
    }
    let stats_before = q
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("ver=3");
    let bal_before = q.scripthash_balance(&sh).unwrap();
    let chain_before = q.scripthash_chain_stats(&sh).unwrap();

    // Connect a block containing a create, a spend-only tx, and a self-spend tx.
    let h258 = make_header(258, prev_fk, prev_hash);
    let cb258 = make_coinbase_tx(
        258,
        make_txid(258, 0xcb),
        vec![OutputRecord::unspent(1200, script.clone())],
    );
    let spend_only = make_spend_tx(
        make_txid(258, 0x55),
        txids[10],
        0,
        vec![OutputRecord::unspent(900, vec![0x53])],
    );
    let self_spend = make_spend_tx(
        make_txid(258, 0x56),
        txids[11],
        0,
        vec![OutputRecord::unspent(850, script.clone())],
    );
    connect_block_with_sh_apply(&q, 258, &h258, &[cb258, spend_only, self_spend]);

    let stats_after = q.store.scripthash.history_stats(&sh).unwrap().unwrap();
    assert_eq!(stats_after.tx_count, stats_before.tx_count + 3);
    assert_eq!(
        stats_after.funded_txo_count,
        stats_before.funded_txo_count + 2
    );
    assert_eq!(
        stats_after.funded_txo_sum,
        stats_before.funded_txo_sum + 2050
    );
    assert_eq!(
        stats_after.spent_txo_count,
        stats_before.spent_txo_count + 2
    );
    assert_eq!(stats_after.spent_txo_sum, stats_before.spent_txo_sum + 2000);

    // Disconnect block 258: stats and balance must return exactly to block 257 values.
    q.disconnect_tip().unwrap();
    assert_eq!(
        q.store.scripthash.history_stats(&sh).unwrap(),
        Some(stats_before)
    );
    assert_eq!(q.scripthash_balance(&sh).unwrap(), bal_before);
    assert_eq!(q.scripthash_chain_stats(&sh).unwrap(), chain_before);
    assert!(q.sh_history_available());
}

#[test]
fn live_257_crossing_skips_disordered_heights() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-disordered-257");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    let script = vec![0x51];
    let sh = script_hash(&script);

    // Commit genesis normally, then commit a height-2 header BEFORE a height-1
    // header so tx_fk(h=2) < tx_fk(h=1) (simulating a legacy pre-upgrade inversion).
    let h0 = make_header(0, Fk::NULL, None);
    let cb0 = make_coinbase_tx(
        0,
        make_txid(0, 0xcb),
        vec![OutputRecord::unspent(1000, vec![0x52])],
    );
    let fk0 = connect_block_with_sh_apply(&q, 0, &h0, &[cb0]);
    let h2 = make_header(2, fk0, Some(h0.hash));
    let cb2 = make_coinbase_tx(
        2,
        make_txid(2, 0xcb),
        vec![OutputRecord::unspent(1000, script.clone())],
    );
    let h1 = make_header(1, fk0, Some(h0.hash));
    let cb1 = make_coinbase_tx(
        1,
        make_txid(1, 0xcb),
        vec![OutputRecord::unspent(1000, script.clone())],
    );
    let fk2 = q.commit_class_a_only(&h2, &[cb2]).unwrap();
    let fk1 = q.commit_class_a_only(&h1, &[cb1]).unwrap();
    let (h2_first, h2_n) = q.store.header_txs.get_range(fk2).unwrap().unwrap();
    let (h1_first, h1_n) = q.store.header_txs.get_range(fk1).unwrap().unwrap();
    assert!(
        h2_first.0 < h1_first.0,
        "height-2 tx_fk must precede height-1"
    );
    {
        let w = rbitcoin_store::ClassCWrite::new();
        q.store.confirmed.set(&w, Height(1), fk1).unwrap();
        q.store.confirmed.set(&w, Height(2), fk2).unwrap();
        q.store
            .strong_tx
            .set_strong_range(&w, h2_first, h2_n, fk2)
            .unwrap();
        q.store
            .strong_tx
            .set_strong_range(&w, h1_first, h1_n, fk1)
            .unwrap();
        q.store.flush_class_c_tip().unwrap();
    }
    q.seed_published_tip().unwrap();
    // Seed the two inverted fks into scripthash, then append 256 more creates to trigger spill.
    q.store
        .scripthash
        .put_create_batch_append(&[
            rbitcoin_store::ScriptHashRecord::from_fk(sh, h2_first),
            rbitcoin_store::ScriptHashRecord::from_fk(sh, h1_first),
        ])
        .unwrap();
    let mut prev_fk = fk2;
    let mut prev_hash = h2.hash;
    for h in 3..=258u32 {
        let hdr = make_header(h, prev_fk, Some(prev_hash));
        let cb = make_coinbase_tx(
            h,
            make_txid(h, 0xcb),
            vec![OutputRecord::unspent(1000, script.clone())],
        );
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = hdr.hash;
    }
    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_none(),
        "legacy disordered height ordering must stay ver=2 without failing confirm"
    );
    assert!(q.sh_history_available());
}

#[test]
fn live_257_crossing_skips_promotion_while_spend_annotate_pending() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-pending-guard");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();

    let script = vec![0x51];
    let sh = script_hash(&script);
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=255u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb = make_coinbase_tx(
            h,
            make_txid(h, 0xcb),
            vec![OutputRecord::unspent(1000, script.clone())],
        );
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_none());

    let h256 = make_header(256, prev_fk, prev_hash);
    let cb256 = make_coinbase_tx(
        256,
        make_txid(256, 0xcb),
        vec![OutputRecord::unspent(1000, script.clone())],
    );
    q.commit_class_a_only(&h256, &[cb256]).unwrap();
    q.confirm_block(Height(256), &h256.hash).unwrap();

    let tok = q.store().note_spend_annotate_pending(256);
    q.apply_sh_pending().unwrap();
    q.store().clear_spend_annotate_pending(tok);

    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_none(),
        "spilled key must stay ver=2 while spend_annotate_pending covers height"
    );
    assert!(q.sh_history_available());
}

#[test]
fn open_clamp_degrades_when_utxo_side_exists() {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-open-clamp-ver3");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    let script = vec![0x51];
    let sh = script_hash(&script);
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=257u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb = make_coinbase_tx(
            h,
            make_txid(h, 0xcb),
            vec![OutputRecord::unspent(1000, script.clone())],
        );
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_some());
    assert!(q.store.scripthash.utxo_side_exists());
    q.flush_for_shutdown().unwrap();
    drop(q);

    // Cut confirmed tip below include_hwm while keeping the archive intact.
    {
        let s = rbitcoin_store::Store::open_tiny(dir.path()).unwrap();
        let w = rbitcoin_store::ClassCWrite::new();
        for h in (250..=257).rev() {
            s.confirmed.disconnect_tip(&w, Height(h)).unwrap();
        }
        s.flush_confirmed_only().unwrap();
    }
    let q = rbitcoin_query::Query::open_or_create_tiny(dir.path()).unwrap();
    q.set_sh_index_enabled(true);
    q.recover_sh_writebehind().unwrap();
    assert!(q.sh_degraded());
    assert!(
        q.sh_degraded_reason()
            .unwrap_or_default()
            .contains("open clamp: history pages still include a block above the tip"),
        "reason: {:?}",
        q.sh_degraded_reason()
    );
}

#[test]
#[allow(clippy::cognitive_complexity)]
fn repack_extent_worker_rewrites_linked_tail_and_preserves_checkpoint() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-repack-extent");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    q.set_history_repack_tail_pages(2);
    assert_eq!(q.history_repack_tail_pages(), 2);

    // Build a confirmed block with enough txs so `next_tx_fk` sits above the
    // compact 2-byte-delta linked tail we construct below.
    let script = vec![0x51];
    let key = script_hash(&script);
    let h0 = make_header(0, Fk::NULL, None);
    let mut seed_txs = Vec::with_capacity(4500);
    seed_txs.push(make_coinbase_tx(
        0,
        make_txid(0, 0xcb),
        vec![OutputRecord::unspent(1000, vec![0x52])],
    ));
    for i in 1..4500u32 {
        seed_txs.push(make_coinbase_tx(
            i,
            make_txid(i, 0xaa),
            vec![OutputRecord::unspent(1000, vec![0x52])],
        ));
    }
    let h0_fk = connect_block_with_sh_apply(&q, 0, &h0, &seed_txs);

    let n = SH_MEGAKEY_MIN_FKS;
    let rows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
    let mut stats = ShHistoryStats {
        tx_count: n,
        funded_txo_count: n,
        funded_txo_sum: i64::from(n),
        spent_txo_count: n - 4,
        spent_txo_sum: i64::from(n - 4),
    };
    q.store
        .scripthash
        .install_history(&key, &rows, n, &stats, None)
        .unwrap();

    let mut next_fk = u64::from(n);
    let mut spacer_i = 0u8;
    // Grow in small chunks while placing spacers so each spill links a tail page.
    let mut txs_added = 0u32;
    let mut need_more = Vec::new();
    while q.store.scripthash.extent_tail_page_count(&key).unwrap() < 2 {
        let mut part = Vec::with_capacity(200);
        for _ in 0..200 {
            next_fk += 1;
            part.push(Fk(next_fk));
        }
        let d = rbitcoin_store::scripthash_pages::ShStatDelta {
            funded_txo_count: 200,
            funded_txo_sum: 200,
            spent_txo_count: 200,
            spent_txo_sum: 200,
        };
        q.store
            .scripthash
            .append_history(&key, &part, 200, &d)
            .unwrap();
        stats.tx_count += 200;
        stats.funded_txo_count += 200;
        stats.funded_txo_sum += 200;
        stats.spent_txo_count += 200;
        stats.spent_txo_sum += 200;
        txs_added += 200;

        let spacer = script_hash(&[0x78, spacer_i]);
        spacer_i = spacer_i.wrapping_add(1);
        let srows: Vec<Fk> = (1..=u64::from(n)).map(Fk).collect();
        let sstats = ShHistoryStats {
            tx_count: n,
            funded_txo_count: n,
            funded_txo_sum: i64::from(n),
            spent_txo_count: 0,
            spent_txo_sum: 0,
        };
        q.store
            .scripthash
            .install_history(&spacer, &srows, n, &sstats, None)
            .unwrap();
        if txs_added > 16_000 {
            panic!("failed to produce 2 linked tail pages");
        }
    }
    // Stamp a checkpoint pack after building the tail so `h_live` queues only
    // `RepackExtent` (not `Compact`), and assert it survives repack unchanged.
    let live_fks = vec![2u64, 5, 9, 12];
    q.store
        .scripthash
        .replace_utxo_checkpoint(&key, &live_fks, next_fk, 0, stats.tx_count)
        .unwrap();
    let stamp_before = q.store.scripthash.utxo_ckpt_stamp(&key).unwrap();
    // Advance real Class A tx_fk past `next_fk` with a dummy block paying `0x52`.
    let mut prev_fk = h0_fk;
    let mut prev_hash = h0.hash;
    let cur_max = q.store.txs.count();
    if next_fk >= cur_max {
        let gap = (next_fk - cur_max + 2) as u32;
        need_more.reserve(gap as usize);
        for i in 0..gap {
            need_more.push(make_coinbase_tx(
                100_000 + i,
                make_txid(100_000 + i, 0xbb),
                vec![OutputRecord::unspent(1000, vec![0x52])],
            ));
        }
        let h1 = make_header(1, prev_fk, Some(prev_hash));
        prev_fk = connect_block_with_sh_apply(&q, 1, &h1, &need_more);
        prev_hash = h1.hash;
    }

    // Now connect a REAL live block paying `key` and assert `note_history_repack`
    // enqueues `RepackExtent` automatically (no manual try_push!).
    let h_next = if prev_fk == h0_fk { 1 } else { 2 };
    let h_live = make_header(h_next, prev_fk, Some(prev_hash));
    let cb_live = make_coinbase_tx(
        h_next,
        make_txid(h_next, 0xcc),
        vec![OutputRecord::unspent(500, script.clone())],
    );
    connect_block_with_sh_apply(&q, h_next, &h_live, &[cb_live]);
    stats.tx_count += 1;
    stats.funded_txo_count += 1;
    stats.funded_txo_sum += 500;

    assert!(
        q.utxo_ckpt_queued(&key, rbitcoin_query::utxo_ckpt::UtxoCkptOp::RepackExtent),
        "live block append must automatically enqueue RepackExtent via note_history_repack"
    );
    assert_eq!(
        q.store.scripthash.utxo_ckpt_stamp(&key).unwrap().pack8,
        stamp_before.pack8,
        "live block append must preserve checkpoint pack8 before repack"
    );

    // Hold a concurrent reader guard across repack: zero 503s / non-degraded,
    // old pages stay un-reclaimed while guard lives, then reclaim after drop.
    let guard = q.sh_read_enter().expect("reader guard");
    let epoch_before = guard.epoch();
    assert_eq!(q.sh_current_epoch(), epoch_before);
    assert!(q.run_utxo_ckpt_once().unwrap());
    assert!(q.sh_history_available());
    assert_eq!(
        q.store.scripthash.extent_tail_page_count(&key).unwrap(),
        0,
        "repack must rewrite linked tail contiguously"
    );
    let stamp_after = q.store.scripthash.utxo_ckpt_stamp(&key).unwrap();
    assert_eq!(stamp_after.pack8, stamp_before.pack8);
    assert_eq!(stamp_after.fk, stamp_before.fk);
    assert_eq!(stamp_after.height, stamp_before.height);
    assert_eq!(stamp_after.rows, stamp_before.rows);
    assert_eq!(stamp_after.len, stamp_before.len);
    assert_eq!(
        q.store.scripthash.history_stats(&key).unwrap(),
        Some(stats),
        "repack must preserve ShHistoryStats exactly"
    );
    assert_eq!(
        q.store.scripthash.read_utxo_checkpoint(&key).unwrap().fks,
        live_fks.iter().copied().map(Fk).collect::<Vec<_>>()
    );
    assert!(!q.sh_epochs_through_empty(epoch_before));
    drop(guard);
    assert!(q.sh_epochs_through_empty(epoch_before));
    q.finish_utxo_slab_retirement().unwrap();

    // Stale RepackExtent recheck: queue repack, bump disconnect_gen via
    // disconnect_tip, and confirm run_utxo_ckpt_once bails cleanly.
    assert!(q
        .utxo_ckpt
        .try_push(&key, rbitcoin_query::utxo_ckpt::UtxoCkptOp::RepackExtent));
    q.disconnect_tip().unwrap();
    assert!(q.run_utxo_ckpt_once().unwrap());
    assert!(q.sh_history_available());
}

#[test]
fn utxo_ckpt_worker_runs_reseed_compact_and_repair_page() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-utxo-worker");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    q.set_utxo_track_max(2048);
    assert_eq!(q.utxo_track_max(), 2048);
    let q = Arc::new(q);

    let script = vec![0x51];
    let sh = script_hash(&script);
    let other = vec![0x52];
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    let mut coin_txids = Vec::new();
    for h in 0..=270u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let mut txs = Vec::new();
        let cb_id = make_txid(h, 0xcb);
        txs.push(make_coinbase_tx(
            h,
            cb_id,
            vec![OutputRecord::unspent(1000, script.clone())],
        ));
        coin_txids.push(cb_id);
        if h >= 10 {
            let sp = make_spend_tx(
                make_txid(h, 0x55),
                coin_txids[(h - 10) as usize],
                0,
                vec![OutputRecord::unspent(900, other.clone())],
            );
            txs.push(sp);
        }
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &txs);
        prev_hash = Some(hdr.hash);
    }

    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_some(),
        "271 creates must be auto-promoted to ver=3"
    );
    assert!(q.utxo_reseed_queued(&sh));
    assert!(q.run_utxo_ckpt_once().unwrap());
    let ckpt_h = q.store.scripthash.utxo_ckpt_height(&sh).unwrap();
    assert_eq!(ckpt_h, 264, "reseed must pin at tip - SH_UTXO_REORG_LAG");

    for h in 271..=280u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb_id = make_txid(h, 0xcb);
        let sp = make_spend_tx(
            make_txid(h, 0x55),
            coin_txids[(h - 10) as usize],
            0,
            vec![OutputRecord::unspent(900, other.clone())],
        );
        let cb = make_coinbase_tx(h, cb_id, vec![OutputRecord::unspent(1000, script.clone())]);
        coin_txids.push(cb_id);
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb, sp]);
        prev_hash = Some(hdr.hash);
    }
    assert!(q
        .utxo_ckpt
        .try_push(&sh, rbitcoin_query::utxo_ckpt::UtxoCkptOp::Compact));
    assert!(q.run_utxo_ckpt_once().unwrap());
    assert_eq!(
        q.store.scripthash.utxo_ckpt_height(&sh).unwrap(),
        274,
        "compact must advance checkpoint to new tip - 6"
    );

    q.store.scripthash.set_utxo_ckpt_page(&sh, 999999).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let worker =
        rbitcoin_query::utxo_ckpt::spawn_utxo_ckpt_worker(Arc::clone(&q), Arc::clone(&stop));
    assert!(q
        .utxo_ckpt
        .try_push(&sh, rbitcoin_query::utxo_ckpt::UtxoCkptOp::RepairCkptPage));
    assert!(q.utxo_ckpt_queued(&sh, rbitcoin_query::utxo_ckpt::UtxoCkptOp::RepairCkptPage));
    let deadline = Instant::now() + Duration::from_secs(5);
    while q.store.scripthash.utxo_ckpt_stamp(&sh).unwrap().page == 999999
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_ne!(
        q.store.scripthash.utxo_ckpt_stamp(&sh).unwrap().page,
        999999,
        "worker must repair stale ckpt_page"
    );
    assert!(q.sh_history_available());
    stop.store(true, Ordering::Relaxed);
    worker.join().unwrap();
}

#[test]
fn promote_defers_while_spend_annotate_pending_and_retries_after_clear() {
    use rbitcoin_query::utxo_ckpt::UtxoCkptOp;

    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-defer");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    q.set_utxo_track_max(2048);
    let script = vec![0x51];
    let sh = script_hash(&script);

    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=255u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb = make_coinbase_tx(
            h,
            make_txid(h, 0xcb),
            vec![OutputRecord::unspent(1000, script.clone())],
        );
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_none());

    // Simulate spend annotation pending covering the 256 -> 257 crossing block.
    let _token = q.store.note_spend_annotate_pending(250);
    let hdr = make_header(256, prev_fk, prev_hash);
    let cb = make_coinbase_tx(
        256,
        make_txid(256, 0xcb),
        vec![OutputRecord::unspent(1000, script.clone())],
    );
    let _ = connect_block_with_sh_apply(&q, 256, &hdr, &[cb]);

    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_none(),
        "must not promote inline while spend_annotate_pending covers height"
    );
    assert!(
        q.utxo_ckpt_queued(&sh, UtxoCkptOp::Promote),
        "must enqueue deferred Promote instead of dropping the 256->257 crossing"
    );

    // Fill all 64 slots of the maintenance queue and verify:
    // 1. >64 additional deferred Promotes are all retained without cap drops.
    // 2. Maintenance jobs keep draining while Promotes remain deferred.
    for i in 0..64u8 {
        assert!(q.utxo_ckpt.try_push(&[i; 32], UtxoCkptOp::Compact));
    }
    for i in 0..70u8 {
        assert!(q.utxo_ckpt.try_push(
            &[
                0x90, i, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0
            ],
            UtxoCkptOp::Promote
        ));
    }
    assert!(
        q.run_utxo_ckpt_once().unwrap(),
        "maintenance job must not be head-of-line blocked by deferred Promote"
    );
    assert!(
        q.utxo_ckpt_queued(&sh, UtxoCkptOp::Promote),
        "deferred Promote must stay queued while pending"
    );
    for _ in 0..63 {
        assert!(q.run_utxo_ckpt_once().unwrap());
    }
    assert!(
        !q.run_utxo_ckpt_once().unwrap(),
        "worker must sleep when only deferred Promotes remain"
    );

    q.store
        .clear_spend_annotate_pending(q.store.spend_annotate_token());
    assert!(q.run_utxo_ckpt_once().unwrap());
    let stats = q
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("deferred Promote must install ver=3 once annotation clears");
    assert_eq!(stats.tx_count, 257);
    assert_eq!(stats.funded_txo_count, 257);
    assert!(!q.utxo_ckpt_queued(&sh, UtxoCkptOp::Promote));
}

#[test]
fn deferred_promote_degrades_on_install_fault() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-fault");
    q.set_sh_index_enabled(true);
    q.enter_tip_index_mode();
    let script = vec![0x51];

    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=255u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb = make_coinbase_tx(
            h,
            make_txid(h, 0xcb),
            vec![OutputRecord::unspent(1000, script.clone())],
        );
        prev_fk = connect_block_with_sh_apply(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }
    let _token = q.store.note_spend_annotate_pending(250);
    let hdr = make_header(256, prev_fk, prev_hash);
    let cb = make_coinbase_tx(
        256,
        make_txid(256, 0xcb),
        vec![OutputRecord::unspent(1000, script.clone())],
    );
    let _ = connect_block_with_sh_apply(&q, 256, &hdr, &[cb]);
    q.store
        .clear_spend_annotate_pending(q.store.spend_annotate_token());

    rbitcoin_store::scripthash::fail_next_history_install_clear();
    let _ = q.run_utxo_ckpt_once();
    assert!(
        q.sh_degraded(),
        "deferred Promote install fault must degrade the scripthash index"
    );
}
