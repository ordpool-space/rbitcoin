//! `ver=3` UTXO serving: O(1) zero-live, epoch-pinned checkpoints, dense /
//! hysteresis-band fallback bypassing `--max-sh-creates` (`spent_txo_count == 0`
//! skip), deterministic ordering, and cursor-paginated confirmed UTXOs (#3084).

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::scripthash::HistoryOrder;
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::{TxApply, UtxoPageCursor, UtxoPageError};
use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
use rbitcoin_store::{script_hash, HeaderRecord, InputParent, InputRecord, OutputRecord, TxRecord};

fn make_txid(h: u32, tag: u8) -> [u8; 32] {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = tag;
    txid
}

fn make_header(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> HeaderRecord {
    let version = 1;
    let timestamp = h + 1;
    let bits = rbitcoin_consensus::REGTEST_POW_BITS;
    let nonce = h;
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[4] = 0x5d;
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

fn make_coinbase(h: u32, txid: [u8; 32], outputs: Vec<OutputRecord>) -> TxApply {
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: outputs.len() as u32,
        },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: h.to_le_bytes().to_vec(),
            witness: vec![],
        }],
        outputs,
    }
}

fn make_spend(
    txid: [u8; 32],
    prev_txid: [u8; 32],
    vout: u32,
    outputs: Vec<OutputRecord>,
) -> TxApply {
    TxApply {
        tx: TxRecord {
            txid,
            version: 1,
            locktime: 0,
            input_count: 1,
            output_count: outputs.len() as u32,
        },
        inputs: vec![InputRecord {
            prev_txid,
            parent: InputParent::Unlinked { vout },
            sequence: u32::MAX,
            script_sig: vec![1],
            witness: vec![],
        }],
        outputs,
    }
}

fn connect_sh(q: &rbitcoin_query::Query, h: u32, hdr: &HeaderRecord, txs: &[TxApply]) -> Fk {
    q.commit_class_a_only(hdr, txs).unwrap();
    let fk = q.confirm_block(Height(h), &hdr.hash).unwrap();
    q.release_index_writebehind(Height(h));
    q.apply_sh_pending().unwrap();
    fk
}

#[test]
fn dense_ver3_with_zero_spends_serves_unpaged_and_paged_past_create_cap() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-utxo-dense-zero-spend");
    q.set_sh_index_enabled(true);
    q.set_spend_index(true);
    q.set_genesis_coinbase_txid(make_txid(0, 0xcb));
    q.enter_tip_index_mode();

    let script = vec![0x51];
    let sh = script_hash(&script);
    let n_blocks = SH_MEGAKEY_MIN_FKS + 10; // 267 creates, 0 spends -> dense ver=3, no pack
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=n_blocks {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb_script = if h == 0 { vec![0x52] } else { script.clone() };
        let cb = make_coinbase(
            h,
            make_txid(h, 0xcb),
            vec![
                OutputRecord::unspent(1000, cb_script.clone()),
                OutputRecord::unspent(2000, cb_script),
            ],
        );
        prev_fk = connect_sh(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }
    let stats = q
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("promoted to ver=3");
    assert_eq!(stats.spent_txo_count, 0);
    assert_eq!(
        q.store.scripthash.utxo_ckpt_height(&sh).unwrap(),
        u32::MAX,
        "all-unspent dense key keeps no checkpoint pack"
    );

    // Unpaged Esplora (`cap_live = false`) bypasses `--max-sh-creates` when `U <= --utxos-limit`.
    let view = q.pin_sh_chain_view().unwrap().unwrap();
    q.set_max_sh_creates(10);
    q.set_utxos_limit(600);
    assert!(q.utxo_serve_refusal(&sh, &view, 0).unwrap().is_none());
    let unpaged = q
        .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
        .unwrap();
    assert_eq!(unpaged.len(), (n_blocks * 2) as usize);
    for w in unpaged.windows(2) {
        let a = (w[0].height, w[0].create_tx_fk.0, w[0].tx_pos);
        let b = (w[1].height, w[1].create_tx_fk.0, w[1].tx_pos);
        assert!(a < b, "must sort deterministically by (height, fk, vout)");
    }

    // Above `--utxos-limit`, unpaged returns HTTP 400 refusal message.
    q.set_utxos_limit(100);
    assert!(q
        .utxo_serve_refusal(&sh, &view, 0)
        .unwrap()
        .unwrap()
        .contains("Too many unspent transaction outputs (>100)"));
    // When mempool spends could bring the overlaid set within `--utxos-limit`,
    // `utxo_serve_refusal` defers to the post-overlay length check.
    assert!(q
        .utxo_serve_refusal(&sh, &view, n_blocks * 2)
        .unwrap()
        .is_none());

    // Cursor-paged `/utxo` bypasses both `--max-sh-creates` and `--utxos-limit`,
    // skips pool-spent outputs before counting `limit`, and matches `unpaged`.
    let skip_txid = unpaged[1].tx_hash;
    let skip_vout = unpaged[1].tx_pos;
    let mut got = Vec::new();
    let mut after: Option<UtxoPageCursor> = None;
    loop {
        let page = q
            .scripthash_confirmed_utxos_paged(
                &sh,
                &view,
                after,
                17,
                HistoryOrder::HeightAsc,
                |txid, vout| *txid == skip_txid && vout == skip_vout,
            )
            .unwrap();
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 17);
        let last = page.last().unwrap();
        after = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        got.extend(page);
    }
    let expected: Vec<_> = unpaged
        .into_iter()
        .filter(|u| !(u.tx_hash == skip_txid && u.tx_pos == skip_vout))
        .collect();
    assert_eq!(got, expected);

    let mut got_desc = Vec::new();
    let mut after_desc: Option<UtxoPageCursor> = None;
    loop {
        let page = q
            .scripthash_confirmed_utxos_paged(
                &sh,
                &view,
                after_desc,
                17,
                HistoryOrder::NewestFirst,
                |txid, vout| *txid == skip_txid && vout == skip_vout,
            )
            .unwrap();
        if page.is_empty() {
            break;
        }
        let last = page.last().unwrap();
        after_desc = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        got_desc.extend(page);
    }
    let expected_desc: Vec<_> = expected.iter().rev().cloned().collect();
    assert_eq!(got_desc, expected_desc);

    // Unknown cursor (wrong vout / unknown txid) returns UnknownCursor.
    assert!(matches!(
        q.scripthash_confirmed_utxos_paged(
            &sh,
            &view,
            Some(UtxoPageCursor {
                txid: [0x99; 32],
                vout: 0,
            }),
            5,
            HistoryOrder::HeightAsc,
            |_, _| false,
        ),
        Err(UtxoPageError::UnknownCursor)
    ));
    assert!(matches!(
        q.scripthash_confirmed_utxos_paged(
            &sh,
            &view,
            Some(UtxoPageCursor {
                txid: skip_txid,
                vout: 9,
            }),
            5,
            HistoryOrder::HeightAsc,
            |_, _| false,
        ),
        Err(UtxoPageError::UnknownCursor)
    ));

    // A spend committed in the gap (past the SH watermark, before apply_sh_pending)
    // must NOT be skipped by `skip_spent` even though durable `stats.spent_txo_count == 0`.
    let gap_spent = expected[0].clone();
    let h_gap = n_blocks + 1;
    let hdr_gap = make_header(h_gap, prev_fk, prev_hash);
    let sp_gap = make_spend(
        make_txid(h_gap, 0x88),
        gap_spent.tx_hash,
        gap_spent.tx_pos,
        vec![OutputRecord::unspent(500, vec![0x53])],
    );
    q.commit_class_a_only(&hdr_gap, &[sp_gap]).unwrap();
    q.confirm_block(Height(h_gap), &hdr_gap.hash).unwrap();
    assert_eq!(
        q.store
            .scripthash
            .history_stats(&sh)
            .unwrap()
            .unwrap()
            .spent_txo_count,
        0
    );
    let view_gap = q.pin_sh_chain_view().unwrap().unwrap();
    let page_gap = q
        .scripthash_confirmed_utxos_paged(
            &sh,
            &view_gap,
            None,
            5,
            HistoryOrder::HeightAsc,
            |_, _| false,
        )
        .unwrap();
    assert!(
        !page_gap
            .iter()
            .any(|u| u.tx_hash == gap_spent.tx_hash && u.tx_pos == gap_spent.tx_pos),
        "gap spend must be excluded even when durable spent_txo_count is 0"
    );

    // Non-`ver=3` fallback and span walks enforce `--heavy-sh-creates` when busy.
    q.set_heavy_sh_creates(1);
    let _held = q.take_heavy_turn().unwrap();
    let busy = q.scripthash_confirmed_utxos_paged(
        &sh,
        &view_gap,
        None,
        5,
        HistoryOrder::HeightAsc,
        |_, _| false,
    );
    assert!(
        matches!(busy, Err(UtxoPageError::Query(_))),
        "span walk must take heavy_turn when creates exceed --heavy-sh-creates"
    );
}

#[test]
fn sparse_checkpoint_zero_live_and_stale_page_repair_and_paging() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-utxo-sparse-ckpt");
    q.set_sh_index_enabled(true);
    q.set_spend_index(true);
    q.set_genesis_coinbase_txid(make_txid(0, 0xcb));
    q.enter_tip_index_mode();

    let script = vec![0x51];
    let other = vec![0x52];
    let sh = script_hash(&script);
    let n_blocks = SH_MEGAKEY_MIN_FKS + 10;
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    let mut coin_txids = Vec::new();
    for h in 0..=n_blocks {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb_id = make_txid(h, 0xcb);
        let mut txs = vec![make_coinbase(
            h,
            cb_id,
            vec![OutputRecord::unspent(1000, script.clone())],
        )];
        if h >= 1 {
            coin_txids.push(cb_id);
            if h >= 2 && h % 4 != 0 {
                let sp = make_spend(
                    make_txid(h, 0x55),
                    coin_txids[coin_txids.len() - 2],
                    0,
                    vec![OutputRecord::unspent(900, other.clone())],
                );
                txs.push(sp);
            }
        }
        prev_fk = connect_sh(&q, h, &hdr, &txs);
        prev_hash = Some(hdr.hash);
    }
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_some());
    assert!(q.utxo_reseed_queued(&sh));
    assert!(q.run_utxo_ckpt_once().unwrap());
    assert_ne!(q.store.scripthash.utxo_ckpt_height(&sh).unwrap(), u32::MAX);

    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let full = q
        .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
        .unwrap();
    assert!(!full.is_empty());

    // Corrupt `ckpt_page` to force stale-page recovery: still serves and queues RepairCkptPage.
    q.store.scripthash.set_utxo_ckpt_page(&sh, 999_999).unwrap();
    let after_stale = q
        .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
        .unwrap();
    assert_eq!(after_stale, full);
    assert!(q.utxo_ckpt_queued(&sh, rbitcoin_query::utxo_ckpt::UtxoCkptOp::RepairCkptPage));

    // Paged walk over sparse checkpoint matches `full` exactly.
    let mut paged = Vec::new();
    let mut after = None;
    loop {
        let p = q
            .scripthash_confirmed_utxos_paged(
                &sh,
                &view,
                after,
                5,
                HistoryOrder::HeightAsc,
                |_, _| false,
            )
            .unwrap();
        if p.is_empty() {
            break;
        }
        let last = p.last().unwrap();
        after = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        paged.extend(p);
    }
    assert_eq!(paged, full);

    let mut paged_desc = Vec::new();
    let mut after_desc = None;
    loop {
        let p = q
            .scripthash_confirmed_utxos_paged(
                &sh,
                &view,
                after_desc,
                5,
                HistoryOrder::NewestFirst,
                |_, _| false,
            )
            .unwrap();
        if p.is_empty() {
            break;
        }
        let last = p.last().unwrap();
        after_desc = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        paged_desc.extend(p);
    }
    let full_desc: Vec<_> = full.iter().rev().cloned().collect();
    assert_eq!(paged_desc, full_desc);

    // Spend every remaining coin -> O(1) `U == 0` returns empty even under `--max-sh-creates 1`.
    let mut spend_txs = vec![make_coinbase(
        n_blocks + 1,
        make_txid(n_blocks + 1, 0xcb),
        vec![OutputRecord::unspent(1000, other.clone())],
    )];
    for (i, u) in full.iter().enumerate() {
        spend_txs.push(make_spend(
            make_txid(n_blocks + 1 + i as u32, 0x77),
            u.tx_hash,
            u.tx_pos,
            vec![OutputRecord::unspent(900, other.clone())],
        ));
    }
    let h_last = make_header(n_blocks + 1, prev_fk, prev_hash);
    connect_sh(&q, n_blocks + 1, &h_last, &spend_txs);
    let view2 = q.pin_sh_chain_view().unwrap().unwrap();
    q.set_max_sh_creates(1);
    assert_eq!(q.covered_history_utxo_count(&sh, &view2).unwrap(), Some(0));
    assert!(q
        .scripthash_confirmed_utxos(&sh, &mut None, &view2, true)
        .unwrap()
        .is_empty());
}

#[test]
fn small_ver2_key_pages_cleanly_in_deterministic_order() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-utxo-small-paged");
    q.set_sh_index_enabled(true);
    q.set_spend_index(true);
    q.set_genesis_coinbase_txid(make_txid(0, 0xcb));
    q.enter_tip_index_mode();

    let script = vec![0x51];
    let sh = script_hash(&script);
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=5u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb = make_coinbase(
            h,
            make_txid(h, 0xcb),
            vec![
                OutputRecord::unspent(100, script.clone()),
                OutputRecord::unspent(200, script.clone()),
            ],
        );
        prev_fk = connect_sh(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_none());

    let view = q.pin_sh_chain_view().unwrap().unwrap();
    let full = q
        .scripthash_confirmed_utxos(&sh, &mut None, &view, true)
        .unwrap();
    assert_eq!(full.len(), 10);
    let mut paged = Vec::new();
    let mut after = None;
    loop {
        let p = q
            .scripthash_confirmed_utxos_paged(
                &sh,
                &view,
                after,
                3,
                HistoryOrder::HeightAsc,
                |_, _| false,
            )
            .unwrap();
        if p.is_empty() {
            break;
        }
        let last = p.last().unwrap();
        after = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        paged.extend(p);
    }
    assert_eq!(paged, full);

    let mut paged_desc = Vec::new();
    let mut after_desc = None;
    loop {
        let p = q
            .scripthash_confirmed_utxos_paged(
                &sh,
                &view,
                after_desc,
                3,
                HistoryOrder::NewestFirst,
                |_, _| false,
            )
            .unwrap();
        if p.is_empty() {
            break;
        }
        let last = p.last().unwrap();
        after_desc = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        paged_desc.extend(p);
    }
    let full_desc: Vec<_> = full.iter().rev().cloned().collect();
    assert_eq!(paged_desc, full_desc);
}

#[test]
fn bip30_duplicate_coinbase_pages_terminate_in_both_orders_and_asof() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-utxo-bip30");
    q.set_sh_index_enabled(true);
    q.set_spend_index(true);
    q.set_genesis_coinbase_txid(make_txid(0, 0xcb));
    q.enter_tip_index_mode();

    let script = vec![0x51];
    let sh = script_hash(&script);
    let dup_txid = make_txid(1, 0xcb);
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    let mut mid_hash = [0u8; 32];
    for h in 0..=5u32 {
        let hdr = make_header(h, prev_fk, prev_hash);
        if h == 3 {
            mid_hash = hdr.hash;
        }
        let txid = if h == 4 { dup_txid } else { make_txid(h, 0xcb) };
        let cb = make_coinbase(h, txid, vec![OutputRecord::unspent(100, script.clone())]);
        prev_fk = connect_sh(&q, h, &hdr, &[cb]);
        prev_hash = Some(hdr.hash);
    }

    let view = q.pin_sh_chain_view().unwrap().expect("tip view");
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        for limit in 1..=5usize {
            let mut after = None;
            let mut steps = 0usize;
            loop {
                let p = q
                    .scripthash_confirmed_utxos_paged(&sh, &view, after, limit, order, |_, _| false)
                    .unwrap();
                let Some(last) = p.last() else { break };
                steps += 1;
                assert!(steps <= 6, "order={order:?} limit={limit} looped");
                after = Some(UtxoPageCursor {
                    txid: last.tx_hash,
                    vout: last.tx_pos,
                });
            }
        }
    }

    // An `asof` view between the two duplicate heights resolves the older
    // instance instead of returning UnknownCursor for the newer height > view.
    let mid_view = q
        .pin_sh_chain_view_at(&mid_hash)
        .unwrap()
        .expect("mid view");
    let after_dup = Some(UtxoPageCursor {
        txid: dup_txid,
        vout: 0,
    });
    for order in [HistoryOrder::HeightAsc, HistoryOrder::NewestFirst] {
        assert!(q
            .scripthash_confirmed_utxos_paged(&sh, &mid_view, after_dup, 5, order, |_, _| false)
            .is_ok());
    }
}

#[cfg(debug_assertions)]
fn utxo_page(
    q: &rbitcoin_query::Query,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    after: Option<UtxoPageCursor>,
    limit: usize,
    order: HistoryOrder,
) -> Vec<rbitcoin_query::ScriptHashUtxo> {
    q.scripthash_confirmed_utxos_paged(sh, view, after, limit, order, |_, _| false)
        .unwrap()
}

/// `all` is every coin of `sh` at `view` in `order`.
#[cfg(debug_assertions)]
fn assert_pages_read_in_waves(
    q: &rbitcoin_query::Query,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    order: HistoryOrder,
    all: &[rbitcoin_query::ScriptHashUtxo],
) {
    let _ = q.store.txs.sample_reset_body_decodes();
    let _ = q.sample_reset_sh_decode_wave_peak();
    rbitcoin_store::tx_table::reset_spend_meta_read_counts();
    let first = utxo_page(q, sh, view, None, 20, order);
    assert_eq!(first, all[..20], "{order:?}");
    assert_eq!(
        q.store.txs.sample_reset_body_decodes(),
        0,
        "{order:?}: no create of a page is read on its own"
    );
    let peak = q.sample_reset_sh_decode_wave_peak();
    assert!(
        (4..=3 * 40).contains(&peak),
        "{order:?}: a wave holds more than one create and \
         not the whole key, got {peak} outputs"
    );
    let slot_batches = rbitcoin_store::tx_table::spend_meta_read_counts().0;
    assert!(
        (1..=2).contains(&slot_batches),
        "{order:?}: got {slot_batches} spend slot batches"
    );

    // Odd pages end between the two coins of one transaction.
    let mut walked = Vec::new();
    let mut after = None;
    loop {
        let rows = utxo_page(q, sh, view, after, 7, order);
        let Some(last) = rows.last() else {
            break;
        };
        after = Some(UtxoPageCursor {
            txid: last.tx_hash,
            vout: last.tx_pos,
        });
        walked.extend(rows);
        assert!(walked.len() <= all.len(), "{order:?}: ends");
    }
    assert_eq!(walked, all, "{order:?}");

    // Coins a pool transaction spends do not count toward the limit.
    let unpooled: Vec<_> = all.iter().skip(9).take(5).cloned().collect();
    let pooled: Vec<_> = all[..9].iter().map(|c| (c.tx_hash, c.tx_pos)).collect();
    let rows = q
        .scripthash_confirmed_utxos_paged(sh, view, None, 5, order, |txid, vout| {
            pooled.contains(&(*txid, vout))
        })
        .unwrap();
    assert_eq!(rows, unpooled, "{order:?}: pool spends");
}

/// The unpaged list and a page of it decode their creates and read their
/// spend slots in waves, from the checkpoint pack and from the dense history
/// walk alike.
#[test]
#[cfg(debug_assertions)]
fn utxos_read_creates_and_spend_slots_in_waves() {
    for dense in [false, true] {
        let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-utxo-waves");
        q.set_sh_index_enabled(true);
        q.set_spend_index(true);
        q.set_genesis_coinbase_txid(make_txid(0, 0xcb));
        q.enter_tip_index_mode();

        let script = vec![0x51];
        let other = vec![0x52];
        let sh = script_hash(&script);
        let n_blocks = SH_MEGAKEY_MIN_FKS + 10;
        let mut prev_fk = Fk::NULL;
        let mut prev_hash = None;
        let mut expected = Vec::new();
        for h in 0..=n_blocks {
            let hdr = make_header(h, prev_fk, prev_hash);
            let cb = make_txid(h, 0xcb);
            // The script is paid at vouts 0 and 2, never at vout 1.
            let mut txs = vec![make_coinbase(
                h,
                cb,
                vec![
                    OutputRecord::unspent(1000 + u64::from(h), script.clone()),
                    OutputRecord::unspent(7, other.clone()),
                    OutputRecord::unspent(2000 + u64::from(h), script.clone()),
                ],
            )];
            if h >= 1 {
                expected.push((cb, 0u32, i64::from(h), 1000 + i64::from(h)));
                expected.push((cb, 2u32, i64::from(h), 2000 + i64::from(h)));
            }
            let spends: &[u32] = match (dense, h) {
                (_, 0 | 1) => &[],
                (true, 2) => &[0],
                (true, _) => &[],
                (false, h) if h % 8 == 0 => &[0],
                (false, _) => &[0, 2],
            };
            for &vout in spends {
                let prev = make_txid(h - 1, 0xcb);
                txs.push(make_spend(
                    make_txid(h, 0x50 + vout as u8),
                    prev,
                    vout,
                    vec![OutputRecord::unspent(5, other.clone())],
                ));
                expected.retain(|(txid, v, _, _)| !(*txid == prev && *v == vout));
            }
            prev_fk = connect_sh(&q, h, &hdr, &txs);
            prev_hash = Some(hdr.hash);
        }
        while q.run_utxo_ckpt_once().unwrap() {}
        assert_eq!(
            q.store.scripthash.utxo_ckpt_height(&sh).unwrap() == u32::MAX,
            dense,
            "dense {dense}: only the sparse key has a checkpoint pack"
        );

        let view = q.pin_sh_chain_view().unwrap().unwrap();
        let _ = q.store.txs.sample_reset_body_decodes();
        let _ = q.sample_reset_sh_decode_wave_peak();
        rbitcoin_store::tx_table::reset_spend_meta_read_counts();
        let coins = q
            .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
            .unwrap();
        assert_eq!(
            q.store.txs.sample_reset_body_decodes(),
            0,
            "dense {dense}: no create is read on its own"
        );
        assert!(
            q.sample_reset_sh_decode_wave_peak() > 3,
            "dense {dense}: one decode holds more than one create"
        );
        assert_eq!(
            rbitcoin_store::tx_table::spend_meta_read_counts().0,
            1,
            "dense {dense}: one batch reads every spend slot"
        );
        let got: Vec<_> = coins
            .iter()
            .map(|c| (c.tx_hash, c.tx_pos, c.height, c.value))
            .collect();
        assert_eq!(got, expected, "dense {dense}");

        let newest_first: Vec<_> = coins.iter().rev().cloned().collect();
        let page = |view: &_, after, limit, order| utxo_page(&q, &sh, view, after, limit, order);
        assert_pages_read_in_waves(&q, &sh, &view, HistoryOrder::HeightAsc, &coins);
        assert_pages_read_in_waves(&q, &sh, &view, HistoryOrder::NewestFirst, &newest_first);

        q.set_spend_index(false);
        let unindexed = q
            .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
            .unwrap();
        assert_eq!(unindexed, coins, "dense {dense}: spend index off");
        assert_eq!(
            page(&view, None, coins.len() + 1, HistoryOrder::HeightAsc),
            coins,
            "dense {dense}: a page with the spend index off"
        );
        q.set_spend_index(true);

        // A spend above the pinned view leaves the coin in that view's list.
        let h = n_blocks + 1;
        let hdr = make_header(h, prev_fk, prev_hash);
        let txs = [
            make_coinbase(
                h,
                make_txid(h, 0xcb),
                vec![OutputRecord::unspent(1, script.clone())],
            ),
            make_spend(
                make_txid(h, 0x50),
                coins[0].tx_hash,
                coins[0].tx_pos,
                vec![OutputRecord::unspent(5, other.clone())],
            ),
        ];
        connect_sh(&q, h, &hdr, &txs);
        let older = q
            .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
            .unwrap();
        assert_eq!(older, coins, "dense {dense}: the pinned view");
        for spend_index in [false, true] {
            q.set_spend_index(spend_index);
            let all = coins.len() + 1;
            assert_eq!(
                page(&view, None, all, HistoryOrder::HeightAsc),
                coins,
                "dense {dense}: an ascending page of the pinned view"
            );
            assert_eq!(
                page(&view, None, all, HistoryOrder::NewestFirst),
                newest_first,
                "dense {dense}: a newest-first page of the pinned view"
            );
            let unpaged = q
                .scripthash_confirmed_utxos(&sh, &mut None, &view, false)
                .unwrap();
            assert_eq!(unpaged, coins, "dense {dense}: spend index {spend_index}");
        }
        let tip = q.pin_sh_chain_view().unwrap().unwrap();
        let newest = q
            .scripthash_confirmed_utxos(&sh, &mut None, &tip, false)
            .unwrap();
        assert_eq!(newest.len(), coins.len(), "one spent, one new");
        assert_eq!(
            newest[..coins.len() - 1],
            coins[1..],
            "dense {dense}: the tip"
        );
    }
}
