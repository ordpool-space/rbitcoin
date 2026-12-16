#[cfg(debug_assertions)]
static SH_PAGE_SCAN_HELD: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(debug_assertions)]
fn note_sh_page_scan_heavy_held(q: &Query) {
    let held = q.heavy_sh_join.available_permits() == 0;
    SH_PAGE_SCAN_HELD.store(held, std::sync::atomic::Ordering::SeqCst);
}

fn assert_unspent_newest_page_stops(
    q: &Query,
    quiet_sh: [u8; 32],
    tip_cb_txid: [u8; 32],
) {
    use rbitcoin_query::scripthash::HistoryOrder::NewestFirst;

    let err = sh_page(q, &quiet_sh, NewestFirst, None).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::ShCreatesCap { .. }),
        "a full newest page over the cap must refuse: {err}"
    );
    q.set_max_sh_creates(0);
    assert_eq!(
        sh_page(q, &quiet_sh, NewestFirst, None).unwrap(),
        [tip_cb_txid],
        "newest-first page is the tip create"
    );
    q.set_max_sh_creates(2);
}

fn short_newest_summary(
    q: &Query,
    sh: &[u8; 32],
    after: Option<[u8; 32]>,
) -> Vec<([u8; 32], i64)> {
    let filter = rbitcoin_query::scripthash::HistoryFilter::esplora_chain_page(after);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    q.scripthash_history_summary_filtered_in(sh, &filter, &view)
        .expect("short newest page")
        .rows
        .into_iter()
        .map(|row| (row.txid, row.value))
        .collect()
}

fn assert_newest_page_leaves_slot_empty(q: &Query, sh: &[u8; 32]) {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let page = rbitcoin_query::scripthash::HistoryFilter::esplora_chain_page(None);
    let mut slot = None;
    let rows = q
        .scripthash_history_filtered_slot_in(sh, &page, &mut slot, &view)
        .expect("newest page")
        .rows;
    assert!(!rows.is_empty());
    assert!(
        slot.is_none(),
        "a limited newest-first page must not fill the full join slot"
    );
}

fn sh_page(
    q: &Query,
    sh: &[u8; 32],
    order: rbitcoin_query::scripthash::HistoryOrder,
    after_txid: Option<[u8; 32]>,
) -> Result<Vec<[u8; 32]>, QueryError> {
    let filter = rbitcoin_query::scripthash::HistoryFilter {
        limit: Some(1),
        order,
        after_txid,
        ..rbitcoin_query::scripthash::HistoryFilter::open()
    };
    Ok(q.scripthash_history_filtered(sh, &filter)?
        .rows
        .iter()
        .map(|i| i.txid)
        .collect())
}

/// Without the spend index an ascending page above the cap is refused like
/// a newest one: the paged join reads the height of every create before it
/// orders them, so each page costs the whole list. With the index and a
/// complete history the reader serves these pages
/// (`sh_spend_index::reader::oldest_first_reader_pages_are_the_joined_pages_reversed`).
/// With the cap lifted the same pages are served.
fn ascending_pages_obey_create_cap(
    q: &Query,
    sh: &[u8; 32],
    probe_sh: &[u8; 32],
    cb_txids: &[[u8; 32]],
) {
    use rbitcoin_query::scripthash::HistoryOrder::HeightAsc;
    for after in [None, Some(cb_txids[0])] {
        let err = sh_page(q, sh, HeightAsc, after).unwrap_err();
        assert!(
            err.to_string() == "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
            "an ascending page over the cap must refuse without the index: {err}"
        );
    }
    {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        assert_eq!(
            sh_page(q, sh, HeightAsc, None).unwrap(),
            [cb_txids[0]],
            "the oldest page with the cap lifted"
        );
        assert_eq!(
            sh_page(q, sh, HeightAsc, Some(cb_txids[0])).unwrap(),
            [cb_txids[1]],
            "the page past the cursor with the cap lifted"
        );
    }

    // A cursor deeper than the cap: the same height read of every create.
    let err = sh_page(q, probe_sh, HeightAsc, Some(cb_txids[3])).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (6 creates, cap 2)",
        "a deep ascending cursor over the cap must refuse without the index: {err}"
    );
    {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        assert_eq!(
            sh_page(q, probe_sh, HeightAsc, Some(cb_txids[3])).unwrap(),
            [cb_txids[4]],
            "a cursor deeper than the cap returns its next row with the cap lifted"
        );
    }

}

fn height_window_obeys_create_cap(
    q: &Query,
    sh: &[u8; 32],
    tip_cb_txid: [u8; 32],
    spend_txid: [u8; 32],
) {
    let filter = rbitcoin_query::scripthash::HistoryFilter::height_window(5, Some(6));
    let err = q.scripthash_history_filtered(sh, &filter).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
        "a height window over the cap must refuse: {err}"
    );
    q.set_max_sh_creates(0);
    let txids: Vec<[u8; 32]> = q
        .scripthash_history_filtered(sh, &filter)
        .expect("cap 0 serves the height window")
        .rows
        .iter()
        .map(|row| row.txid)
        .collect();
    assert!(txids.contains(&tip_cb_txid), "{txids:?}");
    assert!(txids.contains(&spend_txid), "{txids:?}");
    #[cfg(debug_assertions)]
    {
        q.set_heavy_sh_creates(1);
        q.sh_join_probe.arm();
        q.scripthash_history_filtered(sh, &filter)
            .expect("cap 0 serves the height window under the heavy turn");
        assert_eq!(
            q.sh_join_probe.entered(),
            (0, 1),
            "a height window above --heavy-sh-creates takes the turn"
        );
        q.sh_join_probe.disarm();
        q.set_heavy_sh_creates(rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);
    }
    q.set_max_sh_creates(2);
}

/// A cursor with fewer than a page of creates below it, on a script longer
/// than the page: refused above the cap from the create count, served at
/// cap 0. Leaves the cap at 0.
fn deep_cursor_obeys_create_cap(q: &Query, sh: &[u8; 32], cursor: [u8; 32], older: [u8; 32]) {
    use rbitcoin_query::scripthash::HistoryOrder::NewestFirst;

    // A cursor with fewer than a page of creates below it walks every
    // create above it: a list longer than the page takes the cap too.
    let deep = rbitcoin_query::scripthash::HistoryFilter {
        limit: Some(3),
        order: NewestFirst,
        after_txid: Some(cursor),
        ..rbitcoin_query::scripthash::HistoryFilter::open()
    };
    let err = q.scripthash_history_filtered(sh, &deep).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
        "a deep cursor over the cap must refuse: {err}"
    );
    q.set_max_sh_creates(0);
    assert_eq!(
        q.scripthash_history_filtered(sh, &deep)
            .unwrap()
            .rows
            .iter()
            .map(|r| r.txid)
            .collect::<Vec<_>>(),
        [older],
        "cap 0 serves the deep cursor's older row"
    );
}

/// A `from_height` window answers spends from the spend slots of the
/// script's creates, not by reading every block of the window: a one-create
/// script spent inside a five-block window reads no `input.body` span.
#[test]
fn height_window_reads_spend_slots_not_blocks() {
    let (dir, q) = temp_query("sh-window-slots");
    let sh = script_hash(&[0x56]);
    let (h0, mut cb0) = coinbase_block(0, Fk::NULL, None);
    cb0.outputs = vec![OutputRecord::unspent(1, vec![0x56])];
    let create_txid = cb0.tx.txid;
    let mut prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let create = q.block_tx_fks(Height(0)).unwrap()[0];
    let mut parent = Some(h0.hash);
    let mut spend_txid = None;
    for h in 1..=5u32 {
        let (header, cb) = coinbase_block(h, prev, parent);
        if h == 3 {
            let mut spend = cb.clone();
            spend.tx.txid[30] = 0x5e;
            spend.outputs = vec![OutputRecord::unspent(1, vec![0x54])];
            spend.inputs = vec![InputRecord {
                prev_txid: create_txid,
                parent: rbitcoin_store::InputParent::Prevout {
                    create_fk: create,
                    vout: 0,
                },
                sequence: u32::MAX,
                script_sig: vec![],
                witness: vec![],
            }];
            spend_txid = Some(spend.tx.txid);
            q.commit_class_a_only(&header, &[cb, spend]).unwrap();
            q.confirm_block(Height(h), &header.hash).unwrap();
            prev = q.header_at_height(Height(h)).unwrap().unwrap().0;
        } else {
            prev = q.connect_block(Height(h), &header, &[cb]).unwrap();
        }
        parent = Some(header.hash);
    }
    q.apply_sh_pending().unwrap();
    let filter = rbitcoin_query::scripthash::HistoryFilter {
        from_height: 1,
        ..rbitcoin_query::scripthash::HistoryFilter::open()
    };
    #[cfg(debug_assertions)]
    let _ = q.store.sample_reset_input_edge_spans();
    let rows: Vec<_> = q
        .scripthash_history_filtered(&sh, &filter)
        .unwrap()
        .rows
        .iter()
        .map(|r| (r.height, r.txid))
        .collect();
    assert_eq!(rows, vec![(3, spend_txid.unwrap())], "the spend in the window");
    #[cfg(debug_assertions)]
    assert_eq!(
        q.store.sample_reset_input_edge_spans(),
        0,
        "the window reads no block's inputs"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// One scripthash with more creates than `--max-sh-creates`: the full join
/// refuses; height-ascending and cursor pages that close before the cap are
/// still served; a full newest-first page refuses above the cap; and the
/// create count includes the write-behind that has not reached the durable
/// index yet.
#[test]
fn sh_history_caps() {
    use rbitcoin_query::scripthash::HistoryOrder::NewestFirst;

    let (dir, q) = temp_query("sh-history-caps");
    let sh = script_hash(&[0x51]);
    let probe_sh = script_hash(&[0x52]);
    let add_probe_output = |ta: &mut TxApply| {
        ta.tx.output_count += 1;
        ta.outputs.push(OutputRecord::unspent(1, vec![0x52]));
    };
    let add_quiet_output = |ta: &mut TxApply| {
        ta.tx.output_count += 1;
        ta.outputs.push(OutputRecord::unspent(1, vec![0x53]));
    };
    let mut prev = Fk::NULL;
    let mut parent = None;
    let mut cb_txids = Vec::new();
    for h in 0..5u32 {
        let (header, mut ta) = coinbase_block(h, prev, parent);
        add_probe_output(&mut ta);
        if h >= 1 {
            add_quiet_output(&mut ta);
        }
        parent = Some(header.hash);
        cb_txids.push(ta.tx.txid);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    let create0 = q.block_tx_fks(Height(0)).unwrap()[0];

    let (h5, mut cb5) = coinbase_block(5, prev, parent);
    add_probe_output(&mut cb5);
    add_quiet_output(&mut cb5);
    let tip_cb_txid = cb5.tx.txid;
    let quiet_sh = script_hash(&[0x53]);

    let mut spend = cb5.clone();
    spend.tx.output_count = 1;
    spend.outputs.truncate(1);
    spend.tx.txid[30] = 0x5e;
    spend.inputs = vec![InputRecord {
    prev_txid: cb_txids[0],
    parent: rbitcoin_store::InputParent::Prevout { create_fk: create0, vout: 0 },
    sequence: u32::MAX,
    script_sig: vec![],
    witness: vec![],
}];
    let spend_txid = spend.tx.txid;
    q.commit_class_a_only(&h5, &[cb5, spend]).unwrap();
    q.confirm_block(Height(5), &h5.hash).unwrap();
    assert_eq!(q.pending_sh_create_fks(&sh).len(), 2);
    assert_eq!(
        q.scripthash_create_count(&sh).unwrap(),
        7,
        "the create count includes the pending write-behind"
    );
    q.apply_sh_pending().unwrap();
    assert!(q.pending_sh_create_fks(&sh).is_empty());
    assert_eq!(q.scripthash_create_count(&sh).unwrap(), 7);

    q.set_max_sh_creates(2);
    for err in [
        q.scripthash_chain_stats(&sh).map(|_| ()).unwrap_err(),
        q.scripthash_history(&sh).map(|_| ()).unwrap_err(),
    ] {
        assert!(
            err.to_string() == "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
            "{err}"
        );
    }
    {
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        let stats = q.scripthash_chain_stats(&sh).expect("lifted on this thread");
        assert_eq!((stats.funded_txo_count, stats.spent_txo_count), (7, 1));
        let other = std::thread::scope(|s| {
            s.spawn(|| q.scripthash_chain_stats(&sh).map(|_| ()).unwrap_err().to_string())
                .join()
                .unwrap()
        });
        assert_eq!(
            other, "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
            "another thread keeps the cap"
        );
    }
    assert!(
        q.scripthash_chain_stats(&sh).is_err(),
        "the cap is back once the guard drops"
    );
    ascending_pages_obey_create_cap(&q, &sh, &probe_sh, &cb_txids);

    height_window_obeys_create_cap(&q, &sh, tip_cb_txid, spend_txid);

    let err = sh_page(&q, &sh, NewestFirst, None).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
        "a full newest page over the cap must refuse: {err}"
    );
    deep_cursor_obeys_create_cap(&q, &sh, cb_txids[1], cb_txids[0]);
    assert_eq!(
        sh_page(&q, &sh, NewestFirst, None).unwrap(),
        [spend_txid],
        "the newest row spends the oldest create"
    );
    q.set_max_sh_creates(2);
    assert_unspent_newest_page_stops(&q, quiet_sh, tip_cb_txid);

    // A short page decodes no transaction past the cap, and the fixture's
    // coinbases carry 3 outputs: at cap 3 the 7 creates are still over it.
    q.set_max_sh_creates(3);

    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let page = rbitcoin_query::scripthash::HistoryFilter::esplora_chain_page(None);
    let mut slot = None;
    let rows = q
        .scripthash_history_filtered_slot_in(&sh, &page, &mut slot, &view)
        .expect("paged history skips the unpaged cap")
        .rows;
    assert!(!rows.is_empty());
    assert!(
        slot.is_none(),
        "a paged miss must not fill the join the cap refuses"
    );
    let sums = q
        .scripthash_history_summary_filtered_slot_in(&sh, &page, &mut slot, &view)
        .expect("paged summary skips the unpaged cap")
        .rows;
    assert!(!sums.is_empty());
    assert!(slot.is_none());
    q.set_max_sh_creates(2);
    let err = q
        .scripthash_history_filtered_slot_in(
            &sh,
            &rbitcoin_query::scripthash::HistoryFilter::open(),
            &mut slot,
            &view,
        )
        .unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (7 creates, cap 2)",
        "{err}"
    );

    q.set_max_sh_creates(0);
    assert_eq!(q.scripthash_history(&sh).unwrap().len(), 7);
    assert_newest_page_leaves_slot_empty(&q, &sh);
    q.set_max_sh_creates(7);
    assert_newest_page_leaves_slot_empty(&q, &sh);
    let stats = q.scripthash_chain_stats(&sh).unwrap();
    assert_eq!((stats.funded_txo_count, stats.spent_txo_count), (7, 1));
    history_walk_is_the_open_history(&q, &sh, stats.tx_count);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every row of a history walk, in the order it hands them out.
fn walk_all(
    q: &Query,
    sh: &[u8; 32],
    view: &rbitcoin_query::ChainView,
    wave: usize,
) -> Result<Vec<rbitcoin_query::ScriptHashHistoryItem>, QueryError> {
    let mut walk = rbitcoin_query::scripthash::ShHistoryWalk::new(sh, view, wave);
    let mut rows = Vec::new();
    while let Some(more) = walk.next_rows(q)? {
        rows.extend(more);
    }
    Ok(rows)
}

/// The walk is the Electrum `get_history` list at any wave size, one row
/// per transaction (the totals' `tx_count`), and `--max-sh-creates` does
/// not refuse it.
fn history_walk_is_the_open_history(q: &Query, sh: &[u8; 32], tx_count: u32) {
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let open = q
        .scripthash_history_filtered_in(sh, &rbitcoin_query::HistoryFilter::open(), &view)
        .unwrap()
        .rows;
    assert_eq!(open.len(), tx_count as usize);
    q.set_max_sh_creates(2);
    let refused = q
        .scripthash_history_filtered_in(sh, &rbitcoin_query::HistoryFilter::open(), &view)
        .map(|_| ())
        .unwrap_err();
    assert!(
        matches!(refused, rbitcoin_store::StoreError::ShCreatesCap { .. }),
        "Electrum's open history still refuses: {refused}"
    );
    for wave in [1, 2, 3, rbitcoin_query::scripthash::SH_JOIN_WAVE] {
        let rows = walk_all(q, sh, &view, wave).expect("the walk ignores the cap");
        assert_eq!(rows, open, "wave {wave}");
    }
    q.set_max_sh_creates(0);
}

/// A BIP30 duplicate coinbase: one txid confirmed at two heights, both
/// paying the script. The walk lists each confirmed instance, as the totals
/// count them. Electrum's open history keeps one row at the first height.
#[test]
fn history_walk_lists_each_bip30_instance() {
    let (dir, q) = temp_query("sh-walk-bip30");
    let sh = script_hash(&[0x51]);
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let first = cb0.tx.txid;
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1, cb1) = coinbase_block(1, prev, Some(h0.hash));
    let dup = cb1.tx.txid;
    let prev = q.connect_block(Height(1), &h1, std::slice::from_ref(&cb1)).unwrap();
    let (h2, _) = coinbase_block(2, prev, Some(h1.hash));
    q.connect_block(Height(2), &h2, &[cb1]).unwrap();
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let rows: Vec<(i64, [u8; 32])> = walk_all(&q, &sh, &view, 1)
        .unwrap()
        .iter()
        .map(|r| (r.height, r.txid))
        .collect();
    assert_eq!(rows, [(0, first), (1, dup), (2, dup)]);
    let stats = q.scripthash_chain_stats_in(&sh, &view).unwrap();
    assert_eq!(stats.tx_count as usize, rows.len());
    let electrum = q
        .scripthash_history_filtered_in(&sh, &rbitcoin_query::HistoryFilter::open(), &view)
        .unwrap()
        .rows;
    assert_eq!(
        electrum.iter().map(|r| (r.height, r.txid)).collect::<Vec<_>>(),
        [(0, first), (1, dup)]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A walk whose pinned block leaves the best chain fails instead of ending
/// short or mixing two chains.
#[test]
fn history_walk_fails_once_its_view_leaves_the_chain() {
    let (dir, q) = temp_query("sh-walk-reorg");
    let sh = script_hash(&[0x51]);
    let mut prev = Fk::NULL;
    let mut parent = None;
    for h in 0..3u32 {
        let (header, ta) = coinbase_block(h, prev, parent);
        parent = Some(header.hash);
        prev = q.connect_block(Height(h), &header, &[ta]).unwrap();
    }
    q.apply_sh_pending().unwrap();
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let mut walk = rbitcoin_query::scripthash::ShHistoryWalk::new(&sh, &view, 1);
    let first = walk.next_rows(&q).unwrap().expect("first wave");
    assert!(first.len() <= 1, "{first:?}");
    q.disconnect_tip().unwrap();
    let err = walk.next_rows(&q).unwrap_err();
    assert!(matches!(err, rbitcoin_store::StoreError::Stale(_)), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A newest-first page that reaches a create below the page bound reads every
/// create's spend slots, for a gap inside the 8064-block window and for a
/// wider one alike; the two cases differ only in the height bound. Both take
/// the unpaged cap: over `--max-sh-creates` each refuses, and with the cap
/// off each still returns the spend of the create below the page bound.
#[test]
fn newest_page_gap_obeys_create_cap() {
    let (dir, q) = temp_query("sh-wide-gap-cap");
    let sh = script_hash(&[0x51]);
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let create0_txid = cb0.tx.txid;
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let create0 = q.block_tx_fks(Height(0)).unwrap()[0];
    let (h1, cb1) = coinbase_block(1, prev, Some(h0.hash));
    let prev = q.connect_block(Height(1), &h1, &[cb1]).unwrap();
    let (h2, cb2) = coinbase_block(2, prev, Some(h1.hash));
    let mut spend = cb2.clone();
    spend.tx.txid[31] = 0x5e;
    spend.outputs = vec![OutputRecord::unspent(1, vec![0x54])];
    spend.inputs = vec![InputRecord {
        prev_txid: create0_txid,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: create0,
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    q.commit_class_a_only(&h2, &[cb2, spend]).unwrap();
    q.confirm_block(Height(2), &h2.hash).unwrap();
    let pending_only = script_hash(&[0x54]);
    assert!(
        q.pending_sh_create_fks(&pending_only).len() == 1,
        "the pending output is not durable yet"
    );
    let touch = q.block_touch(Height(2)).unwrap();
    assert!(
        touch.touches(&pending_only),
        "a block touches a script it pays before that posting is durable"
    );
    assert!(touch.touches(&sh), "the block spends an OP_TRUE output");
    assert!(!touch.touches(&script_hash(&[0x00])));
    q.apply_sh_pending().unwrap();
    assert_eq!(q.scripthash_create_count(&sh).unwrap(), 3);

    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let members = q.strong_sh_creates(&sh, &view).unwrap();
    let window = rbitcoin_query::scripthash::NewestWindow {
        bound: Some(1),
        creates: Vec::new(),
    };
    let spend_of_oldest = |hits: Vec<rbitcoin_query::scripthash::SpendHit>| {
        hits.into_iter()
            .any(|hit| hit.parent == create0 && hit.height == 2)
    };

    q.set_max_sh_creates(2);
    for (gap, high) in [("in-window", 2), ("wide", 8_066)] {
        match q.spends_for_newest_page(&sh, &members, &window, high, &view) {
            Err(err) => assert!(
                err.to_string() == "scripthash join exceeds --max-sh-creates (3 creates, cap 2)",
                "{gap}: {err}"
            ),
            Ok(_) => panic!("a {gap} gap over the cap must refuse the join"),
        }
    }

    q.set_max_sh_creates(0);
    for (gap, high) in [("in-window", 2), ("wide", 8_066)] {
        let open = q
            .spends_for_newest_page(&sh, &members, &window, high, &view)
            .unwrap_or_else(|e| panic!("cap 0 still joins the {gap} gap: {e}"));
        assert!(
            spend_of_oldest(open),
            "the {gap} gap returns the spend of the create below the page bound"
        );
    }
    #[cfg(debug_assertions)]
    {
        q.set_heavy_sh_creates(1);
        q.sh_join_probe.arm();
        SH_PAGE_SCAN_HELD.store(false, std::sync::atomic::Ordering::SeqCst);
        rbitcoin_query::scripthash::set_sh_page_scan_hook_for_test(Some(
            note_sh_page_scan_heavy_held,
        ));
        q.spends_for_newest_page(&sh, &members, &window, 2, &view)
            .expect("an in-window page under the heavy turn");
        assert_eq!(
            q.sh_join_probe.entered(),
            (0, 1),
            "an in-window page above --heavy-sh-creates takes the turn"
        );
        assert!(
            SH_PAGE_SCAN_HELD.load(std::sync::atomic::Ordering::SeqCst),
            "the heavy turn was dropped before the page scan"
        );
        q.sh_join_probe.disarm();
        q.set_heavy_sh_creates(rbitcoin_query::DEFAULT_HEAVY_SH_CREATES);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A block touches the script of each output it spends, not the scripts of
/// that transaction's other outputs.
#[test]
fn block_touch_skips_unspent_siblings() {
    let (dir, q) = temp_query("touch-siblings");
    let (h0, mut cb0) = coinbase_block(0, Fk::NULL, None);
    cb0.tx.output_count = 2;
    cb0.outputs = vec![
        OutputRecord::unspent(1, vec![0x56]),
        OutputRecord::unspent(1, vec![0x55]),
    ];
    let parent_txid = cb0.tx.txid;
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let parent = q.block_tx_fks(Height(0)).unwrap()[0];
    let (h1, cb1) = coinbase_block(1, prev, Some(h0.hash));
    let mut spend = cb1.clone();
    spend.tx.txid[31] = 0x5e;
    spend.outputs = vec![OutputRecord::unspent(1, vec![0x54])];
    spend.inputs = vec![InputRecord {
        prev_txid: parent_txid,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: parent,
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    q.commit_class_a_only(&h1, &[cb1, spend]).unwrap();
    q.confirm_block(Height(1), &h1.hash).unwrap();
    let touch = q.block_touch(Height(1)).unwrap();
    assert!(touch.touches(&script_hash(&[0x56])), "the spent output");
    assert!(touch.touches(&script_hash(&[0x54])), "a created output");
    assert!(
        !touch.touches(&script_hash(&[0x55])),
        "the parent's unspent output"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(debug_assertions)]
thread_local! {
    static TOUCH_REPLACE: std::cell::RefCell<Option<(HeaderRecord, TxApply)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(debug_assertions)]
fn replace_tip_during_touch(q: &Query) {
    let (header, tx) = TOUCH_REPLACE
        .with(|slot| slot.borrow_mut().take())
        .expect("replacement block");
    q.disconnect_tip().unwrap();
    q.connect_block(Height(1), &header, &[tx]).unwrap();
}

/// A touch set is the block whose header was read, even when a same-height
/// reorg lands before the set is built. Keyed by that header's hash, the
/// replacement's set would hide the old block's scripts if it reconnects.
#[cfg(debug_assertions)]
#[test]
fn block_touch_is_the_block_whose_header_was_read() {
    let (dir, q) = temp_query("touch-reorg");
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let prev = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let (h1a, mut cb1a) = coinbase_block(1, prev, Some(h0.hash));
    cb1a.outputs = vec![OutputRecord::unspent(1, vec![0x5a])];
    q.connect_block(Height(1), &h1a, &[cb1a]).unwrap();
    let (mut h1b, mut cb1b) = coinbase_block(1, prev, Some(h0.hash));
    h1b.nonce = h1b.nonce.wrapping_add(1);
    rehash_header(&mut h1b, &h0.hash);
    cb1b.tx.txid[5] = 0xbb;
    cb1b.outputs = vec![OutputRecord::unspent(1, vec![0x5b])];
    TOUCH_REPLACE.with(|slot| *slot.borrow_mut() = Some((h1b.clone(), cb1b)));
    rbitcoin_query::scripthash::set_block_touch_hook_for_test(Some(replace_tip_during_touch));
    let touch = q.block_touch(Height(1)).unwrap();
    assert!(
        touch.touches(&script_hash(&[0x5a])),
        "the block whose header was read"
    );
    assert!(
        !touch.touches(&script_hash(&[0x5b])),
        "the replacement's set under the old block's hash"
    );
    let touch = q.block_touch(Height(1)).unwrap();
    assert!(touch.touches(&script_hash(&[0x5b])), "the replacement, read again");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Newest-first pages stay on the page path above, at, and below the cap.
/// Same-height order is the block position, newest first (the second tx
/// of block 2 has the lower txid), a sibling output's spend is not a row, and the
/// page after the tip creates is the spend of an older coin.
#[test]
fn newest_page_ignores_cap_and_sibling_spends() {
    use rbitcoin_query::scripthash::HistoryOrder::NewestFirst;

    let (dir, q) = temp_query("sh-newest-page");
    let sh = script_hash(&[0x51]);
    let (h0, mut cb0) = coinbase_block(0, Fk::NULL, None);
    cb0.tx.output_count = 2;
    cb0.outputs.push(OutputRecord::unspent(1, vec![0x99]));
    let cb0_txid = cb0.tx.txid;
    let h0fk = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let create0 = q.block_tx_fks(Height(0)).unwrap()[0];

    let (h1, cb1) = coinbase_block(1, h0fk, Some(h0.hash));
    let cb1_txid = cb1.tx.txid;
    let mut spend_a = cb1.clone();
    spend_a.tx.txid[31] = 0xee;
    spend_a.tx.output_count = 1;
    spend_a.outputs = vec![OutputRecord::unspent(1, vec![0x00])];
    spend_a.inputs = vec![InputRecord {
        prev_txid: cb0_txid,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: create0,
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    let spend_txid = spend_a.tx.txid;
    let mut spend_sib = spend_a.clone();
    spend_sib.tx.txid[31] = 0x11;
    spend_sib.inputs[0].parent = rbitcoin_store::InputParent::Prevout {
        create_fk: create0,
        vout: 1,
    };
    let sib_txid = spend_sib.tx.txid;
    let h1fk = q
        .connect_block(Height(1), &h1, &[cb1, spend_a, spend_sib])
        .unwrap();

    let (h2, mut hi_txid) = coinbase_block(2, h1fk, Some(h1.hash));
    hi_txid.tx.txid[30] = 0xff;
    let hi = hi_txid.tx.txid;
    let mut lo_txid = hi_txid.clone();
    lo_txid.tx.txid[30] = 0x10;
    let lo = lo_txid.tx.txid;
    q.connect_block(Height(2), &h2, &[hi_txid, lo_txid]).unwrap();

    let page = |after| sh_page(&q, &sh, NewestFirst, after).unwrap();
    assert_eq!(
        page(None),
        vec![lo],
        "same-height order is the block position, not the txid"
    );
    assert_eq!(page(Some(lo)), vec![hi]);
    assert_eq!(
        page(Some(hi)),
        vec![spend_txid],
        "the next page is the spend of the older coin"
    );

    let full = q.scripthash_history(&sh).unwrap();
    assert!(
        !full.iter().any(|i| i.txid == sib_txid),
        "sibling spend is not this script"
    );
    // Newest first in block order: block 2's lo then hi, block 1's spend
    // then its coinbase, then block 0's coinbase.
    let newest = vec![lo, hi, spend_txid, cb1_txid, cb0_txid];
    let open = short_newest_summary(&q, &sh, None);
    assert_eq!(
        open.iter().map(|(txid, _)| *txid).collect::<Vec<_>>(),
        newest,
        "fewer creates than the limit is the whole history, including the spend"
    );
    assert!(open
        .iter()
        .any(|(txid, value)| *txid == spend_txid && *value == -50_0000_0000));
    assert!(open
        .iter()
        .any(|(txid, value)| *txid == hi && *value == 50_0000_0000));
    let after_hi = short_newest_summary(&q, &sh, Some(hi));
    assert!(!after_hi.iter().any(|(txid, _)| *txid == hi));
    assert!(after_hi
        .iter()
        .any(|(txid, value)| *txid == spend_txid && *value == -50_0000_0000));
    q.set_max_sh_creates(0);
    assert_eq!(page(None), vec![lo]);
    assert_eq!(short_newest_summary(&q, &sh, None), open);
    assert_newest_page_leaves_slot_empty(&q, &sh);
    q.set_max_sh_creates(100);
    assert_newest_page_leaves_slot_empty(&q, &sh);
    // A short page decodes no transaction past the cap, and the oldest
    // create carries 2 outputs: at cap 2 the 4 creates are still over it.
    q.set_max_sh_creates(2);
    assert_eq!(
        short_newest_summary(&q, &sh, None),
        open,
        "a short page over the cap matches the uncapped page"
    );
    assert_eq!(short_newest_summary(&q, &sh, Some(hi)), after_hi);
    assert_newest_page_leaves_slot_empty(&q, &sh);
    q.set_max_sh_creates(1);
    let err = q.scripthash_chain_stats(&sh).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (4 creates, cap 1)",
        "{err}"
    );
    let err = sh_page(&q, &sh, NewestFirst, Some(hi)).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (4 creates, cap 1)",
        "a full newest page over the cap must refuse: {err}"
    );
    q.set_max_sh_creates(0);
    assert_eq!(page(Some(hi)), vec![spend_txid]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Limit 2 at the tip is the tip create plus the spend of the oldest coin.
/// The create between them is a real row and is not on that page.
#[test]
fn newest_page_is_tip_events_not_creates_between() {
    use rbitcoin_query::scripthash::HistoryOrder::NewestFirst;

    let (dir, q) = temp_query("sh-newest-window");
    let sh = script_hash(&[0x51]);
    let (h0, cb0) = coinbase_block(0, Fk::NULL, None);
    let old_txid = cb0.tx.txid;
    let h0fk = q.connect_block(Height(0), &h0, &[cb0]).unwrap();
    let old = q.block_tx_fks(Height(0)).unwrap()[0];

    let (h1, cb1) = coinbase_block(1, h0fk, Some(h0.hash));
    let mid = cb1.tx.txid;
    let h1fk = q.connect_block(Height(1), &h1, &[cb1]).unwrap();

    let (h2, tip) = coinbase_block(2, h1fk, Some(h1.hash));
    let tip_txid = tip.tx.txid;
    let mut spend = tip.clone();
    spend.tx.txid[31] = 0xff;
    spend.tx.output_count = 1;
    spend.outputs = vec![OutputRecord::unspent(1, vec![0x00])];
    spend.inputs = vec![InputRecord {
        prev_txid: old_txid,
        parent: rbitcoin_store::InputParent::Prevout {
            create_fk: old,
            vout: 0,
        },
        sequence: u32::MAX,
        script_sig: vec![],
        witness: vec![],
    }];
    let spend_txid = spend.tx.txid;
    q.connect_block(Height(2), &h2, &[tip, spend]).unwrap();

    let filter = rbitcoin_query::scripthash::HistoryFilter {
        limit: Some(2),
        order: NewestFirst,
        ..rbitcoin_query::scripthash::HistoryFilter::open()
    };
    let rows = q.scripthash_history_filtered(&sh, &filter).unwrap().rows;
    let txids: Vec<[u8; 32]> = rows.iter().map(|r| r.txid).collect();
    assert_eq!(txids, vec![spend_txid, tip_txid]);
    assert!(!txids.contains(&mid), "a create between the tip events is not on the page");

    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let sums = q
        .scripthash_history_summary_filtered_in(&sh, &filter, &view)
        .unwrap()
        .rows;
    assert_eq!(sums.len(), 2);
    assert_eq!(sums[0].txid, spend_txid);
    assert_eq!(sums[0].value, -50_0000_0000);
    assert_eq!(sums[1].txid, tip_txid);
    assert_eq!(sums[1].value, 50_0000_0000);
    assert_eq!(
        sh_page(&q, &sh, NewestFirst, Some(spend_txid)).unwrap(),
        vec![tip_txid]
    );

    q.set_max_sh_creates(1);
    let err = q.scripthash_history_filtered(&sh, &filter).unwrap_err();
    assert!(
        err.to_string() == "scripthash join exceeds --max-sh-creates (3 creates, cap 1)",
        "a full newest page over the cap must refuse: {err}"
    );
    assert_newest_page_leaves_slot_empty(&q, &sh);
    q.set_max_sh_creates(0);
    assert_eq!(
        q.scripthash_history_filtered(&sh, &filter)
            .unwrap()
            .rows
            .iter()
            .map(|r| r.txid)
            .collect::<Vec<_>>(),
        vec![spend_txid, tip_txid]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn script_pay(n: u32, script: u8) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&n.to_le_bytes());
    txid[31] = script;
    TxApply {
        tx: TxRecord { txid, version: 1, locktime: 0, input_count: 1, output_count: 1 },
        inputs: vec![InputRecord {
            prev_txid: [0u8; 32],
            parent: rbitcoin_store::InputParent::Coinbase,
            sequence: u32::MAX,
            script_sig: vec![],
            witness: vec![],
        }],
        outputs: vec![OutputRecord::unspent(1, vec![script])],
    }
}

fn pay_txid(n: u32) -> [u8; 32] {
    script_pay(n, 0x51).tx.txid
}

/// More creates than one txout wave, split by a spent-body hole wider than
/// the pin merge. Chain stats, balance, and listunspent see every create.
/// A height-ascending page is the two height-0 pays, then the lexicographic
/// txid at height 1. The same page with the spend index off is those two
/// pays: a create with no spend slots still closes the page.
#[test]
fn height_page_and_unpaged_join_follow_spend_groups() {
    const N: u32 = 4097;
    let (dir, q) = temp_query("sh-spend-once");
    let sh = script_hash(&[0x51]);
    let (header, mut cb) = coinbase_block(0, Fk::NULL, None);
    cb.outputs[0] = OutputRecord::unspent(1, vec![0x00]);
    let mut gap = script_pay(N, 0x00);
    gap.tx.output_count = 8193;
    gap.outputs = vec![OutputRecord::unspent(1, vec![0x00]); 8193];
    let block0 = vec![cb, script_pay(0, 0x51), script_pay(1, 0x51), gap];
    let tip = q.connect_block(Height(0), &header, &block0).unwrap();
    let (header1, mut cb1) = coinbase_block(1, tip, Some(header.hash));
    cb1.outputs[0] = OutputRecord::unspent(1, vec![0x00]);
    let mut block1 = Vec::with_capacity((N - 2) as usize + 1);
    block1.push(cb1);
    for n in 2..N {
        block1.push(script_pay(n, 0x51));
    }
    q.connect_block(Height(1), &header1, &block1).unwrap();

    let asc = |limit| rbitcoin_query::scripthash::HistoryFilter {
        limit: Some(limit),
        order: rbitcoin_query::scripthash::HistoryOrder::HeightAsc,
        ..rbitcoin_query::scripthash::HistoryFilter::open()
    };
    let page = q.scripthash_history_filtered(&sh, &asc(2)).unwrap().rows;
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].txid, pay_txid(0));
    assert_eq!(page[1].txid, pay_txid(1));

    let wider = q.scripthash_history_filtered(&sh, &asc(3)).unwrap().rows;
    assert_eq!(wider.len(), 3);
    assert_eq!(wider[2].height, 1);
    assert_eq!(wider[2].txid, pay_txid(256));

    let stats = q.scripthash_chain_stats(&sh).unwrap();
    assert_eq!(stats.funded_txo_count, N);
    assert_eq!(stats.funded_txo_sum, i64::from(N));
    assert_eq!(stats.spent_txo_count, 0);
    assert_eq!(stats.spent_txo_sum, 0);
    assert_eq!(stats.tx_count, N);
    let bal = q.scripthash_balance(&sh).unwrap();
    assert_eq!(bal.confirmed, i64::from(N));
    assert_eq!(q.scripthash_listunspent(&sh).unwrap().len(), N as usize);

    q.set_spend_index(false);
    let quiet = q.scripthash_history_filtered(&sh, &asc(2)).unwrap().rows;
    assert_eq!(quiet.len(), 2);
    assert_eq!(quiet[0].txid, pay_txid(0));
    assert_eq!(quiet[1].txid, pay_txid(1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// One block on `tip` holding `txs`; the new tip.
fn outputs_block(
    q: &Query,
    tip: Option<(u32, Fk, [u8; 32])>,
    txs: &[TxApply],
) -> Option<(u32, Fk, [u8; 32])> {
    let (h, prev_fk, prev_hash) = match tip {
        None => (0, Fk::NULL, None),
        Some((h, fk, hash)) => (h + 1, fk, Some(hash)),
    };
    let header = rbitcoin_query::testutil::fixture_header(h, 0, prev_fk, prev_hash, txs);
    let fk = q.connect_block(Height(h), &header, txs).unwrap();
    Some((h, fk, header.hash))
}

/// One transaction paying `script` with `outputs` outputs.
fn pay_outputs(tag: u8, outputs: u32, script: &[u8]) -> TxApply {
    let mut txid = [0u8; 32];
    txid[0] = tag;
    txid[31] = 0xd7;
    TxApply {
        tx: TxRecord { txid, version: 2, locktime: 0, input_count: 1, output_count: outputs },
        inputs: vec![InputRecord::coinbase(u32::MAX, vec![tag], vec![])],
        outputs: (0..u64::from(outputs))
            .map(|v| OutputRecord::unspent(v + 1, script.to_vec()))
            .collect(),
    }
}

/// With `--max-sh-creates` off, a script paid by two transactions is
/// admitted light on its create count. Its expanded outputs count against
/// `--heavy-sh-creates`: at the threshold the read stays light and answers
/// while another read holds the heavy turn; one output past it the read
/// takes the turn, so it refuses `heavy turn busy` while the turn is held
/// and answers once the turn is free.
#[test]
fn heavy_turn_counts_outputs_not_transactions() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-heavy-outputs");
    let heavy = 8;
    q.set_heavy_sh_creates(heavy);
    assert_eq!(q.heavy_sh_creates(), heavy);
    q.set_max_sh_creates(0);
    let half = heavy / 2;
    let (at, over): (&[u8], &[u8]) = (&[0x5a], &[0x5b]);
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    let tip = outputs_block(&q, tip, &[pay_outputs(2, half, at), pay_outputs(3, half, at)]);
    outputs_block(&q, tip, &[pay_outputs(4, half, over), pay_outputs(5, half + 1, over)]);
    let (sh_at, sh_over) = (script_hash(at), script_hash(over));
    assert_eq!(q.scripthash_create_count(&sh_at).unwrap(), 2);
    assert_eq!(q.scripthash_create_count(&sh_over).unwrap(), 2);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");

    let turn = std::sync::Arc::clone(&q.heavy_sh_join).try_acquire_owned().unwrap();
    let stats = q.scripthash_chain_stats_in(&sh_at, &view).unwrap();
    assert_eq!(stats.funded_txo_count, heavy);
    let err = q.scripthash_chain_stats_in(&sh_over, &view).unwrap_err();
    assert!(
        matches!(err, rbitcoin_store::StoreError::Rejected("heavy turn busy")),
        "{err}"
    );
    drop(turn);
    let stats = q.scripthash_chain_stats_in(&sh_over, &view).unwrap();
    assert_eq!(stats.funded_txo_count, heavy + 1);
    assert_eq!(q.heavy_sh_join.available_permits(), 1);
}

/// With `--max-sh-creates` at 4 the outputs bound is 9. A script paid by one
/// transaction with four outputs answers, and one paid by one transaction
/// with ten outputs is refused before that transaction is decoded: its
/// output count is read from index metadata first, so no decode holds the
/// ten outputs.
#[cfg(debug_assertions)]
#[test]
fn one_create_past_the_cap_is_refused_before_its_decode() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-one-create-cap");
    q.set_max_sh_creates(4);
    let (at, over): (&[u8], &[u8]) = (&[0x5e], &[0x5f]);
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    outputs_block(&q, tip, &[pay_outputs(2, 4, at), pay_outputs(3, 10, over)]);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _ = q.sample_reset_sh_decode_wave_peak();
    let stats = q.scripthash_chain_stats_in(&script_hash(at), &view).unwrap();
    assert_eq!(stats.funded_txo_count, 4);
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 4);
    let err = q
        .scripthash_chain_stats_in(&script_hash(over), &view)
        .unwrap_err();
    assert!(
        matches!(
            err,
            rbitcoin_store::StoreError::ShTxOutputsCap { outputs: 10, cap: 4 }
        ),
        "{err}"
    );
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 0);
}

/// A store with `--max-sh-creates` at 4, so one decode wave holds at most
/// four outputs. Script `at` is paid by two transactions of two outputs
/// each (four, one wave); script `over` by two and three (five, one output
/// past the wave). Neither passes the cap in transactions.
#[cfg(debug_assertions)]
fn wave_budget_store(
    label: &str,
) -> (rbitcoin_query::testutil::TempDir, Query, [u8; 32], [u8; 32]) {
    let (dir, q) = rbitcoin_query::testutil::tiny_query_labeled(label);
    q.set_max_sh_creates(4);
    let (at, over): (&[u8], &[u8]) = (&[0x5c], &[0x5d]);
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    let tip = outputs_block(&q, tip, &[pay_outputs(2, 2, at), pay_outputs(3, 2, at)]);
    outputs_block(&q, tip, &[pay_outputs(4, 2, over), pay_outputs(5, 3, over)]);
    let (sh_at, sh_over) = (script_hash(at), script_hash(over));
    assert_eq!(q.scripthash_create_count(&sh_at).unwrap(), 2);
    assert_eq!(q.scripthash_create_count(&sh_over).unwrap(), 2);
    (dir, q, sh_at, sh_over)
}

/// The Esplora history walk is served whatever its outputs, and decodes
/// each step in output-bounded waves: at the wave budget one decode holds
/// all four outputs, one output past it no decode holds more than the
/// budget.
#[cfg(debug_assertions)]
#[test]
fn history_walk_decodes_in_output_bounded_waves() {
    let (_dir, q, sh_at, sh_over) = wave_budget_store("sh-walk-waves");
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let wave = rbitcoin_query::scripthash::SH_JOIN_WAVE;
    let _ = q.sample_reset_sh_decode_wave_peak();
    assert_eq!(walk_all(&q, &sh_at, &view, wave).unwrap().len(), 2);
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 4);
    assert_eq!(walk_all(&q, &sh_over, &view, wave).unwrap().len(), 2);
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 3);
}

/// A newest-first page no longer than its limit is served whatever its
/// outputs, and its spend-index read decodes in output-bounded waves: at
/// the wave budget one decode holds all four outputs, one output past it
/// no decode holds more than the budget.
#[cfg(debug_assertions)]
#[test]
fn short_newest_page_decodes_in_output_bounded_waves() {
    let (_dir, q, sh_at, sh_over) = wave_budget_store("sh-page-waves");
    assert!(q.spend_index_enabled());
    let _ = q.sample_reset_sh_decode_wave_peak();
    assert_eq!(short_newest_summary(&q, &sh_at, None).len(), 2);
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 4);
    assert_eq!(short_newest_summary(&q, &sh_over, None).len(), 2);
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 3);
}

/// A newest-first page longer than its limit decodes the bodies of its
/// rows in the same output-bounded waves as its spend read. With
/// `--max-sh-creates` at 4, two transactions at one height each pay the
/// script once among three outputs; a page of one keeps both (same
/// height), counts two outputs paying the script and is served, and no
/// decode holds more than one transaction's three outputs.
#[cfg(debug_assertions)]
#[test]
fn newest_page_body_decodes_in_output_bounded_waves() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-page-body-waves");
    q.set_max_sh_creates(4);
    let (paid, other): (&[u8], &[u8]) = (&[0x63], &[0x64]);
    let mut first = pay_outputs(2, 3, other);
    first.outputs[0] = OutputRecord::unspent(1, paid.to_vec());
    let mut second = pay_outputs(3, 3, other);
    second.outputs[0] = OutputRecord::unspent(1, paid.to_vec());
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    outputs_block(&q, tip, &[first, second]);
    let sh = script_hash(paid);
    assert_eq!(q.scripthash_create_count(&sh).unwrap(), 2);
    assert!(q.spend_index_enabled());
    let mut filter = rbitcoin_query::scripthash::HistoryFilter::esplora_chain_page(None);
    filter.limit = Some(1);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let _ = q.sample_reset_sh_decode_wave_peak();
    let rows = q
        .scripthash_history_summary_filtered_in(&sh, &filter, &view)
        .expect("newest page of one")
        .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, 1);
    assert_eq!(q.sample_reset_sh_decode_wave_peak(), 3);
}

/// The page body decode reads a create's `create.loc` row to split its
/// waves, then loads the body at that row
/// ([`rbitcoin_query::combined_stage::load_creates_at_locs`]). A row read
/// before the create's block is disconnected and the chain re-extended
/// still loads that create's own outputs, the same as a fresh load: the
/// disconnect keeps the archived create and the re-extension appends new
/// creates past it.
#[test]
fn a_create_loc_row_read_before_a_reorg_still_loads_its_own_outputs() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-loc-across-reorg");
    let paid: &[u8] = &[0x65];
    let first = pay_outputs(2, 3, paid);
    let txid = first.tx.txid;
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    outputs_block(&q, tip, &[first]);
    let fk = q.store().get_fk_by_txid(&txid).unwrap().expect("create fk");
    let locs = q.store().tx_create_loc_range_batch(&[fk]).unwrap();
    assert!(locs[0].is_some());
    let load_at_locs = || {
        rbitcoin_query::combined_stage::load_creates_at_locs(
            q.store(),
            &[fk],
            &locs,
            rbitcoin_store::IdxBodyMode::Outs,
        )
        .unwrap()
    };
    let outs = |c: &[rbitcoin_query::CombinedCreate]| {
        c.iter()
            .map(|c| {
                c.decoded_outs
                    .as_ref()
                    .expect("decoded outs")
                    .1
                    .iter()
                    .map(|o| (o.value, o.script.clone()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let before = outs(&load_at_locs());
    assert_eq!(
        before,
        vec![(1..=3).map(|v| (v, paid.to_vec())).collect::<Vec<_>>()]
    );

    q.disconnect_tip().unwrap();
    let other: &[u8] = &[0x66];
    let mut replacement = pay_outputs(3, 4, other);
    replacement.tx.locktime = 1;
    let replacement_txid = replacement.tx.txid;
    outputs_block(&q, tip, &[replacement]);
    let appended = q
        .store()
        .get_fk_by_txid(&replacement_txid)
        .unwrap()
        .expect("replacement fk");
    assert!(appended.0 > fk.0, "the re-extension appends past the create");

    let after = outs(&load_at_locs());
    assert_eq!(after, before);
    let fresh = rbitcoin_query::load_creates_once(
        q.store(),
        &[fk],
        rbitcoin_store::IdxBodyMode::Outs,
    )
    .unwrap();
    assert_eq!(outs(&fresh), before);
}

#[cfg(debug_assertions)]
static SH_PAGE_BODY_HELD: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(debug_assertions)]
fn note_sh_page_body_heavy_held(q: &Query) {
    let held = q.heavy_sh_join.available_permits() == 0;
    SH_PAGE_BODY_HELD.store(held, std::sync::atomic::Ordering::SeqCst);
}

/// A newest-first page of one row over a script paid by two transactions
/// is admitted light on its create count (`--heavy-sh-creates` at 4). Its
/// spend read expands five outputs paying the script and takes the heavy
/// turn; the page still holds that turn when it decodes its rows' bodies.
#[cfg(debug_assertions)]
#[test]
fn newest_page_keeps_the_heavy_turn_its_outputs_took() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-page-turn");
    q.set_max_sh_creates(0);
    q.set_heavy_sh_creates(4);
    let script: &[u8] = &[0x60];
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    let tip = outputs_block(&q, tip, &[pay_outputs(2, 5, script)]);
    outputs_block(&q, tip, &[pay_outputs(3, 5, script)]);
    let sh = script_hash(script);
    assert_eq!(q.scripthash_create_count(&sh).unwrap(), 2);
    assert!(q.spend_index_enabled());
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let filter = rbitcoin_query::scripthash::HistoryFilter {
        limit: Some(1),
        ..rbitcoin_query::scripthash::HistoryFilter::esplora_chain_page(None)
    };
    assert_eq!(q.heavy_sh_join.available_permits(), 1);
    SH_PAGE_BODY_HELD.store(false, std::sync::atomic::Ordering::SeqCst);
    rbitcoin_query::scripthash::set_sh_page_body_hook_for_test(Some(
        note_sh_page_body_heavy_held,
    ));
    let page = q
        .scripthash_history_summary_filtered_in(&sh, &filter, &view)
        .expect("a one-row newest page");
    assert_eq!(page.rows.len(), 1);
    assert!(
        SH_PAGE_BODY_HELD.load(std::sync::atomic::Ordering::SeqCst),
        "the heavy turn was released before the page decoded its rows"
    );
    assert_eq!(q.heavy_sh_join.available_permits(), 1);
}

/// With `--max-sh-creates` at 4 the outputs bound is 9. A transaction
/// paying the script once among nine outputs, more than the cap and at the
/// bound, is served. One among ten outputs is refused before its decode
/// with the transaction-wide error, not the error that counts outputs
/// paying the script: one output pays it, ten are in the transaction.
#[test]
fn a_transaction_past_the_cap_is_refused_with_its_own_error() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-tx-outputs-cap");
    q.set_max_sh_creates(4);
    assert_eq!(rbitcoin_query::scripthash::sh_outputs_bound(4), 9);
    let (paid, other, at): (&[u8], &[u8], &[u8]) = (&[0x61], &[0x62], &[0x63]);
    let mut mixed = pay_outputs(2, 10, other);
    mixed.outputs[0] = OutputRecord::unspent(1, paid.to_vec());
    let mut at_bound = pay_outputs(3, 9, other);
    at_bound.outputs[0] = OutputRecord::unspent(1, at.to_vec());
    let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
    outputs_block(&q, tip, &[mixed, at_bound]);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    let stats = q
        .scripthash_chain_stats_in(&script_hash(at), &view)
        .expect("a transaction at the bound");
    assert_eq!(stats.funded_txo_count, 1);
    let err = q
        .scripthash_chain_stats_in(&script_hash(paid), &view)
        .unwrap_err();
    assert!(
        matches!(
            err,
            rbitcoin_store::StoreError::ShTxOutputsCap { outputs: 10, cap: 4 }
        ),
        "{err}"
    );
    assert_eq!(
        err.to_string(),
        "scripthash join exceeds --max-sh-creates (a transaction paying the script has 10 outputs, cap 4)"
    );
}

/// A newest-first page of `sh` no longer than its limit (25), its rows or
/// its refusal.
fn short_newest_page(
    q: &Query,
    sh: &[u8; 32],
) -> Result<Vec<rbitcoin_query::scripthash::ScriptHashTxSummary>, rbitcoin_store::StoreError> {
    let filter = rbitcoin_query::scripthash::HistoryFilter::esplora_chain_page(None);
    let view = q.pin_sh_chain_view().unwrap().expect("sh view");
    q.scripthash_history_summary_filtered_in(sh, &filter, &view)
        .map(|page| page.rows)
}

/// A newest-first page no longer than its limit decodes its rows' bodies,
/// and with the spend index its spend read decodes them first. With
/// `--max-sh-creates` at 4 (outputs bound 9), a transaction paying the
/// script once among ten outputs is refused from its `create.loc` row
/// before either decode, with the spend index and without it. With the cap
/// lifted the page is served.
#[cfg(debug_assertions)]
#[test]
fn a_short_newest_page_refuses_a_transaction_past_the_cap_before_its_decode() {
    for spend_index in [true, false] {
        let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-short-page-tx-cap");
        q.set_max_sh_creates(4);
        q.set_spend_index(spend_index);
        let (paid, other): (&[u8], &[u8]) = (&[0x93], &[0x67]);
        let mut mixed = pay_outputs(2, 10, other);
        mixed.outputs[0] = OutputRecord::unspent(1, paid.to_vec());
        let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
        outputs_block(&q, tip, &[mixed]);
        let sh = script_hash(paid);
        assert_eq!(q.scripthash_create_count(&sh).unwrap(), 1);
        let _ = q.sample_reset_sh_decode_wave_peak();
        let err = short_newest_page(&q, &sh).unwrap_err();
        assert!(
            matches!(
                err,
                rbitcoin_store::StoreError::ShTxOutputsCap { outputs: 10, cap: 4 }
            ),
            "spend index {spend_index}: {err}"
        );
        assert_eq!(q.sample_reset_sh_decode_wave_peak(), 0, "spend index {spend_index}");
        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        let rows = short_newest_page(&q, &sh).expect("the page with the cap lifted");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, 1);
    }
}

#[cfg(debug_assertions)]
thread_local! {
    static SH_SHORT_PAGE_BODIES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(debug_assertions)]
fn count_short_page_body(_q: &Query) {
    SH_SHORT_PAGE_BODIES.with(|n| n.set(n.get() + 1));
}

/// A newest-first page no longer than its limit holds the outputs paying
/// the script of its rows, one per row and the extra ones past the first.
/// With `--max-sh-creates` at 4 (a wave of 4 outputs, an outputs bound of
/// 9), three transactions paying the script with all four of their outputs
/// hold 9 extra outputs, more than the cap and at the bound, and are
/// served. Four such transactions are refused once the extra outputs pass
/// 9, after the fourth transaction's wave (12 extra), with the spend index
/// and without it; no decode holds more than one transaction's outputs.
/// With the spend index the spend read refuses, so the page body is never
/// decoded; without it the body decode refuses. With the cap lifted the
/// page of four is served.
#[cfg(debug_assertions)]
#[test]
fn a_short_newest_page_counts_the_extra_outputs_paying_the_script() {
    for spend_index in [true, false] {
        let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-short-page-outputs");
        q.set_max_sh_creates(4);
        q.set_spend_index(spend_index);
        let (served, refused): (&[u8], &[u8]) = (&[0x68], &[0x69]);
        let tip = outputs_block(&q, None, &[pay_outputs(1, 1, &[0x53])]);
        let tip = outputs_block(
            &q,
            tip,
            &[pay_outputs(2, 4, served), pay_outputs(3, 4, served), pay_outputs(7, 4, served)],
        );
        outputs_block(
            &q,
            tip,
            &[
                pay_outputs(4, 4, refused),
                pay_outputs(5, 4, refused),
                pay_outputs(6, 4, refused),
                pay_outputs(8, 4, refused),
            ],
        );
        let (sh_served, sh_refused) = (script_hash(served), script_hash(refused));
        assert_eq!(q.scripthash_create_count(&sh_served).unwrap(), 3);
        assert_eq!(q.scripthash_create_count(&sh_refused).unwrap(), 4);
        assert_eq!(rbitcoin_query::scripthash::sh_outputs_bound(4), 9);

        let _ = q.sample_reset_sh_decode_wave_peak();
        let rows = short_newest_page(&q, &sh_served).expect("9 extra outputs at the bound");
        assert_eq!(rows.len(), 3, "spend index {spend_index}");
        assert!(rows.iter().all(|row| row.value == 10), "{rows:?}");
        assert_eq!(q.sample_reset_sh_decode_wave_peak(), 4, "spend index {spend_index}");

        SH_SHORT_PAGE_BODIES.with(|n| n.set(0));
        rbitcoin_query::scripthash::set_sh_page_body_hook_for_test(Some(count_short_page_body));
        let err = short_newest_page(&q, &sh_refused).unwrap_err();
        rbitcoin_query::scripthash::set_sh_page_body_hook_for_test(None);
        assert!(
            matches!(
                err,
                rbitcoin_store::StoreError::ShOutputsCap { outputs: 12, cap: 4 }
            ),
            "spend index {spend_index}: {err}"
        );
        assert_eq!(q.sample_reset_sh_decode_wave_peak(), 4, "spend index {spend_index}");
        let bodies = if spend_index { 0 } else { 1 };
        assert_eq!(SH_SHORT_PAGE_BODIES.with(std::cell::Cell::get), bodies);

        let _lift = rbitcoin_query::scripthash::lift_max_sh_creates();
        let rows = short_newest_page(&q, &sh_refused).expect("the page with the cap lifted");
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|row| row.value == 10), "{rows:?}");
    }
}
