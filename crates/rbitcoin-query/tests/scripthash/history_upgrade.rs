//! Single-phase schema-32 per-key `ver=2 -> ver=3` promotion tests (#3085).
//!
//! Seeds real `ver=2` `Extent` megakeys (via `spend_annotate_pending` during
//! SH apply so spend slots populate without live 257-crossing promotion), then
//! exercises per-key promotion, multi-output/self-spend accounting, resume
//! after stop, concurrent reorg retry, new-block catch-up between installs,
//! `spend_annotate_pending` deferral (never dropping `utxo_ckpt` jobs or
//! losing promotion requests), and supervisor lifecycle.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rbitcoin_primitives::{Fk, Height};
use rbitcoin_query::sh_promote::{
    prove_history_suffix_keeps_an_earlier_spend, set_history_row_hook, set_history_scan_hook,
    spawn_sh_promote_supervisor, PromoteOutcome,
};
use rbitcoin_query::testutil::FixtureChain;
use rbitcoin_query::TxApply;
use rbitcoin_store::scripthash_pages::ShHistoryStats;
use rbitcoin_store::scripthash_slabs::SH_MEGAKEY_MIN_FKS;
use rbitcoin_store::{script_hash, HeaderRecord, InputParent, InputRecord, OutputRecord, TxRecord};

fn make_txid(h: u32, tag: u8) -> [u8; 32] {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[31] = tag;
    txid
}

fn make_header(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>) -> HeaderRecord {
    make_header_tagged(h, prev, parent_hash, 0x7a)
}

fn make_header_tagged(h: u32, prev: Fk, parent_hash: Option<[u8; 32]>, tag: u8) -> HeaderRecord {
    let version = 1;
    let timestamp = h + 1;
    let bits = rbitcoin_consensus::REGTEST_POW_BITS;
    let nonce = h;
    let mut merkle = [0u8; 32];
    merkle[0..4].copy_from_slice(&h.to_le_bytes());
    merkle[4] = tag;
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

fn connect_ver2_only(q: &rbitcoin_query::Query, h: u32, hdr: &HeaderRecord, txs: &[TxApply]) -> Fk {
    q.commit_class_a_only(hdr, txs).unwrap();
    let fk = q.confirm_block(Height(h), &hdr.hash).unwrap();
    let tok = q.store().note_spend_annotate_pending(0);
    q.release_index_writebehind(Height(h));
    q.apply_sh_pending().unwrap();
    q.store().clear_spend_annotate_pending(tok);
    fk
}

fn seed_ver2_key_mode(
    q: &rbitcoin_query::Query,
    scripts: &[Vec<u8>],
    heights: u32,
    spend_period: u32,
) -> (Fk, [u8; 32], Vec<Vec<[u8; 32]>>) {
    let other = vec![0x61];
    let genesis_txid = make_txid(0, 0xcb);
    q.set_genesis_coinbase_txid(genesis_txid);
    q.set_sh_index_enabled(true);
    q.set_spend_index(true);
    q.enter_tip_index_mode();

    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    let mut coin_txids: Vec<Vec<[u8; 32]>> = vec![Vec::new(); scripts.len()];

    for h in 0..=heights {
        let hdr = make_header(h, prev_fk, prev_hash);
        let mut txs = Vec::new();
        let mut cb_outs = Vec::new();
        for s in scripts {
            cb_outs.push(OutputRecord::unspent(1000, s.clone()));
        }
        cb_outs.push(OutputRecord::unspent(0, vec![0x6a, 0x01, 0xaa]));
        let cb_id = make_txid(h, 0xcb);
        txs.push(make_coinbase(h, cb_id, cb_outs));
        if h >= 1 {
            for (si, list) in coin_txids.iter_mut().enumerate() {
                list.push(cb_id);
                let do_spend = match spend_period {
                    0 => false,
                    2 => h >= 2 && h % 2 == 0,
                    _ => h >= 2 && h % spend_period != 0,
                };
                if do_spend {
                    let prev = list[list.len() - 2];
                    let sp_id = make_txid(h, 0x40 + si as u8);
                    txs.push(make_spend(
                        sp_id,
                        prev,
                        si as u32,
                        vec![OutputRecord::unspent(900, other.clone())],
                    ));
                }
            }
        }
        prev_fk = connect_ver2_only(q, h, &hdr, &txs);
        prev_hash = Some(hdr.hash);
    }
    (prev_fk, prev_hash.unwrap(), coin_txids)
}

#[test]
fn single_phase_promotion_installs_ver3_stats_and_checkpoint_and_is_idempotent() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-single");
    let script = vec![0x51];
    let sh = script_hash(&script);
    let op_sh = script_hash(&[0x6a, 0x01, 0xaa]);

    let n_blocks = SH_MEGAKEY_MIN_FKS; // heights 1..=257 (257 creates excl. genesis)
    let (tip_fk, tip_hash, coin_txids) =
        seed_ver2_key_mode(&q, std::slice::from_ref(&script), n_blocks, 4);

    // Add one block containing:
    //  1) a coinbase paying `script` TWICE in one tx (2 outputs, 1 row)
    //  2) a self-spend of block 4's coin paying back to `script` (1 row, fund + spend)
    let h_extra = n_blocks + 1;
    let hdr_extra = make_header(h_extra, tip_fk, Some(tip_hash));
    let cb_multi = make_coinbase(
        h_extra,
        make_txid(h_extra, 0xcb),
        vec![
            OutputRecord::unspent(500, script.clone()),
            OutputRecord::unspent(600, script.clone()),
        ],
    );
    let self_sp = make_spend(
        make_txid(h_extra, 0x55),
        coin_txids[0][2], // block 3 coinbase (unspent because h=4 skips spending)
        0,
        vec![OutputRecord::unspent(950, script.clone())],
    );
    connect_ver2_only(&q, h_extra, &hdr_extra, &[cb_multi, self_sp]);
    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_none(),
        "seeded key must start on ver=2"
    );

    q.index_sh_spends().unwrap();
    let stats = q
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("promoted to ver=3");
    let base_spends = (2..=n_blocks).filter(|h| h % 4 != 0).count() as u32;
    assert_eq!(stats.funded_txo_count, n_blocks + 3);
    assert_eq!(
        stats.funded_txo_sum,
        i64::from(n_blocks) * 1000 + 500 + 600 + 950
    );
    assert_eq!(stats.spent_txo_count, base_spends + 1);
    assert_eq!(stats.spent_txo_sum, i64::from(base_spends + 1) * 1000);
    assert_eq!(stats.tx_count, n_blocks + base_spends + 2);
    assert!(
        q.store.scripthash.history_stats(&op_sh).unwrap().is_none(),
        "OP_RETURN script must never promote"
    );
    assert_ne!(
        q.store.scripthash.utxo_ckpt_height(&sh).unwrap(),
        u32::MAX,
        "sparse promoted key must carry a checkpoint"
    );
    assert_eq!(q.sh_promote_keys_promoted(), 1);

    // Second call is an idempotent no-op.
    q.index_sh_spends().unwrap();
    assert_eq!(q.sh_promote_keys_promoted(), 1);
    assert_eq!(q.store.scripthash.history_stats(&sh).unwrap(), Some(stats));
}

#[test]
fn per_key_promotion_handles_multiple_megakeys_and_tracks_count() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-multi");
    let s1 = vec![0x51];
    let s2 = vec![0x52];
    let s3 = vec![0x53];
    let scripts = vec![s1.clone(), s2.clone(), s3.clone()];
    let n_blocks = SH_MEGAKEY_MIN_FKS;
    seed_ver2_key_mode(&q, &scripts, n_blocks, 2);

    q.index_sh_spends().unwrap();
    // 3 primary scripts + the spend-sink script `0x61` (which received 384 creates).
    assert_eq!(q.sh_promote_keys_promoted(), 4);
    for s in &scripts {
        let sh = script_hash(s);
        let stats = q.store.scripthash.history_stats(&sh).unwrap().unwrap();
        let expected_spends = n_blocks / 2;
        assert_eq!(
            stats,
            ShHistoryStats {
                tx_count: n_blocks + expected_spends,
                funded_txo_count: n_blocks,
                funded_txo_sum: i64::from(n_blocks) * 1000,
                spent_txo_count: expected_spends,
                spent_txo_sum: i64::from(expected_spends) * 1000,
            }
        );
    }
}

/// A pass reports the creates of every key it promotes, as a `/progress` stage
/// and in its first and last log line. A pass without a key reports nothing.
#[test]
fn promotion_reports_its_progress_in_creates() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-progress");
    let scripts = vec![vec![0x51], vec![0x52]];
    // Every second block spends into the sink script `0x61`: one more key.
    seed_ver2_key_mode(&q, &scripts, SH_MEGAKEY_MIN_FKS, 2);
    let creates: u32 = [&scripts[0][..], &scripts[1][..], &[0x61]]
        .iter()
        .map(|s| q.store.scripthash.create_count(&script_hash(s)).unwrap())
        .filter(|n| *n >= SH_MEGAKEY_MIN_FKS)
        .sum();
    let pass = || {
        rbitcoin_log::capture_logs(true);
        rbitcoin_log::progress::capture_finished(true);
        q.index_sh_spends().unwrap();
        let stages = rbitcoin_log::progress::take_finished();
        let lines = rbitcoin_log::take_logs();
        rbitcoin_log::progress::capture_finished(false);
        rbitcoin_log::capture_logs(false);
        let lines: Vec<String> = lines
            .into_iter()
            .map(|(_, line)| line)
            .filter(|line| line.contains("scripthash history upgrade"))
            .collect();
        (stages, lines)
    };
    let (stages, lines) = pass();
    let keys = q.sh_promote_keys_promoted();
    assert!(keys >= 2);
    let [stage] = &stages[..] else {
        panic!("{stages:?}");
    };
    assert_eq!(stage.stage, "scripthash history upgrade");
    assert_eq!((stage.done, stage.total), (creates.into(), creates.into()));
    let [start, end] = &lines[..] else {
        panic!("{lines:?}");
    };
    assert!(
        start.ends_with(&format!("start keys={keys} creates={creates}")),
        "{start}"
    );
    assert!(
        end.contains(&format!("complete keys={keys} creates={creates} elapsed=")),
        "{end}"
    );
    assert_eq!(pass(), (Vec::new(), Vec::new()), "nothing left to promote");
}

#[test]
fn promotion_resumes_cleanly_after_mid_pass_stop() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-resume");
    let s1 = vec![0x51];
    let s2 = vec![0x52];
    let scripts = vec![s1.clone(), s2.clone()];
    let sh1 = script_hash(&s1);
    let sh2 = script_hash(&s2);
    seed_ver2_key_mode(&q, &scripts, SH_MEGAKEY_MIN_FKS, 0);
    assert!(q.store.scripthash.history_stats(&sh1).unwrap().is_none());
    assert!(q.store.scripthash.history_stats(&sh2).unwrap().is_none());

    let stop = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let stop_hook = Arc::clone(&stop);
    let calls_hook = Arc::clone(&calls);
    set_history_row_hook(Some(Box::new(move || {
        if calls_hook.fetch_add(1, Ordering::Relaxed) >= 1 {
            stop_hook.store(true, Ordering::Relaxed);
        }
    })));
    rbitcoin_log::capture_logs(true);
    assert_eq!(
        q.index_sh_spends_until(&stop).unwrap(),
        PromoteOutcome::Stopped
    );
    set_history_row_hook(None);
    let lines = rbitcoin_log::take_logs();
    rbitcoin_log::capture_logs(false);
    assert!(
        lines
            .iter()
            .any(|(_, line)| line.contains("scripthash history upgrade paused keys=1/2 ")),
        "{lines:?}"
    );

    let done_count = [sh1, sh2]
        .iter()
        .filter(|sh| q.store.scripthash.history_stats(sh).unwrap().is_some())
        .count();
    assert_eq!(
        done_count, 1,
        "exactly one key should be promoted before stop"
    );

    assert_eq!(
        q.index_sh_spends_until(&AtomicBool::new(false)).unwrap(),
        PromoteOutcome::Complete
    );
    assert!(q.store.scripthash.history_stats(&sh1).unwrap().is_some());
    assert!(q.store.scripthash.history_stats(&sh2).unwrap().is_some());
    assert_eq!(q.sh_promote_keys_promoted(), 2);
}

#[test]
fn promotion_catches_up_new_block_arriving_during_collection() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-catchup");
    let script = vec![0x51];
    let other = vec![0x62];
    let sh = script_hash(&script);
    let n_blocks = SH_MEGAKEY_MIN_FKS;
    let (tip_fk, tip_hash, coin_txids) =
        seed_ver2_key_mode(&q, std::slice::from_ref(&script), n_blocks, 0);

    let q_arc = Arc::new(q);
    let fired = Arc::new(AtomicBool::new(false));
    let q_hook = Arc::clone(&q_arc);
    let fired_hook = Arc::clone(&fired);
    set_history_scan_hook(Some(Box::new(move |h| {
        // Connect a new block (paying `script` AND spending an older output)
        // while `collect_key_history` is mid-walk so `catch_up_unlocked` +
        // `scan_key_blocks` must incorporate both rows without missing either.
        if h == 50 && !fired_hook.swap(true, Ordering::Relaxed) {
            let next_h = n_blocks + 1;
            let hdr = make_header_tagged(next_h, tip_fk, Some(tip_hash), 0x9c);
            let cb = make_coinbase(
                next_h,
                make_txid(next_h, 0xcf),
                vec![OutputRecord::unspent(1500, vec![0x51])],
            );
            let sp = make_spend(
                make_txid(next_h, 0x55),
                coin_txids[0][4], // height 5 coinbase (unspent)
                0,
                vec![OutputRecord::unspent(900, other.clone())],
            );
            connect_ver2_only(&q_hook, next_h, &hdr, &[cb, sp]);
        }
    })));
    assert_eq!(
        q_arc
            .index_sh_spends_until(&AtomicBool::new(false))
            .unwrap(),
        PromoteOutcome::Complete
    );
    set_history_scan_hook(None);

    assert!(fired.load(Ordering::Relaxed));
    let stats = q_arc.store.scripthash.history_stats(&sh).unwrap().unwrap();
    assert_eq!(
        stats.funded_txo_count,
        n_blocks + 1,
        "catch-up scan must pick up the output connected during collection"
    );
    assert_eq!(stats.funded_txo_sum, i64::from(n_blocks) * 1000 + 1500);
    assert_eq!(
        stats.spent_txo_count, 1,
        "catch-up scan must pick up the spend connected during collection"
    );
    assert_eq!(stats.spent_txo_sum, 1000);
    assert_eq!(stats.tx_count, n_blocks + 2);
}

#[test]
fn promotion_rescans_on_concurrent_reorg_during_scan() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-reorg");
    let script = vec![0x51];
    let sh = script_hash(&script);
    let n_blocks = SH_MEGAKEY_MIN_FKS;
    seed_ver2_key_mode(&q, std::slice::from_ref(&script), n_blocks, 0);

    let q_clone = Arc::new(q);
    let fired = Arc::new(AtomicBool::new(false));
    let q_hook = Arc::clone(&q_clone);
    let fired_hook = Arc::clone(&fired);
    set_history_scan_hook(Some(Box::new(move |h| {
        if h == 50 && !fired_hook.swap(true, Ordering::Relaxed) {
            q_hook.disconnect_tip().unwrap();
            let prev = q_hook
                .header_at_height(Height(n_blocks - 1))
                .unwrap()
                .unwrap();
            let alt = make_header_tagged(n_blocks, prev.0, Some(prev.1.hash), 0x8b);
            let alt_cb = make_coinbase(
                n_blocks,
                make_txid(n_blocks, 0xee),
                vec![OutputRecord::unspent(2500, vec![0x51])],
            );
            connect_ver2_only(&q_hook, n_blocks, &alt, &[alt_cb]);
        }
    })));
    q_clone.index_sh_spends().unwrap();
    set_history_scan_hook(None);

    assert!(fired.load(Ordering::Relaxed));
    let stats = q_clone
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("promoted after rescan");
    assert_eq!(stats.funded_txo_count, n_blocks);
    assert_eq!(
        stats.funded_txo_sum,
        i64::from(n_blocks - 1) * 1000 + 2500,
        "promoted stats must reflect the reorged tip"
    );
}

/// More creates than one read-ahead chunk, and a chain switch between two
/// chunks: the second chunk is read ahead with creates of the old tip in it.
#[test]
fn promotion_reads_creates_ahead_and_rescans_after_a_reorg_between_chunks() {
    const FAN: u32 = 4200;
    const TIP: u32 = 12;
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-ahead");
    let script = vec![0x51];
    let other = vec![0x62];
    let sh = script_hash(&script);
    q.set_genesis_coinbase_txid(make_txid(0, 0xcb));
    q.set_sh_index_enabled(true);
    q.set_spend_index(true);
    q.enter_tip_index_mode();

    // Block 1 funds FAN coins elsewhere, block 2 moves each of them to
    // `script` in its own tx, and every later block pays `script` once and
    // spends one of those outputs.
    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    for h in 0..=TIP {
        let hdr = make_header(h, prev_fk, prev_hash);
        let cb_outs = match h {
            1 => vec![OutputRecord::unspent(1000, other.clone()); FAN as usize],
            3.. => vec![OutputRecord::unspent(700, script.clone())],
            _ => vec![OutputRecord::unspent(1000, other.clone())],
        };
        let mut txs = vec![make_coinbase(h, make_txid(h, 0xcb), cb_outs)];
        match h {
            2 => txs.extend((0..FAN).map(|i| {
                make_spend(
                    make_txid_idx(2, 0x33, i),
                    make_txid(1, 0xcb),
                    i,
                    vec![OutputRecord::unspent(1000, script.clone())],
                )
            })),
            3.. => txs.push(make_spend(
                make_txid(h, 0x44),
                make_txid_idx(2, 0x33, h),
                0,
                vec![OutputRecord::unspent(900, other.clone())],
            )),
            _ => {}
        }
        prev_fk = connect_ver2_only(&q, h, &hdr, &txs);
        prev_hash = Some(hdr.hash);
    }
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_none());
    let creates = u64::from(FAN + TIP - 2);

    let q = Arc::new(q);
    let fired = Arc::new(AtomicBool::new(false));
    let (q_hook, fired_hook) = (Arc::clone(&q), Arc::clone(&fired));
    set_history_scan_hook(Some(Box::new(move |h| {
        if h == 2 && !fired_hook.swap(true, Ordering::Relaxed) {
            q_hook.disconnect_tip().unwrap();
            let prev = q_hook.header_at_height(Height(TIP - 1)).unwrap().unwrap();
            let alt = make_header_tagged(TIP, prev.0, Some(prev.1.hash), 0x8b);
            let alt_cb = make_coinbase(
                TIP,
                make_txid(TIP, 0xee),
                vec![OutputRecord::unspent(2500, vec![0x51])],
            );
            connect_ver2_only(&q_hook, TIP, &alt, &[alt_cb]);
        }
    })));
    let _ = q.store.txs.sample_reset_body_decodes();
    q.index_sh_spends().unwrap();
    set_history_scan_hook(None);
    let decodes = q.store.txs.sample_reset_body_decodes();

    assert!(fired.load(Ordering::Relaxed));
    let stats = q.store.scripthash.history_stats(&sh).unwrap().unwrap();
    // The new tip pays 2500 and spends nothing.
    assert_eq!(u64::from(stats.funded_txo_count), creates);
    assert_eq!(
        stats.funded_txo_sum,
        i64::from(FAN) * 1000 + i64::from(TIP - 3) * 700 + 2500
    );
    assert_eq!(stats.spent_txo_count, TIP - 3);
    assert_eq!(stats.spent_txo_sum, i64::from(TIP - 3) * 1000);
    assert_eq!(stats.tx_count, FAN + (TIP - 3) * 2 + 1);

    // Two walks (the switch restarts the key), each decoding every create
    // once ahead and once in the collecting thread.
    assert!(
        decodes >= 4 * (creates - 1),
        "{decodes} decodes for {creates} creates"
    );
}

#[test]
fn promotion_and_utxo_worker_defer_without_dropping_while_spend_annotate_pending() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-spend-gate");
    let script = vec![0x51];
    let sh = script_hash(&script);
    let n_blocks = SH_MEGAKEY_MIN_FKS + 10;
    seed_ver2_key_mode(&q, std::slice::from_ref(&script), n_blocks, 4);

    let tok = q.store().note_spend_annotate_pending(0);
    assert_eq!(
        q.index_sh_spends_until(&AtomicBool::new(false)).unwrap(),
        PromoteOutcome::Deferred,
        "promotion must return Deferred while spend_annotate_pending covers watermark"
    );
    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_none(),
        "promotion must not write while spend_annotate_pending is set"
    );

    q.store().clear_spend_annotate_pending(tok);
    assert_eq!(
        q.index_sh_spends_until(&AtomicBool::new(false)).unwrap(),
        PromoteOutcome::Complete
    );
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_some());

    // Queue a Reseed while spend_annotate_pending covers pin: worker must defer
    // (return Ok(false)) and KEEP the job queued so it completes once cleared.
    let tok2 = q.store().note_spend_annotate_pending(0);
    let before = q.store.scripthash.utxo_ckpt_stamp(&sh).unwrap();
    assert!(q
        .utxo_ckpt
        .try_push(&sh, rbitcoin_query::utxo_ckpt::UtxoCkptOp::Reseed));
    assert!(
        !q.run_utxo_ckpt_once().unwrap(),
        "deferred reseed must report false so worker sleeps instead of spinning"
    );
    assert!(
        q.utxo_reseed_queued(&sh),
        "deferred reseed must remain queued instead of being dropped"
    );
    assert_eq!(q.store.scripthash.utxo_ckpt_stamp(&sh).unwrap(), before);

    q.store().clear_spend_annotate_pending(tok2);
    assert!(
        q.run_utxo_ckpt_once().unwrap(),
        "reseed must run once spend_annotate_pending clears"
    );
    assert!(!q.utxo_reseed_queued(&sh));
}

#[test]
fn promote_supervisor_runs_on_startup_and_exits_cleanly_on_stop() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-supervisor");
    let script = vec![0x51];
    let sh = script_hash(&script);
    seed_ver2_key_mode(&q, std::slice::from_ref(&script), SH_MEGAKEY_MIN_FKS, 0);
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_none());

    let q = Arc::new(q);
    let stop = Arc::new(AtomicBool::new(false));
    let handle = spawn_sh_promote_supervisor(Arc::clone(&q), Arc::clone(&stop));

    let deadline = Instant::now() + Duration::from_secs(5);
    while q.store.scripthash.history_stats(&sh).unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        q.store.scripthash.history_stats(&sh).unwrap().is_some(),
        "supervisor must run the initial startup promotion pass automatically"
    );

    stop.store(true, Ordering::Relaxed);
    q.wake_for_stop();
    handle.join().unwrap();
}

fn make_txid_idx(h: u32, kind: u8, idx: u32) -> [u8; 32] {
    let mut txid = [0u8; 32];
    txid[0..4].copy_from_slice(&h.to_le_bytes());
    txid[4..8].copy_from_slice(&idx.to_le_bytes());
    txid[31] = kind;
    txid
}

#[test]
fn packed_ver2_extent_promotes_to_ver3_via_packed_discovery() {
    let (_dir, q) = rbitcoin_query::testutil::tiny_query_labeled("sh-promote-packed");
    let script = vec![0x51];
    let op_script = vec![0x6a, 0x01, 0xaa];
    let other_spk = |h: u32, kind: u8, idx: u32| {
        vec![0x61, h as u8, kind, (idx & 0xff) as u8, (idx >> 8) as u8]
    };
    let sh = script_hash(&script);
    let op_sh = script_hash(&op_script);
    let n_blocks: u32 = 12;
    let per_block: u32 = 180;
    let spends_per_block: u32 = 150;

    q.set_genesis_coinbase_txid(make_txid_idx(0, 0xcb, 0));
    q.set_spend_index(true);
    q.set_sh_index_enabled(false);

    let mut prev_fk = Fk::NULL;
    let mut prev_hash = None;
    let mut prev_block_funds: Vec<[u8; 32]> = Vec::new();

    for h in 0..=n_blocks {
        let hdr = make_header(h, prev_fk, prev_hash);
        let mut txs = Vec::new();
        let mut block_funds = Vec::new();
        if h == 0 {
            txs.push(make_coinbase(
                0,
                make_txid_idx(0, 0xcb, 0),
                vec![OutputRecord::unspent(1000, other_spk(0, 0xcb, 0))],
            ));
        } else {
            let mut chain_prev = make_txid_idx(h, 0x10, 0);
            let mut chain_val: u64 = 1_000_000;
            block_funds.push(chain_prev);
            txs.push(make_coinbase(
                h,
                chain_prev,
                vec![
                    OutputRecord::unspent(1000, script.clone()),
                    OutputRecord::unspent(0, op_script.clone()),
                    OutputRecord::unspent(chain_val, other_spk(h, 0x10, 0)),
                ],
            ));
            for idx in 1..per_block {
                let txid = make_txid_idx(h, 0x10, idx);
                chain_val -= 1500;
                txs.push(make_spend(
                    txid,
                    chain_prev,
                    2,
                    vec![
                        OutputRecord::unspent(1000, script.clone()),
                        OutputRecord::unspent(0, op_script.clone()),
                        OutputRecord::unspent(chain_val, other_spk(h, 0x10, idx)),
                    ],
                ));
                block_funds.push(txid);
                chain_prev = txid;
            }
            if h >= 2 {
                for (idx, prev_id) in prev_block_funds
                    .iter()
                    .take(spends_per_block as usize)
                    .enumerate()
                {
                    txs.push(make_spend(
                        make_txid_idx(h, 0x40, idx as u32),
                        *prev_id,
                        0,
                        vec![OutputRecord::unspent(900, other_spk(h, 0x40, idx as u32))],
                    ));
                }
            }
        }
        q.commit_class_a_only(&hdr, &txs).unwrap();
        prev_fk = q.confirm_block(Height(h), &hdr.hash).unwrap();
        prev_hash = Some(hdr.hash);
        if h >= 1 {
            prev_block_funds = block_funds;
        }
    }

    // Keep live head completely empty and materialize packed MPHF ver=2 shards
    // via the production cold-pack path (matches write-probe allowlist).
    // Only `sh` and `op_sh` exceed the 2048 B slab and become packed extents.
    q.set_sh_index_enabled(true);
    rbitcoin_store::materialize_sh_unsorted_from_class_a(&q.store, 1, 1, None).unwrap();
    q.set_sh_indexed_through_height(Some(n_blocks));

    let mut head_keys = 0usize;
    q.store
        .scripthash
        .for_each_head(|_, _| {
            head_keys += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(head_keys, 0, "live head must stay empty");

    let mut packed_ver2 = 0usize;
    q.store
        .scripthash
        .for_each_packed_extent(|ext| {
            if !ext.history {
                packed_ver2 += 1;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(packed_ver2, 2, "expected 2 packed ver=2 extents");
    assert!(q.store.scripthash.history_stats(&sh).unwrap().is_none());

    q.index_sh_spends().unwrap();
    let stats = q
        .store
        .scripthash
        .history_stats(&sh)
        .unwrap()
        .expect("packed ver=2 extent must promote to ver=3");
    let expected_funded = n_blocks * per_block;
    let expected_spends = (n_blocks - 1) * spends_per_block;
    assert_eq!(stats.funded_txo_count, expected_funded);
    assert_eq!(stats.funded_txo_sum, i64::from(expected_funded) * 1000);
    assert_eq!(stats.spent_txo_count, expected_spends);
    assert_eq!(stats.spent_txo_sum, i64::from(expected_spends) * 1000);
    assert!(
        q.store.scripthash.history_stats(&op_sh).unwrap().is_none(),
        "OP_RETURN script must never promote from packed extent"
    );
    assert_ne!(
        q.store.scripthash.utxo_ckpt_height(&sh).unwrap(),
        u32::MAX,
        "sparse promoted packed key must carry a checkpoint"
    );
    assert_eq!(q.sh_promote_keys_promoted(), 1);

    // Second pass is idempotent on already-promoted packed extent.
    q.index_sh_spends().unwrap();
    assert_eq!(q.sh_promote_keys_promoted(), 1);
}

#[test]
fn history_suffix_scan_keeps_earlier_spend() {
    prove_history_suffix_keeps_an_earlier_spend();
}
