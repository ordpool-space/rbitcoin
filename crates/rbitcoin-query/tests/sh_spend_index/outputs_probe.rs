//! The extra-outputs probe: a script at or below the cap in creates and
//! above it in outputs, found by counting the outputs each transaction
//! pays a script beyond the first.

use super::*;
use rbitcoin_store::StoreError;

/// One block per transaction, each paying `outs`.
fn pays(g: &mut Gen, q: &Query, outs: &[&[u8]]) {
    let outs: Vec<(u64, &[u8])> = outs.iter().map(|s| (1_000u64, *s)).collect();
    let tx = g.tx(&[], &outs);
    g.block(q, &[tx]);
}

/// Against a cap of [`T`] (10):
/// - A: one transaction paying it 6 times, 5 paying it once: 6 creates,
///   11 outputs, above the cap in outputs only.
/// - E: one paying it 5 times, 5 paying it once: 6 creates, 10 outputs,
///   at the cap.
/// - B: one paying it twice: 1 create, 2 outputs.
/// - D: 10 paying it once, one paying it twice: 11 creates, above the cap
///   in creates.
/// - C: the first block's coinbase, paid once.
///
/// 25 creates, 36 outputs; A, E, B and D have extra outputs: 5 + 4 + 1 + 1.
fn extra_outputs(label: &str) -> (TempDir, Query) {
    let (dir, q) = new_query(label);
    let mut g = Gen::default();
    g.first(&q);
    pays(&mut g, &q, &[A; 6]);
    for _ in 0..5 {
        pays(&mut g, &q, &[A]);
    }
    pays(&mut g, &q, &[E; 5]);
    for _ in 0..5 {
        pays(&mut g, &q, &[E]);
    }
    pays(&mut g, &q, &[B, B]);
    for _ in 0..10 {
        pays(&mut g, &q, &[D]);
    }
    pays(&mut g, &q, &[D, D]);
    (dir, q)
}

/// The outputs paying `script` as a read expands them.
fn expanded_outputs(q: &Query, script: &[u8]) -> (u32, usize) {
    let sh = script_hash(script);
    let fks = q.store.scripthash.create_fks(&sh).unwrap();
    let outs = q
        .expand_create_fks_wave(&sh, &fks, ShJoinNeed::BALANCE)
        .unwrap();
    (q.scripthash_create_count(&sh).unwrap(), outs.len())
}

#[test]
fn the_probe_finds_a_script_above_the_cap_in_outputs_only() {
    let (_dir, q) = extra_outputs("sh-outputs-probe");
    assert_eq!(expanded_outputs(&q, A), (6, 11), "A: 6 creates, 11 outputs");
    assert_eq!(expanded_outputs(&q, E), (6, 10), "E: 6 creates, 10 outputs");
    let whole = q
        .sh_outputs_probe(ShSpendBackfillThrottle::default(), &mut free())
        .unwrap();
    assert_eq!(
        (
            whole.cap,
            whole.creates,
            whole.outputs,
            whole.entries,
            whole.extra
        ),
        (T, 25, 36, 4, 11),
        "{whole}"
    );
    assert_eq!(whole.last_fk, 25, "{whole}");
    assert_eq!(
        (whole.over_cap, whole.over_cap_max_outputs, whole.cancelled),
        (1, 11, false),
        "only A: E is at the cap, D above it in creates. {whole}"
    );
    assert_eq!(
        whole.table_bytes,
        rbitcoin_query::sh_outputs_probe::sh_outputs_table_bytes(whole.capacity as usize, 36)
    );
    assert!(whole.capacity >= 4, "{whole}");
    assert!(
        whole.to_string().starts_with(
            "sh-outputs probe: done cap=10 last_fk=25 creates=25 outputs=36 entries=4 \
             extra=11 capacity="
        ),
        "{whole}"
    );
    q.set_sh_spend_pass_sizes(4, 1 << 20);
    let chunked = q
        .sh_outputs_probe(ShSpendBackfillThrottle::default(), &mut free())
        .unwrap();
    assert_eq!(
        (
            chunked.creates,
            chunked.outputs,
            chunked.entries,
            chunked.extra,
            chunked.over_cap,
            chunked.over_cap_max_outputs
        ),
        (25, 36, 4, 11, 1, 11),
        "chunks of 4 creates count the same. {chunked}"
    );
}

#[test]
fn a_cancelled_probe_reports_what_it_read() {
    let (_dir, q) = extra_outputs("sh-outputs-probe-stop");
    q.set_sh_spend_pass_sizes(4, 1 << 20);
    let r = q
        .sh_outputs_probe(ShSpendBackfillThrottle::default(), &mut stop_after(2))
        .unwrap();
    // fks 1..=4: C's coinbase, A paid 6 times, A, A.
    assert_eq!(
        (
            r.cancelled,
            r.creates,
            r.outputs,
            r.entries,
            r.extra,
            r.over_cap
        ),
        (true, 4, 9, 1, 5, 0),
        "{r}"
    );
    assert!(
        r.to_string().starts_with("sh-outputs probe: stopped "),
        "{r}"
    );
}

/// A wave naming an fk past the last transaction loads no body for it,
/// and the expand refuses it as corrupt rather than answering without
/// that create's outputs.
#[test]
fn a_wave_with_an_fk_past_the_last_transaction_is_refused() {
    let (_dir, q) = extra_outputs("sh-wave-unknown-fk");
    let sh = script_hash(A);
    let fks = q.store.scripthash.create_fks(&sh).unwrap();
    let last = *q
        .store
        .scripthash
        .create_fks(&script_hash(D))
        .unwrap()
        .last()
        .unwrap();
    let past = Fk(last.0 + 1);
    let wave = [fks[0], past];
    let missing = "invariant: SH create body missing after load";
    match q.expand_create_fks_wave(&sh, &wave, ShJoinNeed::BALANCE) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, missing),
        other => panic!("expected the missing-body refusal, got {other:?}"),
    }
    let mut siblings = Vec::new();
    match q.expand_create_fks_wave_siblings(&sh, &wave, ShJoinNeed::BALANCE, &mut siblings) {
        Err(StoreError::Corrupt(m)) => assert_eq!(m, missing),
        other => panic!("expected the missing-body refusal, got {other:?}"),
    }
    assert_eq!(
        q.expand_create_fks_wave(&sh, &fks[..1], ShJoinNeed::BALANCE)
            .unwrap()
            .len(),
        6,
        "the same wave without the unknown fk expands A's first create"
    );
}
