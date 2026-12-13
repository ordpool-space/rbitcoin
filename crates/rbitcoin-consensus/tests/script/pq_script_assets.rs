//! Shared vectors for P2MR (BIP 360) and OP_CHECKSHRINCS, from the reference branch of Bitcoin Core
//! (`tests/fixtures/README.md` has the commit).
//!
//! Each entry is one input spend, in Core's `script_assets_test.json` shape,
//! plus `requires`: the deployments whose rules the spend exercises. Core
//! checks that an invalid entry fails the same way with only those active,
//! so the entries whose `requires` we implement can run here with the flags
//! of the others dropped. An entry must accept or reject as the file says,
//! and a reject must carry the error mapped from Core's message.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bitcoin::consensus::deserialize;
use bitcoin::hashes::Hash;
use bitcoin::hex::FromHex;
use bitcoin::{Amount, ScriptBuf, Transaction, TxOut, Witness};
use rbitcoin_consensus::block::{
    JobPrevouts, JobTx, PinParts, ScriptCheckJob, ScriptVerifyFlags, SharedPrevout,
};
use rbitcoin_consensus::error::ConsensusError;
use rbitcoin_consensus::script::crypto::TapSpentHashes;
use rbitcoin_consensus::script::verify_input;
use serde_json::Value;

/// The deployments this tree and its reference branch implement.
const IMPLEMENTED: &[&str] = &["P2MR", "CHECKSHRINCS"];

/// Core `ScriptErrorString` → our script error, for every error an entry
/// this tree runs can expect. A Core error may map to more than one of ours:
/// Core's PUSH_SIZE covers both an oversized witness item and an oversized push.
const ERRORS: &[(&str, &str)] = &[
    ("Invalid Schnorr signature", "tapscript CHECKSIG failed"),
    (
        "Invalid Taproot control block size",
        "TAPROOT_WRONG_CONTROL_SIZE",
    ),
    (
        "Script evaluated without error but finished with a false/empty top stack element",
        "script false",
    ),
    (
        "The lowest bit of the first byte of a P2MR control block must be set",
        "P2MR_CONTROL_BIT",
    ),
    ("Stack size limit exceeded", "stack size"),
    (
        "Stack size must be exactly one after execution",
        "cleanstack",
    ),
    ("Push value size limit exceeded", "PUSH_SIZE"),
    ("Push value size limit exceeded", "push too large"),
    ("Witness program hash mismatch", "WITNESS_PROGRAM_MISMATCH"),
    ("Empty public key in tapscript", "tapscript empty pubkey"),
    (
        "Witness program was passed an empty witness",
        "WITNESS_PROGRAM_WITNESS_EMPTY",
    ),
    (
        "Operation not valid with the current stack size",
        "stack empty",
    ),
    (
        "Script number overflowed or is non-minimally encoded",
        "scriptnum overflow",
    ),
    // OP_CHECKSHRINCS (0xd2) is undefined outside tapscript.
    ("Opcode missing or not understood", "unknown opcode 0xd2"),
    (
        "Invalid SHRINCS signature hash type",
        "SHRINCS_SIG_HASHTYPE",
    ),
    ("Invalid SHRINCS signature size", "SHRINCS_SIG_SIZE"),
    ("Invalid SHRINCS signature", "SHRINCS_SIG"),
    (
        "Script failed an OP_CHECKSHRINCSVERIFY operation",
        "CHECKSHRINCSVERIFY",
    ),
    (
        "Too much signature validation relative to witness weight",
        "tapscript validation weight",
    ),
];

fn hex(s: &str) -> Vec<u8> {
    Vec::<u8>::from_hex(s).expect("fixture hex")
}

fn flags(names: &str) -> ScriptVerifyFlags {
    let mut f = ScriptVerifyFlags::buried(false, false, false, false, false);
    f.null_dummy = false;
    f.witness_active = false;
    for name in names.split(',') {
        match name {
            "P2SH" => f.bip16_active = true,
            "DERSIG" => f.bip66_active = true,
            "CHECKLOCKTIMEVERIFY" => f.bip65_active = true,
            "CHECKSEQUENCEVERIFY" => f.bip112_active = true,
            "WITNESS" => f.witness_active = true,
            "NULLDUMMY" => f.null_dummy = true,
            "TAPROOT" => f.taproot_active = true,
            "P2MR" => f.p2mr_active = true,
            "CHECKSHRINCS" => f.checkshrincs_active = true,
            n => panic!("unknown flag {n}"),
        }
    }
    f
}

fn entries() -> Vec<Value> {
    let text = include_str!("../fixtures/pq_script_assets/pq_script_assets.json");
    serde_json::from_str(text).expect("fixture json")
}

/// The entry's transaction with `spend` (its `success` or `failure`) in the
/// spending input, the outputs it spends, and the spending input's index.
fn spend_tx(entry: &Value, spend: &Value) -> (Transaction, Vec<TxOut>, usize) {
    let mut tx: Transaction =
        deserialize(&hex(entry["tx"].as_str().expect("tx"))).expect("fixture tx");
    let prevouts: Vec<TxOut> = entry["prevouts"]
        .as_array()
        .expect("prevouts")
        .iter()
        .map(|p| deserialize(&hex(p.as_str().expect("prevout"))).expect("fixture prevout"))
        .collect();
    let index = entry["index"].as_u64().expect("index") as usize;
    tx.input[index].script_sig =
        ScriptBuf::from(hex(spend["scriptSig"].as_str().expect("scriptSig")));
    tx.input[index].witness = Witness::from_slice(
        &spend["witness"]
            .as_array()
            .expect("witness")
            .iter()
            .map(|w| hex(w.as_str().expect("witness item")))
            .collect::<Vec<_>>(),
    );
    (tx, prevouts, index)
}

/// Verify input `index` of `job` alone, as Core's asset test does: the other
/// inputs of an entry carry no witness.
fn verify_entry_input(job: &ScriptCheckJob, index: usize) -> Result<(), ConsensusError> {
    let i = job.inputs().nth(index).expect("entry index");
    let (value, script) = job.prevout_parts(i)?;
    verify_input(
        job,
        i,
        &job.tx,
        &mut None,
        job.pre()?,
        &TapSpentHashes::default(),
        Amount::from_sat(value),
        script,
    )
}

struct Outcome {
    ran: usize,
    rejected: usize,
}

/// Run each entry whose `requires` we implement under the flags
/// `flags_for(entry flags, requires)` gives, skipping it on `None`.
fn run_entries(flags_for: impl Fn(&str, &[&str]) -> Option<ScriptVerifyFlags>) -> Outcome {
    let entries = entries();
    let mut outcome = Outcome {
        ran: 0,
        rejected: 0,
    };
    for entry in &entries {
        let requires: Vec<&str> = entry["requires"]
            .as_array()
            .expect("requires")
            .iter()
            .map(|r| r.as_str().expect("requires name"))
            .collect();
        if !requires.iter().all(|r| IMPLEMENTED.contains(r)) {
            continue;
        }
        let Some(job_flags) = flags_for(entry["flags"].as_str().expect("flags"), &requires) else {
            continue;
        };
        let comment = entry["comment"].as_str().expect("comment");
        let (spend, expected) = match entry.get("success") {
            Some(spend) => (spend, None),
            None => {
                let core = entry["error"].as_str().expect("error");
                let ours: Vec<&str> = ERRORS
                    .iter()
                    .filter(|(c, _)| core == *c)
                    .map(|(_, o)| *o)
                    .collect();
                assert!(
                    !ours.is_empty(),
                    "{comment}: no mapping for Core error {core:?}"
                );
                (&entry["failure"], Some(ours))
            }
        };
        let (tx, prevouts, index) = spend_tx(entry, spend);
        let job = ScriptCheckJob::try_new(prevouts, tx, job_flags).expect("job");
        let got = verify_entry_input(&job, index);
        match (expected, got) {
            (None, Ok(())) => {}
            (None, Err(e)) => panic!("{comment}: valid spend rejected: {e:?}"),
            (Some(want), Ok(())) => panic!("{comment}: invalid spend accepted, want {want:?}"),
            // The verifier appends ` txid=… vin=…` to the reason.
            (Some(want), Err(ConsensusError::Script(got)))
                if want.contains(&got.split(" txid=").next().unwrap_or_default()) =>
            {
                outcome.rejected += 1;
            }
            (Some(want), Err(e)) => panic!("{comment}: want {want:?}, got {e:?}"),
        }
        outcome.ran += 1;
    }
    outcome
}

/// Every entry whose deployments we implement matches Core, and the filter
/// leaves both valid and invalid spends to run.
#[test]
fn pq_script_assets_match_core() {
    let outcome = run_entries(|names, _| Some(flags(names)));
    assert!(outcome.rejected > 0, "no invalid entry ran");
    assert!(outcome.ran > outcome.rejected, "no valid entry ran");
}

/// The mempool applies the drafts on every network: rbitcoin relays unknown
/// witness versions and OP_SUCCESSx, so enforcing them only tightens what
/// it admits, and on regtest, where blocks enforce them, it must. Each
/// entry with its deployments active gets the same answer there.
#[test]
fn pq_script_assets_unconfirmed_flags_enforce_the_drafts() {
    let outcome = run_entries(|names, requires| {
        let active: Vec<&str> = names.split(',').collect();
        requires
            .iter()
            .all(|r| active.contains(r))
            .then(ScriptVerifyFlags::unconfirmed)
    });
    assert!(outcome.rejected > 0, "no invalid entry ran");
}

/// A prevout pin that answers its first lookup and then reports the vout
/// missing, so the spend's own lookup succeeds and the sighash's fails.
struct PinOnce {
    out: TxOut,
    calls: AtomicUsize,
}

impl PinParts for PinOnce {
    fn parts(&self, _vout: u32) -> Option<(u64, &[u8])> {
        (self.calls.fetch_add(1, Ordering::Relaxed) == 0)
            .then(|| (self.out.value.to_sat(), self.out.script_pubkey.as_bytes()))
    }
}

/// A sighash that fails on a broken prevout pin is an internal error under a
/// SHRINCS signature, as under a Schnorr one, not a hash-type reject.
#[test]
fn shrincs_sighash_keeps_internal_errors() {
    let entries = entries();
    for comment in [
        "p2mr/secp: secp256k1 key, valid signature",
        "p2mr/shrincs: SHRINCS key, stateful signature",
    ] {
        let entry = entries
            .iter()
            .find(|e| e["comment"] == comment)
            .expect("fixture entry");
        let (tx, mut prevouts, _) = spend_tx(entry, &entry["success"]);
        assert_eq!(prevouts.len(), 1, "{comment}: one input");
        let pin = PinOnce {
            out: prevouts.remove(0),
            calls: AtomicUsize::new(0),
        };
        let job = ScriptCheckJob::try_from_parts(
            tx.compute_txid().to_byte_array(),
            JobPrevouts::Shared(vec![SharedPrevout::Pinned {
                outs: Arc::new(pin),
                vout: 0,
            }]),
            JobTx::owned(tx),
            flags(entry["flags"].as_str().expect("flags")),
        )
        .expect("job");
        let got = rbitcoin_consensus::script::verify_job_all_inputs(&job);
        assert!(
            matches!(got, Err(ConsensusError::Internal(_))),
            "{comment}: want an internal error, got {got:?}"
        );
    }
}
