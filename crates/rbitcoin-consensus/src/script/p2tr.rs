//! Taproot (P2TR) verification: BIP341 key-path and script-path.
//!
//! Script-path checks the output-key commitment in `output_key_matches_tweak`.
//! A tweak at or above the curve order is a commitment failure.
//! `TapTweakHash::to_scalar` panics on those bytes, and so does
//! `ControlBlock::verify_taproot_commitment`.

use bitcoin::hashes::Hash;
use bitcoin::key::XOnlyPublicKey;
use bitcoin::script::Script;
use bitcoin::secp256k1::{Message, Parity};
use bitcoin::sighash::TapSighashType;
use bitcoin::taproot::{TapLeafHash, TapNodeHash};
use bitcoin::{Amount, Transaction, Witness};
use rbitcoin_primitives::sha256::Sha256Engine;
use std::sync::OnceLock;

use super::crypto;
use super::interpreter::{self, EvalContext, SigVersion};
use crate::block::ScriptCheckJob;
use crate::error::ConsensusError;

pub fn verify(
    job: &ScriptCheckJob,
    input_index: crate::block::InputIndex,
    tx: &Transaction,
    tap_spent: &crypto::TapSpentHashes,
    amount: Amount,
    output_key: &[u8; 32],
    spk: &[u8],
) -> Result<(), ConsensusError> {
    let output_key = output_key.as_slice();

    let input = &tx.input[input_index.get()];
    let wit_len = input.witness.len();
    if wit_len == 0 {
        return Err(ConsensusError::Script("p2tr empty witness".into()));
    }

    // Key-path: one element, or sig + annex (BIP341: annex = last stack item
    // starting with 0x50 when there are ≥2 items).
    if wit_len == 1 || (wit_len == 2 && bip341_annex(&input.witness).is_some()) {
        return verify_key_path(job, input_index, tx, output_key, tap_spent, amount, spk);
    }
    verify_script_path(job, input_index, tx, output_key, tap_spent, amount, spk)
}

/// BIP341 annex: last witness item, only when `len ≥ 2` and first byte is `0x50`.
#[doc(hidden)]
pub fn bip341_annex(witness: &Witness) -> Option<&[u8]> {
    if witness.len() < 2 {
        return None;
    }
    let last = witness.last()?;
    if !last.is_empty() && last[0] == rbitcoin_primitives::OP_RESERVED {
        Some(last)
    } else {
        None
    }
}

#[doc(hidden)]
pub fn verify_key_path(
    job: &ScriptCheckJob,
    input_index: crate::block::InputIndex,
    tx: &Transaction,
    output_key: &[u8],
    tap_spent: &crypto::TapSpentHashes,
    amount: Amount,
    spent_script: &[u8],
) -> Result<(), ConsensusError> {
    let input = &tx.input[input_index.get()];
    let sig_raw = input
        .witness
        .nth(0)
        .ok_or_else(|| ConsensusError::Script("p2tr sig".into()))?;

    let (sig_bytes, sighash_ty) = if sig_raw.len() == 64 {
        (sig_raw, TapSighashType::Default)
    } else if sig_raw.len() == 65 {
        // BIP341: 65-byte form with sighash byte 0x00 is invalid (Core /
        // EvalChecksigTapscript). Mirror tapscript `checksig_schnorr`.
        if sig_raw[64] == 0x00 {
            return Err(ConsensusError::Script("p2tr sighash type".into()));
        }
        let ty = TapSighashType::from_consensus_u8(sig_raw[64])
            .map_err(|_| ConsensusError::Script("p2tr sighash type".into()))?;
        (&sig_raw[..64], ty)
    } else {
        return Err(ConsensusError::Script("p2tr sig len".into()));
    };

    let xonly = XOnlyPublicKey::from_slice(output_key)
        .map_err(|_| ConsensusError::Script("p2tr xonly".into()))?;
    let sig = bitcoin::secp256k1::schnorr::Signature::from_slice(sig_bytes)
        .map_err(|_| ConsensusError::Script("p2tr schnorr parse".into()))?;

    // BIP341: when the annex is present it is part of spend_type / sighash.
    // Key path is the same message as script path with ext flag 0 (`leaf` absent).
    let annex_hash = bip341_annex(&input.witness).map(crypto::annex_hash);
    let single = std::cell::OnceCell::new();
    let sighash = crypto::tap_signature_hash(
        job,
        input_index,
        sighash_ty,
        tap_spent,
        annex_hash,
        None,
        &single,
        amount.to_sat(),
        spent_script,
    )?;
    let msg = Message::from_digest(sighash);
    crypto::SECP.with(|secp| {
        secp.verify_schnorr(&sig, &msg, &xonly)
            .map_err(|_| ConsensusError::Script("p2tr schnorr".into()))
    })
}

#[doc(hidden)]
pub const TAPSCRIPT_LEAF: u8 = 0xc0;
#[doc(hidden)]
pub const CONTROL_BASE: usize = 33;
#[doc(hidden)]
pub const CONTROL_NODE: usize = 32;
#[doc(hidden)]
pub const CONTROL_MAX_NODES: usize = 128;

/// BIP341 commitment. Returns the even leaf version byte and the tapleaf hash.
#[doc(hidden)]
pub fn verify_control_commitment(
    control: &[u8],
    output_key_bytes: &[u8],
    script: &Script,
) -> Result<(u8, TapLeafHash), ConsensusError> {
    if control.len() < CONTROL_BASE {
        return Err(ConsensusError::Script("TAPROOT_WRONG_CONTROL_SIZE".into()));
    }
    let extra = control.len() - CONTROL_BASE;
    let nodes = extra / CONTROL_NODE;
    if !extra.is_multiple_of(CONTROL_NODE) || nodes > CONTROL_MAX_NODES {
        return Err(ConsensusError::Script("TAPROOT_WRONG_CONTROL_SIZE".into()));
    }
    let leaf = control[0] & 0xfe;
    let parity = if control[0] & 1 == 0 {
        Parity::Even
    } else {
        Parity::Odd
    };
    let internal = XOnlyPublicKey::from_slice(&control[1..CONTROL_BASE])
        .map_err(|_| ConsensusError::Script("WITNESS_PROGRAM_MISMATCH".into()))?;
    let output_key = XOnlyPublicKey::from_slice(output_key_bytes)
        .map_err(|_| ConsensusError::Script("WITNESS_PROGRAM_MISMATCH".into()))?;

    let tapleaf_hash = tapleaf_hash(leaf, script);
    let root = merkle_root(tapleaf_hash, &control[CONTROL_BASE..]);
    static TAP_TWEAK: OnceLock<Sha256Engine> = OnceLock::new();
    let mut eng = crypto::tagged_engine(&TAP_TWEAK, b"TapTweak");
    eng.input(&internal.serialize());
    eng.input(root.as_byte_array());
    let tweak = eng.finish();
    let ok = output_key_matches_tweak(&internal, &output_key, parity, &tweak);
    if !ok {
        return Err(ConsensusError::Script("WITNESS_PROGRAM_MISMATCH".into()));
    }
    Ok((leaf, tapleaf_hash))
}

/// BIP341 tapleaf hash of `script` under the even leaf version `leaf`.
#[doc(hidden)]
pub fn tapleaf_hash(leaf: u8, script: &Script) -> TapLeafHash {
    static TAP_LEAF: OnceLock<Sha256Engine> = OnceLock::new();
    let mut eng = crypto::tagged_engine(&TAP_LEAF, b"TapLeaf");
    crate::tx_precompute::enc(&mut eng, &leaf);
    crate::tx_precompute::enc(&mut eng, script);
    TapLeafHash::from_byte_array(eng.finish())
}

/// BIP341 Merkle root: `path` is the control block's 32-byte nodes, from
/// the leaf up. The caller has checked that its length is a multiple of 32.
#[doc(hidden)]
pub fn merkle_root(leaf: TapLeafHash, path: &[u8]) -> TapNodeHash {
    static TAP_BRANCH: OnceLock<Sha256Engine> = OnceLock::new();
    let mut curr = leaf.to_byte_array();
    for node in path.as_chunks::<CONTROL_NODE>().0 {
        // BIP341: a branch hashes its two children in byte order.
        let (low, high) = if curr <= *node {
            (&curr, node)
        } else {
            (node, &curr)
        };
        let mut branch = crypto::tagged_engine(&TAP_BRANCH, b"TapBranch");
        branch.input(low);
        branch.input(high);
        curr = branch.finish();
    }
    TapNodeHash::from_byte_array(curr)
}

/// BIP341 output-key check for one 32-byte tweak.
///
/// A value at or above the curve order is not a scalar. Core's
/// `secp256k1_ec_pubkey_tweak_add_helper` returns 0, and `CheckTapTweak`
/// is then false. `TapTweakHash::to_scalar` panics on those bytes.
#[doc(hidden)]
pub fn output_key_matches_tweak(
    internal: &XOnlyPublicKey,
    output_key: &XOnlyPublicKey,
    parity: Parity,
    tweak: &[u8; 32],
) -> bool {
    let Ok(scalar) = bitcoin::secp256k1::Scalar::from_be_bytes(*tweak) else {
        return false;
    };
    crypto::SECP.with(|secp| internal.tweak_add_check(secp, output_key, parity, scalar))
}

#[doc(hidden)]
pub fn verify_script_path(
    job: &ScriptCheckJob,
    input_index: crate::block::InputIndex,
    tx: &Transaction,
    output_key_bytes: &[u8],
    tap_spent: &crypto::TapSpentHashes,
    amount: Amount,
    spent_script: &[u8],
) -> Result<(), ConsensusError> {
    let input = &tx.input[input_index.get()];
    let mut items: Vec<Vec<u8>> = (0..input.witness.len())
        .filter_map(|i| input.witness.nth(i).map(|b| b.to_vec()))
        .collect();

    // Strip annex from the initial stack (still included in CHECKSIG sighash).
    let annex = bip341_annex(&input.witness);
    if annex.is_some() {
        items.pop();
    }
    let (Some(control_bytes), Some(script_bytes)) = (items.pop(), items.pop()) else {
        return Err(ConsensusError::Script("p2tr script path short".into()));
    };
    let stack = items;

    let script = Script::from_bytes(&script_bytes);
    // Leaf byte is raw consensus (`c[0] & 0xfe`). `LeafVersion::from_consensus`
    // rejects 0x50, which Core accepts as a future leaf.
    let (leaf, tapleaf_hash) = verify_control_commitment(&control_bytes, output_key_bytes, script)?;

    // Unknown leaf versions are valid consensus spends. The script is not run.
    // DISCOURAGE_UPGRADABLE_TAPROOT_VERSION is standardness. Confirm never sets it.
    if leaf != TAPSCRIPT_LEAF {
        return Ok(());
    }
    run_tapscript(
        job,
        input_index,
        tx,
        tap_spent,
        amount,
        spent_script,
        script,
        stack,
        tapleaf_hash,
        annex,
    )
}

/// BIP342: run the tapscript `script` of a leaf on `stack`, the witness
/// without the script, the control block and the annex.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)] // spent output is passed in; verify does not resolve it again
pub fn run_tapscript(
    job: &ScriptCheckJob,
    input_index: crate::block::InputIndex,
    tx: &Transaction,
    tap_spent: &crypto::TapSpentHashes,
    amount: Amount,
    spent_script: &[u8],
    script: &Script,
    mut stack: Vec<Vec<u8>>,
    tapleaf_hash: TapLeafHash,
    annex: Option<&[u8]>,
) -> Result<(), ConsensusError> {
    let exec = crypto::TapscriptExecData::new(
        job,
        input_index,
        tap_spent,
        tapleaf_hash,
        amount.to_sat(),
        spent_script,
        annex,
    );
    let ctx = EvalContext::from_job(job, tx, input_index, amount, script, SigVersion::TapScript)?
        .with_tapscript(exec);
    if interpreter::eval_script(script, &mut stack, &ctx)? {
        interpreter::require_clean_true(&stack)?;
    }
    Ok(())
}
