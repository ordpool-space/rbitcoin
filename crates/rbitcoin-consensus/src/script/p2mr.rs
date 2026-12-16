//! P2MR (BIP 360 draft): a 32-byte witness v2 program is the Merkle root of
//! a script tree. It is spent like a Taproot script path whose control block
//! has no internal key, and there is no key path. A leaf of version 0xc0
//! runs as tapscript at every depth of the tree, with the BIP341 signature
//! message.

use bitcoin::hashes::Hash;
use bitcoin::script::Script;
use bitcoin::{Amount, Transaction};

use super::crypto;
use super::p2tr::{
    bip341_annex, merkle_root, run_tapscript, tapleaf_hash, CONTROL_MAX_NODES, CONTROL_NODE,
    TAPSCRIPT_LEAF,
};
use crate::block::ScriptCheckJob;
use crate::error::ConsensusError;

/// The leaf version byte. Its low bit is unused and must be set.
const CONTROL_BASE: usize = 1;

/// Core `VerifyWitnessProgram`, witness v2 with a 32-byte program.
pub fn verify(
    job: &ScriptCheckJob,
    input_index: crate::block::InputIndex,
    tx: &Transaction,
    tap_spent: &crypto::TapSpentHashes,
    amount: Amount,
    root: &[u8; 32],
    spk: &[u8],
) -> Result<(), ConsensusError> {
    let witness = &tx.input[input_index.get()].witness;
    if witness.is_empty() {
        return Err(ConsensusError::Script(
            "WITNESS_PROGRAM_WITNESS_EMPTY".into(),
        ));
    }
    let annex = bip341_annex(witness);
    let mut stack: Vec<Vec<u8>> = witness.iter().map(<[u8]>::to_vec).collect();
    if annex.is_some() {
        stack.pop();
    }
    let (Some(control), Some(script)) = (stack.pop(), stack.pop()) else {
        return Err(ConsensusError::Script("WITNESS_PROGRAM_MISMATCH".into()));
    };
    let path_len = control.len().wrapping_sub(CONTROL_BASE);
    if control.len() < CONTROL_BASE
        || !path_len.is_multiple_of(CONTROL_NODE)
        || path_len / CONTROL_NODE > CONTROL_MAX_NODES
    {
        return Err(ConsensusError::Script("TAPROOT_WRONG_CONTROL_SIZE".into()));
    }
    if control[0] & 1 == 0 {
        return Err(ConsensusError::Script("P2MR_CONTROL_BIT".into()));
    }
    let leaf = control[0] & 0xfe;
    let script = Script::from_bytes(&script);
    let tapleaf_hash = tapleaf_hash(leaf, script);
    if merkle_root(tapleaf_hash, &control[CONTROL_BASE..]).as_byte_array() != root {
        return Err(ConsensusError::Script("WITNESS_PROGRAM_MISMATCH".into()));
    }
    // Other leaf versions are valid spends, as in Taproot.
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
        spk,
        script,
        stack,
        tapleaf_hash,
        annex,
    )
}
