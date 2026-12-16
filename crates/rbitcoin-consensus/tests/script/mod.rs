/// The flag set the script vectors below share: every buried fork on, witness
/// on, and the policy bits off.
pub(super) fn standard_flags() -> rbitcoin_consensus::block::ScriptVerifyFlags {
    rbitcoin_consensus::block::ScriptVerifyFlags {
        bip65_active: true,
        bip112_active: true,
        bip66_active: true,
        bip16_active: true,
        taproot_active: true,
        p2mr_active: false,
        checkshrincs_active: false,
        minimal_if: false,
        nullfail: false,
        low_s: false,
        strictenc: false,
        null_dummy: false,
        minimal_data: false,
        witness_pubkeytype: false,
        witness_active: true,
        discourage_upgradable_witness: false,
        const_scriptcode: false,
        cleanstack: false,
    }
}

mod classify;
mod core_bip341;
mod core_data;
mod core_fixture;
mod core_script;
mod core_sighash;
mod core_tx_vectors;
mod core_vectors;
mod der_tests;
mod interpreter;
mod legacy_sighash_budget;
mod nested;
mod opcode_bytes;
mod p2pkh;
mod p2tr;
mod p2wpkh;
mod p2wsh;
mod pq_script_assets;
mod tests_flag_parity;
mod tests_verify;
mod verify_routing_tests;
