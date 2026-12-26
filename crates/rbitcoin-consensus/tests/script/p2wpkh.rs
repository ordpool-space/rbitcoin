use bitcoin::Transaction;
use rbitcoin_consensus::block::ScriptCheckJob;
use rbitcoin_consensus::script::classify::{program_len, ProgramLen};
use rbitcoin_consensus::script::p2wpkh::*;

use bitcoin::absolute::LockTime;
use bitcoin::script::ScriptBuf;
use bitcoin::{OutPoint, Sequence, TxIn, Witness};

fn fixture_keyhash(spk: &[u8]) -> &[u8; 20] {
    let ProgramLen::N20(keyhash) = program_len(&spk[2..]) else {
        panic!("fixture is a 20-byte program");
    };
    keyhash
}

fn job_with_witness(items: &[&[u8]]) -> ScriptCheckJob {
    let mut spk = vec![0x00, 0x14];
    spk.extend([0u8; 20]);
    {
        let txid = [0u8; 32];
        let prevouts = vec![rbitcoin_consensus::testutil::tx_out(
            10,
            ScriptBuf::from_bytes(spk),
        )];
        let tx = Transaction {
            version: bitcoin::transaction::Version::TWO,
            lock_time: LockTime::ZERO,
            input: vec![TxIn {
                previous_output: OutPoint::null(),
                script_sig: ScriptBuf::new(),
                sequence: Sequence::MAX,
                witness: Witness::from_slice(items),
            }],
            output: vec![rbitcoin_consensus::testutil::op_true_out(1)],
        };
        let flags = super::standard_flags();
        ScriptCheckJob::with_txid(txid, prevouts, tx, flags)
    }
}

#[test]
fn witness_shape_errors() {
    let job = job_with_witness(&[]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    assert!({
        let i = job.inputs().next().unwrap();
        let spk = job.prevout_script(i).expect("spk");
        let amount = job.prevout_amount(i).expect("amount");
        verify(&job, i, &job.tx, &pre, fixture_keyhash(spk), spk, amount)
    }
    .is_err());

    let job = job_with_witness(&[&[0x01]]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    assert!({
        let i = job.inputs().next().unwrap();
        let spk = job.prevout_script(i).expect("spk");
        let amount = job.prevout_amount(i).expect("amount");
        verify(&job, i, &job.tx, &pre, fixture_keyhash(spk), spk, amount)
    }
    .is_err());

    let job = job_with_witness(&[&[], &[0x02; 33]]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    assert!({
        let i = job.inputs().next().unwrap();
        let spk = job.prevout_script(i).expect("spk");
        let amount = job.prevout_amount(i).expect("amount");
        verify(&job, i, &job.tx, &pre, fixture_keyhash(spk), spk, amount)
    }
    .is_err());

    let job = job_with_witness(&[&[0x30, 0x01, 0x01, 0x01], &[0x02; 33]]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    let err = {
        let i = job.inputs().next().unwrap();
        let spk = job.prevout_script(i).expect("spk");
        let amount = job.prevout_amount(i).expect("amount");
        verify(&job, i, &job.tx, &pre, fixture_keyhash(spk), spk, amount)
    }
    .unwrap_err();
    assert!(format!("{err}").contains("p2wpkh"));

    let redeem = {
        let mut r = vec![0x00, 0x14];
        r.extend([0u8; 20]);
        r
    };
    let job = job_with_witness(&[&[0x01]]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    assert!({
        let i = job.inputs().next().unwrap();
        let amount = job.prevout_amount(i).expect("amount");
        verify_with_keyhash(&job, i, &job.tx, &[0u8; 20], &redeem, &pre, amount)
    }
    .is_err());
}

#[test]
fn witness_element_at_the_520_byte_cap_is_not_push_size() {
    let cap = vec![0x02u8; 520];
    let over = vec![0x02u8; 521];
    assert!(check_element_sizes(&cap, &[0x02; 33]).is_ok());
    let sig_over = check_element_sizes(&over, &[0x02; 33]).unwrap_err();
    assert!(format!("{sig_over}").contains("PUSH_SIZE"), "{sig_over}");
    assert!(check_element_sizes(&[0x30, 0x01], &cap).is_ok());
    let pk_over = check_element_sizes(&[0x30, 0x01], &over).unwrap_err();
    assert!(format!("{pk_over}").contains("PUSH_SIZE"), "{pk_over}");
}

/// The stack-built scriptCode hashes the same as rust-bitcoin's
/// `p2wpkh_script_code()`, for standard and non-standard raw hashtypes.
#[test]
fn bip143_p2wpkh_hash_matches_rust_bitcoin_script_code() {
    use rbitcoin_consensus::script::crypto::{bip143_p2wpkh_signature_hash, bip143_signature_hash};
    let job = job_with_witness(&[]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    let i = job.inputs().next().unwrap();
    let amount = bitcoin::Amount::from_sat(10);
    let mut spk = vec![0x00, 0x14];
    spk.extend(0x01..=0x14u8);
    let spk = bitcoin::Script::from_bytes(&spk);
    let script_code = spk.p2wpkh_script_code().expect("p2wpkh");
    for raw_ty in [0x01, 0x02, 0x03, 0x81, 0x82, 0x83, 0x00, 0x65] {
        assert_eq!(
            bip143_p2wpkh_signature_hash(&job.tx, i, spk, amount, raw_ty, &pre).unwrap(),
            bip143_signature_hash(&job.tx, i, &script_code, amount, raw_ty, &pre).unwrap(),
            "raw_ty {raw_ty:#04x}"
        );
    }
}

#[test]
fn bip143_p2wpkh_hash_refuses_other_scripts() {
    use rbitcoin_consensus::script::crypto::bip143_p2wpkh_signature_hash;
    let job = job_with_witness(&[]);
    let pre = rbitcoin_consensus::TxScriptPrecompute::from_tx(&job.tx);
    let i = job.inputs().next().unwrap();
    let amount = bitcoin::Amount::from_sat(10);
    let with = |head: &[u8], len: usize| {
        let mut s = head.to_vec();
        s.extend(std::iter::repeat_n(0x11, len));
        s
    };
    for spk in [
        with(&[0x00, 0x14], 19),       // short program
        with(&[0x00, 0x14], 21),       // long program
        with(&[0x00, 0x20], 32),       // P2WSH
        with(&[0x51, 0x14], 20),       // witness v1
        with(&[0x00, 0x15], 20),       // wrong push opcode
        with(&[0x76, 0xa9, 0x14], 20), // P2PKH prefix, no suffix
        Vec::new(),
    ] {
        let r = bip143_p2wpkh_signature_hash(
            &job.tx,
            i,
            bitcoin::Script::from_bytes(&spk),
            amount,
            1,
            &pre,
        );
        assert!(r.is_err(), "{spk:02x?}");
    }
}
