use bitcoin::opcodes::{Class, ClassifyContext, Opcode};
use rbitcoin_query::scripthash::electrs_skips_script;

#[test]
fn electrs_skips_script_matches_bitcoin_legacy_classify() {
    assert!(!electrs_skips_script(&[]));
    for b in 0u8..=u8::MAX {
        let expected = matches!(
            Opcode::from(b).classify(ClassifyContext::Legacy),
            Class::ReturnOp | Class::IllegalOp
        );
        assert_eq!(
            rbitcoin_store::sh_script_skipped(&[b]),
            expected,
            "mismatch for opcode byte 0x{b:02x}"
        );
        assert_eq!(electrs_skips_script(&[b]), expected);
    }
}
