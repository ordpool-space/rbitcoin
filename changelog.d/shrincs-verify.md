Added

- **SHRINCS signature verification.** `rbitcoin_consensus::shrincs::verify`
  checks a stateful (FXMSS + WOTS+C) or stateless (SLH-DSA, 2^40 budget)
  SHRINCS signature against a 48-byte public key, following the draft BIP
  at `SHRINCS/shrincs-bip@820831a`. No script opcode calls it yet, so it
  changes no consensus or policy result.
