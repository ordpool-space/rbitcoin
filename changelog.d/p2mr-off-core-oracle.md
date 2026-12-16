Fixed

- **Fuzz and consensus-spec run regtest with P2MR off where released Core is
  the oracle.** The fuzz crate builds again (`ScriptVerifyFlags` gained the
  P2MR and OP_CHECKSHRINCS fields), and the regtest differential targets push
  `p2mr` out of reach, as does every consensus-spec launch of the node on
  regtest. A released bitcoind leaves a witness v2 program and 0xd2..=0xd4 in
  a tapscript unencumbered; `p2p_segwit` and `feature_taproot` spend both.
