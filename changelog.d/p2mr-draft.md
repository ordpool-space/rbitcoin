Added

- **P2MR (BIP 360 draft) on regtest.** A 32-byte witness v2 program is the
  Merkle root of a script tree, spent like a Taproot script path whose
  control block has no internal key; a 0xc0 leaf runs tapscript at every
  depth. Confirm enforces it from regtest height 1, moved by
  `test_activation_height=p2mr@H`, which other networks but mainnet also
  take. The
  mempool applies it on every network, which only tightens what it admits,
  since it already takes unknown witness versions. Shared vectors from the reference branch of
  Core (`tests/fixtures/pq_script_assets/`) pin the spends.
  `getdeploymentinfo` lists `p2mr` as a buried deployment where it has a
  height.
