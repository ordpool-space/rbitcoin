Fixed

- **Esplora shows large Tapscripts.** `inner_witnessscript_asm` was missing for
  a leaf script over 10,000 bytes, a size BIP342 allows. A version 1 witness
  program wrapped in P2SH, which BIP341 leaves out of Taproot, no longer gets
  the field.
