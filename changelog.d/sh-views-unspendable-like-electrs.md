Changed

- **Scripthash views leave out the outputs electrs does not index.** An
  output whose script starts with an opcode of class `ReturnOp` or
  `IllegalOp` in legacy script (`OP_RETURN` and the witness commitment
  among them) puts its transaction in no scripthash history, confirmed or
  mempool, Esplora or Electrum: such a scripthash answers `tx_count` 0,
  an empty history and zero stats, as electrs run without
  `--index-unspendables` does. A script longer than 10,000 bytes keeps its
  history and funds no coin.
