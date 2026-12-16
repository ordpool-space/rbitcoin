Changed

- **Script checks hash through the node's SHA-256 engine.** Signature
  hashes, Taproot commitment hashes, `OP_SHA256`, `OP_HASH160` and
  `OP_HASH256` used the `bitcoin` library's SHA-256, which is software
  on ARM. They now use the engine that already hashes transactions, so
  ARM hosts use the CPU's SHA instructions here too.
