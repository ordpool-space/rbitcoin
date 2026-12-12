Changed

- **`/utxo` and stats above `--max-sh-creates` from the spend index.** For
  a script whose spend history is complete, Esplora `/address/:address/utxo`,
  `/scripthash/:hash/utxo` and the `/address/:address` and
  `/scripthash/:hash` stats answer above the cap with the body the
  uncapped join gives, instead of 503. Electrum keeps the cap.
- **`--utxos-limit N`** (conf `utxos_limit=`, default 500): such a `/utxo`
  with more than N unspent outputs, before or after the mempool overlay,
  is 400 `Too many unspent transaction outputs (>N). Contact support to
  raise limits.` Flag, default and status follow Blockstream electrs, the
  text ordpool-electrs.
