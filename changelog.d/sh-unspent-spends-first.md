Fixed

- **A kept-set `/utxo` read no longer refuses a script whose transaction
  spends its coins and pays it.** The fold applies a transaction's spends
  before its payments, in the order electrs applies its history rows, so
  `--utxos-limit` is checked against the same sets electrs checks.
