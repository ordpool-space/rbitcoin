Changed

- **`/utxo` above `--utxos-limit` is 400 before the read budget.** With
  `--sh-totals` holding a script above `--max-sh-creates`, its confirmed
  unspent count is checked before the lists are read, so a script with
  more unspent outputs than the limit answers 400 instead of the 503
  `page read budget exceeded`, which no retry would change. The text is
  ordpool-electrs': `Too many unspent transaction outputs (>N). Contact
  support to raise limits.`
