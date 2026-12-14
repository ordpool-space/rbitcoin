Added

- **`--esplora-reply-bytes N` sets the Esplora reply budget.** The
  default is the built-in `ESPLORA_REPLY_BYTES`. With Esplora on, the
  node refuses to start when the budget cannot hold one `/utxo` read at
  `--utxos-limit` + 1 rows, because every answer at the limit would then
  be 503 `reply budget exceeded`; the error names the bytes that read
  needs. The value is 1 to `u32::MAX`.
