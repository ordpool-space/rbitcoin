Added

- **`--sh-unspent` keeps the unspent outputs of large scripts.** Off by default.
  Esplora `/utxo` of a script the spend index tracks then costs what its unspent
  outputs cost, not what its history costs. `--utxos-limit` (default 500)
  refuses a longer list of such a script with the 400 electrs answers.
- **`/txs/chain` takes `?offset=`.** An address or scripthash page can start any
  number of confirmed rows into the history, in both orders. With `--sh-unspent`
  a deep offset starts near its row.
