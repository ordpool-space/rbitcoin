Changed

- **A malformed Esplora path cursor is 422.** `/txs/chain/:last_seen_txid`
  and `/txs/summary/:last_seen_txid` on `/address` and `/scripthash` answer
  a cursor that is not 64 hex digits (a `0x` prefix included) with 422
  `after_txid not found`, as they answer a cursor not in the history.
  COMPAT records the `/utxo` row order, the JSON key order and the source
  of `/fee-estimates`.
