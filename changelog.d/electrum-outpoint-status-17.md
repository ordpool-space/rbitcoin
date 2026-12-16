Fixed

- **Electrum `blockchain.outpoint.get_status` and `blockchain.outpoint.subscribe`
  answer the 1.7 status.** They answered `{txid, vout, spent, height}`, with
  `spending_txid` only for a mempool spend, so a spend in a block did not
  name its spender and an outpoint that never existed read as unspent. The
  status is now `{}` when no tx creates the outpoint, else `funder_height`,
  plus `spender_txhash` and `spender_height` once it is spent. A mempool
  tx's height is 0, or -1 when it spends another mempool tx. A subscription
  is pushed when a mempool accept creates or replaces its funder, and when a
  block moves a mempool funder's or spender's height.
