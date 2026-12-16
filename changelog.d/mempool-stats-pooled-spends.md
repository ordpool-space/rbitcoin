Fixed

- **Esplora `mempool_stats` counts spends inside the mempool, as electrs
  does.** A mempool output that another mempool transaction spends was left
  out of `funded_txo_count` and `funded_txo_sum`, and an input spending a
  mempool output was left out of `spent_txo_count` and `spent_txo_sum`. For
  an unconfirmed parent, child and grandchild paying one address, `/address`
  and `/scripthash` reported funded 1 and spent 0 where Blockstream and
  mempool electrs report funded 3 and spent 2. `tx_count`, the Electrum
  unconfirmed balance and `/utxo` are unchanged.
