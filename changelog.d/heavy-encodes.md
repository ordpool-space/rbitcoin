Changed

- **At most two large Esplora reply encodes run at once, on the blocking
  pool.** A `/utxo` body encodes on a tokio blocking-pool thread once one of
  two slots is free, not on `rbtc-scripts-*`, so block and mempool script
  checks keep their workers. An encode waiting for a slot holds no thread.
