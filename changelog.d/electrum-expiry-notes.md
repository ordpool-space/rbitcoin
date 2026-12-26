Fixed

- **Electrum subscribers hear of expired mempool transactions at once.** A tx
  dropped for its age sent no notice, so a subscribed scripthash or outpoint
  kept the status with that tx until the next block.
