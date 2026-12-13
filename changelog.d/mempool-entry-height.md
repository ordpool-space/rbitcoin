Fixed

- **`getmempoolentry`, verbose `getrawmempool`, and verbose
  `getmempoolancestors` / `getmempooldescendants` now report each entry's
  `height`.** It is the tip height when the transaction entered the pool,
  matching Bitcoin Core. It was always `0`. A transaction loaded from the
  stored pool at startup takes the tip height at load, as in Core.
