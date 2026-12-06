Changed

- **Esplora `POST /txs/package` answers Core's `submitpackage` object.**
  mempool/electrs relays bitcoind `submitpackage` on this route, so the reply
  is `package_msg`, `tx-results` keyed by wtxid and `replaced-transactions`,
  with 200 once the package is evaluated, a failed member included. The route
  admits members as RPC `submitpackage` does, so a parent that passes stays in
  the pool when its child fails. A request refused before evaluation is 400
  `submitpackage RPC error: {"code":…,"message":…}`. The body checks and
  `maxfeerate` / `maxburnamount` follow electrs.
