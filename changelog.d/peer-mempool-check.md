Fixed
- **`--peer-mempool-sync` drops pooled txs the followed peer no longer
  has.** Core removes a tx without telling its peers (expiry, size limit,
  a dropped parent, a tx its own saved pool did not reload), and a pool
  saved by this node reloads such txs after a restart, so the node could
  hold txs its only peer had dropped. While a `--connect` or `--trust-peer`
  peer is the node's only tx source, its reply to `mempool` is compared
  with the pool: a pooled tx older than the request that the reply did not
  list is asked for with `getdata`, and two `notfound` answers 120 s apart
  remove it with its descendants (`/mempool/removed` reason
  `peerdropped`). One `notfound` is not enough: Core also answers it for a
  tx it took after its last `inv` round to this peer. The request repeats
  every 10 minutes. A pool loaded from disk keeps `/readyz` at
  `not ready: mempool not yet checked against the peer` until the first
  comparison settles, for at most 15 minutes. Only that peer can evict:
  the conditions are checked again on each `notfound`, and a `notfound`
  from any other peer, or once a second tx source is connected, removes
  nothing. Neither does a `notfound` while the peer's best header is not
  yet connected here: Core drops the txs a new block confirms or
  conflicts before this node has that block, and the next sweep decides
  again.
