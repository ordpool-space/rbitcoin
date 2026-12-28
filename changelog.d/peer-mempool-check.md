Fixed
- **`--peer-mempool-sync` drops pooled txs the followed peer no longer
  has.** Core removes a tx without telling its peers (expiry, size limit,
  a reorg, a tx its own saved pool did not reload), and a pool saved by
  this node reloads such txs after a restart, so the node could hold txs
  its only peer had dropped and show their coins as spent. While a
  `--connect` or `--trust-peer` peer is the node's only tx source, its
  reply to `mempool` is compared with the pool: a pooled tx older than the
  request that the reply did not list is asked for with `getdata`, also one
  below the feefilter, which no reply lists (a parent its child pays for,
  which Core does not reload after a restart), and two
  `notfound` answers 120 s apart remove it with its descendants
  (`/mempool/removed` reason `peerdropped`) and tell the Electrum
  subscribers of their scripthashes and outpoints. The request repeats
  every 10 minutes; while `--core-zmq-sequence` delivers Core's reports, only
  after a gap in them and once a day. A reply that leaves out more than 500 txs and more
  than half of the pool is taken as partial and removes nothing, so a
  Core that is still loading its own pool after a restart does not empty
  this one. While a pool loaded from disk is unchecked, a reply that leaves
  out more than 500 txs is requested again at once as long as the replies
  keep getting longer.
  Neither does a `notfound` from any other peer, one received once a second
  tx source is connected, or one received while the peer's best header is
  not on this node's active chain. A pool loaded from disk keeps `/readyz`
  at `not ready: mempool not yet checked against the peer` until the first
  comparison has asked for each missing tx once and at most 500 of them wait
  for their second ask, for at most 15 minutes from the first health query
  after initial block download.
