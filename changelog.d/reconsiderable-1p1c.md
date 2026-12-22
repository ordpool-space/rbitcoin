Changed

- **Local `sendrawtransaction` no longer pairs a child with a fee-rejected peer
  parent.** Matching Bitcoin Core, `extra_compact` stays strictly for BIP152
  compact-block fill (never 1p1c lookup); callers submitting a local 1p1c pair
  should use `submitpackage`.

Fixed

- **Peer 1p1c and orphan handling follow Core's reconsiderable-rejects model.**
  A peer-originated parent below the rolling floor (`mempool min fee`) or static
  min relay feerate (`min relay fee`), including a 0-fee version-2 parent, is
  recorded in `recent_rejects_reconsiderable`. Re-announced `WTx` `inv`s (and
  `Tx` `inv`s when `txid == wtxid`) for that parent are suppressed while a
  child missing it parks in the orphanage and fetches missing parent(s) by txid
  from its peer (an orphan missing more than one reconsiderable non-segwit
  parent with `txid == wtxid`, or any parent txid in hard `recent_rejects`, is
  dropped and added to hard `recent_rejects` by txid and wtxid). Re-sending a
  reconsiderable parent with no waiting orphan skips UTXO revalidation until
  the next block (or, as an rbitcoin extension beyond Core, direct tx receipt
  after a positive `prioritisetransaction` delta on that tx); when a waiting
  orphan exists from that peer, it pairs with that peer's newest announced
  waiting child (skipping in-flight promotions, hard-rejected child txids, and
  any child that fails to spend the parent's dust) and evaluates combined
  modified fees — resolving live mempool prevouts and `prioritisetransaction`
  deltas — over combined sigop-adjusted vsizes (or admits a dust-free parent
  alone if it now clears the floor). Failed packages (other than parent
  failure, unresolved prevout, concurrent duplicate, durable store fault, or
  `mempool full`) record the package hash as reconsiderable; non-hard
  package/pool failures (fee, trim, cluster limit, RBF) drop only the sending
  peer's announcement (and mark the child wtxid reconsiderable only when it was
  the last announcer, preventing a stuffed-witness parent from censoring
  another peer's parked child), while hard child-specific failures evict the
  child globally. The orphanage also caps
  global announcement latency score at 3,000 (`1` per announcement plus
  `vin.len() / 10` per unique orphan), evicting the oldest announcement from
  the highest DoS-score peer (`max(memory/reserve, latency/(3000/peer_count))`)
  across the latency, count, and weight caps so honest peers' orphans survive
  floods.
