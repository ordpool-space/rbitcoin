Fixed

- **Peer 1p1c and orphan handling follow Core's reconsiderable-rejects model.**
  A parent below the rolling floor (`mempool min fee`) or static min relay
  feerate (`min relay fee`), including a 0-fee version-2 parent, is recorded
  in `recent_rejects_reconsiderable` instead of `extra_compact`. Re-announced
  `inv`s for that parent are suppressed while a child missing it parks in the
  orphanage and fetches missing parent(s) by txid from its peer (an orphan
  missing more than one reconsiderable parent is dropped and added to hard
  `recent_rejects` by txid and wtxid). Re-sending a reconsiderable parent with
  no waiting orphan skips UTXO revalidation until the next block or a positive
  `prioritisetransaction` delta on that tx; when a waiting orphan exists from
  that peer, it pairs with that peer's newest announced waiting child
  (skipping any child that fails to spend the parent's dust) and evaluates
  combined modified fees — resolving live mempool prevouts and
  `prioritisetransaction` deltas — over combined sigop-adjusted vsizes (or
  admits a dust-free parent alone if it now clears the floor). Failed packages
  record the package hash and child wtxid as reconsiderable and evict the
  child. The orphanage also caps global announcement latency score at 3,000
  (`1` per announcement plus `vin.len() / 10` per unique orphan), evicting
  from the highest DoS-score peer so honest peers' orphans survive floods.
