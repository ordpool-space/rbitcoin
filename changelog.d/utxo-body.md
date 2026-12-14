Changed

- **Esplora `/utxo` encodes its body straight from the listing.** The rows
  serialize one at a time on `rbtc-scripts-*`, without a `serde_json::Value`
  tree of the whole answer, so a large answer holds its output buffer
  rather than a tree several times its size. The body bytes are unchanged.
