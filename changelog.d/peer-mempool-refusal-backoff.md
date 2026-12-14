Fixed
- **`--peer-mempool-sync` backs off a peer that refuses `mempool`.** Core
  closes the connection on BIP35 `mempool` when it neither advertises
  `NODE_BLOOM` nor grants the `mempool` permission, and the `--connect`
  redial reconnects at once, so every new session asked again and was
  closed again. A peer that closes the connection within the reply wait of
  the request, before announcing any tx, is now asked again only after a
  wait that starts at 60 s and doubles up to 3600 s, keyed by its address.
  Each refusal logs a WARN with the address, what the peer must grant and
  the retry, and `/progress` lists the refusing peers
  (`peer_mempool_sync_off`). The first tx the peer announces after a
  request clears its entry.
