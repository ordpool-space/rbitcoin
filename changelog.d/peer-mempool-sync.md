Added
- **`--peer-mempool-sync` asks outbound peers for their mempool.** Off by
  default. When set, the node sends BIP35 `mempool` once to each outbound
  full-relay or manual peer that relays transactions, after tx relay turns
  on, so transactions the peer announced while this node was down are
  fetched too. A Core peer must grant `whitelist=mempool@<address>` to this
  node, or it disconnects. Announcements from such a peer over the per-peer
  tracker cap wait in a bounded backlog and are requested in the order they
  arrived; any other peer that overruns the cap is still disconnected.
