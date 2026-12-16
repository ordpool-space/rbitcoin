Fixed

- **A store read error while the mempool scripthash index is rebuilt stops
  startup.** At open, a pool input without a stored prevout scripthash is
  read from the chain store. A failed read left that prevout out of the
  index, and open went on, so the mempool views of that scripthash missed
  the spend until the next restart. Open now fails with `mempool open:
  scripthash index: ...`, as it does for any other mempool open error. A
  prevout with no row in the store (an unknown txid, or a vout past the
  outputs) is not an error.
