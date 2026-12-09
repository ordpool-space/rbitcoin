Fixed

- **A notfound no longer holds a peer's tx request slot.** When a peer
  answers notfound for the last open request of a transaction, every
  announcement of it is dropped, as Core's `TxRequestTracker` does, so it
  stops counting against the peer's 5,000-announcement cap and a later
  announcement of the same transaction is requested again. A peer that
  answered notfound for many transactions it had announced could reach
  that cap and be disconnected on its next announcement.
