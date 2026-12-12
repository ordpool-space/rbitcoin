Fixed

- **A missing unresolved file is an unknown count, not zero.** The spend
  index status (`/progress`, `GET /internal/sh-spend-index`) gives
  `unresolved_total: null` when `store/scripthash_spend.unresolved` is
  missing or does not read, and the follow-up at start logs that the keys
  the scan left unnamed are unknown.
