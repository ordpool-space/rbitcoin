Changed

- **Reads the spend index cannot answer name their cause.** Above
  `--max-sh-creates` with `--sh-spend-index`, Esplora answers 503
  `text/plain` with `scripthash spend index: building` (`Retry-After: 60`),
  `scripthash spend index: page read budget exceeded` (no `Retry-After`) or
  `scripthash spend index: view too far ahead` (`Retry-After: 10`), instead
  of `scripthash join exceeds --max-sh-creates`, on the paged routes in both
  orders, on `/utxo` and on the stats. The bodies are a contract in
  `COMPAT.md`.
- **Oldest-first pages above the cap are bounded.** `?order=asc` above
  `--max-sh-creates` is served from the spend index or refused like a
  newest-first page; a page with a height window above the cap is refused.
- **A foreign cursor is 422 before the cap.** A cursor that neither pays the
  script nor spends one of its outputs is 422 `after_txid not found` above
  `--max-sh-creates` too, where the cap or the index answered 503.
- **Path cursors are checked.** A `/txs/chain/:last_seen_txid` or
  `/txs/summary/:last_seen_txid` that is not 64 hex digits is 422
  `after_txid not found`, where it was 404, and `?after_txid=` on
  `/txs/chain` is 400, where it was ignored.

Added

- **Spend index readiness.** Health `GET /progress` carries
  `sh_spend_index`, and the unix-socket Esplora route
  `GET /internal/sh-spend-index` answers the same object: `ready`, `phase`,
  position, `percent` and `eta_secs`.
