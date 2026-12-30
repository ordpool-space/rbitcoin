Added

- Maintain `ver=3` scripthash history pages on block connect and disconnect with no rollout flag; add reader-epoch QSBR guards around retired slabs and pages.
- Serve `ver=3` chain stats, balances, and paged history reads via `ShExtentSpan` (including linked tail pages) and `history_tx_net`.
- Auto-promote live `256 -> 257` create crossings directly to `ver=3` history pages using `store.spenders_create`, leaving the UTXO checkpoint empty and queueing a background reseed if sparse.
- Add the `utxo_ckpt` background worker supporting `Reseed`, `Compact`, `RepairCkptPage`, `RepackExtent` (periodic contiguous repack of `ver=3` history extents when linked tail pages reach `SH_HISTORY_REPACK_TAIL_PAGES = 64`, closing #3086), and an uncapped deduped `Promote` lane for deferred live `256 -> 257` crossings while `spend_annotate_pending` covers the tip.
