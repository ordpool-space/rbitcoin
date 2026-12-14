Added

- **`--sh-unspent` keeps the unspent outputs of scripts above
  `--max-sh-creates`, so Esplora `/utxo` answers them.** Each kept set is
  anchored 6 blocks below the tip; a read adds the creates and spending
  transactions above the anchor, within a reader page's read budget, so
  its cost is bounded by the unspent outputs and the blocks since, not by
  the script's history. A script without a set, whose anchor left the
  best chain, or whose blocks above the anchor read more than the budget
  is queued and answers 503 `scripthash totals not yet kept, seeding`; one
  background thread seeds the queue at the spend-index backfill's read
  budget and moves a kept set forward from its anchor. A set that grows
  past `--utxos-limit` answers electrs' 400. Needs `--sh-spend-index`;
  Electrum keeps the cap. Files `store/scripthash.unspent/*`.
- **`--sh-unspent-max-bytes N`** (default 2147483648) bounds the kept sets
  on disk; at most 4096 scripts are kept. A new set removes the least
  recently read ones, and a script whose set alone is larger answers 503
  `scripthash spend index: page read budget exceeded`.
