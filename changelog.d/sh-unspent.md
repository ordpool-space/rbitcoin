Added

- **`--sh-unspent` keeps the unspent outputs of scripts above
  `--max-sh-creates`, so Esplora `/utxo` answers them.** Each tracked
  script has two kept sets, anchored 6 and 144 blocks below the tip; a
  read starts from the 6-deep set, or from the 144-deep one after a reorg
  below the first, and adds the creates and spending transactions above
  its anchor, so its cost is bounded by the unspent outputs and the blocks
  since, not by the script's history. A reorg below both anchors folds the
  whole history. One background thread seeds both sets of every tracked
  script at the spend-index backfill's read budget and moves them forward;
  only a script before its first seed answers 503 `scripthash totals not
  yet kept, seeding`. A read of the whole history, of blocks above the
  anchor over a reader page's read budget, or from a set above
  `--heavy-sh-creates` outputs holds the heavy turn. A set that grows past
  `--utxos-limit` answers electrs' 400. Needs `--sh-spend-index`; Electrum
  keeps the cap. Files `store/scripthash.unspent/*`.
- **`unspent_sets`** in `/internal/sh-spend-index` and `/progress`:
  tracked scripts with both sets, tracked scripts, and bytes on disk.
- **`--sh-unspent-max-bytes N`** (default 2147483648) bounds the kept sets
  on disk; at most 65536 set files are kept. A new set removes the least
  recently read ones, and a script whose set alone is larger answers 503
  `scripthash spend index: page read budget exceeded`.
