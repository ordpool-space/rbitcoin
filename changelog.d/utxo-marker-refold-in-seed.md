Changed

- **A kept-set `/utxo` read never folds a script's whole history where the
  background seed keeps a set it can start from.** A script whose set is a
  marker without coins, a marker whose coins no longer prove it over
  `--utxos-limit`, or whose sets a reorg took out answers 503
  `scripthash totals not yet kept, seeding` with `Retry-After: 60` at once,
  holding no heavy turn, and is queued ahead of every other script, as is
  a script without a set. Only an `?asof=` view below both kept
  sets folds the whole history under the heavy turn.
- **The seed folds a marker it cannot start a read from at once.** A set
  file with the too-many flag and a coin count other than `--utxos-limit`
  and one (none, or kept under another limit) is queued without a read
  asking for it.

Fixed

- **A too-many marker is seeded again 144 blocks after it was kept, at
  either depth.** The recheck of the 144-deep marker counts from its depth,
  not from its anchor, so the seed does not fold it on every pass.
