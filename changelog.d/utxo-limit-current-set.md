Changed

- **`--utxos-limit` judges a script's unspent set at the view, not the most
  it held at any earlier block.** A kept-set `/utxo` read of a script that
  once held more unspent outputs than the limit and holds at most the limit
  now answers its coins; only more than the limit unspent at the view is
  400. A fold adds a create's outputs only when they are still unspent at
  the block it folds to, so it still holds at most the limit and one coin,
  and a too-many marker keeps the limit and one of its coins, which a read
  checks against the blocks since. This deviates on purpose from electrs,
  whose cache refuses once its running set exceeds the limit at any point.
