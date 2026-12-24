Fixed

- **Kept scripthash data waits for the spend slots of its last block.** A
  confirm write publishes a block before it writes the spend slots of the
  outputs the block spends. The history backfill of `--sh-spend-index`, the
  shared pass of `--sh-totals`, the folds of `--sh-unspent` and the join a
  connection keeps read those slots, and in between could keep an output as
  unspent that the block spends. The background jobs now wait and go on
  from where they were, a fold answers 503, and such a join is not kept.
