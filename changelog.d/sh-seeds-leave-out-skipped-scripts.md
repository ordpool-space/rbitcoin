Fixed

- **The background seeds leave out the scripts electrs does not index.** A
  script whose first opcode is of class `ReturnOp` or `IllegalOp` has no
  scripthash history, but the spend index tracks it by its creates. The
  `--sh-unspent` seed no longer folds such a script, the `--sh-totals`
  pass over the tracked scripts, per script or shared, no longer holds it,
  and neither keeps anything for it. Sets, row checkpoints and kept totals
  a store still holds for one are removed when a seed meets it, so its
  stats answer zero as its other views do. `/progress` counts the
  `--sh-unspent` readiness without those scripts.
