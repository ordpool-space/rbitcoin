Fixed

- **A script that crosses `--max-sh-creates` after the `--sh-totals` pass
  over the tracked scripts is seeded as soon as the spend index has its
  history.** The next pass over the tracked scripts begins as soon as the
  current one has no script left and the spend index completed the history
  of another script, without waiting for the ten-minute interval, so a
  newly tracked script gets kept totals on its own within the seed of one
  script, also after a shared pass.

Added

- **`/progress` counts the tracked scripts electrs does not index.**
  `sh_spend_index.totals.skipped` (also on `/internal/sh-spend-index`)
  is the number of tracked scripts the seeds found to be left out by
  electrs; they get no kept totals.
