Added

- **`--sh-spend-index` logs its progress.** The background thread writes one
  INFO line `sh-spend-index: progress …` at each phase change (scan, per-script
  backfill, pass read, pass merge, wait between rounds) and every 10 minutes
  within a phase: the `getindexinfo` history fields, the pass read's position
  in bytes of `txout.body` plus `spent.body`, and the process read rate since
  the last line. A node without the RPC listener can follow the backfill from
  its log.
