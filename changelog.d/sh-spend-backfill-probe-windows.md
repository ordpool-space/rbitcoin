Added

- **`--sh-spend-backfill-probe` reads windows and can turn read-ahead off.**
  `RANK:N@SKIP` reads `N` creates after the first `SKIP`, `RANK:N/K` reads
  `K` windows of `N/K` creates, one from the start of each of `K` equal
  segments of the script, and `RANK:N/K@SKIP` starts each window `SKIP`
  creates into its segment. Each window has its own pacing and line. A `:random` suffix sets `POSIX_FADV_RANDOM` on
  `create.loc`, `txout.body` and `spent.body` for the probe; the line names
  the mode as `fadvise=normal|random|unsupported`.
