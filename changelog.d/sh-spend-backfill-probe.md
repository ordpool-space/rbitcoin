Added

- **`--sh-spend-backfill-probe RANK:N` dry-runs the read loop of the
  scripthash spend backfill.** After catch-up the node ranks the scripts
  above `--max-sh-creates` by creates, reads the first `N` creates of the
  one at `RANK` with their spenders, as an unpaged join does, writes
  nothing, and logs reads, time, pages per create and pages per second.
  `--sh-spend-backfill-read-kib-s` (default 1024) paces it by the process's
  disk reads, `--sh-spend-backfill-pause-ms` adds a sleep per wave. The
  census gains `list_large_keys` for the ranking.
