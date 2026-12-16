Changed

- **`--sh-totals` seeds many tracked scripts in one shared pass.** When the
  tracked scripts without kept totals have more creates together than one
  sequential read of every output of the chain costs, the seeder reads
  every output once and each spend slot of their coins once, for all of
  them at one anchor block, instead of reading each script's creates,
  spenders and parents on its own. The time to seed them no longer grows
  with the number of scripts. The pass then moves the totals to the kept
  height and stores them together.
- **The shared pass resumes after a restart.** Its state and sorted run
  files live in `store/scripthash.totals.pass/` and are removed when the
  pass ends. A reorg that replaces its anchor block starts it over.
- **Reads go first during the pass.** A script a read queues is seeded on
  its own between chunks, unless it is one of the pass's scripts and its
  creates would read more than the rest of the pass.
- **`/progress` and `/internal/sh-spend-index` show the kept totals.**
  `sh_spend_index.totals` holds `kept` and the shared pass's `scripts`,
  `done`, `total`, `percent`, `eta_secs` and `merging`; the log line
  `sh-totals: shared pass` repeats the position every 10 minutes.
