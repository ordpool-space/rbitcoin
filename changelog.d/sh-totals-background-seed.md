Changed

- **A request never seeds `--sh-totals`; one background thread does.** A stats read (`/address/:address`, `/scripthash/:hash`) of a
  script above `--max-sh-creates` without kept totals queues the script
  and answers 503 `scripthash totals not yet kept, seeding` with
  `Retry-After: 60`. The queue holds at most 64 scripts, each once; a full
  queue answers the same. One thread seeds the queue at the spend-index
  backfill's read budget (`--sh-spend-backfill-throttle`), and a seed is
  kept only if its block is still on the best chain. A script whose spend
  history is not complete answers `scripthash spend index: building` and
  is never joined. Kept totals need `--sh-spend-index`.
- **A totals seed holds memory bounded by a window of the script's
  creates.** It folds the creates and the spend index's spending
  transactions a window at a time, so its peak does not grow with the
  script's history.
