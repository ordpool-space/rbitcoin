Changed

- **`--sh-totals` seeds every tracked script without a read asking.**
  The seeder thread goes over the scripts the spend index tracks above
  `--max-sh-creates` with a complete history and no kept totals,
  fewest creates first, at the spend-index backfill's read budget. A new pass
  begins once the last one is done and at most every 10 minutes. The first
  `/address/:address` or `/scripthash/:hash` read of such a script after its
  seed answers 200 instead of 503 `scripthash totals not yet kept, seeding`.
  A read before its seed still queues the script; queued scripts are seeded
  first, and the pass's current seed stops for them and is redone after.
  A tracked script at or under `--max-sh-creates` keeps the join.
- **Kept totals hold up to 65536 scripts.** Every tracked script fits; the
  file stays one 60-byte record per script.
