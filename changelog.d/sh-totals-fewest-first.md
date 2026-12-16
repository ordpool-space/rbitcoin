Changed

- **`--sh-totals` seeds the tracked scripts with the fewest creates first.**
  Each pass over the scripts the spend index tracks above `--max-sh-creates`
  takes them by create count, smallest first, so the scripts that cost the
  least leave `503 scripthash totals not yet kept, seeding` first. Scripts
  with the same count go by scripthash.
