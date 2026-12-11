Fixed

- **The scan's first progress line names no remaining time.** `eta_s` is
  `unknown` for the first 60 seconds of a scan run, which start from the
  page cache before the read budget sleeps; a resumed scan logged a rate
  taken over its first chunk. The scan's progress lines are timed by the
  same clock as its read budget.
