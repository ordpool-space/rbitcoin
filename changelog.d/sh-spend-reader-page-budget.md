Changed

- **Spend index pages stop on the pages they read, not on the script's
  entry count.** A history page from `--sh-spend-index` above
  `--max-sh-creates` may read `--max-sh-creates × 3` store pages (30000 at
  the default), counted on the request's thread from before the spend
  lists are read. Above that it stops at its next check and answers 503
  `scripthash spend index: page read budget exceeded`. A script whose
  creates are spread over many blocks reads few pages per page and is
  served however long its lists are. `/utxo` and the stats keep their
  bound on creates plus spending transactions. The reader page's INFO
  line carries `budget_pages=` and `budget=`.

Fixed

- **`/progress` and `/internal/sh-spend-index` name the scan's remaining
  time from the same rule as the progress line.** `eta_secs` is `null`
  until the run is 60 s old and then the value the scan's last position
  names; a restarted scan showed a value from its first page-cache reads.
