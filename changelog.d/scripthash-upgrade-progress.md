Added

- **The upgrade of large scripts to stored history lists reports its progress.**
  It logs its start, a line at most every 10 seconds, and its end, and
  `GET /progress` and `/metrics` show it as `scripthash history upgrade`.
