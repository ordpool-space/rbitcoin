Changed

- **A script the ended spend index scan could not name answers "script
  not tracked".** Reads above `--max-sh-creates` of such a script answer
  503 `scripthash spend index: script not tracked` without `Retry-After`
  once the scan has ended with its unresolved keys on record, instead of
  `building` with `Retry-After: 60` for good. Before that, and while a
  recovery is due, they stay `building`.
