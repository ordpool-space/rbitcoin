Added

- **`--sh-spend-index` keeps the spending transactions of large scripts.** Off by
  default. For every script above `--max-sh-creates` the node keeps which
  transactions spend its outputs, in `store/scripthash_spend.*`. A background
  thread finds the scripts and fills their history after catch-up, at the read
  budget `--sh-spend-backfill-read-kib-s`, and goes on after a restart. Health
  `/progress` shows its state as `sh_spend_index`.
