Security

- Require at least 1 MiB of orphaned mempool body bytes before triggering mid-accept body compaction, preventing repeated full slot-table rewrites from tiny replacements in a small pool.
- Evaluate package admission and submission remainders against the dynamic mempool minimum feerate rather than the static minimum relay feerate.
