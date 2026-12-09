Added

- **`--sh-spend-index` fills each tracked script's history.** After the scan
  for scripts above the threshold, a background backfill appends, per tracked
  script, the best-chain transactions spending its outputs at or below its
  `live_from`, at `--sh-spend-backfill-read-kib-s`: one resumable sequential
  pass over every output of the chain (`txout.body` in fk order, the spend
  slot of each output paying a pending script, spenders sorted through run
  files in `store/scripthash_spend.pass/`), or per script when the pending
  scripts' creates read less than that pass. A complete history is marked in
  `store/scripthash_spend.keys`. `getindexinfo scripthashspendindex` adds
  `history_done`, `history_pending`, `history_pass`, `history_scripts_run`,
  `history_postings`, `history_read_bytes` and `history_ms`.
