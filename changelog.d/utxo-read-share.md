Changed

- **An Esplora `/utxo` request takes its reply-budget share before it reads
  its list**, for the list, the block-hash map and the body. The first
  share covers the most rows the script can hold (`--utxos-limit` + 1 or
  the kept totals above `--max-sh-creates`, one per create under it, plus
  the mempool outputs paying it). A read that finds more rows only counts
  them and reads once more at that count; a second read that finds more
  again, or a reply larger than the whole budget, answers 503 `reply budget
  exceeded` with `Retry-After: 30`. A request waiting for its share holds
  no rows and no join slot.
