Added

- **`--sh-totals` answers Esplora stats of scripts above
  `--max-sh-creates`.** `/address/:address` and `/scripthash/:hash`
  return the same body an uncapped node gives instead of 503. The node
  keeps those scripts' chain stats in `store/scripthash.totals`: each is
  seeded once from the full join when first asked for (under
  `--heavy-sh-creates`), then moved by every block the scripthash
  write-behind applies and every block a reorg disconnects. A read a few
  blocks from the kept height adds or subtracts those blocks. Their
  `mempool_stats` read the prevouts of the pooled transactions that touch
  the script instead of a listunspent. `/utxo`, Electrum, and history
  joins keep the cap. Default off.

Fixed

- **Operator docs no longer say a height-ascending page is served above
  `--max-sh-creates`.** No public route builds one.
