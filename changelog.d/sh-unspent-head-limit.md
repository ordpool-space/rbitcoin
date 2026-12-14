Fixed

- **A kept unspent set above `--utxos-limit` is not read whole.** A set
  kept under a higher limit loads as a too-many marker from its file's
  header, so `/utxo` answers 400 as electrs does for a script over the
  limit at that block, without reading the coins; a header that names more
  coins than its file holds drops the file.
