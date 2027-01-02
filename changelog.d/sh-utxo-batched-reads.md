Changed

- **`/utxo` and `listunspent` read in waves.** The unpaged list of a `ver=3` key and every page of the cursor-paged list read the transactions that pay the script, their txids and their spend slots in batches, instead of one transaction and one output at a time. The answer is unchanged.
