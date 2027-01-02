Changed

- **Unpaged `/utxo` and `listunspent` of a `ver=3` key read in waves.** The transactions that pay the script, their txids and their spend slots are read in batches instead of one transaction and one output at a time. The answer is unchanged.
