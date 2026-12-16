Fixed

- **`sendrawtransaction` names the real fault of an invalid tx.** A tx whose outputs are worth more than its inputs, or that spends the same input twice, was refused as `-25` "Fee exceeds maximum configured by user". It is now Core's `-26` `bad-txns-in-belowout` or `bad-txns-inputs-duplicate`, as with `maxfeerate=0`. Electrum and Esplora broadcasts share that max-fee check.
