Fixed

- **`POST /addresses/txs/summary` and `POST /scripthashes/txs/summary` sum a tx's value over every posted script**, as mempool/electrs `summary_group`. A tx touching two of the posted scripts showed only one script's value.
