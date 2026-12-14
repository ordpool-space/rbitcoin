Changed

- **Esplora `?offset=` on `/txs/chain` has no upper bound with
  `--sh-unspent`.** Any integer from 0 to `u64::MAX` is a page; one past
  the last row answers `[]`, as Esplora does. The row checkpoints start the
  skip near its row and the reader's page budget bounds what it reads.
  Without `--sh-unspent` the bound stays `--max-sh-creates × 3 × 814`.
