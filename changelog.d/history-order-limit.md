Added

- **Esplora history pages take `?limit=` and `?order=`.** `/txs`, `/txs/chain`
  and `/txs/summary` of an address or a scripthash accept a page length (up to
  1000 full transactions, 5000 summary rows) and `order=asc` for oldest first,
  on every cursor. Without them a page is what it was: 25 rows, newest first. A
  longer page does not lift `--max-sh-creates`, and one over 4,000,000 bytes of
  transactions is a 400 that asks for a smaller `limit`.
