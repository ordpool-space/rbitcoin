Changed

- **Esplora `/address/:a/txs`, `/scripthash/:h/txs` and `POST
  /addresses|scripthashes/txs` answer at most 50 rows in all**, as electrs'
  `max_txs` default: mempool rows first, then confirmed rows up to that
  total. Without a mempool the page is 50 confirmed rows (was 25), and 50
  mempool rows leave no confirmed row (was 50 plus 25). `?limit=` still sets
  the confirmed part; `/txs/chain` and `/txs/summary` stay 25.
