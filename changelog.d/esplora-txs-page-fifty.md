Changed

- **Esplora `/address/:address/txs`, `/scripthash/:hash/txs` and `POST /addresses|scripthashes/txs` answer at most 50 rows in all**, as mempool/electrs' `max_txs` default: mempool rows first, then confirmed rows up to that total. Without mempool rows the page is 50 confirmed rows (it was 25), and 50 mempool rows leave no confirmed row (it was 50 plus 25). `/txs/chain` stays 25.
