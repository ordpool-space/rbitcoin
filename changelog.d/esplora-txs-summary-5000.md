Changed

- **Esplora `/address/:a/txs/summary`, `/scripthash/:h/txs/summary` and
  `POST /addresses|scripthashes/txs/summary` answer 5000 rows by default**,
  as electrs' `--rest-default-max-address-summary-txs` (was 25). `?limit=`
  still sets the page, 1 to 5000.
