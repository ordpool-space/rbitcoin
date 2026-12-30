Added

- **`?offset=N` on `/address/:address/txs/chain` and
  `/scripthash/:hash/txs/chain` starts the page after the first N confirmed
  transactions**, in either `order`, so an explorer can link a page by number.
  A script with a stored history list skips by list page and reads no
  transaction before the page.
