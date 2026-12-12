Added

- **`?offset=` on `/txs/chain`.** The confirmed history of an address or
  scripthash takes `offset` beside `limit` and `order`, so a client can
  show classic page numbers; `order=asc` reaches the last pages from the
  oldest end. Above `--max-sh-creates` the spend index walks its lists to
  the offset without resolving the skipped transactions. `offset` runs
  from 0 to `--max-sh-creates × 3 × 814`; anything else, and an offset
  beside a path cursor, is 400.
