Fixed

- **`getblockfilter` prints `header` in display (reversed) byte order.** It
  printed the BIP157 filter header in internal byte order, so it did not
  match Core or the order used for block hashes and txids. The `filter`
  field, the stored header, and P2P `cfheaders` are unchanged (#2355).
