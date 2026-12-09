Fixed

- **Esplora `POST /txs/test` reads `maxfeerate` at satoshi precision.**
  mempool/electrs passes the value to bitcoind `testmempoolaccept`, which
  reads BTC/kvB at satoshi precision: `0.000015` is 1500 sat/kvB, not
  rounded up to 2000. A value bitcoind refuses (more than 8 decimals,
  1 BTC/kvB or more) is 400 `testmempoolaccept RPC error: {…}`, as electrs
  relays it.
