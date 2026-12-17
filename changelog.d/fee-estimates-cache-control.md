Changed

- **Esplora `/fee-estimates` sends `Cache-Control: public, max-age=10` on a
  200**, `{}` included, as mempool/electrs and Blockstream/electrs do for this
  route. The mainnet 503 `fee estimates unavailable` carries no
  `Cache-Control`, like electrs' error answers.
