Fixed

- **Esplora names pay-to-anchor and empty output scripts.**
  `scriptpubkey_type` is `anchor` for `51024e73`, as JSON-RPC `type` has it,
  and `empty` for an output without a script. Both were `unknown`.
