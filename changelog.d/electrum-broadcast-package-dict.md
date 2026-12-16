Fixed

- **Electrum `blockchain.transaction.broadcast_package` answers the 1.6
  dictionary without `verbose`.** An accepted package answered the string
  `"success"`, which the Electrum client reads as a corrupt reply, and a
  refused package answered a JSON-RPC error. It now answers
  `{"success": true}`, or `{"success": false, "errors": [{"txid", "error"}]}`
  naming the member that failed (every member when the package fails as a
  whole). The `verbose` reply is unchanged.
