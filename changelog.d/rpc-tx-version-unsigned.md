Fixed

- **Transaction `version` prints unsigned, as in Core.** RPC `tx_to_json`,
  the Electrum verbose transaction reply, and Esplora transaction JSON
  printed a transaction version with the high bit set as a negative number
  (for example `0xffffffff` as `-1`); they now print it as a `u32`
  (`4294967295`).
