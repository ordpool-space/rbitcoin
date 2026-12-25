Fixed

- Electrum `get_history` and the Esplora socket's `/internal/.../history` list
  the confirmed transactions of one block in their order in the block, as the
  Electrum protocol says, not by txid. The status hash of a script with two or
  more transactions in one block changes once, and matches other servers
  (#2874).
