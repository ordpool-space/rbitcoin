Fixed

- **Electrum `blockchain.block.header` and `blockchain.block.headers` refuse
  a non-zero `cp_height`.** They read only the height (and count) and
  ignored `cp_height`, so a client asking for a checkpoint proof got the
  plain reply with no `branch` or `root`, and a `cp_height` below the
  height or above the tip got no error. A non-zero `cp_height` is now an
  error. Checkpoint proofs are not served yet; `cp_height` 0 or omitted
  answers as before.
