Fixed

- **A kept-set `/utxo` read holds its coins within its share.** A kept set
  with more coins than the share's rows is not read, and the fold from it
  stops one coin past them; either takes a second share sized to
  `--utxos-limit`, the most the fold may hold, as the list read does past
  its first share. The share's size covers the kept read's set, tree and
  answer.
