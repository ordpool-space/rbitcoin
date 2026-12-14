Fixed

- **A kept-set `/utxo` read past `--utxos-limit` holds at most the limit and
  one coin.** The fold from the kept set's anchor to the view stops adding
  coins once it holds more than the limit and answers 400 as before,
  instead of adding the rest of a window of creates first.
