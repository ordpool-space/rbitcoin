Added

- **With `--sh-unspent`, a history page at an `offset` walks from a row
  checkpoint.** For each tracked script the background seed keeps, about
  every 4096 rows, a height and the rows below it, up to 6 blocks below
  the tip (files `store/scripthash.rows/*`). An offset page starts its
  list walk at the last checkpoint at or before its row, and newest first
  first walks the rows above the last checkpoint for the total; a
  checkpoint whose blocks left the best chain is not used. Each offset
  page logs the list entries it walked
  (`sh-spend-index: reader offset ... walked=N`).
