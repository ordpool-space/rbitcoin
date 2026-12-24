Added

- **Esplora answers scripts above `--max-sh-creates` from the spend index.** With
  `--sh-spend-index`, the history pages in both orders, `/utxo` and the stats of
  such a script are answered once its spend history is complete. Each page has a
  fixed read budget; what the index cannot answer is a 503 whose text starts
  with `scripthash spend index: `. Electrum and the multi-script `POST` routes
  keep the cap.
