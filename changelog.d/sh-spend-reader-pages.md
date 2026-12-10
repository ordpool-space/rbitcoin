Changed

- **Esplora history pages answer above `--max-sh-creates` with
  `--sh-spend-index`.** For a script whose spend history is complete,
  `/address/:address/txs`, `/txs/chain` and `/txs/summary` (and the
  `/scripthash/:hash` ones) are read from the newest creates and the newest
  spending transactions in the spend index instead of every output's spend
  slot, with the same body the uncapped join gives. Up to 8 blocks the index
  has not applied yet are read from the blocks; farther, and for a script
  whose history is not complete, the cap stays. Electrum keeps the cap. Each
  such page logs `sh-spend-index: reader page …` at INFO with the reads it
  made; the join logs the same counts at DEBUG (`query`).
- **`store/scripthash_spend.applied`** holds the height through which the
  spend lists hold every block, written after each flush of the spend table.
