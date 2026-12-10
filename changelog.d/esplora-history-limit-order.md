Changed

- **`?limit=N` and `?order=asc|desc` on the Esplora history pages.**
  `/address/:address` and `/scripthash/:hash` `/txs`, `/txs/chain` and
  `/txs/summary` (and their cursors) take an optional page length (1 to
  1000 on the full-transaction pages, 1 to 5000 on `/txs/summary`) and an
  optional direction. `asc` is oldest first, the exact reverse of the
  default newest first; a cursor gives the rows after that tx in the
  page's direction. Anything out of range is 400 with the reason. Without
  the parameters every route answers as before. Both directions answer
  above `--max-sh-creates` from the spend index for a script whose history
  is complete.
- **Bound and heavy turn for spend-index pages.** The spend index serves a
  script with at most `--max-sh-creates × 3 × 10 / 13` creates plus
  spending transactions (23076 at the default); above that the cap
  answers. Above `--heavy-sh-creates` creates plus spending transactions a
  page takes the heavy turn.
