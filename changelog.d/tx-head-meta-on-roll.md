Changed

- **A `tx.head` insert no longer writes `meta` each batch.** Every insert
  batch ended with a synced rewrite of `tx.head/meta`: one file sync, a
  rename, and a directory sync per IBD write batch. The open segment's
  count is now written with the segment's first rows, when it rolls or its
  seal publishes, on a flush, and on a clean shutdown. After a kill, open
  rebuilds the open segment from `txid.body` as before, or keeps the
  snapshot an earlier flush or clean shutdown wrote and adds the creates
  after it.
