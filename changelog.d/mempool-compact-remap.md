Added

- **A slow compaction on the accept path logs at info.** An accept that
  compacts the pool before it appends holds the pool write lock for the
  whole compaction. One that takes at least 3 s logs
  `mempool: slow compact on accept ms= live= rebuilt=`. Faster ones log
  nothing.

Fixed

- **A mempool compaction renumbers the pool graph instead of rebuilding it.**
  Compacting the pool files (after a block strip, or before an accept appends)
  packs the live rows into new slots. The node then threw the transaction
  graph away, decoded every body and rebuilt every cluster's linearization,
  under the pool write lock. Packing changes only slot numbers, so the
  compaction now reads the packed slot table and points each graph entry at
  its new slot. When the store rewrite fails, or its live rows are not the
  graph's entries, it falls back to the full rebuild and logs a `mempool:
  compact rebuilds the pool graph from disk` warning with the reason.

Changed

- **A pool rebuild linearizes each cluster once.** Opening the pool, and a
  compaction that falls back to the full rebuild, link every transaction
  first and then index each cluster once, instead of re-linearizing a
  cluster on every insert into it. A configured `-bytespersigop` re-ranks
  each cluster once at start, not once per member, and a value equal to the
  current one re-ranks nothing.
- **A block strip re-indexes each touched cluster once.** Removing a
  block's transactions and their conflicts re-linearized what was left of a
  cluster after every single removal, so confirming a chain from the parent
  down re-linearized the rest of the chain once per member. The strip now
  unlinks every listed transaction first and then indexes each surviving
  cluster it touched once.
