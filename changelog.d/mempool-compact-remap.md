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
