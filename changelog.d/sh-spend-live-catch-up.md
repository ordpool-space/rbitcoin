Fixed

- **`--sh-spend-index` live lists miss no block.** Blocks that reach the
  scripthash index without the write-behind (the Class A tail backfill of a
  Direct start, the rebuild of a degraded index), the blocks of a run
  without the flag, and a store written by a build without
  `store/scripthash_spend.applied` left spends out of the live lists. The
  node now rebuilds the live lists from the lowest `live_from` through the
  watermark whenever their applied height is behind it or unknown: when the
  index opens, after the watermark moves to the tip that way, and before a
  block applied above a gap. It logs `sh-spend-index: live lists rebuilt …`.
