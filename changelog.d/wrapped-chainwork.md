Fixed

- **A corrupted stored header no longer wraps `chainwork`.** `getblock` and
  `getblockheader` on a side-branch block, and REST `/rest/headers`, added
  header work with an unchecked `+`. So did the chain-work prefix behind
  active-chain `chainwork`, the header-path ranking a reorg uses, the header
  walk, held-branch ranking, and the anti-DoS work threshold. A header record
  whose `bits` decode to a zero target carries all-ones work, so a release
  build used a wrapped sum and a debug build panicked. These sums now
  saturate to all-ones, as the side-branch walk already did. Work on the
  active chain above a fork whose total saturated is a store error instead
  of the difference of two capped totals. No valid header has a zero target,
  so intact stores and chain ranking are unaffected (#2371).
