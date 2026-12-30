Added

- **Schema 32 adds `ver=3` scripthash history pages (88 B header with chain
  stats and a UTXO checkpoint), the `scripthash.utxo` side file (SHAL v3 slab
  classes `8..=24`), and epoch-deferred slab retirement.** `open_extent_span`
  now indexes short linked tails past the contiguous extent run, and
  `put_create_batch_append_with_spills` reports keys that spill from
  `Empty`/`Inline`/`Slab` to `Extent`. Opening a schema 22–31 datadir rewrites
  `meta` to 32 with no table rewrite; schema-31 (v0.11) binaries refuse 32.
