Fixed

- **A power cut early in a new datadir no longer leaves a store that never
  opens.** Creating the scripthash index now syncs each shard body's length
  after its alloc page, and creating `spent.ovf` syncs its header and
  directory entry. A datadir already cut in that window now opens: a shard
  body left at a bare header is set up empty again, and a `spent.ovf` whose
  header never reached disk is created again when no spend checkpoint has
  committed (open refuses with a plain message when one has). A bare shard
  under `scripthash.dirty` is still left to the automatic index rebuild.
  `RBITCOIN_SH_FORCE_REBUILD=1` now requests the rebuild before the store
  opens, so it recovers an index that no longer decodes (#2354).
