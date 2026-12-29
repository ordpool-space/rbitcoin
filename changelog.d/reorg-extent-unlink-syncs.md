Fixed

- **A reorg no longer waits for one disk sync after another.** Taking a block
  back synced the address index separately for every address with a long
  history in that block, while address reads waited. Those pages now share one
  sync.
