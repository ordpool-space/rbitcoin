Changed

- **A mempool admit no longer reads the slot table from slot 0.** The
  free-slot search starts at the lowest slot that can be free, so an admit
  into a pool of n transactions reads a constant number of slot status
  bytes instead of n. The slot taken is still the lowest free one.
