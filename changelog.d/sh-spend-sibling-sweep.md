Changed

- **A one-time sibling sweep of the spend index.** A keys file older than
  `SHSPKEY4` with a complete history reads with the sweep pending: the
  first backfill round after the scan reads every output of the chain once
  in fk order and tracks each script that is not tracked and reads a
  tracked script's head word, so the next round fills its history. The
  keys file is `SHSPKEY4` and holds the sweep's position, written every 64
  chunks and at a stop; a restart goes on from there. The first line names
  the bytes the sweep reads (`txout.body` through its last fk and 2 bytes
  of `create.loc` per create) and their time at the read budget. `ready`
  is false and the progress phase `sweep` until it ends.
