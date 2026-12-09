Fixed

- **A stop on a nearly full disk no longer leaves a node that will not
  start.** The `tx.head` snapshot is written to a temp file and renamed over
  the old one, so a full disk keeps the previous image instead of leaving a
  32-byte stub. A snapshot that fails after the store open rebuilt the
  open tail is now a warning: the rebuilt tail stays in memory and the
  node starts. A snapshot
  that fails at stop now fails the stop, so the node no longer logs
  `node: clean exit` and exits 0 (#2370).
