Fixed
- **`--mock-time` reaches the peer table from startup.** The peer table
  ran on the wall clock until a `setmocktime` call, so a node started with
  `--mock-time` stamped bans (`listbanned.ban_created`, `banned_until`)
  and its other peer-table times with wall-clock seconds.
