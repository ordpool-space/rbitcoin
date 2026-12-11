Changed

- **The spend-index scan continues after a restart.** The scan of the
  scripthash heads tracks the scripts it found after every 8 MiB of head
  words and writes its position to `store/scripthash_spend.scan`, after
  the keys file and synced. A restart continues there
  (`sh-spend-index: scan resumes at=… at_bytes=… of …`); a missing or
  unreadable position file, another threshold, or a shard sealed again
  starts it over (`sh-spend-index: scan starts …`), keeping the scripts
  already tracked. The scan's progress lines carry `at_bytes=… of …`: the
  position in the head words of the total the scan reads.
