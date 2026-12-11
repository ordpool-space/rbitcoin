Changed

- **The spend index scan holds its read budget with real disk reads.**
  `--sh-spend-backfill-read-kib-s` now holds the scan thread's `read_bytes`
  from `/proc/thread-self/io`, plus the process's while it names and tracks
  a script, so page cache hits cost no budget. Without that counter it
  holds the bytes the scan asks of the files, which no longer add the whole
  census so far again at every checkpoint: that sum grew with the square of
  the position and slowed the scan the further it got.
- **The scan's progress line shows the remaining time.** It carries
  `slots=… of … (…%) run_s=… eta_s=… slept_ms=… counted_bytes=… charged_bytes=… thread_read_bytes=… thread_rchar=…`,
  logged when a run starts and then every 10 minutes (the position moves
  per chunk in between), and the process-wide rate of every progress line is
  `proc_read_kib_s`.
