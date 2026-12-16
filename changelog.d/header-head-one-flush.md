Changed

- **A batch of headers usually flushes the header hash index once.** The
  insert cache held 256 chunks, so a 2,000-header batch flushed about
  eight times, each with its own page mark and syncs. It now holds 2,048
  chunks (about 6 MiB), which a batch normally fits in. The page images
  that went into eight marks go into one.
