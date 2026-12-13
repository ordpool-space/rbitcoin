Changed

- **Stream `spend_delta` checkpoint merges in bounded chunks.**
  `SpendPageLog::merge_sealed` now processes touched pages in chunks capped by
  `Policy::merge_chunk_bytes` (default 8 MiB), reading committed records,
  merging, and appending each chunk straight to the active segment before
  moving to the next chunk instead of buffering all read and merged records
  in RAM at once. On-disk format and crash-recovery semantics are unchanged.
