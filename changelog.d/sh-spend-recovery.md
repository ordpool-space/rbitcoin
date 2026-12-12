Added

- **A start after the spend index scan recovers the keys it left unnamed
  when their file is missing.** It reads every head word again at the read
  budget, skips each key whose list a tracked script owns, names and
  tracks the rest from the scripthash watermark, and writes
  `store/scripthash_spend.unresolved` with the keys still unnamed in one
  write at its end. No naming of the keys already tracked.
