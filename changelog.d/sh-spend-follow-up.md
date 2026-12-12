Added

- **A start after the spend index scan reads its unresolved keys again.**
  The follow-up names each main-shard key of
  `store/scripthash_spend.unresolved` where its head word names it now,
  and reads the overflow layers again whole when a line names one of them.
  Scripts it names are tracked from the scripthash watermark and their
  lines leave the file; keys still unnamed keep a line with their reason
  now. No new full scan.
