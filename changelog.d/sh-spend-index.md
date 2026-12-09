Added

- **`--sh-spend-index` keeps the spending transactions of scripts above
  `--max-sh-creates`.** A second scripthash table holds, for each tracked
  script, the best-chain transactions spending its outputs above the height
  it was tracked from. A throttled scan after catch-up finds the scripts
  already above the threshold; a script a block pushes above it is tracked
  from that block. The write-behind appends each block's spends and a
  disconnect removes them. `getindexinfo "scripthashspendindex"` shows the
  state, the counters and, after an error turned the index off, the reason.
  The existing scripthash index is unchanged.
