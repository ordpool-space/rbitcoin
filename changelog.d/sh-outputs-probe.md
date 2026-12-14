Added

- **`--sh-outputs-probe` dry-runs the count of scripts above the cap in
  outputs only.** After catch-up the node reads every output of the chain
  once, paced as the spend index's sibling sweep, counts per script the
  outputs each transaction pays it beyond the first, writes nothing, and
  logs the map's entries and table bytes and how many scripts are at or
  below `--max-sh-creates` in creates and above it in outputs.
