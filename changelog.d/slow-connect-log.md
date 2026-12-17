Added

- **A slow block connect logs its phases at info.** A tip-follow connect of at least 3 s logs one `tip: slow connect` line with height, hash and the milliseconds spent in script checks, the store write, the scripthash collect, the pool strip (and the pool compaction inside it), and in total. Faster connects log nothing new; the full breakdown stays on the debug `tip: accept` line.
