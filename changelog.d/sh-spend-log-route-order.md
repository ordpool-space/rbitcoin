Fixed

- **The spend index logs a script the way `/scripthash/:hash` takes it.**
  The `script … crossed` and `history of script … done` lines print the
  scripthash in digest order, so the logged value opens its route; they
  printed it byte-reversed.
