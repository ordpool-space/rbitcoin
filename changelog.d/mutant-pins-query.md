Fixed

- **Query tests pin the edges the nightly mutants found open.** The decoded
  heap charge is exact for genesis plus a segwit spend, and the tests also
  cover the sp-tweaks omit warning with no tip, layout grow and widen, the
  write-behind gap and prune gate, API read-budget waiters, write-loc
  covers, archive retain past one side, seqsigwit keep reads, the
  scripthash seal raise, a held UTXO publish, header plan bytes, the
  scripthash rebuild wait, and next-block mintime for a one-block period.
