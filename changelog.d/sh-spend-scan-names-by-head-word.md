Changed

- **The spend index scan names every key above the threshold by its head
  word, or stops with an error.** A key's scripts are the output scripts of
  the first create on its list whose scripthash the scripthash table reads
  from that word, so every listed key is named. The census reads a head
  word that differs between two reads again, reads the overflow layers
  again until a pass reads every word the same, and reads them again when
  a key moved there before it was named; a broken main-shard word or list,
  a main shard without a pack commit, or a create without a body stops the
  scan and turns the index off. The scan is done only when every key is
  tracked. The history backfill of a tracked script also tracks each other
  script it meets on that script's creates that reads the same head word
  (a main shard or overflow L1 slot whose 64-bit tag both share). The
  `scan done` line is `keys_above threshold shared_lists added live_from
  read_bytes charged_bytes slept_ms elapsed_ms`; the status has no
  `unresolved` fields, and `store/scripthash_spend.unresolved` is not
  written. A keys file of an earlier scan (`SHSPKEY2`) reads as a scan not
  done: the start removes the scan position and the unresolved file, and
  the scan runs again from the start, keeping every tracked script and its
  history, which reads keep being served from.
