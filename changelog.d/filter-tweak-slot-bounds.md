Fixed

- **A damaged block-filter or silent-payments idx slot no longer panics a
  read or grows the body by gigabytes.** Open checks only the newest slots,
  so a damaged slot further down stayed published. `getcfilters` over it
  could panic or allocate a span sized from the bad offset, and the next
  reorg's truncate grew `blockfilter.body` or the sp_tweaks body to the bad
  offset (about 4.5 GiB of real disk) and moved the next append there. A
  read over a slot outside the body, a run of records that do not meet end
  to start, or a record over 32 MiB (Core's `MAX_SIZE`) now fails with
  `Corrupt` before any buffer is sized. A truncate, and the startup fit of
  the last sp_tweaks record, now cut only inside the body and above the
  records kept before the cut, with a warning when the cut moves off the
  slot it would use first, and still keep exactly the slots asked for. A truncate that fails halfway
  refuses later writes until a restart fits the pair (#2364).
