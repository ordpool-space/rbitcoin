Changed

- **One page-cover check in the page guard.** `check_armed_write` and the
  write probe's `probe_armed_covers` now call one helper that asks whether a
  live arm names every page of a write. Behavior is unchanged.
