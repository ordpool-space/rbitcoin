Fixed

- **`sh_writebehind_syncs_tables_before_include_hwm` no longer fails on a
  loaded machine.** A queued scripthash job also syncs once a second has
  passed since the last `include_hwm` advance, and the test's query starts
  that second when it opens. When the three connects took longer than
  that, the burst synced twice and the test asserted once. The test now
  dates the last advance an hour ahead, so only the end of the burst
  syncs, which is what it checks.
