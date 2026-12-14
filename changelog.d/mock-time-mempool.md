Fixed
- **`--mock-time` reaches the mempool from its open.** The pool opened on
  the wall clock and kept it until a `setmocktime` call, so a node started
  with `--mock-time` stamped wall-clock entry times
  (`getmempoolentry.time`) and started the `--peer-mempool-sync` readiness
  hold of a loaded pool on the wall clock.
