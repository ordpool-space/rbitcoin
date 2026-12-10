Fixed

- **An unfinished catch-up exits non-zero.** When catch-up ended without
  completing and no stop was requested, the node logged "restart to resume
  IBD" but then exited 0, so a supervisor with `Restart=on-failure` left it
  down. It now exits with an error, as Core does on a fatal error, and the
  supervisor restarts it. A run capped by `--max-run-secs` still exits 0
  (#2362).
