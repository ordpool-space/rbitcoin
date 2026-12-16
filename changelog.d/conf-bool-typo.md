Fixed

- **`no_seeds` and `no_discover` refuse an unknown value at start.** A
  value such as `--no-seeds=2`, `--no-seeds=y` or `no_discover=Y` used to
  read as false, so a typo left DNS seeding or address self-discovery on.
  Both keys now parse like every other boolean (`1`/`0`, `true`/`false`,
  `yes`/`no`, `on`/`off`, or the bare flag), and any other value is a start
  error that names the key (#2369). An empty value in a conf file
  (`no_seeds=`) is now a start error too; it used to mean on.
