Added

- **`rbitcoin-node sh-census` reports the scripthash index of a datadir
  without opening the store.** Keys by head mode, creates, keys above
  `--min-creates`, a power-of-two histogram, the `scripthash*` file sizes,
  and with `--count-spends` the spend edges of `input.body`. It takes no
  lock, writes nothing, maps nothing, and runs beside a node that keeps
  writing: inconsistent reads count as unknown or repeat the pass, never
  as a number. Memory is a few MiB whatever the store size. Progress goes
  to stderr.
