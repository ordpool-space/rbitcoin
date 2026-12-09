Added

- **`sh-census --walk-unstamped` counts extent lists with no stamped
  count.** Such a list is otherwise reported apart and left out of
  `creates`, the histogram and the keys above `--min-creates`. The walk
  follows the list's pages and sums their entry counts, read-only in
  256 KiB windows; a walk a concurrent writer disturbs counts as unknown.
  New lines: `keys_extent_walked`, `walked_pages`.
