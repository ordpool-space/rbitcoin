Added

- **`GET /internal/scripthash/:hash/pages`** (unix socket only) says how
  a script's creates list and, with `--sh-spend-index`, its spend lists
  are stored: inline, slab or extent, whether the list lives in
  `scripthash.ovf`, an extent's contiguous pages, and the linked pages
  after the extent with their fks. The walk of linked pages stops at the
  reader page budget (`--max-sh-creates × 3`) and says so.
