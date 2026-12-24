Added

- **`--sh-totals` keeps the chain stats of large scripts.** Off by default. With
  it, Esplora `/address/:address` and `/scripthash/:hash` answer a script the
  spend index tracks whatever its size. The totals are computed once in the
  background and then move with every block.
