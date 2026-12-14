Changed

- **Scripthash list reads start at a page the row checkpoints name.** Each
  `--sh-unspent` row checkpoint also records, for the script's create list
  and its spend history and live lists, the last interior page wholly
  below the checkpoint's first fk. A history page and the background seed
  read each list from the nearest such page below their bound, in both
  orders, so the pages a read takes no longer grow with its position in a
  list's linked pages. A page is used only while it still holds the
  recorded extent base, first fk, last fk and count. Checkpoint files
  change format (`SHROWS02`); older files are removed on start and seeded
  again.
