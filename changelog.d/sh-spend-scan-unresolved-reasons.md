Changed

- **The spend index scan says why it could not name a key, and names
  every script of a shared list.** The `scan done` line counts the
  unresolved keys by reason (`unreadable`, `creates_unread`,
  `no_common_script`, `no_matching_list`, `ambiguous`), each such key is a
  line of `store/scripthash_spend.unresolved` with its reason and where the
  census found it, and the status (`/progress`, `GET
  /internal/sh-spend-index`) carries their count by reason, the internal
  route also the first 64 lines. Several scripts whose create lists start
  with a key's whole list, as when the same transactions pay them, are all
  tracked (`shared_lists`) instead of none.
