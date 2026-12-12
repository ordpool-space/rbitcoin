Changed

- **The spend index scan reads a key's list where its head word names it
  when it names the key.** A key whose slab list grew into a larger class,
  or whose extent grew a page, between the census and its naming is named
  from its list now instead of being left `unreadable`. The word is read
  twice and must match both times, and an overflow word must stand behind
  the key's own record; otherwise the census's location is used.
