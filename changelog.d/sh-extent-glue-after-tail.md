Fixed

- **A scripthash list stays readable after an overflow page lands right
  after its extent.** An append grew the extent past a linked tail when the
  page after the extent was free (a disconnect emptied the list there) or
  was the next bump, and every whole read of that list then failed with
  "scripthash extent prefix next links broken". The append now glues a
  page to the extent only after the extent's last page, and a list already
  written that way reads whole by its page links.
