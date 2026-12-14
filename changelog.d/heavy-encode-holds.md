Fixed

- **A dropped request no longer frees its large encode's slot or reply
  budget share while the encode still runs.** The slot and the share move
  into the blocking encode and are held until it returns, so clients that
  connect and go away cannot start encodes beyond the two slots or the
  64 MiB budget.
