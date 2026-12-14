Fixed

- **A `/utxo` body's reply share covers the buffer it holds.** The body is
  written into one buffer of its charged bound, trimmed to its length
  after, and the share kept is the buffer's capacity, so a held body never
  holds more than it is charged for.
