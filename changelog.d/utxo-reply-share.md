Changed

- **Esplora `/utxo` bodies count against the reply-byte budget.** A body
  takes its share of the shared 64 MiB budget at the longest its rows can
  encode to before it is encoded, keeps its encoded length until the
  client has read it, and gives it back when the last slice is written or
  the reply is dropped. When the share stays spent for 30 s the answer is
  503 `reply budget exceeded` with `Retry-After: 30`, so clients that stop
  reading cannot make the node hold more bodies.
