Fixed

- **A `/utxo` body that could encode to more than the whole reply budget
  is refused at once** with 503 `reply budget exceeded` and
  `Retry-After: 30`, instead of being charged a share capped at the budget
  that it could outgrow.
