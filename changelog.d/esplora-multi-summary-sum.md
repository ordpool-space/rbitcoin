Fixed

- **`POST /addresses|scripthashes/txs/summary` sums a tx's value over every
  posted script**, as electrs' `summary_group`. A tx touching two of the
  scripts showed only the first script's value.
