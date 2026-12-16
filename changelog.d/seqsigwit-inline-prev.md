Fixed

- **A seqsigwit script XOR skips an inline prevout only when neither location bit is set.**
  `NULL_PREV` and `PREV_ON_INPUTS` are checked on their own. Either bit means the prevout is not in the record, and a record with neither bit still XORs the script after the inline `create_fk`.
