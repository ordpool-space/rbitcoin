Fixed

- **A corrupt stored input count no longer reserves memory for that count
  before decode.** `decode_input_run_prefix` and `scan_seqsigwit_prevouts`
  sized their `Vec` from the `n_in` read off disk before checking the
  `seqsigwit` payload. A damaged count of `u32::MAX` asked for hundreds of
  GiB, and a failed allocation aborted the node on an RPC read such as
  `getblock`. Each input record is at least one byte, so a count larger
  than the payload is now `Corrupt` before any reservation (#2372).
