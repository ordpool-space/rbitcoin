Changed

- **Esplora tx JSON reads each parent once for its prevouts.** A
  transaction with several inputs from one parent read that parent's body
  once per input; the prevouts are now grouped by parent and each parent
  body is read once, by stored create fk and by txid alike. The JSON is
  unchanged.
