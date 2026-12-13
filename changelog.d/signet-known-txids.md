Changed

- **The Signet block signature check reuses the txids block confirm has.**
  To build the signed merkle root it hashed every transaction after the
  coinbase a second time. Signet only.
