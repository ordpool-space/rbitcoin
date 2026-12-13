Fixed

- **A tiny tx head has 65536 slots, and its first unsynced create is 1.**
  Clearing the witness stem drops those inputs. A seqsigwit fill keeps a range it was already given. A v17 input count of 2^32−1 decodes, and a Class A skew to zero drops the txstat row. An append refuses when one Class A stem is short.
