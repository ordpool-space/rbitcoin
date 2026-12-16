Fixed

- **A packed P2TR scan returns that output's x-only key and skips a 32-byte P2WSH.**
  One byte after the transaction meta is a short output record. Two bytes still name the script.
