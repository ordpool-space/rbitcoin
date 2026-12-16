Changed

- **`--test-activation-height` works on every network but mainnet.** It was
  regtest only. As in Core, a custom signet can now set its own buried
  heights. Mainnet still refuses it.

Added

- **SHRINCSnet settings** in [`docs/operator/operations.md`](docs/operator/operations.md#shrincsnet):
  the challenge, 150-second blocks and `p2mr@1850`, so this node follows
  SHRINCSnet and checks HashCover from the height where SHRINCSnet turns it on.
