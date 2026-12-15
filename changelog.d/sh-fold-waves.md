Fixed

- **The kept chain stats seed and the kept unspent fold hold one decode wave of outputs.** Each wave's outputs are folded before the next wave is decoded, instead of collecting every output a window of creates pays the script first. The kept unspent fold runs in the background seed and in a `/utxo` read from a kept set.
