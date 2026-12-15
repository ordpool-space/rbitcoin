Fixed

- **The kept chain stats seed holds one decode wave of outputs.** Each wave's outputs are folded before the next wave is decoded, instead of collecting every output a window of creates pays the script first.
