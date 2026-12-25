Security

- `blockchain.tweaks.subscribe` (with `--sp-tweaks`) now partitions wave `txout.body` reads into bounded spans (≤4 MiB, splitting on gaps >64 KiB) instead of one span across the entire wave, keeping sparse reads small and allowing waves whose eligible transactions span more than 64 MiB.
