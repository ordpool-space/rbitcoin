Fixed

- **The IBD header walk now honours `--min-chain-work` even without a
  milestone anchor.** On Testnet4 or mainnet with an explicit `--milestone`
  (including `0`), the walk could mark a chain as proven below the work
  floor. The walk, off-path header budget, and status display now use the
  higher of the configured and milestone work floors when both apply (#2397).
