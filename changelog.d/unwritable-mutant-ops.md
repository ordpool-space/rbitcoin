Changed

- **Minute and hour constants use `Duration::from_mins` and
  `from_hours`.** The SV2 timing caps, the IBD stall cooldowns, and the
  recent-dial window carry the same values. The txstat and txid body
  header pads no longer check for an empty pad that `write_at_pwrite`
  already skips.
