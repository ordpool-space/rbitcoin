Fixed

- **The fuzz harness replays spends when it reopens the store.**
  `reopen_store_hub` now runs `replay_spend_annotations` as the node's open
  does, so `store_reorg` and the reopen tests no longer run on a store that
  has forgotten every spend above the durable marker. The node was not
  affected.
