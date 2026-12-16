Fixed

- **Only the IBD engine connects blocks during catch-up.** A tip-follow
  session (an inbound peer, or a redialed `--connect` hostname),
  `submitblock`, or a held-body apply could connect blocks on the
  tip-accept lane while the IBD confirm engine wrote. The engine's plans
  went stale, it rejected batches with store invariants, and the node
  synced one block at a time (#2490). Catch-up now holds the chain for
  its whole run. Other connects return a local fault, follow sessions
  ask no bodies, the `--connect` redial waits, and `submitblock` answers
  `RPC_IN_WARMUP` (-28).
