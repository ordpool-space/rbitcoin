Fixed

- **A txid `inv` no longer reads the store on a Tokio worker.** The check
  whether an announced txid is already confirmed read the transaction table
  on the peer session task. An `inv` with a txid item is now classified as
  one job per message on the blocking pool, without a decode permit, and the
  store is read at the decision, so a tx that confirms meanwhile is not
  asked for. The relay and IBD gate is read once per message, so relay
  turning on mid-message cannot move the store reads back onto the worker.
  Announcement order, dedupe, relay and punishments are
  unchanged.
