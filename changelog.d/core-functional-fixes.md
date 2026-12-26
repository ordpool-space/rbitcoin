Fixed

- **Four relay and mempool regressions caught by `core-functional`.**
  - Emit `MempoolAnnounce` after releasing `MempoolHub::inner.write()` and after enqueuing into `inv_buckets`, so waking sessions see the tx in `inv_to_send` on first wake (`p2p_leak_tx.py`).
  - Fail the delivering peer's waiting `orphan_parent` request row when that peer delivers a rejected tx unsolicited, so the request moves on to another peer instead of stalling (`p2p_opportunistic_1p1c.py`).
  - Promote up to `MAX_PACKAGE_COUNT` (25) unlocked orphans announced by the delivering peer inline before replying to `on_tx`, while deferring other peers' parked trees, trusted co-announced orphans, and excess orphans to `OrphanTurn::Shared` (`p2p_orphan_handling.py`).
  - Report `MissingPrevout` (`bad-txns-inputs-missingorspent`) during independent-commit staging (`submitpackage` pass 1) when a staged tx spends a pool parent already replaced by an earlier staged member, keeping `bad-txns-spends-conflicting-tx` for atomic pair staging (`rpc_packages.py`).
