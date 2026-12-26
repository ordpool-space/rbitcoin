Security

- **Bound IBD `BlocksInv` fan-out and lock lookups.** `relay_blocks_inv` now deduplicates and caps block hashes at 128 per `inv`, and `PeerEvent::BlocksInv` checks RAM-only `published_height_of_hash` instead of disk-backed `height_of_hash` under the shared coordinator lock.
