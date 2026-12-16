Fixed

- **An in-flight create window keeps a pin that lands in a dead prefix, and the open fee bucket starts strictly above the last edge.**
  Dropping a lower pack leaves the higher pins addressable. A later pin below that base fills the dead prefix, or compacts when the gap is wider than the prefix. The lower id of a pack stays the floor after a higher id is noted. Two overwrites of one txid take two eviction consumes before the count is gone. A rate one sat/kvB above the top edge is not that edge's bucket.
