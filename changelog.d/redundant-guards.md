Changed

- **Fuse duplicate detection follows the zero fingerprint slot, and an in-flight window compacts from its live length.**
  A fingerprint slot that is zero already forces the product of the three fingerprints to zero, so that product is not checked again. The window compacts when its dead prefix is at least as long as the live suffix.
