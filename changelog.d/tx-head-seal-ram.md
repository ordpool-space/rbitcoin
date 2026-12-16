Changed

- **Lower transient heap peak during `tx.head` segment sealing and BDZ builds.**
  `build_seal_publish` now writes the value-assigned BDZ MPHF before building
  the binary fuse8 filter so `values` and `mlt` drop before the fuse8 peel runs.
  `SealedFuse8::write_to` writes its v2 header and fingerprint slice directly
  without copying the body into a second buffer, `BinaryFuse8::try_from_keys`
  drops peel scratch before allocating the fingerprint array, `group_assigned_pairs`
  pre-sizes `keys` and `values` from the unique key count, `PeelScratch::prepare`
  exact-reserves `q` and `order`, and BDZ `seen`/`assigned` flags use packed
  bitsets (with `assign_compact` reusing `occ`).
