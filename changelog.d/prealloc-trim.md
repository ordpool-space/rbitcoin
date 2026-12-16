Changed

- **Release excess file preallocation at tip entry and clean shutdown.**
  Slab-grown store tables trim unused fallocated tail bytes to a 4 KiB boundary without rewriting headers once IBD enters tip follow, when index write-behind catches up, and during a clean shutdown flush, and switch to 1 MiB growth for tip follow. `input.loc` and `input.off` now use 1 MiB growth throughout, matching `create.loc` and `seqsigwit.loc`.
