Fixed

- **A node stopped while it sealed a scripthash overflow file starts again.**
  Such a file could be left without its `.idx` or `.fuse8`, and the store did
  not open. With `scripthash.dirty` present, a missing index file now asks for
  the rebuild like a torn one.
