Security

- Keyed SipHash-2-4 (per-file CSPRNG `SHMX` footer / `BF8R` v3 envelope, no `SCHEMA_VERSION` bump) now protects `ScriptHashHead` ingest open-addressing, `SortedHead` L0 `.fuse8` filters, and Pass-1 `multi/NN.fuse8` filters against adversarial collision attacks, while existing unkeyed files continue to soft-open with a warning. `Key16PackMap` and `Key16FkMap` now use a per-process CSPRNG SipHash-2-4 hasher instead of `lo ^ hi`.
