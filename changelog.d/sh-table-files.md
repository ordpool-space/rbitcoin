Changed

- **`ScriptHashTable` derives every file name from a base name
  (`ShFiles`).** `<base>.body/`, `<base>.head/`, `<base>.ovf/` and
  `<base>.dirty` come from one value the table holds, so a second
  scripthash-keyed table can live in the same store directory. The create
  index keeps the base `scripthash`: no file on disk changes. The path
  helpers (`ingest_path`, `sorted_main_shard_path`, `sh_ovf_body_path`, ...)
  are methods of `ShFiles` now, and the open and scan helpers take the
  `ShFiles` they work on.
