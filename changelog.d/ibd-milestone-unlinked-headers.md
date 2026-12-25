Security

- **Reject non-contiguous `headers` batches and prove milestone script-skip entries from checkpoints.** `plan_header_reply` now drops non-contiguous header batches before classification or storage. `on_headers_batch` and `renote_stored_path` now record milestone-path entries only when they link backward from a walk checkpoint or the milestone anchor, so unproven or pre-anchor short refills cannot bypass script verification during IBD or after restart/reseed.
