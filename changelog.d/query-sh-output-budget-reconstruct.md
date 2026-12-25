Security

- Escalate counted, short-page, height-ascending paged, and streaming scripthash history reads to the heavy turn when accumulated decoded output counts (`create.loc` `n_out`) pass `--heavy-sh-creates`. Counted and short-page reads keep `--max-sh-creates` counting outputs paying the script and defer escalation when a wave could exceed the cap so doomed reads do not queue behind heavy reads.
- Deduplicate parent `create_fk` lookups in `fill_input_prev_txids_cached` with a hash set, cache same-block txids on pruned/non-contiguous Class A reads, and batch per-height spill reads into a single open.
