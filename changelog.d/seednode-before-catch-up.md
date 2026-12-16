Fixed

- **A `--seed-node` answer feeds catch-up.** With an empty address book the
  seed nodes are dialed as addr-fetch before catch-up picks its peers, as
  Core dials `-seednode` at startup, and catch-up waits up to 180 s for the
  first row a seed node gives. A one-row answer counts, since a seed of a
  small network has nothing more to give. Before, the seeds were dialed only
  after an empty catch-up ended at the stored tip, so a fresh node on a
  custom signet with only `seed_node=` served at height 0. With `--proxy`,
  the proxy seed wait also asks the seed nodes, so there is one wait, not
  two. A seed still connecting is not dialed again by the retry. A run that
  gives up without peers (`--max-run-secs`, tip indexes) dials the seeds and
  does not wait. The custom-signet "no peers" warning is not logged when a
  seed node is set (#2491).
