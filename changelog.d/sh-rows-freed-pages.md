Fixed

- **A deep `offset` read never starts at a page a reorg freed.** A row
  checkpoint's page hint carries its list's body and that body's count of
  freed pages, kept in the body's alloc header. Once the body frees a page
  (a reorg, a spend history emptied for backfill) or is wiped, hints taken
  before are not read, and the list is read from its start until the seed
  takes new checkpoints. Before, a hint could name a page another list had
  taken, and the read followed it into that list's fks or failed on a
  freed page. Checkpoint files move to `SHROWS03`; older ones are dropped
  and taken again.
