Fixed

- **A dropped async admit leaves less half done.** When an admit's task
  is dropped (runtime shutdown, a panic) after its commit was queued, the
  committed tx still gets its relay and scripthash rows and its
  announcement, because they run in the commit's own job. A dropped 1p1c
  admit takes its committed parent back if the child did not commit, or
  publishes it if another spender keeps it in the pool. If the child
  committed, it publishes the members still in the pool when the pair
  survives the trim, and takes the pair back when the trim took a member.
  The orphans the admit owed, and the orphans a dropped promotion walk
  had taken, are handed to a run on a thread of its own that attempts to
  admit them or park them again; it also attempts to put back the
  conflicts a taken-back parent replaced. A promotion walk run this way
  is resumed a bounded number of times if it panics; after the last, or
  when no thread or runtime can be started for it, it is skipped, logged
  at WARN, and the orphans it took are dropped. A promotion walk does not commit an orphan ahead of a parent that
  an unfinished admit holds in the pool without relay rows: the orphan
  waits in the orphanage until that parent is published. A 1p1c parent
  that another spender keeps after its child fails is published, so the
  orphans waiting on it are promoted, also when the admit is dropped
  while it takes that parent back.
