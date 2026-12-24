Fixed

- **A failed 1p1c pair leaves other admits' transactions alone.** When a
  pair's child fails while another spender keeps its parent in the mempool,
  the parent is announced and served instead of staying in the pool without
  relay or scripthash rows, and the conflicts it replaced stay out. A pair or
  package that is taken back no longer removes a transaction that another
  admit brought back in the meantime, and a replaced or evicted transaction
  that is back in the pool keeps its relay and scripthash rows.
- **A transaction that leaves the mempool right after its admit is not
  announced.** When a block or another witness takes it out before it is
  published, it gets no relay or scripthash rows. Subscribers of the
  transactions it replaced still hear that those are gone, also those of the
  scripts they spent.
- **A package is not rolled back because the pool is busy.** Its check for
  evicted members runs under the lock of the trim, so a writer that comes
  right after it no longer looks like an eviction. A member that is back in
  the pool by then does not count as evicted either.
- **A panic while an orphan is promoted does not leave it claimed.** The
  orphans of that promotion are dropped, and a peer can send them again.
- **A local transaction that outlives its failed package is still sent.** With
  isolated broadcast, a member that another transaction kept in the mempool
  was never handed to the broadcast. A package that names a member of another
  unfinished package no longer sends it before that package is done, and a
  local transaction that spends such a member is sent after it.
- **A transaction that comes back does not take over an old broadcast.** When
  a local transaction leaves the mempool and a peer or a second submit brings
  its txid back at once, the isolated broadcast of the first one stops instead
  of sending on. A peer's transaction does not count as local or unbroadcast,
  and the first admit does not announce the second one's transaction again. A
  peer that fetched the first one does not end the resending of the second.
- **A restored transaction lets its orphans in.** When a failed package brings
  back a transaction it had replaced, orphans waiting for that one are
  judged once everything it had replaced is back, also when its relay rows
  were still there.
- **An unbroadcast note stays with its own submit.** A transaction that left
  the mempool and came back through another submit, for example an Electrum
  broadcast, no longer inherits the note of the first one, which let it out to
  peers that did not ask for transactions.
- **A restored package member stays with its package.** When a member was
  replaced and restored while its package was still being checked, the
  isolated broadcast could send it before the package was done, and it stayed
  in the mempool when the package failed.
- **A restored transaction is announced under its own witness.** When the relay
  rows of its txid still named another witness, peers were offered one the
  mempool no longer served.
