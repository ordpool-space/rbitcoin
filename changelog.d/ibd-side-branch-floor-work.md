Fixed

- **A short header batch that lifts a stored side branch to the minimum chain
  work is no longer dropped during initial sync.** The check used the work of
  the current header tip when the batch's parent was off the download path. It
  now uses the parent's own work.
