Fixed

- **Freed allocator pages are decommitted while the node is idle.** mimalloc
  purges only when a thread allocates. After a download burst those pages
  stayed committed and the kernel swapped them. The node calls
  `mi_collect(true)` every 30 seconds from startup until shutdown.
