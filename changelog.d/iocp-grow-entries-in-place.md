Fixed

- **Windows IOCP and worker-pool thread-local sessions now grow their queue cap in place.**
  Previously, requesting a larger `min_entries` on the same thread (for example, `bulk_io` at 128 followed by `index_build_uring` at 256) closed and recreated the IOCP completion port, leaving previously associated file handles permanently bound to the closed port and failing subsequent `CreateIoCompletionPort` calls with `ERROR_INVALID_PARAMETER`. `UringSession::grow_entries_in_place` raises the cap without reopening the backend for IOCP and pool sessions while preserving ring reopen on Linux `io_uring`.
