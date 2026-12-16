Fixed

- **A disconnecting peer's orphans are always erased.** When the mempool was locked at the moment a session ended, the erase was skipped and that peer's orphan transactions stayed parked until they expired. A busy lock now hands the erase to `rbtc-off-pool`.
