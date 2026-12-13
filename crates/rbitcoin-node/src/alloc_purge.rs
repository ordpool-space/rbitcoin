//! Return freed mimalloc pages while the node is quiet.

use std::time::{Duration, Instant};

/// How often the node asks mimalloc to decommit pages that are already free.
pub const ALLOC_PURGE_EVERY: Duration = Duration::from_secs(30);

/// Clock for [`ALLOC_PURGE_EVERY`]. The first collect is one interval after
/// `from_now`, then one interval after each collect.
#[derive(Debug)]
pub struct AllocPurgeCadence {
    every: Duration,
    next: Instant,
}

impl AllocPurgeCadence {
    pub fn from_now(every: Duration, now: Instant) -> Self {
        Self {
            every,
            next: now + every,
        }
    }

    pub fn deadline(&self) -> Instant {
        self.next
    }

    /// True once `now` has reached the deadline. The next deadline is one
    /// interval after `now`, so a late wake does not collect twice.
    pub fn due(&mut self, now: Instant) -> bool {
        if now < self.next {
            return false;
        }
        self.next = now + self.every;
        true
    }
}

/// Decommit arena slices mimalloc has already freed.
///
/// `free` only schedules that work. It runs when some thread allocates, or
/// here. `force` does not wait out mimalloc's purge delay.
pub fn collect_allocator() {
    // The node binary links mimalloc through `#[global_allocator]`. A crate
    // that links this library without that allocator (the journey bin, the
    // test suite) gets the static library only when this crate names one of
    // its symbols. `mi_free` is that name. The call below is `mi_collect`.
    let link_mimalloc: unsafe extern "C" fn(*mut core::ffi::c_void) = mimalloc_safe::ffi::mi_free;
    let _link_mimalloc = link_mimalloc as usize;
    // SAFETY: `mi_collect` is the mimalloc process collect. It frees only
    // pages the allocator already owns, and it is safe to call from one
    // thread while others allocate.
    unsafe { mi_collect(true) }
}

extern "C" {
    fn mi_collect(force: bool);
}
