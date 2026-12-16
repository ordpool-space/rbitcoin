//! Freed mimalloc pages stay committed until a collect runs.

use std::time::{Duration, Instant};

use mimalloc_safe::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[test]
fn alloc_purge_waits_out_the_interval() {
    let every = rbitcoin_node::alloc_purge::ALLOC_PURGE_EVERY;
    let t0 = Instant::now();
    let mut cadence = rbitcoin_node::alloc_purge::AllocPurgeCadence::from_now(every, t0);
    assert!(!cadence.due(t0));
    assert!(!cadence.due(t0 + every - Duration::from_nanos(1)));
    assert!(cadence.due(t0 + every));
    assert!(!cadence.due(t0 + every + Duration::from_secs(1)));
    assert!(cadence.due(t0 + every + every));
}

#[cfg(target_os = "linux")]
fn rss_anon_kb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("RssAnon:") {
            let kb: u64 = rest.split_whitespace().next().unwrap().parse().unwrap();
            return kb;
        }
    }
    panic!("RssAnon missing from /proc/self/status");
}

/// Small frees stay in the thread cache. `collect_allocator` is what returns
/// them to the kernel when no other thread is allocating.
#[cfg(target_os = "linux")]
#[test]
fn collect_allocator_decommits_freed_pages() {
    const COUNT: usize = 200_000;
    const SIZE: usize = 512;
    let layout = std::alloc::Layout::from_size_align(SIZE, 8).unwrap();
    let mut ptrs = Vec::with_capacity(COUNT);
    for _ in 0..COUNT {
        // SAFETY: `layout` is a non-zero 512-byte block. A null return is checked.
        let ptr = unsafe { std::alloc::alloc(layout) };
        assert!(!ptr.is_null());
        // SAFETY: `ptr` is the block just allocated, and `SIZE` is its length.
        unsafe { std::ptr::write_bytes(ptr, 0xab, SIZE) };
        ptrs.push(ptr);
    }
    let held = rss_anon_kb();
    for ptr in ptrs {
        // SAFETY: `ptr` came from `alloc` with this `layout` and has not been freed.
        unsafe { std::alloc::dealloc(ptr, layout) };
    }
    let after_free = rss_anon_kb();
    assert!(
        after_free + 8 * 1024 > held / 2,
        "free already returned the pages (held {held} KiB, after free {after_free} KiB)"
    );
    rbitcoin_node::alloc_purge::collect_allocator();
    let after_collect = rss_anon_kb();
    assert!(
        after_collect + 16 * 1024 < after_free,
        "collect left {after_collect} KiB anon after freeing from {after_free} KiB (held {held})"
    );
}
