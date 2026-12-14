//! The bytes `sh_outputs_table_bytes` gives for a map's capacity against
//! the bytes the allocator hands that map. Its own test binary with one
//! test, so no other test's allocations land in the count.

use rbitcoin_query::sh_outputs_probe::sh_outputs_table_bytes;
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};

/// Bytes the process holds through the allocator.
static HELD: AtomicI64 = AtomicI64::new(0);

struct Held;

// SAFETY: every call forwards to `System` with the caller's layout and
// pointer unchanged; the counter is an atomic, which needs no allocation.
unsafe impl GlobalAlloc for Held {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size() as i64, Ordering::Relaxed);
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size() as i64, Ordering::Relaxed);
        // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        HELD.fetch_add(new_size as i64 - layout.size() as i64, Ordering::Relaxed);
        // SAFETY: the caller upholds `GlobalAlloc::realloc`'s contract.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size() as i64, Ordering::Relaxed);
        // SAFETY: the caller upholds `GlobalAlloc::dealloc`'s contract.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Held = Held;

#[test]
fn table_bytes_are_the_map_allocation_up_to_its_fixed_tail() {
    for n in [0u32, 1, 3, 4, 7, 8, 15, 29, 100, 1_000, 4_097, 100_000] {
        let before = HELD.load(Ordering::Relaxed);
        let mut map: HashMap<[u8; 32], u32> = HashMap::new();
        for i in 0..n {
            let mut k = [0u8; 32];
            k[..4].copy_from_slice(&i.to_le_bytes());
            map.insert(k, i);
        }
        let held = (HELD.load(Ordering::Relaxed) - before) as u64;
        let table = sh_outputs_table_bytes(map.capacity(), size_of::<([u8; 32], u32)>());
        assert!(
            held >= table && held <= table + 32,
            "n={n} capacity={} held={held} table={table}",
            map.capacity()
        );
        drop(map);
    }
}
