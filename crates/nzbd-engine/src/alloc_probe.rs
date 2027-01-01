//! Test-only heap accounting. Counting per thread keeps a measurement exact
//! while the rest of the test binary allocates in parallel.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static NET: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

struct Probe;

fn add(bytes: isize) {
    // The thread-local may already be gone while a thread is being torn down.
    let _ = NET.try_with(|net| {
        net.set(net.get() + bytes);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(net.get())));
    });
}

unsafe impl GlobalAlloc for Probe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = System.alloc(layout);
        if !pointer.is_null() {
            add(layout.size() as isize);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        System.dealloc(pointer, layout);
        add(-(layout.size() as isize));
    }
}

#[global_allocator]
static PROBE: Probe = Probe;

/// Bytes this thread has allocated minus bytes it has freed.
pub(crate) fn net_bytes() -> isize {
    NET.with(Cell::get)
}

/// Start a new high-water measurement at the current level, which it returns.
pub(crate) fn reset_peak() -> isize {
    PEAK.with(|peak| peak.set(net_bytes()));
    net_bytes()
}

pub(crate) fn peak_bytes() -> isize {
    PEAK.with(Cell::get)
}
