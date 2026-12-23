//! SQLite allocates from the program's `#[global_allocator]`, also when the app opens a connection of its own before
//! RxFerrix does anything. A test binary of its own, for its allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

// Linked, and nothing of it called.
use rxferrix as _;

/// The system allocator, counting the bytes asked of it.
struct Counting;

static BYTES: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator as is.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: as this function's.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: as this function's.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

#[test]
fn sqlite_uses_the_global_allocator_from_the_first_connection() {
    const SIZE: usize = 10_000_000;
    let before = BYTES.load(Ordering::Relaxed);
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let n: i64 = conn.query_row("SELECT length(randomblob(?1))", [SIZE as i64], |r| r.get(0)).unwrap();
    assert_eq!(n, SIZE as i64);
    assert!(BYTES.load(Ordering::Relaxed) - before >= SIZE, "SQLite uses another allocator");
}
