//! SQLite's memory from Rust's global allocator.
//!
//! SQLite allocates with the C library's `malloc`, whatever `#[global_allocator]` the app declares. The release
//! binaries are built for musl, whose `malloc` is slow, and a write allocates a lot: savepoint journals, cursors, page
//! cache entries. Measured with `bench_writes` on tmpfs (2026-12-23, musl, mimalloc as the global allocator, medians of
//! seven runs), handing SQLite that allocator made one-insert mutations 15-44% and 10-insert ones 42% faster. Parallel
//! reads didn't change, and neither did writes on glibc. The process took 10-25 MiB more memory after loading 200,000
//! documents with 8 indexes (`bench_indexes_large_table`: 165 to 185 MiB).

use std::alloc::{Layout, alloc, dealloc, realloc};
use std::ffi::{c_int, c_void};
use std::ptr::null_mut;

use rusqlite::ffi;

/// SQLite frees a block without saying how big it is, and asks for its size; Rust's allocator must be told. So each
/// block starts with its size, as in SQLite's own allocator (`mem1.c`) where `malloc_usable_size` isn't used.
const HEADER: usize = size_of::<u64>();
/// What SQLite asks of a block's address.
const ALIGN: usize = align_of::<u64>();

const _: () = assert!(HEADER == 8 && ALIGN <= 8 && HEADER.is_multiple_of(ALIGN));

/// The layout of a block of `size` bytes and its header. `None` if there is none that big (32-bit targets).
fn layout(size: usize) -> Option<Layout> {
    Layout::from_size_align(size.checked_add(HEADER)?, ALIGN).ok()
}

/// Write the header of the block at `base` (null if the allocation failed) and return the address SQLite gets.
///
/// # Safety
/// `base` is null, or from this module's `alloc`/`realloc` with `layout(size)`.
unsafe fn with_header(base: *mut u8, size: usize) -> *mut c_void {
    if base.is_null() {
        return null_mut(); // SQLITE_NOMEM
    }
    // SAFETY: the block starts with HEADER bytes, aligned for a u64.
    unsafe {
        base.cast::<u64>().write(size as u64);
        base.add(HEADER).cast()
    }
}

/// The block behind an address SQLite was given: its start and its size (without the header).
///
/// # Safety
/// `ptr` is from [`with_header`] and not freed.
unsafe fn block(ptr: *mut c_void) -> (*mut u8, usize) {
    // SAFETY: the header is right before `ptr`, in the same allocation.
    unsafe {
        let base = ptr.cast::<u8>().sub(HEADER);
        (base, base.cast::<u64>().read() as usize)
    }
}

unsafe extern "C" fn x_malloc(size: c_int) -> *mut c_void {
    #[cfg(test)]
    tests::ALLOCATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let Some((size, layout)) = usize::try_from(size).ok().and_then(|n| Some((n, layout(n)?))) else {
        return null_mut();
    };
    // SAFETY: the layout isn't empty (it has the header).
    unsafe { with_header(alloc(layout), size) }
}

unsafe extern "C" fn x_free(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }
    // SAFETY: SQLite frees what `x_malloc` or `x_realloc` gave it, once. The block was allocated with this layout.
    unsafe {
        let (base, size) = block(ptr);
        dealloc(base, Layout::from_size_align_unchecked(size + HEADER, ALIGN));
    }
}

unsafe extern "C" fn x_realloc(ptr: *mut c_void, size: c_int) -> *mut c_void {
    if ptr.is_null() {
        // SAFETY: as this function's.
        return unsafe { x_malloc(size) };
    }
    let Some((size, new)) = usize::try_from(size).ok().and_then(|n| Some((n, layout(n)?))) else {
        return null_mut();
    };
    // SAFETY: as in `x_free`; the new size is that of a valid layout with the same alignment. If it fails, the old
    // block stays as it was, which is what SQLite expects.
    unsafe {
        let (base, old) = block(ptr);
        with_header(realloc(base, Layout::from_size_align_unchecked(old + HEADER, ALIGN), new.size()), size)
    }
}

unsafe extern "C" fn x_size(ptr: *mut c_void) -> c_int {
    if ptr.is_null() {
        return 0;
    }
    // SAFETY: SQLite asks about live blocks. Their sizes came from a c_int.
    unsafe { block(ptr).1 as c_int }
}

/// The size a request is rounded up to.
unsafe extern "C" fn x_roundup(size: c_int) -> c_int {
    size.saturating_add(7) & !7
}

unsafe extern "C" fn x_init(_: *mut c_void) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_shutdown(_: *mut c_void) {}

/// Make SQLite allocate from Rust's global allocator. Returns false, and changes nothing, if SQLite is initialized
/// already (the app opened a connection of its own first).
pub(super) fn install() -> bool {
    let methods = ffi::sqlite3_mem_methods {
        xMalloc: Some(x_malloc),
        xFree: Some(x_free),
        xRealloc: Some(x_realloc),
        xSize: Some(x_size),
        xRoundup: Some(x_roundup),
        xInit: Some(x_init),
        xShutdown: Some(x_shutdown),
        pAppData: null_mut(),
    };
    // SAFETY: the variadic argument is the pointer SQLITE_CONFIG_MALLOC expects; SQLite copies what it points to. Once
    // initialized (blocks of the previous allocator may be live), SQLite refuses with SQLITE_MISUSE.
    unsafe { ffi::sqlite3_config(ffi::SQLITE_CONFIG_MALLOC, &raw const methods) == ffi::SQLITE_OK }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    pub(super) static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn blocks_keep_their_size_and_contents() {
        // SAFETY: the functions are used as SQLite uses them: live blocks only, each freed once.
        unsafe {
            let mut p = x_malloc(24).cast::<u8>();
            assert!(!p.is_null() && p.addr().is_multiple_of(8));
            assert_eq!(x_size(p.cast()), 24);
            for i in 0..24 {
                p.add(i).write(i as u8);
            }
            for size in [4096, 1 << 20, 100, 24] {
                p = x_realloc(p.cast(), size).cast();
                assert!(!p.is_null() && p.addr().is_multiple_of(8));
                assert_eq!(x_size(p.cast()), size);
                assert!((0..24).all(|i| p.add(i).read() == i as u8), "contents lost at {size} bytes");
            }
            x_free(p.cast());

            x_free(null_mut());
            assert_eq!(x_size(null_mut()), 0);
            assert!(x_malloc(-1).is_null());
            assert_eq!([x_roundup(1), x_roundup(8), x_roundup(9)], [8, 8, 16]);
            assert!(x_roundup(c_int::MAX) > 0);
        }
    }

    /// Opening a database puts the allocator to use. Where tests share a process (`cargo test`; nextest gives each its
    /// own), another may have opened a connection first: then SQLite keeps the allocator it has.
    #[test]
    fn sqlite_allocates_from_it() {
        let installed = install();
        let before = ALLOCATIONS.load(Ordering::Relaxed);
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (zeroblob(100000));").unwrap();
        let sum: i64 = conn.query_row("SELECT sum(length(v)) FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(sum, 100_000);
        if installed {
            assert!(ALLOCATIONS.load(Ordering::Relaxed) > before, "SQLite uses another allocator");
        }
    }
}
