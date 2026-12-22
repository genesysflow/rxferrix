//! The {{name}} backend.
//!
//! ```sh
//! cargo run -- serve --dev     # http://127.0.0.1:8090, dashboard at /_/
//! cargo run -- functions       # list the registered functions
//! cargo run -- --help
//! cargo test                   # the tests in src/tests.rs
//! ```

mod app;
mod tasks;
#[cfg(test)]
mod tests;

/// The global allocator. The release binaries are built for musl, whose own malloc serializes the allocations of every
/// thread behind one lock: measured with RxFerrix's `bench_network`, HTTP calls ran 2.5-4.7x slower on it.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> rxferrix::Result<()> {
    app::configure().run()
}
