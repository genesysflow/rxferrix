//! The RxFerrix todo example backend.
//!
//! ```sh
//! cargo run -p todo-server -- serve --dev            # http://127.0.0.1:8090
//! cargo run -p todo-server -- functions              # list registered functions
//! ```
//!
//! When `examples/todo/web/dist` exists at build time (`cd examples/todo/web && bun run build`), the web app is
//! embedded in the binary and served at `/`, so one file is the whole app (see `scripts/release.sh`). Cargo only
//! notices a `dist/` created after the last build of this crate once one of its files changes: run
//! `touch examples/todo/server/src/main.rs` after building the web app for the first time.

mod app;
mod migrations;
#[cfg(test)]
mod tests;
mod todos;

/// The global allocator. The release binaries are built for musl, whose own malloc serializes the allocations of every
/// thread behind one lock: measured with rxferrix's `bench_network`, HTTP calls ran 2.5-4.7x slower on it.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> rxferrix::Result<()> {
    app::configure().run()
}
