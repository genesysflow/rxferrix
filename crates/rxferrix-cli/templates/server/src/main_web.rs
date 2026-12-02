//! The {{name}} backend.
//!
//! ```sh
//! cargo run -- serve --dev     # http://127.0.0.1:8090, dashboard at /_/; writes web/src/rxferrix
//! cargo run -- functions       # list the registered functions
//! cargo run -- --help
//! cargo test                   # the tests in src/tests.rs
//! ```
//!
//! When `web/dist` exists at build time (`cd web && bun run build`), the web app is embedded in the binary and served
//! at `/`, so one file is the whole app. Cargo only notices a `dist/` created after the last build once a file of this
//! crate changes: run `touch src/main.rs` after building the web app for the first time.

mod app;
mod tasks;
#[cfg(test)]
mod tests;

fn main() -> rxferrix::Result<()> {
    app::configure().run()
}
