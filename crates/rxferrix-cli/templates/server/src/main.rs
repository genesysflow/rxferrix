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

fn main() -> rxferrix::Result<()> {
    app::configure().run()
}
