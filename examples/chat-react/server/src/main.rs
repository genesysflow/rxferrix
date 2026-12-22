//! The RxFerrix chat example backend (a Slack-lite): channels, messages with attachments and reactions, unread
//! counts, typing indicators, search, `/remind`, and password / email-code / GitHub sign-in. Live message and member
//! counts come from aggregates; the Insights view runs SQL over the analytics copy (build with `--features olap`
//! and serve with `--olap`); the announcement banner is an environment variable (`ctx.env`).
//!
//! ```sh
//! cargo run -p chat-server -- serve --dev --http 127.0.0.1:8097 \
//!   --codegen-out examples/chat-react/web/src/rxferrix
//! ```

mod announcement;
mod app;
mod channels;
mod dev;
mod insights;
mod messages;
mod model;
mod profiles;
mod reactions;
mod typing;

#[cfg(test)]
mod tests;

/// The global allocator. The release binaries are built for musl, whose own malloc serializes the allocations of every
/// thread behind one lock: measured with rxferrix's `bench_network`, HTTP calls ran 2.5-4.7x slower on it.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> rxferrix::Result<()> {
    app::configure().run()
}
