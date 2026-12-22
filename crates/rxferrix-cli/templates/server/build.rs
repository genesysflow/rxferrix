//! Rebuild the binary when the web app's build output changes: `src/app.rs` embeds `web/dist` at compile time
//! (rust-embed), and Cargo doesn't otherwise know the binary depends on those files, so a fresh `bun run build`
//! wouldn't reach the next `cargo build`. Cargo checks every file under `web/dist` for changes.

fn main() {
    // A path that doesn't exist counts as changed on every build, so the binary would be rebuilt each time until the
    // web app is built: create the (empty) directory instead. The first build after that rebuilds once more, as the
    // directory is newer than the build; from then on only a change in `web/dist` does.
    let _ = std::fs::create_dir_all("web/dist");
    println!("cargo:rerun-if-changed=web/dist");
}
