---
name: upgrading-rxferrix
description: Upgrades this app to a newer RxFerrix version, applying the changelog's breaking changes one version after the other. Use when asked to upgrade, update or bump RxFerrix, the rxferrix crate or the @rxferrix packages.
---

# Upgrade RxFerrix

The Rust crate and the `@rxferrix/*` npm packages share one version number. Upgrade them together, to the same version.

1. **Note the version the app builds with now**, and check that the app is healthy before touching anything:

   ```sh
   cargo tree --depth 1 | grep 'rxferrix v'
   cargo test
   ```

   If the version is followed by a local path, the app uses a RxFerrix checkout rather than a release: ask before changing that.

2. **Pick the new version**: the one asked for, or the newest (`cargo search rxferrix --limit 1`).

3. **Change the version** of `rxferrix` in `Cargo.toml`, keeping its `features`, and run `cargo update -p rxferrix`. If there is a `web/package.json`, give every `@rxferrix/*` package in it the same version and run `bun install` in `web/`.

4. **Read the new version's documentation**, which is on disk once the new crate is downloaded. `rxferrix docs` prints the directory (`AGENTS.md` has a way without that command). Read:

   - `operations/upgrading.md`: supported jumps, and the one-way versions, after which an older binary can't open the data any more.
   - `CHANGELOG.md`: the section of every version after the old one, up to and including the new one. **Security** and **Changed: check these when upgrading** say what to do.

5. **Apply those sections from the oldest to the newest.** For each entry, search the app for the names it mentions (functions, types, options, error codes, client methods), in `src/`, `web/src/`, `Cargo.toml`, and the files the app is deployed with. Change what applies and skip the rest. Don't rely on the compiler alone: changed defaults and error codes still build.

6. **Verify**:

   ```sh
   cargo fmt
   cargo clippy --all-targets
   cargo test
   cargo run -- codegen          # with a web app: regenerates web/src/rxferrix
   cd web && bun run typecheck && bun run build
   ```

7. **Report** the old and new version, the entries that applied and what you changed for them, what changes in behavior, and what whoever deploys this must do: which first-start upgrade steps or one-way versions lie in between, and that they need a backup first (`operations/upgrading.md`, "Before every upgrade"). Don't open or migrate production data yourself.
