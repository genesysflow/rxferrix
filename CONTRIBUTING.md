# Contributing to RxFerrix

Run the commands on this page from the framework repository root unless a step names another directory. For building an app with the framework, start with [Get started](docs/getting-started.md).

## Prepare a checkout

Install Rust and Bun, then build the client packages before running a web example or generating an app from the checkout:

```sh
bun install
bun run build
cargo install --path crates/rxferrix-cli
```

A generator built from this checkout defaults to the local Rust crate and packs the built client packages into the new app's `web/vendor` directory. Rebuild and regenerate those dependencies when testing framework package changes. Use `--published` to test registry packages or `--rxferrix-path DIR` to select another checkout.

The [todo](examples/todo/README.md) and [chat](examples/chat-react/README.md) READMEs include run commands. See the [design](docs/DESIGN.md), [Rust contract](docs/CONTRACT.md), and [protocol](docs/PROTOCOL.md) before changing runtime behavior or macro output.

## Repository layout

| Path | What |
|---|---|
| `crates/rxferrix` | The runtime: storage, query engine, reactivity, server, CLI, codegen, test helpers. |
| `crates/rxferrix-macros` | The `#[table]`, `#[query]`, `#[mutation]`, `#[action]`, `#[migration]`, … macros. |
| `crates/rxferrix-cli` | The `rxferrix` command (`new`, `dev`, `docs`) and the templates of new apps. |
| `packages/client` | `@rxferrix/client`: the TypeScript client (sync, optimistic updates, reconnects). |
| `packages/react`, `packages/svelte` | `@rxferrix/react` and `@rxferrix/svelte` bindings. |
| `packages/dashboard` | The admin dashboard (Svelte), embedded in the binary at `/_/`. |
| `examples/` | The todo and chat apps. |
| `deploy/` | systemd, Docker Compose and Kubernetes files. |
| `docs/` | The documentation site (VitePress): guide, operations, [API contract](docs/CONTRACT.md), [protocol](docs/PROTOCOL.md), [design](docs/DESIGN.md). |

## Development

```sh
cargo fmt --all --check                       # formatting (rustfmt); `cargo fmt --all` fixes it
cargo test --workspace                        # Rust tests: unit, property, reactivity model, WebSocket e2e
bun run typecheck && bun run test             # TypeScript packages, dashboard included
```

CI runs its checks through [`scripts/ci.sh`](scripts/ci.sh), and so can you. Each step runs exactly what CI runs:

```sh
scripts/ci.sh ci              # the gates job without its browser suites: everything below
scripts/ci.sh ci-olap         # clippy and tests with `olap,chrono,uuid` (builds DuckDB: minutes on a clean build)
CHROMIUM=$(which chromium) scripts/ci.sh e2e   # the browser suites (dashboard, todo, chat)
scripts/ci.sh semver          # the public API against the latest release (cargo-semver-checks; needs the network)
scripts/ci.sh                 # every step, one at a time: fmt, test, clippy, macros, ts, new, ...
```

`scripts/ci.sh test` runs the tests with [cargo-nextest](https://nexte.st) when it is installed (`cargo install
cargo-nextest`), as CI does: each test runs in its own process, and one that hangs is killed after five minutes
([`.config/nextest.toml`](.config/nextest.toml)). It then runs the doctests, which nextest doesn't. Without nextest
it falls back to `cargo test`. The `ts` step type-checks generated TypeScript, and `new` builds complete apps from
`rxferrix new`.

Slower checks run every night ([`nightly.yml`](.github/workflows/nightly.yml)): the rollout tests below, each feature
of `rxferrix` on its own (`cargo hack check --each-feature -p rxferrix`), coverage, and the documentation's Rust
snippets (`bun scripts/check-doc-snippets.ts`; `--list` shows which blocks it checks, and the script's header
explains how to mark a block to skip or give it context).

For the dashboard browser suite, build `todo-server`, then run `bun e2e/dashboard.ts` inside `packages/dashboard`. For todo browser suites, follow their server requirements and run from the example web directory:

```sh
cd examples/todo/web
bun e2e/two-tabs.ts
bun e2e/reconnect.ts ../../../target/debug/todo-server <data-dir>
```

`two-tabs.ts` requires backend and Vite servers already running. `reconnect.ts` requires Vite but manages the backend itself. The chat suite starts both its servers; see its [README](examples/chat-react/README.md#run-tests).

Takeover tests run from the framework root after building the todo binary:

```sh
bun scripts/takeover-e2e.ts
bun scripts/docker-rollout-e2e.ts
bun scripts/k3s-rollout-e2e.ts
```

The latter two require Docker and the example image. For longer protocol fuzzing, use `FUZZ_SCALE=20 cargo test --release -p rxferrix --test it fuzz`.

Benchmarks: `scripts/bench.sh` runs every `bench_*` test in release mode, one at a time (`scripts/bench.sh
bench_network` runs some; tunables are documented in each benchmark). `TARGET=x86_64-unknown-linux-musl
scripts/bench.sh` builds them for musl like `scripts/release.sh`, so they measure what the release binaries run.
The `bench_network` ones go through real sockets: HTTP calls anonymous and signed in, WebSocket fan-out of many
queries per connection, and a socket that stops reading.

The dashboard's built files are committed, so `cargo build` needs no JavaScript toolchain. After changing
`packages/dashboard` or the client packages, run `bun run build:dashboard` and commit `crates/rxferrix/dashboard-dist`
(`cargo test` fails while it is out of date). `cd packages/dashboard && bun run dev` serves it on :5174 for UI work.

The documentation site lives in `docs/` (VitePress): `bun run docs:dev` serves it with live reload, and
`bun run docs:build` builds it. A push to `master` that changes `docs/` publishes it to GitHub Pages
([`.github/workflows/docs.yml`](.github/workflows/docs.yml)).

The `rxferrix` crate contains the documentation too, for `rxferrix docs`: `crates/rxferrix/docs` holds symbolic links to
`docs/` and the changelog, which Cargo packages as files, and an index of its own (`README.md`). List a new page in that
index; a new directory or top-level page of `docs/` also needs a link (`cargo test -p rxferrix-cli` fails until then).
On Windows, a checkout without symbolic links has no such directory; released crates do.

## Toolchain versions

- The crates' minimum Rust version is `rust-version` in the root `Cargo.toml`. CI's `msrv` job builds the published crates with exactly that version; raise it there when the code starts to need a newer one. With it declared, `cargo update` prefers dependency versions that still build with that Rust, so a dependency's fix that needs a newer one is held back until the minimum is raised.
- CI and the Docker image build with the Rust in `mise.toml` and the Bun in `.bun-version`; the `Dockerfile` repeats both as defaults, and CI fails when they differ. Change them together.
- A pull request that changes behaviour adds a line to `Unreleased` in [CHANGELOG.md](CHANGELOG.md). Under **Changed: check these when upgrading**, name what to search an app for (the function, option or error code) and what to put in its place: people and coding agents upgrade by it. Report security problems as [SECURITY.md](SECURITY.md) describes.
- CI runs on Linux, plus the library's unit tests on macOS and `cargo check` on Windows. Code for Unix only (file
  modes, `serve --takeover`) goes behind `#[cfg(unix)]` with a fallback that compiles elsewhere.
- Participation in the project follows the [code of conduct](CODE_OF_CONDUCT.md).

## Releasing

The three crates and three npm packages share one version. Choose the next version, rename the `Unreleased` section of [CHANGELOG.md](CHANGELOG.md) to it with the date (and start a new, empty `Unreleased`), update the manifests, then commit and tag it. For example:

```sh
bun scripts/version.ts 0.10.0          # Cargo.toml, package.json files, CLIENT_VERSION, lockfiles, dashboard build
git commit -am "Version 0.10.0" && git tag v0.10.0 && git push origin master v0.10.0
```

Once the tag's CI run passes its gates, it publishes the crates to crates.io and the packages to npm (with
provenance), creates the GitHub release with the static binaries (x86_64 and aarch64), and pushes the Docker image
(amd64 and arm64). The release's notes are the version's section of CHANGELOG.md
(`scripts/release-notes.sh 0.10.0` prints them), followed by GitHub's list of merged pull requests; the gates fail on
a tag whose version has no section.

Versions follow the policy in [Upgrading](docs/operations/upgrading.md#version-policy): breaking changes only in
minor versions, batched; a security fix also as a patch of the latest minor version (branch from its tag, fix,
`bun scripts/version.ts 0.10.1`, tag). A version after which earlier ones can't read the data directory goes into
that page's "One-way versions" table. A version with a
suffix (`0.10.0-rc.1`) goes to npm under the `next` tag. A version already published is skipped, so a run that
failed halfway can be rerun.

Publishing uses trusted publishing: no registry token is stored in the repository. Each crate and package names
this repository's `release.yml` as its trusted publisher, once:

- crates.io: for `rxferrix-macros`, `rxferrix` and `rxferrix-cli`, Settings → Trusted Publishing → Add: GitHub,
  owner `genesysflow`, repository `rxferrix`, workflow `release.yml`, no environment.
- npm: for `@rxferrix/client`, `@rxferrix/react` and `@rxferrix/svelte`, Settings → Trusted Publisher → GitHub
  Actions: organization or user `genesysflow`, repository `rxferrix`, workflow file `release.yml`, no environment.
