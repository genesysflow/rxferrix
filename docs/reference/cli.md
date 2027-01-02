# Command line

There are two executables: the project generator and the app you build. Run app commands through Cargo during development or directly through the compiled binary in production.

## Create an app

```sh
cargo install rxferrix-cli
rxferrix new my-app
rxferrix new my-svelte-app --web svelte
rxferrix new my-backend --web none
```

| Option | Meaning |
| --- | --- |
| `--name NAME` | Set the Cargo package and binary name instead of using the directory name. |
| `--web react\|svelte\|none` | Select a frontend; defaults to React. |
| `--published` | Use crates.io and npm even if the generator was built from a local checkout. |
| `--rxferrix-path DIR` | Use another framework checkout; requires its client packages to be built and Bun available for packing. |

The target directory must be absent or empty. Names start with an ASCII letter and contain letters, digits, `-`, or `_`. `--published` and `--rxferrix-path` are mutually exclusive.

## Develop with rebuilds

From the directory containing your app's `Cargo.toml`:

```sh
rxferrix dev
rxferrix dev -- --http 127.0.0.1:9000 --dir dev_data
```

`rxferrix dev` builds the app and runs `cargo run -- serve --dev`. It watches the app's Rust sources and `Cargo.toml`, plus those of local crates the app builds with (workspace members and path dependencies). On a change it rebuilds; when the build succeeds, it stops the server (as Ctrl+C would) and starts the new version. The old server keeps serving while the new version compiles and after a failed build. Clients reconnect on their own, and every start regenerates the client API when a codegen directory is configured.

Only `.rs` files and `Cargo.toml` changes trigger rebuilds. Tests, benches, and examples are not watched.

| Option | Meaning |
| --- | --- |
| `-p`, `--package NAME` | Run this package of a workspace (`cargo run --package`). |
| `--bin NAME` | Run this binary of a package with several (`cargo run --bin`). |
| `--release` | Build with optimizations. |
| `-- SERVE_ARGS` | Pass further options to `serve --dev`. |

Apps from `rxferrix new` compile SQLite with some optimization in debug builds too, which makes tests and `rxferrix dev` faster. If your app was created before that, add this to its `Cargo.toml` (in a workspace, the one at its root):

```toml
[profile.dev.package.libsqlite3-sys]
opt-level = 1
```

It costs a few seconds, once per clean build.

## Read the documentation offline

```sh
rxferrix docs
```

This prints the directory with the documentation of the RxFerrix version your app builds with. The `rxferrix` crate contains these pages as Markdown, so they match your `Cargo.lock` rather than the newest release. Start with the `README.md` there. Versions up to 0.24.0 don't contain them.

The `AGENTS.md` of a generated app sends coding agents to the same directory.

## Share compiled dependencies between apps

Each app compiles RxFerrix and its dependencies into its own `target/` directory. If you have several apps, or several Git worktrees of one, they can share that work. Add this to each app's `.cargo/config.toml` (or once to `~/.cargo/config.toml`, for every Cargo project):

```toml
[build]
build-dir = "{cargo-cache-home}/build/rxferrix"
```

An app built after another one with the same versions and features then compiles only its own code. The finished binary still goes to the app's `target/`. In return, a plain `cargo clean` in one app deletes the shared directory for all of them (`cargo clean --workspace` removes only that app's part), and builds that run at the same time may wait for each other.

## Run your app

From the directory containing your app's `Cargo.toml`:

```sh
cargo run -- serve --dev
cargo run -- functions
cargo run -- codegen --out web/src/rxferrix
cargo run -- --help
cargo run -- serve --help
```

For a compiled app, replace `cargo run --` with its path, such as `./target/release/my-app`.

| Command | Purpose | Can run beside a running server? |
| --- | --- | --- |
| `serve` | Open the data directory and serve the app. | Use `--takeover` to replace the active server. |
| `functions` | List registered functions and signatures. | Yes. |
| `codegen --out DIR` | Generate TypeScript references and types. | Yes. |
| `check --dir DIR` | Open a temporary copy with the new code and validate it. | Yes. |
| `backup --dir DIR` | Create a consistent archive. | Yes. |
| `export --dir DIR` | Export a consistent snapshot. | Yes. |
| `restore --dir DIR ARCHIVE` | Validate and restore an archive. | No. |
| `import --dir DIR PATH` | Import JSONL or CSV. | No. |
| `migrate --dir DIR` | Run pending migrations. | No; use the dashboard or `serve --migrate` while serving. |
| `migrate status --dir DIR` | Show migration progress offline. | No; use the dashboard while serving. |
| `env list`, `env set NAME [VALUE]`, `env unset NAME` | Manage app variables offline. | No; use the dashboard while serving. |
| `key replace --dir DIR` | [Replace the server key](/operations/server-key) of the only server. | Yes; restart it afterwards. |
| `key new\|use\|finish --dir DIR` | The same for several servers, step by step. `--print` prints the new file and changes nothing. | Yes; restart them one after another. |
| `key status --dir DIR` | Which key is in use, and whether it is being replaced. | Yes. |
| `servers list --dir DIR` | Show [several servers](/operations/several-servers#add-or-remove-servers) and how they are. | Yes; it asks them. |
| `servers remove NAME --dir DIR` | Take one of them away. `--cancel` has it stay. | Yes; the others go on. |
| `servers begin --dir DIR` | Have [several servers](/operations/several-servers#when-most-of-them-are-lost) go on with this one's database. Without `--yes`, only show its last commit. | No; stop them first. |
| `admin create EMAIL` | Create a dashboard administrator. | No; a running server prints a setup link for the first one. |
| `admin reset-password EMAIL` | Reset an administrator's password. | No; stop the server first. |
| `admin disable-2fa EMAIL` | Remove a lost administrator second factor. | No; stop the server first. |
| `health [URL]` | Exit successfully when the health endpoint responds. The URL defaults to `RXFERRIX_HEALTH_URL`, then `http://127.0.0.1:8090/api/health`. | Yes. |

Run a command's `--help` for its full options. Always pass the same `--dir` used by `serve`; otherwise commands use `fx_data` relative to their working directory.

## Common server options

| Option | Default or behavior |
| --- | --- |
| `--dir DIR` | `fx_data` |
| `--http ADDRESS` | `127.0.0.1:8090` |
| `--dev` | Detailed client errors and development-only functions. |
| `--codegen-out DIR` | With `--dev`, generate the API at startup; otherwise use `RXFERRIX_CODEGEN_OUT` if set. |
| `--public-url URL` | Public backend URL for links and OAuth callbacks. |
| `--auth-redirect-url URL` | Allowed frontend auth return URL; repeatable. |
| `--migrate` | Run pending migrations in the background after startup. |
| `--takeover[=require\|auto]` | Replace the server using the same data directory. `auto` starts as usual if there is none, and does nothing with `--servers`, `--join`, or `--follow`. |
| `--lock-wait 2m` | Wait for another server to let go of the data directory (default: fail at once). |
| `--fsync-commits[=false]` | Wait for disk durability before acknowledging commits (default on; `=false` turns it off). |
| `--metrics` | Expose Prometheus metrics at `/metrics`. |
| `--backup-every 6h` | Enable scheduled backups. |
| `--replicate-to LOCATION` | Enable continuous replication. |
| `--followers ADDRESS` | Let [followers](/operations/followers) connect to this address. |
| `--follow HOST:PORT` | Be a [follower](/operations/followers) of the server with that `--followers` address. |
| `--follow-stale-after 60s` | With `--follow`: when `/api/health` starts to answer 503 (`0s`: never). |
| `--follower-grace 1h`, `--follower-max-pending 1GB` | How long, and how much, changes are kept for a follower or another of the `--servers` that is away. Past it, that one gets a new copy. |
| `--servers a=HOST:PORT,b=HOST:PORT,c=HOST:PORT` | Be one of [several servers](/operations/several-servers) that elect their primary. A server that isn't in the list joins them, if it has a `--server-address`. |
| `--join HOST:PORT` | Be [one more](/operations/several-servers#add-or-remove-servers) of those servers, while they run. Needs `--server-name` and `--server-address`. |
| `--server-name NAME` | With `--servers`: which of them this one is. With `--join`: its name, which no other has. |
| `--server-address HOST:PORT` | Where the other servers reach this one, if not where `--servers` says. |
| `--server-group GROUP`, `--server-max-orgs N` | With a [database per organization](/guide/organizations#several-servers): the group this server is in, and the most organizations it gets. |
| `--primary-after 5s` | With `--servers`: how long the primary may be silent before another is elected. |
| `--olap` | Enable the analytics copy; also requires the `olap` Cargo feature. |
| `--olap-memory 2GB`, `--olap-threads N`, `--olap-temp-limit 4GB` | DuckDB's memory, threads, and disk spill cap (defaults: a quarter of the memory, half the cores, 4 GB). |

`codegen` defaults to `RXFERRIX_CODEGEN_OUT`, then `rxferrix-generated`. `serve --dev` generates only when `--codegen-out` or `RXFERRIX_CODEGEN_OUT` supplies a directory. Generated web projects set that variable in `.cargo/config.toml`.

Storage, TLS, proxy, timeout, cache, and retention options are documented in the relevant [guides](/guide/functions) and [operations pages](/operations/deploying). `serve --help` is the complete flag list for the version you built.
