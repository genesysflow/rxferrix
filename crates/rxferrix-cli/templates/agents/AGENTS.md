# {{name}}

A RxFerrix app: a Rust backend whose queries clients subscribe to{{web_blurb}}. Tables and functions are Rust code in `src/`; SQLite, auth, file storage, scheduled jobs and the admin dashboard run inside the app's own binary.

## Read the documentation first

RxFerrix changes between versions, and its API isn't Axum's, Convex's or another framework's. Don't guess it. The documentation of the version this app builds with is on disk:

```sh
rxferrix docs    # prints the directory; start with its README.md
```

Without the `rxferrix` command (`cargo install rxferrix-cli`), it is the `docs` directory beside the file this prints:

```sh
cargo metadata --format-version 1 | grep -oE '[^"]*/rxferrix(-[0-9][^/"]*)?/Cargo\.toml' | head -n 1
```

Read the guide for what you are about to change (`guide/functions.md`, `guide/auth.md`, `guide/testing.md`, ...) before writing code, and `guide/things-to-know.md` once. Search `CONTRACT.md` for exact signatures.

## Layout

- `src/main.rs`: declares the modules. A new module needs its `mod name;` here; its tables and functions then register themselves.
- `src/app.rs`: the app's configuration (auth, crons, workpools), for `serve` and for tests alike.
- `src/tasks.rs`: the starter's table and functions. Keep a table and the functions that work on it in one module.
- `src/tests.rs`: tests, each with a fresh app.
- `.cargo/config.toml`: build flags SQLite needs. Keep it.
- `fx_data/`: the local database. Not in Git; don't delete or edit it unless asked.
{{web_layout}}
## Commands

```sh
cargo test                 # after every backend change
cargo clippy --all-targets
cargo fmt
cargo run -- functions     # every registered function with its TypeScript signature
rxferrix dev               # builds, serves http://127.0.0.1:8090, and rebuilds on changes; doesn't return
{{web_commands}}```

Commands that open `fx_data/` for writing (`migrate`, `import`, `env set`) need the server to be stopped.

## Backend rules

- **Queries only read, and give the same result for the same data.** No network, system time or randomness in them; use `ctx.now()`. Mutations write, in one transaction. Network calls go in actions, which reach the database through `ctx.run_query` and `ctx.run_mutation`.
- **Anyone can call a public function with any arguments.** Check access in each one: take `SignedIn(user): SignedIn`, then check that this user may use this document. A valid `Id` proves nothing. Functions for the server's own use are `#[internal_query]`, `#[internal_mutation]` or `#[internal_action]`.
- **Scheduled jobs, crons and workflow steps have no signed-in user.** Pass the user's ID as an argument.
- **Read through an index, and bound the result.** Declare `#[index(...)]` and use `.by(...)`; `.filter(...)` still reads the whole range. End with `.take(n)`, `.first()` or `.paginate(...)`; `.collect()` only where the range is small by design.
- **Check arguments with `#[validate(...)]`.** Return expected failures as user errors (`ensure_user!`, `bail_user!`, `.or_user(...)`) with a stable code; clients see any other error only as "Server Error".
- **A changed table must still fit the stored documents.** Make a new field an `Option`, give it a serde default, or write a `#[migration]` (`guide/migrations.md`).
- **There is no unique index.** Look for an existing document and insert in the same mutation; mutations run one at a time.
{{web_rules}}
## Tests

Use `#[rxferrix::test]` with `t.query::<module::f>(args)`, `t.mutation::<module::f>(args)` and `t.as_user(id)`. For each function, test that it works, that invalid input fails (`.assert_user_error("code")`), and that a signed-out caller and another user are refused. Move time with `t.advance_time(...)`; don't sleep.

## Upgrading RxFerrix

Follow `.agents/skills/upgrading-rxferrix/SKILL.md`.
