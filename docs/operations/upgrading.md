# Upgrade RxFerrix

RxFerrix is at 0.x: a new minor version (0.28 → 0.29) may change the Rust API, the generated TypeScript, or the format of the data directory. This page says which upgrades are supported, which ones can't be undone, and how to go back.

## Before every upgrade

1. Read the [changelog](https://github.com/genesysflow/rxferrix/blob/master/CHANGELOG.md) of every version between yours and the new one, above all each **Changed: check these when upgrading** section. It lists what your code, your configuration and the first start of the new version need.
2. Take a backup with the binary you are running now, server key included:

   ```sh
   ./my-app backup --dir /var/lib/my-app --with-aux --with-files --include-secret --out ./pre-upgrade.tar.zst
   ```

   Keep it until you are sure you won't go back. It is the only way back from a [one-way version](#one-way-versions). Leave out `--with-files` if your files are in S3.
3. Run the new binary's `check` against the data directory: it opens a temporary copy with the new code and runs the same upgrade steps as the first start, while the old server keeps serving.

   ```sh
   ./my-app-new check --dir /var/lib/my-app
   ```

4. Update the Rust crate and the `@rxferrix/*` packages together, to the same version (see [Client and server versions](#client-and-server-versions)).

If you work with a coding agent, ask it to upgrade RxFerrix: apps from `rxferrix new` contain a skill (`.agents/skills/upgrading-rxferrix`) that goes through the changelog of each version in between. Take the backup and run `check` yourself.

## Supported version jumps

- **Any patch release** (0.29.0 → 0.29.1) is a drop-in replacement: no API or data format changes. Going back to an earlier patch release of the same minor works too.
- **Any later minor, directly.** A release opens a data directory written by any earlier release since 0.8.0 and upgrades it on its first start, running every upgrade step since then in order. You don't need to install the versions in between, but you do need to read their changelog entries: the code changes they ask for add up.
- **From before 0.8.0**: not covered here; the changes of those releases are only in the git history. Upgrade a copy of the data directory first.

The upgrade steps are tested against data directories rewritten to the old layouts, not against directories written by each old release. That is one more reason for the `check` run and the backup above.

## One-way versions

From these versions on, an earlier version can't open the data directory any more. To go back past one of them, restore a backup taken before the upgrade.

| Version | What changes on the first start | What an earlier version does |
| --- | --- | --- |
| 0.21.0 | Indexes and aggregates with a `DateTime` field are re-keyed: index key encoding v4. | Refuses to start: "written with index key encoding v4, newer than this binary's v3". |
| 0.23.0 | `documents` and `index_entries` are rebuilt as rowid tables (the first start takes time and disk space; see the changelog). | Can't use the rebuilt tables. |

Upgrades that change the data but leave it readable by earlier versions are not listed here (for example 0.23.0's rebuild of `_job_history` in `aux.db`, or 0.20.0's new columns in `aux.db`). Going back over 0.25.0 is possible unless a table has a map with integer keys or a `u128` / `i128` field: 0.24 refused to store such documents, and can't read them. Going back over 0.16.0 loses the last ten minutes of recorded mutation responses: a mutation resent across the downgrade can run twice.

## Go back to an earlier version

Over a version that isn't one-way, stop the new server and start the old binary on the same data directory.

If you have [replaced the server key](/operations/server-key) since the upgrade, 0.28 and older don't start: they can't read the new `auth_secret.key`. Go back as over a one-way version, with a backup from before that was made with `--include-secret`, into an empty data directory.

Over a one-way version, restore the pre-upgrade backup with the old binary:

```sh
# stop the new server first
./my-app-old restore --dir /var/lib/my-app ./pre-upgrade.tar.zst
./my-app-old serve --dir /var/lib/my-app
```

Everything written since the upgrade is lost: documents, uploads to local storage, users and sessions. `restore` keeps the files it replaces in `pre-restore-<time>/`, so the upgraded database stays available to export from. See [Backups and restores](/operations/backups) for the restore options.

## Client and server versions

The server doesn't check the client's version. `@rxferrix/client` sends its version in the `Connect` message (`clientVersion`), and the server ignores it. What both sides must agree on is:

- **The wire protocol**, version 1 ([wire protocol](/PROTOCOL)). Additions that old clients wouldn't understand are negotiated: a client lists the optional features it supports in `Connect` (`features`, currently `"diffs"` and `"hashes"`), and the server only uses those. The server ignores fields it doesn't know in client messages. A client message `type` it doesn't know closes the connection with `FatalError`; the client logs and ignores a server message type it doesn't know.
- **Your app's functions and types.** The generated `api.ts` and `dataModel.ts` describe the server they were generated from. A browser tab still running the previous frontend talks to the new server: renamed or removed functions, and changed argument or return types, fail there until the page reloads.
- **The HTTP endpoints** that `@rxferrix/client` uses for auth and file storage, which can change in a minor version like the rest of the API (the changelog says when).

So deploy a matching pair: the server and the frontend built against the same `@rxferrix/*` version, which is the server's version. Some releases need it: since 0.24.0, the client refuses OAuth sign-ins from an older server, which doesn't return the state it checks (`rxferrix_state`); the changelog says so under **Changed: check these when upgrading** when that happens. A frontend embedded in the binary (`embed_static`) can't drift from it. Clients from the previous minor version usually keep working until they reload, but that is not a promise.

## Version policy

Until 1.0:

- **Breaking changes only in minor versions** (0.x.0). Each one is in the changelog under **Changed: check these when upgrading**, with what to do.
- **Patch versions** (0.x.y) fix bugs, add nothing that breaks, and never change the data format.
- **Security fixes are also released as a patch of the latest minor version**, so getting one doesn't require taking a release's breaking changes. A security fix may itself have to break something; the changelog then says so under **Security**.
- **Breaking changes are batched**: fewer minor versions, each with more in it, rather than a breaking release for every change.
- **A data format change that an earlier version can't read** is called out in the changelog, and added to [One-way versions](#one-way-versions) above.
- **What counts as the API**: for the `rxferrix` crate, what its documentation (`cargo doc`) shows. Items marked `#[doc(hidden)]` (the macros' support code and the internal modules) can change in any release, and `#[non_exhaustive]` enums and structs can gain variants and fields in a patch. CI compares every release with the previous one using `cargo-semver-checks`. The [Rust contract](/CONTRACT) ("Stability") has the details.

The three crates (`rxferrix`, `rxferrix-macros`, `rxferrix-cli`) and the three npm packages (`@rxferrix/client`, `@rxferrix/react`, `@rxferrix/svelte`) share one version number. Depend on `rxferrix = "0.29"` (Cargo's caret: patches of 0.29, not 0.30) and `"@rxferrix/client": "~0.29.0"` or `^0.29.0` (npm's caret behaves the same way for 0.x).
