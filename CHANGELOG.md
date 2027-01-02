# Changelog

Notable changes to RxFerrix, newest first. Versions before 0.8.0 are in the git history. Numbers in parentheses are pull requests.

## Unreleased

## 0.29.0 - 2027-01-02

### Added

- **Read-only followers:** servers on other machines that answer queries and live subscriptions from their own copy of the data, for apps whose subscriptions need more CPU than one machine has. Start the main server with `serve --followers 0.0.0.0:8091` and others with `serve --follow main:8091`. A follower copies the database, then gets every commit as it happens; it sends its clients' mutations and actions to the main server and answers once it has their commits, so clients read their own writes there. The connection between the servers is encrypted, and only servers with the same `auth_secret.key` get anything. Clients can use any server for everything: signing in, uploads, files, and the dashboard's API are passed on to the main server too. [Guide](docs/operations/followers.md).
- **Several servers that elect their primary:** three or more servers (`serve --servers a=..,b=..,c=.. --server-name a`), each with a copy of the database and of the stored files. When the primary is gone, another one takes its place within seconds, with every write that was answered: a write is answered once more than half of them have it on disk. A primary that is cut off answers nothing that may be old by then, and stops the scheduled actions it was running, which the next one runs again if they have retries left. Each server can answer every request; backups are restored on all of them; `servers begin` goes on with what is left when most of them lost their disks. Servers join (`serve --join`) and leave (`servers remove`) while the others go on: none of them has to restart, and no write is lost. [Guide](docs/operations/several-servers.md).
- **A database per organization:** each customer's data in a database of its own (`RxFerrix::orgs`, `#[query(org)]`, `ctx.orgs`), with its own files, jobs, logs and backups. Several servers share the organizations and so the writes. They move between servers while they are used, by themselves when a server is busy (`OrgsConfig::balance`), to servers with few others for those who pay for it (`ctx.orgs.set_group`), and to a server with a copy when theirs fails (`OrgsConfig::failover`). [Guide](docs/guide/organizations.md).
- **Servers on the dashboard:** add one, with the command to run, and have one leave. With several servers, any of them can be asked (`/api/admin/servers`).
- **Several servers on Kubernetes:** [`deploy/k8s-servers`](deploy/k8s-servers/rxferrix.yaml), scaled with `kubectl scale`. A server that isn't in `--servers` and has a `--server-address` joins those that are, so all can have the same command line. `--takeover=auto`, which images set, does nothing for them and for followers.
- **Replace the server key** (`auth_secret.key`) when someone else may have it, without signing anyone out or losing stored secrets: `key replace` for one server, and `key new`, `key use` and `key finish` for several, which go on meanwhile. The old key is of no use after that. Restoring an older backup doesn't bring it back. 0.28 and older can't read the new file and don't start with it: to be able to go back, make a backup with `--include-secret` first. Also in the dashboard, under **Settings → Server key**: several servers restart one after another by themselves once you have copied one file. [Guide](docs/operations/server-key.md).
- [A guide to scaling an app](docs/operations/scaling.md).
- How long, and how much, changes are kept for a follower that is away: `--follower-grace` and `--follower-max-pending`.
- `Database::replay_batch` and `replay_batch_checked`: replay consecutive journal entries in one transaction, each keeping its own ts and time.

### Changed: check these when upgrading

- **A `patch` or `replace` that leaves the document as it is writes nothing:** the queries that read it don't run again for it, and the commit gets no new timestamp. It is still validated. An app that did this to make a query run again must change a field.
- **`RestartHandle` and `SchedulerState` are no longer `UnwindSafe`** (nor `RestartHandle` `RefUnwindSafe`). Code that takes one into `std::panic::catch_unwind` doesn't compile any more: wrap the closure in `std::panic::AssertUnwindSafe`.

### Changed

- The warning that others can read `auth_secret.key` no longer counts the file's group: a Kubernetes secret is readable by the group that the server runs as. Files that everyone can read are still reported.
- A scheduled mutation that fails is recorded as failed a moment later than before: due jobs that were queued behind it may run first. So may they when a commit that jobs shared fails (a full disk): each of these runs again by itself, up to three times in all. Jobs still run one at a time and in order, and see what the ones before them wrote.
- A mutation that catches an error of the database itself in the middle of a write (a full disk, an I/O error) can no longer commit the rest of what it wrote. Errors of validation, and an id that exists, can be caught as before.
- A scheduled action that still runs when a server that is stopping has waited 5 seconds for it is told so (`ctx.is_canceled()` becomes true, `ctx.canceled()` resolves), and aborted a second later if the process still runs then. As before, it runs again if it has retries left.
- A cleanup of old jobs that fails at startup is logged and tried again later, instead of failing the start.
- The app's frontend: `Accept-Encoding: gzip;q=0, *` no longer gets gzip. The dashboard's files have `ETag`s, so a browser that has them gets a 304.

### Performance

- **Point-in-time restores and zero-downtime takeovers replay commits in batches** instead of one transaction each. Restoring 100,000 small commits from a local directory took 4 to 17 seconds on a laptop's disk and now takes 1.4 (without the final check of the restored database). A takeover keeps up with a server under heavy writes (1,024 clients inserting without a pause), where it used to run into its 30-second limit for catching up and then pause writes for longer.
- **Writes that wait for the disk share commits better.** Callers that write again as soon as they are answered (loops in actions, jobs, sockets) used to be split over two commits, each waiting for both. A batch now stays open for a moment, at most a quarter of the time a commit takes, if it is smaller than the last two were. With 1.2 ms per sync, 16 writers in a loop went from 7,400 to 9,400 mutations a second, and 2 from 750 to 1,450: one of them could wait 86 ms for the other. Mutations that arrive one by one at random times take as long as before (p99 about 5% longer from 3,000 a second).
- **Cheaper document writes.** Mutations that insert 10 documents run 47% faster where the disk isn't the limit, and those that write one 10% to 13%.
- **Queries that return lists run 7% to 10% faster**, as documents are decoded without being copied out of the database first.
- **Changes of long lists reach live queries sooner:** 6.1 instead of 6.9 ms with 1,000 sockets watching 10 lists of 500 documents.
- **Scheduled mutations share commits.** Each used to wait for the disk before the next one started. On a laptop's disk, 1,500 due jobs ran at 580 a second and now run at 9,500. While they run, other writes wait a little longer (p50 5.9 instead of 3.9 ms), for a twentieth of the time.
- **Reads don't wait for writes' disk syncs:** commits that take 0.2 ms or more happen on a thread of their own, so the server goes on reading requests meanwhile. Next to 300 writes a second with 1.5 ms per sync, queries took 1.3 ms at p90 and now take 0.5 (p99 2.4 and 0.9). Mutations in a loop run 2% to 4% slower for it on a disk as steady as that.
- **Servers start and organizations open without reading the system's CA certificates** unless an identity provider is configured: a server answers 7 ms sooner (24 instead of 31), and an organization that was closed opens in 8 instead of 14 ms.
- **An open organization takes 1 MB less memory** (3.2 instead of 4.2 MB for a small one).
- After a `--takeover`, a few of many clients (up to 50 of 1,000) connected again a second later than the others, as only 128 connections could wait for the new server.
- HTTP calls do a little less work, and in `--dev`, functions that return many numbers or strings are checked for integers past 2^53 much faster.
- **Live queries that only check that someone is signed in run once for all signed-in users**, not once per user: those with an unused `SignedIn` parameter (`_: SignedIn`, `_user: SignedIn`) or that start with `ctx.auth.require_user()?;`. Queries that read who the user is are kept apart as before. With 500 users watching 10 such queries over 100 documents, a change reached them in 0.8 ms instead of 21 or more, and 20 changes a second took 0.1 instead of 7 cores.
- **Reconnecting after a deploy takes fewer query runs.** When many sessions start the same query at once, the first result answers everyone it is valid for, instead of each session running it. 500 sessions that subscribe at once to a query of 20 ms are all answered after 23 ms instead of 1.3 s.
- **A client that connects again isn't sent results that haven't changed**, after a deploy or when a device wakes up: it says which ones it still has, by a short hash that the server sends along with results of 256 bytes and more. When 1,000 sessions with ten lists of 100 documents each connect again after a restart and nothing changed, they are sent 0.8 instead of 98 MiB, and the server uses 75 instead of 173 MiB of memory at its peak. The queries still run, and a result that did change is sent as before. Updates carry 27 more bytes.
- **"Load more" downloads each page once instead of twice** (`usePaginatedQuery`, `client.paginatedQuery`). To keep a loaded page in place, the client subscribes to it a second time with a fixed end; it now says that it has the page already. Scrolling through 500 messages in pages of 50 downloads 95 instead of 176 KB.
- **A subscribed `.count()` no longer reruns when a document in its range is edited**, only when one enters, leaves or moves within the range. The same for `.scan_keys()`. A count with a `.filter()` still reruns on edits. Editing documents while 500 clients watch five counts of 20,000 takes 40% less CPU. The bookkeeping for it may make queries that return lists about 1% slower.
- A mutation that gets a document and then patches, replaces or deletes it reads it from the database once instead of twice. Transfers between two accounts (`bench_transfer`, in memory) run about 10% faster.
- **The app's frontend (`static_dir`, `embed_static`) and the dashboard are sent compressed** with gzip to browsers that accept it, without a proxy or a build step. Each file is compressed once, and the copy kept in memory until the file changes. `.br` and `.gz` files next to the originals are still served first.
- **Back online sooner:** when the access token expired while a device was offline, live queries resume as soon as the connection is back. They used to wait for the next token retry, up to a minute later.
- **`useCurrentUser` loads with the session:** the user is requested together with the sign-in, not after the server has confirmed it, which saves a round trip per page load.
- **A new thumbnail is rendered once**, however many clients ask for it at the same moment. Only the request that starts it counts against `StorageConfig::thumbnail_rate_limit`.
- **Cleaning up old finished jobs no longer holds up other jobs**, crons, the server's start or a takeover: it runs in the background.
- **Replication's cleanup of old data stays fast with many saved segments.** Its work grew with the square of their number, and an app that writes nearly every second makes tens of thousands a day.
- **Lighter commits on Linux:** SQLite waits for the data to reach the disk, not for the file's timestamps, which can help on ext4 and xfs and is just as safe. In an existing app, add `-DHAVE_FDATASYNC=1` to `LIBSQLITE3_FLAGS` in `.cargo/config.toml`.
- **Faster tests and debug builds:** new apps compile SQLite with some optimization in debug builds too, for a few more seconds per clean build. In an existing app, add `[profile.dev.package.libsqlite3-sys]` with `opt-level = 1` to `Cargo.toml`. Opening a new database is also faster for apps with many tables, and `rxferrix dev` replaces the server a little sooner after a build.

### Fixed

- A request whose access token couldn't be checked because the database failed was answered with 401 `invalid_token`, as if its session had ended. It is 503 `primary_unavailable` now, and a socket connects again with the same token.
- A mutation that arrived at the very end of a shutdown, a takeover or a move of an organization, once the database was closed, could fail with "Server Error". It gets no answer now, so the client sends it again and the next server runs it.
- A slow live query (5 ms or more) that had to run just as a commit landed, with nothing else running, could wait before it started: at most for a hold of new updates, never for good.
- A client whose access token the server refused stays signed in while fetching another one fails, as it does when the token has expired. It sent the refused token again, and the second refusal signed the user out.
- A query that formatted `ctx.auth` with `{:?}` could share a result with that text in it with other users.
- **A server that stops no longer finishes building its vector indexes first** (`kind = "hnsw"`, which are built at every start, or loaded from a file from 10,000 vectors on). The next server waited for it, for minutes with many vectors, and so did a `--takeover`. What was built is dropped, as before, and the next server builds it.

## 0.28.3 - 2026-12-28

### Added

- **Read an index without its documents:** `Query::scan_keys` passes each entry of an index range (`IndexKey`: the indexed fields, the creation time and the id) to a closure. To combine filters, test values or skip far into a list, and then `get` the few documents left. [Guide](docs/guide/functions.md#read-only-the-index).
- **Search for text exactly as typed:** `q.contains(field, text)` instead of `q.search(..)`, spaces and punctuation included, on an index with `tokenizer = "trigram"`.
- **The ids of all matches of a search,** without its documents or the limit of 1,024: `SearchQuery::ids`, most relevant first, and the faster `unranked_ids(limit)`.

### Performance

- **Searches of trigram indexes with `eq` filters are faster**, most of all for a value that few documents have. With 20,000 texts of 1,200 characters, a search for text in all of them took 4.2 ms within a tenant of 100 documents and now takes 1.0 ms, and 28 ms and now 15 ms within one of 10,000; text in none of them, 0.27 ms and now 0.04 ms.

## 0.28.2 - 2026-12-28

0.28.1 was tagged but never published.

### Added

- **Dashboard: clear the logs.** **Clear logs** on the Logs page deletes every logged function call, or only one function's when the page shows one, and with them the call counts and latency charts made from them. Also `DELETE /api/admin/logs?path=<function>` and, in Rust, `app.logs().clear(path)`. The app goes on meanwhile: one function's calls are deleted a few at a time, which can take minutes in a large log and then finishes in the background. The audit log records it (`logs_clear`); the audit log itself and the job history are not touched.

## 0.28.0 - 2026-12-28

### Security

- **Password hashing has a memory budget, and hanging up no longer gets around the limit.** Hashes ran one per core at about 19 MiB each, whatever the memory, and a client that hung up freed its place while its hash ran on. There is still at most one per core, and together they now take at most a quarter of the memory of the machine or container: `--password-hash-memory` (`RXFERRIX_PASSWORD_HASH_MEMORY`, `AuthConfig::password_hash_memory`) changes the memory, not the one per core. A sign-in waits up to 5 seconds for its turn, in a line of limited length of which one IP gets a quarter; past that it gets 503 `busy`, or 429 `rate_limited` for its own share, with `Retry-After`. The memory of a hash goes back to the system once it is done, instead of staying with the allocator.

### Added

- **`serve --lock-wait 2m`** (`RXFERRIX_LOCK_WAIT`, `RxFerrix::lock_wait`) waits for another server to let go of the data directory instead of failing at once: for a pod that fails over while the one it replaces is still stopping on the same volume. SIGTERM ends the wait. Without it, `serve` fails at once as before.
- **Turn off endpoints an app doesn't use:** `RxFerrix::without_admin()` serves no dashboard, setup page or `/api/admin/*`, prints no setup link and refuses administrators' tokens; `RxFerrix::without_api()` leaves only the app's own routes and files, `/api/health` and `/metrics` (`AppOptions::api`).
- **Server limits in code:** `RxFerrix::max_sockets`, `max_sockets_per_ip` and `max_worker_threads`. Flags and environment variables win over them (`TOKIO_WORKER_THREADS` for the threads).
- **The proxy header with the client IP can be named without the dashboard:** `--trust-proxy-header X-Real-IP` (`RXFERRIX_TRUST_PROXY_HEADER`, `AuthConfig::trusted_proxy_headers`), trusted from the same proxy addresses as `X-Forwarded-For`.

### Changed: check these when upgrading

- **Password sign-in, sign-up and confirming a password can answer 503 `busy`** (with `retryAfterSecs`) when the server has all the password hashing it can do. The password was not checked: an app that shows errors by code should say to try again. On a machine with many cores and little memory, fewer sign-ins are checked at once than before: raise `--password-hash-memory` if that is too few.
- New `AppOptions` field `api` (struct literals without `..Default::default()` need it).

### Performance

- **The dashboard's Functions page stays fast with thousands of functions**: it draws only the ones in view, and the search box stays in place while the list scrolls. With 3,130 functions, opening the page took about 155 ms of the browser's time and now takes about 40 ms; clearing a search, 100 ms and now 10 ms.
- **`GET /api/admin/stats` no longer generates every function's TypeScript types to count them.** The dashboard's Overview asks for it every 3 seconds.
- **An open dashboard no longer makes the server count every table on every write.** Its table list, subscribed on every page, included each table's document count, and so did the migrations on the Data and Migrations pages. With a million documents and 50 writes per second, one open tab kept a CPU core busy (more than one on Data and Migrations); it now takes 4 to 11%. The counts come from the new `GET /api/admin/stats/table-documents`, asked for every 5 seconds on the pages that show them, so they can be a few seconds behind. `_system/dashboard:tables` still counts by default; pass `counts: false` to leave the counts out.

### Fixed

- **Dashboard: the Data page no longer breaks while scrolling a table that is being written to.** When new documents pushed others from one page of results to the next, the grid could try to show one twice and stopped updating.
- **Dashboard: the Audit log searches on when the newest entries don't match the filters.** It said "No entries match these filters" though older entries did.

## 0.27.0 - 2026-12-26

Nothing breaks in this release: apps raise the version (`rxferrix = "0.27"`, and the `@rxferrix/*` npm packages) and change nothing else. It is a minor version because `rxferrix` 0.26.0 would accept the macros of a 0.26.2, whose output it can't compile. One detail to know: a function given with `#[serde(default = "..")]` now runs only after all fields have been read, which matters only if it has side effects.

### Performance

- **Large apps take less memory to compile.** Most tables, `#[object]`s and argument structs no longer use the derives of serde and ts-rs: short impls call code that all types share. This now also covers types with `#[serde(default)]` (on a field or the struct), `#[serde(default = "..")]`, `#[serde(rename = "..")]` or `skip_serializing_if`, with up to 32 fields (16 before), with a `rename_all`, and enums without data. A typed query's output is decoded by one decoder instead of two. JSON and the generated TypeScript stay the same. An app of 60 modules builds with 2.0 GB of compiler memory at the peak instead of 2.6 GB, and with 2.3 GB instead of 3.0 GB with its tests. "Build a large app with less memory" in docs/operations/deploying.md says what else helps.

## 0.26.1 - 2026-12-25

### Performance

- **Document ids are written and read faster**: about 4 and 2 times as fast. Every document read, write and id in an argument takes at least one. Queries also no longer copy their index's description. Together, a query for one row runs 8% fewer instructions, a scan of 1 KB documents 5% fewer.
- **`count()` with a `filter` keeps no documents in memory.** It collected every match to count them.
- **The client reuses what did not change after a reconnect.** It compares the full results the server sends again with the ones it has, so unchanged documents keep their identity and nothing is drawn again for them. After a reconnect with 10,000 documents, an update of another query took 2.9 ms each time and now takes 0.004 ms.
- **The dashboard's logs and data grid do less per change**: a log line about 20 times less, a change in a table of 5,000 rows about 7 times less.
- **Static files with a matching `ETag`, and `HEAD` requests, no longer read the file**, only its size and time.
- **Searches with a `filter` read documents one at a time**, until they have enough. They read all matches (up to 1,024) first.
- **Vector searches and index updates allocate less**: no copy of the vector and of each neighbour list, and an exact search sorts only the closest matches.

### Fixed

- **SMTP passwords with `+`, `&` or `%` work.** In the dashboard's SMTP settings, a password written inside the URL was read as a form field (`a+b` became `a b`, `a&b` became `a`), and a `%` in the password field reached the mail server decoded (`a%41` as `aA`). If you typed `%25` in the password field to work around it, enter the password as it is.
- **Backups are listed newest first.** The list was sorted by file name, so every scheduled backup came before every manual one.
- **A canceled backup upload leaves no parts in the bucket.** They were deleted only when the upload failed by itself.
- **Temporary files of vector indexes are deleted** at the next start when a process stopped while writing one, and when writing one fails. A failed save is also tried again sooner, and a save no longer makes index updates wait for the disk.
- **An index named `_id` or `_creation_time` gets a clear error** from `#[table]`, as search indexes and aggregates already did.
- **`auth.providers()` and `auth.needsAdminSetup()`** reject with an `RxFerrixError` (`network_error`) when the server can't be reached, as the other calls do, instead of the browser's `TypeError`.
- **The admin endpoints check the sign-in before they read a request's body.** The body of an anonymous request was read first, then refused.
- **Dashboard:** empty text files have a preview, the recovery codes download in every browser, "Load older" in the logs says when it fails, a mutation's reruns lose their error after a successful retry, and the Analytics page opens when the browser blocks storage.

## 0.26.0 - 2026-12-25

Nothing breaks in this release: apps raise the version (`rxferrix = "0.26"`, and the `@rxferrix/*` npm packages) and change nothing else. It is a minor version because `rxferrix` 0.25.0 would accept the macros of a 0.25.1, whose output it can't compile.

### Performance

- **Large apps take about 40% less memory to build, and debug builds half the time.** Memory grows with the code the macros write for each function and table, and with the framework code compiled again for each of an app's types; both are much smaller. For an app of 100 modules (200 tables, 200 `#[object]` types, 1,000 functions), the compiler's peak goes from 5.0 to 2.9 GB in a debug build (which takes 92 s instead of 188 s), from 3.2 to 2.0 GB in a rebuild after an edit, and from 4.7 to 2.8 GB in a release build. Small apps gain little: compiling the `rxferrix` crate itself, once per version, still takes over 2 GB. An app needs to change nothing. A struct with a `#[serde]` or `#[ts]` attribute on it or a field, or with more than 16 fields, still derives `Deserialize` and gains less; the same goes for a function's parameters.

## 0.25.0 - 2026-12-23

### Added

- **Apps from `rxferrix new` have instructions for coding agents**: an `AGENTS.md` (included by a `CLAUDE.md`) with the app's layout, commands and the rules of queries, access checks, indexes and migrations, and a skill that upgrades RxFerrix by the changelog. For an app created before, copy `AGENTS.md`, `CLAUDE.md` and `.agents/` from a new one.
- **The `rxferrix` crate contains its documentation**, and **`rxferrix docs`** prints where: the guides, references and changelog of the version the app builds with, as Markdown.

### Changed

- **Debug builds of apps from `rxferrix new` are smaller**: the template's `Cargo.toml` keeps only line tables for the app and no debug info for dependencies. For the starter app, `target/` takes 1.8 GB instead of 3.6 GB, the binary 110 MB instead of 425 MB, and a rebuild after an edit about 0.8 s instead of 1 s. For an app created before, copy `[profile.dev]` and `[profile.dev.package."*"]` from a new one.
- **`rxferrix new --web react` uses TypeScript 7.** Svelte apps stay on 6 until Svelte's tools support 7. (#152)

### Changed: check these when upgrading

- **An app that depends on `rusqlite` itself** (or on another crate that uses `libsqlite3-sys`) needs a version with the same `libsqlite3-sys` as RxFerrix, 0.41: set `rusqlite = "0.44"` in its `Cargo.toml`. A build links one SQLite only, so with rusqlite 0.41 Cargo reports a conflict over `links = "sqlite3"`. rusqlite 0.44 has no `ToSqlOutput`. Other apps need to change nothing. (#156)
- **Dependencies.** rusqlite 0.44 (SQLite 3.55.0), axum-server 0.9.2, tokio 1.54.2, rustls 0.23.49, zstd 0.14.5. (#155, #156, #159)

### Performance

- **Live updates reach clients about three times sooner when many of them watch the same many queries.** When a query finished, the subscription manager checked every connection watching it for whether all of its queries were up to date, though most were known to wait for another one. With 1,000 sockets on the same 50 queries and 50 commits/s (`bench_ws_fanout`), those checks kept its one task busy for most of a core: latency from commit to client went from p50 24 to 7.8 ms and p99 43 to 13 ms, and sockets get an update for every commit (before, about one in ten was merged into the next). With 10 queries per socket little changes.
- **Writes are 15-44% faster in static musl binaries** (the release binaries and the `Dockerfile` of `rxferrix new`). SQLite now allocates from the app's `#[global_allocator]`, mimalloc in generated apps, instead of musl's `malloc`. Medians on tmpfs (`bench_writes`): one-insert mutations from 64 writers 47.6k to 58.6k/s, 10-insert ones 7.2k to 10.2k/s; where commits wait for the disk, the gain is smaller. Reads, and glibc builds, are as fast as before. Memory use grows by 10-25 MiB with a large page cache. It applies to every use of SQLite in the process, an app's own connections included.
- **Reading documents takes less time.** `Doc<T>` is deserialized straight into the table's struct instead of through a buffer of the whole document (what serde's `flatten` does): decoding takes about 35% less time for a document of six fields and 60% less for one with a list of 20 structs (`bench_decode`). A query that reads 100 small documents runs about 8% faster, a filtered scan takes about 10% less time. Stored documents decode as before.

### Fixed

- **Table fields that are maps with integer keys** (`BTreeMap<u32, T>`), **or `u128` / `i128`** with values that fit 64 bits, can be stored. Every insert was refused ("invalid type: string "1", expected u32", "u128 is not supported"). Version 0.24 can't read documents with such fields.
- **`serve --https` gives a client 10 seconds for the TLS handshake**, as with certificate files. There was no limit: a client that connected and sent nothing kept its connection open. (#159)

## 0.24.0 - 2026-12-22

### Security

- **Email verification no longer verifies an account for whoever created it.** Confirming a verification code or link takes the account's session or its password, so someone who signed up with your address can't have it verified when you click the link, and keep their password and sessions.
- **`handleRedirectCallback()` accepts OAuth tokens only together with the random `client_state` this browser's `oauthUrl()` / `signInWithOAuth()` sent.** A URL carrying someone else's tokens can no longer sign a page into their account (login CSRF). A magic link opened while signed in no longer replaces the session: the result is `{ type: "confirmMagicLink", token }`.
- **Guesses from many addresses can no longer lock an account out of password sign-in.** Password sign-ins return a device token; a browser that signed in before counts on its own budget. A new password retires older tokens.
- **Confirming the current password while signed in** (changing it, starting a two-factor setup, verifying an email with the password) **has a per-account budget**, not only a per-address one.
- **Two-factor codes are capped at 30 wrong attempts a week**, on top of the 5-minute lock. Recovery codes keep working during a lock.
- **`impersonation(false)` also refuses the dashboard's "run as user"** (`run_function` with `asUser`), as SECURITY.md describes.
- **Cached thumbnail variants are capped per file** (`thumbnail_max_variants`, default 16, the oldest making room): with any size allowed, one image could fill the disk with variants.
- **Limits on what a WebSocket client sends:** `Connect.sessionId` is capped at 128 bytes (it went into every mutation's idempotency record) and function paths at 256 bytes, longer ones are a `FatalError`; messages read from a socket but not yet used are bounded by a 4 MiB budget taken before parsing (they could hold gigabytes of parsed JSON per socket); the execution log's queue is bounded by 64 MiB as well as by entries.
- **An imported `_creationTime` of `f64::MAX` made every later insert fail, permanently.** Imports refuse a non-finite one or one more than a day past the clock.
- **lettre 0.11.26**, for RUSTSEC-2026-0665 to -0669. RUSTSEC-2026-0666 applied: a plain-text email body with very many lines, such as text a user typed into a contact form, kept a CPU core busy for seconds. (#150)

### Added

- **A cap on open WebSockets**: `--max-sockets` (`RXFERRIX_MAX_SOCKETS`, `AppOptions::max_sockets`, default 10,000) and per client IP, `--max-sockets-per-ip` (`RXFERRIX_MAX_SOCKETS_PER_IP`, `AppOptions::max_sockets_per_ip`; IPv6 clients count by their /64). The latter defaults to 1,000 for clients whose IP comes from a trusted proxy header, and to no limit for others: the server then warns at startup that one client can take every place. Past either, an upgrade gets 503 with `Retry-After: 5`, clients retry, and the server logs a warning (at most one a minute).
- **`serve` raises its open file limit** to the hard limit at startup (Unix), and warns if that is too low for `--max-sockets`. With the common soft limit of 1,024, about a thousand connections stopped the server from accepting any, HTTP included.
- An idle WebSocket takes about 30 KB of the server's memory instead of about 150 KB: its read buffer starts at 8 KiB, not 128 KiB.
- **`I64String` / `U64String`** (in the prelude): a 64-bit integer sent as a JSON string, typed `string` in the generated TypeScript, for values past 2^53 − 1 that a JavaScript number would round (snowflake ids, nanoseconds). In `--dev`, a function that returns such an integer as a number to a client logs a warning in its log lines, at most once a minute per function.
- **`RxFerrixHttpClient`** calls queries, mutations and actions over the HTTP API (`POST /api/query|mutation|action`) with the same typed references, optionally with a bearer token (fixed or fetched per request).
- **Server rendering:** `preloadQuery(http, ref, args)` returns a query result as plain JSON, and `usePreloadedQuery` (React and Svelte) renders it at once, on the server and while hydrating, then switches to the live result.
- **React `useSuspenseQuery`** suspends until the first result; **`useQueries`** subscribes to a set of queries that changes between renders.
- **`useMutation(ref, { optimisticUpdate })`** (React and Svelte): in React the returned function is stable, and each call uses the latest render's update.
- **`<RxFerrixProvider auth>` / `setupRxFerrix(url, { auth })`** attach the built-in auth before any query is sent. A warning is logged when auth with a stored session is attached after queries went out.
- **Paginated lists:** `reset()`, `keepPreviousData` / `isStale`, and pinned pages that grow past twice their size are split in two.
- **`connect: "eager"`** client option; `new FakeServer({ connect: "lazy" })`.
- `deviceToken` in `Tokens` and the sign-in bodies; `AuthService::sign_in_from` / `admin_sign_in_from`. OAuth start takes `client_state` (16–128 base64url characters) and returns it as `rxferrix_state`; impersonation refresh tokens start with `imp.` and their access tokens carry the `imp` claim. New client redirect results `confirmMagicLink` and `emailVerificationPasswordRequired`, and the error code `state_mismatch`.
- **An upgrade guide** (docs: Operations, "Upgrade RxFerrix"): which version jumps are supported, what to back up first, the versions that change the database one way, how to go back by restoring a backup, how client and server versions relate, and the version policy.
- **Apps from `rxferrix new` get a `Dockerfile` and `.dockerignore`**: a static musl binary with the web app embedded, in a `FROM scratch` image, for amd64 and arm64 (`docker buildx build --platform linux/amd64,linux/arm64`), cross-compiled with Zig on the build machine, without emulation.
- **arm64 builds**: releases attach a static `todo-server-aarch64-linux-musl` binary, and the Docker image is published for linux/amd64 and linux/arm64. The arm64 builds are cross-compiled; CI doesn't run them.
- **The release's notes are the version's section of CHANGELOG.md.** CI also checks macOS (tests of the library and a new app) and Windows (`cargo check`), and a nightly workflow runs the rollout end-to-end tests, every feature on its own, the documentation's Rust snippets and coverage.
- **CI checks the `rxferrix` crate's public API with `cargo-semver-checks`** against the latest release on crates.io (`scripts/ci.sh semver`): on pull requests it reports a break without failing, on a release tag a break fails unless the version is a minor one.


### Fixed

- **A slow query no longer gets a busy client dropped.** Each mutation's read-your-writes request queued behind an unanswered `ModifyQuerySet`, and past 1024 the connection was closed as too slow (a bulk import while a query loaded, for example).
- **A query whose `.filter()` panicked reruns when the document is fixed.** The panic skipped recording what the scan had read, so the failed subscription never reran (also for `paginate`).
- **A token refreshed while every mutation/action slot is taken is read in time.** The server reads past up to 64 held calls (and 4 MiB) for `Authenticate`, `Pong` and `ModifyQuerySet`; each held call runs as the identity it arrived under. A client is no longer closed as silent for the time its calls were held.
- **A resent mutation gets its recorded response even after a takeover to a version that renamed or removed its function** (guarantee 7), instead of `function_not_found`.
- **A query retry that brings back the result from before a timeout reaches the subscribers that were sent the timeout.**
- **Cancelling a workflow engine job no longer leaves the workflow running forever.** Cancelling `_system/workflow:advance`, `step_done` or `wake` of a running workflow is refused with `workflow_job`; cancel the workflow instead.
- **The scheduler no longer stalls:** it no longer wakes every millisecond for a `_crons` row whose cron is being withdrawn; one cron that can't be enqueued no longer stops every job (its run is recorded as failed and skipped); and it no longer waits for a pool slot, holding the dispatcher, for a job stored as a mutation whose function became an action after a deploy.
- **Signing in while already signed in** (`signInAsAdmin`, `resetPassword`, magic links, another tab signing in as someone else) no longer leaves the client's auth at `isLoading: true` until a reload.
- **Changing an object after passing it to a mutation, action or query** (`send(form); form.text = ""`) no longer changes what optimistic replays, resends and re-subscriptions use.
- **`canonicalJSON` keeps an own `__proto__` key**, so args that differ only there no longer share a query token.
- **`useQueryKeepingPrevious` no longer shows a value of a render React never committed.**
- **A paginated list whose cursors the server rejects with `invalid_cursor` starts over from its first page** instead of failing. Page updates no longer deep-compare every loaded item.
- **The protocol fuzz test no longer hangs**: it called a test fixture that blocks a thread forever. Seeds replay exactly, and a watchdog aborts a hung run with its seed.
- **A web app's changes reach a release build without `touch src/app.rs`.** Web apps from `rxferrix new` get a `build.rs` that rebuilds the server when `web/dist` changes. In an app created before, copy that `build.rs` from a new app.


### Changed: check these when upgrading

- **Upgrade the server and the TS client together.** A new client refuses OAuth tokens from an older server, which doesn't return `rxferrix_state`. Start OAuth with `oauthUrl()` or `signInWithOAuth()`: links built by hand fail with `state_mismatch`.
- **`POST /api/auth/verify-email/confirm` needs the account's session (bearer) or `password`** when the account has a password, otherwise 400 `password_required`. A verification link opened in another browser now asks for the password: `verifyEmail(token, { password })`.
- **Trusted proxy headers without proxy addresses count only from loopback and private ranges.** If your proxy reaches the server from a public address (a CDN to the origin, for example), list its addresses with `--trust-proxy-from`, `AuthConfig::trusted_proxies` or the `trustedProxy.proxies` setting. `0.0.0.0/0,::/0` restores the old behavior, with a startup warning.
- **The client connects lazily**: on the first subscription, mutation or action, or once it has an auth token to confirm. Until then `connectionState()` is disconnected. Creating a client without a global `WebSocket` no longer throws. `connect: "eager"` restores the old behavior; custom fake sockets in your own tests are lazy unless you pass it.
- **A pagination cursor that doesn't fit the query is a user error coded `invalid_cursor`** (it was an uncoded server error, "Server Error" outside `--dev`). The dashboard's `documents` and `search_documents` return `invalid_cursor` for a bad cursor instead of `invalid_query`.
- **At most 10,000 WebSockets are accepted at once** by default: raise `--max-sockets` for more (`serve` raises its open file limit itself, up to the hard limit). Behind a proxy whose client IP header is trusted, at most 1,000 of them from one client IP: raise `--max-sockets-per-ip` if more of your users share an address.
- **Codegen refuses user types named `Array` or `Record`** (or a TypeScript predefined type such as `string`): they hid the built-ins the generated code uses and the output didn't compile. Rename them for TypeScript with `#[ts(rename = "...")]`.
- **Cron args over 1 MiB stop the app from starting** (every run would have failed). `ctx.scheduler.cancel` can return `workflow_job` for a workflow engine job.
- **Imports refuse a `_creationTime`** that isn't finite or is more than a day past the server's clock.
- **Thumbnail caching keeps at most 16 sizes per file** by default; `thumbnail_max_variants(None)` for no cap. `impersonation(false)` also disables the dashboard's "run as user".
- `setAuth`'s `onChange(true)` fires on every confirmation (refreshes and reconnects included), not only when `isAuthenticated` flips. Optimistic updates, `getAllQueries` and resends get the client's frozen, JSON-round-tripped copy of the args (`undefined` keys dropped, `Date`s become strings, as on the wire). `PaginatedQueryResult` and the hook results include `reset` (and the hooks `isStale`): code building them by hand must add them.
- New `AppOptions` fields `max_sockets` and `max_sockets_per_ip` (struct literals without `..Default::default()` need them).
- **rxferrix no longer sets the global allocator by default** (the `mimalloc` feature is off). For the same performance in a static musl binary, declare it in your app: add `mimalloc = { version = "0.1.52", default-features = false }` to `[dependencies]` and `#[global_allocator] static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;` to `main.rs`, or enable `rxferrix = { ..., features = ["mimalloc"] }`. Not both: an app that declares an allocator while the feature is on doesn't compile. Apps from `rxferrix new` declare it.
- **`deploy/docker/compose.yaml` needs `IMAGE`** (`IMAGE=my-app:latest docker compose up -d`), and **`deploy/k8s` sets its image in `kustomization.yaml`** (`kubectl apply -k deploy/k8s`).
- **The `rxferrix` crate's internals left the public API.** `db`, `keys`, `writelog`, `runtime`, `exec_log`, `sync`, `server`, `codegen` and `audit` are `#[doc(hidden)]`: public only for the macros, the framework's tests and the CLI, and they can change in any release. `cli` and `dashboard` are private. Import what apps use from the crate root, where it was already re-exported: `rxferrix::{App, AppOptions, Identity, Metrics, LogEntry, LogFilter, Logs, QueryDb, MutationDb, PaginationOpts, router, serve, ...}` instead of `rxferrix::runtime::AppOptions`, `rxferrix::exec_log::LogFilter` or `rxferrix::db::pagination::PaginationOpts`; `SubscriptionStats` is new there. The internal submodules of the documented modules are hidden the same way: `scheduler::{tables, store, context, cron, history, recurring, runner, cancellation}`, `workflow::{ctx, engine, tables}`, `storage::{config, ctx, service, http, thumbs}`, `migrations::tables`, `olap::columns`, `auth::{config, identity, http, oauth, rate_limit, tokens}` and `ops::{cli, csv, http, lock, metrics, replicate, restore, takeover, tls, web}`: write `rxferrix::scheduler::Cron`, `rxferrix::storage::StorageConfig`, `rxferrix::auth::{AuthConfig, Caller, TokenError}` or `rxferrix::ops::{ReplicationOptions, RestartHandle}`. Also internal now: `TestApp::query_run`, `App::replication`, the pagination constants `MAX_PAGE_SCAN` and `INVALID_CURSOR` (the error code `invalid_cursor` stays), and the `__rxferrix_args_*` structs the function macros generate (`<f as FunctionRef>::Args` names them). The "Stability" paragraph of the Rust contract (docs/CONTRACT.md) says what the version policy covers.
- **Enums that grow are `#[non_exhaustive]`**, so new variants can come in any release: a `match` on one needs a `_` arm. `shape::Shape`, `olap::{OlapValue, OlapExportFormat}`, `error::ErrorKind`, `log::LogFormat`, `FunctionKind`, `LogOutcome` and `StepKind` (the execution log's), `TokenizerKind`, `VectorIndexKind`, `migrations::{RunOutcome, StartOutcome, MigrationState}`, `auth::{SignInMethod, SignUpMethod, SignInOutcome, SignUpResult, JwtAlgorithm, TokenError}`, `auth::service::Limit`, `auth::email::Purpose`, `ops::{ExportFormat, ImportMode}`, `settings::backups::BackupDestination`, `settings::model::{OAuthKind, RateLimitAudience}`, `scheduler::{JobState, JobKind, CancelOutcome}`, `storage::StorageBackend`, `workflow::{WorkflowState, StepKind, StepState, CancelWorkflowOutcome}`, and the protocol messages (`sync::protocol::{ClientMessage, ServerMessage, QuerySetModification, StateModification}`). `Order`, `DocChange`, `WorkResult`, `AggregateSum` and `StaticFiles` stay exhaustive.
- **`AuthConfig`, `SmtpConfig`, `StorageConfig` and `Workpool` are `#[non_exhaustive]`**, so they can gain fields in any release: build them with their constructors and builder methods (`StorageConfig::local(dir).max_upload_size(..)`, `Workpool::new("emails").retries(3)`), or set fields on `::default()`, instead of a struct literal. The same goes for the reports `FunctionStats`, `SubscriptionStats`, `MigrationReport`, `ImportReport` and `SweepStats`. `AppOptions` and the other option structs still take literals with `..Default::default()`.

## 0.23.0 - 2026-12-10

### Added

- **The dashboard's Overview lists the documents over 64 KiB** (Storage, "Documents over 64 KiB"), in every table, system tables included, largest first, refreshed with the charts. Over HTTP as `GET /api/admin/stats/large-documents?limit=` (CONTRACT §4.2). They come from a new partial index on the size of the documents over 64 KiB (`documents_large`), built on the first start (160 ms for 1M documents); with 1M documents, it made no difference to writes that `bench_large_document_index` could show, and listing the largest 20 takes 0.1 ms instead of a 225 ms scan. (#148)

### Fixed

- **Large documents no longer slow down lookups of the documents stored near them.** The `documents` table was a `WITHOUT ROWID` table, so its B-tree searched by id held each whole document, and SQLite compares an id against a document that spills into overflow pages by reading all of them, from disk each time. A few documents of hundreds of KB (a base64 image in a field) made `db.get` and index reads of small documents next to them 4x to 100x slower. `documents` is now a rowid table whose id index holds only ids, and whose rowids keep each table's documents together: `db.get` of a small document next to 500 KB ones went from 160-185 µs to 1.8 µs. Index entries point at the rowid, so reading through an index got faster for small documents too: 100 of them per query 78 -> 68-72 µs, 7-25% more queries per second with 4-16 readers, inserts 2-18% faster and `index_entries` 17% smaller. Documents of a few KB stop spilling into overflow pages: a database of 0.2-4 KB documents got about 20% smaller, and in a raw SQLite simulation with 1-3 KB documents, half the size. A lookup by id of a small document is 7% slower (1.74 -> 1.86 µs): it searches the id index, then the table. (#148)

### Changed: check these when upgrading

- **The first start rebuilds `documents` and `index_entries`** of an existing database, once, in one transaction before the server serves (a log line gives the document and entry counts before and the time taken after). It takes about 6 s per GB of database with few index entries and up to 40 s per GB with many (measured: 454 MB with 100k documents and 300k index entries in 2.6 s; 752 MB with 1M small documents and 8M index entries in 23-28 s), and under 100 MB of memory. `data.db` and its WAL reach up to three times the database's size at the peak, so allow that much free disk space, and a start timeout (systemd's `TimeoutStartSec`) to match: a timeout during the rebuild rolls it back, and the next start begins again. The old tables' pages stay in `data.db` as free pages, which later writes reuse; a restore from a backup gives a compact file. **Earlier versions can't use a rebuilt database**: to go back, restore a backup taken before the upgrade. (#148)
- **The job history (`_job_history` in `aux.db`) is rebuilt as a rowid table** on the first start, for the same reason as `documents`: it had the same layout, in which a job with large args or a large result slows lookups of the jobs next to it. The jobs are copied a batch per transaction, before the server serves, which adds the time of copying the history to the first start (1M jobs, a 588 MB `aux.db`: 17 s); with `serve --takeover`, the new process does it before the handover, while the running server still serves (triggers repeat its writes on the new table, and it waits a batch at most to write `aux.db`: for 1M jobs, 28 s, during which the slowest of 4680 writes took 179 ms). A rebuild cut short carries on at the next start. The history's indexes are renamed (`_job_history_completed`, `_job_history_state`, `_job_history_path`). Earlier versions can still use the rebuilt table. (#148)
- **A warning is logged when a document over 64 KiB is written** (at most once an hour per table). Large data belongs in file storage (`ctx.storage`), with the `Id<StoredFile>` in the document. For `_scheduled_jobs`, `_crons`, `_workflows` and `_workflow_steps`, the warning says to pass and return ids instead of the data. (#148)
- **Audit log entries no longer copy documents.** An admin insert or delete through the dashboard stored the whole document in `_audit_log`, for 90 days, so a document with an image in a field was stored twice. Insert and delete entries now record the table and id only (`before` / `after` are null). Patches and replaces still record the changed fields, and each of `before`, `after` and `details` keeps at most 16 KiB of JSON: a larger value is `{ "$omitted": { "type", "bytes", "sha256" } }`, the largest fields first, so an entry still shows which fields changed and whether a large value was replaced (the Audit page shows such a value as its size and the start of its digest). The limit applies to every entry: a settings change to an email template over 16 KiB, or a long analytics query in `details`, is kept the same way. `revoke_session` and `delete_user` still record the session or user they removed. Entries written before keep their copies until retention removes them. (#148)

## 0.22.0 - 2026-12-09

### Security

Hardening across file serving, the live-query cache, sign-in and operations. Upgrading is recommended. (#147)

- Stored files are served with their media type and charset only; an upload's other content-type parameters are dropped when it is stored.
- Live-query subscriptions only ever share results of public queries.
- Archives that hold `auth_secret.key` are not served over HTTP (`403 secret_in_backup`).
- Wrong email codes also count over a week (30), not only per hour.
- Per-account sign-in budgets are larger than one address's, and administrators have their own.
- A started OAuth sign-in lives in a sealed cookie rather than a server-side table, and each callback state works once. A callback for another sign-in leaves that sign-in's cookie in place.
- Data, storage and backup directories the server creates are 0700, new database files 0600; the Docker image's `/data` is 0700.
- CI actions are pinned to commits, and the Docker build checks zig's checksum.

### Changed: check these when upgrading

- **SMTP:** an `smtp://` URL to any host but a loopback one requires STARTTLS. A relay without it needs `?tls=none` (in clear) or `?tls=opportunistic`.
- **S3 backups set in the dashboard:** a custom `endpoint` needs an access key id, unless it is the server's own `AWS_ENDPOINT` / `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3`.
- **Uploads:** the stored `content_type` is the lowercased media type plus its charset; other parameters are dropped.
- **Backup downloads** from the dashboard read the archive through once to check it before the first byte is sent, then serve the version they checked: large archives start later, every archive is read twice, and one replaced in between is refused (download it again).
- **Internal queries** run by server code (`ctx.run_query`) are no longer answered from the query cache.

## 0.21.0 - 2026-12-07

### Security

- **serde_json 1.0.157** (the minimum rxferrix requires now): fixes RUSTSEC-2026-0650, which applied here. A client could abort the server with a single WebSocket message of about 130 KB, before authenticating: JSON text nested inside `"$serde_json::private::RawValue"` strings got past serde_json's nesting limit (with its `raw_value` feature, which rxferrix enables) and overflowed the stack. An app gets 1.0.157 when it updates to this version of rxferrix (`cargo update -p serde_json` gets it sooner). The other advisory, RUSTSEC-2026-0649 (a `RawValue` deserialized from a `Map` skips validation), doesn't apply: rxferrix only reads `RawValue` from JSON text. (#146)

### Added

- **Date columns in the analytics copy.** Every table has `_created`, the document's creation time as a UTC `TIMESTAMP`, so reports group by day with `date_trunc('day', _created)` instead of converting `_creationTime`. With the `chrono` feature, `DateTime<Tz>` fields are `TIMESTAMP` columns in UTC (the offset applied) and `NaiveDate` fields `DATE` columns; `DateTime` and `NaiveDate` are query parameters, and come back through `query_as`. `u64`, `usize` and `isize` are parameters too. (#142)
- **What the analytics copy is doing, in its status.** `rebuilding` shows a rebuild in progress (why, which tables, documents copied so far, whether the copy is frozen meanwhile); `queries` counts queries, failures, timeouts, unavailable answers, exports and slow queries; each table counts `mismatches` per column: the rows that hold a value that didn't fit the column's type and reads as NULL. Such rows keep the values as stored in a `_mismatches` JSON column (`{"field": value}`, NULL when everything fits), so `WHERE _mismatches IS NOT NULL` finds them, and the counts go down as the documents are fixed or deleted. The dashboard's Analytics page and Overview show them. New metrics: `rxferrix_olap_rebuilding`, `rxferrix_olap_queries_total{kind,outcome}`, `rxferrix_olap_slow_queries_total` and the `rxferrix_olap_query_duration_seconds` histogram. Queries and exports taking at least `OlapOptions::slow_query` (1s) are logged as a warning with their SQL. (#142, #144)
- `--olap-temp-limit` (`OlapOptions::max_temp_bytes`, default 4 GB) caps what a query may spill to disk, in `<data dir>/olap.duckdb.tmp`. `OlapOptions::max_concurrent_exports` (1) and `rebuild_chunk` (20k documents) are new as well. (#142)
- **Exports for app users.** `ctx.olap.export(sql, params, OlapExportFormat::Csv | Parquet)` returns a whole result (up to 10M rows, 256 MiB) as a file, ready for `ctx.storage.store` and a download URL. The 100k-row error of `query` points to it. (#144)
- **Time zones in analytics SQL.** DuckDB's ICU extension is compiled in (about 2 MB), so `timezone('Europe/Berlin', _created::TIMESTAMPTZ)`, `AT TIME ZONE` and `now() - INTERVAL 4 HOUR` work. Sessions run in UTC whatever the server's zone. (#144)
- List parameters for analytics queries: `OlapValue::list(["open", "new"])`, for `list_contains(?, status)`. `OlapValue` and `OlapExportFormat` are in the prelude. (#144)
- `Olap` (`ctx.olap`) is `Clone`, and `query_as_result` returns the typed rows with their columns and `as_of_ts`. (#144)
- `#[rxferrix::test(olap)]` runs a test against the app's configuration with the analytics copy on, and `TestApp::configured_with(app::configure(), |o| ..)` changes a configured test app's options. (#144)

### Changed: check these when upgrading

- **The analytics copy takes less of the machine by default**: DuckDB's memory limit is a quarter of the memory (of the cgroup's limit when that is less) instead of DuckDB's 80%, and it runs on half the cores instead of all of them. `--olap-memory` and `--olap-threads` set them as before. (#142)
- **Analytics stay up while tables are rebuilt.** A table whose shape changed, or that is new, is built next to the tables queries read and replaces its old version when complete; the other tables keep following the data, and the rebuilt one is queried as it was until then. A rebuild of every table asked for from the dashboard (or `OlapService::request_rebuild`) works the same way, table by table, so `latest()` keeps working. One the copy needs (it fell too far behind, or the journal has a gap) serves the old copy as of its commit, and a query that must see a later commit (`latest()`, `at_least`) fails at once with `olap_unavailable` instead of waiting (one already waiting when the rebuild starts fails then). A query naming a column that a table being rebuilt will have but the served one doesn't yet gets `olap_unavailable` too, rather than a SQL error. `state` is `ready` during such rebuilds; only a server with no copy of its database yet (or after a restore) still answers `olap_unavailable` until the first one is built. (#142, #144)
- The first start of this version rebuilds every table of the analytics copy once, for the new columns, serving the old copy meanwhile. (#142)
- `chrono::DateTime<Tz>` and `NaiveDate` fields have new shapes, `Shape::Timestamp` and `Shape::Date` (they were `Shape::Text`): a `match` over `Shape` needs the two new arms, and one over `OlapValue` four (`UInt`, `Timestamp`, `Date`, and `List` for list parameters). Their analytics columns change from VARCHAR to TIMESTAMP and DATE, so SQL comparing them to strings may need a cast. (#142, #144)
- **Date and time index keys (see Fixed).** The first start re-keys the indexes and aggregates that have a `DateTime` field, in the startup transaction. After it, an older version refuses the database (key encoding v4), so keep a backup to go back; pagination cursors from before fail once with `cursor does not belong to this query`. `keys::index_key` takes the fields keyed by instant (`timestamps`); `IndexInfo::key` computes an index's key. (#143)
- `query_timeout` now covers the whole call: waiting for `at_least` / `latest()`, waiting for a free query slot (which had no limit), and running. Exports no longer take query slots; they have their own (`max_concurrent_exports`). (#142)
- A field whose name differs from an earlier one only by case (DuckDB's column names aren't case-sensitive) goes to `_extra` instead of being dropped. (#142)

### Fixed

- **Index ranges on `DateTime` fields compared text, not instants.** chrono writes a `DateTime` with only the fraction digits it needs, and index keys compared that text byte by byte, so `2026-11-30T22:00:00.500Z` sorted before `2026-11-30T22:00:00Z`: a range `[2026-11-29T22:00:00Z, 2026-11-30T22:00:00Z)` returned an order placed at `22:00:00.500Z` on the 30th, missed one at `22:00:00.500Z` on the 29th, and a query over the range wasn't rerun when such a document was written into it. `DateTime<FixedOffset>` values with different offsets were ordered by their local time, and equality only found the same offset. Fields of shape `Shape::Timestamp` (`DateTime<Tz>`, optional or not) are now keyed by instant in indexes and aggregate groups: ranges, `eq`, `order`, pagination and reactivity follow time, two offsets of one instant are equal, and missing and null still sort first. Documents keep their text; an aggregate's `DateTime` group reads back in UTC (`...Z`). Search and vector filters still compare the text. The first start of this version re-keys the indexes and aggregates that have a `DateTime` field, in the startup transaction (as for an index whose fields changed; a later change of a field to or from `DateTime` re-keys them too). The key encoding goes to v4: older versions refuse the database, and pagination cursors from before the upgrade fail once with `cursor does not belong to this query`. A cursor also fails so once the index's fields change (to or from `DateTime` included), rather than resuming at a position the rebuilt keys no longer mean. (#143)
- Analytics queries that run out of memory or spill space name the server's `--olap-memory` / `--olap-temp-limit` (DuckDB's own advice, a `SET`, can't be followed from a query). A `query_as` row that doesn't deserialize names its column, and a column named like a field but for case and underscores (`total_amount` for `totalAmount`) is logged as a warning, since an `Option` field would silently stay `None`. (#144)
- The analytics copy's `lagMs` was 0 whenever the copy was behind and caught up within a batch, and grew from the last commit applied rather than from the first one missing. It is now how long the oldest commit the copy doesn't reflect has been waiting, and 0 only when the copy is current, also during a rebuild of every table (which lets the journal go) and after a restart (the copy keeps its commit's time). (#142)
- A crash during a rebuild of every table could leave a copy that claimed to be the new one while holding the old tables (the copy's id was written before the tables). The id, the commit and the tables are now replaced in one DuckDB transaction. (#142)
- When the copy's file couldn't be opened because another process holds it, the server no longer deletes it to start over. (#142)

### Performance

- The analytics copy parses each document once instead of once per column, a batch deletes rows only when one it replaces may exist (an update or delete; new documents are inserted without scanning the table's ids), and the statements every batch runs are prepared once. In `bench_olap_table_size`, a batch of 100 inserts into a table of 1M documents takes 4.3 ms instead of 10.5 ms (100k: 4.4 instead of 7.8); patches stay at about 10.5 ms (1M) and 7.8 ms (100k); rebuilding 1M documents takes 2.2 s instead of 2.7 s. (These documents have no null fields; a document with one is read once more, to tell a missing value from one that didn't fit its column.) (#142)
- A rebuild no longer holds one SQLite read transaction for a whole table: it copies `rebuild_chunk` documents per snapshot, so the WAL can be checkpointed meanwhile, and keeps applying new commits between chunks. (#142)
- `query_as` deserializes rows straight from their values, without building a map per row. (#142)

## 0.20.2 - 2026-12-05

### Changed

- The dashboard's screens are laid out anew. The Overview sets its main numbers apart from the details under them; the function runner, the Scheduler and the Data page's collections are split into sections; sign-in, Account, Files, Backups and the administration pages share one style of headings, forms and empty states. Settings has links to each of its sections, which keep the edits not yet saved. On a phone, grids and controls no longer overflow the screen, and the dashboard follows the system's reduced-motion setting. (#140)

## 0.20.1 - 2026-12-04

### Performance

- Statements with `LIMIT ?` are planned once instead of on every run. SQLite (3.53 and later) planned such a statement again whenever a new limit was bound, and every run binds one: each index scan, aggregate read and log or job history page compiled its SQL anew. Every connection now has query planner stability on. Aggregate reads take about half the time (`get` of a group 17.6 to 7.3 µs), an index equality lookup 29 to 12 µs, fast queries next to a writer go from 190k to 300k/s, patches next to busy readers from 2.6k to 4.0k/s, and reading 100 documents then inserting from 8.8k to 10.5k/s. (#137)

- Scheduling a job writes it once. It was inserted, read back and replaced to copy its `_creationTime` into `scheduledAt`. Jobs run 17-20% faster in `bench_scheduler` (20,000 mutation jobs 7.2k to 8.7k/s, action jobs 6.2k to 7.3k/s). (#138)

- The execution log's writer lets entries gather for up to 5 ms instead of being woken by every call: inserts +4.4% at one writer, +3.2% at 64. The dashboard's live tail and log queries can see an entry up to 5 ms later. (#139)

## 0.20.0 - 2026-12-04

### Added

- **Traces of a call in the dashboard's Logs.** An expanded call shows where its time went: a bar splitting it between the steps it timed, the functions it called (`ctx.run_*`), waiting for the writer, the commit, and the rest of the function, then a timeline of each, with a selected nested call's own args, error and log lines. Calls made by another function are listed under it (the new **group nested calls** switch shows them as rows of their own). `log::step("POST api.stripe.com", fut).await` times a part of a function, such as a request to another service; `ctx.send_email` is timed as `send email`. Each execution log entry now carries its trace (`LogEntry::trace`: span ids linking a nested call to its caller, its steps, and a mutation's writer wait and commit); `LogFilter::top_level` leaves nested calls out, `Logs::trace` and `GET /api/admin/logs/trace/{traceId}` read one trace. Recording is plain data in the per-call log buffer: a plain call makes no ids and stores no steps. The time a call spends in the database (`ctx.db` reads and writes, decoding the documents it reads included, `ExecTrace::db_us`) is split out of the function's own time; it is timed with the CPU's cycle counter, which the benchmarks don't tell apart from not timing it.

- **Where a function's time goes, on the Functions page.** For the selected function and range: the average call per time bucket split into writer wait, commit, database, nested calls, timed steps and the function itself (or the slowest 5% of calls), a typical call next to a slow one with what makes the slow ones slow, and, when the writer wait spikes, when it did and which functions' mutations held the writer longest then. `Logs::phases` / `GET /api/admin/stats/phases` and `Logs::writer_holders` / `GET /api/admin/stats/writer` serve it.

- **Scheduled jobs linked to what scheduled them.** A job in the dashboard's Scheduler shows the execution that scheduled it (its trace on a click), the job and its `onComplete` mutation, then each attempt with where its time went. Each attempt is a top-level call with the job's id (`ExecTrace::job_id`, `LogFilter::job_id`, `jobId` on `/api/admin/logs`); a job row keeps the execution that scheduled it as `originSpan: { traceId, spanId } | null` (`ScheduledJob::origin_span`), also for a job scheduled from an action and for an `onComplete` mutation (the attempt it followed).

- **What a mutation made rerun.** A mutation that wrote something has a **Reruns** tab in the Logs: the subscription queries its commit made run again, on a timeline from the commit, with their subscribers, whether their result changed, and the index whose written key invalidated them; a query that reruns often for nothing is pointed out. The subscription manager keeps the last 5000 reruns in memory, each credited to the first commit that invalidated its query (`SubscriptionManager::reruns`, `GET /api/admin/reruns?ts=`); the commit's ts is on the mutation's log entry (`ExecTrace::commit_ts`).

### Changed: check these when upgrading

- `LogEntry` has a new public field, `trace: ExecTrace` (`Default` for an entry built by hand: `trace: Default::default()`), and `LogFilter` two new ones, `top_level` and `job_id`. `aux.db` gets nine nullable columns and two partial indexes the first time the new version opens it; an older binary still reads and writes the table.
- `ScheduledJob` has a new public field, `origin_span: Option<OriginSpan>`, and the generated `_scheduled_jobs` type a new `originSpan` (null in rows written before).
- A mutation's `duration_us` now starts when it gets the writer, so it includes the idempotency check and, for a scheduled job, the job's bookkeeping, both done holding the writer. It still doesn't include the time it waited for the writer, now recorded apart as `wait_us`, and an entry's `timestamp` is when it got the writer.

## 0.19.0 - 2026-12-04

### Added

- `rxferrix::permanent(err)` marks an action's error as one trying again can't fix (a missing setting, a request the remote service refused): a scheduled action or workflow step that fails with it isn't retried, whatever retries remain. The error stays what it was (a `UserError` keeps its code and message for a client); the job's recorded error reads `not retried: <message>`. (#136)

- `TestApp::storage()` and `TestUser::storage()`: the storage API an action has, as nobody or as a test user, so a test can store a file as a user uploaded it (`createdBy` is `user:<id>`) and read files and their metadata back. (#136)

### Changed

- Canceling a job or workflow that no longer exists does nothing, as for any finished one, instead of failing with `not_found`. Finished jobs leave `_scheduled_jobs` after an hour and finished workflows are deleted after the retention, so an app that saved the id to cancel it later (as the guides suggest) failed from then on. Ids aren't reused, so a missing one belongs to work that finished. The dashboard's cancel answers `alreadyFinished`. (#136)

- A call to a function that doesn't exist (or is internal, or of another kind) has `errorData = { "code": "function_not_found" }`, and one to a dev-only function on a server without `--dev` has `"dev_only"`, instead of `errorData = null`. The message and the 404 are unchanged. (#136)

- `serve` runs the pending migrations of tables that have no documents at startup, which only records them done, so a new database doesn't warn about migrations waiting until it runs with `--migrate` (`App::complete_empty_migrations`). A typed read that fails on a document of a table with migrations names them and how to run them, and `check` says that reads fail until they run. (#136)

- A dry run of a migration that fails while a migration it runs after isn't done (as in a chain dry-run together) is reported `blocked` with the failure and a note that it isn't conclusive, instead of `failed`, and `migrate --dry-run` exits successfully: the dry run reads the data without the dependency's changes, which the real run applies first. (#136)

- Messages: the slow-mutation warning also comes for a hold twice as long as the last one reported, within its minute; a sign-in email without a redirect URL offers only the code instead of a link it doesn't have; the shutdown and startup warnings about interrupted actions agree (retried with retries left, else failed, with the counts); the SMTP warning only comes from `serve`, not from offline commands; `env set` shows the bad name it got; `search = [a, b]` on a search index says that it covers one field. (#136)

- The guides cover what the second round of newcomers looked for: enforcing uniqueness in a mutation, searching several fields, renaming and removing a field in a migration, pending migrations in the dev loop, an optimistic change in a paginated list, `AuthStorage` for scripts, sign-in forms in React and Svelte, calling the app from another server, idempotent mutations on a domain key, how much one mutation may write, how subscribed queries rerun, and where the app is configured (`src/app.rs`). (#136)

### Fixed

- The mutation and query timeouts didn't stop a function whose only awaits were database calls: those never suspend, so the timer never got to fire, and a mutation inserting 60 000 documents committed after 6.5 s under the 5 s default, holding the writer throughout. Every database call now checks the deadline and fails with `MutationTimeout` / `QueryTimeout` once it has passed, and a function that ignores those errors and returns `Ok` is rolled back all the same. Migration batches, which run as mutations, are bounded the same way, except for the schema check over the whole table at the end of a migration. (#136)

## 0.18.1 - 2026-12-04

### Changed

- `QueryDb` and `MutationDb` are in the prelude, for helpers shared by queries and mutations (`async fn require_member(db: &QueryDb, ..)`); the functions guide has a section on them. (#132)

- Messages that told you to run `rxferrix migrate` (the schema check's error and warnings), `rxferrix backup` or `rxferrix restore` name the app's own command instead (`cargo run -- migrate` in development): the `rxferrix` command only creates and runs projects. `serve --dev` says when it doesn't write the TypeScript API because no output directory is set, as happens when the binary is started directly instead of with `cargo run`. (#132)

- `serve --dev` turns the sign-in rate limits off unless the app sets them with `AuthConfig::rate_limits`: the default 5 emails, then 2 a minute, per IP and per address, stopped a script signing in more than a few test users. The limits are documented in the auth guide, and a rate-limited auth request now has `{ "retryAfterSecs": n }` as its error data, as the dashboard's rate limits do, besides the `Retry-After` header. (#133)

- Arguments that don't decode (a missing one, a wrong type, an unknown enum value) now come with `errorData = { "code": "invalid_argument", "data": { "argument": "<name>" } }`, the code a failed `#[validate]` rule uses, instead of `errorData = null`, so a client can tell them apart and point at the field without parsing the message. The message and the 400 status are unchanged. A replayed mutation response (the same `requestId` after a reconnect) carries the same data. rxferrix now depends on `serde_path_to_error` directly (axum already used it). (#135)

### Fixed

- The `olap` feature didn't compile in a new app: rxferrix asked for duckdb `1.20000.0` as a caret range, so a new lockfile got duckdb 1.20001.0, which changed its Arrow stream to yield `Result`s. rxferrix now builds with 1.20001 and pins duckdb to that minor version (`~1.20001.0`), as the duckdb crate makes breaking changes in minor releases. A chunk DuckDB fails to fetch during a Parquet export is now an ordinary query error instead of a caught panic. With it, a column whose type is `NULL` (`SELECT NULL AS x`) is `null` in query results and exports, where it failed with a server error. (#129)

- `restore` wrote `auth_secret.key` from an archive made with `--include-secret` with the default file mode (usually 0644, readable by every user of the machine) instead of 0600. A restore, also one from a replica, that leaves the data directory without a key now warns that the server will create a new one, which signs everyone out and makes the secrets saved in the dashboard settings unreadable, and one that keeps a key already there notes that it must be the key the backup was made with. A key restored by an earlier version keeps its mode: `chmod 600 <dir>/auth_secret.key` (the server warns about it at startup). (#130)

- An id of another table, sent where a function takes an `Id<T>`, was a server error: a 500 with the message `Server Error` outside `--dev`, logged as a failure of the function. It is now the user error `invalid_id` (a 400 with `{ "id", "table" }` as data), from `ctx.db.get`, `replace`, `patch` and `delete`, and from the `_raw` forms for an id of no table or a malformed one. (#131)

- The todo example's `set_image` deleted a file that isn't an image and then returned an error, which rolled the deletion back and left the file stored. It now deletes it and returns `false`. The file storage guide shows the pattern, with how to check who uploaded a file and its content type. (#134)

- The guides cover what newcomers had to find in the source: the core client in scripts (`localQueryState()`, signing in, uploads, connection state) and in projects the generator didn't create, environment variables, sent emails, fake HTTP services and migrations in tests, `AuthConfig::passwordless()` and calling a mutation from `on_sign_in`, the derives a table field's type needs, calling HTTP APIs from actions, and the `Order` name. PROTOCOL.md no longer says the email request endpoints always answer `{}`. (#134)

## 0.18.0 - 2026-12-03

### Added

- **Argument validation.** `#[validate(trim, length(1..=32), pattern = "[a-z0-9-]+")] name: String` checks an argument before the function runs, on every call through rxferrix (clients, `ctx.run_*`, tests, and scheduled jobs and crons when they run; not on a `#[workflow]`, whose arguments are only read once it runs), instead of `let name = name.trim().to_string(); if name.is_empty() || .. { return Err(..) }` at the top of the body. The rules run in the order written: `trim` (removes surrounding whitespace), `non_empty`, `length(..)` (characters of a string, items of a list, bytes of `Bytes`), `range(..)` for numbers, and `pattern = ".."`, a regular expression the whole value must match, checked at compile time. `None` passes. A failure is the user error `invalid_argument` with a message naming the argument (`name must have 1 to 32 characters`) and `{ "argument": "name" }` as data; `code = ".."` / `message = ".."` replace them for that attribute's rules. A rule on a type it doesn't apply to is a compile error at the rule. The template, the todo example and the chat example's `rename` use it. rxferrix now depends on `regex-automata` and `regex-syntax` (the parts of `regex` it is built on). (#127)

- **Schedules written as code, and lengths of time as units.** `RxFerrix::new().schedule(|s| { s.mutation::<purge_completed>().named("purge-completed").hourly(); })` declares a cron without writing its expression: `every_minute`, `every_minutes(n)`, `hourly`, `hourly_at(m)`, `daily`, `daily_at("09:00")`, `weekdays_at(..)`, `weekly_on("Mon", ..)`, `monthly_on(1, ..)`, `cron("<expr>")` and `every(5.minutes())` (an interval), with `.timezone(..)`. Each entry is the same `_crons` row as the matching `.cron(..)`, so switching changes nothing stored (keep the name with `.named(..)`; the default is the function's path). The row keeps the expression as text: an old one written another way (`0 00 9 * * *` for `daily_at("09:00")`, which writes `0 0 9 * * *`) counts as a change, so its next run is computed again from the time of the switch. Functions with arguments use `mutation_with` / `action_with`; an entry without a frequency is an unused-`must_use` warning, and an out-of-range value (`daily_at("25:00")`, or `every_minutes(7)`: the minutes must divide the hour) stops `App::open`. `5.minutes()`, `1.days()`, `1.5.hours()` (`TimeUnits`, in the prelude) make a `TimeSpan`, which goes wherever an app passes rxferrix a length of time (`run_after(5.minutes(), ..)`, `session_ttl(30.days())`; an `Option<Duration>` takes `.into()`) and moves a timestamp: `ctx.now() - 1.days()`. Timestamps stay `f64` milliseconds. `const TTL: TimeSpan = TimeSpan::seconds(4);` for constants. The examples use both. (#126)

- **Tests that get the app's configuration.** The app's configuration moves into one function, `#[rxferrix::app] pub fn configure() -> RxFerrix`, which `main` runs (`app::configure().run()`), and `#[rxferrix::test] async fn adds_a_task(t: TestApp)` gets a fresh test app built from it: the same auth methods, crons, intervals, workpools, guard and storage limits. Nothing leaves a test: emails go to the dev mailer instead of a configured SMTP server or mailer, files stay in the temp directory, and the web files and `on_start` hooks are left out. Before, `TestApp::new()` had none of them unless the test repeated them. The test runs on its own runtime (no Tokio dependency needed), may return `Result<()>` for `?`, and keeps `#[ignore]` / `#[should_panic]` (only a panic of the body counts, not one while setting up the app). `TestApp::configured(builder)` builds the same app by hand. `result.assert_user_error("code")` (`rxferrix::testing::AssertUserError`) checks for a user error with that code and returns it, and fails the test on success or on another error. `rxferrix new` apps start with `src/app.rs` and `src/tests.rs`; the todo and chat examples use both. (#125)

- **Index lookups by value.** `ctx.db.query::<Member>().by(Member::by_channel_user, (channel, user))` replaces `.with_index(Member::by_channel_user, |q| q.eq(Member::channel, channel).eq(Member::user, user))`; `.by(Member::by_channel_user, channel)` takes a prefix. The values go to the index's fields in order, and the compiler checks each against its field's type: `#[table]` now types each index handle with its fields (`Index<Member, (Id<Channel>, Id<User>)>`). `with_index` stays for ranges, and for an index whose handle keeps no field types: one over a field stored through `#[serde(with)]` / `serialize_with` or with serde attributes inside a `cfg_attr`, or over more than 8 fields. The examples use `by` wherever they only compared for equality. (#124)

- **The signed-in user as a parameter.** `pub async fn leave(ctx: &MutationCtx, SignedIn(user): SignedIn, channel: Id<Channel>)` replaces `let user = ctx.auth.require_user()?;` at the top of the function. The macros fill it from the caller's identity before decoding the arguments, so a signed-out caller gets `unauthenticated` first; it isn't an argument, so clients, `ctx.run_mutation` and `TestApp` calls pass only `channel`, and the generated TypeScript is unchanged. Scheduled jobs, crons and workflow steps run with no identity, so such a function fails there, as `require_user` did. `SignedIn` is in the prelude (and `rxferrix::auth`); it derefs to `Id<User>`. The macros read the type written `SignedIn` or `rxferrix::auth::SignedIn` (not `auth::SignedIn`). Queries, mutations and actions take it; a workflow can't (compile error). The chat example uses it everywhere it called `require_user`. (#123)

- **Typed patches.** `ctx.db.patch(id, patch!(Member { last_read_at: ctx.now() }))` names fields as the struct does, and the compiler checks them: a field the table doesn't have, a value of the wrong type, or a patch of another table doesn't build. Before, a patch was `json!({ "lastReadAt": ... })`, keyed by JSON names and checked only at runtime. `field` alone is shorthand for `field: field`, a plain value fills an `Option` field, and an integer literal takes the field's type; `Patch::new().set(Member::last_read_at, now)` builds one step by step. Values are serialized the way the table stores them, through `#[serde(with = ...)]` when a field has it; a `#[serde(flatten)]` field can't be patched. `patch!` and `Patch` are in the prelude. (#122)

### Changed: check these when upgrading

- The prelude adds `TimeSpan` and `TimeUnits`, whose `.millis()`, `.seconds()`, `.minutes()`, `.hours()`, `.days()` and `.weeks()` now exist on integers and `f64` wherever the prelude is imported. A file that also imports another crate's trait with those names (`time`'s `NumericalDuration`) gets an ambiguity error at such a call: import one of them by name. A type of your own named `TimeSpan` takes precedence over the glob import, and is unaffected. (#126)
- `run_after`, `RxFerrix::interval` / `SchedulerOptions::interval` / `CronSpec::interval`, the `backoff`s, `WorkflowCtx::sleep`, `TestApp::advance_time`, the storage contexts' `get_signed_url` / `get_download_url` / `get_download_url_with`, the `AuthConfig`, `JwtProvider` and `StorageConfig` setters that take a length of time (`session_ttl`, `upload_url_ttl`, `leeway`, ...; not the `Option<Duration>` ones, `sweep_interval` and `keep_deleted`) and `ScheduledBackup::cron` take `impl Into<Duration>` instead of `Duration`. An argument whose type came from the parameter (`Default::default()`, `x.into()`) needs its type written out. (#126)
- `rxferrix` exports two new attribute macros at its root, `app` and `test`. A module with `use rxferrix::*;` (a glob of the crate root, not the prelude) now gets `rxferrix::test` for `#[test]`, and a new `rxferrix::time` module that makes `time::...` ambiguous next to the `time` crate: import what it uses by name instead. The prelude doesn't include them. (#125, #126)
- An index handle's type now names its fields: `#[table]` declares `Member::by_user` as `Index<Member, (Id<User>,)>` instead of `Index<Member>`. Code that wrote the type out (`let i: Index<Member> = Member::by_user;`, a function taking `Index<Member>`) needs the field tuple, or to be generic over it (`Index<Member, K>`). `Index::new` still makes an `Index<T>` for `with_index`. (#124)
- Index ranges, search filters and vector filters serialize a bound with the field's `#[serde(with)]` / `serialize_with` codec, as an insert stores it. They used the value type's own `Serialize`, so a bound on such a field didn't match what was stored. (#124)
- A function parameter whose type is written `SignedIn` (or `rxferrix::auth::SignedIn`) is now the signed-in user, not a client argument. An app with its own type called `SignedIn`, imported by that name and taken as an argument, gets a compile error saying so: write its path (`models::SignedIn`) or rename it. (#123)
- `ctx.db.patch` still takes a JSON object (`json!({ ... })`), but its parameter is now `impl IntoPatch<T>` instead of `serde_json::Value`. A call whose argument got its type from that parameter (`value.into()`, `serde_json::from_value(v)?`) needs the type written out: `Value::from(...)`, `from_value::<Value>(v)?`. (#122)
- `Field::new` requires `V: Serialize` (the handle now serializes the field for typed patches). Only hand-written table expansions call it; `#[table]` generates the right constructor for fields with `#[serde(with)]`, `flatten` or `skip`. (#122)

## 0.17.0 - 2026-11-26

### Changed

- The dashboard tells user errors from server errors. Before, its charts and counts added them together, so a function rejecting bad input looked like a failing server. A user error is a `UserError`, invalid args or an unknown function: the caller's doing. A server error is a bug, a panic, a timeout or a failed commit. The execution log already records which kind each failure is. (#121)
  - **Overview:** the Function Calls and Failure Rate charts draw server errors (red) and user errors (amber) as separate lines, and the failure rate gives both percentages. "Most errors" ranks functions by server errors, then user errors, in a column each; each count links to the Logs page filtered to that function and outcome. "Busiest functions" colours its Errors count red when any were server errors and amber when all were user errors.
  - **A function's Activity:** the totals count server and user errors separately, and the calls chart stacks the two kinds in their own colours.
  - **Logs page:** it takes `?outcome=userError|serverError|success`.

## 0.16.0 - 2026-11-24

### Security

- url 2.5.9: fixes RUSTSEC-2026-0592, a stack overflow in `Url::origin()` on nested `blob:` URLs. rxferrix's own calls (CORS origins in the settings, redirect targets in auth) check that the scheme is `http` or `https` first, and its dependencies don't call it, so it wasn't reachable here. (#120)

### Changed: check these when upgrading

- **The recorded mutation responses moved to another table.** The responses kept for about ten minutes so that a mutation resent after a reconnect runs once are now in `_mutation_responses` (one packed row per commit, more when the responses are large) instead of `_mutation_dedup` (one row per response); the rows move over when the database first opens, and a takeover from an earlier version carries them as before. The server now keeps an index of them in memory: 20 to 40 bytes per WebSocket mutation of the last ten minutes, loaded when the database opens. That is 13 to 23 MiB at 1,000 mutations a second, 130 to 230 MiB at 10,000 (6 million responses, loaded in under a second), and after ten minutes at the 42,000 a second the benchmark below sustains, its process (server and load generator together) used 1.3 GiB, with 421 MiB in the table. Going back to an earlier version loses those ten minutes of responses: a mutation resent across the downgrade can run twice, and a takeover by an earlier version stops at its last step and serves the database as it was. (#119)
- **A group commit can hold more and stay open longer.** Up to 4096 mutations (from 256), and four times as long as the last commit took when that is more than 4 ms, up to 32 ms. Nothing changes while the queue stays under 256 mutations and empties within those 4 ms. With a constant queue, a mutation's result can now wait up to 32 ms for its group where it waited 4 ms (so subscribers see such a writer's commits in larger steps), and throughput is higher (below). `rxferrix::db::MAX_BATCH_AGE` is now that 32 ms bound; the 4 ms is `BATCH_AGE`. (#119)

### Performance

- Mutations over WebSockets are about twice as fast under load on a disk where a commit's fsync takes milliseconds. Measured with the new `bench_transfer` (a mutation that reads two of 100,000 accounts and writes both; 64 sockets with 40 calls in flight each; encrypted btrfs NVMe SSD, commits waiting for the disk, about 3 ms per fsync; medians of three 8-second runs on a new database): 13.3k to 28.3k transfers/s with accounts picked uniformly (p50 latency 181 ms to 60-105 ms: it varies from run to run, 80 ms the median of 16 later runs, which gave 26.9k/s) and 22.2k to 52.5k/s with most transfers between a few hot accounts (110 to 49 ms, steady; 51.2k/s in those later runs). With 1024 sockets and 3 calls in flight each: 9.0k to 20.1k/s and 13.2k to 30.3k/s. Without waiting for the disk: 16.0k to 30.1k/s and 28.2k to 49.4k/s. On tmpfs (no disk cost at all): 36.6k to 50.1k/s and 40.2k to 60.8k/s. Kept up for minutes, the hot-account case averaged 20.3k/s over 5 minutes before and 41.9k/s over 12 minutes now. Two changes (#119):
  - The responses recorded for retried mutations are written as one packed row per commit (about 15 bytes per response). One row per response, keyed by session, wrote a B-tree page for every session with a mutation in the commit. This is the whole gain on tmpfs, and 13.2k to 17.5k/s and 22.2k to 35.2k/s of the btrfs figures.
  - A group commit stays open four times as long as the last commit took (see above): the rest on btrfs, nothing on tmpfs. Groups went from 230 transfers and 7 ms in the commit to 1800 and 22 ms. One-insert mutations in process (`bench_writes`): 46.4k to 68.2k/s with 1024 writers (p99 27 to 19 ms), unchanged at 64 and 256 writers.

### Fixed

- **A mutation could keep part of its writes after SQLite ended its transaction.** SQLite ends a transaction by itself on some errors (a full disk, an I/O error). A mutation that didn't stop at that error, or the next one in the same group commit, then wrote statement by statement outside any transaction: documents and journal rows were kept at a ts the database never reached, while the callers were told that the commit had failed (and, with an idempotency key, a success could be recorded for writes that were gone). Now nothing commits on the writer connection while a group is open except the group itself, and a group that lost its transaction fails as a whole. (#119)
- A busy server no longer stalls once a minute while the execution log is trimmed. The log was trimmed to `max_rows` only on a timer; at 50,000 mutations a second that deleted up to 3 million rows at once, and mutations waiting for the same disk fell from 50k/s to 2k/s for 4 to 5 seconds (21k/s to under 1k/s before this release's other changes). It is now also trimmed whenever an eighth of `max_rows` (and at least 512 rows) has been written since the last time. (#119)

## 0.15.0 - 2026-11-20

### Changed: check these when upgrading

- **Commits wait for the disk by default.** `--fsync-commits` (`AppOptions::fsync_commits`, `RXFERRIX_FSYNC_COMMITS`) is now on, so a power loss or OS crash no longer loses acknowledged writes. Files uploaded to local storage are synced to the disk before the upload is answered too (they weren't even with `--fsync-commits`), as are offline imports' blobs and backups written to a local directory. `TestApp::new` and `TestApp::with_auth` keep commits off the disk: their data is temporary. Each write is acknowledged about one fsync later (about 1 ms on an NVMe SSD), and one writer alone gets about 1k mutations/s; concurrent writers share each fsync. `--fsync-commits=false` brings back the previous behavior. Point-in-time restores and takeover copies still replay without waiting for the disk, and are synced before they replace the database. (#118)

### Performance

- Group commit takes up to 256 mutations and 4 ms per batch, from 64 and 2 ms. With commits waiting for the disk, the batch size had capped throughput at about 23k one-insert mutations/s; it now reaches about 45-47k/s with 256 writers. Throughput with 16 and 64 writers is unchanged; p99 latency at 64 writers rose from 3.5 to 4-5 ms in the same benchmark. (#118)

## 0.14.1 - 2026-11-20

### Security

- lettre 0.11.24 (the SMTP client of the email sender): fixes RUSTSEC-2026-0560 to 0565. The ones that matter most here: an address with a quoted local part, which sign-up accepts, could have its verification or password-reset email delivered to another mailbox (0563), and a bare CR or LF in a message's content could inject SMTP commands (0561). The others are STARTTLS response injection by a man-in-the-middle, unbounded buffering of a server's reply, and a panic on a display name containing CR or LF. rustix 1.1.6 (RUSTSEC-2026-0486). (#117)

## 0.14.0 - 2026-11-20

### Added

- The dashboard's Account page lists the administrator's own sessions (browser, IP, last use, expiry), marks the current one, and can revoke the others; it is backed by the new `_system/dashboard:my_sessions` query. (#116)

### Fixed

- The dashboard's session lists (Users and Account) show a session as expired once its expiry passes while the page is open, instead of only after the list next changes. (#116)

## 0.13.1 - 2026-11-11

### Fixed

- The dashboard drew `://` and other character runs as ligatures with a ligature font (JetBrains Mono, which `ui-monospace` resolves to on many Linux desktops), so `https://example.com` looked like it had one slash. Monospace text shows as typed. (#115)

## 0.13.0 - 2026-11-11

### Changed: check these when upgrading

- **`admin` commands are offline.** `admin create`, `admin reset-password` and `admin disable-2fa` refuse a data directory a server is using; stop the server first. A running server still creates its first administrator through the setup link it prints. Changing an administrator's password therefore needs the server stopped. (#100)
- **Float fields store floats.** A whole number written into an `f32` or `f64` field as a JSON integer is stored as a float, and untyped bounds on such fields (dashboard filters) compare as floats. Documents already holding an integer in a float field are not rewritten: until they are written again, `eq` and range queries on that field, and dashboard filters, do not find them. (#101)
- **Refresh tokens.** A session's next refresh token is derived from the current one with the server's key. A refresh asked again within `refresh_reuse_grace` (10 s) gets the same new token instead of `stale_refresh_token`, so an answer lost on the network no longer ends the session. The client sends an unanswered refresh again after 3 and 6 seconds. (#108)
- **Stored secrets stay with their destination.** A stored SMTP password is kept only for the same host, scheme and `tls` setting, and a stored OAuth client secret only for the same kind and issuer. Changing those asks for the secret again. (#106)
- **Path rate limits** match the path as the file server reads it (percent-decoded, without empty and `.` segments). (#106)
- **`Listen::Acme` and `Listen::CertFiles`** have a new `public_port` field. With `--public-url https://…`, the HTTP redirect goes to that URL's port instead of the port bound. (#105)
- **Client messages.** A `ModifyQuerySet` lists removes before adds. Arguments that fit in no message, and the query that would take a socket past 8 MiB of watched arguments, are refused with `args_too_large` before anything is sent. (#112)
- **A restore that cannot be finished stops startup** with an error that says where its files are, instead of starting on a half-restored directory. Running `restore` again abandons it. (#104)
- **Dependencies.** rusqlite 0.41 (SQLite 3.54.1), zstd 0.14.3, tokio 1.54.1, arrow and parquet 60.1. (#102, #103)
- **Minimum Rust version** is declared: 1.95.

### Fixed

- A subscribed query that timed out and was retried after another commit left its old error in place: debug builds stopped the subscription manager, release builds could send the timeout again. (#98)
- A scheduled action's retry delay overflowed after many attempts and kept the server from starting; a workflow whose step's job had moved to the history could not end. (#99)
- A restore that failed while moving files deleted what it had not moved yet. Restores applied at startup now prune old `pre-restore-*` copies. (#104)
- With `--https` on remapped container ports, the HTTP redirect pointed at the internal port and the image's health check never passed. The redirect listener answers `GET /api/health`, and `health` reads `RXFERRIX_HEALTH_URL`. (#105)
- A sign-in in flight during a password reset or a user deletion still got a session. (#106)
- The external JWT cache grew with every write to a cached user's document. (#106)
- A directory import with a bad file left the tables before it imported; the `import` command cut off the cleanup of unfinished uploads. (#107)
- Query-set changes queued while a connection waited for a slow query were not counted against any size cap. (#110)
- A `*/` in a doc comment broke the generated TypeScript. (#111)
- The client reconnected several times a second when the server refused a message for its size; mutations could settle against the previous socket's results after a reconnect with an expired token; a completed mutation could wait for ever on a client watching nothing. (#112)
- The dashboard's data grid unticked selected rows on every write to the table; revoking a session and cancelling a queued job happened on one click. (#113)
- List thumbnails in the dashboard's Files page stayed broken after a rate-limited request. (#97)
- The `systemd-run` examples in `deploy/rxferrix.service` could hand the state directory to another user. (#109)

### Added

- A `cargo audit` workflow, on lockfile changes and weekly. (#103)
- A CSV export for spreadsheets in the dashboard and at `GET /api/admin/export/{table}?format=csv&spreadsheet=true`: text that would run as a formula gets a leading `'`. (#113)
- Documentation of the replication and restore options. (#109)
- `SECURITY.md`, this changelog, and a CI check of the minimum Rust version.

## 0.12.0 - 2026-11-07

### Changed

- The dashboard was restyled, and documents are edited as a form built from the table's type. (#96)

## 0.11.0 - 2026-11-07

### Performance

- Aggregate range reads are bounded by their end key. (#73)
- Search and vector entries are not rebuilt when their fields are unchanged; search filters are matched inside FTS5, which rebuilds filtered search indexes once on upgrade. (#74, #83)
- Result diffs are computed in the query runner instead of in socket writers. (#75)
- Less work per commit on the write path and in the subscription manager. (#76, #77, #78)
- Call responses are serialized without copying their results; a call's arguments are logged without serializing all of them. (#79, #85)
- Verified external JWTs and their users are cached. (#81)
- Used upload tokens are indexed by expiry. (#82)
- Filtered scans with a small limit read in growing batches. (#84)
- The dashboard's function stats are grouped in memory. (#87)
- The analytics copy applies commits as they arrive. (#88)
- A backup's copy is rewritten only when its journal was large. (#89)
- A round of due scheduled actions is claimed in one write transaction. (#90)
- Exported and imported files are copied without holding them in memory. (#91)

### Fixed

- Search indexes of tables no longer defined in code get their filter tokens on upgrade. (#94)
- An import's multipart upload is aborted when its copy is dropped. (#95)

## 0.10.2 - 2026-11-02

### Fixed

- The sign-up check runs when a magic link is requested. (#72)

## 0.10.1 - 2026-10-30

### Fixed

- WebSocket subscriptions count as query cache lookups in the metrics. (#70)

## 0.10.0 - 2026-10-30

### Added

- `rxferrix dev`: a development runner that rebuilds the app when its Rust sources change. (#59)
- Jitter on scheduled action retries. (#60)
- Slow queries and mutations are shown in the dashboard. (#61)
- Benchmarks over real sockets, and a musl benchmark run. (#62)

### Changed

- New document ids grow with time (a millisecond timestamp, then random bits). `_storage` ids stay fully random. (#67)
- mimalloc is the global allocator by default (feature `mimalloc`). (#63)
- The README was rewritten and the documentation expanded. (#58)

### Performance

- Session checks of access tokens are cached. (#64)
- Connections are checked for an update starting from the query that blocked the last check. (#65)
- A slow client's updates stay merged in its mailbox until its socket has room. (#66)

### Fixed

- HNSW nodes left unreachable by concurrent inserts are reconnected. (#69)

## 0.9.0 - 2026-10-29

### Security

- An email code's guess budget carries over when the code is issued again. (#19)
- Pre-registered accounts: the gaps left when someone registers an address they do not own are closed. (#20)
- Rate limits count IPv6 callers by /64, and concurrent password hashing is capped. (#21)
- Proxy headers are trusted only from the proxy's addresses (`--trust-proxy-from`). (#22)
- WebSocket messages and a socket's live query arguments have size limits. (#23)
- HTTPS serving sends HSTS, redirects only to known hosts, and stored profile picture URLs are filtered. (#24)

### Fixed

- `db.patch` rejects keys that are not fields of the table. (#25)
- A takeover lets go of the data directory only after every database connection closed; it copies only the journal delta at the handover. (#26, #31)
- Restores are checked the way `serve` opens the database, and file swaps are crash-safe. (#27, #48)
- Scheduled actions survive deploys, and crons stay on time. (#28)
- A workflow whose engine job fails is marked failed. (#29)
- Replication ships commits while snapshots are taken, and notices lost segments. (#30)
- Subscriptions that timed out run again on a timer. (#32)
- One connection can no longer hold the subscription frontier indefinitely. (#35)
- Client: query results are frozen so they cannot corrupt the diff base; auth races are closed; a mutation the server would no longer recognize is not sent again. (#36, #37, #38)
- Dashboard: five UI races and traps. (#39)
- TypeScript codegen: output directory from the environment, optional fields, function docs, 64-bit integers. (#40)
- Macros: clearer errors for types that cannot cross the wire, and two silent mistakes are refused. (#42)
- Document writes are atomic per operation. (#47)

### Added

- Shorthands for errors meant for the client (`ensure_user!` and friends). (#43)
- `chrono` and `uuid` features. (#44)
- React and Svelte can keep the previous result while a query's new arguments load. (#46)
- One-parameter functions take their argument bare. (#51)
- Let's Encrypt and thumbnails are optional features. (#54)
- Client, testing and type mapping guides. (#50)

### Performance

- Three costs taken off the subscription hot paths; query results are prepared in the runner tasks. (#33, #52)
- Backfills stream documents instead of loading whole tables. (#34)
- Point-in-time restores fetch segments in parallel. (#49)

## 0.8.0 - 2026-10-27

### Performance

- Document and execution log counts are faster. (#16)
- Scheduler bookkeeping is batched during replication. (#17)
