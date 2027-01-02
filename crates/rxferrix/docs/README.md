# RxFerrix documentation

The documentation of the RxFerrix version in this directory's crate, for reading offline. `rxferrix docs`, run in an app, prints where the app's copy is.

A link that starts with `/` is relative to this directory and leaves out the extension: `/guide/functions#validate-arguments` is that section of `guide/functions.md`. An underscore in front of a section number (`/CONTRACT#_1-9-migrations`) is only part of the anchor: look for the heading "1.9 Migrations".

## Build

| Page | Read it to |
| --- | --- |
| [getting-started.md](getting-started.md) | Create an app and learn what its files are for. |
| [guide/concepts.md](guide/concepts.md) | Understand queries, mutations, actions, transactions, and subscriptions. |
| [guide/functions.md](guide/functions.md) | Define tables, indexes, and functions; validate arguments; paginate; return errors. |
| [guide/types.md](guide/types.md) | See how Rust types look in TypeScript, and define types of your own. |
| [guide/clients.md](guide/clients.md) | Read and change data from React, Svelte, or a script; optimistic updates; server rendering. |
| [guide/auth.md](guide/auth.md) | Add sign-in, check access to documents, and send email. |
| [guide/file-storage.md](guide/file-storage.md), [guide/binary-data.md](guide/binary-data.md) | Upload and serve files; pass bytes through functions. |
| [guide/organizations.md](guide/organizations.md) | Give each customer a database of its own, on one or several servers. |
| [guide/scheduler.md](guide/scheduler.md) | Run work later or on a schedule, with retries and concurrency limits. |
| [guide/workflows.md](guide/workflows.md) | Run durable multi-step operations that sleep or wait for events. |
| [guide/search.md](guide/search.md), [guide/aggregates.md](guide/aggregates.md), [guide/analytics.md](guide/analytics.md) | Search text and vectors, keep live counts and sums, and query a columnar copy with SQL. |
| [guide/environment.md](guide/environment.md) | Keep API keys and settings in `ctx.env`. |
| [guide/migrations.md](guide/migrations.md) | Change a table that already holds data. |
| [guide/testing.md](guide/testing.md) | Test functions, jobs, email, and external services with `TestApp`. |
| [guide/dashboard.md](guide/dashboard.md) | Use the admin dashboard. |
| [guide/things-to-know.md](guide/things-to-know.md) | Know the guarantees, limits, and common mistakes. |

## Operate

| Page | Read it to |
| --- | --- |
| [operations/deploying.md](operations/deploying.md) | Deploy, configure TLS and proxies, and add HTTP routes. |
| [operations/zero-downtime.md](operations/zero-downtime.md) | Update a running app. |
| [operations/scaling.md](operations/scaling.md) | Choose between a bigger machine, followers, several servers, and a database per organization. |
| [operations/followers.md](operations/followers.md) | Serve queries and subscriptions from other machines. |
| [operations/several-servers.md](operations/several-servers.md) | Go on when a machine fails: servers that elect their primary. |
| [operations/server-key.md](operations/server-key.md) | Replace the key that signs sessions and encrypts secrets, when someone else may have it. |
| [operations/backups.md](operations/backups.md) | Back up, replicate, and restore. |
| [operations/monitoring.md](operations/monitoring.md) | Read logs and metrics. |
| [operations/upgrading.md](operations/upgrading.md), [CHANGELOG.md](CHANGELOG.md) | Move to another RxFerrix version. |

## Look up

| Page | Read it to |
| --- | --- |
| [reference/cli.md](reference/cli.md) | Find a command or option. |
| [CONTRACT.md](CONTRACT.md) | Find an exact Rust signature or behavior. It is long: search it. |
| [PROTOCOL.md](PROTOCOL.md) | Speak the WebSocket or HTTP protocol without the client packages. |
| [DESIGN.md](DESIGN.md) | See how RxFerrix works inside. |
