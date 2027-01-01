# Read-only followers

A follower is a second server, on another machine, with its own copy of the data. It answers queries and live subscriptions; the main server (the *primary*) stays the only one that writes. Add followers when queries and subscriptions need more CPU than one machine has. For an app that goes on when a machine fails, use [several servers](/operations/several-servers) that elect their primary. [Scale an app](/operations/scaling) compares them. They don't make writes faster: every commit still goes through the primary, and each follower applies all of them.

A client of a follower can do what a client of the primary can, so a load balancer can send any request to any server.

- **Queries and subscriptions** run on the follower. Each result is the state of the data after one commit, in the primary's order, some milliseconds later than on the primary (on a fast network; add the network's delay).
- **Mutations and actions** are sent to the primary, which runs them. The follower answers once it has their commits too, so a client that awaited a write sees it in its next query *on that follower*. The client library keeps one connection and always does. Separate HTTP requests may reach another server, which can be a moment behind: if that matters, have the load balancer send each client to the same one (sticky sessions).
- **Signing in, uploads, and the dashboard's API** are passed on to the primary in the same way. See [What the primary does](#what-the-primary-does).

## Start a primary and a follower

On the primary, choose an address for followers, on a private network if there is one:

```sh
./my-app serve --dir /var/lib/my-app --http 0.0.0.0:8090 \
  --public-url https://app.example.com --followers 0.0.0.0:8091
```

On the other machine, make a data directory with the primary's `auth_secret.key`, and start the same binary:

```sh
install -d -m 700 /var/lib/my-app
scp primary:/var/lib/my-app/auth_secret.key /var/lib/my-app/
./my-app serve --dir /var/lib/my-app --http 0.0.0.0:8090 \
  --public-url https://app.example.com --follow primary.internal:8091
```

The follower copies the database, then starts serving. While the copy is made, the primary goes on serving, and needs free disk space for one more copy of the database.

The two servers prove to each other that they have the same `auth_secret.key`, and the connection is encrypted (TLS 1.3). There are no certificates to manage. A server without the key gets nothing. Still, let only your followers reach the port: it is no public endpoint. Whoever has `auth_secret.key` can also sign in as any user, so copy it over a secure channel, and [replace it](/operations/server-key) if someone else gets it.

Give a follower the same auth, storage, and app options as the primary. `--followers`, `--replicate-to`, `--backup-every`, `--olap`, `--takeover`, and `--migrate` belong on the primary and are refused with `--follow`. The scheduler, crons, and `on_start` hooks run on the primary only.

## What the primary does

A follower passes these requests on over its own encrypted connection. Nothing needs to be routed to the primary.

| Request | Answered by |
| --- | --- |
| `/api/auth/*` | The primary: signing up, in, and out, refreshing a session, OAuth, administrators' sign-in. |
| `/api/storage/upload` | The primary. |
| `/api/storage/{id}` | The primary, which has the files. With `--storage s3://…`, the follower itself, from the bucket. |
| `/api/admin/*` | The primary. The dashboard at `/_/` on a follower shows the primary's logs, statistics, and jobs, and the tables as the follower has them. Queries that run on the follower are not in the primary's logs. |
| Mutations and actions, also `app.mutation(..)` and `app.action(..)` in [custom routes](/operations/deploying#add-http-routes-or-startup-services) | The primary. |

If the primary is far from the follower, serving large files this way costs the traffic twice. Use S3 storage, or route `/api/storage/*` to the primary in your proxy.

**Client addresses.** The follower tells the primary each client's IP address, for its session records and its limits on sign-ins and uploads. Behind a proxy, [trust its client IP header](/operations/deploying#configure-client-ips-and-request-limits) as on the primary: settings from the dashboard apply to followers too. Rate limits set in the dashboard and `--max-sockets` count on each server by itself.

**External JWTs.** With [external JWTs](/guide/auth), the primary creates a new user at their first request to any server. While the primary is away, users who have been there before can connect. New ones are refused as if their token were invalid.

## Health checks

`GET /api/health` on a follower answers 503 with `"status": "stale"` when its data is more than `--follow-stale-after` (60 seconds) behind the primary's: it can't reach the primary, or commits come faster than the network or its disk takes them. It also does so after a start until it has caught up once. Use it to decide where your load balancer sends clients, not to restart the process: a restart doesn't bring the primary back. A stale follower goes on answering queries, from the data it has.

Clients that are connected already stay on a stale follower until its connection ends or your load balancer closes it.

## When something fails

- **The connection is lost.** Each side notices within about 15 seconds, also when the other machine vanished without a word. The follower connects again by itself and continues where it was.
- **Calls while the primary is away.** A mutation sent through the client library waits, for up to 5 minutes, and then runs once. An action, or a mutation over plain HTTP, waits up to 5 seconds, which covers a restart or a handover, and then fails with `primary_unavailable`: it did not run. If the connection broke while it was under way, it fails at once with `primary_lost`: it may have run.
- **Signing in while the primary is away.** Clients that are signed in stay so, and their tokens go on working on the follower until they expire (15 minutes by default). A sign-in, a refresh, or an upload waits up to 5 seconds for the primary, which covers a restart or a handover, and then fails with `primary_unavailable`, or with `primary_lost` if it may have been carried out. A refresh whose answer got lost is asked for again when the connection is back within a few seconds, so a restart or a short network failure signs nobody out.
- **The primary restarts, or [hands over](/operations/zero-downtime) to a new process.** It knows its followers and still has the commits they lack.
- **A follower was away for more than an hour, or is more than 1 GiB of changes behind** (`--follower-grace`, `--follower-max-pending`)**.** The primary stops keeping commits for it. When it is back, it gets a new copy by itself, and serves nothing meanwhile. The same happens after the primary ran without `--followers` or was restored from a backup.
- **The primary is gone for good.** There is no automatic failover (for that, see [several servers](/operations/several-servers)). Stop a follower and start it without `--follow` (with `--followers`, for the others) to make it the primary. Commits it had not received yet are lost, as are locally stored files, so make sure that the old primary doesn't come back. The follower doesn't know either what the old primary had just answered: a write that a client sends again because it got no answer may run a second time. For recovery without that loss, use [backups and replication](/operations/backups).

## Upgrade

A follower must run the same version of RxFerrix as the primary, with the same tables and indexes. Upgrade the primary first, then the followers. If the new version has other tables or another version of RxFerrix, the followers end with an error once the primary is upgraded, and each gets a new copy when it starts with the new version. Until then, send clients to the primary.

If only functions changed, followers go on: queries run the follower's code, mutations and actions the primary's.

## Costs

- The primary writes every commit a second time, to a journal, and sends it to each follower. In a benchmark that writes without a pause, one follower took about a sixth of the primary's peak rate of writes.
- Each follower applies every commit, so it needs a disk about as fast as the primary's.
- A write through a follower takes one more trip over the network between the two servers.
