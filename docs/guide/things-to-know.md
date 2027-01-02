# Behavior and limits

These details affect app design even when the API is small. Use this page when deciding how to handle reconnects, time, growing lists, and write load.

## Reconnects and retries

The TypeScript client reconnects and restores active subscriptions. It resends unanswered mutations with the same request identity; the server retains their responses for about ten minutes and replays them rather than committing the mutation again.

The client stops resending after nine minutes or when the caller's identity has changed. It then rejects with `OutcomeUnknown`: the mutation may or may not already have committed. Check application state before issuing a new operation. A new call is a new request, so it is not covered by the old request's deduplication.

Actions are not automatically replayed after connection loss. An in-flight action rejects with `ConnectionLost`, and external work it already performed remains. HTTP mutations also have no request deduplication. This is a bounded reconnect guarantee, not universal exactly-once execution.

Where a repeat would do harm, make the mutation idempotent on a key from your domain. A checkout that turns a hold into a booking can record the booking on the hold and return it when the hold was already converted:

<!-- snippet: before
#[table(name = "holds")]
pub struct Hold { pub booking: Option<Id<Booking>> }
#[table(name = "bookings")]
pub struct Booking { pub hold: Id<Hold> }
-->
```rust
// `Hold` has a `booking: Option<Id<Booking>>` field.
#[mutation]
pub async fn checkout(ctx: &MutationCtx, hold_id: Id<Hold>) -> Result<Id<Booking>> {
    let hold = ctx.db.get(hold_id).await?.or_user("not_found", "This hold has expired")?;
    if let Some(booking) = hold.booking {
        return Ok(booking); // already checked out: a repeat gets the same booking
    }
    let booking = ctx.db.insert(Booking { hold: hold_id }).await?;
    ctx.db.patch(hold_id, patch!(Hold { booking })).await?;
    Ok(booking)
}
```

An HTTP retry, or a new call after `OutcomeUnknown`, then returns the existing booking instead of creating a second. Because mutations run one at a time, two concurrent calls can't both convert the hold either.

The client keeps pending state in memory. A page reload or process restart is not persistent offline recovery.

## Query results and caching

A query result can be shared by subscribers with the same function, arguments, and relevant identity. While nothing it read changes, the server can reuse it.

After the last subscriber leaves, results can remain cached for up to 30 minutes within a 64 MiB idle-cache budget (`--query-cache-ttl`, `--query-cache-size`). Repeated HTTP queries and action `run_query` calls can also use the cache. Reading `ctx.now()` or creating a time-dependent signed URL prevents idle query-cache reuse.

Queries must be deterministic. In `--dev` and `TestApp`, the server sometimes reruns a query against the same snapshot and warns when results differ. Avoid system time, random results, and unstable `HashMap` iteration order; use tracked time and stable ordering.

## Time is not a subscription trigger

`ctx.now()` in a query is its snapshot's time. A query reruns when tracked inputs change, not when a minute passes. A signed file URL in a query also does not renew merely because it expires.

`ctx.now()` is milliseconds since the Unix epoch as an `f64`, and can carry a fraction of a millisecond. Use `ctx.now().floor()` when you need whole milliseconds.

For expiry, store state and schedule a mutation to change it. Format relative times such as “five minutes ago” in the client. Request a fresh signed URL when the view needs one.

## Keep client results immutable

Results are read-only. Copy before sorting or editing: `[...tasks].sort(...)`. Optimistic updates should build new arrays and objects, and generate IDs or timestamps once per invocation outside the replayed closure.

Changing query arguments normally returns to loading. React's `useQueryKeepingPrevious` and Svelte's `{ keepPreviousData: true }` keep the last value while a new result loads; `isStale` identifies it.

## Keep reads narrow and writes small

An ordinary query that read a document can rerun after any write to that document, also one that changes only fields it doesn't return. (A patch or replace that leaves the document as it is writes nothing.) Skip unnecessary writes. Store frequently changing presence or typing data separately from widely read profiles.

A subscribed query reruns in full when a write touches a document or index range it read. It runs once for all its subscribers, and a changed result goes to every one of them. Writes that commit while reruns are still pending are folded into one rerun, and a slow client gets the latest results rather than every intermediate one, so at high write rates subscribers see fewer updates than there were writes. For hot data, subscribe to narrower queries, such as one per section or channel, so a write reruns only the queries whose ranges it touches.

Use equality prefixes, index ranges, and `.take(n)` to bound reads. `.filter(...)` still reads candidates in its range. Prefer `.count()` over collecting documents just to count them, and paginate lists that can keep growing.

Keep documents small. A read of a document reads all of it, the part of a large one that doesn't fit in a database page is read from disk each time, and a subscribed query that returns it sends it again after every change. Store images, files and other large data in [file storage](/guide/file-storage) and keep the `Id<StoredFile>` in the document. The server warns when a document over 64 KiB is written, and the dashboard's Overview lists the documents over 64 KiB in every table.

Every index adds write work and storage. Long index keys can spill into extra B-tree pages; the server warns above 960 bytes. Index a short prefix or a suitable hash when you do not need ordering on the full value.

One writer serializes all mutations. Avoid external I/O and long CPU work in mutations, and monitor their duration. The runtime does not sandbox Rust code.

## Know the default limits

| Limit | Default |
| --- | --- |
| Open WebSockets | 10,000 per server (`--max-sockets`), 1,000 per client IP when it comes from a trusted proxy header (`--max-sockets-per-ip`; IPv6 clients count by their /64); past either, new ones get 503 and clients retry. |
| Distinct live queries per connection | 1024; the client rejects the next with `too_many_queries`. |
| Combined live query arguments per socket | 8 MiB. |
| WebSocket message / ordinary HTTP API body sent by a client | 2 MiB; this bounds arguments, not results. File uploads use a separate limit. |
| Running mutations and actions per socket | 64, with backpressure after that. |
| Query timeout | 30 seconds (`--query-timeout`). |
| Mutation timeout | 5 seconds (`--mutation-timeout`). |
| File upload size | 100 MB (`--max-upload-size`). |

There is no limit on how many documents one mutation writes, but a mutation holds the single writer while it runs, so every other write waits for it, and the mutation timeout ends it. Split a large import over several mutations, such as one per batch or section, called in turn from an action or scheduled one after another.

Timeouts and cancellation take effect at await points; a function's timeout also stops it at its next database call. Neither can preempt an infinite CPU loop. The protocol also bounds socket silence and outgoing send time. See [protocol limits](/PROTOCOL#limits) for exact behavior.

## Jobs have no caller identity

Scheduled jobs, crons, and workflow steps do not carry the user identity that requested them. Check authorization before scheduling, pass required user IDs explicitly, and make job functions internal. Recheck current permissions when delayed work requires it.

## Each database has one writer

The database belongs on local disk, and one server at a time writes to it. Others can [answer queries](/operations/followers), or [take its place](/operations/several-servers) when it fails, but they don't make its writes faster. Takeover prepares a replacement, and replication is for recovery. For writes that need more than one machine, give each organization [a database of its own](/guide/organizations). See [Scale an app](/operations/scaling).

By default, a write is acknowledged only once it is on disk, so neither a process crash nor a power or OS failure loses it; files uploaded to local storage are synced before the upload is answered too. `--fsync-commits=false` acknowledges sooner, at the risk of losing the most recent commits on a power or OS failure. Keep [backups](/operations/backups) and retain `auth_secret.key` independently.
