# How RxFerrix works

This page explains the implementation and its trade-offs. Use [Core concepts](/guide/concepts) for an app-level introduction, the [Rust contract](CONTRACT.md) for signatures, and the [protocol](PROTOCOL.md) for wire formats.

## One app process owns the database

An app links the `rxferrix` crate into a Rust executable. Macro-annotated tables and functions register at compile time. `RxFerrix::run` opens the database, starts services, and runs the HTTP/WebSocket server.

SQLite stores the live documents. There is one writer and a pool of snapshot readers. This makes transactions and consistent live updates possible without coordinating a distributed database. The trade-off is that one machine bounds capacity.

React and Svelte bindings use a shared TypeScript client. The generated API describes functions and types; it does not execute Rust in the browser. The embedded dashboard uses the same live transport with administrator-only APIs.

## Storage

Documents from all app and system tables share a generic SQLite layout:

```sql
CREATE TABLE documents (rid INTEGER PRIMARY KEY, id BLOB NOT NULL UNIQUE, table_number INTEGER NOT NULL,
                        json TEXT NOT NULL, ts INTEGER NOT NULL);
CREATE TABLE index_entries (index_id INTEGER NOT NULL, key BLOB NOT NULL, rid INTEGER NOT NULL,
                            PRIMARY KEY (index_id, key)) WITHOUT ROWID;
```

`documents` is a rowid table. The B-tree searched by ID (the `UNIQUE` index) holds only IDs and rowids, so finding a document never reads another one's JSON, however large. In a `WITHOUT ROWID` table, as earlier versions used, a large document slowed lookups of the small documents stored near it, because SQLite reads a row's overflow pages to compare a key against it. A table leaf also keeps up to about 4 KB of a row on its page, so documents of a few KB don't spill into overflow pages. A partial index on the size of the documents over 64 KiB (`documents_large`, `octet_length(json)`) lets the dashboard list them without reading the others; it holds only those, so writes don't pay for it measurably.

The rowid (`rid`) is the table number shifted left by 40 bits plus the table's own sequence, assigned on insert from the largest rid in the table's range. So a table's documents stay next to each other in insertion order, as their IDs kept them before, even when several tables are written at once. An index entry holds the rid, so reading a document through an index is one search of the table's B-tree. Databases from earlier versions are rebuilt once when they are opened.

An index lookup is a byte-range scan over `index_entries`. Recording those ranges also records what a query depends on. Adding an index needs a backfill rather than a new SQLite table for each app schema.

Index keys use an order-preserving byte encoding. Values sort by type: missing, null, integers, floats, booleans, strings, bytes, arrays, and objects. Because integers and floats are different types there, a field whose shape is a float (`f32`, `f64`, optional or in a list or nested object) stores a float: a whole number written into it as a JSON integer (`5`) is stored as `5.0`, and an untyped bound on such a field (a dashboard filter) is compared as the field would store it. Existing documents are not rewritten when the rule starts to apply to them. Date and time fields (chrono's `DateTime`, whose shape is a timestamp) are keyed by the instant they name rather than by their RFC 3339 text, which doesn't sort by time (`.500Z` sorts before `Z`, and offsets differ); the document keeps its text. Ordinary indexes append `_creationTime` and `_id`, giving stable creation ordering within equal declared fields.

IDs contain a four-byte table number, the document's creation time in milliseconds (six bytes) and six random bytes, encoded as 26 base32 characters. The ID index and index entries are kept in ID order, so IDs that grow with time put each insert next to the previous ones instead of at a random page of a large table (documents themselves are in rid order, which only grows). The table number lets the runtime reject a typed ID for the wrong table. An ID does not authorize access, and it reveals when its document was created (as `_creationTime` does). Stored files are the exception: their IDs keep twelve random bytes, because a file URL is an unguessable capability.

SQLite WAL snapshots isolate readers; stored documents need only one current row. `aux.db` separately holds execution logs and finished-job history. File bytes live on disk or in object storage. Optional analytics uses a derived DuckDB copy.

## Transactions

A query holds a read-only connection for its run and reads one snapshot timestamp. The default pool size is about 1.5 readers per available core. Queries averaging at least 5 ms share a limited lane to keep slots available for faster reads.

Mutations run serially on the writer. Queued mutations may share a group commit, with one savepoint per mutation. A failed mutation rolls back its savepoint (the first one of a group has the group's transaction to itself until another joins); a failed batch commit fails the batch, and so does an error on which SQLite ends the transaction by itself (a full disk, an I/O error): nothing else commits on the writer connection while a group is open. Successful writes still get individual commit timestamps, and callers receive success only after commit.

A group stays open while writes are queued, for up to four milliseconds, or four times as long as the last commit took where commits are slow (at most 32 ms and 4096 mutations). Its age is checked each time a mutation finishes, so a mutation that runs long keeps the group open until it ends. Where commits take 0.2 ms or more, a group with nothing queued also stays open for a moment, a quarter of the last commit's time and at most 0.5 ms, if it is smaller than the last two were: the callers of the last commit are likely to write again. After moments in which too few did, up to 63 groups commit without one. Such slow commits run on a thread of their own, so the runtime's threads go on reading requests and running queries while the disk works. A recently slow mutation causes the current group to commit before it begins. This protects earlier fast mutations from waiting for it, but while it runs it still holds the single writer.

External I/O belongs in actions. The context API separates transactional reads/writes from external work, but Rust is not sandboxed: the framework cannot prevent an app from making an inappropriate network call or blocking a thread. Timeouts are enforced at await points.

Actions have no transaction. Each runtime query or mutation they call is separate. An external side effect cannot be rolled back if an action later fails.

WAL checkpoints normally run off the write path. By default a commit waits for the disk (`synchronous = FULL`), with one fsync shared by a group of mutations; `--fsync-commits=false` (`synchronous = NORMAL`) acknowledges once the OS has the commit.

## Reactivity

A query records document reads, index ranges, search/filter dependencies, environment reads, and the parts of identity it uses. A write log tracks committed changes. The subscription manager matches those changes to read sets and reruns affected queries.

A bounded scan such as `take(50)` records the span actually scanned. A post-read filter does not narrow that span. Changes to a document can invalidate its readers even when the fields relevant to the UI did not change. A read of index entries alone (`count` without a filter, `scan_keys`) depends only on the entries: the write log marks keys that a write left as they were, and those don't invalidate it.

Identical queries share executions when their arguments and relevant identity match. A query that never reads auth can be shared across callers. Authorization reads therefore belong in the query or its guard, where they participate in tracking.

The manager processes commits in generations without waiting for one slow query to finish. A client advances only when all its query results are valid at the new timestamp. This prevents the UI from combining query results from incompatible database snapshots.

The client resolves a successful mutation only after subscriptions reach its commit timestamp. Until then, an optional optimistic update is replayed over new server results. Once the commit is visible, the optimistic layer is removed.

## Caching and transport

Idle results can remain cached for up to 30 minutes within a 64 MiB budget. Repeated one-shot queries can be cached too; one-off calls are screened by an admission filter. Writes invalidate cache entries through the same dependencies. Time-dependent queries do not use this idle cache.

Queries must be deterministic for caching and sharing to be correct. Development checks sample a second run in the same snapshot and warn on different results. They help detect mistakes but do not prove determinism.

Each result is serialized once for fan-out. Clients advertising diff support may receive changes against their previous server result. Slow sockets can skip intermediate database states while still receiving a consistent transition.

On reconnect, the client restores subscriptions and resends eligible unanswered mutations. Deduplication records are stored with their writes for about ten minutes, and the client retries within nine minutes under the same identity. Actions and HTTP mutations do not have this reconnect deduplication guarantee.

## Updates and recovery

A takeover prepares a database copy using the new code while the old process keeps serving. It validates schema/index compatibility, catches up with writes, then drains the old server and switches databases. Preparation errors leave the old process running; later initialization failures still need an operator recovery plan.

[Followers](/operations/followers) are read-only replicas: each replays the primary's journal into its own SQLite database, in the primary's order and with its timestamps, runs the queries and subscriptions of its clients there, and passes everything else on to the primary, which stays the only writer: mutations and actions, and HTTP requests such as signing in and uploading.

Backups and continuous journal shipping support recovery. They do not create active replicas for serving app writes. Local SQLite storage and same-host coordination are requirements for the supplied takeover deployment.

## Scope and trade-offs

| Choice | Consequence |
| --- | --- |
| One writer | Simple serializable mutations; a slow mutation delays other writes. |
| Native Rust code | Normal Rust tooling and libraries; compile/restart development loop and no sandbox. |
| Tracked document API | Automatic live updates; app functions do not run raw SQL against the live database. |
| Function-level permissions | Flexible app authorization; each public path must enforce its policy. |
| Optional analytics copy | SQL reports without live-table scans; asynchronous freshness and a larger build. |
| In-memory client state | Reconnects and optimistic views; no persistent offline database. |

## Measurements

Release builds on one machine, from development (dates are when they were taken):

- **Writes (2026-10-10, NVMe SSD, encrypted btrfs):** one-insert mutations at 8.9k/s with 1 writer, 16.2k/s with 16
  and 18.7k/s with 64 (p99 0.2 / 3.5 / 11 ms); with `--fsync-commits` 1.1k, 7.3k and 12.5k/s. Moving checkpoints off
  the writer raised these from 5.8k, 9.7k and 11.6k/s.
- **Group commit with fsync (2026-11-20, encrypted btrfs, about 0.9 ms per fsync):** groups of up to 64 mutations
  and 2 ms held commits that wait for the disk at 23k mutations/s, however many writers. Up to 256 and 4 ms: 45-47k/s
  with 256 writers (65k/s without waiting for the disk, same caps); the same throughput at 16 and 64 writers (9.7k
  and 22-24k/s), with p99 at 64 writers 4-5 ms instead of 3.5 ms. Mutations arriving at a fixed rate: 46k/s before
  latency climbs, from 23k/s.
- **Waiting for the callers of the last commit (2026-12-30, in memory with 1.2 ms added to each sync, medians of five
  runs):** writers in a loop, mutations/s before and after: 2 of them 750 and 1,446 (p99 86 and 1.5 ms), 4 2,440 and
  2,774, 16 7,400 and 9,426, 64 25.9k and 29.6k; sockets with one call in flight 4% to 20% more. Mutations arriving
  at random times, 3,000 a second: p50 2.00 and 1.99 ms, p99 2.72 and 2.86 ms; 300 and
  1,000 a second the same before and after (seven runs). On a real disk (encrypted btrfs, 1.1 ms per
  sync), 2 writers 632 and 1,224 (p99 90 and 2.9 ms), 16 5,665 and 6,694, 64 no clear
  difference (19.8k and 21.9k/s, but the runs overlap).
- **Transfers over WebSockets (2026-11-24, `bench_transfer`, encrypted btrfs with fsync, about 3 ms per fsync that
  day):** a mutation that reads two of 100,000 accounts and writes both, 64 sockets with 40 calls in flight each,
  medians of three 8-second runs. Accounts picked uniformly: 13.3k transfers/s, about 17.5k/s once the recorded
  responses of a commit went into one row instead of one row per response, 28.3k/s once a group could stay open four
  times as long as the last commit took (groups of 1800 instead of 230). Most transfers between a few hot accounts:
  22.2k, about 35k and 52.5k/s. With 1024 sockets and 3 calls in flight each: 9.0k to 20.1k/s and 13.2k to 30.3k/s.
  On tmpfs (no disk cost) only the first change counts: 36.6k to 50.1k/s and 40.2k to 60.8k/s. Run for minutes, every
  build (the one before these changes too) loses about a tenth after two to three minutes on this disk.
- **Indexes (2026-10-15, `bench_indexes`):** all indexes share `index_entries`. Filling it with 3.3M entries of
  other indexes took a lookup on a small table's index from 22.5 to 25.3 µs (the SQLite read alone stayed at 2.5 µs;
  the B-tree gained one level). Each index costs writes: 16 writers inserted 22k documents/s with 1 index, 12k with
  8, 3.6k with 32. Keys over about 980 bytes spill into overflow pages: scanning 100 entries went from 151 µs to
  1.5 ms (hence the warning past 960 bytes). The writer's page cache, 2 MB → 32 MiB: inserts with 32 indexes
  3.6k → 5.3k/s, patches of all 32 fields 2.1k → 3.2k/s, 10-insert mutations +10%; one-insert mutations unchanged.
- **Readers (2026-10-15, `bench_readers`):** fast queries (10 documents by index) next to slow ones (20k documents),
  half as many slow ones as cores. One reader per core or fewer: the slow queries take every reader and the fast ones
  wait (8 cores, 6 readers: 2.5k fast queries/s at p50 13 ms); two per core: on a saturated CPU the slow ones crawl
  (4/s); 1.5 per core, the default, kept both going (12 readers: 109k/s at p50 0.3 ms, and 148 slow/s). Fast queries
  alone: 151k/s with 6 readers, 285k/s with 16 (16 cores). The slow lane (queries averaging 5 ms or more share
  half the readers, one-off and live alike) then stopped slow queries from starving fast ones at any reader count:
  as many slow queries as readers took fast ones from 2.4k/s at p50 4 ms to 57k/s at 0.3 ms (4 cores), and at the
  default 12 readers on 8 cores, fast queries ran 45% faster (153k/s) while slow ones ran half as often (78/s).
  Sharing the lane with live queries cut fast subscribers' worst update latency next to slow ones from 19 to 0.8 ms.
- **Fan-out (2026-10-10):** 100 clients watching the same 10 queries cost one execution per commit instead of 100,
  with about 0.23 ms from commit to client. Serializing each result once cut the server's CPU for 100 subscribers by
  10x; diffs cut a new post at the top of a 20-post list from 5.5 KB to about 250 bytes.
- **Fan-out over WebSockets (2026-12-23, `bench_ws_fanout`):** 1,000 sockets on the same 50 queries, 50 commits/s. Not
  checking a connection while a query it is known to wait for hasn't finished took updates from p50 24 to 7.8 ms and
  p99 43 to 13 ms: the subscription manager is one task, and had spent most of a core on those checks.
- **SQLite's allocator (2026-12-23, `bench_writes` on tmpfs, musl):** SQLite allocating from mimalloc instead of musl's
  `malloc` took one-insert mutations from 47.6k to 58.6k/s with 64 writers and 10-insert ones from 7.2k to 10.2k/s.
  glibc builds (65.8k and 11.3k/s) and parallel reads didn't change.
- **Decoding documents (2026-12-23, `bench_decode`):** a hand-written `Deserialize` for `Doc<T>`, without the buffer
  of serde's `flatten`: 532 → 345 ns for a document of six fields, 3.0 → 1.2 µs for one with a list of 20 structs. In
  whole queries, +8% for one that reads 100 small documents (`bench_parallel_reads`, one at a time, pinned to fast
  cores on a busy machine).
- **Parallel reads:** 8 readers ran no faster than 1 until SQLite's global page-cache and memory-statistics mutexes
  were turned off at build time (see [Deploying](/operations/deploying#preserve-the-sqlite-build-configuration)); with them
  off, about 70k queries/s on 8 readers.
- **Query cache (2026-10-10, HTTP):** get by id 134k → 293k requests/s, the 20 newest of a list 42k → 284k/s.

Measurements above describe specific workloads and machines. They are useful for understanding implementation choices, not capacity guarantees for another application. Benchmark your own query shapes, write sizes, and subscriber counts.
