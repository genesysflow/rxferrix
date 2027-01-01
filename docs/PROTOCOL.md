# Wire protocol and HTTP API

This reference defines the interface between the Rust server and the TypeScript client. Use it when implementing a client or changing transport behavior. App code normally uses generated references and [client bindings](/guide/clients).

| Interface | Use |
| --- | --- |
| [WebSocket messages](#client-→-server) | Live queries, mutations, and actions over `/api/sync`. |
| [Server guarantees](#server-guarantees) and [client rules](#client-rules) | Consistency, retry, identity, and reconnect behavior. |
| [Result diffs](#result-diffs) | Incremental query-result updates. |
| [Limits](#limits) | Message sizes, query counts, backpressure, and timeouts. |
| [HTTP API](#http-api-non-realtime) | One-shot function calls without live subscriptions. |
| [Auth](#auth) and [file storage](#file-storage) | Sign-in endpoints, tokens, uploads, and downloads. |

The sync protocol is version 1. It uses WebSocket at `GET /api/sync`, with one UTF-8 JSON message per text frame. Each message has a `type` discriminator and camelCase field names. The server and client must agree on changes to this contract.

## Concepts

- **Function path** (`udfPath`): `"<module path>:<function name>"`. Example: `"todos:list"`. Nested modules are
  joined with `/`: `"admin/users:list"`. Functions in the crate root have no module part: `"list"`.
- **Args**: always a JSON object, `{}` when the function takes no parameters.
- **ts**: the global commit timestamp. It is a JSON number (u64 in Rust) and increases by 1 for every commit that
  writes something (a mutation's, or the server's own, e.g. auth or the scheduler); a mutation that writes nothing
  reports the current ts. A query result is "at ts T" when it was computed from the database state after commit T.
- **Query set version** (`querySet`): an integer the client increments on every `ModifyQuerySet`.
- **Identity version** (`identity`): an integer the client increments on every `Authenticate`.
- **StateVersion**: `{ "querySet": number, "identity": number, "ts": number }`. This is the client's view of the world.
  The server tracks the client's current StateVersion. Every `Transition` moves it from `startVersion` to `endVersion`.
  The client must check that `startVersion` equals its current version and treat a mismatch as a protocol error:
  close the socket and reconnect.

## Client → server

```jsonc
// First message on every socket. sessionId is a UUID that stays stable for the life of the client object across
// reconnects. connectionCount is 0 for the first socket and incremented on each reconnect. features (optional)
// lists protocol features the client supports: "diffs" (results may arrive as diffs, see "Result diffs") and "hashes"
// (see "Results the client still has").
{ "type": "Connect", "sessionId": "8f1c…", "connectionCount": 0, "lastCloseReason": null, "clientVersion": "0.9.0",
  "features": ["diffs", "hashes"] }

// Add or remove subscriptions. baseVersion must equal the server's current querySet version for this socket, and
// newVersion = baseVersion + 1. queryId is chosen by the client, is unique per client, and is never reused. have
// (optional) is the hash of a result that the client has and that the query's may be equal to ("Results the client still has").
{ "type": "ModifyQuerySet", "baseVersion": 0, "newVersion": 1, "modifications": [
    { "type": "Add", "queryId": 0, "udfPath": "todos:list", "args": {} },
    { "type": "Add", "queryId": 1, "udfPath": "todos:archive", "args": {}, "have": "kq3P0cT1mXb_9ZaY" },
    { "type": "Remove", "queryId": 3 }
] }

// requestId is chosen by the client, is unique per sessionId, and never repeats, except when the client resends
// an unanswered mutation after a reconnect: the server then replays the recorded response (guarantee 7).
{ "type": "Mutation", "requestId": 0, "udfPath": "todos:add", "args": { "text": "hi" } }
{ "type": "Action",   "requestId": 1, "udfPath": "ai:summarize", "args": {} }

// Set or clear identity (token = null clears it: anonymous). token is an access token from /api/auth/* (see
// "Auth" below), or a JWT of a configured external issuer ("External tokens"). Valid: the socket's identity becomes
// the token's user (or admin), every query is re-evaluated for the new identity, and the next Transition carries
// endVersion.identity = baseVersion + 1 (with the results that changed). Invalid, expired, or its session ended
// (signed out, revoked): AuthError, then the server closes the socket; the identity is unchanged.
// Can't be checked right now (the database fails, another server is becoming the primary): FatalError, and the client
// connects again with the same token.
{ "type": "Authenticate", "baseVersion": 0, "token": "eyJ…" }

// Keepalive answer to a server Ping (optional for the client to send unprompted).
{ "type": "Pong" }
```

## Server → client

```jsonc
// The ONLY way query results reach the client. All modifications in one Transition are applied atomically and
// are all valid at endVersion.ts. modifications may be empty: this happens when the server only needs to advance
// ts, for example so the client can observe one of its own mutations.
{ "type": "Transition",
  "startVersion": { "querySet": 0, "identity": 0, "ts": 0 },
  "endVersion":   { "querySet": 1, "identity": 0, "ts": 42 },
  "modifications": [
    { "type": "QueryUpdated", "queryId": 0, "value": [/* fn result */], "logLines": [] },
    { "type": "QueryUpdated", "queryId": 2, "diff": {"$a": [[/* new doc */], 19, -1]}, "logLines": [] },
    { "type": "QueryUpdated", "queryId": 4, "unchanged": true, "logLines": [] },
    { "type": "QueryFailed",  "queryId": 1, "errorMessage": "…", "errorData": null, "logLines": [] },
    { "type": "QueryRemoved", "queryId": 3 }
  ] }

// Sent once the mutation has committed (success) or failed. ts is present only on success: the commit ts.
{ "type": "MutationResponse", "requestId": 0, "success": true,  "result": "k3…", "ts": 42, "logLines": [] }
{ "type": "MutationResponse", "requestId": 0, "success": false, "errorMessage": "…", "errorData": {"code":"…"}, "logLines": [] }

{ "type": "ActionResponse", "requestId": 1, "success": true,  "result": "…", "logLines": [] }
{ "type": "ActionResponse", "requestId": 1, "success": false, "errorMessage": "…", "errorData": null, "logLines": [] }

// Unrecoverable for this socket. The server closes it after sending. The client reconnects, waiting longer after
// each FatalError that follows the last within a minute (what the server refused is usually sent again).
{ "type": "FatalError", "error": "…" }
// The token of an Authenticate was rejected, the socket's token expired, or its session ended while the socket was
// open (guarantee 10). error is one of "malformed access token", "invalid access token signature", "access token
// expired", "session has ended", and for external tokens "unknown token issuer", "unknown token signing key",
// "invalid access token claims", "access token not yet valid". The server closes the socket; the client fetches a
// fresh token (forceRefresh) and reconnects with it, or, when the getter returns nothing, continues anonymously. (A
// getter that throws, at page load or on a refresh, is retried with backoff instead: the session it holds is kept.)
{ "type": "AuthError", "error": "…" }

// Sent every 15s. If the client hears nothing for 30s it assumes the socket is dead and reconnects (a socket that
// hasn't opened after 30s is dropped and retried the same way). Any frame from the server resets the backoff.
{ "type": "Ping" }
```

When the server shuts down or hands over to a new process (`serve --takeover`), it closes every WebSocket with close
code **1012** ("service restart"). The client reconnects right away (within 250 ms of jitter, the backoff reset)
instead of backing off: during a takeover the listening socket stays open, so the connection waits for the new
process rather than being refused.

A mutation that arrives too late to run on that server gets no `MutationResponse`. The client sends it again on the
next socket, as it does every mutation without a response (guarantee 7).

## Server guarantees

1. **Atomic, consistent transitions.** After a Transition, every query the client has subscribed to has a result
   that is valid at `endVersion.ts`. Results are never mixed from different timestamps.
2. **Monotonic ts.** `endVersion.ts >= startVersion.ts`.
3. **The first result for every Add** in a ModifyQuerySet arrives in the Transition whose `endVersion.querySet`
   equals that ModifyQuerySet's `newVersion`. That Transition may also carry updates to other queries.
4. **Read-your-writes.** After a successful `MutationResponse{ts: M}`, the server sends a Transition with
   `endVersion.ts >= M` promptly, even an empty one.
5. **Errors in a query** produce `QueryFailed` and keep the subscription alive. If a later commit makes the query
   succeed, a `QueryUpdated` follows.
6. A **user error** (`UserError` in Rust) puts `errorData = { "code": string, "data": any }` and
   `errorMessage = message`. Arguments that don't decode (a missing one, a wrong type, an unknown enum value) give
   `errorData = { "code": "invalid_argument", "data": { "argument": <its name, or null> } }`, the code a failed
   `#[validate]` rule uses (a mutation recorded before this code existed replays with `errorData = null`). A function
   that doesn't exist (or isn't public, or is of another kind) gives `errorData = { "code": "function_not_found",
   "data": null }`, and a dev-only function on a server not started with `--dev` gives `"dev_only"` (a mutation
   recorded before these codes existed replays with `errorData = null`). Any other error is a server error and gives
   `errorData = null`. Its message is the real error text for invalid args and unknown functions, and for every
   error in `--dev`; otherwise it is `"Server Error"`. A mutation that exceeds the server's mutation timeout (default
   5s) is rolled back and fails with such a server error.
7. **Mutations are idempotent per `(sessionId, requestId)`.** The server records each mutation's response (the
   result and commit ts, or the error) in the same transaction as the mutation's writes, keyed by the socket's
   `Connect.sessionId` and the message's `requestId`, for about 10 minutes. A `Mutation` with a key already recorded
   (on any socket) is not run again: the server answers with the recorded response, so `result`, `ts` and the error
   are identical to the first answer (`logLines` are empty), even from a server version that no longer has the
   function (a takeover to one that renamed or removed it). Concurrent duplicates wait for the first and then get
   its response. A replayed `ts` may be older than the socket's current version; guarantee 4 still holds. Without a
   `Connect`, mutations are not deduplicated. The key also includes the caller's identity (user, admin or
   anonymous): a response is never replayed to a different identity, which runs its own mutation instead.
8. **`logLines`** (on `QueryUpdated`, `QueryFailed`, `MutationResponse`, `ActionResponse` and the HTTP responses)
   are the log lines the function emitted while it ran, formatted as `"[LEVEL] message key=value ..."`, including
   those of functions an action called. They are sent **only in `--dev`**; otherwise they are always `[]` (the server
   still keeps them in its execution log). A query rerun whose result didn't change sends nothing, so its new log
   lines aren't sent either.
9. **Token expiry.** While a socket is authenticated, the server sends `AuthError` ("access token expired") and
   closes the socket when the token's `exp` passes, unless the client has sent a fresher token with `Authenticate`
   before then. The TS client refreshes 30s before `exp`, so this only happens to clients that stopped refreshing.
10. **Live revocation.** When the session a socket authenticated with ends, the server sends `AuthError`
   ("session has ended") and closes the socket right away (within milliseconds of the commit), without waiting for
   the token's `exp`; no Transition follows it, so identity-dependent results stop at once. A session ends on
   sign-out (`/api/auth/signout`), refresh-token reuse detection, a password reset (other sessions), an admin's
   `revoke_session` or `delete_user`, and any other deletion of its `_sessions` row. For external tokens (no session
   row) the same happens when the provisioned user is deleted. The TS client answers with a forced refresh, which
   fails for an ended session, and then continues anonymously (`getAuth` signs out). Refreshing a session does not
   affect its sockets. The admin log stream (`/api/admin/logs/stream`) ends the same way, with `event: revoked`.

## Result diffs

A client that sends `"features": ["diffs"]` in `Connect` may receive a `QueryUpdated` with `diff` instead of `value`:
the new result as a change to **the result this socket last received for that queryId** (in a `QueryUpdated`, as a
value or a diff). The server tracks exactly that per socket, so the client stays in sync with nothing more than
applying each diff to its copy of the server's result (not to an optimistically updated view). The server sends
`value` instead whenever the diff wouldn't be clearly smaller, and always for a query's first result on a socket and
after a `QueryFailed`. A new socket starts over: every first result is a `value`, or the one the client
[still has](#results-the-client-still-has).

A diff is a JSON object, applied to the previous result:

- `{"$r": value}`: replace it with `value`.
- `{"$a": [op, …]}`: edit an array. The ops walk the old array from the start: a positive integer `n` keeps the next
  `n` elements, a negative integer `-n` deletes them, an array inserts its elements, and `{"$p": diff}` patches the
  next element with `diff`. Elements after the last op are kept.
- `{"$o": {"s": {key: value, …}, "d": [key, …], "p": {key: diff, …}}}`: edit an object: set keys, delete keys and
  patch keys (each part optional).

A diff that doesn't fit (an op past the end, a missing key, an array diff for a non-array) means the client's copy
isn't what the server diffed against: the client drops the whole Transition (nothing applied) and reconnects, which
starts over from full values (without `have`). The reference implementations are `sync::diff::apply` (in the `rxferrix` crate, internal) and
`packages/client/src/diff.ts`; `crates/rxferrix/tests/it/diff_fixtures.rs` checks they agree.

## Results the client still has

To a client that sends the feature `"hashes"`, a `QueryUpdated` with a `value` or a `diff` also carries `hash`, a string
that stands for the whole new result: equal results have the same one, on every server and after a restart, and results
that differ have different ones. It is left out for results that are hardly longer than a hash (under 256 bytes of JSON).

A client that connects again can send the hash of a result it still has as `have` of the query's `Add`. If that is the
query's result, its first `QueryUpdated` says `"unchanged": true`, without a value or a hash: the client goes on with the
result and the hash it has, and later diffs apply to them. In any other case it gets a `value` as usual. The query runs
either way.

- The hash belongs to the result **as the server sent it**. A client drops it with the result, when the query fails, and
  when an update comes without one (an older server).
- After a diff that doesn't fit, or `unchanged` for a query it has no result for, the client's results may not be what
  the server takes them for: it connects again without `have`.
- `have` says nothing about who may see the result: the query runs as the socket's identity, and only a result equal to
  the one that gives is confirmed.

`have` can also be the hash of **another query's** result, on any `Add`, where the two are probably the same. The
reference client does so in paginated lists: to load more, it subscribes to the last page again with an `endCursor`, and
says that it has that page already. On `unchanged`, the result is the one the client named, **as it was when it sent the
`Add`**: the other query may have changed or been removed since, so the client keeps a copy (with its hash) until the
first `QueryUpdated` or `QueryFailed`. It doesn't show that copy as the query's result before.

## Versioning and reconnect details

- **Authenticate versioning**: `baseVersion` must equal the server's current identity version for this socket. The
  server sets identity to `baseVersion + 1` and reflects it in the next Transition's `endVersion.identity`. A
  mismatch is a FatalError. Identity versions are per socket and start at 0.
- **queryIds are per client, not per socket.** After a reconnect the client re-adds live queries with their
  *original* queryIds (the server's state for the new socket is fresh, so any ids are acceptable).
- **connectionCount** counts every socket attempt by this client object, including ones that never opened.
- **lastCloseReason** is a free-form string for diagnostics only.
- **Read-your-writes after a reconnect**: until the client has applied a Transition whose `endVersion.querySet`
  reaches the version of its re-add ModifyQuerySet, it does not count Transitions toward mutation completion (its
  view still holds results from the old socket). The server needs nothing special for this, but guarantee 4 means
  "a Transition at ts ≥ M, consistent for the whole subscribed set".
- **Results for unknown queryIds** (the client removed the query while a Transition was in flight) are ignored by
  the client, but the version still advances.
- **`QueryRemoved`** is sent only for a query the client was sent a result for. Adding and removing the same
  queryId in one `ModifyQuerySet` produces neither a result nor a `QueryRemoved`.

## Shared subscriptions (server side)

Nothing here changes the messages or the guarantees above; it describes how the server meets them.

- The server runs each distinct query once per invalidation and sends the result to every socket subscribed to it.
  Queries are shared by `(udfPath, canonical args, identity scope)`, where the scope is what the query's last run
  read of `ctx.auth`: nothing (shared by every socket), only whether a user or an admin is signed in (shared by all
  who are; anonymous sockets share one), the user or admin id (shared by that principal's sockets), or the session id
  (one session). Tokens and session ids never key a query that doesn't read the session id.
- When many sockets subscribe to a query that nobody has run yet, their sessions' first runs are queued side by side,
  and the first to finish answers all those its result is valid for, whose own runs are dropped.
- The server brings every shared query to one snapshot ts per round, so a Transition's results are valid at its
  `endVersion.ts` even when they come from queries shared with other sockets (guarantee 1). A `ModifyQuerySet` whose
  queries are already live elsewhere is answered from their current results, without running them.
- **Slow sockets.** The server never waits for one socket. While a socket isn't reading, the updates waiting for it
  are merged: it later gets fewer Transitions, each consistent at its `endVersion.ts` and carrying the newest result
  of every query that changed (intermediate states may be skipped, as they may anyway). Each `ModifyQuerySet` and
  `Authenticate` still gets its own Transition (guarantee 3). A socket with more than 1024 of those unanswered is
  closed with `FatalError`.

## Limits

The server accepts at most 10,000 WebSockets at once (`--max-sockets`), and at most `--max-sockets-per-ip`
from one client IP (IPv6: one /64; by default 1,000, for clients whose IP comes from a trusted proxy header): past either, the upgrade is answered with `503` (`Retry-After: 5`) and the client retries as
after any failed connection. It bounds per-socket resource use with these limits:

- At most 1024 live queries per socket (`MAX_QUERIES`): a `ModifyQuerySet` past it is a `FatalError`. The client
  refuses the 1025th distinct query up front (`too_many_queries`) rather than having every reconnect repeat the error.
- At most 8 MiB of arguments (as JSON) over all live queries of a socket (`MAX_QUERY_ARGS_BYTES`): an `Add` past it
  is a `FatalError`. The client refuses the query that would cross it up front (`args_too_large`), and puts the
  removes of a `ModifyQuerySet` before its adds, so a set near the cap can be swapped in one message.
- At most 16 MiB of query-set changes sent while earlier ones are still being answered (`MAX_QUEUED_MODIFY_BYTES`:
  the paths and arguments of the queries they add): past it the socket is closed with a `FatalError`. A client that
  waits for each `ModifyQuerySet`'s Transition, or that only adds queries, never reaches it.
- Messages of at most 2 MiB (`MAX_MESSAGE_BYTES`, like the HTTP API's request bodies): a larger one is a
  `FatalError`; past 4 MiB the socket closes without reading the rest. The client refuses arguments that don't fit
  in one message up front (`args_too_large`), and sends a query set that doesn't (it is re-added whole on every new
  socket) as several `ModifyQuerySet`s, each one version after the last.
- A `Connect.sessionId` of at most 128 bytes (`MAX_SESSION_ID_BYTES`; the client sends a UUID): a longer one is a
  `FatalError`. It is part of every mutation's idempotency key (guarantee 7).
- Function paths (`udfPath` of an `Add`, a `Mutation` or an `Action`) of at most 256 bytes (`MAX_UDF_PATH_BYTES`): a
  longer one names no function and is a `FatalError`.
- At most 64 mutations and actions running per socket (`MAX_IN_FLIGHT`): past it, the server holds the next ones, up
  to 64 (`MAX_HELD`), each to run when a slot frees up, in order, as the identity the socket had when it arrived. It
  reads on meanwhile, handling an `Authenticate` (a refreshed token, guarantee 9), `Pong` or `ModifyQuerySet` at once.
  Unparsed messages and held calls may take at most 4 MiB of a socket's messages in all (`INBOUND_BYTES`, counted as
  their text). Past either limit, the server stops reading the socket until a held call starts (later messages queue
  in the client and TCP rather than in the server, and keep their order). Meanwhile it goes on sending Transitions and
  Pings and ending the socket on token expiry or revocation: so a token refreshed behind more than that is only read
  once calls finish, and may expire first.
- A socket the client has sent nothing on for 45 seconds is closed with `FatalError` at the next ping tick
  (`SILENCE_LIMIT`; the server pings every 15 s and a client answers every `Ping` with `Pong`). Time spent with a
  mutation or action held (above) doesn't count: the client's answers are waiting unread behind it. A frame that takes over 30 s to send (a client that
  stopped reading) closes the socket too.
- A query running longer than the server's `query_timeout` (default 30 s) fails. A subscription to it runs again
  after 1 s, then after twice as long each time it times out again (up to a minute), for as long as it is subscribed.

## Client rules

These rules apply to the WebSocket client. HTTP calls are one-shot and HTTP mutations are not deduplicated.

- **On reconnect**, the client creates a fresh server state (versions start at 0). It sends `Connect`, then
  `Authenticate` if it has a token, then one `ModifyQuerySet` adding every live query (new queryIds are fine; with
  `have` where it holds a result's hash), then
  re-sends every mutation that does not yet have a `MutationResponse`, with its original `requestId` (see guarantee
  7: the server runs each `(sessionId, requestId)` at most once). Actions in flight when the socket drops are
  rejected with a "connection lost" error, because actions are not idempotent. A mutation is not re-sent, and its
  promise rejects with code `OutcomeUnknown` (it may or may not have run), when it was first sent more than 9 minutes
  ago (the server recognizes re-sends for 10) or from another identity than the socket's now (the server never
  matches a re-send across identities).
- **Resolving a mutation**: a mutation's promise resolves only once BOTH its `MutationResponse(success, ts=M)` has
  arrived AND the client has applied a Transition with `endVersion.ts >= M`. Its optimistic update is dropped at
  that same moment. On failure, the promise rejects and the optimistic update is dropped immediately.
- **Query identity** on the client is `udfPath + canonicalJSON(args)` (keys sorted recursively). Two components
  watching the same query share one queryId.

## HTTP API (non-realtime)

`POST /api/query`, `POST /api/mutation`, `POST /api/action` with body `{ "path": "todos:list", "args": {} }` and an
optional `Authorization: Bearer <access token>`. Without the header the call is anonymous; with an invalid, expired
or signed-out token it fails with 401 and `errorData.code = "invalid_token"`, or with 503 and
`primary_unavailable` while the server can't tell (never silently anonymous; in the auth endpoints' error shape,
without `logLines`). A function that needs a signed-in caller, called without a token, fails
like any user error: 400 with `errorData.code = "unauthenticated"` (401 is only for a token that was sent and isn't
valid). Branch on `errorData.code`, not the status.

- Response 200 (success): `{ "status": "success", "value": <result>, "logLines": [] }`.
- Response 4xx/5xx (error): `{ "status": "error", "errorMessage": "…", "errorData": null | {code, data}, "logLines": [] }`.
  Status codes: 400 for a user error or bad args, 404 for an unknown function (`function_not_found`) or a dev-only one
  (`dev_only`), 500 for anything else; 429
  `rate_limited` with `Retry-After` (and `errorData.data.retryAfterSecs`) over a rate limit set in the dashboard
  (CONTRACT.md §4.1.4, `rateLimits`). Over the WebSocket, a mutation or action over such a limit fails with the same
  `rate_limited` error in its `MutationResponse` / `ActionResponse`.
- Mutation responses also include `"ts": number`.
- `logLines` as in guarantee 8 (only in `--dev`). HTTP mutations are not deduplicated.
- A query may be answered from the server's query cache (no execution) when a result valid at the latest commit is
  cached for the same function, args and identity: the response is the same as if it had run then. So a query right
  after a caller's own mutation always reflects it. (docs/CONTRACT.md §1.10, Query cache.)

## Auth

### Tokens

- **Access token**: a JWT, `{"alg":"HS256","typ":"JWT"}`, claims `{ iss: "rxferrix", typ: "access", sub, sid, adm?, iat,
  exp }`. `sub` is the `Id<User>` (or the `Id<Admin>` when `adm: true`), `sid` the `Id<Session>`. Lifetime 15 minutes
  by default. Signed with a key derived from `<data dir>/auth_secret.key` (created on first start, mode 0600; deleting
  it signs everyone out, `key replace` puts another in its place without that). Validation checks the header, the signature (constant time), `iss`, `typ`, `exp`, and that
  the session still exists and is unexpired (so sign-out and revocation apply immediately to new sockets and HTTP
  calls; sockets already authenticated with it get `AuthError` right away, guarantee 10). The access token never
  outlives its session (its `exp` is capped at the session's expiry).
- **Refresh token**: 43 URL-safe characters (256 bits), stored only as a keyed BLAKE3 hash. A session's first one is
  random; every refresh rotates it to a successor derived from it with the server's key. Presenting an
  already-rotated refresh token revokes the whole session (reuse detection), except within 10 seconds of its rotation
  (`refresh_reuse_grace`): then the same refresh is answered again with the same new refresh token (the first answer
  was lost on the way, or two tabs refreshed at once), or, if that successor was rotated too, with
  `stale_refresh_token`; either way the session survives. While a refresh is unanswered the client sends the same
  request again after 3 and 6 seconds, next to the ones still out, and uses the first answer; it gives up after 10. Sessions expire after 30 days without a refresh (sliding). Impersonation sessions (minted by an
  admin, `impersonatedBy` set) have a fixed expiry that refreshing never extends.
- **External tokens** (`AuthConfig::jwt`, docs/CONTRACT.md §1.5): a JWT from a configured issuer (Clerk, Auth0,
  Supabase, any OIDC provider) is accepted wherever an access token is, on `Authenticate` and as an HTTP Bearer token.
  A token whose header says `HS256` is always one of rxferrix's own; any other is routed by its `iss` (exact match) to
  the issuer's verifier: RS256, ES256 or EdDSA against the issuer's JWKS (by `kid`), then `exp` (required) and `nbf`
  with a leeway (60s), and `aud`. Its subject maps to a rxferrix user (created on first sight), so the identity is an
  ordinary user without a session id. The client simply passes the provider's token getter:
  `client.setAuth(async ({ forceRefresh }) => (await clerk.session?.getToken({ skipCache: forceRefresh })) ?? null)`
  (`null`, not an exception, once the user is signed out there).

### Endpoints

JSON bodies with camelCase keys. Success: the JSON object below. Failure: `{ "status": "error", "errorMessage",
"errorData": { "code", "data": null } }` with an HTTP status; a 429 has `{ "retryAfterSecs": n }` as `data` (whole
seconds, at least 1) besides the `Retry-After` header. Responses carry `Cache-Control: no-store`. Endpoints
that check credentials or send email are rate limited per client IP, IPv6 clients by their /64 (429 `rate_limited`);
email sending is also limited per address, and password sign-ins per account (users and administrators separately;
three times the per-address burst and twice its rate), so a guess rate spread over many addresses still meets a budget,
while one address can't keep an account locked. A few addresses can empty an account's budget, so a client that
signed in to the account before sends the `deviceToken` its sign-in returned: a valid one of that account is counted on
a budget of its own (the per-address size, per device) instead of the account's, so guesses from elsewhere don't keep
the owner's devices out; a missing, invalid or other account's token is the account's budget, and so is one given before the account's
password last changed (a change, reset or claim retires them). Confirming the current password while signed in
(`password/change`, `mfa/totp/setup`) spends a budget of the same size per account, apart from sign-in's. Sign-out shares the refresh budget. `serve --dev` turns
these limits off unless the app sets them (`AuthConfig::rate_limits`). Endpoints that take a password answer 503 `busy`, with
`Retry-After` and `{ "retryAfterSecs": n }`, when the server has all the password hashing it can do
(`--password-hash-memory`), and 429 `rate_limited` when one client IP has its share of it: the password was not checked. `Tokens` = `{ accessToken, refreshToken, expiresIn, userId? | adminId?, deviceToken? }`; `deviceToken` (on sessions a
sign-in started, for accounts with an email; valid 180 days, a new one with every sign-in) is opaque, grants nothing
by itself, and is kept by the client across sign-outs to send with its next password sign-in.

| Endpoint | Body | Response / notes |
|---|---|---|
| `GET /api/auth/providers` | | `{ password, magicLink, signups, oauth: ["github", …] }` |
| `POST /api/auth/signup` | `{ email, password, name? }` | `Tokens`, or `{ verificationRequired: true }`. 400 `email_in_use`, `weak_password` (< 8 chars), `invalid_password` (> 256 chars), `invalid_email`; 403 `signups_disabled`. Sends a verification email when email is configured. |
| `POST /api/auth/signin` | `{ email, password, deviceToken? }` | `Tokens`, or `MfaRequired` (below) when the user has two-factor authentication. 401 `invalid_credentials` for both unknown emails and wrong passwords (same timing); 403 `email_not_verified` when verification is required. |
| `POST /api/auth/refresh` | `{ refreshToken }` | `Tokens` (new refresh token; the same one again for a token rotated within the grace window). 401 `invalid_refresh_token`, `stale_refresh_token`, `refresh_token_reused` (session revoked), `session_expired`. |
| `POST /api/auth/signout` | `{ refreshToken? }` and/or `Authorization: Bearer` | `{}` always. Deletes the session (an unknown token is looked up without a write). Rate limited with refreshes. |
| `POST /api/auth/verify-email/request` | `{ email, redirectTo? }` | `{}` whether or not the address has an account (no enumeration). Emails unverified users. 503 `email_not_configured` when no email is configured (outside `--dev`, which logs emails), 400 `invalid_redirect`, 404 `not_enabled` without password sign-in. |
| `POST /api/auth/verify-email/confirm` | `{ token }` or `{ email, code }`, plus `password?`; `Authorization: Bearer` optional | `{}`. Besides the code, the request proves it comes from the account's holder: a bearer token of that user, or the account's `password` (an account without a password needs neither). 400 `invalid_code`; 400 `password_required` (neither proof; checked after the code, which stays usable); 401 `invalid_credentials` (wrong password, counted on the account's password confirmation budget). A password sign-up doesn't prove the address: without this, someone who signed up with another person's address would keep their password and sessions once that person clicked the link. The address's owner takes such an account over with a password reset. |
| `POST /api/auth/reset/request` | `{ email, redirectTo? }` | `{}` whether or not the address has an account (no enumeration). 503 `email_not_configured`, 400 `invalid_redirect`, and 404 `not_enabled` as for `verify-email/request`. |
| `POST /api/auth/reset/confirm` | `{ token }` or `{ email, code }`, plus `password` | `Tokens` or `MfaRequired`. Ends all other sessions of the user and marks the email verified. With `MfaRequired`, none of that happens (the password included) until `POST /api/auth/mfa/verify` accepts a code: the inbox alone doesn't change the password. |
| `POST /api/auth/password/change` | `{ currentPassword, newPassword }`, with the user's `Authorization: Bearer` access token | `{}`. Ends the user's other sessions; this one stays. `invalid_current_password` (400), `weak_password` (400), `unauthenticated` / `invalid_token` (401), `forbidden` (403, admin tokens). A user without a password sets one through a reset. |
| `POST /api/auth/magic/request` | `{ email, redirectTo? }` | `{}` whether or not the address has an account. Sends a link and a 6-digit code (15 minutes). 503 `email_not_configured` when no email is configured, 400 `invalid_email`, `invalid_redirect`; 404 `not_enabled` without magic-link sign-in. |
| `POST /api/auth/magic/verify` | `{ token }` or `{ email, code }` | `Tokens` or `MfaRequired`. Creates the user (email verified) on first sign-in when sign-ups are allowed. |
| `GET /api/auth/oauth/{provider}?redirect_to=<app url>&client_state=<random>` | | 302 to the provider (PKCE S256 + `state`, plus `nonce` and `response_mode=form_post` for Apple; sets the HttpOnly cookie `rxferrix_oauth_state`, which holds the flow sealed with a key of the server's (state, PKCE verifier, app URL, `client_state`, expiry), `SameSite=Lax` (plus `Secure` over https), or `SameSite=None; Secure` for Apple behind an https public URL). `client_state` (optional, 16-128 base64url characters, else 400 `invalid_request`) is a random value the app's page keeps and gets back with the tokens: the TS client's `oauthUrl()` sends one and `handleRedirectCallback()` accepts OAuth tokens only with it, so a URL carrying someone else's tokens can't sign the page into their account (login CSRF). |
| `GET /api/auth/oauth/{provider}/callback` | (from the provider) | 302 to the app URL with `#rxferrix_access_token=…&rxferrix_refresh_token=…&rxferrix_expires_in=…&rxferrix_user_id=…`, `#rxferrix_mfa_token=…` (the user has two-factor authentication: finish with `POST /api/auth/mfa/verify`), each with `&rxferrix_state=<client_state>` when the start had one, or `#rxferrix_error=<code>&rxferrix_error_description=…`. A `state` that names no pending flow of the provider gets a plain-text 400 (there is no app URL to return to). The cookie is checked before the flow is consumed: a callback replayed without it (`state_mismatch`) doesn't use up the flow of the browser that started it. |
| `POST /api/auth/oauth/{provider}/callback` | form `code, state, user?` (from Apple) | Apple only (`response_mode=form_post`; 405 for other providers): as the `GET`, answered with 303. `user` (the name) comes on the first sign-in only. |
| `POST /api/auth/admin/signin` | `{ email, password, deviceToken? }` | `Tokens` with `adminId` (`adm` claim), or `MfaRequired` when the administrator has two-factor authentication. |
| `GET /api/auth/admin/setup` | | `{ needsSetup }` |
| `POST /api/auth/admin/setup` | `{ token, email, password }` | `Tokens`. Creates the first admin with the one-time setup token that `serve` prints as `/_/setup#token=…` when no admin exists (401 `invalid_setup_token`, 400 `setup_done`). The link opens the dashboard's setup page. |
| `POST /api/auth/mfa/verify` | `{ mfaToken, code }` | `Tokens`: the second step of a sign-in. `code` is a TOTP code from the authenticator app, or a recovery code (case, spaces and dashes are ignored). 400 `invalid_mfa_code` (wrong, or a TOTP code already used), 429 `mfa_locked` with `Retry-After` (5 wrong codes in a row lock the factor for 5 minutes, 30 in a week until that week is over; a lock refuses TOTP codes only, a recovery code is still accepted), 401 `invalid_mfa_token` (expired after 5 minutes, malformed, or the factor was removed meanwhile: sign in again). |
| `GET /api/auth/mfa` | `Authorization: Bearer` (user or admin) | `{ enabled, pending, recoveryCodesLeft, methods: ["totp"] }`. |
| `POST /api/auth/mfa/totp/setup` | `{ password? }`, with `Authorization: Bearer` | `{ secret (base32), uri (otpauth://), qrSvg (<svg>) }`: starts (or restarts) an unconfirmed TOTP enrollment. Accounts with a password must give it: 400 `password_required` / `invalid_current_password`; 400 `mfa_already_enabled`; 403 `email_not_verified` for a user whose email isn't verified. |
| `POST /api/auth/mfa/totp/confirm` | `{ code }`, with `Authorization: Bearer` | `{ recoveryCodes: [8 × "xxxxx-xxxxx"] }`: the authenticator's first code confirms the factor; from then on sign-ins need a code. The recovery codes are shown only here. 400 `invalid_mfa_code`, `mfa_not_pending`. |
| `POST /api/auth/mfa/disable` | `{ code? }`, with `Authorization: Bearer` | `{}`. A confirmed factor needs a current TOTP or recovery code; a pending setup is dropped without one. 400 `invalid_mfa_code`, `mfa_not_enabled`. |
| `POST /api/auth/mfa/recovery-codes` | `{ code }`, with `Authorization: Bearer` | `{ recoveryCodes }`: new codes (the old ones stop working). |

`MfaRequired` = `{ mfaRequired: true, mfaToken, methods: ["totp"] }`: the first step succeeded for an account that has
two-factor authentication; no session exists until `POST /api/auth/mfa/verify`. The second-factor token is a JWT like
the access token (`typ: "mfa"`, `sub`, `adm?`, `mth`: the sign-in method, `pwd?`: a password reset's new password
hash, sealed with the server's key, 5 minutes) that grants nothing by itself:
it is refused wherever an access token is expected. Factors are per user or admin (`_mfa_factors`): the TOTP secret
(RFC 6238, SHA1, 6 digits, 30-second steps, one step of drift accepted) is stored sealed with the server's settings
key, recovery codes as keyed hashes; a TOTP code is accepted once (the step of the last accepted code is kept). The
`mfa/*` endpoints that take a bearer token refuse impersonation sessions and external JWTs (403 `forbidden`).
Impersonation, `sign_in_as` and external JWTs don't go through the second factor. Administrators reset a user's
factor with `_system/dashboard:reset_mfa` (audited); `admin disable-2fa <email>` does it for an administrator.

OAuth presets: `github`, `google`, `discord` (`identify email`; its email only if Discord verified it), `apple` (`name
email`; the profile is the ID token, verified against Apple's JWKS with `iss`, `aud`, `exp` and the flow's `nonce`;
the client secret is an ES256 JWT signed with the app's `.p8` key, generated and rotated by the server), and any OIDC
issuer. The state cookie must equal the callback's `state` (constant-time) and name a pending flow of that provider
(10 minutes, used once), whichever method the callback uses; Apple's cross-site `POST` is why its cookie is
`SameSite=None` (it binds the flow, it doesn't authenticate anything, so a third party posting with it attached can't
complete a sign-in: it doesn't know the value).

An email the provider didn't verify is never trusted: it can't claim an existing account (`email_in_use`), and a user
created from such a profile starts without an email (whatever the provider; GitHub's unverified primary address
included). A verified provider email that matches a user whose address was never verified (a password sign-up that
may be someone else's) takes the account over: its password, sessions, provider links and second factor are removed
(a magic link or a password reset claims it the same way). Confirming the
address through the verification link removes stale provider links the same way.

Codes are 6 digits (5 wrong attempts burn a code); link tokens are 256-bit. Both are stored as keyed hashes and work
once. Asking for a new code doesn't reset the guess budget: after 10 wrong codes for one email and purpose within an
hour, codes for it are refused until the hour is over, and only the link works; after 30 within a week, however spread
out, they are refused until the week is over (the link still works). Verification codes last 24 hours,
reset codes 30 minutes, sign-in codes 15 minutes.

**Redirects.** `redirectTo` / `redirect_to` must match the allowlist (`--auth-redirect-url`): same scheme, host and
port as an entry, and, when the entry has a path, that path or one below it. In `--dev`, any `http://localhost` or
loopback URL is allowed too. A URL that doesn't match is refused (400 `invalid_redirect`), never replaced. Without
`redirectTo` the first allowlist entry is used. Email links point at the app with the token in the fragment:
`<app url>#rxferrix_verify_token=…`, `#rxferrix_reset_token=…`, `#rxferrix_magic_token=…`; the TS client's
`handleRedirectCallback()` consumes them (and the OAuth fragment) and removes them from the address bar. Any URL can
carry such a fragment, so it acts only on what belongs to this browser: OAuth tokens and second-factor tokens with the
`rxferrix_state` its own `oauthUrl()` sent (else `state_mismatch`); a magic link (meant to work on another device)
only when this browser isn't signed in, otherwise it returns the token for the app to confirm (`confirmMagicLink`);
a verification link with this browser's session of the account, else it asks for the password. An impersonation link
(`POST /api/admin/impersonate`) has no `rxferrix_state`; it is recognized by marks only the server gives: its refresh
token starts with `imp.` (no other refresh token can: `.` is not in their base64url alphabet; kept on rotation) and its
access token has the claim `imp: true`.

## Admin endpoints

`GET /api/admin/logs`, `GET /api/admin/logs/stream` (Server-Sent Events) and `GET /api/admin/stats` serve the
dashboard's execution log and stats; `POST /api/admin/impersonate` mints a short-lived session of a user. They
require `Authorization: Bearer <access token>` of an admin session (also for the event stream, which clients read
with `fetch()` rather than `EventSource`, so tokens never go in URLs). The event stream ends with `event: expired`
when the token expires and with `event: revoked` as soon as the admin's session ends. The dashboard's data views use
the admin-only system functions (`_system/dashboard:*`, `_system/settings:*`, `_system/audit:*`, ...) over this
protocol. All of it is specified in docs/CONTRACT.md §4.

Operations endpoints, with the same admin bearer auth (docs/CONTRACT.md §4.2, §4.4):

- `GET /api/admin/backups`, `POST /api/admin/backups` (`{ includeAux?, includeFiles? }`),
  `GET /api/admin/backups/{name}` (download), `DELETE /api/admin/backups/{name}`.
- `GET /api/admin/export/{table}?format=jsonl|csv`: one table, streamed from a consistent snapshot.
- `POST /api/admin/import/{table}?mode=insert|upsert|replace&format=jsonl|csv`: a JSONL or CSV body (CSV as
  exported, cells typed with the table's shape), validated, then written in batches through the normal write path
  (subscriptions update as each batch commits).
- Staged restores: `POST /api/admin/backups/{name}/restore` or `POST /api/admin/restore?name=<file>` (the archive as
  the body) check a backup completely and stage it; it replaces the database at the next start of the server.
  `GET /api/admin/restore` (also part of `GET /api/admin/backups`) shows it, `DELETE /api/admin/restore` cancels it,
  `POST /api/admin/restore/restart` (only with `--restart-exit-code`) shuts the server down gracefully for its
  supervisor to restart it. Open sockets are closed by the shutdown; clients reconnect as after any restart.
- Continuous replication (`serve --replicate-to`): `GET /api/admin/replication` (`{ enabled: false }`, or the status:
  target, generation, shipped and current ts, lag in commits and ms, local journal size, last segment and snapshot,
  errors, the generations and their restorable ranges; also as `replication` in `GET /api/admin/backups`),
  `POST /api/admin/replication/snapshot` (a snapshot now), and `POST /api/admin/restore/point-in-time` with
  `{ toTs?, toTime?, generation? }`: the state at that commit ts or time is rebuilt from the replication target,
  checked, and staged exactly like an archive (then `restart` or the next start applies it).

`GET /metrics` (Prometheus text) exists only when the server runs with `--metrics`; with `--metrics-token` it needs
`Authorization: Bearer <token>` (a fixed token, not an access token).

## Serving the app

Requests that match no RxFerrix route (`/api/*`, `/_/*`, `/metrics`) or app route (`RxFerrix::routes`) go to the app's
static frontend when one is configured (`RxFerrix::static_dir`, `RxFerrix::embed_static`): the file, or `index.html` for
client-side routes. Paths under `/api` and `/_` are never answered with static files. See docs/CONTRACT.md §4.4.

## File storage

Files are uploaded through signed upload URLs and served by id. The Rust side (`ctx.storage`, the `_storage` table,
configuration) is in docs/CONTRACT.md §1.6; `uploadFile(uploadUrl, blob, { onProgress })` in `@rxferrix/client`
implements the client side of the upload.

### `POST /api/storage/upload?token=<token>[&filename=<name>]`

The URL comes from `ctx.storage.generate_upload_url()` (a mutation or action returns it to the client). The body is
the raw file content (not multipart form data); `Content-Type` is stored as the file's type (optional; must be a valid
`type/subtype[; params]` of at most 255 printable ASCII bytes; the media type is kept lowercased, with its `charset`
parameter only). `filename` is optional; only its last path segment is
kept (control characters removed, at most 255 characters). No `Authorization` is needed: the token is the
credential, and `createdBy` is whoever generated the URL.

- **200** `{ "storageId": "<id>" }` (an `Id<"_storage">`) once the blob is stored and its document committed.
- **400** `invalid_content_type`; `upload_failed` (the request body broke off).
- **403** `invalid_upload_url` (missing, malformed or wrongly signed token), `upload_url_expired` (older than an
  hour), `upload_url_used` (an upload with it already succeeded).
- **409** `upload_in_progress` (another upload with the same URL is running).
- **413** `file_too_large`: refused up front when `Content-Length` exceeds the limit (default 100 MiB), otherwise as
  soon as the streamed body does. Nothing is stored and the URL stays usable.
- **429** `rate_limited` with `Retry-After` and `{ "retryAfterSecs": n }` as data (per client IP; default burst 60, 120 per minute).

Errors use the auth endpoints' shape (`{ "status": "error", "errorMessage", "errorData": { "code", "data" } }`) and
`Cache-Control: no-store`. A failed upload doesn't use the URL up; it can be retried until it expires.

### `GET /api/storage/{id}[?exp=<s>&sig=<sig>][&thumb=WxH[&fit=contain|cover]][&download=1]` (and `HEAD`)

`ctx.storage.get_url(id)` returns this URL (absolute when the server has a public URL). Anyone holding it can read the
file: ids carry 96 random bits, so URLs are unguessable capabilities, and they never change.

**Signed URLs.** `ctx.storage.get_signed_url(id, ttl)` returns the URL with `exp` (expiry, seconds since the epoch)
and `sig` (base64url HMAC-SHA256 of `<id>\n<exp>` with a server key). Other parameters (`thumb`, `fit`, `download`)
can be appended; the signature covers the file and the expiry only. A response to a signed URL is cached at most
until it expires (`max-age` ≤ the time left). With **private storage** (`--storage-private`), a request without a
signature is refused, so signed URLs are the only way to read files.

- **403** `signature_required` (private storage, no `exp`/`sig`; also for unknown ids), `invalid_signature`
  (malformed, tampered with, or for another file; also when only one of `exp`/`sig` is given), `url_expired`.
  Checked before anything else.
- **200** the content, streamed, with `Content-Type` (as stored, else `application/octet-stream`),
  `Content-Length`, `ETag: "<sha256>"`, `Accept-Ranges: bytes`, `Cache-Control: private, max-age=2592000, immutable`
  (a file's content never changes), `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and
  `Content-Disposition`.
- **304** when `If-None-Match` lists the ETag (or `*`).
- **206** for a single `Range: bytes=a-b | a- | -n`, with `Content-Range: bytes a-b/size`. `If-Range` with another
  ETag, and malformed `Range` headers (one malformed range-spec invalidates the header), get the whole file (200).
- **206 `multipart/byteranges`** for several ranges (RFC 9110 §14.6): `Content-Type: multipart/byteranges;
  boundary=<32 hex chars>` and an exact `Content-Length`; each part is
  `--<boundary>\r\nContent-Type: <type>\r\nContent-Range: bytes a-b/size\r\n\r\n<bytes>\r\n`, and the body
  ends with `--<boundary>--\r\n`.
  Unsatisfiable ranges in the set are dropped; overlapping and adjacent ranges are coalesced, and parts come in
  ascending order (whatever the request's order). If one range is left after that, the response is a plain single
  `206`. More than 16 ranges: the header is ignored (200 with the whole file).
- **416** when no range is satisfiable, with `Content-Range: bytes */size`.
- **404** `not_found` for unknown or deleted files and ids of other tables.

**Thumbnails** (`thumb=WxH`, or `thumb=N` for an `N×N` box; `fit=contain` (default) or `cover`): for files whose type is `image/jpeg`, `image/png`,
`image/webp` or `image/gif` (the first frame). `contain` fits the image inside `W×H` keeping its aspect ratio and never
scales up; `cover` fills exactly `W×H` (scaled, center cropped). `W` and `H` go from 1 to 1024 unless the server
allows only a list of sizes (`StorageConfig::thumbnail_sizes`). The response is a PNG when the image has
transparency, otherwise a JPEG, with `Content-Type` accordingly, `ETag: "<sha256>.t1.<W>x<H>.<fit>"` (one per
variant; `If-None-Match` → 304), `Content-Disposition: inline`, `Accept-Ranges: none` (ranges are ignored), and the
same caching and security headers. Generated once, then cached on the server (at most 16 variants per file by default, `StorageConfig::thumbnail_max_variants`: the oldest make room, and are generated again when asked for); deleting the file deletes them.
- **400** `invalid_thumbnail`: a malformed `thumb` or `fit`, or a size that isn't allowed (the message lists them).
- **415** `unsupported_image`: not one of the four types (by content type, then by the bytes).
- **422** `image_too_large`: more than 40 megapixels (refused from the image header, before decoding: decompression
  bombs cost nothing), or a file over 32 MiB; `invalid_image`: the bytes can't be decoded.
- **429** `rate_limited` with `Retry-After` and `{ "retryAfterSecs": n }`: variants not yet cached are limited per client IP (default burst 100, 120
  per minute; `StorageConfig::thumbnail_rate_limit`), so a loop over sizes can't spend the server's CPU and disk.
  Cached variants are served regardless, and so are those that another request is having generated at that moment.

**Content-Disposition and active content.** Images (png, jpeg, gif, webp, avif, bmp, ico), audio, video,
`text/plain`, `text/csv`, `application/json` and `application/pdf` are `inline`; everything else, in particular
HTML, SVG, XML and JavaScript, is an `attachment`, so an upload can't run script on the app's origin. `?download=1`
forces `attachment`. The original file name is included (`filename="…"; filename*=UTF-8''…`). Every response except
inline PDFs (which browsers refuse to render sandboxed) also carries `Content-Security-Policy: default-src 'none';
style-src 'unsafe-inline'; sandbox`, which gives a file rendered by a browser an opaque origin.
