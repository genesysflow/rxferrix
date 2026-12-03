# Logs and metrics

Use process logs to diagnose startup and infrastructure problems, execution logs to inspect backend calls, and metrics to track the server over time.

## Read process logs

When stdout is not a terminal, `serve` emits JSON lines containing timestamp, level, target, fields, and span context. This suits systemd, Docker, and log collectors.

Choose a format explicitly with `--log-format pretty`, `compact`, or `json`, or `RXFERRIX_LOG_FORMAT`. Use `RUST_LOG` to filter targets and levels.

## Add logs inside functions

```rust
use rxferrix::log;

// Inside a function:
log::info!(task_id = %id, "completed a task");
```

Function logs are captured with the execution and shown in **Dashboard → Logs** and function activity. The execution log lives in `aux.db`. In `--dev`, responses also include function log lines; production clients do not receive those lines.

## See where a call's time went

Open a call in **Dashboard → Logs** to see its trace: how its time splits between the steps it timed, the functions it called (`ctx.run_*`), the database (its `ctx.db` reads and writes, decoding the documents it read included), waiting for the writer, the commit, and the rest of the function, then each of those on a timeline. Calls another function made are listed under it; turn off **group nested calls** to see each as a row of its own (a search by path, kind, outcome or duration lists matching nested calls either way). "In the function" is the time not taken by anything above: the function's own code, and rxferrix's work around it such as decoding the arguments and encoding the result (a query that returns hundreds of documents spends a good part of its time there). A mutation's trace shows how long it waited for the writer before it began: time the call's caller waited, which is not part of the mutation's duration, so a long wait points at other mutations holding the writer.

Time the slow parts a function waits on outside rxferrix, such as HTTP requests, with `log::step`:

```rust
use rxferrix::log;

// Inside an action:
let intent = log::step("POST api.stripe.com", charge(&order)).await?;
```

A plain call (no nested call, no timed step) records only its database time, and its writer wait and commit if it is a mutation, so traces add almost nothing to each call.

## See what a mutation made rerun

A mutation that wrote something has a **Reruns** tab in **Dashboard → Logs**: the subscription queries its commit made run again, each on a timeline from the commit (queued, then running), whether its result changed (only then were its subscribers sent anything), how many subscribers it has, and the index whose written key invalidated it. A query that reran often in the last minutes while its result rarely changed is pointed out: every write to what it reads reruns it, so a narrower read (an index on what it filters by) saves that work.

The subscription manager keeps the last 5000 reruns in memory. Each query is credited to the first commit that invalidated it: one already rerunning for an earlier commit is credited to that one, so the list is what the manager could attribute, not an exact count.

## See where a function's time goes

**Dashboard → Functions** shows, for the selected function and time range, where its calls' time went: the average call per time bucket split into waiting for the writer, the commit, the database, nested calls, timed steps and the function itself (switch to **Slowest 5%** for the slow calls), and a typical call next to a slow one, with what makes the slow ones slow. When the writer wait rises well above usual, the chart marks when, and lists the functions whose mutations held the writer longest then.

## Follow a scheduled job

A job in **Dashboard → Scheduler** shows the execution that scheduled it (its trace on a click), the job, and its `onComplete` mutation, then each attempt with its outcome and where its time went; an attempt opens its trace. Each attempt is a call of its own in the Logs, with the job's id.

Log enough context to diagnose a call without including credentials or sensitive payloads. Expected client failures should use `UserError`; unexpected failures retain details in server tooling while the production client receives `Server Error`.

## Enable Prometheus metrics

```sh
./my-app serve --dir /var/lib/my-app --metrics
```

This exposes `/metrics`. Set `--metrics-token` or `RXFERRIX_METRICS_TOKEN` to require a bearer token when scraping.

Metrics cover requests and status codes, function execution times, commits, connections, subscriptions, reruns, cache activity, database sizes, scheduler depth, and dropped log entries. Replication and analytics lag appear when those services are enabled.

Watch sustained errors, slow mutations holding the writer, growing scheduler queues, disk growth, and replication lag. The dashboard's **Overview** gives an interactive view of several of the same signals; its **Slowest functions** table ranks the queries and mutations of the last 24 hours by p95 duration, with a bar comparing their p50 and p95 on one scale, and **Slow calls** opens **Logs** on the calls of that function at least as slow as its p95 (the Logs page's duration filter narrows any view the same way).

## Check health

`./my-app health` checks `http://127.0.0.1:8090/api/health` by default. Pass another URL when the listener differs. The command exits 0 for success and 1 for failure, making it usable in minimal containers without curl.

During a container takeover, the old process may deliberately stay alive without serving. Follow the [deployment probe guidance](/operations/zero-downtime#requirements-for-a-custom-deployment) so a liveness restart does not make it take the data back.
