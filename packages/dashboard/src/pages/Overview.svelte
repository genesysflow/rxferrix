<script lang="ts">
  import type { Snippet } from "svelte";
  import type { DocumentSizes, FunctionStats, Stats, Timeseries } from "../lib/api.js";
  import { fetchDocumentSizes, fetchStats, fetchTimeseries } from "../lib/admin.js";
  import { background } from "../lib/background.svelte.js";
  import { fillBuckets, RANGES, rangeWindow, totals } from "../lib/chart.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatBytes, formatDuration, formatSpan, formatTime, formatUptime } from "../lib/format.js";
  import { href, link } from "../lib/router.svelte.js";
  import BackgroundToggle from "../components/BackgroundToggle.svelte";
  import Empty from "../components/Empty.svelte";
  import IdLink from "../components/IdLink.svelte";
  import LineChart from "../components/LineChart.svelte";
  import Panel from "../components/Panel.svelte";

  const ctx = dashboardContext();
  let stats = $state<Stats | null>(null);
  let error = $state<string | null>(null);
  /**
   * Every app function's executions over the last 24 hours, in 15-minute buckets (refreshed every 30s); without
   * background work when it is hidden (as are the busiest and failing functions).
   */
  let series = $state<Timeseries | null>(null);
  /** Recent samples of the live counters (one per poll, 5 minutes' worth), for the live charts. */
  let history = $state<Sample[]>([]);
  let previous: Stats | null = null;

  interface Sample {
    at: number;
    commits: number;
    /** Null for the first sample (no previous one to compare with). */
    reruns: number | null;
    sockets: number;
    subscriptions: number;
    /** Shared queries with a subscriber (not the cached ones nobody watches). */
    shared: number;
    pending: number;
    running: number;
    /** Percent of the cache lookups since the previous poll that hit (null without lookups). */
    hitRate: number | null;
  }

  const DAY = RANGES.find((r) => r.id === "24h")!;

  // Restarted (polling at once) when background work is hidden or shown.
  $effect(() => {
    const excludeBackground = background.hidden;
    let stopped = false;
    async function poll() {
      try {
        const next = await fetchStats(ctx.auth, { excludeBackground });
        if (stopped) return;
        const o = next.overview;
        const p = previous?.overview;
        // Reruns per second between two polls (the server reports a running total).
        const reruns =
          p && o.queryReruns !== undefined && p.queryReruns !== undefined
            ? Math.max(0, o.queryReruns - p.queryReruns) / Math.max(0.001, (o.now - p.now) / 1000)
            : null;
        const hits = p ? (o.cacheHits ?? 0) - (p.cacheHits ?? 0) : 0;
        const lookups = p ? hits + (o.cacheMisses ?? 0) - (p.cacheMisses ?? 0) : 0;
        const sample: Sample = {
          at: o.now,
          commits: o.commitsPerSecond ?? 0,
          reruns,
          sockets: o.sockets,
          subscriptions: o.subscriptions,
          shared: liveShared(o),
          pending: o.queueDepth ?? 0,
          running: o.runningJobs ?? 0,
          hitRate: lookups > 0 ? (Math.max(0, hits) / lookups) * 100 : null,
        };
        history = [...history, sample].slice(-100);
        previous = next;
        stats = next;
        error = null;
      } catch (e) {
        if (stopped) return;
        error = e instanceof Error ? e.message : String(e);
      }
      if (!stopped) timer = setTimeout(poll, 3000);
    }
    async function pollSeries() {
      try {
        const { since, until } = rangeWindow(DAY.rangeMs, DAY.bucketMs, Date.now());
        const s = await fetchTimeseries(ctx.auth, { bucket: DAY.bucketMs, since, until, excludeBackground });
        if (!stopped) series = s;
      } catch {
        // The stats poll reports a failing server; the charts keep their last data.
      }
      if (!stopped) seriesTimer = setTimeout(pollSeries, 30_000);
    }
    let timer = setTimeout(poll, 0);
    let seriesTimer = setTimeout(pollSeries, 0);
    return () => {
      stopped = true;
      clearTimeout(timer);
      clearTimeout(seriesTimer);
    };
  });

  const appFunctions = $derived((stats?.functions ?? []).filter((f) => !f.path.startsWith("_system")));
  const byCalls = $derived([...appFunctions].sort((a, b) => b.calls - a.calls).slice(0, 8));
  /** Server errors first: user errors (a `UserError`, bad args) are the callers' doing, not the app's. */
  const byErrors = $derived(
    [...appFunctions]
      .filter((f) => f.errors > 0)
      .sort((a, b) => b.serverErrors - a.serverErrors || b.userErrors - a.userErrors)
      .slice(0, 8),
  );
  /** Queries and mutations by p95: actions are left out, as they mostly wait on other services. */
  const slowest = $derived(
    appFunctions
      .filter((f) => f.kind !== "action")
      .sort((a, b) => b.p95Us - a.p95Us || b.maxUs - a.maxUs)
      .slice(0, 8),
  );
  /** Document sizes: read on request only, as the server reads the length of every document. */
  let sizes = $state<DocumentSizes | null>(null);
  let scanning = $state(false);
  let sizesError = $state<string | null>(null);
  async function scanSizes() {
    scanning = true;
    sizesError = null;
    try {
      sizes = await fetchDocumentSizes(ctx.auth);
    } catch (e) {
      sizesError = e instanceof Error ? e.message : String(e);
    } finally {
      scanning = false;
    }
  }

  const appTables = $derived((ctx.tables ?? []).filter((t) => !t.system));
  const totalBytes = $derived((stats?.overview.files ?? []).reduce((n, f) => n + f.bytes, 0));

  const points = $derived(series ? fillBuckets(series) : []);
  const pointTimes = $derived(points.map((p) => p.t));
  const sum = $derived(totals(points));
  const times = $derived(history.map((h) => h.at));
  const pick = (f: (h: Sample) => number | null) => history.map(f);

  /** The server counts the cached queries (nobody subscribed) among its shared queries. */
  function liveShared(o: Stats["overview"]): number {
    return Math.max(0, (o.sharedQueries ?? 0) - (o.cachedQueries ?? 0));
  }

  function cacheHitRate(o: Stats["overview"]): string {
    const total = (o.cacheHits ?? 0) + (o.cacheMisses ?? 0);
    return total === 0 ? "–" : `${Math.round(((o.cacheHits ?? 0) / total) * 100)}%`;
  }

  const rate = (n: number) => (n >= 100 ? n.toFixed(0) : n >= 10 ? n.toFixed(1) : n.toFixed(2));
  const count = (n: number) => (n >= 10_000 ? `${Number((n / 1000).toFixed(0))}k` : n >= 1000 ? `${Number((n / 1000).toFixed(1))}k` : `${Number(n.toFixed(2))}`);
  const percent = (n: number) => `${Number(n.toFixed(n < 1 ? 2 : n < 10 ? 1 : 0))}%`;
  const ms = (n: number) => (n >= 1000 ? `${Number((n / 1000).toFixed(1))}s` : n >= 10 ? `${Math.round(n)}ms` : `${Number(n.toFixed(2))}ms`);
  const live = "Collecting samples…";
</script>

{#snippet section(title: string, note: string, body: Snippet)}
  <details class="section" open>
    <summary><span class="chevron" aria-hidden="true"></span>{title}<span class="note faint">{note}</span></summary>
    {@render body()}
  </details>
{/snippet}

{#snippet stat(value: string | number, sub: string, testid?: string)}
  <div class="value" data-testid={testid}>{value}</div>
  <div class="sub">{sub}</div>
{/snippet}

{#snippet headline(value: string, sub: string, testid?: string)}
  <div class="headline"><span class="value" data-testid={testid}>{value}</span><span class="sub">{sub}</span></div>
{/snippet}

{#snippet slowTable(rows: FunctionStats[])}
  {#if rows.length === 0}
    <p class="muted small">No query or mutation calls in the last 24 hours.</p>
  {:else}
    {@const scale = Math.max(1, ...rows.map((f) => f.p95Us))}
    <table class="grid slow" data-testid="slowest-functions">
      <thead>
        <tr>
          <th>Function</th><th class="col-kind">Kind</th><th class="num col-calls">Calls</th><th class="num col-p50">p50</th><th class="num">p95</th>
          <th class="num col-max">Max</th><th class="bar-col">Latency</th><th></th>
        </tr>
      </thead>
      <tbody>
        {#each rows as f (f.path)}
          <tr>
            <td><a href={href("functions", [], { fn: f.path })} onclick={link} class="mono">{f.path}</a></td>
            <td class="col-kind"><span class="badge {f.kind}">{f.kind}</span></td>
            <td class="num col-calls">{f.calls}</td>
            <td class="num col-p50 muted">{formatDuration(f.p50Us)}</td>
            <td class="num"><strong>{formatDuration(f.p95Us)}</strong></td>
            <td class="num col-max muted">{formatDuration(f.maxUs)}</td>
            <td class="bar-col">
              <div class="range" title="p50 {formatDuration(f.p50Us)} · p95 {formatDuration(f.p95Us)} · max {formatDuration(f.maxUs)}">
                <span class="p95" style:width="{(f.p95Us / scale) * 100}%"></span>
                <span class="p50" style:width="{(f.p50Us / scale) * 100}%"></span>
              </div>
            </td>
            <td class="action">
              <a
                href={href("logs", [], { fn: f.path, minUs: String(f.p95Us) })}
                onclick={link}
                title="The calls of {f.path} that took {formatDuration(f.p95Us)} (its p95) or longer"
                aria-label="Slow calls of {f.path}"
              ><span class="label">Slow calls</span> →</a>
            </td>
          </tr>
        {/each}
      </tbody>
    </table>
  {/if}
{/snippet}

{#snippet errorCount(f: FunctionStats, outcome: "userError" | "serverError", n: number)}
  {#if n > 0}
    <a href={href("logs", [], { fn: f.path, outcome })} onclick={link} title="The {outcome === 'serverError' ? 'server' : 'user'} errors of {f.path}">{n}</a>
  {:else}{n}{/if}
{/snippet}

<!-- `split`: a column each for server and user errors, in place of p50 ("Most errors"); otherwise one Errors column,
     red when some were server errors, amber when all were the callers' (the split in its tooltip). -->
{#snippet fnTable(rows: FunctionStats[], empty: string, split = false)}
  {#if rows.length === 0}
    <p class="muted small">{empty}</p>
  {:else}
    <table class="grid">
      <thead>
        <tr>
          <th>Function</th><th>Calls</th>
          {#if split}
            <th title="Failed through the server: a bug, a panic, a timeout, a failed commit">Server errors</th>
            <th title="Failed through the caller: a UserError, invalid args, an unknown function">User errors</th>
          {:else}
            <th>Errors</th><th>p50</th>
          {/if}
          <th>p95</th>
        </tr>
      </thead>
      <tbody>
        {#each rows as f (f.path)}
          <tr>
            <td><a href={href("functions", [], { fn: f.path })} onclick={link} class="mono">{f.path}</a></td>
            <td>{f.calls}</td>
            {#if split}
              <td class:error-text={f.serverErrors > 0}>{@render errorCount(f, "serverError", f.serverErrors)}</td>
              <td class:warn-text={f.userErrors > 0}>{@render errorCount(f, "userError", f.userErrors)}</td>
            {:else}
              <td
                class:error-text={f.serverErrors > 0}
                class:warn-text={f.serverErrors === 0 && f.userErrors > 0}
                title={f.errors > 0 ? `${f.serverErrors} server errors · ${f.userErrors} user errors` : undefined}>{f.errors}</td
              >
              <td>{formatDuration(f.p50Us)}</td>
            {/if}
            <td>{formatDuration(f.p95Us)}</td>
          </tr>
        {/each}
      </tbody>
    </table>
  {/if}
{/snippet}

<div class="page">
  <header class="page-header">
    <div class="page-heading"><h1>Overview</h1><p>Your application, at a glance.</p></div>
    {#if stats}<span class="badge version">v{stats.overview.version}{stats.overview.dev ? " · dev" : ""}</span>{/if}
    <span class="spacer"></span>
    <BackgroundToggle />
    <span class="refresh" class:stale={error !== null}><span aria-hidden="true"></span>{error ? "Retrying connection" : "Updates every 3s"}</span>
  </header>
  <div class="page-body">
    {#if error}<div class="alert" role="alert">{error}</div>{/if}
    {#if !stats}
      {#if !error}<Empty title="Loading stats…" />{/if}
    {:else}
      {@const o = stats.overview}

      {#snippet statusBody()}
        <div class="tiles">
          <Panel title="Documents" icon="data" help="Documents in every table, system tables included.">
            {@render stat(o.documents, `across ${o.tables} tables`)}
          </Panel>
          <Panel title="Connections" icon="workflows" help="Open WebSocket connections, and the live query subscriptions they hold.">
            {@render stat(o.sockets, `${o.subscriptions} live subscriptions`, "stat-sockets")}
          </Panel>
          <Panel title="Functions" icon="functions" help="Queries, mutations and actions the app registers.">
            {@render stat(o.registeredFunctions, "registered functions")}
          </Panel>
          <Panel title="Storage" icon="backups" help="data.db and aux.db on disk, write-ahead logs included.">
            {@render stat(formatBytes(totalBytes), "database + write-ahead logs")}
          </Panel>
        </div>
        <div class="tiles secondary-stats">
          <Panel title="Commit ts" help="The timestamp of the latest commit, and when it happened.">
            {@render stat(o.ts, formatTime(o.commitTime), "stat-ts")}
          </Panel>
          <Panel title="Uptime" help="How long this server process has been running.">
            {@render stat(formatUptime(o.now - o.startedAt), `since ${formatTime(o.startedAt)}`)}
          </Panel>
          <Panel
            title="Dropped log entries"
            help="Execution log entries dropped because the writer fell behind; non-zero means the log is incomplete."
            warn={o.droppedLogEntries > 0}
          >
            {@render stat(o.droppedLogEntries, "execution log backlog")}
          </Panel>
          {#if stats!.olap}
            {@const a = stats!.olap}
            <Panel title="Analytics copy" help={a.detail ?? "The analytics copy of the data (--olap)."} warn={a.state === "failed"} testid="stat-olap">
              <div class="value small-value">{a.state}</div>
              <div class="sub">
                {a.latestTs - a.appliedTs} commits behind{a.lagMs > 0 ? ` (${formatSpan(a.lagMs)})` : ""} ·
                {a.tables.reduce((n, t) => n + t.rows, 0)} rows · {formatBytes(a.sizeBytes)}{a.rebuilding
                  ? ` · rebuilding ${a.rebuilding.full ? "every table" : a.rebuilding.tables.join(", ")}`
                  : ""}
              </div>
            </Panel>
          {/if}
          <Panel title="Prometheus" help="Whether the server exposes Prometheus metrics at /metrics.">
            <div class="value small-value">{o.metricsEnabled ? "on" : "off"}</div>
            <div class="sub">{o.metricsEnabled ? "/metrics is served" : "start with --metrics"}</div>
          </Panel>
        </div>
      {/snippet}
      {@render section("Status", "Current server metrics", statusBody)}

      {#snippet functionsBody()}
        <div class="charts function-charts">
          <Panel
            title="Function Calls"
            help="Calls of every app function per 15 minutes, and how many of them failed: server errors (a bug, a panic, a timeout, a failed commit) and user errors (a UserError, invalid args, an unknown function: the caller's doing)."
          >
            {#snippet actions()}<span class="total">{count(sum.calls)} calls</span>{/snippet}
            <LineChart
              label="Function calls"
              times={pointTimes}
              step={series?.bucket ?? 0}
              format={count}
              whole
              empty="No function calls yet."
              series={[
                { label: "Calls", color: "var(--series-1)", values: points.map((p) => p.calls) },
                // Server errors last: drawn on top where the two lines meet.
                { label: "User errors", color: "var(--warn)", values: points.map((p) => p.userErrors) },
                { label: "Server errors", color: "var(--err)", values: points.map((p) => p.serverErrors) },
              ]}
            />
          </Panel>
          <Panel
            title="Failure Rate"
            help="The share of app function calls that failed, per 15 minutes: through the server (a bug, a panic, a timeout, a failed commit) or through the caller (a UserError, invalid args, an unknown function)."
          >
            {#snippet actions()}
              <span class="total" data-testid="failure-rate">
                <span class:error-text={sum.serverErrors > 0}>{percent(sum.serverErrorRate * 100)} server</span> ·
                <span class:warn-text={sum.userErrors > 0}>{percent(sum.userErrorRate * 100)} user</span>
              </span>
            {/snippet}
            <LineChart
              label="Failure rate"
              times={pointTimes}
              step={series?.bucket ?? 0}
              format={percent}
              max={100}
              empty="No function calls yet."
              series={[
                // Server errors last: drawn on top where the two lines meet.
                { label: "User errors", color: "var(--warn)", values: points.map((p) => (p.calls ? (p.userErrors / p.calls) * 100 : null)) },
                { label: "Server errors", color: "var(--err)", values: points.map((p) => (p.calls ? (p.serverErrors / p.calls) * 100 : null)) },
              ]}
            />
          </Panel>
          <Panel title="Latency" help="The median (p50) and 95th percentile (p95) duration of app function calls, per 15 minutes.">
            {#snippet actions()}{#if sum.worstP95 !== null}<span class="total">worst p95 {ms(sum.worstP95)}</span>{/if}{/snippet}
            <LineChart
              label="Latency"
              times={pointTimes}
              step={series?.bucket ?? 0}
              format={ms}
              empty="No function calls yet."
              series={[
                { label: "p50", color: "var(--series-1)", values: points.map((p) => p.p50) },
                { label: "p95", color: "var(--series-2)", values: points.map((p) => p.p95) },
              ]}
            />
          </Panel>
        </div>
        <div class="tables">
          <Panel title="Busiest functions" help="The app functions called most in the last 24 hours.">
            {@render fnTable(byCalls, "No function calls in the last 24 hours.")}
          </Panel>
          <Panel title="Most errors" help="The app functions that failed most in the last 24 hours: by server errors, then by user errors.">
            {@render fnTable(byErrors, "No errors in the last 24 hours.", true)}
          </Panel>
        </div>
        <div class="tables slow-panel">
          <Panel
            title="Slowest functions"
            help="The app queries and mutations whose slowest 5% of calls (p95) take longest, over the last 24 hours. The bar shows the median (p50) and p95 on one scale; Slow calls lists the calls that took at least the p95."
          >
            {#snippet actions()}
              {#if slowest.length}
                <span class="legend" aria-hidden="true">
                  <span class="key"><span class="swatch p50"></span>p50</span>
                  <span class="key"><span class="swatch p95"></span>p95</span>
                </span>
              {/if}
            {/snippet}
            {@render slowTable(slowest)}
          </Panel>
        </div>
      {/snippet}
      {@render section("Functions", background.hidden ? "last 24 hours · background jobs hidden" : "last 24 hours", functionsBody)}

      {#if o.commitsPerSecond !== undefined}
        {#snippet liveBody()}
          <div class="charts" data-testid="live-stats">
            <Panel title="Commits / s" help="Write transactions committed per second, averaged over the last 10 seconds.">
              {@render headline(rate(o.commitsPerSecond!), "over the last 10 seconds", "stat-commits")}
              <LineChart label="Commits per second" {times} format={count} empty={live} series={[{ label: "Commits / s", color: "var(--series-1)", values: pick((h) => h.commits) }]} />
            </Panel>
            <Panel title="Query reruns / s" help="Subscribed queries rerun per second because a commit changed what they read.">
              {@render headline(rate(history.at(-1)?.reruns ?? 0), `${o.queryReruns ?? 0} reruns in ${o.subscriptionRounds ?? 0} rounds since start`)}
              <LineChart label="Query reruns per second" {times} format={count} empty={live} series={[{ label: "Reruns / s", color: "var(--series-1)", values: pick((h) => h.reruns) }]} />
            </Panel>
            <Panel title="Subscriptions" help="Open connections, the live subscriptions they hold, and the distinct (shared) queries serving them. Cached queries nobody subscribes to are counted apart.">
              {@render headline(String(liveShared(o)), `shared queries serving ${o.subscriptions} subscriptions · ${o.cachedQueries ?? 0} cached`)}
              <LineChart
                label="Subscriptions"
                {times}
                format={count}
                whole
                empty={live}
                series={[
                  { label: "Connections", color: "var(--series-1)", values: pick((h) => h.sockets) },
                  { label: "Subscriptions", color: "var(--series-2)", values: pick((h) => h.subscriptions) },
                  { label: "Shared queries", color: "var(--series-3)", values: pick((h) => h.shared) },
                ]}
              />
            </Panel>
            <Panel title="Query Cache" help="New subscriptions, HTTP queries and ctx.run_query calls answered from the cache, as a share of all lookups: since the server started in the headline, per 3-second sample in the chart." testid="stat-cache">
              {@render headline(cacheHitRate(o), `hit rate since start · ${formatBytes(o.cacheBytes ?? 0)} kept`)}
              <LineChart
                label="Query cache hit rate"
                {times}
                format={percent}
                min={100}
                max={100}
                empty={times.length < 2 ? live : "No cache lookups in the last 5 minutes."}
                series={[{ label: "Hit rate", color: "var(--series-3)", values: pick((h) => h.hitRate) }]}
              />
            </Panel>
            <Panel title="Scheduler" help="Scheduled jobs waiting to run, and scheduled actions in progress." href={href("scheduler", [], { state: "pending" })} onclick={link}>
              {@render headline(String(o.queueDepth ?? 0), `pending jobs · ${o.runningJobs ?? 0} running`, "stat-queue")}
              <LineChart
                label="Scheduler queue"
                {times}
                format={count}
                whole
                empty={live}
                series={[
                  { label: "Pending", color: "var(--series-1)", values: pick((h) => h.pending) },
                  { label: "Running", color: "var(--series-2)", values: pick((h) => h.running) },
                ]}
              />
            </Panel>
          </div>
        {/snippet}
        {@render section("Live", "sampled every 3s · last 5 minutes", liveBody)}
      {/if}

      {#snippet storageBody()}
        <div class="tables">
          <Panel title="Tables" help="The app's tables, their documents and indexes.">
            {#if appTables.length === 0}
              <p class="muted small">No app tables yet.</p>
            {:else}
              <table class="grid">
                <thead><tr><th>Table</th><th>Documents</th><th>Indexes</th></tr></thead>
                <tbody>
                  {#each appTables as t (t.name)}
                    <tr>
                      <td><a href={href("data", [t.name])} onclick={link}>{t.name}</a></td>
                      <td>{t.documents}</td>
                      <td class="muted">{t.indexes.filter((i) => !i.builtin).map((i) => i.name).join(", ") || "—"}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            {/if}
          </Panel>
          <Panel title="Files" help="The database files on disk.">
            <table class="grid">
              <tbody>
                {#each o.files as f (f.name)}
                  <tr><td class="mono">{f.name}</td><td>{formatBytes(f.bytes)}</td></tr>
                {/each}
              </tbody>
            </table>
          </Panel>
        </div>
        <div class="tables sizes" data-testid="document-sizes">
          <Panel
            title="Largest documents"
            help="The largest documents in every table, system tables included, by the size of their JSON. Every read of a document reads all of it: images and other large data belong in file storage, with the file's id in the document."
          >
            {#snippet actions()}
              <button class="small" onclick={scanSizes} disabled={scanning}>{scanning ? "Scanning…" : sizes ? "Scan again" : "Scan"}</button>
            {/snippet}
            {#if sizesError}<p class="error-text small" role="alert">{sizesError}</p>{/if}
            {#if !sizes}
              <p class="muted small">Reads the size of every document (not its contents), which takes a moment on a large database.</p>
            {:else if sizes.largest.length === 0}
              <p class="muted small">No documents.</p>
            {:else}
              <table class="grid">
                <thead><tr><th>Table</th><th>Document</th><th>Size</th></tr></thead>
                <tbody>
                  {#each sizes.largest as d (d.id)}
                    <tr>
                      <td>{d.table}</td>
                      <td><IdLink id={d.id} /></td>
                      <td class:warn-text={d.bytes > sizes.warnBytes} title={d.bytes > sizes.warnBytes ? `Over ${formatBytes(sizes.warnBytes)}` : undefined}>{formatBytes(d.bytes)}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
            {/if}
          </Panel>
          <Panel title="Document size by table" help="The documents of each table and the size of their JSON (in the database, before compression in backups), largest first.">
            {#if !sizes}
              <p class="muted small">Scan to see how large each table's documents are.</p>
            {:else}
              <table class="grid">
                <thead><tr><th>Table</th><th>Documents</th><th>Total</th><th>Largest</th></tr></thead>
                <tbody>
                  {#each sizes.tables as t (t.table)}
                    <tr>
                      <td>{t.table}</td>
                      <td>{t.documents}</td>
                      <td>{formatBytes(t.bytes)}</td>
                      <td class:warn-text={t.largest > sizes.warnBytes}>{formatBytes(t.largest)}</td>
                    </tr>
                  {/each}
                </tbody>
              </table>
              <p class="muted small">At commit ts {sizes.ts}.</p>
            {/if}
          </Panel>
        </div>
      {/snippet}
      {@render section("Storage", "", storageBody)}
    {/if}
  </div>
</div>

<style>
  .page-heading p {
    margin: 3px 0 0;
    color: var(--muted);
    font-size: 12.5px;
  }
  .version {
    align-self: flex-start;
    margin-top: 3px;
  }
  .refresh {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    color: var(--muted);
    font-size: 12px;
  }
  .refresh > span {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--ok);
  }
  .refresh.stale > span {
    background: var(--warn);
  }
  .tiles.secondary-stats {
    margin-top: 12px;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 180px), 1fr));
  }
  .secondary-stats :global(.panel) {
    background: color-mix(in srgb, var(--panel) 55%, var(--bg));
  }
  .secondary-stats :global(.title) {
    white-space: normal;
  }
  .secondary-stats :global(.panel header) {
    margin-bottom: 6px;
  }
  .secondary-stats .value {
    font-size: 20px;
    margin-bottom: 4px;
  }
  .page-body {
    container-type: inline-size;
  }
  .small {
    font-size: 12.5px;
  }
  .section {
    margin-bottom: 28px;
  }
  summary {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    width: fit-content;
    margin-bottom: 14px;
    font-size: 15px;
    font-weight: 600;
    cursor: pointer;
    list-style: none;
    user-select: none;
  }
  summary::-webkit-details-marker {
    display: none;
  }
  .chevron {
    width: 7px;
    height: 7px;
    margin: 0 3px;
    border-right: 1.5px solid var(--muted);
    border-bottom: 1.5px solid var(--muted);
    transform: rotate(-45deg);
    transition: transform 0.12s;
  }
  details[open] > summary .chevron {
    transform: rotate(45deg) translate(-2px, -2px);
  }
  .note {
    font-size: 12px;
    font-weight: 400;
  }
  .tiles {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 12px;
  }
  .charts {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 300px), 1fr));
    gap: 12px;
  }
  .tables {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 380px), 1fr));
    gap: 12px;
    margin-top: 12px;
  }
  .section > .tables:first-of-type {
    margin-top: 0;
  }
  .tables :global(.body) {
    overflow: auto;
  }
  .value {
    font-size: 32px;
    letter-spacing: -0.04em;
    line-height: 1.2;
    margin-bottom: 8px;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
  }
  .small-value {
    font-size: 20px;
  }
  .sub {
    font-size: 12px;
    color: var(--muted);
  }
  .headline {
    display: flex;
    align-items: baseline;
    gap: 8px;
    margin-bottom: 6px;
    min-width: 0;
  }
  .headline .value {
    font-size: 20px;
  }
  .headline .sub {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .total {
    font-size: 12px;
    color: var(--muted);
    font-variant-numeric: tabular-nums;
  }
  table.grid tbody tr {
    cursor: default;
  }
  table.grid .num {
    text-align: right;
    font-variant-numeric: tabular-nums;
  }
  table.slow td {
    vertical-align: middle;
  }
  table.slow .bar-col {
    width: 40%;
    min-width: 80px;
    max-width: none;
  }
  /* One scale for every row: the solid part is the median, the lighter one reaches the p95. */
  .range {
    position: relative;
    height: 8px;
    border-radius: 4px;
    background: color-mix(in srgb, var(--border) 60%, transparent);
  }
  .range span {
    position: absolute;
    inset: 0 auto 0 0;
    min-width: 3px;
    border-radius: 4px;
  }
  .range .p95,
  .swatch.p95 {
    background: color-mix(in srgb, var(--series-1) 35%, var(--panel));
  }
  .range .p50,
  .swatch.p50 {
    background: var(--series-1);
  }
  table.slow .action {
    text-align: right;
    font-size: 12.5px;
  }
  table.slow .action a {
    color: var(--muted);
  }
  table.slow tr:hover .action a,
  table.slow .action a:focus-visible {
    color: var(--link);
  }
  /* The panel's width, not the window's, decides which columns fit: p95 and the way to the slow calls stay. */
  .slow-panel {
    container-type: inline-size;
  }
  @container (max-width: 790px) {
    table.slow .col-kind,
    table.slow .col-max {
      display: none;
    }
  }
  @container (max-width: 590px) {
    table.slow .col-calls,
    table.slow .col-p50 {
      display: none;
    }
    table.slow .action .label {
      display: none;
    }
  }
  @container (max-width: 430px) {
    table.slow .bar-col,
    .slow-panel .legend {
      display: none;
    }
  }
  .legend {
    display: inline-flex;
    gap: 12px;
    margin-right: 8px;
    font-size: 12px;
    color: var(--muted);
  }
  .key {
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }
  .swatch {
    width: 10px;
    height: 8px;
    border-radius: 2px;
  }
  @container (min-width: 1000px) {
    .function-charts {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }
  }
  @container (max-width: 700px) {
    .tiles {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }
  @container (max-width: 380px) {
    .tiles.secondary-stats {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
    .secondary-stats .sub {
      overflow-wrap: anywhere;
    }
    .note {
      flex-basis: 100%;
      margin-left: 18px;
    }
  }
</style>
