<script lang="ts">
  import { RxFerrixError } from "@rxferrix/client";
  import { useAction, usePaginatedQuery, useQuery } from "@rxferrix/svelte";
  import { dashboard, type FunctionSummary, type Json, type RunResult } from "../lib/api.js";
  import { background } from "../lib/background.svelte.js";
  import { parseJson, pretty } from "../lib/format.js";
  import { href, link, router, type Route } from "../lib/router.svelte.js";
  import { rowWindow } from "../lib/virtual.js";
  import PageHeading from "../components/PageHeading.svelte";
  import Empty from "../components/Empty.svelte";
  import LogTail from "../components/LogTail.svelte";
  import FunctionActivity from "../components/FunctionActivity.svelte";
  import JsonEditor from "../components/JsonEditor.svelte";

  let { route }: { route: Route } = $props();
  let logStatus = $state<"connecting" | "live" | "error">("connecting");
  const functions = useQuery(dashboard.functions);
  const users = usePaginatedQuery(dashboard.users, () => ({}), { initialNumItems: 100 });
  const runFunction = useAction(dashboard.runFunction);

  let search = $state("");
  let showSystem = $state(false);
  let searchInput: HTMLInputElement | undefined = $state();

  const selectedPath = $derived(route.params.get("fn"));
  const selected = $derived(functions.data?.find((f) => f.path === selectedPath));
  const needle = $derived(search.toLowerCase());
  const visible = $derived(
    (functions.data ?? []).filter(
      (f) => (showSystem || !f.system || f.path === selectedPath) && f.path.toLowerCase().includes(needle),
    ),
  );

  /** The library's rows: each module's heading, then its functions. */
  type Row = { key: string; module: string; fn?: undefined } | { key: string; fn: FunctionSummary };
  const rows = $derived.by(() => {
    const groups = new Map<string, FunctionSummary[]>();
    for (const f of visible) {
      const module = f.path.includes(":") ? f.path.slice(0, f.path.lastIndexOf(":")) : "(root)";
      const group = groups.get(module);
      if (group) group.push(f);
      else groups.set(module, [f]);
    }
    const out: Row[] = [];
    for (const [module, fns] of groups) {
      out.push({ key: `module ${module}`, module });
      for (const fn of fns) out.push({ key: fn.path, fn });
    }
    return out;
  });

  // Only the rows in view are rendered: an app can have thousands of functions. Every row is ROW px high (the CSS
  // reads it too).
  const ROW = 36;
  let scroller: HTMLDivElement | undefined = $state();
  let scrollTop = $state(0);
  let viewport = $state(800);
  const win = $derived(rowWindow({ scrollTop, viewportHeight: viewport, rowHeight: ROW, count: rows.length }));
  // Another search starts at the top, and so does a new scroller (the old one goes when nothing matches), which sends
  // no scroll event.
  $effect(() => {
    void needle;
    void showSystem;
    if (scroller) scroller.scrollTop = 0;
    scrollTop = 0;
  });

  let args = $state("{}");
  let asUser = $state("");
  let running = $state(false);
  let result = $state<RunResult | null>(null);
  let error = $state<string | null>(null);

  /** Bumped per run and per function switch: a run's answer is shown only if nothing changed meanwhile. */
  let runSeq = 0;

  // A different function starts with fresh args and no result (and a run still out for the old one is ignored).
  $effect(() => {
    void selectedPath;
    runSeq++;
    args = "{}";
    result = null;
    error = null;
    running = false;
  });

  async function run() {
    if (!selected) return;
    const parsed = parseJson(args.trim() === "" ? "{}" : args);
    if (!parsed.ok) {
      error = `Invalid JSON: ${parsed.error}`;
      return;
    }
    running = true;
    error = null;
    const seq = ++runSeq;
    try {
      const answer = await runFunction({ path: selected.path, args: parsed.value as Json, asUser: asUser || null });
      if (seq === runSeq) result = answer;
    } catch (e) {
      if (seq !== runSeq) return;
      result = null;
      error = e instanceof RxFerrixError ? e.message : String(e);
    } finally {
      if (seq === runSeq) running = false;
    }
  }

  function onkeydown(e: KeyboardEvent) {
    if (e.key === "/" && !(e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement)) {
      e.preventDefault();
      searchInput?.focus();
    }
  }
</script>

<svelte:window {onkeydown} />

<div class="layout" class:has-selection={!!selected}>
  <aside class="list" aria-label="Functions">
    <div class="library-head"><h2>Function library</h2><span class="badge">{visible.length}</span></div>
    <div class="tools">
      <input bind:this={searchInput} bind:value={search} placeholder="Search functions ( / )" aria-label="Search functions" />
      <label class="inline"><input type="checkbox" bind:checked={showSystem} /> show system</label>
    </div>
    {#if functions.isLoading}
      <p class="faint pad">Loading…</p>
    {:else if visible.length === 0}
      <Empty icon="functions" compact title="No functions" hint={search ? "Nothing matches the search." : "Define #[query], #[mutation] or #[action] functions."} />
    {:else}
      <div class="scroller" bind:this={scroller} bind:clientHeight={viewport} onscroll={(e) => (scrollTop = e.currentTarget.scrollTop)}>
        <ul style:--row="{ROW}px" style:padding-top="{win.padTop}px" style:padding-bottom="{win.padBottom}px">
          {#each rows.slice(win.start, win.end) as row (row.key)}
            <li>
              {#if row.fn}
                {@const f = row.fn}
                <a href={href("functions", [], { fn: f.path })} onclick={link} class:active={f.path === selectedPath} aria-current={f.path === selectedPath ? "page" : undefined}>
                  <span class="badge {f.kind}">{f.kind[0]!.toUpperCase()}</span>
                  <span class="fname mono">{f.path.slice(f.path.lastIndexOf(":") + 1)}</span>
                  {#if f.visibility === "internal"}<span class="faint small">internal</span>{/if}
                </a>
              {:else}
                <h3 title={row.module}>{row.module}</h3>
              {/if}
            </li>
          {/each}
        </ul>
      </div>
    {/if}
  </aside>

  <section class="page">
    {#if !selected}
      <header class="page-header"><PageHeading title="Functions" description="Explore your API, run functions, and inspect their performance." icon="functions" /></header>
      <div class="page-body"><Empty icon="functions" title="Select a function" hint="Pick a function to see its signature and run it with JSON args, as yourself or as a user." /></div>
    {:else}
      <header class="page-header">
        <a class="back" href={href("functions")} onclick={link}>← Functions</a>
        <h1 class="mono">{selected.path}</h1>
        <span class="badge {selected.kind}">{selected.kind}</span>
        <span class="badge">{selected.visibility}</span>
        {#if selected.system}<span class="badge">system</span>{/if}
      </header>
      <div class="page-body">
        <div class="sig">
          <div>
            <h3>Args</h3>
            <pre class="ts">{selected.argsTs}</pre>
          </div>
          <div>
            <h3>Returns</h3>
            <pre class="ts">{selected.outputTs}</pre>
          </div>
        </div>

        <section class="runner card" aria-label="Function runner">
          <h2>Run function</h2>
          <JsonEditor label="Arguments JSON" bind:value={args} rows={6} onsubmit={run} />
          <div class="row runbar">
            <label class="inline"
              >Act as
              <select bind:value={asUser} aria-label="Act as user">
                <option value="">Administrator (you)</option>
                {#each users.results as u (u._id)}
                  <option value={u._id}>{u.email ?? u.name ?? u._id}</option>
                {/each}
              </select>
            </label>
            <span class="spacer"></span>
            <button class="primary" onclick={run} disabled={running}>{running ? "Running…" : "Run"} <kbd>Ctrl ↵</kbd></button>
          </div>
          {#if error}<div class="alert" role="alert">{error}</div>{/if}
        </section>

        {#if result}
          <div class="result card" data-testid="run-result">
            <div class="row">
              <span class="badge {result.success ? 'success' : 'serverError'}">{result.success ? "success" : "error"}</span>
              <span class="muted">{result.durationMs.toFixed(1)} ms</span>
              {#if result.ts !== null}<span class="muted">ts {result.ts}</span>{/if}
              {#if result.identity}<span class="muted mono">as {result.identity}</span>{/if}
            </div>
            {#if result.error}
              <h3>Error{result.error.code ? ` (${result.error.code})` : ""}</h3>
              <pre class="err">{result.error.message}</pre>
              {#if result.error.data !== null}<pre>{pretty(result.error.data)}</pre>{/if}
            {:else}
              <h3>Result</h3>
              <pre class="value">{pretty(result.value)}</pre>
            {/if}
            <h3>Logs</h3>
            {#if result.logLines.length === 0}
              <p class="faint">No log lines.</p>
            {:else}
              <pre class="logs">{result.logLines.join("\n")}</pre>
            {/if}
            <a href={href("logs", [], { fn: selected.path })} onclick={link} class="small">Open in logs →</a>
          </div>
        {/if}

        <FunctionActivity path={selected.path} />

        <div class="logs-head row">
          <h3>Logs</h3>
          <span class="state" class:live={logStatus === "live"}><span class="dot"></span>{logStatus === "live" ? "live" : "connecting"}</span>
          <span class="spacer"></span>
          <a href={href("logs", [], { fn: selected.path })} onclick={link} class="small">View in Logs →</a>
        </div>
        <div class="fn-logs" data-testid="function-logs">
          {#key selected.path}
            <LogTail filter={{ path: selected.path, excludeBackground: background.hidden }} pageSize={20} showPath={false} bind:status={logStatus} />
          {/key}
        </div>
      </div>
    {/if}
  </section>
</div>

<style>
  .library-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 0 4px 18px;
  }
  .library-head h2 {
    margin: 0;
  }
  .sig > div {
    min-width: 0;
    padding: 14px 16px;
    border: 1px solid var(--border);
    border-radius: 10px;
    background: var(--panel);
  }
  .sig h3 {
    margin: 0 0 10px;
  }
  .runner {
    margin-top: 20px;
    padding: 20px;
  }
  .runbar {
    gap: 12px;
  }
  h1.mono {
    font-size: 17px;
    overflow-wrap: anywhere;
  }
  @media (max-width: 760px) {
    .runner {
      padding: 14px;
    }
    .runbar label {
      flex-wrap: wrap;
    }
    .runbar select {
      max-width: 100%;
    }
  }

  .layout {
    display: flex;
    height: 100%;
  }
  .list {
    width: 280px;
    flex: none;
    border-right: 1px solid var(--border);
    background: var(--panel);
    display: flex;
    flex-direction: column;
    padding: 20px 0 0;
  }
  .library-head,
  .tools {
    margin: 0 14px;
  }
  .scroller {
    flex: 1;
    min-height: 0;
    overflow: auto;
    margin-top: 8px;
    padding: 0 14px;
  }
  .tools {
    display: flex;
    flex-direction: column;
    gap: 12px;
    padding: 0 4px;
  }
  .pad {
    padding: 0 8px;
  }
  /* Rows are windowed, so none may be higher than the others: one line each. */
  li {
    height: var(--row);
  }
  li h3 {
    margin: 0;
    padding: 14px 8px 0;
    line-height: 18px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .page-body h3 {
    margin: 16px 0 6px;
  }
  ul {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  li a {
    display: flex;
    align-items: center;
    gap: 8px;
    height: 100%;
    padding: 0 10px;
    border-radius: var(--radius);
    color: var(--text);
    text-decoration: none;
  }
  li a:hover {
    background: var(--panel-2);
  }
  li a.active {
    background: var(--accent-soft);
    color: var(--accent-text);
    box-shadow: inset 3px 0 var(--accent);
  }
  .fname {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .small {
    font-size: 12px;
  }
  .page {
    flex: 1;
    min-width: 0;
  }
  .sig {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 16px;
  }
  pre.ts,
  .result pre {
    background: var(--panel-2);
    padding: 8px 10px;
    border-radius: var(--radius);
  }
  .runbar {
    margin: 8px 0;
  }
  .result {
    padding: 12px 14px;
    margin-top: 8px;
  }
  pre.err {
    color: var(--err);
  }
  .back {
    display: none;
  }
  /* Phones: the list, or the selected function with a link back to the list. */
  @media (max-width: 760px) {
    .list {
      width: 100%;
      border-right: 0;
    }
    .layout.has-selection .list,
    .layout:not(.has-selection) .page {
      display: none;
    }
    .back {
      display: block;
      flex-basis: 100%;
      font-size: 13px;
    }
    h1.mono {
      font-size: 15px;
      word-break: break-all;
    }
    /* Compact, so the run box and its activity come into view sooner. */
    .sig {
      grid-template-columns: 1fr;
      gap: 12px;
    }
    .sig h3 {
      margin: 10px 0 4px;
    }
    .page-body :global(textarea) {
      height: 116px;
    }
  }
  .logs-head {
    margin-top: 20px;
  }
  .logs-head h3 {
    margin: 0;
  }
  .state {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    color: var(--muted);
    font-size: 12.5px;
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--faint);
  }
  .state.live .dot {
    background: var(--ok);
  }
  .fn-logs {
    margin-top: 6px;
    border: 1px solid var(--border);
    border-radius: var(--radius);
    background: var(--panel);
    overflow: auto;
  }
</style>
