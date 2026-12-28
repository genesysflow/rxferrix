<script lang="ts">
  import { onDestroy } from "svelte";
  import type { LogFilter } from "../lib/api.js";
  import { clearLogs, fetchLogs } from "../lib/admin.js";
  import { background } from "../lib/background.svelte.js";
  import { dashboardContext } from "../lib/context.js";
  import { errorText, formatDuration } from "../lib/format.js";
  import { href, link, router, type Route } from "../lib/router.svelte.js";
  import PageHeading from "../components/PageHeading.svelte";
  import BackgroundToggle from "../components/BackgroundToggle.svelte";
  import LogTail from "../components/LogTail.svelte";
  import { readStored, writeStored } from "../lib/stored.js";

  /**
   * `?fn=<path>`: only that function (the function view links here). `?minUs=<µs>`: only calls at least that slow (the
   * Overview's slowest functions link here). `?outcome=userError|serverError|success`: only those outcomes (the
   * Overview's error counts link here). Nested calls (`ctx.run_*`) are listed under their caller unless "group nested
   * calls" is off; one function's view lists them all.
   */
  let { route }: { route: Route } = $props();
  const ctx = dashboardContext();
  const fn = $derived(route.params.get("fn"));
  const minParam = $derived(route.params.get("minUs") ?? "");
  const outcomeParam = $derived(route.params.get("outcome") ?? "");

  /** The "slower than" choices, in µs. */
  const THRESHOLDS: [string, string][] = [
    ["10000", "10ms"],
    ["100000", "100ms"],
    ["500000", "500ms"],
    ["1000000", "1s"],
    ["5000000", "5s"],
  ];

  let pathPrefix = $state("");
  let kind = $state<LogFilter["kind"]>("");
  let outcome = $state<LogFilter["outcome"]>("");
  $effect.pre(() => {
    outcome = outcomeParam === "success" || outcomeParam === "userError" || outcomeParam === "serverError" ? outcomeParam : "";
  });
  let minUs = $state("");
  $effect.pre(() => {
    minUs = /^\d+$/.test(minParam) ? minParam : "";
  });
  let includeSystem = $state(false);
  /** Nested calls under their caller (stored per browser), or every execution as its own row. */
  const GROUPED_KEY = "rxferrix.dashboard.logsFlat";
  let grouped = $state(readStored(GROUPED_KEY) !== "1");
  function setGrouped(on: boolean) {
    grouped = on;
    writeStored(GROUPED_KEY, on ? null : "1");
  }
  let paused = $state(false);
  let status = $state<"connecting" | "live" | "error">("connecting");
  let statusError = $state<string | null>(null);
  let lagged = $state(0);
  let pathInput: HTMLInputElement | undefined = $state();

  const narrowed = $derived(!!fn || !!pathPrefix.trim() || !!kind || !!outcome || !!minUs);
  const filter = $derived<LogFilter>({
    path: fn ?? undefined,
    pathPrefix: fn ? undefined : pathPrefix.trim() || undefined,
    kind,
    outcome,
    minDurationUs: minUs ? Number(minUs) : undefined,
    excludeSystem: !includeSystem && !fn,
    excludeBackground: background.hidden,
    // Grouping only shapes the unfiltered list: one function's view, or a search by path, kind, outcome or duration,
    // also lists the nested calls that match (they are calls of that function too).
    topLevel: grouped && !narrowed,
  });

  let clearing = $state(false);
  /** Counts the clears: each starts the list again, without the entries it had. */
  let cleared = $state(0);
  /** Delete the executions of the function shown, or all of them (the other filters don't narrow it). */
  async function clear() {
    const path = fn;
    const what = path ? `every logged call of ${path}` : "every logged call of every function, whatever the filters show";
    const stats = path ? "its call counts and latency charts" : "the call counts and latency charts";
    if (!confirm(`Delete ${what}? This also resets ${stats}, and can't be undone.`)) return;
    clearing = true;
    try {
      // The newest of the entries to go: once it and all before it are gone, a clear that goes on in the background is done.
      const newest = path ? (await fetchLogs(ctx.auth, { path, limit: 1 }))[0]?.id : undefined;
      const deleted = await clearLogs(ctx.auth, path);
      showCleared();
      if (deleted !== null) {
        ctx.toast(`Deleted ${deleted.toLocaleString()} log ${deleted === 1 ? "entry" : "entries"}`);
      } else {
        ctx.toast("Still deleting in the background, slowly so that the app isn't held up. The audit log shows when it is done.");
        if (path && newest !== undefined && (await allGone(path, newest))) {
          showCleared();
          ctx.toast(`Deleted the logged calls of ${path}`);
        }
      }
    } catch (e) {
      ctx.toast(`The logs could not be cleared: ${errorText(e)}`, "error");
    } finally {
      clearing = false;
    }
  }
  function showCleared() {
    cleared++;
    lagged = 0;
  }

  let left = false;
  onDestroy(() => (left = true));
  /** Wait until `path` has no entries up to the id `newest`; false when the page was left before. */
  async function allGone(path: string, newest: number): Promise<boolean> {
    for (;;) {
      await new Promise((r) => setTimeout(r, 2000));
      if (left) return false;
      // An answer that fails says nothing: ask again.
      const rest = await fetchLogs(ctx.auth, { path, limit: 1, beforeId: newest + 1 }).catch(() => null);
      if (left) return false;
      if (rest?.length === 0) return true;
    }
  }

  function onkeydown(e: KeyboardEvent) {
    if (e.key === "/" && !(e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement)) {
      e.preventDefault();
      pathInput?.focus();
    }
  }
</script>

<svelte:window {onkeydown} />

<div class="page">
  <header class="page-header">
    <PageHeading title="Logs" description="Inspect function executions and follow activity in real time." icon="logs" />
    <span class="state" class:live={status === "live" && !paused} title={statusError ?? ""}>
      <span class="dot"></span>{paused ? "paused" : status === "live" ? "live" : status === "error" ? "reconnecting" : "connecting"}
    </span>
    {#if lagged > 0}<span class="badge userError" title="The tail fell behind; refresh to see everything">{lagged} skipped</span>{/if}
    <button onclick={() => (paused = !paused)}>{paused ? "▶ Resume" : "❚❚ Pause"}</button>
    <button class="danger" onclick={clear} disabled={clearing}>{clearing ? "Clearing…" : fn ? "Clear function logs" : "Clear logs"}</button>
  </header>
  <div class="filters row" role="search" aria-label="Filter executions">
    {#if fn}
      <span class="fn-chip" data-testid="log-function">
        <span class="mono">{fn}</span>
        <a href={href("functions", [], { fn })} onclick={link} title="Open the function">ƒ</a>
        <button class="ghost small" aria-label="Show all functions" onclick={() => router.navigate(href("logs"))}>×</button>
      </span>
    {:else}
      <input bind:this={pathInput} class="mono" placeholder="Path prefix, e.g. todos:  ( / )" aria-label="Path prefix" bind:value={pathPrefix} />
    {/if}
    <select bind:value={kind} aria-label="Kind">
      <option value="">All kinds</option><option value="query">query</option><option value="mutation">mutation</option><option value="action">action</option>
    </select>
    <select bind:value={outcome} aria-label="Outcome">
      <option value="">All outcomes</option><option value="success">success</option><option value="userError">user error</option><option value="serverError">server error</option>
    </select>
    <select bind:value={minUs} aria-label="Duration">
      <option value="">Any duration</option>
      {#each THRESHOLDS as [us, label] (us)}<option value={us}>≥ {label}</option>{/each}
      {#if minUs && !THRESHOLDS.some(([us]) => us === minUs)}<option value={minUs}>≥ {formatDuration(Number(minUs))}</option>{/if}
    </select>
    {#if !fn}<label class="inline"><input type="checkbox" bind:checked={includeSystem} /> include system functions</label>{/if}
    {#if !fn}<label class="inline" title="Show the functions another function ran (ctx.run_*) under it, not as rows of their own"
        ><input type="checkbox" checked={grouped} onchange={(ev) => setGrouped(ev.currentTarget.checked)} /> group nested calls</label
      >{/if}
    <BackgroundToggle />
  </div>

  <div class="body">
    <div class="collection log-surface">
      {#key cleared}
        <LogTail {filter} {paused} grouped={grouped && !fn} bind:status bind:statusError bind:lagged />
      {/key}
    </div>
  </div>
</div>

<style>
  .filters {
    padding: 12px 28px;
    border-bottom: 1px solid var(--border);
    background: var(--panel);
  }
  .filters input.mono {
    width: 280px;
  }
  .body {
    padding: 24px 28px;
    min-height: 0;
    flex: 1;
    overflow: auto;
  }
  .fn-chip {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 2px 4px 2px 10px;
    border: 1px solid var(--border-strong);
    border-radius: 999px;
    background: var(--accent-soft);
    color: var(--accent-text);
  }
  .fn-chip button {
    border: 0;
    padding: 0 6px;
    background: none;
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
  @media (max-width: 760px) {
    .filters {
      padding: 8px 12px;
    }
    .filters input.mono {
      width: 100%;
    }
  }
  @media (max-width: 760px) {
    .body {
      padding: 12px;
    }
  }
  .log-surface {
    max-height: 100%;
    overflow: auto;
  }
</style>
